//! `LaneInner` core methods: auth checks, shard epoch routing, flush/rebase,
//! shard open + WAL replay, memtable budget enforcement, and manifest reload.

use std::sync::Arc;

use morze_auth::{Action, AuthError, Resource};
use morze_log::{decode_manifest as decode_log_manifest, decode_stream as decode_log_stream};
use morze_logging::{TAG_AUTH, TAG_COMPACT, TAG_LEASE, TAG_SLOW_QUERY};
use morze_lsm::{LsmConfig, LsmManifest};
use morzedb_proto::{ErrorCode, RpcResponse, MAX_AUTH_TOKEN_BYTES};
use morzedb_turso_lsm::wal::{decode_batch_ref, RESP_DDL, RESP_EXEC_BATCH, RESP_TX_COMMIT};

use crate::cleanup::should_auto_split;
use crate::meta::ShardRecord;

use super::shard::{sync_table_bindings, ShardState};
use super::sql_helpers::{append_sql_literal, checked_shard_manifest_chunk_id};
use super::{
    rpc_err, BgJob, LaneInner, M_CTR_AUTH_DENIED,
};
use morzedb_proto::SqlValue;

impl LaneInner {
    pub(super) fn owner_lane_for(&self, shard_id: u64) -> u16 {
        (shard_id as usize % self.lane_count.max(1)) as u16
    }

    pub(super) fn check_auth(
        &mut self,
        token: &[u8],
        action: Action,
        req_id: u64,
        shard_id: u64,
        now_ms: u64,
    ) -> Result<(), RpcResponse> {
        if token.len() > MAX_AUTH_TOKEN_BYTES {
            self.metrics.inc_counter(M_CTR_AUTH_DENIED);
            self.logger.debug(
                self.cached_ts_us,
                TAG_AUTH,
                req_id,
                shard_id,
                ErrorCode::Unauthenticated as i64,
                0,
                "auth token exceeds max length",
            );
            return Err(rpc_err(
                ErrorCode::Unauthenticated,
                "auth token exceeds maximum length",
                self.shard_zero.latest_route_epoch(),
                self.node_id,
                self.owner_addr.clone(),
            ));
        }

        let principal = if token.is_empty() {
            match self.auth.authenticator.authenticate(&[], now_ms) {
                Ok(p) => Arc::new(p),
                Err(e) => {
                    self.metrics.inc_counter(M_CTR_AUTH_DENIED);
                    let msg = e.to_string();
                    self.logger.debug(
                        self.cached_ts_us,
                        TAG_AUTH,
                        req_id,
                        shard_id,
                        ErrorCode::Unauthenticated as i64,
                        0,
                        &msg,
                    );
                    return Err(rpc_err(
                        ErrorCode::Unauthenticated,
                        msg,
                        self.shard_zero.latest_route_epoch(),
                        self.node_id,
                        self.owner_addr.clone(),
                    ));
                }
            }
        } else if let Some(cached) = self.auth_cache.get(token, now_ms) {
            cached
        } else {
            match self.auth.authenticator.authenticate(token, now_ms) {
                Ok(p) => match self.auth_cache.insert(token, p, now_ms) {
                    Ok(arc_p) => arc_p,
                    Err(e) => {
                        self.metrics.inc_counter(M_CTR_AUTH_DENIED);
                        let msg = e.to_string();
                        self.logger.debug(
                            self.cached_ts_us,
                            TAG_AUTH,
                            req_id,
                            shard_id,
                            ErrorCode::Unauthenticated as i64,
                            0,
                            &msg,
                        );
                        return Err(rpc_err(
                            ErrorCode::Unauthenticated,
                            msg,
                            self.shard_zero.latest_route_epoch(),
                            self.node_id,
                            self.owner_addr.clone(),
                        ));
                    }
                },
                Err(e) => {
                    self.metrics.inc_counter(M_CTR_AUTH_DENIED);
                    let msg = e.to_string();
                    self.logger.debug(
                        self.cached_ts_us,
                        TAG_AUTH,
                        req_id,
                        shard_id,
                        ErrorCode::Unauthenticated as i64,
                        0,
                        &msg,
                    );
                    return Err(rpc_err(
                        ErrorCode::Unauthenticated,
                        msg,
                        self.shard_zero.latest_route_epoch(),
                        self.node_id,
                        self.owner_addr.clone(),
                    ));
                }
            }
        };

        // Enforce tenant isolation when principal specifies a tenant_id.
        if !principal.tenant_id.is_empty() && principal.tenant_id != self.tenant_id {
            self.metrics.inc_counter(M_CTR_AUTH_DENIED);
            let msg = format!(
                "tenant mismatch: principal='{}' server='{}'",
                principal.tenant_id, self.tenant_id
            );
            self.logger.debug(
                self.cached_ts_us,
                TAG_AUTH,
                req_id,
                shard_id,
                ErrorCode::PermissionDenied as i64,
                0,
                &msg,
            );
            return Err(rpc_err(
                ErrorCode::PermissionDenied,
                msg,
                self.shard_zero.latest_route_epoch(),
                self.node_id,
                self.owner_addr.clone(),
            ));
        }

        let resource = Resource::new(
            if principal.tenant_id.is_empty() {
                ""
            } else {
                self.tenant_id.as_str()
            },
            "shard",
            shard_id.to_string(),
        );
        if let Err(e) = self.auth.authorizer.authorize(&principal, &resource, action) {
            self.metrics.inc_counter(M_CTR_AUTH_DENIED);
            let msg = e.to_string();
            let code = match e {
                AuthError::MissingCredential
                | AuthError::InvalidCredential
                | AuthError::Expired { .. } => ErrorCode::Unauthenticated,
                AuthError::TenantMismatch { .. } | AuthError::Denied(_) => {
                    ErrorCode::PermissionDenied
                }
            };
            self.logger.debug(
                self.cached_ts_us,
                TAG_AUTH,
                req_id,
                shard_id,
                code as i64,
                0,
                &msg,
            );
            return Err(rpc_err(
                code,
                msg,
                self.shard_zero.latest_route_epoch(),
                self.node_id,
                self.owner_addr.clone(),
            ));
        }
        Ok(())
    }

    pub(super) fn check_lease_valid(&mut self) -> Result<(), RpcResponse> {
        if !self.lease_status.is_valid() {
            self.logger.warn(
                self.cached_ts_us,
                TAG_LEASE,
                0,
                0,
                ErrorCode::LeaseLost as i64,
                0,
                "host lease expired or invalid",
            );
            return Err(rpc_err(
                ErrorCode::LeaseLost,
                "host lease expired or invalid",
                self.shard_zero.latest_route_epoch(),
                self.node_id,
                self.owner_addr.clone(),
            ));
        }
        Ok(())
    }

    pub(super) fn maybe_log_slow_query(
        &mut self,
        req_id: u64,
        shard_id: u64,
        elapsed_us: u64,
        label: &str,
    ) {
        let elapsed_ms = elapsed_us / 1000;
        if self.slow_query_ms > 0 && elapsed_ms >= self.slow_query_ms {
            self.slow_queries_total = self.slow_queries_total.saturating_add(1);
            self.logger.warn(
                self.cached_ts_us,
                TAG_SLOW_QUERY,
                req_id,
                shard_id,
                0,
                elapsed_us,
                label,
            );
        }
    }

    fn lsm_config(&self) -> LsmConfig {
        LsmConfig {
            tombstone_compaction_ratio: self.tombstone_compaction_ratio,
            clamped_waste_threshold: self.clamped_waste_threshold,
            ..LsmConfig::default()
        }
    }

    pub(super) fn check_shard_epoch(
        &mut self,
        shard_id: u64,
        route_epoch: u64,
        require_owner: bool,
    ) -> Result<ShardRecord, RpcResponse> {
        let cur_gen = self.shard_zero.route_gen();
        let rec = if let Some((seen_gen, cached)) = self.shard_route_cache.get(&shard_id) {
            if *seen_gen == cur_gen {
                cached.clone()
            } else {
                let fresh = match self.shard_zero.get_shard(shard_id) {
                    Some(r) => r,
                    None => {
                        let r = self.shard_zero.ensure_shard(
                            shard_id,
                            1,
                            self.node_id,
                            &self.owner_addr,
                            self.lease_status.epoch(),
                        );
                        self.shard_zero
                            .set_owner_lane(shard_id, self.owner_lane_for(shard_id));
                        r
                    }
                };
                self.shard_route_cache
                    .insert(shard_id, (cur_gen, fresh.clone()));
                fresh
            }
        } else {
            let fresh = match self.shard_zero.get_shard(shard_id) {
                Some(r) => r,
                None => {
                    let r = self.shard_zero.ensure_shard(
                        shard_id,
                        1,
                        self.node_id,
                        &self.owner_addr,
                        self.lease_status.epoch(),
                    );
                    self.shard_zero
                        .set_owner_lane(shard_id, self.owner_lane_for(shard_id));
                    r
                }
            };
            self.shard_route_cache
                .insert(shard_id, (cur_gen, fresh.clone()));
            fresh
        };
        if require_owner && rec.owner_node_id != self.node_id {
            return Err(rpc_err(
                ErrorCode::NotOwner,
                format!("shard {shard_id} owned by node {}", rec.owner_node_id),
                rec.route_epoch,
                rec.owner_node_id,
                rec.owner_addr,
            ));
        }
        if rec.state == "split" {
            return Err(rpc_err(
                ErrorCode::StaleEpoch,
                format!("shard {shard_id} has been split"),
                self.shard_zero.latest_route_epoch(),
                rec.owner_node_id,
                rec.owner_addr,
            ));
        }
        if rec.state == "splitting" {
            return Err(rpc_err(
                ErrorCode::ShardSplitting,
                format!("shard {shard_id} is currently splitting"),
                self.shard_zero.latest_route_epoch(),
                rec.owner_node_id,
                rec.owner_addr,
            ));
        }
        if route_epoch != 0 && route_epoch < rec.route_epoch {
            return Err(rpc_err(
                ErrorCode::StaleEpoch,
                format!(
                    "stale route_epoch {route_epoch} < current {}",
                    rec.route_epoch
                ),
                self.shard_zero.latest_route_epoch(),
                rec.owner_node_id,
                rec.owner_addr,
            ));
        }
        Ok(rec)
    }

    pub(super) fn shard_manifest_chunk_id(
        shard_id: u64,
        node_id: u64,
        manifest_gen: u64,
    ) -> Result<u128, String> {
        checked_shard_manifest_chunk_id(shard_id, node_id, manifest_gen)
    }

    pub(super) fn flush_shard(&mut self, shard_id: u64) -> Result<(), String> {
        let _ = self.flush_shard_with_bytes(shard_id)?;
        Ok(())
    }

    pub(super) fn flush_shard_with_bytes(&mut self, shard_id: u64) -> Result<u64, String> {
        const MAX_CAS_RETRIES: usize = 8;

        if let Some((pending_cid, pending_gen)) = self
            .open_shards
            .shards
            .get(&shard_id)
            .and_then(|s| s.pending_reload)
        {
            return Err(format!(
                "shard {shard_id} flush deferred: pending manifest reload (chunk {pending_cid:#x}, gen {pending_gen})"
            ));
        }

        let initial_meta = self.shard_zero.get_shard(shard_id);
        if let Some(ref rec) = initial_meta {
            if rec.owner_node_id != self.node_id {
                return Err(format!(
                    "shard {shard_id} flush fenced out: owned by node {}, not {}",
                    rec.owner_node_id, self.node_id
                ));
            }
            if rec.state == "split" {
                return Err(format!("shard {shard_id} flush fenced out: shard is split"));
            }
        }
        let expected_epoch = initial_meta.as_ref().map(|r| r.host_lease_epoch);

        let store = Arc::clone(&self.cluster_store);
        let mut next_sst_cid = self.next_sst_chunk_id;
        let (flushed_bytes, checkpoint_lsn, size_bytes) = {
            let Some(shard) = self.open_shards.shards.get_mut(&shard_id) else {
                return Ok(0);
            };
            // Flush any queued WAL frames before flushing memtables to SSTs.
            let _ = shard.wal_sink.flush_group()?;
            let fb = shard.flush_all_memtables(store.as_ref(), &mut next_sst_cid)?;
            shard.recompute_approx_bytes();
            (fb, shard.next_lsn, shard.approx_bytes)
        };
        self.next_sst_chunk_id = next_sst_cid;

        let mut last_err = None;
        for attempt in 0..MAX_CAS_RETRIES {
            let shard_meta = self.shard_zero.get_shard(shard_id);
            if let Some(ref rec) = shard_meta {
                if rec.owner_node_id != self.node_id {
                    return Err(format!(
                        "shard {shard_id} flush fenced out: owned by node {}, not {}",
                        rec.owner_node_id, self.node_id
                    ));
                }
                if rec.state == "split" {
                    return Err(format!("shard {shard_id} flush fenced out: shard is split"));
                }
                if let Some(exp) = expected_epoch {
                    if rec.host_lease_epoch != exp {
                        return Err(format!(
                            "shard {shard_id} flush fenced out: lease epoch changed ({exp} -> {})",
                            rec.host_lease_epoch
                        ));
                    }
                }
            }
            let expected_manifest_gen = shard_meta.as_ref().map(|r| r.manifest_gen).unwrap_or(0);
            let next_gen = expected_manifest_gen.saturating_add(1);
            let chunk_id = Self::shard_manifest_chunk_id(shard_id, self.node_id, next_gen)?;

            let (bytes, rebased_manifest, eff_size_bytes) = {
                let Some(shard) = self.open_shards.shards.get_mut(&shard_id) else {
                    return Ok(flushed_bytes);
                };
                if attempt == 0 {
                    let manifest_bytes = shard
                        .db
                        .engine
                        .manifest_bytes()
                        .map_err(|e| format!("encode shard {shard_id} LsmManifest: {e}"))?;
                    (manifest_bytes, None, size_bytes)
                } else {
                    let win_cid = shard_meta.as_ref().map(|r| r.manifest_chunk_id).unwrap_or(0);
                    let mut base = if win_cid != 0 {
                        match self.cluster_store.get_chunk(win_cid)? {
                            Some(raw) => LsmManifest::decode(&raw).map_err(|e| {
                                format!("decode shard {shard_id} winning LsmManifest: {e}")
                            })?,
                            None => {
                                return Err(format!(
                                    "shard {shard_id} winning manifest chunk {win_cid:#x} missing during flush rebase"
                                ));
                            }
                        }
                    } else {
                        let num_levels = shard
                            .db
                            .engine
                            .with_lsm(|l| l.config().num_levels)
                            .unwrap_or(4)
                            .max(1);
                        LsmManifest::new(num_levels)
                    };
                    for cf_id in &shard.uncommitted_dropped_cfs {
                        base.drop_cf(*cf_id);
                    }
                    let mut present: std::collections::HashSet<u128> =
                        base.all_live_chunk_ids_128().into_iter().collect();
                    for (cf_id, meta) in &shard.uncommitted_ssts {
                        if shard.uncommitted_dropped_cfs.contains(cf_id) {
                            continue;
                        }
                        let cid = meta.chunk_id_128();
                        if present.insert(cid) {
                            base.cf_levels_mut(*cf_id, 1)[0].push(meta.clone());
                        }
                    }
                    base.wal_checkpoint_lsn = base.wal_checkpoint_lsn.max(checkpoint_lsn);
                    let encoded = base.encode();
                    let sz = base
                        .iter_all_ssts()
                        .map(|m| m.size_bytes)
                        .fold(0u64, u64::saturating_add)
                        .max(size_bytes);
                    (encoded, Some(base), sz)
                }
            };

            self.cluster_store.put_chunk(chunk_id, bytes)?;
            if let Some(epoch) = expected_epoch {
                let updated = match self.shard_zero.update_shard_manifest_fenced(
                    shard_id,
                    self.node_id,
                    epoch,
                    expected_manifest_gen,
                    chunk_id,
                    eff_size_bytes,
                ) {
                    Ok(ok) => ok,
                    Err(e) => {
                        let _ = self.cluster_store.delete_chunk(chunk_id);
                        return Err(e);
                    }
                };
                if !updated {
                    let _ = self.cluster_store.delete_chunk(chunk_id);
                    last_err = Some(format!(
                        "shard {shard_id} manifest update fenced out (node {} epoch {epoch})",
                        self.node_id
                    ));
                    continue;
                }
            }

            if let Some(shard) = self.open_shards.shards.get_mut(&shard_id) {
                if let Some(manifest) = rebased_manifest {
                    shard
                        .db
                        .engine
                        .replace_manifest_preserve_memtables(manifest)
                        .map_err(|e| e.to_string())?;
                    shard.recompute_approx_bytes();
                }
                shard.uncommitted_ssts.clear();
                shard.uncommitted_dropped_cfs.clear();
                let _ = shard.wal_sink.seal_active_segment();
                shard.dirty = false;
            }
            let _ = self.bg_tx.push(BgJob::ShardFlushed {
                shard_id,
                manifest_chunk_id: chunk_id,
                size_bytes: eff_size_bytes,
            });
            return Ok(flushed_bytes);
        }
        Err(last_err.unwrap_or_else(|| {
            format!(
                "shard {shard_id} manifest update exceeded CAS rebase retries (node {})",
                self.node_id
            )
        }))
    }

    pub(super) fn ensure_shard_open(
        &mut self,
        shard_id: u64,
        group_id: u64,
    ) -> Result<&mut ShardState, String> {
        self.ensure_shard_open_ex(shard_id, group_id, None)
    }

    pub(super) fn ensure_shard_open_ex(
        &mut self,
        shard_id: u64,
        group_id: u64,
        exclude_gddl_from: Option<u64>,
    ) -> Result<&mut ShardState, String> {
        if self.open_shards.contains(shard_id) {
            return Ok(self.open_shards.get_mut(shard_id).expect("shard open"));
        }
        while let Some(victim_id) = self.open_shards.pick_victim(shard_id) {
            self.flush_shard(victim_id)?;
            let _ = self.open_shards.remove(victim_id);
        }

        let shard_rec = self.shard_zero.get_shard(shard_id);
        let manifest_cid = shard_rec.as_ref().map(|r| r.manifest_chunk_id).unwrap_or(0);
        let log_manifest_cid = shard_rec
            .as_ref()
            .map(|r| r.log_manifest_chunk_id)
            .filter(|&c| c != 0)
            .or_else(|| {
                self.shard_zero
                    .log_manifest_store()
                    .get(shard_id)
                    .map(|p| p.chunk_id)
            })
            .unwrap_or(0);

        let mut shard = ShardState::open_new(
            shard_id,
            group_id,
            self.pool_id,
            self.node_id,
            self.lease_status.epoch(),
            self.max_wal_segment_bytes,
            self.lsm_config(),
            self.dedupe_ring_cap,
            Arc::clone(&self.cluster_store),
            self.shard_zero.clone(),
        )?;

        // Attach this lane's shared LaneBlockCache before any manifest install or reads.
        let shared_bc = self.block_cache.clone();
        let _ = shard
            .db
            .engine
            .with_lsm_mut_no_bump(|lsm| lsm.set_shared_block_cache(shared_bc));

        // 1. Install binary LsmManifest if present.
        let mut checkpoint_lsn = 0u64;
        if manifest_cid != 0 {
            let bytes = self
                .cluster_store
                .get_chunk(manifest_cid)?
                .ok_or_else(|| {
                    format!(
                        "DataCorruption: missing shard {shard_id} LsmManifest chunk {manifest_cid}"
                    )
                })?;
            let manifest = LsmManifest::decode(&bytes)
                .map_err(|e| format!("decode shard {shard_id} LsmManifest: {e}"))?;
            checkpoint_lsn = manifest.wal_checkpoint_lsn;
            shard.next_lsn = shard.next_lsn.max(checkpoint_lsn.saturating_add(1));
            shard
                .db
                .engine
                .install_manifest(manifest)
                .map_err(|e| e.to_string())?;
            // Re-attach shared LaneBlockCache after install_manifest replaces LsmEngine.
            let shared_bc = self.block_cache.clone();
            let _ = shard
                .db
                .engine
                .with_lsm_mut_no_bump(|lsm| lsm.set_shared_block_cache(shared_bc));
        }

        // 2. Load morze-log manifest and replay all segments with records >= checkpoint_lsn.
        if log_manifest_cid != 0 {
            let lm_bytes = self
                .cluster_store
                .get_chunk(log_manifest_cid)?
                .ok_or_else(|| {
                    format!(
                        "DataCorruption: missing shard {shard_id} LogManifest chunk {log_manifest_cid}"
                    )
                })?;
            let log_manifest = decode_log_manifest(&lm_bytes)
                .map_err(|e| format!("decode shard {shard_id} LogManifest: {e}"))?;
            let mut frames: Vec<Vec<u8>> = Vec::new();
            let mut next_log_lsn = log_manifest.trimmed_lsn.max(1);
            let seg_count = log_manifest.segments.len();
            for (seg_idx, seg) in log_manifest.segments.iter().enumerate() {
                let is_tail = seg_idx + 1 == seg_count;
                match self.cluster_store.get_chunk(seg.chunk_id)? {
                    Some(seg_bytes) => {
                        let (recs, valid_len) = decode_log_stream(&seg_bytes);
                        if (seg.sealed || !is_tail) && valid_len != seg_bytes.len() {
                            return Err(format!(
                                "DataCorruption: truncated or corrupt sealed WAL segment {} for shard {shard_id} (valid_len={valid_len}, byte_len={})",
                                seg.chunk_id,
                                seg_bytes.len()
                            ));
                        }
                        for rec in recs {
                            next_log_lsn = next_log_lsn.max(rec.lsn.saturating_add(1));
                            frames.push(rec.payload);
                        }
                    }
                    None => {
                        if seg.byte_len > 0 || seg.end_lsn.is_some() {
                            return Err(format!(
                                "DataCorruption: missing shard {shard_id} WAL segment chunk {} (byte_len={}, end_lsn={:?})",
                                seg.chunk_id, seg.byte_len, seg.end_lsn
                            ));
                        }
                    }
                }
            }
                if !frames.is_empty() {
                    let frame_refs: Vec<&[u8]> = frames.iter().map(|f| f.as_slice()).collect();
                    let (summary, dedupe_entries) = shard
                        .db
                        .engine
                        .replay_wal_with_dedupe(&frame_refs, checkpoint_lsn, true)
                        .map_err(|e| format!("replay wal shard {shard_id}: {e}"))?;
                    shard.next_lsn = shard.next_lsn.max(summary.last_tx_seq.saturating_add(1));
                    for entry in dedupe_entries {
                        let resp = match entry.response_kind {
                            RESP_EXEC_BATCH => RpcResponse::ExecBatch {
                                results: Vec::new(),
                                tx_seq: entry.tx_seq,
                            },
                            RESP_TX_COMMIT => RpcResponse::TxCommit {
                                committed_seq: entry.tx_seq,
                            },
                            RESP_DDL => RpcResponse::Ddl {
                                schema_version: entry.rows_affected,
                            },
                            _ => RpcResponse::Exec {
                                rows_affected: entry.rows_affected,
                                last_insert_rowid: 0,
                            },
                        };
                        shard.dedupe.insert(entry.request_id, resp);
                    }
                    // Also rehydrate DedupeRing headers for frames already captured in
                    // SST checkpoints (tx_seq <= checkpoint_lsn) without re-applying LSM ops.
                    for frame in &frames {
                        if let Ok(batch) = decode_batch_ref(frame) {
                            shard.next_lsn = shard.next_lsn.max(batch.tx_seq.saturating_add(1));
                            if batch.request_id != 0 {
                                let resp = match batch.response_kind {
                                    RESP_EXEC_BATCH => RpcResponse::ExecBatch {
                                        results: Vec::new(),
                                        tx_seq: batch.tx_seq,
                                    },
                                    RESP_TX_COMMIT => RpcResponse::TxCommit {
                                        committed_seq: batch.tx_seq,
                                    },
                                    RESP_DDL => RpcResponse::Ddl {
                                        schema_version: batch.rows_affected,
                                    },
                                    _ => RpcResponse::Exec {
                                        rows_affected: batch.rows_affected,
                                        last_insert_rowid: 0,
                                    },
                                };
                                shard.dedupe.insert(batch.request_id, resp);
                            }
                        }
                    }
                }
                let lm_gen = self
                    .shard_zero
                    .log_manifest_store()
                    .get(shard_id)
                    .map(|p| p.generation)
                    .unwrap_or(1);
                // Mark restored segments sealed only after sealing succeeds on the store.
                let mut restored_manifest = log_manifest;
                for seg in &mut restored_manifest.segments {
                    if !seg.sealed {
                        let sealed_len = self
                            .cluster_store
                            .seal_chunk_opt(seg.chunk_id, self.lease_status.epoch().max(1))?
                            .unwrap_or(seg.byte_len);
                        seg.byte_len = sealed_len;
                        seg.sealed = true;
                    }
                }
                let synced_lsn = shard.next_lsn.max(next_log_lsn);
                shard
                    .wal_sink
                    .restore_manifest(restored_manifest, lm_gen, log_manifest_cid, synced_lsn);
        }

        // 3. Rebuild sqlite_schema, Catalog, watermarks, outbox ring, pins, LSN from SYS_META_CF_ID.
        shard.sync_meta_from_lsm()?;
        // 4. Catch up any group DDLs added to ShardZero while this shard was closed.
        shard.catch_up_group_ddls(&self.shard_zero, exclude_gddl_from)?;
        // 5. Wire live TableMeta::to_binding mappings onto turso_core rootpages.
        sync_table_bindings(&mut shard)?;
        shard.recompute_approx_bytes();
        self.committed_seq = self.committed_seq.max(shard.next_lsn);

        self.open_shards.insert(shard);
        Ok(self.open_shards.get_mut(shard_id).expect("just inserted"))
    }

    fn pick_largest_dirty_unlocked_shard(&self) -> Option<u64> {
        self.open_shards
            .shards
            .iter()
            .filter(|(_, s)| s.dirty && !s.lock.locked)
            .max_by_key(|(_, s)| s.estimate_memtable_bytes())
            .map(|(&sid, _)| sid)
    }

    pub(super) fn enforce_memtable_budget_inner(&mut self) -> Result<Option<u64>, String> {
        if self.open_shards.total_memtable_bytes() <= self.memtable_budget_bytes {
            return Ok(None);
        }
        let Some(victim_sid) = self.pick_largest_dirty_unlocked_shard() else {
            return Ok(None);
        };
        self.flush_shard(victim_sid)?;
        let _ = self.bg_tx.push(BgJob::Compact {
            shard_id: victim_sid,
            cf_id: None,
            force_rewrite_clamped: false,
        });
        Ok(Some(victim_sid))
    }

    pub(super) fn apply_reload_manifest(
        &mut self,
        shard_id: u64,
        manifest_chunk_id: u128,
        manifest_gen: u64,
    ) -> Result<(), String> {
        if let Some(rec) = self.shard_zero.get_shard(shard_id) {
            if rec.manifest_gen > manifest_gen {
                return Ok(());
            }
        }
        let Some(shard) = self.open_shards.shards.get_mut(&shard_id) else {
            return Ok(());
        };
        if shard.lock.locked {
            let replace = match shard.pending_reload {
                Some((_, existing_gen)) => manifest_gen >= existing_gen,
                None => true,
            };
            if replace {
                shard.pending_reload = Some((manifest_chunk_id, manifest_gen));
            }
            return Ok(());
        }
        let Some(bytes) = self.cluster_store.get_chunk(manifest_chunk_id)? else {
            return Ok(());
        };
        let mut manifest = LsmManifest::decode(&bytes)
            .map_err(|e| format!("decode shard {shard_id} LsmManifest: {e}"))?;
        let local_checkpoint_lsn = shard
            .db
            .engine
            .with_lsm(|lsm| lsm.manifest().wal_checkpoint_lsn)
            .unwrap_or(0);
        for cf_id in &shard.uncommitted_dropped_cfs {
            manifest.drop_cf(*cf_id);
        }
        if !shard.uncommitted_ssts.is_empty() {
            let mut present: std::collections::HashSet<u128> =
                manifest.all_live_chunk_ids_128().into_iter().collect();
            for (cf_id, meta) in &shard.uncommitted_ssts {
                if shard.uncommitted_dropped_cfs.contains(cf_id) {
                    continue;
                }
                if present.insert(meta.chunk_id_128()) {
                    manifest.cf_levels_mut(*cf_id, 1)[0].push(meta.clone());
                }
            }
        }
        manifest.wal_checkpoint_lsn = manifest.wal_checkpoint_lsn.max(local_checkpoint_lsn);
        let checkpoint_lsn = manifest.wal_checkpoint_lsn;
        shard
            .db
            .engine
            .replace_manifest_preserve_memtables(manifest)
            .map_err(|e| e.to_string())?;
        shard.next_lsn = shard.next_lsn.max(checkpoint_lsn.saturating_add(1));
        shard.recompute_approx_bytes();
        sync_table_bindings(shard)?;
        Ok(())
    }

    pub(super) fn maybe_hint_bg(&mut self, shard_id: u64) {
        if let Err(e) = self.enforce_memtable_budget_inner() {
            self.logger.warn(
                self.cached_ts_us,
                TAG_COMPACT,
                0,
                shard_id,
                ErrorCode::IoError as i64,
                0,
                &format!("memtable budget flush failed: {e}"),
            );
        }
        if let Some(shard) = self.open_shards.shards.get(&shard_id) {
            if should_auto_split(shard.approx_bytes, self.split_threshold_bytes) {
                let _ = self.bg_tx.push(BgJob::AutoSplit {
                    shard_id,
                    size_bytes: shard.approx_bytes,
                });
            }
        }
    }

    pub(super) fn sync_sys_table_groups_on_shard0(&mut self) -> Result<(), String> {
        let groups = self.shard_zero.table_groups();
        let shard0 = self.ensure_shard_open(0, 0)?;
        for g in groups {
            let mut sql = String::from(
                "INSERT INTO sys_table_groups \
                 (group_id, group_name, shard_strategy, ddl_sql, schema_version, created_at_ms) \
                 VALUES (",
            );
            sql.push_str(&g.group_id.to_string());
            sql.push_str(", ");
            append_sql_literal(&mut sql, &SqlValue::Text(g.group_name));
            sql.push_str(", ");
            append_sql_literal(&mut sql, &SqlValue::Text(g.shard_strategy));
            sql.push_str(", ");
            append_sql_literal(&mut sql, &SqlValue::Text(g.ddl_sql));
            sql.push_str(", ");
            sql.push_str(&g.schema_version.to_string());
            sql.push_str(", ");
            sql.push_str(&g.created_at_ms.to_string());
            sql.push_str(
                ") ON CONFLICT(group_name) DO UPDATE SET \
                 shard_strategy = excluded.shard_strategy, \
                 ddl_sql = excluded.ddl_sql, \
                 schema_version = excluded.schema_version",
            );
            shard0.db.execute(&sql).map_err(|e| e.to_string())?;
        }
        Ok(())
    }
}
