//! Background outbox draining (`OutboxDrainer`) and lightweight dead-lease
//! failover watchdog for `dbnode-bg`.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::time::Duration;

use morze_lsm::{LsmConfig, LsmEngine, LsmManifest, SstMeta};
use morzedb_proto::{RpcRequest, RpcResponse};
use morzedb_turso_lsm::{
    materialize_cleared_prefixes_into_lsm, ClearedPrefixesSnapshot, SstChunkStore,
};

use crate::backend::{now_ms, CasOutcome, DbFsBackend, DbStorageError};
use crate::lane::{BgOffloadResp, BuiltFlushBatch, LaneControl};
use crate::meta_codec::RootMetaPointer;
use crate::outbox::OutboxBatchItem;
use crate::paths::{
    host_lease_prefix, root_meta_key, shard_manifest_path, shard_manifest_ptr_key, shard_sst_dir,
    shard_sst_path, SstFileId,
};
use crate::shard_storage::{LfsShardStorage, ShardSstStore};
use crate::shard_storage_codec::{ShardManifestFile, ShardManifestPtr};

use super::bg_worker::{InflightLocalOutbox, WorkerState};
use super::client::DbnodeRpcClient;

/// Flush commit metadata returned when a split fails after committing its flush.
#[derive(Debug, Clone)]
pub struct CommittedFlushInfo {
    pub shard_id: u64,
    pub pointer: ShardManifestPtr,
    pub bytes_written: u64,
    pub flushed_ssts: Vec<(u32, SstMeta)>,
    pub tombstone_ssts: Vec<(u32, SstMeta)>,
    pub lsm_manifest: LsmManifest,
    pub cleared_prefixes: ClearedPrefixesSnapshot,
    pub dropped_cfs_snapshot: BTreeSet<u32>,
    pub uncommitted_ssts_snapshot: BTreeSet<u128>,
}

struct OverlaySstStore {
    inline: HashMap<u128, Vec<u8>>,
    fallback: ShardSstStore,
}

impl SstChunkStore for OverlaySstStore {
    fn get_range(&self, chunk_id: u128, offset: u64, len: u32) -> Result<Vec<u8>, String> {
        if let Some(chunk) = self.inline.get(&chunk_id) {
            let start =
                usize::try_from(offset).map_err(|_| "chunk range offset overflow".to_string())?;
            let length =
                usize::try_from(len).map_err(|_| "chunk range length overflow".to_string())?;
            let end = start
                .checked_add(length)
                .ok_or_else(|| "chunk range overflow".to_string())?;
            if end > chunk.len() {
                return Err(format!(
                    "inline SST chunk {chunk_id} range {start}..{end} out of bounds (len {})",
                    chunk.len()
                ));
            }
            return Ok(chunk[start..end].to_vec());
        }
        self.fallback.get_range(chunk_id, offset, len)
    }

    fn put_chunk(&self, _chunk_id: u128, _data: Vec<u8>) -> Result<(), String> {
        Err("OverlaySstStore is read-only".to_string())
    }
}

/// Materialize `ClearPrefix` tombstones into new L0 SSTables strictly newer
/// (higher `sst_id`) than all SSTs in `next_manifest` and upload them to LFS.
#[allow(clippy::too_many_arguments)]
pub(super) fn materialize_and_upload_tombstones(
    storage: &mut LfsShardStorage,
    backend: &dyn DbFsBackend,
    lsm_cfg: &LsmConfig,
    tenant_id: &str,
    shard_id: u64,
    pool_id: u32,
    next_manifest: &mut LsmManifest,
    inline_ssts: HashMap<u128, Vec<u8>>,
    cleared_prefixes: &ClearedPrefixesSnapshot,
    flushed_tx_seq: u64,
    mut next_seq: u64,
    written_paths: &mut Vec<String>,
) -> Result<(Vec<(u32, SstMeta)>, u64), String> {
    if cleared_prefixes.is_empty() {
        return Ok((Vec::new(), 0));
    }
    let overlay_store = OverlaySstStore {
        inline: inline_ssts,
        fallback: storage.sst_store(shard_id),
    };
    let mut tmp_lsm = LsmEngine::open(lsm_cfg.clone(), next_manifest.clone());
    let touched_cfs = materialize_cleared_prefixes_into_lsm(
        &mut tmp_lsm,
        &overlay_store,
        cleared_prefixes,
        flushed_tx_seq,
    )?;
    let mut tombstone_ssts = Vec::with_capacity(touched_cfs.len());
    let mut bytes_written = 0u64;
    for cf_id in touched_cfs {
        tmp_lsm.freeze_memtable_cf(cf_id);
        let fid = storage
            .alloc_file_id(shard_id, pool_id, next_seq)
            .map_err(|e| e.to_string())?;
        let Some((meta, bytes)) =
            tmp_lsm.build_l0_sst_cf(cf_id, fid.chunk_lo(), fid.chunk_hi())
        else {
            continue;
        };
        let sst_path = shard_sst_path(tenant_id, shard_id, fid);
        backend.put_file(&sst_path, &bytes).map_err(|e| e.to_string())?;
        bytes_written = bytes_written.saturating_add(bytes.len() as u64);
        written_paths.push(sst_path);
        next_seq = fid.sst_seq.saturating_add(1);
        if meta.sst_id >= next_manifest.next_sst_id {
            next_manifest.next_sst_id = meta.sst_id.saturating_add(1);
        }
        let levels = next_manifest.cf_levels_mut(cf_id, lsm_cfg.num_levels);
        levels[0].push(meta.clone());
        if levels[0].len() >= 2 {
            levels[0].sort_by_key(|m| m.sst_id);
        }
        tombstone_ssts.push((cf_id, meta));
    }
    Ok((tombstone_ssts, bytes_written))
}

/// Server-level background response envelope sent from `dbnode-bg` to a lane.
#[derive(Debug, Clone)]
pub enum ServerBgResp {
    Offload(BgOffloadResp),
    SplitFailed {
        req_id: u64,
        message: String,
        committed_flush: Option<Box<CommittedFlushInfo>>,
    },
}

const OUTBOX_BATCH_SIZE: usize = 64;
const OUTBOX_RETRY_BACKOFF_MS: u64 = 50;
const REMOTE_RPC_TIMEOUT: Duration = Duration::from_secs(5);

impl WorkerState {
    pub(super) fn commit_built_flush(
        &mut self,
        batch: BuiltFlushBatch,
        trim_wal: bool,
        now: u64,
    ) -> Result<
        (
            ShardManifestPtr,
            u64,
            Vec<(u32, SstMeta)>,
            Vec<(u32, SstMeta)>,
            LsmManifest,
        ),
        String,
    > {
        let shard_id = batch.shard_id;
        self.storage
            .ensure_shard_dirs(shard_id)
            .map_err(|e| e.to_string())?;
        let pool_dir = shard_sst_dir(&self.cfg.tenant_id, shard_id, batch.pool_id);
        self.backend
            .mkdir_p(&pool_dir)
            .map_err(|e| e.to_string())?;
        if batch.pool_id != 0 {
            let _ = self.backend.set_dir_pool(&pool_dir, batch.pool_id);
        }

        let mut written_paths: Vec<String> = Vec::with_capacity(batch.ssts.len());
        let mut bytes_written = 0u64;
        let mut next_manifest = batch.base_manifest;
        let mut flushed_ssts: Vec<(u32, SstMeta)> = Vec::with_capacity(batch.ssts.len());
        let need_tombstones = !batch.cleared_prefixes.is_empty();
        let mut inline_ssts: HashMap<u128, Vec<u8>> = HashMap::new();
        let mut max_batch_seq = 0u64;

        for (cf_id, meta, bytes) in batch.ssts {
            let fid = SstFileId::from_u128(meta.chunk_id_128());
            max_batch_seq = max_batch_seq.max(fid.sst_seq);
            let sst_path = shard_sst_path(&self.cfg.tenant_id, shard_id, fid);
            if let Err(e) = self.backend.put_file(&sst_path, &bytes) {
                for p in &written_paths {
                    let _ = self.backend.unlink_and_gc(p);
                }
                return Err(e.to_string());
            }
            bytes_written = bytes_written.saturating_add(bytes.len() as u64);
            written_paths.push(sst_path);
            if need_tombstones {
                inline_ssts.insert(meta.chunk_id_128(), bytes);
            }
            if meta.sst_id >= next_manifest.next_sst_id {
                next_manifest.next_sst_id = meta.sst_id.saturating_add(1);
            }
            let levels = next_manifest.cf_levels_mut(cf_id, self.cfg.lsm.num_levels);
            levels[0].push(meta.clone());
            if levels[0].len() >= 2 {
                levels[0].sort_by_key(|m| m.sst_id);
            }
            flushed_ssts.push((cf_id, meta));
        }

        let max_manifest_seq = next_manifest
            .iter_all_ssts()
            .map(|m| SstFileId::from_u128(m.chunk_id_128()))
            .filter(|fid| fid.origin_shard_id == shard_id)
            .map(|fid| fid.sst_seq)
            .max()
            .unwrap_or(0);
        let next_seq = next_manifest
            .next_sst_id
            .max(max_batch_seq.saturating_add(1))
            .max(max_manifest_seq.saturating_add(1))
            .max(1);
        if next_manifest.next_sst_id < next_seq {
            next_manifest.next_sst_id = next_seq;
        }
        let (tombstone_ssts, tomb_bytes) = match materialize_and_upload_tombstones(
            &mut self.storage,
            self.backend.as_ref(),
            &self.cfg.lsm,
            &self.cfg.tenant_id,
            shard_id,
            batch.pool_id,
            &mut next_manifest,
            inline_ssts,
            &batch.cleared_prefixes,
            batch.flushed_tx_seq,
            next_seq,
            &mut written_paths,
        ) {
            Ok(pair) => pair,
            Err(e) => {
                for p in &written_paths {
                    let _ = self.backend.unlink_and_gc(p);
                }
                return Err(e);
            }
        };
        bytes_written = bytes_written.saturating_add(tomb_bytes);

        let mut dropped_sst_candidates: Vec<SstMeta> = Vec::new();
        if !batch.dropped_cfs_snapshot.is_empty() {
            for &cf_id in &batch.dropped_cfs_snapshot {
                if cf_id != 0 {
                    dropped_sst_candidates.extend(next_manifest.drop_cf(cf_id));
                }
            }
        }
        let dropped_obsolete_paths: Vec<String> = if dropped_sst_candidates.is_empty() {
            Vec::new()
        } else {
            let live_chunks: HashSet<u128> = next_manifest
                .iter_all_ssts()
                .map(|m| m.chunk_id_128())
                .collect();
            let mut seen = HashSet::new();
            let mut obsolete = Vec::new();
            for meta in dropped_sst_candidates {
                let cid = meta.chunk_id_128();
                if !live_chunks.contains(&cid) && seen.insert(cid) {
                    let fid = SstFileId::from_u128(cid);
                    obsolete.push(shard_sst_path(&self.cfg.tenant_id, shard_id, fid));
                }
            }
            obsolete
        };

        let next_gen = batch
            .prev_ptr
            .map(|p| p.manifest_gen)
            .unwrap_or(0)
            .saturating_add(1);
        next_manifest.manifest_gen = next_gen;
        if batch.flushed_tx_seq > next_manifest.wal_checkpoint_lsn {
            next_manifest.wal_checkpoint_lsn = batch.flushed_tx_seq;
        }
        let manifest_file = ShardManifestFile {
            manifest_gen: next_gen,
            flushed_wal_seg: batch.flushed_wal_seg,
            flushed_tx_seq: batch.flushed_tx_seq,
            lsm_manifest_bytes: next_manifest.encode(),
            catalog_bytes: batch.catalog_bytes,
        };
        let encoded = match manifest_file.encode() {
            Ok(b) => b,
            Err(e) => {
                for p in &written_paths {
                    let _ = self.backend.unlink_and_gc(p);
                }
                return Err(e.to_string());
            }
        };
        let manifest_path = shard_manifest_path(&self.cfg.tenant_id, shard_id, next_gen);
        if let Err(e) = self.backend.put_file(&manifest_path, &encoded) {
            for p in &written_paths {
                let _ = self.backend.unlink_and_gc(p);
            }
            return Err(e.to_string());
        }

        let new_ptr = ShardManifestPtr {
            manifest_gen: next_gen,
            flushed_wal_seg: batch.flushed_wal_seg,
            flushed_tx_seq: batch.flushed_tx_seq,
        };
        let new_ptr_bytes = new_ptr.encode();
        let expected_bytes = batch.prev_ptr.map(|p| p.encode());
        let ptr_key = shard_manifest_ptr_key(&self.cfg.tenant_id, shard_id);
        let fence = match self.host_fence() {
            Ok(f) => f,
            Err(e) => {
                let _ = self.backend.unlink_and_gc(&manifest_path);
                for p in &written_paths {
                    let _ = self.backend.unlink_and_gc(p);
                }
                return Err(e);
            }
        };

        match self.backend.kv_cas(
            &ptr_key,
            expected_bytes.as_ref().map(|b| b.as_slice()),
            &new_ptr_bytes,
            Some(&fence),
        ) {
            CasOutcome::Committed => {}
            CasOutcome::Rejected => {
                let _ = self.backend.unlink_and_gc(&manifest_path);
                for p in &written_paths {
                    let _ = self.backend.unlink_and_gc(p);
                }
                return Err(format!(
                    "manifest CAS rejected for shard {shard_id} gen {next_gen}"
                ));
            }
            CasOutcome::Ambiguous(msg) => {
                let confirmed = self
                    .backend
                    .kv_get(&ptr_key)
                    .ok()
                    .flatten()
                    .and_then(|raw| ShardManifestPtr::decode(&raw).ok())
                    .is_some_and(|cur| cur == new_ptr);
                if !confirmed {
                    return Err(format!(
                        "manifest CAS ambiguous for shard {shard_id} gen {next_gen}: {msg}"
                    ));
                }
            }
        }

        let commit_now = now_ms().max(now);
        if let Some(prev) = batch.prev_ptr {
            let old_path = shard_manifest_path(&self.cfg.tenant_id, shard_id, prev.manifest_gen);
            self.unlinks
                .push(old_path, commit_now, self.cfg.manifest_gc_grace_ms);
        }
        for path in dropped_obsolete_paths {
            self.unlinks
                .push(path, commit_now, self.cfg.manifest_gc_grace_ms);
        }
        if trim_wal {
            let _ = self
                .storage
                .trim_obsolete_wal_segments(shard_id, new_ptr.flushed_wal_seg);
        }
        let _ = self
            .shard0
            .update_shard_manifest(shard_id, new_ptr.manifest_gen, bytes_written);
        self.broadcast_routes();
        Ok((
            new_ptr,
            bytes_written,
            flushed_ssts,
            tombstone_ssts,
            next_manifest,
        ))
    }

    pub(super) fn tick_outbox(&mut self, now: u64) {
        let pairs = self.outbox.pending_pairs();
        for (src, dst) in pairs {
            let pair = (src, dst);
            if self.inflight_outbox_pairs.contains(&pair) {
                continue;
            }
            if self
                .outbox_pair_retry_at
                .get(&pair)
                .is_some_and(|&retry_at| now < retry_at)
            {
                continue;
            }
            let Some(target_rec) = self.shard0.get_shard(dst) else {
                self.outbox_pair_retry_at
                    .insert(pair, now.saturating_add(OUTBOX_RETRY_BACKOFF_MS));
                continue;
            };
            if target_rec.owner_node_id == self.cfg.node_id {
                let mut captured: Option<(Vec<OutboxBatchItem>, u64)> = None;
                let _ = self
                    .outbox
                    .drain_pair(src, dst, OUTBOX_BATCH_SIZE, |_, _, items| {
                        let max_seq = items.last().map(|i| i.outbox_seq).unwrap_or(0);
                        captured = Some((items, max_seq));
                        Err("deferred local dispatch".to_string())
                    });
                if let Some((items, max_seq)) = captured {
                    let req_id = self.next_local_req_id;
                    self.next_local_req_id = self.next_local_req_id.wrapping_add(1).max(1);
                    let entries = items.iter().map(OutboxBatchItem::to_proto).collect();
                    let sent_len = items.len();
                    let target_lane = (target_rec.owner_lane as usize) % self.ctrl_txs.len().max(1);
                    if self.push_ctrl(
                        target_lane,
                        LaneControl::ApplyOutbox {
                            req_id,
                            target_shard_id: dst,
                            source_shard_id: src,
                            entries,
                        },
                    ) {
                        self.inflight_outbox_pairs.insert(pair);
                        self.inflight_local_outbox.insert(
                            req_id,
                            InflightLocalOutbox {
                                src,
                                dst,
                                sent_len,
                                max_seq,
                            },
                        );
                    } else {
                        self.outbox_pair_retry_at
                            .insert(pair, now.saturating_add(OUTBOX_RETRY_BACKOFF_MS));
                    }
                }
            } else if let Ok(addr) = target_rec.owner_addr.parse::<SocketAddr>() {
                let auth_token = self.transport_auth_token.clone();
                let app_token = self
                    .cfg
                    .auth_token
                    .as_deref()
                    .map(|t| t.as_bytes().to_vec());
                let tenant_id = self.cfg.tenant_id.clone();
                if !self.remote_clients.contains_key(&addr) {
                    if let Ok(mut client) = DbnodeRpcClient::connect(addr, auth_token) {
                        let auth_ok = match app_token {
                            Some(tok) => matches!(
                                client.hello(tok, tenant_id, REMOTE_RPC_TIMEOUT),
                                Ok(RpcResponse::Hello {
                                    authenticated: true,
                                    ..
                                })
                            ),
                            None => true,
                        };
                        if auth_ok {
                            self.remote_clients.insert(addr, client);
                        }
                    }
                }
                let Some(client) = self.remote_clients.get_mut(&addr) else {
                    self.outbox_pair_retry_at
                        .insert(pair, now.saturating_add(OUTBOX_RETRY_BACKOFF_MS));
                    continue;
                };
                let mut drop_client = false;
                let res = self
                    .outbox
                    .drain_pair(src, dst, OUTBOX_BATCH_SIZE, |s, t, items| {
                        let entries = items.iter().map(OutboxBatchItem::to_proto).collect();
                        match client.call(
                            RpcRequest::OutboxApply {
                                target_shard_id: t,
                                source_shard_id: s,
                                entries,
                            },
                            REMOTE_RPC_TIMEOUT,
                        ) {
                            Ok(RpcResponse::OutboxApply { last_seq, .. }) => Ok(last_seq),
                            Ok(RpcResponse::Error(err)) => {
                                if err.code == morzedb_proto::ErrorCode::Unauthenticated {
                                    drop_client = true;
                                }
                                Err(format!("{:?}: {}", err.code, err.message))
                            }
                            Ok(other) => Err(format!("unexpected OutboxApply response: {other:?}")),
                            Err(e) => {
                                drop_client = true;
                                Err(e)
                            }
                        }
                    });
                if drop_client {
                    self.remote_clients.remove(&addr);
                }
                match res {
                    Ok(Some(_)) => {
                        self.stats
                            .outbox_acked_batches
                            .fetch_add(1, Ordering::Relaxed);
                        self.outbox_pair_retry_at.remove(&pair);
                        self.publish_outbox_pending_count(src);
                    }
                    Ok(None) => {}
                    Err(_) => {
                        self.outbox_pair_retry_at
                            .insert(pair, now.saturating_add(OUTBOX_RETRY_BACKOFF_MS));
                    }
                }
            }
        }
        self.stats
            .outbox_pending
            .store(self.outbox.total_pending(), Ordering::Relaxed);
    }

    /// Lightweight failover watchdog: checks `root_meta_ptr` and `list_leases`
    /// FIRST, and reloads `ShardZero` ONLY when a newer root pointer exists or
    /// a dead owner lease requires reassignment.
    pub(super) fn tick_failover_watchdog(&mut self, now: u64) {
        let root_key = root_meta_key(&self.cfg.tenant_id);
        let remote_gen = self
            .backend
            .kv_get(&root_key)
            .ok()
            .flatten()
            .and_then(|raw| RootMetaPointer::decode(&raw).ok())
            .map(|p| p.snapshot_gen)
            .unwrap_or(0);
        let local_gen = self.shard0.persisted_gen();
        if remote_gen > local_gen.max(self.last_seen_root_gen) {
            let lanes = self.ctrl_txs.len().max(1);
            let prev_local: Vec<(u64, usize)> = self
                .shard0
                .all_shard_ids()
                .into_iter()
                .filter_map(|sid| {
                    self.shard0.get_shard(sid).and_then(|rec| {
                        if rec.owner_node_id == self.cfg.node_id {
                            Some((rec.shard_id, rec.effective_lane(lanes)))
                        } else {
                            None
                        }
                    })
                })
                .collect();
            if let Ok(true) = self.shard0.reload_from_backend(self.backend.as_ref()) {
                for (sid, prev_lane) in prev_local {
                    if self.shard0.get_shard(sid).is_none_or(|r| {
                        r.owner_node_id != self.cfg.node_id || r.state != "active"
                    }) {
                        self.push_ctrl(
                            prev_lane,
                            LaneControl::EvictShard { shard_id: sid },
                        );
                    }
                }
                self.last_seen_root_gen = remote_gen;
                self.broadcast_routes();
                self.stats.shard0_reloads.fetch_add(1, Ordering::Relaxed);
            }
        }

        let prefix = host_lease_prefix(&self.cfg.tenant_id);
        let Ok(leases) = self.backend.list_leases(&prefix, now) else {
            return;
        };
        let mut live_owners: HashSet<u64> = HashSet::new();
        for lease in leases {
            if lease.lease_until_ms > now {
                if let Some(owner) = lease.owner {
                    live_owners.insert(owner);
                }
            }
        }

        let dead_shards: Vec<u64> = self
            .shard0
            .all_shard_ids()
            .into_iter()
            .filter(|&sid| {
                self.shard0.get_shard(sid).is_some_and(|rec| {
                    rec.state == "active"
                        && rec.owner_node_id != self.cfg.node_id
                        && !live_owners.contains(&rec.owner_node_id)
                })
            })
            .collect();
        if dead_shards.is_empty() {
            return;
        }
        if !self.host_lease_status.is_valid(now) {
            return;
        }
        let Some(s0_fence) = self.try_acquire_shard0_lease() else {
            return;
        };
        let my_epoch = self.host_lease_status.epoch();
        let my_addr = self.cfg.bind_addr.to_string();
        let lanes = self.ctrl_txs.len().max(1);
        let mut sealed_shards = Vec::with_capacity(dead_shards.len());
        for sid in dead_shards {
            let Ok(segs) = self.storage.wal_list_segments(sid) else {
                continue;
            };
            let mut all_sealed = true;
            for seg in segs {
                match self.backend.seal_file(&seg.path) {
                    Ok(()) | Err(DbStorageError::NotFound(_)) => {}
                    Err(_) => {
                        all_sealed = false;
                        break;
                    }
                }
            }
            if all_sealed {
                sealed_shards.push(sid);
            }
        }
        if sealed_shards.is_empty() {
            return;
        }
        if !self.host_lease_status.is_valid(now_ms()) {
            return;
        }
        let updates: Vec<(u64, u64, String, u16, u64)> = sealed_shards
            .into_iter()
            .map(|sid| {
                let new_lane = (sid as usize % lanes) as u16;
                (sid, self.cfg.node_id, my_addr.clone(), new_lane, my_epoch)
            })
            .collect();
        if let Ok((reassigned, ptr, superseded)) =
            self.shard0
                .persist_reassignments_durable(&updates, self.backend.as_ref(), Some(&s0_fence))
        {
            self.last_seen_root_gen = self.last_seen_root_gen.max(ptr.snapshot_gen);
            if let Some(path) = superseded {
                self.unlinks
                    .push(path, now_ms().max(now), self.cfg.manifest_gc_grace_ms);
            }
            let _ = self
                .shard0
                .sweep_orphan_snapshots(self.backend.as_ref(), &s0_fence);
            self.broadcast_routes();
            self.stats
                .failover_reassignments
                .fetch_add(reassigned as u64, Ordering::Relaxed);
        }
    }
}
