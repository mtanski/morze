//! Administrative, session auth, DDL (including multi-lane prepare/commit/abort),
//! split, and compaction handlers for [`LaneState`].

use morze_auth::AuthError;
use morzedb_proto::{ErrorCode, RpcErrorPayload, RpcResponse};
use morzedb_sql::{
    parse_statements, validate_split_key_for_group, MorzeStmt, ShardStrategy, TableGroupMeta,
    TableMeta,
};
use morzedb_turso_lsm::RESP_DDL;
use turso_core::RowStorageEngine;

use super::shard::{encode_catalog_bytes, DedupeOutcome, ShardExecSnapshot};
use super::{
    BgJob, LaneState, PreparedDdlTx, CTR_DEDUPE_HITS, CTR_SPLITS, DEFAULT_DDL_LOCK_TTL_MS,
    SYS_META_CF_ID,
};

/// Validate that splitting a table group at `split_key` is supported by the
/// current physical key layout (allows interleaved hierarchies and composite /
/// TEXT / BLOB PKs; fails closed for hash-sharded groups with tables, secondary
/// indexes, and implicit auto-indexes).
pub(crate) fn validate_supported_split(
    group_meta: &TableGroupMeta,
    tables: &[TableMeta],
    split_key: &[u8],
) -> Result<(), String> {
    validate_split_key_for_group(group_meta, tables, split_key).map_err(|e| e.to_string())?;
    if group_meta.strategy == ShardStrategy::Hash && !tables.is_empty() {
        return Err(
            "splitting hash-sharded table groups with tables is not yet supported".to_string(),
        );
    }
    if tables
        .iter()
        .any(|t| !t.local_indexes.is_empty() || !t.auto_indexes.is_empty())
    {
        return Err(
            "splitting tables with secondary or auto indexes is not yet supported".to_string(),
        );
    }
    Ok(())
}

/// Pure read-only helper extracting `(group_name, shard_strategy, shard_key_expr)`
/// from the first `CREATE TABLE GROUP` statement in `ddl_sql`.
pub fn parse_create_table_group_ddl(ddl_sql: &str) -> Option<(String, String, String)> {
    let stmts = parse_statements(ddl_sql).ok()?;
    for stmt in &stmts {
        if let MorzeStmt::CreateTableGroup(g) = stmt {
            let strat = match g.strategy {
                ShardStrategy::Hash => "hash",
                ShardStrategy::Range => "range",
                ShardStrategy::None => "none",
            };
            return Some((g.name.clone(), strat.to_string(), ddl_sql.to_string()));
        }
    }
    None
}

impl LaneState {
    /// Register any `CREATE TABLE GROUP` statements found in `ddl_sql` inside
    /// standalone `ShardZero` (only valid in standalone mode).
    pub fn register_group_if_ddl(
        &self,
        ddl_sql: &str,
        now_ms: u64,
    ) -> Result<bool, RpcErrorPayload> {
        let Some(ref s0) = self.standalone_shard0 else {
            return Err(RpcErrorPayload {
                code: ErrorCode::IoError,
                message: "register_group_if_ddl is only supported in standalone mode".to_string(),
                latest_route_epoch: self.latest_route_epoch(),
                owner_node_id: self.node_id,
                owner_addr: self.owner_addr.clone(),
            });
        };
        let mut registered = false;
        if let Ok(stmts) = parse_statements(ddl_sql) {
            for stmt in &stmts {
                if let MorzeStmt::CreateTableGroup(g) = stmt {
                    let strat = match g.strategy {
                        ShardStrategy::Hash => "hash",
                        ShardStrategy::Range => "range",
                        ShardStrategy::None => "none",
                    };
                    let exists = s0.with(|s| s.get_table_group_by_name(&g.name).is_some());
                    if !exists {
                        if let Err(e) = s0.with_mut(|s| {
                            s.register_table_group(
                                g.name.clone(),
                                strat,
                                ddl_sql.to_string(),
                                now_ms,
                            )
                        }) {
                            return Err(RpcErrorPayload {
                                code: ErrorCode::SqlError,
                                message: e.to_string(),
                                latest_route_epoch: self.latest_route_epoch(),
                                owner_node_id: self.node_id,
                                owner_addr: self.owner_addr.clone(),
                            });
                        }
                        registered = true;
                    }
                }
            }
        }
        Ok(registered)
    }

    /// Return all active shard IDs of `group_name` owned by `lane_idx` on this node.
    pub fn active_group_shards_on_lane(&self, group_name: &str, lane_idx: usize) -> Vec<u64> {
        let Some(gid) = self
            .get_table_group_by_name(group_name)
            .map(|g| g.group_id)
        else {
            return Vec::new();
        };
        self.shards_in_group(gid)
            .into_iter()
            .filter_map(|rec| {
                if rec.state == "active"
                    && rec.owner_node_id == self.node_id
                    && rec.effective_lane(self.lanes) == lane_idx
                {
                    Some(rec.shard_id)
                } else {
                    None
                }
            })
            .collect()
    }

    /// Return `true` if `group_name` has any active shard owned by a node other
    /// than `self.node_id` (used to fail closed instead of applying partial local DDL).
    pub fn has_remote_active_shards(&self, group_name: &str) -> bool {
        let Some(gid) = self
            .get_table_group_by_name(group_name)
            .map(|g| g.group_id)
        else {
            return false;
        };
        self.shards_in_group(gid)
            .into_iter()
            .any(|rec| rec.state == "active" && rec.owner_node_id != self.node_id)
    }

    /// Return sorted unique lane indices on this node owning active shards in `group_name`.
    pub fn active_group_lanes(&self, group_name: &str) -> Vec<usize> {
        let Some(gid) = self
            .get_table_group_by_name(group_name)
            .map(|g| g.group_id)
        else {
            return Vec::new();
        };
        let mut lanes = std::collections::BTreeSet::new();
        for rec in self.shards_in_group(gid) {
            if rec.state == "active" && rec.owner_node_id == self.node_id {
                lanes.insert(rec.effective_lane(self.lanes));
            }
        }
        lanes.into_iter().collect()
    }

    /// Drain buffered WAL frames queued on `shard_id` during a commit (when using `LaneLfsBridge`).
    pub fn drain_shard_wal_frames(&self, shard_id: u64, out: &mut Vec<Vec<u8>>) {
        if let Some(sink) = self.wal_sinks.get(&shard_id) {
            sink.drain_pending_frames(out);
        }
    }

    pub(crate) fn handle_health(&self, now_ms: u64) -> RpcResponse {
        RpcResponse::Health {
            node_id: self.node_id,
            shard_count: self.shards.len() as u32,
            uptime_ms: now_ms.saturating_sub(self.started_at_ms),
            status: if self.host_lease.is_valid(now_ms) {
                "ok".to_string()
            } else {
                "lease_lost".to_string()
            },
        }
    }

    pub(crate) fn handle_hello(
        &mut self,
        peer_key: u64,
        auth_token: &[u8],
        tenant_id: &str,
        now_ms: u64,
    ) -> RpcResponse {
        match self
            .auth
            .authenticate_peer(peer_key, auth_token, tenant_id, now_ms)
        {
            Ok(session) => RpcResponse::Hello {
                authenticated: true,
                capabilities: session.action_mask() as u32,
                expires_at_ms: session.expires_at_ms().unwrap_or(0),
            },
            Err(
                e @ (AuthError::MissingCredential
                | AuthError::InvalidCredential
                | AuthError::Expired { .. }),
            ) => self.err_response(ErrorCode::Unauthenticated, e.to_string()),
            Err(e) => self.err_response(ErrorCode::PermissionDenied, e.to_string()),
        }
    }

    /// Multi-lane DDL phase 1: validate and stage DDL across every active shard
    /// of `group_name` owned by this lane without committing until `commit_ddl`.
    pub fn prepare_ddl(
        &mut self,
        client_instance_id: u64,
        request_id: u64,
        group_name: &str,
        ddl_sql: &str,
        now_ms: u64,
    ) -> Result<u64, RpcErrorPayload> {
        let tx_key = (client_instance_id, request_id);
        let latest_epoch = self.latest_route_epoch();
        let node_id = self.node_id;
        let owner_addr = self.owner_addr.clone();
        let make_err = |code: ErrorCode, msg: String| RpcErrorPayload {
            code,
            message: msg,
            latest_route_epoch: latest_epoch,
            owner_node_id: node_id,
            owner_addr: owner_addr.clone(),
        };

        match self.ddl_dedupe.get(client_instance_id, request_id) {
            Some(DedupeOutcome::Ddl { schema_version }) => {
                if let Some(m) = self.metrics.as_mut() {
                    m.inc_counter_id(CTR_DEDUPE_HITS);
                }
                return Ok(*schema_version);
            }
            Some(_) => {
                return Err(make_err(
                    ErrorCode::InvalidArgument,
                    "idempotency key already used for a different RPC operation".to_string(),
                ));
            }
            None => {}
        }
        if let Some(existing) = self.prepared_ddls.get(&tx_key) {
            if existing.group_name.eq_ignore_ascii_case(group_name) && existing.ddl_sql == ddl_sql {
                return Ok(existing.schema_version);
            }
            return Err(make_err(
                ErrorCode::InvalidArgument,
                "idempotency key already prepared with different DDL statement".to_string(),
            ));
        }

        let stmts =
            parse_statements(ddl_sql).map_err(|e| make_err(ErrorCode::InvalidArgument, e.to_string()))?;
        if stmts.is_empty() {
            return Err(make_err(
                ErrorCode::InvalidArgument,
                "empty DDL statement".to_string(),
            ));
        }

        if self.has_remote_active_shards(group_name) {
            return Err(make_err(
                ErrorCode::NotOwner,
                format!(
                    "table group '{group_name}' has active shards on remote nodes; refusing partial local DDL"
                ),
            ));
        }

        let group_id = self
            .get_table_group_by_name(group_name)
            .map(|g| g.group_id);

        let target_shard_ids: Vec<u64> = match group_id {
            Some(gid) => self
                .shards_in_group(gid)
                .into_iter()
                .filter_map(|rec| {
                    if rec.state == "active"
                        && rec.owner_node_id == self.node_id
                        && rec.effective_lane(self.lanes) == self.lane_idx
                    {
                        Some(rec.shard_id)
                    } else {
                        None
                    }
                })
                .collect(),
            None => Vec::new(),
        };

        let mut snapshots: Vec<(u64, ShardExecSnapshot)> = Vec::new();
        let mut schema_version = 1u64;
        let lock_tx_id = self.txs.alloc_tx_id();
        let expires_at_ms = now_ms.saturating_add(DEFAULT_DDL_LOCK_TTL_MS);

        for sid in target_shard_ids {
            if let Err(err) = self.ensure_shard_open(sid, now_ms) {
                self.rollback_prepared_snapshots(&snapshots, lock_tx_id, now_ms);
                return Err(err);
            }
            let _ = self.reap_shard_if_expired(sid, now_ms);
            let Some(shard) = self.shards.get_mut(sid) else {
                self.rollback_prepared_snapshots(&snapshots, lock_tx_id, now_ms);
                return Err(make_err(ErrorCode::IoError, format!("shard {sid} missing")));
            };
            if shard.flush_in_flight
                || shard.compact_in_flight
                || shard.splitting
                || shard.pending_wal_commit
                || shard.mutating_fiber_in_flight
                || shard.active_query_readers > 0
            {
                self.rollback_prepared_snapshots(&snapshots, lock_tx_id, now_ms);
                return Err(make_err(
                    ErrorCode::Overloaded,
                    format!("shard {sid} has a conflicting operation in flight"),
                ));
            }
            if let Some(reason) = shard.wal_poisoned.clone() {
                self.rollback_prepared_snapshots(&snapshots, lock_tx_id, now_ms);
                return Err(make_err(
                    ErrorCode::IoError,
                    format!("shard {sid} WAL poisoned: {reason}"),
                ));
            }
            if let Err(holder) = shard.lock.try_acquire(lock_tx_id, expires_at_ms, now_ms) {
                self.rollback_prepared_snapshots(&snapshots, lock_tx_id, now_ms);
                return Err(make_err(
                    ErrorCode::Overloaded,
                    format!("shard {sid} locked by transaction {holder}"),
                ));
            }
            let snap = shard.snapshot_exec_state();
            if let Err(e) = shard.db.execute("BEGIN") {
                shard.lock.release(lock_tx_id);
                let _ = shard.apply_pending_reload(now_ms);
                self.rollback_prepared_snapshots(&snapshots, lock_tx_id, now_ms);
                return Err(make_err(ErrorCode::SqlError, format!("BEGIN failed: {e}")));
            }
            let mut apply_err: Option<String> = None;
            for stmt in &stmts {
                match stmt {
                    MorzeStmt::CreateTableGroup(g) => {
                        if let Err(e) = shard.catalog.create_table_group(&g.name, g.strategy) {
                            apply_err = Some(e.to_string());
                            break;
                        }
                    }
                    MorzeStmt::CreateTable(ct) => {
                        if shard.has_ddl_log(&ct.normalized_sqlite_ddl)
                            && shard.catalog.find_table(&ct.name).is_some()
                        {
                            continue;
                        }
                        if let Some(ref parent_name) = ct.interleave_parent {
                            let parent_not_inlined = shard
                                .catalog
                                .find_table(parent_name)
                                .is_some_and(|(_, p)| !p.inlined);
                            if parent_not_inlined {
                                let q_parent = morzedb_sql::quote_ident(parent_name);
                                let check_sql = format!("SELECT 1 FROM {q_parent} LIMIT 1");
                                match shard.db.query_rows(&check_sql) {
                                    Ok(rows) if !rows.is_empty() => {
                                        apply_err = Some(format!(
                                            "cannot interleave table '{}' in non-empty parent '{}' that was not already inlined",
                                            ct.name, parent_name
                                        ));
                                        break;
                                    }
                                    Ok(_) => {}
                                    Err(e) => {
                                        apply_err = Some(format!(
                                            "failed to check parent table '{parent_name}' emptiness before interleaving: {e}"
                                        ));
                                        break;
                                    }
                                }
                            }
                        }
                        let meta = match shard.catalog.create_table(ct) {
                            Ok(m) => m,
                            Err(e) => {
                                apply_err = Some(e.to_string());
                                break;
                            }
                        };
                        if let Err(e) = shard.db.execute(&ct.normalized_sqlite_ddl) {
                            apply_err = Some(e.to_string());
                            break;
                        }
                        if let Err(e) =
                            super::open::sync_table_bindings(&shard.db, &mut shard.catalog)
                        {
                            apply_err = Some(e);
                            break;
                        }
                        shard.record_ddl_log(ct.normalized_sqlite_ddl.clone());
                        shard.unmark_uncommitted_dropped_cf(meta.cf_id);
                    }
                    MorzeStmt::DropTable(dt) => {
                        let q = morzedb_sql::quote_ident(&dt.name);
                        let drop_sql = if dt.if_exists {
                            format!("DROP TABLE IF EXISTS {q}")
                        } else {
                            format!("DROP TABLE {q}")
                        };
                        if shard.has_ddl_log(&drop_sql)
                            && shard.catalog.find_table(&dt.name).is_none()
                        {
                            continue;
                        }
                        if let Err(e) = shard.db.execute(&drop_sql) {
                            apply_err = Some(e.to_string());
                            break;
                        }
                        if let Some((g, _)) = shard.catalog.find_table(&dt.name) {
                            let g = g.to_string();
                            match shard.catalog.drop_table(&g, &dt.name) {
                                Ok(removed) => {
                                    if !shard.catalog.is_cf_inlined(&g, removed.cf_id) {
                                        shard.mark_uncommitted_dropped_cf(removed.cf_id);
                                    }
                                    shard.record_ddl_log(drop_sql);
                                }
                                Err(e) => {
                                    apply_err = Some(e.to_string());
                                    break;
                                }
                            }
                        } else if !dt.if_exists {
                            apply_err = Some(format!("unknown table '{}'", dt.name));
                            break;
                        }
                        if let Err(e) =
                            super::open::sync_table_bindings(&shard.db, &mut shard.catalog)
                        {
                            apply_err = Some(e);
                            break;
                        }
                    }
                    MorzeStmt::TruncateTable(tt) => {
                        if let Err(e) = super::handlers_sql::truncate_table_in_tx(shard, &tt.name) {
                            apply_err = Some(e);
                            break;
                        }
                    }
                    MorzeStmt::Sql(s) => {
                        if shard.has_ddl_log(s) {
                            continue;
                        }
                        let idx_ddl = super::handlers_sql::prepare_index_ddl_binding(shard, s);
                        if let Some((_, Some((_, _, ref binding)))) = idx_ddl {
                            shard.db.engine.set_pending_index_binding(Some(binding.clone()));
                        }
                        let exec_res = shard.db.execute(s);
                        shard.db.engine.set_pending_index_binding(None);
                        if let Err(e) = exec_res {
                            apply_err = Some(e.to_string());
                            break;
                        }
                        if let Some((parsed, info)) = idx_ddl {
                            if let Err(e) =
                                super::handlers_sql::apply_index_ddl_catalog(shard, parsed, info, s)
                            {
                                apply_err = Some(e);
                                break;
                            }
                        }
                        if let Err(e) =
                            super::open::sync_table_bindings(&shard.db, &mut shard.catalog)
                        {
                            apply_err = Some(e);
                            break;
                        }
                        shard.record_ddl_log(s.clone());
                    }
                    other => {
                        apply_err = Some(format!("unsupported DDL statement: {other:?}"));
                        break;
                    }
                }
            }
            if let Some(msg) = apply_err {
                if self.rollback_shard_with_snap_or_evict(sid, now_ms, true, Some(snap), true) {
                    if let Some(shard) = self.shards.get_mut(sid) {
                        shard.lock.release(lock_tx_id);
                        let _ = shard.apply_pending_reload(now_ms);
                    }
                }
                self.shards.refresh_shard_memtable_bytes(sid);
                self.rollback_prepared_snapshots(&snapshots, lock_tx_id, now_ms);
                return Err(make_err(ErrorCode::SqlError, msg));
            }
            if let Some(grp) = shard.catalog.get_group(group_name) {
                schema_version = schema_version.max(grp.schema_version);
            }
            snapshots.push((sid, snap));
        }

        self.prepared_ddls.insert(
            tx_key,
            PreparedDdlTx {
                group_name: group_name.to_string(),
                ddl_sql: ddl_sql.to_string(),
                lock_tx_id,
                expires_at_ms,
                shard_snapshots: snapshots,
                schema_version,
            },
        );
        Ok(schema_version)
    }

    /// Multi-lane DDL phase 2: commit all prepared shards on this lane.
    ///
    /// If any shard loses its DDL lock or fails `COMMIT`, every remaining
    /// unprepared-for-commit shard snapshot is rolled back and unlocked cleanly.
    pub fn commit_ddl(
        &mut self,
        client_instance_id: u64,
        request_id: u64,
        now_ms: u64,
    ) -> Result<u64, RpcErrorPayload> {
        let tx_key = (client_instance_id, request_id);
        let latest_epoch = self.latest_route_epoch();
        let node_id = self.node_id;
        let owner_addr = self.owner_addr.clone();
        let make_err = |code: ErrorCode, msg: String| RpcErrorPayload {
            code,
            message: msg,
            latest_route_epoch: latest_epoch,
            owner_node_id: node_id,
            owner_addr: owner_addr.clone(),
        };
        let Some(prepared) = self.prepared_ddls.remove(&tx_key) else {
            return Err(make_err(
                ErrorCode::InvalidArgument,
                "no prepared DDL for transaction key".to_string(),
            ));
        };
        let lock_tx_id = prepared.lock_tx_id;
        let total = prepared.shard_snapshots.len();
        for idx in 0..total {
            let (sid, ref snap) = prepared.shard_snapshots[idx];
            let wal_sink = self.wal_sinks.get(&sid).cloned();
            let fail_reason = if let Some(shard) = self.shards.get_mut(sid) {
                if !shard.lock.check_owner(lock_tx_id, now_ms) {
                    Some((
                        ErrorCode::TxExpired,
                        format!("DDL lock expired or lost on shard {sid}"),
                    ))
                } else {
                    shard.db.engine.set_pending_commit_meta_with_kind(
                        client_instance_id,
                        request_id,
                        prepared.schema_version,
                        RESP_DDL,
                    );
                    if let Err(e) = shard.db.execute("COMMIT").and_then(|()| shard.db.engine.commit()) {
                        Some((ErrorCode::SqlError, format!("DDL COMMIT failed: {e}")))
                    } else {
                        if let Ok(next_seq) = shard.db.engine.next_tx_seq() {
                            shard.next_tx_seq = next_seq;
                        }
                        if let Some(ws) = wal_sink {
                            shard.wal_seg_seq = shard.wal_seg_seq.max(ws.last_seg_seq());
                        }
                        shard.dirty = true;
                        shard.lock.release(lock_tx_id);
                        let _ = shard.apply_pending_reload(now_ms);
                        None
                    }
                }
            } else {
                None
            };
            if fail_reason.is_some()
                && self.rollback_shard_with_snap_or_evict(
                    sid,
                    now_ms,
                    true,
                    Some(snap.clone()),
                    true,
                )
            {
                if let Some(shard) = self.shards.get_mut(sid) {
                    shard.lock.release(lock_tx_id);
                    let _ = shard.apply_pending_reload(now_ms);
                }
            }
            self.shards.refresh_shard_memtable_bytes(sid);
            if let Some((code, msg)) = fail_reason {
                // Roll back and unlock all remaining un-committed shards.
                if idx + 1 < total {
                    self.rollback_prepared_snapshots(
                        &prepared.shard_snapshots[idx + 1..],
                        lock_tx_id,
                        now_ms,
                    );
                }
                return Err(make_err(code, msg));
            }
        }
        Ok(prepared.schema_version)
    }

    /// Record a completed DDL in the lane's dedupe ring after durability completes.
    pub fn record_ddl_dedupe(
        &mut self,
        client_instance_id: u64,
        request_id: u64,
        schema_version: u64,
    ) {
        self.ddl_dedupe.insert(
            client_instance_id,
            request_id,
            DedupeOutcome::Ddl { schema_version },
        );
    }

    /// Multi-lane DDL abort: restore every prepared shard snapshot, release locks, and roll back.
    pub fn abort_ddl(&mut self, client_instance_id: u64, request_id: u64, now_ms: u64) {
        let tx_key = (client_instance_id, request_id);
        if let Some(prepared) = self.prepared_ddls.remove(&tx_key) {
            self.rollback_prepared_snapshots(
                &prepared.shard_snapshots,
                prepared.lock_tx_id,
                now_ms,
            );
        }
    }

    fn rollback_prepared_snapshots(
        &mut self,
        snapshots: &[(u64, ShardExecSnapshot)],
        lock_tx_id: u64,
        now_ms: u64,
    ) {
        for (sid, snap) in snapshots {
            if self.rollback_shard_with_snap_or_evict(
                *sid,
                now_ms,
                true,
                Some(snap.clone()),
                true,
            ) {
                if let Some(shard) = self.shards.get_mut(*sid) {
                    shard.lock.release(lock_tx_id);
                    let _ = shard.apply_pending_reload(now_ms);
                }
            }
            self.shards.refresh_shard_memtable_bytes(*sid);
        }
    }

    pub(crate) fn handle_ddl(
        &mut self,
        group_name: &str,
        ddl_sql: &str,
        client_instance_id: u64,
        request_id: u64,
        now_ms: u64,
    ) -> RpcResponse {
        match self.ddl_dedupe.get(client_instance_id, request_id) {
            Some(DedupeOutcome::Ddl { schema_version }) => {
                if let Some(m) = self.metrics.as_mut() {
                    m.inc_counter_id(CTR_DEDUPE_HITS);
                }
                return RpcResponse::Ddl {
                    schema_version: *schema_version,
                };
            }
            Some(_) => {
                return self.err_response(
                    ErrorCode::InvalidArgument,
                    "idempotency key already used for a different RPC operation".to_string(),
                );
            }
            None => {}
        }
        let created_group = match self.register_group_if_ddl(ddl_sql, now_ms) {
            Ok(created) => created,
            Err(err) => return RpcResponse::Error(err),
        };
        if let Err(err) =
            self.prepare_ddl(client_instance_id, request_id, group_name, ddl_sql, now_ms)
        {
            if created_group {
                if let Some(ref s0) = self.standalone_shard0 {
                    let _ = s0.with_mut(|s| s.remove_table_group_if_empty(group_name));
                }
            }
            return RpcResponse::Error(err);
        }
        match self.commit_ddl(client_instance_id, request_id, now_ms) {
            Ok(schema_version) => {
                self.record_ddl_dedupe(client_instance_id, request_id, schema_version);
                RpcResponse::Ddl { schema_version }
            }
            Err(err) => {
                self.abort_ddl(client_instance_id, request_id, now_ms);
                if created_group {
                    if let Some(ref s0) = self.standalone_shard0 {
                        let _ = s0.with_mut(|s| s.remove_table_group_if_empty(group_name));
                    }
                }
                RpcResponse::Error(err)
            }
        }
    }

    pub(crate) fn handle_split(
        &mut self,
        parent_shard_id: u64,
        split_key: &[u8],
        client_instance_id: u64,
        request_id: u64,
        now_ms: u64,
    ) -> RpcResponse {
        match self.split_dedupe.get(client_instance_id, request_id) {
            Some(DedupeOutcome::Split {
                left_shard_id,
                right_shard_id,
                route_epoch,
            }) => {
                if let Some(m) = self.metrics.as_mut() {
                    m.inc_counter_id(CTR_DEDUPE_HITS);
                }
                return RpcResponse::Split {
                    left_shard_id: *left_shard_id,
                    right_shard_id: *right_shard_id,
                    route_epoch: *route_epoch,
                };
            }
            Some(_) => {
                return self.err_response(
                    ErrorCode::InvalidArgument,
                    "idempotency key already used for a different RPC operation".to_string(),
                );
            }
            None => {}
        }
        if let Err(err) = self.ensure_shard_open(parent_shard_id, now_ms) {
            return RpcResponse::Error(err);
        }
        let _ = self.reap_shard_if_expired(parent_shard_id, now_ms);

        // Validate split key against group catalog metadata before flushing/splitting.
        {
            let Some(parent) = self.shards.get(parent_shard_id) else {
                return self.err_response(
                    ErrorCode::IoError,
                    format!("parent shard {parent_shard_id} missing"),
                );
            };
            if parent.flush_in_flight || parent.compact_in_flight || parent.splitting {
                return self.err_response(
                    ErrorCode::Overloaded,
                    format!("parent shard {parent_shard_id} has conflicting op in flight"),
                );
            }
            if parent.lock.is_held(now_ms) {
                return self.err_response(
                    ErrorCode::Overloaded,
                    format!("parent shard {parent_shard_id} locked by active transaction"),
                );
            }
            if parent.pending_reload.is_some() {
                return self.err_response(
                    ErrorCode::Overloaded,
                    format!("parent shard {parent_shard_id} has pending manifest reload"),
                );
            }
            if let Some(group_info) = self
                .table_groups_info()
                .into_iter()
                .find(|g| g.group_id == parent.group_id)
            {
                let all_tables: Vec<_> = parent
                    .catalog
                    .groups()
                    .flat_map(|g| g.tables.values().cloned())
                    .collect();
                let split_err =
                    if let Some(group_meta) = parent.catalog.get_group(&group_info.group_name) {
                        validate_supported_split(group_meta, &all_tables, split_key).err()
                    } else {
                        parent.catalog.groups().find_map(|group_meta| {
                            validate_supported_split(group_meta, &all_tables, split_key).err()
                        })
                    };
                if let Some(e) = split_err {
                    return self.err_response(ErrorCode::InvalidArgument, e);
                }
            }
        }

        // Flush parent memtables to immutable SSTs so children inherit all data via reflink.
        if let Err(e) = self.flush_shard_sync(parent_shard_id, now_ms) {
            return self.err_response(
                ErrorCode::IoError,
                format!("failed to flush parent shard {parent_shard_id} before split: {e}"),
            );
        }

        let (parent_manifest, flushed_wal_seg, flushed_tx_seq, catalog_bytes) = {
            let Some(parent) = self.shards.get(parent_shard_id) else {
                return self.err_response(
                    ErrorCode::IoError,
                    format!("parent shard {parent_shard_id} missing"),
                );
            };
            let lm = match parent.db.engine.with_lsm(|l| l.manifest().clone()) {
                Ok(m) => m,
                Err(e) => return self.err_response(ErrorCode::IoError, e.to_string()),
            };
            let cat_bytes = match encode_catalog_bytes(&parent.catalog) {
                Ok(b) => b,
                Err(e) => return self.err_response(ErrorCode::IoError, e),
            };
            (lm, parent.flushed_wal_seg, parent.flushed_tx_seq, cat_bytes)
        };

        let (Some(shard0), Some(storage)) = (
            self.standalone_shard0.as_ref().cloned(),
            self.standalone_storage.as_ref().cloned(),
        ) else {
            return self.err_response(
                ErrorCode::IoError,
                "synchronous split is only supported in standalone mode".to_string(),
            );
        };
        let left_shard_id = match shard0.with_mut(|s| s.alloc_shard_id()) {
            Ok(id) => id,
            Err(e) => return self.err_response(ErrorCode::IoError, e.to_string()),
        };
        let right_shard_id = match shard0.with_mut(|s| s.alloc_shard_id()) {
            Ok(id) => id,
            Err(e) => return self.err_response(ErrorCode::IoError, e.to_string()),
        };

        let split_report = match storage.with_mut(|st| {
            st.split_shard_files(
                parent_shard_id,
                left_shard_id,
                right_shard_id,
                &parent_manifest,
                split_key,
                flushed_wal_seg,
                flushed_tx_seq,
                catalog_bytes.clone(),
                catalog_bytes,
                None,
            )
        }) {
            Ok(r) => r,
            Err(e) => return self.err_response(ErrorCode::InvalidArgument, e.to_string()),
        };

        let (_left, _right, new_epoch) = match shard0.with_mut(|s| {
            s.apply_split(
                parent_shard_id,
                left_shard_id,
                right_shard_id,
                split_key.to_vec(),
                split_report.left_pointer.manifest_gen,
                split_report.right_pointer.manifest_gen,
            )
        }) {
            Ok(res) => res,
            Err(e) => {
                // Enqueue newly created child manifest and SST files for deferred unlink via dbnode-bg.
                let tenant = storage.with(|st| st.tenant_id().to_string());
                let mut obsolete = Vec::new();
                for (child_id, ptr) in [
                    (left_shard_id, split_report.left_pointer),
                    (right_shard_id, split_report.right_pointer),
                ] {
                    obsolete.push(crate::paths::shard_manifest_path(
                        &tenant,
                        child_id,
                        ptr.manifest_gen,
                    ));
                    for fid in &split_report.shared_file_ids {
                        obsolete.push(crate::paths::shard_sst_path(&tenant, child_id, *fid));
                    }
                }
                if !obsolete.is_empty()
                    && !self.try_enqueue_bg(BgJob::DeferredUnlink { paths: obsolete })
                {
                    if let Some(log) = self.logger.as_mut() {
                        log.warn_fields(
                            now_ms.saturating_mul(1000),
                            morze_logging::TAG_SYSTEM,
                            morze_logging::LogFields::new()
                                .shard_id(parent_shard_id)
                                .msg("dropped DeferredUnlink batch on full bg queue"),
                        );
                    }
                }
                return self.err_response(ErrorCode::InvalidArgument, e.to_string());
            }
        };

        // Immediately evict parent shard from open cache and queue obsolete files for deferred GC.
        let mut obsolete = Vec::new();
        let tenant = storage.with(|st| st.tenant_id().to_string());
        if let Some(evicted) = self.shards.remove(parent_shard_id) {
            if let Some(ptr) = evicted.manifest_ptr {
                obsolete.push(crate::paths::shard_manifest_path(
                    &tenant,
                    parent_shard_id,
                    ptr.manifest_gen,
                ));
            }
        }
        self.wal_sinks.remove(&parent_shard_id);
        if let Ok(segs) = storage.with(|st| st.wal_list_segments(parent_shard_id)) {
            for seg in segs {
                obsolete.push(seg.path);
            }
        }
        if !obsolete.is_empty() && !self.try_enqueue_bg(BgJob::DeferredUnlink { paths: obsolete }) {
            if let Some(log) = self.logger.as_mut() {
                log.warn_fields(
                    now_ms.saturating_mul(1000),
                    morze_logging::TAG_SYSTEM,
                    morze_logging::LogFields::new()
                        .shard_id(parent_shard_id)
                        .msg("dropped DeferredUnlink batch on full bg queue"),
                );
            }
        }

        self.split_dedupe.insert(
            client_instance_id,
            request_id,
            DedupeOutcome::Split {
                left_shard_id,
                right_shard_id,
                route_epoch: new_epoch,
            },
        );
        if let Some(m) = self.metrics.as_mut() {
            m.inc_counter_id(CTR_SPLITS);
        }
        RpcResponse::Split {
            left_shard_id,
            right_shard_id,
            route_epoch: new_epoch,
        }
    }

    pub(crate) fn handle_compact(
        &mut self,
        shard_id: u64,
        cf_id: Option<u32>,
        force_rewrite_clamped: bool,
        major: bool,
        now_ms: u64,
    ) -> RpcResponse {
        if let Err(err) = self.ensure_shard_open(shard_id, now_ms) {
            return RpcResponse::Error(err);
        }
        let _ = self.reap_shard_if_expired(shard_id, now_ms);
        {
            let Some(shard) = self.shards.get(shard_id) else {
                return self.err_response(ErrorCode::IoError, format!("shard {shard_id} missing"));
            };
            if shard.lock.is_held(now_ms) {
                return self.err_response(
                    ErrorCode::Overloaded,
                    format!("shard {shard_id} locked by active transaction"),
                );
            }
            if shard.flush_in_flight || shard.compact_in_flight || shard.splitting {
                return self.err_response(
                    ErrorCode::Overloaded,
                    format!("shard {shard_id} has conflicting operation in flight"),
                );
            }
            if shard.pending_reload.is_some() {
                return self.err_response(
                    ErrorCode::Overloaded,
                    format!("shard {shard_id} has pending manifest reload"),
                );
            }
            if let Some(cf) = cf_id {
                let known_in_cat = cf == 0
                    || cf == SYS_META_CF_ID
                    || shard.catalog.all_cf_ids().contains(&cf);
                let known_in_lsm = shard
                    .db
                    .engine
                    .with_lsm(|l| l.manifest().cf_levels(cf).is_some())
                    .unwrap_or(false);
                if !known_in_cat && !known_in_lsm {
                    return self.err_response(
                        ErrorCode::InvalidArgument,
                        format!("unknown column family id {cf} on shard {shard_id}"),
                    );
                }
            }
        }
        let needs_flush = self
            .shards
            .get(shard_id)
            .is_some_and(|s| s.manifest_ptr.is_none() || s.dirty);
        if needs_flush {
            if let Err(e) = self.flush_shard_sync(shard_id, now_ms) {
                return self.err_response(ErrorCode::IoError, e);
            }
        }
        let Some(shard) = self.shards.get_mut(shard_id) else {
            return self.err_response(ErrorCode::IoError, format!("shard {shard_id} missing"));
        };
        if shard.pending_reload.is_some() {
            return self.err_response(
                ErrorCode::Overloaded,
                format!("shard {shard_id} has pending manifest reload"),
            );
        }
        let Some(mut prev_ptr) = shard.manifest_ptr else {
            return RpcResponse::Compact {
                files_compacted: 0,
                bytes_rewritten: 0,
            };
        };
        let cat_bytes = match encode_catalog_bytes(&shard.catalog) {
            Ok(b) => b,
            Err(e) => return self.err_response(ErrorCode::IoError, e),
        };
        let cfs = match cf_id {
            Some(c) => vec![c],
            None => shard.all_flush_cf_ids(),
        };
        let mut files_compacted = 0u64;
        let mut bytes_rewritten = 0u64;
        let mut updated_manifest = false;
        let Some(storage) = self.standalone_storage.as_ref().cloned() else {
            return self.err_response(
                ErrorCode::IoError,
                "synchronous compaction is only supported in standalone mode".to_string(),
            );
        };
        let mut all_obsolete = Vec::new();
        for cf in cfs {
            let res = shard.db.engine.with_lsm_mut_no_bump(|lsm| {
                storage.with_mut(|st| {
                    st.run_compaction_cf(
                        shard_id,
                        lsm,
                        cf,
                        major || force_rewrite_clamped,
                        cat_bytes.clone(),
                        prev_ptr,
                        None,
                    )
                })
            });
            match res {
                Ok(Ok(Some((report, obsolete)))) => {
                    prev_ptr = report.pointer;
                    shard.manifest_ptr = Some(report.pointer);
                    updated_manifest = true;
                    files_compacted = files_compacted.saturating_add(report.files_compacted as u64);
                    bytes_rewritten = bytes_rewritten.saturating_add(report.bytes_rewritten);
                    all_obsolete.extend(obsolete);
                }
                Ok(Ok(None)) => {}
                Ok(Err(e)) => return self.err_response(ErrorCode::IoError, e.to_string()),
                Err(e) => return self.err_response(ErrorCode::IoError, e.to_string()),
            }
        }
        if !all_obsolete.is_empty()
            && !self.try_enqueue_bg(BgJob::DeferredUnlink {
                paths: all_obsolete,
            })
        {
            if let Some(log) = self.logger.as_mut() {
                log.warn_fields(
                    now_ms.saturating_mul(1000),
                    morze_logging::TAG_SYSTEM,
                    morze_logging::LogFields::new()
                        .shard_id(shard_id)
                        .msg("dropped DeferredUnlink batch on full bg queue"),
                );
            }
        }
        if updated_manifest {
            if let Some(ref s0) = self.standalone_shard0 {
                s0.with_mut(|s| {
                    let _ = s.update_shard_manifest(shard_id, prev_ptr.manifest_gen, bytes_rewritten);
                });
            }
        }
        RpcResponse::Compact {
            files_compacted,
            bytes_rewritten,
        }
    }
}
