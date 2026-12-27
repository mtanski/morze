//! Interactive transaction RPC handlers (`TxBegin`, `TxStep`, `TxCommit`, `TxRollback`).

use morzedb_proto::{ErrorCode, RpcResponse, SavepointOp, SqlValue, MAX_ROWS_PER_PAGE};
use morzedb_sql::{parse_statements, quote_ident};
use morzedb_turso_lsm::RESP_TX_COMMIT;

use super::handlers_sql::{check_route_epoch, validate_dml_only_stmts};
use super::shard::{DedupeOutcome, TxEntry};
use super::sql_helpers::{execute_step_bounded, validate_savepoint_name};
use super::{LaneState, CTR_DEDUPE_HITS, CTR_EXEC_COMMITS, DEFAULT_TX_TTL_MS, MAX_TX_TTL_MS};

impl LaneState {
    pub(crate) fn handle_tx_begin(
        &mut self,
        peer_key: u64,
        shard_id: u64,
        route_epoch: u64,
        ttl_ms: u64,
        now_ms: u64,
    ) -> RpcResponse {
        if let Err(err) = self.ensure_shard_open(shard_id, now_ms) {
            return RpcResponse::Error(err);
        }
        let _ = self.reap_shard_if_expired(shard_id, now_ms);
        let owner_addr = self.owner_addr.as_str();
        let node_id = self.node_id;
        let effective_ttl = if ttl_ms == 0 {
            DEFAULT_TX_TTL_MS
        } else {
            ttl_ms.min(MAX_TX_TTL_MS)
        };
        let expires_at_ms = now_ms.saturating_add(effective_ttl);
        let tx_id = self.txs.alloc_tx_id();
        let memtable_backpressured = self.is_memtable_backpressured();

        let Some(shard) = self.shards.get_mut(shard_id) else {
            return self.err_response(ErrorCode::IoError, format!("shard {shard_id} missing"));
        };
        if let Err(r) = check_route_epoch(shard.route_epoch, route_epoch, node_id, &owner_addr) {
            return r;
        }
        if shard.pending_evict {
            return self.err_response(
                ErrorCode::NotOwner,
                format!("shard {shard_id} is being evicted"),
            );
        }
        if shard.splitting {
            return self.err_response(
                ErrorCode::ShardSplitting,
                format!("shard {shard_id} is splitting"),
            );
        }
        if let Some(reason) = shard.wal_poisoned.clone() {
            return self.err_response(
                ErrorCode::IoError,
                format!("shard {shard_id} WAL poisoned: {reason}"),
            );
        }
        if memtable_backpressured {
            return self.err_response(
                ErrorCode::Overloaded,
                "lane memtable budget exceeded; flush in progress".to_string(),
            );
        }
        if let Err(holder) = shard.lock.try_acquire(tx_id, expires_at_ms, now_ms) {
            return self.err_response(
                ErrorCode::Overloaded,
                format!("shard {shard_id} already locked by transaction {holder}"),
            );
        }
        if let Err(e) = shard.db.execute("BEGIN") {
            shard.lock.release(tx_id);
            let _ = shard.apply_pending_reload(now_ms);
            return self.err_response(ErrorCode::SqlError, format!("TxBegin failed: {e}"));
        }
        self.txs.insert(TxEntry {
            tx_id,
            shard_id,
            peer_key,
            client_instance_id: 0,
            started_at_ms: now_ms,
            expires_at_ms,
            savepoints: Vec::new(),
        });
        RpcResponse::TxBegin {
            tx_id,
            expires_at_ms,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn handle_tx_step(
        &mut self,
        peer_key: u64,
        shard_id: u64,
        tx_id: u64,
        sql: &str,
        params: &[SqlValue],
        savepoint_op: SavepointOp,
        now_ms: u64,
    ) -> RpcResponse {
        let _ = self.reap_shard_if_expired(shard_id, now_ms);
        let Some((entry_shard_id, entry_peer_key, entry_expires_at_ms)) = self
            .txs
            .get(tx_id)
            .map(|e| (e.shard_id, e.peer_key, e.expires_at_ms))
        else {
            return self.err_response(
                ErrorCode::TxExpired,
                format!("transaction {tx_id} not found or expired"),
            );
        };
        if entry_peer_key != peer_key {
            return self.err_response(
                ErrorCode::PermissionDenied,
                format!("transaction {tx_id} belongs to a different peer"),
            );
        }
        if entry_shard_id != shard_id {
            return self.err_response(
                ErrorCode::InvalidArgument,
                format!(
                    "transaction {tx_id} belongs to shard {entry_shard_id}, not {shard_id}"
                ),
            );
        }
        if now_ms >= entry_expires_at_ms {
            self.txs.remove(tx_id);
            if self
                .shards
                .get(shard_id)
                .is_some_and(|s| s.lock.owner() == Some(tx_id))
            {
                if self.rollback_shard_or_evict(shard_id, now_ms, true, false) {
                    if let Some(shard) = self.shards.get_mut(shard_id) {
                        shard.lock.release(tx_id);
                        let _ = shard.apply_pending_reload(now_ms);
                    }
                }
            }
            return self.err_response(
                ErrorCode::TxExpired,
                format!("transaction {tx_id} expired"),
            );
        }

        if !sql.trim().is_empty() {
            let parsed = match parse_statements(sql) {
                Ok(s) => s,
                Err(e) => return self.err_response(ErrorCode::InvalidArgument, e.to_string()),
            };
            if let Err((code, msg)) = validate_dml_only_stmts(&parsed, false) {
                return self.err_response(code, msg);
            }
        }

        let max_vm_steps = self.cfg.max_vm_steps;
        let resp = {
            let Some(shard) = self.shards.get_mut(shard_id) else {
                return self.err_response(ErrorCode::TxExpired, format!("shard {shard_id} closed"));
            };
            if !shard.lock.check_owner(tx_id, now_ms) {
                return self.err_response(
                    ErrorCode::TxExpired,
                    format!("transaction {tx_id} lost lock on shard {shard_id}"),
                );
            }
            match savepoint_op {
                SavepointOp::None => {}
                SavepointOp::Begin(ref name) => {
                    if let Err(e) = validate_savepoint_name(name) {
                        return self.err_response(ErrorCode::InvalidArgument, e);
                    }
                    let cmd = format!("SAVEPOINT {}", quote_ident(name));
                    if let Err(e) = shard.db.execute(&cmd) {
                        return self.err_response(ErrorCode::SqlError, e.to_string());
                    }
                    if let Some(tx) = self.txs.get_mut(tx_id) {
                        tx.savepoints.push(name.clone());
                    }
                }
                SavepointOp::Release(ref name) => {
                    if let Err(e) = validate_savepoint_name(name) {
                        return self.err_response(ErrorCode::InvalidArgument, e);
                    }
                    let cmd = format!("RELEASE SAVEPOINT {}", quote_ident(name));
                    if let Err(e) = shard.db.execute(&cmd) {
                        return self.err_response(ErrorCode::SqlError, e.to_string());
                    }
                    if let Some(tx) = self.txs.get_mut(tx_id) {
                        tx.savepoints.retain(|sp| sp != name);
                    }
                }
                SavepointOp::RollbackTo(ref name) => {
                    if let Err(e) = validate_savepoint_name(name) {
                        return self.err_response(ErrorCode::InvalidArgument, e);
                    }
                    let cmd = format!("ROLLBACK TO SAVEPOINT {}", quote_ident(name));
                    if let Err(e) = shard.db.execute(&cmd) {
                        return self.err_response(ErrorCode::SqlError, e.to_string());
                    }
                }
            }

            if sql.trim().is_empty() {
                RpcResponse::TxStep {
                    rows_affected: 0,
                    columns: Vec::new(),
                    rows: Vec::new(),
                }
            } else {
                match execute_step_bounded(&shard.db, sql, params, MAX_ROWS_PER_PAGE, max_vm_steps)
                {
                    Ok((rows_affected, _, columns, rows)) => RpcResponse::TxStep {
                        rows_affected,
                        columns,
                        rows,
                    },
                    Err(e) => self.err_response(ErrorCode::SqlError, e),
                }
            }
        };
        self.shards.refresh_shard_memtable_bytes(shard_id);
        resp
    }

    pub(crate) fn handle_tx_commit(
        &mut self,
        peer_key: u64,
        shard_id: u64,
        tx_id: u64,
        client_instance_id: u64,
        request_id: u64,
        now_ms: u64,
    ) -> RpcResponse {
        // Reopen the shard FIRST so WAL dedupe metadata is rehydrated before checking dedupe.
        if let Err(err) = self.ensure_shard_open(shard_id, now_ms) {
            return RpcResponse::Error(err);
        }
        let _ = self.reap_shard_if_expired(shard_id, now_ms);
        let wal_sink = self.wal_sinks.get(&shard_id).cloned();

        if let Some(shard) = self.shards.get(shard_id) {
            match shard.dedupe.get(client_instance_id, request_id) {
                Some(DedupeOutcome::TxCommit { committed_seq }) => {
                    let seq = *committed_seq;
                    if let Some(m) = self.metrics.as_mut() {
                        m.inc_counter_id(CTR_DEDUPE_HITS);
                    }
                    return RpcResponse::TxCommit { committed_seq: seq };
                }
                Some(_) => {
                    return self.err_response(
                        ErrorCode::InvalidArgument,
                        "idempotency key already used for a different RPC operation".to_string(),
                    );
                }
                None => {}
            }
        }

        let Some((entry_shard_id, entry_peer_key)) =
            self.txs.get(tx_id).map(|e| (e.shard_id, e.peer_key))
        else {
            return self.err_response(
                ErrorCode::TxExpired,
                format!("transaction {tx_id} not found or expired"),
            );
        };
        if entry_peer_key != peer_key {
            return self.err_response(
                ErrorCode::PermissionDenied,
                format!("transaction {tx_id} belongs to a different peer"),
            );
        }
        if entry_shard_id != shard_id {
            return self.err_response(
                ErrorCode::InvalidArgument,
                format!(
                    "transaction {tx_id} belongs to shard {entry_shard_id}, not {shard_id}"
                ),
            );
        }
        let Some(tx_entry) = self.txs.remove(tx_id) else {
            return self.err_response(
                ErrorCode::TxExpired,
                format!("transaction {tx_id} not found or expired"),
            );
        };

        let (resp, rollback_and_release) = {
            let Some(shard) = self.shards.get_mut(shard_id) else {
                return self.err_response(ErrorCode::IoError, format!("shard {shard_id} missing"));
            };
            if now_ms >= tx_entry.expires_at_ms || !shard.lock.check_owner(tx_id, now_ms) {
                let needs_rb = shard.lock.owner() == Some(tx_id);
                (
                    self.err_response(
                        ErrorCode::TxExpired,
                        format!("transaction {tx_id} expired"),
                    ),
                    needs_rb,
                )
            } else {
                shard.db.engine.set_pending_commit_meta_with_kind(
                    client_instance_id,
                    request_id,
                    0,
                    RESP_TX_COMMIT,
                );
                let commit_res = shard.db.execute("COMMIT");
                match commit_res {
                    Ok(()) => {
                        let committed_seq = shard
                            .db
                            .engine
                            .next_tx_seq()
                            .map(|n| {
                                shard.next_tx_seq = n;
                                n.saturating_sub(1)
                            })
                            .unwrap_or(shard.next_tx_seq);
                        if let Some(ws) = wal_sink {
                            shard.wal_seg_seq = shard.wal_seg_seq.max(ws.last_seg_seq());
                        }
                        shard.dirty = true;
                        shard.dedupe.insert(
                            client_instance_id,
                            request_id,
                            DedupeOutcome::TxCommit { committed_seq },
                        );
                        shard.lock.release(tx_id);
                        let _ = shard.apply_pending_reload(now_ms);
                        (RpcResponse::TxCommit { committed_seq }, false)
                    }
                    Err(e) => (
                        self.err_response(ErrorCode::SqlError, format!("TxCommit failed: {e}")),
                        true,
                    ),
                }
            }
        };

        if rollback_and_release && self.rollback_shard_or_evict(shard_id, now_ms, true, false) {
            if let Some(shard) = self.shards.get_mut(shard_id) {
                shard.lock.release(tx_id);
                let _ = shard.apply_pending_reload(now_ms);
            }
        }

        self.shards.refresh_shard_memtable_bytes(shard_id);
        if matches!(resp, RpcResponse::TxCommit { .. }) {
            if let Some(m) = self.metrics.as_mut() {
                m.inc_counter_id(CTR_EXEC_COMMITS);
            }
        }
        resp
    }

    pub(crate) fn handle_tx_rollback(
        &mut self,
        peer_key: u64,
        shard_id: u64,
        tx_id: u64,
        now_ms: u64,
    ) -> RpcResponse {
        let Some((entry_shard_id, entry_peer_key)) =
            self.txs.get(tx_id).map(|e| (e.shard_id, e.peer_key))
        else {
            // Idempotent: unknown tx_id must not touch any shard lock owned by a different tx_id.
            return RpcResponse::TxRollback;
        };
        if entry_peer_key != peer_key {
            return self.err_response(
                ErrorCode::PermissionDenied,
                format!("transaction {tx_id} belongs to a different peer"),
            );
        }
        if entry_shard_id != shard_id {
            return self.err_response(
                ErrorCode::InvalidArgument,
                format!(
                    "transaction {tx_id} belongs to shard {entry_shard_id}, not {shard_id}"
                ),
            );
        }
        let _ = self.txs.remove(tx_id);
        if self
            .shards
            .get(shard_id)
            .is_some_and(|s| s.lock.owner() == Some(tx_id))
        {
            if self.rollback_shard_or_evict(shard_id, now_ms, true, false) {
                if let Some(shard) = self.shards.get_mut(shard_id) {
                    shard.lock.release(tx_id);
                    let _ = shard.apply_pending_reload(now_ms);
                }
            }
        }
        self.shards.refresh_shard_memtable_bytes(shard_id);
        RpcResponse::TxRollback
    }
}
