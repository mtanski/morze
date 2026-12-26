//! Transaction savepoint, zero-copy commit, rollback, and WAL replay logic.

use turso_core::{LimboError, Result, SavepointAction};

use super::EngineState;
use crate::wal::{
    decode_batch_ref, encode_batch_borrowed, replay_frames_into_lsm_state, DedupeEntry,
    ReplaySummary, WalOpRef, RESP_EXEC,
};

impl EngineState {
    pub(crate) fn apply_savepoint(&mut self, action: SavepointAction) -> Result<()> {
        match action {
            SavepointAction::Begin(name) => {
                self.overlay.begin_savepoint(name);
            }
            SavepointAction::Release(name) => {
                if !self.overlay.release_savepoint(&name) {
                    return Err(LimboError::InternalError(format!(
                        "no such savepoint: {name}"
                    )));
                }
            }
            SavepointAction::RollbackTo(name) => {
                if !self.overlay.rollback_to_savepoint(&name) {
                    return Err(LimboError::InternalError(format!(
                        "no such savepoint: {name}"
                    )));
                }
                self.bump_epoch();
            }
            SavepointAction::BeginStmt => {
                self.overlay.begin_stmt_savepoint();
            }
            SavepointAction::ReleaseStmt => {
                if !self.overlay.release_stmt_savepoint() {
                    return Err(LimboError::InternalError(
                        "no active statement savepoint".to_string(),
                    ));
                }
            }
            SavepointAction::RollbackStmt => {
                if !self.overlay.rollback_to_stmt_savepoint() {
                    return Err(LimboError::InternalError(
                        "no active statement savepoint".to_string(),
                    ));
                }
                self.bump_epoch();
            }
        }
        Ok(())
    }

    pub(crate) fn commit_with_sink(&mut self, wal_sink: &dyn crate::store::WalSink) -> Result<()> {
        if self.overlay.is_empty() && self.pending_flags == 0 && self.pending_request_id == 0 {
            self.pending_response_kind = RESP_EXEC;
            self.pending_client_instance_id = 0;
            self.pending_rows_affected = 0;
            return Ok(());
        }
        let tx_seq = self.next_tx_seq;
        let flags = self.pending_flags;
        let response_kind = self.pending_response_kind;
        let client_instance_id = self.pending_client_instance_id;
        let request_id = self.pending_request_id;
        let rows_affected = self.pending_rows_affected;

        // Encode directly from borrowed overlay slices (zero key/value clones).
        // If `encode_batch_borrowed` or `wal_sink.append` fails, the overlay
        // remains intact and retryable.
        let frame = {
            let ops = self.overlay.collect_wal_ops_ref();
            encode_batch_borrowed(
                flags,
                response_kind,
                client_instance_id,
                request_id,
                tx_seq,
                rows_affected,
                &ops,
            )
            .map_err(|e| LimboError::InternalError(e.to_string()))?
        };
        wal_sink
            .append(&frame)
            .map_err(LimboError::InternalError)?;

        let dropped_cfs: Vec<u32> = if self.overlay.dropped_cfs().is_empty() {
            Vec::new()
        } else {
            self.overlay.dropped_cfs().iter().copied().collect()
        };
        let cleared_keys: Vec<(u32, Vec<u8>)> = if self.overlay.cleared_prefixes_all().is_empty() {
            Vec::new()
        } else {
            let mut out = Vec::new();
            for (&cf_id, prefixes) in self.overlay.cleared_prefixes_all() {
                for prefix in prefixes {
                    out.push((cf_id, prefix.clone()));
                }
            }
            out
        };

        // Move every key and value directly from the overlay into `LsmEngine`.
        self.overlay.drain_apply_to_lsm(
            tx_seq,
            &mut self.lsm,
            &mut self.cf_memtable_bytes,
            &mut self.cleared_prefixes,
        );
        for cf_id in dropped_cfs {
            self.remove_clear_gens_for_cf(cf_id);
        }
        for (cf_id, prefix) in cleared_keys {
            self.record_clear_gen(cf_id, prefix);
        }
        self.next_tx_seq = tx_seq.saturating_add(1);
        self.pending_flags = 0;
        self.pending_response_kind = RESP_EXEC;
        self.pending_client_instance_id = 0;
        self.pending_request_id = 0;
        self.pending_rows_affected = 0;
        self.bump_epoch();
        Ok(())
    }

    pub(crate) fn rollback_state(&mut self) {
        self.overlay.clear();
        self.pending_flags = 0;
        self.pending_response_kind = RESP_EXEC;
        self.pending_client_instance_id = 0;
        self.pending_request_id = 0;
        self.pending_rows_affected = 0;
        self.bump_epoch();
    }

    pub(crate) fn replay_wal_with_dedupe_state(
        &mut self,
        frames: &[&[u8]],
        checkpoint_lsn: u64,
        tolerate_corrupt_tail: bool,
    ) -> Result<(ReplaySummary, Vec<DedupeEntry>)> {
        let (summary, dedupe) = replay_frames_into_lsm_state(
            &mut self.lsm,
            frames,
            checkpoint_lsn,
            tolerate_corrupt_tail,
            &mut self.cf_memtable_bytes,
            &mut self.cleared_prefixes,
        )
        .map_err(|e| LimboError::InternalError(e.to_string()))?;
        if summary.ops_applied > 0 {
            for (idx, frame) in frames.iter().enumerate() {
                let is_last = idx + 1 == frames.len();
                let batch = match decode_batch_ref(frame) {
                    Ok(b) => b,
                    Err(_) if tolerate_corrupt_tail && is_last => break,
                    Err(e) => return Err(LimboError::InternalError(e.to_string())),
                };
                if batch.tx_seq <= checkpoint_lsn {
                    continue;
                }
                for op in batch.ops {
                    match op {
                        WalOpRef::DropCf { cf_id } => self.remove_clear_gens_for_cf(cf_id),
                        WalOpRef::ClearPrefix { cf_id, prefix } => {
                            self.record_clear_gen(cf_id, prefix.to_vec());
                        }
                        WalOpRef::Put { .. } | WalOpRef::Delete { .. } => {}
                    }
                }
            }
        }
        if summary.last_tx_seq >= self.next_tx_seq {
            self.next_tx_seq = summary.last_tx_seq.saturating_add(1);
        }
        self.bump_epoch();
        Ok((summary, dedupe))
    }
}
