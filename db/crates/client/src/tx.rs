//! Interactive transaction handle with savepoints and best-effort `Drop` rollback.

use std::time::Duration;

use morzedb_proto::{RpcRequest, SavepointOp, SqlValue};

use crate::client::MorzeDbClient;
use crate::error::DbClientError;
use crate::types::{decode_tx_commit, decode_tx_rollback, decode_tx_step, TxStepResult};

/// Short capped timeout for best-effort rollback inside `TxHandle::drop`.
const DROP_ROLLBACK_TIMEOUT: Duration = Duration::from_millis(250);

/// Active interactive transaction bound to one shard.
///
/// If dropped without calling [`Self::commit`] or [`Self::rollback`], issues a
/// best-effort `TxRollback` so the shard lock is released promptly.
pub struct TxHandle<'a> {
    client: &'a mut MorzeDbClient,
    shard_id: u64,
    tx_id: u64,
    expires_at_ms: u64,
    active: bool,
}

impl<'a> TxHandle<'a> {
    pub(crate) fn new(
        client: &'a mut MorzeDbClient,
        shard_id: u64,
        tx_id: u64,
        expires_at_ms: u64,
    ) -> Self {
        Self {
            client,
            shard_id,
            tx_id,
            expires_at_ms,
            active: true,
        }
    }

    /// Transaction identifier assigned by the owning lane.
    pub fn tx_id(&self) -> u64 {
        self.tx_id
    }

    /// Shard locked by this transaction.
    pub fn shard_id(&self) -> u64 {
        self.shard_id
    }

    /// Server-assigned expiration timestamp (Unix epoch ms).
    pub fn expires_at_ms(&self) -> u64 {
        self.expires_at_ms
    }

    /// Returns `true` if neither `commit` nor `rollback` has been called yet.
    pub fn is_active(&self) -> bool {
        self.active
    }

    /// Execute one SQL statement inside the transaction.
    pub fn step(&mut self, sql: &str, params: Vec<SqlValue>) -> Result<TxStepResult, DbClientError> {
        self.step_with_savepoint(sql, params, SavepointOp::None)
    }

    /// Execute a SQL statement combined with a [`SavepointOp`].
    pub fn step_with_savepoint(
        &mut self,
        sql: &str,
        params: Vec<SqlValue>,
        savepoint_op: SavepointOp,
    ) -> Result<TxStepResult, DbClientError> {
        if !self.active {
            return Err(DbClientError::TxExpired(format!(
                "transaction {} is no longer active",
                self.tx_id
            )));
        }
        let addr = self.client.peer_for_shard(self.shard_id)?;
        let req = RpcRequest::TxStep {
            shard_id: self.shard_id,
            tx_id: self.tx_id,
            sql: sql.to_string(),
            params,
            savepoint_op,
        };
        decode_tx_step(self.client.call_peer(addr, req, true)?)
    }

    /// Create a named savepoint inside the transaction.
    pub fn savepoint(&mut self, name: &str) -> Result<TxStepResult, DbClientError> {
        self.step_with_savepoint("", Vec::new(), SavepointOp::Begin(name.to_string()))
    }

    /// Release a previously created named savepoint.
    pub fn release_savepoint(&mut self, name: &str) -> Result<TxStepResult, DbClientError> {
        self.step_with_savepoint("", Vec::new(), SavepointOp::Release(name.to_string()))
    }

    /// Roll back transaction changes to the named savepoint.
    pub fn rollback_to(&mut self, name: &str) -> Result<TxStepResult, DbClientError> {
        self.step_with_savepoint("", Vec::new(), SavepointOp::RollbackTo(name.to_string()))
    }

    /// Commit the transaction with an idempotency key and return the commit sequence.
    ///
    /// Keeps a single `(client_instance_id, request_id)` across retries of transient
    /// errors (`Transport`, `Timeout`, `Overloaded`, `IoError`) up to `max_retries`,
    /// while failing immediately on terminal errors.
    pub fn commit(mut self) -> Result<u64, DbClientError> {
        if !self.active {
            return Err(DbClientError::TxExpired(format!(
                "transaction {} is no longer active",
                self.tx_id
            )));
        }
        let addr = self.client.peer_for_shard(self.shard_id)?;
        let req = RpcRequest::TxCommit {
            shard_id: self.shard_id,
            tx_id: self.tx_id,
            client_instance_id: self.client.client_instance_id(),
            request_id: self.client.next_request_id(),
        };
        let policy = self.client.config().retry_policy();
        let mut attempt = 0usize;
        loop {
            let result = self
                .client
                .call_peer(addr, req.clone(), true)
                .and_then(decode_tx_commit);
            match result {
                Ok(committed_seq) => {
                    self.active = false;
                    return Ok(committed_seq);
                }
                Err(client_err) => {
                    let retryable = matches!(
                        client_err,
                        DbClientError::Transport(_)
                            | DbClientError::Timeout(_)
                            | DbClientError::Overloaded(_)
                            | DbClientError::IoError(_)
                    );
                    if retryable && attempt < policy.max_retries {
                        self.client.record_retry();
                        let delay = policy.backoff_for(attempt);
                        if !delay.is_zero() {
                            std::thread::sleep(delay);
                        }
                        attempt = attempt.saturating_add(1);
                        continue;
                    }
                    if matches!(
                        client_err,
                        DbClientError::TxExpired(_) | DbClientError::SqlError(_)
                    ) {
                        self.active = false;
                    }
                    return Err(client_err);
                }
            }
        }
    }

    /// Explicitly roll back the transaction and release its shard lock.
    pub fn rollback(mut self) -> Result<(), DbClientError> {
        if !self.active {
            return Ok(());
        }
        self.active = false;
        let addr = self.client.peer_for_shard(self.shard_id)?;
        let req = RpcRequest::TxRollback {
            shard_id: self.shard_id,
            tx_id: self.tx_id,
        };
        decode_tx_rollback(self.client.call_peer(addr, req, true)?)
    }
}

impl Drop for TxHandle<'_> {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        self.active = false;
        let Ok(addr) = self.client.peer_for_shard(self.shard_id) else {
            return;
        };
        let req = RpcRequest::TxRollback {
            shard_id: self.shard_id,
            tx_id: self.tx_id,
        };
        let _ = self
            .client
            .call_peer_with_timeout(addr, req, DROP_ROLLBACK_TIMEOUT, true);
    }
}
