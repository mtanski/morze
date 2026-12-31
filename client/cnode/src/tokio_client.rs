//! Tokio async adapter for `morze-cnode-client` driven by
//! [`CnodeClientCore<QueueBearer>`] over `tokio::net::UdpSocket`.
//!
//! Enabled via `features = ["tokio"]`.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::Duration;

use cnode::kv::{KvEntry, LeaseRecord};
use cnode::map::{ClusterMap, CnodeCommand, MapEpoch};
use cnode::state::ProposeEnvelope;
use cnode::wire::{Anchor, CnodeStatus};
use morze_client_core::{bind_addr_for, now_ms};
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

use crate::sansio::{CnodeClientCore, CnodeCompletion, CnodeOp, CnodeOpId, CnodeOutcome};
use crate::{anchor_auth_token, parse_anchor_peers, CnodeClientError, FRAME_SIZE};

const CMD_CHANNEL_CAP: usize = 1024;
const SANSIO_QUEUE_CAP: usize = 256;
const TICK_INTERVAL_MS: u64 = 5;

enum DriverCmd {
    Call {
        op: CnodeOp,
        reply: oneshot::Sender<CnodeOutcome>,
    },
    SetAuthToken(Option<Vec<u8>>),
}

/// Async, `Clone + Send + Sync` client for `cnode` running on Tokio.
#[derive(Clone)]
pub struct TokioCnodeClient {
    cmd_tx: mpsc::Sender<DriverCmd>,
}

impl TokioCnodeClient {
    /// Construct a client from a cluster [`Anchor`].
    ///
    /// Must be called inside a Tokio runtime.
    pub async fn from_anchor(anchor: &Anchor) -> Result<Self, CnodeClientError> {
        let peers = parse_anchor_peers(anchor)?;
        Self::from_peers_with_auth(peers, anchor_auth_token(anchor)).await
    }

    /// Construct a client from an explicit list of `cnode` peer addresses
    /// without handshake authentication.
    ///
    /// Must be called inside a Tokio runtime.
    pub async fn from_peers(peers: Vec<SocketAddr>) -> Result<Self, CnodeClientError> {
        Self::from_peers_with_auth(peers, None).await
    }

    /// Construct a client from an explicit list of `cnode` peer addresses and
    /// an optional handshake auth token.
    ///
    /// Must be called inside a Tokio runtime.
    pub async fn from_peers_with_auth(
        peers: Vec<SocketAddr>,
        auth_token: Option<Vec<u8>>,
    ) -> Result<Self, CnodeClientError> {
        let first = *peers.first().ok_or(CnodeClientError::NoPeers)?;
        let bind_addr = bind_addr_for(first);
        let socket = UdpSocket::bind(bind_addr)
            .await
            .map_err(|source| CnodeClientError::Bind {
                addr: bind_addr,
                source,
            })?;
        let mut core = CnodeClientCore::new_sansio(peers, SANSIO_QUEUE_CAP)?;
        core.set_auth_token_bytes(auth_token);
        let (cmd_tx, cmd_rx) = mpsc::channel(CMD_CHANNEL_CAP);
        tokio::spawn(run_driver(core, socket, cmd_rx));
        Ok(Self { cmd_tx })
    }

    /// Update the handshake auth token used by the background driver for future RPCs.
    pub async fn with_auth_token(self, tok: Option<String>) -> Self {
        let bytes = tok.filter(|t| !t.is_empty()).map(|t| t.into_bytes());
        let _ = self.cmd_tx.send(DriverCmd::SetAuthToken(bytes)).await;
        self
    }

    async fn call(&self, op: CnodeOp) -> Result<CnodeOutcome, CnodeClientError> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(DriverCmd::Call { op, reply: tx })
            .await
            .map_err(|_| CnodeClientError::Submit("tokio cnode driver stopped".to_string()))?;
        rx.await
            .map_err(|_| CnodeClientError::Submit("tokio cnode driver dropped reply".to_string()))
    }

    /// Query leader status.
    pub async fn status(&self) -> Result<CnodeStatus, CnodeClientError> {
        match self.call(CnodeOp::Status).await? {
            CnodeOutcome::Status(s) => Ok(s),
            CnodeOutcome::Error(e) => Err(e),
            _ => Err(CnodeClientError::UnexpectedReply("expected Status")),
        }
    }

    /// Fetch the full cluster map from the leader.
    pub async fn get_map(&self, since_epoch: u64) -> Result<ClusterMap, CnodeClientError> {
        match self.call(CnodeOp::GetMap { since_epoch }).await? {
            CnodeOutcome::Map(m) => Ok(m),
            CnodeOutcome::Error(e) => Err(e),
            _ => Err(CnodeClientError::UnexpectedReply("expected Map")),
        }
    }

    /// Incrementally synchronize `current` with the leader using `Unchanged`,
    /// multi-epoch `Deltas`, or chunked full-map sync on cold start or cache gap.
    ///
    /// Returns `Ok(true)` if `current` was updated, or `Ok(false)` if unchanged.
    pub async fn sync_map(&self, current: &mut Option<ClusterMap>) -> Result<bool, CnodeClientError> {
        let Some(cached) = current.as_mut() else {
            let map = self.get_map(0).await?;
            *current = Some(map);
            return Ok(true);
        };
        match self
            .call(CnodeOp::SyncMap {
                since_epoch: cached.map_epoch,
            })
            .await?
        {
            CnodeOutcome::MapOpt(None) => Ok(false),
            CnodeOutcome::MapOpt(Some(full)) => {
                *cached = full;
                Ok(true)
            }
            CnodeOutcome::MapDeltas { map_epoch, deltas } => {
                let mut patched = cached.clone();
                let mut ok = true;
                for d in &deltas {
                    if patched.apply_delta(d).is_err() {
                        ok = false;
                        break;
                    }
                }
                if ok && patched.map_epoch == map_epoch {
                    *cached = patched;
                } else {
                    *cached = self.get_map(0).await?;
                }
                Ok(true)
            }
            CnodeOutcome::Error(e) => Err(e),
            _ => Err(CnodeClientError::UnexpectedReply("expected SyncMap")),
        }
    }

    /// Read a KV entry by key.
    pub async fn kv_get(&self, key: String) -> Result<Option<(String, KvEntry)>, CnodeClientError> {
        match self.call(CnodeOp::KvGet { key }).await? {
            CnodeOutcome::KvGet(v) => Ok(v),
            CnodeOutcome::Error(e) => Err(e),
            _ => Err(CnodeClientError::UnexpectedReply("expected KvGet")),
        }
    }

    /// List KV entries matching `prefix`.
    pub async fn kv_list(
        &self,
        prefix: String,
        limit: u32,
    ) -> Result<(Vec<(String, KvEntry)>, String), CnodeClientError> {
        self.kv_list_page(prefix, String::new(), limit).await
    }

    /// List a single page of KV entries matching `prefix` starting after `cursor`.
    pub async fn kv_list_page(
        &self,
        prefix: String,
        cursor: String,
        limit: u32,
    ) -> Result<(Vec<(String, KvEntry)>, String), CnodeClientError> {
        match self
            .call(CnodeOp::KvList {
                prefix,
                cursor,
                limit,
            })
            .await?
        {
            CnodeOutcome::KvList {
                entries,
                next_cursor,
            } => Ok((entries, next_cursor)),
            CnodeOutcome::Error(e) => Err(e),
            _ => Err(CnodeClientError::UnexpectedReply("expected KvList")),
        }
    }

    /// Read a lease record by key.
    pub async fn lease_get(&self, key: String) -> Result<Option<LeaseRecord>, CnodeClientError> {
        match self.call(CnodeOp::LeaseGet { key }).await? {
            CnodeOutcome::LeaseGet(v) => Ok(v),
            CnodeOutcome::Error(e) => Err(e),
            _ => Err(CnodeClientError::UnexpectedReply("expected LeaseGet")),
        }
    }

    /// List lease records matching `prefix`.
    pub async fn lease_list(
        &self,
        prefix: String,
        limit: u32,
    ) -> Result<(Vec<LeaseRecord>, String), CnodeClientError> {
        self.lease_list_page(prefix, String::new(), limit).await
    }

    /// List a single page of lease records matching `prefix` starting after `cursor`.
    pub async fn lease_list_page(
        &self,
        prefix: String,
        cursor: String,
        limit: u32,
    ) -> Result<(Vec<LeaseRecord>, String), CnodeClientError> {
        match self
            .call(CnodeOp::LeaseList {
                prefix,
                cursor,
                limit,
            })
            .await?
        {
            CnodeOutcome::LeaseList {
                leases,
                next_cursor,
            } => Ok((leases, next_cursor)),
            CnodeOutcome::Error(e) => Err(e),
            _ => Err(CnodeClientError::UnexpectedReply("expected LeaseList")),
        }
    }

    /// Propose a [`CnodeCommand`] to the leader.
    pub async fn propose(&self, cmd: CnodeCommand) -> Result<MapEpoch, CnodeClientError> {
        match self.call(CnodeOp::Propose(cmd)).await? {
            CnodeOutcome::Proposed(epoch) => Ok(epoch),
            CnodeOutcome::Error(e) => Err(e),
            _ => Err(CnodeClientError::UnexpectedReply("expected Proposed")),
        }
    }

    /// Propose an explicit [`ProposeEnvelope`] to the leader.
    pub async fn propose_envelope(
        &self,
        env: ProposeEnvelope,
    ) -> Result<MapEpoch, CnodeClientError> {
        match self.call(CnodeOp::ProposeEnvelope(env)).await? {
            CnodeOutcome::Proposed(epoch) => Ok(epoch),
            CnodeOutcome::Error(e) => Err(e),
            _ => Err(CnodeClientError::UnexpectedReply("expected Proposed")),
        }
    }
}

async fn run_driver(
    mut core: CnodeClientCore<shinkansen::bearer::QueueBearer>,
    socket: UdpSocket,
    mut cmd_rx: mpsc::Receiver<DriverCmd>,
) {
    let mut pending: HashMap<CnodeOpId, oneshot::Sender<CnodeOutcome>> = HashMap::new();
    let mut rx_buf = vec![0u8; FRAME_SIZE];
    let mut tx_scratch = Vec::new();
    let mut done_scratch = Vec::new();

    loop {
        let now = now_ms();
        done_scratch.clear();
        core.poll_into(now, &mut done_scratch);
        for CnodeCompletion { op_id, outcome } in done_scratch.drain(..) {
            if let Some(tx) = pending.remove(&op_id) {
                let _ = tx.send(outcome);
            }
        }

        tx_scratch.clear();
        core.drain_tx(&mut tx_scratch);
        for (dst, pkt) in tx_scratch.drain(..) {
            let _ = socket.send_to(&pkt, dst).await;
        }

        let has_pending = core.has_pending();
        let wait_fut = async move {
            if has_pending {
                tokio::time::sleep_until(Instant::now() + Duration::from_millis(TICK_INTERVAL_MS))
                    .await;
            } else {
                std::future::pending::<()>().await;
            }
        };

        tokio::select! {
            cmd = cmd_rx.recv() => {
                match cmd {
                    Some(DriverCmd::Call { op, reply }) => {
                        let id = core.submit(op, now_ms());
                        pending.insert(id, reply);
                    }
                    Some(DriverCmd::SetAuthToken(tok)) => {
                        core.set_auth_token_bytes(tok);
                    }
                    None => break,
                }
            }
            res = socket.recv_from(&mut rx_buf) => {
                match res {
                    Ok((n, from)) => {
                        let _ = core.push_rx(from, rx_buf[..n].to_vec());
                    }
                    Err(_) => {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                }
            }
            () = wait_fut => {}
        }
    }
}
