//! Tokio async adapter for `morze-cnode-client` driven by
//! [`CnodeClientCore<QueueBearer>`] over `tokio::net::UdpSocket`.
//!
//! Enabled via `features = ["tokio"]`.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use cnode::kv::{KvEntry, LeaseRecord};
use cnode::map::{ClusterMap, CnodeCommand, MapEpoch};
use cnode::wire::{Anchor, CnodeStatus};
use morze_client_core::bind_addr_for;
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

use crate::sansio::{CnodeClientCore, CnodeCompletion, CnodeOp, CnodeOpId, CnodeOutcome};
use crate::{CnodeClientError, FRAME_SIZE};

const CMD_CHANNEL_CAP: usize = 1024;
const SANSIO_QUEUE_CAP: usize = 256;
const TICK_INTERVAL_MS: u64 = 5;

fn mono_wall_ms(base_wall_ms: u64, base_mono: Instant) -> u64 {
    base_wall_ms.saturating_add(base_mono.elapsed().as_millis().min(u64::MAX as u128) as u64)
}

struct DriverCmd {
    op: CnodeOp,
    reply: oneshot::Sender<CnodeOutcome>,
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
        let mut peers = Vec::with_capacity(anchor.peers.len());
        for peer in &anchor.peers {
            let addr: SocketAddr =
                peer.addr
                    .parse()
                    .map_err(|source| CnodeClientError::InvalidAddr {
                        addr: peer.addr.clone(),
                        source,
                    })?;
            peers.push(addr);
        }
        Self::from_peers_with_auth(peers, crate::anchor_auth_token(anchor)).await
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
        let core = CnodeClientCore::new_sansio(peers, SANSIO_QUEUE_CAP)?
            .with_auth_token(auth_token);
        let (cmd_tx, cmd_rx) = mpsc::channel(CMD_CHANNEL_CAP);
        tokio::spawn(run_driver(core, socket, cmd_rx));
        Ok(Self { cmd_tx })
    }

    async fn call(&self, op: CnodeOp) -> Result<CnodeOutcome, CnodeClientError> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(DriverCmd { op, reply: tx })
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
}

async fn run_driver(
    mut core: CnodeClientCore<shinkansen::bearer::QueueBearer>,
    socket: UdpSocket,
    mut cmd_rx: mpsc::Receiver<DriverCmd>,
) {
    let base_wall_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_millis()
        .min(u64::MAX as u128) as u64;
    let base_mono = Instant::now();
    let mut pending: HashMap<CnodeOpId, oneshot::Sender<CnodeOutcome>> = HashMap::new();
    let mut rx_buf = vec![0u8; FRAME_SIZE];
    let mut tx_scratch = Vec::new();
    let mut done_scratch = Vec::new();

    loop {
        let now_ms = mono_wall_ms(base_wall_ms, base_mono);
        done_scratch.clear();
        core.poll_into(now_ms, &mut done_scratch);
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
                    Some(DriverCmd { op, reply }) => {
                        let id = core.submit(op, mono_wall_ms(base_wall_ms, base_mono));
                        pending.insert(id, reply);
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
