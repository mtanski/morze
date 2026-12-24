//! Tokio async adapter for `morze-snode-client` driven by
//! [`AsyncSnodeClient<QueueBearer>`] over `tokio::net::UdpSocket`.
//!
//! Enabled via `features = ["tokio"]`. Provides a `Clone + Send + Sync`
//! [`TokioSnodeClient`] handle communicating with a single lightweight driver
//! task over bounded `mpsc` channels.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::Duration;

use cnode::map::{ChunkId, ClusterMap, PoolId, ProtectionSpec};
use cnode::wire::Anchor;
use morze_client_core::now_ms;
use morze_cnode_client::TokioCnodeClient;
use shinkansen::bearer::QueueBearer;
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

use crate::{
    anchor_auth_token, is_stale_epoch, AsyncSnodeClient, AsyncSnodeCompletion, AsyncSnodeOpId,
    AsyncSnodeOutcome, SnodeClientError,
};

const CMD_CHANNEL_CAP: usize = 4096;
const SANSIO_QUEUE_CAP: usize = 1024;
const MAX_UDP_DATAGRAM: usize = 65_507;
const TICK_INTERVAL_MS: u64 = 5;

enum SnodeCmd {
    Put {
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: Vec<u8>,
        prot: ProtectionSpec,
        reply: oneshot::Sender<AsyncSnodeOutcome>,
    },
    Get {
        pool_id: PoolId,
        chunk_id: ChunkId,
        prot: ProtectionSpec,
        reply: oneshot::Sender<AsyncSnodeOutcome>,
    },
    GetRange {
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
        prot: ProtectionSpec,
        reply: oneshot::Sender<AsyncSnodeOutcome>,
    },
    Append {
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        data: Vec<u8>,
        prot: ProtectionSpec,
        reply: oneshot::Sender<AsyncSnodeOutcome>,
    },
    Seal {
        pool_id: PoolId,
        chunk_id: ChunkId,
        prot: ProtectionSpec,
        reply: oneshot::Sender<AsyncSnodeOutcome>,
    },
    Delete {
        pool_id: PoolId,
        chunk_id: ChunkId,
        prot: ProtectionSpec,
        reply: oneshot::Sender<AsyncSnodeOutcome>,
    },
    Repair {
        pool_id: PoolId,
        chunk_id: ChunkId,
        prot: ProtectionSpec,
        reply: oneshot::Sender<AsyncSnodeOutcome>,
    },
    UpdateMap {
        map: ClusterMap,
    },
    SetAuthToken {
        token: Option<Vec<u8>>,
    },
}

/// Async, `Clone + Send + Sync` client for `snode` storage nodes running on Tokio.
#[derive(Clone)]
pub struct TokioSnodeClient {
    cmd_tx: mpsc::Sender<SnodeCmd>,
    cnode: Option<TokioCnodeClient>,
}

impl TokioSnodeClient {
    /// Construct a client from a cluster [`Anchor`], fetching the initial
    /// [`ClusterMap`] asynchronously via [`TokioCnodeClient`] and forwarding
    /// `anchor.auth_token` into every `snode` `Session` handshake.
    ///
    /// Must be called inside a Tokio runtime.
    pub async fn from_anchor(anchor: &Anchor) -> Result<Self, SnodeClientError> {
        let cnode = TokioCnodeClient::from_anchor(anchor).await?;
        let map = cnode.get_map(0).await?;
        let auth_token = anchor_auth_token(anchor);
        let mut client = Self::from_map_with_auth(map, auth_token).await?;
        client.cnode = Some(cnode);
        Ok(client)
    }

    /// Construct a client from an already-fetched [`ClusterMap`] without
    /// handshake authentication.
    ///
    /// Must be called inside a Tokio runtime.
    pub async fn from_map(map: ClusterMap) -> Result<Self, SnodeClientError> {
        Self::from_map_with_auth(map, None).await
    }

    /// Construct a client from an already-fetched [`ClusterMap`] and optional
    /// handshake auth token.
    ///
    /// Must be called inside a Tokio runtime.
    pub async fn from_map_with_auth(
        map: ClusterMap,
        auth_token: Option<Vec<u8>>,
    ) -> Result<Self, SnodeClientError> {
        let is_ipv6 = map.nodes.values().any(|n| {
            n.addr
                .parse::<std::net::IpAddr>()
                .map(|ip| ip.is_ipv6())
                .or_else(|_| n.addr.parse::<SocketAddr>().map(|sa| sa.is_ipv6()))
                .unwrap_or(false)
        });
        let bind_addr = if is_ipv6 { "[::]:0" } else { "0.0.0.0:0" };
        let socket = UdpSocket::bind(bind_addr)
            .await
            .map_err(|source| SnodeClientError::Bind {
                addr: bind_addr.parse().expect("valid bind addr"),
                source,
            })?;
        let core =
            AsyncSnodeClient::from_map_sansio(map, SANSIO_QUEUE_CAP).with_auth_token_bytes(auth_token);
        let (cmd_tx, cmd_rx) = mpsc::channel(CMD_CHANNEL_CAP);
        tokio::spawn(run_driver(core, socket, cmd_rx));
        Ok(Self {
            cmd_tx,
            cnode: None,
        })
    }

    /// Configure an optional handshake auth token on the background driver.
    pub async fn set_auth_token(&self, tok: Option<String>) -> Result<(), SnodeClientError> {
        let token = tok
            .as_deref()
            .filter(|t| !t.is_empty())
            .map(|t| t.as_bytes().to_vec());
        self.cmd_tx
            .send(SnodeCmd::SetAuthToken { token })
            .await
            .map_err(|_| SnodeClientError::Submit("tokio snode driver stopped".to_string()))
    }

    /// Refresh the cached [`ClusterMap`] from `cnode` (if constructed via
    /// [`TokioSnodeClient::from_anchor`]).
    pub async fn refresh_map(&self) -> Result<u64, SnodeClientError> {
        let Some(cnode) = &self.cnode else {
            return Err(SnodeClientError::Submit(
                "client was constructed without cnode anchor".to_string(),
            ));
        };
        let map = cnode.get_map(0).await?;
        let epoch = map.map_epoch;
        self.cmd_tx
            .send(SnodeCmd::UpdateMap { map })
            .await
            .map_err(|_| SnodeClientError::Submit("tokio snode driver stopped".to_string()))?;
        Ok(epoch)
    }

    async fn send_cmd(
        &self,
        cmd: SnodeCmd,
        rx: oneshot::Receiver<AsyncSnodeOutcome>,
    ) -> Result<AsyncSnodeOutcome, SnodeClientError> {
        self.cmd_tx
            .send(cmd)
            .await
            .map_err(|_| SnodeClientError::Submit("tokio snode driver stopped".to_string()))?;
        rx.await
            .map_err(|_| SnodeClientError::Submit("tokio snode driver dropped reply".to_string()))
    }

    /// Execute a protected PUT (`Replicate`, `Ec`, or `UniformLrc`),
    /// returning `(acked, degraded)`. Refreshes the cached [`ClusterMap`]
    /// and retries once on `CODE_STALE_EPOCH` when constructed from an anchor.
    pub async fn put_protected(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: Vec<u8>,
        prot: ProtectionSpec,
    ) -> Result<(usize, bool), SnodeClientError> {
        let mut refreshed = false;
        let mut first_data = Some(data);
        let backup = if self.cnode.is_some() {
            first_data.clone()
        } else {
            None
        };
        loop {
            let payload = first_data
                .take()
                .or_else(|| backup.clone())
                .expect("put_protected payload available for retry");
            let (reply, rx) = oneshot::channel();
            match self
                .send_cmd(
                    SnodeCmd::Put {
                        pool_id,
                        chunk_id,
                        data: payload,
                        prot,
                        reply,
                    },
                    rx,
                )
                .await?
            {
                AsyncSnodeOutcome::PutOk { acked, degraded } => return Ok((acked, degraded)),
                AsyncSnodeOutcome::Error(err)
                    if !refreshed && self.cnode.is_some() && is_stale_epoch(&err) =>
                {
                    refreshed = true;
                    let _ = self.refresh_map().await?;
                }
                AsyncSnodeOutcome::Error(err) => return Err(err),
                _ => return Err(SnodeClientError::UnexpectedReply("expected PutOk")),
            }
        }
    }

    /// Execute a protected PUT, returning `(acked, degraded)`.
    pub async fn put(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: Vec<u8>,
        prot: ProtectionSpec,
    ) -> Result<(usize, bool), SnodeClientError> {
        self.put_protected(pool_id, chunk_id, data, prot).await
    }

    /// Execute a protected GET (`Replicate`, `Ec`, or `UniformLrc`).
    /// Refreshes the cached [`ClusterMap`] and retries once on
    /// `CODE_STALE_EPOCH` when constructed from an anchor.
    pub async fn get_protected(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        prot: ProtectionSpec,
    ) -> Result<Vec<u8>, SnodeClientError> {
        let mut refreshed = false;
        loop {
            let (reply, rx) = oneshot::channel();
            match self
                .send_cmd(
                    SnodeCmd::Get {
                        pool_id,
                        chunk_id,
                        prot,
                        reply,
                    },
                    rx,
                )
                .await?
            {
                AsyncSnodeOutcome::GetOk { data } => return Ok(data),
                AsyncSnodeOutcome::Error(err)
                    if !refreshed && self.cnode.is_some() && is_stale_epoch(&err) =>
                {
                    refreshed = true;
                    let _ = self.refresh_map().await?;
                }
                AsyncSnodeOutcome::Error(err) => return Err(err),
                _ => return Err(SnodeClientError::UnexpectedReply("expected GetOk")),
            }
        }
    }

    /// Execute a protected GET.
    pub async fn get(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        prot: ProtectionSpec,
    ) -> Result<Vec<u8>, SnodeClientError> {
        self.get_protected(pool_id, chunk_id, prot).await
    }

    /// Execute a protected byte-range GET (`Replicate`, `Ec`, or `UniformLrc`).
    /// Refreshes the cached [`ClusterMap`] and retries once on
    /// `CODE_STALE_EPOCH` when constructed from an anchor.
    pub async fn get_range_protected(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
        prot: ProtectionSpec,
    ) -> Result<Vec<u8>, SnodeClientError> {
        let mut refreshed = false;
        loop {
            let (reply, rx) = oneshot::channel();
            match self
                .send_cmd(
                    SnodeCmd::GetRange {
                        pool_id,
                        chunk_id,
                        offset,
                        len,
                        prot,
                        reply,
                    },
                    rx,
                )
                .await?
            {
                AsyncSnodeOutcome::GetOk { data } => return Ok(data),
                AsyncSnodeOutcome::Error(err)
                    if !refreshed && self.cnode.is_some() && is_stale_epoch(&err) =>
                {
                    refreshed = true;
                    let _ = self.refresh_map().await?;
                }
                AsyncSnodeOutcome::Error(err) => return Err(err),
                _ => return Err(SnodeClientError::UnexpectedReply("expected GetOk")),
            }
        }
    }

    /// Execute a protected byte-range GET.
    pub async fn get_range(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
        prot: ProtectionSpec,
    ) -> Result<Vec<u8>, SnodeClientError> {
        self.get_range_protected(pool_id, chunk_id, offset, len, prot)
            .await
    }

    /// Execute a replicated raw append, returning `(new_len, degraded)`.
    pub async fn append(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        data: Vec<u8>,
        prot: ProtectionSpec,
    ) -> Result<(u64, bool), SnodeClientError> {
        let (reply, rx) = oneshot::channel();
        match self
            .send_cmd(
                SnodeCmd::Append {
                    pool_id,
                    chunk_id,
                    offset,
                    data,
                    prot,
                    reply,
                },
                rx,
            )
            .await?
        {
            AsyncSnodeOutcome::AppendOk { new_len, degraded } => Ok((new_len, degraded)),
            AsyncSnodeOutcome::Error(err) => Err(err),
            _ => Err(SnodeClientError::UnexpectedReply("expected AppendOk")),
        }
    }

    /// Execute a replicated seal, returning `final_len`.
    pub async fn seal(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        prot: ProtectionSpec,
    ) -> Result<u64, SnodeClientError> {
        let (reply, rx) = oneshot::channel();
        match self
            .send_cmd(
                SnodeCmd::Seal {
                    pool_id,
                    chunk_id,
                    prot,
                    reply,
                },
                rx,
            )
            .await?
        {
            AsyncSnodeOutcome::SealOk { final_len } => Ok(final_len),
            AsyncSnodeOutcome::Error(err) => Err(err),
            _ => Err(SnodeClientError::UnexpectedReply("expected SealOk")),
        }
    }

    /// Execute a protected DELETE (`Replicate`, `Ec`, or `UniformLrc`),
    /// returning `acked`. Refreshes the cached [`ClusterMap`] and retries once
    /// on `CODE_STALE_EPOCH` when constructed from an anchor.
    pub async fn delete_protected(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        prot: ProtectionSpec,
    ) -> Result<usize, SnodeClientError> {
        let mut refreshed = false;
        loop {
            let (reply, rx) = oneshot::channel();
            match self
                .send_cmd(
                    SnodeCmd::Delete {
                        pool_id,
                        chunk_id,
                        prot,
                        reply,
                    },
                    rx,
                )
                .await?
            {
                AsyncSnodeOutcome::DeleteOk { acked } => return Ok(acked),
                AsyncSnodeOutcome::Error(err)
                    if !refreshed && self.cnode.is_some() && is_stale_epoch(&err) =>
                {
                    refreshed = true;
                    let _ = self.refresh_map().await?;
                }
                AsyncSnodeOutcome::Error(err) => return Err(err),
                _ => return Err(SnodeClientError::UnexpectedReply("expected DeleteOk")),
            }
        }
    }

    /// Execute a protected DELETE, returning `acked`.
    pub async fn delete(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        prot: ProtectionSpec,
    ) -> Result<usize, SnodeClientError> {
        self.delete_protected(pool_id, chunk_id, prot).await
    }

    /// Execute a protected repair (`Replicate`, `Ec`, or `UniformLrc`),
    /// returning the number of repaired replicas/shards. Refreshes the cached
    /// [`ClusterMap`] and retries once on `CODE_STALE_EPOCH` when constructed
    /// from an anchor.
    pub async fn repair_protected(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        prot: ProtectionSpec,
    ) -> Result<usize, SnodeClientError> {
        let mut refreshed = false;
        loop {
            let (reply, rx) = oneshot::channel();
            match self
                .send_cmd(
                    SnodeCmd::Repair {
                        pool_id,
                        chunk_id,
                        prot,
                        reply,
                    },
                    rx,
                )
                .await?
            {
                AsyncSnodeOutcome::RepairOk { repaired } => return Ok(repaired),
                AsyncSnodeOutcome::Error(err)
                    if !refreshed && self.cnode.is_some() && is_stale_epoch(&err) =>
                {
                    refreshed = true;
                    let _ = self.refresh_map().await?;
                }
                AsyncSnodeOutcome::Error(err) => return Err(err),
                _ => return Err(SnodeClientError::UnexpectedReply("expected RepairOk")),
            }
        }
    }
}

async fn run_driver(
    mut core: AsyncSnodeClient<QueueBearer>,
    socket: UdpSocket,
    mut cmd_rx: mpsc::Receiver<SnodeCmd>,
) {
    let mut pending: HashMap<AsyncSnodeOpId, oneshot::Sender<AsyncSnodeOutcome>> = HashMap::new();
    let mut rx_buf = vec![0u8; MAX_UDP_DATAGRAM];
    let mut tx_scratch = Vec::new();
    let mut done_scratch = Vec::new();

    loop {
        let ts = now_ms();
        done_scratch.clear();
        core.poll_into(ts, &mut done_scratch);
        for AsyncSnodeCompletion { op_id, outcome } in done_scratch.drain(..) {
            if let Some(tx) = pending.remove(&op_id) {
                let _ = tx.send(outcome);
            }
        }

        tx_scratch.clear();
        core.drain_tx(&mut tx_scratch);
        for (dst, pkt) in tx_scratch.drain(..) {
            let _ = socket.send_to(&pkt, dst).await;
        }

        let has_work = core.in_flight() > 0;
        let wait_fut = async move {
            if has_work {
                tokio::time::sleep_until(Instant::now() + Duration::from_millis(TICK_INTERVAL_MS))
                    .await;
            } else {
                std::future::pending::<()>().await;
            }
        };

        tokio::select! {
            cmd = cmd_rx.recv() => {
                let Some(cmd) = cmd else {
                    break;
                };
                let ts = now_ms();
                let register = |pending: &mut HashMap<AsyncSnodeOpId, oneshot::Sender<AsyncSnodeOutcome>>,
                                res: Result<AsyncSnodeOpId, SnodeClientError>,
                                reply: oneshot::Sender<AsyncSnodeOutcome>| {
                    match res {
                        Ok(id) => {
                            pending.insert(id, reply);
                        }
                        Err(err) => {
                            let _ = reply.send(AsyncSnodeOutcome::Error(err));
                        }
                    }
                };
                match cmd {
                    SnodeCmd::Put { pool_id, chunk_id, data, prot, reply } => {
                        let res = core.submit_put_protected(pool_id, chunk_id, &data, &prot, ts);
                        register(&mut pending, res, reply);
                    }
                    SnodeCmd::Get { pool_id, chunk_id, prot, reply } => {
                        let res = core.submit_get_protected(pool_id, chunk_id, &prot, ts);
                        register(&mut pending, res, reply);
                    }
                    SnodeCmd::GetRange { pool_id, chunk_id, offset, len, prot, reply } => {
                        let res = core.submit_get_range_protected(pool_id, chunk_id, offset, len, &prot, ts);
                        register(&mut pending, res, reply);
                    }
                    SnodeCmd::Append { pool_id, chunk_id, offset, data, prot, reply } => {
                        let res = core.submit_append_replicated(pool_id, chunk_id, offset, &data, &prot, ts);
                        register(&mut pending, res, reply);
                    }
                    SnodeCmd::Seal { pool_id, chunk_id, prot, reply } => {
                        let res = core.submit_seal_replicated(pool_id, chunk_id, &prot, ts);
                        register(&mut pending, res, reply);
                    }
                    SnodeCmd::Delete { pool_id, chunk_id, prot, reply } => {
                        let res = core.submit_delete_protected(pool_id, chunk_id, &prot, ts);
                        register(&mut pending, res, reply);
                    }
                    SnodeCmd::Repair { pool_id, chunk_id, prot, reply } => {
                        let res = core.submit_repair_protected(pool_id, chunk_id, &prot, ts);
                        register(&mut pending, res, reply);
                    }
                    SnodeCmd::UpdateMap { map } => {
                        core.update_map(map);
                    }
                    SnodeCmd::SetAuthToken { token } => {
                        core = core.with_auth_token_bytes(token);
                    }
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
