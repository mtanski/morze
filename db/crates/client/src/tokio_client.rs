//! Native Tokio async client driving [`DbPeerCore<QueueBearer>`] directly over
//! a single `tokio::net::UdpSocket` task with zero extra OS threads.

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use morze_client_core::now_ms;
use morzedb_proto::{BatchStmt, RpcRequest, RpcResponse, SqlValue};
use shinkansen::bearer::QueueBearer;
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, oneshot, RwLock};

use crate::client::{mint_client_instance_id, DbClientConfig};
use crate::config::duration_to_ms_u64;
use crate::error::DbClientError;
use crate::op_machine::{
    CallTarget, DbMachine, DbNeed, DbResume, DbStep, QueryAllMachine, RefreshRoutesMachine,
    RetryCallMachine,
};
use crate::peer_core::{DbPeerCompletion, DbPeerCore, DbPeerOpId, CLIENT_FRAME_SIZE};
use crate::router::RouteTable;
use crate::types::{
    decode_compact, decode_ddl, decode_drain, decode_exec, decode_exec_batch, decode_health,
    decode_query, decode_query_outbox, decode_scan_range, decode_skip_scan_prefixes, decode_split,
    decode_sync_routes, decode_temp_pin, BatchResult, CompactResult, DrainResult, ExecResult,
    HealthInfo, OutboxStatus, QueryResult, ScanRangeResult, SkipScanResult, SplitResult,
    SyncRoutesPage,
};

const CMD_CHANNEL_CAP: usize = 1024;
const SANSIO_QUEUE_CAP: usize = 256;
const TICK_INTERVAL_MS: u64 = 5;

enum DriverCmd {
    Call {
        addr: SocketAddr,
        request: RpcRequest,
        require_auth: bool,
        timeout: Duration,
        reply: oneshot::Sender<Result<RpcResponse, DbClientError>>,
    },
}

/// Async, `Clone + Send + Sync` client for `morzedb` running natively on Tokio.
#[derive(Clone)]
pub struct TokioDbClient {
    cmd_tx: mpsc::Sender<DriverCmd>,
    config: Arc<DbClientConfig>,
    client_instance_id: u64,
    next_request_id: Arc<AtomicU64>,
    router: Arc<RwLock<RouteTable>>,
}

impl TokioDbClient {
    /// Validate `config` and spawn the native Tokio UDP driver task.
    ///
    /// Must be called inside a Tokio runtime.
    pub fn connect(config: DbClientConfig) -> Result<Self, DbClientError> {
        config.validate()?;
        let socket_is_v6 = config.seed_addrs.iter().any(SocketAddr::is_ipv6);
        let bind_addr = if socket_is_v6 {
            SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 0)
        } else {
            SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0)
        };
        let std_sock = std::net::UdpSocket::bind(bind_addr).map_err(|e| {
            DbClientError::Transport(format!("failed to bind tokio UDP socket {bind_addr}: {e}"))
        })?;
        std_sock.set_nonblocking(true).map_err(|e| {
            DbClientError::Transport(format!("failed to set tokio UDP socket nonblocking: {e}"))
        })?;
        let socket = UdpSocket::from_std(std_sock).map_err(|e| {
            DbClientError::Transport(format!("failed to adopt tokio UDP socket: {e}"))
        })?;
        let core = DbPeerCore::new_sansio(
            config.tenant_id.clone(),
            config.auth_token.clone(),
            config.transport_auth_token.clone(),
            config.request_timeout,
            SANSIO_QUEUE_CAP,
        );
        let (cmd_tx, cmd_rx) = mpsc::channel(CMD_CHANNEL_CAP);
        tokio::spawn(run_driver(core, socket, socket_is_v6, cmd_rx));
        Ok(Self {
            cmd_tx,
            config: Arc::new(config),
            client_instance_id: mint_client_instance_id(),
            next_request_id: Arc::new(AtomicU64::new(1)),
            router: Arc::new(RwLock::new(RouteTable::new())),
        })
    }

    /// This client's unique non-zero 64-bit idempotency instance ID.
    pub fn client_instance_id(&self) -> u64 {
        self.client_instance_id
    }

    fn next_request_id(&self) -> u64 {
        loop {
            let id = self.next_request_id.fetch_add(1, Ordering::Relaxed);
            if id != 0 {
                return id;
            }
        }
    }

    async fn call_peer(
        &self,
        addr: SocketAddr,
        request: RpcRequest,
        require_auth: bool,
    ) -> Result<RpcResponse, DbClientError> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(DriverCmd::Call {
                addr,
                request,
                require_auth,
                timeout: self.config.request_timeout,
                reply: tx,
            })
            .await
            .map_err(|_| DbClientError::Transport("tokio db client driver stopped".to_string()))?;
        rx.await.map_err(|_| {
            DbClientError::Transport("tokio db client driver dropped reply".to_string())
        })?
    }

    async fn drive_machine<T>(&self, mut machine: impl DbMachine<T>) -> Result<T, DbClientError> {
        let mut step = {
            let router = self.router.read().await;
            machine.start(&router)
        };
        loop {
            match step {
                DbStep::Done(res) => return res,
                DbStep::Need(DbNeed::Call {
                    addr,
                    request,
                    require_auth,
                }) => {
                    let res = self.call_peer(addr, request, require_auth).await;
                    let router = self.router.read().await;
                    step = machine.resume(DbResume::Response(res), &router);
                }
                DbStep::Need(DbNeed::Sleep(delay)) => {
                    if !delay.is_zero() {
                        tokio::time::sleep(delay).await;
                    }
                    let router = self.router.read().await;
                    step = machine.resume(DbResume::Slept, &router);
                }
                DbStep::Need(DbNeed::RefreshRoutes) => {
                    let res = self.refresh_routes().await;
                    let router = self.router.read().await;
                    step = machine.resume(DbResume::RoutesRefreshed(res), &router);
                }
            }
        }
    }

    async fn retry_call<T>(
        &self,
        target: CallTarget,
        request: RpcRequest,
        decode: fn(RpcResponse) -> Result<T, DbClientError>,
    ) -> Result<T, DbClientError> {
        let machine = RetryCallMachine::new(
            target,
            request,
            true,
            self.config.seed_addrs.clone(),
            self.config.retry_policy(),
            decode,
        );
        self.drive_machine(machine).await
    }

    pub async fn refresh_routes(&self) -> Result<(), DbClientError> {
        let base_router = self.router.read().await.clone();
        let mut machine = RefreshRoutesMachine::new(
            base_router,
            &self.config.seed_addrs,
            self.config.route_sync_limit,
        );
        let mut step = machine.start();
        loop {
            match step {
                DbStep::Done(Ok(staged)) => {
                    *self.router.write().await = staged;
                    return Ok(());
                }
                DbStep::Done(Err(err)) => return Err(err),
                DbStep::Need(DbNeed::Call {
                    addr,
                    request,
                    require_auth,
                }) => {
                    step = machine.resume(self.call_peer(addr, request, require_auth).await);
                }
                DbStep::Need(other) => {
                    return Err(DbClientError::Protocol(format!(
                        "unexpected route refresh step: {other:?}"
                    )));
                }
            }
        }
    }

    pub async fn route_table_snapshot(&self) -> Result<RouteTable, DbClientError> {
        Ok(self.router.read().await.clone())
    }

    pub async fn sync_routes(
        &self,
        addr: SocketAddr,
        since_route_epoch: u64,
        after_shard_id: u64,
        limit: u32,
    ) -> Result<SyncRoutesPage, DbClientError> {
        let req = RpcRequest::SyncRoutes {
            since_route_epoch,
            after_shard_id,
            limit,
        };
        decode_sync_routes(self.call_peer(addr, req, true).await?)
    }

    pub async fn health(&self, addr: SocketAddr) -> Result<HealthInfo, DbClientError> {
        decode_health(self.call_peer(addr, RpcRequest::Health, false).await?)
    }

    pub async fn exec(
        &self,
        shard_id: u64,
        sql: impl Into<String>,
        params: Vec<SqlValue>,
    ) -> Result<ExecResult, DbClientError> {
        let req = RpcRequest::Exec {
            shard_id,
            route_epoch: 0,
            client_instance_id: self.client_instance_id,
            request_id: self.next_request_id(),
            sql: sql.into(),
            params,
        };
        self.retry_call(CallTarget::Shard(shard_id), req, decode_exec)
            .await
    }

    pub async fn exec_batch(
        &self,
        shard_id: u64,
        statements: Vec<BatchStmt>,
    ) -> Result<BatchResult, DbClientError> {
        let req = RpcRequest::ExecBatch {
            shard_id,
            route_epoch: 0,
            client_instance_id: self.client_instance_id,
            request_id: self.next_request_id(),
            statements,
        };
        self.retry_call(CallTarget::Shard(shard_id), req, decode_exec_batch)
            .await
    }

    pub async fn query(
        &self,
        shard_id: u64,
        sql: impl Into<String>,
        params: Vec<SqlValue>,
        limit: u32,
        cursor: Vec<u8>,
    ) -> Result<QueryResult, DbClientError> {
        let req = RpcRequest::Query {
            shard_id,
            route_epoch: 0,
            sql: sql.into(),
            params,
            limit,
            cursor,
        };
        self.retry_call(CallTarget::Shard(shard_id), req, decode_query)
            .await
    }

    pub async fn query_all(
        &self,
        shard_id: u64,
        sql: impl Into<String>,
        params: Vec<SqlValue>,
        page_size: u32,
    ) -> Result<QueryResult, DbClientError> {
        let machine = QueryAllMachine::new(
            shard_id,
            sql.into(),
            params,
            page_size,
            self.config.seed_addrs.clone(),
            self.config.retry_policy(),
        );
        self.drive_machine(machine).await
    }

    pub async fn ddl(
        &self,
        group_name: impl Into<String>,
        ddl_sql: impl Into<String>,
    ) -> Result<u64, DbClientError> {
        let req = RpcRequest::Ddl {
            group_name: group_name.into(),
            ddl_sql: ddl_sql.into(),
            client_instance_id: self.client_instance_id,
            request_id: self.next_request_id(),
        };
        self.retry_call(CallTarget::Candidates("DDL"), req, decode_ddl)
            .await
    }

    pub async fn split_shard(
        &self,
        shard_id: u64,
        split_key: Vec<u8>,
    ) -> Result<SplitResult, DbClientError> {
        let req = RpcRequest::Split {
            shard_id,
            split_key,
            client_instance_id: self.client_instance_id,
            request_id: self.next_request_id(),
        };
        self.retry_call(CallTarget::Shard(shard_id), req, decode_split)
            .await
    }

    pub async fn compact_shard(
        &self,
        shard_id: u64,
        cf_id: Option<u32>,
        force_rewrite_clamped: bool,
        major: bool,
    ) -> Result<CompactResult, DbClientError> {
        let req = RpcRequest::Compact {
            shard_id,
            cf_id,
            force_rewrite_clamped,
            major,
        };
        self.retry_call(CallTarget::Shard(shard_id), req, decode_compact)
            .await
    }

    pub async fn scan_range(
        &self,
        shard_id: u64,
        cf_id: u32,
        low_key: Vec<u8>,
        high_key: Vec<u8>,
        limit: u32,
    ) -> Result<ScanRangeResult, DbClientError> {
        let req = RpcRequest::ScanRange {
            shard_id,
            route_epoch: 0,
            cf_id,
            low_key,
            high_key,
            limit,
        };
        self.retry_call(CallTarget::Shard(shard_id), req, decode_scan_range)
            .await
    }

    pub async fn skip_scan_prefixes(
        &self,
        shard_id: u64,
        cf_id: u32,
        prefix_len: u32,
        start_key: Vec<u8>,
        limit: u32,
    ) -> Result<SkipScanResult, DbClientError> {
        let req = RpcRequest::SkipScanPrefixes {
            shard_id,
            route_epoch: 0,
            cf_id,
            prefix_len,
            start_key,
            limit,
        };
        self.retry_call(CallTarget::Shard(shard_id), req, decode_skip_scan_prefixes)
            .await
    }

    pub async fn query_outbox(
        &self,
        shard_id: u64,
        limit: u32,
    ) -> Result<OutboxStatus, DbClientError> {
        let req = RpcRequest::QueryOutbox { shard_id, limit };
        self.retry_call(CallTarget::Shard(shard_id), req, decode_query_outbox)
            .await
    }

    pub async fn temp_pin(&self, target_hash: Vec<u8>, ttl: Duration) -> Result<u64, DbClientError> {
        let req = RpcRequest::TempPin {
            target_hash,
            ttl_ms: duration_to_ms_u64(ttl),
            client_instance_id: self.client_instance_id,
            request_id: self.next_request_id(),
        };
        self.retry_call(CallTarget::Candidates("TempPin"), req, decode_temp_pin)
            .await
    }

    pub async fn drain(
        &self,
        addr: SocketAddr,
        timeout: Duration,
    ) -> Result<DrainResult, DbClientError> {
        let req = RpcRequest::Drain {
            timeout_ms: duration_to_ms_u64(timeout),
        };
        decode_drain(self.call_peer(addr, req, true).await?)
    }
}

fn to_wire_addr(addr: SocketAddr, socket_is_v6: bool) -> SocketAddr {
    if socket_is_v6 {
        match addr {
            SocketAddr::V4(v4) => {
                SocketAddr::new(IpAddr::V6(v4.ip().to_ipv6_mapped()), v4.port())
            }
            v6 => v6,
        }
    } else {
        addr
    }
}

fn from_wire_addr(addr: SocketAddr, socket_is_v6: bool) -> SocketAddr {
    if socket_is_v6 {
        match addr {
            SocketAddr::V6(v6) => {
                if let Some(v4) = v6.ip().to_ipv4_mapped() {
                    SocketAddr::new(IpAddr::V4(v4), v6.port())
                } else {
                    addr
                }
            }
            v4 => v4,
        }
    } else {
        addr
    }
}

async fn run_driver(
    mut core: DbPeerCore<QueueBearer>,
    socket: UdpSocket,
    socket_is_v6: bool,
    mut cmd_rx: mpsc::Receiver<DriverCmd>,
) {
    let mut pending: HashMap<DbPeerOpId, oneshot::Sender<Result<RpcResponse, DbClientError>>> =
        HashMap::new();
    let mut rx_buf = vec![0u8; CLIENT_FRAME_SIZE];
    let mut tx_scratch = Vec::new();
    let mut done_scratch = Vec::new();

    loop {
        let now = now_ms();
        done_scratch.clear();
        core.poll_into(now, &mut done_scratch);
        for DbPeerCompletion { op_id, result, .. } in done_scratch.drain(..) {
            if let Some(tx) = pending.remove(&op_id) {
                let _ = tx.send(result);
            }
        }

        tx_scratch.clear();
        core.drain_tx(&mut tx_scratch);
        for (dst, pkt) in tx_scratch.drain(..) {
            let _ = socket.send_to(&pkt, to_wire_addr(dst, socket_is_v6)).await;
        }

        let wait_dur = if let Some(dl_ms) = core.next_deadline_ms() {
            Some(Duration::from_millis(
                dl_ms.saturating_sub(now_ms()).min(TICK_INTERVAL_MS).max(1),
            ))
        } else if core.has_pending() {
            Some(Duration::from_millis(TICK_INTERVAL_MS))
        } else {
            None
        };
        let tick_fut = async move {
            match wait_dur {
                Some(dur) => tokio::time::sleep(dur).await,
                None => std::future::pending::<()>().await,
            }
        };

        tokio::select! {
            cmd = cmd_rx.recv() => {
                match cmd {
                    Some(DriverCmd::Call { addr, request, require_auth, timeout, reply }) => {
                        if reply.is_closed() {
                            continue;
                        }
                        match core.submit_with_timeout(addr, &request, require_auth, timeout, now_ms()) {
                            Ok(op_id) => {
                                pending.insert(op_id, reply);
                            }
                            Err(err) => {
                                let _ = reply.send(Err(err));
                            }
                        }
                    }
                    None => break,
                }
            }
            res = socket.recv_from(&mut rx_buf) => {
                match res {
                    Ok((n, from)) => {
                        let peer = from_wire_addr(from, socket_is_v6);
                        let _ = core.push_rx(peer, rx_buf[..n].to_vec());
                    }
                    Err(_) => {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                }
            }
            () = tick_fut => {}
        }
    }
}
