//! Tokio async adapter for `morzedb-client` driven by [`DbClientCore`].
//!
//! Enabled via `features = ["tokio"]`. Provides `Clone + Send + Sync` handles
//! (`AsyncMorzeDb`, `AsyncPartitionHandle`, `AsyncTransaction`) backed by a
//! single lightweight driver task communicating over bounded `mpsc` channels.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use morzedb_proto::{
    BatchStmt, KvPair, RpcRequest, RpcResponse, SavepointOp, ShardRouteInfo, SqlValue,
    MAX_ROWS_PER_PAGE,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::client::{ClientConfig, ExecBatchResult};
use crate::error::MorzeDbError;
use crate::sansio::{
    ClientAction, ClientEvent, DbClientCore, DbCompletion, DbCoreConfig, DbOp, DbOpId,
};
use crate::transport::ClusterHealth;
use crate::types::{encode_partition_key, FromRow, Row};

const CMD_CHANNEL_CAP: usize = 4096;
const IO_EVENT_CHANNEL_CAP: usize = 4096;
const CONN_SEND_CHANNEL_CAP: usize = 64;
const READ_BUF_LEN: usize = 64 * 1024;

type ReplyTx = oneshot::Sender<Result<RpcResponse, MorzeDbError>>;

enum DriverCmd {
    Op {
        op: DbOp,
        reply: ReplyTx,
    },
    RegisterGroup {
        name: String,
        group_id: u64,
    },
    ResolveKey {
        group: String,
        partition_key: Vec<u8>,
        reply: oneshot::Sender<Option<ShardRouteInfo>>,
    },
}

struct ConnTask {
    send_tx: mpsc::Sender<Vec<u8>>,
    handle: JoinHandle<()>,
}

fn mono_wall_ms(base_wall_ms: u64, base_mono: Instant) -> u64 {
    base_wall_ms.saturating_add(base_mono.elapsed().as_millis().min(u64::MAX as u128) as u64)
}

/// Async, `Clone + Send + Sync` client for `morzedb` running on Tokio.
#[derive(Clone)]
pub struct AsyncMorzeDb {
    config: ClientConfig,
    cmd_tx: mpsc::Sender<DriverCmd>,
    next_req_id: Arc<AtomicU64>,
}

impl AsyncMorzeDb {
    /// Connect to a `morzedb` cluster and perform an initial `SyncRoutes`.
    ///
    /// Must be called inside a Tokio runtime.
    pub async fn connect(config: ClientConfig) -> Result<Self, MorzeDbError> {
        let client = Self::new(config);
        client.sync_routes().await?;
        Ok(client)
    }

    /// Construct an `AsyncMorzeDb` handle without performing an initial sync.
    ///
    /// Must be called inside a Tokio runtime.
    pub fn new(config: ClientConfig) -> Self {
        let (cmd_tx, cmd_rx) = mpsc::channel(CMD_CHANNEL_CAP);
        let core_cfg = DbCoreConfig::from(&config);
        tokio::spawn(run_driver(core_cfg, cmd_rx));
        Self {
            config,
            cmd_tx,
            next_req_id: Arc::new(AtomicU64::new(crate::initial_request_id_seed())),
        }
    }

    fn alloc_req_id(&self) -> u64 {
        loop {
            let id = self.next_req_id.fetch_add(1, Ordering::Relaxed);
            if id != 0 {
                return id;
            }
        }
    }

    async fn resolve_key(
        &self,
        group: &str,
        partition_key: &[u8],
    ) -> Result<Option<ShardRouteInfo>, MorzeDbError> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .try_send(DriverCmd::ResolveKey {
                group: group.to_string(),
                partition_key: partition_key.to_vec(),
                reply: tx,
            })
            .map_err(|e| match e {
                mpsc::error::TrySendError::Full(_) => {
                    MorzeDbError::Overloaded("async client command queue full".to_string())
                }
                mpsc::error::TrySendError::Closed(_) => {
                    MorzeDbError::Cluster("async driver stopped".to_string())
                }
            })?;
        rx.await
            .map_err(|_| MorzeDbError::Cluster("async driver dropped reply".to_string()))
    }

    /// Borrow the client configuration.
    pub fn config(&self) -> &ClientConfig {
        &self.config
    }

    /// Register a known `(name, group_id)` mapping in the driver's route table.
    pub async fn register_group(
        &self,
        name: impl Into<String>,
        group_id: u64,
    ) -> Result<(), MorzeDbError> {
        self.cmd_tx
            .send(DriverCmd::RegisterGroup {
                name: name.into(),
                group_id,
            })
            .await
            .map_err(|_| MorzeDbError::Cluster("async driver stopped".to_string()))
    }

    /// Execute an arbitrary [`DbOp`] on the driver task.
    pub async fn call_op(&self, op: DbOp) -> Result<RpcResponse, MorzeDbError> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .try_send(DriverCmd::Op { op, reply: tx })
            .map_err(|e| match e {
                mpsc::error::TrySendError::Full(_) => {
                    MorzeDbError::Overloaded("async client command queue full".to_string())
                }
                mpsc::error::TrySendError::Closed(_) => {
                    MorzeDbError::Cluster("async driver stopped".to_string())
                }
            })?;
        rx.await
            .map_err(|_| MorzeDbError::Cluster("async driver dropped reply".to_string()))?
    }

    /// Query health from the given node address.
    pub async fn health(&self, addr: &str) -> Result<ClusterHealth, MorzeDbError> {
        match self
            .call_op(DbOp::Direct {
                addr: addr.to_string(),
                owner_lane: 0,
                req: RpcRequest::Health,
            })
            .await?
        {
            RpcResponse::Health {
                node_id,
                shard_count,
                uptime_ms,
                status,
            } => Ok(ClusterHealth {
                node_id,
                shard_count,
                uptime_ms,
                status,
            }),
            other => Err(MorzeDbError::Cluster(format!(
                "unexpected Health response: {other:?}"
            ))),
        }
    }

    /// Refresh cached shard routes from the configured anchor nodes.
    pub async fn sync_routes(&self) -> Result<u64, MorzeDbError> {
        match self.call_op(DbOp::SyncRoutes).await? {
            RpcResponse::SyncRoutes {
                latest_route_epoch, ..
            } => Ok(latest_route_epoch),
            other => Err(MorzeDbError::Cluster(format!(
                "unexpected SyncRoutes response: {other:?}"
            ))),
        }
    }

    /// Execute DDL (`CREATE TABLE` / `ALTER TABLE` / etc.) for `group_name` on
    /// anchor shard 0, returning the new `schema_version`.
    pub async fn exec_ddl(&self, ddl_sql: &str, group_name: &str) -> Result<u64, MorzeDbError> {
        let anchor = self.first_anchor()?;
        match self
            .call_op(DbOp::Direct {
                addr: anchor,
                owner_lane: 0,
                req: RpcRequest::Ddl {
                    group_name: group_name.to_string(),
                    ddl_sql: ddl_sql.to_string(),
                    request_id: self.alloc_req_id(),
                },
            })
            .await?
        {
            RpcResponse::Ddl { schema_version } => {
                let _ = self.sync_routes().await;
                Ok(schema_version)
            }
            other => Err(MorzeDbError::Cluster(format!(
                "unexpected Ddl response: {other:?}"
            ))),
        }
    }

    /// Obtain a handle bound to `(group, partition_key)`.
    pub fn partition(&self, group: &str, partition_key: &[u8]) -> AsyncPartitionHandle {
        AsyncPartitionHandle {
            client: self.clone(),
            group: group.to_string(),
            partition_key: partition_key.to_vec(),
        }
    }

    /// Obtain a handle bound to `(group, typed_key)`.
    pub fn partition_typed(
        &self,
        group: &str,
        key: impl AsRef<[u8]>,
    ) -> Result<AsyncPartitionHandle, MorzeDbError> {
        let encoded = encode_partition_key(&[SqlValue::Blob(key.as_ref().to_vec())])?;
        Ok(self.partition(group, &encoded))
    }

    /// Execute an async closure concurrently across multiple partitions using
    /// Tokio tasks (zero OS thread spawning).
    pub async fn fan_out_partitions<F, Fut, T>(
        &self,
        group: &str,
        keys: Vec<Vec<u8>>,
        f: F,
    ) -> Vec<Result<T, MorzeDbError>>
    where
        F: Fn(AsyncPartitionHandle) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<T, MorzeDbError>> + Send + 'static,
        T: Send + 'static,
    {
        let f = Arc::new(f);
        let mut handles = Vec::with_capacity(keys.len());
        for key in keys {
            let part = self.partition(group, &key);
            let func = Arc::clone(&f);
            handles.push(tokio::spawn(async move { func(part).await }));
        }
        let mut results = Vec::with_capacity(handles.len());
        for h in handles {
            match h.await {
                Ok(res) => results.push(res),
                Err(join_err) => results.push(Err(MorzeDbError::Cluster(format!(
                    "fan_out task failed: {join_err}"
                )))),
            }
        }
        results
    }

    fn first_anchor(&self) -> Result<String, MorzeDbError> {
        self.config
            .anchor_addrs
            .first()
            .cloned()
            .ok_or_else(|| MorzeDbError::Cluster("no anchor addresses configured".to_string()))
    }
}

/// Async handle targeting a single `(group, partition_key)`.
#[derive(Clone)]
pub struct AsyncPartitionHandle {
    client: AsyncMorzeDb,
    group: String,
    partition_key: Vec<u8>,
}

impl AsyncPartitionHandle {
    pub fn group(&self) -> &str {
        &self.group
    }

    pub fn partition_key(&self) -> &[u8] {
        &self.partition_key
    }

    async fn call(&self, req: RpcRequest) -> Result<RpcResponse, MorzeDbError> {
        self.client
            .call_op(DbOp::Routed {
                group: self.group.clone(),
                partition_key: self.partition_key.clone(),
                req,
            })
            .await
    }

    pub async fn exec(&self, sql: &str, params: Vec<SqlValue>) -> Result<u64, MorzeDbError> {
        match self
            .call(RpcRequest::Exec {
                shard_id: 0,
                route_epoch: 0,
                request_id: self.client.alloc_req_id(),
                sql: sql.to_string(),
                params,
            })
            .await?
        {
            RpcResponse::Exec { rows_affected, .. } => Ok(rows_affected),
            other => Err(MorzeDbError::Cluster(format!(
                "unexpected Exec response: {other:?}"
            ))),
        }
    }

    pub async fn query(&self, sql: &str, params: Vec<SqlValue>) -> Result<Vec<Row>, MorzeDbError> {
        let mut cursor = Vec::new();
        let mut out = Vec::new();
        loop {
            match self
                .call(RpcRequest::Query {
                    shard_id: 0,
                    route_epoch: 0,
                    sql: sql.to_string(),
                    params: params.clone(),
                    limit: MAX_ROWS_PER_PAGE as u32,
                    cursor: cursor.clone(),
                })
                .await?
            {
                RpcResponse::Query {
                    columns,
                    rows,
                    next_cursor,
                    has_more,
                } => {
                    out.extend(
                        rows.into_iter()
                            .map(|r| Row::new(columns.clone(), r.values)),
                    );
                    if !has_more || next_cursor.is_empty() || next_cursor == cursor {
                        break;
                    }
                    cursor = next_cursor;
                }
                other => {
                    return Err(MorzeDbError::Cluster(format!(
                        "unexpected Query response: {other:?}"
                    )));
                }
            }
        }
        Ok(out)
    }

    pub async fn query_as<T: FromRow>(
        &self,
        sql: &str,
        params: Vec<SqlValue>,
    ) -> Result<Vec<T>, MorzeDbError> {
        let rows = self.query(sql, params).await?;
        rows.iter().map(T::from_row).collect()
    }

    pub async fn scan_range(
        &self,
        cf_id: u32,
        low_key: &[u8],
        high_key: &[u8],
        limit: u32,
    ) -> Result<Vec<KvPair>, MorzeDbError> {
        match self
            .call(RpcRequest::ScanRange {
                shard_id: 0,
                route_epoch: 0,
                cf_id,
                low_key: low_key.to_vec(),
                high_key: high_key.to_vec(),
                limit,
            })
            .await?
        {
            RpcResponse::ScanRange { pairs, .. } => Ok(pairs),
            other => Err(MorzeDbError::Cluster(format!(
                "unexpected ScanRange response: {other:?}"
            ))),
        }
    }

    pub async fn exec_batch(
        &self,
        statements: Vec<BatchStmt>,
    ) -> Result<ExecBatchResult, MorzeDbError> {
        match self
            .call(RpcRequest::ExecBatch {
                shard_id: 0,
                route_epoch: 0,
                request_id: self.client.alloc_req_id(),
                statements,
            })
            .await?
        {
            RpcResponse::ExecBatch { results, tx_seq } => Ok(ExecBatchResult { results, tx_seq }),
            other => Err(MorzeDbError::Cluster(format!(
                "unexpected ExecBatch response: {other:?}"
            ))),
        }
    }

    pub async fn begin_tx(&self) -> Result<AsyncTransaction, MorzeDbError> {
        let route = match self
            .client
            .resolve_key(&self.group, &self.partition_key)
            .await?
        {
            Some(r) => r,
            None => {
                self.client.sync_routes().await?;
                self.client
                    .resolve_key(&self.group, &self.partition_key)
                    .await?
                    .ok_or_else(|| MorzeDbError::NoRoute {
                        group: self.group.clone(),
                        key: self.partition_key.clone(),
                    })?
            }
        };
        let ttl_ms = self
            .client
            .config
            .request_timeout
            .as_millis()
            .min(u64::MAX as u128) as u64;
        match self
            .client
            .call_op(DbOp::Direct {
                addr: route.owner_addr.clone(),
                owner_lane: route.owner_lane,
                req: RpcRequest::TxBegin {
                    shard_id: route.shard_id,
                    route_epoch: route.route_epoch,
                    ttl_ms,
                },
            })
            .await?
        {
            RpcResponse::TxBegin { tx_id, .. } => Ok(AsyncTransaction {
                client: self.client.clone(),
                shard_id: route.shard_id,
                owner_addr: route.owner_addr,
                owner_lane: route.owner_lane,
                tx_id,
                finished: false,
            }),
            other => Err(MorzeDbError::Cluster(format!(
                "unexpected TxBegin response: {other:?}"
            ))),
        }
    }
}

/// Async interactive transaction pinned to the `(shard_id, owner_addr, owner_lane)`
/// where it began. Automatically enqueues a best-effort `TxRollback` on drop if
/// neither `commit` nor `rollback` was called.
pub struct AsyncTransaction {
    client: AsyncMorzeDb,
    shard_id: u64,
    owner_addr: String,
    owner_lane: u16,
    tx_id: u64,
    finished: bool,
}

impl AsyncTransaction {
    pub fn tx_id(&self) -> u64 {
        self.tx_id
    }

    pub fn shard_id(&self) -> u64 {
        self.shard_id
    }

    pub fn owner_addr(&self) -> &str {
        &self.owner_addr
    }

    pub fn owner_lane(&self) -> u16 {
        self.owner_lane
    }

    async fn call_pinned(&self, req: RpcRequest) -> Result<RpcResponse, MorzeDbError> {
        self.client
            .call_op(DbOp::Direct {
                addr: self.owner_addr.clone(),
                owner_lane: self.owner_lane,
                req,
            })
            .await
    }

    pub async fn exec(&mut self, sql: &str, params: Vec<SqlValue>) -> Result<u64, MorzeDbError> {
        match self
            .call_pinned(RpcRequest::TxStep {
                shard_id: self.shard_id,
                tx_id: self.tx_id,
                sql: sql.to_string(),
                params,
                savepoint_op: SavepointOp::None,
            })
            .await?
        {
            RpcResponse::TxStep { rows_affected, .. } => Ok(rows_affected),
            other => Err(MorzeDbError::Cluster(format!(
                "unexpected TxStep response: {other:?}"
            ))),
        }
    }

    pub async fn query(
        &mut self,
        sql: &str,
        params: Vec<SqlValue>,
    ) -> Result<Vec<Row>, MorzeDbError> {
        match self
            .call_pinned(RpcRequest::TxStep {
                shard_id: self.shard_id,
                tx_id: self.tx_id,
                sql: sql.to_string(),
                params,
                savepoint_op: SavepointOp::None,
            })
            .await?
        {
            RpcResponse::TxStep { columns, rows, .. } => Ok(rows
                .into_iter()
                .map(|r| Row::new(columns.clone(), r.values))
                .collect()),
            other => Err(MorzeDbError::Cluster(format!(
                "unexpected TxStep response: {other:?}"
            ))),
        }
    }

    pub async fn commit(mut self) -> Result<u64, MorzeDbError> {
        self.finished = true;
        match self
            .call_pinned(RpcRequest::TxCommit {
                shard_id: self.shard_id,
                tx_id: self.tx_id,
                request_id: self.client.alloc_req_id(),
            })
            .await?
        {
            RpcResponse::TxCommit { committed_seq } => Ok(committed_seq),
            other => Err(MorzeDbError::Cluster(format!(
                "unexpected TxCommit response: {other:?}"
            ))),
        }
    }

    pub async fn rollback(mut self) -> Result<(), MorzeDbError> {
        self.finished = true;
        match self
            .call_pinned(RpcRequest::TxRollback {
                shard_id: self.shard_id,
                tx_id: self.tx_id,
            })
            .await?
        {
            RpcResponse::TxRollback => Ok(()),
            other => Err(MorzeDbError::Cluster(format!(
                "unexpected TxRollback response: {other:?}"
            ))),
        }
    }
}

impl Drop for AsyncTransaction {
    fn drop(&mut self) {
        if !self.finished {
            let (reply, _) = oneshot::channel();
            let _ = self.client.cmd_tx.try_send(DriverCmd::Op {
                op: DbOp::Direct {
                    addr: self.owner_addr.clone(),
                    owner_lane: self.owner_lane,
                    req: RpcRequest::TxRollback {
                        shard_id: self.shard_id,
                        tx_id: self.tx_id,
                    },
                },
                reply,
            });
        }
    }
}

async fn run_driver(cfg: DbCoreConfig, mut cmd_rx: mpsc::Receiver<DriverCmd>) {
    let base_wall_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_millis()
        .min(u64::MAX as u128) as u64;
    let base_mono = Instant::now();
    let mut core = DbClientCore::new(cfg);
    let mut pending: HashMap<DbOpId, ReplyTx> = HashMap::new();
    let mut conns: HashMap<u64, ConnTask> = HashMap::new();
    let (ev_tx, mut ev_rx) = mpsc::channel::<ClientEvent>(IO_EVENT_CHANNEL_CAP);
    let mut actions = Vec::new();
    let mut done = Vec::new();

    loop {
        let now_ms = mono_wall_ms(base_wall_ms, base_mono);
        actions.clear();
        core.poll_actions(now_ms, &mut actions);
        for action in actions.drain(..) {
            match action {
                ClientAction::Connect { conn_id, addr, .. } => {
                    let (send_tx, send_rx) = mpsc::channel::<Vec<u8>>(CONN_SEND_CHANNEL_CAP);
                    let ev = ev_tx.clone();
                    let handle = tokio::spawn(conn_task(conn_id, addr, send_rx, ev));
                    conns.insert(conn_id, ConnTask { send_tx, handle });
                }
                ClientAction::Send { conn_id, bytes } => {
                    if let Some(task) = conns.get(&conn_id) {
                        if task.send_tx.try_send(bytes).is_err() {
                            core.handle_event(
                                ClientEvent::SendFailed {
                                    conn_id,
                                    reason: "connection send queue full or closed".to_string(),
                                },
                                now_ms,
                            );
                        }
                    } else {
                        core.handle_event(
                            ClientEvent::SendFailed {
                                conn_id,
                                reason: "connection task missing".to_string(),
                            },
                            now_ms,
                        );
                    }
                }
                ClientAction::Close { conn_id } => {
                    if let Some(task) = conns.remove(&conn_id) {
                        task.handle.abort();
                    }
                }
            }
        }

        done.clear();
        core.poll_completions(&mut done);
        for DbCompletion { op_id, result } in done.drain(..) {
            if let Some(tx) = pending.remove(&op_id) {
                let _ = tx.send(result);
            }
        }

        let sleep_deadline = core.next_deadline_ms().map(|deadline_ms| {
            let wait_ms = deadline_ms.saturating_sub(mono_wall_ms(base_wall_ms, base_mono));
            Instant::now() + Duration::from_millis(wait_ms)
        });

        tokio::select! {
            cmd = cmd_rx.recv() => {
                match cmd {
                    Some(DriverCmd::Op { op, reply }) => {
                        let op_id = core.submit(op, mono_wall_ms(base_wall_ms, base_mono));
                        pending.insert(op_id, reply);
                    }
                    Some(DriverCmd::RegisterGroup { name, group_id }) => {
                        core.route_table_mut().register_group(&name, group_id);
                    }
                    Some(DriverCmd::ResolveKey {
                        group,
                        partition_key,
                        reply,
                    }) => {
                        let _ = reply.send(core.route_table().resolve_key(&group, &partition_key));
                    }
                    None => break,
                }
            }
            Some(ev) = ev_rx.recv() => {
                if let ClientEvent::Closed { conn_id, .. }
                | ClientEvent::ConnectFailed { conn_id, .. } = &ev
                {
                    conns.remove(conn_id);
                }
                core.handle_event(ev, mono_wall_ms(base_wall_ms, base_mono));
            }
            () = async {
                match sleep_deadline {
                    Some(dl) => tokio::time::sleep_until(dl).await,
                    None => std::future::pending::<()>().await,
                }
            } => {}
        }
    }

    for (_, task) in conns.drain() {
        task.handle.abort();
    }
}

async fn conn_task(
    conn_id: u64,
    addr: String,
    mut send_rx: mpsc::Receiver<Vec<u8>>,
    ev_tx: mpsc::Sender<ClientEvent>,
) {
    let stream = match TcpStream::connect(&addr).await {
        Ok(s) => {
            let _ = s.set_nodelay(true);
            s
        }
        Err(err) => {
            let _ = ev_tx
                .send(ClientEvent::ConnectFailed {
                    conn_id,
                    reason: err.to_string(),
                })
                .await;
            return;
        }
    };
    if ev_tx
        .send(ClientEvent::Connected { conn_id })
        .await
        .is_err()
    {
        return;
    }

    let (mut reader, mut writer) = stream.into_split();
    let ev_write = ev_tx.clone();
    let write_task = tokio::spawn(async move {
        while let Some(bytes) = send_rx.recv().await {
            if let Err(err) = writer.write_all(&bytes).await {
                let _ = ev_write
                    .send(ClientEvent::SendFailed {
                        conn_id,
                        reason: err.to_string(),
                    })
                    .await;
                break;
            }
        }
    });
    struct AbortOnDrop(tokio::task::AbortHandle);
    impl Drop for AbortOnDrop {
        fn drop(&mut self) {
            self.0.abort();
        }
    }
    let _write_guard = AbortOnDrop(write_task.abort_handle());

    let mut read_buf = vec![0u8; READ_BUF_LEN];
    loop {
        match reader.read(&mut read_buf).await {
            Ok(0) => {
                let _ = ev_tx
                    .send(ClientEvent::Closed {
                        conn_id,
                        reason: "peer closed connection".to_string(),
                    })
                    .await;
                break;
            }
            Ok(n) => {
                if ev_tx
                    .send(ClientEvent::Recv {
                        conn_id,
                        bytes: read_buf[..n].to_vec(),
                    })
                    .await
                    .is_err()
                {
                    break;
                }
            }
            Err(err) => {
                let _ = ev_tx
                    .send(ClientEvent::Closed {
                        conn_id,
                        reason: err.to_string(),
                    })
                    .await;
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use morzedb_proto::{
        decode_request_envelope, encode_response, ShardRouteInfo, SqlRow, TableGroupInfo,
        MAX_FRAME_BYTES,
    };
    use tokio::net::TcpListener;

    async fn read_frame(stream: &mut TcpStream) -> Option<Vec<u8>> {
        let mut len_buf = [0u8; 4];
        if stream.read_exact(&mut len_buf).await.is_err() {
            return None;
        }
        let len = u32::from_le_bytes(len_buf) as usize;
        assert!(len <= MAX_FRAME_BYTES);
        let mut body = vec![0u8; len];
        stream.read_exact(&mut body).await.ok()?;
        Some(body)
    }

    async fn write_frame(stream: &mut TcpStream, resp: &RpcResponse) {
        let body = encode_response(resp).expect("encode resp");
        let mut frame = Vec::with_capacity(4 + body.len());
        frame.extend_from_slice(&(body.len() as u32).to_le_bytes());
        frame.extend_from_slice(&body);
        stream.write_all(&frame).await.expect("write frame");
    }

    #[tokio::test]
    async fn async_query_paginates_and_tx_drop_sends_pinned_rollback() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local_addr").to_string();
        let addr_for_srv = addr.clone();

        let (rollback_tx, rollback_rx) = oneshot::channel::<(u64, u64)>();
        let rollback_tx = Arc::new(tokio::sync::Mutex::new(Some(rollback_tx)));

        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let addr_s = addr_for_srv.clone();
                let rtx = Arc::clone(&rollback_tx);
                tokio::spawn(async move {
                    while let Some(body) = read_frame(&mut sock).await {
                        let env = decode_request_envelope(&body).expect("decode env");
                        let resp = match env.request {
                            RpcRequest::SyncRoutes { .. } => RpcResponse::SyncRoutes {
                                routes: vec![ShardRouteInfo {
                                    shard_id: 7,
                                    group_id: 1,
                                    low_key: vec![],
                                    high_key: vec![],
                                    owner_node_id: 1,
                                    owner_addr: addr_s.clone(),
                                    host_lease_epoch: 1,
                                    route_epoch: 1,
                                    size_bytes: 0,
                                    state: "active".to_string(),
                                    owner_lane: 2,
                                }],
                                latest_route_epoch: 1,
                                has_more: false,
                                table_groups: vec![TableGroupInfo {
                                    group_id: 1,
                                    group_name: "g".to_string(),
                                    shard_strategy: "range".to_string(),
                                    schema_version: 1,
                                    ddl_sql: String::new(),
                                }],
                            },
                            RpcRequest::Query { cursor, .. } => {
                                if cursor.is_empty() {
                                    RpcResponse::Query {
                                        columns: vec!["v".to_string()],
                                        rows: vec![SqlRow {
                                            values: vec![SqlValue::Int(1)],
                                        }],
                                        next_cursor: b"c1".to_vec(),
                                        has_more: true,
                                    }
                                } else {
                                    assert_eq!(cursor, b"c1");
                                    RpcResponse::Query {
                                        columns: vec!["v".to_string()],
                                        rows: vec![SqlRow {
                                            values: vec![SqlValue::Int(2)],
                                        }],
                                        next_cursor: Vec::new(),
                                        has_more: false,
                                    }
                                }
                            }
                            RpcRequest::TxBegin { shard_id, .. } => {
                                assert_eq!(shard_id, 7);
                                RpcResponse::TxBegin {
                                    tx_id: 42,
                                    expires_at_ms: 99_999,
                                }
                            }
                            RpcRequest::TxRollback { shard_id, tx_id } => {
                                if let Some(tx) = rtx.lock().await.take() {
                                    let _ = tx.send((shard_id, tx_id));
                                }
                                RpcResponse::TxRollback
                            }
                            other => panic!("unexpected req: {other:?}"),
                        };
                        write_frame(&mut sock, &resp).await;
                    }
                });
            }
        });

        let client = AsyncMorzeDb::connect(ClientConfig::new([addr.as_str()]))
            .await
            .expect("connect");
        let part = client.partition("g", b"k");

        let rows = part.query("SELECT v FROM t", Vec::new()).await.expect("query");
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].get::<i64>(0).unwrap(), 1);
        assert_eq!(rows[1].get::<i64>(0).unwrap(), 2);

        {
            let tx = part.begin_tx().await.expect("begin_tx");
            assert_eq!(tx.shard_id(), 7);
            assert_eq!(tx.owner_addr(), addr);
            assert_eq!(tx.owner_lane(), 2);
            assert_eq!(tx.tx_id(), 42);
            // drop without commit/rollback
        }

        let (rb_shard, rb_tx) = tokio::time::timeout(Duration::from_secs(2), rollback_rx)
            .await
            .expect("rollback timed out")
            .expect("rollback channel closed");
        assert_eq!((rb_shard, rb_tx), (7, 42));

        srv.abort();
    }
}
