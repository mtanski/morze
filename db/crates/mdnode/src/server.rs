//! `MdnodeServer`: TCP framed RPC server driving shared-nothing lanes.

use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender, TrySendError};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use morzedb_proto::{
    decode_request, encode_response, ErrorCode, RpcErrorPayload, RpcRequest, RpcResponse,
    MAX_FRAME_BYTES,
};
use rtrb::{Consumer, RingBuffer};

use crate::cleanup::{PendingManifestGc, DEFAULT_MANIFEST_GC_GRACE_MS};
use crate::cluster::{now_ms, ClusterMetaStore, HostLeaseManager, InMemoryClusterStore, LeaseStatus};
use crate::config::MdnodeConfig;
use crate::lane::{BgJob, LaneRequest, LaneState, BG_RING_CAP};
use crate::meta::ShardZero;
use crate::outbox::TempPinTable;

/// Maximum concurrent client TCP connections accepted by an `mdnode` server.
const MAX_CONNECTIONS: usize = 256;
/// Maximum time a connection thread waits for a lane reply before failing the request.
const REPLY_TIMEOUT: Duration = Duration::from_secs(10);

struct ConnGuard(Arc<AtomicUsize>);

impl Drop for ConnGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Running `mdnode` server instance.
pub struct MdnodeServer {
    cfg: MdnodeConfig,
    local_addr: SocketAddr,
    cluster_store: Arc<dyn ClusterMetaStore>,
    shard_zero: ShardZero,
    lease_mgr: Option<HostLeaseManager>,
    lease_status: Arc<LeaseStatus>,
    stopping: Arc<AtomicBool>,
    lane_senders: Vec<SyncSender<LaneRequest>>,
    lane_handles: Vec<JoinHandle<()>>,
    bg_handle: Option<JoinHandle<()>>,
    accept_handle: Option<JoinHandle<()>>,
    bg_jobs_processed: Arc<AtomicU64>,
}

impl MdnodeServer {
    /// Start an `MdnodeServer` backed by the provided [`ClusterMetaStore`].
    pub fn start_with_store(
        cfg: MdnodeConfig,
        cluster_store: Arc<dyn ClusterMetaStore>,
    ) -> Result<Self, String> {
        let cfg = cfg.normalized();
        let listener = TcpListener::bind(cfg.bind_addr)
            .map_err(|e| format!("failed to bind {}: {e}", cfg.bind_addr))?;
        let local_addr = listener
            .local_addr()
            .map_err(|e| format!("failed to read local_addr: {e}"))?;
        listener
            .set_nonblocking(true)
            .map_err(|e| format!("failed to set listener nonblocking: {e}"))?;

        let mut cfg = cfg;
        cfg.bind_addr = local_addr;

        // Acquire initial host lease and launch isolated renewal thread.
        let lease_mgr = HostLeaseManager::start(
            cfg.node_id,
            local_addr.to_string(),
            cfg.lease_ttl_ms,
            Arc::clone(&cluster_store),
        )?;
        let lease_status = Arc::clone(lease_mgr.status());

        // Load or initialize Shard 0 metadata.
        let shard_zero = ShardZero::load_or_new(cluster_store.as_ref())?.with_node_id(cfg.node_id);
        // Ensure default shard 1 is registered so initial health/sync_routes see it.
        shard_zero.ensure_shard(
            1,
            1,
            cfg.node_id,
            &local_addr.to_string(),
            lease_status.epoch(),
        );

        let stopping = Arc::new(AtomicBool::new(false));
        let bg_jobs_processed = Arc::new(AtomicU64::new(0));
        let shared_temp_pins = Arc::new(Mutex::new(TempPinTable::new()));

        let mut lane_senders = Vec::with_capacity(cfg.lanes);
        let mut lane_handles = Vec::with_capacity(cfg.lanes);
        let mut bg_consumers: Vec<Consumer<BgJob>> = Vec::with_capacity(cfg.lanes);

        for lane_idx in 0..cfg.lanes {
            let (tx, rx): (SyncSender<LaneRequest>, Receiver<LaneRequest>) =
                mpsc::sync_channel(cfg.ingress_channel_cap);
            let (bg_tx, bg_rx) = RingBuffer::<BgJob>::new(BG_RING_CAP);
            lane_senders.push(tx);
            bg_consumers.push(bg_rx);

            let lane_cfg = cfg.clone();
            let lane_store = Arc::clone(&cluster_store);
            let lane_s0 = shard_zero.clone();
            let lane_lease = Arc::clone(&lease_status);
            let lane_stop = Arc::clone(&stopping);
            let lane_pins = Arc::clone(&shared_temp_pins);

            let handle = thread::Builder::new()
                .name(format!("mdnode-lane-{}-{lane_idx}", cfg.node_id))
                .spawn(move || {
                    let state = LaneState::new(
                        lane_idx,
                        &lane_cfg,
                        lane_store,
                        lane_s0,
                        lane_lease,
                        bg_tx,
                        lane_pins,
                    );
                    while !lane_stop.load(Ordering::Acquire) {
                        match rx.recv_timeout(Duration::from_millis(25)) {
                            Ok(req) => {
                                let resp = state.handle_request(req.req);
                                let _ = req.reply.send(resp);
                            }
                            Err(mpsc::RecvTimeoutError::Timeout) => {
                                state.reap_expired_txs();
                            }
                            Err(mpsc::RecvTimeoutError::Disconnected) => break,
                        }
                    }
                    // Drain remaining queued requests before flushing on shutdown.
                    while let Ok(req) = rx.try_recv() {
                        let resp = state.handle_request(req.req);
                        let _ = req.reply.send(resp);
                    }
                    state.flush_and_shutdown();
                })
                .map_err(|e| format!("failed to spawn lane thread {lane_idx}: {e}"))?;
            lane_handles.push(handle);
        }

        // Background worker draining rtrb SPSC rings from all lanes.
        let bg_stop = Arc::clone(&stopping);
        let bg_count = Arc::clone(&bg_jobs_processed);
        let bg_store = Arc::clone(&cluster_store);
        let bg_pins = Arc::clone(&shared_temp_pins);
        let bg_node_id = cfg.node_id;
        let bg_handle = thread::Builder::new()
            .name(format!("mdnode-bg-{}", cfg.node_id))
            .spawn(move || {
                let mut pending_gc = PendingManifestGc::new(DEFAULT_MANIFEST_GC_GRACE_MS);
                while !bg_stop.load(Ordering::Acquire) {
                    let mut did_work = false;
                    for cons in &mut bg_consumers {
                        while let Ok(job) = cons.pop() {
                            process_bg_job(
                                bg_node_id,
                                job,
                                &mut pending_gc,
                                bg_store.as_ref(),
                                &bg_pins,
                            );
                            bg_count.fetch_add(1, Ordering::Relaxed);
                            did_work = true;
                        }
                    }
                    if !pending_gc.is_empty() {
                        drain_gc_with_pins(bg_node_id, &mut pending_gc, bg_store.as_ref(), &bg_pins);
                    }
                    if !did_work {
                        thread::sleep(Duration::from_millis(10));
                    }
                }
                for cons in &mut bg_consumers {
                    while let Ok(job) = cons.pop() {
                        process_bg_job(
                            bg_node_id,
                            job,
                            &mut pending_gc,
                            bg_store.as_ref(),
                            &bg_pins,
                        );
                        bg_count.fetch_add(1, Ordering::Relaxed);
                    }
                }
                drain_gc_with_pins(bg_node_id, &mut pending_gc, bg_store.as_ref(), &bg_pins);
            })
            .map_err(|e| format!("failed to spawn bg worker thread: {e}"))?;

        // TCP accept loop dispatching bounded per-connection threads.
        let acc_stop = Arc::clone(&stopping);
        let acc_senders = lane_senders.clone();
        let acc_node_id = cfg.node_id;
        let acc_addr = local_addr.to_string();
        let acc_s0 = shard_zero.clone();
        let active_conns = Arc::new(AtomicUsize::new(0));
        let accept_handle = thread::Builder::new()
            .name(format!("mdnode-accept-{}", cfg.node_id))
            .spawn(move || {
                while !acc_stop.load(Ordering::Acquire) {
                    match listener.accept() {
                        Ok((stream, _peer)) => {
                            let prev = active_conns.fetch_add(1, Ordering::AcqRel);
                            if prev >= MAX_CONNECTIONS {
                                active_conns.fetch_sub(1, Ordering::AcqRel);
                                drop(stream);
                                continue;
                            }
                            let _ = stream.set_nodelay(true);
                            let _ = stream.set_nonblocking(false);
                            let _ = stream.set_read_timeout(Some(Duration::from_millis(200)));
                            let conn_stop = Arc::clone(&acc_stop);
                            let conn_senders = acc_senders.clone();
                            let conn_addr = acc_addr.clone();
                            let conn_s0 = acc_s0.clone();
                            let conn_guard = ConnGuard(Arc::clone(&active_conns));
                            let _ = thread::Builder::new()
                                .name(format!("mdnode-conn-{acc_node_id}"))
                                .spawn(move || {
                                    let _guard = conn_guard;
                                    serve_connection(
                                        stream,
                                        conn_stop,
                                        conn_senders,
                                        acc_node_id,
                                        conn_addr,
                                        conn_s0,
                                    );
                                });
                        }
                        Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
                            thread::sleep(Duration::from_millis(5));
                        }
                        Err(_) => {
                            if acc_stop.load(Ordering::Acquire) {
                                break;
                            }
                            thread::sleep(Duration::from_millis(10));
                        }
                    }
                }
            })
            .map_err(|e| format!("failed to spawn accept thread: {e}"))?;

        Ok(Self {
            cfg,
            local_addr,
            cluster_store,
            shard_zero,
            lease_mgr: Some(lease_mgr),
            lease_status,
            stopping,
            lane_senders,
            lane_handles,
            bg_handle: Some(bg_handle),
            accept_handle: Some(accept_handle),
            bg_jobs_processed,
        })
    }

    /// Start an `MdnodeServer` using an isolated [`InMemoryClusterStore`].
    pub fn start_in_memory(cfg: MdnodeConfig) -> Result<(Self, InMemoryClusterStore), String> {
        let store = InMemoryClusterStore::new();
        let server = Self::start_with_store(cfg, Arc::new(store.clone()))?;
        Ok((server, store))
    }

    /// Actual bound TCP socket address.
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Shared handle to `Shard 0` system metadata.
    pub fn shard_zero(&self) -> &ShardZero {
        &self.shard_zero
    }

    /// Shared host-lease status handle (useful for fault/fencing tests).
    pub fn lease_status(&self) -> &Arc<LeaseStatus> {
        &self.lease_status
    }

    /// Number of background `rtrb` jobs processed so far.
    pub fn bg_jobs_processed(&self) -> u64 {
        self.bg_jobs_processed.load(Ordering::Relaxed)
    }

    /// Node configuration.
    pub fn config(&self) -> &MdnodeConfig {
        &self.cfg
    }

    /// Gracefully stop ingress, flush lanes, snapshot `Shard 0`, and release host lease.
    pub fn shutdown(&mut self) {
        if self.stopping.swap(true, Ordering::AcqRel) {
            return;
        }
        if let Some(h) = self.accept_handle.take() {
            let _ = h.join();
        }
        // Drop lane senders so lanes wake up and flush.
        self.lane_senders.clear();
        for h in self.lane_handles.drain(..) {
            let _ = h.join();
        }
        if let Some(h) = self.bg_handle.take() {
            let _ = h.join();
        }
        // Persist Shard 0 snapshot after all lanes have flushed their manifests.
        if let Err(e) = self.shard_zero.save_snapshot(self.cluster_store.as_ref()) {
            eprintln!(
                "mdnode {}: failed to snapshot shard 0 during shutdown: {e}",
                self.cfg.node_id
            );
        }
        // Release host lease and stop renewal thread.
        if let Some(mut lm) = self.lease_mgr.take() {
            lm.shutdown();
        }
    }
}

impl Drop for MdnodeServer {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn drain_gc_with_pins(
    node_id: u64,
    pending_gc: &mut PendingManifestGc,
    store: &dyn ClusterMetaStore,
    shared_pins: &Mutex<TempPinTable>,
) {
    let now = now_ms();
    {
        let mut pins = shared_pins.lock().expect("temp pins lock poisoned");
        pins.reap_expired(now);
    }
    let res = pending_gc.drain_ready_checked(now, store, |chunk_id, ts| {
        let pins = shared_pins.lock().expect("temp pins lock poisoned");
        pins.is_pinned(&chunk_id.to_le_bytes(), ts)
    });
    if let Err(e) = res {
        eprintln!("mdnode {node_id}: manifest GC drain error: {e}");
    }
}

fn process_bg_job(
    node_id: u64,
    job: BgJob,
    pending_gc: &mut PendingManifestGc,
    store: &dyn ClusterMetaStore,
    shared_pins: &Mutex<TempPinTable>,
) {
    match job {
        BgJob::Compact { .. }
        | BgJob::AutoSplit { .. }
        | BgJob::DrainOutbox { .. }
        | BgJob::ShardFlushed { .. } => {
            drain_gc_with_pins(node_id, pending_gc, store, shared_pins);
        }
        BgJob::GcManifests {
            obsolete_chunk_id,
            obsolete_at_ms,
        } => {
            if let Some(cid) = obsolete_chunk_id {
                pending_gc.enqueue(cid, obsolete_at_ms);
            }
            drain_gc_with_pins(node_id, pending_gc, store, shared_pins);
        }
    }
}

fn target_lane_for_request(req: &RpcRequest, lane_count: usize) -> usize {
    if lane_count <= 1 {
        return 0;
    }
    let shard_id = match req {
        RpcRequest::Exec { shard_id, .. }
        | RpcRequest::Query { shard_id, .. }
        | RpcRequest::TxBegin { shard_id, .. }
        | RpcRequest::TxStep { shard_id, .. }
        | RpcRequest::TxCommit { shard_id, .. }
        | RpcRequest::TxRollback { shard_id, .. }
        | RpcRequest::Split { shard_id, .. }
        | RpcRequest::Compact { shard_id, .. }
        | RpcRequest::ScanRange { shard_id, .. }
        | RpcRequest::SkipScanPrefixes { shard_id, .. } => *shard_id,
        RpcRequest::OutboxApply {
            target_shard_id, ..
        } => *target_shard_id,
        RpcRequest::Ddl { .. } => 1,
        RpcRequest::TempPin { .. }
        | RpcRequest::SyncRoutes { .. }
        | RpcRequest::Health => 0,
    };
    (shard_id as usize) % lane_count
}

fn serve_connection(
    mut stream: TcpStream,
    stopping: Arc<AtomicBool>,
    lane_senders: Vec<SyncSender<LaneRequest>>,
    node_id: u64,
    owner_addr: String,
    shard_zero: ShardZero,
) {
    let mut len_buf = [0u8; 4];
    while !stopping.load(Ordering::Acquire) {
        match read_exact_or_timeout(&mut stream, &mut len_buf, &stopping) {
            Ok(true) => {}
            Ok(false) => return,
            Err(_) => return,
        }
        let frame_len = u32::from_le_bytes(len_buf) as usize;
        // Validate frame length BEFORE allocating any buffer.
        if frame_len == 0 || frame_len > MAX_FRAME_BYTES {
            let err_resp = RpcResponse::Error(RpcErrorPayload {
                code: ErrorCode::InvalidArgument,
                message: format!("invalid frame length: {frame_len}"),
                latest_route_epoch: shard_zero.latest_route_epoch(),
                owner_node_id: node_id,
                owner_addr: owner_addr.clone(),
            });
            let _ = write_frame(&mut stream, &err_resp);
            return;
        }
        let mut payload = vec![0u8; frame_len];
        match read_exact_or_timeout(&mut stream, &mut payload, &stopping) {
            Ok(true) => {}
            Ok(false) => return,
            Err(_) => return,
        }
        let resp = match decode_request(&payload) {
            Ok(req) => {
                let lane_idx = target_lane_for_request(&req, lane_senders.len());
                let (reply_tx, reply_rx) = mpsc::channel();
                match lane_senders[lane_idx].try_send(LaneRequest {
                    req,
                    reply: reply_tx,
                }) {
                    Ok(()) => match reply_rx.recv_timeout(REPLY_TIMEOUT) {
                        Ok(r) => r,
                        Err(mpsc::RecvTimeoutError::Timeout) => RpcResponse::Error(RpcErrorPayload {
                            code: ErrorCode::IoError,
                            message: "lane reply timed out".to_string(),
                            latest_route_epoch: shard_zero.latest_route_epoch(),
                            owner_node_id: node_id,
                            owner_addr: owner_addr.clone(),
                        }),
                        Err(mpsc::RecvTimeoutError::Disconnected) => {
                            RpcResponse::Error(RpcErrorPayload {
                                code: ErrorCode::IoError,
                                message: "lane dropped reply channel".to_string(),
                                latest_route_epoch: shard_zero.latest_route_epoch(),
                                owner_node_id: node_id,
                                owner_addr: owner_addr.clone(),
                            })
                        }
                    },
                    Err(TrySendError::Full(_)) => RpcResponse::Error(RpcErrorPayload {
                        code: ErrorCode::Overloaded,
                        message: "lane ingress channel saturated".to_string(),
                        latest_route_epoch: shard_zero.latest_route_epoch(),
                        owner_node_id: node_id,
                        owner_addr: owner_addr.clone(),
                    }),
                    Err(TrySendError::Disconnected(_)) => RpcResponse::Error(RpcErrorPayload {
                        code: ErrorCode::IoError,
                        message: "lane shutting down".to_string(),
                        latest_route_epoch: shard_zero.latest_route_epoch(),
                        owner_node_id: node_id,
                        owner_addr: owner_addr.clone(),
                    }),
                }
            }
            Err(e) => RpcResponse::Error(RpcErrorPayload {
                code: ErrorCode::InvalidArgument,
                message: format!("decode request failed: {e}"),
                latest_route_epoch: shard_zero.latest_route_epoch(),
                owner_node_id: node_id,
                owner_addr: owner_addr.clone(),
            }),
        };
        if write_frame(&mut stream, &resp).is_err() {
            return;
        }
    }
}

fn read_exact_or_timeout(
    stream: &mut TcpStream,
    buf: &mut [u8],
    stopping: &AtomicBool,
) -> io::Result<bool> {
    let mut offset = 0usize;
    while offset < buf.len() {
        match stream.read(&mut buf[offset..]) {
            Ok(0) => return Ok(false),
            Ok(n) => offset += n,
            Err(ref e)
                if e.kind() == io::ErrorKind::WouldBlock
                    || e.kind() == io::ErrorKind::TimedOut =>
            {
                if stopping.load(Ordering::Acquire) {
                    return Ok(false);
                }
                continue;
            }
            Err(e) => return Err(e),
        }
    }
    Ok(true)
}

fn write_frame(stream: &mut TcpStream, resp: &RpcResponse) -> io::Result<()> {
    let bytes = encode_response(resp)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    let len = u32::try_from(bytes.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "response too large"))?;
    stream.write_all(&len.to_le_bytes())?;
    stream.write_all(&bytes)?;
    stream.flush()
}
