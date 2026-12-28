//! Single-threaded `cnode` consensus server running `raft::RawNode<RedbRaftStorage>`
//! + `ClusterMap` + `shinkansen::Session<BatchIoUring>` with no Tokio runtime.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::io;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use prost::Message as ProstMessage;
use raft::eraftpb::{
    ConfChangeSingle, ConfChangeType, ConfChangeV2, ConfState, Entry, EntryType,
    Message as RaftMessage, Snapshot,
};
use raft::{Config as RaftConfig, RawNode, StateRole, Storage};
use shinkansen::bearer::BatchIoUring;
use shinkansen::client::{Session, SubmitError};
use shinkansen::rpc::dispatch::{
    Event, HandlerOutcome, Reply, Request, RpcHandler, CODE_OVERLOADED,
};
use shinkansen::transport::Budget;
use slog::{o, Logger};

use crate::capnp_codec::{
    GetMapBody, GetMapReq, GetMapResp, KvGetReq, KvGetResp, KvListReq, KvListResp, LeaseGetReq,
    LeaseGetResp, LeaseListReq, LeaseListResp,
};
use crate::kv::{KvEntry, LeaseRecord};
use crate::map::{CnodeCommand, MapDelta, NodeState};
use crate::raft_store::RedbRaftStorage;
use crate::state::CnodeState;
use crate::wire::{
    Anchor, CnodeStatus, ConfChangeReq, CODE_INVALID_REQ, CODE_NOT_LEADER, CODE_RAFT_ERR,
    CODE_TXN_FAILED, MORZE_PROTOCOL_VERSION, OP_CONF_CHANGE, OP_GET_MAP, OP_KV_GET, OP_KV_LIST,
    OP_LEASE_GET, OP_LEASE_LIST, OP_PROPOSE, OP_RAFT_SNAP_CHUNK, OP_RAFT_STEP, OP_STATUS,
};

const TICK_INTERVAL: Duration = Duration::from_millis(50);
const LEASE_CHECK_INTERVAL: Duration = Duration::from_secs(1);
const SERVER_FRAME_SIZE: usize = 65_507;
const CLIENT_FRAME_SIZE: usize = 65_507;
const RPC_TIMEOUT_MS: u64 = 5_000;
const SNAPSHOT_INTERVAL: u64 = 2048;
const MAX_LEASE_MS: u64 = 60_000;
const MAX_OUTBOUND_QUEUE_PER_PEER: usize = 256;
const PROPOSAL_CTX_LEN: usize = 24;

const MAX_MAP_DELTAS: usize = 256;
const MAX_DELTA_RESP_BYTES: usize = 768 * 1024;
const DEFAULT_MAP_CHUNK_BYTES: usize = 512 * 1024;
const MAX_MAP_CHUNK_BYTES: usize = 512 * 1024;

const DEFAULT_LIST_LIMIT: usize = 1024;
const MAX_LIST_PAGE_BYTES: usize = 512 * 1024;

const RAFT_SNAP_CHUNK_BYTES: usize = 512 * 1024;
const RAFT_SNAP_CHUNK_HEADER_LEN: usize = 32;
const RAFT_SNAP_STALE_MS: u64 = 30_000;
const RAFT_SNAP_MAX_INFLIGHT: usize = 8;
const RAFT_SNAP_MAX_BYTES: usize = MAX_SNAPSHOT_PACKED_BYTES + 1024 * 1024;
const RAFT_SNAP_MAX_CHUNKS: u32 = (RAFT_SNAP_MAX_BYTES / RAFT_SNAP_CHUNK_BYTES + 2) as u32;
const RAFT_STEP_DIRECT_MAX_BYTES: usize = 768 * 1024;
const MAX_SNAPSHOT_PACKED_BYTES: usize = 32 * 1024 * 1024;

type ProposalKey = (u64, u64, u64);

/// Configuration for spawning a `CnodeServer`.
#[derive(Debug, Clone)]
pub struct CnodeConfig {
    pub id: u64,
    pub anchor: Anchor,
    pub data_path: PathBuf,
    pub bind: SocketAddr,
    /// Raft election tick count (each tick is 50 ms). Default: 10 (500 ms).
    pub election_tick: usize,
    /// Raft heartbeat tick count (each tick is 50 ms). Default: 3 (150 ms).
    pub heartbeat_tick: usize,
}

impl CnodeConfig {
    pub fn new(id: u64, anchor: Anchor, data_path: PathBuf, bind: SocketAddr) -> Self {
        Self {
            id,
            anchor,
            data_path,
            bind,
            election_tick: 10,
            heartbeat_tick: 3,
        }
    }
}

/// Handle to a running background `CnodeServer` thread.
pub struct CnodeHandle {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    join: Option<JoinHandle<()>>,
}

impl CnodeHandle {
    /// Bound UDP address of this `cnode` server.
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Signal the server loop to stop.
    pub fn stop(&self) {
        self.stop.store(true, Ordering::SeqCst);
    }

    /// Stop and wait for the server thread to exit.
    pub fn join(&mut self) {
        self.stop();
        if let Some(handle) = self.join.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for CnodeHandle {
    fn drop(&mut self) {
        self.join();
    }
}

/// Incoming RPC captured by lightweight `shinkansen` handlers and processed
/// directly on the `CnodeServer` event loop without cross-thread locks.
enum IncomingReq {
    RaftStep {
        payload: Vec<u8>,
    },
    RaftSnapChunk {
        peer_key: u64,
        payload: Vec<u8>,
    },
    Propose {
        peer_key: u64,
        request_id: u64,
        payload: Vec<u8>,
    },
    GetMap {
        peer_key: u64,
        request_id: u64,
        payload: Vec<u8>,
    },
    Status {
        peer_key: u64,
        request_id: u64,
    },
    ConfChange {
        peer_key: u64,
        request_id: u64,
        payload: Vec<u8>,
    },
    KvGet {
        peer_key: u64,
        request_id: u64,
        payload: Vec<u8>,
    },
    KvList {
        peer_key: u64,
        request_id: u64,
        payload: Vec<u8>,
    },
    LeaseGet {
        peer_key: u64,
        request_id: u64,
        payload: Vec<u8>,
    },
    LeaseList {
        peer_key: u64,
        request_id: u64,
        payload: Vec<u8>,
    },
}

struct QueueHandler {
    op: u8,
    name: &'static str,
    tx: mpsc::SyncSender<IncomingReq>,
}

impl QueueHandler {
    fn enqueue_client(&self, req: IncomingReq) -> HandlerOutcome {
        match self.tx.try_send(req) {
            Ok(()) => HandlerOutcome::Pending,
            Err(mpsc::TrySendError::Full(_)) => {
                HandlerOutcome::Reply(Reply::err(CODE_OVERLOADED, "server busy"))
            }
            Err(mpsc::TrySendError::Disconnected(_)) => {
                HandlerOutcome::Reply(Reply::err(CODE_OVERLOADED, "server shutting down"))
            }
        }
    }
}

impl RpcHandler for QueueHandler {
    fn tag(&self) -> u8 {
        self.op
    }

    fn name(&self) -> &'static str {
        self.name
    }

    fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
        match self.op {
            OP_RAFT_STEP => match self.tx.try_send(IncomingReq::RaftStep {
                payload: req.payload.to_vec(),
            }) {
                Ok(()) => HandlerOutcome::Reply(Reply::ok(Vec::new())),
                Err(mpsc::TrySendError::Full(_)) => {
                    HandlerOutcome::Reply(Reply::err(CODE_OVERLOADED, "server busy"))
                }
                Err(mpsc::TrySendError::Disconnected(_)) => {
                    HandlerOutcome::Reply(Reply::err(CODE_OVERLOADED, "server shutting down"))
                }
            },
            OP_RAFT_SNAP_CHUNK => match self.tx.try_send(IncomingReq::RaftSnapChunk {
                peer_key: req.peer_key,
                payload: req.payload.to_vec(),
            }) {
                Ok(()) => HandlerOutcome::Reply(Reply::ok(Vec::new())),
                Err(mpsc::TrySendError::Full(_)) => {
                    HandlerOutcome::Reply(Reply::err(CODE_OVERLOADED, "server busy"))
                }
                Err(mpsc::TrySendError::Disconnected(_)) => {
                    HandlerOutcome::Reply(Reply::err(CODE_OVERLOADED, "server shutting down"))
                }
            },
            OP_PROPOSE => self.enqueue_client(IncomingReq::Propose {
                peer_key: req.peer_key,
                request_id: req.request_id,
                payload: req.payload.to_vec(),
            }),
            OP_GET_MAP => self.enqueue_client(IncomingReq::GetMap {
                peer_key: req.peer_key,
                request_id: req.request_id,
                payload: req.payload.to_vec(),
            }),
            OP_STATUS => self.enqueue_client(IncomingReq::Status {
                peer_key: req.peer_key,
                request_id: req.request_id,
            }),
            OP_CONF_CHANGE => self.enqueue_client(IncomingReq::ConfChange {
                peer_key: req.peer_key,
                request_id: req.request_id,
                payload: req.payload.to_vec(),
            }),
            OP_KV_GET => self.enqueue_client(IncomingReq::KvGet {
                peer_key: req.peer_key,
                request_id: req.request_id,
                payload: req.payload.to_vec(),
            }),
            OP_KV_LIST => self.enqueue_client(IncomingReq::KvList {
                peer_key: req.peer_key,
                request_id: req.request_id,
                payload: req.payload.to_vec(),
            }),
            OP_LEASE_GET => self.enqueue_client(IncomingReq::LeaseGet {
                peer_key: req.peer_key,
                request_id: req.request_id,
                payload: req.payload.to_vec(),
            }),
            OP_LEASE_LIST => self.enqueue_client(IncomingReq::LeaseList {
                peer_key: req.peer_key,
                request_id: req.request_id,
                payload: req.payload.to_vec(),
            }),
            _ => HandlerOutcome::Reply(Reply::err(CODE_INVALID_REQ, "unknown op")),
        }
    }
}

/// Single-threaded `cnode` consensus server.
pub struct CnodeServer {
    id: u64,
    raw_node: RawNode<RedbRaftStorage>,
    state: CnodeState,
    cached_map_epoch: u64,
    cached_map_bytes: Vec<u8>,
    cached_map_valid: bool,
    map_deltas: VecDeque<MapDelta>,
    server: Session<BatchIoUring>,
    local_addr: SocketAddr,
    incoming_rx: mpsc::Receiver<IncomingReq>,
    peers: HashMap<u64, SocketAddr>,
    peer_clients: HashMap<u64, Session<BatchIoUring>>,
    auth_token: Option<Vec<u8>>,
    outbound_queues: HashMap<u64, VecDeque<(u8, Vec<u8>)>>,
    next_snap_transfer_id: u64,
    snap_reassembler: RaftSnapReassembler,
    pending_proposals: HashMap<ProposalKey, (u64, u64)>,
    next_proposal_id: u64,
    applied_index: u64,
    last_snapshot_index: u64,
    fatal_err: bool,
    last_tick: Instant,
    last_lease_check: Instant,
    events: Vec<Event>,
}

impl CnodeServer {
    /// Construct a new `CnodeServer`, opening `redb` storage and binding its
    /// `shinkansen` UDP bearer.
    pub fn new(config: CnodeConfig) -> io::Result<Self> {
        let mut storage = RedbRaftStorage::open(&config.data_path)
            .map_err(|e| io::Error::new(io::ErrorKind::Other, e.to_string()))?;

        // Bootstrap initial voters if this is a fresh store.
        let initial = storage
            .initial_state()
            .map_err(|e| io::Error::new(io::ErrorKind::Other, e.to_string()))?;
        let mut state = CnodeState::new(config.anchor.cluster_uuid);
        let initial_applied;
        if initial.conf_state.voters.is_empty() && !config.anchor.peers.is_empty() {
            let voters: Vec<u64> = config.anchor.peers.iter().map(|p| p.id).collect();
            let mut snap = Snapshot::default();
            let meta = snap.mut_metadata();
            meta.index = 1;
            meta.term = 1;
            meta.conf_state = Some(ConfState {
                voters,
                ..Default::default()
            });
            storage
                .persist_ready(None, &[], Some(&snap))
                .map_err(|e| io::Error::new(io::ErrorKind::Other, e.to_string()))?;
            initial_applied = 1;
        } else {
            let first = storage.first_index().map_err(|e| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("failed to read first log index: {e}"),
                )
            })?;
            initial_applied = first.saturating_sub(1);
            let snap = storage.snapshot(0, 0).map_err(|e| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("failed to load snapshot: {e}"),
                )
            })?;
            if !snap.data.is_empty() {
                state = CnodeState::from_capnp_packed(&snap.data).map_err(|e| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("corrupt snapshot data: {e}"),
                    )
                })?;
            }
        }

        let raft_cfg = RaftConfig {
            id: config.id,
            applied: initial_applied,
            election_tick: config.election_tick,
            heartbeat_tick: config.heartbeat_tick,
            max_size_per_msg: 64 * 1024,
            check_quorum: true,
            pre_vote: false,
            ..Default::default()
        };
        raft_cfg
            .validate()
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;

        let logger = Logger::root(slog::Discard, o!("node" => config.id));
        let mut raw_node = RawNode::new(&raft_cfg, storage, &logger)
            .map_err(|e| io::Error::new(io::ErrorKind::Other, e.to_string()))?;

        let bearer = BatchIoUring::bind(config.bind, SERVER_FRAME_SIZE)?;
        let local_addr = bearer.local_addr();
        let auth_token = config
            .anchor
            .auth_token
            .as_deref()
            .filter(|t| !t.is_empty())
            .map(|t| t.as_bytes().to_vec());
        if let Some(ref tok) = auth_token {
            if tok.len() > shinkansen::rpc::MAX_HELLO_AUTH_TOKEN_BYTES {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "anchor auth_token length {} exceeds MAX_HELLO_AUTH_TOKEN_BYTES ({})",
                        tok.len(),
                        shinkansen::rpc::MAX_HELLO_AUTH_TOKEN_BYTES
                    ),
                ));
            }
        }
        let mut server = Session::server(bearer, Budget::new(128, SERVER_FRAME_SIZE));
        server.set_auth_token(auth_token.clone());

        let (incoming_tx, incoming_rx) = mpsc::sync_channel(4096);
        for (op, name) in [
            (OP_RAFT_STEP, "raft_step"),
            (OP_RAFT_SNAP_CHUNK, "raft_snap_chunk"),
            (OP_PROPOSE, "propose"),
            (OP_GET_MAP, "get_map"),
            (OP_STATUS, "status"),
            (OP_CONF_CHANGE, "conf_change"),
            (OP_KV_GET, "kv_get"),
            (OP_KV_LIST, "kv_list"),
            (OP_LEASE_GET, "lease_get"),
            (OP_LEASE_LIST, "lease_list"),
        ] {
            server.add_handler(Box::new(QueueHandler {
                op,
                name,
                tx: incoming_tx.clone(),
            }));
        }

        let mut peers = HashMap::new();
        let saved_peers = raw_node
            .store()
            .load_peers()
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
        let peers_were_saved = saved_peers.is_some();
        if let Some(saved) = saved_peers {
            for (id, addr_str) in saved {
                if let Ok(addr) = addr_str.parse::<SocketAddr>() {
                    peers.insert(id, addr);
                }
            }
        } else {
            for p in &config.anchor.peers {
                if let Ok(addr) = p.addr.parse::<SocketAddr>() {
                    peers.insert(p.id, addr);
                }
            }
        }
        peers.insert(config.id, local_addr);
        if !peers_were_saved {
            let entries: Vec<(u64, String)> =
                peers.iter().map(|(&id, addr)| (id, addr.to_string())).collect();
            raw_node
                .mut_store()
                .save_peers(&entries)
                .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("save_peers failed: {e}")))?;
        }

        let now = Instant::now();
        Ok(Self {
            id: config.id,
            raw_node,
            state,
            cached_map_epoch: 0,
            cached_map_bytes: Vec::new(),
            cached_map_valid: false,
            map_deltas: VecDeque::new(),
            server,
            local_addr,
            incoming_rx,
            peers,
            peer_clients: HashMap::new(),
            auth_token,
            outbound_queues: HashMap::new(),
            next_snap_transfer_id: 1,
            snap_reassembler: RaftSnapReassembler::new(),
            pending_proposals: HashMap::new(),
            next_proposal_id: 1,
            applied_index: initial_applied,
            last_snapshot_index: initial_applied,
            fatal_err: false,
            last_tick: now,
            last_lease_check: now,
            events: Vec::new(),
        })
    }

    /// Spawn a `CnodeServer` on a dedicated OS thread and return its handle.
    pub fn spawn(config: CnodeConfig) -> io::Result<CnodeHandle> {
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let (tx, rx) = mpsc::channel::<io::Result<SocketAddr>>();

        let join = thread::Builder::new()
            .name(format!("cnode-{}", config.id))
            .spawn(move || {
                let mut srv = match CnodeServer::new(config) {
                    Ok(s) => s,
                    Err(e) => {
                        let _ = tx.send(Err(e));
                        return;
                    }
                };
                let _ = tx.send(Ok(srv.local_addr));
                srv.run(stop_bg);
            })?;

        let addr = rx
            .recv()
            .map_err(|_| io::Error::new(io::ErrorKind::Other, "cnode thread exited early"))??;

        Ok(CnodeHandle {
            addr,
            stop,
            join: Some(join),
        })
    }

    /// Bound local address.
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Run the event loop until `stop` is set to `true` or a fatal error occurs.
    pub fn run(&mut self, stop: Arc<AtomicBool>) {
        while !stop.load(Ordering::Relaxed) && !self.fatal_err {
            if !self.step_once() {
                thread::sleep(Duration::from_millis(2));
            }
        }
    }

    /// Perform one non-blocking iteration of the `cnode` event loop.
    /// Returns `true` if any work/progress was made.
    pub fn step_once(&mut self) -> bool {
        let now = Instant::now();
        let now_ms = unix_now_ms();
        let mut progressed = false;

        // 1. Poll server session to accept new RPCs and drive retransmits.
        if !self.server.poll(now_ms).is_empty() {
            progressed = true;
        }

        // 2. Drain queued incoming RPCs.
        if self.handle_incoming(now_ms) {
            progressed = true;
        }

        // 3. Poll outbound peer client sessions and flush queued Raft messages.
        if self.flush_outbound(now_ms) {
            progressed = true;
        }

        // 4. Advance Raft tick every 50 ms.
        if now.duration_since(self.last_tick) >= TICK_INTERVAL {
            self.last_tick = now;
            self.raw_node.tick();
            progressed = true;
        }

        // 5. On the leader, periodically propose lease expiry when a node or KV lease is expired.
        if self.raw_node.raft.state == StateRole::Leader
            && now.duration_since(self.last_lease_check) >= LEASE_CHECK_INTERVAL
        {
            self.last_lease_check = now;
            let has_expired_node = self
                .state
                .map
                .nodes
                .values()
                .any(|n| n.state == NodeState::Up && n.lease_until_ms <= now_ms);
            let has_expired_kv_lease = self
                .state
                .leases
                .values()
                .any(|l| l.owner.is_some() && l.lease_until_ms <= now_ms);
            if has_expired_node || has_expired_kv_lease {
                let cmd = CnodeCommand::ExpireLeases { now_ms };
                let data = cmd.to_capnp_packed();
                let _ = self.raw_node.propose(Vec::new(), data);
                progressed = true;
            }
        }

        // 6. Drive Raft Ready/Advance cycle.
        if self.process_ready(now_ms) {
            progressed = true;
        }

        // 7. Fail any pending proposals immediately if we are no longer leader.
        if self.raw_node.raft.state != StateRole::Leader && !self.pending_proposals.is_empty() {
            self.fail_pending_proposals(now_ms);
            progressed = true;
        }

        progressed
    }

    fn handle_incoming(&mut self, now_ms: u64) -> bool {
        let mut handled = false;
        while let Ok(req) = self.incoming_rx.try_recv() {
            handled = true;

            match req {
                IncomingReq::RaftStep { payload } => {
                    if let Ok(msg) = RaftMessage::decode(payload.as_slice()) {
                        if self.peers.contains_key(&msg.from) {
                            if let Err(e) = self.raw_node.step(msg) {
                                eprintln!(
                                    "cnode-{}: raft step error: {e}",
                                    self.id
                                );
                            }
                        } else {
                            eprintln!(
                                "cnode-{}: rejecting OP_RAFT_STEP from unknown peer id {}",
                                self.id, msg.from
                            );
                        }
                    }
                }
                IncomingReq::RaftSnapChunk { peer_key, payload } => {
                    let peers = &self.peers;
                    let self_id = self.id;
                    if let Some((from_id, assembled)) = self
                        .snap_reassembler
                        .ingest(peer_key, &payload, now_ms, |id| {
                            id == self_id || peers.contains_key(&id)
                        })
                    {
                        if !self.peers.contains_key(&from_id) {
                            eprintln!(
                                "cnode-{}: rejecting OP_RAFT_SNAP_CHUNK from unknown peer id {}",
                                self.id, from_id
                            );
                        } else if let Ok(msg) = RaftMessage::decode(assembled.as_slice()) {
                            if msg.from == from_id {
                                if let Err(e) = self.raw_node.step(msg) {
                                    eprintln!(
                                        "cnode-{}: raft snap step error from peer {}: {e}",
                                        self.id, from_id
                                    );
                                }
                            }
                        }
                    }
                }
                IncomingReq::GetMap {
                    peer_key,
                    request_id,
                    payload,
                } => {
                    if self.raw_node.raft.state != StateRole::Leader {
                        let leader_addr = self.leader_addr().unwrap_or_default();
                        self.complete(
                            peer_key,
                            request_id,
                            Reply::err_owned(CODE_NOT_LEADER, leader_addr),
                            now_ms,
                        );
                        continue;
                    }
                    let reply = match GetMapReq::from_capnp(&payload) {
                        Ok(req) => Reply::ok(self.build_get_map_resp_bytes(&req)),
                        Err(e) => Reply::err_owned(CODE_INVALID_REQ, e.to_string()),
                    };
                    self.complete(peer_key, request_id, reply, now_ms);
                }
                IncomingReq::Status {
                    peer_key,
                    request_id,
                } => {
                    let status = self.status();
                    let reply = Reply::ok(status.to_capnp());
                    self.complete(peer_key, request_id, reply, now_ms);
                }
                IncomingReq::KvGet {
                    peer_key,
                    request_id,
                    payload,
                } => {
                    if self.raw_node.raft.state != StateRole::Leader {
                        let leader_addr = self.leader_addr().unwrap_or_default();
                        self.complete(
                            peer_key,
                            request_id,
                            Reply::err_owned(CODE_NOT_LEADER, leader_addr),
                            now_ms,
                        );
                        continue;
                    }
                    let reply = match KvGetReq::from_capnp(&payload) {
                        Ok(req) => {
                            let entry = self
                                .state
                                .kv
                                .get(&req.key)
                                .map(|e| (req.key, e.clone()));
                            Reply::ok(KvGetResp { entry }.to_capnp())
                        }
                        Err(e) => Reply::err_owned(CODE_INVALID_REQ, e.to_string()),
                    };
                    self.complete(peer_key, request_id, reply, now_ms);
                }
                IncomingReq::KvList {
                    peer_key,
                    request_id,
                    payload,
                } => {
                    if self.raw_node.raft.state != StateRole::Leader {
                        let leader_addr = self.leader_addr().unwrap_or_default();
                        self.complete(
                            peer_key,
                            request_id,
                            Reply::err_owned(CODE_NOT_LEADER, leader_addr),
                            now_ms,
                        );
                        continue;
                    }
                    let reply = match KvListReq::from_capnp(&payload) {
                        Ok(req) => {
                            let resp = paginate_kv(&self.state.kv, &req);
                            Reply::ok(resp.to_capnp())
                        }
                        Err(e) => Reply::err_owned(CODE_INVALID_REQ, e.to_string()),
                    };
                    self.complete(peer_key, request_id, reply, now_ms);
                }
                IncomingReq::LeaseGet {
                    peer_key,
                    request_id,
                    payload,
                } => {
                    if self.raw_node.raft.state != StateRole::Leader {
                        let leader_addr = self.leader_addr().unwrap_or_default();
                        self.complete(
                            peer_key,
                            request_id,
                            Reply::err_owned(CODE_NOT_LEADER, leader_addr),
                            now_ms,
                        );
                        continue;
                    }
                    let reply = match LeaseGetReq::from_capnp(&payload) {
                        Ok(req) => {
                            let record = self.state.leases.get(&req.key).cloned();
                            Reply::ok(LeaseGetResp { record }.to_capnp())
                        }
                        Err(e) => Reply::err_owned(CODE_INVALID_REQ, e.to_string()),
                    };
                    self.complete(peer_key, request_id, reply, now_ms);
                }
                IncomingReq::LeaseList {
                    peer_key,
                    request_id,
                    payload,
                } => {
                    if self.raw_node.raft.state != StateRole::Leader {
                        let leader_addr = self.leader_addr().unwrap_or_default();
                        self.complete(
                            peer_key,
                            request_id,
                            Reply::err_owned(CODE_NOT_LEADER, leader_addr),
                            now_ms,
                        );
                        continue;
                    }
                    let reply = match LeaseListReq::from_capnp(&payload) {
                        Ok(req) => {
                            let resp = paginate_leases(&self.state.leases, &req);
                            Reply::ok(resp.to_capnp())
                        }
                        Err(e) => Reply::err_owned(CODE_INVALID_REQ, e.to_string()),
                    };
                    self.complete(peer_key, request_id, reply, now_ms);
                }
                IncomingReq::Propose {
                    peer_key,
                    request_id,
                    payload,
                } => {
                    if self.raw_node.raft.state != StateRole::Leader {
                        let leader_addr = self.leader_addr().unwrap_or_default();
                        self.complete(
                            peer_key,
                            request_id,
                            Reply::err_owned(CODE_NOT_LEADER, leader_addr),
                            now_ms,
                        );
                        continue;
                    }
                    // Validate Cap'n Proto payload before proposing, clamp lease_until_ms,
                    // and store packed Cap'n Proto in the Raft log.
                    let mut cmd: CnodeCommand = match CnodeCommand::from_capnp(&payload) {
                        Ok(c) => c,
                        Err(e) => {
                            self.complete(
                                peer_key,
                                request_id,
                                Reply::err_owned(CODE_INVALID_REQ, e.to_string()),
                                now_ms,
                            );
                            continue;
                        }
                    };
                    let max_lease = now_ms.saturating_add(MAX_LEASE_MS);
                    match &mut cmd {
                        CnodeCommand::ExpireLeases { .. } => {
                            self.complete(
                                peer_key,
                                request_id,
                                Reply::err_owned(
                                    CODE_INVALID_REQ,
                                    "ExpireLeases is internal-only".to_string(),
                                ),
                                now_ms,
                            );
                            continue;
                        }
                        CnodeCommand::RegisterNode { lease_until_ms, .. }
                        | CnodeCommand::Heartbeat { lease_until_ms, .. } => {
                            if *lease_until_ms > max_lease {
                                *lease_until_ms = max_lease;
                            }
                        }
                        CnodeCommand::AcquireLease {
                            key,
                            lease_until_ms,
                            now_ms: cmd_now_ms,
                            ..
                        } => {
                            if key.is_empty() {
                                self.complete(
                                    peer_key,
                                    request_id,
                                    Reply::err_owned(
                                        CODE_INVALID_REQ,
                                        "lease key must not be empty".to_string(),
                                    ),
                                    now_ms,
                                );
                                continue;
                            }
                            *cmd_now_ms = now_ms;
                            if *lease_until_ms > max_lease {
                                *lease_until_ms = max_lease;
                            }
                        }
                        CnodeCommand::KvTxn { compares, ops } => {
                            if ops.iter().any(|op| {
                                matches!(op, morze_cnode_proto::KvOp::Put { key, .. } if key.is_empty())
                            }) {
                                self.complete(
                                    peer_key,
                                    request_id,
                                    Reply::err_owned(
                                        CODE_INVALID_REQ,
                                        "kv key must not be empty".to_string(),
                                    ),
                                    now_ms,
                                );
                                continue;
                            }
                            // Reject expired leases at leader admission so holders
                            // cannot commit KvTxns during the ~1s LEASE_CHECK_INTERVAL
                            // before ExpireLeases is proposed.
                            let expired_err = compares.iter().find_map(|cmp| {
                                if let morze_cnode_proto::KvCompare::LeaseEpochEq {
                                    lease_key,
                                    epoch,
                                } = cmp
                                {
                                    let valid = self
                                        .state
                                        .leases
                                        .get(lease_key)
                                        .filter(|l| l.owner.is_some() && l.lease_until_ms > now_ms)
                                        .map(|l| l.lease_epoch);
                                    if valid != Some(*epoch) {
                                        return Some(format!(
                                            "lease {lease_key:?} expired or epoch mismatch: expected {epoch}, got {valid:?}"
                                        ));
                                    }
                                }
                                None
                            });
                            if let Some(msg) = expired_err {
                                self.complete(
                                    peer_key,
                                    request_id,
                                    Reply::err_owned(CODE_TXN_FAILED, msg),
                                    now_ms,
                                );
                                continue;
                            }
                        }
                        _ => {}
                    }
                    let packed_payload = cmd.to_capnp_packed();
                    let pid = self.next_proposal_id;
                    self.next_proposal_id += 1;
                    let key = (self.id, self.raw_node.raft.term, pid);
                    let ctx = encode_proposal_key(key);
                    match self.raw_node.propose(ctx, packed_payload) {
                        Ok(()) => {
                            self.pending_proposals.insert(key, (peer_key, request_id));
                        }
                        Err(e) => {
                            self.complete(
                                peer_key,
                                request_id,
                                Reply::err_owned(CODE_RAFT_ERR, e.to_string()),
                                now_ms,
                            );
                        }
                    }
                }
                IncomingReq::ConfChange {
                    peer_key,
                    request_id,
                    payload,
                } => {
                    if self.raw_node.raft.state != StateRole::Leader {
                        let leader_addr = self.leader_addr().unwrap_or_default();
                        self.complete(
                            peer_key,
                            request_id,
                            Reply::err_owned(CODE_NOT_LEADER, leader_addr),
                            now_ms,
                        );
                        continue;
                    }
                    let req: ConfChangeReq = match ConfChangeReq::from_capnp(&payload) {
                        Ok(r) => r,
                        Err(e) => {
                            self.complete(
                                peer_key,
                                request_id,
                                Reply::err_owned(CODE_INVALID_REQ, e.to_string()),
                                now_ms,
                            );
                            continue;
                        }
                    };
                    let mut cc = ConfChangeV2::default();
                    let (change_type, node_id, peer_addr_opt) = match req {
                        ConfChangeReq::AddVoter { id, addr } => {
                            if let Err(e) = addr.parse::<SocketAddr>() {
                                self.complete(
                                    peer_key,
                                    request_id,
                                    Reply::err_owned(
                                        CODE_INVALID_REQ,
                                        format!("invalid voter addr {addr:?}: {e}"),
                                    ),
                                    now_ms,
                                );
                                continue;
                            }
                            (ConfChangeType::AddNode, id, Some(addr))
                        }
                        ConfChangeReq::RemoveVoter { id } => (ConfChangeType::RemoveNode, id, None),
                    };
                    let mut single = ConfChangeSingle::default();
                    single.set_change_type(change_type);
                    single.node_id = node_id;
                    cc.changes.push(single);

                    let pid = self.next_proposal_id;
                    self.next_proposal_id += 1;
                    let key = (self.id, self.raw_node.raft.term, pid);
                    let mut ctx = encode_proposal_key(key);
                    if let Some(addr) = peer_addr_opt {
                        ctx.extend_from_slice(addr.as_bytes());
                    }
                    match self.raw_node.propose_conf_change(ctx, cc) {
                        Ok(()) => {
                            self.pending_proposals.insert(key, (peer_key, request_id));
                        }
                        Err(e) => {
                            self.complete(
                                peer_key,
                                request_id,
                                Reply::err_owned(CODE_RAFT_ERR, e.to_string()),
                                now_ms,
                            );
                        }
                    }
                }
            }
        }
        handled
    }

    fn process_ready(&mut self, now_ms: u64) -> bool {
        if !self.raw_node.has_ready() {
            return false;
        }
        let mut ready = self.raw_node.ready();

        // 1. Send messages that don't depend on persistence first.
        if !ready.messages().is_empty() {
            self.send_raft_messages(ready.take_messages(), now_ms);
        }

        // 2. Persist snapshot, entries, and hard state atomically to redb.
        let hs = ready.hs().cloned();
        let entries = ready.entries().to_vec();
        let snap = if ready.snapshot().is_empty() {
            None
        } else {
            Some(ready.snapshot().clone())
        };
        if hs.is_some() || !entries.is_empty() || snap.is_some() {
            if let Err(e) = self
                .raw_node
                .mut_store()
                .persist_ready(hs.as_ref(), &entries, snap.as_ref())
            {
                eprintln!("cnode-{}: fatal persist_ready error: {e}", self.id);
                self.fatal_err = true;
                return true;
            }
        }

        // 2b. Apply snapshot to CnodeState if delivered.
        if let Some(ref s) = snap {
            if !s.data.is_empty() {
                match CnodeState::from_capnp_packed(&s.data) {
                    Ok(restored) => {
                        self.state = restored;
                        self.cached_map_valid = false;
                        self.map_deltas.clear();
                        let snap_idx = s.get_metadata().index;
                        self.applied_index = self.applied_index.max(snap_idx);
                        self.last_snapshot_index = self.last_snapshot_index.max(snap_idx);
                    }
                    Err(e) => {
                        eprintln!(
                            "cnode-{}: failed to deserialize snapshot data: {e}",
                            self.id
                        );
                        self.fatal_err = true;
                        return true;
                    }
                }
            }
        }

        // 3. Apply committed entries to ClusterMap.
        self.apply_entries(ready.take_committed_entries(), now_ms);

        // 4. Send persisted messages (if any).
        if !ready.persisted_messages().is_empty() {
            self.send_raft_messages(ready.take_persisted_messages(), now_ms);
        }

        // 5. Advance Raft and process light ready.
        let mut light_rd = self.raw_node.advance(ready);
        if let Some(commit) = light_rd.commit_index() {
            let mut hs = self.raw_node.raft.hard_state();
            hs.commit = commit;
            if let Err(e) = self.raw_node.mut_store().persist_ready(Some(&hs), &[], None) {
                eprintln!("cnode-{}: fatal persist_ready (commit) error: {e}", self.id);
                self.fatal_err = true;
                return true;
            }
        }
        self.send_raft_messages(light_rd.take_messages(), now_ms);
        self.apply_entries(light_rd.take_committed_entries(), now_ms);
        self.raw_node.advance_apply();

        // 6. Trigger automatic snapshot + compaction every SNAPSHOT_INTERVAL applied entries.
        if self.applied_index >= self.last_snapshot_index + SNAPSHOT_INTERVAL {
            let snap_idx = self.applied_index;
            if let Ok(term) = self.raw_node.store().term(snap_idx) {
                let conf_state = self
                    .raw_node
                    .store()
                    .initial_state()
                    .map(|s| s.conf_state)
                    .unwrap_or_default();
                let data = self.state.to_capnp_packed();
                if data.len() > MAX_SNAPSHOT_PACKED_BYTES {
                    self.last_snapshot_index = snap_idx;
                    eprintln!(
                        "cnode-{}: skipping snapshot at {snap_idx}: packed size {} exceeds MAX_SNAPSHOT_PACKED_BYTES ({})",
                        self.id,
                        data.len(),
                        MAX_SNAPSHOT_PACKED_BYTES
                    );
                } else {
                    match self
                        .raw_node
                        .mut_store()
                        .create_snapshot(snap_idx, term, conf_state, data)
                    {
                        Ok(()) => {
                            self.last_snapshot_index = snap_idx;
                        }
                        Err(e) => {
                            eprintln!(
                                "cnode-{}: failed to create snapshot at {snap_idx}: {e}",
                                self.id
                            );
                        }
                    }
                }
            }
        }
        true
    }

    fn apply_entries(&mut self, entries: Vec<Entry>, now_ms: u64) {
        for entry in entries {
            self.applied_index = entry.index;
            let key = parse_proposal_key(&entry.context);

            let reply = match entry.get_entry_type() {
                EntryType::EntryNormal => {
                    if entry.data.is_empty() {
                        None
                    } else {
                        match CnodeCommand::from_capnp_packed(&entry.data) {
                            Ok(cmd) => match self.state.apply_with_delta(cmd) {
                                Ok((epoch, delta_opt)) => {
                                    if let Some(delta) = delta_opt {
                                        self.cached_map_valid = false;
                                        self.record_map_delta(delta);
                                    }
                                    Some(Reply::ok(epoch.to_le_bytes().to_vec()))
                                }
                                Err(e) => Some(Reply::err_owned(e.wire_code(), e.to_string())),
                            },
                            Err(e) => Some(Reply::err_owned(CODE_INVALID_REQ, e.to_string())),
                        }
                    }
                }
                EntryType::EntryConfChangeV2 => match ConfChangeV2::decode(entry.data.as_slice()) {
                    Ok(cc) => {
                        // Extract optional peer addr encoded after the 24-byte proposal key.
                        let added_addr = if entry.context.len() > PROPOSAL_CTX_LEN {
                            std::str::from_utf8(&entry.context[PROPOSAL_CTX_LEN..])
                                .ok()
                                .and_then(|s| s.parse::<SocketAddr>().ok())
                        } else {
                            None
                        };
                        match self.raw_node.apply_conf_change(&cc) {
                            Ok(cs) => {
                                if let Err(e) = self.raw_node.mut_store().set_conf_state(&cs) {
                                    eprintln!(
                                        "cnode-{}: fatal set_conf_state error: {e}",
                                        self.id
                                    );
                                    self.fatal_err = true;
                                }
                                let mut peers_changed = false;
                                for change in &cc.changes {
                                    match change.change_type() {
                                        ConfChangeType::AddNode => {
                                            if let Some(addr) = added_addr {
                                                self.peers.insert(change.node_id, addr);
                                                peers_changed = true;
                                            }
                                        }
                                        ConfChangeType::RemoveNode => {
                                            if self.peers.remove(&change.node_id).is_some() {
                                                peers_changed = true;
                                            }
                                            self.peer_clients.remove(&change.node_id);
                                            self.outbound_queues.remove(&change.node_id);
                                        }
                                        _ => {}
                                    }
                                }
                                if peers_changed {
                                    let entries: Vec<(u64, String)> = self
                                        .peers
                                        .iter()
                                        .map(|(&id, addr)| (id, addr.to_string()))
                                        .collect();
                                    if let Err(e) = self.raw_node.mut_store().save_peers(&entries) {
                                        eprintln!(
                                            "cnode-{}: fatal save_peers error: {e}",
                                            self.id
                                        );
                                        self.fatal_err = true;
                                    }
                                }
                                Some(Reply::ok(self.state.map.map_epoch.to_le_bytes().to_vec()))
                            }
                            Err(e) => Some(Reply::err_owned(CODE_RAFT_ERR, e.to_string())),
                        }
                    }
                    Err(e) => Some(Reply::err_owned(CODE_INVALID_REQ, e.to_string())),
                },
                _ => None,
            };

            if let (Some(key), Some(reply)) = (key, reply) {
                if let Some((pk, req_id)) = self.pending_proposals.remove(&key) {
                    self.complete(pk, req_id, reply, now_ms);
                }
            }
        }
    }

    fn fail_pending_proposals(&mut self, now_ms: u64) {
        let leader_addr = self.leader_addr().unwrap_or_default();
        let drained: Vec<_> = self.pending_proposals.drain().collect();
        for (_, (pk, req_id)) in drained {
            self.complete(
                pk,
                req_id,
                Reply::err_owned(CODE_NOT_LEADER, leader_addr.clone()),
                now_ms,
            );
        }
    }

    fn send_raft_messages(&mut self, msgs: Vec<RaftMessage>, now_ms: u64) {
        for msg in msgs {
            let to = msg.to;
            let Some(&addr) = self.peers.get(&to) else {
                continue;
            };
            let payload = msg.encode_to_vec();
            if !self.peer_clients.contains_key(&to) {
                let local = peer_client_bind_addr(addr);
                match BatchIoUring::bind(local, CLIENT_FRAME_SIZE) {
                    Ok(bearer) => {
                        let mut client =
                            Session::client(bearer, Budget::new(32, CLIENT_FRAME_SIZE), addr);
                        client.set_auth_token(self.auth_token.clone());
                        self.peer_clients.insert(to, client);
                    }
                    Err(e) => {
                        eprintln!(
                            "cnode-{}: bind peer client bearer for peer {to} ({addr}) failed: {e}",
                            self.id
                        );
                        continue;
                    }
                }
            }
            let q = self.outbound_queues.entry(to).or_default();
            if payload.len() > RAFT_STEP_DIRECT_MAX_BYTES {
                let transfer_id = self.next_snap_transfer_id;
                self.next_snap_transfer_id += 1;
                let chunks = encode_raft_snap_chunks(self.id, transfer_id, &payload);
                for chunk in chunks {
                    if q.len() >= MAX_OUTBOUND_QUEUE_PER_PEER {
                        q.pop_front();
                    }
                    q.push_back((OP_RAFT_SNAP_CHUNK, chunk));
                }
            } else {
                if q.len() >= MAX_OUTBOUND_QUEUE_PER_PEER {
                    q.pop_front();
                }
                q.push_back((OP_RAFT_STEP, payload));
            }
        }
        self.flush_outbound(now_ms);
    }

    fn flush_outbound(&mut self, now_ms: u64) -> bool {
        let mut progressed = false;
        for (&to, client) in self.peer_clients.iter_mut() {
            if !client.poll(now_ms).is_empty() {
                progressed = true;
            }
            if let Some(queue) = self.outbound_queues.get_mut(&to) {
                let mut sent = 0;
                for (op, payload) in queue.iter() {
                    let res = if payload.len() > 8192 {
                        client.submit_stream_idempotent(
                            *op,
                            0,
                            0,
                            payload,
                            RPC_TIMEOUT_MS,
                            now_ms,
                            false,
                        )
                    } else {
                        client.submit_small(
                            *op,
                            0,
                            0,
                            payload,
                            RPC_TIMEOUT_MS,
                            now_ms,
                            false,
                        )
                    };
                    match res {
                        Ok(_) => sent += 1,
                        Err(SubmitError::Handshake | SubmitError::NoCredit) => break,
                        Err(e) => {
                            eprintln!(
                                "cnode-{}: dropping outbound Raft message to peer {} (op={op:#x}, {} bytes): {e}",
                                self.id,
                                to,
                                payload.len()
                            );
                            sent += 1;
                        }
                    }
                }
                if sent > 0 {
                    queue.drain(..sent);
                    progressed = true;
                }
            }
        }
        progressed
    }

    fn cached_map_bytes(&mut self) -> &[u8] {
        if !self.cached_map_valid || self.cached_map_epoch != self.state.map.map_epoch {
            self.cached_map_bytes = self.state.map.to_capnp();
            self.cached_map_epoch = self.state.map.map_epoch;
            self.cached_map_valid = true;
        }
        &self.cached_map_bytes
    }

    fn record_map_delta(&mut self, delta: MapDelta) {
        if self
            .map_deltas
            .back()
            .is_some_and(|last| last.to_epoch != delta.from_epoch)
        {
            self.map_deltas.clear();
        }
        self.map_deltas.push_back(delta);
        while self.map_deltas.len() > MAX_MAP_DELTAS {
            self.map_deltas.pop_front();
        }
    }

    fn build_get_map_resp_bytes(&mut self, req: &GetMapReq) -> Vec<u8> {
        let current_epoch = self.state.map.map_epoch;
        if req.chunk_offset == 0 && req.since_epoch > 0 {
            if req.since_epoch == current_epoch {
                return GetMapResp {
                    map_epoch: current_epoch,
                    body: GetMapBody::Unchanged,
                }
                .to_capnp();
            }
            if req.since_epoch < current_epoch {
                if let Some(deltas) = collect_deltas(&self.map_deltas, req.since_epoch, current_epoch)
                {
                    let est_records: usize = deltas
                        .iter()
                        .map(|d| {
                            d.upsert_nodes.len()
                                + d.upsert_pools.len()
                                + d.upsert_acting_overrides.len()
                                + d.remove_acting_overrides.len()
                        })
                        .sum();
                    if deltas.len() <= 64 && est_records <= MAX_DELTA_RESP_BYTES / 64 {
                        let encoded = GetMapResp {
                            map_epoch: current_epoch,
                            body: GetMapBody::Deltas(deltas),
                        }
                        .to_capnp();
                        if encoded.len() <= MAX_DELTA_RESP_BYTES {
                            return encoded;
                        }
                    }
                }
            }
        }

        let max_chunk = if req.max_chunk_bytes == 0 {
            DEFAULT_MAP_CHUNK_BYTES
        } else {
            (req.max_chunk_bytes as usize).min(MAX_MAP_CHUNK_BYTES)
        };
        let requested_offset = if req.expected_epoch != 0 && req.expected_epoch != current_epoch {
            0
        } else {
            req.chunk_offset as usize
        };
        let bytes = self.cached_map_bytes();
        let total_bytes = bytes.len();
        let offset = requested_offset.min(total_bytes);
        let end = (offset + max_chunk).min(total_bytes);
        let has_more = end < total_bytes;
        GetMapResp {
            map_epoch: current_epoch,
            body: GetMapBody::Chunk {
                offset: offset as u32,
                total_bytes: total_bytes as u32,
                has_more,
                data: bytes[offset..end].to_vec(),
            },
        }
        .to_capnp()
    }

    fn complete(&mut self, peer_key: u64, request_id: u64, reply: Reply, now_ms: u64) {
        self.events.clear();
        let _ = self.server.complete_by_key(
            peer_key,
            request_id,
            HandlerOutcome::Reply(reply),
            now_ms,
            &mut self.events,
        );
    }

    fn leader_addr(&self) -> Option<String> {
        let leader_id = self.raw_node.raft.leader_id;
        if leader_id == 0 {
            return None;
        }
        self.peers.get(&leader_id).map(|a| a.to_string())
    }

    fn status(&self) -> CnodeStatus {
        let role = match self.raw_node.raft.state {
            StateRole::Leader => "leader",
            StateRole::Follower => "follower",
            StateRole::Candidate => "candidate",
            StateRole::PreCandidate => "pre_candidate",
        };
        CnodeStatus {
            node_id: self.id,
            role: role.to_string(),
            leader_id: self.raw_node.raft.leader_id,
            leader_addr: self.leader_addr(),
            term: self.raw_node.raft.term,
            commit_index: self.raw_node.raft.raft_log.committed,
            applied_index: self.applied_index,
            map_epoch: self.state.map.map_epoch,
            nodes: self.state.map.nodes.len(),
            pools: self.state.map.pools.len(),
            protocol_version: MORZE_PROTOCOL_VERSION,
        }
    }
}

fn peer_client_bind_addr(target: SocketAddr) -> SocketAddr {
    match target {
        SocketAddr::V4(v4) if v4.ip().is_loopback() => "127.0.0.1:0".parse().unwrap(),
        SocketAddr::V4(_) => "0.0.0.0:0".parse().unwrap(),
        SocketAddr::V6(v6) if v6.ip().is_loopback() => "[::1]:0".parse().unwrap(),
        SocketAddr::V6(_) => "[::]:0".parse().unwrap(),
    }
}

fn encode_proposal_key(key: ProposalKey) -> Vec<u8> {
    let mut ctx = Vec::with_capacity(PROPOSAL_CTX_LEN);
    ctx.extend_from_slice(&key.0.to_le_bytes());
    ctx.extend_from_slice(&key.1.to_le_bytes());
    ctx.extend_from_slice(&key.2.to_le_bytes());
    ctx
}

fn parse_proposal_key(ctx: &[u8]) -> Option<ProposalKey> {
    if ctx.len() < PROPOSAL_CTX_LEN {
        return None;
    }
    let node_id = u64::from_le_bytes(ctx[0..8].try_into().ok()?);
    let term = u64::from_le_bytes(ctx[8..16].try_into().ok()?);
    let pid = u64::from_le_bytes(ctx[16..24].try_into().ok()?);
    Some((node_id, term, pid))
}

/// Collect the contiguous delta chain covering `since_epoch ..= target_epoch`.
/// Returns `None` if any epoch is missing from the ring buffer.
fn collect_deltas(
    ring: &VecDeque<MapDelta>,
    since_epoch: u64,
    target_epoch: u64,
) -> Option<Vec<MapDelta>> {
    if since_epoch >= target_epoch {
        return None;
    }
    let first = ring.front()?;
    let last = ring.back()?;
    if first.from_epoch > since_epoch || last.to_epoch != target_epoch {
        return None;
    }
    let mut out = Vec::new();
    let mut expected = since_epoch;
    for d in ring.iter() {
        if d.to_epoch <= since_epoch {
            continue;
        }
        if d.from_epoch != expected {
            return None;
        }
        expected = d.to_epoch;
        out.push(d.clone());
        if expected == target_epoch {
            return Some(out);
        }
    }
    None
}

fn pad8(n: usize) -> usize {
    (n + 7) & !7
}

fn approx_kv_entry_bytes(key: &str, entry: &KvEntry) -> usize {
    // Conservative estimate for unpacked Cap'n Proto framing overhead.
    64 + pad8(key.len() + 1)
        + pad8(entry.value.len())
        + entry.lease_key.as_ref().map_or(0, |s| pad8(s.len() + 1))
}

fn approx_lease_record_bytes(rec: &LeaseRecord) -> usize {
    64 + pad8(rec.key.len() + 1)
}

fn paginate_kv(map: &BTreeMap<String, KvEntry>, req: &KvListReq) -> KvListResp {
    let limit = if req.limit == 0 {
        DEFAULT_LIST_LIMIT
    } else {
        req.limit as usize
    };
    let mut entries = Vec::new();
    let mut approx_bytes = 64usize;
    let mut has_more = false;
    let iter = prefix_range_after(map, &req.prefix, &req.cursor);
    for (k, v) in iter {
        let entry_bytes = approx_kv_entry_bytes(k, v);
        if entries.len() >= limit
            || (!entries.is_empty() && approx_bytes + entry_bytes > MAX_LIST_PAGE_BYTES)
        {
            has_more = true;
            break;
        }
        approx_bytes += entry_bytes;
        entries.push((k.clone(), v.clone()));
    }
    let next_cursor = if has_more {
        entries
            .last()
            .map(|(k, _)| k.clone())
            .unwrap_or_default()
    } else {
        String::new()
    };
    KvListResp {
        entries,
        has_more,
        next_cursor,
    }
}

fn paginate_leases(map: &BTreeMap<String, LeaseRecord>, req: &LeaseListReq) -> LeaseListResp {
    let limit = if req.limit == 0 {
        DEFAULT_LIST_LIMIT
    } else {
        req.limit as usize
    };
    let mut records = Vec::new();
    let mut approx_bytes = 64usize;
    let mut has_more = false;
    let iter = prefix_range_after(map, &req.prefix, &req.cursor);
    for (_, v) in iter {
        let rec_bytes = approx_lease_record_bytes(v);
        if records.len() >= limit
            || (!records.is_empty() && approx_bytes + rec_bytes > MAX_LIST_PAGE_BYTES)
        {
            has_more = true;
            break;
        }
        approx_bytes += rec_bytes;
        records.push(v.clone());
    }
    let next_cursor = if has_more {
        records.last().map(|r| r.key.clone()).unwrap_or_default()
    } else {
        String::new()
    };
    LeaseListResp {
        records,
        has_more,
        next_cursor,
    }
}

/// Split a serialized `RaftMessage` into `OP_RAFT_SNAP_CHUNK` frames.
fn encode_raft_snap_chunks(from_id: u64, transfer_id: u64, payload: &[u8]) -> Vec<Vec<u8>> {
    let total_bytes = payload.len();
    let total_chunks = total_bytes.div_ceil(RAFT_SNAP_CHUNK_BYTES).max(1);
    let mut out = Vec::with_capacity(total_chunks);
    for chunk_idx in 0..total_chunks {
        let start = chunk_idx * RAFT_SNAP_CHUNK_BYTES;
        let end = (start + RAFT_SNAP_CHUNK_BYTES).min(total_bytes);
        let slice = &payload[start..end];
        let mut frame = Vec::with_capacity(RAFT_SNAP_CHUNK_HEADER_LEN + slice.len());
        frame.extend_from_slice(&from_id.to_le_bytes());
        frame.extend_from_slice(&transfer_id.to_le_bytes());
        frame.extend_from_slice(&(chunk_idx as u32).to_le_bytes());
        frame.extend_from_slice(&(total_chunks as u32).to_le_bytes());
        frame.extend_from_slice(&(total_bytes as u32).to_le_bytes());
        frame.extend_from_slice(&(slice.len() as u32).to_le_bytes());
        frame.extend_from_slice(slice);
        out.push(frame);
    }
    out
}

struct InflightSnapTransfer {
    peer_key: u64,
    total_chunks: u32,
    total_bytes: usize,
    received: Vec<bool>,
    received_count: u32,
    buf: Vec<u8>,
    last_updated_ms: u64,
}

/// Bounded reassembler for chunked `OP_RAFT_SNAP_CHUNK` messages.
struct RaftSnapReassembler {
    inflight: HashMap<(u64, u64), InflightSnapTransfer>,
}

impl RaftSnapReassembler {
    fn new() -> Self {
        Self {
            inflight: HashMap::new(),
        }
    }

    fn evict_stale(&mut self, now_ms: u64) {
        self.inflight
            .retain(|_, t| now_ms.saturating_sub(t.last_updated_ms) <= RAFT_SNAP_STALE_MS);
    }

    fn ingest(
        &mut self,
        peer_key: u64,
        frame: &[u8],
        now_ms: u64,
        known_peer: impl Fn(u64) -> bool,
    ) -> Option<(u64, Vec<u8>)> {
        self.evict_stale(now_ms);
        if frame.len() < RAFT_SNAP_CHUNK_HEADER_LEN {
            return None;
        }
        let from_id = u64::from_le_bytes(frame[0..8].try_into().ok()?);
        let transfer_id = u64::from_le_bytes(frame[8..16].try_into().ok()?);
        let chunk_idx = u32::from_le_bytes(frame[16..20].try_into().ok()?);
        let total_chunks = u32::from_le_bytes(frame[20..24].try_into().ok()?);
        let total_bytes = u32::from_le_bytes(frame[24..28].try_into().ok()?) as usize;
        let chunk_len = u32::from_le_bytes(frame[28..32].try_into().ok()?) as usize;
        let data = &frame[RAFT_SNAP_CHUNK_HEADER_LEN..];

        if !known_peer(from_id)
            || total_bytes == 0
            || total_bytes > RAFT_SNAP_MAX_BYTES
            || total_chunks == 0
            || total_chunks > RAFT_SNAP_MAX_CHUNKS
            || total_chunks as usize != total_bytes.div_ceil(RAFT_SNAP_CHUNK_BYTES)
            || chunk_idx >= total_chunks
            || data.len() != chunk_len
            || data.len() > RAFT_SNAP_CHUNK_BYTES
        {
            return None;
        }
        let offset = (chunk_idx as usize).checked_mul(RAFT_SNAP_CHUNK_BYTES)?;
        let expected_len = if chunk_idx + 1 == total_chunks {
            total_bytes.checked_sub(offset)?
        } else {
            RAFT_SNAP_CHUNK_BYTES
        };
        if chunk_len != expected_len {
            return None;
        }
        let end = offset.checked_add(chunk_len)?;
        if end > total_bytes {
            return None;
        }

        let key = (from_id, transfer_id);
        if !self.inflight.contains_key(&key) {
            if self.inflight.len() >= RAFT_SNAP_MAX_INFLIGHT {
                if let Some(oldest_key) = self
                    .inflight
                    .iter()
                    .min_by_key(|(_, t)| t.last_updated_ms)
                    .map(|(k, _)| *k)
                {
                    self.inflight.remove(&oldest_key);
                }
            }
            self.inflight.insert(
                key,
                InflightSnapTransfer {
                    peer_key,
                    total_chunks,
                    total_bytes,
                    received: vec![false; total_chunks as usize],
                    received_count: 0,
                    buf: vec![0u8; total_bytes],
                    last_updated_ms: now_ms,
                },
            );
        }

        let entry = self.inflight.get_mut(&key)?;
        if entry.peer_key != peer_key {
            return None;
        }
        if entry.total_chunks != total_chunks || entry.total_bytes != total_bytes {
            self.inflight.remove(&key);
            return None;
        }
        entry.last_updated_ms = now_ms;
        if !entry.received[chunk_idx as usize] {
            entry.buf[offset..end].copy_from_slice(data);
            entry.received[chunk_idx as usize] = true;
            entry.received_count += 1;
        }
        if entry.received_count == entry.total_chunks {
            let done = self.inflight.remove(&key)?;
            Some((from_id, done.buf))
        } else {
            None
        }
    }
}

/// Iterate over entries in `map` whose keys start with `prefix` and (when
/// `cursor` is non-empty) are strictly greater than `cursor`.
fn prefix_range_after<'a, V>(
    map: &'a BTreeMap<String, V>,
    prefix: &'a str,
    cursor: &'a str,
) -> impl Iterator<Item = (&'a String, &'a V)> {
    let start_bound = if !cursor.is_empty() && cursor >= prefix {
        std::ops::Bound::Excluded(cursor)
    } else {
        std::ops::Bound::Included(prefix)
    };
    map.range::<str, _>((start_bound, std::ops::Bound::Unbounded))
        .take_while(move |(k, _)| k.starts_with(prefix))
}

/// Iterate over entries in `map` whose keys start with `prefix` using
/// `BTreeMap::range`, avoiding a full linear scan.
#[cfg(test)]
fn prefix_range<'a, V>(
    map: &'a BTreeMap<String, V>,
    prefix: &'a str,
) -> impl Iterator<Item = (&'a String, &'a V)> {
    prefix_range_after(map, prefix, "")
}

fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    use super::prefix_range;
    use std::collections::BTreeMap;

    #[test]
    fn prefix_range_matches_only_prefix_subset() {
        let mut map = BTreeMap::new();
        for (k, v) in [
            ("a/1", 1),
            ("a/2", 2),
            ("rnode/jobs", 10),
            ("rnode/jobs/1", 11),
            ("rnode/jobs/2", 12),
            ("rnode/leases/1", 20),
            ("z/last", 99),
        ] {
            map.insert(k.to_string(), v);
        }

        let got: Vec<(&str, i32)> = prefix_range(&map, "rnode/jobs/")
            .map(|(k, &v)| (k.as_str(), v))
            .collect();
        assert_eq!(got, vec![("rnode/jobs/1", 11), ("rnode/jobs/2", 12)]);

        let exact_and_children: Vec<(&str, i32)> = prefix_range(&map, "rnode/jobs")
            .map(|(k, &v)| (k.as_str(), v))
            .collect();
        assert_eq!(
            exact_and_children,
            vec![
                ("rnode/jobs", 10),
                ("rnode/jobs/1", 11),
                ("rnode/jobs/2", 12)
            ]
        );

        let none: Vec<(&str, i32)> = prefix_range(&map, "rnode/missing/")
            .map(|(k, &v)| (k.as_str(), v))
            .collect();
        assert!(none.is_empty());

        let all_count = prefix_range(&map, "").count();
        assert_eq!(all_count, map.len());
    }

    #[test]
    fn corrupt_snapshot_fails_startup_with_invalid_data() {
        use super::{CnodeConfig, CnodeServer};
        use crate::raft_store::RedbRaftStorage;
        use crate::wire::{Anchor, AnchorPeer};
        use raft::eraftpb::{ConfState, Snapshot};
        use std::io;
        use std::time::{SystemTime, UNIX_EPOCH};

        let uniq = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let data_path = std::env::temp_dir().join(format!(
            "cnode_corrupt_snap_{}_{}.redb",
            std::process::id(),
            uniq
        ));

        {
            let mut storage = RedbRaftStorage::open(&data_path).expect("open raft store");
            let mut snap = Snapshot::default();
            let meta = snap.mut_metadata();
            meta.index = 5;
            meta.term = 1;
            meta.conf_state = Some(ConfState {
                voters: vec![1],
                ..Default::default()
            });
            snap.data = b"not-a-valid-capnp-snapshot".to_vec().into();
            storage
                .persist_ready(None, &[], Some(&snap))
                .expect("persist corrupt snapshot");
        }

        let cfg = CnodeConfig::new(
            1,
            Anchor {
                cluster_uuid: 42,
                peers: vec![AnchorPeer {
                    id: 1,
                    addr: "127.0.0.1:0".to_string(),
                }],
                auth_token: None,
            },
            data_path.clone(),
            "127.0.0.1:0".parse().unwrap(),
        );

        let res = CnodeServer::new(cfg);
        let _ = std::fs::remove_file(&data_path);
        match res {
            Ok(_) => panic!("expected Err(InvalidData) on corrupt snapshot"),
            Err(err) => assert_eq!(
                err.kind(),
                io::ErrorKind::InvalidData,
                "expected InvalidData, got {err:?}"
            ),
        }
    }

    #[test]
    fn get_map_epoch_cache_delta_and_large_chunked_sync() {
        use super::{CnodeConfig, CnodeServer, MAX_MAP_CHUNK_BYTES};
        use crate::capnp_codec::{GetMapBody, GetMapReq, GetMapResp};
        use crate::map::{
            ClusterMap, CnodeCommand, DeviceRecord, DeviceState, DriveCaps, FailureDomain,
        };
        use crate::wire::{Anchor, AnchorPeer};
        use diskio::DeviceClass;
        use std::time::{SystemTime, UNIX_EPOCH};

        let uniq = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let data_path = std::env::temp_dir().join(format!(
            "cnode_get_map_scaling_{}_{}.redb",
            std::process::id(),
            uniq
        ));
        let cfg = CnodeConfig::new(
            1,
            Anchor {
                cluster_uuid: 777,
                peers: vec![AnchorPeer {
                    id: 1,
                    addr: "127.0.0.1:0".to_string(),
                }],
                auth_token: None,
            },
            data_path.clone(),
            "127.0.0.1:0".parse().unwrap(),
        );
        let mut srv = CnodeServer::new(cfg).expect("create CnodeServer");

        // Apply 3 topology-changing commands and record their deltas.
        let apply_cmd = |srv: &mut CnodeServer, cmd: CnodeCommand| {
            let (_, d) = srv.state.apply_with_delta(cmd).expect("apply cmd");
            if let Some(delta) = d {
                srv.cached_map_valid = false;
                srv.record_map_delta(delta);
            }
        };

        let mk_dev = |id: u64| DeviceRecord {
            device_id: id,
            udp_port: 9000 + (id as u16 % 1000),
            caps: DriveCaps {
                device_class: DeviceClass::Nvme,
                alloc_unit_bytes: 4 * 1024 * 1024,
                lanes: 4,
            },
            shard_count: 8,
            capacity_bytes: 1024 * 1024 * 1024,
            used_bytes: 0,
            state: DeviceState::In,
            rdma: None,
        };

        apply_cmd(
            &mut srv,
            CnodeCommand::RegisterNode {
                node_id: 1,
                addr: "10.0.0.1:8000".to_string(),
                failure_domain: FailureDomain(vec![("rack".to_string(), "r1".to_string())]),
                devices: vec![mk_dev(10)],
                lease_until_ms: 5000,
            },
        );
        let epoch1_map = srv.state.map.clone();

        apply_cmd(
            &mut srv,
            CnodeCommand::RegisterNode {
                node_id: 2,
                addr: "10.0.0.2:8000".to_string(),
                failure_domain: FailureDomain(vec![("rack".to_string(), "r2".to_string())]),
                devices: vec![mk_dev(20)],
                lease_until_ms: 5000,
            },
        );
        apply_cmd(
            &mut srv,
            CnodeCommand::SetDeviceState {
                node_id: 2,
                device_id: 20,
                state: DeviceState::Out,
            },
        );
        assert_eq!(srv.state.map.map_epoch, 3);

        // 1. since_epoch == current returns Unchanged.
        let resp = GetMapResp::from_capnp(&srv.build_get_map_resp_bytes(&GetMapReq {
            since_epoch: 3,
            ..Default::default()
        }))
        .unwrap();
        assert_eq!(resp.map_epoch, 3);
        assert_eq!(resp.body, GetMapBody::Unchanged);

        // 2. since_epoch == 1 returns multi-epoch delta chain (1 -> 2 -> 3).
        let resp = GetMapResp::from_capnp(&srv.build_get_map_resp_bytes(&GetMapReq {
            since_epoch: 1,
            ..Default::default()
        }))
        .unwrap();
        assert_eq!(resp.map_epoch, 3);
        let mut patched = epoch1_map;
        match resp.body {
            GetMapBody::Deltas(deltas) => {
                assert_eq!(deltas.len(), 2);
                for d in &deltas {
                    patched.apply_delta(d).unwrap();
                }
            }
            other => panic!("expected Deltas, got {other:?}"),
        }
        assert_eq!(patched, srv.state.map);

        // 3. Populate 20,000 simulated drives (>1 MiB serialized ClusterMap)
        // and verify chunked full-map sync + epoch caching.
        let mut big_nodes = 0u64;
        let mut dev_id = 1000u64;
        for rack in 0..200u64 {
            let mut devs = Vec::with_capacity(100);
            for _ in 0..100 {
                devs.push(mk_dev(dev_id));
                dev_id += 1;
            }
            big_nodes += 1;
            let _ = srv.state.apply(CnodeCommand::RegisterNode {
                node_id: 100 + big_nodes,
                addr: format!("10.1.{rack}.1:8000"),
                failure_domain: FailureDomain(vec![("rack".to_string(), format!("r{rack}"))]),
                devices: devs,
                lease_until_ms: 99_999,
            });
        }
        srv.cached_map_valid = false;
        let expected_epoch = srv.state.map.map_epoch;
        let raw_len = srv.cached_map_bytes().len();
        assert!(
            raw_len > 1024 * 1024,
            "expected >1 MiB ClusterMap for 10k drives, got {raw_len} bytes"
        );

        let mut assembled = Vec::with_capacity(raw_len);
        let mut offset = 0u32;
        let mut chunks_seen = 0usize;
        loop {
            let resp_bytes = srv.build_get_map_resp_bytes(&GetMapReq {
                since_epoch: 0,
                chunk_offset: offset,
                max_chunk_bytes: 0,
                expected_epoch: if offset == 0 { 0 } else { expected_epoch },
            });
            let resp = GetMapResp::from_capnp(&resp_bytes).unwrap();
            assert_eq!(resp.map_epoch, expected_epoch);
            match resp.body {
                GetMapBody::Chunk {
                    offset: got_off,
                    total_bytes,
                    has_more,
                    data,
                } => {
                    assert_eq!(got_off, offset);
                    assert_eq!(total_bytes as usize, raw_len);
                    assert!(data.len() <= MAX_MAP_CHUNK_BYTES);
                    offset += data.len() as u32;
                    assembled.extend_from_slice(&data);
                    chunks_seen += 1;
                    if !has_more {
                        break;
                    }
                }
                other => panic!("expected Chunk, got {other:?}"),
            }
        }
        assert!(chunks_seen >= 2, "expected multiple chunks, got {chunks_seen}");
        assert_eq!(assembled.len(), raw_len);
        let decoded = ClusterMap::from_capnp(&assembled).expect("decode reassembled ClusterMap");
        assert_eq!(decoded.map_epoch, expected_epoch);
        assert_eq!(decoded.nodes.len(), srv.state.map.nodes.len());

        // Mismatched expected_epoch resets cleanly to offset 0.
        let reset_resp = GetMapResp::from_capnp(&srv.build_get_map_resp_bytes(&GetMapReq {
            since_epoch: 0,
            chunk_offset: 512 * 1024,
            max_chunk_bytes: 0,
            expected_epoch: expected_epoch - 1,
        }))
        .unwrap();
        match reset_resp.body {
            GetMapBody::Chunk { offset, .. } => assert_eq!(offset, 0),
            other => panic!("expected reset Chunk at offset 0, got {other:?}"),
        }

        drop(srv);
        let _ = std::fs::remove_file(&data_path);
    }

    #[test]
    fn paginate_kv_and_leases_respect_limit_and_byte_budget() {
        use super::{paginate_kv, paginate_leases, MAX_LIST_PAGE_BYTES};
        use crate::capnp_codec::{KvListReq, LeaseListReq};
        use crate::kv::{KvEntry, LeaseRecord};
        use std::collections::BTreeMap;

        // 1. Count-limited KV pagination.
        let mut kv = BTreeMap::new();
        for i in 0..10 {
            kv.insert(
                format!("job/{i:02}"),
                KvEntry {
                    value: vec![i as u8; 8],
                    version: i + 1,
                    lease_key: None,
                },
            );
        }
        kv.insert(
            "other/1".to_string(),
            KvEntry {
                value: vec![99],
                version: 1,
                lease_key: None,
            },
        );

        let mut collected = Vec::new();
        let mut cursor = String::new();
        let mut pages = 0;
        loop {
            let resp = paginate_kv(
                &kv,
                &KvListReq {
                    prefix: "job/".to_string(),
                    cursor: cursor.clone(),
                    limit: 3,
                },
            );
            pages += 1;
            collected.extend(resp.entries);
            if !resp.has_more {
                assert!(resp.next_cursor.is_empty());
                break;
            }
            cursor = resp.next_cursor;
        }
        assert_eq!(pages, 4);
        assert_eq!(collected.len(), 10);
        assert_eq!(collected[0].0, "job/00");
        assert_eq!(collected[9].0, "job/09");

        // 2. Byte-budgeted KV pagination (20 x 100 KiB = 2 MiB with limit = 0).
        let mut big_kv = BTreeMap::new();
        for i in 0..20 {
            big_kv.insert(
                format!("blob/{i:02}"),
                KvEntry {
                    value: vec![i as u8; 100 * 1024],
                    version: 1,
                    lease_key: None,
                },
            );
        }
        let mut blob_count = 0;
        let mut cursor = String::new();
        let mut big_pages = 0;
        loop {
            let resp = paginate_kv(
                &big_kv,
                &KvListReq {
                    prefix: "blob/".to_string(),
                    cursor: cursor.clone(),
                    limit: 0,
                },
            );
            let encoded_len = resp.to_capnp().len();
            assert!(
                encoded_len <= MAX_LIST_PAGE_BYTES,
                "page exceeded budget: {encoded_len} > {MAX_LIST_PAGE_BYTES}"
            );
            big_pages += 1;
            blob_count += resp.entries.len();
            if !resp.has_more {
                break;
            }
            cursor = resp.next_cursor;
        }
        assert_eq!(blob_count, 20);
        assert!(big_pages >= 4, "expected >=4 pages for 2 MiB, got {big_pages}");

        // 3. Lease pagination.
        let mut leases = BTreeMap::new();
        for i in 0..7 {
            let key = format!("lease/{i:02}");
            leases.insert(
                key.clone(),
                LeaseRecord {
                    key,
                    owner: Some(i),
                    lease_epoch: 1,
                    lease_until_ms: 99_999,
                },
            );
        }
        let mut got_leases = Vec::new();
        let mut cursor = String::new();
        let mut lease_pages = 0;
        loop {
            let resp = paginate_leases(
                &leases,
                &LeaseListReq {
                    prefix: "lease/".to_string(),
                    cursor: cursor.clone(),
                    limit: 3,
                },
            );
            lease_pages += 1;
            got_leases.extend(resp.records);
            if !resp.has_more {
                break;
            }
            cursor = resp.next_cursor;
        }
        assert_eq!(lease_pages, 3);
        assert_eq!(got_leases.len(), 7);
    }

    #[test]
    fn raft_snapshot_chunking_and_reassembly_roundtrip() {
        use super::{encode_raft_snap_chunks, RaftSnapReassembler, RAFT_SNAP_STALE_MS};
        use prost::Message as ProstMessage;
        use raft::eraftpb::{Message as RaftMessage, MessageType, Snapshot};

        let mut msg = RaftMessage::default();
        msg.set_msg_type(MessageType::MsgSnapshot);
        msg.from = 1;
        msg.to = 2;
        msg.term = 5;
        let mut snap = Snapshot::default();
        snap.mut_metadata().index = 1234;
        snap.mut_metadata().term = 5;
        // >1.5 MiB payload exceeding shinkansen::UNIT_BYTES = 1 MiB.
        snap.data = vec![0xABu8; 1600 * 1024].into();
        msg.set_snapshot(snap);

        let encoded = msg.encode_to_vec();
        assert!(encoded.len() > 1500 * 1024);

        let chunks = encode_raft_snap_chunks(1, 42, &encoded);
        assert!(chunks.len() >= 4, "expected >=4 chunks, got {}", chunks.len());

        let mut reassembler = RaftSnapReassembler::new();
        let mut result = None;
        // Deliver out of order and duplicate one chunk.
        for &idx in &[2usize, 0, 2, 3, 1] {
            if idx < chunks.len() {
                if let Some(done) = reassembler.ingest(10, &chunks[idx], 1000, |id| id == 1) {
                    result = Some(done);
                }
            }
        }
        let (from_id, assembled) = result.expect("reassembly completes");
        assert_eq!(from_id, 1);
        assert_eq!(assembled, encoded);
        let decoded = RaftMessage::decode(assembled.as_slice()).expect("decode RaftMessage");
        assert_eq!(decoded.get_msg_type(), MessageType::MsgSnapshot);
        assert_eq!(decoded.get_snapshot().data.len(), 1600 * 1024);

        // Mismatched peer_key cannot inject chunks into an existing inflight transfer.
        assert!(reassembler.ingest(10, &chunks[0], 5_000, |id| id == 1).is_none());
        assert!(reassembler.ingest(99, &chunks[1], 5_001, |id| id == 1).is_none());
        assert_eq!(reassembler.inflight.len(), 1);
        assert_eq!(
            reassembler.inflight.values().next().unwrap().received_count,
            1
        );

        // Stale transfer eviction after > 30 s.
        assert!(reassembler.ingest(10, &chunks[0], 10_000, |id| id == 1).is_none());
        assert_eq!(reassembler.inflight.len(), 1);
        assert!(reassembler
            .ingest(10, &chunks[1], 10_000 + RAFT_SNAP_STALE_MS + 1, |id| id == 1)
            .is_none());
        // Old transfer evicted, new transfer only has chunk 1.
        assert_eq!(reassembler.inflight.len(), 1);
        assert!(reassembler
            .ingest(10, &chunks[0], 10_000 + RAFT_SNAP_STALE_MS + 2, |id| id == 1)
            .is_none());
    }

    #[test]
    fn raft_snap_reassembler_rejects_unknown_and_oversized() {
        use super::{
            RaftSnapReassembler, RAFT_SNAP_CHUNK_BYTES, RAFT_SNAP_CHUNK_HEADER_LEN,
            RAFT_SNAP_MAX_BYTES, RAFT_SNAP_MAX_CHUNKS,
        };

        let make_frame = |from_id: u64, transfer_id: u64, total_chunks: u32, total_bytes: u32| {
            let mut f = vec![0u8; RAFT_SNAP_CHUNK_HEADER_LEN + 4];
            f[0..8].copy_from_slice(&from_id.to_le_bytes());
            f[8..16].copy_from_slice(&transfer_id.to_le_bytes());
            f[16..20].copy_from_slice(&0u32.to_le_bytes());
            f[20..24].copy_from_slice(&total_chunks.to_le_bytes());
            f[24..28].copy_from_slice(&total_bytes.to_le_bytes());
            f[28..32].copy_from_slice(&4u32.to_le_bytes());
            f
        };

        let mut reassembler = RaftSnapReassembler::new();
        // Seed one legitimate transfer (chunk 0 of 2, full RAFT_SNAP_CHUNK_BYTES).
        let legit_total = (RAFT_SNAP_CHUNK_BYTES + 4) as u32;
        let mut legit = vec![0u8; RAFT_SNAP_CHUNK_HEADER_LEN + RAFT_SNAP_CHUNK_BYTES];
        legit[0..8].copy_from_slice(&1u64.to_le_bytes());
        legit[8..16].copy_from_slice(&100u64.to_le_bytes());
        legit[16..20].copy_from_slice(&0u32.to_le_bytes());
        legit[20..24].copy_from_slice(&2u32.to_le_bytes());
        legit[24..28].copy_from_slice(&legit_total.to_le_bytes());
        legit[28..32].copy_from_slice(&(RAFT_SNAP_CHUNK_BYTES as u32).to_le_bytes());
        assert!(reassembler.ingest(10, &legit, 1000, |id| id == 1).is_none());
        assert_eq!(reassembler.inflight.len(), 1);

        // Unknown peer rejected without inserting or evicting.
        let unknown = make_frame(99, 200, 1, 16);
        assert!(reassembler.ingest(10, &unknown, 1001, |id| id == 1).is_none());
        assert_eq!(reassembler.inflight.len(), 1);

        // Zero total_bytes rejected.
        let zero = make_frame(1, 201, 1, 0);
        assert!(reassembler.ingest(10, &zero, 1002, |id| id == 1).is_none());
        assert_eq!(reassembler.inflight.len(), 1);

        // Oversized total_bytes rejected.
        let too_big = make_frame(1, 202, 1, (RAFT_SNAP_MAX_BYTES + 1) as u32);
        assert!(reassembler.ingest(10, &too_big, 1003, |id| id == 1).is_none());
        assert_eq!(reassembler.inflight.len(), 1);

        // Oversized total_chunks rejected.
        let too_many = make_frame(1, 203, RAFT_SNAP_MAX_CHUNKS + 1, 16);
        assert!(reassembler.ingest(10, &too_many, 1004, |id| id == 1).is_none());
        assert_eq!(reassembler.inflight.len(), 1);
    }

    #[test]
    fn max_snapshot_packed_bytes_guard_matches_reader_limit() {
        assert_eq!(super::MAX_SNAPSHOT_PACKED_BYTES, 32 * 1024 * 1024);
        assert_eq!(
            super::RAFT_SNAP_MAX_BYTES,
            super::MAX_SNAPSHOT_PACKED_BYTES + 1024 * 1024
        );
        assert_eq!(
            morze_cnode_proto::capnp_codec::PACKED_READER_OPTIONS.traversal_limit_in_words,
            Some(4 * 1024 * 1024)
        );
    }

    #[test]
    fn queue_handler_does_not_block_when_channel_full() {
        use super::{
            mpsc, HandlerOutcome, IncomingReq, QueueHandler, Request, RpcHandler, CODE_OVERLOADED,
            OP_STATUS,
        };
        let (tx, _rx) = mpsc::sync_channel::<IncomingReq>(4096);
        let mut handler = QueueHandler {
            op: OP_STATUS,
            name: "status",
            tx,
        };
        let req = Request {
            peer_key: 1,
            request_id: 1,
            op: OP_STATUS,
            flags: 0,
            tenant: 0,
            epoch: 0,
            deadline_ms: 0,
            payload: &[],
            segments: None,
        };
        let mut pending = 0usize;
        let mut busy = 0usize;
        for _ in 0..4200 {
            match handler.handle(&req) {
                HandlerOutcome::Pending => pending += 1,
                HandlerOutcome::Reply(reply) => {
                    assert_eq!(reply.code(), CODE_OVERLOADED);
                    busy += 1;
                }
                _ => panic!("unexpected handler outcome"),
            }
        }
        assert_eq!(pending, 4096);
        assert_eq!(busy, 104);
    }

    #[test]
    fn queue_handler_raft_ops_return_overloaded_when_channel_full() {
        use super::{
            mpsc, HandlerOutcome, IncomingReq, QueueHandler, Request, RpcHandler, CODE_OVERLOADED,
            OP_RAFT_SNAP_CHUNK, OP_RAFT_STEP,
        };
        for op in [OP_RAFT_STEP, OP_RAFT_SNAP_CHUNK] {
            let (tx, _rx) = mpsc::sync_channel::<IncomingReq>(1);
            let mut handler = QueueHandler {
                op,
                name: "raft",
                tx,
            };
            let req = Request {
                peer_key: 42,
                request_id: 1,
                op,
                flags: 0,
                tenant: 0,
                epoch: 0,
                deadline_ms: 0,
                payload: &[],
                segments: None,
            };
            assert!(matches!(handler.handle(&req), HandlerOutcome::Reply(r) if r.code() == 0));
            match handler.handle(&req) {
                HandlerOutcome::Reply(reply) => assert_eq!(reply.code(), CODE_OVERLOADED),
                _ => panic!("expected CODE_OVERLOADED when channel full for op {op:#x}"),
            }
        }
    }

    #[test]
    fn acquire_lease_clamps_client_now_ms_and_rejects_steal() {
        use crate::map::CnodeCommand;
        use crate::wire::{Anchor, AnchorPeer};

        let sock = std::net::UdpSocket::bind("127.0.0.1:0").expect("bind cnode port");
        let addr = sock.local_addr().expect("local addr");
        drop(sock);

        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        let tmp_dir = std::env::temp_dir().join(format!(
            "morze_cnode_lease_adv_{}_{}",
            std::process::id(),
            now
        ));
        std::fs::create_dir_all(&tmp_dir).expect("create tmp dir");

        let anchor = Anchor {
            cluster_uuid: 0x1060_0001_0002_00aa,
            peers: vec![AnchorPeer {
                id: 1,
                addr: addr.to_string(),
            }],
            auth_token: None,
        };
        let mut server = super::CnodeServer::spawn(super::CnodeConfig::new(
            1,
            anchor.clone(),
            tmp_dir.join("cnode-1.redb"),
            addr,
        ))
        .expect("spawn CnodeServer");

        let rpc_call = |op: u8, payload: &[u8]| -> Result<Vec<u8>, String> {
            let local: std::net::SocketAddr = "127.0.0.1:0".parse().unwrap();
            let frame_size = 65_507;
            let bearer = super::BatchIoUring::bind(local, frame_size)
                .map_err(|e| e.to_string())?;
            let mut client = super::Session::client(
                bearer,
                super::Budget::new(8, frame_size),
                addr,
            );
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            let mut req_id: Option<u64> = None;
            while std::time::Instant::now() < deadline {
                let now_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_millis() as u64;
                if req_id.is_none() {
                    if let Ok(id) = client.submit_small(op, 0, 0, payload, 5_000, now_ms, false) {
                        req_id = Some(id);
                    }
                }
                for ev in client.poll(now_ms) {
                    match ev {
                        super::Event::Completed {
                            request_id, reply, ..
                        } if Some(request_id) == req_id => match reply {
                            super::Reply::Ok { body } => return Ok(body.to_vec()),
                            super::Reply::Err { code, message } => {
                                return Err(format!("rpc err code={code}: {message}"))
                            }
                            _ => return Err("unexpected reply".to_string()),
                        },
                        super::Event::TimedOut { request_id, .. }
                            if Some(request_id) == req_id =>
                        {
                            return Err("rpc timeout".to_string());
                        }
                        super::Event::HandshakeFailed { reason } => {
                            return Err(format!("handshake failed: {reason:?}"));
                        }
                        _ => {}
                    }
                }
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            Err("rpc timeout".to_string())
        };

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let lease_until_ms = now.saturating_add(5_000);
            let acq = CnodeCommand::AcquireLease {
                key: "lock/adv".to_string(),
                owner: 101,
                lease_until_ms,
                now_ms: now,
            };
            match rpc_call(super::OP_PROPOSE, &acq.to_capnp()) {
                Ok(_) => break,
                Err(e) => {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "initial AcquireLease failed: {e}"
                    );
                    std::thread::sleep(std::time::Duration::from_millis(50));
                }
            }
        }

        // Malicious client sends now_ms = u64::MAX trying to force expiry and steal the lease.
        let steal = CnodeCommand::AcquireLease {
            key: "lock/adv".to_string(),
            owner: 202,
            lease_until_ms: u64::MAX,
            now_ms: u64::MAX,
        };
        let err = rpc_call(super::OP_PROPOSE, &steal.to_capnp())
            .expect_err("AcquireLease with now_ms=u64::MAX must not steal active lease");
        let _ = err;

        server.stop();
        server.join();
        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    #[test]
    fn kv_compare_lease_epoch_eq_rejects_unowned_lease() {
        use crate::kv::{KvCompare, KvOp};
        use crate::map::{CnodeCommand, ClusterMap};

        let mut map = ClusterMap::new(1);
        let txn = CnodeCommand::KvTxn {
            compares: vec![KvCompare::LeaseEpochEq {
                lease_key: "lock/never-acquired".to_string(),
                epoch: 1,
            }],
            ops: vec![KvOp::Put {
                key: "k1".to_string(),
                value: b"v1".to_vec(),
                lease_key: None,
            }],
        };
        let res = map.apply(txn);
        assert!(
            res.is_err(),
            "KvCompare::LeaseEpochEq must reject an unowned lease, got {res:?}"
        );
    }
}
