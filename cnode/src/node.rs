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
use shinkansen::rpc::dispatch::{Event, HandlerOutcome, Reply, Request, RpcHandler};
use shinkansen::transport::Budget;
use slog::{o, Logger};

use crate::map::{CnodeCommand, NodeState};
use crate::capnp_codec::{
    KvGetReq, KvGetResp, KvListReq, KvListResp, LeaseGetReq, LeaseGetResp, LeaseListReq,
    LeaseListResp,
};
use crate::raft_store::RedbRaftStorage;
use crate::state::CnodeState;
use crate::wire::{
    Anchor, CnodeStatus, ConfChangeReq, CODE_INVALID_REQ, CODE_NOT_LEADER, CODE_RAFT_ERR,
    MORZE_PROTOCOL_VERSION, OP_CONF_CHANGE, OP_GET_MAP, OP_KV_GET, OP_KV_LIST, OP_LEASE_GET,
    OP_LEASE_LIST, OP_PROPOSE, OP_RAFT_STEP, OP_STATUS,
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
    Propose {
        peer_key: u64,
        request_id: u64,
        payload: Vec<u8>,
    },
    GetMap {
        peer_key: u64,
        request_id: u64,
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
    tx: mpsc::Sender<IncomingReq>,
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
            OP_RAFT_STEP => {
                let _ = self.tx.send(IncomingReq::RaftStep {
                    payload: req.payload.to_vec(),
                });
                HandlerOutcome::Reply(Reply::ok(Vec::new()))
            }
            OP_PROPOSE => {
                let _ = self.tx.send(IncomingReq::Propose {
                    peer_key: req.peer_key,
                    request_id: req.request_id,
                    payload: req.payload.to_vec(),
                });
                HandlerOutcome::Pending
            }
            OP_GET_MAP => {
                let _ = self.tx.send(IncomingReq::GetMap {
                    peer_key: req.peer_key,
                    request_id: req.request_id,
                });
                HandlerOutcome::Pending
            }
            OP_STATUS => {
                let _ = self.tx.send(IncomingReq::Status {
                    peer_key: req.peer_key,
                    request_id: req.request_id,
                });
                HandlerOutcome::Pending
            }
            OP_CONF_CHANGE => {
                let _ = self.tx.send(IncomingReq::ConfChange {
                    peer_key: req.peer_key,
                    request_id: req.request_id,
                    payload: req.payload.to_vec(),
                });
                HandlerOutcome::Pending
            }
            OP_KV_GET => {
                let _ = self.tx.send(IncomingReq::KvGet {
                    peer_key: req.peer_key,
                    request_id: req.request_id,
                    payload: req.payload.to_vec(),
                });
                HandlerOutcome::Pending
            }
            OP_KV_LIST => {
                let _ = self.tx.send(IncomingReq::KvList {
                    peer_key: req.peer_key,
                    request_id: req.request_id,
                    payload: req.payload.to_vec(),
                });
                HandlerOutcome::Pending
            }
            OP_LEASE_GET => {
                let _ = self.tx.send(IncomingReq::LeaseGet {
                    peer_key: req.peer_key,
                    request_id: req.request_id,
                    payload: req.payload.to_vec(),
                });
                HandlerOutcome::Pending
            }
            OP_LEASE_LIST => {
                let _ = self.tx.send(IncomingReq::LeaseList {
                    peer_key: req.peer_key,
                    request_id: req.request_id,
                    payload: req.payload.to_vec(),
                });
                HandlerOutcome::Pending
            }
            _ => HandlerOutcome::Reply(Reply::err(CODE_INVALID_REQ, "unknown op")),
        }
    }
}

/// Single-threaded `cnode` consensus server.
pub struct CnodeServer {
    id: u64,
    raw_node: RawNode<RedbRaftStorage>,
    state: CnodeState,
    server: Session<BatchIoUring>,
    local_addr: SocketAddr,
    incoming_rx: mpsc::Receiver<IncomingReq>,
    peers: HashMap<u64, SocketAddr>,
    peer_clients: HashMap<u64, Session<BatchIoUring>>,
    outbound_queues: HashMap<u64, VecDeque<Vec<u8>>>,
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
        let mut server = Session::server(bearer, Budget::new(128, SERVER_FRAME_SIZE));

        let (incoming_tx, incoming_rx) = mpsc::channel();
        for (op, name) in [
            (OP_RAFT_STEP, "raft_step"),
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
            let _ = raw_node.mut_store().save_peers(&entries);
        }

        let now = Instant::now();
        Ok(Self {
            id: config.id,
            raw_node,
            state,
            server,
            local_addr,
            incoming_rx,
            peers,
            peer_clients: HashMap::new(),
            outbound_queues: HashMap::new(),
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
                            let _ = self.raw_node.step(msg);
                        } else {
                            eprintln!(
                                "cnode-{}: rejecting OP_RAFT_STEP from unknown peer id {}",
                                self.id, msg.from
                            );
                        }
                    }
                }
                IncomingReq::GetMap {
                    peer_key,
                    request_id,
                } => {
                    let reply = Reply::ok(self.state.map.to_capnp());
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
                    let reply = match KvListReq::from_capnp(&payload) {
                        Ok(req) => {
                            let entries = prefix_range(&self.state.kv, &req.prefix)
                                .map(|(k, v)| (k.clone(), v.clone()))
                                .collect();
                            Reply::ok(KvListResp { entries }.to_capnp())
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
                    let reply = match LeaseListReq::from_capnp(&payload) {
                        Ok(req) => {
                            let records = prefix_range(&self.state.leases, &req.prefix)
                                .map(|(_, v)| v.clone())
                                .collect();
                            Reply::ok(LeaseListResp { records }.to_capnp())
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
                        CnodeCommand::RegisterNode { lease_until_ms, .. }
                        | CnodeCommand::Heartbeat { lease_until_ms, .. }
                        | CnodeCommand::AcquireLease { lease_until_ms, .. }
                            if *lease_until_ms > max_lease =>
                        {
                            *lease_until_ms = max_lease;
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
                            Ok(cmd) => match self.state.apply(cmd) {
                                Ok(epoch) => Some(Reply::ok(epoch.to_le_bytes().to_vec())),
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
            self.peer_clients.entry(to).or_insert_with(|| {
                let local = peer_client_bind_addr(addr);
                let bearer = BatchIoUring::bind(local, CLIENT_FRAME_SIZE)
                    .expect("bind peer client bearer");
                Session::client(bearer, Budget::new(32, CLIENT_FRAME_SIZE), addr)
            });
            let q = self.outbound_queues.entry(to).or_default();
            if q.len() >= MAX_OUTBOUND_QUEUE_PER_PEER {
                q.pop_front();
            }
            q.push_back(payload);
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
                for payload in queue.iter() {
                    let res = if payload.len() > 8192 {
                        client.submit_stream_idempotent(
                            OP_RAFT_STEP,
                            0,
                            0,
                            payload,
                            RPC_TIMEOUT_MS,
                            now_ms,
                            false,
                        )
                    } else {
                        client.submit_small(
                            OP_RAFT_STEP,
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
                                "cnode-{}: dropping outbound Raft message to peer {} ({} bytes): {e}",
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

/// Iterate over entries in `map` whose keys start with `prefix` using
/// `BTreeMap::range`, avoiding a full linear scan.
fn prefix_range<'a, V>(
    map: &'a BTreeMap<String, V>,
    prefix: &'a str,
) -> impl Iterator<Item = (&'a String, &'a V)> {
    map.range::<str, _>((std::ops::Bound::Included(prefix), std::ops::Bound::Unbounded))
        .take_while(move |(k, _)| k.starts_with(prefix))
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
}
