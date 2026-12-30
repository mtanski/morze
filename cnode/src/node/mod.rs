//! Single-threaded `cnode` consensus server running `raft::RawNode<RedbRaftStorage>`
//! + `CnodeState` + `shinkansen::Session<BatchIoUring>` with no Tokio runtime.

mod raft_io;
mod rpc;
mod snap;

#[cfg(test)]
mod tests;

use std::collections::{HashMap, VecDeque};
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use morze_logging::{LaneLogger, TAG_SYSTEM};
use morze_metrics::{MetricDef, MetricsRegistry};
use raft::eraftpb::ConfState;
use raft::{Config as RaftConfig, RawNode, StateRole, Storage};
use ring::hmac;
use shinkansen::bearer::BatchIoUring;
use shinkansen::client::Session;
use shinkansen::rpc::dispatch::{Event, HandlerOutcome, Reply};
use shinkansen::transport::Budget;
use slog::{o, Logger};

use crate::map::{CnodeCommand, DeviceState, MapDelta, NodeState};
use crate::raft_store::RedbRaftStorage;
use crate::state::{CnodeState, ProposeEnvelope};
use crate::wire::{
    Anchor, CnodeStatus, MORZE_PROTOCOL_VERSION, OP_CONF_CHANGE, OP_GET_MAP, OP_KV_GET, OP_KV_LIST,
    OP_LEASE_GET, OP_LEASE_LIST, OP_PROPOSE, OP_RAFT_SNAP_CHUNK, OP_RAFT_STEP, OP_STATUS,
};

use rpc::{IncomingReq, QueueHandler};
use snap::RaftSnapReassembler;

pub(super) const TICK_INTERVAL: Duration = Duration::from_millis(50);
pub(super) const LEASE_CHECK_INTERVAL: Duration = Duration::from_secs(1);
pub(super) const SERVER_FRAME_SIZE: usize = 65_507;
pub(super) const CLIENT_FRAME_SIZE: usize = 65_507;
pub(super) const RPC_TIMEOUT_MS: u64 = 5_000;
pub(super) const SNAPSHOT_INTERVAL: u64 = 2048;
pub(super) const MAX_LEASE_MS: u64 = 60_000;
/// Default grace window before a `Down` node's `In` devices are marked `Out` (5 minutes).
pub const DEFAULT_DOWN_OUT_GRACE_MS: u64 = 300_000;
pub(super) const MAX_OUTBOUND_QUEUE_PER_PEER: usize = 256;
pub(super) const PROPOSAL_CTX_LEN: usize = 24;
pub(super) const MAX_MAP_DELTAS: usize = 256;
pub(super) const MAX_DELTA_RESP_BYTES: usize = 768 * 1024;
pub(super) const DEFAULT_MAP_CHUNK_BYTES: usize = 512 * 1024;
pub(super) const MAX_MAP_CHUNK_BYTES: usize = 512 * 1024;
pub(super) const RAFT_STEP_DIRECT_MAX_BYTES: usize = 768 * 1024;
pub(super) const RAFT_HMAC_DOMAIN: &[u8] = b"morze-raft-v1";
pub(super) const RAFT_HMAC_TAG_LEN: usize = 32;

pub const CNODE_CTR_RAFT_STEP_DECODE_ERRORS: usize = 0;
pub const CNODE_CTR_RAFT_UNKNOWN_PEER_DROPS: usize = 1;
pub const CNODE_CTR_RAFT_INBOUND_QUEUE_DROPS: usize = 2;
pub const CNODE_CTR_RAFT_OUTBOUND_QUEUE_DROPS: usize = 3;
pub const CNODE_CTR_RAFT_OUTBOUND_SUBMIT_ERRORS: usize = 4;

/// Prometheus counter definitions exported by `cnode`.
pub const CNODE_COUNTER_DEFS: &[MetricDef] = &[
    MetricDef::new(
        "raft_step_decode_errors_total",
        "Total malformed OP_RAFT_STEP or reassembled snapshot messages dropped.",
    ),
    MetricDef::new(
        "raft_unknown_peer_drops_total",
        "Total Raft messages rejected due to unknown or spoofed peer ID.",
    ),
    MetricDef::new(
        "raft_inbound_queue_drops_total",
        "Total inbound RPCs dropped because the server event-loop queue was full.",
    ),
    MetricDef::new(
        "raft_outbound_queue_drops_total",
        "Total outbound Raft messages dropped due to per-peer queue overflow.",
    ),
    MetricDef::new(
        "raft_outbound_submit_errors_total",
        "Total outbound Raft messages that failed permanently during submission.",
    ),
];

/// Lock-free drop and error counters mirrored into an optional `MetricsRegistry`.
pub struct CnodeCounters {
    registry: Option<Arc<MetricsRegistry>>,
    raft_step_decode_errors: AtomicU64,
    raft_unknown_peer_drops: AtomicU64,
    raft_inbound_queue_drops: AtomicU64,
    raft_outbound_queue_drops: AtomicU64,
    raft_outbound_submit_errors: AtomicU64,
}

impl CnodeCounters {
    pub fn new(registry: Option<Arc<MetricsRegistry>>) -> Self {
        Self {
            registry,
            raft_step_decode_errors: AtomicU64::new(0),
            raft_unknown_peer_drops: AtomicU64::new(0),
            raft_inbound_queue_drops: AtomicU64::new(0),
            raft_outbound_queue_drops: AtomicU64::new(0),
            raft_outbound_submit_errors: AtomicU64::new(0),
        }
    }

    #[inline]
    pub fn inc_step_decode_errors(&self) {
        self.raft_step_decode_errors.fetch_add(1, Ordering::Relaxed);
        if let Some(ref reg) = self.registry {
            reg.inc_counter_atomic(0, CNODE_CTR_RAFT_STEP_DECODE_ERRORS);
        }
    }

    #[inline]
    pub fn inc_unknown_peer_drops(&self) {
        self.raft_unknown_peer_drops.fetch_add(1, Ordering::Relaxed);
        if let Some(ref reg) = self.registry {
            reg.inc_counter_atomic(0, CNODE_CTR_RAFT_UNKNOWN_PEER_DROPS);
        }
    }

    #[inline]
    pub fn inc_inbound_queue_drops(&self) {
        self.raft_inbound_queue_drops.fetch_add(1, Ordering::Relaxed);
        if let Some(ref reg) = self.registry {
            reg.inc_counter_atomic(0, CNODE_CTR_RAFT_INBOUND_QUEUE_DROPS);
        }
    }

    #[inline]
    pub fn inc_outbound_queue_drops(&self) {
        self.raft_outbound_queue_drops.fetch_add(1, Ordering::Relaxed);
        if let Some(ref reg) = self.registry {
            reg.inc_counter_atomic(0, CNODE_CTR_RAFT_OUTBOUND_QUEUE_DROPS);
        }
    }

    #[inline]
    pub fn inc_outbound_submit_errors(&self) {
        self.raft_outbound_submit_errors.fetch_add(1, Ordering::Relaxed);
        if let Some(ref reg) = self.registry {
            reg.inc_counter_atomic(0, CNODE_CTR_RAFT_OUTBOUND_SUBMIT_ERRORS);
        }
    }

    pub fn raft_step_decode_errors_total(&self) -> u64 {
        self.raft_step_decode_errors.load(Ordering::Relaxed)
    }

    pub fn raft_unknown_peer_drops_total(&self) -> u64 {
        self.raft_unknown_peer_drops.load(Ordering::Relaxed)
    }

    pub fn raft_inbound_queue_drops_total(&self) -> u64 {
        self.raft_inbound_queue_drops.load(Ordering::Relaxed)
    }

    pub fn raft_outbound_queue_drops_total(&self) -> u64 {
        self.raft_outbound_queue_drops.load(Ordering::Relaxed)
    }

    pub fn raft_outbound_submit_errors_total(&self) -> u64 {
        self.raft_outbound_submit_errors.load(Ordering::Relaxed)
    }
}

pub(super) type ProposalKey = (u64, u64, u64);

/// Configuration for spawning a `CnodeServer`.
pub struct CnodeConfig {
    pub id: u64,
    pub anchor: Anchor,
    pub data_path: PathBuf,
    pub bind: SocketAddr,
    /// Shared session auth token (defaults to `anchor.auth_token`).
    pub auth_token: Option<String>,
    /// Raft election tick count (each tick is 50 ms). Default: 10 (500 ms).
    pub election_tick: usize,
    /// Raft heartbeat tick count (each tick is 50 ms). Default: 3 (150 ms).
    pub heartbeat_tick: usize,
    /// Grace window in ms before a `Down` node's `In` devices are automatically
    /// marked `Out`. `0` disables automatic `Down -> Out`.
    pub down_out_grace_ms: u64,
    /// Optional Prometheus registry for Raft drop/error counters.
    pub metrics: Option<Arc<MetricsRegistry>>,
    /// Optional structured logger for Raft/RPC diagnostics.
    pub logger: Option<LaneLogger>,
}

impl CnodeConfig {
    pub fn new(id: u64, anchor: Anchor, data_path: PathBuf, bind: SocketAddr) -> Self {
        let auth_token = anchor.auth_token.clone();
        Self {
            id,
            anchor,
            data_path,
            bind,
            auth_token,
            election_tick: 10,
            heartbeat_tick: 3,
            down_out_grace_ms: DEFAULT_DOWN_OUT_GRACE_MS,
            metrics: None,
            logger: None,
        }
    }
}

/// Handle to a running background `CnodeServer` thread.
pub struct CnodeHandle {
    addr: SocketAddr,
    counters: Arc<CnodeCounters>,
    stop: Arc<AtomicBool>,
    join: Option<JoinHandle<io::Result<()>>>,
}

impl CnodeHandle {
    /// Bound UDP address of this `cnode` server.
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Lock-free drop and error counters for this server.
    pub fn counters(&self) -> Arc<CnodeCounters> {
        Arc::clone(&self.counters)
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

/// Single-threaded `cnode` consensus server.
pub struct CnodeServer {
    pub(super) id: u64,
    pub(super) raw_node: RawNode<RedbRaftStorage>,
    pub(super) state: CnodeState,
    pub(super) cached_map_epoch: u64,
    pub(super) cached_map_bytes: Vec<u8>,
    pub(super) cached_map_valid: bool,
    pub(super) map_deltas: VecDeque<MapDelta>,
    pub(super) server: Session<BatchIoUring>,
    pub(super) local_addr: SocketAddr,
    incoming_rx: mpsc::Receiver<IncomingReq>,
    pub(super) peers: HashMap<u64, SocketAddr>,
    pub(super) peer_clients: HashMap<u64, Session<BatchIoUring>>,
    pub(super) auth_token: Option<Vec<u8>>,
    pub(super) raft_auth_enabled: bool,
    pub(super) raft_fallback_key: Option<hmac::Key>,
    pub(super) raft_self_key: Option<hmac::Key>,
    pub(super) raft_peer_keys: HashMap<u64, hmac::Key>,
    pub(super) outbound_queues: HashMap<u64, VecDeque<(u8, Vec<u8>)>>,
    pub(super) next_snap_transfer_id: u64,
    snap_reassembler: RaftSnapReassembler,
    pub(super) pending_proposals: HashMap<ProposalKey, (u64, u64)>,
    pub(super) next_proposal_id: u64,
    pub(super) applied_index: u64,
    pub(super) last_snapshot_index: u64,
    pub(super) down_out_grace_ms: u64,
    pub(super) fatal_err: Option<String>,
    pub(super) counters: Arc<CnodeCounters>,
    pub(super) logger: Option<LaneLogger>,
    last_tick: Instant,
    last_lease_check: Instant,
    pub(super) events: Vec<Event>,
}

impl CnodeServer {
    /// Open storage, bind UDP socket, and initialize the Raft node.
    pub fn new(config: CnodeConfig) -> io::Result<Self> {
        let mut storage = RedbRaftStorage::open(&config.data_path)
            .map_err(|e| io::Error::other(e.to_string()))?;

        let initial = storage
            .initial_state()
            .map_err(|e| io::Error::other(e.to_string()))?;
        if initial.conf_state.voters.is_empty() && initial.conf_state.learners.is_empty() {
            let voters: Vec<u64> = config.anchor.peers.iter().map(|p| p.id).collect();
            let cs = ConfState {
                voters,
                ..Default::default()
            };
            storage
                .set_conf_state(&cs)
                .map_err(|e| io::Error::other(e.to_string()))?;
        }

        let mut state = CnodeState::new(config.anchor.cluster_uuid);
        let mut initial_applied = 0u64;
        if let Ok(snap) = storage.snapshot(0, 0) {
            if !snap.is_empty() && !snap.data.is_empty() {
                initial_applied = snap.get_metadata().index;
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

        let slog_logger = Logger::root(slog::Discard, o!("node" => config.id));
        let mut raw_node = RawNode::new(&raft_cfg, storage, &slog_logger)
            .map_err(|e| io::Error::other(e.to_string()))?;

        let bearer = BatchIoUring::bind(config.bind, SERVER_FRAME_SIZE)?;
        let local_addr = bearer.local_addr();
        let auth_token = config
            .auth_token
            .as_deref()
            .filter(|t| !t.is_empty())
            .map(|t| t.as_bytes().to_vec());
        if let Some(ref tok) = auth_token {
            if tok.len() > shinkansen::rpc::MAX_HELLO_AUTH_TOKEN_BYTES {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "auth_token length {} exceeds MAX_HELLO_AUTH_TOKEN_BYTES ({})",
                        tok.len(),
                        shinkansen::rpc::MAX_HELLO_AUTH_TOKEN_BYTES
                    ),
                ));
            }
        }
        let mut server = Session::server(bearer, Budget::new(128, SERVER_FRAME_SIZE));
        server.set_auth_token(auth_token.clone());

        let counters = Arc::new(CnodeCounters::new(config.metrics));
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
                counters: Arc::clone(&counters),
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
            let entries: Vec<(u64, String)> = peers
                .iter()
                .map(|(&id, addr)| (id, addr.to_string()))
                .collect();
            raw_node
                .mut_store()
                .save_peers(&entries)
                .map_err(|e| io::Error::other(format!("save_peers failed: {e}")))?;
        }

        let raft_fallback_secret = config
            .anchor
            .raft_token
            .as_deref()
            .filter(|s| !s.is_empty())
            .or_else(|| config.auth_token.as_deref().filter(|s| !s.is_empty()));
        let raft_fallback_key =
            raft_fallback_secret.map(|s| hmac::Key::new(hmac::HMAC_SHA256, s.as_bytes()));
        let mut raft_peer_keys = HashMap::new();
        for p in &config.anchor.peers {
            if p.id != config.id {
                if let Some(secret) = p.raft_secret.as_deref().filter(|s| !s.is_empty()) {
                    raft_peer_keys
                        .insert(p.id, hmac::Key::new(hmac::HMAC_SHA256, secret.as_bytes()));
                }
            }
        }
        let raft_self_secret = config
            .anchor
            .peers
            .iter()
            .find(|p| p.id == config.id)
            .and_then(|p| p.raft_secret.as_deref())
            .filter(|s| !s.is_empty())
            .or(raft_fallback_secret);
        let raft_self_key =
            raft_self_secret.map(|s| hmac::Key::new(hmac::HMAC_SHA256, s.as_bytes()));
        let raft_auth_enabled =
            raft_fallback_key.is_some() || raft_self_key.is_some() || !raft_peer_keys.is_empty();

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
            raft_auth_enabled,
            raft_fallback_key,
            raft_self_key,
            raft_peer_keys,
            outbound_queues: HashMap::new(),
            next_snap_transfer_id: 1,
            snap_reassembler: RaftSnapReassembler::new(),
            pending_proposals: HashMap::new(),
            next_proposal_id: 1,
            applied_index: initial_applied,
            last_snapshot_index: initial_applied,
            down_out_grace_ms: config.down_out_grace_ms,
            fatal_err: None,
            counters,
            logger: config.logger,
            last_tick: now,
            last_lease_check: now,
            events: Vec::new(),
        })
    }

    /// Spawn a `CnodeServer` on a dedicated OS thread and return its handle.
    pub fn spawn(config: CnodeConfig) -> io::Result<CnodeHandle> {
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let (tx, rx) = mpsc::channel::<io::Result<(SocketAddr, Arc<CnodeCounters>)>>();

        let join = thread::Builder::new()
            .name(format!("cnode-{}", config.id))
            .spawn(move || {
                let mut srv = match CnodeServer::new(config) {
                    Ok(s) => s,
                    Err(e) => {
                        let _ = tx.send(Err(e));
                        return Ok(());
                    }
                };
                let _ = tx.send(Ok((srv.local_addr, Arc::clone(&srv.counters))));
                srv.run(stop_bg)
            })?;

        let (addr, counters) = rx
            .recv()
            .map_err(|_| io::Error::other("cnode thread exited early"))??;

        Ok(CnodeHandle {
            addr,
            counters,
            stop,
            join: Some(join),
        })
    }

    /// Bound local address.
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Lock-free drop and error counters for this server.
    pub fn counters(&self) -> Arc<CnodeCounters> {
        Arc::clone(&self.counters)
    }

    /// Run the event loop until `stop` is set to `true` or a fatal error occurs.
    pub fn run(&mut self, stop: Arc<AtomicBool>) -> io::Result<()> {
        while !stop.load(Ordering::Relaxed) && self.fatal_err.is_none() {
            if !self.step_once() {
                thread::sleep(Duration::from_millis(2));
            }
        }
        if let Some(log) = self.logger.as_mut() {
            log.flush_dropped();
        }
        if let Some(msg) = self.fatal_err.take() {
            return Err(io::Error::other(msg));
        }
        Ok(())
    }

    /// Perform one non-blocking iteration of the `cnode` event loop.
    /// Returns `true` if any work/progress was made.
    pub fn step_once(&mut self) -> bool {
        let now = Instant::now();
        let now_ms = unix_now_ms();
        let mut progressed = false;

        if !self.server.poll(now_ms).is_empty() {
            progressed = true;
        }
        if self.handle_incoming(now_ms) {
            progressed = true;
        }
        if self.flush_outbound(now_ms) {
            progressed = true;
        }
        if now.duration_since(self.last_tick) >= TICK_INTERVAL {
            self.last_tick = now;
            self.raw_node.tick();
            if let Some(log) = self.logger.as_mut() {
                log.flush_dropped();
            }
            progressed = true;
        }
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
            let has_grace_expired_device = self.down_out_grace_ms > 0
                && self.state.map.nodes.values().any(|n| {
                    n.state == NodeState::Down
                        && n.down_since_ms
                            .is_some_and(|ds| now_ms.saturating_sub(ds) >= self.down_out_grace_ms)
                        && n.devices.values().any(|d| d.state == DeviceState::In)
                });
            let has_expired_kv_lease = self
                .state
                .leases
                .values()
                .any(|l| l.owner.is_some() && l.lease_until_ms <= now_ms);
            if has_expired_node || has_grace_expired_device || has_expired_kv_lease {
                let env = ProposeEnvelope {
                    client_id: 0,
                    proposal_seq: 0,
                    command: CnodeCommand::ExpireLeases {
                        now_ms,
                        down_out_grace_ms: self.down_out_grace_ms,
                    },
                };
                let data = env.to_capnp_packed();
                let _ = self.raw_node.propose(Vec::new(), data);
                progressed = true;
            }
        }
        if self.process_ready(now_ms) {
            progressed = true;
        }
        if self.raw_node.raft.state != StateRole::Leader && !self.pending_proposals.is_empty() {
            self.fail_pending_proposals(now_ms);
            progressed = true;
        }

        progressed
    }

    pub(super) fn log_warn(&mut self, now_ms: u64, tag: u16, msg: &str) {
        if let Some(log) = self.logger.as_mut() {
            log.warn(now_ms.saturating_mul(1000), tag, 0, self.id, 0, 0, msg);
        }
    }

    pub(super) fn log_error(&mut self, now_ms: u64, tag: u16, msg: &str) {
        if let Some(log) = self.logger.as_mut() {
            log.error(now_ms.saturating_mul(1000), tag, 0, self.id, 0, 0, msg);
        }
    }

    pub(super) fn set_fatal(&mut self, now_ms: u64, msg: String) {
        self.log_error(now_ms, TAG_SYSTEM, &msg);
        if self.fatal_err.is_none() {
            self.fatal_err = Some(msg);
        }
    }

    pub(super) fn complete(&mut self, peer_key: u64, request_id: u64, reply: Reply, now_ms: u64) {
        self.events.clear();
        let _ = self.server.complete_by_key(
            peer_key,
            request_id,
            HandlerOutcome::Reply(reply),
            now_ms,
            &mut self.events,
        );
    }

    pub(super) fn raft_key_for_peer(&self, peer_id: u64) -> Option<&hmac::Key> {
        self.raft_peer_keys
            .get(&peer_id)
            .or(self.raft_fallback_key.as_ref())
    }

    pub(super) fn leader_addr(&self) -> Option<String> {
        let leader_id = self.raw_node.raft.leader_id;
        if leader_id == 0 {
            return None;
        }
        self.peers.get(&leader_id).map(|a| a.to_string())
    }

    pub(super) fn status(&self) -> CnodeStatus {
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

pub(super) fn peer_client_bind_addr(target: SocketAddr) -> SocketAddr {
    match target {
        SocketAddr::V4(v4) if v4.ip().is_loopback() => {
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
        }
        SocketAddr::V4(_) => SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0),
        SocketAddr::V6(v6) if v6.ip().is_loopback() => {
            SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 0)
        }
        SocketAddr::V6(_) => SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 0),
    }
}

pub(super) fn encode_proposal_key(key: ProposalKey) -> Vec<u8> {
    let mut ctx = Vec::with_capacity(PROPOSAL_CTX_LEN);
    ctx.extend_from_slice(&key.0.to_le_bytes());
    ctx.extend_from_slice(&key.1.to_le_bytes());
    ctx.extend_from_slice(&key.2.to_le_bytes());
    ctx
}

pub(super) fn parse_proposal_key(ctx: &[u8]) -> Option<ProposalKey> {
    if ctx.len() < PROPOSAL_CTX_LEN {
        return None;
    }
    let node_id = u64::from_le_bytes(ctx[0..8].try_into().ok()?);
    let term = u64::from_le_bytes(ctx[8..16].try_into().ok()?);
    let pid = u64::from_le_bytes(ctx[16..24].try_into().ok()?);
    Some((node_id, term, pid))
}

pub(super) fn sign_raft_frame(key: &hmac::Key, from_id: u64, op: u8, body: &[u8]) -> Vec<u8> {
    let mut ctx = hmac::Context::with_key(key);
    ctx.update(RAFT_HMAC_DOMAIN);
    ctx.update(&from_id.to_le_bytes());
    ctx.update(&[op]);
    ctx.update(body);
    let tag = ctx.sign();
    let mut out = Vec::with_capacity(RAFT_HMAC_TAG_LEN + body.len());
    out.extend_from_slice(tag.as_ref());
    out.extend_from_slice(body);
    out
}

pub(super) fn verify_raft_frame(
    key: &hmac::Key,
    from_id: u64,
    op: u8,
    tag: &[u8],
    body: &[u8],
) -> bool {
    if tag.len() != RAFT_HMAC_TAG_LEN {
        return false;
    }
    let mut ctx = hmac::Context::with_key(key);
    ctx.update(RAFT_HMAC_DOMAIN);
    ctx.update(&from_id.to_le_bytes());
    ctx.update(&[op]);
    ctx.update(body);
    let computed = ctx.sign();
    let expected = computed.as_ref();
    if expected.len() != tag.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&a, &b) in expected.iter().zip(tag.iter()) {
        diff |= a ^ b;
    }
    core::hint::black_box(diff) == 0
}

pub(super) fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
