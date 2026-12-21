//! The upper layer: the session.
//!
//! A session owns one bearer and one flow. It is the thing the reactor
//! drives in its loop. It never touches a socket; the bearer does.
//!
//! There are exactly two directions, both of which share all state:
//!
//! - **client**: builds requests, records them in the in-flight table,
//!   matches replies by request id, fires deadlines.
//! - **server**: validates the request, dedups, dispatches to the
//!   registered handler, records the reply, sends it back.
//!
//! Direction is chosen at construction:
//! `Session::client(bearer, budget, destination)` vs
//! `Session::server(bearer, budget)`. The session id is not a
//! construction input: the server assigns it at HELLO_ACK
//! (protocol.md, section 5) and the client mints only once
//! established.

mod client;
mod dispatch;
mod handshake;
mod link;
mod recovery;
mod server;
mod stats;
mod stream_types;
mod tx;
mod wire;

use stream_types::{frag_count, outbox_done, OutboxKey, OutboxSlab, StreamReceive, UnitFrag};
use wire::{FRAME_FLAG_FIRST, FRAME_FLAG_LAST, FRAME_FLAG_UNIT_END, REPLY_HEADER_LEN, reply_fields, request_datagram_len};
use dispatch::PeerState;
use handshake::HandshakeState;
use link::LinkParams;
use server::assembly::RequestAssembly;
use server::request::{PendingEntry, ParkedRequest};
use crate::bearer::{Bearer, OwnedRecv};
use crate::config::{
    FxHashMap, Limits, ASSEMBLY_EXPIRY_GRACE_MS, LIMIT_REPEAT_MS, OUTBOX_DEADLINE_GRACE_MS,
    OUTBOX_GRACE_MS, OUTBOX_IDLE_MS, PEER_BLACKHOLE_MS, PEER_MALFORMED_MIN_PER_S,
    PEER_MALFORMED_PCT, REPAIR_STEP_BYTES, UNIT_BYTES, UNIT_REPAIR_AFTER_MS,
};
use crate::rpc::dispatch::{
    CODE_ID_EXPIRED, DedupTable, Event, InFlightTable, Reply, RpcHandler, STATUS_ERROR,
};
use crate::transport::pool::{FrameHandle, FramePool};
use crate::transport::{Budget, Flow, RttEstimator};
use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hash};

#[cfg(test)]
use crate::config::FRAME_BYTES_BLK;
#[cfg(test)]
use crate::rpc::header::{CRC_OFFSET, Header, HeaderSpec, HEADER_LEN, VER};
#[cfg(test)]
use crate::rpc::frame::{Frame, FRAME_TYPE_DATA, FRAME_TYPE_HELLO, FRAME_TYPE_HELLO_ACK};
#[cfg(test)]
use crate::rpc::dispatch::HandshakeReason;
#[cfg(test)]
use crate::rpc::request::RequestHeader;
#[cfg(test)]
use stream_types::StreamOutbox;
#[cfg(test)]
use wire::{re_stamp_packet, reply_datagram_len};

/// The session.
/// One queued TX datagram: either an owned buffer (scratch-built
/// datagrams) or a gather entry (header bytes in a pool slot +
/// body as shared `Bytes` sent by iovec -- no body copy;
/// streaming pieces use this).
enum TxDatagram {
    Owned(Vec<u8>),
    Gather {
        handle: FrameHandle,
        header_len: usize,
        body: bytes::Bytes,
        /// First send of a piece (retention charge lands at flush
        /// accept); false for retransmits (already charged).
        retains: bool,
        /// Owning request and piece index (R32: lets
        /// `release_piece_frame` uncharge queued-but-unflushed
        /// gathers cleanly).
        request_id: u64,
        piece_idx: usize,
    },
}

struct GatherItem {
    arr: [u8; 64],
    len: usize,
    body: bytes::Bytes,
    handle: FrameHandle,
    retains: bool,
    request_id: u64,
    piece_idx: usize,
}

pub struct Session<B: Bearer> {
    /// Client side: the server-assigned session id (0 until
    /// HELLO_ACK lands; high 32 bits of every minted request id).
    /// Server side: unused (0) -- a server session serves many
    /// per-peer sub-sessions; each peer's assigned id rides in
    /// `PeerState::session` and replies echo the request's.
    id: u32,
    /// Client handshake progress (see `HandshakeState`); servers
    /// sit at `Established` and never gate on it.
    handshake: HandshakeState,
    /// The nonce of the in-flight/completed handshake (client):
    /// fresh per handshake attempt-series, constant across its
    /// retries so the server cache returns the same id.
    hello_nonce: u64,
    /// Next HELLO (re)send time on the poll clock (client).
    next_hello_ms: u64,
    /// Server side: next session id to allocate (starts at 1;
    /// 0 is the unassigned sentinel, skipped on wrap).
    next_session_id: u32,
    /// Server side: stride added to `next_session_id` per HELLO so
    /// multi-lane reuseport servers keep `(session_id & (K - 1)) == lane_id`.
    lane_stride: u32,
    /// Server side: (peer-key, HELLO nonce) -> allocated session
    /// id, so a retransmitted HELLO re-ACKs the same id instead
    /// of allocating again. Bounded: cleared wholesale past
    /// `HELLO_CACHE_CAP` (a cleared entry just reallocates; the
    /// server accepts any session id in a request, and the dedup
    /// key includes the peer, so a stale client is unharmed).
    hello_cache: FxHashMap<(u64, u64), u32>,
    direction: Direction,
    bearer: B,
    flow: Flow,
    destination: Option<B::Peer>,
    in_flight: InFlightTable,
    dedup: DedupTable,
    /// Requests parked behind the dedup window gap, keyed by
    /// (peer-key, session, seq). Processed in order when the base
    /// reaches them (sequential-ids.md); bounded by the window.
    parked: FxHashMap<(u64, u32, u32), ParkedRequest<B::Peer>>,
    /// Fragmented streamed requests being reassembled, keyed by
    /// (peer, request id). Bounded per assembly by the unit cap
    /// and swept by deadline (server poll).
    assembling: FxHashMap<(B::Peer, u64), RequestAssembly>,
    /// If full-table eviction found no evictable peer at `now_ms`,
    /// skip re-scanning until `now_ms` advances or state is removed.
    evict_empty_at_ms: Option<u64>,
    /// Deferred completions, keyed by (peer-key, request id) so
    /// two clients cannot complete each other's requests (the
    /// entry keeps the source address for the reply send).
    pending: FxHashMap<(u64, u64), PendingEntry<B::Peer>>,
    /// Server-side streaming outboxes, keyed by (peer, request id):
    /// the id alone is not unique across clients. Slab storage
    /// (stream_types::OutboxSlab): the pump walks slot indices in
    /// insertion order; control paths resolve keys via the index.
    outbox: OutboxSlab<B::Peer>,
    /// Grants that arrived before their request: (peer, request id)
    /// -> the granted frontier (the highest unit the server may
    /// send). Taken and removed when the request's outbox is created.
    /// Bounded so a flood of forged grants cannot grow it without
    /// bound.
    /// Early GRANT frontiers for streams whose request has not landed
    /// yet: (granted_to, released_to, last_seen_ms).
    early_grants: FxHashMap<(B::Peer, u64), (u32, u32, u64)>,
    /// Client-side open streaming RPCs, keyed by request id.
    receiving: FxHashMap<u64, StreamReceive>,
    handlers: [Option<Box<dyn RpcHandler + Send>>; 256],
    /// OS-seeded hasher for request-id minting; per-session so
    /// two clients never share a sequence.
    /// The per-session sequential request counter (sequential-ids.md):
    /// low 32 bits of the id; the session id is the high 32.
    seq_counter: u32,
    /// Enforceable limits (design.md, N19): per-peer caps,
    /// dedup bounds, expiry timeouts. Defaults apply until
    /// `set_limits`.
    limits: Limits,
    /// The server-side frame pool (design.md, N16): the streaming outbox keeps
    /// each sent fragment's datagram in a pooled slot instead of a
    /// fresh copy, so a retransmit re-stamps the slot in place and an
    /// ack returns the slot to the pool. Created lazily with the
    /// limits in force at first use, so `set_limits` does not resize
    /// a pool that already exists. `None` on a client.
    pool: Option<FramePool>,
    /// The bulk class's outstanding bytes (protocol.md, section 8.6): the sum
    /// of the charged datagram lengths of every sent-but-not-released
    /// streaming fragment, across all of the server's outboxes.
    /// Bounded by `limits.window_bytes_blk`; a fragment's bytes return
    /// when its pooled frame is released (a bitmap, the GRANT
    /// outbox's expiry drain). Server-side only; 0 on a client.
    bulk_outstanding_bytes: usize,
    /// Number of peers whose `PeerState::bulk_bytes` is currently nonzero.
    /// Maintained across `0 <-> >0` transitions for O(1) contested checks.
    bulk_peers: usize,
    /// Retained gather-body bytes (CachedPiece bodies held for
    /// retransmit): charged into `pool_in_use_bytes` so the pool
    /// watermarks see the same retention the pooled frames used
    /// to represent. Server-side only.
    retained_gather_bytes: usize,
    /// Gather-body bytes currently queued in `tx_outbox` awaiting
    /// flush (not yet transferred to `retained_gather_bytes`):
    /// counted by `send_stream_piece`'s admission gate so one pump
    /// round cannot over-commit the pool while queued pieces hold
    /// only small `SlotClass::Header` slots (R26).
    queued_gather_bytes: usize,
    /// Sparse set of `(peer, request_id, piece_idx)` released by
    /// `release_piece_frame` while still queued in `tx_outbox`.
    /// Empty on the steady-state path so `flush_outbox` stays O(1)
    /// without scanning `tx_outbox`.
    cancelled_queued_gathers: crate::config::FxHashSet<(B::Peer, u64, usize)>,
    /// Where the fair pump starts each poll (rotates every poll so no
    /// outbox is always first; design.md, N18).
    pump_cursor: usize,
    /// Reused pump visit list (slotmap keys), taken out for the
    /// pump walk and put back after (no per-poll alloc).
    pump_scratch: Vec<OutboxKey>,
    /// The pool watermark level (design.md, N16): 0 none, 1 pause, 2 shrink,
    /// 3 shed. Rises at once to the level the pool fill demands and
    /// falls only below the resume mark (`WATERMARK_RESUME_PERCENT`).
    /// Server-side only; 0 on a client.
    watermark_level: u8,
    /// Whether the watermark has crossed above 0 since it last
    /// cleared (design.md, N16): set when the level first rises above 0, stays
    /// set while the level is above 0, and clears only with the
    /// level. Server-side only.
    watermark_latched: bool,
    /// New streaming requests refused by the watermark admission
    /// rules (design.md, N16).
    watermark_refusals: usize,
    /// Bulk streams ended by the shed level with an OVERLOADED final
    /// unit (design.md, N16).
    shed_streams: usize,
    /// Dedup-table replays the session could not serve with stored
    /// data (protocol.md, section 6): a finished stream (the table
    /// keeps no payload for a stream, so the duplicate is answered
    /// with the un-retained refusal), and a replay of a PENDING request
    /// (deferred completion not yet recorded -- no reply exists to
    /// replay, and the duplicate is dropped). Legitimate protocol
    /// retransmits, not malformed input; never fed to the blackhole
    /// reputation window.
    pub replays_unserved: usize,
    /// PTO-driven retransmit batches sent: every `send_resend` call
    /// (a stalled-request timer batch). Steady growth over a run
    /// means replies are not arriving -- loss or stall.
    pub resends_sent: usize,
    /// Datagrams the bearer refused to accept (`send_batch` accepted
    /// fewer than offered): backpressure pressure gauge.
    pub tx_refused: usize,
    /// Bearer send calls (`send_batch`, `send_gathers`) that returned
    /// `Err`: on the ring bearer an oversize datagram (a caller bug)
    /// or a failed ring submit -- never backpressure, which is `Ok(n)`
    /// with `n` under the count offered. The call is treated as 0
    /// accepted, so the datagram stays queued and every later flush
    /// of it counts again: this climbing together with `tx_refused`
    /// is a datagram stuck in the outbox, not a full kernel queue.
    pub send_errors: usize,
    /// Replays of an in-progress stream resumed from the client's
    /// delivered count (protocol.md, section 6).
    pub replays_resumed: usize,
    /// Per-peer admission and reputation state on the server: the
    /// new-RPC token bucket, the one-second garbage window and the
    /// blackhole (design.md, N17). Bounded by
    /// `limits.max_tracked_peers`.
    peers: FxHashMap<B::Peer, PeerState>,
    /// Ring order of tracked peers for amortized O(1) CLOCK eviction.
    peer_ring: Vec<B::Peer>,
    /// Current CLOCK sweep cursor into `peer_ring`.
    peer_clock_hand: usize,
    /// Peer keys evicted from `peers` via CLOCK admission or disconnected
    /// via `Frame::Goodbye`. Drained by callers via
    /// `drain_evicted_peers_into`. Capped at `MAX_EVICTED_PEERS`.
    evicted_peers: Vec<u64>,
    /// Datagrams dropped at the door (blackholed peer, or the peer
    /// table is full).
    dropped: usize,
    sent: usize,
    received: usize,
    rounds: u64,
    handled: u64,
    events_emitted: u64,
    /// Datagrams accepted by the bearer during the last poll's flushes
    /// (per-poll busy/idle signal read once per round on the lane thread).
    tx_flushed: u64,
    malformed: usize,
    errors: usize,
    /// Well-formed ACK frames ignored by the server (bulk uses REPORT).
    ignored_acks: usize,
    /// GRANT datagrams this session sent (the client grants units to
    /// the server) and received (the server reads them).
    grants_sent: usize,
    grants_received: usize,
    /// REPORT datagrams this session sent (the client reports an
    /// incomplete unit's fragment bitmap; protocol.md, section 8.5).
    reports_sent: usize,
    /// REPORT datagrams this session received (the server reads the
    /// repair requests).
    reports_received: usize,
    /// Fragments re-sent because a client REPORT named their bit
    /// clear (protocol.md, section 8.5).
    repairs_sent: usize,
    /// Streams ended with CODE_REPAIR_UNAVAILABLE because a REPORT
    /// named a fragment of a unit at or below the released frontier
    /// (protocol.md, section 8.5).
    repair_errors: usize,
    /// Release probes sent for fully-sent reply outboxes whose final
    /// GRANT was lost (C5, REVIEW.md R2).
    release_probes: usize,
    /// Assembly reports whose derived repair set was empty (C6,
    /// REVIEW.md R2): nothing was re-sent, no packet number swapped,
    /// no backoff reset -- the server already holds the whole request.
    reports_empty: usize,
    /// Finished streamed replies' released frontiers (request id ->
    /// delivered frontier), remembered so a duplicate delivery for an
    /// already-finished stream can be answered with the pure-release
    /// GRANT again (C5, REVIEW.md R2): the grant datagram itself can
    /// be lost, and the server's release probe then needs this
    /// answer. Bounded (cleared wholesale at the cap).
    finished_grants: FxHashMap<u64, u32>,
    /// Streaming DATA frames encoded in `send_stream_piece` (design.md,
    /// N20).
    frames_built: u64,
    /// Piece datagrams copied into the outbox cache in the pump
    /// (design.md, N20). Kept for the zero-copy gate: it must stay at
    /// zero once the cache is pooled (design.md, N16).
    datagram_clones: u64,
    /// Stream ACK datagrams sent (design.md, N20). Bulk sends no per-frame ACK
    /// in v0, so this
    /// must stay 0; the counter remains to pin that.
    acks_sent: u64,
    /// Streaming piece datagrams that left via the bearer (design.md,
    /// N20).
    data_sent: u64,
    /// A recycled per-unit fragment map (protocol.md, section 8.5): each
    /// stream's receive state takes it on submit and returns it on
    /// completion, so the repair state never allocates after the
    /// first stream (the steady-state allocation account stays put).
    units_scratch: FxHashMap<u32, UnitFrag>,
    /// The recycled parallel of the outboxes' `sent_lens` (protocol.md,
    /// section 8.6): an outbox takes it on creation and `release_outbox_frames`
    /// returns it when the outbox is drained, so the bulk byte-window
    /// accounting allocates nothing in the steady state.
    sent_lens_scratch: Vec<usize>,
    stream_msgs_scratch: Vec<crate::transport::StreamMessage>,
    retransmit_scratch: Vec<recovery::RetransmitRequest>,
    recv_buf: Vec<u8>,
    /// Reusable send-path scratch (design.md, N16): the message, frame-body and
    /// datagram buffers are rebuilt per send, twelve payload-
    /// sized allocations and frees per round trip. At 60 KiB that
    /// cycle is the largest single cost of the RPC (glibc trims the
    /// freed pages and faults them back in). These are cleared, not
    /// shrunk, between sends -- the receive path already does this
    /// with `recv_buf`.
    send_message: Vec<u8>,
    send_frame: Vec<u8>,
    send_datagram: Vec<u8>,
    /// The TX outbox: datagrams produced during one poll
    /// round, in production order. Inside `poll` every send is queued
    /// here and the round leaves as ONE `send_batch` right before
    /// `poll` returns, so one round costs one syscall however many
    /// datagrams it produces. Whatever the kernel refuses (`Ok(n)`
    /// with `n < len`, or `Err` = message 0 itself failed) is
    /// indistinguishable from wire loss EXCEPT that EAGAIN (the
    /// kernel queue filled) is backpressure, not loss: the refused
    /// tail stays queued (see `flush_outbox`). Datagrams the kernel
    /// accepted but the network dropped are declared lost and
    /// repaired by the protocol's existing recovery machinery exactly
    /// as a datagram the network swallowed would be. Cleared, never
    /// shrunk: the vec grows monotonically.
    tx_outbox: Vec<(B::Peer, TxDatagram)>,
    /// Pooled TX datagram buffers: flushed datagrams return here
    /// (bounded) instead of freeing, so steady-state sends recycle
    /// allocations instead of malloc+free per datagram. Builders
    /// take from the pool and swap the scratch into the outbox
    /// (zero-copy); control-frame builders take two (body +
    /// datagram) and return the body after encoding.
    tx_pool: Vec<Vec<u8>>,
    /// Staging for flushed datagram buffers between the outbox
    /// drain and the pool push (see `flush_outbox`).
    tx_drain: Vec<Vec<u8>>,
    /// Reused scratch buffer for gather flush items (avoids per-flush
    /// Vec allocation in `flush_outbox`).
    gather_items_scratch: Vec<GatherItem>,
    /// Reusable expiry-key scratch for the server poll's outbox
    /// drain (cleared per poll; capacity kept, so the common
    /// nothing-expired round allocates nothing).
    expired_scratch: Vec<(B::Peer, u64)>,
    /// The clock tick (`now_ms`) the server poll's expiry walks
    /// last ran at: `poll_inner` gates them to one sweep per tick,
    /// since lane rounds outpace deadline movement by orders of
    /// magnitude and a round that cannot expire anything must not
    /// walk every tracked entry.
    expiry_sweep_ms: u64,
    /// Expiry sweeps actually run (the gate's pin: a counter the
    /// sweep test reads -- skipped ticks must not increment it).
    expiry_sweeps: u64,
    /// True while `poll` runs: sends queue in `tx_outbox` and batch
    /// into one `send_batch` per round (the same batching applies to
    /// sends queued outside `poll` -- they leave at the next poll
    /// boundary; see `queue_send`).
    in_poll: bool,
    /// The client's RTT view of the destination, feeding the resend
    /// timer (RFC 9002): srtt/rttvar/min_rtt + PTO with exponential
    /// backoff. One destination per client session, so one estimator
    /// per session. Unseeded until the first ack of an original
    /// transmission; the server keeps one too (its replies are the
    /// latency class's acks).
    rtt: RttEstimator,
    /// The session's un-replied small requests (design.md, N24): the
    /// count `submit_small` parks against. Incremented on submit,
    /// decremented when the reply completes (the reply is the ack,
    /// N15). Only meaningful on a client session.
    small_in_flight: usize,
    /// The ADVERTISED outstanding limit (design.md, N24, Homa-style),
    /// CLIENT side: the limit the server last advertised -- the
    /// client obeys it: no growth on acks, no halving on loss, no
    /// congestion inference. Until the first LIMIT arrives, a
    /// client's limit is its configured ceiling (clamped to the
    /// allowance by `set_limits`). Server side this field is
    /// unused: caps are per-peer (`PeerState::advertised`),
    /// recomputed from window occupancy (dynamic threshold) --
    /// there is no shared balance to drift between peers.
    advertised_smalls: usize,
    /// Lane-local storage write pressure (`0..=100`). At `<= 50`,
    /// advertised limits and bulk grant credits stay at full value;
    /// above `50`, they ramp linearly down to a minimum non-zero floor
    /// at `100` so forward progress continues without deadlock.
    storage_pressure_pct: u8,
    /// Cumulative nanoseconds spent per poll stage (design.md, N24
    /// follow-up profiling): (bearer drain incl. handle_datagram,
    /// server pump, client timers, flush). Reset with the accessors.
    /// Sampled only when `stage_timing` is on (off by default: the
    /// clock reads cost several Instant::now per poll/request even
    /// when nobody reads the counters).
    pub stage_ns: [u64; 6],
    /// Enable the stage_ns sampling above (profiling drivers only).
    stage_timing: bool,
    /// Last millisecond the stalled-small scan ran: the scan is
    /// O(in-flight) per poll, but its predicate changes only when
    /// the ms clock does (resend interval >= 50 ms floor), so polls
    /// inside one millisecond skip it.
    last_stall_scan_ms: u64,
    last_stall_scan_us: u64,
    /// Optional microsecond clock for sub-ms RTT sampling and
    /// resend timing (see `set_clock_us`); None = millisecond
    /// stamps scaled x1000.
    clock_us: Option<fn() -> u64>,
    /// us stamp of the most recent HELLO send (RTT seed sample).
    hello_sent_us: u64,
    /// Single-entry peer-key cache: lanes serve one peer at a time
    /// for long stretches, and the key hash ran 2x per request
    /// (gate + process) on the hot path. Equality-checked, so a
    /// different peer just misses and rehashes.
    peer_key_cache: Option<(B::Peer, u64)>,
    /// The lane's diagnostic trace ring (see `reactor_core::trace`),
    /// the same Arc the bearer below holds: receive, window and send
    /// refusal events land on one timeline. None = every site is one
    /// null check.
    #[cfg(feature = "fiber")]
    trace: Option<std::sync::Arc<reactor_core::trace::TraceRing>>,
    /// The link arithmetic this session cuts its frames by (REVIEW.md
    /// R22 step 8; R1 decision D1: a frame never exceeds the path
    /// MTU): the path MTU set at construction from the bearer's
    /// discovery (default: loopback, `PATH_MTU_DEFAULT`) and clamped
    /// to 1280..=65536 by `set_path_mtu`; the frame size derived
    /// from it until the handshake negotiates one, and the
    /// negotiation formulas (unit bound, bitmap stride, fragment
    /// cuts, grant conversion). Pool slots and the request-assembly
    /// repair granularity do NOT follow a negotiated frame size in
    /// this step (the slot geometry is the 63 KiB loopback one; see
    /// pool.rs and the ASM_REPORT bitmap), so the negotiated value
    /// is bounded by `FRAME_BYTES_MAX` and a full frame always fits
    /// a pool slot.
    link: LinkParams,
    /// Optional shared secret verified once during the `Frame::Hello`
    /// handshake (never per-op on `FRAME_TYPE_DATA`).
    auth_token: Option<Vec<u8>>,
    /// Server-side count of `Frame::Hello` handshakes rejected due to a
    /// missing or mismatched `auth_token`.
    hello_auth_rejected: u64,
}

/// Hash one peer to the u64 discriminator the dedup table keys by
/// Two clients of one server must not share
/// dedup entries even when their random ids collide; the hash adds a
/// second coincidence on top of the id collision. The seed is one
/// process-wide `RandomState`: stable across calls (a per-call seed
/// would hash the same peer differently each time and break replay
/// matching), OS-random across processes.
/// Maximum number of undrained evicted peer keys retained on `Session`.
const MAX_EVICTED_PEERS: usize = 1024;

fn peer_key<P: Hash>(peer: &P) -> u64 {
    static PEER_SEED: std::sync::OnceLock<RandomState> = std::sync::OnceLock::new();
    PEER_SEED.get_or_init(RandomState::new).hash_one(peer)
}

pub use crate::rpc::dispatch::{Mutability, StatusCode};

/// Direction of a session.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Direction {
    Client,
    Server,
}

/// Why a submit failed. Every variant says which stage of the submit
/// failed, so callers can react.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SubmitError {
    /// Called on a server-side session.
    #[error("wrong session direction")]
    WrongDirection,
    /// The client session has no destination configured.
    #[error("no destination configured")]
    NoDestination,
    /// A size bound refused the submit: the message is above the
    /// unit (`UNIT_BYTES`, a fragmented request), or a datagram would
    /// exceed the bearer's max_packet (a small request over the frame
    /// bound, or a first fragment the bearer's datagram limit cannot
    /// carry).
    #[error("message too large for the unit or the bearer's datagram limit")]
    TooLarge,
    /// The flow is at its window (no credits), in frames or in bytes.
    #[error("flow window full (no credits)")]
    NoCredit,
    /// The datagram alone exceeds the flow's byte window, so it can
    /// never be sent whatever returns: the window is misconfigured
    /// for this datagram size (design.md, N16 and config.md). Distinct from
    /// `NoCredit`, which is transient.
    #[error("datagram exceeds the flow's byte window")]
    OverBudget,
    /// The client handshake has not completed (no session id
    /// assigned yet; protocol.md, section 5). Transient exactly
    /// like `NoCredit`: poll drives the HELLO exchange, and the
    /// caller re-submits once established. Nothing was minted.
    #[error("handshake not established (no session id yet)")]
    Handshake,
}

impl<B: Bearer> Session<B> {
    /// The fields client and server construct identically. The
    /// direction fields start neutral here: `client` and `server`
    /// set the handshake state, the direction and the destination
    /// immediately after. The bearer's discovered path MTU, read
    /// before it moves into the struct: the session sizes its
    /// frames against it until `set_path_mtu` overrides (REVIEW.md
    /// R1, step 3; D1).
    fn base(bearer: B, budget: Budget) -> Self {
        let link = LinkParams::from_mtu(bearer.path_mtu());
        Self {
            id: 0,
            handshake: HandshakeState::Unassigned,
            hello_nonce: 0,
            next_hello_ms: 0,
            next_session_id: 1,
            lane_stride: 1,
            hello_cache: FxHashMap::default(),
            direction: Direction::Client,
            bearer,
            flow: Flow::new(0, budget),
            destination: None,
            in_flight: InFlightTable::new(),
            dedup: DedupTable::new(),
            parked: FxHashMap::default(),
            assembling: FxHashMap::default(),
            evict_empty_at_ms: None,
            pending: FxHashMap::default(),
            outbox: OutboxSlab::default(),
            early_grants: FxHashMap::default(),
            receiving: FxHashMap::default(),
            handlers: std::array::from_fn(|_| None),
            seq_counter: 0,
            limits: Limits::default(),
            pool: None,
            bulk_outstanding_bytes: 0,
            bulk_peers: 0,
            retained_gather_bytes: 0,
            queued_gather_bytes: 0,
            cancelled_queued_gathers: crate::config::FxHashSet::default(),
            pump_cursor: 0,
            pump_scratch: Vec::new(),
            watermark_level: 0,
            watermark_latched: false,
            watermark_refusals: 0,
            shed_streams: 0,
            replays_unserved: 0,
            resends_sent: 0,
            tx_refused: 0,
            send_errors: 0,
            replays_resumed: 0,
            peers: FxHashMap::default(),
            peer_ring: Vec::new(),
            peer_clock_hand: 0,
            evicted_peers: Vec::new(),
            dropped: 0,
            sent: 0,
            received: 0,
            rounds: 0,
            handled: 0,
            events_emitted: 0,
            tx_flushed: 0,
            malformed: 0,
            errors: 0,
            ignored_acks: 0,
            grants_sent: 0,
            grants_received: 0,
            reports_sent: 0,
            reports_received: 0,
            repairs_sent: 0,
            repair_errors: 0,
            release_probes: 0,
            reports_empty: 0,
            finished_grants: FxHashMap::default(),
            frames_built: 0,
            datagram_clones: 0,
            acks_sent: 0,
            data_sent: 0,
            units_scratch: FxHashMap::default(),
            sent_lens_scratch: Vec::new(),
            stream_msgs_scratch: Vec::new(),
            retransmit_scratch: Vec::new(),
            recv_buf: vec![0u8; 65536],
            send_message: Vec::new(),
            send_frame: Vec::new(),
            send_datagram: Vec::new(),
            tx_outbox: Vec::new(),
            tx_pool: Vec::new(),
            tx_drain: Vec::new(),
            gather_items_scratch: Vec::new(),
            expired_scratch: Vec::new(),
            expiry_sweep_ms: 0,
            expiry_sweeps: 0,
            in_poll: false,
            rtt: RttEstimator::unseeded(),
            small_in_flight: 0,
            advertised_smalls: usize::MAX,
            storage_pressure_pct: 0,
            stage_ns: [0; 6],
            stage_timing: false,
            last_stall_scan_ms: 0,
            last_stall_scan_us: 0,
            clock_us: None,
            hello_sent_us: 0,
            peer_key_cache: None,
            #[cfg(feature = "fiber")]
            trace: None,
            link,
            auth_token: None,
            hello_auth_rejected: 0,
        }
    }

    /// A client: submits requests, matches replies by request id.
    /// The session id is NOT chosen here: it is assigned by the
    /// server at HELLO_ACK (protocol.md, section 5); until then
    /// submits refuse with `SubmitError::Handshake` and `poll`
    /// drives the HELLO exchange.
    pub fn client(bearer: B, budget: Budget, destination: B::Peer) -> Self {
        let mut session = Self::base(bearer, budget);
        session.handshake = HandshakeState::Unassigned;
        session.direction = Direction::Client;
        // The client's flow arms the Swift delay window: the
        // delay-based window with the default queue offset; it
        // adapts once the first RTT samples arrive (the ack path
        // feeds swift_measure), and the budget's bounds apply alone
        // until then.
        session.flow.swift_enable(Flow::SWIFT_OFFSET_US_DEFAULT);
        session.destination = Some(destination);
        session
    }

    /// A server: receives requests, dispatches them, sends replies.
    /// Serves every peer (and every HELLO-assigned sub-session)
    /// from this one object; the assigned ids come from
    /// `next_session_id` at HELLO.
    pub fn server(bearer: B, budget: Budget) -> Self {
        let mut session = Self::base(bearer, budget);
        session.handshake = HandshakeState::Established;
        session.direction = Direction::Server;
        session.next_session_id = handshake::fresh_server_session_seed(0, 1);
        session
    }

    /// Configure an optional shared secret verified once during the
    /// `Frame::Hello` handshake (zero per-op overhead on `FRAME_TYPE_DATA`).
    ///
    /// Empty tokens are normalized to `None`. Panics if the token exceeds
    /// `MAX_HELLO_AUTH_TOKEN_BYTES`.
    pub fn set_auth_token(&mut self, token: Option<Vec<u8>>) {
        let normalized = token.filter(|t| !t.is_empty());
        if let Some(ref t) = normalized {
            assert!(
                t.len() <= crate::rpc::MAX_HELLO_AUTH_TOKEN_BYTES,
                "auth token length {} exceeds MAX_HELLO_AUTH_TOKEN_BYTES ({})",
                t.len(),
                crate::rpc::MAX_HELLO_AUTH_TOKEN_BYTES
            );
        }
        self.auth_token = normalized;
    }

    /// Server side: configure single-port reuseport lane steering so
    /// every assigned `session_id` satisfies `(id & (lane_count - 1)) == lane_id`
    /// and is non-zero.
    pub fn set_lane_steering(&mut self, lane_id: usize, lane_count: usize) {
        let stride = lane_count.max(1) as u32;
        self.lane_stride = stride;
        self.next_session_id = handshake::fresh_server_session_seed(lane_id, stride);
    }

    /// Client side: set the target lane encoded in the initial `HELLO`
    /// header's `session_id` low byte so `SO_ATTACH_REUSEPORT_CBPF` steers
    /// the handshake straight to server lane `lane_id`.
    pub fn set_target_lane(&mut self, lane_id: usize) {
        self.id = lane_id as u32;
    }

    /// Current us stamp: the wired clock, else the poll stamp
    /// scaled (keeps us-typed fields coherent without a clock).
    fn stamp_us(&self, now_ms: u64) -> u64 {
        match self.clock_us {
            Some(clock) => clock(),
            None => now_ms.saturating_mul(1_000),
        }
    }

    pub fn set_limits(&mut self, limits: Limits) {
        if let Err(e) = limits.validate() {
            panic!("invalid Limits: {e:?}");
        }
        self.limits = limits;
        // The dedup window depth is derived from the advertised
        // outstanding cap ceiling, never configured separately.
        self.dedup.set_window(self.limits.max_outstanding_smalls);
        // (R3) The dedup per-peer budgets (entry cap and held-bytes
        // cap) come with the same struct: the retention bounds the
        // table evicts its oldest below-base entries at.
        self.dedup
            .set_budgets(self.limits.dedup_max_entries_per_peer, self.limits.dedup_bytes_per_peer);
        // The advertised limit begins at the unscheduled allowance
        // min(ceiling, 32). Server side, per-peer caps are then
        // recomputed from occupancy each poll
        // (adjust_advertised_limit). Clamp-only: a later set_limits
        // with a bigger ceiling never jumps the window up
        // instantly, and a smaller one pulls it straight down.
        let start = self.limits.max_outstanding_smalls.clamp(1, 32);
        if self.advertised_smalls > start {
            self.advertised_smalls = start;
        }
        for st in self.peers.values_mut() {
            if st.advertised > start {
                st.advertised = start;
            }
        }
    }

    /// Set the path MTU the session sizes its frames against (REVIEW.md
    /// R1, decision D1). Valid range 1280..=65536 (IPv6's minimum MTU
    /// to the loopback MTU); anything else is refused here -- a bad
    /// MTU is a programmer error, not a runtime event, and the session
    /// refuses rather than silently clamping to a wire the caller does
    /// not mean. Must be set before the handshake for the HELLO to
    /// carry the derived frame size.
    pub fn set_path_mtu(&mut self, mtu: u32) {
        assert!(
            (1280..=65536).contains(&mtu),
            "path MTU {mtu} outside the valid range 1280..=65536"
        );
        self.link = self.link.with_mtu(mtu);
    }

    /// The path MTU this session sizes its frames against.
    pub fn path_mtu(&self) -> u32 {
        self.link.path_mtu()
    }

    /// Set the lane-local storage pressure percentage (`0..=100`).
    ///
    /// Full credits are advertised at `<= 50%`; above `50%`,
    /// `advertised_smalls` and bulk `GRANT` credits ramp linearly down
    /// to a non-zero floor at `100%`. Lock-free plain `u8` field on
    /// the owning lane's session.
    #[inline]
    pub fn set_storage_pressure_pct(&mut self, pct: u8) {
        self.storage_pressure_pct = pct.min(100);
    }

    /// Current lane-local storage pressure percentage (`0..=100`).
    #[inline]
    pub fn storage_pressure_pct(&self) -> u8 {
        self.storage_pressure_pct
    }

    /// Scale a credit or limit value down linearly when
    /// `storage_pressure_pct > 50`, keeping at least `floor.max(1)`.
    #[inline]
    pub(in crate::client::session) fn apply_storage_pressure(
        &self,
        base: usize,
        floor: usize,
    ) -> usize {
        let min_val = floor.max(1);
        let pct = self.storage_pressure_pct;
        if pct <= 50 || base <= min_val {
            return base.max(min_val);
        }
        if pct >= 100 {
            return min_val;
        }
        let excess = (pct - 50) as usize;
        let reducible = base - min_val;
        base - (reducible * excess) / 50
    }

    /// The frame payload cap in bytes: the largest fragment body the
    /// sender cuts at (REVIEW.md R1). Before the handshake this is
    /// derived from the path MTU (28 bytes of IP+UDP headers, 64 bytes
    /// of datagram+DATA+reply headers at the worst shape; the constant
    /// `FRAME_BYTES_MAX` caps it). After HELLO_ACK it is the value the
    /// peers negotiated (the min of the two offers), which everything
    /// that reads this -- reply chunking, the repair bitmap indexes,
    /// the single-datagram thresholds -- then sees.
    pub fn frame_bytes(&self) -> usize {
        self.link.frame_bytes()
    }

    /// A streamed message's (one unit's) byte bound: the constant
    /// `UNIT_BYTES` at every MTU (REVIEW.md R1 step 4, decision D6);
    /// the unit no longer depends on the frame size.
    pub fn unit_bytes(&self) -> usize {
        self.link.unit_bytes()
    }

    /// The frame size the handshake negotiated, `None` until the
    /// HELLO_ACK lands it (REVIEW.md R1 step 2). Test-visible so a
    /// negotiation pair can assert the same value on both ends.
    pub fn negotiated_frame_bytes(&self) -> Option<usize> {
        self.link.negotiated_frame_bytes()
    }

    /// The negotiated frame size for one peer (server side): the
    /// value its HELLO negotiated, else this session's own (the
    /// path-MTU value; the peers map only holds entries for peers
    /// that sent datagrams, and only HELLO writes `frame_bytes` into
    /// them). Clients hold one peer and the negotiated value lives in
    /// `frame_bytes()` directly. Public for the same reason as
    /// `negotiated_frame_bytes`: the negotiation pairs assert the
    /// server's per-peer cut too.
    pub fn peer_frame_bytes(&self, peer: &B::Peer) -> usize {
        self.link_for(peer).frame_bytes()
    }

    /// The link arithmetic one peer's traffic is cut by (server
    /// side): the frame size its HELLO negotiated when it sent one
    /// (`PeerState.frame_bytes`; the peers map only holds entries
    /// for peers that sent datagrams), else this session's own
    /// view. Clients hold one peer and the negotiated value lives
    /// in `self.link` directly. The one peer-aware entry: every
    /// formula site binds this once and reads the object.
    fn link_for(&self, peer: &B::Peer) -> LinkParams {
        self.link
            .for_peer(self.peers.get(peer).map_or(0, |st| st.frame_bytes))
    }

    /// The unscheduled allowance: the fairness floor of the
    /// dynamic-threshold cap (design.md, N24) and the first-flight
    /// window before any LIMIT lands.
    fn allowance(&self) -> usize {
        self.limits.max_outstanding_smalls.clamp(1, 32)
    }

    /// The server-side frame pool, created on first use (design.md, N16) with the
    /// limits in force at that moment: `set_limits` after traffic has
    /// started does not resize a pool that already exists. Client
    /// sessions never create one.
    fn pool(&mut self) -> &mut FramePool {
        if self.pool.is_none() {
            self.pool = Some(FramePool::new(self.limits.pool_bytes));
        }
        self.pool.as_mut().unwrap()
    }

    /// Take a packet number for a DATA datagram of `bytes` bytes: the
    /// window is checked in frames and in bytes. A datagram that alone
    /// exceeds the byte window can never be sent, whatever returns:
    /// `OverBudget` (misconfiguration, fail loudly). A full window is
    /// `NoCredit` (transient: frames in flight come back).
    fn flow_send(&mut self, bytes: usize) -> Result<u64, SubmitError> {
        if bytes > self.flow.budget().max_bytes {
            return Err(SubmitError::OverBudget);
        }
        self.flow.send(bytes).ok_or(SubmitError::NoCredit)
    }

    /// The peer discriminator (`peer_key`) with a single-entry
    /// cache: consecutive datagrams from the same source (the lane
    /// common case) skip the hash.
    fn peer_key_cached(&mut self, source: &B::Peer) -> u64 {
        if let Some((cached_peer, key)) = &self.peer_key_cache {
            if cached_peer == source {
                return *key;
            }
        }
        let key = peer_key(source);
        self.peer_key_cache = Some((source.clone(), key));
        key
    }

    /// Register a server-side handler.
    pub fn add_handler(&mut self, handler: Box<dyn RpcHandler + Send>) {
        let tag = handler.tag();
        self.handlers[tag as usize] = Some(handler);
    }

    /// Poll the bearer and the in-flight table. Returns the events
    /// produced: completions, timeouts and (server) handled requests.
    pub fn poll(&mut self, now_ms: u64) -> Vec<Event> {
        let mut events = Vec::new();
        self.poll_into(now_ms, &mut events);
        events
    }

    /// Poll one round, appending produced events to the caller's
    /// reused buffer (capacity kept across rounds). Hot drivers
    /// (bench workers, reactor lanes, the typed client) poll at
    /// tens of thousands of rounds per second; a fresh Vec per
    /// round was allocation churn on exactly that path. `poll` is
    /// this with a fresh buffer.
    /// Arm the bearer's receive on the owning thread, once, at the
    /// lane hand-off (`Bearer::arm_receive_on_owner`): the arm's
    /// io_uring submit must come from the thread that will serve
    /// the completions, and it must precede the first round this
    /// session polls -- an idle round can otherwise block on the
    /// ring while the socket has no receive armed.
    pub fn arm_receive_on_owner(&mut self) -> std::io::Result<()> {
        self.bearer.arm_receive_on_owner()
    }

    /// Flush queued TX outbox datagrams to the bearer without polling RX.
    ///
    /// Used during graceful shutdown so already-queued replies reach the wire
    /// without draining or processing new incoming requests.
    pub fn flush_tx(&mut self) -> usize {
        self.bearer.deferred_submit(true);
        let pumped = self.flush_outbox();
        self.tx_flushed = pumped as u64;
        self.bearer.deferred_submit(false);
        let _ = self.bearer.submit_tx();
        pumped
    }

    pub fn poll_into(&mut self, now_ms: u64, events: &mut Vec<Event>) {
        let before = events.len();
        self.in_poll = true;
        // One deferred window for the whole round: every flush's
        // SQEs (owned batches and gathers alike) leave under the
        // flush's closing submit_tx instead of one submit per
        // send_batch call inside the flush loop.
        self.bearer.deferred_submit(true);
        self.rounds += 1;
        // Flush at BOTH boundaries: datagrams queued between polls
        // (outside-poll submits) leave at the start of this round
        // instead of waiting for its end (one phase less of
        // submit-to-wire latency at shallow depth), and the round's
        // own sends leave at the end as before. Empty flushes are
        // free, so the common case pays one emptiness check.
        // The round's pump count (REVIEW.md R8): datagrams the
        // bearer accepted from both boundary flushes. The lane's
        // busy accounting reads it -- a round that only pumped
        // replies (no event, no disk ticket) did send work.
        let mut pumped = self.flush_outbox();
        self.poll_inner(now_ms, events);
        pumped += self.flush_outbox();
        self.tx_flushed = pumped as u64;
        self.bearer.deferred_submit(false);
        let _ = self.bearer.submit_tx();
        self.in_poll = false;
        self.events_emitted += (events.len() - before) as u64;
    }

    /// The body of one poll round. Every send path inside it queues
    /// into `tx_outbox`; the wrapper flushes it as one batch on the
    /// single way out (no early returns: the loop drains the bearer,
    /// then the server pump and the client timers run, and `events`
    /// is returned at the end).
    fn poll_inner(&mut self, now_ms: u64, events: &mut Vec<Event>) {
        // Client handshake pump (protocol.md, section 5): queue a
        // due HELLO before draining, so a first poll both asks
        // and listens within the round.
        self.drive_hello(now_ms);
        let mut buf = std::mem::take(&mut self.recv_buf);
        let server = self.direction == Direction::Server;
        // The grant adjust runs when the round's first arrival
        // names a peer to advertise to; with no arrivals there is
        // nobody to tell (the next arrival triggers it).
        let mut adjust_pending = server;
        loop {
            // Zero-copy bearers hand over ring-owned buffers read in
            // place (released at the end of the iteration via
            // `recycle_owned`); copying bearers fill the reused
            // recv_buf. `payload` borrows only this iteration's
            // datagram either way.
            let mut owned: Option<OwnedRecv> = None;
            let (n, source) = if self.bearer.zero_copy_recv() {
                match self.bearer.poll_recv_owned() {
                    Ok(Some((o, source))) => {
                        let n = o.as_slice().len();
                        owned = Some(o);
                        (n, source)
                    }
                    Ok(None) => break,
                    Err(_) => {
                        self.errors += 1;
                        break;
                    }
                }
            } else {
                match self.bearer.poll_recv(&mut buf) {
                    Ok(Some((n, source))) => (n, source),
                    Ok(None) => break,
                    Err(_) => {
                        self.errors += 1;
                        break;
                    }
                }
            };
            self.received += 1;
            if adjust_pending {
                adjust_pending = false;
                self.adjust_advertised_limit(&source, now_ms);
            }
            // Server-side admission at the door (design.md,
            // N17): a blackholed peer's datagrams are dropped,
            // and every datagram is counted in the peer's
            // one-second window so garbage gets the peer
            // blackholed. Clients have one peer (their server)
            // and no reputation to track.
            if server && !self.admit_datagram(&source, now_ms) {
                if let Some(o) = owned.take() {
                    self.bearer.recycle_owned(o);
                }
                continue;
            }
            let malformed_before = self.malformed;
            self.handled += 1;
            // Zero-copy path: the datagram slice is derived from
            // the owned handle inside handle_datagram (and the
            // handle moves through it for assembly segments);
            // copying path: the reused recv buffer.
            let plain: &[u8] = if owned.is_some() { &[] } else { &buf[..n] };
            owned = self.handle_datagram(plain, source.clone(), now_ms, events, owned);
            if server {
                self.note_datagram(&source, now_ms, self.malformed > malformed_before);
            }
            // Return the ring slot for republication on the
            // bearer's next reap (zero-copy path only; `owned` is
            // None on the copying path).
            if let Some(o) = owned.take() {
                self.bearer.recycle_owned(o);
            }
        }
        self.recv_buf = buf;
        let t0 = self.stage_timing.then(std::time::Instant::now);
        let t1 = t0;
        let mut t2 = t0;

        if self.direction == Direction::Server {
            // Nothing for either class's timers to do (no outboxes,
            // no assemblies, no open streams, nothing in flight): skip
            // the expiry walk, the watermark update and the fair-pump
            // scaffolding entirely. A client with an open stream or
            // an in-flight request still runs its timers below. A
            // PARKED successor (waiting behind a window gap) or a
            // repair under way are state too: their expiry and
            // conversion live in the section below, so neither may
            // take this early return (REVIEW.md R16: a parked
            // successor behind an abandoned repair never drained).
            if self.outbox.is_empty()
                && self.assembling.is_empty()
                && self.receiving.is_empty()
                && self.in_flight.is_empty()
                && self.parked.is_empty()
                && !self.dedup.has_repairing()
                // (R3) Retained dedup entries are state the sweep
                // tends: the deadline prune empties them so a server
                // idling past its clients' deadlines returns to the
                // cheap early return below.
                && self.dedup.is_empty()
            {
                if let Some(t1) = t1 {
                    self.stage_ns[1] += t1.elapsed().as_nanos() as u64;
                }
                let _ = t2;
                return;
            }
            // Drain outboxes whose transfer is over or dead: a
            // request deadline that has PASSED retires the outbox at
            // deadline + the small grace (REVIEW.md R16: a streamed
            // reply is never replayed, so a timed-out client's
            // outbox serves nothing -- it only holds window frames
            // and the peer's stream slot, and holding those 60 s
            // turned a 10 s stall into a 60 s refusal outage); a
            // deadline still ahead is untouched; deadline 0 (the
            // idle rule) stays on the long clock. The pooled frames
            // they hold are released back to the pool, so a dead or
            // silent client cannot
            // drain the byte window for good; the
            // idle rule covers no-deadline streams, which the deadline
            // filter alone would keep forever. Then send whatever the
            // window now holds (a new RPC's backlog, or pacing after a
            // window that was full). Keys are
            // (peer, request id); the work order sorts by id then peer
            // so the round is deterministic.
            // The expiry walks below (outboxes, assemblies, parked,
            // deferred-pending) run at most once per clock tick:
            // lane rounds outpace deadline movement by orders of
            // magnitude (graces are seconds), so a round that cannot
            // expire anything must not walk every tracked entry.
            // The watermark check and the fair pump below still run
            // every round.
            if self.expiry_sweep_ms != now_ms {
                self.expiry_sweep_ms = now_ms;
                self.expiry_sweeps = self.expiry_sweeps.wrapping_add(1);
            let idle_ms = OUTBOX_IDLE_MS;
            // Reusable scratch: the common round expires nothing and
            // must allocate nothing for the scan.
            let mut expired = std::mem::take(&mut self.expired_scratch);
            expired.clear();
            expired.extend(
                self.outbox
                    .iter()
                    .filter(|(_, o)| match o.deadline_ms {
                        // The idle rule is for outboxes that hold window
                        // credits. One that has not sent yet holds none (its
                        // memory is bounded by peer_max_streams), so it is
                        // never expired by idleness: a stream queued behind a
                        // full window must still go out when the window frees.
                        0 => {
                            o.next_to_send > 0
                                && now_ms > o.last_activity().saturating_add(idle_ms)
                        }
                        // A deadline that has passed retires at the small
                        // grace (the skew bound, config.rs); while it is
                        // ahead the outbox is a live reply, not garbage.
                        d => now_ms > d.saturating_add(OUTBOX_DEADLINE_GRACE_MS),
                    })
                    .map(|(key, _)| key.clone()),
            );
            for key in &expired {
                if let Some(mut outbox) = self.outbox.remove(key) {
                    // The frames the outbox still held leave the
                    // peer's held-byte counter with them (design.md, N16); there
                    // is no flow credit.
                    // The pooled frames the outbox holds go back to the
                    // pool (design.md, N16): a dead client's stream must not pin
                    // slots any more than it pins credits.
                    self.release_outbox_frames(&mut outbox);
                }
            }
            self.expired_scratch = expired;
            // Fragmented-request assemblies expire with their
            // request deadline (+ grace), like outboxes: a client
            // that never completes its fragments loses only its own
            // assemblies.
            if !self.assembling.is_empty() {
                let mut expired_asm = std::mem::take(&mut self.expired_scratch);
                expired_asm.clear();
                for (key, a) in &mut self.assembling {
                    let alive = match &a.header {
                        // Deadline + short grace, or 1s without a
                        // fragment: the assembly's seq is admitted
                        // as failed on expiry (below), so the window
                        // base passes the gap instead of wedging
                        // every parked successor behind it forever.
                        Some(h) => {
                            (h.deadline_ms == 0
                                || now_ms
                                    <= h.deadline_ms
                                        .saturating_add(ASSEMBLY_EXPIRY_GRACE_MS))
                                && now_ms
                                    <= a.last_seen_ms
                                        .saturating_add(ASSEMBLY_EXPIRY_GRACE_MS)
                        }
                        // Headerless placeholder (first fragment
                        // lost or reordered behind continuations):
                        // same short grace -- reordering resolves
                        // in milliseconds, and a lost first fragment
                        // must admit-skip on the same clock. C10
                        // (REVIEW.md R2): a probe or re-send is
                        // liveness -- every arriving fragment stamps
                        // `last_seen_ms`, so a placeholder still
                        // receiving repair fragments outlives its
                        // first-seen clock: expiry means the client
                        // stopped trying, not that one repair round
                        // exceeded the grace.
                        None => {
                            now_ms <= a.last_seen_ms.saturating_add(ASSEMBLY_EXPIRY_GRACE_MS)
                        }
                    };
                    if !alive {
                        expired_asm.push(key.clone());
                    }
                }
                for key in expired_asm.drain(..) {
                    self.expire_assembly(&key, now_ms, events);
                }
                self.expired_scratch = expired_asm;
            }
            // (R16, REVIEW.md R16) Repairing seqs whose give-up
            // instant passed: the client has stopped probing (its own
            // deadline fired, or the no-deadline age bound passed), so
            // the fatal is recorded and the window drains past them --
            // parked successors execute, nothing stays parked forever.
            for (peer, session, seq) in self.dedup.take_expired_repairing(now_ms) {
                let rid = ((session as u64) << 32) | seq as u64;
                // (R3) Deadline 0: the give-up bound has consumed the
                // request's own deadline; the fatal stays until the
                // budgets or a sweep drop it.
                self.dedup.record_or_replay(
                    peer,
                    rid,
                    Reply::err(
                        CODE_ID_EXPIRED,
                        "request expired before assembly completed",
                    ),
                    0,
                );
                self.window_advance(peer, session, now_ms, events);
            }
            // (REVIEW.md R3) The dedup deadline prune: retained
            // below-base entries whose bound (request deadline + the
            // skew grace) has passed leave here, oldest first. An
            // idling server empties its table this way and returns
            // under the early return above; a busy one also prunes
            // lazily at insert (the record fns call
            // `enforce_budgets`, and the gate re-derives expiry from
            // the request's own deadline, so a late sweep cannot
            // resurrect an answer).
            self.dedup.prune_expired(now_ms);
            if !self.early_grants.is_empty() {
                self.early_grants
                    .retain(|_, (_, _, ts)| now_ms.saturating_sub(*ts) <= OUTBOX_IDLE_MS);
            }
            // Parked-request expiry: a successor parked behind a
            // gap whose request was lost ENTIRELY (no assembly
            // exists to expire) wedges the window forever --
            // streamed fragments are never retransmitted. When a
            // parked entry passes its deadline (+grace) or ages
            // past the outbox grace, admit-skip the whole gap
            // range base..=seq (true gaps get the expiry error
            // recorded; parked successors in the range just admit
            // and drain normally through window_advance).
            if !self.parked.is_empty() {
                let mut expired_parked: Vec<(u64, u32, u32)> = Vec::new();
                for (key, p) in &self.parked {
                    let by_deadline = p.header.deadline_ms != 0
                        && now_ms
                            > p.header
                                .deadline_ms
                                .saturating_add(ASSEMBLY_EXPIRY_GRACE_MS);
                    let by_age =
                        now_ms > p.parked_ms.saturating_add(OUTBOX_GRACE_MS);
                    if by_deadline || by_age {
                        expired_parked.push(*key);
                    }
                }
                for (peer, session, seq) in expired_parked {
                    self.parked_remove(&(peer, session, seq));
                    let base = self.dedup.window_base(peer, session);
                    let mut s = base;
                    // (R16, REVIEW.md R16) The walk STOPS at a
                    // repairing seq: the base must not pass (or
                    // fatal-record) a request the client is still
                    // repairing -- its probes and re-sends must keep
                    // executing live. The expired successor re-parks
                    // on its next arrival (a fresh ParkedRequest, a
                    // fresh age bound) and drains when the repair
                    // lands or converts at its give-up bound.
                    while s <= seq && !self.dedup.repairing_at(peer, session, s) {
                        let rid = ((session as u64) << 32) | s as u64;
                        self.dedup.admit(peer, rid);
                        if !self.parked.contains_key(&(peer, session, s)) {
                            // (R3) A true gap: no deadline on record
                            // (the parked entry carried its own; the
                            // gap never arrived). Budget-bound.
                            self.dedup.record_or_replay(
                                peer,
                                rid,
                                Reply::err(
                                    CODE_ID_EXPIRED,
                                    "request expired before assembly completed",
                                ),
                                0,
                            );
                        }
                        s += 1;
                    }
                    self.window_advance(peer, session, now_ms, events);
                }
            }
            // Deferred-pending expiry: entries past their deadline
            // (or, deadline-less, past the outbox grace age) are
            // failed with CODE_ID_EXPIRED and recorded, so a handler
            // that never completes cannot pin its (peer, request)
            // slot -- and the peer's pending cap -- forever.
            if !self.pending.is_empty() {
                let mut expired_pending: Vec<(u64, u64)> = Vec::new();
                for (key, e) in &self.pending {
                    let dead = if e.deadline_ms != 0 {
                        now_ms > e.deadline_ms
                    } else {
                        now_ms > e.submitted_ms.saturating_add(OUTBOX_GRACE_MS)
                    };
                    if dead {
                        expired_pending.push(*key);
                    }
                }
                for key in expired_pending {
                    if let Some(entry) = self.pending_take(&key) {
                        // (R3) The entry's own deadline is the fatal's
                        // retention bound.
                        let reply = self.dedup.record_or_replay(
                            key.0,
                            key.1,
                            Reply::err(
                                CODE_ID_EXPIRED,
                                "request expired pending completion",
                            ),
                            entry.deadline_ms,
                        );
                        let (_, _, body) = reply_fields(&reply);
                        self.send_reply(
                            &entry.source,
                            key.1,
                            STATUS_ERROR,
                            CODE_ID_EXPIRED,
                            body.as_ref(),
                        );
                    }
                }
            }
            } // one expiry sweep per tick at most
            // Pool watermarks (design.md, N16): once per poll, after the expiry
            // drain and before the pump. The watermark protocol (protocol.md, section 8.8) applies here: at the shed level every
            // outbox is ended with an OVERLOADED final unit and its
            // frames are freed; the pump below then runs on whatever
            // survives.
            self.update_watermark();
            if self.watermark_level >= 3 {
                let keys: Vec<(B::Peer, u64)> = self.outbox.keys_cloned();
                for key in keys {
                    if let Some(mut outbox) = self.outbox.remove(&key) {
                        // The error travels as one NEW single-fragment
                        // unit ending the stream, so the client must
                        // grant-admit it: `handle_reply_path` drops
                        // any unit above the client's grant frontier
                        // as malformed, and the client would hang to
                        // deadline. The server's frontier never
                        // exceeds the client's (both grow only from
                        // GRANT frames the client sent), so
                        // min(max_sent + 1, granted) is always
                        // admitted. When the clamp puts the unit at or
                        // below the client's delivered head, the LAST
                        // fragment is the truncation signal and the
                        // client ends the stream there (see the
                        // below-head LAST handling in
                        // `handle_reply_path`). Either way the client
                        // LEARNS the stream errored; a unit past
                        // unsent pieces would stall behind a gap no
                        // repair can fill (the outbox is gone).
                        let max_sent = outbox.index[..outbox.next_to_send]
                            .iter()
                            .map(|(u, _, _)| *u)
                            .max()
                            .unwrap_or(0);
                        let unit = max_sent.saturating_add(1).min(outbox.granted_units().max(1));
                        self.send_unit_overloaded(&outbox.source, key.1, unit);
                        self.release_outbox_frames(&mut outbox);
                        self.shed_streams += 1;
                    }
                }
            }
            // Fair pump (design.md, N18): every outbox gets one
            // turn per pass -- at most one message -- and the passes
            // repeat until a full pass sends nothing. Streams therefore
            // interleave instead of the first key draining the window,
            // and the starting outbox rotates each poll so no stream
            // is always first. The idle clock is NOT stamped here: the
            // idle rule measures time since the last actual send or
            // retransmit (a poll walk is not activity -- stamping it
            // would let a dead client's outbox live forever under
            // steady polling).
            // Slab walk: build the live slot list once per poll and
            // rotate by the cursor. In-place `take_slot` /
            // `restore_slot` keeps every `OutboxKey` stable across
            // passes with zero `HashMap::insert` churn, and
            // `needs_pump` skips release-waiting outboxes in O(1).
            let mut visit = std::mem::take(&mut self.pump_scratch);
            self.outbox.visit_list(&mut visit);
            if !visit.is_empty() {
                let start = self.pump_cursor % visit.len();
                visit.rotate_left(start);
                self.pump_cursor = self.pump_cursor.wrapping_add(1);
            }
            loop {
                let mut progressed = false;
                for &slot in &visit {
                    if !self.outbox.needs_pump(slot, now_ms) {
                        continue;
                    }
                    let Some((key, mut outbox)) = self.outbox.take_slot(slot) else {
                        continue;
                    };
                    if self.pump_outbox(&key, &mut outbox, now_ms) {
                        progressed = true;
                    }
                    if outbox.push_done && outbox_done(&outbox) {
                        // Done here (frames released via bitmaps
                        // or frontier since the last retire):
                        // remove now instead of lingering in the
                        // slab until expiry, holding a pump slot
                        // every poll. (Push streams excluded:
                        // mid-stream they can momentarily satisfy
                        // outbox_done between producer pushes.)
                        self.release_outbox_frames(&mut outbox);
                        self.outbox.remove_taken(slot, &key);
                    } else {
                        self.outbox.restore_slot(slot, key, outbox);
                    }
                }
                if !progressed {
                    break;
                }
            }
            self.pump_scratch = visit;
        }
        t2 = self.stage_timing.then(std::time::Instant::now);
        if let (Some(t2v), Some(t1v)) = (t2, t1) {
            self.stage_ns[1] += (t2v - t1v).as_nanos() as u64;
        }

        if self.direction == Direction::Client {
            if self.flow.needs_retransmit() {
                self.retransmit_requests(now_ms);
            }
            // Time-based resend for small RPCs: the packet threshold
            // declares loss only once the ACK frontier has moved past
            // the hole, so a burst of drops that stalls the frontier
            // (a full receive buffer at the server, for example) is
            // invisible to it. A small request silent past its PTO
            // is re-sent anyway: duplicates are safe (the server's
            // dedup table replays the stored reply, and a late
            // duplicate reply is dropped at the client).
            self.resend_stalled_small(now_ms);
        }
        // Unit repair timer (protocol.md, section 8.5): every open stream
        // reports its incomplete head unit (and any known-incomplete
        // later units) once the interval has passed. The map is taken
        // out for the duration (a pointer swap, no allocation: the
        // steady-state poll must stay allocation-free) so the send can
        // borrow the session.
        if self.direction == Direction::Client && !self.receiving.is_empty() {
            let mut receiving = std::mem::take(&mut self.receiving);
            for (request_id, recv) in receiving.iter_mut() {
                self.check_incomplete_units(*request_id, recv, now_ms);
            }
            self.receiving = receiving;
        }
        for entry in self.in_flight.expired(now_ms) {
            // The request is over; release its credit so the window
            // opens. A streaming RPC's receive state is freed with it:
            // late chunks are dropped like any late reply. The
            // per-unit fragment map (protocol.md, section 8.5) goes back to the session's
            // scratch (only one stream can own it: it is taken on
            // submit and returned here or on completion).
            self.flow.retire_send(entry.packet_number);
            if entry.op.is_small() {
                // The slot frees on expiry as on completion: a parked
                // submit must not wait on a request that will never
                // complete (design.md, N24).
                self.small_in_flight = self.small_in_flight.saturating_sub(1);
            }
            if let Some(mut recv) = self.receiving.remove(&entry.request_id) {
                let mut units = std::mem::take(&mut recv.units);
                units.clear();
                self.units_scratch = units;
            }
            events.push(Event::TimedOut { request_id: entry.request_id });
        }
        if let Some(t2) = t2 {
            self.stage_ns[2] += t2.elapsed().as_nanos() as u64;
        }
    }

}


#[cfg(test)]
mod tests;
