//! A deterministic in-memory bearer for protocol tests (C3): endpoints
//! are numbered `u32`s sharing one `SimNet` of per-endpoint FIFO queues.
//! Nothing moves unless the test moves it: `send` only enqueues, and
//! the test reaches into the queue to deliver, hold, drop, duplicate,
//! or reorder datagrams before polling a session. Combined with the
//! sessions' explicit `now_ms` clocks, a test is a scripted execution
//! -- no threads, no sockets, no timing dependence -- which is what
//! the window semantics (park / too-old / too-far) need to be pinned
//! without flakiness (models/shinkansen/smalls.qnt, C4).

#![allow(dead_code)]

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use shinkansen::bearer::{Bearer, Capabilities};

/// The shared wire handle: one `SimNet` behind a lock (sessions
/// require their bearer to be `Send`).
pub type SharedNet = Arc<Mutex<SimNet>>;

/// The shared wire: one inbox queue per endpoint id.
#[derive(Default)]
pub struct SimNet {
    inbox: HashMap<u32, VecDeque<(u32, Vec<u8>)>>,
}

impl SimNet {
    /// A fresh network behind the shared handle every endpoint and
    /// the test itself hold.
    pub fn shared() -> SharedNet {
        Arc::new(Mutex::new(SimNet::default()))
    }

    /// Datagrams waiting at `to`.
    pub fn queued(net: &SharedNet, to: u32) -> usize {
        net.lock()
            .unwrap()
            .inbox
            .get(&to)
            .map_or(0, VecDeque::len)
    }

    /// Take every datagram waiting at `to` (oldest first). The test
    /// holds them and re-injects in whatever order the scenario
    /// needs -- this is the reorder/drop primitive.
    pub fn drain(net: &SharedNet, to: u32) -> Vec<(u32, Vec<u8>)> {
        net.lock()
            .unwrap()
            .inbox
            .entry(to)
            .or_default()
            .drain(..)
            .collect()
    }

    /// Put a datagram at the tail of `to`'s queue.
    pub fn push_back(net: &SharedNet, to: u32, from: u32, bytes: Vec<u8>) {
        net.lock()
            .unwrap()
            .inbox
            .entry(to)
            .or_default()
            .push_back((from, bytes));
    }

    /// Drop everything waiting at `to`; returns how many were dropped.
    pub fn drop_all(net: &SharedNet, to: u32) -> usize {
        let n = Self::queued(net, to);
        net.lock().unwrap().inbox.remove(&to);
        n
    }
}

/// One endpoint of a `SimNet`, usable as a session's bearer. The
/// endpoint id is both its own address and the `Peer` sessions key
/// replies by.
pub struct SimBearer {
    id: u32,
    net: SharedNet,
    sent: usize,
    received: usize,
}

impl SimBearer {
    pub fn new(net: &SharedNet, id: u32) -> Self {
        Self {
            id,
            net: Arc::clone(net),
            sent: 0,
            received: 0,
        }
    }

    /// This endpoint's id (its address in sim-land).
    pub fn peer_id(&self) -> u32 {
        self.id
    }
}

impl Bearer for SimBearer {
    type Peer = u32;

    fn send(&mut self, bytes: &[u8], peer: &u32) -> std::io::Result<usize> {
        self.net
            .lock()
            .unwrap()
            .inbox
            .entry(*peer)
            .or_default()
            .push_back((self.id, bytes.to_vec()));
        self.sent += 1;
        Ok(bytes.len())
    }

    fn poll_recv(&mut self, buf: &mut [u8]) -> std::io::Result<Option<(usize, u32)>> {
        let mut net = self.net.lock().unwrap();
        let item = net.inbox.entry(self.id).or_default().pop_front();
        drop(net);
        Ok(item.map(|(from, bytes)| {
            let n = bytes.len().min(buf.len());
            buf[..n].copy_from_slice(&bytes[..n]);
            self.received += 1;
            (n, from)
        }))
    }

    fn capabilities(&self) -> shinkansen::bearer::Capabilities {
        shinkansen::bearer::Capabilities::default()
    }

    fn sent_packets(&self) -> usize {
        self.sent
    }

    fn received_packets(&self) -> usize {
        self.received
    }
}

// =====================================================================
// The seeded time-driven simulator (tests/sim_net.rs).
//
// Where `SimNet` above is a SCRIPTED wire (the test moves every
// datagram by hand), the simulator below runs itself: two real
// `Session`s poll against a virtual clock and datagrams move on
// their own, driven by a seeded channel model per direction (rate
// loss, whole-run loss of segmented sends, blackouts, a fixed
// delivery delay), a bounded receive buffer per endpoint (the
// io_uring provided-buffer ring: capacity in FRAGMENT SLOTS and in
// bytes; overflow is a drop, exactly the kernel's RcvbufErrors) and
// per-side poll gaps (virtual-time intervals when that side is not
// polled -- the loaded-lane shape). Same seed, same result.
//
// The receive model holds each fragment's ring slot until the unit
// it belongs to completes (the client reassembly keeps the buffer
// until the last fragment is consumed and the message delivered),
// which is what makes a deep queue outrun a ring sized for one unit
// -- the field's ENTRY stage (REVIEW.md R16).
// =====================================================================

/// Endpoint ids of the two-role shape: one client, one server.
pub const CLIENT_EP: u32 = 1;
pub const SERVER_EP: u32 = 2;

/// splitmix64: a tiny seeded PRNG, inlined (no external crates).
/// Every channel decision (a loss draw, a blackout boundary) comes
/// from this one generator, in a fixed order, so a seed names an
/// exact execution.
pub struct SplitMix64 {
    state: u64,
}

impl SplitMix64 {
    pub fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    pub fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Uniform in `0..n` (n small: the modulo bias is irrelevant).
    pub fn below(&mut self, n: u64) -> u64 {
        if n == 0 {
            0
        } else {
            self.next_u64() % n
        }
    }

    /// True with probability `ppm` / 1_000_000.
    pub fn chance_ppm(&mut self, ppm: u64) -> bool {
        self.below(1_000_000) < ppm
    }
}

/// One direction's channel model, all seeded through the net's one
/// generator. Defaults: a clean wire with a 1 ms delivery delay.
#[derive(Clone, Debug)]
pub struct ChannelSpec {
    /// Rate loss on single datagrams (parts per million).
    pub rate_loss_ppm: u64,
    /// Whole-run loss: one draw per segmented send; when it hits,
    /// EVERY datagram of the run is lost (a reply leaves as a 7+1
    /// fragment run at MTU 9000 -- the run is the unit of fate).
    pub run_loss_ppm: u64,
    /// One-shot blackout `[start_ms, start_ms + len_ms)`: datagrams
    /// SENT in the window are dropped (the wire is down).
    pub blackout_oneshot: Option<(u64, u64)>,
    /// Periodic blackouts: every `period_ms`, down for `len_ms`.
    pub blackout_periodic: Option<(u64, u64)>,
    /// Fixed one-way delivery delay (ms).
    pub delay_ms: u64,
}

impl Default for ChannelSpec {
    fn default() -> Self {
        Self {
            rate_loss_ppm: 0,
            run_loss_ppm: 0,
            blackout_oneshot: None,
            blackout_periodic: None,
            delay_ms: 1,
        }
    }
}

impl ChannelSpec {
    /// Whether a datagram SENT at `t_ms` hits a blackout window.
    fn in_blackout(&self, t_ms: u64) -> bool {
        if let Some((start, len)) = self.blackout_oneshot {
            if t_ms >= start && t_ms < start.saturating_add(len) {
                return true;
            }
        }
        if let Some((period, len)) = self.blackout_periodic {
            if period > 0 && t_ms % period < len {
                return true;
            }
        }
        false
    }
}

/// Per-side scheduling model: virtual-time intervals when that side
/// is NOT polled (the loaded lane's poll gaps). One-shot and/or
/// periodic.
#[derive(Clone, Debug, Default)]
pub struct GapSpec {
    /// `(start_ms, len_ms)`: not polled in `[start, start+len)`.
    pub one_shot: Option<(u64, u64)>,
    /// `(period_ms, len_ms)`: not polled for `len_ms` every `period_ms`.
    pub periodic: Option<(u64, u64)>,
}

impl GapSpec {
    pub fn in_gap(&self, t_ms: u64) -> bool {
        if let Some((start, len)) = self.one_shot {
            if t_ms >= start && t_ms < start.saturating_add(len) {
                return true;
            }
        }
        if let Some((period, len)) = self.periodic {
            if period > 0 && t_ms % period < len {
                return true;
            }
        }
        false
    }
}

/// A receive buffer: the io_uring provided-buffer ring's shape.
/// Capacity in FRAGMENT SLOTS (the field client: 256 at MTU 9000)
/// and in bytes; an arriving datagram past either is DROPPED and
/// counted -- the kernel's silent RcvbufErrors.
#[derive(Clone, Copy, Debug)]
pub struct RxConfig {
    pub cap_slots: usize,
    pub cap_bytes: usize,
}

impl Default for RxConfig {
    /// The field client's sizing: `rx_sizing_for_path` at MTU 9000
    /// (frame 8908) = 256 slots for ONE unit -- the deep queue holds
    /// 64 replies x 8 fragments = 512 fragments in flight (REVIEW.md
    /// R16, the ENTRY stage).
    fn default() -> Self {
        Self {
            cap_slots: 256,
            cap_bytes: 4 << 20,
        }
    }
}

/// Drop counters for one direction, by kind.
#[derive(Clone, Copy, Debug, Default)]
pub struct DropCounters {
    /// Datagrams that left this direction on the wire.
    pub sent: u64,
    /// Rate-loss draws that hit.
    pub rate: u64,
    /// Whole-run draws that hit, in datagrams.
    pub run: u64,
    /// Blackout-window drops.
    pub blackout: u64,
}

impl DropCounters {
    pub fn total(&self) -> u64 {
        self.rate + self.run + self.blackout
    }
}

/// One datagram in flight on the wire.
struct Dgram {
    from: u32,
    bytes: Vec<u8>,
    deliver_at: u64,
    /// Segmented-run marker (0 = single datagram): every datagram of
    /// one send_gathers run shares the id, so a run's fate is visible
    /// in the report.
    run: u64,
}

/// One endpoint's bounded receive queue. `held_*` are slots the
/// endpoint popped but whose unit has not completed (the client
/// reassembly holds the fragment's ring buffer until the unit's
/// last fragment is consumed and the message delivered); the ring
/// capacity binds on queued + held -- a provided buffer is consumed
/// by the kernel at arrival and recycled only when the session is
/// done with it.
struct RxQueue {
    cfg: RxConfig,
    queue: VecDeque<Dgram>,
    /// id -> (slots, bytes) for units still open.
    held_open: std::collections::HashMap<u64, (usize, usize)>,
    /// id -> (slots, bytes) for units already closed: datagrams that
    /// popped AFTER the unit completed (duplicates and re-sends the
    /// session consumes and discards within its poll round). Freed
    /// at the next tick boundary.
    held_closed: std::collections::HashMap<u64, (usize, usize)>,
    held_slots: usize,
    held_bytes: usize,
    dropped_overflow_slots: u64,
    dropped_overflow_bytes: u64,
}

impl RxQueue {
    fn new(cfg: RxConfig) -> Self {
        Self {
            cfg,
            queue: VecDeque::new(),
            held_open: std::collections::HashMap::new(),
            held_closed: std::collections::HashMap::new(),
            held_slots: 0,
            held_bytes: 0,
            dropped_overflow_slots: 0,
            dropped_overflow_bytes: 0,
        }
    }
}

/// A datagram's role, parsed from the wire with the crate's own
/// framing offsets (rpc/wire.rs, rpc/codec.rs, session wire.rs).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DgramKind {
    /// A DATA-frame datagram carrying `id`'s fragments: a reply
    /// (client-side receive) or a request (server-side receive).
    Data { id: u64 },
    /// A control frame naming `id` (GRANT / REPORT / RESEND / ACK /
    /// ASM_REPORT): consumed within the poll round, holds no unit.
    Control { id: u64 },
    /// Handshake, ping, limit -- no request id on the wire.
    Other,
}

/// The wire-frame type byte lives at offset 5 of the datagram
/// (rpc/header.rs: magic 0..4, ver 4, type 5).
const TYPE_BYTE: usize = 5;
const FRAME_TYPE_DATA: u8 = 2;
const FRAME_TYPE_ACK: u8 = 3;
const FRAME_TYPE_GRANT: u8 = 4;
const FRAME_TYPE_REPORT: u8 = 12;
const FRAME_TYPE_RESEND: u8 = 13;
const FRAME_TYPE_ASM_REPORT: u8 = 15;

/// Parse a datagram into its role. `to_client` = the receiver is the
/// client session (so DATA is a reply fragment); otherwise DATA is a
/// request fragment. Offsets, from the encoders:
/// - reply (server -> client): wire(36) + data frame(17) + reply
///   header(11) + body; the reply header starts at 53
///   (`reply_at = HEADER_LEN + 17`, server/outbox.rs) and its request
///   id (status(1) code(2) id(8)) sits at 56..64.
/// - request (client -> server): wire(36) + data frame(17) +
///   prefix + body; flags at 53; the FIRST fragment's prefix is the 64-byte
///   request header (id at 73..81), while later fragments carry an
///   8-byte id prefix (53..61); see client/submit.rs
///   send_fragment_ranges.
/// - control (ACK/GRANT/REPORT/RESEND/ASM_REPORT): the body starts
///   at 36 with the request id (rpc/codec.rs encode_frame).
pub fn classify(bytes: &[u8], to_client: bool) -> DgramKind {
    if bytes.len() < 36 {
        return DgramKind::Other;
    }
    match bytes[TYPE_BYTE] {
        FRAME_TYPE_DATA => {
            if to_client {
                if bytes.len() >= 64 {
                    let id = u64::from_le_bytes(bytes[56..64].try_into().unwrap());
                    return DgramKind::Data { id };
                }
            } else if bytes.len() > 52 {
                let flags = bytes[52];
                if flags & 0x1 != 0 {
                    // FIRST fragment (or a whole one-datagram
                    // request): the 64-byte request header follows
                    // the data frame; its request id at 20..28.
                    if bytes.len() >= 81 {
                        let id = u64::from_le_bytes(bytes[73..81].try_into().unwrap());
                        return DgramKind::Data { id };
                    }
                } else if bytes.len() >= 61 {
                    let id = u64::from_le_bytes(bytes[53..61].try_into().unwrap());
                    return DgramKind::Data { id };
                }
            }
            DgramKind::Other
        }
        FRAME_TYPE_ACK
        | FRAME_TYPE_GRANT
        | FRAME_TYPE_REPORT
        | FRAME_TYPE_RESEND
        | FRAME_TYPE_ASM_REPORT => {
            if bytes.len() >= 44 {
                let id = u64::from_le_bytes(bytes[36..44].try_into().unwrap());
                DgramKind::Control { id }
            } else {
                DgramKind::Other
            }
        }
        _ => DgramKind::Other,
    }
}

/// The shared simulation: the net behind a lock (sessions require
/// their bearer to be `Send`); the driver and both bearers hold a
/// handle.
pub type SharedSim = std::sync::Arc<std::sync::Mutex<SimCore>>;

/// The simulated network: the virtual clock, the wire, one channel
/// model per direction, one bounded receive queue per endpoint, the
/// seeded PRNG and the measurement counters.
pub struct SimCore {
    now_ms: u64,
    seq: u64,
    run_seq: u64,
    prng: SplitMix64,
    chans: std::collections::HashMap<(u32, u32), ChannelSpec>,
    rx: std::collections::HashMap<u32, RxQueue>,
    /// In-flight datagrams, push-ordered; `deliver_at` is
    /// non-decreasing (a fixed per-channel delay off a monotonic
    /// clock), so the due prefix drains in send order.
    wire: Vec<Dgram>,
    drops: std::collections::HashMap<(u32, u32), DropCounters>,
    /// Endpoint -> ids whose unit completed: later fragments for a
    /// closed id take only a transient slot (freed each tick).
    closed: std::collections::HashMap<u32, std::collections::HashSet<u64>>,
    /// Datagrams sent per (source endpoint, request id): the repair
    /// bound's raw count (P5).
    sent_per_id: std::collections::HashMap<(u32, u64), usize>,
    /// Bytes sent per (source endpoint, 100 ms window index): the
    /// per-peer repair-byte bound (P5).
    sent_bytes_per_window: std::collections::HashMap<(u32, u64), usize>,
    window_ms: u64,
}

impl SimCore {
    pub fn shared(seed: u64) -> SharedSim {
        std::sync::Arc::new(std::sync::Mutex::new(Self {
            now_ms: 0,
            seq: 0,
            run_seq: 0,
            prng: SplitMix64::new(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xD1B5_4A32_D192_ED03),
            chans: std::collections::HashMap::new(),
            rx: std::collections::HashMap::new(),
            wire: Vec::new(),
            drops: std::collections::HashMap::new(),
            closed: std::collections::HashMap::new(),
            sent_per_id: std::collections::HashMap::new(),
            sent_bytes_per_window: std::collections::HashMap::new(),
            window_ms: 100,
        }))
    }

    /// Set one direction's channel model.
    pub fn set_channel(&mut self, from: u32, to: u32, spec: ChannelSpec) {
        self.chans.insert((from, to), spec);
    }

    /// Set one endpoint's receive buffer (before any traffic).
    pub fn set_rx(&mut self, endpoint: u32, cfg: RxConfig) {
        self.rx.insert(endpoint, RxQueue::new(cfg));
    }

    /// The virtual clock (bearers read it to schedule deliveries).
    pub fn now_ms(&self) -> u64 {
        self.now_ms
    }

    /// Datagrams still on the wire (not yet delivered).
    pub fn wire_len(&self) -> usize {
        self.wire.len()
    }

    /// Datagrams sitting in endpoint receive queues (arrived, not
    /// yet popped by the session).
    pub fn queued_len(&self, endpoint: u32) -> usize {
        self.rx.get(&endpoint).map_or(0, |q| q.queue.len())
    }

    /// Slots the endpoint's ring holds for units not yet complete.
    pub fn held_slots(&self, endpoint: u32) -> usize {
        self.rx.get(&endpoint).map_or(0, |q| q.held_slots)
    }

    /// Whether `endpoint` still holds ring slots for `id`.
    pub fn has_open_hold(&self, endpoint: u32, id: u64) -> bool {
        self.rx
            .get(&endpoint)
            .is_some_and(|q| q.held_open.contains_key(&id))
    }

    /// Drop counters for one direction.
    pub fn drops(&self, from: u32, to: u32) -> DropCounters {
        self.drops.get(&(from, to)).copied().unwrap_or_default()
    }

    /// Receive-queue overflow drops for one endpoint.
    pub fn overflow(&self, endpoint: u32) -> (u64, u64) {
        self.rx.get(&endpoint).map_or((0, 0), |q| {
            (q.dropped_overflow_slots, q.dropped_overflow_bytes)
        })
    }

    /// Datagrams sent by `from` for `id` (P5's per-request count).
    pub fn sent_per_id(&self, from: u32, id: u64) -> usize {
        self.sent_per_id.get(&(from, id)).copied().unwrap_or(0)
    }

    /// The largest per-id datagram count for one source, with the id.
    pub fn max_sent_per_id(&self, from: u32) -> (u64, usize) {
        let mut best = (0u64, 0usize);
        for ((src, id), n) in &self.sent_per_id {
            if *src == from && *n > best.1 {
                best = (*id, *n);
            }
        }
        best
    }

    /// The busiest 100 ms send window for one source, in bytes (P5).
    pub fn max_window_bytes(&self, from: u32) -> (u64, usize) {
        let mut best = (0u64, 0usize);
        for ((src, w), n) in &self.sent_bytes_per_window {
            if *src == from && *n > best.1 {
                best = (*w, *n);
            }
        }
        best
    }

    /// Advance the virtual clock to `t_ms` and deliver every due
    /// datagram into its receive queue (capacity-checked: overflow
    /// is a drop, the kernel's silent RcvbufErrors). Drivers call
    /// this once per tick, BEFORE polling the sessions.
    pub fn advance_to(&mut self, t_ms: u64) {
        self.now_ms = t_ms;
        let due = self.wire.partition_point(|d| d.deliver_at <= t_ms);
        for d in self.wire.drain(..due) {
            let len = d.bytes.len();
            let dest = match self.rx.get_mut(&dest_of(d.from)) {
                Some(q) => q,
                None => continue,
            };
            if dest.queue.len() + dest.held_slots >= dest.cfg.cap_slots {
                dest.dropped_overflow_slots += 1;
                continue;
            }
            if dest.held_bytes.saturating_add(len) > dest.cfg.cap_bytes {
                dest.dropped_overflow_bytes += 1;
                continue;
            }
            dest.queue.push_back(d);
        }
    }

    /// Free the ring slots `endpoint` holds for `id` (the unit
    /// completed: the driver calls this when the session emitted the
    /// completion). The id is CLOSED from here on: later arrivals
    /// (duplicates, re-sends the session consumes and discards
    /// within its poll round) hold their slot only to the next tick
    /// boundary, never until a completion that already happened.
    pub fn free_unit(&mut self, endpoint: u32, id: u64) {
        self.closed.entry(endpoint).or_default().insert(id);
        if let Some(q) = self.rx.get_mut(&endpoint) {
            if let Some((slots, bytes)) = q.held_open.remove(&id) {
                q.held_slots = q.held_slots.saturating_sub(slots);
                q.held_bytes = q.held_bytes.saturating_sub(bytes);
            }
        }
    }

    /// Free the closed-id holds (duplicates consumed within a poll
    /// round): called at each tick start.
    pub fn sweep_closed(&mut self) {
        for q in self.rx.values_mut() {
            for (slots, bytes) in q.held_closed.values() {
                q.held_slots = q.held_slots.saturating_sub(*slots);
                q.held_bytes = q.held_bytes.saturating_sub(*bytes);
            }
            q.held_closed.clear();
        }
    }

    /// Pop the head of `endpoint`'s receive queue (the session's
    /// poll_recv): registers the fragment's ring hold when it is a
    /// DATA datagram (held until the unit completes), nothing for
    /// control datagrams (consumed within the poll round).
    pub fn pop(&mut self, endpoint: u32, buf: &mut [u8]) -> Option<(usize, u32)> {
        let q = self.rx.get_mut(&endpoint)?;
        let d = q.queue.pop_front()?;
        let n = d.bytes.len().min(buf.len());
        buf[..n].copy_from_slice(&d.bytes[..n]);
        let to_client = endpoint == CLIENT_EP;
        match classify(&d.bytes, to_client) {
            DgramKind::Data { id } => {
                let closed_id = self
                    .closed
                    .get(&endpoint)
                    .is_some_and(|s| s.contains(&id));
                if closed_id {
                    let entry = q.held_closed.entry(id).or_insert((0, 0));
                    entry.0 += 1;
                    entry.1 += d.bytes.len();
                } else {
                    let entry = q.held_open.entry(id).or_insert((0, 0));
                    entry.0 += 1;
                    entry.1 += d.bytes.len();
                }
                q.held_slots += 1;
                q.held_bytes += d.bytes.len();
            }
            _ => {
                // Control and handshake datagrams are consumed and
                // dropped within the poll round: their ring slot
                // recycles at the next tick boundary (held_closed).
                let entry = q.held_closed.entry(0).or_insert((0, 0));
                entry.0 += 1;
                entry.1 += d.bytes.len();
                q.held_slots += 1;
                q.held_bytes += d.bytes.len();
            }
        }
        Some((n, d.from))
    }

    /// Send one single datagram (rate draw + blackout at send time).
    fn send_single(&mut self, from: u32, to: u32, bytes: &[u8], run: u64) {
        let spec = self.chans.get(&(from, to)).cloned().unwrap_or_default();
        let now = self.now_ms;
        if spec.in_blackout(now) {
            self.drops.entry((from, to)).or_default().blackout += 1;
            return;
        }
        if spec.rate_loss_ppm > 0 && self.prng.chance_ppm(spec.rate_loss_ppm) {
            self.drops.entry((from, to)).or_default().rate += 1;
            return;
        }
        let deliver_at = now.saturating_add(spec.delay_ms);
        self.seq += 1;
        self.wire.push(Dgram {
            from,
            bytes: bytes.to_vec(),
            deliver_at,
            run,
        });
        self.drops.entry((from, to)).or_default().sent += 1;
        // P5 accounting, per id when the datagram names one.
        let to_client = to == CLIENT_EP;
        if let DgramKind::Data { id } | DgramKind::Control { id } =
            classify(bytes, to_client)
        {
            *self.sent_per_id.entry((from, id)).or_insert(0) += 1;
            let window = now / self.window_ms;
            *self
                .sent_bytes_per_window
                .entry((from, window))
                .or_insert(0) += bytes.len();
        }
    }

    /// Send a segmented run: one whole-run draw decides every
    /// datagram of the run together, then each datagram faces the
    /// rate draw individually (the field's netem is per-packet).
    fn send_run(&mut self, from: u32, to: u32, items: &[(Vec<u8>,)]) {
        let spec = self.chans.get(&(from, to)).cloned().unwrap_or_default();
        self.run_seq += 1;
        let run = self.run_seq;
        let run_lost = spec.run_loss_ppm > 0 && self.prng.chance_ppm(spec.run_loss_ppm);
        if run_lost {
            let drops = self.drops.entry((from, to)).or_default();
            drops.run += items.len() as u64;
        }
        for (bytes,) in items {
            if run_lost {
                continue;
            }
            self.send_single(from, to, bytes, run);
        }
    }

    /// A one-line summary per direction and endpoint for the report.
    pub fn report_lines(&self) -> Vec<String> {
        let mut lines = Vec::new();
        for ((from, to), d) in &self.drops {
            lines.push(format!(
                "channel {:?}->{:?}: sent={} rate-drop={} run-drop={} blackout-drop={}",
                from, to, d.sent, d.rate, d.run, d.blackout
            ));
        }
        for (ep, q) in &self.rx {
            lines.push(format!(
                "rx {:?}: cap={} slots ring-held={} queued={} overflow(slots)={} overflow(bytes)={}",
                ep,
                q.cfg.cap_slots,
                q.held_slots,
                q.queue.len(),
                q.dropped_overflow_slots,
                q.dropped_overflow_bytes
            ));
        }
        let (cid, cn) = self.max_sent_per_id(CLIENT_EP);
        let (sid, sn) = self.max_sent_per_id(SERVER_EP);
        lines.push(format!(
            "datagrams-per-id: client id={cid} n={cn}; server id={sid} n={sn}"
        ));
        let (cw, cb) = self.max_window_bytes(CLIENT_EP);
        let (sw, sb) = self.max_window_bytes(SERVER_EP);
        lines.push(format!(
            "window-bytes(100ms): client w={cw} b={cb}; server w={sw} b={sb}"
        ));
        lines
    }
}

/// Which endpoint a datagram delivered TO, from its source (the
/// two-role shape: 1 client, 2 server).
fn dest_of(from: u32) -> u32 {
    if from == CLIENT_EP {
        SERVER_EP
    } else {
        CLIENT_EP
    }
}

/// One endpoint of the simulated wire as a session bearer: sends
/// enqueue into the net (loss decided there, seeded), receives pop
/// the bounded queue. Peer = the endpoint id.
pub struct SimNetBearer {
    id: u32,
    net: SharedSim,
    sent: usize,
    received: usize,
    path_mtu: u32,
}

impl SimNetBearer {
    pub fn new(net: &SharedSim, id: u32) -> Self {
        Self {
            id,
            net: Arc::clone(net),
            sent: 0,
            received: 0,
            path_mtu: 9000,
        }
    }
}

impl Bearer for SimNetBearer {
    type Peer = u32;

    fn send(&mut self, bytes: &[u8], peer: &u32) -> std::io::Result<usize> {
        self.net.lock().unwrap().send_single(self.id, *peer, bytes, 0);
        self.sent += 1;
        Ok(bytes.len())
    }

    fn send_batch(&mut self, batch: &[(u32, &[u8])]) -> std::io::Result<usize> {
        // Equal-length batches of 2+ datagrams are fragment runs (the
        // flush's fold path): one whole-run draw. Mixed batches are
        // singles (control datagrams have per-frame lengths).
        let run_like = batch.len() >= 2
            && batch.iter().all(|(_, b)| b.len() == batch[0].1.len());
        let mut net = self.net.lock().unwrap();
        if run_like {
            let items: Vec<(Vec<u8>,)> = batch
                .iter()
                .map(|(_, b)| (b.to_vec(),))
                .collect();
            net.send_run(self.id, batch[0].0, &items);
        } else {
            for (peer, bytes) in batch {
                net.send_single(self.id, *peer, bytes, 0);
            }
        }
        self.sent += batch.len();
        Ok(batch.len())
    }

    fn send_gathers(
        &mut self,
        peer: &u32,
        items: &[(&[u8], bytes::Bytes)],
    ) -> std::io::Result<usize> {
        // The segmented send: the run marker rides here (a reply
        // leaves as a 7+1 fragment run at MTU 9000).
        let owned: Vec<(Vec<u8>,)> = items
            .iter()
            .map(|(h, b)| {
                let mut v = Vec::with_capacity(h.len() + b.len());
                v.extend_from_slice(h);
                v.extend_from_slice(b);
                (v,)
            })
            .collect();
        self.net.lock().unwrap().send_run(self.id, *peer, &owned);
        self.sent += items.len();
        Ok(items.len())
    }

    fn poll_recv(&mut self, buf: &mut [u8]) -> std::io::Result<Option<(usize, u32)>> {
        let popped = self.net.lock().unwrap().pop(self.id, buf);
        if popped.is_some() {
            self.received += 1;
        }
        Ok(popped)
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities {
            max_packet: 65536,
            path_mtu: self.path_mtu,
            multi_iovec_gso_seg_max: None,
            zero_copy_recv: false,
        }
    }

    fn sent_packets(&self) -> usize {
        self.sent
    }

    fn received_packets(&self) -> usize {
        self.received
    }
}

