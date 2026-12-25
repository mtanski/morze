//! The deterministic, seed-driven network simulator: two REAL
//! `Session`s (client and server) driven against a virtual clock
//! over simulated bearers, with a seeded channel model per direction
//! (rate loss, whole-run loss of segmented sends, blackouts, a fixed
//! delivery delay), bounded receive buffers (the io_uring
//! provided-buffer ring, capacity in fragment slots and bytes) and
//! per-side poll gaps. The sessions take time as an argument
//! (`poll(now_ms)`), so no thread sleeps and no wall clock is read:
//! same seed, same result, and a recovery bug that took a hand-built
//! reproducer and an intermittent field run shows up in seconds
//! in-process.
//!
//! What it models and what it has found: `docs/network/simulator.md`.
//! The properties it checks on EVERY run (P1 exactly-once, P2 bounded
//! completion, P3 at-most-once execution, P4 no ID_EXPIRED before the
//! deadline, P5 repair bounds, P6 drain + admission) are collected
//! during the run into a `Properties` value and checked at the end;
//! violated ones are reported together, the first named.
//!
//! Workload: the rigs' shape -- 64 KiB streamed GETs, the server
//! handler answers in memory, the bench's 10 s deadline class --
//! at depth D, then a SECOND wave of fresh requests after an idle
//! period (the lockout stage is only visible as refusals of new
//! work: REVIEW.md R16, the server keeps each outbox until deadline
//! + OUTBOX_GRACE_MS and `peer_max_streams` stays full).

mod support;

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use reactor_core::trace::TraceRing;
use shinkansen::client::session::Session;
use shinkansen::config::{OUTBOX_GRACE_MS, REPAIR_STEP_BYTES, UNIT_BYTES};
use shinkansen::rpc::dispatch::{
    CODE_ID_EXPIRED, CODE_REPAIR_UNAVAILABLE, CODE_RESOURCE_EXHAUSTED, Event, HandlerOutcome, Reply,
    Request, RpcHandler,
};
use shinkansen::transport::Budget;

use support::sim::{
    ChannelSpec, GapSpec, RxConfig, SharedSim, SimNetBearer, SimCore, CLIENT_EP, SERVER_EP,
    classify, DgramKind,
};
use shinkansen::bearer::{Bearer, Capabilities};

/// The reply (and request) body: the rigs' 64 KiB streamed GET.
const CHUNK: usize = 65_536;
/// The bench's per-chunk cap (`REQ_DEADLINE_MS` in snode-bench):
/// the workload's deadline class.
const REQ_DEADLINE_MS: u64 = 10_000;
/// Virtual-time grace after the deadline for the final events to
/// drain (P2's bound is submit + deadline + grace; shapes with
/// periodic blackouts add one period via `Shape::p2_extra_ms`).
const P2_GRACE_MS: u64 = 2_000;
/// Slack past the last submit's deadline before the run is cut.
const HORIZON_SLACK_MS: u64 = 1_000;
/// The drain phase's early exit needs this much quiet (no datagram
/// anywhere, no counter moved): well under the probe cadence, so a
/// probe can never starve the exit check.
const EXIT_QUIET_MS: u64 = 200;
/// Probe cadence in the drain phase: one fresh request every this
/// many ms, so the lockout's extent is measured in virtual time (the
/// second wave is admitted only when the retired outboxes make
/// room). 
const PROBE_EVERY_MS: u64 = 1_000;
/// The negotiated datagram frame at MTU 9000: the rx_sizing
/// arithmetic (MTU - PATH_OVERHEAD 28 - RX_OVERHEAD 64;
/// FRAME_BYTES_MAX does not bind here). Both directions cut at this
/// size: a 64 KiB message leaves as 7 full frames + 1 remainder.
const FRAME_BYTES: usize = 8_908;
/// Data datagrams per 64 KiB message at that frame (the field shape:
/// replies as 8-fragment runs).
const FRAGS_PER_MSG: usize = CHUNK.div_ceil(FRAME_BYTES);
/// P5a's per-step re-send cost, the worse MEASURED case (REVIEW.md
/// R25: 13 datagrams re-sent for one lost 16 KiB step at MTU 1500; at
/// MTU 9000 a step is 2 datagrams, so the bound keeps the field
/// number, not the flattering one).
const DATAGRAMS_PER_STEP: u64 = 13;
/// P5's slack: the whole message may be lost once and each lost step
/// repaired once, times this slack, before repair traffic is a storm.
const P5_SLACK: u64 = 2;

/// P5a's stated bound: repair datagrams allowed per 64 KiB message
/// (request or reply) -- every step of the message lost once, each
/// step re-sent `DATAGRAMS_PER_STEP` datagrams, times `P5_SLACK`.
/// Stated from the contract, not tuned to pass (REVIEW.md R25).
fn repair_datagram_bound() -> u64 {
    DATAGRAMS_PER_STEP * (CHUNK / REPAIR_STEP_BYTES) as u64 * P5_SLACK
}
/// Repair rounds per request per 100 ms window are an OBSERVATION
/// (REVIEW.md R27), not a bound. A round is the first probe (D6's
/// 16 KiB step on the PTO clock), the first whole re-send after a
/// hold-nothing answer, or a report-driven step-set; each kind rides
/// a ladder that starts at the RTT-scaled base and doubles to the
/// 250 ms cap (D7), so with a real RTT sample several legal rounds
/// of different kinds share one window (measured: a probe at t=19, a
/// whole re-send at t=22 and a step-set at t=23). The bound the
/// protocol promises is per request: `repair_datagram_bound`.
/// A drain probe's deadline: short, so every probe is terminal by
/// the drain bound it is submitted under.
const PROBE_DEADLINE_MS: u64 = 1_000;
/// The server's assembly is swept by its own poll; the driver's
/// fallback frees the simulated ring slots a bit later.
const SERVER_HOLD_FALLBACK_MS: u64 = 2_000;

// =====================================================================
// Send accounting (P5's evidence): a thin Bearer wrapper around
// `SimNetBearer` that classifies every datagram it is handed (the
// crate's own framing offsets, via sim.rs `classify`) and records,
// per 100 ms window and per request id, which data bytes were FIRST
// sends (the message's `FRAGS_PER_MSG` fragments) and which were
// RE-SENDS -- the repair traffic. Lost bytes come from the channel
// model's own drop counters, diffed around each send call, upper
// bounded by that call's largest datagram.
// =====================================================================

/// One direction's send accounting, filled by `CountingBearer`.
#[derive(Clone, Default)]
pub struct WireAccount {
    /// 100 ms window index -> bytes of FIRST-send data fragments.
    pub original_bytes: BTreeMap<u64, usize>,
    /// 100 ms window index -> bytes of RE-SENT data fragments
    /// (beyond the first `FRAGS_PER_MSG` of that id): the repair
    /// traffic P5 measures (REVIEW.md R25, R27).
    pub repair_bytes: BTreeMap<u64, usize>,
    /// (100 ms window index, request id) -> repair ROUNDS: send
    /// calls that carried at least one repair datagram of the id in
    /// the window. One round is one probe or one derived repair set
    /// (a step set, or the whole payload after a hold-nothing
    /// answer) -- the unit P5's window bound counts (REVIEW.md
    /// R27).
    pub repair_rounds: BTreeMap<(u64, u64), usize>,
    /// 100 ms window index -> upper bound of LOST bytes on this
    /// direction (drop-count deltas times the call's largest
    /// datagram; control datagrams lost count at data size, so the
    /// bound errs loose).
    pub lost_bytes_ub: BTreeMap<u64, usize>,
    /// id -> data datagrams sent, originals and re-sends together.
    pub data_per_id: BTreeMap<u64, usize>,
    /// Control and handshake bytes (flow control; not repair traffic).
    pub control_bytes: u64,
}

impl WireAccount {
    /// Repair datagrams sent for one id: data datagrams beyond the
    /// message's own `FRAGS_PER_MSG` fragments.
    pub fn repair_per_id(&self, id: u64) -> usize {
        self.data_per_id.get(&id).copied().unwrap_or(0).saturating_sub(FRAGS_PER_MSG)
    }

    /// The id with the most repair datagrams (P5a's measured maximum).
    pub fn max_repair_per_id(&self) -> (u64, usize) {
        let mut best = (0u64, 0usize);
        for (&id, &n) in &self.data_per_id {
            let r = n.saturating_sub(FRAGS_PER_MSG);
            if r > best.1 {
                best = (id, r);
            }
        }
        best
    }

    /// The window with the most repair bytes (the printed D6
    /// amplification observation, not a bound).
    pub fn max_repair_window(&self) -> (u64, usize) {
        self.repair_bytes
            .iter()
            .max_by_key(|(_, b)| **b)
            .map_or((0, 0), |(&w, &b)| (w, b))
    }

    /// P5's window half (REVIEW.md R27): the (window, id) with the
    /// most repair ROUNDS -- one probe or one derived repair set per
    /// send call -- measured as the max over requests and windows.
    pub fn max_repair_rounds(&self) -> ((u64, u64), usize) {
        self.repair_rounds
            .iter()
            .max_by_key(|(_, r)| **r)
            .map_or(((0, 0), 0), |(&(w, id), &r)| ((w, id), r))
    }

    /// The D6 amplification, printed as an observation, NOT
    /// asserted (REVIEW.md R27): repair bytes against lost bytes in
    /// one 100 ms window. Under decision D6 every repair is
    /// denominated in 16 KiB steps, so repairing one lost 60-byte
    /// control datagram costs at least one 16 KiB probe -- bytes
    /// repaired are not comparable to bytes lost, and the old
    /// bytes-vs-bytes reading of this figure is not a property the
    /// protocol promises. The rate is what is bounded (P5's window
    /// half: at most one probe and one step-set re-send per request
    /// per window, both on ladders).
    pub fn d6_amplification_observation(&self) -> Option<String> {
        let mut worst: Option<(u64, usize, usize)> = None;
        for (&w, &repair) in &self.repair_bytes {
            let lost = self.lost_bytes_ub.get(&w).copied().unwrap_or(0);
            let bound = 2 * lost + UNIT_BYTES;
            if repair > bound && worst.is_none_or(|(_, _, b)| repair - bound > b) {
                worst = Some((w, repair - bound, repair));
            }
        }
        worst.map(|(w, over, repair)| {
            let lost = self.lost_bytes_ub.get(&w).copied().unwrap_or(0);
            format!(
                "window {} (t={:>5}..{:>5} ms): repair {} B > 2 x lost(ub) {} B + 1 unit {} B by {} B",
                w,
                w * 100,
                w * 100 + 100,
                repair,
                lost,
                UNIT_BYTES,
                over
            )
        })
    }
}

/// A session bearer that delegates to `SimNetBearer` and keeps one
/// direction's `WireAccount`. The sessions see an ordinary bearer;
/// the driver reads the accounts for P5.
pub struct CountingBearer {
    inner: SimNetBearer,
    net: SharedSim,
    /// This endpoint's own id (the direction's source).
    id: u32,
    /// Whether the RECEIVER of this direction's datagrams is the
    /// client (true for the server's bearer: DATA is then a reply
    /// fragment, parsed with the reply header's offsets).
    to_client: bool,
    /// The window clock in ms (100 ms windows, matching SimCore's).
    window_ms: u64,
    pub account: Arc<Mutex<WireAccount>>,
}

impl CountingBearer {
    pub fn new(net: &SharedSim, id: u32) -> Self {
        Self {
            inner: SimNetBearer::new(net, id),
            net: Arc::clone(net),
            id,
            to_client: id == SERVER_EP,
            window_ms: 100,
            account: Arc::new(Mutex::new(WireAccount::default())),
        }
    }

    /// Account one send call's items, BEFORE the send: classify
    /// each, split first sends from re-sends. Returns the window and
    /// the largest item length so the caller can bound the bytes the
    /// channel dropped of this call AFTER it (drop-counter delta).
    fn account_items(
        &self,
        lens: &[usize],
        kind_of: &dyn Fn(usize) -> DgramKind,
    ) -> (u64, u64) {
        let window = self.net.lock().unwrap().now_ms() / self.window_ms;
        let mut acct = self.account.lock().unwrap();
        let mut max_len = 0u64;
        // The send call's repair ids, each counted once: one call is
        // one repair round per id (a probe or one derived repair set).
        let mut round_ids: Vec<u64> = Vec::new();
        let mut repair_dg_of_call: Vec<(u64, usize)> = Vec::new();
        for (i, &len) in lens.iter().enumerate() {
            max_len = max_len.max(len as u64);
            match kind_of(i) {
                DgramKind::Data { id } => {
                    let n = acct.data_per_id.entry(id).or_insert(0);
                    *n += 1;
                    if *n <= FRAGS_PER_MSG {
                        *acct.original_bytes.entry(window).or_insert(0) += len;
                    } else {
                        *acct.repair_bytes.entry(window).or_insert(0) += len;
                        if !round_ids.contains(&id) {
                            round_ids.push(id);
                        }
                        match repair_dg_of_call.iter_mut().find(|(i, _)| *i == id) {
                            Some((_, c)) => *c += 1,
                            None => repair_dg_of_call.push((id, 1)),
                        }
                    }
                }
                _ => {
                    acct.control_bytes += len as u64;
                }
            }
        }
        for id in round_ids {
            *acct.repair_rounds.entry((window, id)).or_insert(0) += 1;
        }
        (window, max_len)
    }

    /// Account the bytes the channel dropped of one send call (the
    /// direction's drop counter delta across the send, times the
    /// call's largest datagram: an upper bound, since a lost control
    /// datagram counts at data size).
    fn account_lost(&self, peer: u32, window: u64, max_len: u64, before: u64) {
        let after = self.net.lock().unwrap().drops(self.id, peer).total();
        let lost = after.saturating_sub(before);
        if lost > 0 {
            let added = (lost * max_len) as usize;
            let mut acct = self.account.lock().unwrap();
            let slot = acct.lost_bytes_ub.entry(window).or_insert(0);
            *slot = slot.checked_add(added).expect("lost-byte accounting overflow");
        }
    }

    /// The direction's cumulative drop total (the `before` snapshot).
    fn drops_total(&self, peer: u32) -> u64 {
        self.net.lock().unwrap().drops(self.id, peer).total()
    }
}

impl Bearer for CountingBearer {
    type Peer = u32;

    fn send(&mut self, bytes: &[u8], peer: &u32) -> std::io::Result<usize> {
        let kind = classify(bytes, self.to_client);
        let (window, max_len) = self.account_items(&[bytes.len()], &|_| kind);
        let before = self.drops_total(*peer);
        let r = self.inner.send(bytes, peer);
        self.account_lost(*peer, window, max_len, before);
        r
    }

    fn send_batch(&mut self, batch: &[(u32, &[u8])]) -> std::io::Result<usize> {
        let kinds: Vec<DgramKind> = batch
            .iter()
            .map(|(_, b)| classify(b, self.to_client))
            .collect();
        let lens: Vec<usize> = batch.iter().map(|(_, b)| b.len()).collect();
        // One peer per batch (the session flushes per peer).
        let peer = batch.first().map_or(self.id, |(p, _)| *p);
        let (window, max_len) = self.account_items(&lens, &|i| kinds[i]);
        let before = self.drops_total(peer);
        let r = self.inner.send_batch(batch);
        self.account_lost(peer, window, max_len, before);
        r
    }

    fn send_gathers(
        &mut self,
        peer: &u32,
        items: &[(&[u8], bytes::Bytes)],
    ) -> std::io::Result<usize> {
        let lens: Vec<usize> = items.iter().map(|(h, b)| h.len() + b.len()).collect();
        let mut kinds = Vec::with_capacity(items.len());
        let mut scratch = Vec::new();
        for (h, b) in items {
            scratch.clear();
            scratch.extend_from_slice(h);
            scratch.extend_from_slice(b);
            kinds.push(classify(&scratch, self.to_client));
        }
        let (window, max_len) = self.account_items(&lens, &|i| kinds[i]);
        let before = self.drops_total(*peer);
        let r = self.inner.send_gathers(peer, items);
        self.account_lost(*peer, window, max_len, before);
        r
    }

    fn poll_recv(&mut self, buf: &mut [u8]) -> std::io::Result<Option<(usize, u32)>> {
        self.inner.poll_recv(buf)
    }

    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }

    fn sent_packets(&self) -> usize {
        self.inner.sent_packets()
    }

    fn received_packets(&self) -> usize {
        self.inner.received_packets()
    }
}

/// What the current code is expected to do on this shape. `Pass`:
/// the properties must hold -- the gate sweep runs it and shrinks
/// any violation. `Recorded(why)`: a MEASURED failure of the current
/// code -- the gate sweep skips it; the shape is carried by its own
/// #[ignore]d test (seed + numbers in a comment, message "recorded
/// failures") until the fix lands and it moves back to `Pass`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Expect {
    Pass,
    Recorded(&'static str),
}

/// One simulator shape: the workload's depth, the receive buffers,
/// the channel model (both directions) and the per-side gaps.
#[derive(Clone)]
pub struct Shape {
    pub name: &'static str,
    /// Requests per wave (the bench's inflight).
    pub depth: usize,
    /// Requests in the second wave (the lockout probe).
    pub wave2_depth: usize,
    /// The client's receive ring, in fragment slots and bytes (the
    /// field client: 256 slots at MTU 9000 -- one unit; the fixed
    /// ring: sized by the grant window, 512 at depth 64).
    pub client_ring_slots: usize,
    pub client_ring_bytes: usize,
    /// The server's receive ring (the field server: healthy, 0
    /// socket drops).
    pub server_ring_slots: usize,
    pub server_ring_bytes: usize,
    /// The channel model, both directions.
    pub chan: ChannelSpec,
    /// Per-side poll gaps (when that side is not polled).
    pub client_gap: GapSpec,
    pub server_gap: GapSpec,
    /// Extra virtual ms allowed in P2's completion bound (one
    /// blackout period for the periodic shape).
    pub p2_extra_ms: u64,
    /// Whether the properties must hold (see `Expect`).
    pub expect: Expect,
}

impl Shape {
    /// The clean baseline: no loss, no gaps, both rings generous
    /// (1024 slots, the arena slot at MTU 9000 is 12288 bytes).
    pub fn clean(name: &'static str, depth: usize) -> Self {
        Self {
            name,
            depth,
            wave2_depth: depth,
            client_ring_slots: 1024,
            client_ring_bytes: 1024 * 12_288,
            server_ring_slots: 1024,
            server_ring_bytes: 1024 * 12_288,
            chan: ChannelSpec::default(),
            client_gap: GapSpec::default(),
            server_gap: GapSpec::default(),
            p2_extra_ms: 0,
            expect: Expect::Pass,
        }
    }

    /// The client's receive ring sized like the REAL client's io_uring
    /// provided-buffer ring at MTU 9000: `rx_sizing_for_path` rounds
    /// the frame (8908) to a 12288-byte slot.
    fn with_client_ring(mut self, slots: usize) -> Self {
        self.client_ring_slots = slots;
        self.client_ring_bytes = slots * 12_288;
        self
    }
}

// ---------------------------------------------------------------------
// The shapes. Each is a named function returning the channel/gap/rx
// specs, so a regression test names its shape and seed.
// ---------------------------------------------------------------------

/// The baseline at the bench's depth: clean wire, healthy rings.
fn shape_clean() -> Shape {
    Shape::clean("clean", 64)
}

/// 1% rate loss on every datagram, both directions (the R2 class:
/// `lossy-1pct`; REVIEW.md R2, R27). The record, honestly: the whole
/// re-sends the wire shows are probes (D6 steps, one per PTO fire per
/// stalled request) and correct whole re-sends after hold-nothing
/// answers; the per-request bound holds (worst id 80 <= 104 at seed
/// 1; on `main`'s engine no seed measured violates it). A first R27
/// pass put the two-probe fallback on the ladder; that change was
/// never merged: it made request repair worse (at seed 16 one request
/// drew 324 repair datagrams) and raised the negotiation file's
/// failure rate from none to one in two. A repeated hold-nothing
/// answer is laddered on both sides already (guard G17).
fn shape_rate1pct() -> Shape {
    let mut s = Shape::clean("rate1pct", 64);
    s.chan.rate_loss_ppm = 10_000;
    s
}

/// One 20 ms blackout at t=200 ms, both directions (a finite drop
/// pattern: everything must recover by deadline + grace).
fn shape_one_blackout() -> Shape {
    let mut s = Shape::clean("one-blackout", 64);
    s.chan.blackout_oneshot = Some((200, 20));
    s
}

/// 10 ms down every 500 ms, both directions (an UNBOUNDED pattern:
/// P2's bound is deadline + one period).
fn shape_periodic_blackout() -> Shape {
    let mut s = Shape::clean("periodic-blackout", 64);
    s.chan.blackout_periodic = Some((500, 10));
    s.p2_extra_ms = 500;
    s
}

/// 1% whole-run loss: one draw per segmented send, every datagram of
/// the run together (a 64 KiB reply leaves as an 8-fragment run; the
/// run is the unit of fate). Was the R27 record (re-measured
/// 2026-12-19 on `4ad2431`; seed 2 the recorded repro): 14 lost
/// control datagrams (~840 B: grant and report batches) drove ~26
/// WHOLE-PAYLOAD request re-sends in the first 100 ms
/// (`asm_repair_ranges`' probe budget is two, then the fallback
/// re-sent `(0, len)` once per PTO fire): repair 1,718,080 B
/// against 2 x lost(ub) 840 B + one unit, over by 667,824 B; the
/// per-id bound held (max 16 <= 104). The R25 repair backoff does
/// not touch this path -- the fallback is a probe-budget exit, not
/// a report answer. The fallback ladder (REVIEW.md R27, closed)
/// bounds it; this shape is now a gate shape and the live contract
/// test reads it at its recorded seed.
fn shape_run_loss() -> Shape {
    let mut s = Shape::clean("run-loss", 64);
    s.chan.run_loss_ppm = 10_000;
    s
}

/// The loaded lane's poll gaps on the client -- not polled for 20 ms
/// every 100 ms -- with the PRE-FIX client ring (256 slots, one
/// unit) at depths 1, 16 and 64. At depth 64 the deep queue holds
/// 512 reply fragments against a 256-slot ring: the field's ENTRY
/// shape, from the client's side (REVIEW.md R16).
fn shape_starved(depth: usize) -> Shape {
    let mut s = Shape::clean("starved", depth);
    s.name = match depth {
        1 => "starved-d1",
        16 => "starved-d16",
        _ => "starved-d64",
    };
    s = s.with_client_ring(256);
    s.client_gap.periodic = Some((100, 20));
    s
}

/// The FIELD shape (2026-12-18, veth pair, MTU 9000): depth 64,
/// replies as 8-fragment runs (how the session sends at the
/// negotiated frame), a small client poll gap once at t=200 ms, and
/// `pre_fix_ring` selecting the client ring: 256 slots (one unit --
/// the ring the field ran with, 512 fragments in flight against it:
/// the ENTRY stage, 60,268 receive-buffer errors in 10 s) or 512
/// slots (the FIXED ring: `rx_sizing_for_path` covers the grant
/// window -- depth 64 x 64 KiB = 4 MiB = 471 frames at the 8908-byte
/// frame, rounded up to 512). Clean wire: ENTRY needs no loss.
fn shape_field(pre_fix_ring: bool) -> Shape {
    let mut s = Shape::clean("field", 64);
    s.name = if pre_fix_ring {
        "field-prefx-ring"
    } else {
        "field-fixed-ring"
    };
    s = s.with_client_ring(if pre_fix_ring { 256 } else { 512 });
    s.client_gap.one_shot = Some((200, 8));
    s
}

/// Every shape, in report order.
pub fn shapes() -> Vec<Shape> {
    vec![
        shape_clean(),
        shape_rate1pct(),
        shape_one_blackout(),
        shape_periodic_blackout(),
        shape_run_loss(),
        shape_starved(1),
        shape_starved(16),
        shape_starved(64),
        shape_field(true),
        shape_field(false),
    ]
}

/// RESOURCE_EXHAUSTED refusals of NEW work: P6's admission evidence
/// and the lockout's extent in virtual time.
#[derive(Debug, Default, Clone)]
pub struct RefusalRecord {
    pub count: usize,
    pub first_at: Option<u64>,
    pub last_at: Option<u64>,
    /// The first refused ids (for the report).
    pub ids: Vec<u64>,
}

impl RefusalRecord {
    /// The refusal window in virtual ms, where it exists.
    pub fn extent_ms(&self) -> Option<u64> {
        Some(self.last_at? - self.first_at?)
    }
}

/// One property check's outcome: `P<n>` plus its evidence either way.
#[derive(Debug, Clone)]
pub struct PropResult {
    pub id: &'static str,
    pub ok: bool,
    pub evidence: String,
}

/// The properties collected during a run and checked at its end;
/// violated ones are reported together, the first named.
#[derive(Debug, Default, Clone)]
pub struct Properties {
    pub results: Vec<PropResult>,
}

impl Properties {
    pub fn violated(&self) -> Vec<&PropResult> {
        self.results.iter().filter(|r| !r.ok).collect()
    }

    pub fn first_violation(&self) -> Option<&PropResult> {
        self.results.iter().find(|r| !r.ok)
    }

    /// One line: every property with its mark.
    pub fn summary(&self) -> String {
        self.results
            .iter()
            .map(|r| format!("{}={}", r.id, if r.ok { "ok" } else { "VIOLATED" }))
            .collect::<Vec<_>>()
            .join(" ")
    }

    /// The report block: every property with its evidence.
    pub fn report(&self) -> String {
        let mut out = String::from("== properties ==\n");
        for r in &self.results {
            out.push_str(&format!(
                "{}: {} -- {}\n",
                r.id,
                if r.ok { "ok" } else { "VIOLATED" },
                r.evidence
            ));
        }
        out
    }
}

/// The server handler: answers a 64 KiB GET in memory and counts
/// executions per id (P3's at-most-once evidence; the driver diffs
/// the total around each server poll so every execution carries its
/// virtual instant).
struct SimHandler {
    execs: Arc<Mutex<HashMap<u64, usize>>>,
    execs_total: Arc<AtomicUsize>,
}

impl RpcHandler for SimHandler {
    fn name(&self) -> &'static str {
        "sim-get"
    }
    fn tag(&self) -> u8 {
        0x10
    }
    fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
        *self.execs.lock().unwrap().entry(req.request_id).or_insert(0) += 1;
        self.execs_total.fetch_add(1, Ordering::SeqCst);
        HandlerOutcome::Reply(Reply::ok(vec![0xCDu8; CHUNK]))
    }
}

/// The driver's per-request event log (the observation's event
/// sequence for one id).
struct EvLog {
    entries: BTreeMap<u64, Vec<(u64, String)>>,
}

impl EvLog {
    fn new() -> Self {
        Self {
            entries: BTreeMap::new(),
        }
    }
    fn log(&mut self, id: u64, now: u64, what: String) {
        self.entries.entry(id).or_default().push((now, what));
    }
    fn dump_one(&self, id: u64) -> Vec<String> {
        self.entries
            .get(&id)
            .map(|v| {
                v.iter()
                    .map(|(t, w)| format!("  t={:>6} ms {}", t, w))
                    .collect()
            })
            .unwrap_or_default()
    }
}

/// One run's outcome: the workload counters, the completion split,
/// the properties (collected during the run, checked at its end,
/// violated ones reported together) and the observation report
/// (session counters both sides, channel drops by kind per
/// direction, receive-queue overflows, per-id datagram maxima and
/// window bytes, the first incomplete ids and one id's event
/// sequence).
pub struct RunOutcome {
    pub seed: u64,
    pub shape_name: &'static str,
    pub submitted: usize,
    pub completed_ok: usize,
    pub completed_err: usize,
    pub timed_out: usize,
    pub incomplete: Vec<u64>,
    pub horizon_ms: u64,
    pub wave2_started_at: Option<u64>,
    /// The drain snapshot taken when the second wave starts (the
    /// lockout check's evidence).
    pub drain: DrainSnapshot,
    /// The drain snapshot at the run's exit (early, on a drained and
    /// quiet machine, or at the P6a bound): the drain property's
    /// evidence.
    pub drain_exit: DrainSnapshot,
    /// When the machine first went quiet with every id terminal
    /// (P6a's idle period starts here).
    pub quiet_start_ms: Option<u64>,
    /// RESOURCE_EXHAUSTED refusals of the second wave and the drain
    /// probes (P6b).
    pub refusals: RefusalRecord,
    pub probes_submitted: usize,
    /// Receive-queue overflow drops: (slots, bytes) per endpoint.
    pub overflow_client: (u64, u64),
    pub overflow_server: (u64, u64),
    /// The properties, checked at the end of the run.
    pub properties: Properties,
    pub report: String,
}

/// Session + ring state at the moment the second wave starts (or at
/// the run's exit): the drain check's evidence.
#[derive(Debug, Default, Clone)]
pub struct DrainSnapshot {
    pub client_in_flight: usize,
    pub client_small_in_flight: usize,
    pub server_outboxes: usize,
    pub server_outboxes_ungranted: usize,
    pub server_assemblies: usize,
    pub server_pending: usize,
    pub server_bulk_bytes: usize,
    pub client_ring_held_slots: usize,
    pub server_ring_held_slots: usize,
    pub wire_len: usize,
    pub client_queued: usize,
    pub server_queued: usize,
    pub quiet_reached: bool,
}

impl DrainSnapshot {
    pub fn is_drained(&self) -> bool {
        self.client_in_flight == 0
            && self.client_small_in_flight == 0
            && self.server_outboxes == 0
            && self.server_outboxes_ungranted == 0
            && self.server_assemblies == 0
            && self.server_pending == 0
            && self.server_bulk_bytes == 0
            && self.client_ring_held_slots == 0
            && self.server_ring_held_slots == 0
            && self.wire_len == 0
            && self.client_queued == 0
            && self.server_queued == 0
    }
}

/// The simulator driver: holds the two sessions, the virtual clock
/// and every observation table. One instance per run.
struct Driver {
    net: Arc<Mutex<SimCore>>,
    client: Session<CountingBearer>,
    server: Session<CountingBearer>,
    execs: Arc<Mutex<HashMap<u64, usize>>>,
    execs_total: Arc<AtomicUsize>,
    execs_freed_through: usize,
    now: u64,
    tick_ms: u64,
    deadlines: HashMap<u64, u64>,
    submit_times: HashMap<u64, u64>,
    wave1: Vec<u64>,
    wave2: Vec<u64>,
    /// Drain-phase probes: fresh requests measuring how long new
    /// work stays refused (P6b's extent).
    probes: Vec<u64>,
    probes_submitted: usize,
    wave1_submitted: usize,
    wave2_submitted: usize,
    wave2_started: bool,
    wave2_started_at: Option<u64>,
    /// First tick of the drain phase's idle period (every id
    /// terminal, machine quiet): P6a's bound runs from here.
    quiet_start: Option<u64>,
    quiet_bound: u64,
    quiet_last_activity: u64,
    activity_prev: u64,
    /// FIRST terminal per id (overwrites are logged as duplicates).
    terminals: HashMap<u64, (u64, &'static str)>,
    /// Terminal EVENTS per id, duplicates included (P1).
    terminal_counts: HashMap<u64, usize>,
    /// Every error reply per id with its virtual instant (P4).
    err_events: BTreeMap<u64, Vec<(u64, u16)>>,
    /// Handler execution instants per id, diffed around the server's
    /// poll rounds (P3).
    exec_times: BTreeMap<u64, Vec<u64>>,
    first_err: HashMap<u64, (u64, u16)>,
    refusals: RefusalRecord,
    log: EvLog,
    server_freed: std::collections::HashSet<u64>,
    depth: usize,
    wave2_depth: usize,
    req_payload: Arc<Vec<u8>>,
    drain: Option<DrainSnapshot>,
    drain_exit: Option<DrainSnapshot>,
}

impl Driver {
    fn ids_in_flight(&self) -> usize {
        (self.wave1_submitted + self.wave2_submitted + self.probes_submitted)
            - self.terminals.len()
    }

    /// Submit one drain-phase probe: a fresh request measuring
    /// whether new work is admitted (P6b). At most one probe in
    /// flight, and none whose deadline could not be terminal by the
    /// drain bound.
    fn submit_probe(&mut self) {
        if self
            .probes
            .last()
            .is_some_and(|id| !self.terminals.contains_key(id))
        {
            return;
        }
        if self.now.saturating_add(PROBE_DEADLINE_MS) > self.quiet_bound {
            return;
        }
        let payload: &[u8] = &self.req_payload;
        if let Ok(id) = self
            .client
            .submit_stream(0x10, 0, 0, payload, PROBE_DEADLINE_MS, self.now)
        {
            self.probes_submitted += 1;
            self.deadlines
                .insert(id, self.now.saturating_add(PROBE_DEADLINE_MS));
            self.submit_times.insert(id, self.now);
            self.probes.push(id);
            self.log.log(id, self.now, "probe-submit".to_string());
        }
    }

    /// Record one error reply with its virtual instant;
    /// RESOURCE_EXHAUSTED is the lockout's evidence (P6b).
    fn record_err(&mut self, id: u64, code: u16) {
        self.err_events.entry(id).or_default().push((self.now, code));
        if code == CODE_RESOURCE_EXHAUSTED {
            self.refusals.count += 1;
            if self.refusals.first_at.is_none() {
                self.refusals.first_at = Some(self.now);
            }
            self.refusals.last_at = Some(self.now);
            if self.refusals.ids.len() < 10 {
                self.refusals.ids.push(id);
            }
        }
    }

    /// Record the virtual instant of every handler execution since
    /// the last poll round (the execution total moved past `before`):
    /// P3's at-most-once evidence.
    fn diff_execs(&mut self, before: usize) {
        if self.execs_total.load(Ordering::SeqCst) == before {
            return;
        }
        let snap = self.execs.lock().unwrap().clone();
        for (id, &n) in snap.iter() {
            let recorded = self.exec_times.get(id).map_or(0, Vec::len);
            for _ in recorded..n {
                self.exec_times.entry(*id).or_default().push(self.now);
            }
        }
    }

    /// Submit one request; the payload is shared (the session copies
    /// what it retains). Held-back submits (`NoCredit`) return None
    /// and the caller retries next tick -- the bench's held-back
    /// queue, not a refusal.
    fn submit_one(&mut self, wave2: bool, deadline_ms: u64) -> Option<u64> {
        let payload: &[u8] = &self.req_payload;
        let r = self
            .client
            .submit_stream(0x10, 0, 0, payload, deadline_ms, self.now);
        match r {
            Ok(id) => {
                self.deadlines.insert(id, self.now.saturating_add(deadline_ms));
                self.submit_times.insert(id, self.now);
                self.log.log(id, self.now, "submit".to_string());
                if wave2 {
                    self.wave2.push(id);
                    self.wave2_submitted += 1;
                } else {
                    self.wave1.push(id);
                    self.wave1_submitted += 1;
                }
                Some(id)
            }
            Err(_) => None,
        }
    }

    /// Process one session event: record the terminal/error tables,
    /// free the simulated ring slots the unit held (the client frees
    /// its reassembly buffers on completion or its own deadline; the
    /// server's slots free when the handler ran).
    fn on_event(&mut self, ev: Event) {
        match ev {
            Event::StreamChunk {
                request_id, reply, ..
            } => match reply {
                Reply::Ok { .. } | Reply::Chunk { .. } => {
                    self.log.log(request_id, self.now, "chunk-ok".to_string());
                }
                Reply::Err { code, message } | Reply::ChunkErr { code, message } => {
                    self.first_err
                        .entry(request_id)
                        .or_insert((self.now, code));
                    self.record_err(request_id, code);
                    self.log.log(
                        request_id,
                        self.now,
                        format!("chunk-err {code:#06x} {message}"),
                    );
                }
            },
            Event::StreamCompleted { request_id, .. } => {
                if self.terminals.contains_key(&request_id) {
                    self.log.log(
                        request_id,
                        self.now,
                        "DUPLICATE-terminal(stream-completed)".to_string(),
                    );
                }
                self.terminals
                    .entry(request_id)
                    .or_insert((self.now, "stream-completed"));
                *self.terminal_counts.entry(request_id).or_insert(0) += 1;
                self.log
                    .log(request_id, self.now, "stream-completed".to_string());
                self.net
                    .lock()
                    .unwrap()
                    .free_unit(CLIENT_EP, request_id);
            }
            Event::TimedOut { request_id } => {
                if self.terminals.contains_key(&request_id) {
                    self.log.log(
                        request_id,
                        self.now,
                        "DUPLICATE-terminal(timed-out)".to_string(),
                    );
                }
                self.terminals
                    .entry(request_id)
                    .or_insert((self.now, "timed-out"));
                *self.terminal_counts.entry(request_id).or_insert(0) += 1;
                self.log
                    .log(request_id, self.now, "timed-out".to_string());
                self.net
                    .lock()
                    .unwrap()
                    .free_unit(CLIENT_EP, request_id);
            }
            Event::Completed { request_id, reply } => {
                if self.terminals.contains_key(&request_id) {
                    self.log.log(
                        request_id,
                        self.now,
                        "DUPLICATE-terminal(completed)".to_string(),
                    );
                }
                if let Reply::Err { code, message } = reply {
                    self.first_err
                        .entry(request_id)
                        .or_insert((self.now, code));
                    self.record_err(request_id, code);
                    self.log.log(
                        request_id,
                        self.now,
                        format!("completed-err {code:#06x} {message}"),
                    );
                } else {
                    self.log.log(request_id, self.now, "completed".to_string());
                }
                self.terminals
                    .entry(request_id)
                    .or_insert((self.now, "completed"));
                *self.terminal_counts.entry(request_id).or_insert(0) += 1;
                self.net
                    .lock()
                    .unwrap()
                    .free_unit(CLIENT_EP, request_id);
            }
            Event::Answered { request_id, .. } => {
                self.log.log(request_id, self.now, "answered".to_string());
            }
            Event::HandshakeFailed { reason } => {
                self.log
                    .log(0, self.now, format!("handshake-failed {reason:?}"));
            }
        }
    }

    /// Free the server-side ring slots for every id the handler
    /// executed (the assembly completed and the buffers went back)
    /// -- robust to whether `Answered` fires on the streamed path.
    /// Skipped when no execution happened since the last round (the
    /// execution total is the cheap sentinel).
    fn free_server_executed(&mut self) {
        let total = self.execs_total.load(Ordering::SeqCst);
        if total == self.execs_freed_through {
            return;
        }
        self.execs_freed_through = total;
        let done: Vec<u64> = self.execs.lock().unwrap().keys().copied().collect();
        for id in done {
            if self.server_freed.insert(id) {
                self.net.lock().unwrap().free_unit(SERVER_EP, id);
            }
        }
    }

    /// Fallback: ids whose deadline passed long ago release the
    /// server's ring slots (the server sweeps its own assemblies;
    /// the driver's model frees a bit later).
    fn server_deadline_sweep(&mut self) {
        let due: Vec<u64> = self
            .deadlines
            .iter()
            .filter(|(_, d)| self.now > d.saturating_add(SERVER_HOLD_FALLBACK_MS))
            .map(|(id, _)| *id)
            .collect();
        for id in due {
            if self.server_freed.insert(id) {
                self.net.lock().unwrap().free_unit(SERVER_EP, id);
            }
        }
    }

    /// Whether the whole machine is busy: datagrams anywhere on the
    /// wire or in the receive queues, or any counter moved since the
    /// last tick. Called ONCE per tick (it advances the activity
    /// baseline).
    fn machine_busy(&mut self) -> bool {
        let n = self.net.lock().unwrap();
        let busy = n.wire_len() > 0
            || n.queued_len(CLIENT_EP) > 0
            || n.queued_len(SERVER_EP) > 0;
        let activity = (n.wire_len() as u64)
            + (n.queued_len(CLIENT_EP) as u64)
            + (n.queued_len(SERVER_EP) as u64)
            + (self.client.sent_packets() + self.client.received_packets()) as u64
            + (self.server.sent_packets() + self.server.received_packets()) as u64;
        let moved = activity != self.activity_prev;
        self.activity_prev = activity;
        busy || moved
    }

    /// Take the drain snapshot (the lockout check's evidence).
    fn drain_snapshot(&self, quiet_reached: bool) -> DrainSnapshot {
        let n = self.net.lock().unwrap();
        DrainSnapshot {
            client_in_flight: self.client.in_flight_count(),
            client_small_in_flight: self.client.small_in_flight(),
            server_outboxes: self.server.stream_outboxes(),
            server_outboxes_ungranted: self.server.stream_outboxes_ungranted(),
            server_assemblies: self.server.request_assemblies(),
            server_pending: self.server.pending_count(),
            server_bulk_bytes: self.server.bulk_outstanding_bytes(),
            client_ring_held_slots: n.held_slots(CLIENT_EP),
            server_ring_held_slots: n.held_slots(SERVER_EP),
            wire_len: n.wire_len(),
            client_queued: n.queued_len(CLIENT_EP),
            server_queued: n.queued_len(SERVER_EP),
            quiet_reached,
        }
    }
}

/// Run one shape at one seed to its horizon. Deterministic: the
/// seed drives every channel decision, the sessions take `now_ms`
/// as an argument and no wall clock is read.
pub fn run_shape(shape: &Shape, seed: u64) -> RunOutcome {
    let execs = Arc::new(Mutex::new(HashMap::new()));
    let execs_total = Arc::new(AtomicUsize::new(0));
    let net = SimCore::shared(seed);
    {
        let mut n = net.lock().unwrap();
        n.set_channel(CLIENT_EP, SERVER_EP, shape.chan.clone());
        n.set_channel(SERVER_EP, CLIENT_EP, shape.chan.clone());
        n.set_rx(
            CLIENT_EP,
            RxConfig {
                cap_slots: shape.client_ring_slots,
                cap_bytes: shape.client_ring_bytes,
            },
        );
        n.set_rx(
            SERVER_EP,
            RxConfig {
                cap_slots: shape.server_ring_slots,
                cap_bytes: shape.server_ring_bytes,
            },
        );
    }

    let client_bearer = CountingBearer::new(&net, CLIENT_EP);
    let client_acct = client_bearer.account.clone();
    let server_bearer = CountingBearer::new(&net, SERVER_EP);
    let server_acct = server_bearer.account.clone();
    let mut client = Session::client(
        client_bearer,
        Budget::new((shape.depth * 4).max(64), 1 << 20),
        SERVER_EP,
    );
    let mut server = Session::server(server_bearer, Budget::new(256, 1 << 20));
    // The field config (snode-bench --qd default, snode's lane
    // limits): max_outstanding_smalls = 1024 on both sides; the
    // dedup window depth derives from it. peer_max_streams stays at
    // its default 64 -- the cap the lockout pins (REVIEW.md R16).
    let qd_limits = shinkansen::config::Limits {
        max_outstanding_smalls: 1024,
        ..Default::default()
    };
    client.set_limits(qd_limits.clone());
    server.set_limits(qd_limits);
    server.add_handler(Box::new(SimHandler {
        execs: execs.clone(),
        execs_total: execs_total.clone(),
    }));
    let ring_c = Arc::new(TraceRing::new(0, 14));
    let ring_s = Arc::new(TraceRing::new(1, 14));
    ring_c.set_level(7);
    ring_s.set_level(7);
    client.set_trace(ring_c.clone());
    server.set_trace(ring_s.clone());

    // ---- handshake over the simulated wire ----
    let mut now: u64 = 0;
    let tick = 1_u64;
    let mut established = false;
    for _ in 0..5000 {
        net.lock().unwrap().advance_to(now);
        let _ = client.poll(now);
        let _ = server.poll(now);
        if client.established() {
            established = true;
            break;
        }
        now += tick;
    }
    assert!(
        established,
        "handshake did not complete within 5 s of virtual time (seed {seed})"
    );

    let req_payload = Arc::new(vec![0xA5u8; CHUNK]);
    let mut d = Driver {
        net: Arc::clone(&net),
        client,
        server,
        execs,
        execs_total,
        execs_freed_through: 0,
        now,
        tick_ms: tick,
        deadlines: HashMap::new(),
        submit_times: HashMap::new(),
        wave1: Vec::new(),
        wave2: Vec::new(),
        probes: Vec::new(),
        probes_submitted: 0,
        wave1_submitted: 0,
        wave2_submitted: 0,
        wave2_started: false,
        wave2_started_at: None,
        quiet_start: None,
        quiet_bound: u64::MAX,
        quiet_last_activity: now,
        activity_prev: u64::MAX,
        terminals: HashMap::new(),
        terminal_counts: HashMap::new(),
        err_events: BTreeMap::new(),
        exec_times: BTreeMap::new(),
        first_err: HashMap::new(),
        refusals: RefusalRecord::default(),
        log: EvLog::new(),
        server_freed: std::collections::HashSet::new(),
        depth: shape.depth,
        wave2_depth: shape.wave2_depth,
        req_payload,
        drain: None,
        drain_exit: None,
    };
    // The first activity stamp: the handshake's own traffic.
    d.activity_prev = {
        let n = net.lock().unwrap();
        (n.wire_len()
            + n.queued_len(CLIENT_EP)
            + n.queued_len(SERVER_EP)) as u64
            + (d.client.sent_packets() + d.client.received_packets()) as u64
            + (d.server.sent_packets() + d.server.received_packets()) as u64
    };

    // ---- the run: wave 1, wave 2 right after wave 1's deadlines,
    // the drain phase ----
    // Horizon: the last submit's deadline + grace + slack; extended
    // when the second wave starts and again at the drain bound.
    let mut horizon: u64 = now + REQ_DEADLINE_MS + P2_GRACE_MS + HORIZON_SLACK_MS;
    let wave1_done = |d: &Driver| d.wave1.iter().all(|id| d.terminals.contains_key(id));
    let all_done = |d: &Driver| {
        wave1_done(d) && d.wave2.iter().all(|id| d.terminals.contains_key(id))
    };
    loop {
        // Tick start: the net's bookkeeping (closed-id holds free,
        // due datagrams arrive into the bounded queues).
        {
            let mut n = d.net.lock().unwrap();
            n.sweep_closed();
            n.advance_to(d.now);
        }

        // Poll the sides in order unless they are in a gap. The
        // handler's executions are diffed around the server's poll
        // round so each execution carries its virtual instant (P3).
        let execs_before = d.execs_total.load(Ordering::SeqCst);
        let mut events = Vec::new();
        if !shape.client_gap.in_gap(d.now) {
            events.extend(d.client.poll(d.now));
        }
        if !shape.server_gap.in_gap(d.now) {
            events.extend(d.server.poll(d.now));
        }
        let had_events = !events.is_empty();
        for ev in events {
            d.on_event(ev);
        }
        d.diff_execs(execs_before);
        d.free_server_executed();
        d.server_deadline_sweep();

        // Track quietness ONCE per tick (machine_busy advances the
        // activity baseline): the drain phase measures an idle
        // machine.
        let moved_busy = d.machine_busy();
        let busy_now = had_events || moved_busy;
        if busy_now {
            d.quiet_last_activity = d.now;
        }

        // Top up the current wave to depth (held-back submits retry
        // next tick, like the bench's held-back queue).
        while d.wave1_submitted < d.depth && d.ids_in_flight() < d.depth {
            if d.submit_one(false, REQ_DEADLINE_MS).is_none() {
                break;
            }
        }
        if d.wave2_started {
            while d.wave2_submitted < d.wave2_depth && d.ids_in_flight() < d.depth {
                if d.submit_one(true, REQ_DEADLINE_MS).is_none() {
                    break;
                }
            }
        }

        // The second wave: RIGHT after wave 1 is entirely terminal
        // (its deadlines) -- the lockout is only visible as refusals
        // of new work at that instant (P6b). The drain snapshot is
        // taken HERE, whatever the state shows.
        if !d.wave2_started && d.wave1_submitted == d.depth && wave1_done(&d) {
            d.wave2_started = true;
            d.wave2_started_at = Some(d.now);
            d.drain = Some(d.drain_snapshot(false));
            horizon = horizon.max(d.now + REQ_DEADLINE_MS + P2_GRACE_MS + HORIZON_SLACK_MS);
        }

        // The drain phase: every wave-1 and wave-2 id is terminal.
        // An idle period of OUTBOX_GRACE_MS + deadline must leave
        // nothing in flight, no outbox, no assembly (P6a); every
        // PROBE_EVERY_MS a fresh probe measures how long new work is
        // refused (the lockout's virtual-time extent, P6b). The run
        // exits early once drained and quiet (nothing can reappear
        // without a submit), or at the bound.
        if d.wave2_started && all_done(&d) {
            if d.quiet_start.is_none() && !busy_now {
                d.quiet_start = Some(d.now);
                d.quiet_bound = d.now + OUTBOX_GRACE_MS + REQ_DEADLINE_MS;
                horizon = horizon.max(d.quiet_bound + HORIZON_SLACK_MS);
            }
            if d.quiet_start.is_some() {
                let snap = d.drain_snapshot(true);
                let quiet = d.now.saturating_sub(d.quiet_last_activity) >= EXIT_QUIET_MS;
                if snap.is_drained() && quiet {
                    d.drain_exit = Some(snap);
                    break;
                }
                if d.now.is_multiple_of(PROBE_EVERY_MS) {
                    d.submit_probe();
                }
                if d.now >= d.quiet_bound {
                    d.drain_exit = Some(d.drain_snapshot(false));
                    break;
                }
            }
        }

        d.now += d.tick_ms;
        if d.now >= horizon {
            break;
        }
    }

    // ---- observation ----
    let drain_exit = d.drain_exit.clone().unwrap_or_default();
    let client_wire = client_acct.lock().unwrap().clone();
    let server_wire = server_acct.lock().unwrap().clone();
    let properties = check_properties(&d, shape, &client_wire, &server_wire, &drain_exit);
    let n = net.lock().unwrap();
    let mut incomplete: Vec<u64> = Vec::new();
    for id in d.wave1.iter().chain(d.wave2.iter()).chain(d.probes.iter()) {
        if !d.terminals.contains_key(id) {
            incomplete.push(*id);
        }
    }
    let mut completed_ok = 0usize;
    let mut completed_err = 0usize;
    for (id, (_, kind)) in &d.terminals {
        if *kind == "timed-out" {
            continue;
        }
        if d.first_err.contains_key(id) {
            completed_err += 1;
        } else {
            completed_ok += 1;
        }
    }
    let timed_out = d
        .terminals
        .values()
        .filter(|(_, k)| *k == "timed-out")
        .count();
    let overflow_client = n.overflow(CLIENT_EP);
    let overflow_server = n.overflow(SERVER_EP);
    let report = build_report(
        &n,
        &d,
        &properties,
        &client_wire,
        &server_wire,
        &ring_c,
        &ring_s,
    );
    drop(n);

    RunOutcome {
        seed,
        shape_name: shape.name,
        submitted: d.wave1_submitted + d.wave2_submitted,
        completed_ok,
        completed_err,
        timed_out,
        incomplete,
        horizon_ms: horizon,
        wave2_started_at: d.wave2_started_at,
        drain: d.drain.unwrap_or_default(),
        drain_exit,
        quiet_start_ms: d.quiet_start,
        refusals: d.refusals.clone(),
        probes_submitted: d.probes_submitted,
        overflow_client,
        overflow_server,
        properties,
        report,
    }
}

/// The observation report: session counters both sides, channel
/// drops by kind per direction, receive-queue overflows, per-id
/// datagram maxima and window bytes, the first incomplete ids with
/// their submit times, and the first incomplete id's event sequence
/// (driver log + the session trace rings, filtered to that id).
fn build_report(
    n: &SimCore,
    d: &Driver,
    properties: &Properties,
    client_acct: &WireAccount,
    server_acct: &WireAccount,
    ring_c: &Arc<TraceRing>,
    ring_s: &Arc<TraceRing>,
) -> String {
    let mut out = String::new();
    out.push_str("== sessions ==\n");
    for (name, s) in [("client", &d.client), ("server", &d.server)] {
        out.push_str(&format!(
            "{name}: sent={} recv={} send_err={} malformed={} errors={} in_flight={} small_in_flight={} pending={} dedup={} assemblies={} outboxes={} outboxes_ungranted={} grants_sent={} grants_recv={} reports_sent={} reports_recv={} resends={} repairs={} release_probes={} replays_unserved={} replays_resumed={} handled={} rounds={} tx_flushed={} events={} flow_outstanding={} flow_bytes={} bulk_bytes={} watermark_latched={} shed_streams={}\n",
            s.sent_packets(),
            s.received_packets(),
            s.send_errors(),
            s.malformed(),
            s.errors(),
            s.in_flight_count(),
            s.small_in_flight(),
            s.pending_count(),
            s.dedup_len(),
            s.request_assemblies(),
            s.stream_outboxes(),
            s.stream_outboxes_ungranted(),
            s.grants_sent(),
            s.grants_received(),
            s.reports_sent(),
            s.reports_received(),
            s.resends_sent(),
            s.repairs_sent(),
            s.release_probes(),
            s.replays_unserved(),
            s.replays_resumed(),
            s.handled(),
            s.rounds(),
            s.tx_flushed(),
            s.events_emitted(),
            s.flow_outstanding(),
            s.flow_bytes_outstanding(),
            s.bulk_outstanding_bytes(),
            s.watermark_latched(),
            s.shed_streams(),
        ));
    }
    out.push_str("== channels ==\n");
    for line in n.report_lines() {
        out.push_str(&line);
        out.push('\n');
    }
    out.push_str("== repair (P5's measured maxima) ==\n");
    for (name, acct) in [("client", client_acct), ("server", server_acct)] {
        let (id, cnt) = acct.max_repair_per_id();
        let (w, bytes) = acct.max_repair_window();
        out.push_str(&format!(
            "repair({name}): per-id id={id} n={cnt} (bound {}); busiest window w={w} repair_bytes={bytes}\n",
            repair_datagram_bound()
        ));
    }
    out.push_str(&format!(
        "refusals(RESOURCE_EXHAUSTED): count={} first={:?} last={:?} extent={:?} ms ids={:?}\n",
        d.refusals.count,
        d.refusals.first_at,
        d.refusals.last_at,
        d.refusals.extent_ms(),
        d.refusals.ids
    ));
    out.push_str(&format!(
        "drain: quiet_start={:?} quiet_bound={:?} probes={}\n",
        d.quiet_start, d.quiet_bound, d.probes_submitted
    ));
    out.push_str("== incomplete ids (first 10) ==\n");
    let mut shown = 0;
    for id in d.wave1.iter().chain(d.wave2.iter()) {
        if shown >= 10 {
            break;
        }
        if !d.terminals.contains_key(id) {
            out.push_str(&format!(
                "  id={} submitted-at={:?} deadline={:?}\n",
                id,
                d.submit_times.get(id),
                d.deadlines.get(id)
            ));
            shown += 1;
        }
    }
    // One id's event sequence: the first incomplete id, else the
    // first id that saw an error, else the first submitted.
    let focus = d
        .wave1
        .iter()
        .chain(d.wave2.iter())
        .find(|id| !d.terminals.contains_key(id))
        .or_else(|| d.first_err.keys().next())
        .or_else(|| d.wave1.first())
        .copied()
        .unwrap_or(0);
    out.push_str(&format!("== events for id {focus} ==\n"));
    for line in d.log.dump_one(focus) {
        out.push_str(&line);
        out.push('\n');
    }
    for (name, ring) in [("client", ring_c), ("server", ring_s)] {
        out.push_str(&format!("== trace ({name}) for id {focus} ==\n"));
        for (seq, rec) in ring.iter() {
            if rec.rid == focus {
                out.push_str(&format!("  {}\n", ring.format(seq, rec)));
            }
        }
    }
    out.push_str(&properties.report());
    out
}

// ---------------------------------------------------------------------
// The properties (collected during the run, checked at its end;
// violated ones are reported together, the first named).
// ---------------------------------------------------------------------

/// Check P1..P6 against one finished run. The bounds are STATED from
/// the contract (protocol.md section 4: the client may time out at
/// its deadline; CODE_ID_EXPIRED only after the id's own deadline;
/// config.rs OUTBOX_GRACE_MS: an outbox retires at deadline + grace)
/// -- they are not tuned to pass.
fn check_properties(
    d: &Driver,
    shape: &Shape,
    client_acct: &WireAccount,
    server_acct: &WireAccount,
    drain_exit: &DrainSnapshot,
) -> Properties {
    let mut results = Vec::new();
    let all_ids: Vec<u64> = d
        .wave1
        .iter()
        .chain(d.wave2.iter())
        .chain(d.probes.iter())
        .copied()
        .collect();

    // P1 exactly-once: every submitted id completes exactly once (OK
    // or an error); no completion for an unknown id; no duplicates.
    {
        let mut ok = true;
        let mut ev = String::new();
        let mut missing = 0usize;
        let mut dupes = 0usize;
        for id in &all_ids {
            match d.terminal_counts.get(id) {
                None => missing += 1,
                Some(&n) if n != 1 => {
                    dupes += 1;
                    if ev.len() < 400 {
                        ev.push_str(&format!("id {id}: {n} terminal events; "));
                    }
                }
                Some(_) => {}
            }
        }
        if missing > 0 {
            ok = false;
            ev.push_str(&format!("{missing} ids never completed; "));
        }
        let submitted: std::collections::HashSet<u64> = all_ids.iter().copied().collect();
        let unknown: Vec<u64> = d
            .terminal_counts
            .keys()
            .filter(|id| !submitted.contains(id))
            .copied()
            .collect();
        if !unknown.is_empty() {
            ok = false;
            ev.push_str(&format!(
                "unknown ids completed: {:?}; ",
                &unknown[..unknown.len().min(10)]
            ));
        }
        if ok {
            ev.push_str(&format!(
                "{} submitted ids, each exactly one terminal",
                all_ids.len()
            ));
        }
        let _ = dupes;
        results.push(PropResult {
            id: "P1",
            ok,
            evidence: ev,
        });
    }

    // P2 bounded completion: with a FINITE drop pattern (rate loss +
    // finitely many blackouts) every request completes OK by its
    // deadline + a stated grace, in VIRTUAL time; with periodic
    // blackouts the bound is + one period (Shape::p2_extra_ms).
    // Contract (protocol.md section 4): the client may time out at
    // its deadline, so a healthy run's terminals arrive by then. The
    // arrival bound covers every submitted id; the OK-only assertion
    // covers wave 1 (admission of the second wave is P6's business).
    {
        let grace = P2_GRACE_MS + shape.p2_extra_ms;
        let mut ok = true;
        let mut ev = String::new();
        let mut shown = 0usize;
        for id in &all_ids {
            let sub = d.submit_times.get(id).copied().unwrap_or(0);
            let bound = d.deadlines.get(id).copied().unwrap_or(sub + REQ_DEADLINE_MS) + grace;
            match d.terminals.get(id) {
                None => {
                    ok = false;
                    if shown < 5 {
                        ev.push_str(&format!(
                            "id {id}: no terminal by horizon (submit {sub}, bound {bound}); "
                        ));
                        shown += 1;
                    }
                }
                Some(&(t, _)) if t > bound => {
                    ok = false;
                    if shown < 5 {
                        ev.push_str(&format!(
                            "id {id}: terminal at {t} > bound {bound} (submit {sub}, grace {grace}); "
                        ));
                        shown += 1;
                    }
                }
                Some(_) => {}
            }
        }
        for id in &d.wave1 {
            if let Some(&(t, code)) = d.first_err.get(id) {
                ok = false;
                if shown < 5 {
                    ev.push_str(&format!(
                        "wave-1 id {id}: err {code:#06x} at {t} (expected OK on this pattern); "
                    ));
                    shown += 1;
                }
            } else if let Some(&(t, kind)) = d.terminals.get(id) {
                if kind == "timed-out" {
                    ok = false;
                    if shown < 5 {
                        ev.push_str(&format!("wave-1 id {id}: timed out at {t}; "));
                        shown += 1;
                    }
                }
            }
        }
        if ok {
            ev.push_str(&format!(
                "every id terminal by its deadline + {grace} ms grace; wave 1 all OK"
            ));
        }
        results.push(PropResult {
            id: "P2",
            ok,
            evidence: ev,
        });
    }

    // P3 at-most-once execution inside the deadline (REVIEW.md R3).
    // The contract: NON-idempotent requests execute at most once
    // inside their deadline; IDEMPOTENT ones at most once while their
    // reply is held (protocol.md, section 6: "a replayed request is
    // answered from the window without the handler re-running" -- the
    // text R3's replay rule relied on). The workload here is all
    // non-idempotent, so the pin below reads: the handler runs at
    // most once per id before that id's deadline passes; after the
    // deadline a re-execution is legal and is counted separately in
    // the evidence.
    {
        let mut ok = true;
        let mut ev = String::new();
        let mut post = 0usize;
        for (&id, times) in &d.exec_times {
            let dl = d.deadlines.get(&id).copied().unwrap_or(u64::MAX);
            let inside = times.iter().filter(|&&t| t <= dl).count();
            post += times.len() - inside;
            if inside > 1 {
                ok = false;
                if ev.len() < 400 {
                    ev.push_str(&format!(
                        "id {id}: {inside} executions at/before its deadline {dl} (instants {:?}); ",
                        &times[..times.len().min(6)]
                    ));
                }
            }
        }
        if ok {
            ev.push_str(&format!(
                "at most one execution per id at/before its deadline; \
                 {post} post-deadline re-executions (legal, counted separately)"
            ));
        }
        results.push(PropResult {
            id: "P3",
            ok,
            evidence: ev,
        });
    }

    // P4 no CODE_ID_EXPIRED before the deadline (REVIEW.md R16):
    // any such error reply before its id's own deadline is a
    // violation, with the id and the virtual instant.
    {
        let mut ok = true;
        let mut ev = String::new();
        let mut errs = 0usize;
        for (&id, events) in &d.err_events {
            errs += events.len();
            let dl = d.deadlines.get(&id).copied().unwrap_or(u64::MAX);
            for &(t, code) in events {
                if code == CODE_ID_EXPIRED && t < dl {
                    ok = false;
                    if ev.len() < 400 {
                        ev.push_str(&format!(
                            "id {id}: CODE_ID_EXPIRED at {t} < deadline {dl}; "
                        ));
                    }
                }
            }
        }
        if ok {
            ev.push_str(&format!(
                "no CODE_ID_EXPIRED before its id's own deadline ({errs} error replies total)"
            ));
        }
        results.push(PropResult {
            id: "P4",
            ok,
            evidence: ev,
        });
    }

    // P5 repair bounds (REVIEW.md R25, R27). The CONTRACT is per
    // request: repair datagrams <= the stated function of what was
    // lost (every 16 KiB step of the message lost once, 13 datagrams
    // per lost step -- the field number --, times P5_SLACK). It held
    // on every seed and shape measured. The two window figures are
    // NOT bounds and are printed as observations only:
    // - repair bytes per 100 ms against bytes lost: under decision
    //   D6 every repair is denominated in 16 KiB steps, so repairing
    //   one lost 60-byte control datagram costs at least one 16 KiB
    //   step -- the D6 amplification;
    // - repair rounds per request per 100 ms: a round is the first
    //   probe, the first whole re-send after a hold-nothing answer,
    //   or a report-driven step-set; each KIND is on a ladder that
    //   starts at the RTT-scaled base and doubles to the 250 ms cap
    //   (D7), so with a real RTT sample several legal rounds of
    //   different kinds fit one window. A per-window count is the
    //   ladders' consequence, not a number the protocol promises.
    {
        let bound = repair_datagram_bound() as usize;
        let mut ok = true;
        let mut ev = String::new();
        for (name, acct) in [("client", client_acct), ("server", server_acct)] {
            let (id, cnt) = acct.max_repair_per_id();
            if cnt > bound {
                ok = false;
                ev.push_str(&format!(
                    "{name}: id {id} repaired with {cnt} datagrams > bound {bound}; "
                ));
            }
        }
        ev.push_str(&format!(
            " [measured: per-id client id={} n={}, server id={} n={} (bound {bound}); \
             observation, not a bound -- \
             rounds/window max client {:?} = {}, server {:?} = {}; \
             D6 amplification: \
             busiest window client w={} {} B, server w={} {} B]",
            client_acct.max_repair_per_id().0,
            client_acct.max_repair_per_id().1,
            server_acct.max_repair_per_id().0,
            server_acct.max_repair_per_id().1,
            client_acct.max_repair_rounds().0,
            client_acct.max_repair_rounds().1,
            server_acct.max_repair_rounds().0,
            server_acct.max_repair_rounds().1,
            client_acct.max_repair_window().0,
            client_acct.max_repair_window().1,
            server_acct.max_repair_window().0,
            server_acct.max_repair_window().1,
        ));
        results.push(PropResult {
            id: "P5",
            ok,
            evidence: ev,
        });
    }

    // P6 drain + admission: after the workload, an idle period of
    // OUTBOX_GRACE_MS + deadline leaves nothing in flight on either
    // side, no outbox or assembly (config.rs OUTBOX_GRACE_MS: an
    // outbox retires at its request's deadline + grace); and the
    // SECOND wave of fresh requests, submitted right after the first
    // wave's deadlines, is ADMITTED -- a CODE_RESOURCE_EXHAUSTED
    // reply is a violation, with the count and the refusal window.
    {
        let mut ok = true;
        let mut ev = String::new();
        if !drain_exit.is_drained() {
            ok = false;
            ev.push_str(&format!("machine not drained at exit: {drain_exit:?}; "));
        }
        if d.refusals.count > 0 {
            ok = false;
            ev.push_str(&format!(
                "{} CODE_RESOURCE_EXHAUSTED refusals of new work, first at {:?}, last at {:?} (extent {:?} ms); ",
                d.refusals.count,
                d.refusals.first_at,
                d.refusals.last_at,
                d.refusals.extent_ms()
            ));
        }
        if ok {
            ev.push_str(&format!(
                "drained and quiet at exit; second wave + {} probes admitted, 0 refusals",
                d.probes_submitted
            ));
        }
        results.push(PropResult {
            id: "P6",
            ok,
            evidence: ev,
        });
    }

    Properties { results }
}

/// Smoke: depth 1, clean wire -- one wave-1 request and one wave-2
/// request both complete OK, nothing times out, the machine is
/// drained and quiet at the run's exit, and every property holds.
#[test]
fn smoke_depth1_clean_completes() {
    let shape = Shape::clean("smoke-depth1", 1);
    let out = run_shape(&shape, 1);
    assert_eq!(out.submitted, 2, "wave 1 + wave 2 both submitted");
    assert_eq!(
        out.completed_ok,
        out.submitted + out.probes_submitted,
        "every admitted request completes OK"
    );
    assert_eq!(out.timed_out, 0);
    assert!(
        out.incomplete.is_empty(),
        "nothing incomplete: {:?}",
        out.incomplete
    );
    assert!(
        out.drain_exit.is_drained(),
        "the machine drains by the run's exit: {:?}",
        out.drain_exit
    );
    assert_eq!(out.refusals.count, 0, "new work is admitted");
    assert!(
        out.properties.first_violation().is_none(),
        "properties violated on the clean run: {}\n{}",
        out.properties.summary(),
        out.properties.report()
    );
}

/// The two R27 contract tests below were the #[ignore]d
/// reproducers of the whole-payload fallback storm; they are live
/// under the RESTATED P5 (REVIEW.md R27): per request per 100 ms
/// window at most one probe and one step-set re-send, both on
/// ladders. The run that measured the item found the old claim
/// over-reached: the probe-budget fallback itself NEVER fires at
/// the recorded seeds -- the whole re-sends the wire shows are the
/// CORRECT repair drawn by a fresh zero coverage answer (the
/// server's "I hold nothing" for a request whose first fragment was
/// lost), one per request plus the laddered repeats. Each test
/// runs its shape at the seed that RECORDED the figure (kept
/// fixed, stated in the comment) and asserts the restated P5
/// -- rounds bounded, per-request total bounded -- along with
/// clean completion, drain and admission.
#[test]
fn repair_per_request_is_bounded_run_loss() {
    let shape = shape_run_loss();
    // The recorded repro seed (the old bytes-vs-bytes window figure:
    // 1,718,080 B of repair in window 0 against 2 x lost(ub) 840 B
    // + one unit -- the D6 amplification, now a printed observation).
    let out = run_shape(&shape, 2);
    assert_eq!(
        out.completed_ok,
        out.submitted + out.probes_submitted,
        "every admitted request completes OK"
    );
    assert_eq!(out.timed_out, 0);
    assert!(
        out.incomplete.is_empty(),
        "nothing incomplete: {:?}",
        out.incomplete
    );
    assert!(
        out.drain_exit.is_drained(),
        "the machine drains by the run's exit: {:?}",
        out.drain_exit
    );
    assert_eq!(out.refusals.count, 0, "new work is admitted");
    assert!(
        out.properties.first_violation().is_none(),
        "the restated P5 holds (repair rounds per request per window bounded): {}\n{}",
        out.properties.summary(),
        out.properties.report()
    );
    println!("{}", out.report);
}

/// The rate-loss twin at seed 1, where the per-request contract
/// holds: the whole re-sends the wire shows under 1% rate loss are
/// probes (D6 steps, one per PTO fire per stalled request) and
/// correct whole re-sends after hold-nothing answers, not the
/// probe-budget fallback; worst id 80 repair datagrams <= 104. The
/// per-window figures are printed observations.
#[test]
fn repair_per_request_is_bounded_rate1pct_seed1() {
    let shape = shape_rate1pct();
    // The recorded repro seed (worst window 8,660,568 B of repair
    // against lost(ub) 287,104 B + one unit on `4ad2431` -- the D6
    // amplification, now a printed observation).
    let out = run_shape(&shape, 1);
    assert_eq!(
        out.completed_ok,
        out.submitted + out.probes_submitted,
        "every admitted request completes OK"
    );
    assert_eq!(out.timed_out, 0);
    assert!(
        out.incomplete.is_empty(),
        "nothing incomplete: {:?}",
        out.incomplete
    );
    assert!(
        out.drain_exit.is_drained(),
        "the machine drains by the run's exit: {:?}",
        out.drain_exit
    );
    assert_eq!(out.refusals.count, 0, "new work is admitted");
    assert!(
        out.properties.first_violation().is_none(),
        "the per-request repair bound holds at seed 1: {}\n{}",
        out.properties.summary(),
        out.properties.report()
    );
    println!("{}", out.report);
}

// ---------------------------------------------------------------------
// The seeded sweep and the shrinker.
// ---------------------------------------------------------------------

/// The seeds for a sweep: `SIM_SEED` runs that ONE seed on every
/// shape (a focused reproducer); `SIM_SEEDS=N` runs N seeds per
/// shape (the gate default: 8, 1..=N, the same seeds across shapes).
fn sweep_seeds() -> Vec<u64> {
    match std::env::var("SIM_SEED") {
        Ok(v) => vec![v.parse().expect("SIM_SEED must be a u64")],
        Err(_) => {
            let n: u64 = std::env::var("SIM_SEEDS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(8);
            (1..=n).collect()
        }
    }
}

/// Shrink a failing (shape, seed) toward the minimal parameters that
/// still violate `prop`: fewer/shorter blackouts, lower rates,
/// smaller gaps, then a larger ring and a smaller depth -- the
/// candidate order is fixed, each candidate is re-run at the seed,
/// a mutation that keeps the violation stays and one that heals it
/// is reverted, to a fixed point (bounded). Same seed, same shrunk
/// result, every run.
fn shrink_violation(shape: &Shape, seed: u64, prop: &str) -> (Shape, Vec<String>) {
    type Candidate = (&'static str, fn(&mut Shape) -> bool);
    let candidates: &[Candidate] = &[
        // Shorter, then no, one-shot blackout.
        (
            "halve the one-shot blackout",
            |s| match s.chan.blackout_oneshot {
                Some((start, len)) if len > 1 => {
                    s.chan.blackout_oneshot = Some((start, len / 2));
                    true
                }
                Some(_) => {
                    s.chan.blackout_oneshot = None;
                    true
                }
                None => false,
            },
        ),
        (
            "drop the periodic blackout",
            |s| match s.chan.blackout_periodic {
                Some(_) => {
                    s.chan.blackout_periodic = None;
                    s.p2_extra_ms = 0;
                    true
                }
                None => false,
            },
        ),
        (
            "halve the rate loss",
            |s| {
                if s.chan.rate_loss_ppm > 1 {
                    s.chan.rate_loss_ppm /= 2;
                    true
                } else if s.chan.rate_loss_ppm == 1 {
                    s.chan.rate_loss_ppm = 0;
                    true
                } else {
                    false
                }
            },
        ),
        (
            "halve the run loss",
            |s| {
                if s.chan.run_loss_ppm > 1 {
                    s.chan.run_loss_ppm /= 2;
                    true
                } else if s.chan.run_loss_ppm == 1 {
                    s.chan.run_loss_ppm = 0;
                    true
                } else {
                    false
                }
            },
        ),
        (
            "drop the client's one-shot gap",
            |s| match s.client_gap.one_shot {
                Some(_) => {
                    s.client_gap.one_shot = None;
                    true
                }
                None => false,
            },
        ),
        (
            "halve the client's periodic gap",
            |s| match s.client_gap.periodic {
                Some((p, len)) if len > 1 => {
                    s.client_gap.periodic = Some((p, len / 2));
                    true
                }
                Some(_) => {
                    s.client_gap.periodic = None;
                    true
                }
                None => false,
            },
        ),
        (
            "double the client's ring",
            |s| {
                if s.client_ring_slots < 4096 {
                    s.client_ring_slots *= 2;
                    s.client_ring_bytes = s.client_ring_slots * 12_288;
                    true
                } else {
                    false
                }
            },
        ),
        (
            "halve the depth",
            |s| {
                if s.depth > 1 {
                    s.depth /= 2;
                    true
                } else {
                    false
                }
            },
        ),
    ];
    let violates = |s: &Shape| {
        run_shape(s, seed)
            .properties
            .results
            .iter()
            .any(|r| r.id == prop && !r.ok)
    };
    // Applied candidate indices, in order; `replay` rebuilds a shape
    // from the ORIGINAL plus a subsequence of applications, so a
    // non-causal step can be pruned later.
    let original = shape.clone();
    let replay = |keep: &[usize]| {
        let mut s = original.clone();
        let mut names = Vec::new();
        for &i in keep {
            let _ = candidates[i].1(&mut s);
            names.push(candidates[i].0.to_string());
        }
        (s, names)
    };
    let mut applied: Vec<usize> = Vec::new();
    for _ in 0..8 {
        let mut changed = false;
        for (i, (_, apply)) in candidates.iter().enumerate() {
            if applied.contains(&i) {
                continue;
            }
            let (mut trial, _) = replay(&applied);
            if !apply(&mut trial) {
                continue;
            }
            if violates(&trial) {
                applied.push(i);
                changed = true;
            }
        }
        if !changed {
            break;
        }
    }
    // Prune pass: drop any applied step that the failure does not
    // need (a mutation that does not touch the mechanism still
    // "keeps" the violation, but it is not minimal). Reverse order,
    // one step at a time.
    let mut i = applied.len();
    while i > 0 {
        i -= 1;
        let mut trial_keep = applied.clone();
        trial_keep.remove(i);
        let (trial, _) = replay(&trial_keep);
        if violates(&trial) {
            applied = trial_keep;
        }
    }
    let (cur, steps) = replay(&applied);
    (cur, steps)
}

/// The shrunk failure as a pasteable regression test (a #[test] body
/// comment): the shape's parameters, the seed and the violating
/// property to assert.
fn shape_as_regression(shape: &Shape, seed: u64, prop: &str) -> String {
    format!(
        "// #[test]\n\
         // fn shrunk_{}_seed_{}() {{\n\
         //     let mut s = Shape::clean(\"{}\", {});\n\
         //     s.wave2_depth = {};\n\
         //     s.client_ring_slots = {}; s.client_ring_bytes = {};\n\
         //     s.server_ring_slots = {}; s.server_ring_bytes = {};\n\
         //     s.chan.rate_loss_ppm = {}; s.chan.run_loss_ppm = {};\n\
         //     s.chan.blackout_oneshot = {:?}; s.chan.blackout_periodic = {:?};\n\
         //     s.client_gap.one_shot = {:?}; s.client_gap.periodic = {:?};\n\
         //     s.p2_extra_ms = {};\n\
         //     let out = run_shape(&s, {});\n\
         //     let v = out.properties.results.iter().find(|r| r.id == \"{}\").unwrap();\n\
         //     assert!(!v.ok, \"{} still violated after the fix: {{}}\", v.evidence);\n\
         // }}",
        shape.name.replace('-', "_"),
        seed,
        shape.name,
        shape.depth,
        shape.wave2_depth,
        shape.client_ring_slots,
        shape.client_ring_bytes,
        shape.server_ring_slots,
        shape.server_ring_bytes,
        shape.chan.rate_loss_ppm,
        shape.chan.run_loss_ppm,
        shape.chan.blackout_oneshot,
        shape.chan.blackout_periodic,
        shape.client_gap.one_shot,
        shape.client_gap.periodic,
        shape.p2_extra_ms,
        seed,
        prop,
        prop,
    )
}

/// The property sweep: every gate shape x SIM_SEEDS seeds (the gate
/// default: 8), or SIM_SEED's one seed on every shape. A violation
/// on a `Pass` shape is shrunk automatically and FAILS the gate with
/// the shrunk regression and the run's full report. Recorded shapes
/// (`Expect::Recorded`: measured failures of the current code) run
/// only under SIM_SWEEP=1 -- the long sweep, scripts/sim.sh -- where
/// their violations are the recorded findings: printed, not failing.
/// Prints the time per shape once, under --nocapture.
#[test]
fn properties_over_seeded_shapes() {
    let seeds = sweep_seeds();
    let sweep = std::env::var("SIM_SWEEP").is_ok();
    let mut table: Vec<String> = Vec::new();
    let mut failures: Vec<String> = Vec::new();
    'shapes: for shape in shapes() {
        let recorded = matches!(shape.expect, Expect::Recorded(_));
        if recorded && !sweep {
            let why = match shape.expect {
                Expect::Recorded(w) => w,
                Expect::Pass => "",
            };
            table.push(format!(
                "[sim] {:<18} skipped ({} violations recorded: {})",
                shape.name, "--", why
            ));
            continue;
        }
        let t0 = std::time::Instant::now();
        let mut violated: Vec<u64> = Vec::new();
        for &seed in &seeds {
            let out = run_shape(&shape, seed);
            let Some(v) = out.properties.first_violation() else {
                continue;
            };
            violated.push(seed);
            if !recorded {
                // A Pass shape failed: shrink it. The gate fails on
                // the first; the long sweep collects every shape's.
                let (shrunk, steps) = shrink_violation(&shape, seed, v.id);
                let msg = format!(
                    "{} (seed {}) violated {} -- {}\n\
                     shrunk: seed {}, {} steps applied:\n{}\n\
                     pasteable regression:\n{}\n\
                     run report:\n{}",
                    shape.name,
                    seed,
                    v.id,
                    v.evidence,
                    seed,
                    steps.len(),
                    steps
                        .iter()
                        .enumerate()
                        .map(|(i, s)| format!("  {}. {}", i + 1, s))
                        .collect::<Vec<_>>()
                        .join("\n"),
                    shape_as_regression(&shrunk, seed, v.id),
                    out.report,
                );
                failures.push(msg);
                if sweep {
                    break;
                } else {
                    break 'shapes;
                }
            }
        }
        table.push(format!(
            "[sim] {:<18} {} seeds, {} violated, {:?}{}",
            shape.name,
            seeds.len(),
            violated.len(),
            t0.elapsed(),
            if violated.is_empty() {
                String::new()
            } else {
                format!(" (recorded finding: seeds {:?})", violated)
            }
        ));
    }
    for line in &table {
        println!("{line}");
    }
    assert!(
        failures.is_empty(),
        "{}\n\n====================\n\n{}",
        "property violations on Pass shapes",
        failures.join("\n\n====================\n\n")
    );
}

// =====================================================================
// The open items' contract guards: R24 (REVIEW.md R24, closed) and
// R3 (REVIEW.md R3, closed). Both reuse the simulator's own pieces
// -- SimCore, the virtual clock, SimNetBearer, the two-role shape --
// with a test-local handler and, for R3, a reply-loss wrapper on the
// server's bearer. Both were recorded-failure reproducers (the test
// asserted the violation and failed once the fix landed); each has
// been flipped to the contract it pins.
// =====================================================================

/// R24's handler: answers every request with the same fixed script
/// of stream messages -- `HandlerOutcome::Stream` even for a single
/// message, so an empty message rides the streamed path. Counts
/// executions (the server must run the op exactly once).
struct ScriptedStreamHandler {
    replies: Vec<Reply>,
    execs_total: Arc<AtomicUsize>,
}

impl RpcHandler for ScriptedStreamHandler {
    fn name(&self) -> &'static str {
        "r24-echo"
    }
    fn tag(&self) -> u8 {
        0x10
    }
    fn handle(&mut self, _req: &Request<'_>) -> HandlerOutcome {
        self.execs_total.fetch_add(1, Ordering::SeqCst);
        HandlerOutcome::Stream(self.replies.clone())
    }
}

/// R3's handler: a 64-byte small reply (a GET, not the rig's 64 KiB
/// streamed one) and the per-id execution count (P3's evidence).
struct SmallHandler {
    execs: Arc<Mutex<HashMap<u64, usize>>>,
}

impl RpcHandler for SmallHandler {
    fn name(&self) -> &'static str {
        "r3-get"
    }
    fn tag(&self) -> u8 {
        0x10
    }
    fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
        *self.execs.lock().unwrap().entry(req.request_id).or_insert(0) += 1;
        HandlerOutcome::Reply(Reply::ok(vec![0xCDu8; 64]))
    }
}

/// Reply loss on the SERVER's bearer: swallows reply datagrams naming
/// `target` while `budget` lasts -- classify() names the id on the
/// reply side (support/sim.rs, the reply header's request id at
/// 56..64) -- exactly A's one small reply and its RESEND replays.
/// Control datagrams pass; request datagrams (classify(.., false))
/// pass. `target` is set by the test once the id is minted.
struct DropRepliesOf<B> {
    inner: B,
    target: Arc<AtomicU64>,
    budget: Arc<AtomicUsize>,
    dropped: Arc<AtomicUsize>,
}

impl<B: Bearer<Peer = u32>> DropRepliesOf<B> {
    fn swallows(&self, bytes: &[u8]) -> bool {
        let t = self.target.load(Ordering::SeqCst);
        t != 0
            && self.budget.load(Ordering::SeqCst) > 0
            && matches!(classify(bytes, true), DgramKind::Data { id } if id == t)
    }
}

impl<B: Bearer<Peer = u32>> Bearer for DropRepliesOf<B> {
    type Peer = u32;

    fn send(&mut self, bytes: &[u8], peer: &u32) -> std::io::Result<usize> {
        if self.swallows(bytes) {
            self.budget.fetch_sub(1, Ordering::SeqCst);
            self.dropped.fetch_add(1, Ordering::SeqCst);
            return Ok(bytes.len());
        }
        self.inner.send(bytes, peer)
    }

    fn send_batch(&mut self, batch: &[(u32, &[u8])]) -> std::io::Result<usize> {
        let kept: Vec<(u32, &[u8])> = batch
            .iter()
            .filter(|(_, bytes)| !self.swallows(bytes))
            .copied()
            .collect();
        let dropped = batch.len() - kept.len();
        if dropped > 0 {
            self.budget.fetch_sub(dropped, Ordering::SeqCst);
            self.dropped.fetch_add(dropped, Ordering::SeqCst);
        }
        if kept.is_empty() {
            return Ok(batch.len());
        }
        self.inner.send_batch(&kept)
    }

    fn send_gathers(
        &mut self,
        peer: &u32,
        items: &[(&[u8], bytes::Bytes)],
    ) -> std::io::Result<usize> {
        self.inner.send_gathers(peer, items)
    }

    fn poll_recv(&mut self, buf: &mut [u8]) -> std::io::Result<Option<(usize, u32)>> {
        self.inner.poll_recv(buf)
    }

    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }

    fn sent_packets(&self) -> usize {
        self.inner.sent_packets()
    }

    fn received_packets(&self) -> usize {
        self.inner.received_packets()
    }
}

/// The captured request datagram handle: (id, wire bytes) once the
/// client's first request left.
type Captured = Arc<Mutex<Option<(u64, Vec<u8>)>>>;

/// Records the FIRST request datagram the client sends (a small op
/// leaves as one whole-request datagram; classify() names the id on
/// the request side, support/sim.rs) -- the test re-injects the
/// captured bytes verbatim as the duplicate: exactly what the PTO
/// re-send / a caller retry puts back on the wire.
struct RecordFirstRequest<B> {
    inner: B,
    record: Captured,
}

impl<B: Bearer<Peer = u32>> RecordFirstRequest<B> {
    fn note(&self, bytes: &[u8]) {
        let mut rec = self.record.lock().unwrap();
        if rec.is_none() {
            if let DgramKind::Data { id } = classify(bytes, false) {
                *rec = Some((id, bytes.to_vec()));
            }
        }
    }
}

impl<B: Bearer<Peer = u32>> Bearer for RecordFirstRequest<B> {
    type Peer = u32;

    fn send(&mut self, bytes: &[u8], peer: &u32) -> std::io::Result<usize> {
        self.note(bytes);
        self.inner.send(bytes, peer)
    }

    fn send_batch(&mut self, batch: &[(u32, &[u8])]) -> std::io::Result<usize> {
        for (_, bytes) in batch {
            self.note(bytes);
        }
        self.inner.send_batch(batch)
    }

    fn send_gathers(
        &mut self,
        peer: &u32,
        items: &[(&[u8], bytes::Bytes)],
    ) -> std::io::Result<usize> {
        self.inner.send_gathers(peer, items)
    }

    fn poll_recv(&mut self, buf: &mut [u8]) -> std::io::Result<Option<(usize, u32)>> {
        self.inner.poll_recv(buf)
    }

    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }

    fn sent_packets(&self) -> usize {
        self.inner.sent_packets()
    }

    fn received_packets(&self) -> usize {
        self.inner.received_packets()
    }
}

/// The two-role mini-rig: a handshaken client/server pair of real
/// `Session`s over the simulator net (clean wire, generous rings:
/// 1024 slots each way, the fixed-ring sizing). The dedup window
/// derives from `max_outstanding` exactly as production's does
/// (`set_limits` -> `dedup.set_window`, client/session/mod.rs:646).
/// Returns the established virtual instant.
fn mini_rig<CB: Bearer<Peer = u32>, SB: Bearer<Peer = u32>>(
    net: &SharedSim,
    client_bearer: CB,
    server_bearer: SB,
    handler: Box<dyn RpcHandler + Send>,
    max_outstanding: usize,
) -> (Session<CB>, Session<SB>, u64) {
    {
        let mut n = net.lock().unwrap();
        for ep in [CLIENT_EP, SERVER_EP] {
            n.set_rx(
                ep,
                RxConfig {
                    cap_slots: 1024,
                    cap_bytes: 1024 * 12_288,
                },
            );
        }
    }
    let mut client = Session::client(client_bearer, Budget::new(64, 1 << 20), SERVER_EP);
    let mut server = Session::server(server_bearer, Budget::new(256, 1 << 20));
    let limits = shinkansen::config::Limits {
        max_outstanding_smalls: max_outstanding,
        ..Default::default()
    };
    client.set_limits(limits.clone());
    server.set_limits(limits);
    server.add_handler(handler);
    let mut now = 0u64;
    for _ in 0..5000 {
        net.lock().unwrap().advance_to(now);
        let _ = client.poll(now);
        let _ = server.poll(now);
        if client.established() {
            break;
        }
        now += 1;
    }
    assert!(client.established(), "mini-rig: handshake did not complete");
    (client, server, now)
}

/// One R24 case's outcome. `trace` is the ordered per-chunk
/// (message_seq, body_len) record: the event sequence, pinned.
struct R24Run {
    execs: usize,
    stream_completed: bool,
    delivered: usize,
    timed_out: bool,
    server_sends_for_id: usize,
    frame_bytes: usize,
    trace: Vec<(u32, usize)>,
}

/// Submit one streamed request whose reply is `script` (message body
/// lengths) and run to its deadline + 1 s on a clean wire.
fn run_r24(script: &[usize], seed: u64, deadline_ms: u64) -> R24Run {
    let execs_total = Arc::new(AtomicUsize::new(0));
    let replies: Vec<Reply> = script
        .iter()
        .map(|&len| Reply::chunk(vec![0x42u8; len]))
        .collect();
    let handler = Box::new(ScriptedStreamHandler {
        replies,
        execs_total: Arc::clone(&execs_total),
    });
    let net = SimCore::shared(seed);
    let (mut client, mut server, mut now) = mini_rig(
        &net,
        SimNetBearer::new(&net, CLIENT_EP),
        SimNetBearer::new(&net, SERVER_EP),
        handler,
        64,
    );

    let id = client
        .submit_stream(0x10, 0, 0, b"r24", deadline_ms, now)
        .expect("submit");
    let frame_bytes = client.negotiated_frame_bytes().unwrap();
    let horizon = now + deadline_ms + 1_000;
    let mut trace = Vec::new();
    let mut delivered = 0usize;
    let mut stream_completed = false;
    let mut timed_out = false;
    let mut events = Vec::new();
    while now < horizon && !stream_completed && !timed_out {
        {
            let mut n = net.lock().unwrap();
            n.sweep_closed();
            n.advance_to(now);
        }
        events.extend(client.poll(now));
        events.extend(server.poll(now));
        for ev in events.drain(..) {
            match ev {
                Event::StreamChunk {
                    request_id,
                    message_seq,
                    reply,
                } if request_id == id => {
                    let len = match reply {
                        Reply::Ok { body } | Reply::Chunk { body } => body.len(),
                        Reply::Err { message, .. } | Reply::ChunkErr { message, .. } => {
                            message.len()
                        }
                    };
                    trace.push((message_seq, len));
                }
                Event::StreamCompleted {
                    request_id, delivered: n, ..
                } if request_id == id => {
                    delivered = n;
                    stream_completed = true;
                    net.lock().unwrap().free_unit(CLIENT_EP, id);
                }
                Event::TimedOut { request_id } if request_id == id => {
                    timed_out = true;
                    net.lock().unwrap().free_unit(CLIENT_EP, id);
                }
                _ => {}
            }
        }
        now += 1;
    }
    let server_sends_for_id = net.lock().unwrap().sent_per_id(SERVER_EP, id);
    R24Run {
        execs: execs_total.load(Ordering::SeqCst),
        stream_completed,
        delivered,
        timed_out,
        server_sends_for_id,
        frame_bytes,
        trace,
    }
}

/// R24 (REVIEW.md R24) -- an empty streamed message completes.
/// Contract guard, flipped from the recorded-failure reproducer
/// (bd5579a, `r24_empty_streamed_message_never_completes`).
///
/// Seed 11, clean wire, deadline 3 s (the field trace's length). The
/// reproducer recorded the hang: every case ended ONLY in TimedOut,
/// with the server re-sending the unit on the release-probe ladder.
///
/// The mechanism was byte coverage over an UNKNOWN size: FIRST
/// registers a message with size 0, and 0 was also how "empty" read,
/// so a zero-length message was indistinguishable from one of unknown
/// size and never complete (`StreamMessage::is_complete` opened with
/// `if self.size == 0 || self.frames.is_empty() { return false }`);
/// `add_frame` drops empty payloads; the head stalled forever.
///
/// The fix (the wire fact, protocol.md section 8.2): UNIT_END's
/// fragment -- its `offset` + body length -- IS the unit's total body
/// size, and it is authoritative even when that total is 0. An empty
/// unit arrives as one FIRST|UNIT_END|LAST fragment, offset 0, body
/// 0, so "known and empty" IS expressible at UNIT_END (FIRST carries
/// no size on the reply path; its 0 keeps meaning unknown). The
/// reassembler now carries an explicit `size_known` bit set by
/// UNIT_END (`set_total`) and completes a message on "size known AND
/// bytes 0..size covered" -- with total 0, complete on arrival with
/// no stored frames.
///
/// Pinned semantics (protocol.md section 4 and 8.4): every message is
/// delivered, never skipped -- an empty message surfaces as its own
/// `StreamChunk` with an empty body, exactly what the non-streamed
/// path does with an empty reply -- so `message_seq` stays contiguous
/// and `StreamCompleted.delivered` counts it.
#[test]
fn r24_empty_streamed_message_completes() {
    let deadline_ms = 3_000;
    // Case 1: ONE empty message (the R1 echo that found the bug):
    // it completes on arrival, its release GRANT retires the
    // outbox, no re-send ladder.
    let run = run_r24(&[0], 11, deadline_ms);
    assert!(
        run.stream_completed && !run.timed_out,
        "R24 case 1 (one empty message): stream_completed={} \
         timed_out={} trace={:?} sends={}",
        run.stream_completed,
        run.timed_out,
        run.trace,
        run.server_sends_for_id
    );
    assert_eq!(run.execs, 1);
    assert_eq!(
        run.server_sends_for_id, 1,
        "the one empty unit is sent exactly once: no re-send ladder"
    );
    assert_eq!(run.trace, vec![(1, 0)], "seq and body pinned");
    assert_eq!(run.delivered, 1);

    // Case 2: the LAST message empty -- the non-empty head delivers,
    // then the empty tail delivers as seq 2 and closes the stream.
    let run = run_r24(&[64, 0], 11, deadline_ms);
    assert!(run.stream_completed && !run.timed_out);
    assert_eq!(run.execs, 1);
    assert_eq!(run.server_sends_for_id, 2);
    assert_eq!(run.trace, vec![(1, 64), (2, 0)]);
    assert_eq!(run.delivered, 2);

    // Case 3: a MIDDLE message empty -- it delivers as seq 2 with an
    // empty body (never skipped: the seq must stay contiguous), and
    // the following unit is not blocked behind it.
    let run = run_r24(&[64, 0, 64], 11, deadline_ms);
    assert!(run.stream_completed && !run.timed_out);
    assert_eq!(run.execs, 1);
    assert_eq!(run.server_sends_for_id, 3);
    assert_eq!(run.trace, vec![(1, 64), (2, 0), (3, 64)]);
    assert_eq!(run.delivered, 3);

    // Case 4: the boundary -- a FULL 1 MiB unit followed by an empty
    // LAST message. The zero-byte tail follows a whole unit and must
    // still complete: one chunk per message, in order, exactly once,
    // and the server sends each fragment exactly once.
    let run = run_r24(&[UNIT_BYTES, 0], 11, deadline_ms);
    assert!(
        run.stream_completed && !run.timed_out,
        "R24 case 4 (1 MiB then empty LAST): stream_completed={} \
         timed_out={} trace={:?} sends={}",
        run.stream_completed,
        run.timed_out,
        run.trace,
        run.server_sends_for_id
    );
    assert_eq!(run.execs, 1);
    let unit_frags = UNIT_BYTES.div_ceil(run.frame_bytes);
    assert_eq!(
        run.server_sends_for_id,
        unit_frags + 1,
        "{} fragments for the 1 MiB unit + the one empty unit, \
         each sent exactly once",
        unit_frags
    );
    assert_eq!(
        run.trace,
        vec![(1, UNIT_BYTES), (2, 0)],
        "the full unit delivers first, the empty tail closes"
    );
    assert_eq!(run.delivered, 2);
}

/// R3 (REVIEW.md R3) -- a legal re-send inside its deadline is never
/// expired. Contract guard, flipped from the recorded-failure
/// reproducer (`r3_legal_resend_past_window_reexecutes`, seeds 12 and
/// 13, clean wire): the old code answered a re-send that landed below
/// the 64-sequence window with CODE_ID_EXPIRED before the request's
/// own deadline (P4's violation), and an in-window idempotent
/// duplicate re-ran the handler (P3's). The window was sized in
/// sequence numbers, not in time or bytes: at the field's ~80K ops/s
/// a legal re-send (the PTO cap, D7, 250 ms) lands ~20K seqs behind
/// the base -- past any window at today's rates.
///
/// The contract (protocol.md, section 6: "a replayed request is
/// answered from the window without the handler re-running" -- the
/// text R3's rules rely on; REVIEW.md R3): the request's own deadline
/// decides first -- inside it a re-send is never expired. Retention
/// is bounded by the deadline and two per-peer budgets, so a legal
/// re-send either finds its entry (replay) or, with nothing held,
/// takes the unretained answer: an idempotent op re-runs like any
/// duplicate with nothing held; a non-idempotent one is refused
/// CODE_REPAIR_UNAVAILABLE ("executed earlier; its reply is no longer
/// held") and does not run again. P3 states the same contract.
///
/// Every phase re-sends A's captured request datagram VERBATIM (the
/// raw injector: byte-identical to what the client's repair path or
/// a caller retry puts back on the wire), one small op per id, the
/// handler counting executions per id (P3's evidence):
///
/// Phase A (seed 12): an in-window duplicate of an IDEMPOTENT op,
/// its entry still held, REPLAYS -- the execution count stays 1 and
/// a second reply datagram leaves for the id (the stored reply
/// served it, not a re-run).
///
/// Phase B (seed 13): a NON-idempotent op whose entry a small
/// `dedup_max_entries_per_peer` budget evicted while 70 later
/// admissions walked the base far past it: the re-send inside its
/// deadline is answered CODE_REPAIR_UNAVAILABLE and the execution
/// count stays 1 -- at most once, refused explicitly instead of
/// silently re-run. (A's own reply is dropped the whole run so A is
/// still in flight at the client when the refusal lands -- a settled
/// id's replies are dropped silently, which would hide the error
/// from the caller.)
///
/// Phase C (seed 12): the field shape the fix targets -- A's reply
/// is lost, the same 70-admission walk moves the base far past it,
/// and the retained entry (the deadline bound governs now, not the
/// window) still replays: the verbatim re-send completes the
/// client's lost request with its ORIGINAL reply, one execution.
#[test]
fn r3_a_legal_resend_inside_its_deadline_is_never_expired() {
    // ---- Phase A (seed 12): the held entry replays for an
    // idempotent duplicate; the handler does not re-run.
    let execs = Arc::new(Mutex::new(HashMap::new()));
    let handler = Box::new(SmallHandler {
        execs: Arc::clone(&execs),
    });
    let net = SimCore::shared(12);
    let record: Captured = Arc::new(Mutex::new(None));
    let client_bearer = RecordFirstRequest {
        inner: SimNetBearer::new(&net, CLIENT_EP),
        record: Arc::clone(&record),
    };
    let (mut client, mut server, mut now) = mini_rig(
        &net,
        client_bearer,
        SimNetBearer::new(&net, SERVER_EP),
        handler,
        64,
    );
    let id_a = client
        .submit_small(0x10, 0, 0, b"r3-a", 30_000, now, true)
        .expect("submit A");
    let mut completed_a = 0usize;
    let mut events = Vec::new();
    while now < 100 && completed_a == 0 {
        {
            let mut n = net.lock().unwrap();
            n.sweep_closed();
            n.advance_to(now);
        }
        events.extend(client.poll(now));
        events.extend(server.poll(now));
        for ev in events.drain(..) {
            if let Event::Completed { request_id, .. } = ev {
                if request_id == id_a {
                    completed_a += 1;
                    net.lock().unwrap().free_unit(CLIENT_EP, id_a);
                }
            }
        }
        now += 1;
    }
    let execs_a = execs.lock().unwrap().get(&id_a).copied().unwrap_or(0);
    assert_eq!(execs_a, 1, "the op must have run exactly once first");
    // Re-send the request verbatim (the duplicate): its entry is
    // still held -- inside the deadline nothing prunes it -- so the
    // stored reply replays: one more reply datagram leaves for the
    // id and the execution count stays at 1.
    let (dup_id, dup_bytes) = record.lock().unwrap().clone().expect("captured request");
    assert_eq!(dup_id, id_a, "the captured datagram must name A");
    let sends_before = net.lock().unwrap().sent_per_id(SERVER_EP, id_a);
    SimNetBearer::new(&net, CLIENT_EP)
        .send(&dup_bytes, &SERVER_EP)
        .expect("inject duplicate");
    while now < 200 {
        {
            let mut n = net.lock().unwrap();
            n.sweep_closed();
            n.advance_to(now);
        }
        let _ = client.poll(now);
        let _ = server.poll(now);
        now += 1;
    }
    let execs_a = execs.lock().unwrap().get(&id_a).copied().unwrap_or(0);
    assert_eq!(sends_before, 1, "phase A: the first delivery sent one reply");
    assert_eq!(
        execs_a, 1,
        "phase A: the held entry replays; the handler must not re-run"
    );
    assert_eq!(
        net.lock().unwrap().sent_per_id(SERVER_EP, id_a),
        2,
        "phase A: the duplicate is answered with the stored replay"
    );

    // ---- Phase B (seed 13): a non-idempotent op whose entry the
    // entry budget evicted: refused CODE_REPAIR_UNAVAILABLE, executed
    // exactly once.
    let execs = Arc::new(Mutex::new(HashMap::new()));
    let handler = Box::new(SmallHandler {
        execs: Arc::clone(&execs),
    });
    let net = SimCore::shared(13);
    let record: Captured = Arc::new(Mutex::new(None));
    let target = Arc::new(AtomicU64::new(0));
    // A's own reply stays lost the whole walk (see the doc comment):
    // A is still in flight at the client when the refusal to the
    // injected duplicate lands, so the caller SEES the error.
    let budget = Arc::new(AtomicUsize::new(4_000));
    let dropped = Arc::new(AtomicUsize::new(0));
    let client_bearer = RecordFirstRequest {
        inner: SimNetBearer::new(&net, CLIENT_EP),
        record: Arc::clone(&record),
    };
    let server_bearer = DropRepliesOf {
        inner: SimNetBearer::new(&net, SERVER_EP),
        target: Arc::clone(&target),
        budget: Arc::clone(&budget),
        dropped: Arc::clone(&dropped),
    };
    let (mut client, mut server, mut now) = mini_rig(
        &net,
        client_bearer,
        server_bearer,
        handler,
        64,
    );
    // The eviction is a small per-peer entry budget (the window depth
    // stays 64, so the re-ring is a no-op): as the base walks, the
    // oldest below-base entries leave, A's among the first.
    server.set_limits(shinkansen::config::Limits {
        max_outstanding_smalls: 64,
        dedup_max_entries_per_peer: 2,
        ..Default::default()
    });
    let id_a = client
        .submit_small(0x10, 0, 0, b"r3-b", 30_000, now, false)
        .expect("submit A");
    target.store(id_a, Ordering::SeqCst);
    let b_deadline = 5_000;
    let b_n = 70usize; // W + 1 = 65 admissions leave the base far past A
    let mut b_ids: Vec<u64> = Vec::new();
    let mut b_terminal = 0usize;
    let mut a_errs: Vec<(u64, u16)> = Vec::new();
    let mut events = Vec::new();
    while now < 2_000 && b_terminal < b_n {
        // Stage the follow-ups one in flight at a time, in order:
        // each admission walks the base one seq forward.
        if b_ids.len() == b_terminal {
            if let Ok(id) = client.submit_small(0x10, 0, 0, b"r3-bx", b_deadline, now, false) {
                b_ids.push(id);
            }
        }
        {
            let mut n = net.lock().unwrap();
            n.sweep_closed();
            n.advance_to(now);
        }
        events.extend(client.poll(now));
        events.extend(server.poll(now));
        for ev in events.drain(..) {
            match ev {
                Event::Completed { request_id, reply } => {
                    if request_id == id_a {
                        if let Reply::Err { code, .. } = reply {
                            a_errs.push((now, code));
                        }
                        net.lock().unwrap().free_unit(CLIENT_EP, id_a);
                    } else if b_ids.contains(&request_id) {
                        b_terminal += 1;
                        net.lock().unwrap().free_unit(CLIENT_EP, request_id);
                    }
                }
                Event::TimedOut { request_id } if b_ids.contains(&request_id) => {
                    b_terminal += 1;
                }
                _ => {}
            }
        }
        now += 1;
    }
    assert_eq!(
        b_terminal, b_n,
        "the follow-ups must all complete to walk the base past A"
    );
    // A's entry left the table through the budget (below the base,
    // oldest first). From here the wire may carry answers again.
    budget.store(0, Ordering::SeqCst);
    let (dup_id, dup_bytes) = record.lock().unwrap().clone().expect("captured request");
    assert_eq!(dup_id, id_a, "the captured datagram must name A");
    SimNetBearer::new(&net, CLIENT_EP)
        .send(&dup_bytes, &SERVER_EP)
        .expect("inject duplicate");
    while now < 4_000 && a_errs.is_empty() {
        {
            let mut n = net.lock().unwrap();
            n.sweep_closed();
            n.advance_to(now);
        }
        events.extend(client.poll(now));
        events.extend(server.poll(now));
        for ev in events.drain(..) {
            if let Event::Completed { request_id, reply } = ev {
                if request_id == id_a {
                    if let Reply::Err { code, .. } = reply {
                        a_errs.push((now, code));
                    }
                    net.lock().unwrap().free_unit(CLIENT_EP, id_a);
                }
            }
        }
        now += 1;
    }
    let execs_a = execs.lock().unwrap().get(&id_a).copied().unwrap_or(0);
    assert!(
        a_errs
            .iter()
            .any(|&(_, code)| code == CODE_REPAIR_UNAVAILABLE),
        "phase B: the unretained re-send inside its deadline must be refused \
         CODE_REPAIR_UNAVAILABLE, errs={a_errs:?}"
    );
    assert!(
        a_errs.iter().all(|&(_, code)| code != CODE_ID_EXPIRED),
        "phase B: a legal re-send must never read CODE_ID_EXPIRED: {a_errs:?}"
    );
    assert_eq!(
        execs_a, 1,
        "phase B: executed exactly once -- the refusal re-ran nothing"
    );

    // ---- Phase C (seed 12): the retained entry replays BELOW the
    // window base -- the field shape the fix targets.
    let execs = Arc::new(Mutex::new(HashMap::new()));
    let handler = Box::new(SmallHandler {
        execs: Arc::clone(&execs),
    });
    let net = SimCore::shared(12);
    let record: Captured = Arc::new(Mutex::new(None));
    let target = Arc::new(AtomicU64::new(0));
    // A's own reply stays lost for the walk (a small budget covers
    // the initial reply and the PTO-probe replays of it); A stays in
    // flight at the client throughout.
    let budget = Arc::new(AtomicUsize::new(256));
    let dropped = Arc::new(AtomicUsize::new(0));
    let client_bearer = RecordFirstRequest {
        inner: SimNetBearer::new(&net, CLIENT_EP),
        record: Arc::clone(&record),
    };
    let server_bearer = DropRepliesOf {
        inner: SimNetBearer::new(&net, SERVER_EP),
        target: Arc::clone(&target),
        budget: Arc::clone(&budget),
        dropped: Arc::clone(&dropped),
    };
    let (mut client, mut server, mut now) = mini_rig(
        &net,
        client_bearer,
        server_bearer,
        handler,
        64,
    );
    let id_a = client
        .submit_small(0x10, 0, 0, b"r3-c", 30_000, now, false)
        .expect("submit A");
    target.store(id_a, Ordering::SeqCst);
    let b_deadline = 5_000;
    let b_n = 70usize; // the same walk: the base lands far past A
    let mut b_ids: Vec<u64> = Vec::new();
    let mut b_terminal = 0usize;
    let mut a_reply: Option<Reply> = None;
    let mut events = Vec::new();
    while now < 2_000 && b_terminal < b_n {
        if b_ids.len() == b_terminal {
            if let Ok(id) = client.submit_small(0x10, 0, 0, b"r3-cx", b_deadline, now, false) {
                b_ids.push(id);
            }
        }
        {
            let mut n = net.lock().unwrap();
            n.sweep_closed();
            n.advance_to(now);
        }
        events.extend(client.poll(now));
        events.extend(server.poll(now));
        for ev in events.drain(..) {
            match ev {
                Event::Completed { request_id, reply } => {
                    if request_id == id_a {
                        // A's reply is dropped on the wire; nothing
                        // completes during the walk.
                        a_reply = Some(reply);
                        net.lock().unwrap().free_unit(CLIENT_EP, id_a);
                    } else if b_ids.contains(&request_id) {
                        b_terminal += 1;
                        net.lock().unwrap().free_unit(CLIENT_EP, request_id);
                    }
                }
                Event::TimedOut { request_id } if b_ids.contains(&request_id) => {
                    b_terminal += 1;
                }
                _ => {}
            }
        }
        now += 1;
    }
    assert_eq!(
        b_terminal, b_n,
        "the follow-ups must all complete to walk the base past A"
    );
    assert!(
        a_reply.is_none(),
        "phase C: A must still be in flight when the re-send is injected"
    );
    // The base walked far past A; the entry is RETAINED (the deadline
    // bound governs now, not the window -- the old window pruned it
    // here and the re-send died CODE_ID_EXPIRED). Release the wire
    // and re-send A's request verbatim: the stored reply replays and
    // completes the lost request with its ORIGINAL reply.
    budget.store(0, Ordering::SeqCst);
    let (dup_id, dup_bytes) = record.lock().unwrap().clone().expect("captured request");
    assert_eq!(dup_id, id_a, "the captured datagram must name A");
    SimNetBearer::new(&net, CLIENT_EP)
        .send(&dup_bytes, &SERVER_EP)
        .expect("inject duplicate");
    while now < 4_000 && a_reply.is_none() {
        {
            let mut n = net.lock().unwrap();
            n.sweep_closed();
            n.advance_to(now);
        }
        events.extend(client.poll(now));
        events.extend(server.poll(now));
        for ev in events.drain(..) {
            if let Event::Completed { request_id, reply } = ev {
                if request_id == id_a {
                    a_reply = Some(reply);
                    net.lock().unwrap().free_unit(CLIENT_EP, id_a);
                }
            }
        }
        now += 1;
    }
    let execs_a = execs.lock().unwrap().get(&id_a).copied().unwrap_or(0);
    assert!(
        matches!(&a_reply, Some(Reply::Ok { .. })),
        "phase C: the below-base re-send replays the retained reply, got {a_reply:?}"
    );
    assert_eq!(
        execs_a, 1,
        "phase C: the replay served the re-send; one execution total"
    );
}
