//! The RPC dispatch state machine: dedup, in-flight tracking and
//! handler registration.
//!
//! Three things live here:
//!
//! - the server-side dedup table (protocol.md, section 6: a request answered once never
//!   runs twice; a replay gets the stored reply),
//! - the client-side in-flight table (request id -> deadline),
//! - the handler registry, keyed by op tag, so a new op is one line.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::config::{
    ASSEMBLY_EXPIRY_GRACE_MS, ASM_BITMAP_FRESH_MS, DEDUP_BYTES_PER_PEER,
    DEDUP_MAX_ENTRIES_PER_PEER, FxHashMap, OUTBOX_DEADLINE_GRACE_MS, REPAIR_AGE_BOUND_MS,
    REPAIR_STEP_BYTES,
};

use crate::rpc::Op;

#[path = "dispatch_types.rs"]
mod dispatch_types;

pub use dispatch_types::{
    CODE_EMPTY_STREAM, CODE_ID_AHEAD, CODE_ID_EXPIRED, CODE_NOT_FOUND, CODE_OVERLOADED,
    CODE_REPAIR_UNAVAILABLE, CODE_RESOURCE_EXHAUSTED, CODE_TOO_LARGE, CODE_UNKNOWN_OP, Event,
    HandlerOutcome, HandshakeReason, Mutability, OpClosure, Reply, Request, RpcHandler,
    STATUS_ERROR, STATUS_OK, STATUS_UNKNOWN_OP, StatusCode, StreamClosure,
};

/// Register a streaming RPC op from a closure. The closure receives
/// the full request context and returns every message of the reply
/// stream (`Reply::chunk` / `Reply::chunk_err`); the session sends
/// them as DATA frames, LAST on the final one, credit-gated.
#[macro_export]
macro_rules! streaming_op {
    ($tag:expr, $name:expr, $handler:expr) => {
        $crate::rpc::dispatch::StreamClosure {
            tag: $tag as u8,
            name: $name,
            inner: $handler,
        }
    };
}

/// Register an RPC op from a closure. The tag identifies the op on the
/// wire (a `u8`); the name is for logs and metrics. The closure
/// receives the full request context and returns a `Reply`.
#[macro_export]
macro_rules! rpc_op {
    ($tag:expr, $name:expr, $handler:expr) => {
        $crate::rpc::dispatch::OpClosure {
            tag: $tag as u8,
            name: $name,
            inner: $handler,
        }
    };
}

/// Arrival decision for a sequential request id (sequential-ids.md):
/// whether the request processes now, parks behind the gap, or is
/// refused with an explicit error. Below the base the request's own
/// deadline decides (REVIEW.md R3): inside it the id is never
/// expired, past it TooOld stays.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WindowGate {
    /// Process now (the id is the window head, or a stored reply
    /// exists and the replay/idempotent path decides).
    Process,
    /// Ahead of the head but inside the window: hold the request
    /// until the gap below it fills.
    Park,
    /// Below the base, no stored reply, and the request's deadline
    /// HAS passed: a late re-send of a dead request, refused as
    /// before (REVIEW.md R3: this is the only expired answer).
    TooOld,
    /// Below the base, no stored reply, and the request's deadline
    /// has NOT passed: the id was executed earlier -- the base only
    /// advances over admitted seqs -- but its reply is no longer
    /// retained (the deadline bound or a per-peer budget let it go).
    /// The caller applies the unretained contract (REVIEW.md R3, D-b):
    /// an idempotent op re-runs like any duplicate with nothing held;
    /// a non-idempotent op is refused CODE_REPAIR_UNAVAILABLE,
    /// never CODE_ID_EXPIRED and never re-executed.
    Unretained,
    /// At or past base + WINDOW: outside the ring, refused.
    TooFar,
}

/// A stored dedup entry: one reply for a small RPC, or the executed-id
/// marker for a streaming reply (no payload: nothing consumes a
/// stream's stored body data, so none is kept -- REVIEW.md R5).
#[derive(Clone, Debug)]
pub enum StoredReply {
    Single(Reply),
    /// A streaming reply, as the dedup entry keeps it: the id only.
    /// The outbox holds the frames while the stream lives; a finished
    /// stream's duplicate is answered with CODE_REPAIR_UNAVAILABLE
    /// (protocol.md, section 6) -- it is never replayed.
    Streamed,
}

/// One (peer, session) dedup window: the base plus an admit-bit ring
/// over the live span, and the reply table -- a map keyed by seq.
/// (REVIEW.md R3: entries BELOW the base are retained past the
/// window now, until the request's deadline bound or a per-peer
/// budget, so a fixed ring of 2W+1 slots cannot hold them; the base
/// keeps its ordering role, the table's retention is time and
/// budget.) Admitted seqs (handler invoked, reply may not have
/// landed yet) ride a bit ring over the live span `[base, base +
/// len)`: the session admits in head order by gate construction,
/// but the table contract admits any seq ahead of the base, and the
/// bit ring preserves that admitted-set semantics exactly.
#[derive(Default)]
struct SessionWindow {
    /// One past the last admitted seq.
    base: u32,
    /// Admit bits indexed by `seq % len`: bit set iff that seq was
    /// admitted and the base has not consumed it yet.
    admitted: Vec<bool>,
    /// The retained entries as a seq-addressed deque (REVIEW.md R3):
    /// slot i holds seq `tail_seq + i`, front = the OLDEST retained
    /// seq, back = the newest. Entries BELOW the base are retained
    /// past the window now, until the request's deadline bound or a
    /// per-peer budget, so a fixed ring of 2W+1 slots cannot hold
    /// them; the base keeps its ordering role, the table's retention
    /// is time and budget. New entries arrive at increasing seq (the
    /// gate processes only the head) and push at the back; eviction
    /// (the budgets, the deadline prune) pops the OLDEST, at the
    /// front. The buffer grows by amortized doubling (`VecDeque`)
    /// and is never re-pinned in steady state: one put per request
    /// within capacity allocates NOTHING, so the request hot path
    /// stays allocation-free (the alloc band, tests/alloc.rs, rides
    /// on this). Removal inside the span (`forget`, a replace) is
    /// O(1) through a tombstone slot (`DedupEntry::Empty`); dropped
    /// tombstones leave at the front, where every pop already walks.
    slots: VecDeque<DedupEntry>,
    /// The seq of `slots`' front (the oldest retained entry); when
    /// `slots` is empty, the seq the next push will occupy. A seq
    /// space wraps only via re-HELLO (sequential-ids.md), which keys
    /// a fresh session window, so `seq - tail_seq` indexing below is
    /// exact within one window.
    tail_seq: u32,
    /// Last poll-clock timestamp at which this window held or pruned
    /// an entry (R34): an empty window with `base > 0` is kept briefly
    /// so sequential retries don't reset `base` back to 0 and park,
    /// then reclaimed once idle past `EMPTY_WINDOW_IDLE_MS`.
    last_active_ms: u64,
}

/// One deque slot: either a live stored entry -- the reply (or the
/// executed-id marker) and the poll-clock ms instant its retention
/// expires -- the request's own deadline + `OUTBOX_DEADLINE_GRACE_MS`
/// (the clock-skew bound, config.rs: the deadline is absolute in the
/// client's clock), or `u64::MAX` for a deadline-less request
/// (deadline 0 never passes, so no deadline bound; the per-peer
/// budgets bound it instead) -- or the EMPTY tombstone a slot keeps
/// after an out-of-order removal, so slot i keeps addressing seq
/// `tail_seq + i`.
#[derive(Clone, Debug)]
enum DedupEntry {
    /// A slot whose entry was removed out of order (`forget`, a
    /// replace's take): no reply, no bytes, no budget count. Dropped
    /// when it reaches the front (the prune/budget walk).
    Empty,
    Live { reply: StoredReply, keep_until: u64 },
}

/// Maximum number of `DedupEntry::Empty` tombstone slots `SessionWindow::put`
/// will allocate to bridge a gap between the current retained span and `seq`
/// (R29). Caps worst-case padding against crafted out-of-window sequence IDs.
const DEDUP_MAX_GAP_PAD: usize = 16_384;

/// Maximum number of concurrent `(peer, session)` dedup windows retained per
/// peer (R34). Prevents spoofed/flooded session IDs from growing memory
/// without bound.
const DEDUP_MAX_SESSIONS_PER_PEER: usize = 128;

/// Idle time before an empty `SessionWindow` with `base > 0` is reclaimed
/// by `prune_expired` (R34). Long enough that immediate sequential retries
/// (e.g. G22) do not reset `base` to 0 and park behind a phantom gap.
const EMPTY_WINDOW_IDLE_MS: u64 = 30_000;

impl SessionWindow {
    fn is_empty_window(&self) -> bool {
        self.slots.is_empty() && !self.admitted.iter().any(|&b| b)
    }

    fn is_reclaimable(&self, now_ms: u64) -> bool {
        self.is_empty_window()
            && (self.base == 0
                || (self.last_active_ms != 0
                    && now_ms.saturating_sub(self.last_active_ms) >= EMPTY_WINDOW_IDLE_MS))
    }

    fn new(slots_len: usize) -> Self {
        Self {
            base: 0,
            admitted: vec![false; slots_len],
            slots: VecDeque::new(),
            tail_seq: 0,
            last_active_ms: 0,
        }
    }

    /// The deque index of a seq inside the retained span
    /// `[tail_seq, tail_seq + slots.len())`; None outside it. One
    /// subtraction and one compare: the steady-state lookup.
    fn index_of(&self, seq: u32) -> Option<usize> {
        let idx = seq.wrapping_sub(self.tail_seq) as usize;
        if idx < self.slots.len() {
            Some(idx)
        } else {
            None
        }
    }

    fn get(&self, seq: u32) -> Option<&StoredReply> {
        match &self.slots[self.index_of(seq)?] {
            DedupEntry::Live { reply, .. } => Some(reply),
            DedupEntry::Empty => None,
        }
    }

    /// Store `reply` at seq. Returns the displaced slot occupant
    /// when the seq was already inside the span (a live entry or a
    /// tombstone -- the caller re-counts), None when the seq
    /// extended the span (a fresh entry). Extending at the back is
    /// the steady state (the gate hands the session one seq at a
    /// time, in order); extending BELOW the front happens when an
    /// idempotent op re-runs an entry a budget or the prune already
    /// dropped (R3, D-b) -- the deque grows downward one slot the
    /// way it shrinks; a gap is filled with tombstones so the seq
    /// addressing holds (each slot written once; through the gate a
    /// gap is unreachable -- only the head seq processes -- so this
    /// is defensive).
    /// Store `reply` at seq. Returns `Ok(Some(displaced))` when `seq`
    /// was already inside the span, `Ok(None)` when `seq` extended
    /// the span, or `Err(())` when bridging the gap would exceed
    /// `DEDUP_MAX_GAP_PAD` (R29).
    fn put(
        &mut self,
        seq: u32,
        reply: StoredReply,
        keep_until: u64,
    ) -> Result<Option<DedupEntry>, ()> {
        let entry = DedupEntry::Live { reply, keep_until };
        if let Some(idx) = self.index_of(seq) {
            return Ok(Some(std::mem::replace(&mut self.slots[idx], entry)));
        }
        if self.slots.is_empty() {
            self.tail_seq = seq;
            self.slots.push_back(entry);
        } else if seq < self.tail_seq {
            let gap = self.tail_seq.wrapping_sub(seq).saturating_sub(1) as usize;
            if gap > DEDUP_MAX_GAP_PAD {
                return Err(());
            }
            // Tombstones fill down to seq + 1; the entry lands at the
            // new front.
            while self.tail_seq.wrapping_sub(1) != seq {
                self.tail_seq = self.tail_seq.wrapping_sub(1);
                self.slots.push_front(DedupEntry::Empty);
            }
            self.tail_seq = seq;
            self.slots.push_front(entry);
        } else {
            let end = self.tail_seq.wrapping_add(self.slots.len() as u32);
            let gap = seq.wrapping_sub(end) as usize;
            if gap > DEDUP_MAX_GAP_PAD {
                return Err(());
            }
            while self.tail_seq.wrapping_add(self.slots.len() as u32) != seq {
                self.slots.push_back(DedupEntry::Empty);
            }
            self.slots.push_back(entry);
        }
        Ok(None)
    }

    /// Take seq's live entry out, leaving the EMPTY tombstone in its
    /// slot so the seq addressing holds (forget, a replace). Returns
    /// None when nothing live sits there (outside the span, or
    /// already a tombstone) -- the counters must not move.
    fn take(&mut self, seq: u32) -> Option<DedupEntry> {
        let idx = self.index_of(seq)?;
        if matches!(self.slots[idx], DedupEntry::Empty) {
            return None;
        }
        let entry = std::mem::replace(&mut self.slots[idx], DedupEntry::Empty);
        while matches!(self.slots.front(), Some(DedupEntry::Empty)) {
            let _ = self.pop_front_slot();
        }
        while matches!(self.slots.back(), Some(DedupEntry::Empty)) {
            let _ = self.slots.pop_back();
        }
        Some(entry)
    }

    /// The front slot: its seq and, for a live entry, its retention
    /// bound (None: a tombstone). The prune/budget walks decide on
    /// this and pop with `pop_front_slot`.
    fn front(&self) -> Option<(u32, Option<u64>)> {
        let bound = match self.slots.front()? {
            DedupEntry::Empty => None,
            DedupEntry::Live { keep_until, .. } => Some(*keep_until),
        };
        Some((self.tail_seq, bound))
    }

    /// Pop the front slot (the oldest retained seq), tombstone or
    /// live; the caller accounts LIVE pops.
    fn pop_front_slot(&mut self) -> Option<DedupEntry> {
        let popped = self.slots.pop_front()?;
        self.tail_seq = self.tail_seq.wrapping_add(1);
        Some(popped)
    }
}

/// Bytes one stored reply accounts for (held_bytes): body bytes
/// for single replies, zero for a streamed marker (no payload).
fn stored_bytes(entry: &StoredReply) -> usize {
    match entry {
        StoredReply::Single(r) => single_bytes(r),
        StoredReply::Streamed => 0,
    }
}

fn single_bytes(reply: &Reply) -> usize {
    match reply {
        Reply::Ok { body } | Reply::Chunk { body } => body.len(),
        Reply::Err { message, .. } | Reply::ChunkErr { message, .. } => {
            message.len()
        }
    }
}

/// Server-side dedup table (../network/sequential-ids.md):
/// per (peer, session) a contiguous-prefix window over sequential
/// ids. Request ids are (session u32, seq u32); `base` per session
/// is one past the last processed seq, and the base advances only
/// over the admitted prefix (successors park behind a gap).
///
/// Retention (REVIEW.md R3, fixing the R3 defect): replies are kept
/// by TIME and BUDGET, not by sequence position. An entry lives
/// until its request's deadline + `OUTBOX_DEADLINE_GRACE_MS` (the
/// skew bound; a deadline-less request has no deadline bound) or
/// until its peer exceeds one of the two per-peer budgets
/// (`DEDUP_MAX_ENTRIES_PER_PEER` entries, `DEDUP_BYTES_PER_PEER`
/// bytes of stored reply bodies), whichever comes first; the
/// budgets evict the oldest entries first (smallest seq within a
/// session -- the table is seq-ordered, so the front below the base
/// is the oldest -- and, across a peer's sessions, the entry
/// closest to its bound). Entries AT or above the base are never
/// deadline-pruned or budget-evicted: the base's ordering role
/// must not be broken, and pruning the seq the base sits on would
/// let a late re-send re-execute a dead request. The window span
/// itself no longer bounds retention: the memory arithmetic is
/// bounded by the two budgets instead, and the deadline bound
/// bounds it in time. At 80K ops/s a 10 s deadline alone would be
/// 800K entries (about 100 MB of map overhead at ~128 B/entry
/// before payloads) -- that is why the entry cap applies too:
/// 65,536 entries is ~0.8 s of that traffic, so at depth the cap
/// evicts first and the client's expectation for an evicted id is
/// the unretained contract (below, `WindowGate::Unretained`), never
/// CODE_ID_EXPIRED and never a silent re-run.
///
/// Storage is a per-session seq-addressed deque (see
/// `SessionWindow`): the hot path pays one hashmap lookup for the
/// window plus one O(1) index into the deque, and allocates nothing
/// per request in steady state (the deque grows by amortized
/// doubling and entries push/pop at its ends; the fixed ring it
/// replaced bought the same O(1) but could not hold entries below
/// the base, which R3's retention requires). The peer is
/// hashed to u64 so the table stays non-generic; the
/// server-assigned session (high bits of the id) plus the peer
/// discriminator keep two clients' seq spaces apart even before
/// HELLO assignment is wired end-to-end.
pub struct DedupTable {
    /// Per (peer, session) windows.
    sessions: FxHashMap<(u64, u32), SessionWindow>,
    /// Live entry count across all windows (`len()`).
    total_entries: usize,
    /// Live held bytes across all windows (`held_bytes()`).
    total_held: usize,
    /// Live entry count per peer (maintained at record/prune;
    /// `occupied_for` reads it O(1) instead of scanning sessions).
    peer_occupied: FxHashMap<u64, usize>,
    /// Live held bytes per peer (maintained beside `peer_occupied`;
    /// the byte budget's O(1) read).
    peer_held: FxHashMap<u64, usize>,
    /// Per-peer index of active session ids in `self.sessions` (R36).
    peer_sessions: FxHashMap<u64, Vec<u32>>,
    /// The window depth in force (`set_window`); 0 means the
    /// default of 32. Derived from the advertised outstanding cap
    /// (the flow-control LIMIT ceiling), never configured freely.
    window: u32,
    /// (R3) Per-peer entry budget (`DEDUP_MAX_ENTRIES_PER_PEER`);
    /// 0 = unlimited of this kind.
    max_entries_per_peer: usize,
    /// (R3) Per-peer held-bytes budget (`DEDUP_BYTES_PER_PEER`);
    /// 0 = unlimited of this kind.
    max_bytes_per_peer: usize,
    /// (R16, REVIEW.md R16) Seqs whose assembly silence-expired while
    /// the client was still repairing them: (peer, session, seq) ->
    /// the instant the repair is given up on (the request's own
    /// deadline + the assembly grace, or a no-deadline age bound).
    /// While a seq is repairing, `advance_window` never passes it:
    /// the old plain `admit` let the base walk over a live request,
    /// and every later probe/re-send of it then died TooOld
    /// (CODE_ID_EXPIRED) before the request's own deadline. The
    /// session's expiry sweep converts expired repairs to the fatal
    /// (`take_expired_repairing`); a completing re-send clears the
    /// mark (the record fns).
    repairing: FxHashMap<(u64, u32, u32), u64>,
    repairing_expiry: BTreeSet<(u64, (u64, u32, u32))>,
}

impl Default for DedupTable {
    fn default() -> Self {
        Self {
            sessions: FxHashMap::default(),
            total_entries: 0,
            total_held: 0,
            peer_occupied: FxHashMap::default(),
            peer_held: FxHashMap::default(),
            peer_sessions: FxHashMap::default(),
            window: 0,
            max_entries_per_peer: DEDUP_MAX_ENTRIES_PER_PEER,
            max_bytes_per_peer: DEDUP_BYTES_PER_PEER,
            repairing: FxHashMap::default(),
            repairing_expiry: BTreeSet::new(),
        }
    }
}

/// The retention bound for a request recorded with `deadline_ms`
/// (REVIEW.md R3): deadline + the outbox grace (the skew bound), or
/// unbounded-in-time for a deadline-less request (budget-bound
/// only).
fn keep_until(deadline_ms: u64) -> u64 {
    if deadline_ms == 0 {
        u64::MAX
    } else {
        deadline_ms.saturating_add(OUTBOX_DEADLINE_GRACE_MS)
    }
}

/// Split a sequential request id into (session, seq): session in
/// the high 32 bits, the per-session counter in the low 32.
fn split_id(request_id: u64) -> (u32, u32) {
    ((request_id >> 32) as u32, request_id as u32)
}

impl DedupTable {
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the window depth from the advertised outstanding cap
    /// ceiling (`Limits::max_outstanding_smalls`): a duplicate can
    /// only arrive for a seq the client is still permitted to hold,
    /// which is exactly this window (sequential-ids.md). Resizing
    /// re-rings only the ADMIT bits (the base's ordering state); the
    /// reply entries are keyed by seq (R3) and survive untouched --
    /// below-base retained entries are behind no prune line anymore:
    /// they live to their deadline bound or a per-peer budget.
    /// (REVIEW.md R3: the window BASE keeps its ordering and parking
    /// role; only the table's retention changed.)
    pub fn set_window(&mut self, window: usize) {
        let new_w = window.max(1) as u32;
        if new_w == self.window() {
            self.window = new_w;
            return;
        }
        self.window = new_w;
        if self.sessions.is_empty() {
            return;
        }
        let new_len = (2 * new_w + 1) as usize;
        for win in self.sessions.values_mut() {
            let old_admitted =
                std::mem::replace(&mut win.admitted, vec![false; new_len]);
            let old_len = old_admitted.len();
            // Admit bits ahead of the base carry over while they
            // fit the new span.
            if old_len > 0 {
                for seq in win.base..win.base.saturating_add(old_len as u32) {
                    if old_admitted[(seq as usize) % old_len]
                        && seq < win.base.saturating_add(new_len as u32)
                    {
                        win.admitted[(seq as usize) % new_len] = true;
                    }
                }
            }
        }
    }

    /// (R3) Set the per-peer dedup budgets (`Limits::dedup_*`):
    /// the entry cap and the held-bytes cap the table evicts its
    /// oldest below-base entries at. 0 = unlimited of that kind (the
    /// deadline bound alone governs); the defaults are the config
    /// constants.
    pub fn set_budgets(&mut self, max_entries_per_peer: usize, max_bytes_per_peer: usize) {
        self.max_entries_per_peer = max_entries_per_peer;
        self.max_bytes_per_peer = max_bytes_per_peer;
    }

    fn window(&self) -> u32 {
        if self.window == 0 {
            32
        } else {
            self.window
        }
    }

    fn slots_len(&self) -> usize {
        (2 * self.window() + 1) as usize
    }

    /// One past the last processed seq for (peer, session); 0 for a
    /// session that has processed nothing yet.
    pub fn window_base(&self, peer: u64, session: u32) -> u32 {
        self.sessions
            .get(&(peer, session))
            .map(|w| w.base)
            .unwrap_or(0)
    }

    /// The arrival decision for a sequential id (sequential-ids.md):
    /// a stored reply processes (the replay/idempotent path); below
    /// the base the request's own deadline decides (REVIEW.md R3,
    /// D-a): inside it (`now < deadline + the skew grace`; deadline
    /// 0 never passes) the id is Unretained, never expired -- no
    /// stored entry means the retention let it go, and the caller
    /// applies the unretained contract (re-run an idempotent op,
    /// refuse a non-idempotent one with REPAIR_UNAVAILABLE). After
    /// the deadline the request is dead and TooOld stays. At or past
    /// base + WINDOW is too far; ahead of the head inside the window
    /// parks behind the gap.
    pub fn window_decide(
        &self,
        peer: u64,
        request_id: u64,
        deadline_ms: u64,
        now_ms: u64,
    ) -> WindowGate {
        let (session, seq) = split_id(request_id);
        // The request's own deadline decides first (REVIEW.md R3,
        // D-a): past it the request is dead whatever the table still
        // holds -- the prune is bookkeeping and may lag.
        if deadline_ms != 0 && now_ms >= deadline_ms.saturating_add(OUTBOX_DEADLINE_GRACE_MS) {
            return WindowGate::TooOld;
        }
        let (has_entry, base) = match self.sessions.get(&(peer, session)) {
            Some(win) => (win.get(seq).is_some(), win.base),
            None => (false, 0),
        };
        if has_entry {
            return WindowGate::Process;
        }
        if seq < base {
            WindowGate::Unretained
        } else if seq >= base.saturating_add(self.window()) {
            WindowGate::TooFar
        } else if seq > base {
            WindowGate::Park
        } else {
            WindowGate::Process
        }
    }

    /// Live entry count across all windows (the occupancy the
    /// advertised-limit policy reads).
    pub fn occupied(&self) -> usize {
        self.total_entries
    }

    /// Live entry count for one peer, summed over its sessions'
    /// windows: the per-peer occupancy in the dynamic-threshold
    /// advertised cap (design.md, N24). O(sessions of the peer).
    pub fn occupied_for(&self, peer: u64) -> usize {
        self.peer_occupied.get(&peer).copied().unwrap_or(0)
    }

    /// Drop any stored entry for (peer, request id), adjusting the
    /// counters. Used when a stream is torn down unrepairable so a
    /// later re-submit re-runs instead of replaying nothing.
    pub fn forget(&mut self, peer: u64, request_id: u64) {
        let (session, seq) = split_id(request_id);
        let removed = self
            .sessions
            .get_mut(&(peer, session))
            .and_then(|win| win.take(seq));
        if let Some(entry) = removed {
            self.account_removal(peer, &entry);
        }
    }

    /// Mark a seq admitted (the session calls this once a request
    /// passes the gate, before the handler/replay/refusal paths).
    /// A seq below the base is a replay duplicate and is ignored.
    /// Ensure a `(peer, session)` window exists, reclaiming an empty
    /// window for `peer` or refusing new windows past
    /// `DEDUP_MAX_SESSIONS_PER_PEER` (R34).
    fn ensure_window(&mut self, peer: u64, session: u32) -> Option<&mut SessionWindow> {
        if !self.sessions.contains_key(&(peer, session)) {
            let peer_count = self.peer_sessions.get(&peer).map_or(0, Vec::len);
            if peer_count >= DEDUP_MAX_SESSIONS_PER_PEER {
                let empty_victim = self.peer_sessions.get(&peer).and_then(|list| {
                    list.iter()
                        .copied()
                        .find(|&s| self.sessions.get(&(peer, s)).is_some_and(SessionWindow::is_empty_window))
                });
                let s = empty_victim?;
                self.sessions.remove(&(peer, s));
                if let Some(list) = self.peer_sessions.get_mut(&peer) {
                    if let Some(pos) = list.iter().position(|&x| x == s) {
                        list.swap_remove(pos);
                    }
                }
            }
            let len = self.slots_len();
            self.sessions
                .insert((peer, session), SessionWindow::new(len));
            self.peer_sessions.entry(peer).or_default().push(session);
        }
        self.sessions.get_mut(&(peer, session))
    }

    pub fn admit(&mut self, peer: u64, request_id: u64) -> bool {
        let (session, seq) = split_id(request_id);
        let Some(win) = self.ensure_window(peer, session) else {
            return false;
        };
        // Only the live span: a seq a full ring ahead of the base
        // would alias another seq's bit (the gate admits nothing
        // there; the guard keeps the table total anyway).
        if seq >= win.base && ((seq - win.base) as usize) < win.admitted.len() {
            let idx = (seq as usize) % win.admitted.len();
            win.admitted[idx] = true;
        }
        true
    }

    /// (R16, REVIEW.md R16) A seq whose assembly silence-expired while
    /// the client was still repairing it: admitted (a probe's fresh
    /// assembly answers the coverage bitmap, C2) AND marked repairing,
    /// so `advance_window` parks the base at it until the repair
    /// lands or the bound passes. The plain `admit` alone let the
    /// next completion walk the base over the live request, and the
    /// client's every later probe/re-send then died TooOld before
    /// the request's own deadline.
    pub fn mark_repairing(&mut self, peer: u64, request_id: u64, deadline_ms: u64, now_ms: u64) {
        let _ = self.admit(peer, request_id);
        let (session, seq) = split_id(request_id);
        let give_up_at = if deadline_ms != 0 {
            deadline_ms.saturating_add(ASSEMBLY_EXPIRY_GRACE_MS)
        } else {
            now_ms.saturating_add(REPAIR_AGE_BOUND_MS)
        };
        let key = (peer, session, seq);
        if self.repairing.len() < 4096 || self.repairing.contains_key(&key) {
            if let Some(old_give_up) = self.repairing.insert(key, give_up_at) {
                self.repairing_expiry.remove(&(old_give_up, key));
            }
            self.repairing_expiry.insert((give_up_at, key));
        }
    }

    fn clear_repairing(&mut self, key: (u64, u32, u32)) {
        if let Some(give_up_at) = self.repairing.remove(&key) {
            self.repairing_expiry.remove(&(give_up_at, key));
        }
    }

    /// (R16, REVIEW.md R16) Whether a seq is currently marked
    /// repairing: the window base must not pass it and the parked
    /// sweep must not fatal-record over it.
    pub fn repairing_at(&self, peer: u64, session: u32, seq: u32) -> bool {
        self.repairing.contains_key(&(peer, session, seq))
    }

    /// (R16, REVIEW.md R16) Whether any seq is marked repairing: the
    /// server poll's "nothing to do" early return must not skip the
    /// conversion of an abandoned repair.
    pub fn has_repairing(&self) -> bool {
        !self.repairing.is_empty()
    }

    /// (R16, REVIEW.md R16) Take the repairing seqs whose give-up
    /// instant has passed: the caller records the fatal for each and
    /// drains the window past it. Deadline-carrying repairs convert
    /// at their own deadline + the assembly grace (the client has
    /// timed the request out by then and late replies are dropped at
    /// the client anyway); deadline-less repairs (header lost with
    /// the first fragment) at the age bound. Nothing stays parked
    /// forever, and nothing converts while the client may still
    /// land the repair.
    pub fn take_expired_repairing(&mut self, now_ms: u64) -> Vec<(u64, u32, u32)> {
        let mut expired = Vec::new();
        while let Some(&(give_up_at, key)) = self.repairing_expiry.first() {
            if give_up_at > now_ms {
                break;
            }
            self.repairing_expiry.pop_first();
            if self.repairing.remove(&key).is_some() {
                expired.push(key);
            }
        }
        expired
    }

    /// Advance the base by one if the head seq was admitted. The
    /// entry behind the new base is retained (REVIEW.md R3), not
    /// pruned: its deadline bound and the per-peer budgets decide
    /// its lifetime. Returns 1 if the base moved, 0 if the head is
    /// not admitted yet (one finished seq per move). The caller
    /// loops (draining parked successors between advances).
    pub fn advance_window(&mut self, peer: u64, session: u32) -> usize {
        let Some(win) = self.sessions.get_mut(&(peer, session)) else {
            return 0;
        };
        let base = win.base;
        let head_idx = (base as usize) % win.admitted.len();
        if !win.admitted[head_idx] {
            return 0;
        }
        // (R16, REVIEW.md R16) The base never passes a seq whose
        // assembly expired while the client was still repairing it:
        // walking over a live request answered every later probe or
        // re-send of it TooOld before the request's own deadline. The
        // base moves past it when the repair lands (the record fns
        // clear the mark) or the expiry sweep converts it (the mark
        // is taken there).
        if self.repairing.contains_key(&(peer, session, base)) {
            return 0;
        }
        win.admitted[head_idx] = false;
        let new_base = base + 1;
        win.base = new_base;
        // (REVIEW.md R3) No prune step here anymore: the entry the
        // base just passed is RETAINED below it, until the request's
        // deadline bound (`keep_until`) or a per-peer budget removes
        // it. A re-send that still lands inside the request's deadline
        // replays it (or, with nothing held, gets the unretained
        // answer) -- never CODE_ID_EXPIRED, never a silent re-run.
        1
    }

    /// Adjust the table's counters for one removed LIVE entry (the
    /// entry taken out of (peer, session)'s window): totals and the
    /// per-peer occupancy/bytes maps. A tombstone slot counts
    /// nothing (its entry was accounted when it was taken).
    fn account_removal(&mut self, peer: u64, entry: &DedupEntry) {
        let DedupEntry::Live { reply, .. } = entry else {
            return;
        };
        let bytes = stored_bytes(reply);
        self.total_entries -= 1;
        self.total_held -= bytes;
        if let Some(c) = self.peer_occupied.get_mut(&peer) {
            *c -= 1;
            if *c == 0 {
                self.peer_occupied.remove(&peer);
            }
        }
        if let Some(c) = self.peer_held.get_mut(&peer) {
            *c -= bytes;
            if *c == 0 {
                self.peer_held.remove(&peer);
            }
        }
    }

    /// Store (or replace) one entry for (peer, session, seq),
    /// keeping the counters honest, then enforce the peer's budgets
    /// (R3). Returns whether a NEW entry was inserted (a replace
    /// keeps the count steady).
    fn put_accounted(
        &mut self,
        peer: u64,
        session: u32,
        seq: u32,
        reply: StoredReply,
        keep_until: u64,
    ) -> bool {
        let added = stored_bytes(&reply);
        let Some(win) = self.ensure_window(peer, session) else {
            return false;
        };
        let Ok(replaced) = win.put(seq, reply, keep_until) else {
            return false;
        };
        match replaced {
            // A live occupant: the counts stay as they were, the held
            // bytes swap.
            Some(DedupEntry::Live { reply: old, .. }) => {
                let old_bytes = stored_bytes(&old);
                self.total_held = self.total_held + added - old_bytes;
                if let Some(c) = self.peer_held.get_mut(&peer) {
                    *c = *c + added - old_bytes;
                }
                false
            }
            // An EMPTY tombstone occupant counts nothing (its entry
            // was accounted when it was taken): this is a fresh
            // insert, like extending the span.
            Some(DedupEntry::Empty) | None => {
                self.total_entries += 1;
                self.total_held += added;
                *self.peer_occupied.entry(peer).or_default() += 1;
                *self.peer_held.entry(peer).or_default() += added;
                true
            }
        }
    }

    /// (REVIEW.md R3) Evict the peer's OLDEST below-base entries
    /// until both per-peer budgets hold again. Oldest first: within
    /// a session the entries are seq-ordered, so the front below the
    /// base is the oldest; across the peer's sessions (seq spaces
    /// are independent), the entry closest to its retention bound
    /// (then the smallest seq). Entries at or above the base are
    /// never budget-evicted: they are the live span the window
    /// ordering needs, and pruning the seq the base sits on would
    /// let a late re-send re-execute a dead request. If every front
    /// is in-span the budget is exceeded only by live-span entries
    /// (the configured window's own size) and eviction stops.
    fn enforce_budgets(&mut self, peer: u64) {
        loop {
            let entries = self.peer_occupied.get(&peer).copied().unwrap_or(0);
            let bytes = self.peer_held.get(&peer).copied().unwrap_or(0);
            let over_entries = self.max_entries_per_peer != 0 && entries > self.max_entries_per_peer;
            let over_bytes = self.max_bytes_per_peer != 0 && bytes > self.max_bytes_per_peer;
            if !over_entries && !over_bytes {
                return;
            }
            // The victim: the peer's oldest below-base entry, by
            // (keep_until, seq) across its sessions. The deque front
            // IS the oldest retained seq of its session; a tombstone
            // front (a slot freed out of order) is dropped first,
            // for free, regardless of the base.
            let mut victim: Option<((u64, u32), u32)> = None;
            if let Some(list) = self.peer_sessions.get(&peer) {
                for &session in list {
                    let Some(win) = self.sessions.get(&(peer, session)) else {
                        continue;
                    };
                    if let Some((seq, keep_until)) = win.front() {
                        let Some(keep) = keep_until else {
                            let key = (0, seq); // tombstone: pop it now
                            if victim.is_none_or(|(k, _)| key < k) {
                                victim = Some((key, session));
                            }
                            continue;
                        };
                        if seq >= win.base {
                            continue; // in-span front: not a victim
                        }
                        let key = (keep, seq);
                        if victim.is_none_or(|(k, _)| key < k) {
                            victim = Some((key, session));
                        }
                    }
                }
            }
            let Some((_, session)) = victim else {
                return; // only live-span entries left: the window governs them
            };
            let removed = self
                .sessions
                .get_mut(&(peer, session))
                .and_then(|win| win.pop_front_slot());
            match removed {
                Some(entry) => self.account_removal(peer, &entry),
                None => return,
            }
        }
    }

    /// (REVIEW.md R3) Deadline prune: drop every below-base entry
    /// whose retention bound has passed, oldest seq first. Entries
    /// at or above the base are never pruned here -- the base's
    /// ordering role must not be broken, and their deadline passing
    /// does not change the stored answer (a re-send of a dead
    /// request replays the stored refusal or reply as before; only
    /// below the base does the deadline gate decide). Called from
    /// the session's per-tick expiry sweep; the record paths also
    /// prune lazily at insert, so a busy table never grows past its
    /// bound between sweeps.
    pub fn prune_expired(&mut self, now_ms: u64) {
        for ((peer, _session), win) in self.sessions.iter_mut() {
            let peer = *peer;
            while let Some((seq, keep_until)) = win.front() {
                let Some(keep) = keep_until else {
                    let _ = win.pop_front_slot();
                    continue;
                };
                if seq >= win.base || keep > now_ms {
                    break;
                }
                let removed = win.pop_front_slot();
                if let Some(DedupEntry::Live { reply, .. }) = removed {
                    win.last_active_ms = now_ms;
                    let bytes = stored_bytes(&reply);
                    self.total_entries -= 1;
                    self.total_held -= bytes;
                    if let Some(c) = self.peer_occupied.get_mut(&peer) {
                        *c -= 1;
                        if *c == 0 {
                            self.peer_occupied.remove(&peer);
                        }
                    }
                    if let Some(c) = self.peer_held.get_mut(&peer) {
                        *c -= bytes;
                        if *c == 0 {
                            self.peer_held.remove(&peer);
                        }
                    }
                }
            }
            // An emptied deque hands its buffer back: a table that
            // went deep once (a burst past the entry budget) does not
            // pin the doubled capacity while the peer idles.
            if win.slots.is_empty() {
                win.slots.shrink_to_fit();
            }
            if win.is_empty_window() && win.base > 0 && win.last_active_ms == 0 {
                win.last_active_ms = now_ms;
            }
        }
        // Reclaim completely empty windows (R34): immediately when
        // `base == 0`, or after `EMPTY_WINDOW_IDLE_MS` when `base > 0`
        // so immediate sequential retries don't park at a reset base.
        let peer_sessions = &mut self.peer_sessions;
        self.sessions.retain(|&(peer, session), win| {
            let keep = !win.is_reclaimable(now_ms);
            if !keep {
                if let Some(list) = peer_sessions.get_mut(&peer) {
                    if let Some(pos) = list.iter().position(|&x| x == session) {
                        list.swap_remove(pos);
                    }
                    if list.is_empty() {
                        peer_sessions.remove(&peer);
                    }
                }
            }
            keep
        });
    }

    /// Record the reply for a request. Replays return the stored
    /// reply. Takes the reply by value and returns either the stored
    /// one (a replay) or the given one (first delivery) without a
    /// second copy: one clone of the payload per request, not two
    /// (design.md, N20). `deadline_ms` is the request header's
    /// absolute deadline (REVIEW.md R3): the entry's retention bound
    /// is that deadline + `OUTBOX_DEADLINE_GRACE_MS` (0 = no
    /// deadline: no time bound, the per-peer budgets govern).
    pub fn record_or_replay(
        &mut self,
        peer: u64,
        request_id: u64,
        reply: Reply,
        deadline_ms: u64,
    ) -> Reply {
        let (session, seq) = split_id(request_id);
        // (R16) The repair landed: the seq executes live again, the
        // base may pass it.
        self.clear_repairing((peer, session, seq));
        if let Some(existing) = self.sessions.get(&(peer, session)).and_then(|w| w.get(seq)) {
            return match existing {
                StoredReply::Single(r) => r.clone(),
                // A stream entry answers without its (nonexistent)
                // payload: record_or_replay is the small-RPC re-entry
                // point, and a stream never replays from the table.
                StoredReply::Streamed => Reply::err(CODE_UNKNOWN_OP, "stream replay mismatch"),
            };
        }
        // Stored at ANY seq (REVIEW.md R3): below the base too --
        // the old guard (`seq + WINDOW >= base`) leaked nothing but
        // also retained nothing, which is exactly the R3 defect. The
        // entry is reachable by the deadline prune and the budgets.
        self.put_accounted(
            peer,
            session,
            seq,
            StoredReply::Single(reply.clone()),
            keep_until(deadline_ms),
        );
        self.enforce_budgets(peer);
        reply
    }

    /// The stored small-RPC reply for a request, if one is kept. The
    /// RESEND handler (receiver-driven resend, RFC 9002 section 7
    /// + eRPC) replays it without re-running the handler.
    pub fn peek_single(&self, peer: u64, request_id: u64) -> Option<&Reply> {
        let (session, seq) = split_id(request_id);
        match self.sessions.get(&(peer, session))?.get(seq)? {
            StoredReply::Single(r) => Some(r),
            StoredReply::Streamed => None,
        }
    }

    /// Record an IDEMPOTENT op's reply: insert or REPLACE the stored
    /// entry. A duplicate of an idempotent op re-runs the handler
    /// when nothing replayable is held (a Streamed marker, or a
    /// budget-evicted entry below the base -- REVIEW.md R3), so the
    /// fresh result must overwrite whatever a prior run stored --
    /// `record_or_replay` would return the stale reply instead.
    /// `deadline_ms` is the request header's absolute deadline (see
    /// `record_or_replay`).
    pub fn record_idempotent(
        &mut self,
        peer: u64,
        request_id: u64,
        reply: Reply,
        deadline_ms: u64,
    ) -> Reply {
        let (session, seq) = split_id(request_id);
        self.clear_repairing((peer, session, seq));
        let Some(win) = self.ensure_window(peer, session) else {
            return reply;
        };
        if let Some(old) = win.take(seq) {
            // Replace in place: take + re-put keeps the counters
            // honest through one account path (the entry's retention
            // bound refreshes with the re-run's own header).
            self.account_removal(peer, &old);
        }
        self.put_accounted(
            peer,
            session,
            seq,
            StoredReply::Single(reply.clone()),
            keep_until(deadline_ms),
        );
        self.enforce_budgets(peer);
        reply
    }

    /// Record a streaming reply: the id is remembered as executed
    /// only, with no payload (REVIEW.md R5). The messages are not
    /// hashed, not counted, not kept: a live stream's frames live in
    /// the outbox, and a finished stream's duplicate is answered with
    /// CODE_REPAIR_UNAVAILABLE (protocol.md, section 6).
    /// `deadline_ms` is the request header's absolute deadline (see
    /// `record_or_replay`). Stored at any seq, below the base too
    /// (REVIEW.md R3): the marker is what lets a below-base re-send
    /// inside its deadline be answered at all.
    pub fn record_stream(&mut self, peer: u64, request_id: u64, deadline_ms: u64) {
        let (session, seq) = split_id(request_id);
        self.clear_repairing((peer, session, seq));
        let Some(win) = self.ensure_window(peer, session) else {
            return;
        };
        if win.get(seq).is_some() {
            // Already recorded: a Single must not be overwritten by
            // a payload-less marker.
            return;
        }
        self.put_accounted(
            peer,
            session,
            seq,
            StoredReply::Streamed,
            keep_until(deadline_ms),
        );
        self.enforce_budgets(peer);
    }

    /// Return the stored reply for a replayed (peer, request id).
    pub fn stored(&self, peer: u64, request_id: u64) -> Option<StoredReply> {
        let (session, seq) = split_id(request_id);
        self.sessions.get(&(peer, session))?.get(seq).cloned()
    }

    /// Whether an entry exists for (peer, request id): no clone.
    pub fn contains(&self, peer: u64, request_id: u64) -> bool {
        let (session, seq) = split_id(request_id);
        self.sessions
            .get(&(peer, session))
            .map(|w| w.get(seq).is_some())
            .unwrap_or(false)
    }

    /// Whether the table holds ANY trace of (peer, request id): a
    /// stored reply, an admitted seq not yet consumed by the base,
    /// or a seq already below the base (processed). The server's
    /// assembly path uses it to recognize the first fragment of an
    /// id it has already taken (the r2 wedge: a probe or re-send
    /// for an assembly that expired) -- such a fragment's fresh
    /// assembly answers the coverage bitmap at once instead of
    /// silence, so the client re-sends without waiting out its
    /// next PTO.
    pub fn seen(&self, peer: u64, request_id: u64) -> bool {
        let (session, seq) = split_id(request_id);
        let Some(win) = self.sessions.get(&(peer, session)) else {
            return false;
        };
        if win.get(seq).is_some() || seq < win.base {
            return true;
        }
        // Same live-span guard `admit` applies (a seq a full ring
        // ahead of the base would alias another seq's bit).
        seq >= win.base
            && ((seq - win.base) as usize) < win.admitted.len()
            && win.admitted[(seq as usize) % win.admitted.len()]
    }

    pub fn len(&self) -> usize {
        self.total_entries
    }

    /// The body bytes held across all entries: body bytes for single
    /// replies, zero for a streamed marker (no payload). Maintained
    /// incrementally at insert/replace/prune.
    pub fn held_bytes(&self) -> usize {
        self.total_held
    }

    pub fn is_empty(&self) -> bool {
        self.total_entries == 0
    }
}

/// Client-side in-flight request record.
#[derive(Clone, Debug)]
pub struct InFlight {
    pub request_id: u64,
    pub packet_number: u64,
    /// Operation kind paired with its wire dispatch tag (the byte the
    /// server dispatches on); needed to rebuild the datagram for a
    /// retransmit (protocol.md, section 7).
    pub op: Op,
    /// Absolute deadline in ms; 0 means no deadline (never expires).
    pub deadline_ms: u64,
    pub payload: bytes::Bytes,
    pub message_seq: u32,
    /// The request header's flags byte: carried so the retransmit
    /// rebuilds the datagram with the same idempotency marking.
    pub flags: u8,
    pub tenant: u64,
    pub epoch: u64,
    /// Time (ms) of the most recent send: the first, or the latest
    /// retransmit. The resend timer re-sends a small request that has
    /// gone silent this long (protocol.md, section 7).
    pub sent_ms: u64,
    /// Time (ms) of the FIRST send, never re-stamped: the RTT
    /// sample on ack comes from this (Karn's rule -- a retransmitted
    /// packet is sampled from its original transmission only, or the
    /// sample confounds RTT with resend delay). 0 = no original
    /// stamp (the entry predates the field or was inserted without).
    pub original_sent_ms: u64,
    /// Microsecond stamps alongside the ms ones (session us clock
    /// when wired, else ms*1000): the resend timer and the RTT
    /// sampler prefer these when a us clock is wired.
    pub sent_us: u64,
    pub original_sent_us: u64,
    /// Whether the entry was retransmitted (probed or re-sent) since
    /// its first send (REVIEW.md R2, Karn's rule): a retransmitted
    /// exchange yields NO RTT sample on its ack. Under the R2 wedge a
    /// loss-stalled request's recovery completed seconds after the
    /// original send, and the whole stall was sampled in -- srtt and
    /// the PTO interval ratcheted with every recovery. Only a
    /// never-retransmitted exchange measures the path.
    pub retransmitted: bool,
    /// Server assembly coverage report for a fragmented streamed
    /// request (REPAIR_STEP_BYTES steps, see Frame::AsmReport):
    /// the retransmit path re-sends only uncovered steps.
    /// None until the server answers a repair probe.
    pub asm_bitmap: Option<u64>,
    /// Repair probes sent without a (fresh) bitmap: the client
    /// probes at most twice, then falls back to whole-payload
    /// resend (a lost report must not wedge recovery).
    pub asm_probes: u32,
    /// Poll-clock ms when the current `asm_bitmap` arrived:
    /// stale bitmaps (assembly may have expired since) are
    /// dropped back to probing.
    pub asm_bitmap_ms: u64,
    /// The bitmap of the previous report for this entry (C10,
    /// REVIEW.md R2): the PTO backoff resets only when a report
    /// holds MORE steps than the last one -- an unchanged or
    /// shrunken bitmap is not progress, and an all-covered one
    /// never is (C6).
    pub asm_prev_bitmap: Option<u64>,
    /// Poll-clock ms of the last report-driven re-send for this
    /// entry (REVIEW.md R25): a report whose bitmap is UNCHANGED
    /// since the previous one re-sends only after a doubling
    /// interval from it, capped by the PTO ceiling (decision D7).
    /// 0 = none yet.
    pub asm_repeat_ms: u64,
    /// Consecutive UNCHANGED reports acted on (REVIEW.md R25): the
    /// repeat interval doubles per one of these. A changed report
    /// (the first, or newly missing steps) re-sends at once and
    /// resets it.
    pub asm_repeat_shift: u32,
}

impl InFlight {
    /// C6 (REVIEW.md R2): whether the entry's assembly coverage is
    /// FRESH and COMPLETE -- every REPAIR_STEP_BYTES step of the
    /// payload is set within the bitmap's freshness window. Such an
    /// entry has no repair set: the server holds the whole request,
    /// every retransmit would derive an empty repair set, and the
    /// client must simply wait for the reply under its normal
    /// deadline. The empty-repair-set no-op in `retransmit_entry` is
    /// what turns a settled entry into a counted no-op (and keeps
    /// packet numbers, send clocks and the backoff alone); the stall
    /// predicates deliberately do NOT skip settled entries -- an
    /// all-covered REQUEST bitmap says nothing about the REPLY, and
    /// skipping settled entries there stranded the reply chase (the
    /// C6 regression, REVIEW.md R2).
    pub fn repair_settled(&self, now_ms: u64) -> bool {
        let Some(bitmap) = self.asm_bitmap else {
            return false;
        };
        if now_ms.saturating_sub(self.asm_bitmap_ms) > ASM_BITMAP_FRESH_MS {
            return false;
        }
        let steps = (self.payload.len() as u32).div_ceil(REPAIR_STEP_BYTES as u32);
        (0..steps).all(|k| k < 64 && bitmap & (1u64 << k) != 0)
    }
}

/// Client-side in-flight table, ordered by deadline so the expiry scan
/// visits only entries with a deadline at or before `now_ms`. The
/// secondary id -> deadline index makes remove/get O(log n): the
/// primary key embeds the deadline, which a reply-path lookup by
/// request id alone does not know (a linear scan per reply was the
/// old cost).
#[derive(Default)]
pub struct InFlightTable {
    entries: BTreeMap<(u64, u64), InFlight>,
    by_id: FxHashMap<u64, u64>,
}

impl InFlightTable {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&mut self, entry: InFlight) {
        self.by_id.insert(entry.request_id, entry.deadline_ms);
        self.entries.insert((entry.deadline_ms, entry.request_id), entry);
    }

    pub fn remove(&mut self, request_id: u64) -> Option<InFlight> {
        let deadline = self.by_id.remove(&request_id)?;
        self.entries.remove(&(deadline, request_id))
    }

    pub fn get(&mut self, request_id: u64) -> Option<&InFlight> {
        let deadline = *self.by_id.get(&request_id)?;
        self.entries.get(&(deadline, request_id))
    }

    pub fn get_mut(&mut self, request_id: u64) -> Option<&mut InFlight> {
        let deadline = *self.by_id.get(&request_id)?;
        self.entries.get_mut(&(deadline, request_id))
    }

    /// The packet number one in-flight request last went out under,
    /// read without cloning the entry (the payload copy of a
    /// `.cloned()` is pure waste; design.md, N20).
    pub fn packet_number(&self, request_id: u64) -> Option<u64> {
        let deadline = *self.by_id.get(&request_id)?;
        self.entries
            .get(&(deadline, request_id))
            .map(|e| e.packet_number)
    }

    /// Every entry, in deadline order. The retransmit scan uses this to
    /// find requests whose packet was declared lost.
    pub fn all(&self) -> Vec<&InFlight> {
        self.entries.values().collect()
    }

    /// Re-stamp one entry's packet number after a retransmit (the wire
    /// packet number is fresh; the old one was released).
    pub fn set_packet_number(&mut self, request_id: u64, packet_number: u64) {
        if let Some(deadline) = self.by_id.get(&request_id).copied() {
            if let Some(entry) = self.entries.get_mut(&(deadline, request_id)) {
                entry.packet_number = packet_number;
            }
        }
    }

    /// Re-stamp one entry's send time after a retransmit, so the
    /// resend timer measures the next interval from the latest attempt.
    pub fn set_sent_ms(&mut self, request_id: u64, sent_ms: u64, sent_us: u64) {
        if let Some(deadline) = self.by_id.get(&request_id).copied() {
            if let Some(entry) = self.entries.get_mut(&(deadline, request_id)) {
                entry.sent_ms = sent_ms;
                entry.sent_us = sent_us;
            }
        }
    }

    /// Whether any retransmittable request (small, or streamed
    /// with a retained payload) has gone silent past the resend
    /// interval and is still within its deadline: the cheap,
    /// allocation-free pre-check the resend timer runs before it
    /// builds a retransmit batch. A settled entry (all-covered
    /// request bitmap) counts too (C6 fix, REVIEW.md R2): its REPLY
    /// may still be missing, and the reply chase must go on.
    pub fn any_stalled(&self, now_ms: u64, interval_ms: u64) -> bool {
        self.entries.values().any(|e| {
            (e.op.is_small()
                || (e.op.is_streaming() && !e.payload.is_empty()))
                && now_ms >= e.sent_ms + interval_ms
                && (e.deadline_ms == 0 || now_ms < e.deadline_ms)
        })
    }

    /// us-clock variant of `any_stalled`: silence measured on the
    /// us stamps; the deadline check stays in ms via `now_ms`. Like
    /// `any_stalled`, a settled entry counts (C6 fix, REVIEW.md R2):
    /// the reply chase never stops on the request's bitmap.
    pub fn any_stalled_us(&self, now_us: u64, interval_us: u64, now_ms: u64) -> bool {
        self.entries.values().any(|e| {
            (e.op.is_small()
                || (e.op.is_streaming() && !e.payload.is_empty()))
                && now_us >= e.sent_us.saturating_add(interval_us)
                && (e.deadline_ms == 0 || now_ms < e.deadline_ms)
        })
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Whether the table is empty.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Remove and return the entries whose deadline is at or before
    /// `now_ms`. Entries with deadline 0 are never expired. The caller
    /// needs the whole entry (the packet number, to release the credit).
    pub fn expired(&mut self, now_ms: u64) -> Vec<InFlight> {
        let now_key = (now_ms, u64::MAX);
        let keys: Vec<(u64, u64)> = self
            .entries
            .range(..=now_key)
            .filter(|(_, e)| e.deadline_ms != 0)
            .map(|(k, _)| *k)
            .collect();
        let mut expired = Vec::with_capacity(keys.len());
        for key in keys {
            if let Some(entry) = self.entries.remove(&key) {
                self.by_id.remove(&entry.request_id);
                expired.push(entry);
            }
        }
        expired.sort_unstable_by_key(|e| e.request_id);
        expired
    }
}

#[cfg(test)]
#[path = "dispatch_tests.rs"]
mod tests;
