//! The lane event ring: an always-compiled-in, free-when-off
//! diagnostic trace for one lane. A bounded ring of fixed 32-byte
//! records the owning lane thread appends to and a dump reads back in
//! insertion order, so a stall is debugged by zooming into one
//! request at runtime instead of rebuilding.
//!
//! Off cost is one predictable branch (the `level` load compares
//! against the event class; measured on this machine: ~0 ps, within
//! noise of an empty loop). With a scope filter the ~99% of events
//! that miss the filter stop there (~50 ps); recording every event is
//! ~100 ps. `tracing` costs 10-16 ps per call even when OFF, which is
//! why the lane does not use it: the hot path must be one branch and
//! nothing else.
//!
//! Fields are tuned by a debugger or a lane-side dump command on a
//! LIVE process: `level` turns classes on, `scope_mask`/`scope_val`
//! narrow recording to one request id (`(rid & mask) == val`).

use std::cell::UnsafeCell;
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};

/// Event classes, ordered so that "level N" enables classes 0..=N.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ev {
    Rx = 0,
    Tx = 1,
    Slot = 2,
    Win = 3,
    Grant = 4,
    Limit = 5,
    /// A server operation (the snode handlers): put/get admit and
    /// outcome, one list call. `a` is the op code (snode's `OP_*`
    /// constants), `b` the payload byte count -- or the reply status
    /// code on a failed op. Level 6 (Op) enables every class
    /// 0..=Op; a lane-level dump prints `a` with its op name.
    Op = 6,
    /// A lane stall (the watchdog in snode's `LaneTask`): STALL_ROUNDS
    /// consecutive unproductive rounds with work outstanding.
    /// `a` = consecutive unproductive rounds, `b` = a bit summary of
    /// what was outstanding when it fired (1: completions parked in
    /// some inbox/catch-all, 2: SQEs queued unsent on the ring,
    /// 4: backend tickets in flight). Recorded once per stall
    /// episode; the stderr line and the lane's `stalls` counter fire
    /// with it. Level 7 (Stall) enables every class 0..=Stall.
    Stall = 7,
}

/// One event: 32 bytes, four plain integers, no formatting, no clock.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct Rec {
    pub ev: u8,
    pub lane: u8,
    pub _r: [u8; 2],
    pub rid: u64,
    pub a: u64,
    pub b: u64,
}

/// One lane's event ring. ONE writer: the owning lane thread, the
/// same discipline `BufArena` documents in `buf` (the session and its
/// bearer are driven from exactly one thread, and the `Arc` only ever
/// lands there). `rec` takes `&self` so the bearer and the session
/// share one `Arc` without a lock; `cursor` and the record slots are
/// written only by the lane thread. A dump may run on the lane thread
/// (like the profile print reading bearer state) and races the
/// writes: a torn record is possible and acceptable -- records are
/// plain integers, the sequence numbers stay monotonic, and a torn
/// line is a fair price for dumping without stopping the lane. Send
/// is auto (every field is Send). Sync is a manual impl for the same
/// reason `BufArena::Inner` has one: `Arc<T>` is only `Send` when `T`
/// is `Send + Sync`, and the session/bearer must carry the ring in an
/// `Arc` across the lane handoff. It does NOT make concurrent writes
/// sound -- the one-writer discipline above is what does; the impl
/// only lets a `&TraceRing` reach a dumper thread (or another
/// session-side site) without a lock.
pub struct TraceRing {
    buf: UnsafeCell<Box<[Rec]>>,
    mask: u64,
    cap: u64,
    /// Sequence counter; index = cursor & mask. Monotonic, never
    /// reset. Atomic so cross-thread readers (`iter`/`len`/`is_empty`)
    /// never race a plain write.
    cursor: AtomicU64,
    lane: u8,
    /// 0 = off (one branch, nothing else). Level N enables Ev <= N.
    pub level: AtomicU8,
    /// Scope filter: an event is recorded only if
    /// (rid & scope_mask) == scope_val. mask 0 matches everything
    /// (the default).
    pub scope_mask: AtomicU64,
    pub scope_val: AtomicU64,
}

// SAFETY: one lane thread owns the ring by reactor discipline (the
// session and its bearer are driven from exactly one thread; cursor
// and the record slots are written only there), the same discipline
// `BufArena::Inner` documents in `buf`. Sync lets a dump thread call
// `iter` racing the writer (torn records acceptable, documented on
// the struct); `level`/`scope_*` are atomics. No impl grants a
// second writer.
unsafe impl Sync for TraceRing {}

impl TraceRing {
    pub fn new(lane: u8, capacity_pow2: u32) -> Self {
        let cap = 1u64 << capacity_pow2;
        Self {
            buf: UnsafeCell::new(
                vec![
                    Rec {
                        ev: 0,
                        lane: 0,
                        _r: [0; 2],
                        rid: 0,
                        a: 0,
                        b: 0,
                    };
                    cap as usize
                ]
                .into_boxed_slice(),
            ),
            mask: cap - 1,
            cap,
            cursor: AtomicU64::new(0),
            lane,
            level: AtomicU8::new(0),
            scope_mask: AtomicU64::new(0),
            scope_val: AtomicU64::new(0),
        }
    }

    /// Turn classes on from code (a server flag, a lane-side dump
    /// command) instead of a debugger's pen: level 0 = off, N =
    /// classes 0..=N record. Not a hot-path change: `enabled` reads
    /// the same atomic it always did.
    pub fn set_level(&self, level: u8) {
        self.level.store(level, Ordering::Relaxed);
    }

    /// Narrow recording from code (the zoom a server applies when
    /// asked to trace one request): only request ids with
    /// `(rid & mask) == val` record; mask 0 matches everything (the
    /// default). Two relaxed stores, no hot-path change.
    pub fn set_scope(&self, mask: u64, val: u64) {
        self.scope_mask.store(mask, Ordering::Relaxed);
        self.scope_val.store(val, Ordering::Relaxed);
    }

    /// The one hot-path check: a relaxed load and a compare. Level 0
    /// is OFF -- the plain `>=` would pass for Rx (0 >= 0), so 0 is
    /// excluded explicitly; with `ev` a compile-time constant at every
    /// call site LLVM folds this to one compare (level >= max(ev, 1)).
    /// The macro calls this first, so when off the record arguments
    /// are never evaluated and nothing else runs.
    #[inline(always)]
    pub fn enabled(&self, ev: Ev) -> bool {
        let l = self.level.load(Ordering::Relaxed);
        l != 0 && l >= ev as u8
    }

    /// Append one record. ASSUMES `enabled` already returned true (the
    /// macro checks): past the level check the only work is the scope
    /// filter and the store. With scope_mask 0 the filter degenerates
    /// to `0 == 0` and always passes -- no special case.
    pub fn rec(&self, ev: Ev, rid: u64, a: u64, b: u64) {
        if (rid & self.scope_mask.load(Ordering::Relaxed))
            != self.scope_val.load(Ordering::Relaxed)
        {
            return;
        }
        let cur = self.cursor.load(Ordering::Relaxed);
        // SAFETY: the owning lane thread is the only writer (struct
        // comment); cur & mask indexes inside the ring.
        unsafe {
            (*self.buf.get())[(cur & self.mask) as usize] = Rec {
                ev: ev as u8,
                lane: self.lane,
                _r: [0; 2],
                rid,
                a,
                b,
            };
        }
        self.cursor.store(cur.wrapping_add(1), Ordering::Release);
    }

    /// Oldest live record to newest, as (absolute sequence, record),
    /// insertion order. RACES the lane's plain stores (struct
    /// comment): a record under the writer's pen may be torn.
    pub fn iter(&self) -> impl Iterator<Item = (u64, Rec)> + '_ {
        let cur = self.cursor.load(Ordering::Acquire);
        let start = cur - self.cap.min(cur);
        let buf = self.buf.get();
        let mask = self.mask;
        (start..cur).map(move |seq| {
            // SAFETY: read-only racing the lane's plain stores, as
            // documented on the struct.
            (seq, unsafe { (*buf)[(seq & mask) as usize] })
        })
    }

    pub fn len(&self) -> usize {
        self.cap.min(self.cursor.load(Ordering::Relaxed)) as usize
    }

    pub fn is_empty(&self) -> bool {
        self.cursor.load(Ordering::Relaxed) == 0
    }

    pub fn capacity(&self) -> usize {
        self.cap as usize
    }

    /// The ONLY place formatting happens, at dump time, never on the
    /// hot path: `{seq:>12} lane{lane} {EV:<5} rid={rid:<20} a={} b={}`.
    /// A class-Op record reads `... op=<name> code=<a> b=<b>` instead
    /// of the bare `a=`/`b=`: the op name, the op code, the byte
    /// count (or the status code on a failed op).
    pub fn format(&self, seq: u64, r: Rec) -> String {
        let head = format!(
            "{:>12} lane{} {:<5} rid={:<20}",
            seq,
            r.lane,
            ev_name(r.ev),
            r.rid
        );
        if r.ev == Ev::Op as u8 {
            format!("{} op={:<10} code={} b={}", head, op_name(r.a), r.a, r.b)
        } else {
            format!("{} a={} b={}", head, r.a, r.b)
        }
    }
}

/// Ev names for `format`; an unknown byte is a torn or foreign record.
fn ev_name(ev: u8) -> &'static str {
    match ev {
        0 => "Rx",
        1 => "Tx",
        2 => "Slot",
        3 => "Win",
        4 => "Grant",
        5 => "Limit",
        6 => "Op",
        7 => "Stall",
        _ => "?",
    }
}

/// Op names for class `Op` (`format`): the server operation codes,
/// defined by snode's `OP_*` constants (a snode test pins the
/// constants to these names, so recording and dumping cannot
/// drift). An unknown code is a torn or future record.
fn op_name(a: u64) -> &'static str {
    match a {
        1 => "put_admit",
        2 => "put_done",
        3 => "put_err",
        4 => "get_admit",
        5 => "get_found",
        6 => "get_missing",
        7 => "get_err",
        8 => "list",
        _ => "?",
    }
}

/// Record one event if the ring's level enables the class. The level
/// check is the FIRST thing: when off, `$a`/`$b` are not evaluated
/// and nothing but the one branch runs.
#[macro_export]
macro_rules! trace {
    ($ring:expr, $ev:expr, $rid:expr, $a:expr, $b:expr) => {
        if $ring.enabled($ev) {
            $ring.rec($ev, $rid, $a, $b);
        }
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn off_records_nothing() {
        let ring = TraceRing::new(7, 4);
        assert!(ring.is_empty());
        assert!(!ring.enabled(Ev::Rx));
        trace!(ring, Ev::Rx, 1, 2, 3);
        trace!(ring, Ev::Limit, 4, 5, 6);
        assert!(ring.is_empty());
        assert_eq!(ring.iter().count(), 0);
    }

    #[test]
    fn level_gates_classes() {
        let ring = TraceRing::new(0, 4);
        ring.level.store(Ev::Slot as u8, Ordering::Relaxed);
        trace!(ring, Ev::Rx, 1, 0, 0);
        trace!(ring, Ev::Tx, 2, 0, 0);
        trace!(ring, Ev::Slot, 3, 0, 0);
        trace!(ring, Ev::Win, 4, 0, 0);
        trace!(ring, Ev::Grant, 5, 0, 0);
        trace!(ring, Ev::Limit, 6, 0, 0);
        let evs: Vec<u8> = ring.iter().map(|(_, r)| r.ev).collect();
        assert_eq!(evs, vec![Ev::Rx as u8, Ev::Tx as u8, Ev::Slot as u8]);
    }

    #[test]
    fn scope_filter_matches_only_masked_rids() {
        let ring = TraceRing::new(0, 8);
        ring.level.store(Ev::Limit as u8, Ordering::Relaxed);
        ring.scope_mask.store(0xFF, Ordering::Relaxed);
        ring.scope_val.store(0x11, Ordering::Relaxed);
        trace!(ring, Ev::Win, 0x11, 0, 0);
        trace!(ring, Ev::Win, 0x211, 0, 0);
        trace!(ring, Ev::Win, 0x12, 0, 0);
        trace!(ring, Ev::Win, 0xFF11, 0, 0);
        let rids: Vec<u64> = ring.iter().map(|(_, r)| r.rid).collect();
        assert_eq!(rids, vec![0x11, 0x211, 0xFF11]);
    }

    #[test]
    fn ring_wraps_and_iter_is_insertion_order() {
        let ring = TraceRing::new(0, 2); // capacity 4
        assert_eq!(ring.capacity(), 4);
        ring.level.store(Ev::Limit as u8, Ordering::Relaxed);
        for i in 0..10u64 {
            trace!(ring, Ev::Win, i, i * 2, i * 3);
        }
        assert_eq!(ring.len(), 4);
        let got: Vec<(u64, u64)> = ring
            .iter()
            .map(|(seq, r)| (seq, r.rid))
            .collect();
        assert_eq!(got, vec![(6, 6), (7, 7), (8, 8), (9, 9)]);
    }

    #[test]
    fn set_level_and_set_scope_work_from_code() {
        let ring = TraceRing::new(3, 4);
        assert!(!ring.enabled(Ev::Op));
        ring.set_level(Ev::Limit as u8);
        assert!(ring.enabled(Ev::Limit));
        assert!(!ring.enabled(Ev::Op), "a level below Op must not enable Op");
        ring.set_level(Ev::Op as u8);
        assert!(ring.enabled(Ev::Op));
        assert!(ring.enabled(Ev::Rx), "level Op enables every class");
        ring.set_level(0);
        assert!(!ring.enabled(Ev::Rx), "level 0 is off");

        // set_scope: the exact-match zoom on one request id, and the
        // lane number still travels on every record.
        ring.set_level(Ev::Op as u8);
        ring.set_scope(u64::MAX, 7);
        trace!(ring, Ev::Op, 7, 1, 2);
        trace!(ring, Ev::Op, 8, 1, 2);
        let rids: Vec<u64> = ring.iter().map(|(_, r)| r.rid).collect();
        assert_eq!(rids, vec![7]);
        assert_eq!(ring.iter().next().unwrap().1.lane, 3);
    }

    #[test]
    fn op_records_format_with_name_code_and_b() {
        let ring = TraceRing::new(0, 4);
        ring.set_level(Ev::Op as u8);
        trace!(ring, Ev::Op, 0xAB, 2, 16384);
        let (seq, r) = ring.iter().next().unwrap();
        assert_eq!(r.ev, Ev::Op as u8);
        let line = ring.format(seq, r);
        assert!(line.contains("Op"), "{line}");
        assert!(line.contains("put_done"), "{line}");
        assert!(line.contains("code=2"), "{line}");
        assert!(line.contains("b=16384"), "{line}");
        assert!(line.contains("rid=171 "), "{line}");

        // An unknown op code (torn or future record) keeps the shape
        // without lying about a name.
        let torn = Rec {
            ev: Ev::Op as u8,
            lane: 0,
            _r: [0; 2],
            rid: 1,
            a: 99,
            b: 5,
        };
        let line = ring.format(1, torn);
        assert!(line.contains("op=? "), "{line}");
        assert!(line.contains("code=99"), "{line}");
    }

    #[test]
    fn stall_records_and_formats_with_level_ordering_intact() {
        let ring = TraceRing::new(1, 4);
        ring.set_level(Ev::Stall as u8);
        trace!(ring, Ev::Stall, 0, 1000, 3);
        let (seq, r) = ring.iter().next().unwrap();
        assert_eq!(r.ev, Ev::Stall as u8);
        assert_eq!(r.a, 1000, "a = consecutive rounds");
        assert_eq!(r.b, 3, "b = the outstanding-work bit summary");
        let line = ring.format(seq, r);
        assert!(line.contains("Stall"), "{line}");
        assert!(line.contains("a=1000"), "{line}");
        assert!(line.contains("b=3"), "{line}");

        // Level ordering intact: Op (6) does not enable Stall (7);
        // Stall enables every class below it.
        let ring2 = TraceRing::new(2, 4);
        ring2.set_level(Ev::Op as u8);
        assert!(!ring2.enabled(Ev::Stall), "level Op must not enable Stall");
        ring2.set_level(Ev::Stall as u8);
        assert!(ring2.enabled(Ev::Op), "level Stall enables every class");
        assert!(ring2.enabled(Ev::Rx), "level Stall enables every class");
    }

    #[test]
    fn args_not_evaluated_when_disabled() {
        let ring = TraceRing::new(0, 4);
        let mut count = 0u32;
        trace!(ring, Ev::Rx, 1, {
            count += 1;
            count as u64
        }, 0);
        assert_eq!(count, 0, "level 0 must not evaluate the record args");
        assert!(ring.is_empty());
        ring.level.store(Ev::Limit as u8, Ordering::Relaxed);
        trace!(ring, Ev::Rx, 1, {
            count += 1;
            count as u64
        }, 0);
        trace!(ring, Ev::Tx, 2, {
            count += 1;
            count as u64
        }, 0);
        trace!(ring, Ev::Slot, 3, {
            count += 1;
            count as u64
        }, 0);
        assert_eq!(count, 3, "one arg evaluation per recorded event");
        assert_eq!(ring.len(), 3);
    }
}
