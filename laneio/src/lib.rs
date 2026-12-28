//! laneio: one io_uring ring per lane, borrowable by completion
//! sources.
//!
//! A server lane drives ONE io_uring ring. Every producer of I/O on
//! the lane -- the network bearer, the block device behind the
//! segment store -- submits through this ring and reaps its OWN
//! completions back by domain tag (the top 16 bits of `user_data`,
//! see `domains`). Neither producer knows the other: each holds an
//! `Arc<Ring>` and speaks to it through `Source` (the borrow) or the
//! ring's own methods (the ownership). The ring is the completion
//! source abstraction for one lane loop serving several I/O domains
//! on one ring.
//!
//! THE LOOP CONTRACT (each round, on the one lane thread):
//!
//! 1. every source queues what it can via `Source::push_sqes` (or
//!    `push_sqe` one at a time);
//! 2. the LOOP calls `Ring::submit()` ONCE if `Ring::queued()` says
//!    SQEs are sitting unsent on the ring -- one submit per round
//!    covers every domain;
//! 3. the loop reaps the completion queue and `Ring::park`s every
//!    CQE it does not consume itself, then dispatches completions
//!    in bulk by domain (`Ring::take`);
//! 4. a source NEVER reads the ring's completion queue and NEVER
//!    waits on it: blocking waits belong to the loop (`Ring::wait`).
//!    A source may still call `submit()` on cold/standalone paths
//!    (its own poll boundary, its deferred-submit boundary), just
//!    not as the serving path of another source's round.
//!
//! ONE-WRITER DISCIPLINE (documented like `BufArena`/`TraceRing` in
//! the reactor): the ring is driven from exactly one thread per
//! lane, so `RingState` lives in an `UnsafeCell` with `unsafe impl
//! Sync for Ring {}` (no `Mutex` on the per-lane hot path). It
//! exists so the `Arc<Ring>` can be held by both the bearer and the
//! device and moved across the lane's thread spawn. Never call a
//! user closure that could re-enter `Ring` while holding
//! `&mut RingState`.

#![deny(unused_must_use)]

use std::cell::Cell;
use std::cell::UnsafeCell;
use std::collections::VecDeque;
use std::io;
use std::sync::atomic::Ordering;
use std::sync::Arc;

pub mod domains;
pub mod enters;
pub mod fixed_bufs;
pub mod framing;
pub mod guard;
pub mod resources;
pub mod runtime;
pub mod stream;
pub mod tcp;
pub mod wake;

pub use domains::{domain_of, tag, DOMAIN_DEVICE, DOMAIN_NETWORK, DOMAIN_TCP, DOMAIN_WAKE};
pub use guard::{assert_not_on_lane_thread, enter_lane_thread, is_on_lane_thread, LaneThreadGuard};
pub use fixed_bufs::{
    FixedBufLease, FixedReadPool, DEFAULT_FIXED_READ_SLOTS, DEFAULT_FIXED_READ_SLOT_SIZE,
};
pub use framing::{
    decode_frame_from, encode_frame_into, maybe_shrink_scratch, try_reserve_frame,
    DEFAULT_SCRATCH_SHRINK_THRESHOLD, FRAME_HEADER_LEN, MAX_FRAME_BYTES,
};
pub use resources::{
    quarantined_resource_count, BearerLease, DrainProof, PinnedIoResource, RingToken,
    RING_TOKEN_ID_MASK,
};
pub use runtime::{CrossLaneMesh, LaneHandle, LaneMeshHandle, LaneRuntime, LaneRuntimeConfig};
pub use stream::{
    ConnConfig, DrainReport, FiberStep, FiberTcpStream, ListenerConfig, TcpConnId, TcpEvent,
    TcpFiberTable, TcpListenerId, TcpOwnerTag, TcpStreamDriver, TcpStreamOp,
};
pub use tcp::{attach_reuseport_cbpf_src_port, SockAddrStorage, TcpCompletion, TcpSource};
pub use wake::{rtrb_push_with_retry, LaneWaker, WakingProducer};

/// What one I/O domain (bearer, device) may do with the lane's
/// ring: queue SQEs, submit them, and take back the completions
/// its owner parked for it. A source never reads the ring's
/// completion queue and never waits on the ring -- a completion it
/// has not been handed (via `take_completions`) belongs to another
/// domain, and blocking waits belong to the loop (`Ring::wait`).
pub trait Source: Send + Sync {
    /// The domain this source speaks for (see `domains`): the tag
    /// its completions carry in the top 16 bits of `user_data`.
    fn domain(&self) -> u16;

    /// Queue ONE SQE on the lane ring. `false` = SQ full, nothing
    /// pushed (the entry was consumed either way: clone before
    /// retrying). The source must not submit as a side effect;
    /// submission is the loop's or the source's own boundary.
    fn push_sqe(&self, entry: io_uring::squeue::Entry) -> bool;

    /// Queue as many of `entries` as the SQ accepts, oldest first,
    /// in one ring borrow. Returns how many were pushed and REMOVES
    /// exactly those from the FRONT of `entries` (what remains is
    /// the source's backlog, oldest first): the source retries the
    /// remainder next round. Default: one `push_sqe` per entry.
    fn push_sqes(&self, entries: &mut Vec<io_uring::squeue::Entry>) -> usize {
        let mut n = 0;
        while n < entries.len() && self.push_sqe(entries[n].clone()) {
            n += 1;
        }
        entries.drain(..n);
        n
    }

    /// Submit the ring's queued SQEs (all domains' -- the ring is
    /// shared). Returns the kernel's submission count.
    fn submit(&self) -> io::Result<usize>;

    /// Append THIS source's completions as `(user_data, result)`,
    /// draining them. Only completions tagged with this source's
    /// domain (see `domains`) ever arrive here; the rest stay
    /// parked for their own domain (or in the catch-all) -- a
    /// source can neither consume nor drop another domain's
    /// completion.
    fn take_completions(&self, out: &mut Vec<(u64, i32)>);

    /// Completions pending in this source's inbox: what
    /// `take_completions` would hand over right now.
    fn has_work(&self) -> bool;

    /// True while this source has SQEs queued on the ring or work
    /// of its own in flight (its own queued/in-flight state ORed
    /// in). Default `false`: sources without queued SQEs of their
    /// own. The loop uses this (and `Ring::queued`) to decide
    /// whether the round still owes a submit.
    fn has_queued(&self) -> bool {
        let _ = self;
        false
    }

    /// This source's ring enter counters as JSON (diagnostics; the
    /// shutdown path only). `None` for a source without a census.
    fn enters_json(&self) -> Option<String> {
        None
    }

    /// Return the registered fixed read-buffer pool on the backing
    /// ring, if one has been registered.
    fn read_buf_pool(&self) -> Option<Arc<FixedReadPool>> {
        None
    }

    /// Ensure a fixed read-buffer pool of `slots * slot_size` bytes is
    /// registered on the backing ring. Returns `None` if unsupported
    /// or registration fails (e.g., `ENOMEM`).
    fn ensure_read_buf_pool(&self, _slots: usize, _slot_size: usize) -> Option<Arc<FixedReadPool>> {
        None
    }

    /// Ensure a 2-class (`4 KiB` + `64 KiB`) tiered fixed read-buffer pool of
    /// up to `max_mib` MiB is registered on the backing ring. Returns `None`
    /// if unsupported or registration fails (e.g., `ENOMEM`).
    fn ensure_tiered_read_buf_pool(&self, _max_mib: usize) -> Option<Arc<FixedReadPool>> {
        None
    }
}

/// What one I/O domain can have outstanding on the lane's ring at
/// once: the budget its sizing declares (see `Budget`). `sq` is the
/// most SQEs the source can have QUEUED-UNSENT on the ring at once
/// (its own pushes sitting in the submission queue before a
/// submit); `cq` is the most completions it can have
/// issued-but-not-yet-taken at once (in flight in the kernel, or
/// parked in its domain inbox awaiting `take_completions`). These
/// are exactly the per-source demands the model prices
/// (`models/shinkansen/lanering.qnt`: `NET_SQ_DEMAND` /
/// `DEV_SQ_DEMAND` / `NET_CQ_DEMAND` / `DEV_CQ_DEMAND`) -- the ring
/// is sized to the SUM of both domains' demands plus a margin, and
/// `sized(sq, cq)` is `Budget::check`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Demand {
    /// Most SQEs this source may have unsent on the ring at once.
    pub sq: u32,
    /// Most completions this source may have outstanding-and-
    /// undispatched at once.
    pub cq: u32,
}

/// The lane ring's sizing budget: each source declares its
/// `Demand`, the budget sums them with a margin, and `check`
/// enforces the model's `sized` predicate -- each queue covers BOTH
/// domains' demands. `Ring::for_budget` refuses to build a ring
/// whose queues could not hold the declared demand (an undersized
/// CQ is not a slow ring: the kernel DROPS the overflow completion,
/// and a dropped multishot `!MORE` leaves the ring permanently
/// deaf -- see `Budget::check` and the model's
/// `overflow_never_enabled`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Budget {
    network: Demand,
    device: Demand,
    margin_sq: u32,
    margin_cq: u32,
}

impl Budget {
    /// A budget from both domains' demands and the SQ/CQ margins
    /// (housekeeping SQEs such as cancels, and headroom against
    /// completion bursts).
    pub fn new(network: Demand, device: Demand, margin_sq: u32, margin_cq: u32) -> Self {
        Self {
            network,
            device,
            margin_sq,
            margin_cq,
        }
    }

    /// The network domain's demand.
    pub fn network(&self) -> Demand {
        self.network
    }

    /// The device domain's demand.
    pub fn device(&self) -> Demand {
        self.device
    }

    /// The SQ size this budget calls for: the summed SQ demand plus
    /// the SQ margin. Saturating on overflow -- `check` is what
    /// refuses a budget whose true sum exceeds `u32`.
    pub fn sq(&self) -> u32 {
        self.network
            .sq
            .saturating_add(self.device.sq)
            .saturating_add(self.margin_sq)
    }

    /// The CQ size this budget calls for: the summed CQ demand plus
    /// the CQ margin. Saturating on overflow -- `check` is what
    /// refuses a budget whose true sum exceeds `u32`.
    pub fn cq(&self) -> u32 {
        self.network
            .cq
            .saturating_add(self.device.cq)
            .saturating_add(self.margin_cq)
    }

    /// The model's `sized` predicate: the budget's sizes cover the
    /// summed demands -- `sq >= sum(demands.sq)` and
    /// `cq >= sum(demands.cq)`. `Err` names the side that falls
    /// short. With a genuinely-built budget (demands + margins) this
    /// can only fail on a demand sum that overflows `u32` (the
    /// saturating `sq()`/`cq()` land below the true demand sum); the
    /// error is still exact: name the side, refuse the build.
    pub fn check(&self) -> Result<(), String> {
        let sq_sum = self.network.sq as u64 + self.device.sq as u64;
        if (self.sq() as u64) < sq_sum {
            return Err(format!(
                "ring budget too small: SQ {} < SQ demand sum {} (network {} + device {})",
                self.sq(),
                sq_sum,
                self.network.sq,
                self.device.sq
            ));
        }
        let cq_sum = self.network.cq as u64 + self.device.cq as u64;
        if (self.cq() as u64) < cq_sum {
            return Err(format!(
                "ring budget too small: CQ {} < CQ demand sum {} (network {} + device {})",
                self.cq(),
                cq_sum,
                self.network.cq,
                self.device.cq
            ));
        }
        Ok(())
    }
}

/// The lane's one io_uring ring plus one completion inbox per
/// registered domain, behind `UnsafeCell` (see the one-writer
/// discipline in the crate docs).
pub struct Ring {
    state: UnsafeCell<RingState>,
    in_with: Cell<bool>,
    /// SQ and CQ entry counts the ring was BUILT for (the values
    /// `new`/`for_budget` were given; on the old-kernel plain-ring
    /// fallback the SQ is actually sized at `cq_entries` -- the
    /// recorded values stay the builder's intent, the read-back the
    /// sizing callers report).
    sq_entries: u32,
    cq_entries: u32,
    /// The budget this ring was built from (`for_budget`), if any:
    /// lets an attacher learn the network's reserve without
    /// re-deriving it (`network_sq_demand`). `None` for plain-
    /// constructed rings (tests, standalone).
    budget: Option<Budget>,
    /// io_uring_enter counters, one per call site (see `enters`):
    /// per-INSTANCE, so a snapshot names exactly what this ring
    /// paid -- the server's shared lane ring is the one that
    /// matters. Relaxed atomics, outside `RingState`: read
    /// without borrowing state (shutdown paths only).
    sites: [enters::Site; enters::N_SITES],
    /// CQEs harvested off this ring (drained out of the kernel CQ
    /// by the bearer's reap or the device's standalone harvest).
    cqes: std::sync::atomic::AtomicU64,
    /// True when `IORING_SETUP_TASKRUN_FLAG` is enabled on this
    /// ring (always paired with `IORING_SETUP_COOP_TASKRUN`), so
    /// `submission().taskrun()` accurately reports whether pending
    /// task-work requires an `io_uring_enter`.
    has_taskrun_flag: bool,
    /// Monotonic allocator for network bearer buffer-group IDs on shared
    /// rings (starts at 2 so standalone rings using BGID 1 never collide).
    next_bgid: Cell<u16>,
    /// Monotonic allocator for network bearer IDs carried in bits 32..47 of
    /// `DOMAIN_NETWORK` `user_data` tokens (starts at 1).
    next_bearer_id: Cell<u16>,
}

// SAFETY: A `Ring` is driven exclusively from its single owning lane
// thread (every `Arc<Ring>` clone handed to the bearer, device, or
// `RingSource` is accessed on that same thread). `Sync` is required
// so `Arc<Ring>` satisfies `Source: Send + Sync` and can move into
// the lane thread at spawn time. No method creates overlapping
// `&mut RingState` references or allows re-entry while `state_mut()`
// is live.
unsafe impl Sync for Ring {}

struct WithGuard<'a>(&'a Cell<bool>);

impl Drop for WithGuard<'_> {
    fn drop(&mut self) {
        self.0.set(false);
    }
}

#[inline]
const fn domain_idx(domain: u16) -> Option<usize> {
    match domain {
        DOMAIN_NETWORK => Some(0),
        DOMAIN_DEVICE => Some(1),
        DOMAIN_TCP => Some(2),
        DOMAIN_WAKE => Some(3),
        _ => None,
    }
}

struct RingState {
    ring: io_uring::IoUring,
    /// Registered fixed read-buffer pool for `opcode::ReadFixed`.
    /// Declared *after* `ring` so Rust drops (closes/unregisters) the
    /// `io_uring` fd before dropping this `Arc<FixedReadPool>`.
    read_pool: Option<Arc<FixedReadPool>>,
    /// One inbox per registered domain (`DOMAIN_NETWORK` = 0,
    /// `DOMAIN_DEVICE` = 1, `DOMAIN_TCP` = 2, `DOMAIN_WAKE` = 3): completions
    /// parked by the loop as `(user_data, result, flags)`, keyed by the domain
    /// their `user_data` tag names.
    inboxes: [Vec<(u64, i32, u32)>; 4],
    /// Catch-all for untagged and unknown-domain completions: kept
    /// readable via `take_unrouted` so nothing is ever dropped.
    unrouted: Vec<(u64, i32)>,
    /// Per-domain count of QUEUED-UNSENT SQEs (the tag-tracking
    /// behind `RingSource`'s fair-share cap and `queued_of`).
    /// Incremented per counted push (see `push_for`), decremented
    /// when the kernel consumes the entry.
    sq_queued: [u32; 4],
    /// The SQ's contents in QUEUE ORDER, one element per unsent
    /// entry: `Some(domain)` = counted toward that domain
    /// (`push_for`/`push_many_for`), `None` = uncounted (the plain
    /// `push`/`push_many` paths). Entries leave the SQ strictly in
    /// FIFO order (the kernel advances the ring head sequentially),
    /// so popping the front per consumed entry attributes every
    /// decrement to the right domain even when two sources
    /// interleave pushes. `sq_domains.len()` always equals the SQ's
    /// `len()` (both change together: pushes append here, kernel
    /// consumption is caught up by `resync_sq`) -- that equality is
    /// the bookkeeping's invariant; `resync_sq` re-derives it from
    /// the ring's own head/tail after every submit or wait.
    sq_domains: VecDeque<Option<u16>>,
}

impl RingState {
    /// Catch the per-domain bookkeeping up to the kernel's actual
    /// SQ consumption: the ring's head may have advanced since the
    /// last touch (any `submit`/`wait` enter consumes entries, and
    /// the kernel may consume more than `min_complete`), so the
    /// mirror is trimmed to the SQ's live length from the FRONT
    /// (consumption is FIFO), decrementing each popped entry's
    /// domain counter. THE BOOKKEEPING: `sq_queued[d]` == the
    /// number of this domain's entries currently unsent on the
    /// ring; pushes add `n` under `d` and append `n` mirrors;
    /// consumption pops mirrors and decrements. Exact under
    /// interleaved pushes of any number of sources, because both
    /// sides follow the SQ's FIFO order. Entries pushed outside the
    /// `push*` paths (raw `submission()` handles) would break the
    /// mirror-length equality -- none exist on the lane ring; the
    /// debug assert names the contract if one ever appears.
    fn resync_sq(&mut self) {
        let live = self.ring.submission().len();
        while self.sq_domains.len() > live {
            match self.sq_domains.pop_front() {
                Some(Some(d)) => {
                    if let Some(i) = domain_idx(d) {
                        self.sq_queued[i] -= 1;
                    }
                }
                Some(None) => {}
                None => break,
            }
        }
        debug_assert_eq!(
            self.sq_domains.len(),
            live,
            "SQ mirror out of sync: entries pushed outside Ring::push* are not tag-tracked"
        );
    }
}

impl Ring {
    /// Build the ring with `sq_entries` submission and
    /// `cq_entries` completion entries -- the same build sequence
    /// the network bearer uses today (`setup_coop_taskrun` +
    /// `setup_cqsize`, with the plain-ring fallback for older
    /// kernels, where the CQ size doubles as the SQ size).
    pub fn new(sq_entries: u32, cq_entries: u32) -> io::Result<Self> {
        let (ring, has_taskrun_flag) = match io_uring::IoUring::builder()
            .setup_coop_taskrun()
            .setup_taskrun_flag()
            .setup_cqsize(cq_entries)
            .build(sq_entries)
        {
            Ok(r) => (r, true),
            Err(_) => match io_uring::IoUring::builder()
                .setup_coop_taskrun()
                .setup_cqsize(cq_entries)
                .build(sq_entries)
            {
                Ok(r) => (r, false),
                // Older kernel without COOP_TASKRUN or CQSIZE: same large
                // CQ, plain ring (io_uring::new sizes CQ = entries).
                Err(_) => (io_uring::IoUring::new(cq_entries)?, false),
            },
        };
        Ok(Self {
            state: UnsafeCell::new(RingState {
                ring,
                read_pool: None,
                inboxes: [Vec::new(), Vec::new(), Vec::new(), Vec::new()],
                unrouted: Vec::new(),
                sq_queued: [0; 4],
                sq_domains: VecDeque::new(),
            }),
            in_with: Cell::new(false),
            sq_entries,
            cq_entries,
            budget: None,
            sites: std::array::from_fn(|_| enters::Site::default()),
            cqes: std::sync::atomic::AtomicU64::new(0),
            has_taskrun_flag,
            next_bgid: Cell::new(2),
            next_bearer_id: Cell::new(1),
        })
    }

    /// Allocate a unique `(bgid, bearer_id)` pair for a network bearer
    /// attached to this shared ring. Uses single-lane `Cell` counters
    /// (zero atomics, no locks).
    pub fn alloc_network_bearer_ids(&self) -> io::Result<(u16, u16)> {
        let bgid = self.next_bgid.get();
        let mut bearer_id = self.next_bearer_id.get();
        // Reserve 0x5853 to avoid colliding with AF_XDP's XSK_POLL_USER_DATA.
        if bearer_id == 0x5853 {
            bearer_id = bearer_id.wrapping_add(1);
        }
        if bgid == 0 || bearer_id == 0 {
            return Err(io::Error::new(
                io::ErrorKind::AddrNotAvailable,
                "exhausted network bearer IDs on laneio::Ring",
            ));
        }
        self.next_bgid.set(bgid.wrapping_add(1));
        self.next_bearer_id.set(bearer_id.wrapping_add(1));
        Ok((bgid, bearer_id))
    }

    /// True when `IORING_SETUP_TASKRUN_FLAG` is active on this ring,
    /// allowing userspace to skip empty `io_uring_enter` reap flushes
    /// unless `submission().taskrun()` or `cq_overflow()` is set.
    pub fn has_taskrun_flag(&self) -> bool {
        self.has_taskrun_flag
    }

    /// Build the ring from a source-declared budget: `check` first
    /// (the model's `sized`) -- an undersized budget is refused with
    /// its reason, never built (a CQ below the summed demand drops
    /// completions under load, and a dropped completion can be the
    /// multishot's final `!MORE`: permanent deafness). The budget is
    /// kept on the ring (`budget`, `network_sq_demand`) so an
    /// attacher can size its fair share from the same numbers.
    pub fn for_budget(b: &Budget) -> io::Result<Self> {
        if let Err(why) = b.check() {
            return Err(io::Error::other(why));
        }
        let mut ring = Self::new(b.sq(), b.cq())?;
        ring.budget = Some(*b);
        Ok(ring)
    }

    /// The SQ and CQ entry counts the ring was built for (what
    /// `new`/`for_budget` were given). On the old-kernel plain-ring
    /// fallback the SQ is actually sized at the CQ count; the
    /// recorded values stay the builder's stated sizes.
    pub fn budget(&self) -> (u32, u32) {
        (self.sq_entries, self.cq_entries)
    }

    /// The budget's network SQ demand, when the ring was built via
    /// `for_budget`: the reserve a fair-share cap must leave the
    /// network (`RingSource::with_cap` callers). `None` for plain-
    /// constructed rings -- the budget is unknown.
    pub fn network_sq_demand(&self) -> Option<u32> {
        self.budget.map(|b| b.network().sq)
    }

    /// Mutable state for the ring's own methods. Never hold the
    /// returned reference across a call into code that could re-enter
    /// `self` (see the one-writer discipline and `unsafe impl Sync`).
    #[inline]
    #[allow(clippy::mut_from_ref)]
    fn state_mut(&self) -> &mut RingState {
        // SAFETY: The ring is driven exclusively by its single owning
        // lane thread, so no concurrent access occurs. No method holds
        // `&mut RingState` across a re-entrant call into `self`
        // (asserted unconditionally around `Ring::with`).
        assert!(
            !self.in_with.get(),
            "re-entrant access to laneio::Ring while Ring::with closure is active"
        );
        unsafe { &mut *self.state.get() }
    }

    /// Return the registered fixed read-buffer pool, if any.
    pub fn read_buf_pool(&self) -> Option<Arc<FixedReadPool>> {
        self.state_mut().read_pool.as_ref().map(Arc::clone)
    }

    /// Ensure a fixed read-buffer pool of up to `max_slots * slot_size`
    /// bytes is registered on this ring via `register_buffers`. On
    /// registration error (e.g., `ENOMEM` under a tight `RLIMIT_MEMLOCK`),
    /// adaptively steps down through `[max_slots, 256, 128, 64, 32, 16]`
    /// (skipping values `> max_slots` and duplicates) before returning `None`.
    pub fn ensure_read_buf_pool(
        &self,
        max_slots: usize,
        slot_size: usize,
    ) -> Option<Arc<FixedReadPool>> {
        let state = self.state_mut();
        if let Some(pool) = &state.read_pool {
            return Some(Arc::clone(pool));
        }
        let mut last = 0usize;
        for slots in [max_slots, 256, 128, 64, 32, 16] {
            if slots > max_slots || slots == 0 || slots == last {
                continue;
            }
            last = slots;
            if let Ok(pool) = FixedReadPool::register(&state.ring, slots, slot_size) {
                state.read_pool = Some(Arc::clone(&pool));
                return Some(pool);
            }
        }
        None
    }

    /// Ensure a 2-class (`4 KiB` + `64 KiB`) tiered fixed read-buffer pool of
    /// up to `max_mib` MiB is registered on this ring via `register_buffers`.
    /// Steps down through `[max_mib.min(64), 32, 16, 8, 4, 2, 1]` (deduped,
    /// skipping `> max_mib` and `0`), allocating 1/4 of iovecs to `4 KiB`
    /// sub-slots and 3/4 to `64 KiB` slots.
    pub fn ensure_tiered_read_buf_pool(&self, max_mib: usize) -> Option<Arc<FixedReadPool>> {
        let state = self.state_mut();
        if let Some(pool) = &state.read_pool {
            return Some(Arc::clone(pool));
        }
        let capped = max_mib.min(64);
        let mut last = 0usize;
        for mib in [capped, 32, 16, 8, 4, 2, 1] {
            if mib > capped || mib == 0 || mib == last {
                continue;
            }
            last = mib;
            let total_iovs = mib * 16;
            let small_iovs = total_iovs / 4;
            let large_iovs = total_iovs - small_iovs;
            if let Ok(pool) = FixedReadPool::register_tiered(&state.ring, small_iovs, large_iovs) {
                state.read_pool = Some(Arc::clone(&pool));
                return Some(pool);
            }
        }
        None
    }

    /// Short exclusive scope for the ring's owner (the bearer's ring-
    /// level operations: buf-ring registration, the timed wait's
    /// submitter, params reads). `f` must not call back into `self`
    /// (panics on re-entry).
    pub fn with<R>(&self, f: impl FnOnce(&mut io_uring::IoUring) -> R) -> R {
        let state = self.state_mut();
        let _guard = {
            self.in_with.set(true);
            WithGuard(&self.in_with)
        };
        f(&mut state.ring)
    }

    /// Submit the ring's queued SQEs (every domain's). Per-domain
    /// queued counts are caught up against what the kernel consumed
    /// (see `RingState::resync_sq`).
    pub fn submit(&self) -> io::Result<usize> {
        let state = self.state_mut();
        state.resync_sq();
        let r = state.ring.submit();
        state.resync_sq();
        r
    }

    /// Counted submit: THE form every call site uses (`submit_at
    /// (enters::SITE)` names who is entering). Counting happens
    /// because the enter is issued -- never conditionally.
    pub fn submit_at(&self, site: usize) -> io::Result<usize> {
        self.sites[site].count(false);
        self.submit()
    }

    /// Counted wait: `Ring::wait` is a submit-and-wait enter (the
    /// enter submits queued SQEs on its way into the block), so the
    /// site's `both` counter takes it.
    pub fn wait_at(&self, min_complete: u32, timeout_us: u64, site: usize) -> io::Result<usize> {
        self.sites[site].count(true);
        self.wait(min_complete, timeout_us)
    }

    /// Record CQEs harvested off this ring's kernel CQ (call at
    /// each drain site, with the count drained).
    pub fn cqes_add(&self, n: u64) {
        self.cqes.fetch_add(n, Ordering::Relaxed);
    }

    /// The ring's enter-counter snapshot (plus the process' global
    /// plain-ring table). Shutdown-path / test reads only.
    pub fn enters_snapshot(&self) -> enters::Snapshot {
        enters::snapshot_for(&self.sites, &self.cqes)
    }

    /// Catch the per-domain bookkeeping up to the kernel's actual
    /// SQ consumption, then read the queued count of ONE domain:
    /// the freshness `RingSource`'s cap check needs.
    pub fn queued_of(&self, domain: u16) -> u32 {
        let state = self.state_mut();
        state.resync_sq();
        domain_idx(domain).map_or(0, |i| state.sq_queued[i])
    }

    /// Completions parked in ANY inbox or the catch-all (SQEs are
    /// NOT covered -- see `queued`/`has_pending` for the combined
    /// shapes): the watchdog's "completions parked" bit.
    pub fn parked(&self) -> bool {
        let state = self.state_mut();
        !state.inboxes[0].is_empty()
            || !state.inboxes[1].is_empty()
            || !state.inboxes[2].is_empty()
            || !state.inboxes[3].is_empty()
            || !state.unrouted.is_empty()
    }

    /// The push core, in one ring borrow: queue up to `limit`
    /// entries (usize::MAX = no cap), stopping when the SQ is full,
    /// oldest first, chunked over the io-uring crate's all-or-
    /// nothing `SubmissionQueue::push_multiple`. `counted` names
    /// the domain each pushed entry is tag-tracked under
    /// (`Some(d)`), or `None` for the uncounted plain paths.
    /// Returns how many were pushed and REMOVES exactly those from
    /// the FRONT of `entries`. BACKPRESSURE CONTRACT: what remains
    /// in `entries` (oldest first) is the caller's backlog -- retry
    /// the remainder next round. Nothing is reordered or dropped.
    fn push_core(
        &self,
        counted: Option<u16>,
        limit: usize,
        entries: &mut Vec<io_uring::squeue::Entry>,
    ) -> usize {
        let state = self.state_mut();
        state.resync_sq();
        let mut pushed = 0usize;
        while pushed < limit && !entries.is_empty() {
            let n = {
                let mut sq = state.ring.submission();
                let free = sq.capacity().saturating_sub(sq.len());
                if free == 0 {
                    break;
                }
                let n = free.min(entries.len()).min(limit - pushed);
                // SAFETY: each entry's buffers are valid for the
                // operation's duration (per-opcode contracts of the
                // submitters; this call only copies entries into the
                // ring). `free` was computed in this same ring borrow
                // and userspace is the only SQ producer, so the push
                // below cannot overflow.
                if unsafe { sq.push_multiple(&entries[..n]) }.is_err() {
                    // A kernel-side surprise: stop, keep the backlog.
                    break;
                }
                n
            };
            for _ in 0..n {
                state.sq_domains.push_back(counted);
            }
            if let Some(d) = counted {
                if let Some(i) = domain_idx(d) {
                    state.sq_queued[i] += n as u32;
                }
            }
            entries.drain(..n);
            pushed += n;
        }
        pushed
    }

    /// Queue ONE SQE on the stack without allocating a temporary `Vec`.
    fn push_one(&self, counted: Option<u16>, entry: io_uring::squeue::Entry) -> bool {
        let state = self.state_mut();
        state.resync_sq();
        {
            let mut sq = state.ring.submission();
            if sq.is_full() {
                return false;
            }
            // SAFETY: caller guarantees the entry's buffers remain valid for the
            // operation's duration; `!sq.is_full()` was checked in this scope.
            if unsafe { sq.push(&entry) }.is_err() {
                return false;
            }
        }
        state.sq_domains.push_back(counted);
        if let Some(d) = counted {
            if let Some(i) = domain_idx(d) {
                state.sq_queued[i] += 1;
            }
        }
        true
    }

    /// Queue ONE SQE counted under `domain` (a `RingSource`'s tag-
    /// tracked push). `false` = SQ full, nothing pushed.
    pub fn push_for(&self, domain: u16, entry: io_uring::squeue::Entry) -> bool {
        self.push_one(Some(domain), entry)
    }

    /// Queue entries counted under `domain` until the SQ is full,
    /// oldest first, in ONE ring borrow (see `push_core` for the
    /// backpressure contract and the bookkeeping).
    pub fn push_many_for(&self, domain: u16, entries: &mut Vec<io_uring::squeue::Entry>) -> usize {
        self.push_core(Some(domain), usize::MAX, entries)
    }

    /// Queue AT MOST `limit` entries counted under `domain` (the
    /// fair-share cap's bounded push: what a capped source may
    /// still queue), oldest first, in ONE ring borrow. Returns how
    /// many were pushed; the rest stays in `entries`, oldest first.
    pub fn push_many_capped(
        &self,
        domain: u16,
        limit: usize,
        entries: &mut Vec<io_uring::squeue::Entry>,
    ) -> usize {
        self.push_core(Some(domain), limit, entries)
    }

    /// Queue ONE SQE. `false` = SQ full, nothing pushed. NOT
    /// tag-tracked (counting is a source's own bookkeeping, see
    /// `push_for`): the entry is recorded as uncounted in the SQ
    /// mirror so the kernel's consumption stays attributable.
    pub fn push(&self, entry: io_uring::squeue::Entry) -> bool {
        self.push_one(None, entry)
    }

    /// Queue entries until the SQ is full, oldest first, in ONE
    /// ring borrow. NOT tag-tracked (see `push`). Returns how many
    /// were pushed and REMOVES exactly those from the FRONT of
    /// `entries`. BACKPRESSURE CONTRACT: what remains in `entries`
    /// (oldest first) is the source's backlog -- the source retries
    /// the remainder next round. Nothing is reordered or dropped.
    pub fn push_many(&self, entries: &mut Vec<io_uring::squeue::Entry>) -> usize {
        self.push_core(None, usize::MAX, entries)
    }

    /// True while SQEs sit unsent on the ring (any domain): the
    /// crate's pending-SQE count (`SubmissionQueue::len`, ring tail
    /// minus head -- entries pushed but not yet consumed by the
    /// kernel). Cheap: one ring borrow, two shared-memory loads.
    pub fn queued(&self) -> bool {
        self.with(|io| !io.submission().is_empty())
    }

    /// Number of SQEs currently unsent on the ring (any domain).
    pub fn sq_len(&self) -> u32 {
        self.state_mut().ring.submission().len() as u32
    }

    /// Number of CQEs currently ready in the completion queue.
    #[inline]
    pub fn cq_ready(&self) -> usize {
        self.state_mut().ring.completion().len()
    }

    /// Route one completion into its domain's inbox: the top 16
    /// bits of `user_data` name the domain (see `domains`); an
    /// untagged or unknown-domain completion goes to the catch-all
    /// (`take_unrouted`) so nothing is ever dropped.
    pub fn park(&self, user_data: u64, result: i32) {
        self.park_with_flags(user_data, result, 0);
    }

    /// Route one completion (preserving `cqe.flags()`) into its domain's inbox;
    /// an untagged or unknown-domain completion goes to the catch-all
    /// (`take_unrouted`) so nothing is ever dropped.
    pub fn park_with_flags(&self, user_data: u64, result: i32, flags: u32) {
        let state = self.state_mut();
        if let Some(i) = domain_idx(domain_of(user_data)) {
            state.inboxes[i].push((user_data, result, flags));
        } else {
            state.unrouted.push((user_data, result));
        }
    }

    /// Reap all currently ready CQEs from the kernel completion queue and
    /// park each entry (preserving `cqe.flags()`) into its domain inbox (or
    /// the catch-all). Does not flush `COOP_TASKRUN` or `cq_overflow`; pair
    /// with [`Self::wait_if_idle`] or [`Self::submit`] on the lane loop.
    ///
    /// Returns the number of CQEs reaped. Does not allocate in steady state.
    pub fn reap_and_park(&self) -> usize {
        let count = {
            let state = self.state_mut();
            let mut n = 0usize;
            for cqe in state.ring.completion() {
                let ud = cqe.user_data();
                let result = cqe.result();
                let flags = cqe.flags();
                if let Some(idx) = domain_idx(domain_of(ud)) {
                    state.inboxes[idx].push((ud, result, flags));
                } else {
                    state.unrouted.push((ud, result));
                }
                n += 1;
            }
            n
        };
        if count > 0 {
            self.cqes_add(count as u64);
        }
        count
    }

    /// Append `domain`'s parked completions to `out`, draining its
    /// inbox. Other domains' inboxes and the catch-all are untouched.
    pub fn take(&self, domain: u16, out: &mut Vec<(u64, i32)>) {
        let state = self.state_mut();
        if let Some(i) = domain_idx(domain) {
            out.extend(state.inboxes[i].drain(..).map(|(ud, res, _)| (ud, res)));
        }
    }

    /// Append `domain`'s parked completions (with `cqe.flags()`) to `out`,
    /// draining its inbox. Other domains' inboxes and the catch-all are
    /// untouched.
    pub fn take_with_flags(&self, domain: u16, out: &mut Vec<(u64, i32, u32)>) {
        let state = self.state_mut();
        if let Some(i) = domain_idx(domain) {
            out.append(&mut state.inboxes[i]);
        }
    }

    /// Completions pending in `domain`'s inbox.
    pub fn pending(&self, domain: u16) -> bool {
        let state = self.state_mut();
        domain_idx(domain).is_some_and(|i| !state.inboxes[i].is_empty())
    }

    /// Completions pending in ANY inbox (catch-all included) OR
    /// SQEs queued on the ring: the round has outstanding work of
    /// some kind.
    pub fn has_pending(&self) -> bool {
        let state = self.state_mut();
        !state.inboxes[0].is_empty()
            || !state.inboxes[1].is_empty()
            || !state.inboxes[2].is_empty()
            || !state.inboxes[3].is_empty()
            || !state.unrouted.is_empty()
            || !state.ring.submission().is_empty()
    }

    /// Drain the catch-all (untagged and unknown-domain
    /// completions the loop parked): diagnostics' window into
    /// everything no registered source claims.
    pub fn take_unrouted(&self, out: &mut Vec<(u64, i32)>) {
        let state = self.state_mut();
        out.append(&mut state.unrouted);
    }

    /// Submit queued SQEs and wait only if the kernel completion queue has no
    /// ready CQEs right now. Checking `cq_ready()` (rather than parked domain
    /// inboxes) avoids busy-spinning if an unconsumed domain, `unrouted`, or
    /// evicted-bearer completion stays parked.
    pub fn wait_if_idle(&self, min_complete: u32, timeout_us: u64) -> io::Result<usize> {
        if self.cq_ready() > 0 {
            return self.submit().map(|_| 0);
        }
        self.wait(min_complete, timeout_us)
    }

    /// The lane's blocking wait: one `io_uring_enter(min_complete,
    /// getevents timeout)` -- the kernel wakes the caller in
    /// microseconds when a CQE is ready, the timespec caps the
    /// block so the lane's timers still run. NOTE: this returns for
    /// ANY completion on the ring, whatever the domain -- device
    /// completions wake the lane just like network ones (that is
    /// the point of the one-ring lane). A timed-out enter reports
    /// `Ok(0)` (zero completions in the window, not an error): the
    /// kernel surfaces the cap as EAGAIN -- or ETIME on kernels
    /// 6.12+ -- and EINTR on a signal; all three map to `Ok(0)`.
    pub fn wait(&self, min_complete: u32, timeout_us: u64) -> io::Result<usize> {
        let ts = io_uring::types::Timespec::new()
            .sec(timeout_us / 1_000_000)
            .nsec(((timeout_us % 1_000_000) * 1_000) as u32);
        let args = io_uring::types::SubmitArgs::new().timespec(&ts);
        // The enter SUBMITS as well as waits: catch the per-domain
        // bookkeeping up on both sides of it.
        let r = {
            let state = self.state_mut();
            state.resync_sq();
            let r = state.ring.submitter().submit_with_args(min_complete as usize, &args);
            state.resync_sq();
            r
        };
        match r {
            Ok(n) => Ok(n),
            // A timed-out enter reports EAGAIN -- ETIME on kernels
            // where the getevents timeout surfaces as such -- and
            // EINTR on a signal: zero completions in the window, not
            // an error.
            Err(e)
                if matches!(e.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted)
                    // ETIME (62) maps to Uncategorized in std's
                    // ErrorKind table; match the raw errno.
                    || e.raw_os_error() == Some(libc::ETIME) =>
            {
                Ok(0)
            }
            Err(e) => Err(e),
        }
    }
}

/// One domain's borrow of the shared `Ring`: the `Source`
/// implementation the bearer and the device attach with. Cloning
/// the `Arc<Ring>` out is the owner's way in; everything else goes
/// through `Source`.
///
/// FAIR SHARE: every push this source makes is tag-tracked in the
/// ring under its domain (`Ring::queued_of`), and a source built
/// with `with_cap` stops pushing once it holds `max_queued` unsent
/// entries -- no source can squeeze another out of the SQ, even if
/// a profile is misconfigured. `new` keeps today's behavior: the
/// cap is the whole SQ.
pub struct RingSource {
    ring: Arc<Ring>,
    domain: u16,
    /// This source's unsent-SQE cap (`with_cap`); `None` = uncapped
    /// (today's behavior: the cap is the whole SQ).
    max_queued: Option<u32>,
}

impl RingSource {
    /// Borrow `ring` for `domain`: `take_completions` yields only
    /// completions tagged with this domain. Uncapped: the cap is
    /// the whole SQ (the SQ-full backpressure contract only).
    pub fn new(ring: Arc<Ring>, domain: u16) -> Self {
        Self {
            ring,
            domain,
            max_queued: None,
        }
    }

    /// Borrow `ring` for `domain` with a fair-share cap: once this
    /// source already has `max_queued` entries unsent on the ring,
    /// `push_sqe`/`push_sqes` stop (the existing backpressure
    /// contract: what was accepted is returned, the remainder stays
    /// with the caller, oldest first). The cap counts ONLY this
    /// domain's unsent entries (`Ring::queued_of`), so another
    /// source's queue can never eat into it -- and this source can
    /// never eat into another's reserve. Exact under the ring's
    /// one-writer discipline (check and push happen on the one lane
    /// thread).
    pub fn with_cap(ring: Arc<Ring>, domain: u16, max_queued: u32) -> Self {
        Self {
            ring,
            domain,
            max_queued: Some(max_queued),
        }
    }

    /// The ring this source borrows (the owner's handle).
    pub fn ring(&self) -> &Arc<Ring> {
        &self.ring
    }

    /// This source's unsent-SQE cap, when capped (`with_cap`).
    pub fn max_queued(&self) -> Option<u32> {
        self.max_queued
    }

    /// How many entries this source may still queue before its cap
    /// binds (usize::MAX when uncapped).
    fn cap_room(&self) -> usize {
        match self.max_queued {
            None => usize::MAX,
            Some(cap) => cap.saturating_sub(self.ring.queued_of(self.domain)) as usize,
        }
    }
}

impl Source for RingSource {
    fn domain(&self) -> u16 {
        self.domain
    }

    fn push_sqe(&self, entry: io_uring::squeue::Entry) -> bool {
        if self.cap_room() == 0 {
            return false;
        }
        self.ring.push_for(self.domain, entry)
    }

    fn push_sqes(&self, entries: &mut Vec<io_uring::squeue::Entry>) -> usize {
        let room = self.cap_room();
        if room == 0 {
            return 0;
        }
        if entries.len() <= room {
            self.ring.push_many_for(self.domain, entries)
        } else {
            // The cap binds: push exactly the prefix that fits it,
            // one batched call, leaving the backlog with the caller.
            self.ring.push_many_capped(self.domain, room, entries)
        }
    }

    fn submit(&self) -> io::Result<usize> {
        let site = if self.domain == DOMAIN_DEVICE {
            enters::DEVICE_SUBMIT
        } else {
            enters::LANE_ROUND_SUBMIT
        };
        self.ring.submit_at(site)
    }

    fn take_completions(&self, out: &mut Vec<(u64, i32)>) {
        self.ring.take(self.domain, out)
    }

    fn has_work(&self) -> bool {
        self.ring.pending(self.domain)
    }

    fn has_queued(&self) -> bool {
        // THIS source's unsent entries only (the tag-tracked count),
        // plus its own parked completions -- never another domain's.
        self.ring.queued_of(self.domain) > 0 || self.ring.pending(self.domain)
    }

    fn enters_json(&self) -> Option<String> {
        Some(enters::json(&self.ring.enters_snapshot()))
    }

    fn read_buf_pool(&self) -> Option<Arc<FixedReadPool>> {
        self.ring.read_buf_pool()
    }

    fn ensure_read_buf_pool(&self, slots: usize, slot_size: usize) -> Option<Arc<FixedReadPool>> {
        self.ring.ensure_read_buf_pool(slots, slot_size)
    }

    fn ensure_tiered_read_buf_pool(&self, max_mib: usize) -> Option<Arc<FixedReadPool>> {
        self.ring.ensure_tiered_read_buf_pool(max_mib)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use io_uring::opcode;
    use std::sync::Mutex;

    /// Reap the ring's CQ into the domain inboxes, the way the lane
    /// loop does: submit first (coop-taskrun rings post completions
    /// on the submitting thread's enter -- an SQE submitted in one
    /// enter can complete on the NEXT one), then park every CQE.
    /// Two consecutive quiet passes (each with its own enter) prove
    /// the ring drained.
    fn reap_and_park(ring: &Ring) {
        let mut quiet_rounds = 0;
        for _ in 0..10_000 {
            let _ = ring.submit();
            let mut got: Vec<(u64, i32)> = Vec::new();
            ring.with(|io| {
                for cqe in io.completion() {
                    got.push((cqe.user_data(), cqe.result()));
                }
            });
            for (user_data, result) in got {
                ring.park(user_data, result);
            }
            let quiet = ring.with(|io| {
                io.submission().is_empty() && io.completion().is_empty()
            });
            if quiet {
                quiet_rounds += 1;
                if quiet_rounds >= 2 {
                    break;
                }
            } else {
                quiet_rounds = 0;
            }
            std::thread::yield_now();
        }
    }

    #[test]
    fn tag_and_domain_round_trip() {
        assert_eq!(tag(DOMAIN_DEVICE), 0x4456_0000_0000_0000);
        assert_eq!(tag(DOMAIN_NETWORK), 0x4E53_0000_0000_0000);
        assert_eq!(domain_of(tag(DOMAIN_DEVICE)), DOMAIN_DEVICE);
        assert_eq!(domain_of(tag(DOMAIN_NETWORK)), DOMAIN_NETWORK);
        // Untagged shapes: an arbitrary scalar, and the bearer's
        // existing RX/TX user_data values (top 16 bits zero --
        // "SH" sits in the LOW bits, not the domain field).
        assert_eq!(domain_of(0xABCD), 0);
        assert_eq!(domain_of(0x0000_5348_494E_4B53), 0);
        // The domain lives in the TOP 16 bits only.
        assert_eq!(domain_of(tag(DOMAIN_DEVICE) | 0x1234_5678_9abc), DOMAIN_DEVICE);
    }

    #[test]
    fn park_and_take_keep_domains_separate() {
        let ring = Ring::new(8, 8).unwrap();
        ring.park(tag(DOMAIN_DEVICE) | 1, 0);
        ring.park(tag(DOMAIN_NETWORK) | 9, -5);
        ring.park(0x1234, 7);
        assert!(ring.pending(DOMAIN_DEVICE));
        assert!(ring.pending(DOMAIN_NETWORK));
        assert!(ring.has_pending());

        let mut dev = Vec::new();
        ring.take(DOMAIN_DEVICE, &mut dev);
        assert_eq!(dev, vec![(tag(DOMAIN_DEVICE) | 1, 0)]);
        assert!(!ring.pending(DOMAIN_DEVICE));

        let mut net = Vec::new();
        ring.take(DOMAIN_NETWORK, &mut net);
        assert_eq!(net, vec![(tag(DOMAIN_NETWORK) | 9, -5)]);

        let mut stray = Vec::new();
        ring.take_unrouted(&mut stray);
        assert_eq!(stray, vec![(0x1234, 7)]);

        assert!(!ring.has_pending());
    }

    #[test]
    fn reap_and_park_routes_multi_domain_nops() {
        let ring = Ring::new(8, 16).unwrap();
        assert_eq!(ring.reap_and_park(), 0);
        let tcp_ud = tag(DOMAIN_TCP) | 11;
        let net_ud = tag(DOMAIN_NETWORK) | 22;
        let dev_ud = tag(DOMAIN_DEVICE) | 33;
        let wake_ud = tag(DOMAIN_WAKE) | 44;
        let odd_ud = 0x5555u64;
        assert!(ring.push_for(DOMAIN_TCP, io_uring::opcode::Nop::new().build().user_data(tcp_ud)));
        assert!(ring.push_for(DOMAIN_NETWORK, io_uring::opcode::Nop::new().build().user_data(net_ud)));
        assert!(ring.push_for(DOMAIN_DEVICE, io_uring::opcode::Nop::new().build().user_data(dev_ud)));
        assert!(ring.push_for(DOMAIN_WAKE, io_uring::opcode::Nop::new().build().user_data(wake_ud)));
        assert!(ring.push(io_uring::opcode::Nop::new().build().user_data(odd_ud)));
        ring.submit().unwrap();
        let _ = ring.wait(5, 100_000).unwrap();

        let reaped = ring.reap_and_park();
        assert_eq!(reaped, 5);
        assert_eq!(ring.enters_snapshot().cqes, 5);

        let mut tcp_out = Vec::new();
        let mut net_out = Vec::new();
        let mut dev_out = Vec::new();
        let mut wake_out = Vec::new();
        let mut unrouted = Vec::new();
        ring.take(DOMAIN_TCP, &mut tcp_out);
        ring.take_with_flags(DOMAIN_NETWORK, &mut net_out);
        ring.take(DOMAIN_DEVICE, &mut dev_out);
        ring.take(DOMAIN_WAKE, &mut wake_out);
        ring.take_unrouted(&mut unrouted);
        assert_eq!(tcp_out, vec![(tcp_ud, 0)]);
        assert_eq!(net_out, vec![(net_ud, 0, 0)]);
        assert_eq!(dev_out, vec![(dev_ud, 0)]);
        assert_eq!(wake_out, vec![(wake_ud, 0)]);
        assert_eq!(unrouted, vec![(odd_ud, 0)]);
        assert!(!ring.has_pending());
    }

    #[test]
    fn park_with_flags_and_wait_if_idle_preserve_flags_without_blocking() {
        let ring = Ring::new(8, 8).unwrap();
        let ud = tag(DOMAIN_NETWORK) | 0x42;
        ring.park_with_flags(ud, 128, 0xCAFE_0003);
        let mut out = Vec::new();
        ring.take_with_flags(DOMAIN_NETWORK, &mut out);
        assert_eq!(out, vec![(ud, 128, 0xCAFE_0003)]);
        assert!(!ring.parked());

        // Ready kernel CQE: wait_if_idle returns immediately without blocking.
        let nop_ud = tag(DOMAIN_TCP) | 0x99;
        assert!(ring.push(opcode::Nop::new().build().user_data(nop_ud)));
        ring.submit().unwrap();
        let _ = ring.wait(1, 100_000).unwrap();
        let t0 = std::time::Instant::now();
        let n = ring.wait_if_idle(1, 500_000).unwrap();
        assert_eq!(n, 0);
        assert!(
            t0.elapsed() < std::time::Duration::from_millis(50),
            "wait_if_idle blocked despite ready kernel CQE"
        );
        assert_eq!(ring.reap_and_park(), 1);
        let mut tcp_out = Vec::new();
        ring.take(DOMAIN_TCP, &mut tcp_out);
        assert_eq!(tcp_out, vec![(nop_ud, 0)]);
    }

    #[test]
    fn unknown_domain_lands_in_the_catch_all() {
        let ring = Ring::new(8, 8).unwrap();
        // A tagged user_data for a domain with no inbox: parked,
        // readable, never dropped.
        ring.park(tag(0x9999) | 3, -22);
        assert!(!ring.pending(0x9999));
        assert!(ring.has_pending());
        let mut out = Vec::new();
        ring.take_unrouted(&mut out);
        assert_eq!(out, vec![(tag(0x9999) | 3, -22)]);
    }

    #[test]
    fn push_submit_nop_completes_and_parks() {
        let ring = Ring::new(64, 64).unwrap();
        let ud = tag(DOMAIN_DEVICE) | 7;
        let entry = opcode::Nop::new().build().user_data(ud);
        assert!(ring.push(entry));
        assert!(ring.queued(), "pushed SQE sits unsent on the ring");
        assert_eq!(ring.submit().unwrap(), 1);
        assert!(!ring.queued(), "the kernel consumed the submitted SQE");

        reap_and_park(&ring);
        let mut out = Vec::new();
        ring.take(DOMAIN_DEVICE, &mut out);
        assert_eq!(out, vec![(ud, 0)]);
        assert!(!ring.has_pending());
    }

    #[test]
    fn wait_times_out_with_ok_zero() {
        let ring = Ring::new(8, 8).unwrap();
        let t0 = std::time::Instant::now();
        let n = ring.wait(1, 20_000).unwrap();
        let elapsed = t0.elapsed();
        assert_eq!(n, 0, "nothing completed: the wait caps out");
        assert!(
            elapsed >= std::time::Duration::from_millis(10),
            "the wait honored the timeout, not a busy loop ({elapsed:?})"
        );
        assert!(
            elapsed < std::time::Duration::from_secs(2),
            "the wait capped at the timeout ({elapsed:?})"
        );
    }

    #[test]
    fn push_many_accepts_up_to_sq_capacity_and_keeps_the_backlog_in_order() {
        let ring = Ring::new(16, 16).unwrap();
        let mut entries: Vec<io_uring::squeue::Entry> = (1u64..=24)
            .map(|i| opcode::Nop::new().build().user_data(i))
            .collect();
        // Round 1: the SQ takes exactly the first 16, in order.
        assert_eq!(ring.push_many(&mut entries), 16);
        assert!(ring.queued());
        assert_eq!(entries.len(), 8);
        for (k, e) in entries.iter().enumerate() {
            assert_eq!(e.get_user_data(), 17 + k as u64);
        }
        // SQ is full now: nothing more fits, the backlog is kept.
        assert_eq!(ring.push_many(&mut entries), 0);
        assert_eq!(entries.len(), 8);

        // Submit: the kernel consumes the 16, SQ space frees.
        assert_eq!(ring.submit().unwrap(), 16);
        assert!(!ring.queued());
        // Round 2: the backlog goes in, in order, on the retry.
        assert_eq!(ring.push_many(&mut entries), 8);
        assert!(entries.is_empty());
        assert_eq!(ring.submit().unwrap(), 8);

        // Reap both rounds (untagged user_data -> catch-all): all
        // 24 completions, none dropped, none reordered.
        reap_and_park(&ring);
        let mut parked = Vec::new();
        ring.take_unrouted(&mut parked);
        assert_eq!(parked.len(), 24);
        let mut uds: Vec<u64> = parked.iter().map(|(ud, _)| *ud).collect();
        uds.sort();
        assert_eq!(uds, (1u64..=24).collect::<Vec<u64>>());
        assert!(!ring.queued());
        assert!(!ring.has_pending());
    }

    /// A minimal source that accepts only `limit` pushes, for the
    /// default-`push_sqes` check.
    struct TinySource {
        accepted: Mutex<Vec<u64>>,
        limit: usize,
    }

    impl Source for TinySource {
        fn domain(&self) -> u16 {
            DOMAIN_DEVICE
        }
        fn push_sqe(&self, entry: io_uring::squeue::Entry) -> bool {
            let mut a = self.accepted.lock().unwrap();
            if a.len() >= self.limit {
                return false;
            }
            a.push(entry.get_user_data());
            true
        }
        fn submit(&self) -> io::Result<usize> {
            Ok(0)
        }
        fn take_completions(&self, _out: &mut Vec<(u64, i32)>) {}
        fn has_work(&self) -> bool {
            false
        }
    }

    #[test]
    fn default_push_sqes_matches_single_pushes() {
        let source = TinySource {
            accepted: Mutex::new(Vec::new()),
            limit: 4,
        };
        let mut entries: Vec<io_uring::squeue::Entry> = (1u64..=10)
            .map(|i| opcode::Nop::new().build().user_data(i))
            .collect();
        assert_eq!(Source::push_sqes(&source, &mut entries), 4);
        // Accepted entries removed from the front; the backlog is
        // the remainder, in order.
        assert_eq!(entries.len(), 6);
        for (k, e) in entries.iter().enumerate() {
            assert_eq!(e.get_user_data(), 5 + k as u64);
        }
        assert_eq!(
            source.accepted.lock().unwrap().clone(),
            vec![1, 2, 3, 4],
            "the default pushed exactly the singles it accepted"
        );
        // A second round accepts nothing (limit reached).
        assert_eq!(Source::push_sqes(&source, &mut entries), 0);
        assert_eq!(entries.len(), 6);
    }

    #[test]
    fn ring_source_push_sqes_batches_and_reports_backpressure() {
        let ring = Arc::new(Ring::new(32, 32).unwrap());
        let source = RingSource::new(Arc::clone(&ring), DOMAIN_DEVICE);
        let mut entries: Vec<io_uring::squeue::Entry> = (1u64..=40)
            .map(|i| opcode::Nop::new().build().user_data(tag(DOMAIN_DEVICE) | i))
            .collect();
        assert_eq!(source.push_sqes(&mut entries), 32);
        assert_eq!(entries.len(), 8);
        assert_eq!(entries[0].get_user_data(), tag(DOMAIN_DEVICE) | 33);
        assert!(source.has_queued(), "SQEs queued on the ring");
        assert_eq!(source.submit().unwrap(), 32);
        reap_and_park(&ring);
        // The inbox held only this domain's completions.
        let mut out = Vec::new();
        assert!(source.has_work(), "the round's completions parked");
        source.take_completions(&mut out);
        let uds: Vec<u64> = out.iter().map(|(ud, _)| *ud).collect();
        assert_eq!(uds, (1u64..=32).map(|i| tag(DOMAIN_DEVICE) | i).collect::<Vec<u64>>());
        assert!(!source.has_work());
        // Now the backlog goes in, in order.
        assert_eq!(source.push_sqes(&mut entries), 8);
        assert!(entries.is_empty());
        assert!(source.has_queued(), "SQEs queued again");
        assert_eq!(source.submit().unwrap(), 8);
        assert!(!source.has_queued(), "submit drained the SQ");
        reap_and_park(&ring);
        let mut out = Vec::new();
        source.take_completions(&mut out);
        let uds: Vec<u64> = out.iter().map(|(ud, _)| *ud).collect();
        assert_eq!(uds, (33u64..=40).map(|i| tag(DOMAIN_DEVICE) | i).collect::<Vec<u64>>());
        assert!(!source.has_queued());
        assert!(!source.has_work());
    }

    // -- Budget + fair-share cap tests ----------------------------------

    #[test]
    fn budget_sums_demands_and_margins() {
        let b = Budget::new(
            Demand {
                sq: 65,
                cq: 320,
            },
            Demand {
                sq: 1024,
                cq: 1024,
            },
            16,
            64,
        );
        assert_eq!(b.sq(), 65 + 1024 + 16);
        assert_eq!(b.cq(), 320 + 1024 + 64);
        assert_eq!(b.network(), Demand { sq: 65, cq: 320 });
        assert_eq!(b.device(), Demand { sq: 1024, cq: 1024 });
        assert!(b.check().is_ok(), "a real budget covers its demands");
    }

    #[test]
    fn budget_check_accepts_equal_and_refuses_less_naming_the_side() {
        // Equal: zero margins -- the sizes are exactly the sums of
        // the demands, and `sized` accepts equality.
        let b = Budget::new(Demand { sq: 5, cq: 6 }, Demand { sq: 0, cq: 0 }, 0, 0);
        assert_eq!(b.sq(), 5);
        assert_eq!(b.cq(), 6);
        assert!(b.check().is_ok(), "equal sizes cover the demand sums");

        // Less: a demand sum beyond u32 saturates the computed size
        // below the true demand sum -- `check` refuses and names the
        // side that falls short.
        let sq_bad = Budget::new(
            Demand {
                sq: u32::MAX,
                cq: 1,
            },
            Demand { sq: 2, cq: 1 },
            0,
            0,
        );
        let err = sq_bad.check().unwrap_err();
        assert!(err.contains("SQ"), "must name the side: {err}");
        let cq_bad = Budget::new(
            Demand { sq: 1, cq: u32::MAX },
            Demand { sq: 1, cq: 2 },
            0,
            0,
        );
        let err = cq_bad.check().unwrap_err();
        assert!(err.contains("CQ"), "must name the side: {err}");
    }

    #[test]
    fn for_budget_builds_a_ring_with_the_budget_sizes() {
        let b = Budget::new(Demand { sq: 4, cq: 6 }, Demand { sq: 3, cq: 3 }, 16, 64);
        let ring = Ring::for_budget(&b).unwrap();
        assert_eq!(ring.budget(), (b.sq(), b.cq()));
        assert_eq!(ring.budget().0, 23, "SQ = 4 + 3 + 16");
        assert_eq!(ring.budget().1, 73, "CQ = 6 + 3 + 64");
        assert_eq!(ring.network_sq_demand(), Some(4));

        // An impossible budget is refused with its reason, never
        // built.
        let bad = Budget::new(
            Demand {
                sq: u32::MAX,
                cq: 1,
            },
            Demand { sq: 2, cq: 1 },
            0,
            0,
        );
        let err = match Ring::for_budget(&bad) {
            Err(e) => e,
            Ok(_) => panic!("impossible budget must be refused"),
        };
        assert!(err.to_string().contains("SQ"), "{err}");
    }

    /// The fair-share shape: a capped device source filling its
    /// queue still leaves room for the network; the network's
    /// pushes succeed while the device's are refused; a submit
    /// drops both per-domain counts to zero and the device can
    /// push again.
    #[test]
    fn capped_source_leaves_room_for_another_source() {
        let ring = Arc::new(Ring::new(8, 32).unwrap());
        let dev = RingSource::with_cap(Arc::clone(&ring), DOMAIN_DEVICE, 6);
        let net = RingSource::new(Arc::clone(&ring), DOMAIN_NETWORK);
        assert_eq!(dev.max_queued(), Some(6));
        assert_eq!(net.max_queued(), None, "new stays uncapped");

        // The device fills up to its cap: 6 of its 8 accepted, the
        // backlog kept with the caller, oldest first.
        let mut entries: Vec<io_uring::squeue::Entry> = (1u64..=8)
            .map(|i| opcode::Nop::new().build().user_data(tag(DOMAIN_DEVICE) | i))
            .collect();
        assert_eq!(dev.push_sqes(&mut entries), 6);
        assert_eq!(entries.len(), 2, "the backlog is the tail");
        assert_eq!(entries[0].get_user_data(), tag(DOMAIN_DEVICE) | 7);
        assert_eq!(ring.queued_of(DOMAIN_DEVICE), 6);
        assert_eq!(ring.queued_of(DOMAIN_NETWORK), 0);

        // At the cap the device is refused -- 2 SQ slots stay free.
        assert!(!dev.push_sqe(opcode::Nop::new().build().user_data(tag(DOMAIN_DEVICE) | 9)));
        assert_eq!(ring.queued_of(DOMAIN_DEVICE), 6, "refusal pushed nothing");

        // The network takes exactly the 2 free slots...
        assert!(net.push_sqe(opcode::Nop::new().build().user_data(tag(DOMAIN_NETWORK) | 1)));
        assert!(net.push_sqe(opcode::Nop::new().build().user_data(tag(DOMAIN_NETWORK) | 2)));
        assert_eq!(ring.queued_of(DOMAIN_NETWORK), 2);
        // ...and then hits the plain SQ-full backpressure itself.
        assert!(!net.push_sqe(opcode::Nop::new().build().user_data(tag(DOMAIN_NETWORK) | 3)));
        assert_eq!(ring.queued_of(DOMAIN_NETWORK), 2);

        // Submit: the kernel consumes everything; both counts drop
        // to zero and the device can push again.
        assert_eq!(net.submit().unwrap(), 8);
        assert_eq!(ring.queued_of(DOMAIN_DEVICE), 0);
        assert_eq!(ring.queued_of(DOMAIN_NETWORK), 0);
        assert!(!ring.queued());
        assert!(dev.push_sqe(opcode::Nop::new().build().user_data(tag(DOMAIN_DEVICE) | 10)));
        assert_eq!(ring.queued_of(DOMAIN_DEVICE), 1);

        reap_and_park(&ring);
        let mut out = Vec::new();
        ring.take(DOMAIN_DEVICE, &mut out);
        ring.take(DOMAIN_NETWORK, &mut out);
        assert!(!ring.has_pending());
    }

    /// The per-domain counts are exact while the two sources
    /// interleave pushes and across a submit (the kernel consumes
    /// interleaved entries FIFO; each decrement lands on the right
    /// domain).
    #[test]
    fn per_domain_queued_counts_stay_exact_under_interleaving() {
        let ring = Arc::new(Ring::new(16, 64).unwrap());
        let dev = RingSource::with_cap(Arc::clone(&ring), DOMAIN_DEVICE, 6);
        let net = RingSource::new(Arc::clone(&ring), DOMAIN_NETWORK);

        // Interleave d n d n ... twelve times: the device's cap
        // binds after its 6th, the network keeps going.
        for i in 0..12u64 {
            let (source, domain) = if i % 2 == 0 {
                (&dev, DOMAIN_DEVICE)
            } else {
                (&net, DOMAIN_NETWORK)
            };
            let pushed = source.push_sqe(opcode::Nop::new().build().user_data(tag(domain) | (100 + i)));
            assert_eq!(pushed, i < 12, "entry {i}: nothing refused yet");
        }
        // The device's 7th push is refused by its cap; the network's
        // next push still succeeds.
        assert!(!dev.push_sqe(opcode::Nop::new().build().user_data(tag(DOMAIN_DEVICE) | 999)));
        assert!(net.push_sqe(opcode::Nop::new().build().user_data(tag(DOMAIN_NETWORK) | 998)));
        assert_eq!(ring.queued_of(DOMAIN_DEVICE), 6, "device: exactly its cap");
        assert_eq!(ring.queued_of(DOMAIN_NETWORK), 7, "network: every push counted");
        assert!(ring.queued());

        // Submit consumes all 13 (interleaved); both counters land
        // on zero exactly.
        assert_eq!(net.submit().unwrap(), 13);
        assert_eq!(ring.queued_of(DOMAIN_DEVICE), 0);
        assert_eq!(ring.queued_of(DOMAIN_NETWORK), 0);

        // Another interleave across a reap + park: the counts stay
        // exact through the completions.
        assert!(dev.push_sqe(opcode::Nop::new().build().user_data(tag(DOMAIN_DEVICE) | 1)));
        assert!(net.push_sqe(opcode::Nop::new().build().user_data(tag(DOMAIN_NETWORK) | 2)));
        assert!(dev.push_sqe(opcode::Nop::new().build().user_data(tag(DOMAIN_DEVICE) | 3)));
        assert_eq!(ring.queued_of(DOMAIN_DEVICE), 2);
        assert_eq!(ring.queued_of(DOMAIN_NETWORK), 1);
        assert_eq!(dev.submit().unwrap(), 3);
        assert_eq!(ring.queued_of(DOMAIN_DEVICE), 0);
        assert_eq!(ring.queued_of(DOMAIN_NETWORK), 0);
        reap_and_park(&ring);
        let mut out = Vec::new();
        ring.take(DOMAIN_DEVICE, &mut out);
        ring.take(DOMAIN_NETWORK, &mut out);
        assert!(!ring.has_pending());
    }

    #[test]
    fn cq_ready_reports_completed_nop() {
        let ring = Ring::new(8, 8).unwrap();
        assert_eq!(ring.cq_ready(), 0);
        assert!(ring.push(opcode::Nop::new().build().user_data(1)));
        assert_eq!(ring.submit().unwrap(), 1);
        for _ in 0..10_000 {
            if ring.cq_ready() >= 1 {
                break;
            }
            let _ = ring.submit();
            std::thread::yield_now();
        }
        assert_eq!(ring.cq_ready(), 1);
        reap_and_park(&ring);
        assert_eq!(ring.cq_ready(), 0);
    }

    #[test]
    #[should_panic(expected = "re-entrant access to laneio::Ring")]
    fn ring_with_panics_on_reentry() {
        let ring = Ring::new(8, 8).unwrap();
        ring.with(|_| {
            let _ = ring.sq_len();
        });
    }
}
