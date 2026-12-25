//! Per-lane buffer arena: one anonymous mmap, owned buffer handles.
//!
//! NO clear(), NO zeroing, NO per-message heap allocation: buffers are
//! recycled by id, pages fault lazily, and written bytes are left in
//! place for the next user -- what io_uring provided buffers expect.
//!
//! `BufArena` and every `Buf` hold an `Arc<Inner>`: the mapping and
//! the free list live exactly as long as the arena OR any buffer
//! handle does, in any drop order (the pre-Arc raw-pointer design
//! segfaulted when a bearer dropped its arena while buffers were
//! still queued in it). The free list is an `UnsafeCell` touched
//! only by the owning lane thread by reactor discipline, hence the
//! `Send`/`Sync` impls below; no `Mutex` on the hot path.

use std::cell::{Cell, UnsafeCell};
use std::io;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;

const RETURN_EMPTY: u32 = u32::MAX;

pub struct BufArena {
    inner: Arc<Inner>,
    /// Confines `&BufArena` to its owning lane thread (`Send + !Sync`).
    _not_sync: PhantomData<Cell<()>>,
}

struct Inner {
    ptr: *mut u8,
    len: usize,
    prefix_len: usize,
    n_bufs: usize,
    buf_len: usize,
    free: UnsafeCell<Vec<u16>>,
    /// Mirror of `free`: for every listed bid, its exact index in the
    /// list (`pos[bid]` valid iff `bid` is listed; stale for bids
    /// handed out, caught by the `free[idx] == bid` check in
    /// `take_bid`). Keeps `take_bid` O(1): the scan it replaced was
    /// O(depth) per returned slot on the lane's read path, worst at
    /// the just-returned bid sitting at the list tail.
    pos: UnsafeCell<Vec<u32>>,
    /// Lock-free intrusive return stack (head = bid or `RETURN_EMPTY`,
    /// `return_next[bid]` = next bid). `Buf::drop` pushes here from
    /// any thread without a mutex; the lane thread drains the whole
    /// stack with `swap(RETURN_EMPTY)` (no CAS pop, so no ABA).
    return_head: AtomicU32,
    return_next: Box<[AtomicU32]>,
}

// SAFETY: one lane thread owns the arena by reactor discipline (the
// factory creates it on the lane thread and it never crosses
// threads); the free list is only ever touched there.
unsafe impl Send for Inner {}
unsafe impl Sync for Inner {}

// SAFETY: a Buf is the exclusive checkout of one arena slot
// (`take_buf` hands each bid out once), so moving it transfers
// that exclusivity with it -- the previous owner cannot access
// the buffer after the move. No Sync impl: concurrent &Buf
// access from two threads is not part of the model (the owning
// lane thread reads/writes its handles).
unsafe impl Send for Buf {}

impl Drop for Inner {
    fn drop(&mut self) {
        // SAFETY: the mapping is exclusively ours (created in
        // `BufArena::new`) and this is the last Arc reference.
        unsafe { libc::munmap(self.ptr.cast(), self.len) };
    }
}

/// The state of one provided-buffer-ring slot. A buffer is usable
/// only when `Posted`: in the kernel ring AND on the arena free list
/// -- both sides agree. Every transition goes through `SlotTable`, so
/// a slot that reaches the kernel ring twice (the double-return: the
/// ring's tail then runs ahead of its head until the kernel sees zero
/// usable buffers while every buffer looks free -- a permanently deaf
/// receive ring) is rejected and counted instead of published.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Slot {
    /// In the kernel ring AND on the free list.
    Posted,
    /// Reaped into the lane's `ready` queue (taken by a kernel CQE).
    Ready,
    /// Handed out of the bearer as an `OwnedRecv` (or a `Bytes` view
    /// of one).
    Lent,
    /// Dropped off-lane, waiting in the return queue for the lane.
    Returned,
}

/// Per-slot state for a provided-buffer ring sized `BufArena`.
/// Invariant: each slot is in exactly one `Slot` state and transitions
/// happen only through the `on_*` methods; a slot is published to the
/// kernel ONLY in the Posted transition (`on_publish`, which rejects
/// a slot that is not `Returned` -- already-Posted returns are a
/// double-return bug, counted in `double_returns`, never published).
/// `posted()` is the userspace side of "usable": whenever the ring is
/// at rest it must equal the kernel's usable count (published tail
/// minus kernel head) -- the userspace count high with the kernel
/// count at zero is the deaf ring. Out-of-range bids are a caller
/// bug: counted in `unposted_completions` and refused, never a
/// panic (this runs on the lane's poll path).
pub struct SlotTable {
    states: Box<[Slot]>,
    /// Rejected returns: a slot already Posted was returned again.
    /// A nonzero value is a double-return bug; it is counted, not applied.
    pub double_returns: u64,
    /// Completions (or other transitions) naming a slot that is not
    /// Posted, or out of range: something upstream is inconsistent.
    /// Counted, not applied; the caller drops the datagram.
    pub unposted_completions: u64,
}

impl SlotTable {
    /// A fresh table: every slot Posted, matching a caller that has
    /// published every buffer to the kernel ring (the bind loop).
    pub fn new(n: usize) -> Self {
        Self {
            states: vec![Slot::Posted; n].into_boxed_slice(),
            double_returns: 0,
            unposted_completions: 0,
        }
    }

    /// The slot's state. Out of range: `Returned` -- a caller bug (see
    /// the type doc), and never a state that would let a slot publish.
    pub fn state(&self, bid: u16) -> Slot {
        self.states
            .get(bid as usize)
            .copied()
            .unwrap_or(Slot::Returned)
    }

    /// The kernel completed a receive into `bid`: Posted -> Ready.
    /// Returns false (and leaves the table unchanged) if the slot was
    /// not Posted: the kernel named a buffer the table does not have
    /// posted, so something upstream is inconsistent -- counted in
    /// `unposted_completions`; the caller drops the datagram.
    pub fn on_completion(&mut self, bid: u16) -> bool {
        match self.states.get_mut(bid as usize) {
            Some(s @ Slot::Posted) => {
                *s = Slot::Ready;
                true
            }
            _ => {
                self.unposted_completions += 1;
                false
            }
        }
    }

    /// The lane hands `bid` out: Ready -> Lent. A handout of a slot
    /// that is not Ready is the same upstream inconsistency: counted,
    /// state unchanged.
    pub fn on_handout(&mut self, bid: u16) {
        match self.states.get_mut(bid as usize) {
            Some(s @ Slot::Ready) => *s = Slot::Lent,
            _ => self.unposted_completions += 1,
        }
    }

    /// A return arrived (lane recycle or off-lane drop): -> Returned.
    /// A return of a slot already Posted is the double-return shape:
    /// the slot is left Posted and the publish guard below counts and
    /// rejects it, so a stray return can never make it publishable.
    pub fn on_return(&mut self, bid: u16) {
        match self.states.get_mut(bid as usize) {
            Some(Slot::Posted) => {}
            Some(s) => *s = Slot::Returned,
            None => self.unposted_completions += 1,
        }
    }

    /// The lane is about to publish `bid` to the kernel ring:
    /// Returned -> Posted. Returns false WITHOUT changing state if the
    /// slot is already Posted (a double return) or still Ready/Lent
    /// (not a return at all) -- both counted in `double_returns`. The
    /// caller publishes only when this returns true.
    pub fn on_publish(&mut self, bid: u16) -> bool {
        match self.states.get_mut(bid as usize) {
            Some(s @ Slot::Returned) => {
                *s = Slot::Posted;
                true
            }
            Some(_) => {
                self.double_returns += 1;
                false
            }
            None => {
                self.unposted_completions += 1;
                false
            }
        }
    }

    /// Posted count: the userspace side of the invariant.
    pub fn posted(&self) -> usize {
        self.states.iter().filter(|s| **s == Slot::Posted).count()
    }
}

pub struct Buf {
    inner: Arc<Inner>,
    bid: u16,
    ptr: *mut u8,
    cap: usize,
    used: usize,
}

fn too_big() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, "arena size overflows usize")
}

impl BufArena {
    /// One anonymous mmap of `prefix_len` bytes reserved for the
    /// caller (e.g. an io_uring buffer ring -- the mmap base is
    /// page-aligned, so a ring placed at offset 0 is page-aligned),
    /// then `n_bufs` buffers of `buf_len` bytes behind it. `munmap`
    /// on drop.
    pub fn new(prefix_len: usize, n_bufs: usize, buf_len: usize) -> io::Result<Self> {
        if n_bufs > u16::MAX as usize + 1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "n_bufs exceeds the u16 buffer id space",
            ));
        }
        let buf_bytes = n_bufs.checked_mul(buf_len).ok_or_else(too_big)?;
        let total = prefix_len.checked_add(buf_bytes).ok_or_else(too_big)?;
        let p = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                total,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_ANONYMOUS | libc::MAP_PRIVATE,
                -1,
                0,
            )
        };
        if p == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        // Transparent huge pages where the host allows (madvise
        // mode): multi-MiB arenas stop paying 4KiB TLB pressure on
        // every datagram touch. Best-effort: failure just means
        // regular pages.
        if total >= 2 * 1024 * 1024 {
            unsafe {
                libc::madvise(p, total, libc::MADV_HUGEPAGE);
            }
        }
        // LIFO free list handing out ids 0, 1, 2, ... first.
        let mut free = Vec::with_capacity(n_bufs);
        for bid in (0..n_bufs).rev() {
            free.push(bid as u16);
        }
        let mut pos = vec![0u32; n_bufs];
        for (i, &b) in free.iter().enumerate() {
            pos[b as usize] = i as u32;
        }
        let return_next = (0..n_bufs)
            .map(|_| AtomicU32::new(RETURN_EMPTY))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Ok(BufArena {
            inner: Arc::new(Inner {
                ptr: p.cast::<u8>(),
                len: total,
                prefix_len,
                n_bufs,
                buf_len,
                free: UnsafeCell::new(free),
                pos: UnsafeCell::new(pos),
                return_head: AtomicU32::new(RETURN_EMPTY),
                return_next,
            }),
            _not_sync: PhantomData,
        })
    }

    /// Drain any buffers dropped since the last call onto the
    /// lane-local `free` list. Fast path is a single relaxed load
    /// when nothing is pending; otherwise one `swap(RETURN_EMPTY)`
    /// detaches the entire list with no ABA risk.
    #[inline]
    fn drain_returns(&self) {
        if self.inner.return_head.load(Ordering::Relaxed) == RETURN_EMPTY {
            return;
        }
        let mut cur = self.inner.return_head.swap(RETURN_EMPTY, Ordering::Acquire);
        if cur == RETURN_EMPTY {
            return;
        }
        // SAFETY: lane-thread-confined `free`/`pos`; each `bid` in the
        // detached chain was exclusively owned by the dropped `Buf`.
        let list = unsafe { &mut *self.inner.free.get() };
        let pos = unsafe { &mut *self.inner.pos.get() };
        while cur != RETURN_EMPTY {
            let next = self.inner.return_next[cur as usize].load(Ordering::Relaxed);
            let bid = cur as u16;
            pos[bid as usize] = list.len() as u32;
            list.push(bid);
            cur = next;
        }
    }

    /// The reserved prefix at the front of the mapping (the mmap
    /// base, hence page-aligned).
    pub fn prefix_ptr(&self) -> *mut u8 {
        self.inner.ptr
    }

    pub fn prefix_len(&self) -> usize {
        self.inner.prefix_len
    }

    /// Buffers currently on the free list (lane-thread only; a
    /// diagnostic read, so the count is a snapshot). `n_bufs - len`
    /// is the number lent out: the receive-starvation signal when
    /// it sits at the ring size.
    pub fn free_len(&self) -> usize {
        self.drain_returns();
        // SAFETY: lane-thread-confined (see the Send/Sync note on
        // Inner); a read of the free list's length.
        unsafe { (*self.inner.free.get()).len() }
    }

    /// Take one buffer off the LIFO free list; None when exhausted
    /// (callers apply backpressure). Writes nothing: the memory keeps
    /// whatever the previous user left in it.
    pub fn alloc(&self) -> Option<Buf> {
        self.drain_returns();
        // SAFETY: the free list is lane-thread-confined (see the
        // Send/Sync note on Inner); the pop is the only mutation.
        let bid = unsafe { (*self.inner.free.get()).pop() }?;
        debug_assert!((bid as usize) < self.inner.n_bufs);
        let ptr = unsafe {
            self.inner
                .ptr
                .add(self.inner.prefix_len + bid as usize * self.inner.buf_len)
        };
        Some(Buf {
            inner: Arc::clone(&self.inner),
            bid,
            ptr,
            cap: self.inner.buf_len,
            used: 0,
        })
    }

    /// Take the buffer with the given id off the free list directly.
    /// The caller must know the id is on the list (the slot table
    /// says Posted); None if it is not found.
    pub fn take_bid(&self, bid: u16) -> Option<Buf> {
        self.drain_returns();
        debug_assert!((bid as usize) < self.inner.n_bufs);
        // SAFETY: lane-thread-confined free list (see the Send/Sync
        // note on Inner); the mirror lookup + swap_remove is the only
        // mutation, and the borrow ends before it runs.
        let list = unsafe { &mut *self.inner.free.get() };
        let pos = unsafe { &mut *self.inner.pos.get() };
        // The mirror is exact for every listed bid; a stale entry
        // (bid handed out) can only point at another bid, never at
        // this one, so the value check below is the truth.
        let idx = *pos.get(bid as usize)? as usize;
        if list.get(idx).copied() != Some(bid) {
            return None; // not on the free list
        }
        list.swap_remove(idx);
        if idx < list.len() {
            pos[list[idx] as usize] = idx as u32;
        }
        let ptr = unsafe {
            self.inner
                .ptr
                .add(self.inner.prefix_len + bid as usize * self.inner.buf_len)
        };
        Some(Buf {
            inner: Arc::clone(&self.inner),
            bid,
            ptr,
            cap: self.inner.buf_len,
            used: 0,
        })
    }
}

impl Buf {
    pub fn bid(&self) -> u16 {
        self.bid
    }

    pub fn cap(&self) -> usize {
        self.cap
    }

    /// Bytes marked used -- the read view. Only `set_len` moves it.
    pub fn len(&self) -> usize {
        self.used
    }

    /// True when no bytes are marked used.
    pub fn is_empty(&self) -> bool {
        self.used == 0
    }

    /// The only way the read view shrinks or grows; never clears.
    pub fn set_len(&mut self, used: usize) {
        assert!(used <= self.cap, "Buf::set_len out of bounds: {used} > {}", self.cap);
        self.used = used;
    }

    /// The used bytes.
    pub fn as_slice(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.ptr, self.used) }
    }

    /// The full capacity -- writers get the whole buffer without a
    /// prior `set_len`.
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        unsafe { std::slice::from_raw_parts_mut(self.ptr, self.cap) }
    }
}

impl Drop for Buf {
    fn drop(&mut self) {
        // Lock-free push onto `Inner::return_head`. Sound from any
        // thread: each `bid` is exclusively owned by this `Buf` while
        // lent out, so no other thread touches `return_next[bid]`,
        // and the `Arc` keeps `Inner` alive until the CAS succeeds.
        let bid = self.bid as usize;
        let mut head = self.inner.return_head.load(Ordering::Relaxed);
        loop {
            self.inner.return_next[bid].store(head, Ordering::Relaxed);
            match self.inner.return_head.compare_exchange_weak(
                head,
                bid as u32,
                Ordering::Release,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(h) => head = h,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PREFIX_LEN: usize = 4096;
    const N_BUFS: usize = 4;
    const BUF_LEN: usize = 1024;

    fn pattern() -> Vec<u8> {
        (0..BUF_LEN).map(|i| (i % 251) as u8).collect()
    }

    #[test]
    fn alloc_yields_sequential_ids_then_none() {
        let arena = BufArena::new(PREFIX_LEN, N_BUFS, BUF_LEN).unwrap();
        // Hold them: a dropped Buf recycles itself onto the free list.
        let bufs: Vec<Buf> = (0..N_BUFS).map(|_| arena.alloc().unwrap()).collect();
        let bids: Vec<u16> = bufs.iter().map(|b| b.bid()).collect();
        assert_eq!(bids, (0..N_BUFS as u16).collect::<Vec<u16>>());
        assert!(arena.alloc().is_none());
    }

    #[test]
    fn recycle_is_lifo_and_clears_nothing() {
        let arena = BufArena::new(PREFIX_LEN, N_BUFS, BUF_LEN).unwrap();
        let want = pattern();
        let mut b = arena.alloc().unwrap();
        let bid = b.bid();
        b.as_mut_slice().copy_from_slice(&want);
        b.set_len(BUF_LEN / 2);
        assert_eq!(b.len(), BUF_LEN / 2);
        assert_eq!(b.as_mut_slice().len(), BUF_LEN);
        drop(b);
        let mut b = arena.alloc().unwrap();
        assert_eq!(b.bid(), bid);
        assert_eq!(b.as_mut_slice(), want.as_slice());
        b.set_len(BUF_LEN / 2);
        assert_eq!(b.as_slice(), &want[..BUF_LEN / 2]);
    }

    #[test]
    fn set_len_trims_the_read_view_only() {
        let arena = BufArena::new(PREFIX_LEN, N_BUFS, BUF_LEN).unwrap();
        let mut b = arena.alloc().unwrap();
        b.set_len(16);
        assert_eq!(b.as_slice().len(), 16);
        assert_eq!(b.as_mut_slice().len(), BUF_LEN);
        assert_eq!(b.cap(), BUF_LEN);
    }

    #[test]
    #[should_panic(expected = "Buf::set_len out of bounds")]
    fn set_len_panics_on_oob() {
        let arena = BufArena::new(PREFIX_LEN, N_BUFS, BUF_LEN).unwrap();
        let mut b = arena.alloc().unwrap();
        b.set_len(BUF_LEN + 1);
    }

    #[test]
    fn prefix_is_page_aligned_and_usable() {
        let arena = BufArena::new(PREFIX_LEN, N_BUFS, BUF_LEN).unwrap();
        assert_eq!(arena.prefix_len(), PREFIX_LEN);
        let p = arena.prefix_ptr();
        assert_eq!(p as usize % 4096, 0);
        unsafe {
            (p as *mut u64).write(0x0102_0304_0506_0708);
        }
        assert_eq!(unsafe { (p as *const u64).read() }, 0x0102_0304_0506_0708);
    }

    #[test]
    fn free_list_replenishes_when_all_bufs_are_dropped() {
        let arena = BufArena::new(PREFIX_LEN, N_BUFS, BUF_LEN).unwrap();
        let bufs: Vec<Buf> = (0..N_BUFS).map(|_| arena.alloc().unwrap()).collect();
        assert_eq!(bufs.len(), N_BUFS);
        drop(bufs);
        let bufs: Vec<Buf> = (0..N_BUFS).map(|_| arena.alloc().unwrap()).collect();
        assert_eq!(bufs.len(), N_BUFS);
    }

    #[test]
    fn bufs_outlive_the_arena_handle() {
        // Regression: Buf held a raw pointer into the arena; dropping
        // the arena first (a bearer dropped with buffers still
        // queued) freed the Inner and unmapped the arena, and the
        // Buf's Drop then pushed onto freed memory (segfault in
        // BatchIoUring::drop under test churn). Arc ownership makes
        // any drop order sound: buffers stay readable, and drop
        // cleanly, after the arena handle is gone.
        let want = pattern();
        let bufs: Vec<Buf> = {
            let arena = BufArena::new(PREFIX_LEN, N_BUFS, BUF_LEN).unwrap();
            let mut bufs: Vec<Buf> = (0..2).map(|_| arena.alloc().unwrap()).collect();
            bufs[0].as_mut_slice().copy_from_slice(&want);
            bufs[0].set_len(BUF_LEN);
            bufs
            // arena drops here, bufs live on
        };
        assert_eq!(bufs[0].as_slice(), want.as_slice());
        drop(bufs);
    }

    #[test]
    fn slot_round_trip() {
        let n = 4;
        let mut t = SlotTable::new(n);
        assert_eq!(t.posted(), n);
        for bid in 0..n as u16 {
            assert_eq!(t.state(bid), Slot::Posted);
        }
        assert!(t.on_completion(1));
        assert_eq!(t.state(1), Slot::Ready);
        assert_eq!(t.posted(), n - 1);
        t.on_handout(1);
        assert_eq!(t.state(1), Slot::Lent);
        t.on_return(1);
        assert_eq!(t.state(1), Slot::Returned);
        assert!(t.on_publish(1));
        assert_eq!(t.state(1), Slot::Posted);
        assert_eq!(t.posted(), n);
    }

    #[test]
    fn double_return_is_rejected_and_counted() {
        let mut t = SlotTable::new(2);
        assert!(t.on_completion(0));
        t.on_handout(0);
        t.on_return(0);
        assert!(t.on_publish(0));
        assert_eq!(t.state(0), Slot::Posted);
        assert_eq!(t.posted(), 2);
        // Posted again: a second return + publish is the bug.
        t.on_return(0);
        assert!(!t.on_publish(0));
        assert_eq!(t.state(0), Slot::Posted);
        assert_eq!(t.posted(), 2);
        assert_eq!(t.double_returns, 1);
    }

    #[test]
    fn completion_for_unposted_slot_is_rejected() {
        let mut t = SlotTable::new(2);
        assert!(t.on_completion(0));
        t.on_handout(0);
        assert_eq!(t.state(0), Slot::Lent);
        assert!(!t.on_completion(0));
        assert_eq!(t.state(0), Slot::Lent);
        assert_eq!(t.unposted_completions, 1);
    }

    #[test]
    fn publish_without_return_is_rejected() {
        let mut t = SlotTable::new(2);
        assert!(t.on_completion(0));
        assert_eq!(t.state(0), Slot::Ready);
        assert!(!t.on_publish(0));
        assert_eq!(t.state(0), Slot::Ready);
        assert_eq!(t.double_returns, 1);
        assert_eq!(t.posted(), 1);
    }

    #[test]
    fn take_bid_takes_any_listed_bid_and_none_for_a_lent_one() {
        let arena = BufArena::new(PREFIX_LEN, N_BUFS, BUF_LEN).unwrap();
        // The initial list (pushed in reverse) is [3, 2, 1, 0]: take
        // bid 0, the TAIL -- the worst case for the position() scan
        // this replaced, which walked the whole depth to reach it.
        let head = arena
            .take_bid(0u16)
            .expect("the initial list holds every bid");
        assert_eq!(head.bid(), 0);
        assert_eq!(arena.free_len(), N_BUFS - 1);
        // A taken bid is off the list: None, not a double checkout.
        assert!(arena.take_bid(0u16).is_none());
        drop(head);
        let again = arena
            .take_bid(0u16)
            .expect("the drop re-listed the bid");
        assert_eq!(again.bid(), 0);
        // Interleave alloc/drop out of order, then take a mid-list
        // survivor: the mirror must stay exact across swap_remove.
        // alloc pops the tail, so held = bids 1, 2, 3.
        let mut held: Vec<Buf> = (0..N_BUFS - 1).map(|_| arena.alloc().unwrap()).collect();
        assert!(arena.alloc().is_none(), "every slot is lent");
        assert_eq!(held.iter().map(|b| b.bid()).collect::<Vec<_>>(), [1, 2, 3]);
        drop(held.remove(1)); // bid 2 back on the list
        let mid = arena.take_bid(2u16).expect("bid 2 was re-listed by its drop");
        assert_eq!(mid.bid(), 2);
        // bid 1 is still lent: None, and the stale mirror must not
        // let a wrong index through.
        assert!(arena.take_bid(1u16).is_none());
        drop(again);
        drop(mid);
        drop(held);
        assert_eq!(arena.free_len(), N_BUFS, "every drop re-listed its bid");
    }
}
