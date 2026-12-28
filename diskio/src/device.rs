//! BlockDevice: one file or partition behind aligned, batched,
//! direct IO. No buffered writes anywhere in this layer:
//!
//! - `Direct` mode (default): io_uring submission with `O_DIRECT`
//!   on regular files and block devices alike. Caller buffers and
//!   offsets are aligned inside this layer (unaligned reads/writes
//!   go through an `AlignedBuf` staging copy); the kernel never
//!   copies through the page cache on the store's hot path.
//! - `Passthrough` mode: synchronous NVMe `IORING_OP_URING_CMD`
//!   passthrough with partition-LBA guardrails (`read_exact_at`,
//!   `write_all_sync`, `sync`). Async `submit_*` passthrough remains
//!   `Unsupported` until `laneio` supports `Entry128`.
//!
//! Metadata writes (superblocks, log frames) use the same paths
//! as data writes (`write_all_sync` / `write_batch`): there is no
//! second, buffered channel for metadata.
//!
//! ATTACHED MODE (one ring per lane): the device normally owns its
//! io_uring ring. A lane loop can instead hand it a completion
//! source (`laneio::Source`, borrowed from the lane's ONE shared
//! ring, see the `laneio` crate) via `BlockDevice::attach_lane`:
//! submissions then leave through the source, completions arrive
//! only via `take_completions` (the source's domain inbox), and
//! the device NEVER reads the ring's completion queue or waits on
//! it -- a CQE that belongs to another domain is never consumed or
//! dropped by the device. The blocking wrappers that would wait on
//! or drain a ring the device does not own (`wait_completions`,
//! the `write_all_sync`/`read_exact_at`/`write_batch`/`sync`
//! family) refuse with an error in attached mode; drive the device
//! through `submit_*` + `poll_completions*` from the lane loop
//! instead. `detach_lane` hands the device a fresh owned ring back
//! (post-lane shutdown, standalone tools).

use std::collections::VecDeque;
use std::fs::{File, OpenOptions};
use std::io;
use std::ops::{Deref, DerefMut};
use std::os::unix::fs::{FileTypeExt, OpenOptionsExt};
use std::os::unix::io::AsRawFd;
use std::path::PathBuf;
use std::sync::Arc;

use io_uring::{IoUring, opcode, types};
pub use laneio::{DEFAULT_FIXED_READ_SLOTS, DEFAULT_FIXED_READ_SLOT_SIZE};
use laneio::{Source, domain_of, tag, DOMAIN_DEVICE};

/// Default number of registered fixed read-buffer slots requested when
/// attaching to a shared lane ring (512 * 64 KiB = 32 MiB/lane when
/// `RLIMIT_MEMLOCK` is unlimited; `laneio::Ring::ensure_read_buf_pool`
/// steps down automatically to 256/128/64/32/16 under tighter limits).
pub const ATTACHED_FIXED_READ_SLOTS: usize = 512;

/// Default tiered fixed read-buffer pool budget in MiB per lane when
/// attaching to a shared lane ring (`SNODE_FIXED_READ_MIB`, clamped `1..=64`).
pub const DEFAULT_ATTACHED_READ_POOL_MIB: usize = 32;

/// Alignment unit for every device transfer (4 KiB logical blocks).
pub const ALIGN: u64 = 4096;
const O_DIRECT: i32 = 0o40000;

/// The device's inflight depth, and the SQ size of its owned
/// (standalone) ring. Also the reserve a shared lane ring must
/// keep for this device's entries: whoever sizes a lane ring for a
/// device-bearing lane holds at least this many SQ/CQ entries for
/// the device (the network bearer mirrors it in its sizing
/// constant; see `laneio::Ring::new` callers).
pub const RING_DEPTH: u32 = 1024;

/// The device's demand on a SHARED lane ring (`laneio::Demand`):
/// the constant declared ONCE, where it is true. `RING_DEPTH` of
/// SQ (its inflight depth) and of CQ (one completion per SQE).
/// The bearer's sizing prices its mirror (`DEVICE_RING_RESERVE`)
/// from this via snode's compile-time tie test; whoever builds a
/// lane budget passes `lane_demand()` as the device's demand.
pub fn lane_demand() -> laneio::Demand {
    laneio::Demand {
        sq: RING_DEPTH,
        cq: RING_DEPTH,
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum IoMode {
    /// io_uring + O_DIRECT on a regular file or block device.
    Direct,
    /// NVMe passthrough via io_uring_cmd (reserved; see module doc).
    Passthrough,
}

/// How durable a completed write is (platform.md 4.6 persistence
/// domains): the device capability that decides whether a batch
/// needs an explicit flush after its writes complete.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum FlushPolicy {
    /// FSYNC after every batch (safe default: files, unknown drives).
    Fsync,
    /// Delayed group commit (default): batch writes complete without
    /// an accompanying flush; the caller periodically calls
    /// `BlockDevice::sync` after at most `max_ms` milliseconds (or
    /// `SYNC_BYTES`). This is the fast path for replicated
    /// deployments that can recover recent writes from peers. It is
    /// not a durability guarantee for a single node.
    Delayed { max_ms: u64 },
    /// No flush barrier: skips `fdatasync`/`IORING_OP_FSYNC` SQEs after
    /// writes complete. Unsafe for crash durability; intended for
    /// benchmarking and ephemeral use only. Real PLP drives should use
    /// `Durable` or `Fsync`, which benefit from fast hardware flushes.
    None,
    /// Group-committed durable tier (R11): put tickets fire `Ok`
    /// only after an `fdatasync` covering their batch (records +
    /// commit block) completes. At most one `fdatasync` is in
    /// flight per lane; a load-active timer closes batches after
    /// `commit_ms` milliseconds.
    Durable { commit_ms: u64 },
}

#[derive(Clone, Debug)]
pub struct DeviceConfig {
    pub path: PathBuf,
    pub mode: IoMode,
    pub read_only: bool,
    /// Regular files only: size the file to this many bytes at open
    /// (sparse). Ignored for block devices (their size is fixed).
    pub create_bytes: Option<u64>,
    /// Passthrough only: namespace id (guardrail-checked once the
    /// backend lands; bounds derive from the configured partition).
    pub nsid: u32,
    /// Fsync policy for batch writes (see `FlushPolicy`).
    pub flush_policy: FlushPolicy,
}

fn register_read_pool_adaptive(
    ring: &IoUring,
    max_slots: usize,
    slot_size: usize,
) -> Option<Arc<laneio::FixedReadPool>> {
    for slots in [max_slots, 64, 32, 16] {
        if slots > max_slots {
            continue;
        }
        if let Ok(pool) = laneio::FixedReadPool::register(ring, slots, slot_size) {
            return Some(pool);
        }
    }
    None
}

impl Default for DeviceConfig {
    fn default() -> Self {
        Self {
            path: PathBuf::new(),
            mode: IoMode::Direct,
            read_only: false,
            create_bytes: None,
            nsid: 1,
            flush_policy: FlushPolicy::Delayed { max_ms: 50 },
        }
    }
}

/// Device-level I/O counters: what the DEVICE was actually asked to
/// do, as opposed to the store's payload-only `DiskMetrics`. Every
/// operation is counted ONCE, at the moment its SQE is successfully
/// pushed to the submission queue, with bytes as submitted -- so
/// segment padding, commit blocks, metadata-log frames, superblock
/// updates, and the 4 KiB read-alignment rounding are all included
/// (that is the point: device throughput and write amplification).
/// A push that failed and was retried inside `submit_entry` counts
/// once (the retry only reaches the counting line on success); an
/// op refused back to the caller (`WouldBlock`, `Unsupported`)
/// never counts. A submission that later completes with an error
/// still counted: it was submitted.
/// Plain `u64` fields under the device's lane-thread discipline
/// (see `DevState`); no atomics, no locking, no allocation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct IoCounters {
    /// Write ops submitted (data records, commit blocks, metadata
    /// log frames, superblock updates alike).
    pub dev_writes: u64,
    /// Bytes submitted for write: the length handed to the device
    /// (`padded`/aligned, never the raw payload length).
    pub dev_write_bytes: u64,
    /// Read ops submitted (record reads, log replay, scan).
    pub dev_reads: u64,
    /// Bytes submitted for read: the aligned window length (an
    /// unaligned `read_exact_at` reads its whole rounded-up block).
    pub dev_read_bytes: u64,
    /// Fsync (DATASYNC) ops submitted (explicit `sync`s, batch
    /// flush policy syncs, the sync tail of `write_all_sync`).
    pub dev_syncs: u64,
}

/// One aligned write in a batch. `data` must start at a 4096-aligned
/// address with a 4096-multiple length (the store guarantees this
/// via its staging buffer); `offset` must be 4096-aligned.
pub struct BatchWrite<'a> {
    pub offset: u64,
    pub data: &'a [u8],
}

/// Bounded lane-local freelist of `AlignedBuf`s so fallback `opcode::Read`
/// paths reuse already-faulted 4 KiB-aligned pages instead of calling
/// `alloc`/`dealloc` (and triggering kernel page faults) on every read.
///
/// Safety: shared-nothing lane-owned state; `acquire` and `recycle` must
/// run on the owning lane thread.
pub struct AlignedBufPool {
    /// Lazily bound to the first thread that calls `acquire`, so a pool
    /// created on a spawning thread and moved to a lane thread recycles
    /// normally without permitting cross-thread access to `free`.
    owner: std::sync::OnceLock<std::thread::ThreadId>,
    slot_size: usize,
    max_cached: usize,
    free: std::cell::UnsafeCell<Vec<AlignedBuf>>,
}

// SAFETY: one pool instance is owned per lane thread and only accessed there.
// `OnceLock` safely arbitrates one-time lazy owner binding; `acquire` asserts
// `owner` and `recycle` checks `owner` before touching `free`, so cross-thread
// drops deallocate directly without accessing the `UnsafeCell`.
unsafe impl Sync for AlignedBufPool {}

impl AlignedBufPool {
    pub fn new(slot_size: usize, max_cached: usize) -> Arc<Self> {
        Arc::new(Self {
            owner: std::sync::OnceLock::new(),
            slot_size,
            max_cached,
            free: std::cell::UnsafeCell::new(Vec::with_capacity(max_cached.min(64))),
        })
    }

    pub fn acquire(self: &Arc<Self>, len: usize) -> AlignedBuf {
        let cur = std::thread::current().id();
        let owner = *self.owner.get_or_init(|| cur);
        assert_eq!(
            owner, cur,
            "AlignedBufPool::acquire called from non-owning thread"
        );
        if len == self.slot_size {
            // SAFETY: lane-local freelist; verified current thread owns `self`.
            let free = unsafe { &mut *self.free.get() };
            if let Some(mut buf) = free.pop() {
                buf.pool = Some(Arc::clone(self));
                return buf;
            }
        }
        // Zero on cold-miss so `&mut [u8]` over a pooled `AlignedBuf` is never
        // uninitialized UB; warm hits reuse already-zeroed/written pages.
        let mut buf = AlignedBuf::zeroed(len);
        if len == self.slot_size {
            buf.pool = Some(Arc::clone(self));
        }
        buf
    }

    fn recycle(&self, mut buf: AlignedBuf) {
        buf.pool = None;
        if buf.layout.size() != self.slot_size
            || self.owner.get().copied() != Some(std::thread::current().id())
        {
            return;
        }
        // SAFETY: verified current thread is `self.owner`.
        let free = unsafe { &mut *self.free.get() };
        if free.len() < self.max_cached {
            free.push(buf);
        }
    }
}

/// 4096-aligned heap buffer for direct IO staging.
pub struct AlignedBuf {
    ptr: *mut u8,
    layout: std::alloc::Layout,
    pool: Option<Arc<AlignedBufPool>>,
}

impl AlignedBuf {
    pub fn zeroed(len: usize) -> Self {
        let layout =
            std::alloc::Layout::from_size_align(len.max(1), ALIGN as usize).expect("aligned layout");
        let ptr = unsafe { std::alloc::alloc_zeroed(layout) };
        assert!(!ptr.is_null(), "aligned allocation failed");
        Self { ptr, layout, pool: None }
    }

    /// Uninitialized allocation for device-read targets: the
    /// kernel fills every byte before the completion is handed
    /// out (and completion length-checks first), so the memset
    /// pass of `zeroed` is pure waste on the read path.
    ///
    /// # Safety
    /// The caller must initialize every byte that is subsequently read
    /// (for example, via a successful `O_DIRECT` read covering that range).
    pub unsafe fn uninit(len: usize) -> Self {
        let layout =
            std::alloc::Layout::from_size_align(len.max(1), ALIGN as usize).expect("aligned layout");
        // SAFETY: allocation only; contents are written by the
        // device before any read (see above).
        let ptr = unsafe { std::alloc::alloc(layout) };
        assert!(!ptr.is_null(), "aligned allocation failed");
        Self { ptr, layout, pool: None }
    }

    /// Detach this buffer from any lane-local `AlignedBufPool` so that
    /// dropping it on another thread frees it directly instead of touching
    /// the pool's `UnsafeCell<Vec>`.
    pub fn detach_pool(&mut self) {
        self.pool = None;
    }

    pub fn as_mut_ptr(&mut self) -> *mut u8 {
        self.ptr
    }

    pub fn as_slice(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.ptr, self.layout.size()) }
    }

    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        unsafe { std::slice::from_raw_parts_mut(self.ptr, self.layout.size()) }
    }
}

impl Deref for AlignedBuf {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl DerefMut for AlignedBuf {
    fn deref_mut(&mut self) -> &mut [u8] {
        self.as_mut_slice()
    }
}

impl Drop for AlignedBuf {
    fn drop(&mut self) {
        if let Some(pool) = self.pool.take() {
            let recycled = Self {
                ptr: self.ptr,
                layout: self.layout,
                pool: None,
            };
            // Mark self as empty before passing ownership to pool.
            self.ptr = std::ptr::null_mut();
            pool.recycle(recycled);
            return;
        }
        if !self.ptr.is_null() {
            unsafe { std::alloc::dealloc(self.ptr, self.layout) };
        }
    }
}

// SAFETY: the buffer is only borrowed for the duration of one
// synchronous submission wait (callers hold it until completion);
// moving it between threads transfers that exclusive borrow.
unsafe impl Send for AlignedBuf {}
unsafe impl Sync for AlignedBuf {}

/// Zero-copy `bytes::Buf` view over an `Arc<AlignedBuf>` range:
/// get payloads share the staging/device buffer (the Arc keeps it
/// alive; readers only read). Used via `Bytes::from_owner`.
pub struct AlignedOwner {
    buf: std::sync::Arc<AlignedBuf>,
    range: std::ops::Range<usize>,
}

impl AlignedOwner {
    pub fn new(buf: std::sync::Arc<AlignedBuf>, range: std::ops::Range<usize>) -> Self {
        assert!(
            buf.pool.is_none(),
            "AlignedBuf must be detached from its lane-local AlignedBufPool before wrapping in AlignedOwner"
        );
        Self { buf, range }
    }
}

impl AsRef<[u8]> for AlignedOwner {
    fn as_ref(&self) -> &[u8] {
        &self.buf.as_slice()[self.range.clone()]
    }
}

impl bytes::Buf for AlignedOwner {
    fn remaining(&self) -> usize {
        self.range.end - self.range.start
    }

    fn chunk(&self) -> &[u8] {
        &self.buf.as_slice()[self.range.clone()]
    }

    fn advance(&mut self, cnt: usize) {
        assert!(
            cnt <= self.remaining(),
            "AlignedOwner::advance out of bounds: {cnt} > {}",
            self.remaining()
        );
        self.range.start += cnt;
    }
}

/// Zero-copy `bytes::Buf` view over a `laneio::FixedBufLease` range:
/// used via `Bytes::from_owner`. Dropping the last `Bytes` clone (on
/// the lane thread or any other thread) drops the lease and returns
/// the slot to the registered `FixedReadPool`.
pub struct FixedBufOwner {
    lease: laneio::FixedBufLease,
    range: std::ops::Range<usize>,
}

impl FixedBufOwner {
    pub fn new(lease: laneio::FixedBufLease, range: std::ops::Range<usize>) -> Self {
        Self { lease, range }
    }
}

impl AsRef<[u8]> for FixedBufOwner {
    fn as_ref(&self) -> &[u8] {
        &self.lease.as_slice()[self.range.clone()]
    }
}

impl bytes::Buf for FixedBufOwner {
    fn remaining(&self) -> usize {
        self.range.end - self.range.start
    }

    fn chunk(&self) -> &[u8] {
        &self.lease.as_slice()[self.range.clone()]
    }

    fn advance(&mut self, cnt: usize) {
        assert!(
            cnt <= self.remaining(),
            "FixedBufOwner::advance out of bounds: {cnt} > {}",
            self.remaining()
        );
        self.range.start += cnt;
    }
}

pub(crate) fn align_up(v: u64, align: u64) -> u64 {
    v.div_ceil(align) * align
}

fn invalid(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.to_string())
}

fn unsupported(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::Unsupported, msg.to_string())
}

/// The error every blocking wrapper returns in attached mode (see
/// the module doc): they would wait on or drain a ring the device
/// does not own -- a CQE that belongs to another domain must never
/// be consumed or dropped by the device.
fn attached_error() -> io::Error {
    io::Error::other(
        "device attached to a lane source: drive it from the lane loop".to_string(),
    )
}

/// Whether `e` is THE attached-mode refusal (`attached_error`):
/// callers that must never see it while driving the lane loop
/// count it (snode's `attached_refusals`) instead of papering over
/// it -- any nonzero count is a bug.
pub fn is_attached_error(e: &io::Error) -> bool {
    e.to_string().contains("attached to a lane source")
}

/// CQE result -> write outcome (negative = errno; short write is
/// WriteZero, mirroring the synchronous paths).
fn write_result(result: i32, expected: i32) -> io::Result<()> {
    if result < 0 {
        Err(io::Error::from_raw_os_error(
            result.checked_neg().unwrap_or(libc::EIO),
        ))
    } else if result != expected {
        Err(io::Error::new(io::ErrorKind::WriteZero, "short direct write"))
    } else {
        Ok(())
    }
}

/// Size of a block device in bytes via sysfs (`stat` reports 0 for
/// block devices). `None` for regular files / missing sysfs entries.
pub fn block_device_size(file: &File) -> Option<u64> {
    let target = std::fs::read_link(format!("/proc/self/fd/{}", file.as_raw_fd())).ok()?;
    let dev_name = target.strip_prefix("/dev/").ok()?.to_str()?;
    for disk in std::fs::read_dir("/sys/block").ok()? {
        let disk = disk.ok()?;
        let name = disk.file_name();
        let direct = format!("{}/size", disk.path().display());
        let part = format!("{}/{dev_name}/size", disk.path().display());
        let sysfs_path = if name == dev_name { direct } else { part };
        if let Ok(s) = std::fs::read_to_string(&sysfs_path) {
            if let Ok(sectors) = s.trim().parse::<u64>() {
                return Some(sectors * 512);
            }
        }
    }
    None
}

/// One opened device: regular file or partition, direct IO only.
pub struct BlockDevice {
    inner: Box<DirectDev>,
    size: u64,
}

struct DirectDev {
    file: File,
    /// Ring + inflight bookkeeping. Lane-owned: every entry point
    /// (submit/poll/sync wrappers) is called from the one owning
    /// thread, so no lock is taken (see the `Sync` impl below).
    state: std::cell::UnsafeCell<DevState>,
    is_block_device: bool,
    flush_policy: FlushPolicy,
}

// SAFETY: the device is accessed only from its one owning lane
// thread (store entry points all run there; sync wrappers are
// called from that same thread in production and from the test
// thread in unit tests). `Sync` is required by the `Arc`
// ownership shape around `BlockDevice`; the discipline is
// upheld by construction (one device per lane/store, never
// shared), mirroring `LaneCell` in snode.
unsafe impl Sync for DirectDev {}

/// Ring + async-op bookkeeping under one lock. Every submission
/// (split-phase or synchronous-over-async) goes through the one
/// token-tagged core below; completions land in a single done
/// queue that both pollers and sync waiters consume from.
struct DevState {
    /// The owned (standalone) ring. `None` while a lane source is
    /// attached (`source` below); recreated on `detach_lane`.
    ring: Option<IoUring>,
    /// Registered fixed read-buffer pool for the active ring (owned
    /// standalone ring or attached lane ring). Declared *after* `ring`
    /// so Rust closes/unregisters the `io_uring` fd before dropping
    /// this `Arc<FixedReadPool>`.
    read_pool: Option<Arc<laneio::FixedReadPool>>,
    /// Per-device recycle freelist for fallback `AlignedBuf` reads
    /// (`opcode::Read` when `read_pool` is absent or exhausted).
    fallback_pool: Arc<AlignedBufPool>,
    /// The attached lane completion source (see `attach_lane`):
    /// while present the device owns NO ring -- submissions leave
    /// through it, completions arrive only via
    /// `take_completions`, and the blocking wrappers refuse. The
    /// one lane thread is the only caller of every entry point
    /// here, so the `Arc<dyn Source>` behind this option never
    /// aliases across threads in practice (it is `Send + Sync`
    /// so the attach can happen wherever the handle lives).
    source: Option<Arc<dyn Source>>,
    /// Scratch for `take_completions` in attached mode (taken and
    /// returned per harvest; capacity retained).
    source_scratch: Vec<(u64, i32)>,
    /// Scratch for the standalone ring harvest (taken and returned
    /// per harvest; capacity retained -- routing needs the whole
    /// state free while the CQ iterator borrows the ring).
    ring_scratch: Vec<(u64, i32)>,
    /// In-flight records in a slab indexed by `(token & TOKEN_SLOT_MASK) - 1`
    /// (slot 0 / token 0 is the harvest skip sentinel). Each entry stores the
    /// exact generation-tagged token (`(gen << 24) | (slot + 1)`) so a stale
    /// completion can never collide with a reused slot or a queued completion
    /// still waiting in `done`. Freed slots recycle through `free_tokens`, so
    /// submit/harvest remain O(1) index ops with no hashing on the per-op path.
    inflight: Vec<Option<(u64, Inflight)>>,
    free_tokens: Vec<u32>,
    /// Monotonic 24-bit generation counter (non-zero, wraps 0x00FF_FFFF -> 1).
    next_gen: u64,
    live: usize,
    done: VecDeque<DevCompletion>,
    /// SQEs queued but not yet submitted (deferred submit, see
    /// `submit_entry`): one `ring.submit()` at the next poll
    /// boundary covers the whole round's entries.
    pending_submit: bool,
    /// Device-level I/O counters (see `IoCounters`): bumped in
    /// `submit_entry` on the successful-push path only. Plain u64:
    /// the lane-thread discipline above covers them (snapshots are
    /// taken before the lane starts and after it joins).
    dev_writes: u64,
    dev_write_bytes: u64,
    dev_reads: u64,
    dev_read_bytes: u64,
    dev_syncs: u64,
    /// `opcode::ReadFixed` ops submitted successfully.
    read_fixed_ops: u64,
    /// Reads submitted via `submit_read_auto` / `read_exact_at` that
    /// fell back to `opcode::Read` (no pool registered, `want >
    /// slot_size`, or pool exhausted).
    read_fixed_fallback_ops: u64,
}

impl Drop for DevState {
    fn drop(&mut self) {
        // In attached mode, the shared lane ring outlives this device.
        // If ops are still in flight when DevState is dropped, leak their
        // buffers rather than freeing memory under active kernel DMA.
        if self.source.is_some() && self.live > 0 {
            for slot in self.inflight.drain(..) {
                if let Some((_, inflight)) = slot {
                    match inflight {
                        Inflight::Write { _buf, .. } => std::mem::forget(_buf),
                        Inflight::Read { buf, .. } => std::mem::forget(buf),
                        Inflight::ReadFixed { lease, .. } => std::mem::forget(lease),
                        Inflight::WriteBorrowed { .. } | Inflight::Sync => {}
                    }
                }
            }
        }
    }
}

enum Inflight {
    /// The buffer lives here for the flight's duration (the kernel
    /// reads it asynchronously); never read back on this side.
    Write {
        _buf: Arc<AlignedBuf>,
        expected: i32,
    },
    /// Synchronous-path borrowed write: the buffer belongs to the
    /// caller, which waits on this token before returning (the
    /// buffer outlives the flight by construction). Only the
    /// expected byte count is recorded.
    WriteBorrowed { expected: i32 },
    Read {
        buf: AlignedBuf,
        expected: i32,
    },
    ReadFixed {
        lease: laneio::FixedBufLease,
        expected: i32,
    },
    Sync,
}

/// One asynchronous device operation, submitted without waiting
/// (`BlockDevice::submit_*`); its completion arrives via
/// `BlockDevice::poll_completions` tagged with the same token.
pub enum DevCompletion {
    Write { token: u64, result: io::Result<()> },
    /// The read buffer comes back filled (aligned length: the
    /// caller slices its range out -- unaligned-offset handling
    /// stays the caller's, as in `read_exact_at`).
    Read { token: u64, result: io::Result<AlignedBuf> },
    /// A read completed into a leased slot from the registered
    /// `io_uring` fixed read-buffer pool.
    ReadFixed {
        token: u64,
        result: io::Result<laneio::FixedBufLease>,
    },
    Sync { token: u64, result: io::Result<()> },
}

impl DevCompletion {
    /// The submission token this completion belongs to.
    pub fn token(&self) -> u64 {
        match self {
            DevCompletion::Write { token, .. }
            | DevCompletion::Read { token, .. }
            | DevCompletion::ReadFixed { token, .. }
            | DevCompletion::Sync { token, .. } => *token,
        }
    }
}

impl std::fmt::Debug for DevCompletion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Shape + token + status only: read buffers are opaque
        // device memory (and large).
        match self {
            DevCompletion::Write { token, result } => f
                .debug_struct("Write")
                .field("token", token)
                .field("result", result)
                .finish(),
            DevCompletion::Read { token, result } => f
                .debug_struct("Read")
                .field("token", token)
                .field("result", &result.as_ref().map(|buf| buf.len()))
                .finish(),
            DevCompletion::ReadFixed { token, result } => f
                .debug_struct("ReadFixed")
                .field("token", token)
                .field("result", &result.as_ref().map(|lease| lease.len()))
                .finish(),
            DevCompletion::Sync { token, result } => f
                .debug_struct("Sync")
                .field("token", token)
                .field("result", result)
                .finish(),
        }
    }
}

/// `NVME_URING_CMD_IO` (`_IOWR('N', 0x80, struct nvme_uring_cmd)`).
pub const NVME_URING_CMD_IO: u32 = 0xC050_4E80;
/// NVMe NVM command set opcodes used by passthrough.
pub const NVME_CMD_FLUSH: u8 = 0x00;
pub const NVME_CMD_WRITE: u8 = 0x01;
pub const NVME_CMD_READ: u8 = 0x02;

/// Linux `struct nvme_uring_cmd` (80 bytes) passed via `opcode::UringCmd80`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NvmeUringCmd {
    pub opcode: u8,
    pub flags: u8,
    pub rsvd1: u16,
    pub nsid: u32,
    pub cdw2: u32,
    pub cdw3: u32,
    pub metadata: u64,
    pub addr: u64,
    pub metadata_len: u32,
    pub data_len: u32,
    pub cdw10: u32,
    pub cdw11: u32,
    pub cdw12: u32,
    pub cdw13: u32,
    pub cdw14: u32,
    pub cdw15: u32,
    pub timeout_ms: u32,
    pub rsvd2: u32,
    pub rsvd3: [u32; 2],
}

const _: () = assert!(std::mem::size_of::<NvmeUringCmd>() == 80);

impl NvmeUringCmd {
    pub fn as_bytes(&self) -> [u8; 80] {
        // SAFETY: `NvmeUringCmd` is `#[repr(C)]`, 80 bytes, all integer fields, no padding.
        unsafe { std::mem::transmute_copy(self) }
    }
}

/// Partition-scoped LBA guardrail for NVMe passthrough commands.
/// All offsets passed to `check_range` are relative to the partition start (0-based).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PartitionBounds {
    pub start_lba: u64,
    pub lba_count: u64,
    pub lba_shift: u32,
}

impl PartitionBounds {
    pub fn new(start_lba: u64, lba_count: u64, lba_shift: u32) -> io::Result<Self> {
        if !(9..=16).contains(&lba_shift) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("unsupported logical block shift: {lba_shift}"),
            ));
        }
        Ok(Self {
            start_lba,
            lba_count,
            lba_shift,
        })
    }

    /// Logical block size in bytes (`1 << lba_shift`).
    pub fn logical_block_size(&self) -> u64 {
        1u64 << self.lba_shift
    }

    /// Total partition capacity in bytes.
    pub fn byte_len(&self) -> u64 {
        self.lba_count.saturating_mul(1u64 << self.lba_shift)
    }

    /// Parse partition bounds from sysfs under `/sys/block/<disk>/<part>/{start,size}`
    /// and `/sys/block/<disk>/queue/logical_block_size`.
    /// Note: sysfs `start` and `size` are always in 512-byte sectors.
    pub fn from_sysfs(disk: &str, part: &str) -> io::Result<Self> {
        Self::from_sysfs_root(std::path::Path::new("/sys/block"), disk, part)
    }

    fn from_sysfs_root(root: &std::path::Path, disk: &str, part: &str) -> io::Result<Self> {
        let base = root.join(disk);
        let part_dir = base.join(part);
        let start_s = std::fs::read_to_string(part_dir.join("start"))?;
        let size_s = std::fs::read_to_string(part_dir.join("size"))?;
        let lbs_s = std::fs::read_to_string(base.join("queue").join("logical_block_size"))?;
        Self::parse_sysfs_values(&start_s, &size_s, &lbs_s)
    }

    fn parse_sysfs_values(start_s: &str, size_s: &str, lbs_s: &str) -> io::Result<Self> {
        let start_512 = start_s
            .trim()
            .parse::<u64>()
            .map_err(|e| invalid(&format!("bad sysfs start: {e}")))?;
        let size_512 = size_s
            .trim()
            .parse::<u64>()
            .map_err(|e| invalid(&format!("bad sysfs size: {e}")))?;
        let lbs = lbs_s
            .trim()
            .parse::<u64>()
            .map_err(|e| invalid(&format!("bad sysfs logical_block_size: {e}")))?;
        if !lbs.is_power_of_two() || !(512..=65536).contains(&lbs) {
            return Err(invalid(&format!("unsupported logical_block_size: {lbs}")));
        }
        let lba_shift = lbs.trailing_zeros();
        let sectors_per_lba = lbs / 512;
        if start_512 % sectors_per_lba != 0 || size_512 % sectors_per_lba != 0 {
            return Err(invalid(
                "partition start/size is not aligned to logical_block_size",
            ));
        }
        Self::new(
            start_512 / sectors_per_lba,
            size_512 / sectors_per_lba,
            lba_shift,
        )
    }

    /// Validate that `[offset, offset + len)` is strictly within `[0, byte_len())`
    /// and aligned to `logical_block_size()`. Returns `(absolute_slba, nlb_minus_1)`.
    pub fn check_range(&self, offset: u64, len: u64) -> io::Result<(u64, u16)> {
        if len == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "passthrough I/O length must be > 0",
            ));
        }
        let lbs = self.logical_block_size();
        if !offset.is_multiple_of(lbs) || !len.is_multiple_of(lbs) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "passthrough I/O must be {lbs}-byte aligned: offset={offset} len={len}"
                ),
            ));
        }
        let end = offset.checked_add(len).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "passthrough I/O offset overflow")
        })?;
        if end > self.byte_len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "passthrough I/O out of partition bounds: end={end} > cap={}",
                    self.byte_len()
                ),
            ));
        }
        let rel_lba = offset >> self.lba_shift;
        let nlb = len >> self.lba_shift;
        if nlb > (u16::MAX as u64) + 1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("passthrough I/O exceeds NVMe 16-bit NLB limit: nlb={nlb}"),
            ));
        }
        let slba = self.start_lba.checked_add(rel_lba).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "passthrough SLBA overflow")
        })?;
        Ok((slba, (nlb - 1) as u16))
    }

    pub fn build_read_cmd(
        &self,
        nsid: u32,
        offset: u64,
        buf_ptr: u64,
        len: u64,
    ) -> io::Result<NvmeUringCmd> {
        let (slba, nlb0) = self.check_range(offset, len)?;
        Ok(NvmeUringCmd {
            opcode: NVME_CMD_READ,
            nsid,
            addr: buf_ptr,
            data_len: len as u32,
            cdw10: slba as u32,
            cdw11: (slba >> 32) as u32,
            cdw12: nlb0 as u32,
            ..Default::default()
        })
    }

    pub fn build_write_cmd(
        &self,
        nsid: u32,
        offset: u64,
        buf_ptr: u64,
        len: u64,
    ) -> io::Result<NvmeUringCmd> {
        let (slba, nlb0) = self.check_range(offset, len)?;
        Ok(NvmeUringCmd {
            opcode: NVME_CMD_WRITE,
            nsid,
            addr: buf_ptr,
            data_len: len as u32,
            cdw10: slba as u32,
            cdw11: (slba >> 32) as u32,
            cdw12: nlb0 as u32,
            ..Default::default()
        })
    }

    pub fn build_flush_cmd(&self, nsid: u32) -> NvmeUringCmd {
        NvmeUringCmd {
            opcode: NVME_CMD_FLUSH,
            nsid,
            ..Default::default()
        }
    }
}

impl BlockDevice {
    /// Open the device per `cfg`. Regular files may be created and
    /// sized (`create_bytes`); block devices are never resized.
    pub fn open(cfg: &DeviceConfig) -> io::Result<Self> {
        match cfg.mode {
            IoMode::Direct => Self::open_direct(cfg, true),
            IoMode::Passthrough => Err(unsupported("nvme passthrough is not implemented")),
        }
    }

    /// Open the device for attached lane mode: skips registering a
    /// standalone `FixedReadPool` on the temporary owned ring so
    /// multiple lanes do not compete for `RLIMIT_MEMLOCK` before
    /// `attach_lane` runs.
    pub fn open_for_lane(cfg: &DeviceConfig) -> io::Result<Self> {
        match cfg.mode {
            IoMode::Direct => Self::open_direct(cfg, false),
            IoMode::Passthrough => Err(unsupported("nvme passthrough is not implemented")),
        }
    }

    fn open_direct(cfg: &DeviceConfig, register_pool: bool) -> io::Result<Self> {
        let mut oo = OpenOptions::new();
        oo.read(true)
            .write(!cfg.read_only)
            .create(cfg.create_bytes.is_some() && !cfg.read_only)
            .truncate(false)
            .custom_flags(O_DIRECT);
        let file = oo.open(&cfg.path)?;
        let meta = file.metadata()?;
        let is_dev = meta.file_type().is_block_device();
        let size = if is_dev {
            block_device_size(&file)
                .ok_or_else(|| invalid("cannot determine block device size"))?
        } else {
            if let Some(n) = cfg.create_bytes {
                if meta.len() < n {
                    file.set_len(n)?;
                }
            }
            meta.len().max(cfg.create_bytes.unwrap_or(0))
        };
        // Coop taskrun (completions flush on the submitting
        // thread's enter), with a plain-ring fallback for older
        // kernels. No SINGLE_ISSUER: a DirectDev is opened on the
        // spawning thread and used on the lane thread.
        let ring = match IoUring::builder()
            .setup_coop_taskrun()
            .build(RING_DEPTH)
        {
            Ok(r) => r,
            Err(_) => IoUring::new(RING_DEPTH)?,
        };
        let read_pool = if register_pool {
            register_read_pool_adaptive(
                &ring,
                DEFAULT_FIXED_READ_SLOTS,
                DEFAULT_FIXED_READ_SLOT_SIZE,
            )
        } else {
            None
        };
        let fallback_pool = AlignedBufPool::new(DEFAULT_FIXED_READ_SLOT_SIZE, 256);
        Ok(Self {
            inner: Box::new(DirectDev {
                file,
                state: std::cell::UnsafeCell::new(DevState {
                    ring: Some(ring),
                    read_pool,
                    fallback_pool,
                    source: None,
                    source_scratch: Vec::new(),
                    ring_scratch: Vec::new(),
                    inflight: Vec::new(),
                    free_tokens: Vec::new(),
                    next_gen: 1,
                    live: 0,
                    done: VecDeque::new(),
                    pending_submit: false,
                    dev_writes: 0,
                    dev_write_bytes: 0,
                    dev_reads: 0,
                    dev_read_bytes: 0,
                    dev_syncs: 0,
                    read_fixed_ops: 0,
                    read_fixed_fallback_ops: 0,
                }),
                is_block_device: is_dev,
                flush_policy: cfg.flush_policy,
            }),
            size,
        })
    }

    /// Device size in bytes (file length or block-device sectors).
    pub fn size(&self) -> u64 {
        self.size
    }

    pub fn flush_policy(&self) -> FlushPolicy {
        self.inner.flush_policy
    }

    /// Whether the underlying file is a block device (vs regular file).
    pub fn is_block_device(&self) -> bool {
        self.inner.is_block_device
    }

    /// Snapshot of the device-level I/O counters (see `IoCounters`
    /// for exactly what is counted). Plain copy under the lane-
    /// thread discipline: call from the owning thread (production:
    /// before the lane starts and after it has been joined -- the
    /// same discipline as the sync wrappers).
    pub fn io_counters(&self) -> IoCounters {
        let s = self.inner.state_mut();
        IoCounters {
            dev_writes: s.dev_writes,
            dev_write_bytes: s.dev_write_bytes,
            dev_reads: s.dev_reads,
            dev_read_bytes: s.dev_read_bytes,
            dev_syncs: s.dev_syncs,
        }
    }

    /// Number of reads submitted via `opcode::ReadFixed`.
    pub fn read_fixed_ops(&self) -> u64 {
        self.inner.state_mut().read_fixed_ops
    }

    /// Number of reads through `submit_read_auto` / `read_exact_at`
    /// that fell back to `opcode::Read` (no pool, oversized, or pool
    /// exhausted).
    pub fn read_fixed_fallback_ops(&self) -> u64 {
        self.inner.state_mut().read_fixed_fallback_ops
    }

    /// Handle to the active registered fixed read-buffer pool, if any.
    pub fn read_fixed_pool(&self) -> Option<Arc<laneio::FixedReadPool>> {
        self.inner.state_mut().read_pool.as_ref().map(Arc::clone)
    }

    /// Aligned read of exactly `out.len()` bytes at `offset`
    /// (any caller alignment accepted; handled inside).
    pub fn read_exact_at(&self, out: &mut [u8], offset: u64) -> io::Result<()> {
        self.inner.read_exact_at(out, offset)
    }

    /// One aligned write + sync, awaited. `data` may be unaligned:
    /// it is staged through an `AlignedBuf` copy (metadata path).
    /// `offset` must be 4096-aligned.
    pub fn write_all_sync(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        self.inner.write_all_sync(offset, data)
    }

    /// Submit every write, then one fsync; await all completions.
    /// Each entry must already be 4096-aligned in address, offset,
    /// and length (the store's staging buffer guarantees this).
    pub fn write_batch(&self, writes: &[BatchWrite<'_>]) -> io::Result<()> {
        self.inner.write_batch(writes)
    }

    /// Flush device caches (one fsync round-trip).
    pub fn sync(&self) -> io::Result<()> {
        self.inner.sync()
    }

    // -- Split-phase async submission -----------------------------------
    //
    // One submission core: every op (including the synchronous
    // wrappers above, which are submit+wait over this same core)
    // is token-tagged and completes through the done queue. These
    // separate the phases: submit returns a token immediately; the
    // completion is harvested later from `poll_completions`. This
    // is the completion-driven shape the store's ticket pipeline
    // programs against (the lane never sleeps in the device).
    // `WouldBlock` means the submission queue is full: the caller
    // keeps its buffers and retries after harvesting completions.

    /// Queue an aligned write of the first `len` bytes of `data`;
    /// `data` must be 4096-aligned in address (its allocation may
    /// be larger than `len` -- a recycled staging buffer -- but
    /// only `len` bytes go to the device), `len` and `offset`
    /// 4096-aligned.
    pub fn submit_write(&self, offset: u64, data: Arc<AlignedBuf>, len: usize) -> io::Result<u64> {
        self.inner.submit_write(offset, data, len)
    }

    /// Queue an aligned write with `RWF_DSYNC` so the kernel flushes the
    /// written data (and required metadata) before completing the CQE.
    pub fn submit_write_dsync(
        &self,
        offset: u64,
        data: Arc<AlignedBuf>,
        len: usize,
    ) -> io::Result<u64> {
        self.inner.submit_write_with_flags(offset, data, len, libc::RWF_DSYNC)
    }

    /// Queue an aligned read of exactly `buf.len()` bytes at
    /// `offset` (both 4096-aligned, as the store stages them). On
    /// `WouldBlock` the buffer comes back for a later retry; on
    /// any other error it stays device-owned until its CQE lands
    /// in the done queue (None) -- never double-owned.
    pub fn submit_read(
        &self,
        offset: u64,
        buf: AlignedBuf,
    ) -> Result<u64, (io::Error, Option<AlignedBuf>)> {
        self.inner.submit_read(offset, buf)
    }

    /// Queue an aligned read of `want` bytes at `offset`, preferring
    /// `opcode::ReadFixed` from the registered read-buffer pool when
    /// `want <= slot_size` and a slot is free, and falling back to
    /// `opcode::Read` with `fallback_buf` (or a fresh `AlignedBuf`)
    /// otherwise.
    pub fn submit_read_auto(
        &self,
        offset: u64,
        want: usize,
        fallback_buf: Option<AlignedBuf>,
    ) -> Result<u64, (io::Error, Option<AlignedBuf>)> {
        self.inner.submit_read_auto(offset, want, fallback_buf)
    }

    /// Queue one fsync (DATASYNC).
    pub fn submit_sync(&self) -> io::Result<u64> {
        self.inner.submit_sync()
    }

    /// Harvest every completion available right now (non-blocking).
    pub fn poll_completions(&self) -> Vec<DevCompletion> {
        // The non-blocking harvest submits any deferred SQEs
        // (failures logged and retried inside) and then
        // harvests whatever is ready without blocking.
        self.inner.poll_completions(false).unwrap_or_default()
    }

    /// Submit any deferred SQEs now (the store's harvest calls
    /// this at its tail so entries queued during the harvest
    /// leave in the same round they were queued: one submit per
    /// round, no extra round of read latency).
    pub fn submit_pending_now(&self) {
        self.inner.submit_pending_now();
    }

    /// The lane source's ring's io_uring-enter counters as a JSON
    /// object (see `laneio::enters`): attached mode only, empty
    /// otherwise. Shutdown-path read for the stats line.
    pub fn io_enters_json(&self) -> String {
        self.inner.io_enters_json()
    }

    /// Non-blocking harvest appending into the caller's buffer
    /// (the store's per-round scratch: no allocation per round).
    pub fn poll_completions_into(&self, out: &mut Vec<DevCompletion>) {
        let _ = self.inner.poll_completions_into(false, out);
    }

    /// Harvest completions, waiting for at least one when none is
    /// ready and operations are in flight (the synchronous drive
    /// loops' blocking point -- cold paths only).
    pub fn wait_completions(&self) -> io::Result<Vec<DevCompletion>> {
        self.inner.poll_completions(true)
    }

    /// Whether any operation is in flight or an SQE sits queued
    /// but unsubmitted: the device's side of the store's
    /// quiescence check gating attach/detach of a lane source.
    pub fn has_inflight(&self) -> bool {
        let s = self.inner.state_mut();
        s.live != 0 || s.pending_submit
    }

    /// Attach the device to a lane completion source (see the
    /// `laneio` crate and the module doc's ATTACHED MODE): the
    /// device stops owning a ring -- submissions leave through the
    /// source, completions arrive only via its domain inbox, and
    /// the blocking wrappers (`wait_completions` and the
    /// `write_all_sync`/`read_exact_at`/`write_batch`/`sync`
    /// family) refuse with an error. Preconditions: no operations
    /// in flight (else an error), device not already attached.
    /// The owned ring is closed on attach; `detach_lane` hands a
    /// fresh one back (post-lane shutdown, standalone tools).
    pub fn attach_lane(&self, source: Arc<dyn Source>) -> io::Result<()> {
        self.inner.attach_lane(source)
    }

    /// Detach the lane source: requires no operations in flight
    /// (else an error) and gives the device a fresh owned ring
    /// again, restoring the standalone behavior byte-identically
    /// (plain tokens, own-ring harvests, working blocking
    /// wrappers).
    pub fn detach_lane(&self) -> io::Result<()> {
        self.inner.detach_lane()
    }

    /// Whether a lane source is currently attached (see
    /// `attach_lane`): callers pick their blocking vs non-blocking
    /// entry points by it (the store's log-append and the snode
    /// adapter's flush).
    pub fn attached(&self) -> bool {
        self.inner.attached()
    }
}

impl DirectDev {
    /// Attach (see `BlockDevice::attach_lane`): refuses with
    /// operations in flight or already attached; closes the owned
    /// ring and stores the source handle.
    fn attach_lane(&self, source: Arc<dyn Source>) -> io::Result<()> {
        let state = self.state_mut();
        if state.live != 0 || state.pending_submit {
            return Err(invalid(
                "device has operations in flight: quiesce it before attaching a lane source",
            ));
        }
        if state.source.is_some() {
            return Err(invalid("device is already attached to a lane source"));
        }
        // Close the owned ring without allocating an unused placeholder.
        // Drop standalone pool *after* the owned ring is closed so
        // the kernel unregisters the buffers before any possible free.
        let owned = state.ring.take();
        drop(owned);
        state.read_pool = None;
        let pool_mib = std::env::var("SNODE_FIXED_READ_MIB")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .map(|m| m.clamp(1, 64))
            .unwrap_or(DEFAULT_ATTACHED_READ_POOL_MIB);
        state.read_pool = source.ensure_tiered_read_buf_pool(pool_mib).or_else(|| {
            source.ensure_read_buf_pool(ATTACHED_FIXED_READ_SLOTS, DEFAULT_FIXED_READ_SLOT_SIZE)
        });
        state.source = Some(source);
        Ok(())
    }

    /// Detach (see `BlockDevice::detach_lane`): refuses with
    /// operations in flight or not attached; drops the source
    /// handle and creates a fresh owned ring.
    fn detach_lane(&self) -> io::Result<()> {
        let state = self.state_mut();
        if state.live != 0 || state.pending_submit {
            return Err(invalid(
                "device has operations in flight: quiesce it before detaching the lane source",
            ));
        }
        if state.source.is_none() {
            return Err(invalid("device is not attached to a lane source"));
        }
        // Build the replacement ring before dropping the attached source so a
        // ring-creation failure leaves the device in its valid attached state.
        let ring = match IoUring::builder().setup_coop_taskrun().build(RING_DEPTH) {
            Ok(r) => r,
            Err(_) => IoUring::new(RING_DEPTH)?,
        };
        let source = state.source.take().expect("checked above");
        // Release our cached reference to the lane ring's pool
        // (the lane ring itself still owns it until dropped).
        state.read_pool = None;
        drop(source);
        state.read_pool = register_read_pool_adaptive(
            &ring,
            DEFAULT_FIXED_READ_SLOTS,
            DEFAULT_FIXED_READ_SLOT_SIZE,
        );
        state.ring = Some(ring);
        Ok(())
    }

    /// Whether a lane source is attached (see `attach_lane`).
    fn attached(&self) -> bool {
        self.state_mut().source.is_some()
    }
}

impl DirectDev {
    /// Harvest every completion available right now into the done
    /// queue, routed by token. Standalone mode reads the owned
    /// ring's CQ; attached mode takes what the lane source parked
    /// for this device (the ring is not ours to read). Caller
    /// holds the state lock.
    fn harvest_locked(state: &mut DevState) {
        match &state.source {
            Some(source) => {
                // Attached mode: the ring is not ours. The source
                // hands over what its owner parked for the device's
                // domain (`take_completions` drains that inbox); a
                // CQE of any other domain never reaches here, so
                // the device can neither consume nor drop one.
                let mut parked = std::mem::take(&mut state.source_scratch);
                source.take_completions(&mut parked);
                for (user_data, result) in parked.drain(..) {
                    if domain_of(user_data) != DOMAIN_DEVICE {
                        // Unreachable through `laneio::RingSource`
                        // (the ring routes per domain); a broken
                        // custom source could yield one -- it cannot
                        // be routed home from here, so it is skipped
                        // (counted nowhere: there is no such site).
                        continue;
                    }
                    let token = user_data & !tag(DOMAIN_DEVICE);
                    Self::route_completion(state, token, result);
                }
                state.source_scratch = parked;
            }
            None => {
                // Standalone: read the owned ring's CQ. The CQ
                // iterator borrows `state.ring` for the loop, so
                // the CQEs are collected into the state-owned
                // scratch first (capacity retained: no steady-state
                // allocation) and routed after.
                let mut cqes = std::mem::take(&mut state.ring_scratch);
                let ring = state
                    .ring
                    .as_mut()
                    .expect("owned ring present when not attached");
                for cqe in ring.completion() {
                    cqes.push((cqe.user_data(), cqe.result()));
                }
                // The owned ring's drain is a plain-ring site: the
                // global table's cqes half.
                laneio::enters::global_cqes_add(cqes.len() as u64);
                for (token, result) in cqes.drain(..) {
                    Self::route_completion(state, token, result);
                }
                state.ring_scratch = cqes;
            }
        }
    }

    /// Token layout inside the 48-bit device token space (the top 16 bits
    /// are reserved for `laneio::domains::DOMAIN_DEVICE`):
    /// - bits  0..24: `slot + 1` (never 0, max 0x00FF_FFFF concurrent ops)
    /// - bits 24..48: non-zero monotonic generation counter (wraps to 1)
    const TOKEN_SLOT_BITS: u32 = 24;
    const TOKEN_SLOT_MASK: u64 = (1u64 << Self::TOKEN_SLOT_BITS) - 1;
    const TOKEN_GEN_MASK: u64 = 0x00FF_FFFF;

    #[inline]
    pub(crate) fn token_slot(token: u64) -> Option<usize> {
        let slot_plus_1 = token & Self::TOKEN_SLOT_MASK;
        if slot_plus_1 == 0 {
            None
        } else {
            Some((slot_plus_1 - 1) as usize)
        }
    }

    /// Route one harvested CQE by its generation-tagged device token:
    /// verify the stored token matches exactly, take the inflight record,
    /// free the slab slot, translate to a completion in the done queue.
    /// Unknown or generation-mismatched tokens are stale and dropped without
    /// disturbing any live op sharing the slot.
    fn route_completion(state: &mut DevState, token: u64, result: i32) {
        let Some(slot) = Self::token_slot(token) else {
            return; // no token-0 / slot-0 submissions exist anymore
        };
        let inflight = match state.inflight.get_mut(slot) {
            Some(entry) => match entry {
                Some((stored_token, _)) if *stored_token == token => entry.take().unwrap().1,
                _ => return, // empty slot or stale generation: leave live entry intact
            },
            None => return, // unknown slot: drop (stale by construction)
        };
        state.free_tokens.push(slot as u32);
        state.live -= 1;
        let completion = match inflight {
            Inflight::Write { _buf: _, expected }
            | Inflight::WriteBorrowed { expected } => DevCompletion::Write {
                token,
                result: write_result(result, expected),
            },
            Inflight::Read { buf, expected } => DevCompletion::Read {
                token,
                result: if result < 0 {
                    Err(io::Error::from_raw_os_error(
                        result.checked_neg().unwrap_or(libc::EIO),
                    ))
                } else if result != expected {
                    Err(io::Error::new(io::ErrorKind::UnexpectedEof, "short direct read"))
                } else {
                    Ok(buf)
                },
            },
            Inflight::ReadFixed { lease, expected } => DevCompletion::ReadFixed {
                token,
                result: if result < 0 {
                    Err(io::Error::from_raw_os_error(
                        result.checked_neg().unwrap_or(libc::EIO),
                    ))
                } else if result != expected {
                    Err(io::Error::new(io::ErrorKind::UnexpectedEof, "short direct read"))
                } else {
                    Ok(lease)
                },
            },
            Inflight::Sync => DevCompletion::Sync {
                token,
                result: if result < 0 {
                    Err(io::Error::from_raw_os_error(
                        result.checked_neg().unwrap_or(libc::EIO),
                    ))
                } else {
                    Ok(())
                },
            },
        };
        state.done.push_back(completion);
    }

    /// Allocate a slab slot and pack a fresh non-zero 24-bit generation
    /// counter into bits 24..48 of the 48-bit device token.
    fn alloc_token(state: &mut DevState) -> u64 {
        let slot = match state.free_tokens.pop() {
            Some(idx) => idx as usize,
            None => {
                let idx = state.inflight.len();
                assert!(
                    (idx as u64) < Self::TOKEN_SLOT_MASK,
                    "DirectDev inflight slab exceeded 24-bit slot space"
                );
                state.inflight.push(None);
                idx
            }
        };
        let gen = state.next_gen;
        let mut next = (gen + 1) & Self::TOKEN_GEN_MASK;
        if next == 0 {
            next = 1;
        }
        state.next_gen = next;
        let token = (gen << Self::TOKEN_SLOT_BITS) | ((slot as u64) + 1);
        debug_assert_ne!(token, 0);
        debug_assert_eq!(token >> 48, 0, "device token must fit in low 48 bits");
        token
    }

    /// Mutable device state (lane-thread only; see the `state`
    /// field's discipline).
    #[allow(clippy::mut_from_ref)] // interior mutability by design (see Sync impl)
    fn state_mut(&self) -> &mut DevState {
        // SAFETY: the owning lane thread is the only caller of
        // the submit/poll/wait entry points (the device is
        // `!Sync` by construction); no references into the state
        // survive across calls except the inflight records
        // themselves, which are never borrowed out.
        unsafe { &mut *self.state.get() }
    }

    /// The blocking wrappers' gate in attached mode (the central
    /// safety property of the module doc): they would wait on or
    /// drain a ring the device does not own, consuming or dropping
    /// completions that belong to other domains. They refuse
    /// instead; callers drive the device from the lane loop.
    ///
    /// Verified safety properties of attached mode (every
    /// `state.ring` touch site sits either inside a `source: None`
    /// branch or behind this gate):
    ///
    /// - (a) in attached mode no code path calls `completion()`,
    ///   `submit_and_wait`, or any blocking wait on a ring:
    ///   submissions leave via `Source::push_sqe`/`Source::submit`,
    ///   completions arrive only via `Source::take_completions`
    ///   (see `submit_entry`, `submit_pending`, `harvest_locked`,
    ///   `poll_completions_into`);
    /// - (b) every blocking wrapper (`wait_for`, `harvest_more`,
    ///   blocking `poll_completions_into`, and the
    ///   `read_exact_at`/`write_all_sync`/`write_batch`/`sync`
    ///   family) calls this gate FIRST, before submitting anything
    ///   -- a refused call leaves no op in flight, no counter
    ///   bump, and no borrowed buffer past its flight;
    /// - (c) the standalone (owned-ring) behaviour is unchanged:
    ///   with `source: None` every path keeps its pre-attach shape
    ///   (plain tokens, own-ring harvest-and-retry, working
    ///   blocking waits) byte-identical.
    fn refuse_if_attached(&self) -> io::Result<()> {
        if self.state_mut().source.is_some() {
            Err(attached_error())
        } else {
            Ok(())
        }
    }

    /// The one submission core: tag `entry` with a fresh token,
    /// queue it (submit-and-retry once on a full SQ), register
    /// `inflight`, defer the flush. On `WouldBlock` the inflight
    /// record comes back to the caller (nothing was queued); on
    /// a submit() failure after queueing, ownership has passed
    /// to the device (`None`) -- the entry may still complete
    /// into the done queue, where its token routes it home.
    ///
    /// Attached mode stamps the device's domain tag into
    /// `user_data` (`laneio::domains`, token in the low 48 bits):
    /// the lane ring routes the completion back by domain. The
    /// push leaves through the source; the full-SQ retry submits
    /// via the source and CANNOT harvest (the ring is not ours to
    /// read). Standalone keeps the plain token and the
    /// harvest-and-retry, byte-identical to before.
    ///
    /// SAFETY (buffer lifetimes, per `Inflight` variant): owned
    /// writes/reads keep their buffer in the inflight map until
    /// harvest; borrowed writes are only submitted through sync
    /// wrappers whose caller blocks in `wait_for` before the
    /// buffer's scope ends.
    fn submit_entry(
        &self,
        entry: io_uring::squeue::Entry,
        inflight: Inflight,
    ) -> Result<u64, (io::Error, Option<Inflight>)> {
        let state = self.state_mut();
        let token = Self::alloc_token(state);
        let entry = match &state.source {
            Some(_) => entry.user_data(tag(DOMAIN_DEVICE) | token),
            None => entry.user_data(token),
        };
        let pushed = match &state.source {
            Some(source) => source.push_sqe(entry.clone()),
            None => unsafe {
                state
                    .ring
                    .as_mut()
                    .expect("owned ring present when not attached")
                    .submission()
                    .push(&entry)
            }
            .is_ok(),
        };
        if !pushed {
            match &state.source {
                Some(source) => {
                    let _ = source.submit();
                }
                None => {
                    let _ = state
                        .ring
                        .as_mut()
                        .expect("owned ring present when not attached")
                        .submit();
                    Self::harvest_locked(state);
                }
            }
            let pushed = match &state.source {
                Some(source) => source.push_sqe(entry.clone()),
                None => unsafe {
                    state
                        .ring
                        .as_mut()
                        .expect("owned ring present when not attached")
                        .submission()
                        .push(&entry)
                }
                .is_ok(),
            };
            if !pushed {
                // Never submitted: recycle the slab slot.
                let slot = Self::token_slot(token).unwrap();
                state.free_tokens.push(slot as u32);
                return Err((io::Error::from(io::ErrorKind::WouldBlock), Some(inflight)));
            }
        }
        // Counted exactly once per operation, here on the
        // successful-push path: the harvest-and-retry above cannot
        // double count (a refused push returns WouldBlock without
        // reaching this line), and the byte counts are the lengths
        // actually submitted (padded/aligned; see `IoCounters`).
        match &inflight {
            Inflight::Write { expected, .. } | Inflight::WriteBorrowed { expected } => {
                state.dev_writes += 1;
                state.dev_write_bytes += *expected as u64;
            }
            Inflight::Read { expected, .. } => {
                state.dev_reads += 1;
                state.dev_read_bytes += *expected as u64;
            }
            Inflight::ReadFixed { expected, .. } => {
                state.dev_reads += 1;
                state.dev_read_bytes += *expected as u64;
                state.read_fixed_ops += 1;
            }
            Inflight::Sync => state.dev_syncs += 1,
        }
        let slot = Self::token_slot(token).unwrap();
        state.inflight[slot] = Some((token, inflight));
        state.live += 1;
        // Deferred submit: the SQE waits in the ring until the
        // next poll boundary (`poll_completions` / `wait_for` /
        // `harvest_more`), where one submit covers the whole
        // round's entries instead of one syscall per entry. The
        // latency cost is bounded by the caller's round cadence
        // (lane rounds are microseconds); a full SQ still submits
        // immediately on the retry path above.
        state.pending_submit = true;
        Ok(token)
    }

    /// Submit any deferred SQEs (see `submit_entry`). A failed
    /// submit leaves the entries queued for the next boundary
    /// (logged once per failure, never lost silently). Attached
    /// mode submits through the source.
    fn submit_pending(state: &mut DevState) {
        if state.pending_submit {
            let result = match &state.source {
                Some(source) => source.submit(),
                None => {
                    // Owned ring: a plain-ring site, counted in the
                    // global table (see `laneio::enters`).
                    laneio::enters::global_count(laneio::enters::G_OWNED_SUBMIT, false);
                    state
                        .ring
                        .as_mut()
                        .expect("owned ring present when not attached")
                        .submit()
                }
            };
            match result {
                Ok(_) => state.pending_submit = false,
                Err(_) => {
                    // Entries remain queued in the ring and `pending_submit` stays
                    // true so the next poll boundary retries without logging on the
                    // lane thread.
                }
            }
        }
    }

    /// Instance form of `submit_pending` for the store's
    /// harvest-tail boundary.
    pub fn submit_pending_now(&self) {
        let state = self.state_mut();
        Self::submit_pending(state);
    }

    /// The lane source's ring's enter-counter JSON (attached mode
    /// only; empty standalone). Shutdown-path read for the stats
    /// line -- never on the per-operation path.
    fn io_enters_json(&self) -> String {
        let state = self.state_mut();
        match &state.source {
            Some(source) => source.enters_json().unwrap_or_default(),
            None => String::new(),
        }
    }

    /// Block until `token`'s completion lands; other completions
    /// stay queued for their owners. The synchronous wrappers'
    /// wait -- the only blocking point left in the device. Refuses
    /// in attached mode (see `refuse_if_attached`): it would wait
    /// on (and harvest) a ring the device does not own.
    fn wait_for(&self, token: u64) -> io::Result<DevCompletion> {
        self.refuse_if_attached()?;
        let state = self.state_mut();
        loop {
            if let Some(pos) = state.done.iter().position(|c| c.token() == token) {
                return Ok(state.done.remove(pos).unwrap());
            }
            if state.live == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "completion token never submitted",
                ));
            }
            let waited = {
                // Standalone synchronous wait: submit-and-wait-one
                // on the owned ring (refused in attached mode) --
                // counted in the global table.
                laneio::enters::global_count(laneio::enters::G_OWNED_SYNC, true);
                state
                    .ring
                    .as_mut()
                    .expect("owned ring present when not attached")
                    .submit_and_wait(1)
            };
            match waited {
                Ok(_) => state.pending_submit = false,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
            Self::harvest_locked(state);
        }
    }

    /// Harvest one blocking step WITHOUT draining the done queue
    /// (sync submitters retrying a full SQ keep others'
    /// completions queued for their owners). Refuses in attached
    /// mode (see `refuse_if_attached`).
    fn harvest_more(&self) -> io::Result<()> {
        self.refuse_if_attached()?;
        let state = self.state_mut();
        if state.live != 0 {
            loop {
                let waited = {
                    // Standalone synchronous wait: counted in the
                    // global table (see `wait_for`).
                    laneio::enters::global_count(laneio::enters::G_OWNED_SYNC, true);
                    state
                        .ring
                        .as_mut()
                        .expect("owned ring present when not attached")
                        .submit_and_wait(1)
                };
                match waited {
                    Ok(_) => {
                        state.pending_submit = false;
                        break;
                    }
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e) => return Err(e),
                }
            }
        }
        Self::harvest_locked(state);
        Ok(())
    }

    fn submit_write(&self, offset: u64, data: Arc<AlignedBuf>, len: usize) -> io::Result<u64> {
        self.submit_write_with_flags(offset, data, len, 0)
    }

    fn submit_write_with_flags(
        &self,
        offset: u64,
        data: Arc<AlignedBuf>,
        len: usize,
        rw_flags: i32,
    ) -> io::Result<u64> {
        debug_assert_eq!(offset % ALIGN, 0, "submit_write offset must be aligned");
        debug_assert_eq!(len as u64 % ALIGN, 0, "submit_write length must be aligned");
        assert!(len <= data.len(), "submit_write len exceeds buffer");
        let len_i32 = i32::try_from(len).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "submit_write len exceeds i32::MAX",
            )
        })?;
        let entry = opcode::Write::new(
            types::Fd(self.file.as_raw_fd()),
            data.as_ptr(),
            len_i32 as u32,
        )
        .offset(offset)
        .rw_flags(rw_flags)
        .build();
        // SAFETY: `data` moves into the inflight record inside
        // submit_entry before the entry can reach the kernel; the
        // map holds it until the CQE is harvested.
        match self.submit_entry(
            entry,
            Inflight::Write {
                expected: len_i32,
                _buf: data,
            },
        ) {
            Ok(token) => Ok(token),
            Err((e, _)) => Err(e),
        }
    }

    fn submit_read(
        &self,
        offset: u64,
        mut buf: AlignedBuf,
    ) -> Result<u64, (io::Error, Option<AlignedBuf>)> {
        debug_assert_eq!(offset % ALIGN, 0, "submit_read offset must be aligned");
        debug_assert_eq!(
            buf.len() as u64 % ALIGN,
            0,
            "submit_read buffer length must be aligned"
        );
        let expected = match i32::try_from(buf.len()) {
            Ok(v) => v,
            Err(_) => {
                return Err((
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "submit_read buffer length exceeds i32::MAX",
                    ),
                    Some(buf),
                ));
            }
        };
        let entry = opcode::Read::new(
            types::Fd(self.file.as_raw_fd()),
            buf.as_mut_ptr(),
            expected as u32,
        )
        .offset(offset)
        .build();
        // SAFETY: `buf` moves into the inflight record inside
        // submit_entry before the entry can reach the kernel; the
        // map holds it until the CQE is harvested (or the push
        // fails and it comes back).
        match self.submit_entry(entry, Inflight::Read { expected, buf }) {
            Ok(token) => Ok(token),
            Err((e, Some(Inflight::Read { buf, .. }))) => Err((e, Some(buf))),
            Err((e, _)) => Err((e, None)),
        }
    }

    fn submit_read_auto(
        &self,
        offset: u64,
        want: usize,
        fallback_buf: Option<AlignedBuf>,
    ) -> Result<u64, (io::Error, Option<AlignedBuf>)> {
        debug_assert_eq!(offset % ALIGN, 0, "submit_read_auto offset must be aligned");
        debug_assert_eq!(
            want as u64 % ALIGN,
            0,
            "submit_read_auto length must be aligned"
        );
        let maybe_lease = self
            .state_mut()
            .read_pool
            .as_ref()
            .and_then(|pool| pool.try_acquire(want));
        if let Some(mut lease) = maybe_lease {
            let expected = match i32::try_from(want) {
                Ok(v) => v,
                Err(_) => {
                    return Err((
                        io::Error::new(
                            io::ErrorKind::InvalidInput,
                            "submit_read_auto length exceeds i32::MAX",
                        ),
                        fallback_buf,
                    ));
                }
            };
            let entry = opcode::ReadFixed::new(
                types::Fd(self.file.as_raw_fd()),
                lease.as_mut_ptr(),
                expected as u32,
                lease.slot(),
            )
            .offset(offset)
            .build();
            return match self.submit_entry(entry, Inflight::ReadFixed { lease, expected }) {
                Ok(token) => Ok(token),
                // On WouldBlock or error, the lease drops here and
                // returns its slot to the pool immediately.
                Err((e, _)) => Err((e, fallback_buf)),
            };
        }
        let buf = fallback_buf.unwrap_or_else(|| self.state_mut().fallback_pool.acquire(want));
        let token = self.submit_read(offset, buf)?;
        self.state_mut().read_fixed_fallback_ops += 1;
        Ok(token)
    }

    fn submit_sync(&self) -> io::Result<u64> {
        let entry = opcode::Fsync::new(types::Fd(self.file.as_raw_fd()))
            .flags(types::FsyncFlags::DATASYNC)
            .build();
        match self.submit_entry(entry, Inflight::Sync) {
            Ok(token) => Ok(token),
            Err((e, _)) => Err(e),
        }
    }

    fn poll_completions(&self, blocking: bool) -> io::Result<Vec<DevCompletion>> {
        let mut out = Vec::new();
        self.poll_completions_into(blocking, &mut out)?;
        Ok(out)
    }

    fn poll_completions_into(
        &self,
        blocking: bool,
        out: &mut Vec<DevCompletion>,
    ) -> io::Result<()> {
        if blocking {
            // The blocking harvest waits on (and drains) the ring:
            // refused in attached mode, before anything is touched.
            self.refuse_if_attached()?;
        }
        let state = self.state_mut();
        if !blocking {
            // Round boundary: one submit covers every SQE queued
            // since the last boundary (see `submit_entry`).
            Self::submit_pending(state);
            // Coop-taskrun: with nothing new to submit, completions
            // of earlier entries still only post on an enter --
            // enter once when the CQ looks empty and work is in
            // flight, or pure-read rounds would stall. Only in
            // standalone mode: in attached mode the lane loop's
            // bearer already enters the shared ring (reap_flush /
            // wait_for_completion) and parks device CQEs into the
            // source's inbox; calling source.submit() here cannot
            // drain the CQ into that inbox and only adds redundant
            // empty io_uring_enter syscalls.
            if state.done.is_empty()
                && state.live != 0
                && state.source.is_none()
                && state
                    .ring
                    .as_mut()
                    .expect("owned ring present when not attached")
                    .completion()
                    .is_empty()
            {
                let _ = state
                    .ring
                    .as_mut()
                    .expect("owned ring present when not attached")
                    .submit();
            }
        }
        if blocking && state.done.is_empty() && state.live != 0 {
            loop {
                match state
                    .ring
                    .as_mut()
                    .expect("owned ring present when not attached")
                    .submit_and_wait(1)
                {
                    Ok(_) => {
                        state.pending_submit = false;
                        break;
                    }
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e) => return Err(e),
                }
            }
        }
        Self::harvest_locked(state);
        out.extend(state.done.drain(..));
        Ok(())
    }

    fn read_exact_at(&self, out: &mut [u8], offset: u64) -> io::Result<()> {
        // Attached mode: this is a blocking wrapper (submit + wait
        // over a ring the device does not own) -- refuse BEFORE any
        // submission, so no op is left in flight on the lane source
        // (and no borrowed buffer can outlive its flight).
        self.refuse_if_attached()?;
        if out.is_empty() {
            return Ok(());
        }
        let base = offset & !(ALIGN - 1);
        let skip = (offset - base) as usize;
        let want = align_up(skip as u64 + out.len() as u64, ALIGN) as usize;
        let mut retry_buf: Option<AlignedBuf> = None;
        let token = loop {
            match self.submit_read_auto(base, want, retry_buf.take()) {
                Ok(t) => break t,
                Err((e, b)) if e.kind() == io::ErrorKind::WouldBlock => {
                    retry_buf = b;
                    self.harvest_more()?;
                }
                Err((e, _)) => return Err(e),
            }
        };
        match self.wait_for(token)? {
            DevCompletion::Read { result: Ok(buf), .. } => {
                out.copy_from_slice(&buf.as_slice()[skip..skip + out.len()]);
                Ok(())
            }
            DevCompletion::ReadFixed {
                result: Ok(lease), ..
            } => {
                out.copy_from_slice(&lease.as_slice()[skip..skip + out.len()]);
                Ok(())
            }
            DevCompletion::Read { result: Err(e), .. }
            | DevCompletion::ReadFixed { result: Err(e), .. } => Err(e),
            _ => unreachable!("wait_for returns the token's own completion"),
        }
    }

    /// Best-effort `AsyncCancel` + drain for standalone `WriteBorrowed` tokens
    /// so we never return (and drop the caller's buffer) while kernel DMA is active.
    fn cancel_and_drain_tokens(&self, tokens: &[u64]) {
        let state = self.state_mut();
        if state.source.is_some() || state.live == 0 {
            return;
        }
        {
            let ring = state
                .ring
                .as_mut()
                .expect("owned ring present when not attached");
            for &tok in tokens {
                let still_done = state.done.iter().any(|c| c.token() == tok);
                if still_done {
                    continue;
                }
                let cancel = opcode::AsyncCancel::new(tok).build().user_data(0);
                unsafe {
                    let _ = ring.submission().push(&cancel);
                }
            }
            let _ = ring.submit();
        }
        Self::harvest_locked(state);
        for &tok in tokens {
            let mut retries = 0u32;
            while !state.done.iter().any(|c| c.token() == tok) && state.live > 0 {
                let waited = state
                    .ring
                    .as_mut()
                    .expect("owned ring present when not attached")
                    .submit_and_wait(1);
                match waited {
                    Ok(_) => {
                        state.pending_submit = false;
                        Self::harvest_locked(state);
                    }
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e) => {
                        retries += 1;
                        Self::harvest_locked(state);
                        if retries >= 64 {
                            panic!(
                                "failed to cancel/drain in-flight WriteBorrowed DMA token {tok}: {e}; refusing to return with live caller buffer"
                            );
                        }
                        std::thread::yield_now();
                    }
                }
            }
        }
        state.done.retain(|c| !tokens.contains(&c.token()));
    }

    fn write_all_sync(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        // Attached mode refusal first (see `read_exact_at`).
        self.refuse_if_attached()?;
        debug_assert_eq!(offset % ALIGN, 0, "write_all_sync offset must be aligned");
        if data.is_empty() {
            return self.sync();
        }
        let padded = align_up(data.len() as u64, ALIGN) as usize;
        let padded_i32 = i32::try_from(padded).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "write_all_sync len exceeds i32::MAX",
            )
        })?;
        let mut buf = AlignedBuf::zeroed(padded);
        buf.as_mut_slice()[..data.len()].copy_from_slice(data);
        // Borrowed write: `buf` outlives the flight by construction
        // (wait_for returns before this scope ends). Two phases:
        // the write completes first, then the fsync (an fsync SQE
        // submitted alongside would not order after the write).
        let token = loop {
            let entry = opcode::Write::new(
                types::Fd(self.file.as_raw_fd()),
                buf.as_slice().as_ptr(),
                padded_i32 as u32,
            )
            .offset(offset)
            .build();
            match self.submit_entry(
                entry,
                Inflight::WriteBorrowed {
                    expected: padded_i32,
                },
            ) {
                Ok(t) => break t,
                Err((e, _)) if e.kind() == io::ErrorKind::WouldBlock => {
                    self.harvest_more()?;
                }
                Err((e, _)) => return Err(e),
            }
        };
        let comp = match self.wait_for(token) {
            Ok(c) => c,
            Err(e) => {
                self.cancel_and_drain_tokens(&[token]);
                return Err(e);
            }
        };
        match comp {
            DevCompletion::Write { result, .. } => result?,
            _ => unreachable!("wait_for returns the token's own completion"),
        }
        // PLP: completion already durable (Media mode). All other
        // policies pay one explicit flush for this synchronous write;
        // delayed flushing applies to write_batch, not this API.
        if self.flush_policy != FlushPolicy::None {
            self.sync()?;
        }
        Ok(())
    }

    fn write_batch(&self, writes: &[BatchWrite<'_>]) -> io::Result<()> {
        // Attached mode refusal first (see `read_exact_at`).
        self.refuse_if_attached()?;
        if writes.is_empty() {
            return Ok(());
        }
        let mut tokens = Vec::with_capacity(writes.len());
        let mut idx = 0;
        let mut first_err: Option<io::Error> = None;
        while idx < writes.len() {
            let w = &writes[idx];
            debug_assert_eq!(w.offset % ALIGN, 0, "batch offset must be aligned");
            debug_assert_eq!(
                w.data.len() as u64 % ALIGN,
                0,
                "batch data length must be aligned"
            );
            let len_i32 = match i32::try_from(w.data.len()) {
                Ok(v) => v,
                Err(_) => {
                    first_err = Some(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "write_batch entry len exceeds i32::MAX",
                    ));
                    break;
                }
            };
            let entry = opcode::Write::new(
                types::Fd(self.file.as_raw_fd()),
                w.data.as_ptr(),
                len_i32 as u32,
            )
            .offset(w.offset)
            .build();
            // SAFETY: `w.data` is borrowed from the caller, which
            // blocks in wait_for below before this call returns.
            match self.submit_entry(
                entry,
                Inflight::WriteBorrowed { expected: len_i32 },
            ) {
                Ok(t) => {
                    tokens.push(t);
                    idx += 1;
                }
                Err((e, _)) if e.kind() == io::ErrorKind::WouldBlock => {
                    if let Err(he) = self.harvest_more() {
                        first_err = Some(he);
                        break;
                    }
                }
                Err((e, _)) => {
                    first_err = Some(e);
                    break;
                }
            }
        }
        let mut pending_cancel: Vec<u64> = Vec::new();
        for t in tokens {
            match self.wait_for(t) {
                Ok(DevCompletion::Write { result, .. }) => {
                    if let Err(e) = result {
                        if first_err.is_none() {
                            first_err = Some(e);
                        }
                    }
                }
                Ok(_) => unreachable!("wait_for returns the token's own completion"),
                Err(e) => {
                    pending_cancel.push(t);
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                }
            }
        }
        if !pending_cancel.is_empty() {
            self.cancel_and_drain_tokens(&pending_cancel);
        }
        if let Some(e) = first_err {
            return Err(e);
        }
        if matches!(
            self.flush_policy,
            FlushPolicy::Fsync | FlushPolicy::Durable { .. }
        ) {
            self.sync()?;
        }
        Ok(())
    }

    fn sync(&self) -> io::Result<()> {
        // Attached mode refusal first (see `read_exact_at`).
        self.refuse_if_attached()?;
        let token = loop {
            match self.submit_sync() {
                Ok(t) => break t,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    self.harvest_more()?;
                }
                Err(e) => return Err(e),
            }
        };
        match self.wait_for(token)? {
            DevCompletion::Sync { result, .. } => result,
            _ => unreachable!("wait_for returns the token's own completion"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::{Path, PathBuf};

    fn tmp(name: &str) -> PathBuf {
        let p = std::env::temp_dir().join(format!("mz-diskio-{}-{}.img", std::process::id(), name));
        let _ = std::fs::remove_file(&p);
        p
    }

    #[test]
    fn direct_write_read_roundtrip() {
        let p = tmp("roundtrip");
        let cfg = DeviceConfig {
            path: p.clone(),
            mode: IoMode::Direct,
            read_only: false,
            create_bytes: Some(4 * 1024 * 1024),
            nsid: 1,
            flush_policy: FlushPolicy::Fsync,
        };
        let dev = BlockDevice::open(&cfg).unwrap();
        assert_eq!(dev.size(), 4 * 1024 * 1024);
        // Unaligned small write (metadata-shaped), then a batch.
        dev.write_all_sync(0, b"hello meta").unwrap();
        let mut a = AlignedBuf::zeroed(4096);
        a[..5].copy_from_slice(b"AAAAA");
        let mut b = AlignedBuf::zeroed(8192);
        b[..4].copy_from_slice(b"BBBB");
        dev.write_batch(&[
            BatchWrite {
                offset: 4096,
                data: &a[..],
            },
            BatchWrite {
                offset: 8192,
                data: &b[..],
            },
        ])
        .unwrap();
        let mut out = [0u8; 10];
        dev.read_exact_at(&mut out, 0).unwrap();
        assert_eq!(&out, b"hello meta");
        let mut out2 = vec![0u8; 8192];
        dev.read_exact_at(&mut out2[4096..], 4096).unwrap();
        assert_eq!(&out2[4096..4101], b"AAAAA");
        dev.read_exact_at(&mut out2, 8192).unwrap();
        assert_eq!(&out2[..4], b"BBBB");
        // Unaligned read offset handled inside.
        let mut mid = [0u8; 4];
        dev.read_exact_at(&mut mid, 8194).unwrap();
        assert_eq!(&mid, b"BB\0\0");
        let _ = std::fs::remove_file(&p);
    }

    #[test]
    fn passthrough_rejects_regular_file() {
        let p = tmp("passfile");
        std::fs::write(&p, b"x").unwrap();
        let cfg = DeviceConfig {
            path: p.clone(),
            mode: IoMode::Passthrough,
            read_only: false,
            create_bytes: None,
            nsid: 1,
            flush_policy: FlushPolicy::Fsync,
        };
        assert!(BlockDevice::open(&cfg).is_err());
        let _ = std::fs::remove_file(&p);
    }

    /// The counters must reflect ops SUBMITTED, not payload: the
    /// aligned/padded lengths go in, refused ops stay out.
    #[test]
    fn io_counters_count_submitted_device_ops() {
        let p = tmp("counters");
        let cfg = DeviceConfig {
            path: p.clone(),
            mode: IoMode::Direct,
            read_only: false,
            create_bytes: Some(4 * 1024 * 1024),
            nsid: 1,
            flush_policy: FlushPolicy::Fsync,
        };
        let dev = BlockDevice::open(&cfg).unwrap();
        assert_eq!(dev.io_counters(), IoCounters::default());

        // write_all_sync(b"hello meta"): 10 payload bytes padded to
        // one 4096 block -> ONE write op of 4096 bytes; the Fsync
        // policy adds one explicit sync (submit_sync inside sync()).
        dev.write_all_sync(0, b"hello meta").unwrap();
        let c = dev.io_counters();
        assert_eq!(c.dev_writes, 1, "{c:?}");
        assert_eq!(c.dev_write_bytes, 4096, "{c:?}");
        assert_eq!(c.dev_syncs, 1, "{c:?}");
        assert_eq!(c.dev_reads, 0, "{c:?}");
        assert_eq!(c.dev_read_bytes, 0, "{c:?}");

        // write_batch of one 4096 B and one 8192 B entry: TWO write
        // ops of exactly the aligned entry lengths, plus the batch's
        // one trailing policy sync.
        let mut a = AlignedBuf::zeroed(4096);
        a[..5].copy_from_slice(b"AAAAA");
        let mut b = AlignedBuf::zeroed(8192);
        b[..4].copy_from_slice(b"BBBB");
        dev.write_batch(&[
            BatchWrite {
                offset: 4096,
                data: &a[..],
            },
            BatchWrite {
                offset: 8192,
                data: &b[..],
            },
        ])
        .unwrap();
        let c = dev.io_counters();
        assert_eq!(c.dev_writes, 3, "{c:?}");
        assert_eq!(c.dev_write_bytes, 4096 + 4096 + 8192, "{c:?}");
        assert_eq!(c.dev_syncs, 2, "{c:?}");

        // read_exact_at of 10 bytes at offset 0: the aligned window
        // is one full 4096-byte read (rounding included by design).
        let mut out = [0u8; 10];
        dev.read_exact_at(&mut out, 0).unwrap();
        let c = dev.io_counters();
        assert_eq!(c.dev_reads, 1, "{c:?}");
        assert_eq!(c.dev_read_bytes, 4096, "{c:?}");

        // Unaligned-offset read (4 bytes at 8194): base 8192, the
        // window [8192, 12288) is ONE more 4096-byte read. Counted
        // once in submit_read (read_exact_at adds nothing itself).
        let mut mid = [0u8; 4];
        dev.read_exact_at(&mut mid, 8194).unwrap();
        let c = dev.io_counters();
        assert_eq!(c.dev_reads, 2, "{c:?}");
        assert_eq!(c.dev_read_bytes, 8192, "{c:?}");

        // Split-phase submit_write of 4096: counted at the
        // successful push, before any completion is harvested.
        let mut w = AlignedBuf::zeroed(4096);
        w[..3].copy_from_slice(b"XYZ");
        let wtoken = dev.submit_write(4096, Arc::new(w), 4096).unwrap();
        let c = dev.io_counters();
        assert_eq!(c.dev_writes, 4, "{c:?}");
        assert_eq!(c.dev_write_bytes, 4096 + 4096 + 8192 + 4096, "{c:?}");

        // submit_read of a 4096 buffer: one more 4096-byte read.
        let rtoken = match dev.submit_read(0, AlignedBuf::zeroed(4096)) {
            Ok(t) => t,
            Err((e, _)) => panic!("submit_read failed: {e}"),
        };
        let c = dev.io_counters();
        assert_eq!(c.dev_reads, 3, "{c:?}");
        assert_eq!(c.dev_read_bytes, 8192 + 4096, "{c:?}");

        // sync(): one fsync op. submit_sync(): one more.
        dev.sync().unwrap();
        assert_eq!(dev.io_counters().dev_syncs, 3, "{c:?}");
        let stoken = dev.submit_sync().unwrap();
        assert_eq!(dev.io_counters().dev_syncs, 4, "{c:?}");

        // Harvest the three async completions (bounded spins; see
        // async_submit_poll_roundtrip): counters are submit-time,
        // so completion changes nothing.
        let mut seen_w = false;
        let mut seen_r = false;
        let mut seen_s = false;
        for _ in 0..10_000 {
            for c in dev.poll_completions() {
                match c {
                    DevCompletion::Write { token, result } => {
                        assert_eq!(token, wtoken);
                        result.unwrap();
                        seen_w = true;
                    }
                    DevCompletion::Read { token, result } => {
                        assert_eq!(token, rtoken);
                        result.unwrap();
                        seen_r = true;
                    }
                    DevCompletion::Sync { token, result } => {
                        assert_eq!(token, stoken);
                        result.unwrap();
                        seen_s = true;
                    }
                    DevCompletion::ReadFixed { .. } => panic!("unexpected read_fixed completion"),
                }
            }
            if seen_w && seen_r && seen_s {
                break;
            }
            std::thread::yield_now();
        }
        assert!(seen_w && seen_r && seen_s, "all async ops completed");
        let c = dev.io_counters();
        assert_eq!(c.dev_writes, 4, "{c:?}");
        assert_eq!(c.dev_reads, 3, "{c:?}");
        assert_eq!(c.dev_syncs, 4, "{c:?}");
        let _ = std::fs::remove_file(&p);
    }

    #[test]
    fn plp_write_read_roundtrip() {
        let p = tmp("none");
        let cfg = DeviceConfig {
            path: p.clone(),
            mode: IoMode::Direct,
            read_only: false,
            create_bytes: Some(4 * 1024 * 1024),
            nsid: 1,
            flush_policy: FlushPolicy::None,
        };
        let dev = BlockDevice::open(&cfg).unwrap();
        dev.write_all_sync(0, b"plp-meta").unwrap();
        let mut buf = AlignedBuf::zeroed(4096);
        buf[..3].copy_from_slice(b"XYZ");
        dev.write_batch(&[BatchWrite {
            offset: 4096,
            data: &buf[..],
        }])
        .unwrap();
        let mut out = [0u8; 8];
        dev.read_exact_at(&mut out, 0).unwrap();
        assert_eq!(&out, b"plp-meta");
        let mut out2 = [0u8; 3];
        dev.read_exact_at(&mut out2, 4096).unwrap();
        assert_eq!(&out2, b"XYZ");
        let _ = std::fs::remove_file(&p);
    }

    #[test]
    fn passthrough_open_returns_unsupported() {
        let cfg = DeviceConfig {
            path: PathBuf::from("/dev/null"),
            mode: IoMode::Passthrough,
            read_only: false,
            create_bytes: None,
            nsid: 1,
            flush_policy: FlushPolicy::Fsync,
        };
        let err = BlockDevice::open(&cfg).err().expect("passthrough unsupported");
        assert_eq!(err.kind(), io::ErrorKind::Unsupported);
    }

    #[test]
    fn async_submit_poll_roundtrip() {
        let p = tmp("async");
        let cfg = DeviceConfig {
            path: p.clone(),
            mode: IoMode::Direct,
            read_only: false,
            create_bytes: Some(4 * 1024 * 1024),
            nsid: 1,
            flush_policy: FlushPolicy::Delayed { max_ms: 50 },
        };
        let dev = BlockDevice::open(&cfg).unwrap();

        // Queue a write + a sync without waiting; harvest until
        // both land (bounded spins: completions are immediate on
        // a tmpfs-backed image, but never assume).
        let mut wbuf = AlignedBuf::zeroed(4096);
        wbuf[..5].copy_from_slice(b"ASYNC");
        let wtoken = dev.submit_write(0, Arc::new(wbuf), 4096).unwrap();
        let stoken = dev.submit_sync().unwrap();
        assert_ne!(wtoken, 0);
        assert_ne!(stoken, 0);
        assert_ne!(wtoken, stoken);

        let mut seen_write = false;
        let mut seen_sync = false;
        for _ in 0..10_000 {
            for c in dev.poll_completions() {
                match c {
                    DevCompletion::Write { token, result } => {
                        assert_eq!(token, wtoken);
                        result.unwrap();
                        seen_write = true;
                    }
                    DevCompletion::Sync { token, result } => {
                        assert_eq!(token, stoken);
                        result.unwrap();
                        seen_sync = true;
                    }
                    DevCompletion::Read { .. } | DevCompletion::ReadFixed { .. } => {
                        panic!("unexpected read completion")
                    }
                }
            }
            if seen_write && seen_sync {
                break;
            }
            std::thread::yield_now();
        }
        assert!(seen_write && seen_sync, "both async ops completed");

        // Async read back, then verify via the sync path too.
        let rtoken = match dev.submit_read(0, AlignedBuf::zeroed(4096)) {
            Ok(t) => t,
            Err((e, _)) => panic!("submit_read failed: {e}"),
        };
        let mut seen_read = false;
        for _ in 0..10_000 {
            for c in dev.poll_completions() {
                if let DevCompletion::Read { token, result } = c {
                    assert_eq!(token, rtoken);
                    let buf = result.unwrap();
                    assert_eq!(&buf[..5], b"ASYNC");
                    seen_read = true;
                }
            }
            if seen_read {
                break;
            }
            std::thread::yield_now();
        }
        assert!(seen_read, "async read completed");
        let mut out = [0u8; 5];
        dev.read_exact_at(&mut out, 0).unwrap();
        assert_eq!(&out, b"ASYNC");
        let _ = std::fs::remove_file(&p);
    }

    // -- Attached mode (the device borrows a laneio ring) ---------------

    use laneio::{Ring, RingSource, DOMAIN_NETWORK};

    /// Removes its image on every path (panic included).
    struct Cleanup(PathBuf);

    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    /// The lane-loop test double: a real ring sized for a device
    /// (`RING_DEPTH` reserve) + the device-domain source.
    fn lane_ring() -> (Arc<Ring>, Arc<RingSource>) {
        let ring = Arc::new(Ring::new(RING_DEPTH, 2 * RING_DEPTH).unwrap());
        let source = Arc::new(RingSource::new(Arc::clone(&ring), DOMAIN_DEVICE));
        (ring, source)
    }

    /// One round of the lane loop that also reports the CQEs it
    /// reaped (they are parked either way): submit the ring, then
    /// move every CQE into its domain inbox (see the laneio
    /// crate's loop contract). Coop-taskrun posts a submitter's
    /// completions on a LATER enter, so one pass may not reap
    /// everything; callers drive again (or use `drive_quiet`).
    fn drive_record(ring: &Ring) -> Vec<(u64, i32)> {
        let _ = ring.with(|io| io.submit());
        let mut got: Vec<(u64, i32)> = Vec::new();
        ring.with(|io| {
            for cqe in io.completion() {
                got.push((cqe.user_data(), cqe.result()));
            }
        });
        for (ud, res) in &got {
            ring.park(*ud, *res);
        }
        got
    }

    /// Drive until at least one device-domain CQE is parked in
    /// the device's inbox (bounded): the ring can look quiet while
    /// kernel-side ops are still running, so the parked completion
    /// itself is the stop signal.
    fn drive_until_device_cqe(ring: &Ring) {
        drive_until_device_cqes(ring, 1);
    }

    /// Drive until at least `n` device-domain CQEs have been parked
    /// (bounded); see `drive_quiet` for why a quiet ring is not enough.
    fn drive_until_device_cqes(ring: &Ring, n: usize) {
        let mut seen = 0;
        for _ in 0..100_000 {
            let got = drive_record(ring);
            seen += got
                .iter()
                .filter(|(ud, _)| domain_of(*ud) == DOMAIN_DEVICE)
                .count();
            if seen >= n {
                return;
            }
            std::thread::yield_now();
        }
        panic!("only {seen} of {n} device completions ever arrived");
    }

    fn attached_dev_cfg(p: &Path) -> DeviceConfig {
        DeviceConfig {
            path: p.to_path_buf(),
            mode: IoMode::Direct,
            read_only: false,
            create_bytes: Some(4 * 1024 * 1024),
            nsid: 1,
            flush_policy: FlushPolicy::Fsync,
        }
    }

    /// The central attached-mode safety test: every blocking
    /// wrapper refuses with the attached-mode error, and a refused
    /// call swallows NOTHING -- a foreign-domain completion and a
    /// device completion parked ahead of the refusals are both
    /// still there afterwards, and no op was submitted (counters
    /// unchanged). Property (b) of `refuse_if_attached`.
    #[test]
    fn attached_blocking_wrappers_refuse_and_swallow_nothing() {
        let p = tmp("attached-refuse");
        let _clean = Cleanup(p.clone());
        let dev = BlockDevice::open(&attached_dev_cfg(&p)).unwrap();
        // Standalone: blocking wrappers work; leave a durable seed.
        dev.write_all_sync(0, b"persist").unwrap();

        let (ring, source) = lane_ring();
        dev.attach_lane(Arc::clone(&source) as Arc<dyn Source>).unwrap();

        // One attached write, driven to completion: its CQE sits
        // parked in the device inbox.
        let mut w = AlignedBuf::zeroed(4096);
        w[..4].copy_from_slice(b"WKID");
        let token = dev.submit_write(4096, Arc::new(w), 4096).unwrap();
        drive_until_device_cqe(&ring);
        assert!(ring.pending(DOMAIN_DEVICE), "write CQE parked in the inbox");
        let before = dev.io_counters();

        // A foreign completion parked ahead of the refused calls.
        ring.park(tag(DOMAIN_NETWORK) | 0xE1, 42);
        assert!(ring.pending(DOMAIN_NETWORK));

        // Every blocking wrapper refuses with the attached-mode error.
        let mut out = [0u8; 7];
        let e = dev.read_exact_at(&mut out, 0).unwrap_err();
        assert!(e.to_string().contains("attached"), "{e}");
        let e = dev.write_all_sync(8192, b"late").unwrap_err();
        assert!(e.to_string().contains("attached"), "{e}");
        let batch_buf = AlignedBuf::zeroed(4096);
        let e = dev
            .write_batch(&[BatchWrite {
                offset: 12288,
                data: batch_buf.as_slice(),
            }])
            .unwrap_err();
        assert!(e.to_string().contains("attached"), "{e}");
        let e = dev.sync().unwrap_err();
        assert!(e.to_string().contains("attached"), "{e}");
        let e = dev.wait_completions().unwrap_err();
        assert!(e.to_string().contains("attached"), "{e}");

        // Refusal happened BEFORE any submission: counters identical.
        assert_eq!(dev.io_counters(), before, "refused calls submitted nothing");

        // Nothing was swallowed: both parked completions survive.
        assert!(ring.pending(DOMAIN_DEVICE), "device completion untouched");
        assert!(ring.pending(DOMAIN_NETWORK), "foreign completion untouched");

        // The parked device completion still routes home by token.
        let mut got = dev.poll_completions();
        assert_eq!(got.len(), 1);
        match got.pop().unwrap() {
            DevCompletion::Write { token: t, result } => {
                assert_eq!(t, token);
                result.unwrap();
            }
            other => panic!("expected the write completion, got {other:?}"),
        }
        let mut foreign = Vec::new();
        ring.take(DOMAIN_NETWORK, &mut foreign);
        assert_eq!(foreign, vec![(tag(DOMAIN_NETWORK) | 0xE1, 42)]);

        // Quiesced: detach, blocking wrappers work again, and BOTH
        // the attached write and the seed are on the image.
        assert!(!dev.has_inflight());
        dev.detach_lane().unwrap();
        dev.write_all_sync(16384, b"standalone").unwrap();
        let mut out = [0u8; 10];
        dev.read_exact_at(&mut out, 0).unwrap();
        assert_eq!(&out[..7], b"persist");
        dev.read_exact_at(&mut out, 4096).unwrap();
        assert_eq!(&out[..4], b"WKID");
        dev.read_exact_at(&mut out, 16384).unwrap();
        assert_eq!(&out, b"standalone");
    }

    /// In attached mode the device stamps its domain tag into
    /// `user_data`: everything arriving in the shared ring (the
    /// kernel echoes the SQE's user_data into the CQE) carries
    /// DOMAIN_DEVICE and routes home by its low-bit token. In
    /// standalone mode no tag is stamped: completions route home
    /// by the plain token (a tagged user_data would miss the slab
    /// slot and the completion would be dropped -- the roundtrip
    /// below proves the plain shape).
    #[test]
    fn attached_user_data_carries_device_domain_standalone_does_not() {
        let p = tmp("attached-userdata");
        let _clean = Cleanup(p.clone());
        let dev = BlockDevice::open(&attached_dev_cfg(&p)).unwrap();

        // Standalone: write/read/sync all complete through the
        // owned ring keyed by the plain token, so their
        // user_data carried no domain tag (else the routing above
        // would have dropped them), and the token itself is
        // untagged by construction.
        let mut w = AlignedBuf::zeroed(4096);
        w[..2].copy_from_slice(b"S1");
        let wtoken = dev.submit_write(0, Arc::new(w), 4096).unwrap();
        let stoken = dev.submit_sync().unwrap();
        let mut seen_w = false;
        let mut seen_s = false;
        for _ in 0..10_000 {
            for c in dev.poll_completions() {
                match c {
                    DevCompletion::Write { token, result } => {
                        assert_eq!(token, wtoken);
                        result.unwrap();
                        seen_w = true;
                    }
                    DevCompletion::Sync { token, result } => {
                        assert_eq!(token, stoken);
                        result.unwrap();
                        seen_s = true;
                    }
                    DevCompletion::Read { .. } | DevCompletion::ReadFixed { .. } => {
                        panic!("unexpected read")
                    }
                }
            }
            if seen_w && seen_s {
                break;
            }
            std::thread::yield_now();
        }
        assert!(seen_w && seen_s, "standalone ops routed home by plain token");
        assert_eq!(domain_of(wtoken), 0, "standalone token untagged");

        // Attach: submit write + read + sync without driving, then
        // drive ONE round of the lane loop and inspect what the
        // ring handed back.
        let (ring, source) = lane_ring();
        dev.attach_lane(Arc::clone(&source) as Arc<dyn Source>).unwrap();
        let mut w2 = AlignedBuf::zeroed(4096);
        w2[..2].copy_from_slice(b"S2");
        let w2token = dev.submit_write(4096, Arc::new(w2), 4096).unwrap();
        let rtoken = match dev.submit_read(0, AlignedBuf::zeroed(4096)) {
            Ok(t) => t,
            Err((e, _)) => panic!("submit_read failed: {e}"),
        };
        let stoken2 = dev.submit_sync().unwrap();

        drive_until_device_cqes(&ring, 3);
        let mut inbox = Vec::new();
        source.take_completions(&mut inbox);
        assert_eq!(inbox.len(), 3, "write + read + sync all arrived");
        for (ud, _res) in &inbox {
            assert_eq!(
                domain_of(*ud),
                DOMAIN_DEVICE,
                "attached user_data carries the device domain: {ud:#x}"
            );
        }
        let mut tokens: Vec<u64> = inbox.iter().map(|(ud, _)| ud & !tag(DOMAIN_DEVICE)).collect();
        tokens.sort();
        let mut want = vec![w2token, rtoken, stoken2];
        want.sort();
        assert_eq!(tokens, want, "token rides the low bits of user_data");

        // And the store-facing harvest routes them home. Inspecting
        // the inbox drained it, so put the completions back first
        // (what the lane loop's reap would have left there).
        for (ud, res) in inbox {
            ring.park(ud, res);
        }
        let mut got = dev.poll_completions();
        assert_eq!(got.len(), 3);
        for c in got.drain(..) {
            match c {
                DevCompletion::Write { token, result } => {
                    assert_eq!(token, w2token);
                    result.unwrap();
                }
                DevCompletion::Read { token, result } => {
                    assert_eq!(token, rtoken);
                    assert_eq!(&result.unwrap()[..2], b"S1");
                }
                DevCompletion::Sync { token, result } => {
                    assert_eq!(token, stoken2);
                    result.unwrap();
                }
                DevCompletion::ReadFixed { .. } => panic!("unexpected read_fixed"),
            }
        }
    }

    /// Attach/detach refuse while an operation is in flight
    /// (naming the pending work) and succeed once quiesced;
    /// double attach and stray detach are refused too.
    #[test]
    fn device_attach_detach_refuse_ops_in_flight() {
        let p = tmp("attach-inflight");
        let _clean = Cleanup(p.clone());
        let dev = BlockDevice::open(&attached_dev_cfg(&p)).unwrap();
        let (ring, source) = lane_ring();

        // Standalone write in flight: attach refused, naming it.
        let mut w = AlignedBuf::zeroed(4096);
        w[..3].copy_from_slice(b"RUN");
        let wtoken = dev.submit_write(0, Arc::new(w), 4096).unwrap();
        let e = dev.attach_lane(Arc::clone(&source) as Arc<dyn Source>).unwrap_err();
        assert!(e.to_string().contains("in flight"), "{e}");
        // Complete it (standalone poll loop) and attach for real.
        let mut landed = false;
        for _ in 0..10_000 {
            for c in dev.poll_completions() {
                match c {
                    DevCompletion::Write { token, result } => {
                        assert_eq!(token, wtoken);
                        result.unwrap();
                        landed = true;
                    }
                    _ => panic!("unexpected completion"),
                }
            }
            if landed {
                break;
            }
            std::thread::yield_now();
        }
        assert!(landed && !dev.has_inflight());
        dev.attach_lane(Arc::clone(&source) as Arc<dyn Source>).unwrap();
        // Already attached: refused.
        let e = dev.attach_lane(Arc::clone(&source) as Arc<dyn Source>).unwrap_err();
        assert!(e.to_string().contains("already attached"), "{e}");

        // Attached read in flight, NOT driven: detach refused.
        let rtoken = match dev.submit_read(0, AlignedBuf::zeroed(4096)) {
            Ok(t) => t,
            Err((e, _)) => panic!("submit_read failed: {e}"),
        };
        let e = dev.detach_lane().unwrap_err();
        assert!(e.to_string().contains("in flight"), "{e}");
        // Drive until the read's completion has actually arrived (a
        // quiet ring alone would not mean the device is done).
        drive_until_device_cqe(&ring);
        let mut got = dev.poll_completions();
        assert_eq!(got.len(), 1);
        match got.pop().unwrap() {
            DevCompletion::Read { token, result } => {
                assert_eq!(token, rtoken);
                result.unwrap();
            }
            other => panic!("unexpected completion: {other:?}"),
        }
        assert!(!dev.has_inflight());
        dev.detach_lane().unwrap();
        // Not attached anymore: refused, and standalone still works.
        let e = dev.detach_lane().unwrap_err();
        assert!(e.to_string().contains("not attached"), "{e}");
        dev.write_all_sync(8192, b"after detach").unwrap();
    }

    /// `lane_demand()` names the ring-depth demand exactly, in the
    /// `laneio::Demand` shape the lane budget consumes.
    #[test]
    fn lane_demand_mirrors_the_ring_depth() {
        assert_eq!(
            lane_demand(),
            laneio::Demand {
                sq: RING_DEPTH,
                cq: RING_DEPTH,
            }
        );
        assert_eq!(lane_demand().sq, RING_DEPTH);
    }

    /// A device attached under a fair-share cap smaller than its
    /// queue depth: `push_sqes` backpressures at the cap (accepted
    /// < requested, the remainder kept with the caller, oldest
    /// first), and a write burst past the cap still goes out and
    /// completes everything once the ring is driven -- the cap
    /// costs a retry-and-submit, never a loss or a block.
    #[test]
    fn attached_under_a_small_cap_backpressures_and_still_completes() {
        let p = tmp("cap-backpressure");
        let _clean = Cleanup(p.clone());
        let dev = BlockDevice::open(&attached_dev_cfg(&p)).unwrap();

        // A small ring (SQ 8) with the device source capped at 6:
        // two SQ slots stay reserved for the network.
        let ring = Arc::new(Ring::new(8, 32).unwrap());
        let source = Arc::new(RingSource::with_cap(Arc::clone(&ring), DOMAIN_DEVICE, 6));
        assert_eq!(source.max_queued(), Some(6));
        dev.attach_lane(Arc::clone(&source) as Arc<dyn Source>).unwrap();

        // Source-level push_sqes backpressure BEFORE any real op is
        // in flight (probe completions carry nonzero tokens, but
        // nothing is in flight, so the device's routing drops them
        // as stale): 8 entries, cap 6 -- accepted < requested, and
        // the remainder keeps the tail, oldest first.
        let mut entries: Vec<io_uring::squeue::Entry> = (1u64..=8)
            .map(|i| opcode::Nop::new().build().user_data(tag(DOMAIN_DEVICE) | i))
            .collect();
        assert_eq!(Source::push_sqes(&*source, &mut entries), 6);
        assert_eq!(entries.len(), 2, "the backlog stays with the caller");
        assert_eq!(entries[0].get_user_data(), tag(DOMAIN_DEVICE) | 7);
        assert_eq!(entries[1].get_user_data(), tag(DOMAIN_DEVICE) | 8);
        assert_eq!(ring.queued_of(DOMAIN_DEVICE), 6, "the cap is exact");
        // The network's reserve is intact: two plain pushes fit.
        assert!(ring.push(opcode::Nop::new().build().user_data(tag(DOMAIN_NETWORK) | 0xE1)));
        assert!(ring.push(opcode::Nop::new().build().user_data(tag(DOMAIN_NETWORK) | 0xE2)));

        // Submit + drive: the probes drain (their CQEs are dropped
        // as unknown tokens -- inflight is empty; the two network-
        // tagged probes park in the network's inbox, untouched);
        // the device ends this phase with nothing of its own in
        // flight.
        assert_eq!(source.submit().unwrap(), 8);
        drive_until_device_cqes(&ring, 6);
        assert!(dev.poll_completions().is_empty());
        assert_eq!(ring.queued_of(DOMAIN_DEVICE), 0);

        // A write burst twice the cap: every submit accepted (the
        // cap's retry submits the queued wave and re-pushes), the
        // unsent count never leaves the cap, nothing refused.
        const WRITES: usize = 12;
        let mut tokens = Vec::new();
        for i in 0..WRITES {
            let mut w = AlignedBuf::zeroed(4096);
            w[0] = b'C';
            w[1] = (i as u8) + 1;
            let token = dev
                .submit_write((i as u64) * 4096, Arc::new(w), 4096)
                .unwrap_or_else(|e| panic!("write {i} refused: {e}"));
            tokens.push(token);
            assert!(
                ring.queued_of(DOMAIN_DEVICE) <= 6,
                "the cap holds through the burst"
            );
        }
        assert_eq!(tokens.len(), WRITES);

        // Driven to completion: every write lands.
        drive_until_device_cqes(&ring, WRITES);
        let mut done = 0;
        for _ in 0..10_000 {
            let got = dev.poll_completions();
            done += got.len();
            for c in got {
                match c {
                    DevCompletion::Write { token, result } => {
                        assert!(tokens.contains(&token), "token {token}");
                        result.unwrap();
                    }
                    other => panic!("unexpected completion: {other:?}"),
                }
            }
            if done == WRITES {
                break;
            }
            std::thread::yield_now();
        }
        assert_eq!(done, WRITES, "every write completed once driven");
        assert!(!dev.has_inflight());
        assert_eq!(dev.io_counters().dev_writes, WRITES as u64);

        // Detach, then verify the data the blocking way.
        dev.detach_lane().unwrap();
        for i in 0..WRITES {
            let mut out = [0u8; 2];
            dev.read_exact_at(&mut out, (i as u64) * 4096).unwrap();
            assert_eq!(out, [b'C', (i as u8) + 1], "block {i} durable");
        }
    }

    #[test]
    fn attached_poll_does_not_submit_when_nothing_queued() {
        let p = tmp("attached_no_empty_submit");
        let dev = BlockDevice::open(&attached_dev_cfg(&p)).unwrap();
        let ring = Arc::new(Ring::new(32, 64).unwrap());
        let source = Arc::new(RingSource::new(Arc::clone(&ring), DOMAIN_DEVICE));
        dev.attach_lane(source).unwrap();

        // Queue one read and submit it once via the first poll boundary.
        let _tok = dev
            .submit_read(0, unsafe { AlignedBuf::uninit(4096) })
            .map_err(|(e, _)| e)
            .unwrap();
        assert!(dev.poll_completions().is_empty());
        let after_first = ring.enters_snapshot().sites[laneio::enters::DEVICE_SUBMIT].total();
        assert_eq!(after_first, 1, "initial queued read submits once");

        // Repeated non-blocking polls with the read still in flight and no
        // new SQEs must NOT issue empty DEVICE_SUBMIT enters in attached mode.
        for _ in 0..5 {
            assert!(dev.poll_completions().is_empty());
        }
        let after_polls = ring.enters_snapshot().sites[laneio::enters::DEVICE_SUBMIT].total();
        assert_eq!(
            after_polls, after_first,
            "attached poll must not call source.submit() when nothing is queued"
        );

        // Drive the ring to complete the read cleanly, then detach.
        drive_until_device_cqes(&ring, 1);
        assert_eq!(dev.poll_completions().len(), 1);
        dev.detach_lane().unwrap();
        let _ = std::fs::remove_file(&p);
    }

    #[test]
    fn token_generation_prevents_aba_when_done_unconsumed() {
        let p = tmp("token-aba");
        let dev = BlockDevice::open(&attached_dev_cfg(&p)).unwrap();

        // Populate two distinct 4K blocks with recognizable patterns.
        let blk_a = vec![0xA5u8; 4096];
        let blk_b = vec![0x5Au8; 4096];
        dev.write_all_sync(0, &blk_a).unwrap();
        dev.write_all_sync(4096, &blk_b).unwrap();

        let direct = &dev.inner;

        // Op A: submit a 4K read at offset 0 and harvest it into `state.done`
        // WITHOUT consuming it (simulating SegReader having a completed read
        // sitting in `state.done` while `read_exact_at` runs).
        let token_a = direct
            .submit_read(0, unsafe { AlignedBuf::uninit(4096) })
            .map_err(|(e, _)| e)
            .unwrap();
        direct.harvest_more().unwrap();
        assert_eq!(direct.state_mut().done.len(), 1);

        // Op B: submit an 8K read at offset 4096. The slab slot from op A is
        // reused, so without a generation counter token_b would equal token_a
        // and `wait_for(token_b)` would return op A's 4K buffer instead of
        // op B's 8K buffer.
        let token_b = direct
            .submit_read(4096, unsafe { AlignedBuf::uninit(8192) })
            .map_err(|(e, _)| e)
            .unwrap();
        assert_ne!(token_a, token_b, "reused slab slot must carry a new generation");
        assert_eq!(
            token_a & DirectDev::TOKEN_SLOT_MASK,
            token_b & DirectDev::TOKEN_SLOT_MASK,
            "test must exercise slot reuse"
        );
        assert_eq!(token_b >> 48, 0, "token must stay within 48 bits");

        // Stale completion for token_a must NOT disturb op B in flight.
        DirectDev::route_completion(direct.state_mut(), token_a, 4096);
        assert_eq!(direct.state_mut().live, 1);

        // `wait_for(token_b)` must return op B's exact 8K buffer, leaving op A
        // intact in `state.done`.
        match direct.wait_for(token_b).unwrap() {
            DevCompletion::Read { result: Ok(buf), token } => {
                assert_eq!(token, token_b);
                assert_eq!(buf.len(), 8192);
                assert!(buf.as_slice()[..4096].iter().all(|&b| b == 0x5A));
            }
            _ => panic!("expected Ok Read completion for op B"),
        }

        // Op A's completion must still be waiting uncorrupted in `state.done`.
        let done = dev.poll_completions();
        assert_eq!(done.len(), 1);
        match &done[0] {
            DevCompletion::Read { result: Ok(buf), token } => {
                assert_eq!(*token, token_a);
                assert_eq!(buf.len(), 4096);
                assert!(buf.as_slice().iter().all(|&b| b == 0xA5));
            }
            _ => panic!("expected Ok Read completion for op A"),
        }
        let _ = std::fs::remove_file(&p);
    }

    #[test]
    fn read_fixed_hit_path_and_bytes_match() {
        let required_bytes = (DEFAULT_FIXED_READ_SLOTS * DEFAULT_FIXED_READ_SLOT_SIZE) as u64;
        unsafe {
            let mut rl = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
            if libc::getrlimit(libc::RLIMIT_MEMLOCK, &mut rl) == 0 && rl.rlim_cur < required_bytes {
                let target = rl.rlim_max.min(64 * 1024 * 1024).max(rl.rlim_cur);
                if target > rl.rlim_cur {
                    rl.rlim_cur = target;
                    let _ = libc::setrlimit(libc::RLIMIT_MEMLOCK, &rl);
                }
                if rl.rlim_cur < required_bytes {
                    eprintln!(
                        "warning: RLIMIT_MEMLOCK={} bytes < {} bytes required for full {}-slot ReadFixed pool (max={})",
                        rl.rlim_cur, required_bytes, DEFAULT_FIXED_READ_SLOTS, rl.rlim_max
                    );
                }
            }
        }
        let p = tmp("read-fixed-hit");
        let _clean = Cleanup(p.clone());
        let dev = BlockDevice::open(&attached_dev_cfg(&p)).unwrap();
        let Some(pool) = dev.read_fixed_pool() else {
            eprintln!("skipping read_fixed_hit_path_and_bytes_match: register_buffers unavailable");
            return;
        };
        assert!(pool.slots() >= 16 && pool.slots() <= DEFAULT_FIXED_READ_SLOTS);
        assert_eq!(pool.slot_size(), DEFAULT_FIXED_READ_SLOT_SIZE);
        assert_eq!(pool.free_slots(), pool.slots());

        // Seed 4 KiB and 64 KiB blocks.
        let mut blk4 = vec![0x3Cu8; 4096];
        blk4[0..4].copy_from_slice(b"RF4K");
        dev.write_all_sync(0, &blk4).unwrap();

        let mut blk64 = vec![0x7Eu8; 64 * 1024];
        blk64[0..5].copy_from_slice(b"RF64K");
        dev.write_all_sync(4096, &blk64).unwrap();

        // Sync read_exact_at hits ReadFixed.
        let mut out4 = vec![0u8; 4096];
        dev.read_exact_at(&mut out4, 0).unwrap();
        assert_eq!(out4, blk4);
        assert_eq!(dev.read_fixed_ops(), 1);
        assert_eq!(dev.read_fixed_fallback_ops(), 0);
        assert_eq!(pool.free_slots(), pool.slots());

        // Async submit_read_auto at 64 KiB (exact slot_size) also hits ReadFixed.
        let tok = dev.submit_read_auto(4096, 64 * 1024, None).map_err(|(e, _)| e).unwrap();
        assert_eq!(dev.read_fixed_ops(), 2);
        assert_eq!(pool.free_slots(), pool.slots() - 1);

        let mut got = None;
        for _ in 0..10_000 {
            for c in dev.poll_completions() {
                if let DevCompletion::ReadFixed { token, result } = c {
                    assert_eq!(token, tok);
                    got = Some(result.unwrap());
                }
            }
            if got.is_some() {
                break;
            }
            std::thread::yield_now();
        }
        let lease = got.expect("ReadFixed completion arrived");
        assert_eq!(lease.as_slice(), &blk64[..]);
        // Slot stays leased while wrapped in Bytes::from_owner.
        let b = bytes::Bytes::from_owner(FixedBufOwner::new(lease, 0..blk64.len()));
        assert_eq!(pool.free_slots(), pool.slots() - 1);
        assert_eq!(&b[..], &blk64[..]);
        drop(b);
        assert_eq!(pool.free_slots(), pool.slots());
    }

    #[test]
    fn read_fixed_fallback_oversized_and_pool_exhaustion_cross_thread_drop() {
        let p = tmp("read-fixed-fallback");
        let _clean = Cleanup(p.clone());
        let dev = BlockDevice::open(&attached_dev_cfg(&p)).unwrap();
        let Some(pool) = dev.read_fixed_pool() else {
            eprintln!("skipping read_fixed_fallback test: register_buffers unavailable");
            return;
        };

        // Write 128 KiB (larger than 64 KiB slot_size).
        let big = vec![0xA1u8; 128 * 1024];
        dev.write_all_sync(0, &big).unwrap();

        // Oversized read falls back to opcode::Read.
        let mut out_big = vec![0u8; 128 * 1024];
        dev.read_exact_at(&mut out_big, 0).unwrap();
        assert_eq!(out_big, big);
        assert_eq!(dev.read_fixed_ops(), 0);
        assert_eq!(dev.read_fixed_fallback_ops(), 1);

        // Exhaust all pool slots and wrap them in Bytes::from_owner.
        let mut held = Vec::with_capacity(pool.slots());
        for _ in 0..pool.slots() {
            let lease = pool.try_acquire(4096).expect("slot available");
            held.push(bytes::Bytes::from_owner(FixedBufOwner::new(lease, 0..4096)));
        }
        assert_eq!(pool.free_slots(), 0);

        // With pool exhausted, a 4 KiB read falls back to opcode::Read.
        let mut out_4k = vec![0u8; 4096];
        dev.read_exact_at(&mut out_4k, 0).unwrap();
        assert_eq!(&out_4k[..], &big[..4096]);
        assert_eq!(dev.read_fixed_ops(), 0);
        assert_eq!(dev.read_fixed_fallback_ops(), 2);

        // Drop all Bytes leases on a DIFFERENT thread to verify cross-thread recycling.
        let handle = std::thread::spawn(move || {
            drop(held);
        });
        handle.join().unwrap();
        assert_eq!(pool.free_slots(), pool.slots());

        // Next 4 KiB read hits ReadFixed again!
        let mut out_4k_2 = vec![0u8; 4096];
        dev.read_exact_at(&mut out_4k_2, 0).unwrap();
        assert_eq!(&out_4k_2[..], &big[..4096]);
        assert_eq!(dev.read_fixed_ops(), 1);
        assert_eq!(dev.read_fixed_fallback_ops(), 2);
        assert_eq!(pool.free_slots(), pool.slots());
    }

    #[test]
    fn read_fixed_attached_lane_ring_and_drop_after_ring() {
        let p = tmp("read-fixed-attached");
        let _clean = Cleanup(p.clone());
        let dev = BlockDevice::open(&attached_dev_cfg(&p)).unwrap();
        let mut seed = vec![0x5Du8; 4096];
        seed[0..4].copy_from_slice(b"LANE");
        dev.write_all_sync(0, &seed).unwrap();

        let (ring, source) = lane_ring();
        dev.attach_lane(Arc::clone(&source) as Arc<dyn Source>).unwrap();
        let Some(pool) = ring.read_buf_pool() else {
            eprintln!("skipping read_fixed_attached test: register_buffers unavailable");
            return;
        };
        if pool.small_slots() > 0 {
            assert!(
                pool.small_slots() >= 64 && pool.large_slots() >= 12 && pool.slots() <= 4864,
                "unexpected tiered pool geometry: small={}, large={}",
                pool.small_slots(),
                pool.large_slots()
            );
        } else {
            assert!(pool.slots() >= 16 && pool.slots() <= ATTACHED_FIXED_READ_SLOTS);
        }
        assert_eq!(pool.free_slots(), pool.slots());

        let tok = dev.submit_read_auto(0, 4096, None).map_err(|(e, _)| e).unwrap();
        assert_eq!(dev.read_fixed_ops(), 1);
        drive_until_device_cqe(&ring);

        let mut got = dev.poll_completions();
        assert_eq!(got.len(), 1);
        let bytes = match got.pop().unwrap() {
            DevCompletion::ReadFixed { token, result } => {
                assert_eq!(token, tok);
                let lease = result.unwrap();
                assert_eq!(&lease[..], &seed[..]);
                bytes::Bytes::from_owner(FixedBufOwner::new(lease, 0..4096))
            }
            other => panic!("expected ReadFixed completion, got {other:?}"),
        };

        // Detach and drop both device and lane ring while `bytes` is STILL alive.
        dev.detach_lane().unwrap();
        drop(dev);
        drop(source);
        drop(ring);

        // Backing memory must remain valid until `bytes` drops.
        assert_eq!(&bytes[..], &seed[..]);
        assert_eq!(pool.free_slots(), pool.slots() - 1);
        drop(bytes);
        assert_eq!(pool.free_slots(), pool.slots());
    }

    #[test]
    fn read_fixed_tiered_attached_subslice_offsets_match() {
        let p = tmp("read-fixed-tiered");
        let _clean = Cleanup(p.clone());
        let dev = BlockDevice::open(&attached_dev_cfg(&p)).unwrap();

        // Write 20 distinct 4 KiB blocks (fills all 16 sub-slots of iovec 0 plus
        // 4 sub-slots of iovec 1) followed by a distinct 64 KiB block.
        const SMALL_READS: usize = 20;
        let mut expected_small = Vec::with_capacity(SMALL_READS);
        for i in 0..SMALL_READS {
            let mut blk = vec![(0x20 + i) as u8; 4096];
            blk[0..4].copy_from_slice(&(i as u32).to_le_bytes());
            dev.write_all_sync((i as u64) * 4096, &blk).unwrap();
            expected_small.push(blk);
        }
        let large_off = (SMALL_READS as u64) * 4096;
        let mut expected_large = vec![0x9Du8; 64 * 1024];
        expected_large[0..5].copy_from_slice(b"TIERL");
        expected_large[64 * 1024 - 4..].copy_from_slice(b"END!");
        dev.write_all_sync(large_off, &expected_large).unwrap();

        let (ring, source) = lane_ring();
        let Some(pool) = ring.ensure_tiered_read_buf_pool(1) else {
            eprintln!("skipping read_fixed_tiered test: register_buffers unavailable");
            return;
        };
        assert_eq!(pool.small_slots(), 64);
        assert_eq!(pool.large_slots(), 12);
        dev.attach_lane(Arc::clone(&source) as Arc<dyn Source>).unwrap();

        let mut small_tokens = Vec::with_capacity(SMALL_READS);
        for i in 0..SMALL_READS {
            let tok = dev
                .submit_read_auto((i as u64) * 4096, 4096, None)
                .map_err(|(e, _)| e)
                .unwrap();
            small_tokens.push((tok, i));
        }
        let large_tok = dev
            .submit_read_auto(large_off, 64 * 1024, None)
            .map_err(|(e, _)| e)
            .unwrap();
        assert_eq!(dev.read_fixed_ops(), (SMALL_READS + 1) as u64);
        assert_eq!(pool.small_free_slots(), 64 - SMALL_READS);
        assert_eq!(pool.large_free_slots(), 11);

        dev.submit_pending_now();
        drive_until_device_cqes(&ring, SMALL_READS + 1);
        let completions = dev.poll_completions();
        assert_eq!(completions.len(), SMALL_READS + 1);

        let mut seen_small = vec![false; SMALL_READS];
        let mut seen_large = false;
        let mut seen_nonzero_offset = false;
        for c in completions {
            match c {
                DevCompletion::ReadFixed { token, result } => {
                    let lease = result.unwrap();
                    if token == large_tok {
                        assert!(!lease.is_small());
                        assert_eq!(lease.iov_offset(), 0);
                        assert_eq!(lease.slot(), 4);
                        assert_eq!(lease.as_slice(), &expected_large[..]);
                        seen_large = true;
                    } else {
                        let &(_, idx) = small_tokens.iter().find(|(t, _)| *t == token).unwrap();
                        assert!(lease.is_small());
                        assert_eq!(lease.slot(), (idx / 16) as u16);
                        assert_eq!(lease.iov_offset(), (idx % 16) * 4096);
                        if lease.iov_offset() > 0 {
                            seen_nonzero_offset = true;
                        }
                        assert_eq!(lease.as_slice(), &expected_small[idx][..]);
                        seen_small[idx] = true;
                    }
                }
                other => panic!("expected ReadFixed completion, got {other:?}"),
            }
        }
        assert!(seen_nonzero_offset);
        assert!(seen_large);
        assert!(seen_small.into_iter().all(|v| v));
        assert_eq!(pool.small_free_slots(), 64);
        assert_eq!(pool.large_free_slots(), 12);
        dev.detach_lane().unwrap();
    }

    #[test]
    fn nvme_uring_cmd_layout_and_encoding() {
        assert_eq!(std::mem::size_of::<NvmeUringCmd>(), 80);
        assert_eq!(NVME_URING_CMD_IO, 0xC050_4E80);

        let bounds = PartitionBounds::new(100, 1024, 12).unwrap(); // 4 KiB blocks
        let rcmd = bounds.build_read_cmd(1, 8192, 0x1000_0000, 4096).unwrap();
        assert_eq!(rcmd.opcode, NVME_CMD_READ);
        assert_eq!(rcmd.nsid, 1);
        assert_eq!(rcmd.addr, 0x1000_0000);
        assert_eq!(rcmd.data_len, 4096);
        assert_eq!(rcmd.cdw10, 102); // start_lba (100) + offset/4096 (2)
        assert_eq!(rcmd.cdw11, 0);
        assert_eq!(rcmd.cdw12, 0); // nlb - 1 == 0 (1 block)

        let wcmd = bounds.build_write_cmd(2, 0, 0x2000_0000, 8192).unwrap();
        assert_eq!(wcmd.opcode, NVME_CMD_WRITE);
        assert_eq!(wcmd.nsid, 2);
        assert_eq!(wcmd.cdw10, 100);
        assert_eq!(wcmd.cdw12, 1); // 2 blocks -> nlb - 1 == 1

        let fcmd = bounds.build_flush_cmd(3);
        assert_eq!(fcmd.opcode, NVME_CMD_FLUSH);
        assert_eq!(fcmd.nsid, 3);
        assert_eq!(fcmd.as_bytes().len(), 80);
    }

    #[test]
    fn partition_bounds_rejects_out_of_range_and_unaligned() {
        let bounds = PartitionBounds::new(2048, 16, 12).unwrap(); // 64 KiB partition
        assert_eq!(bounds.byte_len(), 64 * 1024);

        // Unaligned offset / len
        assert!(bounds.check_range(512, 4096).is_err());
        assert!(bounds.check_range(0, 1024).is_err());
        // Zero len
        assert!(bounds.check_range(0, 0).is_err());
        // Out of range
        assert!(bounds.check_range(64 * 1024, 4096).is_err());
        assert!(bounds.check_range(60 * 1024, 8192).is_err());
        // Exact end boundary ok
        assert_eq!(bounds.check_range(60 * 1024, 4096).unwrap(), (2048 + 15, 0));
    }

    #[test]
    fn partition_bounds_parses_sysfs_values() {
        // start=8192 sectors (4 MiB), size=16384 sectors (8 MiB), lbs=4096
        let b = PartitionBounds::parse_sysfs_values("8192\n", "16384\n", "4096\n").unwrap();
        assert_eq!(b.start_lba, 1024);
        assert_eq!(b.lba_count, 2048);
        assert_eq!(b.lba_shift, 12);
        assert_eq!(b.byte_len(), 8 * 1024 * 1024);

        // Misaligned partition relative to 4 KiB LBS is rejected.
        assert!(PartitionBounds::parse_sysfs_values("1\n", "16384\n", "4096\n").is_err());
    }

    #[test]
    fn aligned_owner_off_lane_drop_does_not_touch_pool() {
        let pool = AlignedBufPool::new(4096, 4);
        let mut buf = pool.acquire(4096);
        buf.as_mut_slice().fill(0x5A);
        buf.detach_pool();
        let bytes = bytes::Bytes::from_owner(AlignedOwner::new(Arc::new(buf), 0..16));
        std::thread::spawn(move || {
            assert!(bytes.iter().all(|&b| b == 0x5A));
            drop(bytes);
        })
        .join()
        .unwrap();
        // Because the buffer was detached before wrapping in AlignedOwner,
        // dropping it on another thread freed it directly instead of pushing
        // onto the lane-local freelist.
        assert_eq!(unsafe { (*pool.free.get()).len() }, 0);
    }

    #[test]
    fn aligned_buf_pool_lazily_binds_to_worker_thread_and_recycles() {
        let pool = AlignedBufPool::new(4096, 4);
        let pool_worker = Arc::clone(&pool);
        let recycled = std::thread::spawn(move || {
            let b1 = pool_worker.acquire(4096);
            let p1 = b1.as_slice().as_ptr();
            drop(b1);
            let b2 = pool_worker.acquire(4096);
            let p2 = b2.as_slice().as_ptr();
            drop(b2);
            p1 == p2
        })
        .join()
        .unwrap();
        assert!(recycled, "pool moved to lane thread should recycle buffers");
    }

    #[test]
    #[should_panic(expected = "non-owning thread")]
    fn aligned_buf_pool_rejects_cross_thread_acquire() {
        let pool = AlignedBufPool::new(4096, 4);
        let _b = pool.acquire(4096);
        let pool_other = Arc::clone(&pool);
        let res = std::thread::spawn(move || {
            let _ = pool_other.acquire(4096);
        })
        .join();
        if let Err(payload) = res {
            std::panic::resume_unwind(payload);
        }
    }

    #[test]
    #[should_panic(expected = "AlignedOwner::advance out of bounds")]
    fn aligned_owner_advance_bounds_checked() {
        let buf = Arc::new(AlignedBuf::zeroed(4096));
        let mut owner = AlignedOwner::new(buf, 0..16);
        bytes::Buf::advance(&mut owner, 17);
    }

    #[test]
    fn write_result_handles_i32_min_without_overflow() {
        let err = write_result(i32::MIN, 4096).unwrap_err();
        assert_eq!(err.raw_os_error(), Some(libc::EIO));
    }

    #[test]
    fn aligned_buf_as_mut_ptr_matches_allocation() {
        let mut buf = unsafe { AlignedBuf::uninit(4096) };
        let ptr = buf.as_mut_ptr();
        assert!(!ptr.is_null());
        assert_eq!((ptr as usize) % (ALIGN as usize), 0);
        unsafe { std::ptr::write_bytes(ptr, 0xAB, 4096) };
        assert!(buf.as_slice().iter().all(|&b| b == 0xAB));
    }
}
