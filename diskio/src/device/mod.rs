//! BlockDevice: one file or partition behind aligned, batched,
//! direct IO. No buffered writes anywhere in this layer:
//!
//! - `Direct` mode: `io_uring` submission with `O_DIRECT` on regular
//!   files and block devices alike. Caller buffers and offsets are
//!   aligned inside this layer (unaligned reads/writes go through an
//!   `AlignedBuf` staging copy); the kernel never copies through the
//!   page cache on the store's hot path.
//!
//! Metadata writes (superblocks, log frames) use the same paths
//! as data writes (`write_all_sync` / `write_batch`): there is no
//! second, buffered channel for metadata.
//!
//! ATTACHED MODE (one ring per lane): the device normally owns its
//! `io_uring` ring. A lane loop can instead hand it a completion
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

mod buf;
mod inner;
#[cfg(test)]
mod tests;

pub use buf::{AlignedBuf, AlignedBufPool, AlignedOwner, FixedBufOwner};
use inner::DirectDev;

use std::fs::File;
use std::io;
use std::os::unix::io::AsRawFd;
use std::path::PathBuf;
use std::sync::Arc;

pub use laneio::{DEFAULT_FIXED_READ_SLOTS, DEFAULT_FIXED_READ_SLOT_SIZE};
use laneio::Source;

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
pub(crate) const O_DIRECT: i32 = 0o40000;

/// The device's inflight depth, and the SQ size of its owned
/// (standalone) ring. Also the reserve a shared lane ring must
/// keep for this device's entries: whoever sizes a lane ring for a
/// device-bearing lane holds at least this many SQ/CQ entries for
/// the device.
pub const RING_DEPTH: u32 = 1024;

/// The device's demand on a SHARED lane ring (`laneio::Demand`):
/// the constant declared ONCE, where it is true. `RING_DEPTH` of
/// SQ (its inflight depth) and of CQ (one completion per SQE).
pub fn lane_demand() -> laneio::Demand {
    laneio::Demand {
        sq: RING_DEPTH,
        cq: RING_DEPTH,
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum IoMode {
    /// `io_uring` + `O_DIRECT` on a regular file or block device.
    Direct,
}

/// How durable a completed write is: the device capability that
/// decides whether a batch needs an explicit flush after its writes
/// complete.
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
    /// Group-committed durable tier: put tickets fire `Ok` only after
    /// an `fdatasync` covering their batch (records + commit block)
    /// completes. At most one `fdatasync` is in flight per lane; a
    /// load-active timer closes batches after `commit_ms` milliseconds.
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
    /// Namespace id (reserved for future device backends).
    pub nsid: u32,
    /// Fsync policy for batch writes (see `FlushPolicy`).
    pub flush_policy: FlushPolicy,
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
/// do, as opposed to the store's payload-only metrics. Every
/// operation is counted ONCE, at the moment its SQE is successfully
/// pushed to the submission queue, with bytes as submitted -- so
/// segment padding, commit blocks, metadata-log frames, superblock
/// updates, and the 4 KiB read-alignment rounding are all included.
/// A push that failed and was retried inside `submit_entry` counts
/// once; an op refused back to the caller (`WouldBlock`) never
/// counts. A submission that later completes with an error still
/// counted: it was submitted.
/// Plain `u64` fields under the device's lane-thread discipline;
/// no atomics, no locking, no allocation.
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
    /// A one-shot `POLLIN` readiness poll completed.
    Poll { token: u64, result: io::Result<()> },
}

impl DevCompletion {
    /// The submission token this completion belongs to.
    pub fn token(&self) -> u64 {
        match self {
            DevCompletion::Write { token, .. }
            | DevCompletion::Read { token, .. }
            | DevCompletion::ReadFixed { token, .. }
            | DevCompletion::Sync { token, .. }
            | DevCompletion::Poll { token, .. } => *token,
        }
    }
}

impl std::fmt::Debug for DevCompletion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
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
            DevCompletion::Poll { token, result } => f
                .debug_struct("Poll")
                .field("token", token)
                .field("result", result)
                .finish(),
        }
    }
}

pub(crate) fn invalid(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.to_string())
}

/// The error every blocking wrapper returns in attached mode: they
/// would wait on or drain a ring the device does not own -- a CQE
/// that belongs to another domain must never be consumed or dropped
/// by the device.
pub(crate) fn attached_error() -> io::Error {
    io::Error::other(
        "device attached to a lane source: drive it from the lane loop".to_string(),
    )
}

/// Whether `e` is THE attached-mode refusal (`attached_error`):
/// callers that must never see it while driving the lane loop
/// count it instead of papering over it.
pub fn is_attached_error(e: &io::Error) -> bool {
    e.to_string().contains("attached to a lane source")
}

/// CQE result -> write outcome (negative = errno; short write is
/// WriteZero, mirroring the synchronous paths).
pub(crate) fn write_result(result: i32, expected: i32) -> io::Result<()> {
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

impl BlockDevice {
    /// Open the device per `cfg`. Regular files may be created and
    /// sized (`create_bytes`); block devices are never resized.
    pub fn open(cfg: &DeviceConfig) -> io::Result<Self> {
        reactor::assert_not_in_reactor_lane("BlockDevice::open");
        let (inner, size) = DirectDev::open_direct(cfg, true)?;
        Ok(Self {
            inner: Box::new(inner),
            size,
        })
    }

    /// Open the device for attached lane mode: skips registering a
    /// standalone `FixedReadPool` on the temporary owned ring so
    /// multiple lanes do not compete for `RLIMIT_MEMLOCK` before
    /// `attach_lane` runs.
    pub fn open_for_lane(cfg: &DeviceConfig) -> io::Result<Self> {
        let (inner, size) = DirectDev::open_direct(cfg, false)?;
        Ok(Self {
            inner: Box::new(inner),
            size,
        })
    }

    /// Device size in bytes (file length or block-device sectors).
    pub fn size(&self) -> u64 {
        self.size
    }

    pub fn flush_policy(&self) -> FlushPolicy {
        self.inner.flush_policy()
    }

    /// Whether the underlying file is a block device (vs regular file).
    pub fn is_block_device(&self) -> bool {
        self.inner.is_block_device()
    }

    /// Snapshot of the device-level I/O counters. Plain copy under the
    /// lane-thread discipline: call from the owning thread.
    pub fn io_counters(&self) -> IoCounters {
        self.inner.io_counters()
    }

    /// Number of reads submitted via `opcode::ReadFixed`.
    pub fn read_fixed_ops(&self) -> u64 {
        self.inner.read_fixed_ops()
    }

    /// Number of reads through `submit_read_auto` / `read_exact_at`
    /// that fell back to `opcode::Read`.
    pub fn read_fixed_fallback_ops(&self) -> u64 {
        self.inner.read_fixed_fallback_ops()
    }

    /// Handle to the active registered fixed read-buffer pool, if any.
    pub fn read_fixed_pool(&self) -> Option<Arc<laneio::FixedReadPool>> {
        self.inner.read_fixed_pool()
    }

    /// Aligned read of exactly `out.len()` bytes at `offset`
    /// (any caller alignment accepted; handled inside).
    pub fn read_exact_at(&self, out: &mut [u8], offset: u64) -> io::Result<()> {
        reactor::assert_not_in_reactor_lane("BlockDevice::read_exact_at");
        self.inner.read_exact_at(out, offset)
    }

    /// One aligned write + sync, awaited. `data` may be unaligned:
    /// it is staged through an `AlignedBuf` copy (metadata path).
    /// `offset` must be 4096-aligned.
    pub fn write_all_sync(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        reactor::assert_not_in_reactor_lane("BlockDevice::write_all_sync");
        self.inner.write_all_sync(offset, data)
    }

    /// Submit every write, then one fsync; await all completions.
    /// Each entry must already be 4096-aligned in address, offset,
    /// and length.
    pub fn write_batch(&self, writes: &[BatchWrite<'_>]) -> io::Result<()> {
        reactor::assert_not_in_reactor_lane("BlockDevice::write_batch");
        self.inner.write_batch(writes)
    }

    /// Flush device caches (one fsync round-trip).
    pub fn sync(&self) -> io::Result<()> {
        reactor::assert_not_in_reactor_lane("BlockDevice::sync");
        self.inner.sync()
    }

    // -- Split-phase async submission -----------------------------------

    /// Queue an aligned write of the first `len` bytes of `data`;
    /// `data` must be 4096-aligned in address, `len` and `offset`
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
        self.inner
            .submit_write_with_flags(offset, data, len, libc::RWF_DSYNC)
    }

    /// Queue an aligned read of exactly `buf.len()` bytes at `offset`.
    /// On `WouldBlock` the buffer comes back for a later retry; on any
    /// other error it stays device-owned until its CQE lands (`None`).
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
    /// `opcode::Read` with `fallback_buf` (or a lane-local pooled
    /// `AlignedBuf` for 4 KiB / 64 KiB, or uninit `AlignedBuf` otherwise).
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

    /// Queue a one-shot `POLLIN` readiness poll on `fd`, tagged on
    /// `DOMAIN_DEVICE`, completing as `DevCompletion::Poll` without
    /// incrementing disk read/write/sync `IoCounters`.
    pub fn submit_poll_readable(&self, fd: libc::c_int) -> io::Result<u64> {
        self.inner.submit_poll_readable(fd)
    }

    /// Harvest every completion available right now (non-blocking).
    pub fn poll_completions(&self) -> Vec<DevCompletion> {
        self.inner.poll_completions(false).unwrap_or_default()
    }

    /// Submit any deferred SQEs now.
    pub fn submit_pending_now(&self) {
        self.inner.submit_pending_now();
    }

    /// The lane source's ring's `io_uring_enter` counters as a JSON
    /// object (attached mode only, empty otherwise).
    pub fn io_enters_json(&self) -> String {
        self.inner.io_enters_json()
    }

    /// Non-blocking harvest appending into the caller's buffer
    /// (per-round scratch: no allocation per round).
    pub fn poll_completions_into(&self, out: &mut Vec<DevCompletion>) {
        let _ = self.inner.poll_completions_into(false, out);
    }

    /// Harvest completions, waiting for at least one when none is
    /// ready and operations are in flight (cold paths only).
    pub fn wait_completions(&self) -> io::Result<Vec<DevCompletion>> {
        reactor::assert_not_in_reactor_lane("BlockDevice::wait_completions");
        self.inner.poll_completions(true)
    }

    /// Whether any operation is in flight or an SQE sits queued
    /// but unsubmitted.
    pub fn has_inflight(&self) -> bool {
        self.inner.has_inflight()
    }

    /// Attach the device to a lane completion source (`laneio::Source`).
    pub fn attach_lane(&self, source: Arc<dyn Source>) -> io::Result<()> {
        self.inner.attach_lane(source)
    }

    /// Detach the lane source and restore a fresh owned ring.
    pub fn detach_lane(&self) -> io::Result<()> {
        self.inner.detach_lane()
    }

    /// Whether a lane source is currently attached.
    pub fn attached(&self) -> bool {
        self.inner.attached()
    }

    #[cfg(test)]
    pub(crate) fn push_done_for_test(&self, c: DevCompletion) {
        self.inner.push_done_for_test(c);
    }
}
