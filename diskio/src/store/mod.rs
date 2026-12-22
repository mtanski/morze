//! SegmentStore: the on-disk object store (SB v6), built on
//! `BlockDevice` for pure 4 KiB-aligned payload extents and
//! `RedbMetaStore` (`RegionBackend`) for atomic persistent metadata.
//!
//! Layout (SB v6):
//! - Superblock slots A (offset 0) and B (offset 4096): 96-byte `MZSB` v6.
//! - Metadata region `[meta_offset .. meta_offset + meta_len)`: dedicated
//!   `redb 5` database accessed via a non-`O_DIRECT` `Arc<File>` (zero
//!   `O_DIRECT`/page-cache aliasing with the data region).
//! - Data region `[data_offset .. total)`: fixed-size segments holding
//!   pure 4 KiB-aligned payload extents (small objects < 4 KiB pack into
//!   4 KiB slabs). No inline commit headers or entries exist in segments.
//!
//! Ordering invariant (`data_fsync -> meta_sync`):
//! - `Fsync` / `Durable { commit_ms }`: when the data write batch +
//!   `fdatasync` completes, commit `MetaOp::Put` + segment tail updates
//!   with `CommitDurability::Immediate` **before** releasing parked ACK
//!   tickets. On `fdatasync` or `meta.commit_batch` error, fail all
//!   tickets in that batch cleanly.
//! - `Delayed`: update in-memory `index` immediately and queue ops in
//!   `pending_meta_ops` (zero `redb` writes on the hot path); when the
//!   coalesced `data_dev.fdatasync()` finishes, commit the covered
//!   snapshot of `pending_meta_ops` with `CommitDurability::Immediate`.
//! - `Plp`: commit batch ops with `CommitDurability::Deferred` on write
//!   completion, and call `meta.sync()` in `sync_all()` / `close()`.
//!
//! Assumptions: one writer thread per store (lane contract);
//! storage honors sync semantics; CRC32 detects tears and bit rot.

use std::collections::{HashMap, VecDeque};
use std::fs::OpenOptions;
use std::io;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::device::{
    AlignedBuf, BlockDevice, DevCompletion, DeviceConfig, FlushPolicy,
};
use crate::meta::redb_store::DEFAULT_CACHE_SIZE;
use crate::meta::{
    ChunkMeta, CommitDurability, MetaOp, MetaStore, RedbMetaStore, RegionBackend,
    SEGMENT_STATE_FREE, SEGMENT_STATE_OPEN, SEGMENT_STATE_SEALED,
};
use laneio::Source;

mod format;
mod fsck;
mod gc;
mod scrub;

#[cfg(test)]
mod tests;

pub use fsck::FsckReport;
pub use gc::{GcState, GcStepResult};
pub use scrub::ScrubReport;

use format::{
    compute_meta_len, crc32, encode_superblock, max_chunks_for_meta_len, parse_superblock,
    Layout, ALIGN, ENTRY_FLAG_PUT, ENTRY_FLAG_SMALL_PACKED, SB_BLOCK, SB_FLAG_DIRECT,
};

/// Staging capacity: one batch write carries at most this many
/// packed bytes (records for one segment, one flush).
const STAGING_CAP: usize = 4 * 1024 * 1024;
/// Group-commit thresholds inside `put`/`flush`.
const FLUSH_PUTS: u32 = 512;
const FLUSH_BYTES: u64 = 64 * 1024 * 1024;
/// Closed-but-unfinished write batches tolerated before
/// `submit_put` applies backpressure (harvests until below).
const MAX_WRITE_BATCHES: usize = 16;
/// Maximum retries for a transient (retryable) write error before dropping the batch.
const MAX_WRITE_RETRIES: u32 = 3;
/// Maximum consecutive error rounds in `drive_until` before surfacing `last_error`.
const MAX_DRIVE_ERROR_ROUNDS: u32 = 4;
/// Delayed-flush sync window: batch writes become visible at once,
/// but the device sync is coalesced until this much data or time
/// has accumulated.
const SYNC_BYTES: u64 = 256 * 1024 * 1024;
/// Delayed-policy sync backstop.
const SYNC_INTERVAL: Duration = Duration::from_millis(50);

/// Store geometry chosen at format time (persisted in the superblock).
#[derive(Clone, Copy, Debug)]
pub struct StoreConfig {
    /// Regular-file image size (block devices derive it from sysfs).
    pub total_bytes: u64,
    pub segment_size: u64,
    /// Legacy config knob retained for caller compatibility (unused in SB v6).
    pub log_len: u64,
    /// Verify each record's payload CRC when the record is READ.
    pub verify_on_read: bool,
}

impl Default for StoreConfig {
    /// Prototype defaults: a 25 GiB image, 256 MiB segments.
    fn default() -> Self {
        Self {
            total_bytes: 25 * 1024 * 1024 * 1024,
            segment_size: 256 * 1024 * 1024,
            log_len: 32 * 1024 * 1024,
            verify_on_read: true,
        }
    }
}

#[derive(Clone, Copy)]
struct IndexEntry {
    segment: u32,
    /// Absolute device offset of the 4 KiB-aligned payload extent (or slab start).
    offset: u64,
    /// Payload length (unpadded).
    len: u32,
    seq: u64,
    gen: u64,
    payload_crc: u32,
    flags: u16,
    sub_offset: u16,
    shard_idx: u8,
    encoding: u8,
    transform: u8,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SegState {
    Free,
    Open,
    Sealed,
}

pub(super) fn seg_state_to_u8(s: SegState) -> u8 {
    match s {
        SegState::Free => SEGMENT_STATE_FREE,
        SegState::Open => SEGMENT_STATE_OPEN,
        SegState::Sealed => SEGMENT_STATE_SEALED,
    }
}

fn u8_to_seg_state(v: u8) -> SegState {
    match v {
        SEGMENT_STATE_OPEN => SegState::Open,
        SEGMENT_STATE_SEALED => SegState::Sealed,
        _ => SegState::Free,
    }
}

struct SegmentState {
    state: SegState,
    /// Bumped on every segment reuse.
    gen: u32,
    live_bytes: u64,
    live_count: u32,
    /// Flushed physical end, segment-relative (4 KiB-aligned).
    tail: u32,
    /// Per-segment idle scrub cursor (segment-relative offset, persisted in `RedbMetaStore`).
    scrub_cursor: u32,
    /// In-memory tie-breaker chunk id for packed slabs sharing `scrub_cursor` (R43).
    scrub_cursor_id: [u8; 16],
    /// Volatile guard: true while unflipped GC copy-forward records targeting
    /// this segment are awaiting flush/index-flip.
    unflipped_gc: bool,
}

/// Staged record metadata awaiting `RedbMetaStore` commit.
#[derive(Clone, Copy)]
struct StagedEntry {
    id: [u8; 16],
    gen: u64,
    seq: u64,
    /// Segment-relative 4 KiB-aligned extent/slab offset.
    rel_offset: u32,
    payload_len: u32,
    payload_crc: u32,
    flags: u16,
    sub_offset: u16,
    shard_idx: u8,
    encoding: u8,
    transform: u8,
    /// Prior index entry overwritten by this staged put (restored on rollback).
    prev_entry: Option<IndexEntry>,
}

impl StagedEntry {
    fn to_meta_op(self, segment: u32) -> MetaOp {
        MetaOp::Put {
            id: self.id,
            meta: ChunkMeta {
                segment,
                rel_offset: self.rel_offset,
                len: self.payload_len,
                payload_crc: self.payload_crc,
                seq: self.seq,
                gen: self.gen,
                sub_offset: self.sub_offset,
                flags: self.flags,
                shard_idx: self.shard_idx,
                encoding: self.encoding,
                transform: self.transform,
                reserved: [0u8; 9],
            },
        }
    }
}

/// Packed batch staging: pure 4 KiB-aligned payloads for the open segment,
/// flushed as one aligned write.
struct Staging {
    buf: Arc<AlignedBuf>,
    len: usize,
    /// Absolute device offset of buf[0] (4096-aligned).
    start_offset: u64,
    /// Segment-relative base of start_offset's segment.
    seg_base: u64,
    seg: u32,
    /// Active small-object 4 KiB slab inside `buf` (start offset relative
    /// to `buf[0]`, bytes used in the slab). Reset when a >= 4 KiB record
    /// arrives or the batch closes.
    small_slab_base: Option<usize>,
    small_slab_used: usize,
    /// Staged records awaiting metadata commit.
    entries: Vec<StagedEntry>,
}

/// One closed staging batch moving through the device: queued ->
/// writing -> (committed | syncing) -> popped FIFO.
struct WriteBatch {
    buf: Arc<AlignedBuf>,
    padded: usize,
    offset: u64,
    seg: u32,
    seg_base: u64,
    tickets: Vec<u64>,
    meta_entries: Vec<StagedEntry>,
    /// False for GC copy-forward batches whose metadata is flipped atomically
    /// with `MoveIfMatches` after `fdatasync`.
    commit_meta: bool,
    state: BatchState,
    retries: u32,
    last_error: Option<io::Error>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BatchState {
    Queued,
    Writing { token: u64 },
    RetryWrite,
    SyncPending,
    Syncing { token: u64, t0: Instant },
    WriteDone,
    SyncDone,
    Failed,
}

/// A get's device read queued in the store (SQ-full backpressure)
/// or in flight (then its token lives in `read_tokens`).
struct PendingRead {
    ticket: u64,
    id: [u8; 16],
    entry_len: u32,
    expected_crc: u32,
    skip: usize,
    base: u64,
    want: usize,
    retry_buf: Option<AlignedBuf>,
}

/// A coalesced sync in flight (Delayed policy, or forced sync
/// clearing failed-sync debt).
struct SyncInflight {
    token: u64,
    t0: Instant,
    /// `unsynced_bytes` snapshot at `submit_sync()`.
    covered_bytes: u64,
    /// `pending_meta_ops.len()` snapshot at `submit_sync()`.
    covered_meta_ops: usize,
    /// `pending_seg_updates.len()` snapshot at `submit_sync()`.
    covered_seg_updates: usize,
}

/// Outcome of one submitted ticket, drained by
/// `SegmentStore::poll_completions`.
#[derive(Debug)]
pub enum TicketOutcome {
    Put(io::Result<()>),
    Get(io::Result<Option<bytes::Bytes>>),
}

type ReadToken = (u64, [u8; 16], usize, u32, u32);

pub(super) struct StoreInner {
    index: HashMap<[u8; 16], IndexEntry>,
    segments: Vec<SegmentState>,
    open_segment: Option<usize>,
    seq: u64,
    staging: Staging,
    staging_tickets: Vec<u64>,
    writes: VecDeque<WriteBatch>,
    buf_pool: Vec<Arc<AlignedBuf>>,
    finished: VecDeque<(u64, TicketOutcome)>,
    read_tokens: Vec<Option<(u64, ReadToken)>>,
    dev_done: Vec<DevCompletion>,
    pending_reads: VecDeque<PendingRead>,
    /// Delayed-policy metadata ops waiting for the next `data_dev.fdatasync()`.
    pending_meta_ops: VecDeque<MetaOp>,
    /// Delayed-policy segment header updates waiting for the next `data_dev.fdatasync()`.
    pending_seg_updates: VecDeque<(u32, u8, u32, u32, u32)>,
    /// True while GC copy-forward batches are being staged/flushed.
    in_gc_flush: bool,
    sync_inflight: Option<SyncInflight>,
    sync_forced: bool,
    /// Sticky failure set when a metadata commit fails (R31). Once set, new
    /// puts and deletes are refused and coalesced sync retries stop.
    meta_failed: Option<io::Error>,
    /// Last write error from a dropped batch (R30) and monotonic counter so
    /// `drive_until` can detect errors that occurred during its own wait.
    last_write_error: Option<io::Error>,
    write_error_gen: u64,
    next_ticket: u64,
    dirty_puts: u32,
    dirty_bytes: u64,
    last_flush: Instant,
    unsynced_bytes: u64,
    last_sync: Instant,
    metrics: DiskMetrics,
}

pub struct SegmentStore {
    device: std::cell::UnsafeCell<BlockDevice>,
    layout: Layout,
    meta: RedbMetaStore,
    inner: std::cell::UnsafeCell<StoreInner>,
    read_only: bool,
    verify_on_read: bool,
}

// SAFETY: one store per lane, accessed only from that lane's
// thread (submit/poll/flush/sync waits); `Sync` satisfies the
// `Arc` ownership shape around it.
unsafe impl Sync for SegmentStore {}

/// Store counters (plain fields: the store is lane-owned).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct DiskMetrics {
    pub puts: u64,
    pub put_bytes: u64,
    pub gets: u64,
    pub get_bytes: u64,
    pub syncs: u64,
    pub sync_ns: u64,
    pub seals: u64,
    pub enospc: u64,
    pub crc_errors: u64,
    pub recover_applied: u64,
    pub recover_orphans: u64,
    pub recover_ns: u64,
    pub checkpoints: u64,
    pub recover_checkpoint_used: bool,
    pub recover_manifest_gen: u64,
    pub recover_summaries_used: u64,
}

fn invalid(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.to_string())
}

fn full(msg: &str) -> io::Error {
    io::Error::other(msg.to_string())
}

fn clone_io_error(e: &io::Error) -> io::Error {
    match e.raw_os_error() {
        Some(code) => io::Error::from_raw_os_error(code),
        None => io::Error::new(e.kind(), e.to_string()),
    }
}

pub(super) fn policy_name(policy: FlushPolicy) -> &'static str {
    match policy {
        FlushPolicy::Delayed => "delayed",
        FlushPolicy::Fsync => "fsync",
        FlushPolicy::Durable { .. } => "durable",
        FlushPolicy::Plp => "plp",
    }
}

fn is_retryable_write_error(e: &io::Error) -> bool {
    matches!(
        e.kind(),
        io::ErrorKind::WouldBlock
            | io::ErrorKind::Interrupted
            | io::ErrorKind::TimedOut
            | io::ErrorKind::ResourceBusy
    ) || matches!(e.raw_os_error(), Some(11 | 4 | 16))
}

pub(super) fn mark_meta_failed(inner: &mut StoreInner, policy: &str, err: &io::Error) {
    if inner.meta_failed.is_none() {
        eprintln!("store: {policy} metadata commit failed (store marked failed): {err}");
    }
    inner.meta_failed = Some(clone_io_error(err));
    inner.sync_forced = false;
    inner.unsynced_bytes = 0;
}

fn rollback_batch_entries(inner: &mut StoreInner, seg: u32, entries: &[StagedEntry]) {
    for e in entries {
        let should_rollback = inner
            .index
            .get(&e.id)
            .is_some_and(|cur| cur.segment == seg && cur.seq == e.seq);
        if should_rollback {
            let st = &mut inner.segments[seg as usize];
            st.live_bytes = st.live_bytes.saturating_sub(e.payload_len as u64);
            st.live_count = st.live_count.saturating_sub(1);
            if let Some(prev) = e.prev_entry {
                let ost = &mut inner.segments[prev.segment as usize];
                ost.live_bytes += prev.len as u64;
                ost.live_count += 1;
                inner.index.insert(e.id, prev);
            } else {
                inner.index.remove(&e.id);
            }
        }
    }
}

fn staging_mut(inner: &mut StoreInner) -> &mut [u8] {
    let buf = Arc::as_ptr(&inner.staging.buf);
    debug_assert!(!buf.is_null());
    unsafe {
        let raw = &*buf;
        let start = (*raw).as_ptr() as *mut u8;
        std::slice::from_raw_parts_mut(start, raw.as_slice().len())
    }
}

#[derive(Clone, Copy)]
enum BodyRef<'a> {
    Slice(&'a [u8]),
    Segments(&'a [bytes::Bytes]),
}

const COPY_CRC_CHUNK: usize = 16 * 1024;

impl BodyRef<'_> {
    fn len(&self) -> usize {
        match self {
            BodyRef::Slice(b) => b.len(),
            BodyRef::Segments(segs) => segs.iter().map(|s| s.len()).sum(),
        }
    }

    fn copy_and_crc32(&self, dst: &mut [u8]) -> u32 {
        let mut h = crc32fast::Hasher::new();
        let mut rest = dst;
        match self {
            BodyRef::Slice(b) => {
                for chunk in b.chunks(COPY_CRC_CHUNK) {
                    let (head, tail) = rest.split_at_mut(chunk.len());
                    head.copy_from_slice(chunk);
                    h.update(chunk);
                    rest = tail;
                }
            }
            BodyRef::Segments(segs) => {
                for s in segs.iter() {
                    for chunk in s.chunks(COPY_CRC_CHUNK) {
                        let (head, tail) = rest.split_at_mut(chunk.len());
                        head.copy_from_slice(chunk);
                        h.update(chunk);
                        rest = tail;
                    }
                }
            }
        }
        h.finalize()
    }
}

fn new_inner() -> StoreInner {
    StoreInner {
        index: HashMap::new(),
        segments: Vec::new(),
        open_segment: None,
        seq: 1,
        staging: Staging {
            buf: Arc::new(AlignedBuf::uninit(STAGING_CAP)),
            len: 0,
            start_offset: 0,
            seg_base: 0,
            seg: 0,
            small_slab_base: None,
            small_slab_used: 0,
            entries: Vec::new(),
        },
        staging_tickets: Vec::new(),
        writes: VecDeque::new(),
        buf_pool: Vec::new(),
        finished: VecDeque::new(),
        read_tokens: Vec::new(),
        dev_done: Vec::new(),
        pending_reads: VecDeque::new(),
        pending_meta_ops: VecDeque::new(),
        pending_seg_updates: VecDeque::new(),
        in_gc_flush: false,
        sync_inflight: None,
        sync_forced: false,
        meta_failed: None,
        last_write_error: None,
        write_error_gen: 0,
        next_ticket: 1,
        dirty_puts: 0,
        dirty_bytes: 0,
        last_flush: Instant::now(),
        unsynced_bytes: 0,
        last_sync: Instant::now(),
        metrics: DiskMetrics::default(),
    }
}

fn open_meta_file(path: &Path, read_only: bool) -> io::Result<Arc<std::fs::File>> {
    let f = OpenOptions::new()
        .read(true)
        .write(!read_only)
        .open(path)?;
    Ok(Arc::new(f))
}

fn format_device(
    device: &BlockDevice,
    path: &Path,
    segment_size: u64,
) -> io::Result<(Layout, RedbMetaStore, StoreInner)> {
    if segment_size < SB_BLOCK || !segment_size.is_multiple_of(ALIGN) {
        return Err(invalid("segment_size must be a nonzero multiple of 4096"));
    }
    let total = device.size();
    let meta_offset = 2 * SB_BLOCK;
    let meta_len = compute_meta_len(total);
    let data_offset = crate::device::align_up(meta_offset + meta_len, SB_BLOCK);
    if total <= data_offset + segment_size {
        return Err(invalid("image too small for one segment"));
    }
    let layout = Layout {
        segment_size,
        segment_count: (total - data_offset) / segment_size,
        meta_offset,
        meta_len,
        data_offset,
        flags: SB_FLAG_DIRECT,
        cluster_uuid: [0u8; 16],
        device_uuid: [0u8; 16],
        owner_epoch: 0,
    };
    let sb = encode_superblock(&layout);
    device.write_all_sync(0, &sb)?;
    device.write_all_sync(SB_BLOCK, &sb)?;
    device.sync()?;

    let meta_file = open_meta_file(path, false)?;
    let backend = RegionBackend::new_empty(meta_file, layout.meta_offset, layout.meta_len)?;
    let meta = RedbMetaStore::create_with_backend(backend, DEFAULT_CACHE_SIZE)?;
    meta.commit_batch_with_tails(
        &[],
        &[(0, SEGMENT_STATE_OPEN, 0, 0, 0)],
        CommitDurability::Immediate,
    )?;

    let mut inner = new_inner();
    inner.segments = (0..layout.segment_count)
        .map(|_| SegmentState {
            state: SegState::Free,
            gen: 0,
            live_bytes: 0,
            live_count: 0,
            tail: 0,
            scrub_cursor: 0,
            scrub_cursor_id: [0u8; 16],
            unflipped_gc: false,
        })
        .collect();
    inner.segments[0].state = SegState::Open;
    inner.open_segment = Some(0);
    inner.staging.start_offset = data_offset;
    inner.staging.seg_base = data_offset;
    inner.staging.seg = 0;
    inner.staging.len = 0;
    inner.staging.small_slab_base = None;
    inner.staging.small_slab_used = 0;
    Ok((layout, meta, inner))
}

fn load_from_meta(
    layout: &Layout,
    meta: &RedbMetaStore,
    read_only: bool,
) -> io::Result<StoreInner> {
    let t0 = Instant::now();
    let mut inner = new_inner();
    let seg_count = layout.segment_count as usize;
    inner.segments = (0..seg_count)
        .map(|_| SegmentState {
            state: SegState::Free,
            gen: 0,
            live_bytes: 0,
            live_count: 0,
            tail: 0,
            scrub_cursor: 0,
            scrub_cursor_id: [0u8; 16],
            unflipped_gc: false,
        })
        .collect();

    for (seg_id, sm) in meta.load_segments()? {
        if let Some(st) = inner.segments.get_mut(seg_id as usize) {
            st.state = u8_to_seg_state(sm.state);
            st.gen = sm.gen;
            st.live_bytes = sm.live_bytes;
            st.live_count = sm.live_count as u32;
            st.tail = sm.tail;
            st.scrub_cursor = sm.scrub_cursor;
        }
    }

    let max_seq = meta.max_seq()?;
    inner.seq = max_seq.saturating_add(1).max(1);

    for seg in 0..seg_count {
        let seg_base = layout.data_offset + seg as u64 * layout.segment_size;
        let entries = meta.scan_segment(seg as u32, 0, usize::MAX)?;
        for (id, cm) in entries {
            inner.index.insert(
                id,
                IndexEntry {
                    segment: cm.segment,
                    offset: seg_base + cm.rel_offset as u64,
                    len: cm.len,
                    seq: cm.seq,
                    gen: cm.gen,
                    payload_crc: cm.payload_crc,
                    flags: cm.flags,
                    sub_offset: cm.sub_offset,
                    shard_idx: cm.shard_idx,
                    encoding: cm.encoding,
                    transform: cm.transform,
                },
            );
        }
    }

    let open_seg = inner
        .segments
        .iter()
        .position(|s| s.state == SegState::Open)
        .or_else(|| inner.segments.iter().position(|s| s.state == SegState::Free));

    if let Some(seg) = open_seg {
        if inner.segments[seg].state != SegState::Open {
            inner.segments[seg].state = SegState::Open;
            inner.segments[seg].tail = 0;
            if !read_only {
                let st = &inner.segments[seg];
                meta.commit_batch_with_tails(
                    &[],
                    &[(seg as u32, SEGMENT_STATE_OPEN, st.gen, 0, st.scrub_cursor)],
                    CommitDurability::Immediate,
                )?;
            }
        }
        let seg_base = layout.data_offset + seg as u64 * layout.segment_size;
        let aligned_tail = crate::device::align_up(inner.segments[seg].tail as u64, ALIGN);
        inner.open_segment = Some(seg);
        inner.staging.seg = seg as u32;
        inner.staging.seg_base = seg_base;
        inner.staging.start_offset = seg_base + aligned_tail;
        inner.staging.len = 0;
        inner.staging.small_slab_base = None;
        inner.staging.small_slab_used = 0;
    }

    inner.metrics.recover_applied = inner.index.len() as u64;
    inner.metrics.recover_ns = t0.elapsed().as_nanos() as u64;
    inner.metrics.recover_checkpoint_used = true;
    Ok(inner)
}

impl SegmentStore {
    /// Open the SB v6 store on the configured device. Geometry comes
    /// from superblock A/B for existing images; a zeroed regular
    /// file is formatted (unless read-only); a zeroed block device
    /// is an error -- use `format_new` with explicit intent.
    pub fn open(dev_cfg: &DeviceConfig, store_cfg: StoreConfig) -> io::Result<Self> {
        let mut cfg = dev_cfg.clone();
        if cfg.create_bytes.is_none() && !cfg.read_only {
            cfg.create_bytes = Some(store_cfg.total_bytes);
        }
        let device = BlockDevice::open(&cfg)?;
        let mut sb = [0u8; SB_BLOCK as usize];
        let read_a = device.read_exact_at(&mut sb, 0);
        let (layout, meta, inner) = match read_a {
            Ok(()) => match parse_superblock(&sb) {
                Ok(layout) => {
                    let meta_file = open_meta_file(&cfg.path, cfg.read_only)?;
                    let backend = RegionBackend::open_existing(
                        meta_file,
                        layout.meta_offset,
                        layout.meta_len,
                    )?;
                    let meta = if cfg.read_only {
                        RedbMetaStore::open_read_only_with_backend_checked(
                            backend,
                            DEFAULT_CACHE_SIZE,
                        )?
                    } else {
                        RedbMetaStore::open_with_backend_checked(backend, DEFAULT_CACHE_SIZE)?
                    };
                    let inner = load_from_meta(&layout, &meta, cfg.read_only)?;
                    (layout, meta, inner)
                }
                Err(ea) => {
                    let mut sb2 = [0u8; SB_BLOCK as usize];
                    let _ = device.read_exact_at(&mut sb2, SB_BLOCK);
                    match parse_superblock(&sb2) {
                        Ok(layout) => {
                            let meta_file = open_meta_file(&cfg.path, cfg.read_only)?;
                            let backend = RegionBackend::open_existing(
                                meta_file,
                                layout.meta_offset,
                                layout.meta_len,
                            )?;
                            let meta = if cfg.read_only {
                                RedbMetaStore::open_read_only_with_backend_checked(
                                    backend,
                                    DEFAULT_CACHE_SIZE,
                                )?
                            } else {
                                RedbMetaStore::open_with_backend_checked(
                                    backend,
                                    DEFAULT_CACHE_SIZE,
                                )?
                            };
                            let inner = load_from_meta(&layout, &meta, cfg.read_only)?;
                            (layout, meta, inner)
                        }
                        Err(_) => {
                            if sb.iter().all(|&b| b == 0) && sb2.iter().all(|&b| b == 0) {
                                if cfg.read_only {
                                    return Err(invalid("read-only open of unformatted image"));
                                }
                                if device.is_block_device() {
                                    return Err(invalid(
                                        "unformatted block device: use SegmentStore::format_new",
                                    ));
                                }
                                format_device(&device, &cfg.path, store_cfg.segment_size)?
                            } else {
                                return Err(ea);
                            }
                        }
                    }
                }
            },
            Err(e) => {
                if e.kind() == io::ErrorKind::UnexpectedEof && device.size() == 0 {
                    if cfg.read_only {
                        return Err(invalid("read-only open of empty image"));
                    }
                    if device.is_block_device() {
                        return Err(invalid(
                            "unformatted block device: use SegmentStore::format_new",
                        ));
                    }
                    format_device(&device, &cfg.path, store_cfg.segment_size)?
                } else {
                    return Err(e);
                }
            }
        };
        Ok(Self {
            device: std::cell::UnsafeCell::new(device),
            layout,
            meta,
            inner: std::cell::UnsafeCell::new(inner),
            read_only: cfg.read_only,
            verify_on_read: store_cfg.verify_on_read,
        })
    }

    /// Format a fresh SB v6 store on the configured device/file.
    pub fn format_new(dev_cfg: &DeviceConfig, store_cfg: StoreConfig) -> io::Result<Self> {
        let mut cfg = dev_cfg.clone();
        cfg.read_only = false;
        if cfg.create_bytes.is_none() {
            cfg.create_bytes = Some(store_cfg.total_bytes);
        }
        let device = BlockDevice::open(&cfg)?;
        let (layout, meta, inner) =
            format_device(&device, &cfg.path, store_cfg.segment_size)?;
        Ok(Self {
            device: std::cell::UnsafeCell::new(device),
            layout,
            meta,
            inner: std::cell::UnsafeCell::new(inner),
            read_only: false,
            verify_on_read: store_cfg.verify_on_read,
        })
    }

    #[cfg(test)]
    fn seg_abs(&self, segment: u32, rel: u32) -> u64 {
        self.layout.data_offset + segment as u64 * self.layout.segment_size + rel as u64
    }

    fn lock_inner(&self) -> &StoreInner {
        unsafe { &*self.inner.get() }
    }

    #[allow(clippy::mut_from_ref)]
    fn lock_inner_mut(&self) -> &mut StoreInner {
        unsafe { &mut *self.inner.get() }
    }

    fn dev(&self) -> &BlockDevice {
        unsafe { &*self.device.get() }
    }

    #[allow(clippy::mut_from_ref)]
    fn dev_mut(&self) -> &mut BlockDevice {
        unsafe { &mut *self.device.get() }
    }

    /// Snapshot of the store counters.
    pub fn metrics(&self) -> DiskMetrics {
        self.lock_inner().metrics
    }

    /// Device-level I/O counters.
    pub fn io_counters(&self) -> crate::device::IoCounters {
        self.dev().io_counters()
    }

    /// Number of reads submitted via `io_uring` `opcode::ReadFixed`.
    pub fn read_fixed_ops(&self) -> u64 {
        self.dev().read_fixed_ops()
    }

    /// Number of reads that fell back to `opcode::Read`.
    pub fn read_fixed_fallback_ops(&self) -> u64 {
        self.dev().read_fixed_fallback_ops()
    }

    /// Clean shutdown: make all staged data and metadata durable.
    pub fn close(self) -> io::Result<()> {
        if !self.read_only {
            self.sync_all()?;
        }
        Ok(())
    }

    /// Thin compatibility wrapper calling `sync_all()`.
    pub fn checkpoint(&self) -> io::Result<u64> {
        if !self.read_only {
            self.sync_all()?;
        }
        let inner = self.lock_inner_mut();
        inner.metrics.checkpoints += 1;
        Ok(inner.metrics.checkpoints)
    }

    /// Thin compatibility wrapper calling `sync_all()`.
    pub fn checkpoint_if_dirty(&self) -> io::Result<bool> {
        if self.read_only {
            return Ok(false);
        }
        let dirty = {
            let inner = self.lock_inner();
            inner.dirty_puts > 0
                || !inner.writes.is_empty()
                || inner.unsynced_bytes > 0
                || !inner.pending_meta_ops.is_empty()
                || !inner.pending_seg_updates.is_empty()
        };
        if !dirty {
            return Ok(false);
        }
        self.sync_all()?;
        let inner = self.lock_inner_mut();
        inner.metrics.checkpoints += 1;
        Ok(true)
    }

    /// Conservative maximum number of live chunks that fit in this store's
    /// metadata region before new inserts are refused (R42).
    pub fn meta_capacity_chunks(&self) -> u64 {
        max_chunks_for_meta_len(self.layout.meta_len)
    }

    fn maybe_submit_sync(&self, inner: &mut StoreInner) {
        if inner.meta_failed.is_some()
            || inner.sync_inflight.is_some()
            || inner.unsynced_bytes == 0
        {
            return;
        }
        match self.dev().flush_policy() {
            FlushPolicy::Delayed => {
                if !inner.sync_forced
                    && inner.unsynced_bytes < SYNC_BYTES
                    && inner.last_sync.elapsed() < SYNC_INTERVAL
                {
                    return;
                }
            }
            FlushPolicy::Fsync | FlushPolicy::Durable { .. } => {
                if !inner.sync_forced || !inner.writes.is_empty() {
                    return;
                }
            }
            FlushPolicy::Plp => return,
        }
        if let Ok(token) = self.dev().submit_sync() {
            inner.sync_inflight = Some(SyncInflight {
                token,
                t0: Instant::now(),
                covered_bytes: inner.unsynced_bytes,
                covered_meta_ops: inner.pending_meta_ops.len(),
                covered_seg_updates: inner.pending_seg_updates.len(),
            });
        }
    }

    /// Close the staging buffer into a queued pure-payload write batch
    /// (zero-padded to 4 KiB; no inline `MZCM` header/entries).
    fn close_batch_inner(&self, inner: &mut StoreInner) -> io::Result<()> {
        if inner.staging.entries.is_empty() {
            return Ok(());
        }
        let padded = crate::device::align_up(inner.staging.len as u64, ALIGN) as usize;
        if padded > inner.staging.len {
            let from = inner.staging.len;
            staging_mut(inner)[from..padded].fill(0);
        }
        let buf = std::mem::replace(
            &mut inner.staging.buf,
            inner
                .buf_pool
                .pop()
                .unwrap_or_else(|| Arc::new(AlignedBuf::uninit(STAGING_CAP))),
        );
        let meta_entries = std::mem::take(&mut inner.staging.entries);
        inner.writes.push_back(WriteBatch {
            buf,
            padded,
            offset: inner.staging.start_offset,
            seg: inner.staging.seg,
            seg_base: inner.staging.seg_base,
            tickets: std::mem::take(&mut inner.staging_tickets),
            meta_entries,
            commit_meta: !inner.in_gc_flush,
            state: BatchState::Queued,
            retries: 0,
            last_error: None,
        });
        inner.staging.start_offset += padded as u64;
        inner.staging.len = 0;
        inner.staging.small_slab_base = None;
        inner.staging.small_slab_used = 0;
        inner.dirty_puts = 0;
        inner.dirty_bytes = 0;
        inner.last_flush = Instant::now();
        Ok(())
    }

    fn try_submit_writes(&self, inner: &mut StoreInner) {
        let policy = self.dev().flush_policy();
        let durable = matches!(policy, FlushPolicy::Durable { .. });
        let mut sync_already_inflight = durable
            && inner
                .writes
                .iter()
                .any(|b| matches!(b.state, BatchState::Syncing { .. }));
        let mut submitted_new_sync: Option<(u64, Instant)> = None;
        let mut fires: Vec<(u64, TicketOutcome)> = Vec::new();
        let mut rollbacks: Vec<(u32, Vec<StagedEntry>)> = Vec::new();
        let mut last_drop_err: Option<io::Error> = None;
        let mut stop = false;
        for batch in inner.writes.iter_mut() {
            if stop {
                break;
            }
            match batch.state {
                BatchState::Queued | BatchState::RetryWrite => {
                    let submitted = self
                        .dev()
                        .submit_write(batch.offset, Arc::clone(&batch.buf), batch.padded);
                    match submitted {
                        Ok(token) => batch.state = BatchState::Writing { token },
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => stop = true,
                        Err(e) => {
                            let drop_batch =
                                !is_retryable_write_error(&e) || batch.retries >= MAX_WRITE_RETRIES;
                            if drop_batch {
                                if batch.tickets.is_empty() && last_drop_err.is_none() {
                                    eprintln!(
                                        "store: {} write submit failed after ack (dropping batch): {e}",
                                        policy_name(policy)
                                    );
                                }
                                for t in batch.tickets.drain(..) {
                                    fires.push((t, TicketOutcome::Put(Err(clone_io_error(&e)))));
                                }
                                if batch.commit_meta && !batch.meta_entries.is_empty() {
                                    rollbacks.push((
                                        batch.seg,
                                        std::mem::take(&mut batch.meta_entries),
                                    ));
                                }
                                last_drop_err = Some(clone_io_error(&e));
                                batch.last_error = Some(e);
                                batch.state = BatchState::Failed;
                            } else {
                                batch.retries += 1;
                                batch.last_error = Some(e);
                                batch.state = BatchState::RetryWrite;
                            }
                        }
                    }
                }
                BatchState::SyncPending => {
                    if durable {
                        if let Some((token, t0)) = submitted_new_sync {
                            batch.state = BatchState::Syncing { token, t0 };
                            continue;
                        }
                        if sync_already_inflight {
                            continue;
                        }
                    }
                    match self.dev().submit_sync() {
                        Ok(token) => {
                            let t0 = Instant::now();
                            batch.state = BatchState::Syncing { token, t0 };
                            if durable {
                                submitted_new_sync = Some((token, t0));
                                sync_already_inflight = true;
                            }
                        }
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => stop = true,
                        Err(e) => {
                            for t in batch.tickets.drain(..) {
                                fires.push((t, TicketOutcome::Put(Err(clone_io_error(&e)))));
                            }
                            if batch.commit_meta && !batch.meta_entries.is_empty() {
                                rollbacks.push((
                                    batch.seg,
                                    std::mem::take(&mut batch.meta_entries),
                                ));
                            }
                            last_drop_err = Some(clone_io_error(&e));
                            batch.last_error = Some(e);
                            batch.state = BatchState::Failed;
                        }
                    }
                }
                _ => {}
            }
        }
        for (seg, entries) in rollbacks {
            rollback_batch_entries(inner, seg, &entries);
        }
        if let Some(e) = last_drop_err {
            inner.last_write_error = Some(e);
            inner.write_error_gen = inner.write_error_gen.wrapping_add(1);
        }
        inner.finished.extend(fires);
    }

    fn try_submit_reads(&self, inner: &mut StoreInner) {
        while let Some(mut pr) = inner.pending_reads.pop_front() {
            let fallback = pr.retry_buf.take();
            match self.dev().submit_read_auto(pr.base, pr.want, fallback) {
                Ok(token) => {
                    let slot = crate::device::token_slot(token)
                        .expect("device token slot must be non-zero");
                    if inner.read_tokens.len() <= slot {
                        inner.read_tokens.resize_with(slot + 1, || None);
                    }
                    inner.read_tokens[slot] = Some((
                        token,
                        (pr.ticket, pr.id, pr.skip, pr.entry_len, pr.expected_crc),
                    ));
                }
                Err((e, buf)) if e.kind() == io::ErrorKind::WouldBlock => {
                    pr.retry_buf = buf;
                    inner.pending_reads.push_front(pr);
                    break;
                }
                Err((e, _)) => {
                    inner
                        .finished
                        .push_back((pr.ticket, TicketOutcome::Get(Err(e))));
                }
            }
        }
    }

    fn process_completed_batches(&self, inner: &mut StoreInner) {
        loop {
            let ready = matches!(
                inner.writes.front().map(|b| b.state),
                Some(BatchState::WriteDone | BatchState::SyncDone | BatchState::Failed)
            );
            if !ready {
                break;
            }
            let batch = inner.writes.pop_front().unwrap();
            if batch.state == BatchState::Failed {
                let err = batch
                    .last_error
                    .as_ref()
                    .map(clone_io_error)
                    .unwrap_or_else(|| io::Error::other("write batch failed"));
                for t in batch.tickets {
                    inner
                        .finished
                        .push_back((t, TicketOutcome::Put(Err(clone_io_error(&err)))));
                }
            } else {
                inner.segments[batch.seg as usize].tail =
                    (batch.offset + batch.padded as u64 - batch.seg_base) as u32;
                for t in batch.tickets {
                    inner
                        .finished
                        .push_back((t, TicketOutcome::Put(Ok(()))));
                }
            }
            if inner.buf_pool.len() < MAX_WRITE_BATCHES {
                if let Ok(buf) = Arc::try_unwrap(batch.buf) {
                    inner.buf_pool.push(Arc::new(buf));
                }
            }
        }
    }

    fn finish_write(&self, inner: &mut StoreInner, token: u64, result: io::Result<()>) {
        let Some(pos) = inner.writes.iter().position(|b| {
            matches!(b.state, BatchState::Writing { token: t } if t == token)
        }) else {
            return;
        };
        let policy = self.dev().flush_policy();
        match result {
            Ok(()) => match policy {
                FlushPolicy::Fsync | FlushPolicy::Durable { .. } => {
                    inner.writes[pos].state = BatchState::SyncPending;
                }
                FlushPolicy::Delayed => {
                    let (seg, tail, commit_meta, entries, padded) = {
                        let b = &mut inner.writes[pos];
                        b.state = BatchState::WriteDone;
                        let tail = (b.offset + b.padded as u64 - b.seg_base) as u32;
                        let entries = if b.commit_meta {
                            std::mem::take(&mut b.meta_entries)
                        } else {
                            Vec::new()
                        };
                        (b.seg, tail, b.commit_meta, entries, b.padded)
                    };
                    if commit_meta && !entries.is_empty() {
                        for e in entries {
                            inner.pending_meta_ops.push_back(e.to_meta_op(seg));
                        }
                        let st = &inner.segments[seg as usize];
                        inner.pending_seg_updates.push_back((
                            seg,
                            seg_state_to_u8(st.state),
                            st.gen,
                            tail,
                            st.scrub_cursor,
                        ));
                    }
                    inner.unsynced_bytes += padded as u64;
                }
                FlushPolicy::Plp => {
                    let (seg, tail, commit_meta, entries) = {
                        let b = &mut inner.writes[pos];
                        let tail = (b.offset + b.padded as u64 - b.seg_base) as u32;
                        let entries = if b.commit_meta {
                            std::mem::take(&mut b.meta_entries)
                        } else {
                            Vec::new()
                        };
                        (b.seg, tail, b.commit_meta, entries)
                    };
                    if commit_meta && !entries.is_empty() {
                        let ops: Vec<MetaOp> =
                            entries.into_iter().map(|e| e.to_meta_op(seg)).collect();
                        let st = &inner.segments[seg as usize];
                        let seg_upd = [(
                            seg,
                            seg_state_to_u8(st.state),
                            st.gen,
                            tail,
                            st.scrub_cursor,
                        )];
                        if let Err(e) = self.meta.commit_batch_with_tails(
                            &ops,
                            &seg_upd,
                            CommitDurability::Deferred,
                        ) {
                            mark_meta_failed(inner, policy_name(policy), &e);
                        }
                    }
                    inner.writes[pos].state = BatchState::WriteDone;
                    inner.unsynced_bytes = 0;
                    inner.last_sync = Instant::now();
                }
            },
            Err(e) => {
                let (drop_batch, seg, rollback_entries) = {
                    let b = &mut inner.writes[pos];
                    let drop_batch =
                        !is_retryable_write_error(&e) || b.retries >= MAX_WRITE_RETRIES;
                    if drop_batch {
                        if b.tickets.is_empty() && inner.last_write_error.is_none() {
                            eprintln!(
                                "store: {} write failed after ack (dropping batch): {e}",
                                policy_name(policy)
                            );
                        }
                        for t in b.tickets.drain(..) {
                            inner
                                .finished
                                .push_back((t, TicketOutcome::Put(Err(clone_io_error(&e)))));
                        }
                        let entries = if b.commit_meta {
                            std::mem::take(&mut b.meta_entries)
                        } else {
                            Vec::new()
                        };
                        b.last_error = Some(clone_io_error(&e));
                        b.state = BatchState::Failed;
                        (true, b.seg, entries)
                    } else {
                        b.retries += 1;
                        b.last_error = Some(clone_io_error(&e));
                        b.state = BatchState::RetryWrite;
                        (false, 0, Vec::new())
                    }
                };
                if drop_batch {
                    rollback_batch_entries(inner, seg, &rollback_entries);
                    inner.last_write_error = Some(e);
                    inner.write_error_gen = inner.write_error_gen.wrapping_add(1);
                }
            }
        }
    }

    fn finish_sync(&self, inner: &mut StoreInner, token: u64, result: io::Result<()>) {
        // Per-batch Fsync/Durable sync? (Durable may join multiple
        // SyncPending batches onto a single sync token.)
        let mut matched_indices: Vec<usize> = Vec::new();
        let mut t0 = Instant::now();
        for (idx, batch) in inner.writes.iter().enumerate() {
            if let BatchState::Syncing { token: t, t0: bt0 } = batch.state {
                if t == token {
                    if matched_indices.is_empty() {
                        t0 = bt0;
                    }
                    matched_indices.push(idx);
                }
            }
        }
        if !matched_indices.is_empty() {
            let data_sync_ok = result.is_ok();
            let final_res: io::Result<()> = match result {
                Err(e) => Err(e),
                Ok(()) => {
                    // `data_fsync` completed: commit metadata BEFORE releasing parked ACK tickets.
                    let mut ops: Vec<MetaOp> = Vec::new();
                    let mut seg_tails: HashMap<u32, u32> = HashMap::new();
                    for &idx in &matched_indices {
                        let b = &inner.writes[idx];
                        if b.commit_meta {
                            let tail = (b.offset + b.padded as u64 - b.seg_base) as u32;
                            seg_tails
                                .entry(b.seg)
                                .and_modify(|cur| *cur = (*cur).max(tail))
                                .or_insert(tail);
                            for e in &b.meta_entries {
                                ops.push(e.to_meta_op(b.seg));
                            }
                        }
                    }
                    if !ops.is_empty() || !seg_tails.is_empty() {
                        let seg_updates: Vec<(u32, u8, u32, u32, u32)> = seg_tails
                            .into_iter()
                            .map(|(seg, tail)| {
                                let st = &inner.segments[seg as usize];
                                (
                                    seg,
                                    seg_state_to_u8(st.state),
                                    st.gen,
                                    tail,
                                    st.scrub_cursor,
                                )
                            })
                            .collect();
                        self.meta.commit_batch_with_tails(
                            &ops,
                            &seg_updates,
                            CommitDurability::Immediate,
                        )
                    } else {
                        Ok(())
                    }
                }
            };

            match final_res {
                Ok(()) => {
                    for &idx in &matched_indices {
                        inner.writes[idx].meta_entries.clear();
                        inner.writes[idx].state = BatchState::SyncDone;
                    }
                    inner.metrics.syncs += 1;
                    inner.metrics.sync_ns += t0.elapsed().as_nanos() as u64;
                    inner.unsynced_bytes = 0;
                    inner.last_sync = Instant::now();
                    inner.sync_forced = false;
                }
                Err(e) => {
                    if data_sync_ok {
                        mark_meta_failed(inner, policy_name(self.dev().flush_policy()), &e);
                    }
                    let mut rollbacks: Vec<(u32, Vec<StagedEntry>)> = Vec::new();
                    for &idx in &matched_indices {
                        let b = &mut inner.writes[idx];
                        for tk in b.tickets.drain(..) {
                            inner
                                .finished
                                .push_back((tk, TicketOutcome::Put(Err(clone_io_error(&e)))));
                        }
                        if b.commit_meta && !b.meta_entries.is_empty() {
                            rollbacks.push((b.seg, std::mem::take(&mut b.meta_entries)));
                        }
                        b.last_error = Some(clone_io_error(&e));
                        b.state = BatchState::Failed;
                    }
                    for (seg, entries) in rollbacks {
                        rollback_batch_entries(inner, seg, &entries);
                    }
                    inner.last_write_error = Some(e);
                    inner.write_error_gen = inner.write_error_gen.wrapping_add(1);
                }
            }
            return;
        }

        // Coalesced Delayed (or forced debt-clearing) sync?
        if inner.sync_inflight.as_ref().map(|s| s.token) == Some(token) {
            let done = inner.sync_inflight.take().unwrap();
            if result.is_ok() {
                let n_ops = done.covered_meta_ops.min(inner.pending_meta_ops.len());
                let n_seg = done
                    .covered_seg_updates
                    .min(inner.pending_seg_updates.len());
                let ops: Vec<MetaOp> = inner.pending_meta_ops.drain(..n_ops).collect();
                let seg_updates: Vec<(u32, u8, u32, u32, u32)> =
                    inner.pending_seg_updates.drain(..n_seg).collect();
                let meta_res = if !ops.is_empty() || !seg_updates.is_empty() {
                    self.meta.commit_batch_with_tails(
                        &ops,
                        &seg_updates,
                        CommitDurability::Immediate,
                    )
                } else {
                    Ok(())
                };
                match meta_res {
                    Ok(()) => {
                        inner.metrics.syncs += 1;
                        inner.metrics.sync_ns += done.t0.elapsed().as_nanos() as u64;
                        inner.unsynced_bytes =
                            inner.unsynced_bytes.saturating_sub(done.covered_bytes);
                        inner.last_sync = Instant::now();
                        if inner.unsynced_bytes == 0
                            && inner.pending_meta_ops.is_empty()
                            && inner.pending_seg_updates.is_empty()
                        {
                            inner.sync_forced = false;
                        }
                    }
                    Err(e) => {
                        for op in ops.into_iter().rev() {
                            inner.pending_meta_ops.push_front(op);
                        }
                        for su in seg_updates.into_iter().rev() {
                            inner.pending_seg_updates.push_front(su);
                        }
                        mark_meta_failed(inner, policy_name(self.dev().flush_policy()), &e);
                    }
                }
            }
            // On data sync Err: unsynced_bytes, pending_meta_ops, and sync_forced stand for retry.
        }
    }

    fn take_read_token(
        inner: &mut StoreInner,
        token: u64,
    ) -> Option<(u64, [u8; 16], usize, u32, u32)> {
        let slot = crate::device::token_slot(token)?;
        match inner.read_tokens.get_mut(slot) {
            Some(entry) => match entry {
                Some((stored_token, _)) if *stored_token == token => {
                    entry.take().map(|(_, rt)| rt)
                }
                _ => None,
            },
            None => None,
        }
    }

    fn finish_read(
        &self,
        inner: &mut StoreInner,
        token: u64,
        result: io::Result<AlignedBuf>,
    ) {
        let Some((ticket, _id, skip, entry_len, expected_crc)) =
            Self::take_read_token(inner, token)
        else {
            return;
        };
        match result {
            Ok(buf) => {
                let end = skip + entry_len as usize;
                let crc_ok = if self.verify_on_read {
                    crc32(&buf.as_slice()[skip..end]) == expected_crc
                } else {
                    true
                };
                if crc_ok {
                    let payload = bytes::Bytes::from_owner(crate::device::AlignedOwner::new(
                        std::sync::Arc::new(buf),
                        skip..end,
                    ));
                    inner.metrics.get_bytes += payload.len() as u64;
                    inner
                        .finished
                        .push_back((ticket, TicketOutcome::Get(Ok(Some(payload)))));
                } else {
                    inner.metrics.crc_errors += 1;
                    inner.finished.push_back((
                        ticket,
                        TicketOutcome::Get(Err(invalid("chunk payload checksum mismatch"))),
                    ));
                }
            }
            Err(e) => {
                inner
                    .finished
                    .push_back((ticket, TicketOutcome::Get(Err(e))));
            }
        }
    }

    fn finish_read_fixed(
        &self,
        inner: &mut StoreInner,
        token: u64,
        result: io::Result<laneio::FixedBufLease>,
    ) {
        let Some((ticket, _id, skip, entry_len, expected_crc)) =
            Self::take_read_token(inner, token)
        else {
            return;
        };
        match result {
            Ok(lease) => {
                let end = skip + entry_len as usize;
                let crc_ok = if self.verify_on_read {
                    crc32(&lease.as_slice()[skip..end]) == expected_crc
                } else {
                    true
                };
                if crc_ok {
                    let payload = bytes::Bytes::from_owner(crate::device::FixedBufOwner::new(
                        lease,
                        skip..end,
                    ));
                    inner.metrics.get_bytes += payload.len() as u64;
                    inner
                        .finished
                        .push_back((ticket, TicketOutcome::Get(Ok(Some(payload)))));
                } else {
                    inner.metrics.crc_errors += 1;
                    inner.finished.push_back((
                        ticket,
                        TicketOutcome::Get(Err(invalid("chunk payload checksum mismatch"))),
                    ));
                }
            }
            Err(e) => {
                inner
                    .finished
                    .push_back((ticket, TicketOutcome::Get(Err(e))));
            }
        }
    }

    fn harvest_inner(&self, inner: &mut StoreInner, blocking: bool) -> io::Result<usize> {
        let mut completions = std::mem::take(&mut inner.dev_done);
        if blocking {
            completions.extend(self.dev().wait_completions()?);
        } else {
            self.dev().poll_completions_into(&mut completions);
        }
        let processed = completions.len();
        for c in completions.drain(..) {
            match c {
                DevCompletion::Write { token, result } => {
                    self.finish_write(inner, token, result)
                }
                DevCompletion::Sync { token, result } => {
                    self.finish_sync(inner, token, result)
                }
                DevCompletion::Read { token, result } => {
                    self.finish_read(inner, token, result)
                }
                DevCompletion::ReadFixed { token, result } => {
                    self.finish_read_fixed(inner, token, result)
                }
            }
        }
        self.process_completed_batches(inner);
        self.try_submit_writes(inner);
        self.try_submit_reads(inner);
        self.maybe_submit_sync(inner);
        self.dev().submit_pending_now();
        inner.dev_done = completions;
        Ok(processed)
    }

    fn drive_until(
        &self,
        inner: &mut StoreInner,
        mut done: impl FnMut(&StoreInner) -> bool,
    ) -> io::Result<()> {
        let mut zero_rounds = 0u32;
        let mut error_rounds = 0u32;
        let mut last_err: Option<io::Error> = None;
        let start_write_err_gen = inner.write_error_gen;
        loop {
            if done(inner) {
                if inner.write_error_gen != start_write_err_gen {
                    if let Some(ref e) = inner.last_write_error {
                        return Err(clone_io_error(e));
                    }
                }
                if let Some(ref e) = inner.meta_failed {
                    return Err(clone_io_error(e));
                }
                return Ok(());
            }
            let processed = self.harvest_inner(inner, true)?;
            if done(inner) {
                if inner.write_error_gen != start_write_err_gen {
                    if let Some(ref e) = inner.last_write_error {
                        return Err(clone_io_error(e));
                    }
                }
                if let Some(ref e) = inner.meta_failed {
                    return Err(clone_io_error(e));
                }
                return Ok(());
            }
            if let Some(err) = inner.writes.front().and_then(|b| b.last_error.as_ref()) {
                last_err = Some(clone_io_error(err));
                error_rounds += 1;
                if error_rounds >= MAX_DRIVE_ERROR_ROUNDS {
                    return Err(last_err.unwrap());
                }
            } else if let Some(ref e) = inner.meta_failed {
                return Err(clone_io_error(e));
            } else {
                error_rounds = 0;
            }
            if processed == 0 {
                zero_rounds += 1;
                if let Some(ref e) = last_err {
                    if zero_rounds >= 2 {
                        return Err(clone_io_error(e));
                    }
                }
                if inner.writes.is_empty()
                    && inner.sync_inflight.is_none()
                    && !(inner.sync_forced && inner.unsynced_bytes > 0)
                {
                    if inner.write_error_gen != start_write_err_gen {
                        if let Some(ref e) = inner.last_write_error {
                            return Err(clone_io_error(e));
                        }
                    }
                    return Ok(());
                }
                if zero_rounds >= 4 {
                    return Err(last_err.unwrap_or_else(|| io::Error::from(io::ErrorKind::WouldBlock)));
                }
            } else {
                zero_rounds = 0;
            }
        }
    }

    fn alloc_ticket(inner: &mut StoreInner) -> u64 {
        let ticket = inner.next_ticket;
        inner.next_ticket = inner.next_ticket.wrapping_add(1).max(1);
        ticket
    }

    /// Seal the open segment (if any) and pick the next free segment.
    ///
    /// Commits metadata transitions before mutating in-memory state (R56) so a
    /// failed seal commit never leaves the open segment marked sealed in memory.
    fn seal_and_pick_inner(&self, inner: &mut StoreInner) -> io::Result<()> {
        let mut seg_updates: Vec<(u32, u8, u32, u32, u32)> = Vec::new();
        let prev_open = inner.open_segment;
        if let Some(cur) = prev_open {
            let st = &inner.segments[cur];
            seg_updates.push((
                cur as u32,
                SEGMENT_STATE_SEALED,
                st.gen,
                st.tail,
                st.scrub_cursor,
            ));
        }
        let picked = inner
            .segments
            .iter()
            .position(|s| s.state == SegState::Free && !s.unflipped_gc)
            .or_else(|| {
                inner.segments.iter().position(|s| {
                    s.state == SegState::Sealed
                        && s.live_bytes == 0
                        && s.live_count == 0
                        && !s.unflipped_gc
                })
            });
        let next = match picked {
            Some(n) => n,
            None => {
                inner.metrics.enospc += 1;
                return Err(full("disk full: no free segment"));
            }
        };
        let next_gen = inner.segments[next].gen.wrapping_add(1);
        seg_updates.push((next as u32, SEGMENT_STATE_OPEN, next_gen, 0, 0));

        let policy = self.dev().flush_policy();
        if !inner.in_gc_flush {
            match policy {
                FlushPolicy::Delayed => {
                    for su in seg_updates {
                        inner.pending_seg_updates.push_back(su);
                    }
                }
                FlushPolicy::Fsync | FlushPolicy::Durable { .. } => {
                    if let Err(e) = self.meta.commit_batch_with_tails(
                        &[],
                        &seg_updates,
                        CommitDurability::Immediate,
                    ) {
                        mark_meta_failed(inner, policy_name(policy), &e);
                        return Err(e);
                    }
                }
                FlushPolicy::Plp => {
                    if let Err(e) = self.meta.commit_batch_with_tails(
                        &[],
                        &seg_updates,
                        CommitDurability::Deferred,
                    ) {
                        mark_meta_failed(inner, policy_name(policy), &e);
                        return Err(e);
                    }
                }
            }
        }

        if let Some(cur) = prev_open {
            inner.segments[cur].state = SegState::Sealed;
            inner.metrics.seals += 1;
        }
        inner.segments[next].state = SegState::Open;
        inner.segments[next].gen = next_gen;
        inner.segments[next].tail = 0;
        inner.segments[next].live_count = 0;
        inner.segments[next].live_bytes = 0;
        inner.segments[next].scrub_cursor = 0;
        inner.segments[next].scrub_cursor_id = [0u8; 16];
        inner.segments[next].unflipped_gc = false;
        inner.open_segment = Some(next);
        inner.staging.seg = next as u32;
        inner.staging.seg_base =
            self.layout.data_offset + next as u64 * self.layout.segment_size;
        inner.staging.start_offset = inner.staging.seg_base;
        inner.staging.len = 0;
        inner.staging.small_slab_base = None;
        inner.staging.small_slab_used = 0;
        Ok(())
    }

    /// Compute the staged placement for a pure-payload v6 record.
    fn plan_stage_v6(
        staging_len: usize,
        small_slab_base: Option<usize>,
        small_slab_used: usize,
        payload_len: usize,
    ) -> (usize, usize, u16, u16, Option<(usize, usize)>, usize) {
        let (write_base, extent_rel, sub_offset, flags, next_slab) =
            if payload_len < ALIGN as usize {
                if let Some(sb) = small_slab_base {
                    if small_slab_used + payload_len <= ALIGN as usize {
                        (
                            sb + small_slab_used,
                            sb,
                            small_slab_used as u16,
                            ENTRY_FLAG_PUT | ENTRY_FLAG_SMALL_PACKED,
                            Some((sb, small_slab_used + payload_len)),
                        )
                    } else {
                        let base = crate::device::align_up(staging_len as u64, ALIGN) as usize;
                        (
                            base,
                            base,
                            0u16,
                            ENTRY_FLAG_PUT | ENTRY_FLAG_SMALL_PACKED,
                            Some((base, payload_len)),
                        )
                    }
                } else {
                    let base = crate::device::align_up(staging_len as u64, ALIGN) as usize;
                    (
                        base,
                        base,
                        0u16,
                        ENTRY_FLAG_PUT | ENTRY_FLAG_SMALL_PACKED,
                        Some((base, payload_len)),
                    )
                }
            } else {
                let base = crate::device::align_up(staging_len as u64, ALIGN) as usize;
                (base, base, 0u16, ENTRY_FLAG_PUT, None)
            };
        let end_after = write_base + payload_len;
        let padded_total = crate::device::align_up(end_after as u64, ALIGN) as usize;
        (
            write_base,
            extent_rel,
            sub_offset,
            flags,
            next_slab,
            padded_total,
        )
    }

    fn stage_record(
        &self,
        inner: &mut StoreInner,
        id: &[u8; 16],
        body: BodyRef<'_>,
        seq: u64,
    ) -> io::Result<(u64, u16, u16, u32)> {
        let payload_len = body.len();
        let (write_base, extent_rel, sub_offset, flags, next_slab) = loop {
            let (wb, er, so, fl, ns, padded_total) = Self::plan_stage_v6(
                inner.staging.len,
                inner.staging.small_slab_base,
                inner.staging.small_slab_used,
                payload_len,
            );
            let seg_used = (inner.staging.start_offset - inner.staging.seg_base) as usize;
            let fits_staging = padded_total <= STAGING_CAP;
            let fits_segment = seg_used + padded_total <= self.layout.segment_size as usize;
            if fits_staging && fits_segment {
                break (wb, er, so, fl, ns);
            }
            self.close_batch_inner(inner)?;
            self.try_submit_writes(inner);
            if !fits_segment {
                self.seal_and_pick_inner(inner)?;
            }
        };
        if write_base > inner.staging.len {
            let from = inner.staging.len;
            staging_mut(inner)[from..write_base].fill(0);
        }
        let payload_crc =
            body.copy_and_crc32(&mut staging_mut(inner)[write_base..write_base + payload_len]);
        let seg_rel_extent =
            (inner.staging.start_offset - inner.staging.seg_base) as u32 + extent_rel as u32;
        let extent_abs = inner.staging.start_offset + extent_rel as u64;
        let prev_entry = inner.index.get(id).copied();
        inner.staging.entries.push(StagedEntry {
            id: *id,
            gen: seq,
            seq,
            rel_offset: seg_rel_extent,
            payload_len: payload_len as u32,
            payload_crc,
            flags,
            sub_offset,
            shard_idx: 0,
            encoding: 0,
            transform: 0,
            prev_entry,
        });
        inner.staging.len = write_base + payload_len;
        match next_slab {
            Some((sb, used)) => {
                inner.staging.small_slab_base = Some(sb);
                inner.staging.small_slab_used = used;
            }
            None => {
                inner.staging.small_slab_base = None;
                inner.staging.small_slab_used = 0;
            }
        }
        Ok((extent_abs, sub_offset, flags, payload_crc))
    }

    pub fn submit_put(&self, id: &[u8; 16], body: &[u8]) -> io::Result<u64> {
        Ok(self
            .submit_put_inner(id, BodyRef::Slice(body), true)?
            .expect("blocking submit always issues a ticket"))
    }

    pub fn submit_put_gather(
        &self,
        id: &[u8; 16],
        segments: &[bytes::Bytes],
    ) -> io::Result<u64> {
        Ok(self
            .submit_put_inner(id, BodyRef::Segments(segments), true)?
            .expect("blocking submit always issues a ticket"))
    }

    pub fn try_submit_put(&self, id: &[u8; 16], body: &[u8]) -> io::Result<Option<u64>> {
        self.submit_put_inner(id, BodyRef::Slice(body), false)
    }

    pub fn try_submit_put_gather(
        &self,
        id: &[u8; 16],
        segments: &[bytes::Bytes],
    ) -> io::Result<Option<u64>> {
        self.submit_put_inner(id, BodyRef::Segments(segments), false)
    }

    pub fn would_seal(&self, body_len: usize) -> bool {
        let inner = self.lock_inner();
        let (_, _, _, _, _, padded_total) = Self::plan_stage_v6(
            inner.staging.len,
            inner.staging.small_slab_base,
            inner.staging.small_slab_used,
            body_len,
        );
        let seg_used = (inner.staging.start_offset - inner.staging.seg_base) as usize;
        seg_used + padded_total > self.layout.segment_size as usize
    }

    fn submit_put_inner(
        &self,
        id: &[u8; 16],
        body: BodyRef<'_>,
        block: bool,
    ) -> io::Result<Option<u64>> {
        if self.read_only {
            return Err(invalid("put on read-only image"));
        }
        let payload_len = body.len();
        let min_batch = crate::device::align_up(payload_len as u64, ALIGN) as usize;
        if min_batch > STAGING_CAP {
            return Err(invalid("record larger than staging capacity"));
        }
        if min_batch > self.layout.segment_size as usize {
            return Err(invalid("record larger than a segment"));
        }
        let inner = self.lock_inner_mut();
        if let Some(ref e) = inner.meta_failed {
            return Err(clone_io_error(e));
        }
        if !inner.index.contains_key(id)
            && (inner.index.len() as u64) >= max_chunks_for_meta_len(self.layout.meta_len)
        {
            inner.metrics.enospc += 1;
            return Err(full("metadata region full: chunk capacity reached"));
        }
        if inner.writes.len() >= MAX_WRITE_BATCHES {
            if !block {
                return Ok(None);
            }
            self.drive_until(inner, |i| i.writes.len() < MAX_WRITE_BATCHES)?;
        }
        if !block {
            let (_, _, _, _, _, padded_total) = Self::plan_stage_v6(
                inner.staging.len,
                inner.staging.small_slab_base,
                inner.staging.small_slab_used,
                payload_len,
            );
            let seg_used = (inner.staging.start_offset - inner.staging.seg_base) as usize;
            if seg_used + padded_total > self.layout.segment_size as usize {
                return Ok(None);
            }
        }
        let seq = inner.seq;
        let (extent_abs, sub_offset, flags, payload_crc) =
            self.stage_record(inner, id, body, seq)?;
        let segment = inner.staging.seg;
        if let Some(old) = inner.index.get(id) {
            let (oseg, olen) = (old.segment as usize, old.len);
            inner.segments[oseg].live_bytes =
                inner.segments[oseg].live_bytes.saturating_sub(olen as u64);
            inner.segments[oseg].live_count = inner.segments[oseg].live_count.saturating_sub(1);
        }
        inner.index.insert(
            *id,
            IndexEntry {
                segment,
                offset: extent_abs,
                len: payload_len as u32,
                seq,
                gen: seq,
                payload_crc,
                flags,
                sub_offset,
                shard_idx: 0,
                encoding: 0,
                transform: 0,
            },
        );
        inner.segments[segment as usize].live_bytes += payload_len as u64;
        inner.segments[segment as usize].live_count += 1;
        inner.seq += 1;
        inner.dirty_puts += 1;
        inner.dirty_bytes += payload_len as u64;
        inner.metrics.puts += 1;
        inner.metrics.put_bytes += payload_len as u64;
        let ticket = Self::alloc_ticket(inner);
        if matches!(
            self.dev().flush_policy(),
            FlushPolicy::Fsync | FlushPolicy::Durable { .. }
        ) {
            inner.staging_tickets.push(ticket);
        } else {
            inner
                .finished
                .push_back((ticket, TicketOutcome::Put(Ok(()))));
        }
        if inner.dirty_puts >= FLUSH_PUTS || inner.dirty_bytes >= FLUSH_BYTES {
            self.close_batch_inner(inner)?;
            self.try_submit_writes(inner);
        }
        Ok(Some(ticket))
    }

    pub fn put(&self, id: &[u8; 16], body: &[u8]) -> io::Result<()> {
        let ticket = self.submit_put(id, body)?;
        self.wait_put_ticket(ticket)
    }

    pub fn put_gather(&self, id: &[u8; 16], segments: &[bytes::Bytes]) -> io::Result<()> {
        let ticket = self.submit_put_gather(id, segments)?;
        self.wait_put_ticket(ticket)
    }

    fn wait_put_ticket(&self, ticket: u64) -> io::Result<()> {
        {
            let inner = self.lock_inner_mut();
            if let Some(pos) = inner.finished.iter().position(|(t, _)| *t == ticket) {
                return match inner.finished.remove(pos).unwrap().1 {
                    TicketOutcome::Put(r) => r,
                    TicketOutcome::Get(_) => Err(invalid("ticket outcome kind mismatch")),
                };
            }
            if inner.staging_tickets.contains(&ticket) {
                self.close_batch_inner(inner)?;
                self.try_submit_writes(inner);
            }
        }
        match self.wait_ticket(ticket) {
            TicketOutcome::Put(r) => r,
            TicketOutcome::Get(_) => Err(invalid("ticket outcome kind mismatch")),
        }
    }

    fn has_inflight_io(&self, inner: &StoreInner) -> bool {
        !inner.writes.is_empty()
            || !inner.pending_reads.is_empty()
            || inner.read_tokens.iter().any(Option::is_some)
            || inner.sync_inflight.is_some()
            || self.dev().has_inflight()
    }

    fn wait_ticket(&self, ticket: u64) -> TicketOutcome {
        let inner = self.lock_inner_mut();
        let mut zero_rounds = 0u32;
        loop {
            if let Some(pos) = inner.finished.iter().position(|(t, _)| *t == ticket) {
                return inner.finished.remove(pos).unwrap().1;
            }
            match self.harvest_inner(inner, true) {
                Ok(0) => {
                    if self.has_inflight_io(inner) {
                        zero_rounds = 0;
                        continue;
                    }
                    zero_rounds += 1;
                    if zero_rounds >= 4 {
                        return TicketOutcome::Put(Err(io::Error::from(
                            io::ErrorKind::WouldBlock,
                        )));
                    }
                }
                Ok(_) => zero_rounds = 0,
                Err(e) => {
                    if let Some(pos) = inner.finished.iter().position(|(t, _)| *t == ticket) {
                        return inner.finished.remove(pos).unwrap().1;
                    }
                    return TicketOutcome::Put(Err(e));
                }
            }
        }
    }

    pub fn poll_completions(&self) -> Vec<(u64, TicketOutcome)> {
        let mut out = Vec::new();
        self.poll_completions_into(&mut out);
        out
    }

    pub fn poll_completions_into(&self, out: &mut Vec<(u64, TicketOutcome)>) {
        let inner = self.lock_inner_mut();
        let _ = self.harvest_inner(inner, false);
        out.extend(inner.finished.drain(..));
    }

    pub fn has_finished(&self) -> bool {
        !self.lock_inner().finished.is_empty()
    }

    fn staged_range(
        inner: &StoreInner,
        entry: &IndexEntry,
    ) -> Option<(Arc<AlignedBuf>, std::ops::Range<usize>)> {
        let abs_start = entry.offset + entry.sub_offset as u64;
        let in_range = |base: u64,
                        len: usize,
                        buf: &Arc<AlignedBuf>|
         -> Option<(Arc<AlignedBuf>, std::ops::Range<usize>)> {
            if abs_start >= base && abs_start - base + entry.len as u64 <= len as u64 {
                let rel = (abs_start - base) as usize;
                Some((buf.clone(), rel..rel + entry.len as usize))
            } else {
                None
            }
        };
        if let Some(b) = in_range(inner.staging.start_offset, inner.staging.len, &inner.staging.buf)
        {
            return Some(b);
        }
        for batch in &inner.writes {
            if let Some(b) = in_range(batch.offset, batch.padded, &batch.buf) {
                return Some(b);
            }
        }
        None
    }

    pub fn submit_get(&self, id: &[u8; 16]) -> u64 {
        let inner = self.lock_inner_mut();
        let ticket = Self::alloc_ticket(inner);
        let Some(entry) = inner.index.get(id).copied() else {
            inner
                .finished
                .push_back((ticket, TicketOutcome::Get(Ok(None))));
            return ticket;
        };
        inner.metrics.gets += 1;
        if let Some((buf, range)) = Self::staged_range(inner, &entry) {
            let crc_ok = if self.verify_on_read {
                crc32(&buf.as_slice()[range.clone()]) == entry.payload_crc
            } else {
                true
            };
            let checked = if crc_ok {
                Ok(bytes::Bytes::from_owner(crate::device::AlignedOwner::new(
                    buf, range,
                )))
            } else {
                Err(invalid("chunk payload checksum mismatch"))
            };
            match checked {
                Ok(payload) => {
                    inner.metrics.get_bytes += payload.len() as u64;
                    inner
                        .finished
                        .push_back((ticket, TicketOutcome::Get(Ok(Some(payload)))));
                }
                Err(e) => {
                    inner.metrics.crc_errors += 1;
                    inner
                        .finished
                        .push_back((ticket, TicketOutcome::Get(Err(e))));
                }
            }
            return ticket;
        }
        let base = entry.offset & !(ALIGN - 1);
        debug_assert_eq!(base, entry.offset, "v6 extent offset must be 4 KiB-aligned");
        let skip = entry.sub_offset as usize;
        let want = crate::device::align_up(skip as u64 + entry.len as u64, ALIGN) as usize;
        inner.pending_reads.push_back(PendingRead {
            ticket,
            id: *id,
            entry_len: entry.len,
            expected_crc: entry.payload_crc,
            skip,
            base,
            want,
            retry_buf: None,
        });
        self.try_submit_reads(inner);
        ticket
    }

    pub fn get(&self, id: &[u8; 16]) -> io::Result<Option<Vec<u8>>> {
        let ticket = self.submit_get(id);
        match self.wait_ticket(ticket) {
            TicketOutcome::Get(r) => r.map(|o| o.map(|b| b.to_vec())),
            TicketOutcome::Put(Err(e)) => Err(e),
            TicketOutcome::Put(_) => Err(invalid("ticket outcome kind mismatch")),
        }
    }

    pub fn list(&self) -> io::Result<Vec<[u8; 16]>> {
        let mut ids: Vec<[u8; 16]> = self.lock_inner().index.keys().copied().collect();
        ids.sort();
        Ok(ids)
    }

    pub fn flush_async(&self) -> io::Result<()> {
        let inner = self.lock_inner_mut();
        self.flush_async_inner(inner, true)
    }

    fn flush_async_inner(
        &self,
        inner: &mut StoreInner,
        time_close_needs_idle: bool,
    ) -> io::Result<()> {
        let (time_limit, needs_idle) = match self.dev().flush_policy() {
            FlushPolicy::Durable { commit_ms } => (Duration::from_millis(commit_ms), false),
            _ => (Duration::from_millis(1), time_close_needs_idle),
        };
        let elapsed = inner.last_flush.elapsed();
        if inner.dirty_puts >= FLUSH_PUTS
            || inner.dirty_bytes >= FLUSH_BYTES
            || (inner.dirty_puts > 0
                && elapsed >= time_limit
                && (!needs_idle || inner.writes.is_empty()))
        {
            self.close_batch_inner(inner)?;
            self.try_submit_writes(inner);
        }
        self.harvest_inner(inner, false).map(|_| ())
    }

    pub fn flush(&self) -> io::Result<()> {
        let inner = self.lock_inner_mut();
        self.flush_async_inner(inner, false)?;
        self.drive_until(inner, |i| {
            i.writes.is_empty() && i.sync_inflight.is_none()
        })
    }

    pub fn sync_all(&self) -> io::Result<()> {
        let inner = self.lock_inner_mut();
        if let Some(ref e) = inner.meta_failed {
            return Err(clone_io_error(e));
        }
        self.close_batch_inner(inner)?;
        inner.sync_forced = true;
        self.try_submit_writes(inner);
        self.drive_until(inner, |i| {
            i.writes.is_empty() && i.sync_inflight.is_none() && i.unsynced_bytes == 0
        })?;
        if let Some(ref e) = inner.meta_failed {
            return Err(clone_io_error(e));
        }
        if !self.read_only {
            let policy = self.dev().flush_policy();
            if !inner.pending_meta_ops.is_empty() || !inner.pending_seg_updates.is_empty() {
                let ops: Vec<MetaOp> = inner.pending_meta_ops.drain(..).collect();
                let seg_updates: Vec<(u32, u8, u32, u32, u32)> =
                    inner.pending_seg_updates.drain(..).collect();
                if let Err(e) = self.meta.commit_batch_with_tails(
                    &ops,
                    &seg_updates,
                    CommitDurability::Immediate,
                ) {
                    for op in ops.into_iter().rev() {
                        inner.pending_meta_ops.push_front(op);
                    }
                    for su in seg_updates.into_iter().rev() {
                        inner.pending_seg_updates.push_front(su);
                    }
                    mark_meta_failed(inner, policy_name(policy), &e);
                    return Err(e);
                }
            } else if matches!(policy, FlushPolicy::Plp) {
                if let Err(e) = self.meta.sync() {
                    mark_meta_failed(inner, policy_name(policy), &e);
                    return Err(e);
                }
            }
        }
        Ok(())
    }

    pub fn quiesced(&self) -> Result<(), String> {
        let inner = self.lock_inner();
        if !inner.writes.is_empty() {
            let queued = inner
                .writes
                .iter()
                .filter(|b| b.state == BatchState::Queued)
                .count();
            return Err(format!(
                "{} write batch(es) queued or in flight ({} queued)",
                inner.writes.len(),
                queued
            ));
        }
        if !inner.pending_reads.is_empty() {
            return Err(format!(
                "{} get read(s) queued for submission",
                inner.pending_reads.len()
            ));
        }
        let reads_in_flight = inner.read_tokens.iter().filter(|s| s.is_some()).count();
        if reads_in_flight > 0 {
            return Err(format!("{reads_in_flight} device read(s) in flight"));
        }
        if inner.sync_inflight.is_some() {
            return Err("coalesced device sync in flight".to_string());
        }
        if self.dev().has_inflight() {
            return Err("device has operations in flight or queued".to_string());
        }
        Ok(())
    }

    pub fn attach_lane(&self, source: Arc<dyn Source>) -> io::Result<()> {
        if let Err(what) = self.quiesced() {
            return Err(invalid(&format!(
                "cannot attach a lane source, store not quiesced: {what}"
            )));
        }
        self.dev_mut().attach_lane(source)
    }

    pub fn detach_lane(&self) -> io::Result<()> {
        if let Err(what) = self.quiesced() {
            return Err(invalid(&format!(
                "cannot detach the lane source, store not quiesced: {what}"
            )));
        }
        self.dev_mut().detach_lane()
    }

    pub fn write_queue_full(&self) -> bool {
        self.lock_inner().writes.len() >= MAX_WRITE_BATCHES
    }

    pub fn tickets_in_flight(&self) -> u64 {
        let inner = self.lock_inner();
        let mut n = inner.staging_tickets.len() as u64;
        for b in &inner.writes {
            n += b.tickets.len() as u64;
        }
        n += inner.pending_reads.len() as u64;
        n += inner.read_tokens.iter().flatten().count() as u64;
        n
    }

    pub fn submit_pending_now(&self) {
        self.dev().submit_pending_now();
    }

    pub fn io_enters_json(&self) -> String {
        self.dev().io_enters_json()
    }

    pub fn stats_line(&self) -> String {
        let m = self.metrics();
        let io = self.dev().io_counters();
        format!(
            "disk puts={} putMB={:.1} gets={} syncs={}({:.1}ms) seals={} enospc={} crcerr={} devw={:.1}MiB/{} devr={:.1}MiB/{} rf={}/{}",
            m.puts,
            m.put_bytes as f64 / 1e6,
            m.gets,
            m.syncs,
            m.sync_ns as f64 / 1e6,
            m.seals,
            m.enospc,
            m.crc_errors,
            io.dev_write_bytes as f64 / (1024.0 * 1024.0),
            io.dev_writes,
            io.dev_read_bytes as f64 / (1024.0 * 1024.0),
            io.dev_reads,
            self.dev().read_fixed_ops(),
            self.dev().read_fixed_fallback_ops()
        )
    }
}
