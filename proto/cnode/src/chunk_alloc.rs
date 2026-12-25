//! Zero-RPC, bulk-capable 128-bit [`ChunkId`] allocator.
//!
//! Bit layout (100% backwards-compatible with raw `u128` `ChunkId` and
//! [`crate::placement::chunk_pg`]):
//! - Bits `[127..124]` (4 bits): [`ChunkKind`]
//! - Bits `[123..108]` (16 bits): `placement_set_hint: u16` (`0` = default
//!   hash-placed across the cluster, `1..=65535` = explicit `PlacementSet`
//!   affinity hint for Tier C and `rnode` super-block packing)
//! - Bits `[107..48]` (60 bits): `instance_id: u64` (seeded from splitmix64 of
//!   wall-clock nanos, PID, and a process-wide atomic counter, or supplied
//!   deterministically via `with_instance_id`)
//! - Bits `[47..0]` (48 bits): `seq: u64` (281 trillion chunks per instance)

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::map::ChunkId;

const KIND_SHIFT: u32 = 124;
const KIND_MASK: u128 = 0xF;

const PLACEMENT_SET_SHIFT: u32 = 108;
const PLACEMENT_SET_MASK: u128 = 0xFFFF;

const INSTANCE_ID_SHIFT: u32 = 48;
/// Maximum value representable in the 60-bit `instance_id` field.
pub const INSTANCE_ID_MASK: u64 = (1u64 << 60) - 1;

/// Maximum value representable in the 48-bit `seq` field.
pub const SEQ_MASK: u64 = (1u64 << 48) - 1;

static INSTANCE_COUNTER: AtomicU64 = AtomicU64::new(1);

/// 4-bit tag identifying the creator/role of a [`ChunkId`].
#[repr(u8)]
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ChunkKind {
    /// Legacy or untagged chunk ID (bits `[127..124] == 0`).
    Legacy = 0,
    /// User filesystem data extent.
    DataExtent = 1,
    /// Cold-pack super-block created by background tiering/compaction.
    ColdPack = 2,
    /// LSM sorted-string table (SST) chunk.
    LsmSst = 3,
    /// Write-ahead log (WAL) segment chunk.
    WalSegment = 4,
    /// Temporary repair/re-encode staging chunk created by `rnode`.
    RepairStaging = 5,
}

impl ChunkKind {
    /// Decode a raw 4-bit kind value. Unknown tags map to [`ChunkKind::Legacy`].
    #[inline]
    pub const fn from_u8(v: u8) -> Self {
        match v & 0xF {
            1 => Self::DataExtent,
            2 => Self::ColdPack,
            3 => Self::LsmSst,
            4 => Self::WalSegment,
            5 => Self::RepairStaging,
            _ => Self::Legacy,
        }
    }
}

#[inline]
const fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

#[inline]
const fn encode_prefix(kind: ChunkKind, placement_set_hint: u16, instance_id: u64) -> u128 {
    (((kind as u8) as u128) << KIND_SHIFT)
        | ((placement_set_hint as u128) << PLACEMENT_SET_SHIFT)
        | (((instance_id & INSTANCE_ID_MASK) as u128) << INSTANCE_ID_SHIFT)
}

/// Seed a unique non-zero 60-bit `instance_id` using splitmix64 over
/// wall-clock nanoseconds, process ID, and a process-wide atomic counter.
///
/// Called only at allocator construction time, never on the per-chunk hot path.
fn next_instance_id() -> u64 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(1);
    let pid = std::process::id() as u64;
    let counter = INSTANCE_COUNTER.fetch_add(1, Ordering::Relaxed);
    let mixed = splitmix64(nanos ^ splitmix64(pid) ^ splitmix64(counter));
    let id = mixed & INSTANCE_ID_MASK;
    if id == 0 {
        1
    } else {
        id
    }
}

/// Encode structured fields into a 128-bit [`ChunkId`].
#[inline]
pub const fn encode_chunk_id(
    kind: ChunkKind,
    placement_set_hint: u16,
    instance_id: u64,
    seq: u64,
) -> ChunkId {
    encode_prefix(kind, placement_set_hint, instance_id) | ((seq & SEQ_MASK) as u128)
}

/// Extract the 4-bit [`ChunkKind`] from a [`ChunkId`].
#[inline]
pub const fn chunk_kind(id: ChunkId) -> ChunkKind {
    ChunkKind::from_u8(((id >> KIND_SHIFT) & KIND_MASK) as u8)
}

/// Extract the 16-bit `placement_set_hint` from a [`ChunkId`].
#[inline]
pub const fn chunk_placement_set_hint(id: ChunkId) -> u16 {
    ((id >> PLACEMENT_SET_SHIFT) & PLACEMENT_SET_MASK) as u16
}

/// Extract the 60-bit `instance_id` from a [`ChunkId`].
#[inline]
pub const fn chunk_instance_id(id: ChunkId) -> u64 {
    ((id >> INSTANCE_ID_SHIFT) as u64) & INSTANCE_ID_MASK
}

/// Extract the 48-bit monotonic `seq` from a [`ChunkId`].
#[inline]
pub const fn chunk_seq(id: ChunkId) -> u64 {
    (id as u64) & SEQ_MASK
}

/// Contiguous, O(1)-allocated batch of [`ChunkId`]s.
///
/// Iterates sequentially over the reserved sequence numbers without allocating
/// a `Vec` on the heap.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct ChunkIdRange {
    prefix: u128,
    next_seq: u64,
    remaining: u64,
}

impl ChunkIdRange {
    /// Construct a range from an already-encoded prefix, starting sequence, and count.
    #[inline]
    pub const fn new(prefix: u128, start_seq: u64, count: u64) -> Self {
        Self {
            prefix,
            next_seq: start_seq & SEQ_MASK,
            remaining: count,
        }
    }

    /// Returns `true` if no [`ChunkId`]s remain in this range.
    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.remaining == 0
    }

    /// Returns the number of [`ChunkId`]s remaining in this range.
    #[inline]
    pub const fn remaining(&self) -> u64 {
        self.remaining
    }

    /// Returns the first [`ChunkId`] in this range without advancing it.
    #[inline]
    pub const fn first(&self) -> Option<ChunkId> {
        if self.remaining == 0 {
            None
        } else {
            Some(self.prefix | ((self.next_seq & SEQ_MASK) as u128))
        }
    }

    /// Returns the last [`ChunkId`] in this range without advancing it.
    #[inline]
    pub const fn last(&self) -> Option<ChunkId> {
        if self.remaining == 0 {
            None
        } else {
            let end_seq = self.next_seq.wrapping_add(self.remaining - 1) & SEQ_MASK;
            Some(self.prefix | (end_seq as u128))
        }
    }
}

impl Iterator for ChunkIdRange {
    type Item = ChunkId;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        let seq = self.next_seq;
        self.next_seq = self.next_seq.wrapping_add(1) & SEQ_MASK;
        self.remaining -= 1;
        Some(self.prefix | (seq as u128))
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = usize::try_from(self.remaining).unwrap_or(usize::MAX);
        (len, usize::try_from(self.remaining).ok())
    }
}

impl ExactSizeIterator for ChunkIdRange {
    #[inline]
    fn len(&self) -> usize {
        usize::try_from(self.remaining).expect("ChunkIdRange length overflows usize")
    }
}

/// Single-threaded, zero-atomic [`ChunkId`] allocator.
///
/// Designed for per-lane or per-client hot paths (`FsClient`, `RepairWorker`).
#[derive(Clone, Debug)]
pub struct ChunkIdAllocator {
    kind: ChunkKind,
    placement_set_hint: u16,
    instance_id: u64,
    prefix: u128,
    next_seq: u64,
}

impl ChunkIdAllocator {
    /// Create a new allocator for `kind` with an auto-seeded unique 60-bit `instance_id`.
    pub fn new(kind: ChunkKind) -> Self {
        Self::with_instance_id(kind, next_instance_id())
    }

    /// Create a deterministic allocator with an explicit 60-bit `instance_id`.
    pub const fn with_instance_id(kind: ChunkKind, instance_id: u64) -> Self {
        let instance_id = instance_id & INSTANCE_ID_MASK;
        Self {
            kind,
            placement_set_hint: 0,
            instance_id,
            prefix: encode_prefix(kind, 0, instance_id),
            next_seq: 1,
        }
    }

    /// Builder method setting the 16-bit `placement_set_hint`.
    #[inline]
    pub const fn with_placement_set(mut self, placement_set_hint: u16) -> Self {
        self.placement_set_hint = placement_set_hint;
        self.prefix = encode_prefix(self.kind, placement_set_hint, self.instance_id);
        self
    }

    /// Update the 16-bit `placement_set_hint` for subsequent allocations.
    #[inline]
    pub fn set_placement_set(&mut self, placement_set_hint: u16) {
        self.placement_set_hint = placement_set_hint;
        self.prefix = encode_prefix(self.kind, placement_set_hint, self.instance_id);
    }

    /// Returns this allocator's [`ChunkKind`].
    #[inline]
    pub const fn kind(&self) -> ChunkKind {
        self.kind
    }

    /// Returns the currently configured `placement_set_hint`.
    #[inline]
    pub const fn placement_set_hint(&self) -> u16 {
        self.placement_set_hint
    }

    /// Returns this allocator's 60-bit `instance_id`.
    #[inline]
    pub const fn instance_id(&self) -> u64 {
        self.instance_id
    }

    /// Allocate a single [`ChunkId`] in O(1) time with zero atomics and zero heap allocation.
    #[inline]
    pub fn alloc(&mut self) -> ChunkId {
        let seq = self.next_seq;
        assert!(seq <= SEQ_MASK, "ChunkIdAllocator 48-bit sequence exhausted");
        self.next_seq = seq + 1;
        self.prefix | (seq as u128)
    }

    /// Reserve a contiguous batch of `count` [`ChunkId`]s in O(1) time (single add).
    #[inline]
    pub fn alloc_range(&mut self, count: u64) -> ChunkIdRange {
        assert!(
            count <= SEQ_MASK,
            "ChunkIdAllocator::alloc_range count {count} exceeds SEQ_MASK"
        );
        let start = self.next_seq;
        assert!(
            start
                .checked_add(count)
                .is_some_and(|end| end <= SEQ_MASK + 1),
            "ChunkIdAllocator 48-bit sequence exhausted"
        );
        self.next_seq = start + count;
        ChunkIdRange::new(self.prefix, start, count)
    }

    /// Allocate `count` [`ChunkId`]s into a caller-owned scratch `Vec`, reusing its capacity.
    pub fn alloc_bulk_into(&mut self, count: usize, out: &mut Vec<ChunkId>) {
        out.clear();
        out.reserve(count);
        out.extend(self.alloc_range(count as u64));
    }
}

/// Lock-free, thread-safe [`ChunkId`] allocator backed by a single `AtomicU64`.
///
/// Suitable for multi-threaded fast writers and parallel `rnode` worker pools.
#[derive(Debug)]
pub struct AtomicChunkIdAllocator {
    kind: ChunkKind,
    placement_set_hint: u16,
    instance_id: u64,
    prefix: u128,
    next_seq: AtomicU64,
}

impl AtomicChunkIdAllocator {
    /// Create a new atomic allocator for `kind` with an auto-seeded unique 60-bit `instance_id`.
    pub fn new(kind: ChunkKind) -> Self {
        Self::with_instance_id(kind, next_instance_id())
    }

    /// Create a deterministic atomic allocator with an explicit 60-bit `instance_id`.
    pub const fn with_instance_id(kind: ChunkKind, instance_id: u64) -> Self {
        let instance_id = instance_id & INSTANCE_ID_MASK;
        Self {
            kind,
            placement_set_hint: 0,
            instance_id,
            prefix: encode_prefix(kind, 0, instance_id),
            next_seq: AtomicU64::new(1),
        }
    }

    /// Builder method setting the 16-bit `placement_set_hint`.
    #[inline]
    pub const fn with_placement_set(mut self, placement_set_hint: u16) -> Self {
        self.placement_set_hint = placement_set_hint;
        self.prefix = encode_prefix(self.kind, placement_set_hint, self.instance_id);
        self
    }

    /// Returns this allocator's [`ChunkKind`].
    #[inline]
    pub const fn kind(&self) -> ChunkKind {
        self.kind
    }

    /// Returns the currently configured `placement_set_hint`.
    #[inline]
    pub const fn placement_set_hint(&self) -> u16 {
        self.placement_set_hint
    }

    /// Returns this allocator's 60-bit `instance_id`.
    #[inline]
    pub const fn instance_id(&self) -> u64 {
        self.instance_id
    }

    /// Allocate a single [`ChunkId`] using a single relaxed `fetch_add`.
    #[inline]
    pub fn alloc(&self) -> ChunkId {
        let seq = self.next_seq.fetch_add(1, Ordering::Relaxed);
        assert!(
            seq <= SEQ_MASK,
            "AtomicChunkIdAllocator 48-bit sequence exhausted"
        );
        self.prefix | (seq as u128)
    }

    /// Reserve a contiguous batch of `count` [`ChunkId`]s using a single relaxed `fetch_add`.
    #[inline]
    pub fn alloc_range(&self, count: u64) -> ChunkIdRange {
        assert!(
            count <= SEQ_MASK,
            "AtomicChunkIdAllocator::alloc_range count {count} exceeds SEQ_MASK"
        );
        let start = self.next_seq.fetch_add(count, Ordering::Relaxed);
        assert!(
            start
                .checked_add(count)
                .is_some_and(|end| end <= SEQ_MASK + 1),
            "AtomicChunkIdAllocator 48-bit sequence exhausted"
        );
        ChunkIdRange::new(self.prefix, start, count)
    }

    /// Allocate `count` [`ChunkId`]s into a caller-owned scratch `Vec`, reusing its capacity.
    pub fn alloc_bulk_into(&self, count: usize, out: &mut Vec<ChunkId>) {
        out.clear();
        out.reserve(count);
        out.extend(self.alloc_range(count as u64));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::placement::chunk_pg;
    use std::collections::HashSet;
    use std::sync::Arc;
    use std::thread;

    #[test]
    fn bit_layout_roundtrip_all_kinds() {
        let kinds = [
            ChunkKind::Legacy,
            ChunkKind::DataExtent,
            ChunkKind::ColdPack,
            ChunkKind::LsmSst,
            ChunkKind::WalSegment,
            ChunkKind::RepairStaging,
        ];
        for (i, &kind) in kinds.iter().enumerate() {
            let hint = (i as u16) * 11_111;
            let inst = 0x0ABC_DEF0_1234_5678 ^ ((i as u64) << 20);
            let seq = 0x0000_FEDC_BA98_7654 ^ (i as u64);
            let id = encode_chunk_id(kind, hint, inst, seq);
            assert_eq!(chunk_kind(id), kind);
            assert_eq!(chunk_placement_set_hint(id), hint);
            assert_eq!(chunk_instance_id(id), inst & INSTANCE_ID_MASK);
            assert_eq!(chunk_seq(id), seq & SEQ_MASK);
        }

        // Legacy raw IDs with upper bits zero decode cleanly.
        assert_eq!(chunk_kind(42), ChunkKind::Legacy);
        assert_eq!(chunk_placement_set_hint(42), 0);
        assert_eq!(chunk_instance_id(42), 0);
        assert_eq!(chunk_seq(42), 42);

        // Max field values do not bleed across boundaries.
        let max_id = encode_chunk_id(
            ChunkKind::RepairStaging,
            u16::MAX,
            u64::MAX,
            u64::MAX,
        );
        assert_eq!(chunk_kind(max_id), ChunkKind::RepairStaging);
        assert_eq!(chunk_placement_set_hint(max_id), u16::MAX);
        assert_eq!(chunk_instance_id(max_id), INSTANCE_ID_MASK);
        assert_eq!(chunk_seq(max_id), SEQ_MASK);
    }

    #[test]
    fn uniqueness_across_allocators() {
        let mut seen = HashSet::new();
        let mut instances = HashSet::new();
        for _ in 0..32 {
            let mut alloc = ChunkIdAllocator::new(ChunkKind::DataExtent);
            assert!(
                instances.insert(alloc.instance_id()),
                "auto-seeded instance_id must be unique"
            );
            assert_ne!(alloc.instance_id(), 0);
            for _ in 0..64 {
                assert!(seen.insert(alloc.alloc()));
            }
        }
    }

    #[test]
    fn alloc_range_bulk_and_exact_size() {
        const N: u64 = 100_000;
        let mut alloc =
            ChunkIdAllocator::with_instance_id(ChunkKind::ColdPack, 0x1234).with_placement_set(7);
        let range = alloc.alloc_range(N);
        assert_eq!(range.len(), N as usize);
        assert!(!range.is_empty());
        assert_eq!(
            range.first(),
            Some(encode_chunk_id(ChunkKind::ColdPack, 7, 0x1234, 1))
        );
        assert_eq!(
            range.last(),
            Some(encode_chunk_id(ChunkKind::ColdPack, 7, 0x1234, N))
        );

        let mut prev_seq = 0u64;
        let mut count = 0u64;
        for id in range {
            assert_eq!(chunk_kind(id), ChunkKind::ColdPack);
            assert_eq!(chunk_placement_set_hint(id), 7);
            assert_eq!(chunk_instance_id(id), 0x1234);
            let seq = chunk_seq(id);
            assert_eq!(seq, prev_seq + 1);
            prev_seq = seq;
            count += 1;
        }
        assert_eq!(count, N);

        let next = alloc.alloc();
        assert_eq!(chunk_seq(next), N + 1);
        assert_eq!(chunk_placement_set_hint(next), 7);
    }

    #[test]
    fn alloc_bulk_into_reuses_scratch_buffer() {
        let mut alloc = ChunkIdAllocator::with_instance_id(ChunkKind::LsmSst, 99);
        let mut buf = Vec::with_capacity(256);
        let initial_ptr = buf.as_ptr();
        let initial_cap = buf.capacity();

        alloc.alloc_bulk_into(128, &mut buf);
        assert_eq!(buf.len(), 128);
        assert_eq!(buf.as_ptr(), initial_ptr);
        assert_eq!(buf.capacity(), initial_cap);
        assert_eq!(chunk_seq(buf[0]), 1);
        assert_eq!(chunk_seq(buf[127]), 128);

        alloc.alloc_bulk_into(64, &mut buf);
        assert_eq!(buf.len(), 64);
        assert_eq!(buf.as_ptr(), initial_ptr);
        assert_eq!(buf.capacity(), initial_cap);
        assert_eq!(chunk_seq(buf[0]), 129);
        assert_eq!(chunk_seq(buf[63]), 192);
    }

    #[test]
    fn set_placement_set_updates_subsequent_ids() {
        let mut alloc = ChunkIdAllocator::with_instance_id(ChunkKind::WalSegment, 5);
        let a = alloc.alloc();
        assert_eq!(chunk_placement_set_hint(a), 0);
        alloc.set_placement_set(42);
        let b = alloc.alloc();
        assert_eq!(chunk_placement_set_hint(b), 42);
        assert_eq!(chunk_kind(b), ChunkKind::WalSegment);
        assert_eq!(chunk_instance_id(b), 5);
        assert_eq!(chunk_seq(b), 2);
    }

    #[test]
    fn atomic_allocator_multithreaded_uniqueness() {
        let alloc = Arc::new(AtomicChunkIdAllocator::new(ChunkKind::RepairStaging).with_placement_set(3));
        const THREADS: usize = 8;
        const PER_THREAD_SINGLES: usize = 2_000;
        const PER_THREAD_RANGE: u64 = 2_000;

        let handles: Vec<_> = (0..THREADS)
            .map(|_| {
                let a = Arc::clone(&alloc);
                thread::spawn(move || {
                    let mut ids = Vec::with_capacity(PER_THREAD_SINGLES + PER_THREAD_RANGE as usize);
                    for _ in 0..PER_THREAD_SINGLES {
                        ids.push(a.alloc());
                    }
                    ids.extend(a.alloc_range(PER_THREAD_RANGE));
                    ids
                })
            })
            .collect();

        let mut seen = HashSet::new();
        for h in handles {
            for id in h.join().unwrap() {
                assert_eq!(chunk_kind(id), ChunkKind::RepairStaging);
                assert_eq!(chunk_placement_set_hint(id), 3);
                assert_eq!(chunk_instance_id(id), alloc.instance_id());
                assert!(seen.insert(id), "duplicate ChunkId {id:#x}");
            }
        }
        assert_eq!(
            seen.len(),
            THREADS * (PER_THREAD_SINGLES + PER_THREAD_RANGE as usize)
        );
    }

    #[test]
    fn uniform_pg_distribution() {
        const PG_COUNT: u64 = 64;
        const SAMPLES: usize = 64_000;
        let mut alloc = ChunkIdAllocator::with_instance_id(ChunkKind::DataExtent, 0xDEAD_BEEF);
        let mut buckets = [0usize; PG_COUNT as usize];
        for id in alloc.alloc_range(SAMPLES as u64) {
            buckets[chunk_pg(id, PG_COUNT) as usize] += 1;
        }
        let expected = (SAMPLES as f64) / (PG_COUNT as f64);
        for (pg, &count) in buckets.iter().enumerate() {
            let ratio = (count as f64) / expected;
            assert!(
                (0.8..=1.2).contains(&ratio),
                "PG {pg} bucket severely skewed: count={count}, expected={expected:.1}"
            );
        }
    }
}
