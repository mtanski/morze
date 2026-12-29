# Sans-IO LSM Storage Engine (`morze-lsm`)

`blocks/lsm` is a pure-Rust, sans-IO LSM-tree engine (`#![deny(unsafe_code)]`,
with localized single-lane `UnsafeCell` inside `LaneBlockCache`) layered over
immutable object chunks and manifest CAS commits.

## 1. When to use

- Building a disaggregated key-value or database engine (`dbnode`) whose SSTables
  live in immutable `snode` chunks and whose manifests commit via `cnode` CAS.
- Driving lookups, range scans, flushes, and compactions from stackful fibers
  without blocking threads on disk or network I/O.

## 2. Why This (and Not X)

- **Sans-IO LSM over LFS/object chunks vs local-disk LSM (RocksDB):** Local-disk
  engines own POSIX file handles, background compaction threads, and mutexes,
  tying compute to one node's SSD. Returning `NeedMeta` / `NeedBlock` fetch
  descriptors lets Morze run reads asynchronously over `io_uring`/RDMA, tier
  `L0-L1` onto NVMe pools and `L2+` onto cold EC/ULRC pools, and split/move
  manifests cleanly via CAS.
- **Two-phase compaction (build -> CAS -> commit) vs in-place manifest edits:**
  Output SSTables are written and verified before manifest cutover, so failed
  compactions never corrupt live data.
- **S3-FIFO block cache with dual `(max_blocks, max_bytes)` limits:** Keeps
  scans from evicting hot index/data blocks while bounding memory tightly.

## 3. Core concepts

- **Modules (`blocks/lsm/src/`)**:
  - `lib.rs`: `LsmConfig`, `LsmEngine`, MemTable/frozen queue, L0 flush,
    `get` / `get_cf` state machine (`LsmGet::{Hit, NeedMeta, NeedBlock}`).
  - `compaction.rs`: `pick_compaction*`, streaming zero-copy
    `build_compaction*` (`add_borrowed`), and `apply_compaction` /
    `commit_compaction*`.
  - `cursor.rs` and `scan.rs`: bidirectional `LsmCursor` (L0 newest-first +
    binary search on disjoint `L1+` levels) and `scan_prefix`.
  - `sstable.rs` and `sstable_builder.rs`: `MZST` v2 SSTable data blocks,
    shortest-separator index, and 64-byte footer.
  - `bloom.rs`: double-hashing `BloomFilter` using `xxhash_rust::xxh3::xxh3_128`.
  - `cache.rs`: `GenericBlockCache<K>` (`BlockCache`, `SharedBlockCache`,
    `LaneBlockCache`) over `morze_cache::S3FifoCache`, plus `ByteMetaCache<V>`.
  - `manifest.rs`: compact binary `MZMF` v2 manifest with range-clamped splitting.
- **`MZST` v2 SSTable layout**:

  ```text
  [Data Block 0 (prefix-delta + codec + CRC32)] ... [Index Block + CRC32][Bloom][Footer 64B]
  ```

  - Data blocks use prefix-delta keys, LEB128 varints, restart points every 16
    entries, optional `Lz4` (`1`) or `Zstd` (`2`, selectable for `L2+` via
    `LsmConfig::l2_compression`), and a 4-byte `crc32fast` trailer. Non-shrinking
    blocks fall back to `CompressionCodec::None` (`0`).
  - Footer (`64B`) carries magic `b"MZST"`, `version = 2`, index/bloom offsets
    and lengths, `num_entries`, `num_blocks`, and CRC32 over `[0..60]`.
- **Formal model**: `models/lsm.qnt` verifies `LiveSstsExist`, `WalTrimSafe`,
  `CheckpointBoundedByWal`, `GcDisjointFromLive`, and `CommittedLsnMonotonic`.

## 4. Minimal Rust example

```rust
use morze_lsm::{LsmConfig, LsmEngine, LsmGet};

let mut lsm = LsmEngine::new(LsmConfig::default());
lsm.put(b"user:1".to_vec(), b"alice".to_vec(), 1);

// Served directly from the active MemTable (no I/O needed).
assert_eq!(lsm.get(b"user:1"), LsmGet::Hit(Some(b"alice".to_vec())));

// Freeze and build an immutable L0 SSTable byte image.
lsm.freeze_memtable();
let (meta, sst_bytes) = lsm.build_l0_sst(100).expect("frozen memtable non-empty");
// Caller writes `sst_bytes` to chunk 100 and commits the manifest via CAS first:
let _new_manifest = lsm.commit_flush(meta, 1);

// Cold reads return NeedMeta / NeedBlock; caller fetches and calls
// `on_meta_loaded` / `on_block_loaded`, then retries `get`.
match lsm.get(b"user:1") {
    LsmGet::Hit(val) => assert_eq!(val.as_deref(), Some(&b"alice"[..])),
    LsmGet::NeedMeta { .. } | LsmGet::NeedBlock { .. } => {
        let _ = sst_bytes;
    }
}
```

## 5. Key invariants & limits

- **Manifest bounds (`blocks/lsm/src/manifest.rs`):** `MANIFEST_MAGIC = b"MZMF"`,
  `MANIFEST_VERSION = 2`, `MAX_KEY_BYTES = 64 KiB`, `MAX_CFS = 1024`,
  `MAX_LEVELS = 64`, `MAX_SSTS_PER_LEVEL = 65_536`.
- **Chunk ID uniqueness:** `build_compaction_cf_with_alloc` and
  `apply_compaction` enforce release-mode `assert!` that all output `chunk_id`s
  are pairwise distinct and do not collide with any live SST in the manifest.
- **Oversized single block progress:** When `max_blocks > 0` and a single block
  exceeds `max_bytes`, `GenericBlockCache` evicts prior entries and keeps that
  one block so cursors waiting on `NeedBlock` always make forward progress.
- **GC safety:** Obsolete SST chunks are returned only after commit and must be
  deleted only after the new manifest CAS succeeds.
