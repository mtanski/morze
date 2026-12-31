# Sans-IO LSM Storage Engine (`morze-lsm`)

`blocks/lsm` is a pure-Rust, sans-IO LSM-tree engine (`#![deny(unsafe_code)]`,
with localized single-lane `UnsafeCell` inside `LaneBlockCache`) layered over
immutable object chunks and manifest CAS commits.

## Description

`morze-lsm` serves disaggregated key-value and database engines (such as
`dbnode`) whose SSTables are stored in immutable `snode` chunks and whose
manifests commit via `cnode` CAS. Because the engine owns no POSIX file
handles or background threads, it returns `NeedMeta` and `NeedBlock`
descriptors instead of blocking. Callers drive lookups, range scans, flushes,
and compactions from stackful fibers or asynchronous runtimes over `io_uring`
or RDMA, place `L0` and `L1` onto NVMe pools and `L2+` onto EC or ULRC pools,
and split manifests via CAS.

Compactions construct output SSTables before manifest cutover so that failed
runs do not corrupt live state.

### Modules (`blocks/lsm/src/`)

- `lib.rs`: `LsmConfig`, `LsmEngine`, MemTable and frozen queue, L0 flush, and
  the `get` and `get_cf` state machine (`LsmGet::{Hit, NeedMeta, NeedBlock}`).
- `compaction.rs`: `pick_compaction*`, streaming `build_compaction*` (using
  borrowed slices via `add_borrowed`), and `apply_compaction` /
  `commit_compaction*`.
- `cursor.rs` and `scan.rs`: bidirectional `LsmCursor` (scanning L0 newest
  first and binary-searching disjoint `L1+` levels) and `scan_prefix`.
- `column_codec.rs`: strict `ColumnType` (`Int64`, `Float64`, `Text`, `Blob`),
  `TableSchema`, `RowCodec`, 3-mode `POPCNT` dense-packed null bitmaps, and
  typed column encoders (`Rle`, `DeltaForBitpack`, `Dict`, `PrefixDelta`,
  `Raw`).
- `sstable.rs` and `sstable_builder.rs`: `MZST` v3 PAX SSTable data blocks
  (`RawKv` and `ColumnarPax`), shortest-separator index with embedded
  `TableSchema`s, and 64-byte footer.
- `bloom.rs`: double-hashing `BloomFilter` using `xxhash_rust::xxh3::xxh3_128`.
- `cache.rs`: `GenericBlockCache<K>` (`BlockCache`, `SharedBlockCache`, and
  `LaneBlockCache`) backed by `morze_cache::S3FifoCache` with dual
  `(max_blocks, max_bytes)` limits, plus `ByteMetaCache<V>`.
- `manifest.rs`: compact binary `MZMF` v2 manifest with range-clamped splitting.

### `MZST` v3 SSTable Layout

```text
[Data Block 0 (keys + tombstones + RawKv/ColumnarPax + codec + CRC32)] ... [Index + Schemas + CRC32][Bloom + CRC32][Footer 64B]
```

Data blocks target `32 KiB` (`DEFAULT_BLOCK_SIZE = 32 * 1024`) and cap at
`256` rows (`MAX_BLOCK_ROWS = 256`). Each block carries prefix-delta keys with
LEB128 varints and restart points every 16 entries, a 3-mode tombstone bitmap,
optional `Lz4` (`1`) or `Zstd` (`2`, selectable for `L2+` via
`LsmConfig::l2_compression`), and a 4-byte `crc32fast` trailer. Blocks that do
not shrink under compression fall back to `CompressionCodec::None` (`0`).

- `BlockKind::RawKv` (`0`): single dense-packed `Blob` column (`Dict`,
  `PrefixDelta`, or `Raw`). Decoded flat without per-row heap allocations and
  without retaining the redundant raw `value_section` in cache.
- `BlockKind::ColumnarPax` (`1`): RLE-encoded `table_id` stream, per-table
  column directory (`[col_len: u32 LE]`), and typed column streams. Readers
  resolve schemas from `SstIndex::schemas()` first so `ALTER TABLE ADD COLUMN`
  remains readable on older SSTs, decode matching rows lazily on `get_into_buf`,
  and skip unprojected columns via `SstBlock::get_projected`.

The 64-byte footer contains magic `b"MZST"`, `version = 3` (older versions are
rejected with `SstError::UnsupportedVersion`), index and bloom offsets and
lengths, `num_entries`, `num_blocks`, and a CRC32 over `[0..60]`.

### Formal Model

`models/lsm.qnt` verifies `LiveSstsExist`, `WalTrimSafe`,
`CheckpointBoundedByWal`, `GcDisjointFromLive`, and `CommittedLsnMonotonic`.

## Examples

```rust
use morze_lsm::{LsmConfig, LsmEngine, LsmGet};

let mut lsm = LsmEngine::new(LsmConfig::default());
lsm.put(b"user:1".to_vec(), b"alice".to_vec(), 1);

// Served directly from the active MemTable (no I/O needed).
assert_eq!(lsm.get(b"user:1"), LsmGet::Hit(Some(b"alice".to_vec())));

// Freeze and build an immutable L0 SSTable byte image.
lsm.freeze_memtable();
let (meta, sst_bytes) = lsm.build_l0_sst(100).expect("frozen memtable nonempty");
// Caller writes `sst_bytes` to chunk 100 and commits the manifest via CAS first:
let _new_manifest = lsm.commit_flush(meta, 1);

// Cold reads return NeedMeta or NeedBlock; caller fetches and calls
// `on_meta_loaded` or `on_block_loaded`, then retries `get`.
match lsm.get(b"user:1") {
    LsmGet::Hit(val) => assert_eq!(val.as_deref(), Some(&b"alice"[..])),
    LsmGet::NeedMeta { .. } | LsmGet::NeedBlock { .. } => {
        let _ = sst_bytes;
    }
}
```

## Notes

- **Manifest bounds (`blocks/lsm/src/manifest.rs`):**
  `MANIFEST_MAGIC = b"MZMF"`, `MANIFEST_VERSION = 2`,
  `MAX_KEY_BYTES = 64 KiB`, `MAX_CFS = 1024`, `MAX_LEVELS = 64`, and
  `MAX_SSTS_PER_LEVEL = 65_536`.
- **Chunk ID uniqueness:** `build_compaction_cf_with_alloc` and
  `apply_compaction` enforce release-mode `assert!` checks ensuring that all
  output `chunk_id` values are pairwise distinct and do not collide with any
  live SST in the manifest.
- **Oversized single-block progress:** When `max_blocks > 0` and a single block
  exceeds `max_bytes`, `GenericBlockCache` evicts prior entries and retains
  that one block so that cursors waiting on `NeedBlock` make forward progress.
- **Garbage collection safety:** Obsolete SST chunks are returned only after
  commit and must be deleted only after the new manifest CAS succeeds.

## See Also

[shared-blocks.md](shared-blocks.md), [cache.md](cache.md), [log.md](log.md),
[mdb.md](mdb.md)
