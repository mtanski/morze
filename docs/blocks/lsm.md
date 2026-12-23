# `blocks/lsm` Design

`morze-lsm` is a sans-IO LSM-tree storage engine (`#![deny(unsafe_code)]`, with localized single-lane `UnsafeCell` inside `LaneBlockCache`) layered over immutable object chunks and manifest CAS commits.

## 1. Crate layout

- `src/lib.rs`: `LsmConfig`, `LsmError`, `LsmGet`, `LsmScan`, and `LsmEngine` core state, MemTable management, L0 flush building, point lookups, and manifest replacement.
- `src/compaction.rs`: `CompactionJob`, `CompactionResult`, compaction planning, zero-copy streaming k-way merge (`build_compaction`, `build_compaction_with_alloc`, `build_compaction_cf`, `build_compaction_cf_with_alloc`), and commit/apply helpers with release-mode `chunk_id` uniqueness assertions.
- `src/scan.rs`: `scan_prefix` state machine and `O(log limit)` tail-pruning merge helpers.
- `src/cursor.rs`: bidirectional `LsmCursor` checking L0 SSTs individually (newest-first) and using `partition_point` binary search on each disjoint sorted `L1+` level.
- `src/cache.rs`: `GenericBlockCache<K>` (`BlockCache`, `SharedBlockCache`, `LaneBlockCache`) as a thin dual-limit wrapper over `morze_cache::S3FifoCache`, plus level-aware `ByteMetaCache<V>`.
- `src/bloom.rs`: double-hashing `BloomFilter` backed by SIMD-accelerated `xxhash_rust::xxh3::xxh3_128`.
- `src/sstable.rs` and `src/sstable_builder.rs`: `MZST` v2 SSTable data blocks, index blocks, footer, and zero-copy `SstBuilder::add_borrowed`.
- `src/manifest.rs`: compact binary `MZMF` v2 manifest encoding and range-clamped splitting.
- `src/codec.rs`: bounded allocation and length-prefix helpers.

## 2. On-disk `MZST` v2 SSTable format

Each SSTable is an immutable byte image stored in a single chunk:

```text
+--------------------+--------------------+-----+------------+-------------+--------------+
| Data Block 0       | Data Block 1       | ... | Index Block| Bloom Filter| Footer (64B) |
| (prefix-delta+CRC) | (prefix-delta+CRC) |     | (+ CRC32)  | (raw bits)  | MZST + CRC32 |
+--------------------+--------------------+-----+------------+-------------+--------------+
```

- **Data block (`SstBlock`):** prefix-delta key encoding with unsigned LEB128 varints and restart points every 16 entries, framed with `[codec: u8][uncomp_len: u32 LE]` and a 4-byte `crc32fast` trailer.
- **Index block (`SstIndex`):** shortest-separator keys mapped to `(offset: u64 LE, len: u32 LE)`, framed with codec header and CRC32 trailer.
- **Bloom filter (`BloomFilter`):** double-hashing bitset derived from `xxh3_128` (`h1 = h as u64`, `h2 = ((h >> 64) as u64) | 1`), sized by `bits_per_key` (default 10 bits/key, ~1% false positive rate).
- **Footer (`SstFooter`, 64 bytes fixed):**
  - `[0..4]`: magic `b"MZST"`
  - `[4..6]`: version (`u16 LE`, currently `2`)
  - `[8..16]`: `index_off: u64 LE`
  - `[16..20]`: `index_len: u32 LE`
  - `[20..24]`: `bloom_len: u32 LE`
  - `[24..32]`: `bloom_off: u64 LE`
  - `[32..40]`: `num_entries: u64 LE`
  - `[40..44]`: `num_blocks: u32 LE`
  - `[60..64]`: `crc32: u32 LE` over bytes `[0..60]`

## 3. Caching and compression

- `GenericBlockCache<K>` wraps `morze_cache::S3FifoCache<K, Arc<SstBlock>>` using `insert_without_evict` and `evict_one_unprotected` to enforce dual `(max_blocks, max_bytes)` limits.
- When `max_blocks == 0`, inserts are no-ops.
- If a single block exceeds `max_bytes`, prior entries are evicted and the oversized block is retained as the sole cached entry so cursors waiting on `NeedBlock` make forward progress.
- `LaneBlockCache` enables lock-free single-lane sharing across shards with a non-atomic re-entrancy guard.
- Block compression supports `CompressionCodec::None` (`0`), `CompressionCodec::Lz4` (`1`), and `CompressionCodec::Zstd` (`2`, selectable for L2+ via `LsmConfig::l2_compression`). Non-shrinking blocks fall back to `None`.

## 4. Manifest (`MZMF` v2) and compaction

- `LsmManifest` is encoded as a compact binary `MZMF` frame (version `2`) with a CRC32 trailer.
- Compaction is split into a pure build phase (`pick_compaction*` + `build_compaction*`) and a post-CAS commit phase (`apply_compaction` / `commit_compaction*`).
  - `build_compaction` and `build_compaction_cf` borrow input slices (`&[S]` where `S: AsRef<[u8]>`) with zero input buffer copies and write entries via `SstBuilder::add_borrowed` to avoid cloning keys and values.
  - `build_compaction_with_alloc` and `build_compaction_cf_with_alloc` accept a caller-supplied chunk ID allocator; `build_compaction` allocates sequential `output_chunk_id.checked_add(idx as u128)`.
  - Both `build_compaction_cf_with_alloc` and `apply_compaction` enforce release-mode `assert!` that all output `chunk_id`s are pairwise distinct and do not collide with any remaining live SST in the manifest.

## 5. Formal model

`models/lsm.qnt` models manifest CAS commits, monotonic WAL tail trimming, atomic compaction cutover, and safe GC of obsolete SSTable chunks with invariants `LiveSstsExist`, `WalTrimSafe`, `CheckpointBoundedByWal`, `GcDisjointFromLive`, and `CommittedLsnMonotonic`.
