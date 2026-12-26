# `blocks/lsm` Design

`morze-lsm` is a sans-IO LSM-tree storage engine (`#![forbid(unsafe_code)]`) layered over immutable `snode` chunks and `cnode` manifest CAS commits. `lfsnode::lsm_store::LsmMetadataStore` integrates `LsmEngine` with `ShardStore`, `CoordClient`, and a framed `MLWL` memtable WAL, wired into `LfsServer` with `open_with_wal`, `*_with_store` fault-in, and `rtrb` background compaction.

## 1. On-disk `MZST` SSTable format

Each SSTable is an immutable byte image stored in a single `snode` chunk:

```text
+--------------------+--------------------+-----+------------+-------------+--------------+
| Data Block 0       | Data Block 1       | ... | Index Block| Bloom Filter| Footer (64B) |
| (sorted KV + CRC32)| (sorted KV + CRC32)|     | (+ CRC32)  | (raw bits)  | MZST + CRC32 |
+--------------------+--------------------+-----+------------+-------------+--------------+
```

- **Data block (`SstBlock`):** `entry_count: u32 LE`, followed by sorted `(kind: u8, key_len: u32 LE, val_len: u32 LE, key, val)` entries (`kind = 0` tombstone, `kind = 1` put), trailed by a 4-byte `crc32fast` checksum.
- **Index block (`SstIndex`):** `count` entries of `(key_len: u32 LE, last_key, offset: u64 LE, len: u32 LE)`, trailed by a 4-byte CRC32 checksum.
- **Bloom filter (`BloomFilter`):** double-hashing bitset sized by `bits_per_key` (default 10 bits/key, ~1% false positive rate).
- **Footer (`SstFooter`, 64 bytes fixed):**
  - `[0..4]`: magic `b"MZST"`
  - `[4..6]`: version (`u16 LE`, currently `1`)
  - `[8..16]`: `index_off: u64 LE`
  - `[16..20]`: `index_len: u32 LE`
  - `[20..24]`: `bloom_len: u32 LE`
  - `[24..32]`: `bloom_off: u64 LE`
  - `[32..40]`: `num_entries: u64 LE`
  - `[40..44]`: `num_blocks: u32 LE`
  - `[60..64]`: `crc32: u32 LE` over bytes `[0..60]`

## 2. Manifest (`MZMF`) and compaction

- `LsmManifest` is encoded as a compact binary `MZMF` frame (version `1`) with a CRC32 trailer and persisted in `cnode` KV at `fs/lsm_manifests/{shard_id}` (with read fallback from legacy `fs/shards/{shard_id}/lsm_manifest`).
- Reads (`LsmEngine::get` and `LsmEngine::scan_prefix`) are sans-IO state machines returning `NeedMeta` or `NeedBlock` for cold SST regions; `LsmMetadataStore` drives them via `ShardStore::get_range_protected` into a bounded S3-FIFO `BlockCache` (and `LaneBlockCache` enables single-lane cross-shard sharing with zero `unsafe`). Oversized single blocks larger than `max_bytes` evict existing entries and remain temporarily as the sole cached entry so cursors make forward progress.
- Block compression supports `CompressionCodec::None` (`0`), `CompressionCodec::Lz4` (`1`), and optional `CompressionCodec::Zstd` (`2`, behind Cargo feature `zstd`, selectable for L2+ via `LsmConfig::l2_compression`). Non-shrinking blocks fall back to `None`; without feature `zstd`, encoding `Zstd` falls back to LZ4 and decoding tag `2` returns `InvalidEncoding`.
- Compaction is split into a pure build phase (`pick_compaction` + `build_compaction`) and a post-CAS commit phase (`commit_compaction`).
  - `build_compaction` never mutates `manifest`, caches, or the active memtable.
  - Each output SST gets its own unique `chunk_id`.
  - Speculative output SST chunks are deleted only on explicit CAS rejection (`StaleLease` / `TxnFailed`), never on ambiguous transport timeouts.
  - Obsolete input SST chunks are deleted only after the new manifest CAS succeeds.

## 3. Memtable WAL (`MLWL`) and chunk ID windows

`LsmMetadataStore` provides durable mutation methods (`put_raw_durable`, `delete_raw_durable`, `put_inode_durable`, `delete_inode_durable`, `put_dirent_durable`, `delete_dirent_durable`) backed by a framed binary WAL in `config.meta_pool_id` using `config.wal_protection`.

- **Control-plane pointer:** `fs/lsm_wal/{shard_id}` (with legacy fallback from `fs/shards/{shard_id}/lsm_wal`) in `cnode` KV stores packed Cap'n Proto `LsmWalState { chunk_id, seq }`, updated via `KvTxn` fenced on `LeaseEpochEq`.
- **Record format:** `[magic: 4B b"MLWL"][kind: 1B (1=Put, 2=Delete)][key_len: u32 LE][val_len: u32 LE][key][val][crc32: u32 LE]`.
- **Recovery (`open_with_wal` / `replay_active_wal`):** reads the active WAL chunk and replays valid CRC-checked records into the active memtable. A partial trailing frame (torn tail at EOF) is ignored; a corrupt magic, unknown kind, non-zero delete value length, or CRC mismatch in a middle record fails with `FsError::Corrupt`.
- **Rotation on flush:** after a flush's manifest CAS commits, `flush` CAS-updates `fs/lsm_wal/{shard_id}` to `seq + 1` (clearing the in-memory WAL buffer) and best-effort deletes the superseded WAL chunk.
- **Note on chunk writes:** because `ShardStore` does not yet expose `append_chunk_protected`, `LsmMetadataStore` currently writes the bounded active WAL buffer via `put_chunk_protected` so `wal_protection` is strictly enforced on every durable mutation.
- **Bounded per-shard chunk ID windows (40-bit shard slice):**
  - Log chunks: `0x0000_0000_0000 .. 0x003F_FFFF_FFFF`
  - LSM WAL chunks: `(shard_id << 40) | 0x0040_0000_0000` (`seq < 2^38`)
  - LSM SST chunks: `(shard_id << 40) | 0x0080_0000_0000` (`sst_id < 2^39`)
  - `chunk_id_for_sst` and `chunk_id_for_wal` use checked arithmetic and reject out-of-window IDs with `FsError::InvalidState` so IDs can never wrap into an adjacent shard.

## 4. `fsck` verification

`lfsnode::fsck::check_lsm_manifest` verifies:
- non-empty levels, unique `sst_id < next_sst_id`, `min_key <= max_key`, non-overlapping keys in `L1+`,
- checked bounds for `footer_off`, `index_off`/`index_len`, and `bloom_off`/`bloom_len` (within `size_bytes` and not overlapping `footer_off`),
- chunk presence and length via `chunk_len_protected`,
- `MZST` footer magic/version/CRC and index/bloom range consistency against manifest metadata via `get_range_protected` + `SstFooter::decode`,
- index block CRC and encoding via `SstIndex::decode`.

`check_cluster` additionally protects:
- Layer-2 log segment chunks referenced by `fs/wal_manifests/{shard_id}` / `fs/logs/{log_name}` manifests (`morze_log::model::LogManifest`, Cap'n Proto encoded), reporting `FsckIssue::ReplayFailed` on malformed manifests,
- active LSM WAL chunks referenced by `fs/lsm_wal/{shard_id}` (with legacy fallback from `fs/shards/{shard_id}/lsm_wal`),
- and flags any unreferenced chunk in `meta_pool_id` (including orphan SST chunks inside a shard's reserved SST ID window) as `FsckIssue::LeakedMetaChunk`.

## 5. Formal model

`models/lsm.qnt` models `cnode` manifest CAS commits, monotonic WAL tail trimming, atomic compaction cutover, and safe GC of obsolete SSTable chunks with invariants `LiveSstsExist`, `WalTrimSafe`, `CheckpointBoundedByWal`, `GcDisjointFromLive`, and `CommittedLsnMonotonic`.
