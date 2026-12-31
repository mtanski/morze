# morzedb Storage Format

`morzedb` stores durable state in `cnode` (32-byte fenced pointers and leases)
and `lfs` (immutable SSTables, WAL segments, manifests, and `ShardZero`
snapshots). All binary formats carry explicit magic bytes, version fields,
length bounds checks, and IEEE CRC32 trailers computed with `crc32fast`.

LFS extents are immutable after creation to support `reflink` sharing and
erasure coding. Accordingly, `turso-lsm` stores mutable state as append-only
WAL segments and immutable SSTable files rather than in-place pages. Full
manifests and catalog JSON reside in LFS, while `cnode` stores fixed 32-byte
CRC-protected pointers updated with linearizable compare-and-swap operations.

## 1. SSTables (`blocks/lsm`, `MZST` v3)

Each immutable SSTable file uses the `MZST` v3 PAX layout defined in
[../blocks/lsm.md](../blocks/lsm.md):

- Prefix-delta key sections with restart points every 16 keys, a 3-mode
  tombstone bitmap, 32 KiB target block size (`MAX_BLOCK_ROWS = 256`), per-block
  compression (`None`, `Lz4`, or `Zstd`), and a trailing CRC32.
- `BlockKind::RawKv` (`0`) for raw KV column families (including system
  metadata) and blocks containing indexes or typeless rows.
- `BlockKind::ColumnarPax` (`1`) via `SqliteRecordCodec` for strict-typed SQL
  tables, storing RLE `table_id` runs, a per-table column directory, and typed
  column streams decoded lazily using schemas embedded in the SST index.
- A shortest-separator index block with embedded `TableSchema`s and a trailing
  CRC32.
- An `xxh3_128` double-hashing Bloom filter.
- A fixed 64-byte `MZST` footer containing `version = 3`, offsets, lengths,
  entry and block counts, and a CRC32 over bytes `[0..60]`.

The 128-bit `SstFileId` packs three fields:

- Bits `96..128`: `pool_id` (`u32`).
- Bits `48..96`: `origin_shard_id` (`u48`, maximum `2^48 - 1`).
- Bits `0..48`: `sst_seq` (`u48`, maximum `2^48 - 1`).

## 2. Commit WAL (`MDBC` v2)

Every commit batch written by `db/crates/turso-lsm/src/wal.rs` is framed as
`[frame_len: u32 LE][MDBC v2 frame]`.

The `MDBC` v2 header is 44 bytes (`HEADER_LEN = 44`), encoded little-endian:

| Offset | Size | Field |
| ---: | ---: | --- |
| 0 | 4 | `magic` = `b"MDBC"` |
| 4 | 2 | `version` = `2` |
| 6 | 2 | `wire_flags` (low byte: `FLAG_*`; high byte: `response_kind` `0..=3`) |
| 8 | 8 | `client_instance_id` (`u64`) |
| 16 | 8 | `request_id` (`u64`) |
| 24 | 8 | `tx_seq` (`u64`) |
| 32 | 8 | `rows_affected` (`u64`) |
| 40 | 4 | `op_count` (`u32`, capped at `MAX_OP_COUNT = 1_000_000`) |

Flag bits in the low byte of `wire_flags`:

- `FLAG_HAS_OUTBOX_ROWS` (`1 << 0`): the commit batch contains replicated
  outbox rows.
- `FLAG_DDL_BARRIER` (`1 << 1`): the commit batch acts as a DDL ordering
  barrier.

The high byte of `wire_flags` encodes `response_kind`: `0` (`RESP_EXEC`), `1`
(`RESP_EXEC_BATCH`), `2` (`RESP_TX_COMMIT`), and `3` (`RESP_DDL`).

The header is followed by `op_count` operations (`Put`, `Delete`, `DropCf`, or
`ClearPrefix`) and a 4-byte trailing CRC32 covering all preceding bytes.

Replay follows three rules:

- Segments with `seg_seq >= flushed_wal_seg` are replayed in ascending order;
  frames with `tx_seq <= flushed_tx_seq` are skipped.
- Idempotency deduplication entries keyed by `(client_instance_id, request_id)`
  are reconstructed directly from WAL headers.
- A truncated or corrupt final frame is tolerated only at the end of the
  highest WAL segment. Mid-log corruption or corruption in any earlier segment
  fails closed.

## 3. LFS Directory Layout and `cnode` Keys

All tenant objects live under `/morzedb/<tenant>/`:

| Path or key | Store | Purpose |
| --- | --- | --- |
| `/morzedb/<tenant>/shard0/snapshots/<gen:016x>.snap` | LFS | Immutable `ShardZero` snapshot (`MDS0` v1) |
| `/morzedb/<tenant>/shards/<shard_id:016x>/manifests/<gen:016x>.manifest` | LFS | Immutable shard manifest (`MDMF` v1) |
| `/morzedb/<tenant>/shards/<shard_id:016x>/sst/<id:032x>.sst` | LFS | SSTable in the default pool (`pool_id == 0`) |
| `/morzedb/<tenant>/shards/<shard_id:016x>/sst/p<pool>/<id:032x>.sst` | LFS | SSTable in tiered storage pool `pool_id > 0` |
| `/morzedb/<tenant>/shards/<shard_id:016x>/wal/<seg:016x>.wal` | LFS | Append-only `MDBC` v2 WAL segment |
| `/morzedb/<tenant>/snapshots/<snap_id>/shards/<shard_id:016x>/...` | LFS | Reflinked shard snapshot |
| `morzedb/<tenant>/root_meta_shard` | `cnode` KV | Fixed 32-byte `MDR2` root pointer |
| `morzedb/<tenant>/shards/<shard_id:016x>/manifest_ptr` | `cnode` KV | Fixed 32-byte `MDFP` manifest pointer |
| `morzedb/<tenant>/lease/dbnode/<node_id>` | `cnode` lease | Live `dbnode` host lease |
| `morzedb/<tenant>/lease/shard0` | `cnode` lease | `ShardZero` leader lease |

## 4. Shard Manifest and `ShardZero` Snapshot Formats

- `ShardManifestPtr` (`MDFP`, 32 bytes in `cnode` KV):
  `magic(4) + manifest_gen(8) + flushed_wal_seg(8) + flushed_tx_seq(8) + crc32(4)`.
- `ShardManifestFile` (`MDMF` v1 in LFS):
  a 40-byte header (`magic`, `version = 1`, `reserved = 0`, `manifest_gen`,
  `flushed_wal_seg`, `flushed_tx_seq`, `lsm_len`, `cat_len`), followed by
  `MZMF` v2 LSM manifest bytes, JSON catalog bytes, and a trailing CRC32.
- `RootMetaPointer` (`MDR2`, 32 bytes in `cnode` KV):
  `magic(4) + snapshot_gen(8) + leader_epoch(8) + zero_pad(8) + crc32(4)`.
- `ShardZeroSnapshot` (`MDS0` v1 in LFS):
  a header (`magic`, `version = 1`, `reserved = 0`, `snapshot_gen`,
  `next_group_id`, `next_shard_id`, `next_ddl_seq`, `latest_route_epoch`),
  bounded `table_groups`, `shards`, and `ddl_history` sections, and a
  trailing CRC32.

## 5. `DeferredUnlinkQueue`

Superseded manifests and compacted SSTables are not unlinked immediately on
compare-and-swap commit. They are enqueued on `DeferredUnlinkQueue` with
`eligible_at_ms = committed_at_ms + manifest_gc_grace_ms` (default 5,000 ms).
Transient unlink failures trigger bounded exponential backoff from 50 ms to
60 s and rotate the failing entry behind ready entries so one failing path
does not block reclamation of other files.

## See Also

[../blocks/lsm.md](../blocks/lsm.md), [architecture.md](architecture.md),
[operations.md](operations.md).
