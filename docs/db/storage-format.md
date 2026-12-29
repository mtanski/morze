# morzedb Storage Format

`morzedb` stores all durable state in `cnode` (small fenced pointers and
leases) and `lfs` (immutable SSTs, WAL segments, manifests, and `ShardZero`
snapshots). All binary formats use explicit magic bytes, versions, length
bounds checks, and IEEE CRC32 trailers (`crc32fast`).

## 1. Design Rationale (Why This and Not X)

- **Why `turso-lsm` immutable SSTs + `MDBC` v2 WAL on LFS instead of in-place
  page overwrites?**
  LFS intentionally omits random middle-of-file overwrites so extents remain
  immutable and safe to share via `reflink` and erasure code cleanly. An LSM
  layout maps naturally onto append-only WAL segments and immutable SST files,
  enabling zero-copy shard splits, per-level compression (`None`/`Lz4`/`Zstd`),
  and tiered `pool_id` placement without write-in-place locking.
- **Why tiny 32-byte fenced pointers (`MDR2`, `MDFP`) in `cnode` instead of
  storing full manifests in Raft?**
  Keeping bulk SST lists and catalog JSON in LFS avoids bloating the `cnode`
  Raft log and snapshots while preserving atomic linearizable compare-and-swap
  commits on a fixed 32-byte CRC-protected pointer.

## 2. SSTables (`blocks/lsm`, `MZST` v2)

Each immutable SSTable file uses the `MZST` v2 layout documented in
[../blocks/lsm.md](../blocks/lsm.md):

- Prefix-delta data blocks with restart points every 16 keys, per-block
  compression (`None`, `Lz4`, or `Zstd`), and trailing CRC32.
- Shortest-separator index block with CRC32.
- `xxh3_128` double-hashing Bloom filter.
- Fixed 64-byte `MZST` footer (`version = 2`, offsets, lengths, entry/block
  counts, CRC32 over bytes `[0..60]`).

Packed 128-bit `SstFileId`:

- bits `96..128`: `pool_id` (`u32`)
- bits `48..96`: `origin_shard_id` (`u48`, max `2^48 - 1`)
- bits `0..48`: `sst_seq` (`u48`, max `2^48 - 1`)

## 3. Commit WAL (`MDBC` v2)

Every commit batch written by `db/crates/turso-lsm/src/wal.rs` is framed as
`[frame_len: u32 LE][MDBC v2 frame]`.

`MDBC` v2 header (`HEADER_LEN = 44` bytes, little-endian):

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

Flag bits (`wire_flags` low byte):

- `FLAG_HAS_OUTBOX_ROWS` (`1 << 0`): commit batch contains replicated outbox rows.
- `FLAG_DDL_BARRIER` (`1 << 1`): commit batch acts as a DDL ordering barrier.

`response_kind` (`wire_flags` high byte): `0` (`RESP_EXEC`), `1`
(`RESP_EXEC_BATCH`), `2` (`RESP_TX_COMMIT`), `3` (`RESP_DDL`).

Followed by `op_count` operations (`Put`, `Delete`, `DropCf`, `ClearPrefix`)
and a 4-byte trailing CRC32 over all preceding bytes.

Replay semantics:

- Replays WAL segments with `seg_seq >= flushed_wal_seg` in ascending order,
  skipping frames with `tx_seq <= flushed_tx_seq`.
- Rehydrates idempotency dedupe entries keyed by
  `(client_instance_id, request_id)` directly from WAL headers.
- Tolerates a truncated or corrupt final frame **only** at the very end of
  the highest WAL segment; fails closed on mid-log corruption or corruption
  in any earlier segment.

## 4. LFS Directory Layout and `cnode` Keys

Under tenant root `/morzedb/<tenant>/`:

| Path / Key | Store | Purpose |
| --- | --- | --- |
| `/morzedb/<tenant>/shard0/snapshots/<gen:016x>.snap` | LFS | Immutable `ShardZero` snapshot (`MDS0` v1) |
| `/morzedb/<tenant>/shards/<shard_id:016x>/manifests/<gen:016x>.manifest` | LFS | Immutable shard manifest (`MDMF` v1) |
| `/morzedb/<tenant>/shards/<shard_id:016x>/sst/<id:032x>.sst` | LFS | SSTable in default pool (`pool_id == 0`) |
| `/morzedb/<tenant>/shards/<shard_id:016x>/sst/p<pool>/<id:032x>.sst` | LFS | SSTable in tiered storage pool `pool_id > 0` |
| `/morzedb/<tenant>/shards/<shard_id:016x>/wal/<seg:016x>.wal` | LFS | Append-only `MDBC` v2 WAL segment |
| `/morzedb/<tenant>/snapshots/<snap_id>/shards/<shard_id:016x>/...` | LFS | Reflinked shard snapshot |
| `morzedb/<tenant>/root_meta_shard` | `cnode` KV | Fixed 32-byte `MDR2` root pointer |
| `morzedb/<tenant>/shards/<shard_id:016x>/manifest_ptr` | `cnode` KV | Fixed 32-byte `MDFP` manifest pointer |
| `morzedb/<tenant>/lease/dbnode/<node_id>` | `cnode` lease | Live `dbnode` host lease |
| `morzedb/<tenant>/lease/shard0` | `cnode` lease | `ShardZero` leader lease |

## 5. Shard Manifest and `ShardZero` Snapshot Formats

- **`ShardManifestPtr` (`MDFP`, 32 bytes in `cnode` KV)**:
  `magic(4) + manifest_gen(8) + flushed_wal_seg(8) + flushed_tx_seq(8) + crc32(4)`.
- **`ShardManifestFile` (`MDMF` v1 in LFS)**:
  40-byte header (`magic`, `version = 1`, `reserved = 0`, `manifest_gen`,
  `flushed_wal_seg`, `flushed_tx_seq`, `lsm_len`, `cat_len`), followed by
  `MZMF` v2 LSM manifest bytes, JSON catalog bytes, and trailing CRC32.
- **`RootMetaPointer` (`MDR2`, 32 bytes in `cnode` KV)**:
  `magic(4) + snapshot_gen(8) + leader_epoch(8) + zero_pad(8) + crc32(4)`.
- **`ShardZeroSnapshot` (`MDS0` v1 in LFS)**:
  Header (`magic`, `version = 1`, `reserved = 0`, `snapshot_gen`,
  `next_group_id`, `next_shard_id`, `next_ddl_seq`, `latest_route_epoch`),
  bounded `table_groups`, `shards`, `ddl_history`, and trailing CRC32.

## 6. `DeferredUnlinkQueue`

Superseded manifests and compacted-away SSTs are never unlinked immediately
on CAS commit. They are pushed onto `DeferredUnlinkQueue` with
`eligible_at_ms = committed_at_ms + manifest_gc_grace_ms` (default 5,000 ms).
Transient unlink failures apply bounded exponential backoff (50 ms to 60 s)
and rotate behind ready entries so one failing path never head-of-line
blocks reclamation.
