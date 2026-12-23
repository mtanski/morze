# blocks/mdb: Sans-IO CoW B+Tree and Delta WAL

`blocks/mdb` (`morze-mdb`) is the pure-Rust, sans-IO per-shard metadata
engine used by `diskio` for `MZEX` extent-store metadata. It is designed
to plug directly into `io_uring` (`diskio::BlockDevice`) with zero
blocking syscalls and zero `redb` dependency.

## 1. On-Disk Shard Region Layout

Each shard owns a contiguous region `[0 .. region_len)` aligned to 4 KiB
(`PAGE_SIZE = 4096`):

- `0 .. 4096`: Manifest A (`MZMD` magic, CRC32 checksummed).
- `4096 .. 8192`: Manifest B (`MZMD` magic, CRC32 checksummed).
- `wal_offset .. wal_offset + wal_len`: 4 KiB-aligned `MZWL` delta WAL ring.
- `pages_offset .. region_len`: 4 KiB `MZPG` CoW B+Tree page area.

Format version is `FORMAT_VERSION = 1`. Sentinel `EMPTY_PAGE = u32::MAX`
represents an empty tree or empty free list.

## 2. Core Modules

- `blocks/mdb/src/lib.rs`: `ShardLayout`, tree state machine, CoW page
  allocation, checkpointing, and replay.
- `blocks/mdb/src/manifest.rs`: dual A/B `MZMD` manifest slots
  (`MANIFEST_A_OFFSET`, `MANIFEST_B_OFFSET`, `MANIFEST_MAGIC`).
- `blocks/mdb/src/page.rs`: `MZPG` leaf and internal B+Tree page encoding
  (`NodeKind`, `Page`, `PAGE_HEADER_LEN`, `PAGE_BODY_CAPACITY`,
  `MAX_KEY_LEN`, `MAX_LEAF_ENTRY_BYTES`).
- `blocks/mdb/src/wal.rs`: `MZWL` delta WAL frame encoding and `WalOp`
  records (`WAL_HEADER_LEN`, `WAL_MAGIC`).
- `blocks/mdb/src/cache.rs`: lane-private `PageCache` for hot B+Tree pages.

## 3. Durability and Crash Recovery

- Hot-path mutations append compact `MZWL` delta frames asynchronously on
  the lane's `io_uring` ring.
- Periodic checkpoints flush dirty CoW `MZPG` pages before alternating the
  `MZMD` A/B manifest slot, so a crash at any point leaves the previous
  committed root intact.
- On open, the engine validates both `MZMD` slots, selects the newest
  valid CRC32-verified manifest, and replays surviving `MZWL` delta WAL
  records past the manifest sequence number.

## 4. Integration

- Replaces the earlier `redb`-based shard metadata store inside `diskio`
  (see the superseded [metadata-store-v2.md](metadata-store-v2.md) for
  historical layout context).
- Owned per lane via `snode::ExtentFs` with zero cross-thread locks on
  hot paths.
