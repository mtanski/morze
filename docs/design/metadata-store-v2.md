# Metadata Store and On-Disk Layout

Inline record headers and tail commit blocks break 4 KiB alignment and
force read/write amplification on `O_DIRECT` devices. `diskio/` splits
metadata into a dedicated `redb` region (`RedbMetaStore`) so data
segments stay pure 4 KiB-aligned extents with exact `1.000x` I/O.

## 1. Architecture Overview

- **Superblock (`SuperblockV6`, 96 B)**: alternating A/B 4 KiB slots at
  offsets `0` and `4096`. Stores device layout geometry and points to
  the `redb` metadata region.
- **Metadata store (`diskio/src/meta/redb_store.rs`)**: `RedbMetaStore`
  runs `redb 5.0.1` over `RegionBackend` on a dedicated non-`O_DIRECT`
  file descriptor, separate from the data segment ring.
- **Data segments (`diskio/src/store/`)**: pure 4 KiB-aligned
  `O_DIRECT` extents with no inline record headers or tail commit
  blocks.
- **Registered read-buffer pool**: data reads use `opcode::ReadFixed`
  with a `128 x 64 KiB` registered buffer pool. `Bytes::from_owner`
  returns each buffer to the pool when its reply finishes sending.

Measured I/O characteristics:

| Workload | Read / Write Amplification | Throughput |
| --- | --- | --- |
| 4 KiB GET | `1.000x` (exact 4,096 B read) | - |
| 64 KiB GET | `1.000x` (exact 65,536 B read) | - |
| 4 KiB populate | `1.000x` | 218,483 ops/s (0.895 GB/s) |
| 64 KiB populate | `1.000x` | 71,201 ops/s (4.666 GB/s) |

## 2. On-Disk Layout

```text
+-------------+-------------+------------------------+---------------+-----+
| superblock  | superblock  | redb metadata region   | data segment  | ... |
| slot A (4K) | slot B (4K) | (RegionBackend,        | 0 (4K-aligned |     |
|             |             |  non-O_DIRECT fd)      |  O_DIRECT)    |     |
+-------------+-------------+------------------------+---------------+-----+
```

- Opening a store reads the A/B superblock slots and opens `redb`
  directly. There is no full-segment payload scan on mount.
- `snode` drops the backend cleanly on `SIGTERM` so `redb` closes
  properly.
- `snode-fsck` (`diskio/src/store/fsck.rs`) validates the superblock,
  segment table, and index entries against disk.

## 3. Durability and Flush Barrier Ordering

If metadata persists before its data extents, a crash leaves dangling
pointers to garbage bytes. Every flush policy therefore enforces
strict `data_fsync -> meta_sync` ordering.

| Policy | Behavior |
| --- | --- |
| `Fsync` | Every batch waits for `data_fsync` then `meta_sync` before acking. |
| `Durable { commit_ms }` | Group-commit timer batches writes. Acks wait for the covering `data_fsync -> meta_sync`. |
| `Delayed` | Acks before sync. Flushes batch on the sync boundary while preserving `data_fsync -> meta_sync`. |
| `Plp` | Power-loss-protected device mode with the same ordering contract. |

The barrier protocol is modeled in `models/snode/flush.qnt` and
checked with Apalache (invariants F1-F5).

## 4. MetaStore Contract

`diskio/src/meta/mod.rs` defines the `MetaStore` trait implemented by
`RedbMetaStore`:

| Method | Purpose |
| --- | --- |
| `Put` | Insert or overwrite `(id, gen, seq, segment, rel_offset, payload_len, payload_crc, flags)`. |
| `Delete` | Durably remove or tombstone a chunk entry. |
| `MoveIfMatches` | Atomic compare-and-swap relocation for online GC copy-forward. |
| `SetScrubBad` | Persist the `SCRUB_BAD` flag when idle scrub detects corruption. |
| `SetSegment` | Update segment state (`state`, `gen`, `live_bytes`, `live_count`, `tail`, `scrub_cursor`). |
| `scan_segment` | Range-scan entries for one segment in `O(victim)` time for GC. |

## 5. Live-Byte Accounting, GC, and Scrub

- **Segment GC (`diskio/src/store/gc.rs`)**: tracks `live_bytes`,
  `live_count`, `gen`, and `state` per segment. GC compacts a victim
  with `scan_segment`, copies live data forward with a durability
  barrier, updates locations with `MoveIfMatches`, and recycles the
  victim with a bumped `gen`.
- **Idle scrub (`diskio/src/store/scrub.rs`)**: rate-limited per-lane
  scrubbing checks CRCs from the persisted `scrub_cursor`. Corrupt
  entries are marked with `SetScrubBad`.
- **Delete tombstones**: deletes persist through `MetaStore` across
  shutdowns and crashes.

## 6. Verification

- **Power-loss torture suite (`diskio/src/meta/torture.rs`, T1-T7)**:
  tests `RedbMetaStore` through `FaultInjectingBackend`
  (`diskio/src/meta/backend.rs`):
  - `DropAllUnsynced`: drops all unsynced writes on simulated power loss.
  - `PartialFlush`: persists an arbitrary subset of unsynced writes.
  - `TornSector`: injects partial or torn sector writes.
  - `EIO`: injects I/O errors during reads, writes, and syncs.
  - Paired data/meta crash-prefix test verifying `data_fsync -> meta_sync`
    never exposes dangling metadata.
  - 4R+1W concurrent reader/writer stress test.
  - `RegionBackend` boundary canary and `ENOSPC` handling.
- **Formal model**: `models/snode/flush.qnt` verified with Apalache
  (F1-F5).
