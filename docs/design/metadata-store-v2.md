# Metadata Store & On-Disk Layout (R7, R11-R14, R19)

Current implemented storage architecture in `diskio/`: `SegmentStore`
backed by `RedbMetaStore` (`redb 5.0.1` over a dedicated region) and
pure 4 KiB-aligned `O_DIRECT` data segments. The legacy inline-header
format and its custom log/checkpoint machinery (`MZCM`, `MZLG`, `MZMF`,
`MZCP`, `MZST`, `MZSS`, `checkpoint.rs`, and `recovery.rs`) were
removed (-2,558 net lines).

## 1. Architecture Overview

- **Superblock** (`SuperblockV6`, 96 B, alternating A/B 4 KiB slots at
  offsets `0` and `4096`): points to the `redb` metadata region and
  carries device layout geometry.
- **Metadata store** (`diskio/src/meta/redb_store.rs`): `RedbMetaStore`
  runs `redb 5.0.1` over `RegionBackend` on a dedicated non-`O_DIRECT`
  file descriptor, isolated from the data segment ring.
- **Data segments** (`diskio/src/store/`): pure 4 KiB-aligned
  `O_DIRECT` extents with no inline record headers or tail commit
  blocks.
- **Registered fixed read-buffer pool**: data reads use
  `opcode::ReadFixed` with a `128 x 64 KiB` registered buffer pool and
  `Bytes::from_owner` lease recycling back to the pool when replies
  finish sending.
- **Exact 1.000x I/O amplification**:
  - **4 KiB GET**: exact `4,096 B` `O_DIRECT` read (`1.000x`).
  - **64 KiB GET**: exact `65,536 B` `O_DIRECT` read (`1.000x`).
  - **Populate write amp**: `1.000x` exact (64 KiB: 71,201 ops/s,
    4.666 GB/s; 4 KiB: 218,483 ops/s, 0.895 GB/s).

## 2. On-Disk Layout

```
+-------------+-------------+------------------------+---------------+-----+
| superblock  | superblock  | redb metadata region   | data segment  | ... |
| slot A (4K) | slot B (4K) | (RegionBackend, non-   | 0 (4K-aligned |     |
|             |             |  O_DIRECT fd)          |  O_DIRECT)    |     |
+-------------+-------------+------------------------+---------------+-----+
```

- Opening a store reads the A/B superblock slots and opens the `redb`
  database directly; there is no full-segment payload scan or custom
  checkpoint loader on open.
- `snode` drops the backend cleanly before exit so `redb` closes
  properly on `SIGTERM` (`0aeacac`).
- `snode-fsck` (`diskio/src/store/fsck.rs`) validates superblock,
  segment table, and index entries against the on-disk layout.

## 3. Durability & Flush Barrier Ordering

All flush policies enforce strict `data_fsync -> meta_sync` barrier
ordering so metadata never points to unpersisted data extents:

- `Fsync`: every batch waits for data `fdatasync` followed by metadata
  sync before acknowledging.
- `Durable { commit_ms }`: group-commit timer batches writes; acks
  wait until the covering `data_fsync -> meta_sync` completes.
- `Delayed`: acks before sync; flushes are batched on the sync
  boundary while preserving `data_fsync -> meta_sync` ordering.
- `Plp`: power-loss-protected device mode following the same ordering
  contract.

The barrier protocol is formally modeled in
`models/shinkansen/flush.qnt` and verified with Apalache (invariants
F1-F5).

## 4. MetaStore Contract

`diskio/src/meta/mod.rs` defines the online-ready `MetaStore` trait
implemented by `RedbMetaStore`:

- `Put`: insert or overwrite chunk metadata with `(id, gen, seq,
  segment, rel_offset, payload_len, payload_crc, flags)`.
- `Delete`: remove/tombstone a chunk entry durably.
- `MoveIfMatches`: atomic compare-and-swap relocation for online GC
  copy-forward (updates index only if current location matches the
  expected victim).
- `SetScrubBad`: persist `SCRUB_BAD` flag when idle scrub detects
  corruption off the hot path.
- `SetSegment`: update persisted segment metadata (`state`, `gen`,
  `live_bytes`, `live_count`, `tail`, `scrub_cursor`).
- `scan_segment`: O(victim) range scan of entries belonging to a
  single segment for GC compaction without scanning the full index.

## 5. Live-Byte Accounting, GC & Scrub

- **Segment GC** (`diskio/src/store/gc.rs`): tracks `live_bytes`,
  `live_count`, `gen`, and `state` per segment. Victims are compacted
  via O(victim) `scan_segment`, copy-forward to a destination segment
  with durability barrier, and atomic `MoveIfMatches` updates before
  recycling the victim and bumping its `gen`.
- **Idle scrub** (`diskio/src/store/scrub.rs`): rate-limited per-lane
  scrubbing reuses the read path's CRC validation using persisted
  `scrub_cursor` and marks corrupt entries via `SetScrubBad`
  (`SCRUB_BAD`).
- **Delete tombstones**: deletes persist through `MetaStore` and
  survive clean shutdowns and crashes.

## 6. Verification: Torture Suite (T1-T7) & Formal Model

- **Power-loss torture suite (T1-T7)** in
  `diskio/src/meta/torture.rs` exercises `RedbMetaStore` through
  `FaultInjectingBackend` (`diskio/src/meta/backend.rs`):
  - `DropAllUnsynced`: drops all unsynced writes on simulated power
    loss.
  - `PartialFlush`: persists an arbitrary subset of unsynced writes.
  - `TornSector`: injects partial/torn sector writes.
  - `EIO` injection: surfaces I/O errors during reads, writes, and
    syncs.
  - Paired data/meta crash-prefix test verifying `data_fsync ->
    meta_sync` never exposes dangling metadata.
  - 4R+1W concurrent reader/writer stress test.
  - `RegionBackend` boundary canary and `ENOSPC` handling.
- **Formal model**: `models/shinkansen/flush.qnt` verified with
  Apalache for F1-F5.
