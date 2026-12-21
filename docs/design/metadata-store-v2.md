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
0           4096        meta_offset              data_offset
+-----------+-----------+------------------------+---------------+-----+
| SB A (4K) | SB B (4K) | Redb RegionBackend     | Data Seg 0    | ... |
| MZSB v6   | MZSB v6   | non-O_DIRECT fd        | 4K-aligned    |     |
| (96 B hdr)| (backup)  | [meta_offset..+len)    | O_DIRECT      |     |
+-----------+-----------+------------------------+---------------+-----+
```

- Opening a store reads the A/B superblock slots and opens `redb`
  directly. There is no full-segment payload scan on mount.
- `snode` drops the backend cleanly on `SIGTERM` so `redb` closes
  properly.
- `snode-fsck` (`diskio/src/store/fsck.rs`) validates the superblock,
  segment table, and index entries against disk.

### Wire Structs

Byte and bit offsets match `diskio/src/store/format.rs`
(`SuperblockV6`, 96 B, little-endian) and `diskio/src/meta/mod.rs`
(`ChunkMeta`, 48 B; `SegmentMeta`, 32 B).

```mermaid
packet-beta
title SuperblockV6 (96 B, little-endian, slots A=0 and B=4096)
0-31: "magic (U32, 0x4D5A5342 MZSB)"
32-63: "version (U32, 6)"
64-127: "segment_size (U64)"
128-191: "segment_count (U64)"
192-255: "meta_offset (U64)"
256-319: "meta_len (U64)"
320-383: "data_offset (U64)"
384-415: "flags (U32)"
416-543: "cluster_uuid ([u8; 16])"
544-671: "device_uuid ([u8; 16])"
672-735: "owner_epoch (U64)"
736-767: "crc (U32, IEEE CRC-32)"
```

```mermaid
packet-beta
title ChunkMeta (48 B, repr(C))
0-31: "segment (u32)"
32-63: "rel_offset (u32)"
64-95: "len (u32)"
96-127: "payload_crc (u32)"
128-191: "seq (u64)"
192-255: "gen (u64)"
256-271: "sub_offset (u16)"
272-287: "flags (u16)"
288-295: "shard_idx (u8)"
296-303: "encoding (u8)"
304-311: "transform (u8)"
312-383: "reserved ([u8; 9])"
```

```mermaid
packet-beta
title SegmentMeta (32 B, repr(C))
0-7: "state (u8)"
8-31: "_pad ([u8; 3])"
32-63: "gen (u32)"
64-127: "live_bytes (u64)"
128-191: "live_count (u64)"
192-223: "tail (u32)"
224-255: "scrub_cursor (u32)"
```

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
