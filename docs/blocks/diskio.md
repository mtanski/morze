# `diskio`: Direct Block Device and Sharded Extent Store

`diskio` provides the per-lane `io_uring` `O_DIRECT` block-device abstraction
and the persistent sharded extent store (`LaneExtentStore`). Each lane thread
owns its own file descriptor, metadata shard subset, zone allocator, and
lock-free unit cache, keeping the hot path free of mutexes and cross-thread
atomics.

## 1. Module Layout

- `diskio/src/device/`: `BlockDevice`, `DeviceConfig`, `IoMode::Direct`,
  `FlushPolicy`, `BatchWrite`, `DevCompletion`, `AlignedBufPool`, and fixed
  registered read buffers (`ReadFixed`).
- `diskio/src/unit_manager.rs`: background `UnitManagerHandle` that owns global
  free-unit allocation and async discard/zone-reset (`OsDiscarder`, `Discarder`),
  communicating with lanes over lock-free `rtrb` SPSC rings paired with a
  `UnitDoorbell` eventfd.
- `diskio/src/extent_alloc.rs`: `LaneZoneAllocator` managing variable 4 KiB
  aligned extents (`Extent`, `ExtentList`) across packed append-only zones and
  free-extent bitmap zones.
- `diskio/src/sharded_extent/`: `LaneExtentStore`, A/B `MZEX` superblocks,
  per-shard `morze-mdb` metadata engines, `KeyPipeline`, async/sync operations,
  group-commit flushing, recovery, and `fsck_extent_store`.

## 2. `BlockDevice` and `IoMode::Direct`

`BlockDevice` opens regular files and block devices exclusively via
`IoMode::Direct` (`io_uring` with `O_DIRECT`). All device submissions are
positional and 4096-byte aligned (`ALIGN = 4096`); unaligned caller buffers are
copied or padded inside the device layer.

- **Cold and standalone paths:** `BlockDevice::open`, `read_exact_at`,
  `write_all_sync`, `write_batch`, and `sync` perform synchronous aligned IO
  and are guarded against running on attached lane reactor threads.
- **Attached lane hot path:** After `attach_lane(source)`, a lane drives IO
  exclusively through non-blocking `submit_*`, `submit_pending_now`,
  `poll_completions_into`, and `poll_read_completions_into` calls on the
  lane's shared `laneio::Ring`.
- **Buffer pools:** Reads use registered fixed buffers (`ReadFixed`) when a
  `laneio::FixedReadPool` is available on the ring, with automatic fallback to
  pooled `AlignedBufPool` buffers when slots are exhausted or unavailable.

## 3. `UnitManager` and `UnitDoorbell`

The device's data region is partitioned into `unit_count` fixed-size
`alloc_unit_bytes` units starting at `data_offset`.

- Lanes allocate units from their local `LaneUnitCache` standby queue with no
  locking.
- When a lane releases retired units, they travel over a lock-free `rtrb` ring
  to `UnitManagerHandle`. The background manager discards the backing range (or
  resets the zone for `DeviceClass::Zns`) before returning a unit to the global
  free pool. Transient discard errors are retried with backoff before reuse,
  while permanent `Unsupported`/`EOPNOTSUPP`/`EINVAL` errors disable further
  discards and recycle the unit.
- To prevent a parked lane from missing refills without relying on a long poll
  timeout, `UnitManagerHandle` signals each lane's `UnitDoorbell` eventfd when
  delivering grants. Before calling `laneio::Ring::wait`, a lane calls
  `prepare_park()` (arming the doorbell read and draining any racing grants)
  and calls `finish_park()` on wakeup.

## 4. `LaneZoneAllocator`

`LaneZoneAllocator` subdivides granted units into 4 KiB blocks
(`EXTENT_BLOCK_SIZE = 4096`):

- **Packed zones** (`ZoneKind::Packed`) pack small chunks sequentially with no
  per-block bitmap overhead. When a packed zone's live block ratio drops below
  the GC threshold, `gc_packed_candidate` nominates it for reclamation.
- **Free-extent zones** track variable holes using a per-zone bitmap so large
  and mixed-size chunks can share partially freed units and fragment across
  holes under high utilization.

## 5. `LaneExtentStore` On-Disk Layout

A formatted store image contains:

| Range | Region | Purpose |
| --- | --- | --- |
| `EXTENT_SB_A_OFFSET` (`0 .. 4096`) | Superblock A | `MZEX` header, CRC32 |
| `EXTENT_SB_B_OFFSET` (`4096 .. 8192`) | Superblock B | `MZEX` backup header, CRC32 |
| `EXTENT_META_OFFSET .. data_offset` | `M` shard regions | Independent `morze-mdb` CoW B+trees and delta WALs |
| `data_offset .. total_bytes` | Data unit pool | `unit_count` x `alloc_unit_bytes` units |

`open_lanes(path, K)` assigns shards `{ s in 0..M | s % K == L }` exclusively
to lane `L`, allowing restart across different lane counts `K` that divide `M`.
Chunk metadata keys encode `(pool_id, chunk_id)` in big-endian byte order so
multiple pools remain isolated and `list_pool_chunks` paginates numerically
across `u128` boundaries.

## 6. `KeyPipeline` and `FlushPolicy`

Per-key mutation ordering is enforced by `KeyPipeline`, which tracks in-flight
operations (`Create`, `Put`, `Append`, `Seal`, `Delete`) per `(shard, pool_id,
chunk_id)`. Pipelined operations such as `append` followed by `seal`, or a
large `put` followed by `delete`, apply metadata updates and emit completions
in FIFO order so later operations cannot overtake earlier writes or leave
ghost chunks behind.

`FlushPolicy` controls durability and ACK timing:

- `FlushPolicy::Fsync`: synchronous writes/flushes commit immediately.
- `FlushPolicy::None`: completions fire when data writes finish without
  waiting for an `fsync`.
- `FlushPolicy::Durable { commit_ms }`: group-commits dirty metadata WAL frames
  and defers client write ACKs until both the data writes and the covering WAL
  batch are durably synced.
- `FlushPolicy::Delayed { max_ms }`: batches metadata flushes and data syncs
  lazily. **Retired-extent gating:** extents freed by overwrites or deletes
  under `Delayed` policy remain held until the covering WAL write and data sync
  have completed (`has_retired_awaiting_sync()`), ensuring freed space is never
  overwritten before the removal is durable.

## 7. Data Integrity and `fsck_extent_store`

- Each chunk record (`ChunkExtentMeta`) stores a CRC32 over the chunk's payload.
- When `set_verify_read_crc(true)` is enabled, full-chunk synchronous and
  asynchronous reads (`read_range_in_pool`, `submit_read_range_in_pool`,
  `submit_read_any_in_pool`) verify the checksum against the on-disk bytes,
  return `io::ErrorKind::InvalidData` on mismatch, and increment
  `crc_mismatch_errors()`.
- `fsck_extent_store(path)` validates the A/B `MZEX` superblocks (falling back
  to Superblock B if A is corrupt), checks every shard's `morze-mdb` manifest
  and WAL integrity, detects duplicate `UnitId` ownership across shards, and
  verifies chunk CRC32 checksums.
