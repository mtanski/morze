# Direct Block Device and Sharded Extent Store (`diskio`)

`diskio` provides Morze's per-lane `io_uring` `O_DIRECT` block-device layer
(`BlockDevice`) and persistent sharded extent store (`LaneExtentStore`). Each
lane thread owns its own file descriptor, metadata shards, zone allocator, and
lock-free unit cache.

## 1. When to use

- Formatting, opening, checking, or serving chunks on a raw NVMe/ZNS device or
  regular file without page-cache copies (`LaneExtentStore`).
- Issuing aligned `O_DIRECT` reads/writes from either cold/standalone tools
  (`write_all_sync`, `write_batch`, `read_exact_at`) or attached reactor lanes
  (`submit_*`, `poll_completions_into`).

## 2. Why This (and Not X)

- **Sans-IO `morze-mdb` shards over `io_uring` `O_DIRECT` vs `redb` / RocksDB
  on lane threads:** Embedded DBs issue blocking `pread`/`pwrite`/`fsync` calls
  and hold internal mutexes, stalling every fiber on the lane. Pairing
  per-shard `morze-mdb` with `BlockDevice` lets lanes pipeline metadata and
  data I/O asynchronously on one `io_uring` ring.
- **Per-lane unit standby cache + background `UnitManagerHandle` vs a global
  allocator mutex:** Lanes allocate from local `LaneUnitCache` queues without
  locking, while retired units travel over lock-free `rtrb` rings for async
  discard or ZNS zone reset.
- **`UnitDoorbell` eventfd vs long `io_uring::wait` timeouts:** A parked lane
  wakes immediately when `UnitManagerHandle` grants fresh units instead of
  waiting out a multi-millisecond poll timeout.

## 3. Core concepts

- **`BlockDevice` (`diskio/src/device/`)**: opens files and block devices via
  `IoMode::Direct` (`io_uring` + `O_DIRECT`), aligned to 4096 bytes. After
  `attach_lane(source)`, lanes use non-blocking `submit_*` /
  `poll_completions_into` calls; reads prefer registered `ReadFixed` buffers
  and fall back to pooled `AlignedBufPool` buffers.
- **`UnitManagerHandle` (`diskio/src/unit_manager.rs`)**: owns global free
  units and async discard/zone-reset (`OsDiscarder`, `DeviceClass::{Nvme, Zns,
  CmrHdd, HmSmr}`). Transient discard errors back off and retry; permanent
  `EOPNOTSUPP`/`EINVAL` disable discards and recycle the unit.
- **`LaneZoneAllocator` (`diskio/src/extent_alloc.rs`)**: splits units into
  4 KiB blocks across `ZoneKind::Packed` (append-only, reclaimed via
  `gc_candidate`, wrapped by `LaneExtentStore::gc_packed_candidate`) and
  free-extent bitmap zones (handles mixed-size holes).
- **On-disk layout (`diskio/src/sharded_extent/mod.rs`)**:

  | Range | Region | Purpose |
  | --- | --- | --- |
  | `0 .. 4096` (`EXTENT_SB_A_OFFSET`) | Superblock A | `MZEX` header, CRC32 |
  | `4096 .. 8192` (`EXTENT_SB_B_OFFSET`) | Superblock B | `MZEX` backup, CRC32 |
  | `EXTENT_META_OFFSET .. data_offset` | `M` shards | Independent `morze-mdb` CoW B+Trees + WALs |
  | `data_offset .. total_bytes` | Data pool | `unit_count` x `alloc_unit_bytes` units |

  `open_lanes(path, K)` assigns shards `{ s in 0..M | s % K == L }` exclusively
  to lane `L`. Keys encode `(pool_id, chunk_id)` big-endian so
  `list_pool_chunks` paginates numerically across `u128` boundaries.
- **`KeyPipeline` and `FlushPolicy`**: per-key FIFO ordering ensures
  pipelined `Create`/`Put`/`Append`/`Seal`/`Delete` ops cannot overtake each
  other. `FlushPolicy` offers `Fsync`, `Durable { commit_ms }`,
  `Delayed { max_ms }` (gating retired extents via `has_retired_awaiting_sync()`),
  and `None`.
- **Integrity and recovery**: `ChunkExtentMeta` stores a payload CRC32;
  `set_verify_read_crc(true)` checks full-chunk reads and bumps
  `crc_mismatch_errors()`. `fsck_extent_store(path)` validates A/B superblocks,
  every shard's `morze-mdb` manifest/WAL, duplicate `UnitId` ownership, and
  chunk CRCs.

## 4. Minimal Rust example

Standalone cold-path usage (outside an attached reactor lane):

```rust
use std::path::Path;
use diskio::{
    format_extent_store, fsck_extent_store, open_lanes,
    DeviceClass, ExtentFormatConfig,
};

let path = Path::new("/tmp/example-store.img");
let cfg = ExtentFormatConfig {
    device_class: DeviceClass::Nvme,
    shard_count: Some(4),
    alloc_unit_bytes: 1024 * 1024,
    unit_count: 16,
    shard_meta_len: 1024 * 1024,
};
format_extent_store(path, &cfg)?;

let (_mgr, mut lanes) = open_lanes(path, 2)?;
lanes[0].put_whole_in_pool(0, 1, 42, b"hello extent")?;
let data = lanes[0].read_range_in_pool(0, 1, 42, 0, 12)?;
assert_eq!(data, b"hello extent");

let _report = fsck_extent_store(path)?;
# Ok::<(), std::io::Error>(())
```

## 5. Key invariants & limits

- **Lane isolation:** `format_extent_store`, `open_lanes`, `fsck_extent_store`,
  `BlockDevice::open`, and synchronous `read_range_in_pool` / `write_all_sync` /
  `write_batch` / `sync` call `reactor::assert_not_in_reactor_lane`.
- **4 KiB alignment:** Device I/O is positional and 4096-byte aligned at the
  submission boundary; unaligned caller buffers are padded/copied internally.
- **Park protocol:** Before calling `laneio::Ring::wait`, a lane calls
  `LaneExtentStore::prepare_park()` (arming the `UnitDoorbell` eventfd read and
  checking for racing grants) and `LaneExtentStore::finish_park()` on wakeup.
- **Retired-extent gating:** Under `FlushPolicy::Delayed`, freed extents stay
  held until the covering WAL write and data sync finish, preventing premature
  reuse before deletion is durable.
- **Single-node durability:** `FlushPolicy::None` is unsafe for crash
  durability; `FlushPolicy::Delayed` relies on replication for recent writes.
  Use `Fsync` or `Durable { commit_ms }` when a single node must survive power
  loss.
