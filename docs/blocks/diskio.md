# Direct Block Device and Sharded Extent Store (`diskio`)

`diskio` provides the per-lane `io_uring` `O_DIRECT` block-device layer
(`BlockDevice`) and the persistent sharded extent store (`LaneExtentStore`).
Each lane thread owns its own file descriptor, metadata shards, zone allocator,
and lock-free unit cache.

## Description

`LaneExtentStore` formats, opens, checks, and serves chunks on a raw NVMe or
ZNS device or on a regular file without page-cache copies. Standalone tools
issue aligned `O_DIRECT` operations through `write_all_sync`, `write_batch`, and
`read_exact_at`, while attached reactor lanes submit operations asynchronously
through `submit_*` and drain completions with `poll_completions_into`.

Pairing per-shard `morze-mdb` instances with `BlockDevice` keeps blocking
`pread`, `pwrite`, and `fsync` system calls and internal mutexes off lane
threads. Metadata and data I/O can therefore pipeline on a single `io_uring`
ring.

### `BlockDevice`

`diskio/src/device/` opens files and block devices in `IoMode::Direct` mode
(`io_uring` with `O_DIRECT`), aligned to 4096 bytes. After
`attach_lane(source)` is called, lanes issue nonblocking `submit_*` and
`poll_completions_into` calls. Reads prefer registered `ReadFixed` buffers and
fall back to pooled `AlignedBufPool` buffers when fixed buffers are
unavailable.

### `UnitManagerHandle`

`diskio/src/unit_manager.rs` owns the global free-unit pool and coordinates
asynchronous discard and zone-reset operations via `OsDiscarder` and
`DeviceClass::{Nvme, Zns, CmrHdd, HmSmr}`. Lanes allocate from thread-local
`LaneUnitCache` queues without locking. Retired units are sent over
`reactor::WakeChannel` rings for asynchronous discard or ZNS zone reset.
Transient discard errors back off and retry; permanent `EOPNOTSUPP` or `EINVAL`
errors disable discards and recycle the unit.

### `LaneZoneAllocator`

`diskio/src/extent_alloc.rs` partitions units into 4 KiB blocks across
`ZoneKind::Packed` zones (append-only, reclaimed via `gc_candidate` and
wrapped by `LaneExtentStore::gc_packed_candidate`) and free-extent bitmap zones
for mixed-size holes.

### On-Disk Layout

`diskio/src/sharded_extent/mod.rs` lays out a store as follows:

| Range | Region | Purpose |
| --- | --- | --- |
| `0 .. 4096` (`EXTENT_SB_A_OFFSET`) | Superblock A | `MZEX` header, CRC32 |
| `4096 .. 8192` (`EXTENT_SB_B_OFFSET`) | Superblock B | `MZEX` backup, CRC32 |
| `EXTENT_META_OFFSET .. data_offset` | `M` shards | Independent `morze-mdb` CoW B+Trees and WALs |
| `data_offset .. total_bytes` | Data pool | `unit_count` x `alloc_unit_bytes` units |

`open_lanes(path, K)` assigns shards `{ s in 0..M | s % K == L }` exclusively
to lane `L`. Keys encode `(pool_id, chunk_id)` in big-endian order so that
`list_pool_chunks` paginates numerically across `u128` boundaries.

### `KeyPipeline` and `FlushPolicy`

Per-key FIFO ordering ensures that pipelined `Create`, `Put`, `Append`, `Seal`,
and `Delete` operations on the same key cannot overtake one another.
`FlushPolicy` provides four modes: `Fsync`, `Durable { commit_ms }`,
`Delayed { max_ms }` (which gates retired extents via
`has_retired_awaiting_sync()`), and `None`.

### Integrity and Recovery

`ChunkExtentMeta` stores a payload CRC32. Calling `set_verify_read_crc(true)`
verifies full-chunk reads and increments `crc_mismatch_errors()` on mismatch.
`fsck_extent_store(path)` validates both A and B superblocks, every shard's
`morze-mdb` manifest and WAL, duplicate `UnitId` ownership, and chunk CRCs.

## Examples

The following cold-path example executes outside an attached reactor lane:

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

## Notes

- **Lane isolation:** `format_extent_store`, `open_lanes`, `fsck_extent_store`,
  `BlockDevice::open`, and synchronous `read_range_in_pool`, `write_all_sync`,
  `write_batch`, and `sync` call `reactor::assert_not_in_reactor_lane`.
- **4 KiB alignment:** Device I/O is positional and aligned to 4096 bytes at
  the submission boundary. Unaligned caller buffers are padded or copied
  internally.
- **Park protocol:** Before calling `laneio::Ring::wait`, a lane calls
  `LaneExtentStore::prepare_park()` (which arms the `reactor::WakeDoorbell`
  `eventfd` read and checks for racing grants) and calls
  `LaneExtentStore::finish_park()` on wakeup. A parked lane wakes immediately
  when `UnitManagerHandle` grants units rather than waiting for a poll timeout.
- **Retired-extent gating:** Under `FlushPolicy::Delayed`, freed extents remain
  held until both the covering WAL write and data synchronization complete,
  preventing extent reuse before deletion is durable.
- **Single-node durability:** `FlushPolicy::None` does not provide crash
  durability. `FlushPolicy::Delayed` relies on replication for recent writes.
  Use `Fsync` or `Durable { commit_ms }` when a single node must survive power
  loss.

## See Also

[shared-blocks.md](shared-blocks.md), [mdb.md](mdb.md), [ec.md](ec.md)
