# Multi-Lane Extent Storage (`snode`)

One pinned lane cannot saturate a modern PCIe 5.0 NVMe SSD. `snode` splits a
raw device into `M` independent shards managed by `K` shared-nothing lane
reactors per drive, pairing variable 4 KiB-aligned extents, segregated
small-block packed zones, and per-shard `morze-mdb` metadata engines over
async `io_uring` `O_DIRECT`.

See [../blocks/diskio.md](../blocks/diskio.md) for the block-device and extent
store internals, [../blocks/mdb.md](../blocks/mdb.md) for `morze-mdb`, and
[../guides/hardware.md](../guides/hardware.md) for CPU-to-lane sizing.

## 1. Role & Guarantees

`snode` serves three distinct chunk workloads on the same drive without
letting one starve the others:

```text
File -> Stripes -> Chunks (per snode) -> Variable 4 KiB-aligned extents
```

1. **Large immutable chunks (`>= 4 MiB` LSM SSTables, EC stripes):**
   contiguous extents, random 4 KiB / 64 KiB `READ_RANGE` via async
   `io_uring` `ReadFixed`, and whole-chunk delete with zero host GC.
2. **Appendable log chunks (Raft / WAL):**
   grow by appending new immutable blocks (never mutating written blocks in
   place, so concurrent reads never race with appends), with group-commit
   flushing and whole-chunk delete on rotation.
3. **Small standalone chunks (4 KiB - 64 KiB PUTs, tail stripes):**
   packed sequentially into lane-owned packed zones with zero internal waste
   and coalesced into sequential `io_uring` `Write` SQEs.

Hardware scaling targets (see [../guides/hardware.md](../guides/hardware.md)
for the closed-form rule across CPU speeds):

| Hardware generation | Drive ceiling | Lanes needed (BW / 4K IOPS) | Dense 12-24 drive server budget |
| --- | ---: | ---: | ---: |
| PCIe 4.0 NVMe | ~7 GB/s, ~1.2M IOPS | 2 / 4 (2-4 on dense CPUs) | 2-4 lanes/drive |
| PCIe 5.0 NVMe | ~14.8 GB/s, ~2.2M IOPS | 3-4 / 8 (4-8 on dense CPUs) | 2-4 lanes/drive |
| PCIe 6.0 NVMe | ~28 GB/s, ~4.5M IOPS | 4-6 / 8-16 | 4-8 lanes/drive |

## 2. Design Rationale (Why This, Not X)

| Decision | Why chosen | Why not the obvious alternative |
| --- | --- | --- |
| Immutable / append-only extents over raw `O_DIRECT` | Eliminates read-vs-append locks, avoids page-cache double buffering, keeps write amplification near `1.0x`, and enables zero-copy `ReadFixed` reads. | POSIX filesystems add inode/journal contention, page-cache memory pressure, and unpredictable fsync/background writeback stalls. |
| Per-shard `morze-mdb` CoW B+tree + async `io_uring` WAL | Driven entirely by non-blocking `io_uring` submissions on the lane's own ring; zero mutexes or cross-lane coordination. | Embedded RocksDB or `redb` on lane hot paths run synchronous `pread64`/`pwrite64`/`fdatasync` and compaction threads that stall reactors and add heavy write amp. |
| Dynamic global `UnitManager` + `shard = pg_id % M`, `lane = shard % K` | Shards pull/return units globally so no lane hits false `ENOSPC`, and restarting with any `K` dividing `M` is zero-copy. | Static per-lane partitions strand free capacity under skew and force data copies whenever lane counts change. |

## 3. How It Works

### Placement & Multi-Lane Steering (UDP + AF_XDP)

Clients and storage nodes compute `(drive, shard, lane)` locally from the
chunk ID and `ClusterMap` (no manual lane selection in callers):

| Mapping step | Formula | Changes on topology event? |
| --- | --- | --- |
| Chunk to PG | `pg_id = chunk_pg(chunk_id, pg_count)` | No (power of two) |
| PG to drives | Weighted HRW over failure domains | Yes (minimal movement) |
| PG to shard | `shard = pg_id % M` | No (fixed at format time) |
| Shard to lane | `lane = shard % K` | Only on restart (zero copy) |

`ClusterMap` publishes `DriveCaps` (`device_class`, `alloc_unit_bytes`,
`lanes`) alongside `map_epoch`. Writes carry the sender's `map_epoch` so lanes
reject stale-epoch retries.

- **UDP (`--bearer udp`):** single UDP port `P` regardless of `K`. All `K`
  lanes bind with `SO_REUSEPORT` and attach a 3-instruction classic BPF
  filter (`SO_ATTACH_REUSEPORT_CBPF`) reading `udp_payload[16] & (K - 1)`
  (no `CAP_BPF` needed, no NIC queue cap).
- **AF_XDP (`--bearer afxdp`):** Linux `xsk_rcv_check()` requires
  `xsk->queue_id == ctx->rx_queue_index`. Lane `i` owns RX/TX queue `i` and
  UDP port `P + i`, keeping independent UMEMs, zero shared rings, and full
  `XDP_ZEROCOPY`. The XDP eBPF program checks `P <= dst_port < P + K` and
  redirects via `XSKMAP[ctx->rx_queue_index]`.
  - Real NICs (ConnectX-6/7, E810, ENA): steer port `P + i` to RX queue `i`:
    `ethtool -N <nic> flow-type udp4 dst-port <P+i> action <i>`.
  - `veth` testbench: `ethtool -L <veth> rx <K> tx <K>` plus `tc` egress on
    the peer veth:
    `tc filter add dev <peer> egress protocol ip flower ip_proto udp dst_port <P+i> action skbedit queue_mapping <i>`.
  - Multi-drive host constraint: one XDP program per NIC, and total lanes per
    NIC must stay `<= NIC_RX_queues` (otherwise cap lanes or use `--bearer udp`).

### On-Disk Layout, Allocation & GC

```text
+---------------+---------------+-----------------------+--------------------+
| Superblock A  | Superblock B  | M shard meta regions  | Global unit pool   |
| 0..4096       | 4096..8192    | (morze-mdb CoW B+tree | unit_count x       |
| MZEX + CRC32  | MZEX + CRC32  |  + delta WALs)        | alloc_unit_bytes   |
+---------------+---------------+-----------------------+--------------------+
```

`UnitManager` runs off-lane and owns the global free-unit pool and async
discard/zone-reset (`BLKDISCARD` or `BLKRESETZONE` for ZNS), communicating with
lanes over lock-free `rtrb` SPSC rings paired with a `UnitDoorbell` eventfd.
Inside each lane, `LaneZoneAllocator` tracks 4 KiB blocks (`Extent` and
`ChunkExtentMeta`):

- **Small writes (`<= 64 KiB`):** pack sequentially into a lane-owned packed
  zone (`ZoneKind::Packed`) coalesced into a single sequential `io_uring`
  write via zero-copy `submit_put_segments` gather + fused CRC32.
- **Large writes (`>= 256 KiB`):** allocate from free-extent bitmap zones
  (1 bit per 4 KiB block + 64-bit summary words for O(1) `tzcnt` search).
  Returns one contiguous extent when available, or greedily gathers the
  largest runs when fragmented to avoid false `ENOSPC`.
- **Background zone cleaning:** runs only on packed small-block zones whose
  live byte ratio falls below watermark. It evacuates surviving blocks to a
  fresh zone and hands the retired unit to `UnitManager` for async discard or
  zone reset. Large whole-zone chunks never undergo GC.

Device-dictated format geometry:

| Device class | Alignment / unit | Write discipline | Reclaim |
| --- | --- | --- | --- |
| Plain NVMe | Default `4-64 MiB` unit | Coalesced packed zones + contiguous large extents | `BLKDISCARD` |
| NVMe FDP | Reclaim Unit (`RU`) size | Tag writes with Placement ID (`RUH`) separating hot vs cold | `BLKDISCARD` whole RUs |
| ZNS NVMe / HM-SMR | `zone_size` / `zone_cap` | Sequential write-pointer appends respecting `max_open_zones` | `BLKRESETZONE` |

## 4. Data/Control Flow & Failure Modes

### Hot-Path Metadata, Durability & Recovery

- **GET:** lane-private lookup -> 1 async `io_uring` `ReadFixed` SQE (falls
  back to pooled `AlignedBufPool` buffers if fixed slots are busy). Zero
  synchronous metadata disk I/O.
- **PUT / APPEND / DELETE ordering:** `KeyPipeline` enforces FIFO per-key
  ordering so an `append` followed by `seal` or a `put` followed by `delete`
  never overtakes an earlier write. Writes follow strict durability ordering:
  `data_write -> sync -> metadata WAL/mdb commit -> sync -> ACK`.
- **FlushPolicy (`--device-flush`):** `durable` (group commit with
  `--durable-commit-ms`), `delayed` (default, `--delayed-sync-ms`), `fsync`,
  or `none` (tests/dev only).
- **Discard & crash safety:** retired units are sent to `UnitManager` only
  after the deleting `morze-mdb` commit is durable, and discarded/reset before
  returning to the free pool. Transient discard errors retry with backoff;
  permanent `EOPNOTSUPP`/`EINVAL` disables further discards and recycles the
  unit.
- **Recovery:** on boot, lanes open the latest valid `MZEX` superblock A/B,
  replay each shard's `morze-mdb` delta WAL tail, and rebuild free-extent
  bitmaps. `snode-fsck` verifies superblocks, shard metadata, and disjoint
  `UnitId` ownership across all `M` shards.

### Hot-Path Rules

Every lane reactor thread strictly enforces:

- Zero `Mutex`, `RwLock`, or cross-thread atomics on hot paths.
- Zero per-op `Vec` allocations (reuse scratch buffers and `AlignedBufPool`).
- Flat slot-indexed completion tables (no SipHash `HashMap` on submit/CQE).
- Zero-copy `submit_put_segments` gather with fused CRC32 on writes and
  `ReadFixed` on reads.
- `reactor::WakeDoorbell` eventfd paired with `prepare_park()` / `finish_park()` so
  parked lanes never wait on long timeouts for unit refills.

## 5. Operator & Verification Notes

Verify `findmnt <dev>` is empty before testing against a raw block device.

```bash
# Format and verify a 4-shard MZEX extent store image
./target/release/snode-fsck format \
  --size-mb 256 --shards 4 --unit-kb 4096 --class nvme ./store.img
./target/release/snode-fsck fsck ./store.img

# Serve with 4 lanes over UDP and durable group-commit flushes
./target/release/snode \
  --device ./store.img --lanes 4 --bearer udp --port 21248 \
  --device-flush durable --durable-commit-ms 2

# Hot-path syscall gate (verifies zero blocking disk syscalls on snode-lane-*)
scripts/check-hotpath-syscalls.sh

# Single-lane ceiling benchmark (mem-4k, nvme-4k, nvme-64k, mem-1m, afxdp)
bash scripts/lane-ceiling.sh
```

Formal models:

- `models/snode/extent_store.qnt` -- multi-lane `M`-shard / `K`-lane dynamic
  resharding, `UnitManager`, discard ordering, and `EpochFence` safety.
- `models/mdb.qnt` -- `morze-mdb` CoW B+tree and delta WAL durability model.
