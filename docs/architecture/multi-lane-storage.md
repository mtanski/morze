# Multi-Lane Extent Storage (`snode`)

`snode` partitions a raw block device into `M` independent shards driven by
`K` shared-nothing lane reactors per drive. Each lane manages variable
4 KiB-aligned extents, segregated small-block packed zones, and per-shard
`morze-mdb` metadata engines over asynchronous `io_uring` `O_DIRECT`.

## 1. Workloads and Hardware Targets

```text
File -> Stripes -> Chunks (per snode) -> Variable 4 KiB-aligned extents
```

`snode` serves three chunk workloads on a single device:

1. Large immutable chunks (`>= 4 MiB` SSTables and EC stripes) use contiguous
   extents, random 4 KiB and 64 KiB `READ_RANGE` reads via asynchronous
   `io_uring` `ReadFixed`, and whole-chunk deletion without host garbage
   collection.
2. Appendable log chunks (Raft and WAL) append new immutable blocks. Previously
   written blocks are not mutated in place, so reads do not race with appends.
   Appends use group-commit flushing and whole-chunk deletion on rotation.
3. Small standalone chunks (4 KiB to 64 KiB PUTs and tail stripes) pack
   sequentially into lane-owned packed zones with no internal waste and
   coalesce into sequential `io_uring` write submission queue entries (SQEs).

Immutable and append-only extents over raw `O_DIRECT` avoid inode and journal
contention as well as page-cache double buffering, keeping write amplification
near `1.0x`. Each shard uses `morze-mdb` to submit metadata I/O asynchronously
on the owning lane's `io_uring` ring without mutexes. A global dynamic unit
pool avoids false `ENOSPC` under shard skew and allows `snode` to restart with
any `K` that divides `M` without copying data.

Hardware scaling targets are summarized below (see
[../guides/hardware.md](../guides/hardware.md) for the closed-form sizing
rule):

| Hardware generation | Drive ceiling | Lanes needed (BW / 4K IOPS) | Dense 12-24 drive server budget |
| --- | ---: | ---: | ---: |
| PCIe 4.0 NVMe | ~7 GB/s, ~1.2M IOPS | 2 / 4 (2-4 on dense CPUs) | 2-4 lanes/drive |
| PCIe 5.0 NVMe | ~14.8 GB/s, ~2.2M IOPS | 3-4 / 8 (4-8 on dense CPUs) | 2-4 lanes/drive |
| PCIe 6.0 NVMe | ~28 GB/s, ~4.5M IOPS | 4-6 / 8-16 | 4-8 lanes/drive |

## 2. Multi-Lane Steering

Clients and storage nodes compute `(drive, shard, lane)` locally from the
chunk ID and cluster map (see
[placement-replication-codes.md](placement-replication-codes.md) for HRW
scoring):

| Mapping step | Formula | Changes on topology event? |
| --- | --- | --- |
| Chunk to PG | `pg_id = chunk_pg(chunk_id, pg_count)` | No (power of two) |
| PG to drives | Capacity-weighted HRW over failure domains | Yes (minimal movement) |
| PG to shard | `shard = pg_id % M` | No (fixed at format time) |
| Shard to lane | `lane = shard % K` | Only on restart (no data copy) |

Write requests carry the sender's `map_epoch`; lanes reject retries that carry
a stale epoch.

With `--bearer udp`, all `K` lanes bind one UDP port `P` with `SO_REUSEPORT`
and attach a 3-instruction classic BPF filter (`SO_ATTACH_REUSEPORT_CBPF`) that
reads `udp_payload[16] & (K - 1)`. This configuration does not require
`CAP_BPF` and is not bounded by a NIC hardware queue count.

With `--bearer afxdp`, Linux `xsk_rcv_check()` requires
`xsk->queue_id == ctx->rx_queue_index`. Lane `i` owns RX and TX queue `i` and
UDP port `P + i` with an independent UMEM and unshared rings, enabling full
`XDP_ZEROCOPY`. An XDP eBPF program matches `P <= dst_port < P + K` and
redirects packets via `XSKMAP[ctx->rx_queue_index]`. On physical NICs
(ConnectX-6/7, E810, and ENA), steering is configured with:

```bash
ethtool -N <nic> flow-type udp4 dst-port <P+i> action <i>
```

On a `veth` testbench, steering is configured with:

```bash
ethtool -L <veth> rx <K> tx <K>
tc filter add dev <peer> egress protocol ip flower ip_proto udp \
  dst_port <P+i> action skbedit queue_mapping <i>
```

Because a NIC attaches one XDP program, the total number of lanes per NIC must
be less than or equal to `NIC_RX_queues`; otherwise operators must cap the lane
count or select `--bearer udp`.

## 3. On-Disk Layout, Allocation, and GC

```text
+---------------+---------------+-----------------------+--------------------+
| Superblock A  | Superblock B  | M shard meta regions  | Global unit pool   |
| 0..4096       | 4096..8192    | (morze-mdb CoW B+tree | unit_count x       |
| MZEX + CRC32  | MZEX + CRC32  |  + delta WALs)        | alloc_unit_bytes   |
+---------------+---------------+-----------------------+--------------------+
```

An off-lane unit manager owns the global free-unit pool and performs
asynchronous discard or zone-reset operations (`BLKDISCARD`, or `BLKRESETZONE`
for ZNS devices). It exchanges unit grants and retirements with lanes over
`reactor::WakeChannel` paired with `reactor::WakeDoorbell`.

Inside each lane, allocation follows write size:

- Small writes (`<= 64 KiB`) pack sequentially into a lane-owned packed zone
  and coalesce into a single sequential `io_uring` scatter-gather write with
  fused CRC32.
- Large writes (`>= 256 KiB`) allocate from free-extent bitmap zones that store
  1 bit per 4 KiB block plus 64-bit summary words for `O(1)` `tzcnt` lookup.
  The allocator returns one contiguous extent when available, or greedily
  gathers the largest runs when fragmented to avoid false `ENOSPC`.
- Background zone cleaning runs only on packed small-block zones that fall
  below the live-byte watermark. Surviving blocks are evacuated to a fresh zone
  and the retired unit is sent to the unit manager for asynchronous discard or
  zone reset. Large whole-zone chunks do not undergo garbage collection.

Device-class geometry and reclaim policies are listed below:

| Device class | Alignment / unit | Write discipline | Reclaim |
| --- | --- | --- | --- |
| Plain NVMe | Default `4-64 MiB` unit | Coalesced packed zones + contiguous large extents | `BLKDISCARD` |
| NVMe FDP | Reclaim Unit (`RU`) size | Tag writes with Placement ID (`RUH`) separating hot vs cold | `BLKDISCARD` whole RUs |
| ZNS NVMe / HM-SMR | `zone_size` / `zone_cap` | Sequential write-pointer appends respecting `max_open_zones` | `BLKRESETZONE` |

## 4. Durability, Recovery, and Hot-Path Invariants

A `GET` performs a lane-private lookup followed by one asynchronous `io_uring`
`ReadFixed` SQE, falling back to pooled aligned buffers when fixed slots are
busy. It performs no synchronous metadata disk I/O.

`PUT`, `APPEND`, and `DELETE` enforce per-key FIFO ordering so an `append`
followed by `seal`, or a `put` followed by `delete`, cannot overtake an earlier
write. Durability follows the strict order:

```text
data_write -> sync -> metadata WAL/mdb commit -> sync -> ACK
```

The `--device-flush` flag selects one of four policies: `durable` (group
commit controlled by `--durable-commit-ms`), `delayed` (the default, controlled
by `--delayed-sync-ms`), `fsync`, or `none` (for tests and development only).

Retired units are handed to the unit manager only after the deleting
`morze-mdb` commit is durable, and are discarded or reset before returning to
the free pool. Transient discard errors are retried with backoff; permanent
`EOPNOTSUPP` or `EINVAL` errors disable further discards and recycle the unit.

On boot, each lane opens the latest valid `MZEX` superblock (A or B), replays
its shard's `morze-mdb` delta WAL tail, and rebuilds the free-extent bitmaps.
`snode-fsck` checks both superblocks, shard metadata, and disjoint unit
ownership across all `M` shards.

Lane reactor threads maintain the following invariants on the hot path:

- They do not acquire `Mutex` or `RwLock` locks or perform cross-thread atomic
  operations.
- They reuse preallocated scratch buffers and aligned buffer pools rather than
  allocating a `Vec` per operation.
- They track in-flight operations in flat slot-indexed completion tables rather
  than SipHash hash maps.
- They use scatter-gather writes with fused CRC32 and `ReadFixed` reads to
  avoid extra buffer copies.
- They pair `reactor::WakeDoorbell` with `io_uring` parking so unit refills
  wake parked lanes immediately rather than waiting on multi-millisecond
  timeouts.

## 5. Operator Commands and Formal Models

Verify that `findmnt <dev>` produces no output before writing to a raw block
device.

```bash
# Format and verify a 4-shard MZEX extent store image
./target/release/snode-fsck format \
  --size-mb 256 --shards 4 --unit-kb 4096 --class nvme ./store.img
./target/release/snode-fsck fsck ./store.img

# Serve with 4 lanes over UDP and durable group-commit flushes
./target/release/snode \
  --device ./store.img --lanes 4 --bearer udp --port 21248 \
  --device-flush durable --durable-commit-ms 2

# Hot-path syscall gate (verifies no blocking disk syscalls on snode-lane-*)
scripts/check-hotpath-syscalls.sh

# Single-lane ceiling benchmark (mem-4k, nvme-4k, nvme-64k, mem-1m, afxdp)
bash scripts/lane-ceiling.sh
```

The following Quint models specify the storage state machines:

- `models/snode/extent_store.qnt` -- multi-lane `M`-shard / `K`-lane dynamic
  resharding, unit management, discard ordering, and epoch fencing.
- `models/mdb.qnt` -- `morze-mdb` CoW B+tree and delta WAL durability.

## See Also

- [placement-replication-codes.md](placement-replication-codes.md) -- HRW
  placement and `encoding_id`
- [../blocks/diskio.md](../blocks/diskio.md) -- block-device and extent-store
  internals
- [../blocks/mdb.md](../blocks/mdb.md) -- `morze-mdb` metadata engine
- [../guides/hardware.md](../guides/hardware.md) -- CPU-to-lane sizing
