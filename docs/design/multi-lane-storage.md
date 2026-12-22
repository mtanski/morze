# Multi-Lane Fixed-Unit Storage

One pinned lane cannot saturate a modern PCIe 5.0 NVMe SSD.
This design splits one raw device into `M` independent `RedbMetaStore`
shards backed by a shared pool of fixed-size storage units (`UnitId`s)
and executed across `K` lock-free, atomic-free lane reactors per drive.

Inspired by Google Colossus `D`, Meta Tectonic, Ceph Crimson/SeaStore,
WEKA, and VAST Data, `snode` stays thin and predictable: it serves
append-only, range-readable, whole-deleted chunks with **zero blind
local GC** on the primary path.

## 1. Why & Hardware Math

A single lane hits a CPU wall before a PCIe 5.0 SSD runs out of
bandwidth or IOPS.
Adding cores with shared locks, shared atomics, or a shared database
trades contention for latency spikes.

| Metric | Single-lane measured | PCIe 5.0 NVMe target | Gap |
| --- | ---: | ---: | ---: |
| 64 KiB read throughput | 4.72 GB/s | 14.8 GB/s | 3.1x |
| 4 KiB read IOPS | 283K IOPS | 1.85-2.2M IOPS | 6.5-7.8x |

Why `M = 8` on NVMe instead of `M = 16`:

| Hardware generation | Drive ceiling | Lanes needed (BW / 4K IOPS) | Dense 12-24 drive server budget |
| --- | --- | --- | --- |
| PCIe 4.0 NVMe | ~7 GB/s, ~1.2M IOPS | 2 / 4 | 2-4 lanes/drive |
| PCIe 5.0 NVMe | ~14.8 GB/s, ~2.2M IOPS | 3-4 / 8 | 2-4 lanes/drive |
| PCIe 6.0 NVMe | ~28 GB/s, ~4.5M IOPS | 4-6 / 8-16 | 4-8 lanes/drive |
| HM-SMR / CMR HDD | ~250 MB/s, ~200 IOPS | < 0.1 | 1 lane per 4-8 HDDs |

In a 24-drive server, `16` lanes/drive would demand `384` cores.
Setting `M = 8` on NVMe (`K in {1, 2, 4, 8}`, typical `K = 2` or `4`)
halves metadata regions, standby units, and open-unit slack while
covering PCIe 5.0 and PCIe 6.0.

Premise check before wiring everything end-to-end:

- **Measure storage-only scaling first.** Confirm the local disk path
  scales with lanes before coupling network changes.
- **Avoid log-on-log write amplification.** Upper layers know which
  logs, stripes, and objects expire together. When `snode` tries to
  compact mixed lifetimes underneath them, it wastes most of its I/O
  copying live bytes.

Deterministic simulation evidence (`1 TiB` logical drive, 10% FTL OP,
64 MiB erase blocks, `K = 16`):

| Workload | Policy | LiveU% | IntFrag | HostWA | FtlWA | TotalWA | GcTax% |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `W1 colossus-log` | `seg-256m-greedy` | 88.5% | 0.0% | 4.92 | 1.00 | 4.93 | 79.7% |
| `W1 colossus-log` | `seg-256m-hotcold` | 91.2% | 0.0% | 5.63 | 1.00 | 5.63 | 82.3% |
| `W1 colossus-log` | `extent-4m` | 91.1% | 1.0% | 1.00 | 1.00 | 1.00 | 0.0% |
| `W1 colossus-log` | `zoned-256m-1to1` | 54.8% | 45.2% | 1.00 | 1.00 | 1.00 | 0.0% |
| `W4 skewed-16lane` | `seg-256m-hotcold` | 85.3% | 0.0% | 12.22 | 1.03 | 12.55 | 91.8% |
| `W4 skewed-16lane` | `extent-4m` | 80.5% | 19.5% | 1.00 | 1.00 | 1.00 | 0.0% |

Fixed-size `4 MiB` direct extents deliver **`1.00x` TotalWA** and
**`1.0%` internal fragmentation** on Colossus-style logs with zero host
GC. Packing large chunks into fixed `256 MiB` segments wasted ~80% of
I/O on GC purely from tail mismatch.

## 2. Coordination-Free Placement, `DriveCaps`, & Single-Port Steering

Every client and storage node computes `(drive, shard, lane)` locally
from the chunk ID and `ClusterMap`. No central coordinator sits on
the data path.

```text
+-------------+     hash & mask     +---------------+
|  chunk_id   | ------------------> |     pg_id     |
|   (128 b)   |   (1024 or 4096)    | (power of 2)  |
+-------------+                     +-------+-------+
                                            |
                          weighted HRW over | failure domains
                          (rack -> host -> drive)
                                            v
+-------------+     pg_id % M       +---------------+
|    shard    | <------------------ |     drive     |
|  (0..M-1)   |    (M per drive)    |  (DriveCaps)  |
+------+------+                     +---------------+
       |
       | shard % K (per drive)
       | (runtime K in {1,2,4,8})
       v
+-------------+
|    lane     |
|  (0..K-1)   |
+-------------+
```

| Mapping step | Formula | Changes on topology event? |
| --- | --- | --- |
| Chunk to PG | `pg_id = hash(chunk_id) & (PG_COUNT - 1)` | No (`1024` or `4096`) |
| PG to drives | Weighted HRW over `rack -> host -> drive` | Yes (minimal movement) |
| PG to shard | `shard = pg_id % M` | No (fixed at format time) |
| Shard to lane | `lane = shard % K` | Only on restart (zero copy) |

### `DriveCaps` and Epoch Fencing

Different drives have different native unit sizes and lane counts.
`ClusterMap` publishes `DriveCaps` per drive alongside `map_epoch`:

- `device_class`: `Nvme`, `Zns`, `Cmrhdd`, or `HmSmr`.
- `alloc_unit_bytes`: native fixed unit size (`4 MiB`, `zone_cap`, etc.).
- `lanes: u8`: active lane count `K` on the drive's single port.

Every write carries the sender's `map_epoch`. A lane rejects writes
whose `map_epoch` is behind the node's installed epoch so delayed
retries cannot land on the wrong shard.

### Single-Port `SO_REUSEPORT` + eBPF Steering

Exposing `base_port + lane` breaks clients whenever `K` changes.
Each drive exposes **one UDP port** regardless of `K`:

- **Kernel UDP (`SO_REUSEPORT` + `SO_ATTACH_REUSEPORT_CBPF`).** All `K`
  lanes bind to the same `(ip, port)`. An attached classic BPF program
  (4 JIT-compiled instructions, no `CAP_BPF` required) picks the socket
  index from `udp_payload[16] & (K - 1)`.
- **AF_XDP (`XdpRedirectProg`).** Redirects packets via
  `ctx->rx_queue_index` (unmasked, satisfying Linux `xsk_rcv_check` for
  `K >= 1`; queues `>= K` fall through to `XDP_PASS`).
- Power-of-two `K` keeps both `shard % K` balanced and steering
  division-free.

## 3. Unified Fixed-Unit Extent Model & Chunk Contract

Every drive is divided into fixed-size `UnitId`s of `alloc_unit_bytes`.
Fixed-size units eliminate external fragmentation, AVL/buddy extent
trees, and coalescing: any free `UnitId` satisfies any chunk's next
extent.

### On-Disk Region Layout

```text
0       4K      8K                                    data_offset
+-------+-------+---------+---------+-----+---------+--------+--------+-----+--------+
| SB A  | SB B  | Redb S0 | Redb S1 | ... | Redb SM | Unit 0 | Unit 1 | ... | Unit N |
| MZSB  | bkup  | shard 0 | shard 1 |     | shard M | O_DIR  | O_DIR  |     | O_DIR  |
+-------+-------+---------+---------+-----+---------+--------+--------+-----+--------+
                |<--- M x RedbMetaStore regions --->|<--- Fixed-Size Unit Pool ----->|
```

- `data_offset` rounds up to the next `alloc_unit_bytes` (or zone)
  boundary after `8 KiB + M * region_size`.
- Each shard `0..M-1` owns an independent `RegionBackend` slice and
  its own `redb::Database`. No two shards share a write transaction
  or B-tree page.
- All `M` regions open with `set_check_integrity_on_open(true)`. If
  any shard fails verification, startup refuses to run.

### Device-Class Defaults

| Device class | `alloc_unit_bytes` | `M` / `K` | Reclaim (`discard_range`) | Notes |
| --- | --- | --- | --- | --- |
| Standard / FDP NVMe | `4 MiB` (or `16 MiB`) | `M=8`, `K=1..8` | `BLKDISCARD` | In-place reuse, 0 host GC |
| CMR HDD | `16-64 MiB` | `M=1`, `K=1` | No-op | Large extents limit seeks |
| ZNS NVMe | `zone_cap` (`1-2 GiB`) | `M=4`, `K=1..4` | `BLKRESETZONE` | Requires conventional zone |
| HM-SMR HDD | `zone_size` (`256 MiB`) | `M=1`, `K=1` | `BLKRESETZONE` | Conventional zones hold `redb` |

Notes for zoned devices (`host-managed`):

- Size units from `zone_cap`, not `zone_size`, when `zone_cap` is
  smaller.
- Enforce `MAX_INFLIGHT_PER_ZONE = 1` (or `IOSQE_IO_LINK`) per open
  zone so writes never overtake the write pointer.
- One future lane loop can multiplex 4-8 HDDs on a single core.

### Zoned Devices: 256 MiB HM-SMR vs. Variable ZNS Packing & GC

HM-SMR HDDs and ZNS NVMe SSDs both require sequential writes and
whole-zone reset, but their geometry differs enough to warrant distinct
contracts:

- **HM-SMR (fixed `256 MiB` block requirement).** Drive zones are
  standardized at `zone_cap == zone_size == 256 MiB`. Each `UnitId` maps
  1:1 to one zone and one logical `256 MiB` chunk/EC shard. `DELETE`
  returns the zone directly to `UnitManager` for `BLKRESETZONE` with
  zero host copy.
- **Variable ZNS (packing standardized chunks).** ZNS drives vary across
  vendors and often have `zone_cap < zone_size` (for example,
  `zone_size = 2 GiB`, `zone_cap = 1077 MiB`). Rather than leaking
  drive-specific zone sizes into `ClusterMap` or `k+m` EC stripes:
  - Separate `zone_stride_bytes` (`zone_size`) from usable `zone_cap`
    via `BLKREPORTZONE` at format/open time.
  - Pack standardized logical chunks (`64 MiB` or `256 MiB`)
    sequentially into open ZNS zones, recording `(zone_id, zone_offset)`
    in extent metadata.
  - Enforce `max_open_zones` / `max_active_zones` per drive by sealing
    or rejecting new open writers before hitting the hardware cap.
- **ZNS zone GC.** Maintain per-zone `live_chunks` / `live_bytes` in
  `UnitManager` / shard metadata:
  - **Fast path (zero copy):** when `DELETE` drops `live_chunks == 0`,
    immediately issue `BLKRESETZONE` and return the zone to the free
    pool.
  - **Straggler evacuation:** only when free zones fall below a
    watermark, pick the lowest-utilization full zone and evacuate its
    remaining live chunks (either locally to a fresh open zone or by
    signaling the upper layer to rewrite them), then `BLKRESETZONE` the
    emptied zone.

### Chunk RPC Contract (Colossus `D` / Tectonic Style)

`snode` exposes a small, append-only chunk interface instead of
running blind compaction over mixed small blobs:

- `CREATE(chunk_id)`: allocates chunk metadata in the owning shard.
- `APPEND(chunk_id, offset, data)`: offset-checked sequential append
  into the chunk's tail unit. When a unit fills, the lane pops the
  next `UnitId` from its local standby cache.
- `READ_RANGE(chunk_id, offset, len)`: O(1) lookup via
  `extents[offset / alloc_unit]` at `offset % alloc_unit`.
- `SEAL(chunk_id)`: marks the chunk immutable.
- `DELETE(chunk_id)`: removes the chunk entry and returns all of its
  `UnitId`s directly to `UnitManager` for async discard and in-place
  reuse. **Zero host bytes copied.**

### Metadata Sizing & `DELETE` Headroom

Each shard stores `chunk_id -> { len, sealed, crc, extents: [UnitId] }`.
Because chunks are coarse (`>= 4 MiB` on NVMe, `zone_cap` on ZNS/SMR),
metadata is 100-1000x smaller than a 4 KiB object store:

- On a `16 TB` NVMe drive with `4 MiB` extents, `M = 8` regions of
  `64 MiB` (`512 MiB` total, **0.003%** of drive) comfortably hold
  millions of chunk and extent entries at `195 B` measured overhead.
- Each shard enforces a **metadata headroom floor** (reject new
  `CREATE`/`APPEND` at ~90% of its `RedbMetaStore` region) so CoW
  `DELETE` commits can always execute even when a shard is full.

### Wire & On-Disk Contracts

- **Device geometry:** `DeviceClass` (`Nvme`, `Zns`, `CmrHdd`,
  `HmSmr`), `alloc_unit_bytes`, `unit_count`, `shard_count` (`M`),
  `shard_meta_len`, and `data_offset`.
- **Extent metadata:** `UnitId = u32` and
  `ChunkExtentMeta { len: u64, sealed: bool, crc: u32, extents: Vec<UnitId> }`.
- **`UnitManager` SPSC messages:**
  `LaneToMgr::{Refill { lane, want }, Release { lane, units }}` and
  `MgrToLane::Grant { units }`.

## 4. Zero-Lock Per-Lane Execution & Async `UnitManager`

A mutex-guarded `SegmentAllocator` on the lane hot path risks
rollover stalls, empty-pool deadlocks, and noisy-neighbor starvation.
Instead, each lane holds a private SPSC-fed standby cache backed by
one background `UnitManager` thread.

```text
Lane L (pinned core, never blocks)          UnitManager (1 background thread)
----------------------------------          ---------------------------------
local_standby: VecDeque<UnitId>   <--SPSC-- flat free-unit list/bitmap (no mutex)
  - rollover = pop_front() (~2 ns)          runs async discard_range off-lane:
  - empty -> ENOSPC immediately   --SPSC-->   BLKDISCARD / BLKRESETZONE / PUNCH_HOLE
```

- **Exclusive shard ownership.** Lane `L` owns `{ s in 0..M | s % K == L }`.
  Each lane keeps private `FxHashMap`, `RedbMetaStore` handles,
  `O_DIRECT` fd, `io_uring` ring, and `ReadFixed` pool.
- **Zero locks, zero atomics on the hot path.** Unit rollover is
  `local_standby.pop_front()` (~2 ns), followed by a non-blocking
  `Refill` message over `rtrb` SPSC.
- **Tiny allocator footprint.** On a `16 TB` drive with `4 MiB` units
  (`4M` units), a free bitmap takes just **`512 KiB` of RAM**.
- **Full-drive behavior.** When `local_standby` is empty (drive is
  genuinely full), `CREATE`/`APPEND` returns `ENOSPC` immediately.
  The reactor never blocks: `READ_RANGE`, `DELETE`, heartbeats, and
  scrub continue at full speed. As soon as `DELETE` returns units and
  async discard finishes, `UnitManager` refills standbys and writes
  resume automatically.

## 5. Dynamic Core Scaling, Durability & Recovery

Changing `K` on restart reassigns which lane opens which
`RedbMetaStore` shards (`shard % K == L`) with zero data movement:

```text
K = 1:  Lane 0 owns [0..7]
K = 2:  Lane 0 owns even, Lane 1 owns odd
K = 4:  Each lane owns 2 shards
K = 8:  Each lane owns 1 shard
```

Durability rules:

- **Per-shard write ordering.** Every shard keeps strict
  `data_fsync -> meta_sync` ordering (see
  [metadata-store-v2.md](metadata-store-v2.md)). Note that on regular
  files, `fsync` flushes the shared inode, and on raw block devices,
  it flushes the device write cache; lanes share underlying flush
  latency under `Fsync`.
- **Standby units are stateless on crash.** A `UnitId` sitting in
  `local_standby` is unreferenced on disk until committed by a shard.
  Crashing drops the cache cleanly with zero leaked space.
- **`DELETE` -> `discard` -> `reuse` ordering.**
  1. Commit `DELETE(chunk_id)` durably in the owning shard's
     `RedbMetaStore` (even under `Delayed` / `Plp`).
  2. Push the freed `UnitId`s to `UnitManager` over SPSC.
  3. Wait for async `discard_range` completion.
  4. Return the `UnitId`s to the free list for reuse.
- **Safe startup rebuild.** Open all `M` shards with
  `set_check_integrity_on_open(true)`. Mark every `UnitId` free only
  if zero shards reference it. `snode-fsck` checks all `M` shards and
  verifies that no two shards claim the same `UnitId`.

## 6. Higher-Layer Primitives: S3 & NVMe-oF / PD

Keeping `snode` focused on append-only fixed-unit chunks lets one
shared mid-layer serve both S3 and block storage (NVMe-oF / PD):

```text
+---------------------------+     +---------------------------+
|      S3 Object Store      |     |   NVMe-oF / Block (PD)    |
|  buckets, multipart, TTL  |     |  LBA -> (chunk, off, len) |
+-------------+-------------+     +-------------+-------------+
              |                                 |
              +----------------+----------------+
                               v
+-------------------------------------------------------------+
|       Shared Distributed Primitives (Client / Mid-Layer)    |
|  1. ClusterMap & Placement (PG -> HRW -> DriveCaps + epoch) |
|  2. Replicated / EC Append-Only Chunk Stream                |
|     (r=3 quorum writes, k+m EC stripes, hedged range-reads, |
|      lifetime-aware compaction & VAST-style tiering)        |
|  3. Epoch / Lease Fencing + Catalog / Metadata Service      |
+------------------------------+------------------------------+
                               |  shinkansen RPC
                               v
+-------------------------------------------------------------+
|            snode (Colossus D-style chunkserver)             |
|  CREATE / APPEND(off) / READ_RANGE(off, len) / SEAL / DELETE|
|  DriveCaps, M shards, K lanes, async UnitManager, scrub     |
+-------------------------------------------------------------+
```

- **NVMe-oF / PD:** appends small writes to an `r=3` NVMe chunk
  stream, maintains an LBA-to-`(chunk_id, offset, len)` map, and
  compacts cold live blocks into `k+m` EC chunks aligned to
  `alloc_unit_bytes` before deleting old log chunks whole.
- **S3:** packs small objects into append-only streams; maps large
  objects (`>= 4 MiB`) straight to dedicated chunks/EC stripes so
  `DELETE` frees whole chunks with zero copying.
- **VAST-style tiering:** hot writes land on fast TLC NVMe; cold
  compacted stripes flush sequentially to QLC or HM-SMR matched to
  `zone_cap`.

## 7. Implementation & Verification Plan

| Phase | Scope | Exit gate |
| --- | --- | --- |
| 0. Storage-only scaling | Run a no-network multi-lane benchmark on the target NVMe box. | Confirm disk path scales with lanes before full wiring. |
| 1. `UnitManager` + fixed-unit chunks | Add background `UnitManager` with `rtrb` SPSC standbys and async `discard_range`; implement `CREATE`/`APPEND`/`READ_RANGE`/`SEAL`/`DELETE` over fixed `UnitId`s. | Zero locks on rollover; `1.00x` Host WA on delete/reuse; `ENOSPC` fails fast without blocking reads/deletes. |
| 2. `M` shard regions + recovery | Format `M = 8` (NVMe) / `4` (ZNS) / `1` (HDD) `RedbMetaStore` regions with metadata headroom floor; enforce integrity check on open and disjoint `UnitId` `snode-fsck`. | Power-loss torture suite passes; corrupt shard refuses startup; zero leaked or double-owned units. |
| 3. Multi-lane reactor + steering | Spawn `K` lanes/drive on one UDP port (`SO_REUSEPORT` eBPF / `XdpRedirectProg`), advertise `DriveCaps` + `map_epoch` fencing. | Cross-`K` restart (`K = 4 -> 1 -> 8`) preserves every chunk with zero copy. |
| 4. Saturation & zoned tests | Sweep `K = 1, 2, 4, 8` on 1 NVMe drive; verify `zone_cap` and `BLKRESETZONE` on emulated ZNS/HM-SMR. | Baseline recorded in [perf.md](../perf.md). |
