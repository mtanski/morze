# Multi-Lane Extent Storage

One pinned lane cannot saturate a modern PCIe 5.0 NVMe SSD.
This design splits one raw device into `M` independent shards and `G`
per-lane Allocation Groups (AGs) using variable-length 4 KiB-aligned
extents, segregated small-block packed zones, non-blocking async
`io_uring` metadata WALs, and `K` shared-nothing lane reactors per drive.

## 1. Workload & Storage Hierarchy

Upper layers follow the storage hierarchy:

```text
File -> Stripes -> Chunks (per snode) -> Blocks (on disk)
```

One drive must serve all three resulting chunk workloads at hardware
speed without fighting itself:

1. **Large immutable chunks (`>= 4 MiB` LSM SSTables, EC stripes):**
   contiguous extents, random 4 KiB / 64 KiB `READ_RANGE` via async
   `io_uring` `ReadFixed`, whole-chunk delete with zero host GC.
2. **Appendable log chunks (Raft / WAL):**
   grow by appending **new immutable blocks** (never mutating written
   blocks in place, so in-flight reads never race with appends), frequent
   group-commit `fdatasync` (including single-commit bursts), whole-chunk
   delete on rotation.
3. **Small standalone chunks (4 KiB - 64 KiB PUTs, tail stripes, small files):**
   packed sequentially into lane-owned packed zones with zero internal
   waste and coalesced into large sequential `io_uring` `Write` SQEs.

Hardware scaling targets:

| Hardware generation | Drive ceiling | Lanes needed (BW / 4K IOPS) | Dense 12-24 drive server budget |
| --- | ---: | ---: | ---: |
| PCIe 4.0 NVMe | ~7 GB/s, ~1.2M IOPS | 2 / 4 | 2-4 lanes/drive |
| PCIe 5.0 NVMe | ~14.8 GB/s, ~2.2M IOPS | 3-4 / 8 | 2-4 lanes/drive |
| PCIe 6.0 NVMe | ~28 GB/s, ~4.5M IOPS | 4-6 / 8-16 | 4-8 lanes/drive |
| HM-SMR / CMR HDD | ~250 MB/s, ~200 IOPS | < 0.1 | 1 lane per 4-8 HDDs |

**Gate:** measure storage-only scaling (`Phase 0`) on real NVMe before
claiming end-to-end wins, and keep every benchmark apples-to-apples
(same bearer, MTU, lane count, and flush policy).

## 2. Placement, `DriveCaps`, & Multi-Lane Steering (UDP + AF_XDP)

Every client and storage node computes `(drive, shard, lane)` locally
from the chunk ID and `ClusterMap`:

| Mapping step | Formula | Changes on topology event? |
| --- | --- | --- |
| Chunk to PG | `pg_id = hash(chunk_id) & (PG_COUNT - 1)` | No (`1024` or `4096`) |
| PG to drives | Weighted HRW over `rack -> host -> drive` | Yes (minimal movement) |
| PG to shard | `shard = pg_id % M` | No (fixed at format time) |
| Shard to lane | `lane = shard % K` | Only on restart (zero copy) |

`ClusterMap` publishes `DriveCaps` (`device_class`, `ag_size`,
`zone_size`, `lanes`) alongside `map_epoch`. Every write carries the
sender's `map_epoch` so lanes reject stale-epoch retries.

Callers never manually pick a lane: they only call `put`, `get`,
`append`, and `delete`. `client/snode` reads `lanes = K` (and base port
`P` for AF_XDP) from `DriveCaps` / `HELLO` and routes
`chunk_id -> shard -> lane` transparently.

### UDP (`--bearer udp`)

- Single UDP port `P` regardless of `K`.
- All `K` lanes bind with `SO_REUSEPORT` and attach a 3-instruction
  classic BPF program (`SO_ATTACH_REUSEPORT_CBPF`) reading
  `udp_payload[16] & (K - 1)` (zero `CAP_BPF`, no NIC queue limit).

### AF_XDP (`--bearer afxdp`): 1:1 `queue i <-> lane i`

Linux `xsk_rcv_check()` requires `xsk->queue_id == ctx->rx_queue_index`,
so XDP cannot redirect packets across RX queues. To keep independent
UMEMs, zero shared rings, zero cross-lane handoff, and full
`XDP_ZEROCOPY`:

- Lane `i` (`0..K-1`) owns RX/TX queue `i` and UDP port `P + i`.
- The XDP eBPF program checks `P <= dst_port < P + K` and redirects via
  `XSKMAP[ctx->rx_queue_index]`.
- **Real NICs (ConnectX-6/7, E810, ENA):** hardware flow-director steers
  port `P + i` straight into RX queue `i`:
  `ethtool -N <nic> flow-type udp4 dst-port <P+i> action <i>`.
- **`veth` testbench:** `ethtool -L <veth> rx <K> tx <K>` plus `tc`
  egress on the peer veth:
  `tc filter add dev <peer> egress protocol ip flower ip_proto udp dst_port <P+i> action skbedit queue_mapping <i>`.

Multi-drive (16-SSD) host constraints:

1. **One XDP program per NIC:** deploy either one multi-drive `snode`
   process per host owning the single XDP program + `XSKMAP`, or a
   pinned shared `XSKMAP` / SR-IOV VF per drive.
2. **Hard queue ceiling:** `total_lanes_per_NIC <= NIC_RX_queues`.
   16 SSDs x 1-4 lanes = 16-64 queues fits ConnectX-6/7 and E810. If a
   host exceeds the NIC queue limit, cap lanes per drive or fall back to
   `--bearer udp`.
3. **Multiple slow drives per lane (HDDs):** `--shared-hdd` multiplexes
   `N` independent HDD `LaneExtentStore`s onto one lane's shared
   `laneio::Ring` asynchronously so a slow seek on one drive never
   blocks the others.

## 3. Per-Lane Allocation Groups (AGs), Variable Extents, & Device Geometry

Divide the drive data region into a **dynamic global pool** of
16-64 MiB zones managed by `UnitManager` (no static per-lane space
slicing). Shards pull zones on demand and return empty/compacted zones
globally via `BLKDISCARD` so no lane ever hits `ENOSPC` while other
lanes still have free space. Each allocated zone is tagged with
`owner_shard: u16`, so restarting with any `--lanes K` (`lane = shard % K`)
is zero-copy.

### Device-Dictated Geometry

Format-time geometry follows the physical device instead of hardcoding a
fixed slot size:

| Device class | AG / zone alignment | Write discipline | Reclaim |
| --- | --- | --- | --- |
| NVMe FDP | Reclaim Unit (`RU`) size | Tag writes with per-class Placement ID (`RUH`) for hot packed zones/logs vs cold SSTables/EC stripes | `BLKDISCARD` whole RUs (FTL WAF ~1.0x) |
| ZNS NVMe / HM-SMR | `zone_size` / `zone_cap` | Sequential write-pointer appends; respect `max_open_zones` | `BLKRESETZONE` |
| Plain NVMe | Default `16-64 MiB` zone | Coalesced sequential zone writes + direct contiguous large extents | `BLKDISCARD` |

### Free-Space Tracking

Inside each AG, free space is tracked at **4 KiB block granularity** via
a 2-level hierarchical bitmap:

- 1 bit per 4 KiB block (`32 KiB` RAM per GiB of drive).
- 64-bit summary words for O(1) `tzcnt` contiguous-run search.
- Freeing and neighbor coalescing are O(1) bit flips (no B-tree
  rebalancing or extent-tree locks).

### Extent Metadata

```rust
struct Extent {
    offset_blocks: u64, // 4 KiB block offset on device
    len_blocks: u32,    // contiguous run length in 4 KiB blocks
}

struct ChunkExtentMeta {
    len: u64,
    sealed: bool,
    crc: u32,
    extents: SmallVec<[Extent; 1]>,
}
```

### Allocation & Fragmentation Control

1. **Small writes (`<= 64 KiB` PUTs & small immutable block appends):**
   pack sequentially into a lane-owned 4-16 MiB **packed zone**
   allocated from the AG. Coalesce each round's writes into **1
   sequential `io_uring` `Write` SQE** using zero-copy
   `submit_put_segments` gather + fused CRC32. Segregating small writes
   into packed zones prevents 4 KiB churn from Swiss-cheesing the AG's
   large-extent free space.
2. **Large writes (`>= 256 KiB` / `1 MiB` / `16 MiB`):**
   allocate from the AG's main free space via
   `allocate(want_bytes, min_extent_bytes)`:
   - Return a single contiguous extent when available.
   - When free space is fragmented, greedily assemble the largest
     available runs `>= min_extent_bytes` (falling back to smaller runs
     only when the AG is nearly full) so a 16 MiB chunk fragments
     gracefully into multiple extents instead of failing with false
     `ENOSPC`.
3. **Background zone cleaning (GC):**
   runs **only** on packed small-block zones (and variable-ZNS zones)
   when `live_bytes` drops below watermark (e.g. `< 50%`): evacuate
   surviving live blocks into a fresh zone, `BLKDISCARD` /
   `BLKRESETZONE` the old zone, and flip all its bits free in the AG
   bitmap. Large whole-zone chunks never undergo GC.

## 4. Non-Blocking Metadata (RAM Index + Async `io_uring` WAL + Checkpoints)

Hot-path lane threads must never block on synchronous metadata B-tree
commits (zero `redb` in `diskio`; metadata is backed by `morze-mdb` in
`blocks/mdb`):

- **GET:** 1 lane-private RAM lookup (`FxHashMap`) -> 1 async `io_uring`
  `ReadFixed` SQE. Zero metadata disk I/O.
- **PUT / APPEND / DELETE durability:** each shard writes compact
  append-only metadata records into a per-shard **Metadata WAL**
  submitted asynchronously on the lane's own `io_uring` ring.
- **Pipelined group commit:**
  `data_write -> fdatasync -> wal_write -> fdatasync -> ACK`.
  Concurrent commits batch into one sync; single-commit bursts flush
  immediately without timer stalls; batch `N+1` data writes pipeline
  while batch `N` is syncing.
- **Checkpointing & recovery:** periodically write a compact snapshot of
  each shard's RAM index to a checkpoint zone off the hot path and flip
  the 4 KiB manifest slot atomically. On boot, load the latest
  checkpoint, replay the WAL tail, and rebuild AG free bitmaps from
  live extents. `snode-fsck` verifies zero overlapping extents across
  all `M` shards.

## 5. Hot-Path Discipline & Phased Implementation Plan

Every lane adheres to strict shared-nothing rules:

- Zero `Mutex`, `RwLock`, or cross-thread atomics on hot paths.
- Zero per-op `Vec` allocations (reuse scratch buffers and
  `AlignedBufPool`).
- Flat `token_slot`-indexed completion tables (no SipHash `HashMap` on
  submit/CQE paths).
- In-lane admission queue (`PipeState`) to absorb bursts without
  spurious `CODE_OVERLOADED` refusals.
- Zero-copy `submit_put_segments` gather with fused CRC32 on writes and
  `ReadFixed` with copyout watermark valve on reads.

| Phase | Scope | Exit gate |
| --- | --- | --- |
| 0. Storage-only scaling | No-network AG + 2-level bitmap + packed zone + async WAL microbench on `/dev/nvme0n1p4`. | Confirm local IOPS/GB/s scale across `K = 1, 2, 4`. |
| 1. Variable extents & GC | Replace fixed `Vec<UnitId>` with `SmallVec<[Extent; 1]>`, packed small-block zones, `allocate(want, min_extent)`, and background straggler GC. | Zero space waste on 4K/64K PUTs; fragmented 16 MiB alloc succeeds cleanly. |
| 2. Async WAL & recovery | Per-shard `io_uring` WAL + checkpoint + manifest flip; migrate `durable_acks` and `snode-fsck`. | `SIGKILL` `durable_acks` passes; zero overlapping extents after crash. |
| 3. 1:1 AF_XDP multi-lane | Port-range XDP eBPF (`P..P+K`), per-lane ports in `snode` + `snode-bench`, `tc skbedit` on `morze0`, `ethtool -N` guide for real NICs. | 4-lane AF_XDP steering verified end-to-end on `morze0`. |
| 4. Saturation gate | Apples-to-apples 4K / 64K / 4M PUT, APPEND, and GET on `/dev/nvme0n1p4` (`plp` and `durable`). | Honest numbers recorded in [perf.md](../perf.md). |
