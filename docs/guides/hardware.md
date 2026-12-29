# Hardware Sizing and Configuration Guide

This guide covers sizing `snode` lanes, shards, unit sizes, flush policies,
CPU affinity, `RLIMIT_MEMLOCK`, and NIC RX queues across storage media and
CPU generations.

## 1. Closed-Form Lane Sizing Rule

Size serving lanes per drive from the tighter of the IOPS and bandwidth
budgets:

```text
lanes_per_drive = max(ceil(target_iops / per_core_lane_iops),
                      ceil(target_bw   / per_core_lane_bw))
```

Because `snode` steers UDP lanes with a 3-instruction `SO_REUSEPORT` cBPF
mask (`udp_payload[16] & (K - 1)`), `--lanes` must be a power of two in
`{1, 2, 4, 8, 16}` and must divide the formatted `--shards` count. Round
any non-power-of-two result from the formula up to the next valid lane
count (`3 -> 4`, `6 -> 8`).

Why lane count depends on both the drive and the CPU:

- **2 lanes** is the default sweet spot per NVMe SSD on modern high-clock
  CPUs (3.5-5.2 GHz, ~400k-520k ops/s and ~4.5-5 GB/s per lane with CRC32
  enabled). Two lanes reach ~800k-1M ops/s or ~9-10 GB/s without burning
  extra cores on a dense multi-drive host.
- **3-4 lanes (up to 6-8)** are needed either on lower-clocked dense
  storage CPUs (2.0-2.8 GHz Xeon/EPYC/ARM at ~200k-300k ops/s per lane) or
  when targeting peak PCIe 5.0 4K random-read IOPS or full line-rate
  sequential bandwidth.
- **1 lane** is always used for mechanical media (`cmrhdd`, `hmsmr`), where
  seek/head contention or sequential zone-append limits saturate well
  below one core.

## 2. Device-Type x CPU-Speed Configuration Matrix

Format NVMe stores with `--shards 16` (or `8`) once at provisioning time
so `--lanes` can be changed across `1, 2, 4, 8, 16` (or `1, 2, 4, 8`) on
restart with zero data copy (`lane = shard % K`). Code defaults for
`snode-fsck format-extent` are `nvme=8`, `zns=4`, `cmrhdd=1`, `hmsmr=1`.

| Device type | `--class` | Lanes (High-clock >= 4.0 GHz) | Lanes (Mid-clock 2.8-3.9 GHz) | Lanes (Dense <= 2.7 GHz) | `--shards` | `--unit-mib` | `--device-flush` |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| CMR HDD | `cmrhdd` | 1 | 1 | 1 | 1 | 64 | `durable` (or `delayed` on UPS) |
| HM-SMR HDD | `hmsmr` | 1 | 1 | 1 | 1 | 256 (match zone size) | `durable` (or `delayed` on UPS) |
| SATA / PCIe 3.0 NVMe | `nvme` | 1-2 | 2 | 2-4 | 8 | 4-16 | `durable` (PLP) or `delayed` |
| PCIe 4.0 Enterprise PLP NVMe | `nvme` | 2 | 2-4 | 4 | 8 or 16 | 16-64 | `durable` |
| PCIe 5.0 NVMe | `nvme` | 2-4 (4 for peak 4K/BW) | 4 | 4-8 | 16 | 16-64 | `durable` (PLP) or `durable --durable-commit-ms 2` |
| Dense QLC NVMe (60-122 TB) | `nvme` | 2 | 2-4 | 4 | 8 or 16 | 64 | `durable` (PLP) |
| ZNS NVMe | `zns` | 2 | 2-4 | 4 | 4 or 8 | match `zone_cap` (e.g. 64-1024) | `durable` |

Notes:

- **PCIe 5.0 NVMe reference (measured 2026-12-23):** 4 pinned lanes on a
  Ryzen 9800X3D with a Samsung 9100 PRO (`/dev/nvme0n1p4`) reached
  `10.47 GB/s` 64 KiB cold read with CRC32 enabled, `878k-926k` 4 KiB cold
  read IOPS over UDP, and `2.75M` 4 KiB IOPS / `13.17 GB/s` in storage-only
  `diskio` measurements. See [perf.md](perf.md) for the side-by-side
  comparison with the earlier 2026-12-21 `perf.md` snapshot (`9.98 GB/s`,
  `2.30M` 4 KiB IOPS, `13.63 GB/s`).
- **Dense 12-24 drive hosts:** total serving lanes equal
  `drives * lanes_per_drive`. Cap `--lanes` so serving threads stay on
  dedicated physical cores with headroom for OS, NIC IRQs, and background
  workers.
- **`--unit-mib`:** pick a unit size large enough to keep unit tables small
  on 60-122 TB drives (e.g. `64` MiB) and aligned to the device's physical
  zone/RU size on ZNS and HM-SMR drives.

### Why Fixed Shards + Power-of-Two Runtime Lanes

| Choice | Why this | Why not the obvious alternative |
| --- | --- | --- |
| Format `M` shards once, choose `K` lanes at startup (`shard % K`) | You can tune CPU core allocation across `1, 2, 4, 8, 16` lanes on restart with zero data copy or reformat. | Coupling on-disk layout to lane count forces a full drain-and-reformat whenever you move a drive between CPU generations or change lane density. |
| Power-of-two `K` (`1, 2, 4, 8, 16`) | `SO_REUSEPORT` cBPF steers UDP packets to the owning lane in 3 instructions (`udp_payload[16] & (K - 1)`) on a single port `P`. | Arbitrary lane counts require division/modulo in BPF or one UDP port per lane, complicating firewall rules and client endpoint discovery. |

## 3. Durability and Power-Loss Protection (PLP)

Match `--device-flush` to the drive's capacitor protection and rack power
topology:

| Drive / rack class | Recommended flags | Behavior and trade-off |
| --- | --- | --- |
| Enterprise PLP NVMe | `--device-flush durable` | Hardware capacitor backs DRAM write cache (~10-30 us sync latency). Safe crash durability with high write IOPS via pipelined `data -> fdatasync -> wal -> fdatasync` group commit. |
| Consumer non-PLP NVMe (single-node / strict durability) | `--device-flush durable --durable-commit-ms 2` | Batches concurrent writes over a 2 ms group-commit window to amortize slow non-PLP cache flushes while preserving strict `durable` ACK semantics. |
| Consumer non-PLP NVMe (UPS-backed rack, `W >= 2`) | `--device-flush delayed` (default `--delayed-sync-ms 50`) | Acknowledges writes without waiting on per-batch flush barriers and syncs periodically (up to 50 ms window). Relies on replication (`W >= 2`) and UPS power to avoid losing recent acknowledged writes on crash. |

Avoid `--device-flush none` outside ephemeral benchmarks; it disables
crash-durability barriers completely.

## 4. CPU Pinning, `RLIMIT_MEMLOCK`, and NIC Queue Budgets

### Physical core isolation (SMT)

Pin each lane to a distinct physical core and avoid scheduling two lanes
or a lane plus a busy NIC IRQ thread on SMT siblings (on a host with `N`
physical cores, logical CPUs `k` and `k + N` share one core's execution
units and L1/L2 cache). Leave cores reserved for host networking,
management services, and background GC/unit-management threads.

### `RLIMIT_MEMLOCK` per lane

Each attached lane locks DMA-registered memory for `io_uring` and (when
enabled) `AF_XDP`:

| Bearer | Approximate locked memory per lane | Composition |
| --- | ---: | --- |
| `--bearer udp` | `~32 MiB` | Default `FixedReadPool` (`SNODE_FIXED_READ_MIB`, clamped `1..=64`, default `32` MiB) |
| `--bearer afxdp` | `~48 MiB` | `~32 MiB` `FixedReadPool` + `16 MiB` `AF_XDP` UMEM (`4096 x 4096 B`) |

Multiply by total lanes per process (for example, 16 lanes on `AF_XDP`
need at least `~768 MiB` plus ring/metadata headroom). Prefer
`LimitMEMLOCK=infinity` in systemd units or `ulimit -l unlimited` so
`laneio` and `AF_XDP` never have to step down buffer pool sizes.

### `AF_XDP` NIC RX queue budgets

`--bearer afxdp` uses strict 1:1 `queue i <-> lane i` steering on UDP
ports `P .. P + K - 1` (requiring explicit `--port P`). Every lane needs
its own hardware RX/TX queue:

- `total_lanes_per_NIC <= NIC_RX_queues`.
- On a 12-24 drive server (for example, 16 SSDs x 2-4 lanes = 32-64
  lanes), verify available combined queues with `ethtool -l <nic>`.
- ConnectX-6/7 and Intel E810 typically provide up to 64 queues per port;
  steer ports with:
  `ethtool -N <nic> flow-type udp4 dst-port <P+i> action <i>`.
- When `drives * lanes > NIC_RX_queues`, either lower `--lanes` per drive
  or fall back to `--bearer udp`, which uses a single port `P` with
  `SO_REUSEPORT` cBPF and has no NIC queue ceiling.

## 5. Example Format and Launch Commands

Format a PCIe 4.0 / 5.0 NVMe block device with 16 shards and 64 MiB units
so `--lanes` can be tuned across `1, 2, 4, 8, 16` later without reformatting
(`--units` sets the allocation unit count; size it to fit the target
device capacity):

```sh
snode-fsck format-extent /dev/nvme0n1p4 \
  --class nvme \
  --shards 16 \
  --unit-mib 64 \
  --units 16384
```

Launch `snode` with 4 lanes on an enterprise PLP NVMe drive over UDP:

```sh
snode \
  --device /dev/nvme0n1p4 \
  --lanes 4 \
  --bearer udp \
  --bind-ip 10.77.0.1 \
  --port 9000 \
  --device-flush durable
```

Launch on a consumer non-PLP NVMe drive with 2 ms group commit:

```sh
snode \
  --device /dev/nvme0n1p4 \
  --lanes 4 \
  --bearer udp \
  --bind-ip 10.77.0.1 \
  --port 9000 \
  --device-flush durable \
  --durable-commit-ms 2
```

Launch with `AF_XDP` (requires explicit `--port`, sufficient
`RLIMIT_MEMLOCK`, and `lanes <= NIC_RX_queues`):

```sh
snode \
  --device /dev/nvme0n1p4 \
  --lanes 4 \
  --bearer afxdp \
  --bind-ip 10.77.0.1 \
  --port 9400 \
  --device-flush durable
```

Verify a store offline before attaching or after an unclean shutdown:

```sh
snode-fsck fsck /dev/nvme0n1p4
```

See [perf.md](perf.md) for benchmark harnesses and recorded baselines, and
[../architecture/multi-lane-storage.md](../architecture/multi-lane-storage.md)
for the underlying sharded extent and steering architecture.
