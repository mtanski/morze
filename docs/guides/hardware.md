# Hardware Sizing and Configuration Guide

This manual specifies sizing parameters for `snode` lanes, shards, unit
sizes, flush policies, CPU affinity, `RLIMIT_MEMLOCK`, and NIC RX queues
across storage media and CPU generations.

## Description

### Closed-Form Lane Sizing Rule

The number of serving lanes per drive is determined by the tighter of the
IOPS and bandwidth budgets:

```text
lanes_per_drive = max(ceil(target_iops / per_core_lane_iops),
                      ceil(target_bw   / per_core_lane_bw))
```

`snode` steers UDP lanes with a 3-instruction `SO_REUSEPORT` cBPF mask
(`udp_payload[16] & (K - 1)`). Consequently, `--lanes` must be a power of
two in `{1, 2, 4, 8, 16}` and must divide the formatted `--shards` count.
Round values that are not powers of two up to the next power of two (`3` to
`4`, `6` to `8`).

The on-disk layout uses a fixed shard count `M` formatted once at
provisioning time and mapped to lanes by `lane = shard % K`. Because the
shard count is decoupled from the active lane count, an operator can change
`K` across restarts without copying or reformatting stored data. Power-of-two
values of `K` keep cBPF steering on a single UDP port `P` without modulo
arithmetic or one port per lane.

General lane counts by CPU and media class are as follows:

- High-clock CPUs (3.5-5.2 GHz, approximately 400k-520k ops/s and
  4.5-5 GB/s per lane with CRC32 enabled) typically run 2 lanes per NVMe
  SSD.
- Lower-clocked dense CPUs (2.0-2.8 GHz Xeon, EPYC, or ARM cores at
  approximately 200k-300k ops/s per lane) or PCIe 5.0 drives targeting peak
  4 KiB random-read IOPS and sequential bandwidth run 3-4 lanes (up to 6-8
  lanes).
- Mechanical media (`cmrhdd` and `hmsmr`) run 1 lane, because seek
  contention or zone-append limits saturate below the capacity of one CPU
  core.

### Device-Type and CPU-Speed Configuration Matrix

Format NVMe stores with `--shards 16` (or `8`) once at provisioning time so
that `--lanes` can be changed among `1, 2, 4, 8, 16` (or `1, 2, 4, 8`) on
restart. Code defaults for `snode-fsck format-extent` are `nvme=8`, `zns=4`,
`cmrhdd=1`, and `hmsmr=1`.

| Device type | `--class` | Lanes (High-clock >= 4.0 GHz) | Lanes (Mid-clock 2.8-3.9 GHz) | Lanes (Dense <= 2.7 GHz) | `--shards` | `--unit-mib` | `--device-flush` |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| CMR HDD | `cmrhdd` | 1 | 1 | 1 | 1 | 64 | `durable` (or `delayed` on UPS) |
| HM-SMR HDD | `hmsmr` | 1 | 1 | 1 | 1 | 256 (match zone size) | `durable` (or `delayed` on UPS) |
| SATA / PCIe 3.0 NVMe | `nvme` | 1-2 | 2 | 2-4 | 8 | 4-16 | `durable` (PLP) or `delayed` |
| PCIe 4.0 Enterprise PLP NVMe | `nvme` | 2 | 2-4 | 4 | 8 or 16 | 16-64 | `durable` |
| PCIe 5.0 NVMe | `nvme` | 2-4 (4 for peak 4K/BW) | 4 | 4-8 | 16 | 16-64 | `durable` (PLP) or `durable --durable-commit-ms 2` |
| Dense QLC NVMe (60-122 TB) | `nvme` | 2 | 2-4 | 4 | 8 or 16 | 64 | `durable` (PLP) |
| ZNS NVMe | `zns` | 2 | 2-4 | 4 | 4 or 8 | match `zone_cap` (for example, 64-1024) | `durable` |

On hosts with 12-24 drives, total serving lanes equal
`drives * lanes_per_drive`. Cap `--lanes` so that serving threads remain on
dedicated physical cores with headroom for the operating system, NIC IRQs,
and background workers.

Choose `--unit-mib` large enough to bound unit-table memory on 60-122 TB
drives (for example, `64` MiB). On ZNS and HM-SMR drives, align `--unit-mib`
to the physical zone or reclaim-unit size of the device.

### Durability and Power-Loss Protection (PLP)

Select `--device-flush` according to the capacitor protection of the drive
and the power topology of the rack:

| Drive / rack class | Recommended flags | Behavior and trade-off |
| --- | --- | --- |
| Enterprise PLP NVMe | `--device-flush durable` | Hardware capacitor backs the DRAM write cache (approximately 10-30 us sync latency). Uses pipelined `data -> fdatasync -> wal -> fdatasync` group commit. |
| Consumer non-PLP NVMe (single-node / strict durability) | `--device-flush durable --durable-commit-ms 2` | Batches concurrent writes over a 2 ms group-commit window to amortize slow non-PLP cache flushes while preserving strict `durable` ACK semantics. |
| Consumer non-PLP NVMe (UPS-backed rack, `W >= 2`) | `--device-flush delayed` (default `--delayed-sync-ms 50`) | Acknowledges writes without waiting on per-batch flush barriers and syncs periodically (up to a 50 ms window). Relies on replication (`W >= 2`) and UPS power. |

Do not specify `--device-flush none` outside ephemeral benchmarks, because
it disables crash-durability barriers.

### CPU Pinning, `RLIMIT_MEMLOCK`, and NIC Queue Budgets

#### Physical Core Isolation (SMT)

Pin each lane to a distinct physical core. Do not schedule two lanes, or a
lane and a busy NIC IRQ thread, on SMT siblings. On a host with `N` physical
cores, logical CPUs `k` and `k + N` share execution units and L1/L2 cache.
Reserve separate cores for host networking, management services, and
background garbage-collection or unit-management threads.

#### `RLIMIT_MEMLOCK` per Lane

Each attached lane locks DMA-registered memory for `io_uring` and, when
enabled, `AF_XDP`:

| Bearer | Approximate locked memory per lane | Composition |
| --- | ---: | --- |
| `--bearer udp` | `~32 MiB` | Default `FixedReadPool` (`SNODE_FIXED_READ_MIB`, clamped `1..=64`, default `32` MiB) |
| `--bearer afxdp` | `~48 MiB` | `~32 MiB` `FixedReadPool` + `16 MiB` `AF_XDP` UMEM (`4096 x 4096 B`) |

Multiply the per-lane total by the number of lanes in the process. Sixteen
lanes using `AF_XDP` require at least `~768 MiB` plus ring and metadata
headroom. Set `LimitMEMLOCK=infinity` in systemd unit files or run
`ulimit -l unlimited` so that `laneio` and `AF_XDP` do not step down buffer
pool sizes.

#### `AF_XDP` NIC RX Queue Budgets

The `--bearer afxdp` mode uses 1:1 `queue i <-> lane i` steering on UDP
ports `P .. P + K - 1` and requires an explicit `--port P`. Every lane
requires its own hardware RX/TX queue, so `total_lanes_per_NIC` must not
exceed `NIC_RX_queues`.

On a 12-24 drive server (for example, 16 SSDs with 2-4 lanes each, totaling
32-64 lanes), inspect combined queues with `ethtool -l <nic>`. ConnectX-6/7
and Intel E810 adapters typically provide up to 64 queues per port. Steer
destination ports to queues with:

```sh
ethtool -N <nic> flow-type udp4 dst-port <P+i> action <i>
```

When `drives * lanes` exceeds `NIC_RX_queues`, reduce `--lanes` per drive
or use `--bearer udp`. The UDP bearer operates on a single port `P` with
`SO_REUSEPORT` cBPF steering and imposes no NIC queue ceiling.

## Examples

Format a PCIe 4.0 or 5.0 NVMe block device with 16 shards and 64 MiB units
(`--units` sets the allocation unit count; size it to fit the target device
capacity):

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

Launch `snode` on a consumer non-PLP NVMe drive with a 2 ms group-commit
window:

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

Launch `snode` with `AF_XDP` (requires an explicit `--port`, sufficient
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

## Notes

On the PCIe 5.0 NVMe reference system (Ryzen 9800X3D with a Samsung 9100 PRO
at `/dev/nvme0n1p4`, measured 2026-12-23), 4 pinned lanes reached
`10.47 GB/s` on 64 KiB cold reads with CRC32 enabled, `878k-926k` 4 KiB cold
read IOPS over UDP, and `2.75M` 4 KiB IOPS / `13.17 GB/s` in storage-only
`diskio` measurements. [perf.md](perf.md) compares this snapshot with the
earlier 2026-12-21 baseline (`9.98 GB/s`, `2.30M` 4 KiB IOPS, and
`13.63 GB/s`).

## See Also

[perf.md](perf.md),
[limits.md](limits.md),
[../architecture/multi-lane-storage.md](../architecture/multi-lane-storage.md)
