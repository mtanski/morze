# Performance Baselines

This manual records single-lane, multi-lane, `AF_XDP`, and raw-device
throughput baselines for `snode` along with the integration harness used to
reproduce them.

## Description

All measurements in this manual were collected on the reference development
host:

- CPU: Ryzen 9800X3D (16 threads)
- Storage: Samsung 9100 PRO
- Kernel: native `7.0.0-48-generic`

Throughput in GB/s counts chunk bytes in both directions for `rw` shapes,
and in the transferred direction for write-only or read-only shapes.

The benchmark suite is divided into three categories. The veth-pair harness
exercises `snode` and `snode-bench` processes across a network namespace
without requiring multi-node hardware. Cold-read runs execute `--get-only`
after a server restart so that reads miss the open segment's in-memory
staging buffer and reach the block device. Raw `fio` runs measure SSD
hardware ceilings separately from network and user-space overhead.

### Integration Harness

`scripts/integration.sh` drives the veth-pair harness through
`scripts/veth-test.sh`. The harness creates the `morze-test` network
namespace with `morze0` (`10.77.0.1`) on the host side, `morze1`
(`10.77.0.2`) inside the namespace, and a default MTU of `9000`.

The harness starts one `snode` process per lane on the host, runs
`snode-bench` inside the namespace against a profile from
`scripts/profiles/`, and tears down on exit. Prerequisites are passwordless
`sudo -n` and `python3`.

```sh
./scripts/integration.sh list                               # list profiles and defaults
./scripts/integration.sh run <profile> [--repeat N] [k=v]   # run one profile
./scripts/integration.sh all [--repeat N] [k=v]             # run every profile
./scripts/lane-ceiling.sh afxdp                             # compare AF_XDP vs UDP on veth
```

Artifacts are written to `$RESULTS_DIR` (default
`${XDG_CACHE_HOME:-$HOME/.cache}/morze/integration`). Each run appends one
JSON line to `docs/perf/baselines/<profile>.jsonl` containing host state
(`commit`, `kernel`, `load1`, `mtu`), effective shape, bench `result`, and
optional `device` counters (`dev_write_gbs`, `dev_read_gbs`, `write_amp`,
`srv_busy_us_per_op`, and `io_enters`).

### Single-Lane Baselines

Configuration: 1 pinned lane core, MTU `9000`, `devW=0.00`, `err=0/0`.

| Shape | Ops/s | Throughput | Latency / notes |
| --- | ---: | ---: | --- |
| `mem-4k w  8x16 (128)` | 515,805 | 2.11 GB/s | p99 0.43 ms |
| `mem-4k rw 8x16 (128)` | 236,334 | 1.94 GB/s | p99 0.44 / 0.43 ms |
| `nvme-4k r 4x16 (64)` | 283,244 | 1.16 GB/s | p99 0.34 ms, busy 3.1 us, 1.000x read amp |
| `nvme-4k r 4x32 (128)` | 272,476 | 1.12 GB/s | p99 0.68 ms |
| `nvme-64k r 2x16 (32)` | 71,991 | 4.72 GB/s | p99 0.73 ms, 1.000x read amp |
| `nvme-64k r 4x16 (64)` | 71,792 | 4.71 GB/s | p99 1.16 ms |
| `nvme-64k r 8x16 (128)` | 64,811 | 4.25 GB/s | p99 2.65 ms |
| `mem-1m rw 2x4 (8)` | 2,610 | 5.47 GB/s | p99 2.03 / 2.58 ms |

In single-lane runs, more than 85% of server CPU time is spent in kernel
UDP/IOMMU processing and AVX-512 CRC32, and less than 10% in user space.

The storage path in these measurements uses `ShardedExtentStore` and
`morze-mdb` (a sans-IO CoW B+tree with an async delta WAL, without `redb` in
`diskio`), 4 KiB-aligned `O_DIRECT` extents, and `opcode::ReadFixed`. The
attached `snode` registered buffer pool defaults to `32 MiB`
(`512 x 64 KiB`, controlled by `SNODE_FIXED_READ_MIB`, clamped `1..=64`;
`128 x 64 KiB` is the standalone `laneio::DEFAULT_FIXED_READ_SLOTS` fallback)
with `Bytes::from_owner` lease recycling and strict
`data_fsync -> meta_sync` ordering.

The transport path in `shinkansen/` uses `BatchIoUring` UDP by default and
optionally `AF_XDP` (`etherparse 0.21`, `SKB_MODE` fallback on veth,
`fence(SeqCst)` wakeup, and 1:1 `queue i <-> lane i` steering via
`dst_port = P + i` with `ethtool -N` or `tc skbedit`). It includes a
byte-quantum (`UDP_PAYLOAD_MAX`) GSO fair pump, trailing-shorter-segment
`send_gathers`, an in-place `OutboxSlab`, a `has_tx_backlog()` wait guard,
and duplicate pending idempotent request suppression (0% wasted `dev_reads`).

### Multi-Lane `ExtentFs` Baselines

Configuration: `/dev/nvme0n1p4`, `K = 4` pinned lane cores, MTU `9000` on a
Ryzen 9800X3D with a Samsung 9100 PRO.

| Mode / Shape | 2026-12-21 (`c3449ba`) | 2026-12-23 (`013e8ff`, [hardware.md](hardware.md)) |
| --- | ---: | ---: |
| 4L UDP durable 4K `rw` | `r=215.9k` / `w=215.9k` ops/s | - |
| 4L UDP durable 64K `rw` | 4.70 GB/s | - |
| 4L UDP 4K cold read | - | 878k-926k IOPS |
| 4L UDP 64K read | 9.98 GB/s | 10.47 GB/s (cold read, CRC32 on) |
| Storage-only 4K read | 2.30M IOPS | 2.75M IOPS (`diskio`) |
| Storage-only 64K read | 13.63 GB/s | 13.17 GB/s (`diskio`) |

The two columns come from separate benchmark runs two days apart on the same
hardware (`c3449ba` and `013e8ff`). The 2026-12-23 run reports cold-read UDP
profiles with read-path CRC32 enabled (`10.47 GB/s`, `878k-926k` 4K IOPS) and
a separate `diskio` micro-run (`2.75M` 4K IOPS, `13.17 GB/s` 64K). The
2026-12-21 column captures the initial multi-lane `ExtentFs` bring-up
(`9.98 GB/s`, `2.30M` 4K IOPS, `13.63 GB/s` 64K). Together they define a
4-lane reference envelope of approximately 10-10.5 GB/s over UDP and
2.3-2.8M 4K IOPS / 13.2-13.6 GB/s storage-only for this drive.

Earlier baselines on the same device:

| Backend | Shape | Throughput / Ops/s |
| --- | ---: | ---: |
| `/dev/nvme0n1p4` (`ExtentFs`, `K = 4`) | 64 KiB GET | 8.31 GB/s |
| `/dev/nvme0n1p4` (`ExtentFs`, `K = 4`) | 4 KiB GET | 462K ops/s |
| `--mem` (`K = 4`) | 64 KiB GET | 8.92 GB/s |

### `AF_XDP` over Veth

The table below is a historical snapshot measured at MTU `9000` with
`XDP_USE_SG` (`Copy + SKB_MODE`). The current `./scripts/lane-ceiling.sh
afxdp` script runs at MTU `1500` with `tx-udp-segmentation` disabled on
`morze1` because generic XDP on veth drops `UDP_SEGMENT` GSO frames.

| Shape | AF_XDP | UDP (`BatchIoUring`) | Notes |
| --- | ---: | ---: | --- |
| `mem-4k rw` | 192.3K ops/s | - | historical MTU `9000` `XDP_USE_SG` |
| `ext-4k get` | 246.7K ops/s | - | historical MTU `9000` `XDP_USE_SG` |
| `mem-64k get` | 4.16 GB/s | 5.15 GB/s | no GSO/zero-copy on veth |
| `ext-64k get` | 3.80 GB/s | 5.07 GB/s | no GSO/zero-copy on veth |

### Populate Write Amplification

Historical baseline measured with the earlier 4 KiB-aligned segment store
(since replaced by `ShardedExtentStore` and `morze-mdb`):

| Record size | Write amp | Populate rate | Throughput |
| --- | ---: | ---: | ---: |
| 64 KiB | 1.000x exact | 71,201 ops/s | 4.666 GB/s |
| 4 KiB | 1.000x exact | 218,483 ops/s | 0.895 GB/s |

### Device Ceilings

Raw device ceilings on `/dev/nvme0n1p4` measured with `fio` (`io_uring`,
direct):

| Shape | Rate |
| --- | ---: |
| `seqwrite 64k QD32` | 13.5 GB/s |
| `randwrite 64k QD32` | 13.4 GB/s |
| `seqread 64k QD32` | 9.6 GB/s |
| `randread 4k QD16` | 391K IOPS (1.57 GB/s) |

### Cold Reads

To measure device reads without hitting the open segment's in-memory staging
buffer, populate a persistent store once in `$READ_STORE_DIR` (default
`~/scratch/integration/read-store`), restart a fresh server, and run
`snode-bench` with `--get-only`:

```sh
./scripts/integration.sh run read-populate
./scripts/integration.sh run read-cold [--repeat N]
```

Device reads incur no SSD wear. Each `read-cold` run appends a JSON line to
`docs/perf/baselines/read-cold.jsonl`.

## Caveats

- Load sensitivity: compare configurations with interleaved A/B runs on a
  quiet host, judging by delta direction rather than single absolute values.
- `AF_XDP` over veth uses `Copy + SKB_MODE` without GSO or zero-copy.
  MTU `9000` multi-buffer `XDP_USE_SG` is supported on 4 KiB-page kernels.
- Client-side byte verification in `snode-bench` (`--verify`) is disabled by
  default, so benchmark runs exclude client verification CPU. Server-side
  read-path payload CRC checking (`--verify-on-read` /
  `SNODE_VERIFY_READ_CRC`) is enabled by default and can be disabled with
  `--no-verify-read-crc`.

## See Also

[hardware.md](hardware.md),
[limits.md](limits.md)
