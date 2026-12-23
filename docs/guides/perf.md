# Performance baseline

See [hardware.md](hardware.md) for lane sizing, device-type configuration,
durability flags, `RLIMIT_MEMLOCK`, and NIC queue budgets.

Measured on the dev box:
- CPU: Ryzen 9800X3D (16 threads)
- Storage: Samsung 9100 PRO
- Kernel: native `7.0.0-48-generic`

Throughput in GB/s counts chunk bytes in both directions for `rw` shapes, and the transferred direction for write-only or read-only shapes.

## Why These Benchmarks Are Split This Way

- **Veth-pair harness**: Tests real `snode` and `snode-bench` processes across a network namespace without needing multi-node hardware.
- **Cold reads separate from pair runs**: Pair runs can hit the open segment's in-memory staging buffer; `--get-only` after a restart forces real device reads.
- **Raw `fio` device ceilings**: Separates SSD hardware limits from network and userspace overhead.

## Integration harness

`scripts/integration.sh` (`just integration`) drives the veth-pair test harness via `scripts/veth-test.sh`.
- Network namespace: `morze-test`
- Host side: `morze0` (`10.77.0.1`)
- Namespace side: `morze1` (`10.77.0.2`)
- Default MTU: `9000`

The harness starts one `snode` process per lane on the host, runs `snode-bench` inside the namespace against a profile in `scripts/profiles/`, and tears down on exit.
Prerequisites: passwordless `sudo -n` and `python3`.

```sh
just integration list                               # list profiles and defaults
just integration run <profile> [--repeat N] [k=v]   # run one profile
just integration all [--repeat N] [k=v]             # run every profile
just afxdp-bench                                    # compare AF_XDP vs UDP on veth
```

Artifacts are written to `$RESULTS_DIR` (default `${XDG_CACHE_HOME:-$HOME/.cache}/morze/integration`).
Each run appends one JSON line to `docs/perf/baselines/<profile>.jsonl` containing host state (`commit`, `kernel`, `load1`, `mtu`), effective shape, bench `result`, and optional `device` counters (`dev_write_gbs`, `dev_read_gbs`, `write_amp`, `srv_busy_us_per_op`, `io_enters`).

## Single-lane baselines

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

Single-lane server CPU breakdown: >85% kernel UDP/IOMMU and AVX-512 CRC32; <10% userspace.

Active data-path mechanisms in these measurements:
- **Storage (`diskio/`, `blocks/mdb/`)**: `ShardedExtentStore` + `morze-mdb` (sans-IO CoW B+tree + async delta WAL, zero `redb` in `diskio`), 4 KiB-aligned `O_DIRECT` extents, `opcode::ReadFixed` (`128 x 64 KiB` registered buffer pool with `Bytes::from_owner` lease recycling), and strict `data_fsync -> meta_sync` ordering.
- **Transport (`shinkansen/`)**: `BatchIoUring` UDP (default), `AF_XDP` (`etherparse 0.21`, `SKB_MODE` fallback on veth, `fence(SeqCst)` wakeup, 1:1 `queue i <-> lane i` steering via `dst_port = P + i` with `ethtool -N` / `tc skbedit`), byte-quantum (`UDP_PAYLOAD_MAX`) GSO fair pump, trailing-shorter-segment `send_gathers`, in-place `OutboxSlab`, `has_tx_backlog()` wait guard, and duplicate pending idempotent request suppression (0% wasted `dev_reads`).

## Multi-lane `ExtentFs` baselines

Configuration: `/dev/nvme0n1p4`, `K = 4` pinned lane cores, MTU `9000`.

Latest `/dev/nvme0n1p4` measurements:

| Mode / Shape | Result |
| --- | ---: |
| 4L UDP durable 4K `rw` | `r=215.9k` / `w=215.9k` ops/s |
| 4L UDP durable 64K `rw` | 4.70 GB/s |
| 4L UDP 64K read | 9.98 GB/s |
| Storage-only 4K read | 2.30M IOPS |
| Storage-only 64K read | 13.63 GB/s |

Earlier baselines:

| Backend | Shape | Throughput / Ops/s |
| --- | --- | ---: |
| `/dev/nvme0n1p4` (`ExtentFs`, `K = 4`) | 64 KiB GET | 8.31 GB/s |
| `/dev/nvme0n1p4` (`ExtentFs`, `K = 4`) | 4 KiB GET | 462K ops/s |
| `--mem` (`K = 4`) | 64 KiB GET | 8.92 GB/s |

## AF_XDP over veth

Configuration: MTU `9000`, `XDP_USE_SG` (`Copy + SKB_MODE`, `just afxdp-bench`).

| Shape | AF_XDP | UDP (`BatchIoUring`) | Notes |
| --- | ---: | ---: | --- |
| `mem-4k rw` | 192.3K ops/s | - | MTU `9000` `XDP_USE_SG` |
| `ext-4k get` | 246.7K ops/s | - | MTU `9000` `XDP_USE_SG` |
| `mem-64k get` | 4.16 GB/s | 5.15 GB/s | no GSO/zero-copy on veth |
| `ext-64k get` | 3.80 GB/s | 5.07 GB/s | no GSO/zero-copy on veth |

## Populate write amplification

Historical baseline measured with the earlier 4 KiB-aligned segment store (since replaced by `ShardedExtentStore` + `morze-mdb`).

| Record size | Write amp | Populate rate | Throughput |
| --- | ---: | ---: | ---: |
| 64 KiB | 1.000x exact | 71,201 ops/s | 4.666 GB/s |
| 4 KiB | 1.000x exact | 218,483 ops/s | 0.895 GB/s |

## Device ceilings

Raw device (`/dev/nvme0n1p4`) measured with `fio` (`io_uring`, direct).

| Shape | Rate |
| --- | ---: |
| `seqwrite 64k QD32` | 13.5 GB/s |
| `randwrite 64k QD32` | 13.4 GB/s |
| `seqread 64k QD32` | 9.6 GB/s |
| `randread 4k QD16` | 391K IOPS (1.57 GB/s) |

## Cold reads

Pair runs can serve reads from the open segment's in-memory staging buffer.
To measure real device reads, populate a persistent store once in `$READ_STORE_DIR` (default `~/scratch/integration/read-store`) and restart a fresh server, then run `snode-bench` with `--get-only`:

```sh
just integration run read-populate
just integration run read-cold [--repeat N]
```

Device reads incur no SSD wear.
Each `read-cold` run appends a JSON line to `docs/perf/baselines/read-cold.jsonl`.

## Caveats

- Load sensitivity: compare configurations with interleaved A/B runs on a quiet box. Judge by delta direction rather than single absolutes.
- `AF_XDP` over veth uses `Copy + SKB_MODE` without GSO or zero-copy. MTU `9000` multi-buffer `XDP_USE_SG` is now implemented on 4 KiB-page kernels.
- Payload verification is off by default (`--verify` re-enables it). Perf runs exclude verification CPU.
