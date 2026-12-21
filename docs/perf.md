# Performance baseline

Measured on the dev box (Ryzen 9800X3D, 16 threads, Samsung 9100 PRO,
native kernel 7.0.0-48-generic) at commit `0aeacac`. GB/s below is the
bench convention: chunk bytes in both directions (put + get counted;
write-only or read-only shapes count the transferred direction).

## Integration harness

The harness is `scripts/integration.sh` (`just integration`): it brings
up the veth topology owned by `scripts/veth-test.sh` (netns
`morze-test`, host `morze0` 10.77.0.1 <-> namespace `morze1`
10.77.0.2, default MTU 9000), starts one real `snode` server process
per lane on the host side, runs `snode-bench` inside the namespace
against a named profile from `scripts/profiles/`, and tears everything
down. Prerequisites: passwordless `sudo -n` and python3.

```
just integration list                               # profiles + defaults
just integration run <profile> [--repeat N] [key=value ...]
just integration all  [--repeat N] [key=value ...]  # every profile
just afxdp-bench                                    # AF_XDP vs UDP on veth
```

Run artifacts go to `$RESULTS_DIR` (default
`${XDG_CACHE_HOME:-$HOME/.cache}/morze/integration`). Each run appends
one JSON baseline line to `docs/perf/baselines/<profile>.jsonl` with
box state (commit, kernel, load1, mtu), effective shape, bench `result`,
and optional summed `device` counters (`dev_write_gbs`, `dev_read_gbs`,
`write_amp`, `srv_busy_us_per_op`, `io_enters`).

## Single-lane baselines (`0aeacac`, 1 pinned core, MTU 9000)

All runs below: 1 pinned lane core, MTU 9000, `devW=0.00`, `err=0/0`.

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

Perf breakdown (single-lane server): >85% kernel UDP/IOMMU + AVX-512
CRC32; <10% userspace.

Key transport and storage mechanisms included at `0aeacac`:

- **Storage (`diskio/`)**: `SegmentStore` + `RedbMetaStore`
  (`redb 5.0.1` `RegionBackend` on a dedicated non-`O_DIRECT` fd) +
  pure 4 KiB-aligned `O_DIRECT` data segments with `opcode::ReadFixed`
  (`128 x 64 KiB` registered fixed read-buffer pool,
  `Bytes::from_owner` lease recycling) and strict
  `data_fsync -> meta_sync` barrier ordering.
- **Transport (`shinkansen/`)**: `BatchIoUring` UDP (default) +
  `AF_XDP` (`etherparse 0.21`, `SKB_MODE` fallback on veth,
  `fence(SeqCst)` wakeup), byte-quantum (`UDP_PAYLOAD_MAX`) GSO fair
  pump, trailing-shorter-segment `send_gathers`, in-place `OutboxSlab`,
  `has_tx_backlog()` wait guard, and duplicate pending idempotent
  request suppression (0% wasted `dev_reads`).

## AF_XDP over veth (MTU 1500, `Copy + SKB_MODE`, `just afxdp-bench`)

| Shape | AF_XDP | UDP (`BatchIoUring`) | Ratio / notes |
| --- | ---: | ---: | --- |
| `4k rw 4x16` | 149,125 ops/s (1.22 GB/s, p99 0.39/0.44 ms, ent/op 0.03) | 113,031 ops/s | 1.32x |
| `nvme-4k r 4x16` | 195,768 ops/s (0.80 GB/s, p99 0.48 ms) | 186,333 ops/s | 1.05x |
| `nvme-64k r 2x16` | 21,761 ops/s (1.43 GB/s) | 37,932 ops/s | no GSO/zero-copy on veth |

## Populate write amplification (`RedbMetaStore` + 4 KiB-aligned segments)

| Record size | Write amp | Populate rate | Throughput |
| --- | ---: | ---: | ---: |
| 64 KiB | 1.000x exact | 71,201 ops/s | 4.666 GB/s |
| 4 KiB | 1.000x exact | 218,483 ops/s | 0.895 GB/s |

## Device ceilings (/dev/nvme0n1p4, fio io_uring direct)

| Shape | Rate |
| --- | --- |
| seqwrite 64k QD32 | 13.5 GB/s |
| randwrite 64k QD32 | 13.4 GB/s |
| seqread 64k QD32 | 9.6 GB/s |
| randread 4k QD16 | 391K IOPS (1.57 GB/s) |

## Cold reads

Pair runs can answer gets from the open segment's in-memory staging
buffer. Real device-read numbers come from populating a persistent read
store once (`$READ_STORE_DIR`, default
`~/scratch/integration/read-store`) and restarting a fresh server
process with `--get-only`:

```
just integration run read-populate
just integration run read-cold [--repeat N]
```

Device reads cost no SSD wear; each `read-cold` run appends a JSON
line to `docs/perf/baselines/read-cold.jsonl`.

## Caveats

- Load sensitivity: compare configurations with interleaved A/B runs on
  a quiet box; judge by delta direction rather than single absolutes.
- AF_XDP over veth uses `Copy + SKB_MODE` without GSO or zero-copy;
  MTU 9000 over `AF_XDP` requires multi-buffer `XDP_SG` on 4 KiB-page
  kernels.
- Bench verification is off by default (`--verify` re-enables payload
  checking); perf runs exclude verification CPU.
