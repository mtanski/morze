# morze

A scale-out distributed storage system written in Rust for databases, AI/ML
workloads, and general object/file storage.

`morze` combines a thread-per-core `io_uring` storage engine (`snode` + `morze-mdb`), a custom UDP/`AF_XDP` transport (`shinkansen`), optional **RDMA & GPUDirect RDMA** (host-staged fallback unless `dmabuf`/`nvidia-peermem` is active; RDMA throughput is not yet benchmarked in [docs/guides/perf.md](docs/guides/perf.md)), a Raft-coordinated control plane (`cnode`), an LSM-backed distributed filesystem (`lfsnode`), and autonomous erasure-coding repair (`rnode`) -- all in one Rust codebase (ISA-L links into `blocks/ec` builds; `rdma-core` and `libcuda` are opt-in via `dlopen`).

## What It Supports

- **Scale-out cluster architecture**:
  - `snode`: shared-nothing, multi-lane storage daemon backed by `O_DIRECT` extents and per-shard `morze-mdb` CoW B+trees + async delta WALs.
  - `cnode`: Raft-backed control plane (`raft-rs`) managing topology, failure domains, pool policies, leases, and `ClusterMap` epochs.
  - `lfsnode`: distributed non-POSIX filesystem metadata server using sans-IO `morze-lsm` (`MZST` SSTables, Bloom filters, bounded LRU, manifest CAS).
  - `rnode`: stateless worker fleet for autonomous degraded replica and erasure-coding healing with lease fencing.
- **Flexible durability and protection per pool or file**:
  - Replication (`rep:n:w`) and Cauchy Reed-Solomon erasure coding (`ec:k:m`, ISA-L accelerated) with hierarchical failure-domain placement (`rack`, `host`, custom constraints).
  - Configurable `FlushPolicy`: `durable` (group-commit timer, default 2 ms), `fsync` (per-op), `delayed` (bounded window, default 50 ms), and `none` (ephemeral/benchmarking only).
- **High-speed networking (control + data plane)**:
  - `shinkansen`: custom UDP (`BatchIoUring` + GSO fair pump) and `AF_XDP` (1:1 queue-per-lane steering, `XDP_USE_SG` multi-buffer) with flow/stream control, credit pacing, and duplicate idempotent request suppression.
  - **Opt-in RDMA (`--features rdma`)**: single `libibverbs` (`rdma-core`) API supporting hardware **InfiniBand**, hardware **RoCEv2**, and software **SoftRoCE (`rdma_rxe`)** with server-initiated `RDMA_WRITE`/`RDMA_READ`. On `snode`, `GET` reads from registered `laneio` `FixedReadPool` MRs without an extra server copy; `PUT`/`APPEND` pull into pre-registered per-lane `staging_pool` MRs. RDMA throughput is not yet benchmarked in [docs/guides/perf.md](docs/guides/perf.md).
  - **Opt-in GPUDirect RDMA (`client/gpu-rdma`)**: runtime `dlopen("libcuda.so.1")` (zero compile-time CUDA Toolkit requirement), `dmabuf` (`ibv_reg_dmabuf_mr`) primary path, `nvidia-peermem` fallback, and explicit `Strict` (fail without GPU MR registration) vs `AllowHostStaging` (host-staged fallback) modes.
- **Client ecosystem**:
  - Rust: `morze-snode-client`, `morze-fs-client`, `morze-gpu-rdma`, `morze-cnode-client`.
  - C / C++: `morze.h` (`morze-ffi`) and header-only RAII `morze.hpp` with optional `rdma` and `gpu-rdma` features.
  - Python & Go: native PyO3 (`abi3-py312`, Python 3.12+) extension (`morze._native`) (`client/lang/python/`) and `morze.pytorch` checkpointing helpers; Go bindings (`client/lang/go/`).
  - Database integration: `client/tikv-adapter/` bridging TiKV/TiDB directly onto `lfsnode` + `snode`.

## Performance

Measured on a single dev box (Ryzen 9800X3D, Samsung 9100 PRO PCIe 5.0 NVMe `/dev/nvme0n1p4`, native Linux 7.0, MTU 9000). See [docs/guides/perf.md](docs/guides/perf.md) for full baselines and harness caveats.

### Single PCIe 5.0 NVMe Drive (4 Lanes)

| Workload | Result | Notes |
| --- | ---: | --- |
| Storage-only 64 KiB read | **13.63 GB/s** | `io_uring` `ReadFixed` |
| Storage-only 4 KiB read | **2.30M IOPS** | `K = 4` pinned lanes |
| 4-lane UDP 64 KiB read | **9.98 GB/s** | MTU 9000 |
| 4-lane UDP durable 64 KiB `rw` | **4.70 GB/s** | `FlushPolicy::Durable` |
| 4-lane UDP durable 4 KiB `rw` | **215.9k r + 215.9k w ops/s** | 0 sync syscalls on hot path |

### Disk-Backed TiKV + TiDB (7 `snode`s, `err=0`, 21/21 `snode-fsck` clean)

| Mode | `bulk_load` | `oltp_write_c16` | `point_read_c16` | `range_scan_c8` |
| --- | ---: | ---: | ---: | ---: |
| `rep:3:2 durable` | 12,199 rows/s | 1,392 ops/s (p99 17.3 ms) | **34,506 ops/s** (p99 0.88 ms) | 9,216 ops/s |
| `ec:5:2 durable` | 11,554 rows/s | 1,358 ops/s (p99 19.2 ms) | **28,766 ops/s** (p99 1.16 ms) | 9,271 ops/s |
| `rep:3:2 none` | **84,348 rows/s** | **7,387 ops/s** (p99 3.3 ms) | 32,283 ops/s (p99 0.95 ms) | 9,844 ops/s |

## Scaling from CMR HDDs to PCIe 5.0 NVMe & ZNS

One storage engine (`ExtentFs` + `morze-mdb` + `UnitManager`) adapts to every media tier without changing the control plane or client protocol:

| Media Tier | Lane Topology | Allocation & Durability | Typical Pool Role |
| --- | --- | --- | --- |
| **CMR / HM-SMR HDD** | Multiple slow drives multiplexed onto 1 shared lane (`--shared-hdd`) | Sequential append-only units, large write coalescing, `Delayed` / `Durable` flush | High-density cold archival, wide `ec:k:m` pools |
| **SATA / PCIe 3-4 SSD** | 1-2 lanes per drive | 4 KiB-aligned `O_DIRECT` extents, dynamic unit pool, hardware `DISCARD`/TRIM | General-purpose object, LFS metadata, warm tiers |
| **PCIe 5.0 NVMe** | Power-of-2 shared-nothing lanes per drive (`--lanes 4..8`) | Registered `ReadFixed` slab, async `morze-mdb` delta WAL, dynamic cross-lane zone reclamation (no uneven-lane `ENOSPC`) | Databases (TiKV/TiDB), AI training hot tier, low-latency KV |
| **ZNS SSD** | Shared-nothing lanes aligned to device zones | Append-only zone writes, explicit `BLKRESETZONE` reclamation | High write-endurance streaming logs and LSM SSTables |

## Use Cases

- **AI/ML training & checkpointing**: Stream datasets and save/restore model checkpoints between `snode` NVMe and GPU VRAM via `morze-gpu-rdma` (Rust, C++, or Python/PyTorch) with explicit `Strict` (requires direct `dmabuf` or `nvidia-peermem` registration) or `AllowHostStaging` (host-staged fallback for `rdma_rxe`/dev) modes.
- **Distributed SQL & KV databases**: Run TiKV/TiDB over `lfsnode` + `snode` using `rep:3:2 durable` for low-latency Raft WALs and `ec:5:2` for space-efficient compacted SSTables.
- **Scale-out object & file storage**: Multi-tenant pools with failure-domain placement constraints, append-only rolling chunks, online shard split/merge, and autonomous `rnode` repair.
- **Tiered cold-to-hot storage**: Place hot workloads on PCIe 5.0 NVMe pools and cold immutable stripes on shared-lane CMR/HM-SMR HDD pools under a single `cnode` cluster map.

## Correctness & Formal Verification

- **Quint specifications (`models/`)**: Formal state-machine verification for `shinkansen` transport (`models/shinkansen/`), storage durability & extent allocation (`models/snode/`), and RDMA rendezvous + MR slot conservation + crash recovery (`models/rdma_rendezvous/`).
- **Differential torture harnesses**: 50,000-op fuzzing against reference models in both `blocks/mdb` (`morze-mdb`) and `blocks/lsm` (`morze-lsm`).
- **Crash & syscall gates**: Automated `SIGKILL` durable-ack tests (`snode --test durable_acks`), uneven-fill/`ENOSPC` tests (`diskio --test uneven_fill_enospc`), offline `snode-fsck`, and `strace` verification ensuring 0 synchronous disk syscalls (`pwrite64`/`fsync`/`fdatasync`) on attached lane threads.

## Documentation

- **Development & Build Guide**: [docs/guides/development.md](docs/guides/development.md) (architecture diagrams, repository layout, Bazel/Gazelle and Cargo build/test commands, RDMA/Python/C++ builds)
- **Full Design Index**: [docs/README.md](docs/README.md)
- **RDMA & GPUDirect RDMA Design**: [docs/network/rdma.md](docs/network/rdma.md)
- **Multi-Lane Storage Design**: [docs/architecture/multi-lane-storage.md](docs/architecture/multi-lane-storage.md)
- **Performance Baselines**: [docs/guides/perf.md](docs/guides/perf.md)
- **Wire Protocol**: [docs/network/protocol.md](docs/network/protocol.md)
