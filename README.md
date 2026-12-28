# morze

`morze` is a distributed storage platform written in Rust for AI and modern neo-clouds. It runs as a single Cargo and Bazel monorepo covering raw chunk storage, networking, Raft control plane, distributed filesystem, repair workers, and a built-in SQL metadata database (`dbnode`).

## Use Cases

- **Fast AI feeding:** Stream model weights, checkpoints, and KV caches over RDMA and GPUDirect RDMA.
- **Training and RL data:** Store pretraining corpora, datasets, and RL environments across NVMe and high-density HDD pools.
- **Metadata and control planes:** Run service catalogs, snapshot indexes, and volume lineage on the built-in SQL database (`db/` / `dbnode`).
- **Object storage and snapshots (coming):** S3-compatible object storage with snapshot packing on top of `snode` and `dbnode`.
- **Remote disks over NVMe-oF (coming):** Thin-provisioned, snapshottable remote block volumes backed by `snode` and `dbnode`.

## Architecture

| Component | Role |
| --- | --- |
| `snode` | Thread-per-core `io_uring` storage daemon storing immutable and appendable chunks on `O_DIRECT` extents. |
| `cnode` | Raft-backed control plane managing cluster topology, failure domains, pool policies, and leases. |
| `rnode` | Stateless worker fleet that heals degraded replicas and erasure-coded stripes. |
| `lfsnode` | Non-POSIX distributed filesystem metadata server backed by `morze-lsm` and `snode`. |
| `dbnode` (`db/`) | Range-partitioned SQL tablet server built on `turso_core`, `morze-lsm`, `morze-log`, and `snode`. |

Key building blocks:

- **Protection & durability:** Per-pool replication (`rep:n:w`), Reed-Solomon (`ec:k:m`, ISA-L), or Uniform LRC (`ulrc:k:l:g`) with configurable `FlushPolicy` (`durable`, `fsync`, `delayed`, `none`).
- **Networking:** Custom UDP/`AF_XDP` transport (`shinkansen`) plus opt-in RDMA (IB, RoCEv2, SoftRoCE) and GPUDirect RDMA (`dmabuf` / `nvidia-peermem`, with host-staged fallback for EC/ULRC and dev setups).
- **Clients:** Rust, C/C++ (`morze.h`, `morze.hpp`), Python (PyO3 + PyTorch helpers), and Go.

## Performance

Verified to run at full PCIe 5.0 NVMe device speed on a single Samsung 9100 PRO drive (4 pinned `io_uring` lanes: 13.63 GB/s 64 KiB read, 2.30M 4 KiB IOPS, and 9.98 GB/s 4-lane UDP read with zero synchronous disk syscalls on the hot path). See [docs/guides/perf.md](docs/guides/perf.md) for full NVMe and TiKV/TiDB baselines and [docs/db/README.md](docs/db/README.md) for `dbnode` benchmarks.

## Scaling from CMR HDDs to PCIe 5.0 NVMe & ZNS

One storage engine (`ExtentFs` + `morze-mdb` + `UnitManager`) adapts to every media tier without changing the control plane or client protocol:

| Media Tier | Lane Topology | Allocation & Durability | Typical Pool Role |
| --- | --- | --- | --- |
| **CMR / HM-SMR HDD** | Multiple slow drives multiplexed onto 1 shared lane (`--shared-hdd`) | Sequential append-only units, large write coalescing, `Delayed` / `Durable` flush | High-density cold archival, wide `ec:k:m` / `ulrc` pools |
| **SATA / PCIe 3-4 SSD** | 1-2 lanes per drive | 4 KiB-aligned `O_DIRECT` extents, dynamic unit pool, hardware `DISCARD`/TRIM | General-purpose object, LFS/DB metadata, warm tiers |
| **PCIe 5.0 NVMe** | Power-of-2 shared-nothing lanes per drive (`--lanes 4..8`) | Registered `ReadFixed` slab, async `morze-mdb` delta WAL, dynamic cross-lane zone reclamation | Databases (`dbnode`, TiKV/TiDB), AI training hot tier, KV caches |
| **ZNS SSD** | Shared-nothing lanes aligned to device zones | Append-only zone writes, explicit `BLKRESETZONE` reclamation | High write-endurance streaming logs and LSM SSTables |

## Correctness

- **Formal models:** Quint specifications under `models/` and `db/models/` covering transport, durability, RDMA rendezvous, splits/failover, outbox GC barriers, and `ShardZero` election.
- **Testing:** Differential fuzzing (`mdb`, `lsm`, `turso-lsm`, wire codecs), `SIGKILL` crash tests, multi-process failover and `fsck` E2E tests, and syscall checks on lane threads.

## Documentation

- **Design Index:** [docs/README.md](docs/README.md)
- **Distributed Database (`db/` / `dbnode`):** [docs/db/README.md](docs/db/README.md)
- **Development Guide:** [docs/guides/development.md](docs/guides/development.md)
- **RDMA & GPUDirect RDMA:** [docs/network/rdma.md](docs/network/rdma.md)
- **Performance Baselines:** [docs/guides/perf.md](docs/guides/perf.md)
- **Wire Protocol:** [docs/network/protocol.md](docs/network/protocol.md)
- **Roadmaps:** [TODO.md](TODO.md) and [db/TODO.md](db/TODO.md)
