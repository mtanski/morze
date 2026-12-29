# Morze Documentation Hub

Morze is a shared-nothing, thread-per-core storage platform built in Rust.
Start with the section matching your role. Every `.md` citation and ASCII/LF
encoding rule is checked automatically by `just docs`.

## Why Morze Is Layered This Way

| Choice | Why this | Why not the obvious alternative |
| --- | --- | --- |
| Strict `cnode <- snode <- {rnode, lfsnode <- dbnode}` | Narrow, independently testable layers (consensus map, immutable chunks, repair, filesystem metadata, SQL tablets). | A monolithic daemon couples Raft, block I/O, and SQL scheduling; putting `dbnode` directly on `snode` would duplicate manifests, reflinks, and GC. |
| Shared-nothing per-core `io_uring` lanes | Each lane owns its ring, buffers, and device shards with zero hot-path mutexes or cross-thread locks. | Tokio or mutex-guarded threadpools add scheduler jitter and cache-line contention on fast NVMe devices. |
| `shinkansen` UDP / `AF_XDP` (+ opt-in RDMA) | Loss-tolerant RPC framing, single-port `SO_REUSEPORT` cBPF steering, and session-level `HELLO` auth keep per-op overhead flat. | Plain TCP introduces head-of-line blocking across streams and heavy per-lane connection state. |

## Operators

| Guide | Purpose |
| --- | --- |
| [guides/quickstart.md](guides/quickstart.md) | End-to-end cluster bring-up (`cnode`, `snode`, `morze-ctl`, `rnode`, `lfsnode`, `dbnode`, `morzedb-cli`), HTTP endpoints, and `fsck` |
| [guides/cli-reference.md](guides/cli-reference.md) | Man-page style reference for all daemons and CLI tools (`NAME`, `SYNOPSIS`, `OPTIONS`, `ENVIRONMENT`, `EXIT STATUS`, `EXAMPLES`) |
| [guides/hardware.md](guides/hardware.md) | Lane sizing, device-class matrix, flush modes, SMT pinning, `RLIMIT_MEMLOCK`, and NIC queue budgets |
| [guides/limits.md](guides/limits.md) | System design limits, `UniformLrc`, 200k-drive hierarchical placement, sizing formulas, and media classes |
| [guides/perf.md](guides/perf.md) | Integration harness, single-lane and multi-lane baselines, device ceilings, and cold-read testing |
| [db/operations.md](db/operations.md) | `dbnode` configuration, auth, compaction/WAL trim, metrics, and syscall gate |

## Client & Application Developers

| Guide | Purpose |
| --- | --- |
| [guides/clients.md](guides/clients.md) | Overview of Rust, C FFI, C++, Go, and Python clients, session modes, and GPUDirect RDMA |
| [guides/lfs-client.md](guides/lfs-client.md) | `lfsnode` client contract: non-POSIX semantics, read/append handles, sharding, failover, and recipes |
| [db/README.md](db/README.md) | `morzedb` overview, quickstart, and map to SQL/storage/operations docs |
| [db/sql.md](db/sql.md) | `morzedb` SQL extensions, differences/restrictions vs. SQLite, and hard limits |
| [db/client-and-cli.md](db/client-and-cli.md) | `morzedb` Rust client modes, `morzedb-cli`, and `morzedb-bench` |
| [network/client.md](network/client.md) | `shinkansen` client library and failure policies |

## Core Contributors & Architecture

| Document | Purpose |
| --- | --- |
| [guides/development.md](guides/development.md) | Repository layout, Bazel/Cargo/RDMA/FFI/C++/Go/Python builds, `just` targets, and hot-path discipline |
| [guides/dev-environment.md](guides/dev-environment.md) | Emulation tiers (T1-T3), software RDMA (`siw`/`rdma_rxe`), profiling, and veth harness |
| [architecture/cnode.md](architecture/cnode.md) | Raft control plane, `ClusterMap`, KV/leases, and epoch delta sync |
| [architecture/multi-lane-storage.md](architecture/multi-lane-storage.md) | Sharded fixed-unit extent store, `UnitManager`, `DriveCaps`, and `SO_REUSEPORT` steering |
| [architecture/rnode.md](architecture/rnode.md) | Autonomous repair worker fleet, failure-proximity priority, and lease fencing |
| [architecture/lfs.md](architecture/lfs.md) | Sharded distributed filesystem metadata, WAL/checkpoints, split/merge, and reflink GC |
| [architecture/placement-replication-codes.md](architecture/placement-replication-codes.md) | Structured `ChunkId`, overlapping failure domains, `rep`/`RS`/`UniformLrc`, and graduation |
| [../TODO.md](../TODO.md) | Open roadmap items |

## Building Blocks

| Document | Crate / Area |
| --- | --- |
| [blocks/shared-blocks.md](blocks/shared-blocks.md) | Overview of shared building-block crates and lane runtime primitives |
| [blocks/auth.md](blocks/auth.md) | `blocks/auth`: session-level authentication and capability bitmask checks |
| [blocks/cache.md](blocks/cache.md) | `blocks/cache`: scan-resistant S3-FIFO slab and ghost cache |
| [blocks/diskio.md](blocks/diskio.md) | `diskio`: direct `io_uring` block device, unit manager, and sharded extent store |
| [blocks/ec.md](blocks/ec.md) | `blocks/ec`: GF(2^8) Reed-Solomon, Uniform Cauchy LRC, Tamo-Barg, and `MZEC` framing |
| [blocks/http.md](blocks/http.md) | `blocks/http`: sans-IO HTTP/1.1 codecs, `rustls` TLS adapters, and off-lane server |
| [blocks/log.md](blocks/log.md) | `blocks/log`: 3-layer replicated append-only log (`MZLG`) and sealing |
| [blocks/logging.md](blocks/logging.md) | `blocks/logging`: lock-free per-lane structured logger |
| [blocks/lsm.md](blocks/lsm.md) | `blocks/lsm`: sans-IO `MZST` SSTables, `MZMF` manifests, and `MLWL` WAL |
| [blocks/mdb.md](blocks/mdb.md) | `blocks/mdb`: sans-IO CoW B+tree, `MZWL` delta WAL, and dual manifests |
| [blocks/placement.md](blocks/placement.md) | `blocks/placement`: hierarchical `TopologyTree` and overlapping-domain HRW placement |

## Network & Reactor

| Document | Purpose |
| --- | --- |
| [network/design.md](network/design.md) | Shinkansen engine design, traffic classes, flow control, and defenses |
| [network/protocol.md](network/protocol.md) | Normative wire protocol: datagrams, frames, RPCs, dedup, and errors |
| [network/rpc-layer.md](network/rpc-layer.md) | Typed RPC authoring layer and fiber drivers above the session |
| [network/config.md](network/config.md) | Transport configuration knobs and constants |
| [network/sequential-ids.md](network/sequential-ids.md) | Sequential request IDs and the deduplication window |
| [network/af-xdp.md](network/af-xdp.md) | `AF_XDP` bearer design, UMEM rings, and `queue i <-> lane i` steering |
| [network/rdma.md](network/rdma.md) | RDMA verbs rendezvous, GPUDirect RDMA, and `MockRdmaBackend` |
| [network/simulator.md](network/simulator.md) | Deterministic network simulator (`SimNet`) and fault injection |
| [network/models.md](network/models.md) | Shinkansen Quint model invariants and validation |
| [reactor/reactor.md](reactor/reactor.md) | Thread-per-core `io_uring` reactor runtime |
| [reactor/coroutines.md](reactor/coroutines.md) | Stackless `PollTask` vs fiber layering rules |
| [reactor/durable-acks.md](reactor/durable-acks.md) | Durable ACK contract (`data_fsync -> meta_sync`) and crash testing |

## Database (`morzedb`)

| Document | Purpose |
| --- | --- |
| [db/architecture.md](db/architecture.md) | Layer stack, `LaneLfsBridge`, DDL, splits, failover, and outbox GC |
| [db/storage-format.md](db/storage-format.md) | `MZST` v2 SSTs, `MDBC` v2 WAL, LFS layout, and `ShardZero` |
| [db/client-and-cli.md](db/client-and-cli.md) | Client APIs, `morzedb-cli`, and `morzedb-bench` |
| [db/operations.md](db/operations.md) | `dbnode.toml`, auth, metrics, logging, and syscall gate |
| `db/dbnode.example.toml` | Annotated example TOML configuration for `dbnode` |

## Formal Models (Quint)

All 22 Quint specs, 21 reachability observations, the unfenced Dekker
doorbell counterexample, and `smalls_shrunk.qnt` are checked by `just quint`
(`scripts/quint.sh`).

| Index | Models Covered |
| --- | --- |
| [../models/blocks/README.md](../models/blocks/README.md) | Replicated log (`log.qnt`) and EC re-encoding (`ec_reencode.qnt`) |
| [../models/cnode/README.md](../models/cnode/README.md) | `ClusterMap` CAS fencing and proposal dedup (`cluster_map.qnt`) |
| [../models/snode/README.md](../models/snode/README.md) | Extent store (`extent_store.qnt`) and replicated extents (`replicated_extent.qnt`) |
| [../models/rnode/README.md](../models/rnode/README.md) | Repair queue and lease fencing (`repair_queue.qnt`) |
| [../models/lfsnode/README.md](../models/lfsnode/README.md) | Subtree split/merge, reflink pending GC, and multi-lane LFS |
| [../models/reactor/README.md](../models/reactor/README.md) | Dekker wakeup doorbell and unfenced counterexample (`wakeup_doorbell.qnt`) |
| [../models/shinkansen/README.md](../models/shinkansen/README.md) | Transport, flow control, handshake, and lane rings |
| [../db/models/README.md](../db/models/README.md) | `ShardZero` election, split/failover, outbox GC, and LSM schema flush |

## Terminology

| Term | Meaning |
| --- | --- |
| **node** | One process/host running a Morze daemon (`cnode`, `snode`, `rnode`, `lfsnode`, or `dbnode`) |
| **lane** | One pinned thread-per-core `io_uring` reactor owning a disjoint slice of shards and buffers |
| **shard** | Fixed on-disk metadata/extent region formatted once (`MZEX`); mapped to a lane via `shard % lanes` |
| **chunk** | Immutable, self-identifying blob addressed by `(pool_id, chunk_id)` (128-bit ID) |
| **PG** | Placement group mapping a set of chunks onto an acting set of devices via HRW |
| **anchor** | Small bootstrap JSON file (`anchor.json`) listing `cnode` Raft peers and optional auth token |
| **W, N, R** | Group of `N` members committing writes at `W` and reading from `R = N - W + 1` members |

## Tooling

Run tasks from the repository root with `just --list`.
