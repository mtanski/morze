# Morze Documentation

This directory contains the manuals for the `morze` shared-nothing storage
platform. Cross-references, section citations, and ASCII/LF formatting rules
are verified by `bazel test --config=integration //shinkansen:docs`
(`shinkansen/tests/docs.rs`).

## Operators

| Manual | Summary |
| --- | --- |
| [guides/quickstart.md](guides/quickstart.md) | End-to-end cluster bring-up, HTTP endpoints, and `fsck` |
| [guides/cli-reference.md](guides/cli-reference.md) | Man-page reference for all daemons and command-line tools |
| [guides/hardware.md](guides/hardware.md) | Lane sizing, device classes, flush policies, `RLIMIT_MEMLOCK`, and NIC queues |
| [guides/limits.md](guides/limits.md) | Hard limits, `UniformLrc`, 200k-drive placement, and RAM formulas |
| [guides/perf.md](guides/perf.md) | Integration harness, device ceilings, and baselines |
| [db/operations.md](db/operations.md) | `dbnode` configuration, auth, compaction, WAL trim, metrics, and syscall gate |

## Client and Application Developers

| Manual | Summary |
| --- | --- |
| [guides/clients.md](guides/clients.md) | Rust, C, C++, Go, and Python clients, execution models, and GPUDirect RDMA |
| [guides/lfs-client.md](guides/lfs-client.md) | `lfsnode` client contract, handles, sharding, and failover |
| [db/README.md](db/README.md) | `morzedb` overview and documentation map |
| [db/sql.md](db/sql.md) | SQL extensions, differences from SQLite, and limits |
| [db/client-and-cli.md](db/client-and-cli.md) | `morzedb` client modes, `morzedb-cli`, and `morzedb-bench` |
| [network/client.md](network/client.md) | `shinkansen` client library and failure policies |

## Contributors and Architecture

| Manual | Summary |
| --- | --- |
| [guides/development.md](guides/development.md) | Workspace layout, builds, Bazel targets, and hot-path rules |
| [guides/dev-environment.md](guides/dev-environment.md) | Emulation tiers, software RDMA (`siw`/`rdma_rxe`), profiling, and `veth` |
| [architecture/cnode.md](architecture/cnode.md) | Raft control plane, `ClusterMap`, KV/leases, and epoch synchronization |
| [architecture/multi-lane-storage.md](architecture/multi-lane-storage.md) | Sharded extent store, lane steering, durability, and recovery |
| [architecture/rnode.md](architecture/rnode.md) | Autonomous repair workers, priority queue, and lease fencing |
| [architecture/lfs.md](architecture/lfs.md) | Sharded filesystem metadata, WAL/checkpoints, split/merge, and GC |
| [architecture/placement-replication-codes.md](architecture/placement-replication-codes.md) | HRW placement, failure domains, `rep`/`RS`/`UniformLrc`, and `encoding_id` |
| [../TODO.md](../TODO.md) | Open roadmap items |

## Building Blocks

| Manual | Crate |
| --- | --- |
| [blocks/shared-blocks.md](blocks/shared-blocks.md) | Catalog of `blocks/*`, `diskio`, and `morze-metrics` |
| [blocks/auth.md](blocks/auth.md) | `blocks/auth` |
| [blocks/cache.md](blocks/cache.md) | `blocks/cache` |
| [blocks/diskio.md](blocks/diskio.md) | `diskio` |
| [blocks/ec.md](blocks/ec.md) | `blocks/ec` |
| [blocks/http.md](blocks/http.md) | `blocks/http` |
| [blocks/log.md](blocks/log.md) | `blocks/log` |
| [blocks/logging.md](blocks/logging.md) | `blocks/logging` |
| [blocks/lsm.md](blocks/lsm.md) | `blocks/lsm` |
| [blocks/mdb.md](blocks/mdb.md) | `blocks/mdb` |
| [blocks/placement.md](blocks/placement.md) | `blocks/placement` |

## Network and Reactor

| Manual | Summary |
| --- | --- |
| [network/design.md](network/design.md) | Shinkansen transport design, traffic classes, and flow control |
| [network/protocol.md](network/protocol.md) | Normative wire protocol: frames, RPCs, deduplication, and errors |
| [network/rpc-layer.md](network/rpc-layer.md) | Typed RPC authoring layer and fiber drivers |
| [network/config.md](network/config.md) | Transport configuration knobs and constants |
| [network/sequential-ids.md](network/sequential-ids.md) | Sequential request IDs and deduplication window |
| [network/af-xdp.md](network/af-xdp.md) | `AF_XDP` bearer, UMEM rings, and `queue i <-> lane i` steering |
| [network/rdma.md](network/rdma.md) | Read-only RDMA verbs rendezvous and GPUDirect RDMA |
| [network/simulator.md](network/simulator.md) | Deterministic network simulator (`SimNet`) |
| [network/models.md](network/models.md) | Shinkansen Quint model invariants |
| [reactor/reactor.md](reactor/reactor.md) | Shared-nothing per-core `io_uring` reactor |
| [reactor/coroutines.md](reactor/coroutines.md) | Stackless `PollTask` and fiber layering |
| [reactor/durable-acks.md](reactor/durable-acks.md) | Durable ACK ordering (`data_fsync -> meta_sync`) |

## Database (`morzedb`)

| Manual | Summary |
| --- | --- |
| [db/architecture.md](db/architecture.md) | Layer stack, lane/background ownership, DDL, splits, and failover |
| [db/storage-format.md](db/storage-format.md) | `MZST` v2 SSTs, `MDBC` v2 WAL, LFS layout, and `ShardZero` |
| [db/client-and-cli.md](db/client-and-cli.md) | Client APIs, `morzedb-cli`, and `morzedb-bench` |
| [db/operations.md](db/operations.md) | `dbnode.toml`, auth, metrics, logging, and syscall gate |
| `db/dbnode.example.toml` | Annotated TOML configuration example |

## Formal Models (Quint)

The Quint specifications below are checked by `bazel test //:quint`
(`scripts/quint.sh`).

- [../models/blocks/README.md](../models/blocks/README.md) -- replicated log and EC re-encoding
- [../models/cnode/README.md](../models/cnode/README.md) -- `ClusterMap` CAS fencing and deduplication
- [../models/snode/README.md](../models/snode/README.md) -- extent store and replicated extents
- [../models/rnode/README.md](../models/rnode/README.md) -- repair queue and lease fencing
- [../models/lfsnode/README.md](../models/lfsnode/README.md) -- split/merge, reflink GC, and multi-lane LFS
- [../models/reactor/README.md](../models/reactor/README.md) -- Dekker wakeup doorbell and counterexample
- [../models/shinkansen/README.md](../models/shinkansen/README.md) -- transport, flow control, handshake, and rings
- [../db/models/README.md](../db/models/README.md) -- `ShardZero` election, split/failover, outbox GC, and schema flush

## Terminology

| Term | Meaning |
| --- | --- |
| node | One daemon process (`cnode`, `snode`, `rnode`, `lfsnode`, or `dbnode`) |
| lane | One pinned `io_uring` thread owning a disjoint slice of shards and buffers |
| shard | Fixed on-disk `MZEX` region mapped to a lane via `shard % lanes` |
| chunk | Immutable or append-only blob addressed by `(pool_id, chunk_id)` |
| PG | Placement group mapping chunks onto ranked drives via HRW |
| anchor | Bootstrap JSON (`anchor.json`) listing `cnode` peers and optional auth token |
| W, N, R | Group of `N` members committing writes at `W`, reading from `R = N - W + 1` |
