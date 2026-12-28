# Design docs

Documentation for the morze distributed storage platform.
The platform stores immutable chunks on log-structured devices.
The `shinkansen` network engine and `snode` storage node are built and tested.

## Reading order

Start at the top for system context, then dive into architecture, reusable blocks,
the network engine, reactor, and guides.
Section numbers are checked automatically by `shinkansen --test docs` so code comments
and docs cannot silently drift apart.

### Guides

| File | Summary | Sections |
| --- | --- | --- |
| [guides/development.md](guides/development.md) | Contributor guide: architecture diagrams, repository layout, build/test, RDMA/C++/Python builds | |
| [guides/dev-environment.md](guides/dev-environment.md) | Dev box, emulation tiers, RDMA lab, and workspace layout | 1, 1a, 1b, 1c |
| [guides/lfs-client.md](guides/lfs-client.md) | LFS client & builder guide: non-POSIX contract, single-shard rename, append modes, sharding/failover, policies, thread-safety, and recipes | 1-7 |
| [guides/perf.md](guides/perf.md) | Measured performance baseline, harness usage, device ceilings, and caveats | |
| [guides/limits.md](guides/limits.md) | System design limits, cluster topology & sizing formulas, media classes, and configuration reference | 1-6 |

### Architecture

| File | Summary | Sections |
| --- | --- | --- |
| [architecture/platform.md](architecture/platform.md) | System story, layering, principles, node engine, durability (D1-D7), node protocol (P1-P11), and cluster contracts (5.1-5.6) | 1-9, 2-3, 6, 4.1-4.10, 8, D1-D7, P1-P11, 5.1-5.6 |
| [architecture/multi-lane-storage.md](architecture/multi-lane-storage.md) | Multi-lane fixed-unit storage: `M` shard regions, async `UnitManager`, `DriveCaps`, single-port steering, and chunk RPC | 1-7 |
| [architecture/cnode.md](architecture/cnode.md) | Control plane (`cnode`): hierarchies, `Pool`, ranked HRW with per-stripe `ProtectionSpec`, `raft-rs` + `redb`, and `(pool_id, chunk_id)` | 1-6 |
| [architecture/lfsnode.md](architecture/lfsnode.md) | Low-level filesystem node (`lfsnode`): non-POSIX namespace, append manifests, `snode` WAL/checkpoints, split/merge sharding, and harness | 1-7 |
| [architecture/rnode.md](architecture/rnode.md) | Repair node (`rnode`): stateless `cnode`-KV worker fleet, PG/chunk targets, EC-aware failure-proximity priority, rate limiting, and `LeaseEpochEq` fencing | 1-6 |
| [architecture/placement-replication-codes.md](architecture/placement-replication-codes.md) | Structured 128-bit `ChunkId`, overlapping failure domains, `rep`/`RS`/`ULRC` choice-code tradeoffs, stateless `rnode` repair, and `morze-ctl` visualizers | 1-9 |

### Blocks

| File | Summary | Sections |
| --- | --- | --- |
| [blocks/mdb.md](blocks/mdb.md) | `blocks/mdb`: sans-IO CoW B+Tree + `MZWL` delta WAL, dual A/B `MZMD` manifests, `MZPG` pages, and crash recovery | 1-4 |
| [blocks/lsm.md](blocks/lsm.md) | `blocks/lsm`: sans-IO `MZST` SSTables, `MZMF` manifest CAS, pure compaction, `MLWL` memtable WAL, bounded SST/WAL ID windows, and `fsck` checks | 1-5 |
| [blocks/log.md](blocks/log.md) | `blocks/log`: 3-layer sans-IO/direct/manifest log, `MZLG` framing, `OP_POOL_SEAL` fencing, degraded rollover, manifest-first GC, and `OP_POOL_GET_RANGE` | 1-7 |
| [blocks/ec.md](blocks/ec.md) | `blocks/ec`: `EcCodec` (`RsCodec`, `UniformCauchyLrcCodec`, `TamoBargCodec`), `MZEC` 16-byte shard framing, `plan_repair`, and in-place re-encoding | 1-6 |
| [blocks/placement.md](blocks/placement.md) | `blocks/placement`: hierarchical vs overlapping failure domains, `DomainConstraint`/`PlacementCandidate`, weighted HRW, ULRC `GroupAntiAffinity`, and `PlacementAudit` | 1-6 |
| [blocks/shared-blocks.md](blocks/shared-blocks.md) | Shared crates and lane runtime: `morze-http` (`fiber_server`, `client`), `morze-logging`, `morze-metrics`, `morze-auth`, `morze-coord`, `LaneRuntime`, `laneio::tcp`, and `GenericFiber` | 1-6 |

### Database (`db/` / `dbnode`)

| File | Summary | Sections |
| --- | --- | --- |
| [db/README.md](db/README.md) | `morzedb` overview, scaling limits, benchmark snapshot, and quick build/test commands | |
| [db/architecture.md](db/architecture.md) | Crate layout, sans-IO core vs `dbnode` lanes, `cnode` keys, `Shard 0`, `TABLE GROUP`, splits, failover, outbox, and GC | |
| [db/storage-format.md](db/storage-format.md) | `MZMF` v2 manifest, `MZST` v2 SSTable, `memcomparable` keys, `MDBC` v2 WAL, and `morzedb_rpc.capnp` | |
| [db/client-and-cli.md](db/client-and-cli.md) | `morzedb-client`, `morzedb-snapshot`, and `morzedb-cli` options and slash commands | |
| [db/operations.md](db/operations.md) | `dbnode.toml`, `morze-metrics`, `morze-logging`, `morze-auth`, `morzedb-fsck`, `morzedb-bench`, and syscall gate | |
| [db/dbnode.example.toml](db/dbnode.example.toml) | Annotated example configuration for `dbnode` | |

### Network

| File | Summary | Sections |
| --- | --- | --- |
| [network/design.md](network/design.md) | Network engine design: traffic classes, mechanisms, defenses, config, gates, and deferred work | N3-N23 |
| [network/protocol.md](network/protocol.md) | Normative wire protocol: datagrams, frames, RPC surface, dedup, flow control, and failure table | 1-12 |
| [network/config.md](network/config.md) | Configuration knobs and constants | |
| [network/rpc-layer.md](network/rpc-layer.md) | Typed authoring layer and fiber drivers above the session | 1-8 |
| [network/models.md](network/models.md) | Quint specs, invariants, mutants, and validation | 1-9 |
| [network/client.md](network/client.md) | Client library | 4.11 |
| [network/sequential-ids.md](network/sequential-ids.md) | Sequential request ids and the dedup window | |
| [network/rdma.md](network/rdma.md) | RDMA and GPUDirect RDMA design: Shinkansen control + one-sided data plane, SW/HW `libibverbs`, `dmabuf`/`peermem`, `Strict` vs `AllowHostStaging` | 1-8 |
| [network/af-xdp.md](network/af-xdp.md) | AF_XDP zero-copy bearer design, UMEM rings, and `tc flower` steering | |
| [network/simulator.md](network/simulator.md) | Deterministic network simulator (`SimNet`) and fault-injection harness | |

### Reactor

| File | Summary | Sections |
| --- | --- | --- |
| [reactor/reactor.md](reactor/reactor.md) | Thread-per-core reactor | R1 |
| [reactor/coroutines.md](reactor/coroutines.md) | Two coroutine tiers: stackless `PollTask` vs fibers and layering rules | |
| [reactor/durable-acks.md](reactor/durable-acks.md) | Durable acknowledgment contract (`--device-flush durable`), `data_fsync -> meta_sync` ordering, and crash tests | 1-7 |

Section numbers are stable within each document:
- `architecture/platform.md`: system story (`1-9`), node engine (`4.x`), durability (`D1-D7`), node protocol (`P1-P11`), cluster contracts (`5.x`).
- `network/`: global `N3-N23` IDs.
- Principles (`P1-P9`) and decisions (`A1-A17`) are shared across both.

## Figures

| # | Subject | Location |
| --- | --- | --- |
| 1 | Who talks to whom | architecture/platform.md, section 2 |
| 2 | An S3 PUT through the system | architecture/platform.md, section 4 |
| 3 | Inside the node daemon | architecture/platform.md, section 4 |
| 4 | Device layout, segment and commit block | architecture/platform.md, section 4.2 |
| 5 | Write path | architecture/platform.md, section 4.4 |
| 6 | Read path | architecture/platform.md, section 4.5 |
| 7 | One RPC on the wire | network/client.md, section 4.11 |
| 8 | The four client modes | network/client.md, section 4.11 |
| 9 | The client failure policy's deadline path | network/client.md, section 4.11 |
| 10 | A chunk's group and the W-of-N rule | architecture/platform.md, section 5.2 |
| 11 | Metadata homes | architecture/platform.md, section 5.6 |
| R1 | The loop, both roles (lane reactor vs Shinkansen engine) | reactor/reactor.md, section R1 |

`architecture/platform.md` section 5.6 also contains two unnumbered diagrams covering root-version discovery and the shard hierarchy.
`network/design.md` contains Figures S1, S2, and S3.

## Terminology

- **node**: One machine running one storage daemon.
- **device**: A raw block device owned by a node (NVMe namespace, HDD, or partition).
- **lane**: The unit of device ownership. One shard owns one or more lanes.
- **chunk**: The atom of storage. Immutable, self-identifying, addressed by a 128-bit id (P1).
- **group**: Placement group. A stable set of nodes holding all shards of one protection scheme.
- **shard zero**: Root state (roster, leases, map, tenants, shard table), stored like any other metadata shard (5.6).
- **root leader**: Metadata server that currently writes shard zero and grants leases.
- **root group**: Fixed set of 3 or 5 nodes whose devices hold shard zero and elect the root leader.
- **md**: Metadata servers backed by out-of-RAM LSM storage with WAL and SSTs (architecture/lfsnode.md, blocks/lsm.md).
- **anchor**: Tiny, nearly immutable bootstrap record handed to every machine (5.6).
- **W, N, R**: A group of N members commits a write at W and answers a read from `R = N - W + 1` verified members.
- **Shinkansen**: The network engine: transport, RPC, and client library (network/design.md, network/client.md).

Wire and client vocabulary (unit, class, grant, credit, report, client mode) is defined in `network/protocol.md` and `network/client.md`.

## Tooling

Run tasks from the repository root with `just` (see `just --list`).
Quint models live under `models/shinkansen/`, `models/snode/`, `models/rdma_rendezvous/`, and `db/models/`.
The main network crate lives in `shinkansen/`.
