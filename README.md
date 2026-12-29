# Morze

Morze is a fun, ground-up project to build a self-hosted data ecosystem
for an AI/ML neocloud in Rust. The goal is to maximize every piece of
hardware available in the environment through kernel and hardware
offloads, pushing every layer as fast as possible with shared-nothing
per-core reactors and zero mutexes or cross-thread locks on the hot
path.

## Hardware Offloads and Transport

- **Supported today:** `io_uring`, `AF_XDP`, `RDMA` (InfiniBand,
  RoCEv2, and SoftRoCE), and `GPUDirect RDMA`.
- **Coming next:** `SPDK`, `DPDK`, and client-side `DPU`/`XPU`
  offloads.
- **Transport (`shinkansen`):** a custom Homa-style UDP RPC protocol
  designed to maximize throughput and minimize tail latency and
  head-of-line (HoL) blocking.

Morze scales across media classes from CMR HDD through ZNS and PCIe 5.0
NVMe. See [docs/guides/hardware.md](docs/guides/hardware.md).

## Platform Components

Each layer builds strictly on the layers beneath it:

```text
cnode                             # Raft control plane, ClusterMap, KV/leases
  <- snode                        # Multi-lane extent/chunk storage daemon
     <- rnode                     # Autonomous PG/chunk repair daemon (uses blocks/ec)
     <- lfsnode                   # Sharded distributed filesystem metadata daemon
        <- dbnode                 # Multi-lane SQL/LSM database engine on LFS
```

**Built today:**
- **Cluster coordination and state management (`cnode`):** Raft control
  plane, `ClusterMap`, placement policies, KV store, and leases.
- **Device storage nodes (`snode` + `rnode`):** thread-per-core extent
  and chunk storage daemons paired with autonomous PG/chunk repair.
- **Low-level distributed filesystem (`lfsnode`):** sharded namespace
  with append-only extents, hardlinks, reflinks, subtree split/merge,
  and chunk GC.
- **Distributed database (`dbnode`):** tablet-sharded SQL/LSM engine
  built on `lfsnode` and `cnode` as a foundation for higher-level
  services and primitives.

**Coming next:**
- **Block device support:** NVMe-oF targets and DPU/XPU device
  emulation.
- **Object storage:** S3-compatible object service.
- **POSIX / NFS filesystem:** POSIX and NFS frontends layered over
  `lfsnode`.

## Use Cases

- **Model weights and experts:** high-bandwidth, low-latency streaming
  to GPUs over RDMA and GPUDirect RDMA.
- **Pretraining corpora and RL environments:** long-lived cold-ish
  datasets alongside small-block random I/O workloads such as source
  repositories.
- **Sandbox storage:** fast-provisioning block devices and copy-on-write
  snapshots.
- **VM storage:** durable, low-latency remote volumes for virtual
  machines.
- **Data pipelines, querying, and OLAP:** analytical and pipeline
  workloads built on top of `dbnode` and `lfsnode`.

## Workspace Layout

| Path | Purpose |
| --- | --- |
| `reactor` | Shared-nothing per-core `io_uring` reactor and fiber runtime |
| `laneio` | Non-blocking per-lane disk and network I/O ring abstractions |
| `shinkansen` | Loss-tolerant UDP and `AF_XDP` RPC transport with `SO_REUSEPORT` steering and session-level `HELLO` auth |
| `diskio` | Direct `io_uring` block device, zone allocator, unit doorbell, and sharded extent store |
| `blocks/auth` | Zero-dependency session-level authentication and capability bitmask middleware |
| `blocks/cache` | Scan-resistant S3-FIFO slab and ghost cache |
| `blocks/ec` | GF(2^8) Reed-Solomon, Uniform LRC, Tamo-Barg, and MZEC stripe codecs |
| `blocks/http` | Sans-IO HTTP/1.1 codecs, `rustls` TLS adapters, and off-lane Tokio server |
| `blocks/log` | Sans-IO replicated append-only log engine and `snode` adapter |
| `blocks/logging` | Shared-nothing lock-free per-lane structured logger |
| `blocks/lsm` | Sans-IO LSM engine with S3-FIFO block/meta cache and XXH3 Bloom filters |
| `blocks/mdb` | Transactional CoW B+Tree and delta WAL metadata engine |
| `blocks/metrics` | Shared-nothing per-lane metrics registry and HTTPS debug server |
| `blocks/placement` | Hierarchical topology HRW placement with overlapping failure-domain constraints |
| `blocks/rdma` | RDMA verbs abstraction, hardware-faithful emulator, and wire codecs |
| `proto/cnode` | `ClusterMap`, placement, KV/lease state machine, and Cap'n Proto codecs (`morze-cnode-proto`) |
| `proto/lfsnode` | Bounded Cap'n Proto filesystem RPC/disk metadata codecs and shared reflink model (`morze-lfs-proto`) |
| `cnode` | Raft control-plane daemon, `redb` log store, and per-peer HMAC-SHA256 Raft auth |
| `snode` | Multi-lane storage daemon (`snode`), benchmark (`snode-bench`), and offline checker (`snode-fsck`) |
| `rnode` | Autonomous chunk/PG repair daemon with priority queue and lease fencing |
| `lfsnode` | Non-blocking multi-lane filesystem metadata daemon (`lfsnode`), benchmark (`lfsnode-bench`), and fsck |
| `client/core` | Shared client transport, retry, and clock helpers |
| `client/cli-args` | Shared CLI argument parsing helpers for daemons and tools |
| `client/cnode` | Sans-IO, fiber, blocking, and Tokio clients for `cnode` |
| `client/snode` | Sans-IO, fiber, blocking, and Tokio clients for replicated, EC, ULRC, and RDMA `snode` ops |
| `client/fs` | Fiber, blocking, and Tokio filesystem clients and Layer-2 log adapter |
| `client/gpu-rdma` | GPUDirect RDMA client, generation-keyed MR pool, and NIC affinity |
| `client/morze-ctl` | Control-plane, pool, KV, lease, repair, EC, filesystem, placement visualizer, and TUI CLI |
| `client/lang/ffi` | C FFI bindings and GPU MR eviction (`morze-ffi`) |
| `client/lang/cpp` | C++ RAII bindings and benchmarks (Bazel / Make) |
| `client/lang/go` | Go cgo bindings (Bazel / `go test`) |
| `client/lang/python` | Python PyO3 bindings (`morze`) |
| `db/proto` | Cap'n Proto schema definitions for `morzedb` |
| `db/crates/turso-lsm` | Turso LSM storage adapter with non-blocking SST I/O and WAL |
| `db/crates/sql` | Single-tablet SQL catalog, DDL engine, and split-key validator |
| `db/crates/proto` | Bounded Cap'n Proto RPC codecs and session-auth wire types for `morzedb` |
| `db/crates/dbnode` | Multi-lane `shinkansen` database daemon backed by `lfsnode` and `cnode` |
| `db/crates/client` | Sans-IO, fiber, blocking, and Tokio clients for `morzedb` |
| `db/crates/cli` | SQL CLI and local/cluster inspection tools (`morzedb-cli`) |
| `db/crates/bench` | OLTP benchmark harness (`morzedb-bench`) |

## Build, Test, and Quality Gates

Using `just`:

```sh
just hygiene       # Hot-path rules, ASCII/LF, file sizes, no tracked *_capnp.rs
just quint         # Parse, typecheck, and simulate all 22 Quint specs + reachability checks + unfenced doorbell counterexample
just syscalls      # Verify zero forbidden sync syscalls on snode, lfsnode, and dbnode lanes
just docs          # Check doc citations, ASCII encoding, and LF endings
just bazel-test    # Bazel unit test suite across the workspace
just e2e           # Full Bazel integration, E2E, RDMA, and language-binding suite
```

Direct Cargo and Bazel commands:

```sh
cargo build --release --workspace
cargo test --release --workspace -j 2
bazel test --jobs=4 //...
bazel test --jobs=4 --config=e2e //:e2e
bazel test --jobs=4 --config=integration //shinkansen:docs
```

## Why Morze Is Layered This Way

| Choice | Why this | Why not the obvious alternative |
| --- | --- | --- |
| Strict `cnode <- snode <- {rnode, lfsnode <- dbnode}` | Each layer has a narrow, testable contract (Raft map, immutable chunks, repair workers, sharded filesystem, SQL tablets). | A monolithic server tangles consensus, disk I/O, and SQL scheduling; putting `dbnode` directly on `snode` would duplicate manifests, reflinks, and GC already solved by `lfsnode`. |
| Shared-nothing per-core `io_uring` lanes | Each core owns its ring, buffers, and device shards with zero mutexes or cross-thread locks on the hot path. | Tokio or mutex-guarded threadpools add scheduler jitter, cache-line bouncing, and tail-latency spikes under PCIe 5.0 NVMe saturation. |
| `shinkansen` UDP / `AF_XDP` (+ opt-in RDMA) | Loss-tolerant framing, single-port `SO_REUSEPORT` cBPF lane steering, and session-level `HELLO` auth avoid per-op overhead and head-of-line blocking. | Plain TCP couples unrelated streams behind one congestion window and forces per-connection kernel state across every lane. |

## Documentation

Start with the full index in [docs/README.md](docs/README.md).

### Operators
- [Operator quickstart](docs/guides/quickstart.md) -- bring up `cnode`, `snode`, `rnode`, `lfsnode`, and `dbnode` end to end
- [CLI reference](docs/guides/cli-reference.md) -- man-page style reference for all cluster and database binaries
- [Hardware and lane sizing guide](docs/guides/hardware.md) -- lanes, shards, flush modes, `RLIMIT_MEMLOCK`, and NIC queues
- [System limits and sizing guide](docs/guides/limits.md) -- hard limits, `UniformLrc`, 200k-drive placement, and RAM formulas
- [Performance guide](docs/guides/perf.md) -- integration harness, device ceilings, and recorded baselines

### Client & Application Developers
- [Clients overview](docs/guides/clients.md) -- Rust, C, C++, Go, and Python SDKs and session modes
- [LFS client guide](docs/guides/lfs-client.md) -- non-POSIX contract, handles, sharding, and failover
- [Database (`morzedb`) docs](docs/db/README.md) -- SQL architecture, storage format, client/CLI, and operations

### Core Contributors & Architecture
- [Development guide](docs/guides/development.md) -- workspace layout, Bazel/Cargo/RDMA/FFI builds, and quality gates
- [Dev environment guide](docs/guides/dev-environment.md) -- emulation tiers, software RDMA, profiling, and veth harness
- **Architecture:** [control plane (`cnode`)](docs/architecture/cnode.md), [multi-lane storage (`snode`)](docs/architecture/multi-lane-storage.md), [repair daemon (`rnode`)](docs/architecture/rnode.md), [distributed filesystem (`lfsnode`)](docs/architecture/lfs.md), [placement, replication, and erasure codes](docs/architecture/placement-replication-codes.md)
- **Building blocks:** [shared blocks](docs/blocks/shared-blocks.md), [auth](docs/blocks/auth.md), [cache](docs/blocks/cache.md), [diskio](docs/blocks/diskio.md), [ec](docs/blocks/ec.md), [http](docs/blocks/http.md), [log](docs/blocks/log.md), [logging](docs/blocks/logging.md), [lsm](docs/blocks/lsm.md), [mdb](docs/blocks/mdb.md), [placement](docs/blocks/placement.md)
- **Network & reactor:** [Shinkansen design](docs/network/design.md), [protocol](docs/network/protocol.md), [RPC layer](docs/network/rpc-layer.md), [AF_XDP](docs/network/af-xdp.md), [RDMA](docs/network/rdma.md), [reactor](docs/reactor/reactor.md), [durable acks](docs/reactor/durable-acks.md)
- [Roadmap / TODO](TODO.md)

### Formal Models (Quint)
- [blocks models](models/blocks/README.md) -- replicated log and EC re-encoding
- [cnode model](models/cnode/README.md) -- Raft `ClusterMap` CAS fencing and dedup
- [snode model](models/snode/README.md) -- extent store and replicated extent durability
- [rnode model](models/rnode/README.md) -- repair queue and lease fencing
- [lfsnode models](models/lfsnode/README.md) -- subtree split/merge and reflink pending GC
- [reactor model](models/reactor/README.md) -- Dekker wakeup doorbell and non-vacuous counterexample
- [shinkansen models](models/shinkansen/README.md) -- transport, flow control, handshake, and lane rings
- [dbnode models](db/models/README.md) -- `ShardZero` election, split/failover, outbox GC, and LSM schema flush
