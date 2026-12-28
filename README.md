# Morze

Morze is a shared-nothing storage platform built in Rust for AI and
neocloud workloads. Every core owns its own `io_uring` reactor, network
queue, buffers, and device shards with no mutexes or cross-thread locks
on the hot path.

## Architecture Hierarchy

Each layer builds strictly on the layers beneath it:

```text
cnode                             # Raft control plane, ClusterMap, KV/leases
  <- snode                        # Multi-lane extent/chunk storage daemon
     <- rnode                     # Autonomous PG/chunk repair daemon (uses blocks/ec)
     <- lfsnode                   # Sharded distributed filesystem metadata daemon
        <- dbnode                 # Multi-lane SQL/LSM database engine on LFS
```

## Workloads

- **Weight and KV-cache feeding:** high-bandwidth, low-latency reads to
  keep GPU clusters fed from local and remote NVMe.
- **RL environments and pretraining corpora:** sustained small-block
  random I/O alongside large sequential reads and writes.
- **Distributed filesystem (`lfsnode`):** sharded POSIX-like metadata with
  hardlinks, reflinks, subtree split/merge, and chunk GC.
- **Distributed SQL/LSM database (`dbnode`):** tablet-sharded SQL built
  directly on `lfsnode` and `cnode` with `morzedb-turso-lsm` storage.

## Hardware Scaling

Morze is designed to scale across device classes from CMR HDD through
ZNS NVMe. On PCIe 5.0 NVMe hardware, `snode` drives multi-lane
`io_uring` reactors with `SO_REUSEPORT` steering and optional `AF_XDP`
kernel-bypass networking. See [docs/guides/hardware.md](docs/guides/hardware.md).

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
just quint         # Parse, typecheck, and simulate all 18 Quint specs (+ smalls_shrunk.qnt)
just syscalls      # Verify zero forbidden sync syscalls on snode, lfsnode, and dbnode lanes
just docs          # Check doc citations, ASCII encoding, and LF endings
just bazel-test    # Bazel unit test suite across the workspace
just e2e           # Full Bazel integration, E2E, RDMA, and language-binding suite
```

Direct Cargo and Bazel commands (run project code through `scripts/capped.sh`):

```sh
cargo build --release --workspace
./scripts/capped.sh -m 6G -- cargo test --release --workspace -j 2
./scripts/capped.sh -m 6G -- bazel test --jobs=4 //...
./scripts/capped.sh -m 6G -- bazel test --jobs=4 --config=e2e //:e2e
./scripts/capped.sh -m 6G -- bazel test --jobs=4 --config=integration //shinkansen:docs
```

## Documentation

- **Architecture:**
  - [Control plane (`cnode`)](docs/architecture/cnode.md)
  - [Distributed filesystem (`lfsnode`)](docs/architecture/lfs.md)
  - [Multi-lane extent storage (`snode`)](docs/architecture/multi-lane-storage.md)
  - [Placement, replication, and erasure codes](docs/architecture/placement-replication-codes.md)
  - [Repair daemon (`rnode`)](docs/architecture/rnode.md)
- **Building blocks:**
  - [Cache (`blocks/cache`)](docs/blocks/cache.md)
  - [Disk I/O (`diskio`)](docs/blocks/diskio.md)
  - [Erasure coding (`blocks/ec`)](docs/blocks/ec.md)
  - [HTTP/TLS (`blocks/http`)](docs/blocks/http.md)
  - [Replicated log (`blocks/log`)](docs/blocks/log.md)
  - [Structured logging (`blocks/logging`)](docs/blocks/logging.md)
  - [LSM engine (`blocks/lsm`)](docs/blocks/lsm.md)
  - [Metadata B+Tree (`blocks/mdb`)](docs/blocks/mdb.md)
  - [Shared blocks overview](docs/blocks/shared-blocks.md)
- **Networking and reactor:**
  - [Shinkansen design](docs/network/design.md)
  - [Protocol specification](docs/network/protocol.md)
  - [AF_XDP bearer](docs/network/af-xdp.md)
  - [RDMA rendezvous](docs/network/rdma.md)
  - [Reactor runtime](docs/reactor/reactor.md)
  - [Durable acknowledgements](docs/reactor/durable-acks.md)
- **Database (`morzedb`):**
  - [Database documentation index](docs/db/README.md)
- **Guides and roadmap:**
  - [Hardware and lane sizing guide](docs/guides/hardware.md)
  - [LFS client guide](docs/guides/lfs-client.md)
  - [Performance guide](docs/guides/perf.md)
  - [Roadmap / TODO](TODO.md)
- **Formal models (Quint):**
  - [blocks models](models/blocks/README.md)
  - [cnode model](models/cnode/README.md)
  - [lfsnode model](models/lfsnode/README.md)
  - [rnode model](models/rnode/README.md)
  - [shinkansen models](models/shinkansen/README.md)
  - [snode extent store model](models/snode/README.md)
