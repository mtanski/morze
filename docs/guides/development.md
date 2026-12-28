# Development Guide

Contributor reference for building, testing, and navigating the `morze` repository.
For the system overview, capabilities, performance, and scaling story, see [README.md](../README.md).

## Architecture Diagrams

### Four Engine Layers (`shinkansen`)

```text
ops       request, response, fetch, cancel
 |
streams   ordered messages, many per session, independent
 |        credits, frames, reassembly
flows     reliable packets between two engines, one congestion window each
 |        a flow is a session times a class
bearers   pluggable: io_uring UDP, AF_XDP, and opt-in RDMA (IB/RoCEv2/rxe)
```

### One Loop, Both Roles

```text
            one thread per core

  poll CQs  ->  drain cross-role queues  ->  run ready tasks
    ^                                          |
    | timer wheel                              v
  reap CQEs  <-  submit io_uring SQEs  <-  schedule ops

  lane reactor: polls io_uring rings, lane SPSC rings, and optional RdmaLane CQ
  engine:       polls bearer completion queues and lane rings
```

### Embedding Shinkansen

```text
  +----------------------------------------------------+
  | shinkansen                                         |
  | reactor, bearers, flows, streams, credits, slots,  |
  | RPC, codec                                         |
  +----------+-----------------------+-----------------+
             |                       |
             v                       v
  +--------------------+  +----------------------------+
  | node daemon        |  | S3 front end / NVMe-oF     |
  | embedded or fused  |  | embedded or external       |
  +--------------------+  +----------------------------+
```

The full figures index lives in [docs/README.md](../README.md).
Protocol terms are defined in [docs/network/protocol.md](../network/protocol.md).

## Repository Layout

| Path | Description |
| --- | --- |
| `reactor/` | Thread-per-core task runtime (executor, timer wheel, `rtrb` SPSC rings) |
| `laneio/` | Single-ring-per-lane `io_uring` multiplexer, fixed read buffers, and budgeting |
| `diskio/` | `ShardedExtentStore`, `morze-mdb` metadata, dynamic zones, TRIM, GC, scrub |
| `blocks/mdb/` | Sans-IO CoW B+tree + delta WAL (`morze-mdb`) backing `diskio` |
| `blocks/lsm/` | Sans-IO LSM (`morze-lsm`): `MZST` SSTables, Bloom filters, bounded S3-FIFO, `LsmManifest` CAS |
| `blocks/ec/` | GF(2^8) RS, ULRC, and Tamo-Barg erasure coding (`morze-ec`, ISA-L accelerated) |
| `blocks/log/` | 3-layer sans-IO/direct/manifest append log (`morze-log`) |
| `blocks/placement/` | Weighted HRW, hierarchical/overlapping failure domains (`morze-placement`) |
| `blocks/rdma/` | Opt-in `libibverbs` (`rdma-core`) wrapper (`morze-rdma`): IB, RoCEv2, `rdma_rxe`, `MockRdmaBackend` |
| `blocks/coord/` | Zero-dep HLC, `EpochIdGen`, `JobRunner`, `HostLeaseManager`, `LeaderRootPointer`, `MonotonicEpochAllocator` |
| `blocks/testkit/` | `ImmutableChunkStore`, `AppendableLogStore`, `InMemoryCluster`, deterministic `FaultInjectStore` |
| `client/cli-args/` | Shared dependency-free `CnodeConnectArgs` (`--cnode-anchor`, `--cnode-peers`, `MORZE_AUTH_TOKEN`) |
| `db/` | Built-in distributed SQL tablet database (`dbnode`, `morzedb-{client,cli,fsck,bench,snapshot,sql,proto,turso-lsm}`) |
| `db/models/` | Quint models for `dbnode` split/failover, outbox GC barrier, and `ShardZero` election |
| `shinkansen/` | Network engine crate (bearers, transport, RPC, client library) |
| `proto/cnode/` | ClusterMap, pool policies, `RdmaCaps`, placement, and wire types |
| `proto/lfsnode/` | `lfsnode` wire types, shared model enums (`InodeKind`, `AppendCommitMode`), and Cap'n Proto codecs |
| `cnode/` | Raft-backed control plane daemon (`raft-rs` + `redb`) |
| `snode/` | `snode` daemon, `snode-bench`, and `snode-fsck` |
| `lfsnode/` | LSM-backed distributed filesystem metadata server |
| `rnode/` | Stateless repair worker fleet for degraded replica and EC healing |
| `client/core/` | Shared `shinkansen` session, poll backoff, and typed `ErrorKind` helpers |
| `client/cnode/` | Control-plane client library |
| `client/snode/` | Storage data-plane client (multi-lane steering, optional `--features rdma`) |
| `client/fs/` | High-level LFS client (`ReadHandle`, `AppendHandle`, optional `--features rdma`) |
| `client/gpu-rdma/` | Opt-in GPUDirect RDMA client (`dmabuf`, `nvidia-peermem`, host-staged mode, CUDA via `libloading`) |
| `client/tikv-adapter/` | TiKV storage adapter bridging RocksDB/Raft-Engine to `morze` |
| `client/morze-ctl/` | Cluster administration CLI |
| `client/lang/ffi/` | Pure C ABI bindings (`morze-ffi`, `include/morze.h`, optional `rdma`/`gpu-rdma`) |
| `client/lang/cpp/` | Header-only C++ RAII wrappers (`include/morze.hpp`) |
| `client/lang/go/` | Go client bindings |
| `client/lang/python/` | Native PyO3 (`abi3-py312`, Python 3.12+) extension (`morze._native`) and `morze.pytorch` helpers |
| `bazel/` | Bzlmod flags (`rdma`, `gpu_rdma`), macros, and external crate patches (`MODULE.bazel`, `.bazelrc`) |
| `models/shinkansen/` | Transport Quint specs and `validate.sh` |
| `models/snode/` | Storage Quint specs (`flush.qnt`, `diskstore.qnt`, `extent_store.qnt`) |
| `models/lfs_multilane/` | Multi-lane `lfsnode` group commit, fencing, and warm follower Quint spec |
| `models/rdma_rendezvous/` | RDMA rendezvous, MR slot conservation, and durable-ack Quint spec |
| `docs/` | Design docs; start at [docs/README.md](../README.md) |
| `scripts/` | Syscall gate, veth/AF_XDP setup, integration harness, and local dev helpers |
| `justfile` | Command runner (`just --list`) |

## Build and Test

### Bazel (Polyglot Build, Recommended)

The repository uses Bzlmod (`MODULE.bazel`, `.bazelrc`, pinned via `.bazelversion`) to build all 25 Rust crates plus the C++, Go (CGo), and Python (PyO3) clients, with Gazelle (`gazelle_rust` + Go) for keeping `BUILD.bazel` files in sync:

```sh
# Build all default targets (Rust, C++, Go, Python PyO3)
bazel build //...

# Fast default unit tests across all languages
bazel test //...
bazel test --jobs=4 --test_output=errors //db/...

# Optimized release binaries (-c opt + thin LTO)
bazel build --config=release //:snode //:snode-bench //:cnode //:lfsnode //:rnode //:morze-ctl

# Opt-in tagged test suites
bazel test --config=integration //cnode:cluster_raft_test //lfsnode:lsm_store_tests //rnode:sim_repair_test
bazel test --config=rdma-tests //snode:rdma_lane_tests
bazel test --config=gpu-tests //client/gpu-rdma:gpu_cluster_e2e

# Sync or diff BUILD.bazel files with Gazelle
bazel run //:gazelle
bazel run //:gazelle -- -mode=diff
```

### Cargo (Rust Workspace)

```sh
export CARGO_TARGET_DIR="$PWD/target"

# Full validation (Quint models + Rust tests)
just validate

# Targeted crate tests
cargo test -p morze-mdb
cargo test -p morze-lsm
cargo test -p morze-rdma
cargo test -p snode --lib
cargo test -p lfsnode --lib
cargo test -p morzedb-{turso-lsm,sql,proto,dbnode,client,cli,fsck,bench,snapshot}
```

### Opt-in RDMA and GPUDirect RDMA Builds

Default features are empty so non-RDMA builds stay dependency-light. No `libibverbs-dev` headers or CUDA Toolkit headers are required at compile time (`libibverbs.so.1` and `libcuda.so.1` are loaded dynamically via `libloading`):

```sh
# Bazel
bazel build --config=rdma //snode //lfsnode //client/lang/ffi:all //client/lang/python:all
bazel build --config=gpu-rdma //client/lang/ffi:all //client/lang/python:all

# Cargo
cargo build --release -p snode --features rdma
cargo build --release -p lfsnode --features rdma
cargo test -p snode --features rdma --test rdma_lane_tests
cargo test -p morze-snode-client --lib --features rdma
cargo test -p morze-fs-client --lib --features rdma
cargo test -p morze-gpu-rdma

# C/C++ shared library with RDMA + GPUDirect RDMA
cargo build --release --manifest-path client/lang/ffi/Cargo.toml --features gpu-rdma

# Python client tests (uses target/release/libmorze_ffi.so)
cd client/lang/python && python3 -m unittest discover -s tests -v
```

### Integration and Benchmark Harness

```sh
just integration all
```

`just integration` runs the veth-pair integration and benchmark harness (`scripts/integration.sh` + `scripts/veth-test.sh`). It requires passwordless `sudo`.

### Quint Model Validation

```sh
models/shinkansen/node_modules/.bin/quint parse models/rdma_rendezvous/rdma_rendezvous.qnt
models/shinkansen/node_modules/.bin/quint typecheck models/rdma_rendezvous/rdma_rendezvous.qnt
models/shinkansen/node_modules/.bin/quint run --max-samples=2000 --max-steps=40 \
  --invariant=AllInvariants models/rdma_rendezvous/rdma_rendezvous.qnt
```

## Hot-Path Discipline

- No `Mutex`, `RwLock`, or cross-thread atomics on per-lane hot paths (`snode`, `diskio`, `laneio`). Lane-owned state uses `UnsafeCell` + `unsafe impl Sync`; background handoff uses lock-free `rtrb` SPSC rings.
- No synchronous disk or DB calls (`pread64`, `pwrite64`, `fsync`, `fdatasync`) on attached lane reactor threads. Verify with `scripts/check-hotpath-syscalls.sh`.
- Reuse scratch buffers across polls (`poll_completions_into`, `poll_read_completions_into`, `drain_completions_into`) to avoid per-round heap allocations.
