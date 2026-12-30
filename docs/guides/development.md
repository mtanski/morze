# Development Guide

This manual describes the `morze` repository layout, build commands, test
and verification targets, formal model checks, and hot-path coding rules.

## Description

### Repository Layout

| Path | Description |
| --- | --- |
| `reactor/` | Shared-nothing per-core `io_uring` reactor and fiber run-time library |
| `laneio/` | Nonblocking per-lane disk and network `io_uring` ring abstractions |
| `shinkansen/` | Loss-tolerant UDP / `AF_XDP` RPC transport, `SO_REUSEPORT` steering, session `HELLO` auth |
| `diskio/` | Direct `io_uring` block device, unit manager, zone allocator, and sharded extent store |
| `blocks/auth/` | Zero-dependency session-level auth and capability bitmask middleware |
| `blocks/cache/` | Scan-resistant S3-FIFO slab and ghost cache |
| `blocks/ec/` | GF(2^8) Reed-Solomon, `UniformLrc`, Tamo-Barg, and `MZEC` stripe codecs |
| `blocks/http/` | Sans-IO HTTP/1.1 codecs, `rustls` TLS adapters, and off-lane Tokio server |
| `blocks/log/` | Sans-IO replicated append-only log engine and `snode` adapter |
| `blocks/logging/` | Lock-free per-lane structured logger |
| `blocks/lsm/` | Sans-IO LSM engine (`MZST` SSTables, `MZMF` manifests, `MLWL` WAL) |
| `blocks/mdb/` | Transactional CoW B+tree and `MZWL` delta WAL metadata engine |
| `blocks/metrics/` | Shared-nothing per-lane metrics registry and HTTP/HTTPS debug server |
| `blocks/placement/` | Hierarchical `TopologyTree` and overlapping failure-domain HRW placement |
| `blocks/rdma/` | Opt-in RDMA verbs wrapper (`libibverbs`), `MockRdmaBackend`, and wire codecs |
| `proto/cnode/` | `ClusterMap`, placement index, KV/lease state machine, and Cap'n Proto codecs |
| `proto/lfsnode/` | Bounded Cap'n Proto filesystem RPC/disk metadata codecs |
| `cnode/` | Raft control-plane daemon (`redb` log store, per-peer HMAC auth) |
| `snode/` | Multi-lane storage daemon (`snode`), `snode-bench`, and `snode-fsck` |
| `rnode/` | Autonomous PG/chunk repair daemon |
| `lfsnode/` | Multi-lane filesystem metadata daemon (`lfsnode`), `lfsnode-bench`, and fsck |
| `client/core/`, `client/cli-args/` | Shared client transport/retry helpers and CLI argument helpers |
| `client/cnode/`, `client/snode/`, `client/fs/` | Rust clients (sans-IO, fiber, blocking, Tokio) |
| `client/gpu-rdma/` | GPUDirect RDMA client and generation-keyed MR pool |
| `client/morze-ctl/` | Cluster control-plane, pool, FS, repair, EC calculator, visualizer, and TUI CLI |
| `client/lang/{ffi,cpp,go,python}/` | C FFI (`morze-ffi`), C++ RAII, Go cgo, and Python PyO3 bindings |
| `db/proto/`, `db/crates/*` | `morzedb` schemas, `turso-lsm`, `sql`, `proto`, `dbnode`, `client`, `cli`, `bench` |
| `models/`, `db/models/` | 22 Quint specs covering storage, transport, consensus, LFS, reactor, and DB |
| `scripts/` | `check-hygiene.sh`, `quint.sh`, syscall gates, and veth/AF_XDP scripts |

### Bazel Test and Gate Targets

| Target | Purpose |
| --- | --- |
| `bazel test //...` | Unit tests across the workspace |
| `bazel test --config=e2e //:e2e` | Integration, E2E, RDMA, and language-binding suite |
| `bazel test --config=integration //shinkansen:docs` | Doc citations, ASCII encoding, and LF endings |
| `bazel test //:hygiene` | Hot-path rules, ASCII/LF, file sizes, no tracked `*_capnp.rs` |
| `bazel test //:syscalls` | `snode`, `lfsnode`, and `dbnode` hot-path syscall gates |
| `bazel test //:quint` | All 22 Quint specs, reachability checks, and unfenced doorbell counterexample (`--test_arg=--quick` for fast run) |
| `bazel test //:e2e_local_rdma_gpu` | Local SoftRoCE + CUDA GPU + PyTorch EC/ULRC suite |

Standalone hardware and network-namespace scripts include
`./scripts/integration.sh`, `./scripts/lane-ceiling.sh`, and
`./scripts/lane-ceiling.sh afxdp`.

### Bazel and Cargo Builds

#### Bazel (Polyglot Build)

```sh
bazel build //...
bazel test //...
bazel test //db/...
bazel test --config=e2e //:e2e
bazel test --config=integration //shinkansen:docs
```

#### Cargo

Keep `CARGO_TARGET_DIR` on local disk (`<repo>/target` by default, never on
tmpfs):

```sh
cargo build --release --workspace
cargo test -p morze-mdb
cargo test -p morze-lsm
cargo test -p snode --lib
cargo test -p lfsnode --lib
```

#### Opt-in RDMA and GPUDirect RDMA

Default features are empty so builds without RDMA omit RDMA dependencies.
`libibverbs.so.1` and `libcuda.so.1` are loaded dynamically at run time via
`libloading`:

```sh
bazel build --config=rdma //snode //client/lang/ffi:all //client/lang/python:all
bazel build --config=gpu-rdma //client/lang/ffi:all //client/lang/python:all
cargo build --release -p snode --features rdma
bazel test --config=rdma-tests //snode:rdma_lane_tests
```

#### FFI, C++, Go, and Python Bindings

```sh
# C FFI, C++, and Go (Bazel)
bazel build //client/lang/ffi:all //client/lang/cpp:all //client/lang/go:all
bazel test --config=integration //client/lang/cpp:e2e_cpp //client/lang/go:morze_test

# C FFI (morze-gpu-rdma is linked unconditionally; libcuda loads at run time)
cargo build --release --manifest-path client/lang/ffi/Cargo.toml

# Python PyO3 bindings (built with maturin via pip)
pip install -e client/lang/python
cd client/lang/python && python3 -m unittest discover -s tests -v
```

### Formal Models (Quint)

The unified Quint gate executes 22 specifications, 21 reachability
observations, the unfenced Dekker doorbell counterexample, and a parse and
typecheck of `smalls_shrunk.qnt`:

```sh
bazel test //:quint                        # full (2000 samples x 40 steps)
bazel test //:quint --test_arg=--quick     # fast (200 samples x 25 steps)
```

### Hot-Path Discipline

- **Shared-nothing lanes:** Lane code does not acquire `Mutex`, `RwLock`, or
  cross-thread atomics on per-lane hot paths. Lane-owned state uses
  `UnsafeCell` with `unsafe impl Sync`. Background handoff uses lock-free
  `rtrb` SPSC rings paired with an `eventfd` doorbell.
- **No synchronous syscalls on lanes:** Attached reactor threads must not
  execute `redb` commits, `pread64`, `pwrite64`, `fsync`, or `fdatasync`.
  This invariant is checked by `bazel test //:syscalls`.
- **Scratch buffer reuse:** Polling paths use `*_into` APIs rather than
  allocating a new `Vec` per operation or round.
- **Session-level authentication:** Connections authenticate once at session
  establishment and enforce O(1) capability bitmask checks per operation.
- **Documentation and hygiene gates:** Run `bazel test //:hygiene` and
  `bazel test --config=integration //shinkansen:docs` before pushing. Cap'n
  Proto Rust bindings are generated at build time; never commit
  `*_capnp.rs`.

## See Also

[../README.md](../README.md),
[dev-environment.md](dev-environment.md)
