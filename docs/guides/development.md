# Development Guide

Contributor reference for navigating, building, testing, and verifying the
`morze` repository. For the system overview and persona index, see
[../README.md](../README.md).

## Repository Layout

| Path | Description |
| --- | --- |
| `reactor/` | Shared-nothing per-core `io_uring` reactor and fiber runtime |
| `laneio/` | Non-blocking per-lane disk and network `io_uring` ring abstractions |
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

## `just` Targets

| Target | Command / Purpose |
| --- | --- |
| `just build` | `cargo build --release --workspace` |
| `just test` | Cargo workspace release tests (`-j 2`) |
| `just bazel-test` | `bazel test --jobs=4 //...` |
| `just e2e` | `bazel test --jobs=4 --config=e2e //:e2e` |
| `just docs` | Check doc citations, ASCII encoding, and LF endings (`//shinkansen:docs`) |
| `just hygiene` | Hot-path rules, ASCII/LF, file sizes, no tracked `*_capnp.rs` |
| `just quint` | Run all 22 Quint specs, 21 observations, unfenced doorbell counterexample, and `smalls_shrunk.qnt` (`--quick` for CI-fast run) |
| `just syscalls` | Run `syscalls-snode`, `syscalls-lfs`, and `syscalls-db` gates |
| `just prepush` | `hygiene`, `quint --quick`, `docs`, `bazel-test`, `e2e` |
| `just integration` | veth-pair integration/benchmark harness (`scripts/integration.sh`) |
| `just lane-ceiling` | Single-lane saturation sweep across RAM and NVMe backends |
| `just afxdp-bench` | Single-lane `AF_XDP` vs UDP comparison over veth |
| `just lang-build` | Build release `morze-ffi` and C++ binaries |
| `just lang-test` | Run `morze-ffi` and Go cgo tests |
| `just setup` | Build workspace and install local Quint CLI (`npm ci`) |
| `just doctor` | Verify installed toolchain versions |

## Bazel and Cargo Builds

### Bazel (polyglot build)

```sh
bazel build //...
bazel test --jobs=4 //...
bazel test --jobs=4 //db/...
bazel test --jobs=4 --config=e2e //:e2e
bazel test --jobs=4 --config=integration //shinkansen:docs
```

### Cargo

Keep `CARGO_TARGET_DIR` on local disk (`<repo>/target` by default, never tmpfs):

```sh
cargo build --release --workspace
cargo test -p morze-mdb
cargo test -p morze-lsm
cargo test -p snode --lib
cargo test -p lfsnode --lib
```

### Opt-in RDMA and GPUDirect RDMA

Default features are empty so non-RDMA builds stay minimal. `libibverbs.so.1`
and `libcuda.so.1` load dynamically at runtime (`libloading`):

```sh
bazel build --config=rdma //snode //client/lang/ffi:all //client/lang/python:all
bazel build --config=gpu-rdma //client/lang/ffi:all //client/lang/python:all
cargo build --release -p snode --features rdma
bazel test --jobs=4 --config=rdma-tests //snode:rdma_lane_tests
```

### FFI, C++, Go, and Python Bindings

```sh
# C FFI + C++ (Makefile)
just lang-build

# C FFI + Go (cgo)
just lang-test

# C FFI (morze-gpu-rdma is linked unconditionally; libcuda loads at runtime)
cargo build --release --manifest-path client/lang/ffi/Cargo.toml

# Python PyO3 bindings (built with maturin via pip)
pip install -e client/lang/python
cd client/lang/python && python3 -m unittest discover -s tests -v
```

## Formal Models (Quint)

Run the unified gate (22 specs + 21 reachability observations + unfenced
Dekker doorbell counterexample + `smalls_shrunk.qnt` parse/typecheck):

```sh
just quint           # full (2000 samples x 40 steps)
just quint --quick   # fast (200 samples x 25 steps)
```

See [../README.md](../README.md) for the index of model READMEs.

## Hot-Path Discipline

- **Shared-nothing lanes:** no `Mutex`, `RwLock`, or cross-thread atomics on per-lane hot paths. Lane-owned state uses `UnsafeCell` + `unsafe impl Sync`; background handoff uses lock-free `rtrb` SPSC rings paired with an `eventfd` doorbell.
- **No sync syscalls on lanes:** verify zero `redb` commits, `pread64`, `pwrite64`, `fsync`, or `fdatasync` on attached reactor threads via `just syscalls`.
- **Reuse scratch buffers:** use `*_into` polling APIs instead of allocating a fresh `Vec` per op or round.
- **Session-level auth:** authenticate once at session establishment and enforce O(1) capability bitmask checks per op.
- **ASCII/LF and doc citations:** run `just hygiene` and `just docs` before pushing. Cap'n Proto Rust bindings are generated at build time -- never commit `*_capnp.rs`.
