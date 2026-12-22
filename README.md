# Morze

Morze is a shared-nothing storage platform built in Rust for AI and
neocloud workloads. Every core owns its own `io_uring` reactor, network
queue, buffers, and device shards with no mutexes or cross-thread locks
on the hot path.

## Workloads

- **Weight and KV-cache feeding:** high-bandwidth, low-latency reads to
  keep GPU clusters fed from local and remote NVMe.
- **RL environments and pretraining corpora:** sustained small-block
  random I/O alongside large sequential reads and writes.
- **Object-storage snapshots (upcoming):** immutable, content-addressed
  snapshots layered on top of extent chunks.
- **Flexible remote disks (upcoming):** block-oriented remote volumes
  built over the same multi-lane transport and storage engine.

## Hardware Scaling

Morze is designed to scale across device classes from CMR HDD through
ZNS NVMe. On PCIe 5.0 NVMe hardware, the single-node `snode` storage
engine has been verified at full device speed with multi-lane
`io_uring` reactors and `SO_REUSEPORT` steering.

## Workspace Layout

| Crate | Purpose |
| --- | --- |
| `reactor` | Shared-nothing per-core `io_uring` reactor and coroutine runtime |
| `laneio` | Non-blocking per-lane disk and network I/O ring abstractions |
| `shinkansen` | Loss-tolerant UDP and AF_XDP transport protocol with `SO_REUSEPORT` multi-lane steering |
| `diskio` | Fixed-unit and extent-based raw-device storage engine with async pipelines |
| `blocks/logging` | Structured logging helpers |
| `blocks/http` | Minimal HTTP server utilities |
| `blocks/metrics` | Metrics registry and export helpers |
| `blocks/cache` | Bounded block/page cache |
| `blocks/mdb` | Transactional CoW/WAL metadata B-tree store |
| `blocks/placement` | Deterministic HRW placement with overlapping failure-domain constraints |
| `proto/cnode` | Shared cluster map, KV, lease, and wire types for `cnode` (`morze-cnode-proto`) |
| `cnode` | Raft-replicated control-plane daemon and cluster state machine |
| `client/core` | Shared client transport, retry, and clock helpers |
| `client/cli-args` | Shared CLI argument parsing helpers for cluster daemons and tools |
| `client/cnode` | Sync, fiber, and async clients for the `cnode` control plane |
| `client/snode` | Sync, fiber, and async clients for replicated `snode` storage operations |
| `client/morze-ctl` | Cluster control-plane CLI, placement visualizer, and live TUI dashboard |
| `snode` | Standalone multi-lane storage node daemon (`snode`), benchmark (`snode-bench`), and checker (`snode-fsck`) |

## Build and Test

Cargo:

```sh
cargo build --release --workspace
cargo test --workspace
```

Bazel:

```sh
bazel build //...
bazel test --jobs=4 //...
bazel test --jobs=4 --config=integration //shinkansen:docs
```

## Documentation

- [Multi-lane extent storage](docs/architecture/multi-lane-storage.md)
- [Durable acknowledgements](docs/reactor/durable-acks.md)
- [Reactor runtime](docs/reactor/reactor.md)
- [Shinkansen transport design](docs/network/design.md)
- [Metadata store (`morze-mdb`)](docs/blocks/mdb.md)
- [Disk I/O (`diskio`)](docs/blocks/diskio.md)
- [Quint model: `snode` extent store](models/snode/README.md)
