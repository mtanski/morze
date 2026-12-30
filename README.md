# Morze

Morze is a self-hosted, shared-nothing storage stack written in Rust. Each
daemon runs one pinned `io_uring` reactor thread per core and performs data-path
I/O without mutexes or cross-thread locks.

## Stack

```text
cnode                             # Raft control plane, ClusterMap, KV/leases
  <- snode                        # Multi-lane extent/chunk storage daemon
     <- rnode                     # Autonomous PG/chunk repair daemon
     <- lfsnode                   # Sharded distributed filesystem metadata
        <- dbnode                 # Multi-lane SQL/LSM database engine on LFS
```

The stack separates consensus (`cnode`), immutable chunk storage (`snode`),
repair (`rnode`), namespace metadata (`lfsnode`), and SQL tablets (`dbnode`)
into distinct daemons. Each layer depends only on the layers beneath it, so
every daemon is tested, modeled, and upgraded independently while sharing a
single chunk lifecycle and garbage-collection path.

Supported transports include `shinkansen` (a custom UDP RPC protocol with
`SO_REUSEPORT` cBPF lane steering and session-level `HELLO` authentication),
`AF_XDP`, and read-only one-sided RDMA and GPUDirect RDMA (`libibverbs`,
InfiniBand, RoCEv2, and SoftRoCE). Supported media include CMR HDD, ZNS, and
PCIe 4.0 and 5.0 NVMe drives; see
[docs/guides/hardware.md](docs/guides/hardware.md).

## Use Cases

- **Model weights and experts:** Stream large read-only weights to GPUs at high
  bandwidth and low latency over RDMA and GPUDirect RDMA.
- **Pretraining corpora and RL environments:** Store long-lived cold datasets
  alongside small-block random I/O workloads such as source repositories.
- **Sandbox and VM storage:** Provision block devices, copy-on-write snapshots,
  and durable remote volumes.
- **Data pipelines and OLAP:** Run analytical and pipeline workloads layered on
  `dbnode` and `lfsnode`.

## Build and Test

```sh
bazel test //...                                        # Unit tests
bazel test --config=e2e //:e2e                          # E2E, RDMA, and language bindings
bazel test --config=integration //shinkansen:docs       # Doc citations, ASCII, LF
bazel test //:hygiene                                   # Hot-path, ASCII/LF, size, capnp checks
bazel test //:syscalls                                  # snode, lfsnode, dbnode syscall gates
bazel test //:quint                                     # Quint model specs and counterexample
```

For the repository crate inventory and Cargo commands, see
[docs/guides/development.md](docs/guides/development.md).

## Documentation

The full manual index is in [docs/README.md](docs/README.md).

Operators should start with the [quickstart](docs/guides/quickstart.md),
[CLI reference](docs/guides/cli-reference.md),
[hardware sizing](docs/guides/hardware.md), and
[limits](docs/guides/limits.md) manuals. Developers should consult the
[clients](docs/guides/clients.md),
[LFS client](docs/guides/lfs-client.md),
[morzedb](docs/db/README.md), and
[development](docs/guides/development.md) manuals. Open roadmap items are
listed in [TODO.md](TODO.md).

## Planned

Planned components include block device targets (NVMe-oF and DPU/XPU
emulation), an S3 object gateway, POSIX and NFS frontends over `lfsnode`, and
`SPDK`/`DPDK` bearers.
