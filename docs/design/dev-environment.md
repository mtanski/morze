# Dev Environment and Emulation

Part of the design docs. See [../README.md](../README.md) for the
section map.

## 1. Emulation strategy

Most developers and CI runners lack RDMA NICs, NVMe PLP drives, and
power-cut rigs. Hardware-dependent capabilities therefore sit behind
traits (`Device`, `PersistenceDomain`, `PlacementMode`) with emulated
implementations tested in CI and real implementations run on hardware.

| Concern | T1: in-process (primary) | T2: VM guest, stock kernel | T3: real hardware |
| --- | --- | --- | --- |
| RDMA bearer | Not available (requires kernel RDMA) | SoftiWARP (`siw`) and SoftRoCE (`rdma_rxe`) | RoCEv2 / IB NICs |
| UDP bearer | Kernel sockets over loopback | Shinkansen UDP between VMs; cloud NICs | RoCEv2/IB, EFA, eRDMA |
| NVMe | Loop device or file with `O_DIRECT` + io_uring | QEMU NVMe, `null_blk zoned=1` | PLP, FDP, ZNS, DSM/Verify |
| HDD | `SimDevice` latency/throughput shaper | QEMU I/O throttling | Seek and SMR behavior |
| Fault injection | `FaultyDevice` (torn/lost/stale writes, bitrot, power-cut); `dm-flakey` | `dm-flakey`, `dm-dust`, `dm-log-writes` | Power-cut rigs |
| Persistent memory | File-backed mmap + explicit `persist(range)` | `memmap=nn!ss` fake pmem + DAX | NVDIMM-N, CXL pmem |
| Reboot-stable DRAM | Process restart with host staging log | `memmap=nn!ss` + kexec | Warm-reset hardware |
| Cluster | N processes in one KVM guest + deterministic simulator | Multi-VM | Full cluster |

The Shinkansen UDP bearer runs natively on the dev host.
The RDMA bearer runs in the T2 VM guest.
Startup selects the bearer from measured capability rather than
hard-coding one.

### 1a. Emulated RDMA on the dev cluster

Software RDMA exposes the real verbs API so the RDMA bearer can be
tested without specialized NICs:

| Software | Transport | Kernel | Capabilities |
| --- | --- | --- | --- |
| SoftiWARP (`siw`) | TCP (iWARP) | Mainline (`linux-modules-extra`) | RC QPs, RDMA READ/WRITE, SEND with immediate |
| SoftRoCE (`rdma_rxe`) | UDP (RoCEv2) | Mainline (`linux-modules-extra`) | RC and UD QPs, RDMA READ/WRITE |

Rules for software RDMA:

- Use it for correctness, scale-out logic, repair, and control-plane
  tests.
- Never size production performance from software RDMA.
- Probe device capabilities instead of assuming full hardware feature
  support.

Setup on an Ubuntu VM:

```sh
sudo apt install linux-modules-extra-$(uname -r) rdma-core perftest
# Option A: SoftiWARP (RDMA over TCP)
sudo modprobe siw && sudo rdma link add siw0 type siw netdev eth0
# Option B: SoftRoCE (RoCEv2 over UDP)
sudo modprobe rdma_rxe && sudo rdma link add rxe0 type rxe netdev eth0
```

Baseline raw verbs with `ib_write_bw` and `ib_send_lat`. Compare RTT,
GB/s, and CPU per GB/s against the UDP bearer on ping-pong and 1 MiB
PUT/GET workloads.

### 1b. Delivery contracts

Core contracts (wire format, chunk records, transport, and persistence
domains) are fixed early. Policies and higher-level services layer on
top without revisiting earlier contracts.

S3 over namespaced object stores is the first target service. It
requires only replicated chunks and metadata.

### 1c. Workspace layout

Current crates in the repository plus planned upper-layer crates:

| Crate | Contents |
| --- | --- |
| `shinkansen` | Network engine: reactor integration, bearers, transport, RPC, client library |
| `reactor` | Minimal thread-per-core loop, executor, buffer arena, and fibers |
| `laneio` | Shared lane `io_uring` ring and domain multiplexing |
| `diskio` | Block device, `ShardedExtentStore` (`morze-mdb`), GC, scrub, and fsck |
| `blocks/mdb` | Sans-IO CoW B+tree + delta WAL (`morze-mdb`) backing `snode` / `diskio` |
| `blocks/lsm` | Sans-IO LSM (`morze-lsm`): `MZST` SSTables, Bloom filters, bounded LRU, `LsmManifest` CAS |
| `snode` | Storage node daemon and `snode-bench` load generator |
| `px-client` | Planned client SDK (thin, map-aware, full modes) |
| `px-groups` | Planned replication/EC groups and coordinator mode |
| `px-root` | Planned root state (shard zero, roster, leases, map) |
| `px-meta` | Planned metadata shards (logs, checkpoints, leader leases) |
| `px-ns` | Planned namespace service (tenants, buckets, manifests) |
| `px-s3` | Planned S3 front end (SigV4, object ops, multipart, list) |
| `px-codec` | Planned GF math and erasure coding |
| `px-sim` | Planned deterministic cluster simulator |

## Development Machine

- OS: native Ubuntu (kernel 7.0) on ext4/XFS.
- Root filesystem: **XFS** on a Samsung SSD 9100 PRO 2TB
  (`/dev/nvme0n1p3`). File-backed segment images therefore include XFS
  log-force costs on `fdatasync`.
- Raw partition: `/dev/nvme0n1p4` (233 GiB) is reserved for raw device
  testing.
- Keep `CARGO_TARGET_DIR` on local disk (`<repo>/target` by default).

### Build prerequisites for `blocks/ec`

The erasure-coding crate (`blocks/ec`) links against Intel ISA-L and
generates C bindings with `bindgen`:

- Install `libisal-dev` for Intel ISA-L headers and libraries.
- Install `libclang-common-*-dev` so `bindgen` can locate standard
  compiler headers (`stddef.h`, `stdint.h`), or set
  `BINDGEN_EXTRA_CLANG_ARGS` to the host GCC include directory (for
  example,
  `BINDGEN_EXTRA_CLANG_ARGS=-I/usr/lib/gcc/x86_64-linux-gnu/15/include`).

## Profiling

`perf` is enabled for unprivileged users with resolved kernel symbols
via `/etc/sysctl.d/99-dev-perf.conf`
(`kernel.perf_event_paranoid = 1`, `kernel.kptr_restrict = 0`).

Sample a running server:

```sh
RUSTFLAGS="-C force-frame-pointers=yes" cargo build --release
perf record -F 499 -g --call-graph fp,8 -p <pid> -- sleep 4
```

- Take A/B benchmark numbers on plain release builds. Frame pointers
  add 10-15% per-operation overhead.
- Keep `perf.data` outside the repository and delete it after use.
- The server's `io_enters` census (`stats` line, `laneio::enters`)
  counts every `io_uring_enter` by site with negligible overhead.

## Integration Harness

`scripts/integration.sh` (or `just integration`) drives real `snode`
lanes and `snode-bench` across a veth pair. See
[../perf.md](../perf.md) for measured numbers.

Prerequisites: passwordless `sudo -n`, `iproute2` (`ip`, `tc`), and
`python3`.

### Network Topology (`scripts/veth-test.sh`)

- Host interface: `morze0` (`10.77.0.1/24`).
- Netns `morze-test`: `morze1` (`10.77.0.2/24`).
- Default MTU: `9000` (override with `--mtu N` or `VETH_MTU`).
- Subcommands: `up`, `loss <pct>`, `delay <ms>`, `lossdelay`, `clear`,
  `mtu <n>`, `run <cmd...>`, `down`.

### Read Store Profiles

`$READ_STORE_DIR` defaults to `~/scratch/integration/read-store`:

- **`read-populate`**: writes 300,000 x 64 KiB (19.7 GB) into 25 GiB
  lane images once. Subsequent runs skip populate.
- **`read-cold`**: mounts the store unformatted and serves `--get-only`
  reads. Measures real device reads without SSD write wear.

### Manual Run Example

```sh
just integration-up
mkdir -p ~/scratch/hand && cd ~/scratch/hand
$CARGO_TARGET_DIR/release/snode --device ../x.img --port 21248 --bind-ip 10.77.0.1
sudo ip netns exec morze-test $CARGO_TARGET_DIR/release/snode-bench \
    --server 10.77.0.1:21248 --bind-ip 10.77.0.2 --clients 4 \
    --chunks 16384 --size 65536 --inflight 16
cd -
just integration-down
```

If you brought the topology up with `up` or `just integration-up`, it
outlives `run`. If `run` created the topology itself, it tears down
automatically on exit and leaves no stray processes, qdiscs, or
interfaces.
