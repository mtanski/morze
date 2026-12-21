# Dev environment and emulation

Part of the design docs. Section numbers are global: the map is in [../README.md](../README.md).

## 1. Emulation strategy

Every hardware-dependent capability sits behind a trait
(`Device`, `PersistenceDomain`, `PlacementMode`) with an emulated
implementation that is buildable and tested in CI, and a real
implementation that compiles everywhere but is only exercised on hardware.

Three emulation tiers, used in this order:

| Concern | T1: in-process on the dev box (primary) | T2: VM guest, stock distro kernel | T3: real hardware |
| --- | --- | --- | --- |
| RDMA bearer | not available: only a kernel with an RDMA subsystem can carry it | SoftiWARP (`siw`, RDMA over TCP) and SoftRoCE (`rdma_rxe`, over UDP) on a stock kernel: real verbs, real QP/CQ/MR/rkey semantics | RoCEv2/IB hardware: latency, PFC/DCQCN, spraying, QP scale |
| UDP bearer (non-RDMA) | Kernel sockets over loopback | Shinkansen UDP between VMs; cloud NICs (EFA-class) on AWS instances | NICs: RoCEv2/IB, EFA, eRDMA, IRD-class |
| NVMe | Loop device / file with `O_DIRECT` + io_uring | QEMU NVMe, `null_blk zoned=1` for ZNS | PLP, FDP, ZNS, DSM/Verify, power-cut |
| HDD | `SimDevice` latency/throughput shaper (service time model) | QEMU I/O throttling | seek behavior, SMR |
| Crash/fault injection | In-process `FaultyDevice` (torn writes, lost writes, stale reads, reordering, bitrot, power-cut); `dm-flakey` on loop for kernel-path realism | `dm-flakey` / `dm-dust` / `dm-log-writes` | power-cut rigs |
| Persistent memory | File-backed mmap + explicit `persist(range)` (models clwb) | `memmap=nn!ss` fake pmem + DAX: real libnvdimm/DAX path | NVDIMM-N, CXL pmem |
| Reboot-stable DRAM | "reboot" = process restart; staging log in a host file; drives recovery-then-flush logic | `memmap=nn!ss` reserved region + kexec in guest: true memory retention test | warm-reset behavior per BIOS |
| Cluster | N node processes in one KVM guest, plus a deterministic simulator | multi-VM | - |

The Shinkansen UDP bearer runs natively on the dev box; its RDMA bearer
needs a kernel with RDMA support, so it is exercised in the T2 guest. The
bearer is chosen at startup from measured capability, not hard-coded
(4.11).

Build conventions: keep the cargo target directory off the network
filesystem (slow mounts; use a local scratch path); keep the toolchain
off the default PATH if the machine places it there.

### 1a. Emulated RDMA on the dev cluster (small instances)

RDMA in software is doable and gives the real verbs API, so the RDMA
bearer is exercised without hardware. Small instances have no RDMA NIC
and few vCPUs; the question is how fast software RDMA runs there, and
whether it beats the UDP bearer on the same box.

| software | underneath | kernel | what you get |
| --- | --- | --- | --- |
| SoftiWARP (`siw`, `CONFIG_RDMA_SIW`) | **TCP** (iWARP: DDP/MPA framing) | mainline, stock distro kernels (`linux-modules-extra`) | a real verbs device: RC QPs, RDMA READ/WRITE, SEND with immediate |
| SoftRoCE (`rdma_rxe`) | UDP (RoCEv2) | mainline, same package | a real verbs device: RC and UD QPs, RDMA READ/WRITE |
| hardware | RoCEv2 or IB | - | production |

The catch is speed, not feasibility: both are kernel software with copies
and per-QP kernel work. Expect a fraction of a tuned userspace TCP path
and a real CPU cost on a small instance. So the rule is:

- Build the **UDP bearer** natively on the dev box (kernel sockets over
  io_uring for the default path; AF_XDP later), and the **RDMA bearer**
  in the T2 guest (verbs / libibverbs). One binary covers both; the
  bearer is chosen at startup from measured capability (4.11).
- Measure on a small instance pair: the RDMA bearer through
  software RDMA against the UDP bearer, and raw libibverbs against the
  RDMA bearer. A raw verbs path exists only if the bearer's overhead is
  material.
- Never size performance from software RDMA; use it for correctness,
  scale-out logic, repair and control-plane tests.
- Probe device capabilities instead of assuming them; software devices
  implement a subset of verbs features.

Setup on a stock-kernel VM (Ubuntu): `apt install
linux-modules-extra-$(uname -r) rdma-core perftest`; then either
`modprobe siw; rdma link add siw0 type siw netdev eth0` (RDMA over TCP) or
`modprobe rdma_rxe; rdma link add rxe0 type rxe netdev eth0` (RoCE over
UDP); baselines: `ib_write_bw` and `ib_send_lat` for raw verbs, plus the ping-pong and 1 MiB PUT/GET harness (RTT, GB/s, CPU per GB/s) over both bearers. In Kubernetes the host creates the device and
the pod gets `/dev/infiniband/uverbs*` (init container with NET_ADMIN,
or a device plugin). iWARP is an IETF-standard RDMA-over-TCP suite with
hardware NICs available, so the software and hardware paths speak the
same protocol.

If a fabric appears that neither bearer can serve, that is the day to
revisit (a bearer for that NIC class, or a new bearer).

On a small instance pair, the RDMA bearer through
SoftiWARP and SoftRoCE, the UDP bearer (kernel sockets and io_uring), raw
libibverbs and raw io_uring TCP as baselines, kernel SCTP and `efa`-class
NICs where available. Numbers: RTT, GB/s, CPU per GB/s, p99 under 4 KiB
and 1 MiB PUT/GET. That table picks the bearer behavior per environment
and decides whether a raw verbs path is needed (4.11).

### 1b. Delivery contracts

The contracts (wire format, chunk records, transport, persistence
domains) are fixed early, and the policies and services are layered on
later: nothing built later revisits an earlier contract.

S3 over multiple namespaced object stores is the first service because it
needs only replicated chunks plus metadata: no EC, no block or POSIX
semantics (5.6). Everything outside the first service exists to keep the
node contract (section 2) and the on-disk format stable.

### 1c. Workspace layout

| Crate | Contents |
| --- | --- |
| `shinkansen` | the network engine, one crate with five modules: reactor, bearers (kernel UDP, AF_XDP, RDMA), transport (flows, streams, credits, slots), RPC, client library (network/design.md, reuse) |
| `px-device` | `Device` trait, io_uring block device, `URING_CMD` passthrough, `FaultyDevice`, `SimDevice` |
| `px-store` | segments, records, commit protocol, index, metadata log, recovery |
| `px-wire` | the node's op header and bodies as Rust types, encoded over `shinkansen::rpc` |
| `px-frontend` | wire ops -> store ops |
| `px-checksum` | CRC32C/CRC64, xxh3/BLAKE3 wrappers |
| `px-node` | daemon binary, config, admin CLI |
| `px-bench` | load generator, HDR histograms |
| `px-client` | the client library above the engine: modes (thin, map-aware, full), placement-aware routing, metadata, root and node RPCs; over `shinkansen::client` |
| `px-persist` | persistence domains and destage |
| `px-groups` | groups, fan-out, W-of-N, coordinator mode, repair hooks |
| `px-root` | root state: shard zero, acceptor ballots, roster, leases, map |
| `px-meta` | metadata shards: log chunks, checkpoints, leader lease |
| `px-ns` | namespace service: tenants, object stores, buckets, manifests |
| `px-s3` | S3 front end (SigV4, bucket and object ops, multipart, list) |
| `px-codec` | GF math, generic matrix EC, protection specs |
| `px-sim` | deterministic cluster simulator |

Crate prefix is a placeholder. `toy-osd` stays a scratchpad and is not
reused.

## This machine (mtanski-linux)

Native Ubuntu (kernel 7.0), not WSL2. Root filesystem is **XFS** on
a Samsung SSD 9100 PRO 2TB (`/dev/nvme0n1p3`); file-backed segment
images therefore measure XFS log-force costs on `fdatasync`, while
loop/raw-device tiers bypass the filesystem entirely. Partition
`/dev/nvme0n1p4` (233 GiB, raw) is reserved for device work and
owned by the user (chown + udev rule `99-nvme0n1p4-mtanski.rules`).

## Profiling

This is a development machine: `perf` is enabled for unprivileged
users and kernel symbols resolve. `/etc/sysctl.d/99-dev-perf.conf`
sets `kernel.perf_event_paranoid = 1` and `kernel.kptr_restrict = 0`
(`sudo sysctl --system` after a change). Sample the server during a
harness run with `perf record -F 499 -g --call-graph fp,8 -p <pid>
-- sleep 4`; call graphs need a frame-pointer build:
`RUSTFLAGS="-C force-frame-pointers=yes" cargo build --release`
(the plain release build has none, and A/B numbers are taken on the
plain build: the profiled one costs 10-15% more per operation). Put
`perf.data` outside the repository and delete it afterwards. The
server's own `io_enters` census (`stats` line, `laneio::enters`)
counts every ring enter by site and is free to leave on.

## Integration harness

The integration / benchmark harness (`scripts/integration.sh`, or
`just integration`; measured-performance side in
[../perf.md](../perf.md)) drives real `snode` server lanes and
`snode-bench` across a veth pair, because loopback is not a NIC
(no settable MTU, no netem). Prerequisites: passwordless
`sudo -n` (the netns, veth and tc work), iproute2 (`ip`, `tc`)
and python3.

The topology lives in `scripts/veth-test.sh` and is single source
of truth for names and addresses: host `morze0` 10.77.0.1/24 <->
`morze1` 10.77.0.2/24 inside netns `morze-test`, default MTU 9000
(override with `--mtu N` or `VETH_MTU`; a veth accepts up to
65535). Subcommands: `up` (create ns + pair, ping check),
`loss <pct>` / `delay <ms>` / `lossdelay` (netem on `morze1`
egress), `clear` (netem off), `mtu <n>`, `run <cmd...>` (run a
command inside the namespace), `down` (tear it all down).

Two profiles manage a persistent read store (`$READ_STORE_DIR`,
default `~/scratch/integration/read-store`): `read-populate` fills
it once (300,000 x 64 KiB = 19.7 GB written to disk exactly once,
into 25 GiB lane images; a re-run skips; no baseline line) and
`read-cold` starts the servers on it unformatted and gets every
record (bench `--get-only`) -- the only harness shape that
measures device reads, and free of SSD wear, so it may be run
freely.

To iterate by hand (server and bench from a scratch directory so
the lane image stays out of the repo; the binaries are at
`$CARGO_TARGET_DIR/release/`, default `<repo>/target`, on disk):

```
just integration-up
mkdir -p ~/scratch/hand && cd ~/scratch/hand
$CARGO_TARGET_DIR/release/snode --device ../x.img --port 21248 --bind-ip 10.77.0.1
sudo ip netns exec morze-test $CARGO_TARGET_DIR/release/snode-bench \
    --server 10.77.0.1:21248 --bind-ip 10.77.0.2 --clients 4 \
    --chunks 16384 --size 65536 --inflight 16
cd -
just integration-down          # from the repo root
```

Teardown contract: a topology you brought up with `up` (or `just
integration-up`) outlives `run` and is left exactly as it was; a
topology that a `run` created itself (no netns on the box when it
started) is taken down at exit. Either way nothing else is left
behind: no snode processes, no netem qdisc, no `morze0`, no
`morze-test`.
