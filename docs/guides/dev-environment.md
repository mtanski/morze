# Development Environment and Emulation

This manual describes local workstation setup, hardware emulation tiers,
software RDMA configuration, profiling, and the veth-pair integration
harness.

## Description

### Emulation Tiers

Most development machines and CI runners lack RDMA NICs, NVMe PLP drives,
and power-cut rigs. Hardware-dependent capabilities sit behind narrow traits
with emulated implementations for CI and direct hardware implementations for
lab testing.

| Concern | T1: in-process (primary) | T2: VM guest / stock kernel | T3: real hardware |
| --- | --- | --- | --- |
| RDMA bearer | `MockRdmaBackend` (emulates hardware quirks) | SoftiWARP (`siw`) / SoftRoCE (`rdma_rxe`) | RoCEv2 / InfiniBand NICs |
| UDP / `AF_XDP` | Loopback / veth pair | `shinkansen` UDP / `SKB_MODE` veth | Native NIC zero-copy / GSO |
| NVMe | File or tmpfs with `O_DIRECT` + `io_uring` | QEMU NVMe, `null_blk zoned=1` | PLP, FDP, ZNS, DSM/Verify |
| Fault injection | Deterministic mocks (`ENOSPC`, `WouldBlock`, `EINTR`, `WrFlushErr`) | `dm-flakey`, `dm-dust`, `dm-log-writes` | Power-cut rigs |
| Cluster | In-process daemons + `SimNet` | Multi-VM | Full physical cluster |

### Software RDMA (T2)

Software RDMA exposes the `libibverbs` API without specialized NICs:

| Driver | Transport | Capabilities |
| --- | --- | --- |
| SoftiWARP (`siw`) | TCP (iWARP) | RC QPs, RDMA READ/WRITE, SEND with immediate |
| SoftRoCE (`rdma_rxe`) | UDP (RoCEv2) | RC and UD QPs, RDMA READ/WRITE |

Use software RDMA for correctness, repair, and control-plane tests only.
Do not derive production performance sizing from software RDMA runs.

```sh
sudo apt install linux-modules-extra-$(uname -r) rdma-core perftest
# Option A: SoftiWARP
sudo modprobe siw && sudo rdma link add siw0 type siw netdev eth0
# Option B: SoftRoCE
sudo modprobe rdma_rxe && sudo rdma link add rxe0 type rxe netdev eth0
```

Measure raw verbs baselines with `ib_write_bw` and `ib_send_lat`. To run the
local SoftRoCE (`rdma_rxe` over a temporary `veth` pair), CUDA GPU, and
PyTorch EC/ULRC recovery suite:

```sh
./scripts/e2e-local-rdma-gpu.sh          # SoftRoCE + CUDA + PyTorch (auto-cleans rxe0)
bazel test --config=e2e //:rdma_e2e      # Bazel suite (9 RDMA/GPU/PyTorch targets)
```

### Build Prerequisites

Required tools are `cargo`, `bazel`, `node`, `npm`, `strace`, `python3`, and
the local Quint CLI.

- **Local target directory:** Keep `CARGO_TARGET_DIR` on local ext4 or XFS
  disk (`<repo>/target` by default, never on tmpfs).
- **One-time Quint setup:** Run `(cd models/shinkansen && npm ci --no-audit
  --no-fund)`.
- **`blocks/ec` (ISA-L and `bindgen`):** Install `libisal-dev` and
  `libclang-common-*-dev`, or set `BINDGEN_EXTRA_CLANG_ARGS` to the host GCC
  include path.
- **Raw device testing:** `/dev/nvme0n1p4` is the only raw partition used on
  the reference development host. Verify that `findmnt /dev/nvme0n1p4` is
  empty before writing, and test write paths on `tmpfs` first.

### Profiling

With `kernel.perf_event_paranoid = 1` and `kernel.kptr_restrict = 0`, a
running daemon can be sampled directly:

```sh
RUSTFLAGS="-C force-frame-pointers=yes" cargo build --release
perf record -F 499 -g --call-graph fp,8 -p <pid> -- sleep 4
```

Run A/B benchmark comparisons on plain release builds, because frame
pointers add approximately 10-15% per-operation overhead. Store `perf.data`
outside the repository and remove it when finished. `snode` reports an
`io_enters` counter in its statistics output to track `io_uring_enter` call
counts with low overhead.

### Veth Integration Harness

`scripts/integration.sh` drives `snode` lanes and `snode-bench` across a
host and network-namespace veth pair managed by `scripts/veth-test.sh`.
Prerequisites are passwordless `sudo -n`, `iproute2` (`ip`, `tc`), and
`python3`.

#### Network Topology

- Host interface: `morze0` (`10.77.0.1/24`)
- Network namespace `morze-test`: `morze1` (`10.77.0.2/24`)
- Default MTU: `9000` (override with `--mtu N` or `VETH_MTU`)
- `scripts/veth-test.sh` subcommands: `up`, `loss <pct>`, `delay <ms>`,
  `lossdelay`, `clear`, `mtu <n>`, `run <cmd...>`, `down`

## Examples

Run common integration and ceiling profiles:

```sh
./scripts/integration.sh list
./scripts/integration.sh run read-populate
./scripts/integration.sh run read-cold --repeat 3
./scripts/lane-ceiling.sh afxdp
```

`$READ_STORE_DIR` defaults to `~/scratch/integration/read-store`. Run
`read-populate` once to write test chunks, then use `read-cold`
(`--get-only`) for device read runs that do not write to the SSD.

Run a manual veth session:

```sh
./scripts/veth-test.sh up
mkdir -p ~/scratch/hand
./target/release/snode \
  --device ~/scratch/hand/x.img --port 21248 --bind-ip 10.77.0.1
sudo ip netns exec morze-test ./target/release/snode-bench \
  --server 10.77.0.1:21248 --bind-ip 10.77.0.2 --clients 4 \
  --chunks 16384 --size 65536 --inflight 16
./scripts/veth-test.sh down
```

## See Also

[development.md](development.md),
[perf.md](perf.md)
