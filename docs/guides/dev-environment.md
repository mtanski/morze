# Dev Environment and Emulation

Local workstation setup, emulation tiers, software RDMA, profiling, and the
veth-pair integration harness. For build targets and repository layout, see
[development.md](development.md).

## 1. Emulation Tiers

Most dev machines and CI runners lack RDMA NICs, NVMe PLP drives, and
power-cut rigs. Hardware-dependent capabilities sit behind narrow traits with
emulated implementations in CI and real hardware runs in the lab.

| Concern | T1: in-process (primary) | T2: VM guest / stock kernel | T3: real hardware |
| --- | --- | --- | --- |
| RDMA bearer | `MockRdmaBackend` (emulates hardware quirks) | SoftiWARP (`siw`) / SoftRoCE (`rdma_rxe`) | RoCEv2 / InfiniBand NICs |
| UDP / `AF_XDP` | Loopback / veth pair | `shinkansen` UDP / `SKB_MODE` veth | Native NIC zero-copy / GSO |
| NVMe | File or tmpfs with `O_DIRECT` + `io_uring` | QEMU NVMe, `null_blk zoned=1` | PLP, FDP, ZNS, DSM/Verify |
| Fault injection | Deterministic mocks (`ENOSPC`, `WouldBlock`, `EINTR`, `WrFlushErr`) | `dm-flakey`, `dm-dust`, `dm-log-writes` | Power-cut rigs |
| Cluster | In-process daemons + `SimNet` | Multi-VM | Full physical cluster |

## 2. Software RDMA (T2)

Software RDMA exposes the real `libibverbs` API without specialized NICs:

| Driver | Transport | Capabilities |
| --- | --- | --- |
| SoftiWARP (`siw`) | TCP (iWARP) | RC QPs, RDMA READ/WRITE, SEND with immediate |
| SoftRoCE (`rdma_rxe`) | UDP (RoCEv2) | RC and UD QPs, RDMA READ/WRITE |

Use software RDMA for correctness, repair, and control-plane tests only; never
size production performance from it.

```sh
sudo apt install linux-modules-extra-$(uname -r) rdma-core perftest
# Option A: SoftiWARP
sudo modprobe siw && sudo rdma link add siw0 type siw netdev eth0
# Option B: SoftRoCE
sudo modprobe rdma_rxe && sudo rdma link add rxe0 type rxe netdev eth0
```

Baseline raw verbs with `ib_write_bw` and `ib_send_lat`. To run the full local
SoftRoCE (`rdma_rxe` over a temporary `veth` pair) + CUDA GPU + PyTorch EC/ULRC
recovery suite:

```sh
just e2e-rdma-gpu                      # scripts/e2e-local-rdma-gpu.sh (auto-cleans rxe0)
bazel test --config=e2e //:rdma_e2e    # Bazel suite (9 RDMA/GPU/PyTorch targets)
```

## 3. Build Prerequisites

Check required tools with `just doctor` (reports `cargo`, `bazel`, `node`,
`npm`, `npx`, `just`, `strace`, `python3`, and the local Quint CLI).

- **Local target dir:** keep `CARGO_TARGET_DIR` on local ext4/XFS disk (`<repo>/target` by default, never on tmpfs).
- **One-time workspace + Quint setup:** run `just setup`.
- **`blocks/ec` (ISA-L + `bindgen`):** install `libisal-dev` and `libclang-common-*-dev` (or set `BINDGEN_EXTRA_CLANG_ARGS` to your host GCC include path).
- **Raw device testing:** `/dev/nvme0n1p4` is the only raw partition used on the reference dev box. Always confirm `findmnt /dev/nvme0n1p4` is empty before writing, and develop write paths on `tmpfs` first.

## 4. Profiling

With `kernel.perf_event_paranoid = 1` and `kernel.kptr_restrict = 0`, sample a
running daemon directly:

```sh
RUSTFLAGS="-C force-frame-pointers=yes" cargo build --release
perf record -F 499 -g --call-graph fp,8 -p <pid> -- sleep 4
```

- Run A/B benchmark comparisons on plain release builds; frame pointers add ~10-15% per-op overhead.
- Keep `perf.data` outside the repository and remove it when finished.
- `snode` prints an `io_enters` census in its stats output to track `io_uring_enter` calls with minimal overhead.

## 5. Veth Integration Harness

`scripts/integration.sh` (`just integration`) drives real `snode` lanes and
`snode-bench` across a host/netns veth pair managed by `scripts/veth-test.sh`.
See [perf.md](perf.md) for measured baselines.

Prerequisites: passwordless `sudo -n`, `iproute2` (`ip`, `tc`), and `python3`.

### Network Topology

- Host interface: `morze0` (`10.77.0.1/24`)
- Netns `morze-test`: `morze1` (`10.77.0.2/24`)
- Default MTU: `9000` (override with `--mtu N` or `VETH_MTU`)
- `scripts/veth-test.sh` subcommands: `up`, `loss <pct>`, `delay <ms>`, `lossdelay`, `clear`, `mtu <n>`, `run <cmd...>`, `down`

### Common Runs

```sh
just integration list
just integration run read-populate
just integration run read-cold --repeat 3
just afxdp-bench
```

`$READ_STORE_DIR` defaults to `~/scratch/integration/read-store`. Run
`read-populate` once to write test chunks, then use `read-cold` (`--get-only`)
for zero-wear device read runs.

### Manual Veth Run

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
