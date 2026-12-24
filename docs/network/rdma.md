# RDMA and GPUDirect RDMA Design

Status: Design
Scope: `snode`, `proto/cnode`, `cnode`, `client/snode`, `lfsnode`, `client/fs`, `client/gpu-rdma`

This document specifies the RDMA and GPUDirect RDMA transport architecture for
`morze`. It keeps Shinkansen as the reliable control plane and adds a
server-initiated, one-sided RDMA data plane over `libibverbs` (`rdma-core`) for
bulk chunk I/O and direct GPU memory transfers.

## 1. Two-Plane Architecture

`morze` separates small, fenced control traffic from bulk payload movement:

- **Control plane (Shinkansen over UDP / AF_XDP)**: Carries session setup,
  cluster-map epoch fencing (`map_epoch`), queue-pair (QP) parameter exchange,
  metadata operations (`OP_LFS_REQ` = `0x30`), and small chunk RPCs.
- **Data plane (one-sided RC RDMA)**: Moves bulk chunk payloads directly
  between client memory (host RAM or GPU VRAM) and `snode` registered buffers
  using server-initiated `IBV_WR_RDMA_READ` and `IBV_WR_RDMA_WRITE`.

### 1.1 Wire Opcodes

The existing pool-scoped chunk opcodes in `snode/src/lib.rs` span `0x15`
through `0x1B` (`OP_POOL_PUT` .. `OP_POOL_GET_RANGE`). RDMA extends this range
without colliding with `lfsnode` (`OP_LFS_REQ` = `0x30`):

| Opcode | Value | Plane | Purpose |
| --- | --- | --- | --- |
| `OP_RDMA_CONNECT` | `0x1C` | Control | Exchange RC QP params, PSN, GID/LID, and lane binding |
| `OP_RDMA_DISCONNECT` | `0x1D` | Control | Tear down QP, release peer binding, reclaim pending slots |
| `OP_POOL_PUT_RDMA` | `0x1E` | Control + RDMA READ | Client publishes `(raddr, rkey, len, crc32c)`; server pulls |
| `OP_POOL_GET_RDMA` | `0x1F` | Control + RDMA WRITE | Client publishes `(raddr, rkey, max_len)`; server pushes |
| `OP_POOL_GET_RANGE_RDMA` | `0x20` | Control + RDMA WRITE | Range variant of `OP_POOL_GET_RDMA` with `(offset, len)` |
| `OP_POOL_APPEND_RDMA` | `0x21` | Control + RDMA READ | Append with `expected_offset`; server pulls and seals/advances |

### 1.2 Server-Initiated One-Sided Flow

Every RDMA data RPC is initiated by the client over Shinkansen and completed by
the server after durability or transfer completion:

```text
PUT / APPEND:
  Client                                    snode lane
    |--- OP_POOL_PUT_RDMA (raddr, rkey, ----->|  1. Verify map_epoch fence
    |      len, crc32c, pool, chunk_id)       |  2. Allocate local staging slot
    |<== IBV_WR_RDMA_READ (server pulls) =====|  3. Issue RDMA READ into slot
    |                                         |  4. Verify CRC32C on payload
    |                                         |  5. Write extent + MDB WAL commit
    |<-- Shinkansen ACK (status, map_epoch) --|  6. Reply only after Durable flush

GET / GET_RANGE:
  Client                                    snode lane
    |--- OP_POOL_GET[_RANGE]_RDMA (raddr, --->|  1. Verify pool/chunk/range
    |      rkey, max_len, offset, len)        |  2. Read NVMe into FixedReadPool slot
    |                                         |  3. Verify CRC32C on payload
    |=== IBV_WR_RDMA_WRITE (server pushes) ==>|  4. Issue RDMA WRITE from slot MR
    |<-- Shinkansen ACK (bytes_written, crc) -|  5. Reply after send WC succeeds
```

Why server-initiated?

- The server never exposes long-lived `rkey`s to its `FixedReadPool` or extent
  staging memory, shrinking the blast radius of a buggy or stalled client.
- `snode` controls backpressure directly by bounding how many in-flight RDMA
  work requests each lane posts.
- `map_epoch` fencing, CRC32C verification, and `FlushPolicy::Durable` commit
  stay on the single owning lane thread with no extra round-trips.

### 1.3 QP Exchange (`OP_RDMA_CONNECT` / `OP_RDMA_DISCONNECT`)

Each client-to-lane RC QP is established via `OP_RDMA_CONNECT` using the
little-endian `RdmaEndpointInfo` (32 bytes) wire descriptor:

- **Request (32 bytes)**: `RdmaEndpointInfo` containing `qpn` (`u32`), `psn`
  (`u32`), `gid` (`[u8; 16]`), `lid` (`u16`), `mtu` (`u32`), `gid_index`
  (`u8`), and `transport` (`u8`: `1 = RoceV2`, `2 = InfiniBand`).
- **Response (36 bytes)**: `qp_id` (`u32`) followed by the server's 32-byte
  `RdmaEndpointInfo`.
- Both sides transition `RESET -> INIT -> RTR -> RTS` locally before replying
  or issuing the first RDMA RPC.
- `OP_RDMA_DISCONNECT` passes `qp_id` (`u32`) and drains/destroys the QP.
  Transport loss or Shinkansen session timeout triggers the same cleanup path.

## 2. Transport Support via `libibverbs`

A single backend built directly on `libibverbs` (`rdma-core`) supports:

- **InfiniBand** hardware HCAs (native IB fabric, LID-based addressing).
- **RoCEv2** hardware NICs (UDP/IP-encapsulated RDMA, GID-based addressing).
- **SoftRoCE (`rdma_rxe`)** software kernel driver for local CI, WSL2/VM
  development, and protocol torture tests over `veth` pairs.

No separate transport implementations are needed for hardware vs software RDMA;
all differences are handled by runtime discovery and capability clamping.

### 2.1 Dynamic GID Index Discovery (RoCEv2 / SoftRoCE)

RoCEv2 and `rdma_rxe` expose multiple GID table entries (RoCE v1 vs v2, IPv4-
mapped vs link-local IPv6). Hardcoding index `0` breaks on most Linux kernels.
At startup, the backend scans:

```text
/sys/class/infiniband/<dev>/ports/1/gid_attrs/types/*
/sys/class/infiniband/<dev>/ports/1/gids/*
```

Selection rules (matching `discover_gid_index_in`):

1. Enumerate numeric entries under `gids/*` sorted by index.
2. Parse each GID as IPv6 (matching IPv4 targets via IPv4-mapped `::ffff:a.b.c.d`).
3. Prefer the first matching entry whose `gid_attrs/types/<idx>` equals `RoCE v2`.
4. Fall back to the first matching entry of another type if no `RoCE v2` entry matches.
   Filtering by `gid_attrs/ndevs/*` is not currently performed by `discover_gid_index_in`.

### 2.2 Capability Query and Clamping

During device initialization, `snode` and clients call `ibv_query_device` and
`ibv_query_port` and clamp all configured parameters to device limits:

- `max_qp_wr`, `max_cqe`, `max_sge` (clamped to lane queue depths).
- `max_qp_rd_atom` / `max_qp_init_rd_atom` (clamped to in-flight RDMA READs).
- `active_mtu` (negotiated as `min(client_mtu, server_mtu, port_active_mtu)`).
- `max_mr_size` (bounds single registration size).
- Feature flags (e.g., `dmabuf` registration support probed dynamically).

### 2.3 Memory Region Deregistration Safety

Both `MockRdmaBackend` and `VerbsBackend` track in-flight work-request
references per registered memory region (MR). Calling `dereg_mr` while any
posted WR still references that MR fails with `RdmaError::MrBusy` until the
corresponding completion is polled or the owning QP is reset or destroyed.
Kernel `EBUSY` returned by `ibv_dereg_mr` also maps to `RdmaError::MrBusy`.

`MrPool` drops leak pinned backing pages (preventing HCA DMA use-after-free),
increment `mr_pool_leak_count()`, and panic in both debug and release builds
unless the thread is already unwinding.

### 2.4 Chunked Completion Polling

`VerbsBackend::poll_cq_into` loops `ibv_poll_cq` in 64-entry chunks using a
reused scratch buffer until either `max_entries` completions are collected or
the driver returns fewer entries than requested. Callers requesting more than
64 completions receive all available completions up to `max_entries`.

## 3. Shared-Nothing Per-Lane `snode` Design

`snode` strictly preserves its shared-nothing architecture: one reactor thread
per lane, zero `Mutex`/`RwLock` or cross-thread atomics on the hot path, and
zero synchronous disk/DB calls on attached lane threads.

### 3.1 `RdmaLane` State Ownership

Each lane owns one `RdmaLane` stored in `UnsafeCell` with `unsafe impl Sync`,
mirroring `ExtentFs` in `snode/src/extent_fs.rs`:

- One `ibv_cq` (or paired send/recv CQs) per lane.
- One `ibv_comp_channel` per lane for idle wakeups.
- Per-peer `ibv_qp` table indexed by `qp_id` (no locking; only the
  owning lane mutates or polls its QPs).
- Pre-allocated completion buffer (`wc_scratch: Vec<WorkCompletion>`) and
  lane-private `staging_pool: MrPool` slot pool reused every reactor round
  (zero per-op heap allocation).

The `ibv_pd` (Protection Domain) and device `ibv_context` may be shared read-
only across lanes created at startup, because `ibv_pd` is immutable after
registration and never locked by our code on the hot path.

### 3.2 Server-Side NVMe -> HCA MR Registration

At lane startup, the planned per-lane RDMA module in `snode` registers the
backing memory of `laneio::FixedReadPool` (`laneio/src/fixed_bufs.rs`) with
`ibv_reg_mr` once:

- Access flags: `IBV_ACCESS_LOCAL_WRITE = 1` (`SERVER_LOCAL_MR_ACCESS`) for
  server-owned MRs (NVMe reads into the slot).
- Remote access flags are intentionally omitted on server-owned MRs; the
  server initiates `IBV_WR_RDMA_WRITE` / `IBV_WR_RDMA_READ` locally using
  its slot `lkey` with no remote `rkey` exposure.
- Result: on `GET` and `GET_RANGE`, `snode` avoids an extra server-side copy
  by posting `IBV_WR_RDMA_WRITE` directly from the `FixedReadPool` slot filled
  by NVMe. On `PUT` and `APPEND`, payloads are pulled via `IBV_WR_RDMA_READ`
  into pre-registered per-lane `staging_pool` slots (32 slots x 256 KiB per
  lane by default) before writing extents. RDMA throughput is not yet
  benchmarked in `docs/guides/perf.md`.
- Each staging slot is checked out per op and returned to `staging_pool` on
  completion or error/QP eviction.

### 3.3 Polling and Idle Wakeup

- **Busy / active mode**: The lane reactor calls `ibv_poll_cq` directly into
  its reused `ibv_wc` scratch buffer on each poll iteration. No syscalls are
  issued while work is flowing.
- **Idle mode**: When the lane has no runnable Shinkansen, disk, or RDMA work,
  it arms the CQ once with `ibv_req_notify_cq(cq, 0)` and submits an `io_uring`
  `POLL_ADD` SQE on `comp_channel->fd` alongside existing network and NVMe
  SQEs. A single `io_uring_enter` wakes the lane on any event. After wakeup,
  the lane calls `ibv_get_cq_event` and `ibv_ack_cq_events` in batch before
  re-entering busy poll.

### 3.4 Correctness Ordering: Fencing, CRC32C, and Durability

The RDMA data plane does not weaken any `snode` durability or fencing rule:

1. **Epoch fencing**: `map_epoch` is checked on RPC arrival before posting
   `IBV_WR_RDMA_READ` or `IBV_WR_RDMA_WRITE`. Stale epochs are rejected with
   no data movement.
2. **CRC32C verification**:
   - On `PUT` / `APPEND`: after the RDMA READ work completion succeeds, the
     lane verifies the payload CRC32C against the RPC header checksum before
     handing the buffer to `ExtentFs`.
   - On `GET` / `GET_RANGE`: the lane verifies stored chunk CRC32C before
     posting `IBV_WR_RDMA_WRITE` (or reports the computed CRC32C in the ACK).
3. **`FlushPolicy::Durable` and `morze-mdb` WAL commit**: On `PUT` / `APPEND`,
   the Shinkansen ACK is withheld until extent writes complete and the
   `morze-mdb` WAL commit finishes via the background `UnitManager` handoff
   (matching `diskio::FlushPolicy::Durable` in `diskio/src/device/mod.rs`).

## 4. Control-Plane Advertisement (`cnode`)

`proto/cnode/src/map.rs` adds optional RDMA metadata to `DeviceRecord` using
`#[serde(default)]` so existing snapshots and clients remain wire-compatible:

```rust
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RdmaTransport {
    RoceV2,
    InfiniBand,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RdmaCaps {
    pub transport: RdmaTransport,
    pub gid: [u8; 16],
    pub lid: u16,
    pub mtu: u32,
    pub max_mr_bytes: u64,
    pub device_name: String,
}
```

`DeviceRecord` gains:

```rust
#[serde(default)]
pub rdma: Option<RdmaCaps>,
```

- Nodes without RDMA hardware or with RDMA disabled omit `rdma` (`None`).
- Clients inspect `DeviceRecord.rdma` when selecting whether to issue
  `OP_RDMA_CONNECT` or stay on Shinkansen UDP/AF_XDP.
- `cnode` stores and replicates `RdmaCaps` opaquely inside `ClusterMap`.

## 5. `lfsnode` and `client/fs` Integration

RDMA support is gated behind an opt-in Cargo feature (`--features rdma`) so
builds without `libibverbs-dev` / `rdma-core` stay unchanged.

- **Metadata RPCs stay on Shinkansen**: `OP_LFS_REQ` (`0x30`), lease renewal,
  shard routing, and directory/file metadata remain on Shinkansen UDP/AF_XDP.
- **`lfsnode` storage adapter (`SnodeShardStore`)**: In
  `lfsnode/src/snode_store.rs`, bulk SST flushes, compactions, and WAL segment
  uploads/reads switch to `OP_POOL_PUT_RDMA`, `OP_POOL_GET_RDMA`,
  `OP_POOL_GET_RANGE_RDMA`, and `OP_POOL_APPEND_RDMA` when `--features rdma`
  is enabled and the target `DeviceRecord` advertises `rdma: Some(_)`.
- **`client/fs` data handles**: `ReadHandle` and `AppendHandle` in
  `client/fs/src/lib.rs` opportunistically use RDMA chunk RPCs for bulk data
  transfers exceeding a configurable threshold (e.g., 64 KiB), falling back
  transparently to Shinkansen chunk RPCs when RDMA is unavailable or disabled.

## 6. GPUDirect RDMA (`client/gpu-rdma` / `morze-gpu-rdma`)

The opt-in crate `client/gpu-rdma` (package name `morze-gpu-rdma`) enables
GPU VRAM <-> `snode` HCA transfers. Direct
device-to-HCA transfer without host staging requires `dmabuf` or
`nvidia-peermem` registration (`GpuRdmaMode::Strict`); otherwise,
`GpuRdmaMode::AllowHostStaging` stages payloads through pinned host RAM.

### 6.1 Zero Compile-Time CUDA Toolkit Dependency

`morze-gpu-rdma` has no build-time dependency on `nvcc`, `cuda.h`, or
`libcudart`. It loads `libcuda.so.1` dynamically at runtime via `dlopen` /
`dlsym` and resolves only the required CUDA Driver API symbols (such as
`cuMemGetHandleForAddressRange`, `cuDeviceGetPCIBusId`, `cuStreamSynchronize`,
`cuPointerGetAttribute`, `cuMemAlloc_v2`, and `cuMemHostAlloc`). Machines
without CUDA drivers still compile the workspace cleanly and fail gracefully
only if GPU RDMA is requested at runtime.

### 6.2 Memory Registration Paths

1. **Primary: `dmabuf`**: Calls `cuMemGetHandleForAddressRange` with
   `CU_MEM_RANGE_HANDLE_TYPE_DMA_BUF_FD` to obtain a Linux `dmabuf` fd for the
   GPU allocation, then registers it with `ibv_reg_dmabuf_mr`. Works on modern
   Linux kernels without out-of-tree kernel modules.
2. **Fallback: `nvidia-peermem`**: If `dmabuf` is unsupported by the HCA,
   kernel, or GPU driver, falls back to registering the device pointer directly
   via `ibv_reg_mr` through the `nvidia-peermem` kernel module.

### 6.3 `GpuRdmaMode`

The caller must explicitly choose failure vs fallback semantics:

```rust
pub enum GpuRdmaMode {
    /// Fail immediately if neither dmabuf nor nvidia-peermem succeeds.
    /// No silent CPU bounce buffers.
    Strict,
    /// Permit staging through pinned host RAM (falling back to a bounded
    /// pageable `Vec<u8>` if `cuMemHostAlloc` is unavailable) when true
    /// GPUDirect is unavailable (e.g., rdma_rxe SoftRoCE, CI, or dev
    /// workstations).
    AllowHostStaging,
}
```

### 6.4 `GpuMrPool`

Calling `ibv_reg_dmabuf_mr` or `ibv_reg_mr` on every I/O is prohibitively slow.
`GpuMrPool` caches registered GPU memory regions keyed by
`(dev_ptr, len, generation)`, preventing stale registrations from aliasing a
reused CUDA device virtual address after a free/realloc cycle. The pool tracks
active reference counts for in-flight RPCs, enforces a configurable `max_bytes`
byte cap with LRU eviction of idle entries, and exposes `evict(backend, dev_ptr)` (and `evict_key(backend, dev_ptr, len, generation)`)
so callers can explicitly invalidate and deregister idle entries for a freed
device allocation (failing with `MrInUse` if an entry still holds active
in-flight references, and calling `dereg_mr` before removing the entry so
deregistration errors never leak handles). Callers using the convenience
`GpuSnodeClient` / `GpuFsClient` methods (which register at generation `0`)
must call `evict_ptr(dev_ptr)` before freeing or reallocating that device
address. Dropping a non-empty `GpuMrPool` increments
`gpu_mr_pool_leak_count()` and panics (unless already unwinding) to catch
missing `deregister_all` calls.

### 6.5 CUDA Stream Synchronization Ordering

- **GET into GPU VRAM**: `snode` completes `IBV_WR_RDMA_WRITE` and sends the
  Shinkansen ACK. Only after the ACK is received (guaranteeing HCA writes are
  visible to PCIe/GPU) does the client signal downstream CUDA kernels on the
  caller's stream.
- **PUT / APPEND from GPU VRAM**: Producer CUDA kernels must complete (via
  stream synchronization or recorded event completion) before the client
  issues `OP_POOL_PUT_RDMA` / `OP_POOL_APPEND_RDMA`. The GPU buffer must remain
  unmodified and unfreed until the Shinkansen ACK arrives.

### 6.6 PCIe BDF Affinity Selection

When multiple HCAs or GPUs exist, `morze-gpu-rdma` reads each GPU's PCIe BDF
via `cuDeviceGetPCIBusId` and each HCA's PCIe BDF from
`/sys/class/infiniband/<dev>/device` symlink target. It selects the HCA
sharing the nearest PCIe root complex / switch (longest common sysfs ancestor
path) to avoid unnecessary UPI/QPI or cross-socket traffic.

## 7. Erasure Coding (`ec:k:m`) & Uniform LRC (`ulrc:k:l:g`) Behavior

Erasure-coded and Uniform LRC pools (`ProtectionSpec::Ec`, `ProtectionSpec::UniformLrc`) interact with RDMA as follows:

- **Direct zero-copy reads (`get_into_mr` / `get_range_into_mr`)**: Probes the 16-byte `MZEC` header, computes the touched data-shard byte spans (`compute_striped_mr_spans`), and issues `OP_POOL_GET_RANGE_RDMA` directly into the caller's `RemoteMrSlice` (skipping the `MZEC` header). On closed device, placement mismatch, header error, short read, or any shard failure, returns `SnodeClientError::RdmaFallbackRequired` so callers fall back cleanly to host-side reconstruction.
- **Host-memory RDMA with per-shard UDP fallback**: Standard `put_ec`, `get_ec`, `put_ulrc`, `get_ulrc`, and `get_range_ulrc` use the pre-registered host `MrPool` (`try_rdma_get_to_vec`, `try_rdma_get_range_to_vec`, `try_rdma_put_from_slice`) and fall back transparently to `shinkansen` UDP on transport/QP/slot/`CODE_RDMA_FAILED`/`CODE_UNKNOWN_OP`/`CODE_OVERLOADED` errors (propagating `CODE_STALE_EPOCH`, `CODE_NOT_FOUND`, `CODE_SEALED`, `CODE_OFFSET_MISMATCH`).
- **Write guards**: `put_from_mr` and `append_from_mr` explicitly return `RdmaFallbackRequired` for EC/ULRC since parity encoding runs on the host CPU.
- **Bulk MR slot allocation**: `MrPool::lease_n` and `MrPool::release_n` provide atomic batched slot acquisition and release for multi-shard fan-out (rolling back on `PoolExhausted` or foreign-pool errors).
- **GPU-RDMA fallback & partial CPU recovery**: Under `GpuRdmaMode::AllowHostStaging`, `GpuSnodeClient::{get_into_gpu, get_range_into_gpu, put_from_gpu, append_from_gpu}` and `GpuFsClient::{read_file_into_gpu, read_at_into_gpu, write_from_gpu, append_from_gpu}` delegate to host-staged transfers when direct GPU registration is unavailable (read paths also fall back on fallback-eligible errors; `GpuFsClient::write_from_gpu` never retries via `write_append` after `open_append` / `append_from_mr` has started). `recover_missing_spans_on_cpu` + `copy_recovered_spans_to_gpu` allow reconstructing only missing spans on CPU (local-XOR for ULRC or RS decode for EC) instead of re-fetching healthy spans.
- **Validation**: `MockRdmaBackend` scatter-gather unit tests cover both healthy (including `wc.byte_len == 0`) and degraded EC/ULRC range reads; SoftRoCE (`rdma_rxe`) / real-HCA hardware validation remains optional.

## 8. Testing Strategy and Formal Verification

### 8.1 Automated and Hardware Test Layers

1. **Unit tests with `MockRdmaBackend`** (`blocks/rdma/tests/rdma_tests.rs`
   and `snode` / `client/gpu-rdma` test suites):
   Deterministic in-process mock implementing the RDMA verb trait validates QP
   state transitions, `map_epoch` fencing, CRC32C mismatch rejection, slot
   exhaustion, `dereg_mr` busy refcounting, `OP_RDMA_DISCONNECT` cleanup, and
   fault eviction without kernel RDMA devices.
2. **Docker SoftRoCE (`rdma_rxe`) integration test**: When
   `/dev/infiniband/uverbs0` is present, verifies `rdma_available()`, performs
   a real byte-equality `FsClient` write/read/range roundtrip (with RDMA
   enabled if an IB device is present under `/sys/class/infiniband`), and
   checks that `GpuRdmaMode::Strict` fails loudly when `gpu_rdma_available()` is
   false. Otherwise the test skips cleanly.
3. **Hardware GPU validation (optional / not run in CI)**: Positive
   `GpuRdmaMode::AllowHostStaging` tests (`GpuMrPool`, CUDA stream ordering,
   `dlopen("libcuda.so.1")` symbol resolution) and negative
   `GpuRdmaMode::Strict` tests require a host with a CUDA GPU and driver.
4. **Hot-path syscall gate**: `scripts/check-hotpath-syscalls.sh` checks
   with `strace` for zero synchronous disk/DB syscalls (`pread64`,
   `pwrite64`, `fsync`, `fdatasync`) on attached `snode` lane threads.
5. **Quint model gate**: Formal verification checks `AllInvariants` across QP
   lifecycle, MR slot conservation, crash recovery, and `CODE_STALE_EPOCH`
   fencing.

### 8.2 Quint Model (Planned: `models/rdma_rendezvous/`)

A Quint specification is planned under `models/rdma_rendezvous/` (not yet
present on this branch) to model the two-plane rendezvous protocol before
shipping the full data-plane integration:

- State variables: client QP state, server QP state, `map_epoch`, registered
  memory generation/revocation, in-flight `RDMA_READ`/`RDMA_WRITE` ops,
  extent write completion, `morze-mdb` WAL commit state, and Shinkansen ACK.
- Safety invariants:
  - No ACK before CRC32C verification and `FlushPolicy::Durable` WAL commit.
  - No `RDMA_READ`/`RDMA_WRITE` executes on a stale `map_epoch` or after
    `OP_RDMA_DISCONNECT` revokes the QP.
  - Client never reuses or frees a registered buffer before receiving the
    matching Shinkansen ACK or completing QP teardown.
- Fault actions: packet loss/reorder on Shinkansen, mid-transfer QP error,
  client disconnect, and server lane restart.
