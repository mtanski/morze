# RDMA and GPUDirect RDMA Design

Status: Design
Scope: `snode`, `proto/cnode`, `cnode`, `client/snode`, `client/fs`, `client/gpu-rdma`

This document specifies the read-only RDMA and GPUDirect RDMA transport
architecture for `morze`. It keeps Shinkansen as the reliable control plane
(and for all chunk writes) and adds a server-initiated, one-sided RDMA data
plane over `libibverbs` (`rdma-core`) for bulk chunk reads and direct GPU
memory loads.

## 1. Two-Plane Architecture

`morze` separates control traffic and writes from bulk read movement:

- **Control plane & writes (Shinkansen over UDP / AF_XDP)**: Carries session
  setup, cluster-map epoch fencing (`map_epoch`), queue-pair (QP) parameter
  exchange, metadata operations (`OP_LFS_REQ` = `0x30`), all chunk writes
  (`PUT` / `APPEND`), and small chunk reads.
- **Data plane (read-only one-sided RC RDMA)**: Moves bulk chunk read payloads
  directly from `snode` registered read buffers into client memory (host RAM
  or GPU VRAM) using server-initiated `IBV_WR_RDMA_WRITE`.

Why read-only?

- RDMA chunk writes would require reserving large pinned write-staging pools
  on every `snode` lane and granting `snode` remote read access to client
  buffers. Keeping writes on Shinkansen avoids pinned write-staging RAM and
  exposes only `MR_ACCESS_REMOTE_WRITE` on client receive MRs.

### 1.1 Wire Opcodes

The RDMA opcodes defined in `blocks/rdma/src/wire.rs` occupy `0x21..=0x25`,
separate from `lfsnode` (`OP_LFS_REQ` = `0x30`):

| Opcode | Value | Plane | Purpose |
| --- | --- | --- | --- |
| `OP_RDMA_CONNECT` | `0x21` | Control | Exchange RC QP params, PSN, GID/LID, and lane binding |
| `OP_RDMA_DISCONNECT` | `0x22` | Control | Tear down QP, release peer binding, reclaim pending slots |
| `OP_POOL_GET_RDMA` | `0x24` | Control + RDMA WRITE | Client publishes `(raddr, rkey, max_len)`; server pushes |
| `OP_POOL_GET_RANGE_RDMA` | `0x25` | Control + RDMA WRITE | Range variant of `OP_POOL_GET_RDMA` with `(offset, len)` |
| `OP_POOL_STAT` | `0x27` | Control | Epoch-fenced O(1) metadata-only `(ver_epoch, ver_seq, len)` probe |
| `OP_POOL_GET_SHARD_RDMA` | `0x28` | Control + RDMA WRITE | Server-verified `MZEC` shard range GET returning `(ver, len, orig_len)`; returns `CODE_SHARD_MISMATCH` (`0x0016`) on geometry/index mismatch |

### 1.2 Enabling RDMA in `snode`

- **`snode`:** pass `--rdma-dev <DEV>` (e.g. `mlx5_0`, `rxe0`) and optionally
  `--rdma-gid-index <IDX>` (defaults to sysfs auto-discovery for `--bind-ip`).
  Supported on both `--bearer udp` and `--bearer afxdp`. Each lane registers
  the shared `FixedReadPool` (matching `diskio::device`'s exact tiered/64 KiB
  shape via `snode::rdma_lane::ensure_shared_read_pool`) as its zero-copy
  `read_pool_mr` and advertises its `RdmaCaps` to `cnode` on registration.
- **`lfsnode`:** intentionally stays on Shinkansen UDP/`io_uring` because it
  serves metadata only and is not on the bulk data plane.

### 1.2 Server-Initiated One-Sided Flow

Every RDMA read RPC is initiated by the client over Shinkansen and completed by
the server after the `RDMA_WRITE` work completion finishes:

```text
GET / GET_RANGE:
  Client                                    snode lane
    |--- OP_POOL_GET[_RANGE]_RDMA (raddr, --->|  1. Verify pool/chunk/range
    |      rkey, max_len, offset, len)        |  2. Read NVMe into FixedReadPool slot
    |                                         |  3. Verify CRC32C on payload
    |=== IBV_WR_RDMA_WRITE (server pushes) ==>|  4. Issue RDMA WRITE from slot MR
    |<-- Shinkansen ACK (bytes_written) ------|  5. Reply after send WC succeeds
```

Why server-initiated?

- The server never exposes long-lived `rkey`s to its `FixedReadPool` or extent
  staging memory, shrinking the blast radius of a buggy or stalled client.
- `snode` controls backpressure directly by bounding how many in-flight RDMA
  work requests each lane posts.
- `map_epoch` fencing and CRC32C verification stay on the single owning lane
  thread with no extra round-trips.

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

At lane startup, the per-lane RDMA module in `snode` registers the backing
memory of `laneio::FixedReadPool` (`snode::rdma_lane::ensure_shared_read_pool`,
matching `diskio::device`'s exact tiered/64 KiB pool shape) with `ibv_reg_mr`
once:

- Access flags: `IBV_ACCESS_LOCAL_WRITE = 1` (`MR_ACCESS_LOCAL_ONLY`) for
  server-owned MRs (NVMe reads into the slot).
- Remote access flags are intentionally omitted on server-owned MRs; the
  server initiates `IBV_WR_RDMA_WRITE` locally using its slot `lkey` with no
  remote `rkey` exposure.
- Result: on `GET` and `GET_RANGE`, `snode` avoids an extra server-side copy
  by posting `IBV_WR_RDMA_WRITE` directly from the `FixedReadPool` slot filled
  by NVMe. Non-`FixedReadPool` reads (e.g. `--mem` mode or multi-segment
  appended chunks assembled on the heap) stream chunk-by-chunk through a single
  leased per-lane `staging_pool` slot (`DEFAULT_STAGING_SLOT_COUNT` = 4 slots x
  `DEFAULT_STAGING_SLOT_SIZE` = 1 MiB per lane), chaining the next `RDMA_WRITE`
  on each CQE and sending one final Shinkansen `Ok` reply once all bytes are
  transferred. There is no 1 MiB payload cap on non-`FixedReadPool` RDMA GETs.
  `OP_POOL_GET_RDMA`, `OP_POOL_GET_RANGE_RDMA`, and `OP_POOL_STAT` all enforce
  the per-lane `LaneEpochFence` (`CODE_STALE_EPOCH` on stale or uninitialized
  epochs). RDMA throughput is not yet benchmarked in `docs/guides/perf.md`.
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

### 3.4 Correctness Ordering: Fencing and CRC32C

The RDMA data plane does not weaken any `snode` fencing or integrity rule:

1. **Epoch fencing**: `map_epoch` is checked on RPC arrival before posting
   `IBV_WR_RDMA_WRITE`. Stale epochs are rejected with no data movement.
2. **CRC32C verification (known limitation on wire payloads)**:
   - `RdmaDesc` (20 bytes: `remote_addr`, `rkey`, `len`, `qp_id`) does **not**
     carry an application-level payload CRC32C. Wire-level integrity on RDMA
     transfers relies on InfiniBand/RoCEv2 link-layer ICRC.
   - On `GET` / `GET_RANGE`: `ExtentFs` verifies the on-disk payload CRC32C on
     read before posting `IBV_WR_RDMA_WRITE`.
3. **Writes stay on Shinkansen**: All `PUT` and `APPEND` durability ordering
   (`FlushPolicy::Durable` and `morze-mdb` WAL commit) runs exclusively on the
   Shinkansen write path.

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
- Both `SnodeClient` and `AsyncSnodeClient` cache the set of socket addresses
  advertising `RdmaCaps` (`dev.rdma.is_some()`) from `ClusterMap` (refreshed
  on map updates) and immediately return `RdmaFallbackRequired` before
  allocating a local QP or sending `OP_RDMA_CONNECT` when targeting a device
  with `rdma: None` (common in mixed HDD/SSD/RDMA clusters).
- `cnode` stores and replicates `RdmaCaps` opaquely inside `ClusterMap`.

### 4.1 Client Host Modes and Guardrails

`RdmaClientConfig` supports two host modes (`RdmaHostMode`):

- **`RdmaHostMode::Auto` (default)**: Automatically accelerates host-RAM reads
  at or above `threshold_bytes` (default `64 KiB`) across replicated chunks,
  whole-chunk and range EC, and whole-chunk and range ULRC, guarded by
  `max_outstanding_ops` (default `16`) and `max_outstanding_bytes` (default
  `16 MiB`). When a budget cap is reached or a peer does not advertise
  `RdmaCaps`, reads fall back transparently to Shinkansen UDP.
- **`RdmaHostMode::Manual` (`manual_only()`)**: Disables implicit host-RAM
  RDMA so only explicit caller-supplied `RemoteMrSlice` calls use RDMA.
  `with_mr_pool(0, 0)` skips allocating a host `MrPool` altogether.
  `morze-gpu-rdma` configures `manual_only()` automatically so GPU reads never
  implicitly bounce through host RDMA pools.

## 5. `client/fs` Integration

RDMA support is always compiled in and loads `libibverbs.so.1` dynamically at
runtime via `dlopen`, so builds without `libibverbs-dev` / `rdma-core` work
without extra feature flags.

- **Metadata RPCs and `lfsnode` stay on Shinkansen**: `OP_LFS_REQ` (`0x30`),
  lease renewal, shard routing, directory/file metadata, and `lfsnode`'s own
  `SnodeShardStore` traffic intentionally remain on Shinkansen UDP/`io_uring`
  (or `AF_XDP`). `lfsnode` is not on the bulk data plane.
- **`client/fs` & `client/gpu-rdma` read performance**:
  - Replicated `r_quorum > 1` direct-MR and auto-RDMA reads use a metadata-only
    `OP_POOL_STAT` (`0x27`) quorum probe in Phase 1 (zero `MrPool` slots, zero
    payload transferred) followed by a single zero-copy `RDMA_WRITE` directly into
    `dst` in Phase 2. `Manual` mode with `mr_pool_slots = 0` works for quorum
    direct-MR reads.
  - Striped EC/ULRC RDMA reads skip the `MZEC` header probe when given an
    `orig_len_hint` (unshared sealed `DataExtent` with `chunk_offset == 0`) or a
    `stripe_orig_len_cache` hit, and probe all shards in parallel (`need = 1`)
    on cold misses.
  - `SnodeClient::get_extents_into_mr_pipelined` pipelines metadata probes
    (Wave 1) and all `OP_POOL_GET_RANGE_RDMA` transfers (Wave 2) across multiple
    replicated/EC/ULRC extents. `ReadHandle::read_at_into_mr` and `GpuFsClient`
    both use it.
  - `GpuFsClient::open_read` returns a cached `GpuReadHandle` for zero
    `lfsnode` RPCs on repeated GPU reads, and `GpuFsClient` maintains a bounded
    sealed-inode cache invalidated on writes.
- **`client/fs` RDMA ergonomics**: `FsClient` and `FsClientPool` expose
  `with_rdma(cfg)` (plus `enable_rdma` / `disable_rdma` / `rdma_config` /
  `rdma_active` on `FsClient`) and re-export `RdmaClientConfig`, `RdmaHostMode`,
  and `RemoteMrSlice`. With `with_rdma(cfg)` in `Auto` mode, byte-slice reads
  (`read_file`, `ReadHandle::read_at`) automatically use host-RAM RDMA above
  `threshold_bytes` with transparent UDP/EC recovery fallback. For explicit
  caller-owned registered memory (host or GPU VRAM), use
  `FsClient::read_file_into_mr`, `FsClient::read_at_into_mr`, or
  `ReadHandle::read_at_into_mr`. Writes (`write_append` /
  `AppendHandle::append`) always use Shinkansen.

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
2. **Opt-in fallback: `nvidia-peermem`**: Disabled by default
   (`GpuRdmaConfig::allow_peermem = false`). When callers explicitly opt in
   (`allow_peermem: true` in Rust or `allow_peermem=True` in Python) and
   `dmabuf` is unavailable, falls back to registering the device pointer
   directly via `ibv_reg_mr` through the `nvidia-peermem` kernel module.

### 6.3 `GpuRdmaMode`

The caller must explicitly choose failure vs fallback semantics:

```rust
pub enum GpuRdmaMode {
    /// Fail immediately if `dmabuf` fails (and `nvidia-peermem` if
    /// `allow_peermem: true` is opted into). No silent CPU bounce buffers.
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
- **PUT / APPEND from GPU VRAM**: RDMA is read-only. In
  `GpuRdmaMode::Strict`, GPU writes return `UnsupportedDirectRdma`. In
  `GpuRdmaMode::AllowHostStaging`, producer CUDA kernels are synchronized
  before staging chunks through pinned host RAM to Shinkansen writes.

### 6.6 PCIe BDF Affinity Selection

When multiple HCAs or GPUs exist, `morze-gpu-rdma` reads each GPU's PCIe BDF
via `cuDeviceGetPCIBusId` and each HCA's PCIe BDF from
`/sys/class/infiniband/<dev>/device` symlink target. It selects the HCA
sharing the nearest PCIe root complex / switch (longest common sysfs ancestor
path) to avoid unnecessary UPI/QPI or cross-socket traffic.

## 7. Erasure Coding (`ec:k:m`) & Uniform LRC (`ulrc:k:l:g`) Behavior

Erasure-coded and Uniform LRC pools (`ProtectionSpec::Ec`, `ProtectionSpec::UniformLrc`) interact with RDMA as follows:

- **Direct zero-copy reads (`get_into_mr` / `get_range_into_mr` / `get_range_ec_rdma` / `get_range_ulrc_rdma`)**: Routes through `get_striped_into_mr`, probes the 16-byte `MZEC` header (or reuses cached/`orig_len_hint`), computes the touched data-shard byte spans (`compute_striped_mr_spans`), and issues `OP_POOL_GET_SHARD_RDMA` (`0x28`) directly into the caller's `RemoteMrSlice` (skipping the `MZEC` header). `snode` verifies `(k, m, shard_idx)` against the stored `MZEC` header before posting `RDMA_WRITE` and returns `orig_len` in the 28-byte reply, failing closed with `CODE_SHARD_MISMATCH` (`0x0016`) if placement shifted across a `Down` node or rebalance. On closed device, placement mismatch, header error, short read, or any shard failure, returns `SnodeClientError::RdmaFallbackRequired` so callers fall back cleanly to host-side reconstruction via `get_range_protected`.
- **Write path**: RDMA is read-only. All writes (including replicated, EC, and
  ULRC) flow over Shinkansen. `GpuSnodeClient::{put_from_gpu, append_from_gpu}`
  and `GpuFsClient::{write_from_gpu, append_from_gpu}` return
  `UnsupportedDirectRdma` in `GpuRdmaMode::Strict` and use chunked pinned host
  staging to Shinkansen in `GpuRdmaMode::AllowHostStaging`.
- **Bulk MR slot allocation**: `MrPool::lease_n` and `MrPool::release_n` provide atomic batched slot acquisition and release for multi-shard fan-out (rolling back on `PoolExhausted` or foreign-pool errors).
- **GPU-RDMA fallback & partial CPU recovery**: Under `GpuRdmaMode::AllowHostStaging`, `GpuSnodeClient::{get_into_gpu, get_range_into_gpu, put_from_gpu, append_from_gpu}` and `GpuFsClient::{read_file_into_gpu, read_at_into_gpu, write_from_gpu, append_from_gpu}` delegate to host-staged transfers when direct GPU registration is unavailable (read paths also fall back on fallback-eligible errors; `GpuFsClient::write_from_gpu` checks `is_replicated_path` before calling `open_append` so EC/ULRC writes return `UnsupportedDirectRdma` in `Strict` mode and route directly to host-staged `write_append` in `AllowHostStaging`). `recover_missing_spans_on_cpu` + `copy_recovered_spans_to_gpu` allow reconstructing only missing spans on CPU (local-XOR for ULRC or RS decode for EC) instead of re-fetching healthy spans.
- **Validation**: `MockRdmaBackend` unit tests cover healthy (including `wc.byte_len == 0`) and degraded EC/ULRC range reads; `client/snode/tests/e2e_rdma_rxe.rs` exercises live kernel SoftRoCE (`rdma_rxe`) RC QPs, and `client/gpu-rdma/tests/gpu_cluster_e2e.rs` exercises live CUDA VRAM EC/ULRC recovery and partial-span GPU patching.

## 8. Testing Strategy and Formal Verification

### 8.1 Automated and Hardware Test Layers

1. **Unit tests with `MockRdmaBackend`** (`blocks/rdma/tests/rdma_tests.rs`
   and `snode` / `client/gpu-rdma` test suites):
   Deterministic in-process mock implementing the RDMA verb trait validates QP
   state transitions, `map_epoch` fencing, CRC32C mismatch rejection, slot
   exhaustion, `dereg_mr` busy refcounting, `OP_RDMA_DISCONNECT` cleanup, and
   fault eviction without kernel RDMA devices.
2. **Bazel RDMA/GPU suite & local SoftRoCE runner**:
   `bazel test --config=e2e //:rdma_e2e` runs all 9 RDMA/GPU/PyTorch targets
   (`//blocks/rdma:morze_rdma_unit_test`, `//blocks/rdma:rdma_tests`,
   `//snode:rdma_lane_tests`, `//client/snode:e2e_rdma_rxe`,
   `//client/gpu-rdma:gpu_rdma_unit_test`, `//client/gpu-rdma:gpu_rdma_tests`,
   `//client/gpu-rdma:gpu_cluster_e2e`, `//client/lang/python:test_morze`, and
   `//client/lang/python:test_pytorch_cluster_e2e`). Hardware-gated targets skip
   cleanly when `MORZE_TEST_RDMA_DEV`, CUDA, or PyTorch are absent.
   For full local validation with Cargo, `just e2e-rdma-gpu`
   (`scripts/e2e-local-rdma-gpu.sh`) stands up a temporary `veth` + `rdma_rxe`
   (`rxe0`) device, runs `e2e_rdma_rxe`, runs `gpu_cluster_e2e`, runs the live
   PyTorch CUDA EC/ULRC recovery test, and tears down `rxe0` on exit.

   The same runner is exposed as an opt-in Bazel test target
   (`manual`, `local`, `no-sandbox`, `exclusive`, `rdma`, `gpu` tags -- never
   run by default `bazel test //...`):

   ```bash
   bazel test --config=gpu-rdma --test_tag_filters= \
     --test_env=XDG_RUNTIME_DIR --test_env=DBUS_SESSION_BUS_ADDRESS \
     --test_output=streamed //:e2e_local_rdma_gpu
   ```

   Prerequisites for `//:e2e_local_rdma_gpu` (and `just e2e-rdma-gpu`):
   passwordless `sudo` for creating/deleting the temporary `rdma_rxe` device,
   `veth` pair, and network namespace; an NVIDIA GPU and driver (`libcuda.so.1`);
   and a Python interpreter with PyTorch + CUDA at `./tmp/pytorch-venv/bin/python`
   or passed via `--test_env=MORZE_PYTORCH_PYTHON=/path/to/python`.
   Passing `XDG_RUNTIME_DIR` and `DBUS_SESSION_BUS_ADDRESS` lets the inner
   test runner manage user systemd cgroups inside Bazel's
   `local` test runner.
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

### 8.2 Quint Model (`models/rdma_rendezvous/`)

`models/rdma_rendezvous/rdma_rendezvous.qnt` (see
[models/rdma_rendezvous/README.md](../../models/rdma_rendezvous/README.md))
models the two-plane rendezvous protocol and runs under `scripts/quint.sh`:

- State variables: QP state/generation, `map_epoch`, registered MR pool
  generation/revocation, in-flight `RDMA_WRITE` ops, and Shinkansen ACK.
- Safety invariants:
  - No MR slot is double-used or released before RDMA CQE completion.
  - No `RDMA_WRITE` executes on a stale `map_epoch` or after
    `OP_RDMA_DISCONNECT` / fault eviction / MR generation revocation.
- Fault actions: mid-transfer QP error, client disconnect, MR pool eviction,
  and server lane restart (`SIGKILL`).
