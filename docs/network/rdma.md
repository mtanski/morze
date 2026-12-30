# RDMA and GPUDirect RDMA

This document specifies the read-only RDMA and GPUDirect RDMA data plane for
`morze`, covering `snode`, `proto/cnode`, `cnode`, `client/snode`, `client/fs`,
and `client/gpu-rdma`. Shinkansen remains the control plane and carries all
chunk writes; `libibverbs` (`rdma-core`) provides server-initiated, one-sided
RDMA writes into client host RAM or GPU VRAM.

## 1. Two-Plane Architecture

`morze` separates control traffic and writes from bulk read movement:

- **Control plane and writes (Shinkansen over UDP or AF_XDP):** carries
  session setup, cluster-map epoch fencing (`map_epoch`), queue-pair (QP)
  parameter exchange, metadata operations (`OP_LFS_REQ` = `0x30`), all chunk
  writes (`PUT` and `APPEND`), and small chunk reads.
- **Data plane (read-only one-sided RC RDMA):** moves bulk chunk read
  payloads directly from `snode` registered read buffers into client memory
  (host RAM or GPU VRAM) using server-initiated `IBV_WR_RDMA_WRITE`.

The RDMA data plane is restricted to reads. Supporting RDMA chunk writes would
require reserving large pinned write-staging pools on every `snode` lane and
granting `snode` remote read access to client buffers. Keeping writes on
Shinkansen avoids pinned write-staging RAM and exposes only
`MR_ACCESS_REMOTE_WRITE` on client receive memory regions (MRs).

### 1.1 Wire Opcodes

The RDMA opcodes defined in `blocks/rdma/src/wire.rs` occupy `0x21..=0x28`
(`0x23` and `0x26` are unused; `OP_POOL_STAT` is `0x27` in
`snode/src/pool_table/mod.rs`):

| Opcode | Value | Plane | Purpose |
| --- | --- | --- | --- |
| `OP_RDMA_CONNECT` | `0x21` | Control | Exchange RC QP params, PSN, GID/LID, and lane binding |
| `OP_RDMA_DISCONNECT` | `0x22` | Control | Tear down QP, release peer binding, reclaim pending slots |
| `OP_POOL_GET_RDMA` | `0x24` | Control + RDMA WRITE | Client publishes `(raddr, rkey, max_len)`; server pushes |
| `OP_POOL_GET_RANGE_RDMA` | `0x25` | Control + RDMA WRITE | Range variant of `OP_POOL_GET_RDMA` with `(offset, len)` |
| `OP_POOL_STAT` | `0x27` | Control | Epoch-fenced O(1) metadata-only `(ver_epoch, ver_seq, len)` probe |
| `OP_POOL_GET_SHARD_RDMA` | `0x28` | Control + RDMA WRITE | Server-verified `MZEC` shard range GET returning `(ver, len, orig_len)`; returns `CODE_SHARD_MISMATCH` (`0x0016`) on geometry/index mismatch |

### 1.2 Enabling RDMA in `snode`

On `snode`, pass `--rdma-dev <DEV>` (for example, `mlx5_0` or `rxe0`) and
optionally `--rdma-gid-index <IDX>` (which defaults to sysfs auto-discovery
for `--bind-ip`). Both `--bearer udp` and `--bearer afxdp` support RDMA. Each
lane registers the shared `FixedReadPool` (matching `diskio::device`'s tiered
64 KiB shape via `snode::rdma_lane::ensure_shared_read_pool`) as its
`read_pool_mr` without extra payload copies and advertises its `RdmaCaps` to
`cnode` on registration.

`lfsnode` stays on Shinkansen UDP/`io_uring` because it serves metadata only
and does not participate in the bulk data plane.

### 1.3 Server-Initiated One-Sided Flow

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

Server-initiated transfers enforce three properties. First, the server never
exposes long-lived `rkey` values for its `FixedReadPool` or extent staging
memory, limiting the impact of a faulty or stalled client. Second, `snode`
controls backpressure directly by bounding the number of in-flight RDMA work
requests posted per lane. Third, `map_epoch` fencing and CRC32C verification
remain on the single owning lane thread without extra round trips.

### 1.4 QP Exchange (`OP_RDMA_CONNECT` / `OP_RDMA_DISCONNECT`)

Each client-to-lane RC QP is established via `OP_RDMA_CONNECT` using the
little-endian `RdmaEndpointInfo` (32 bytes) wire descriptor:

- **Request (32 bytes):** `RdmaEndpointInfo` contains `qpn` (`u32`), `psn`
  (`u32`), `gid` (`[u8; 16]`), `lid` (`u16`), `mtu` (`u32`), `gid_index`
  (`u8`), and `transport` (`u8`: `1 = RoceV2`, `2 = InfiniBand`).
- **Response (36 bytes):** `qp_id` (`u32`) followed by the server's 32-byte
  `RdmaEndpointInfo`.

Both sides transition locally through `RESET -> INIT -> RTR -> RTS` before
replying or issuing the first RDMA RPC. `OP_RDMA_DISCONNECT` passes `qp_id`
(`u32`) and drains and destroys the QP. Transport loss or Shinkansen session
timeout triggers the same cleanup path.

## 2. Transport Support via `libibverbs`

A single backend built directly on `libibverbs` (`rdma-core`) supports three
transports:

- **InfiniBand:** hardware HCAs on a native IB fabric with LID-based
  addressing.
- **RoCEv2:** hardware NICs using UDP/IP-encapsulated RDMA with GID-based
  addressing.
- **SoftRoCE (`rdma_rxe`):** the software kernel driver for local CI, VM
  development, and protocol torture tests over `veth` pairs.

No separate transport implementations are required for hardware and software
RDMA; all differences are handled through run-time discovery and capability
clamping.

### 2.1 Dynamic GID Index Discovery (RoCEv2 / SoftRoCE)

RoCEv2 and `rdma_rxe` expose multiple GID table entries (RoCE v1 and v2,
IPv4-mapped and link-local IPv6). Hardcoding index `0` fails on most Linux
kernels. At startup, the backend scans the following sysfs directories:

```text
/sys/class/infiniband/<dev>/ports/<port>/gid_attrs/types/*
/sys/class/infiniband/<dev>/ports/<port>/gid_attrs/ndevs/*
/sys/class/infiniband/<dev>/ports/<port>/gids/*
```

Selection rules (`discover_gid_index_for_netdev_in`, driven by `--rdma-port`,
which defaults to `1`, and the optional `--rdma-netdev` flag):

1. Enumerate numeric entries under `gids/*` sorted by index.
2. When `--rdma-netdev` is set, skip entries whose `gid_attrs/ndevs/<idx>` is
   missing or does not match the interface name.
3. Parse each GID as IPv6, matching IPv4 targets via IPv4-mapped
   `::ffff:a.b.c.d`.
4. Prefer the first matching entry whose `gid_attrs/types/<idx>` equals
   `RoCE v2`; otherwise fall back to the first matching entry of another type.

### 2.2 Capability Query and Clamping

During device initialization, `snode` and clients call `ibv_query_device` and
`ibv_query_port` and clamp all configured parameters to the device limits:

- `max_qp_wr`, `max_cqe`, and `max_sge` (clamped to lane queue depths).
- `max_qp_rd_atom` and `max_qp_init_rd_atom` (clamped to in-flight RDMA
  reads).
- `active_mtu` (negotiated as `min(client_mtu, server_mtu, port_active_mtu)`).
- `max_mr_size` (bounds single registration size).
- Feature flags (for example, `dmabuf` registration support probed at run
  time).

### 2.3 Memory Region Deregistration Safety

Both `MockRdmaBackend` and `VerbsBackend` track in-flight work-request
references per registered memory region (MR). Calling `dereg_mr` while any
posted WR still references that MR fails with `RdmaError::MrBusy` until the
corresponding completion is polled or the owning QP is reset or destroyed.
Kernel `EBUSY` returned by `ibv_dereg_mr` also maps to `RdmaError::MrBusy`.

Dropping an `MrPool` leaks pinned backing pages (preventing HCA DMA
use-after-free), increments `mr_pool_leak_count()`, and panics in both debug
and release builds unless the thread is already unwinding.

### 2.4 Chunked Completion Polling

`VerbsBackend::poll_cq_into` loops `ibv_poll_cq` in 64-entry chunks using a
reused scratch buffer until either `max_entries` completions are collected or
the driver returns fewer entries than requested. Callers requesting more than
64 completions receive all available completions up to `max_entries`.

## 3. Shared-Nothing Per-Lane `snode` Design

Each `snode` lane runs on one reactor thread. Lane threads do not acquire
`Mutex` or `RwLock` locks, do not perform cross-thread atomic operations on the
hot path, and do not issue synchronous disk or database calls on attached lane
threads.

### 3.1 `RdmaLane` State Ownership

Each lane owns one `RdmaLane` stored in `UnsafeCell` with `unsafe impl Sync`,
mirroring `ExtentFs` in `snode/src/extent_fs.rs`:

- One `ibv_cq` (or paired send and receive CQs) per lane.
- One `ibv_comp_channel` per lane for idle wakeups.
- Per-peer `ibv_qp` table indexed by `qp_id` with no locking; only the owning
  lane mutates or polls its QPs.
- Preallocated completion buffer (`wc_scratch: Vec<WorkCompletion>`) and
  lane-private `staging_pool: MrPool` slot pool reused on every reactor round
  without per-operation heap allocation.

The `ibv_pd` (Protection Domain) and device `ibv_context` may be shared
read-only across lanes created at startup, because `ibv_pd` is immutable after
registration and is never locked on the hot path.

### 3.2 Server-Side NVMe to HCA MR Registration

At lane startup, the per-lane RDMA module in `snode` registers the backing
memory of `laneio::FixedReadPool` (`snode::rdma_lane::ensure_shared_read_pool`,
matching `diskio::device`'s tiered 64 KiB pool shape) with `ibv_reg_mr` once:

- Access flags are set to `IBV_ACCESS_LOCAL_WRITE = 1`
  (`MR_ACCESS_LOCAL_ONLY`) for server-owned MRs filled by NVMe reads.
- Remote access flags are omitted on server-owned MRs; the server initiates
  `IBV_WR_RDMA_WRITE` locally using its slot `lkey` with no remote `rkey`
  exposure.
- On `GET` and `GET_RANGE`, `snode` avoids an extra server-side copy by
  posting `IBV_WR_RDMA_WRITE` directly from the `FixedReadPool` slot filled by
  NVMe. Reads that do not use `FixedReadPool` (for example, `--mem` mode or
  multi-segment appended chunks assembled on the heap) stream chunk by chunk
  through a single leased per-lane `staging_pool` slot
  (`DEFAULT_STAGING_SLOT_COUNT` = 4 slots x `DEFAULT_STAGING_SLOT_SIZE` =
  1 MiB per lane), chaining the next `RDMA_WRITE` on each CQE and sending one
  final Shinkansen `Ok` reply once all bytes are transferred. There is no
  1 MiB payload cap on non-`FixedReadPool` RDMA GETs. `OP_POOL_GET_RDMA`,
  `OP_POOL_GET_RANGE_RDMA`, and `OP_POOL_STAT` all enforce the per-lane
  `LaneEpochFence` (returning `CODE_STALE_EPOCH` on stale or uninitialized
  epochs). RDMA throughput is not yet benchmarked in `docs/guides/perf.md`.
- Each staging slot is checked out per operation and returned to
  `staging_pool` on completion, error, or QP eviction.

### 3.3 Polling and Idle Wakeup

- **Busy / active mode:** the lane reactor calls `ibv_poll_cq` directly into
  its reused `ibv_wc` scratch buffer on each poll iteration. No system calls
  are issued while work is flowing.
- **Idle mode:** when the lane has no runnable Shinkansen, disk, or RDMA work,
  it arms the CQ once with `ibv_req_notify_cq(cq, 0)` and submits an `io_uring`
  `POLL_ADD` SQE on `comp_channel->fd` alongside existing network and NVMe
  SQEs. A single `io_uring_enter` call wakes the lane on any event. After
  wakeup, the lane calls `ibv_get_cq_event` and `ibv_ack_cq_events` in batch
  before re-entering busy poll.

### 3.4 Correctness Ordering: Fencing and CRC32C

The RDMA data plane preserves every `snode` fencing and integrity rule:

1. **Epoch fencing:** `map_epoch` is checked on RPC arrival before posting
   `IBV_WR_RDMA_WRITE`. Stale epochs are rejected with no data movement.
2. **CRC32C verification (known limitation on wire payloads):**
   - `RdmaDesc` (20 bytes: `remote_addr`, `rkey`, `len`, `qp_id`) does not
     carry an application-level payload CRC32C. Wire-level integrity on RDMA
     transfers relies on InfiniBand/RoCEv2 link-layer ICRC.
   - On `GET` and `GET_RANGE`, `ExtentFs` verifies the on-disk payload CRC32C
     on read before posting `IBV_WR_RDMA_WRITE`.
3. **Writes stay on Shinkansen:** all `PUT` and `APPEND` durability ordering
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

Nodes without RDMA hardware or with RDMA disabled omit `rdma` (`None`). Both
`SnodeClient` and `AsyncSnodeClient` cache the set of socket addresses
advertising `RdmaCaps` (`dev.rdma.is_some()`) from `ClusterMap` (refreshed on
map updates) and immediately return `RdmaFallbackRequired` before allocating a
local QP or sending `OP_RDMA_CONNECT` when targeting a device with `rdma: None`
(common in mixed HDD/SSD/RDMA clusters). `cnode` stores and replicates
`RdmaCaps` opaquely inside `ClusterMap`.

### 4.1 Client Host Modes and Guardrails

`RdmaClientConfig` supports two host modes (`RdmaHostMode`):

- **`RdmaHostMode::Auto` (default):** accelerates host-RAM reads at or above
  `threshold_bytes` (default `64 KiB`) across replicated chunks, whole-chunk
  and range EC, and whole-chunk and range ULRC, guarded by
  `max_outstanding_ops` (default `16`) and `max_outstanding_bytes` (default
  `16 MiB`). When a budget cap is reached or a peer does not advertise
  `RdmaCaps`, reads fall back to Shinkansen UDP.
- **`RdmaHostMode::Manual` (`manual_only()`):** disables implicit host-RAM
  RDMA so only explicit caller-supplied `RemoteMrSlice` calls use RDMA.
  `with_mr_pool(0, 0)` skips allocating a host `MrPool` altogether.
  `morze-gpu-rdma` configures `manual_only()` automatically so GPU reads never
  implicitly bounce through host RDMA pools.

## 5. `client/fs` Integration

RDMA support is always compiled in and loads `libibverbs.so.1` dynamically at
run time via `dlopen`, so builds without `libibverbs-dev` or `rdma-core`
succeed without extra feature flags.

Metadata RPCs (`OP_LFS_REQ` = `0x30`), lease renewal, shard routing,
directory and file metadata, and `lfsnode`'s own `SnodeShardStore` traffic
remain on Shinkansen UDP/`io_uring` (or `AF_XDP`). `lfsnode` is not on the
bulk data plane.

Read-path behavior in `client/fs` and `client/gpu-rdma`:

- Replicated `r_quorum > 1` direct-MR and auto-RDMA reads use a metadata-only
  `OP_POOL_STAT` (`0x27`) quorum probe in Phase 1 (requiring no `MrPool` slots
  and transferring no payload) followed by a single `RDMA_WRITE` directly into
  `dst` in Phase 2. `Manual` mode with `mr_pool_slots = 0` is supported for
  quorum direct-MR reads.
- Striped EC/ULRC RDMA reads skip the `MZEC` header probe when given an
  `orig_len_hint` (unshared sealed `DataExtent` with `chunk_offset == 0`) or a
  `stripe_orig_len_cache` hit, and probe all shards in parallel (`need = 1`)
  on cold misses.
- `SnodeClient::get_extents_into_mr_pipelined` pipelines metadata probes
  (Wave 1) and all `OP_POOL_GET_RANGE_RDMA` transfers (Wave 2) across multiple
  replicated, EC, or ULRC extents. `ReadHandle::read_at_into_mr` and
  `GpuFsClient` both use it.
- `GpuFsClient::open_read` returns a cached `GpuReadHandle` so repeated GPU
  reads issue no `lfsnode` RPCs, and `GpuFsClient` maintains a bounded
  sealed-inode cache invalidated on writes.

Client API surface in `client/fs`: `FsClient` and `FsClientPool` expose
`with_rdma(cfg)` (plus `enable_rdma`, `disable_rdma`, `rdma_config`, and
`rdma_active` on `FsClient`) and re-export `RdmaClientConfig`, `RdmaHostMode`,
and `RemoteMrSlice`. With `with_rdma(cfg)` in `Auto` mode, byte-slice reads
(`read_file`, `ReadHandle::read_at`) automatically use host-RAM RDMA above
`threshold_bytes` with fallback to UDP/EC recovery. For explicit caller-owned
registered memory (host or GPU VRAM), call `FsClient::read_file_into_mr`,
`FsClient::read_at_into_mr`, or `ReadHandle::read_at_into_mr`. Writes
(`write_append` and `AppendHandle::append`) always use Shinkansen.

## 6. GPUDirect RDMA (`client/gpu-rdma` / `morze-gpu-rdma`)

The opt-in crate `client/gpu-rdma` (package name `morze-gpu-rdma`) enables
transfers between GPU VRAM and `snode` HCAs. Direct device-to-HCA transfer
without host staging requires `dmabuf` or `nvidia-peermem` registration
(`GpuRdmaMode::Strict`); otherwise, `GpuRdmaMode::AllowHostStaging` stages
payloads through pinned host RAM.

### 6.1 No Compile-Time CUDA Toolkit Dependency

`morze-gpu-rdma` has no build-time dependency on `nvcc`, `cuda.h`, or
`libcudart`. It loads `libcuda.so.1` dynamically at run time via `dlopen` and
`dlsym` and resolves only the required CUDA Driver API symbols (such as
`cuMemGetHandleForAddressRange`, `cuDeviceGetPCIBusId`, `cuStreamSynchronize`,
`cuPointerGetAttribute`, `cuMemAlloc_v2`, and `cuMemHostAlloc`). Machines
without CUDA drivers still compile the workspace and return an error only if
GPU RDMA is requested at run time.

### 6.2 Memory Registration Paths

1. **Primary (`dmabuf`):** calls `cuMemGetHandleForAddressRange` with
   `CU_MEM_RANGE_HANDLE_TYPE_DMA_BUF_FD` to obtain a Linux `dmabuf` file
   descriptor for the GPU allocation, then registers it with
   `ibv_reg_dmabuf_mr`. This path requires no out-of-tree kernel modules on
   current Linux kernels.
2. **Opt-in fallback (`nvidia-peermem`):** disabled by default
   (`GpuRdmaConfig::allow_peermem = false`). When callers explicitly set
   `allow_peermem: true` in Rust or `allow_peermem=True` in Python and `dmabuf`
   is unavailable, the backend falls back to registering the device pointer
   directly via `ibv_reg_mr` through the `nvidia-peermem` kernel module.

### 6.3 `GpuRdmaMode`

The caller must explicitly choose failure or fallback semantics:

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

Calling `ibv_reg_dmabuf_mr` or `ibv_reg_mr` on every I/O incurs high latency.
`GpuMrPool` caches registered GPU memory regions keyed by
`(dev_ptr, len, generation)`, preventing stale registrations from aliasing a
reused CUDA device virtual address after a free and reallocation cycle. The
pool tracks active reference counts for in-flight RPCs, enforces a
configurable `max_bytes` byte cap with LRU eviction of idle entries, and
exposes `evict(backend, dev_ptr)` (and
`evict_key(backend, dev_ptr, len, generation)`) so callers can explicitly
invalidate and deregister idle entries for a freed device allocation. Eviction
fails with `MrInUse` if an entry still holds active in-flight references, and
calls `dereg_mr` before removing the entry so deregistration errors do not
leak handles.

Callers using the convenience `GpuSnodeClient` or `GpuFsClient` methods
(which register at generation `0`) must call `evict_ptr(dev_ptr)` before
freeing or reallocating that device address. Dropping a nonempty `GpuMrPool`
increments `gpu_mr_pool_leak_count()` and panics (unless already unwinding) to
catch missing `deregister_all` calls.

### 6.5 CUDA Stream Synchronization Ordering

- **GET into GPU VRAM:** `snode` completes `IBV_WR_RDMA_WRITE` and sends the
  Shinkansen ACK. Only after the ACK is received (guaranteeing that HCA writes
  are visible to PCIe/GPU) does the client signal downstream CUDA kernels on
  the caller's stream.
- **PUT / APPEND from GPU VRAM:** RDMA is read-only. In
  `GpuRdmaMode::Strict`, GPU writes return `UnsupportedDirectRdma`. In
  `GpuRdmaMode::AllowHostStaging`, producer CUDA kernels are synchronized
  before staging chunks through pinned host RAM to Shinkansen writes.

### 6.6 PCIe BDF Affinity Selection

When multiple HCAs or GPUs exist, `morze-gpu-rdma` reads each GPU's PCIe BDF
via `cuDeviceGetPCIBusId` and each HCA's PCIe BDF from the
`/sys/class/infiniband/<dev>/device` symbolic link target. It selects the HCA
sharing the nearest PCIe root complex or switch (longest common sysfs ancestor
path) to avoid unnecessary UPI/QPI or cross-socket traffic.

## 7. Erasure Coding (`ec:k:m`) and Uniform LRC (`ulrc:k:l:g`) Behavior

Erasure-coded and Uniform LRC pools (`ProtectionSpec::Ec`,
`ProtectionSpec::UniformLrc`) interact with RDMA as follows:

- **Direct reads (`get_into_mr`, `get_range_into_mr`, `get_range_ec_rdma`,
  `get_range_ulrc_rdma`):** routes through `get_striped_into_mr`, probes the
  16-byte `MZEC` header (or reuses cached or `orig_len_hint` values), computes
  the touched data-shard byte spans (`compute_striped_mr_spans`), and issues
  `OP_POOL_GET_SHARD_RDMA` (`0x28`) directly into the caller's `RemoteMrSlice`
  (skipping the `MZEC` header). `snode` verifies `(k, m, shard_idx)` against
  the stored `MZEC` header before posting `RDMA_WRITE` and returns `orig_len`
  in the 28-byte reply, failing closed with `CODE_SHARD_MISMATCH` (`0x0016`)
  if placement shifted across a `Down` node or rebalance. On closed device,
  placement mismatch, header error, short read, or any shard failure, the call
  returns `SnodeClientError::RdmaFallbackRequired` so callers fall back to
  host-side reconstruction via `get_range_protected`.
- **Write path:** RDMA is read-only. All writes (replicated, EC, and ULRC)
  flow over Shinkansen. `GpuSnodeClient::{put_from_gpu, append_from_gpu}` and
  `GpuFsClient::{write_from_gpu, append_from_gpu}` return
  `UnsupportedDirectRdma` in `GpuRdmaMode::Strict` and use chunked pinned host
  staging to Shinkansen in `GpuRdmaMode::AllowHostStaging`.
- **Bulk MR slot allocation:** `MrPool::lease_n` and `MrPool::release_n`
  provide atomic batched slot acquisition and release for multi-shard fan-out
  (rolling back on `PoolExhausted` or foreign-pool errors).
- **GPU-RDMA fallback and partial CPU recovery:** under
  `GpuRdmaMode::AllowHostStaging`,
  `GpuSnodeClient::{get_into_gpu, get_range_into_gpu, put_from_gpu, append_from_gpu}`
  and
  `GpuFsClient::{read_file_into_gpu, read_at_into_gpu, write_from_gpu, append_from_gpu}`
  delegate to host-staged transfers when direct GPU registration is
  unavailable. Read paths also fall back on fallback-eligible errors;
  `GpuFsClient::write_from_gpu` checks `is_replicated_path` before calling
  `open_append` so EC/ULRC writes return `UnsupportedDirectRdma` in `Strict`
  mode and route directly to host-staged `write_append` in `AllowHostStaging`.
  `recover_missing_spans_on_cpu` and `copy_recovered_spans_to_gpu` reconstruct
  only missing spans on CPU (local-XOR for ULRC or RS decode for EC) instead
  of re-fetching healthy spans.
- **Validation:** `MockRdmaBackend` unit tests cover healthy (including
  `wc.byte_len == 0`) and degraded EC/ULRC range reads;
  `client/snode/tests/e2e_rdma_rxe.rs` exercises live kernel SoftRoCE
  (`rdma_rxe`) RC QPs, and `client/gpu-rdma/tests/gpu_cluster_e2e.rs`
  exercises live CUDA VRAM EC/ULRC recovery and partial-span GPU patching.

## 8. Testing Strategy and Formal Verification

### 8.1 Automated and Hardware Test Layers

1. **Unit tests with `MockRdmaBackend`** (`blocks/rdma/tests/rdma_tests.rs`
   and the `snode` and `client/gpu-rdma` test suites): a deterministic
   in-process mock implementing the RDMA verb trait validates QP state
   transitions, `map_epoch` fencing, CRC32C mismatch rejection, slot
   exhaustion, `dereg_mr` busy refcounting, `OP_RDMA_DISCONNECT` cleanup, and
   fault eviction without kernel RDMA devices.
2. **Bazel RDMA/GPU suite and local SoftRoCE runner:**
   `bazel test --config=e2e //:rdma_e2e` runs all 9 RDMA, GPU, and PyTorch
   targets (`//blocks/rdma:morze_rdma_unit_test`, `//blocks/rdma:rdma_tests`,
   `//snode:rdma_lane_tests`, `//client/snode:e2e_rdma_rxe`,
   `//client/gpu-rdma:gpu_rdma_unit_test`, `//client/gpu-rdma:gpu_rdma_tests`,
   `//client/gpu-rdma:gpu_cluster_e2e`, `//client/lang/python:test_morze`, and
   `//client/lang/python:test_pytorch_cluster_e2e`). Hardware-gated targets
   skip when `MORZE_TEST_RDMA_DEV`, CUDA, or PyTorch are absent.

   For full local validation, `./scripts/e2e-local-rdma-gpu.sh` creates a
   temporary `veth` pair and `rdma_rxe` (`rxe0`) device, runs `e2e_rdma_rxe`,
   runs `gpu_cluster_e2e`, runs the live PyTorch CUDA EC/ULRC recovery test,
   and removes `rxe0` on exit.

   The same runner is exposed as an opt-in Bazel test target with `manual`,
   `local`, `no-sandbox`, `exclusive`, `rdma`, and `gpu` tags (never executed
   by default `bazel test //...`):

   ```bash
   bazel test --config=gpu-rdma --test_tag_filters= \
     --test_env=XDG_RUNTIME_DIR --test_env=DBUS_SESSION_BUS_ADDRESS \
     --test_output=streamed //:e2e_local_rdma_gpu
   ```

   Prerequisites for `//:e2e_local_rdma_gpu` (and
   `./scripts/e2e-local-rdma-gpu.sh`): passwordless `sudo` for creating and
   deleting the temporary `rdma_rxe` device, `veth` pair, and network
   namespace; an NVIDIA GPU and driver (`libcuda.so.1`); and a Python
   interpreter with PyTorch and CUDA at `./tmp/pytorch-venv/bin/python` or
   supplied via `--test_env=MORZE_PYTORCH_PYTHON=/path/to/python`. Passing
   `XDG_RUNTIME_DIR` and `DBUS_SESSION_BUS_ADDRESS` lets the inner test runner
   manage user systemd cgroups inside Bazel's `local` test runner.
3. **Hardware GPU validation (optional, not run in CI):** positive
   `GpuRdmaMode::AllowHostStaging` tests (`GpuMrPool`, CUDA stream ordering,
   and `dlopen("libcuda.so.1")` symbol resolution) and negative
   `GpuRdmaMode::Strict` tests require a host with a CUDA GPU and driver.
4. **Hot-path syscall gate:** `scripts/check-hotpath-syscalls.sh` checks with
   `strace` that attached `snode` lane threads issue no synchronous disk or
   database system calls (`pread64`, `pwrite64`, `fsync`, `fdatasync`).
5. **Quint model gate:** formal verification checks `AllInvariants` across QP
   lifecycle, MR slot conservation, crash recovery, and `CODE_STALE_EPOCH`
   fencing.

### 8.2 Quint Model (`models/rdma_rendezvous/`)

`models/rdma_rendezvous/rdma_rendezvous.qnt` (see
[models/rdma_rendezvous/README.md](../../models/rdma_rendezvous/README.md))
models the two-plane rendezvous protocol and runs under `scripts/quint.sh`:

- **State variables:** QP state and generation, `map_epoch`, registered MR
  pool generation and revocation, in-flight `RDMA_WRITE` operations, and
  Shinkansen ACK.
- **Safety invariants:** no MR slot is double-used or released before RDMA CQE
  completion, and no `RDMA_WRITE` executes on a stale `map_epoch` or after
  `OP_RDMA_DISCONNECT`, fault eviction, or MR generation revocation.
- **Fault actions:** mid-transfer QP error, client disconnect, MR pool
  eviction, and server lane restart (`SIGKILL`).

## See Also

- [design.md](design.md)
- [protocol.md](protocol.md)
- [af-xdp.md](af-xdp.md)
- [../guides/perf.md](../guides/perf.md)
