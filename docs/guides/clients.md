# Morze Application Developer & Client Guide

Practical guide to choosing and using Morze client libraries across Rust, C/C++,
Go, and Python.

For low-level LFS semantics (`AppendCommitMode`, `DirSettings`, sharding, and
`morze-ctl fs` commands), see [lfs-client.md](lfs-client.md).
For `morzedb` SQL clients (`MorzeDbClient`, `FiberDbReactor`, `TokioDbClient`),
see [../db/client-and-cli.md](../db/client-and-cli.md).

## 1. Client Hierarchy

```text
  Your Application (Rust / C / C++ / Go / Python)
    |
    +-- morzedb-client  (SQL over shinkansen UDP)
    |     `-> dbnode -> lfsnode + cnode -> snode
    |
    +-- morze-fs-client (LFS metadata + direct chunk I/O)
    |     `-> lfsnode + cnode + snode
    |
    +-- morze-gpu-rdma  (GPUDirect RDMA wrapper: GpuSnodeClient / GpuFsClient)
    |     `-> libcuda.so.1 (dlopen) + morze-rdma + snode/fs clients
    |
    +-- morze-snode-client (direct pool-aware chunk I/O: Replicate / EC / ULRC)
    |     `-> snode (UDP or RDMA) + cnode map
    |
    +-- morze-cnode-client (Raft coordination, ClusterMap, KV, leases)
          `-> cnode
```

## 2. Which Client Should I Pick?

| Need | Recommended client | Concurrency / Runtime |
| --- | --- | --- |
| Distributed SQL tables, transactions, DDL | `morzedb-client` (`MorzeDbClient`, `FiberDbReactor`, `TokioDbClient`) | Blocking, Fiber, or Tokio |
| Hierarchical files/dirs, append logs, locks, reflinks | `morze-fs-client` (`FsClient`, `FsClientPool`, `FiberFsClient`, `TokioFsClient`) | Blocking, Pooled, Fiber, or Tokio |
| Raw immutable/appendable chunks (Replicate, EC, ULRC) | `morze-snode-client` (`SnodeClient`, `SnodeFiberReactor`, `TokioSnodeClient`) | Blocking, Fiber, or Tokio |
| Cluster topology, KV, leases, admin proposals | `morze-cnode-client` (`CnodeClient`, `CnodeFiberReactor`, `TokioCnodeClient`) | Blocking, Fiber, or Tokio |
| Direct GPU VRAM <-> `snode` / LFS transfers | `morze-gpu-rdma` (`GpuSnodeClient`, `GpuFsClient`) | Blocking (`unsafe` raw dev ptrs) |
| C / C++20 services (`-fno-exceptions`) | `client/lang/ffi` (`morze.h`) / `client/lang/cpp` (`morze.hpp`) | Blocking per handle; `FsPool` thread-safe |
| Go services (CGo over `libmorze_ffi.a`) | `client/lang/go` (`morze`) | Mutex-serialized handles; `FsPool` RWMutex |
| Python >= 3.12 / PyTorch GPU checkpointing | `client/lang/python` (`morze`, PyO3 `morze._native`) | Non-thread-safe handles; GIL-friendly |

## 3. Design Rationale: Why Three Execution Models (and Not Tokio-Only)?

Every Rust client crate (`client/cnode`, `client/snode`, `client/fs`, and
`db/crates/client`) exposes three execution models over a shared sans-IO /
`shinkansen` core (`CnodeClientCore`, `AsyncSnodeClient`, and
`QueueBearer` / `BatchIoUring`):

- **One protocol implementation, zero drift.** Wire framing, retries, auth
  handshakes, `CODE_NOT_LEADER` / `CODE_NOT_OWNER` / `CODE_STALE_EPOCH`
  refresh, and cursor checks live once in the core rather than being forked
  across sync and async crates.
- **Zero-lock reactor integration.** Thread-per-core services (`lfsnode`,
  `dbnode`, custom `io_uring` engines) cannot park a lane thread on a Tokio
  executor or take cross-thread mutexes. `Fiber*Reactor::on_ring` attaches
  directly to the caller's shared `Arc<laneio::Ring>` with stackful
  `reactor::GenericFiber`s.
- **No forced async runtime for tools and FFI.** CLIs (`morze-ctl`), C/Go/Python
  bindings, and synchronous worker threads use the blocking API directly with
  no hidden multi-threaded Tokio runtime spawned inside `libmorze_ffi.a`.
- **Ergonomic Tokio when you already run Tokio.** Enabling
  `features = ["tokio"]` wraps the exact same sans-IO state machine in a
  `Clone + Send + Sync` handle backed by a lightweight `QueueBearer` UDP task
  over bounded `mpsc` channels.

## 4. Loading the Cluster Anchor

Rust clients accept a parsed `cnode::wire::Anchor` (never a raw file path):

```rust
use cnode::wire::Anchor;

let raw = std::fs::read_to_string("/etc/morze/anchor.json")?;
let anchor: Anchor = serde_json::from_str(&raw)?;
```

## 5. Rust `client/cnode` (`morze-cnode-client`)

### Blocking (`CnodeClient`)

```rust
use cnode::map::CnodeCommand;
use morze_cnode_client::CnodeClient;

let mut cnode = CnodeClient::from_anchor(&anchor)?.with_timeout_ms(5_000);
let status = cnode.status()?;
let map = cnode.get_map(0)?;
let entry = cnode.kv_get("fs/nodes/1")?;
let lease = cnode.lease_get("fs/locks/example")?;
println!("leader={} map_epoch={} has_entry={} has_lease={}",
    status.leader_id, map.map_epoch, entry.is_some(), lease.is_some());

let _epoch = cnode.propose(&CnodeCommand::AcquireLease {
    key: "app/leader".to_string(),
    owner: 42,
    lease_until_ms: morze_cnode_client::unix_now_ms() + 10_000,
    now_ms: morze_cnode_client::unix_now_ms(),
})?;
```

### Fiber (`CnodeFiberReactor`)

Use `CnodeFiberReactor::on_ring(ring, peers)` to share an existing
`Arc<laneio::Ring>` or `from_anchor(&anchor)` for a standalone ring:

```rust
use morze_cnode_client::{cnode_get_map, cnode_status, CnodeFiberReactor};

let mut reactor = CnodeFiberReactor::from_anchor(&anchor)?;
reactor.spawn(|api| {
    let status = cnode_status(api).expect("status");
    let map = cnode_get_map(api, 0).expect("map");
    println!("leader={} map_epoch={}", status.leader_id, map.map_epoch);
});
while reactor.has_live_fibers() {
    reactor.step(morze_cnode_client::unix_now_ms());
}
```

### Tokio (`TokioCnodeClient`, `features = ["tokio"]`)

```rust
use morze_cnode_client::TokioCnodeClient;

let cnode = TokioCnodeClient::from_anchor(&anchor).await?;
let status = cnode.status().await?;
let map = cnode.get_map(0).await?;
let (entries, next_cursor) = cnode.kv_list("fs/nodes/".to_string(), 64).await?;
println!("leader={} epoch={} nodes={} next={next_cursor:?}",
    status.leader_id, map.map_epoch, entries.len());
```

## 6. Rust `client/snode` (`morze-snode-client`)

`SnodeClient` routes chunks via deterministic HRW placement (`cnode::place_chunk`)
and supports replication, Reed-Solomon erasure coding (`Ec`), Uniform LRC
(`UniformLrc`), and optional RDMA offload (`RdmaClientConfig`).

### Blocking: Replicate, EC, Uniform LRC, and RDMA

```rust
use cnode::map::ProtectionSpec;
use morze_snode_client::{RdmaClientConfig, SnodeClient};

let mut snode = SnodeClient::from_anchor(&anchor)?.with_timeout_ms(5_000);

// Optional RDMA offload for transfers above threshold_bytes.
snode.enable_rdma(RdmaClientConfig::new("mlx5_0"));

let pool_id = 1;
let payload = b"morze chunk payload";

// 1. Replication (N=3, W=2): put, append, seal, get, range, delete.
let rep = ProtectionSpec::Replicate { n: 3, w: 2 };
let rep_id: u128 = 0x1001;
snode.put_replicated(pool_id, rep_id, payload, &rep)?;
let got = snode.get_replicated(pool_id, rep_id, &rep)?;
assert_eq!(got, payload);
snode.delete_replicated(pool_id, rep_id, &rep)?;

// 2. Append + seal on an open replicated chunk.
let log_id: u128 = 0x1002;
let off = snode.append_replicated(pool_id, log_id, 0, b"part1-", &rep)?;
let off = snode.append_replicated(pool_id, log_id, off, b"part2", &rep)?;
let final_len = snode.seal_replicated(pool_id, log_id, &rep)?;
assert_eq!(final_len, off);

// 3. Reed-Solomon EC (k=4, m=2, stripe_unit=4096).
let ec_id: u128 = 0x2001;
snode.put_ec(pool_id, ec_id, payload, 4, 2, 4096)?;
let ec_got = snode.get_ec(pool_id, ec_id, 4, 2, 4096)?;
assert_eq!(ec_got, payload);
snode.delete_ec(pool_id, ec_id, 4, 2, 4096)?;

// 4. Uniform LRC (k=4, l=2, g=2, stripe_unit=4096).
let ulrc_id: u128 = 0x3001;
snode.put_ulrc(pool_id, ulrc_id, payload, 4, 2, 2, 4096)?;
let ulrc_got = snode.get_ulrc(pool_id, ulrc_id, 4, 2, 2, 4096)?;
assert_eq!(ulrc_got, payload);
snode.delete_ulrc(pool_id, ulrc_id, 4, 2, 2, 4096)?;

// Unified dispatch for any ProtectionSpec:
let any_prot = ProtectionSpec::Ec { k: 4, m: 2, stripe_unit: 4096 };
snode.put_protected(pool_id, 0x4001, payload, &any_prot)?;
let _ = snode.get_range_protected(pool_id, 0x4001, 0, 5, &any_prot)?;
snode.delete_protected(pool_id, 0x4001, &any_prot)?;
```

### Fiber (`SnodeFiberReactor`)

```rust
use cnode::map::ProtectionSpec;
use morze_cnode_client::unix_now_ms;
use morze_snode_client::{snode_get_protected, snode_put_protected, SnodeFiberReactor};

let mut reactor = SnodeFiberReactor::from_anchor(&anchor)?;
let prot = ProtectionSpec::Replicate { n: 3, w: 2 };
reactor.spawn(move |api| {
    let (_acked, _degraded) = snode_put_protected(api, 1, 0x5001, b"fiber".to_vec(), prot)
        .expect("put");
    snode_get_protected(api, 1, 0x5001, prot).expect("get")
}, unix_now_ms());
while reactor.pending_count() > 0 {
    reactor.drive_once(unix_now_ms());
}
let results: Vec<Vec<u8>> = reactor.take_finished();
```

To attach to a lane reactor's ring instead of allocating a new one, call
`SnodeFiberReactor::on_ring(map, ring)`.

### Tokio (`TokioSnodeClient`, `features = ["tokio"]`)

```rust
use cnode::map::ProtectionSpec;
use morze_snode_client::TokioSnodeClient;

let snode = TokioSnodeClient::from_anchor(&anchor).await?;
let prot = ProtectionSpec::Ec { k: 4, m: 2, stripe_unit: 4096 };
let (_acked, _degraded) = snode.put_protected(1, 0x6001, b"tokio".to_vec(), prot).await?;
let bytes = snode.get_protected(1, 0x6001, prot).await?;
let _ = snode.get_range_protected(1, 0x6001, 0, 5, prot).await?;
snode.delete_protected(1, 0x6001, prot).await?;
assert_eq!(bytes, b"tokio");
```

For replication-specific shortcuts, `TokioSnodeClient` also provides `put`,
`get`, `get_range`, `append`, `seal`, and `delete`.

## 7. Rust `client/gpu-rdma` (`morze-gpu-rdma`)

`morze-gpu-rdma` wraps `SnodeClient` and `FsClient` with runtime-loaded CUDA
support (`libcuda.so.1` via `dlopen`, no compile-time CUDA Toolkit required).

Key types (re-exported from `morze_gpu_rdma`):

- `GpuRdmaMode`:
  - `GpuRdmaMode::Strict` -- requires direct GPU memory registration
    (`dmabuf` or `nvidia-peermem`); fails with
    `GpuRdmaError::UnsupportedDirectRdma` otherwise.
  - `GpuRdmaMode::AllowHostStaging` -- permits fallback through a pinned host
    staging buffer (`PinnedHostBuffer`).
- `GpuRdmaConfig { mode, rdma_device, gid_index, allow_peermem }` -- `Default`
  uses `Strict` with `allow_peermem: false` (`dmabuf`-only direct
  registration) and auto-selects the closest RDMA device by PCI BDF when
  `rdma_device` is `None`.
- `GpuSnodeClient` -- wraps `SnodeClient` (`new`, `evict_ptr`, `evict_key`,
  `unsafe get_into_gpu`, `unsafe get_range_into_gpu`, `unsafe put_from_gpu`,
  `unsafe append_from_gpu`, `unsafe copy_recovered_spans_to_gpu`).
- `GpuFsClient` -- wraps `FsClient` (`new`, `evict_ptr`, `evict_key`,
  `unsafe read_file_into_gpu`, `unsafe read_at_into_gpu`,
  `unsafe write_from_gpu`, `unsafe append_from_gpu`).
- `gpu_rdma_available()` -- returns `true` when `libcuda.so.1` can be loaded.

```rust
use morze_fs_client::FsClient;
use morze_gpu_rdma::{gpu_rdma_available, GpuFsClient, GpuRdmaConfig, GpuRdmaMode};

if !gpu_rdma_available() {
    return Ok(());
}
let fs = FsClient::from_anchor(&anchor)?;
let cfg = GpuRdmaConfig {
    mode: GpuRdmaMode::AllowHostStaging,
    rdma_device: Some("mlx5_0".to_string()),
    gid_index: None,
    allow_peermem: false,
};
let mut gfs = GpuFsClient::new(fs, cfg)?;

// SAFETY: `dev_ptr` must reference at least `len` valid CUDA device bytes
// allocated on the active context. Call `evict_ptr` before freeing `dev_ptr`.
let (_written, _kind) = unsafe { gfs.write_from_gpu("/gpu/buf.bin", dev_ptr, len, 0)? };
let (_read, _kind) = unsafe { gfs.read_at_into_gpu("/gpu/buf.bin", 0, dev_ptr, len, 0)? };
gfs.evict_ptr(dev_ptr)?;
```

Always call `evict_ptr(dev_ptr)` (or `evict_key(dev_ptr, len, generation)`)
before freeing raw CUDA allocations so cached RDMA memory regions are
deregistered before the driver reuses that virtual address.

Note that `GpuFsClient::write_from_gpu` appends to the target path (matching
`append_from_gpu`); create the file first with `FsClient::create` and do not
assume truncation.

## 8. Language Bindings

All non-Rust bindings wrap the same core client stack:

| Binding | Path | Docs | Transport |
| --- | --- | --- | --- |
| C ABI (`libmorze_ffi.a` / `.so`) | `client/lang/ffi/include/morze.h` | header comments | `morze-fs-client`, `morze-snode-client`, `morze-gpu-rdma` |
| C++20 header-only RAII (`-fno-exceptions`) | `client/lang/cpp/include/morze.hpp` | [client/lang/cpp/](../../client/lang/cpp/) (`README.md`) | wraps `morze.h` |
| Go (CGo) | `client/lang/go` | [client/lang/go/](../../client/lang/go/) (`README.md`) | links `libmorze_ffi.a` |
| Python >= 3.12 (PyO3 `abi3-py312`) | `client/lang/python` | [client/lang/python/](../../client/lang/python/) (`README.md`) | native `morze._native` |

C ABI highlights (`client/lang/ffi/include/morze.h`):

- Maximum buffer length per call: `MORZE_MAX_FFI_BUF_BYTES` (64 MiB). Larger
  lengths fail with `MORZE_ERR_INVALID_ARG` before allocation.
- Individual handles (`MorzeFsClient`, `MorzeAppendHandle`, `MorzeReadHandle`,
  `MorzeSnodeClient`, `MorzeGpuFsClient`, `MorzeGpuSnodeClient`) are **not**
  thread-safe; share `MorzeFsPool` across threads instead.
- `morze_last_error()` returns a thread-local string invalidated by the next
  FFI call on that thread.
- `morze_bytes_free()` frees every `MorzeBytes` output buffer;
  `morze_append_close()` always consumes and frees its handle even on error.
