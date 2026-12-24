# LFS Client & Builder Guide

Practical guide for application engineers and service builders using Morze's
low-level filesystem (`lfsnode`, `client/fs`) and durable log (`blocks/log` /
`morze-log`).

For internal server architecture see [../architecture/lfs.md](../architecture/lfs.md).
For durable log wire framing and fencing see [../blocks/log.md](../blocks/log.md).

## 1. Non-POSIX Contract and Layering

LFS is a **non-POSIX** distributed metadata and extent-manifest service built on
`cnode` (coordination and Raft) and `snode` (immutable/appendable chunk storage).
Data I/O flows directly between clients and `snode` without passing through
`lfsnode`.

What LFS **provides**:

- Hierarchical directories and files with basic `uid`, `gid`, `mode`, `size`,
  `ctime_ms`, `mtime_ms`, and `xattrs`.
- Inheritable per-directory storage policies (`DirSettings`: `pool_id`,
  `default_protection`, `default_write_mode`, `commit_mode`, `compression`,
  split/merge thresholds).
- Append-only / immutable-extent file manifests (`FileExtent` lists).
- Same-shard hardlinks (`link`) and same-shard or cross-shard copy-on-write
  reflinks (`reflink`).
- Single-shard atomic `rename` and lease-backed advisory file locks
  (`lock_file` / `unlock_file` via `CnodeCommand::ReleaseLease`).
- Multi-`lfsnode` sharding with epoch-fenced leases and typed `CODE_NOT_OWNER`
  redirects.
- In-place mixed-encoding re-encoding (`reencode_file`) between replication,
  Reed-Solomon EC, and Uniform LRC within a mixed-encoding pool.

What LFS **intentionally omits**:

- No symlinks or `atime`.
- No POSIX byte-range locks (`fcntl`).
- No random in-place middle-of-file overwrites.
- No cross-shard atomic `rename`.
- No full POSIX consistency guarantees across concurrent uncoordinated writers.

`client/fs` (`morze-fs-client`) depends only on the protocol crate
`proto/lfsnode` (`morze-lfs-proto`), never on the `lfsnode` server crate.
Cluster-wide consistency checking and orphan repair live in `morze-ctl fs fsck`
rather than inside the client library.

Higher-level services sit **above** `client/fs`:

```text
  S3 gateway / POSIX DFS / NFS / Embedded DBs / KV engines
                           |
                           v
      client/fs  (FsClient / FiberFsClient / TokioFsClient)
         |                  |                 \
         v                  v                  \  (direct chunk I/O)
   proto/lfsnode         lfsnode                +---> snode (data + meta pools)
                            |
                            v
                          cnode (Raft + leases + ClusterMap)
```

### Client Hierarchy

Choose the client handle that matches your runtime:

| Client | Module | Concurrency model | Notes |
| --- | --- | --- | --- |
| `FsClient` / `FsClientPool` | `morze_fs_client` | Blocking, `&mut self` (or pooled) | Full CRUD, `AppendHandle`, `ReadHandle`, `reencode_file`, locks, `split_dir` / `merge_shard`, `resume_pending_gc`, and `LfsManifestStore`. |
| `FiberFsClient` / `FiberFsReactor` | `morze_fs_client::fiber` | Single-threaded stackful fibers | Drives `cnode`, `snode` (Replicate, EC, Uniform LRC), and `lfsnode` cooperatively with zero cross-thread locks and zero sleeps; supports sharing a caller-owned `laneio::Ring` via `on_ring`. |
| `TokioFsClient` | `morze_fs_client::tokio_client` | Async `Clone + Send + Sync` (`--features tokio`) | Built on `TokioCnodeClient`, `TokioSnodeClient`, and a lightweight `lfsnode` UDP driver task over `QueueBearer`. |

## 2. Single-Shard `rename` Limitation

`rename(src, dst)` is atomic **only within a single shard**.

- Cross-shard renames return `FsClientError::CrossShardRename`.
- To publish a file atomically (for example, manifests, checkpoints, or
  compacted SSTables), write to a temporary file in the **same directory**
  (and therefore the same shard), then `rename` it onto the target path:

  ```text
  1. create("/dir/target.tmp")
  2. write_append("/dir/target.tmp", payload)
  3. rename("/dir/target.tmp", "/dir/target")
  ```

  This is the pattern used by `LfsManifestStore` in `client/fs` to commit
  manifest updates atomically.

## 3. Append-Only / Immutable-Extent File Model

Committed extents in LFS are immutable. Files grow by appending:

- **Rolling append**: write a new chunk when the tail chunk reaches its target
  size or is sealed, then commit the new `FileExtent` to `lfsnode`.
- **In-place tail append**: append bytes at `APPEND(offset)` on the open
  unsealed tail chunk on `snode`, then advance the committed `size` and tail
  extent `len` on `lfsnode`.

There are no in-place writes to the middle of an existing file. To replace
contents, write a new file and atomically `rename` it into place within the
same shard.

### `AppendHandle` Durability Modes

`AppendHandle` exposes two `AppendCommitMode` settings:

- **`PerFlush`**: commits the updated `size` and tail extent to `lfsnode` on
  every flush. Readers immediately observe each flushed batch, and a client
  crash after flush preserves visibility of all flushed bytes. Costs one
  `lfsnode` metadata RPC per flush.
- **`OnSealOrRollover`**: batches `snode` tail appends and commits the updated
  `size` and tail extent to `lfsnode` only when the chunk seals or rolls over.
  Reduces `lfsnode` metadata RPC overhead at the cost of delaying reader
  visibility (and crash-time visibility of uncommitted tail bytes) until seal
  or rollover.

In both modes, readers **never** observe uncommitted bytes beyond the
committed `size` recorded in the `lfsnode` inode.

### `ReadHandle` Range Reads

`ReadHandle` fetches the file's manifest (`FileExtent` list and committed
`size`) from `lfsnode` and streams byte ranges directly from `snode` via
`client/snode`. Multiple range reads against an open `ReadHandle` reuse the
cached manifest without round-tripping to `lfsnode`.

## 4. Multi-`lfsnode` Sharding, Leases, and Failover

Each shard is a directory subtree owned by at most one `lfsnode` holding a
time-bounded, epoch-fenced lease in `cnode`.

- **Typed `CODE_NOT_OWNER` redirects**: when an RPC hits an `lfsnode` that does
  not own the target shard (or a shard temporarily frozen during merge), the
  server replies with `CODE_NOT_OWNER`. `FsClient`, `FiberFsClient`, and
  `TokioFsClient` refresh shard ownership from `cnode` strictly on this typed
  code and retry with the same `(client_id, request_id)` idempotency key.
- **Safe `merge_shard` rollback**: if `CompleteMerge` fails after
  `PrepareMerge` has frozen the child shard, `FsClient::merge_shard`
  automatically sends `FsRequest::AbortMerge` so the child shard is restored to
  `Active` rather than stranded frozen.
- **Strict pagination guard**: `readdir` rejects any `has_more = true` reply
  whose `next_cursor` is empty, equal to, or ordered before the previous cursor.
- **Client-driven `split_dir` / `merge_shard`**: sharding operations can be
  triggered explicitly via `split_dir` (alias `split_shard`) and `merge_shard`.
- **Lease TTL failover window**: when an owning `lfsnode` crashes or becomes
  unreachable, a standby `lfsnode` can take over after the shard lease TTL
  expires and replays the shard WAL from `snode`.

## 5. Protection Policies, Re-Encoding, and Durable GC

Policies are configured per directory via `DirSettings` and inherited by
descendants unless overridden:

- **Replication**: `Replicate { n, w }` (default `Replicate { n: 3, w: 2 }`).
- **Erasure coding and Uniform LRC**: `Ec { k, m, stripe_unit }` and
  `UniformLrc { k, l, g, stripe_unit }`.
- **Direct coded reads and writes**: `FsClient`, `FiberFsClient`, and
  `TokioFsClient` dispatch `read_file`, `read_range`, and `write_file` /
  `write_append` transparently across `Replicate`, `Ec`, and `UniformLrc`.
- **In-place re-encoding (`reencode_file`)**: reads a sealed file's bytes,
  writes a new `ChunkKind::ColdPack` (for EC/ULRC) or `ChunkKind::DataExtent`
  chunk under the target protection using `Pool::encoding_id_for`, atomically
  swaps the extent list via `ReplaceExtents`, and only then records and deletes
  the replaced chunks. If `ReplaceExtents` fails, the newly written chunk is
  deleted.

### Durable Pending-GC Ledger (`fs/pending_gc/*`)

`unlink_and_gc`, extent replacement during `rename` / `reencode_file`, and
`resume_pending_gc` reuse `PENDING_GC_PREFIX` and `PendingGcEntry` directly from
`morze-lfs-proto` (`fs/pending_gc/{pool_id}/{chunk_id:032x}`):

- Tombstones are written only **after** the metadata mutation commits, so a
  failed `unlink` never schedules live data for deletion.
- Each tombstone stores `pool_id`, integer `chunk_id`, and `protection`, so
  `morze-ctl fs fsck` decodes it directly and protects the chunk from premature
  leak reports while deletion is in flight.
- `CODE_NOT_FOUND` on deletion (including `delete_ec` and `delete_ulrc`) is
  treated as already-deleted idempotent success.
- Any other deletion error leaves the tombstone intact so a subsequent
  `resume_pending_gc` call can retry.

## 6. Advisory Locks and Client Thread-Safety

- **Advisory locks**: `lock_file(path, owner_id, ttl_ms)` acquires or renews a
  lease under `fs/locks/<path>` and returns its monotonic `lease_epoch`.
  `unlock_file(path, owner_id, lease_epoch)` verifies ownership and epoch and
  issues `CnodeCommand::ReleaseLease`, allowing another owner to acquire
  immediately without waiting for TTL expiry.
- **Rust (`client/fs`)**: `FsClient` methods take `&mut self`. Share across
  threads only with external synchronization, use `FsClientPool`, run
  `FiberFsClient` on a single-threaded `FiberFsReactor`, or enable the
  `tokio` feature for `TokioFsClient`.
- **`FsClientPool`**: maintains a bounded pool of `FsClient` connections created
  lazily up to `max_clients` and caches immutable (all-sealed) file extent
  manifests so `read_range_cached` serves concurrent reads directly from `snode`
  without hitting `lfsnode`. Cache entries are invalidated on `put_file`,
  `unlink`, `rename`, and `reencode_file`.

## 7. Builder Recipes

Choose the lowest layer that matches your durability and metadata needs:

| Use case | Recommended layer | Why |
| --- | --- | --- |
| `lfsnode` shard WAL, ultra-low-latency engines | `blocks/log` Layer 1 (`morze-log` + `cnode` + `snode`) | Direct `OP_POOL_SEAL` fencing and `OP_POOL_GET_RANGE` tail reads with zero `lfsnode` RPCs in the write/read path. |
| Service control logs, manifest-backed WALs | `blocks/log` Layer 2 (`LfsManifestStore`) | Stores Cap'n Proto manifests atomically in `lfsnode` (temp + `rename`) with epoch fencing via `lock_file`, while data segments flow directly to `snode`. |
| Single-threaded reactor / DB engines | `FiberFsClient` (`FiberFsReactor::on_ring`) | Cooperative stackful fibers sharing one `laneio::Ring` with zero locks or sleeps and transparent Replicate/EC/ULRC I/O. |
| Tokio services / gateways | `TokioFsClient` (`--features tokio`) | `Clone + Send + Sync` async handle over `TokioCnodeClient`, `TokioSnodeClient`, and a `QueueBearer` UDP driver task. |
| S3 bundle ingress / large sequential objects | `AppendHandle` (`OnSealOrRollover`) | Minimizes `lfsnode` RPCs while streaming immutable/rolling chunks directly to `snode`. |
| KV / LSM WAL + SSTables | `blocks/log` Layer 2 or `AppendHandle` (`PerFlush`) for WAL; `create` + `write_append` + `rename` for SSTables | WAL needs immediate durability and crash visibility; SSTables are immutable and published atomically via same-directory `rename`. |
