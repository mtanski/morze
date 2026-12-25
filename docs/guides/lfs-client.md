# LFS Client & Builder Guide

Practical guide for application engineers and service builders using Morze's
low-level filesystem (`lfsnode`, `client/fs`) and durable log (`blocks/log` /
`morze-log`).

For internal server architecture see [lfsnode.md](lfsnode.md).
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
  `default_protection`, `default_write_mode`, `compression`, split/merge
  thresholds).
- Append-only / immutable-extent file manifests (`FileExtent` lists).
- Single-shard atomic `rename` and advisory file locks.
- Multi-`lfsnode` sharding with epoch-fenced leases.

What LFS **intentionally omits**:

- No hard links, symlinks, or `atime`.
- No POSIX byte-range locks (`fcntl`).
- No random in-place middle-of-file overwrites.
- No cross-shard atomic `rename`.
- No full POSIX consistency guarantees across concurrent uncoordinated writers.

Higher-level services sit **above** `client/fs`:

```text
  S3 gateway / POSIX DFS / NFS / Embedded DBs / KV engines
                           |
                           v
           client/fs  (+ blocks/log Layer 2)
                  |            \
                  v             \  (direct chunk I/O)
               lfsnode           +---> snode (data + metadata pools)
                  |
                  v
                cnode (Raft + leases + ClusterMap)
```

## 2. Single-Shard `rename` Limitation

`rename(src, dst)` is atomic **only within a single shard**.

- Cross-shard renames are not supported and will be rejected.
- To publish a file atomically (for example, manifests, checkpoints, or
  compacted SSTables), write to a temporary file in the **same directory**
  (and therefore the same shard), then `rename` it onto the target path:

  ```text
  1. create("/dir/target.tmp")
  2. write_append("/dir/target.tmp", payload)
  3. rename("/dir/target.tmp", "/dir/target")
  ```

  This is the exact pattern used by `client/fs::LfsManifestStore` to commit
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
cached manifest without round-tripping to `lfsnode` unless refreshed.

## 4. Multi-`lfsnode` Sharding, Leases, and Failover

Each shard is a directory subtree owned by at most one `lfsnode` holding a
time-bounded, epoch-fenced lease in `cnode`.

- **`CODE_NOT_OWNER` redirects**: if a client sends an RPC to an `lfsnode`
  that does not own the target shard, the server replies with `CODE_NOT_OWNER`
  and the client refreshes `FsShardTable` / lease routing from `cnode` and
  retries against the current owner.
- **Client-driven `split_dir` / `merge_shard`**: sharding operations can be
  triggered explicitly via `split_dir` and `merge_shard`. There is **no
  background auto-balancer** yet.
- **Lease TTL failover window**: when an owning `lfsnode` crashes or becomes
  unreachable, a standby `lfsnode` can take over after the shard lease TTL
  expires. During this window, metadata RPCs for that shard block or retry
  until the new owner acquires the lease and replays the shard WAL from
  `snode`.

## 5. Durability and Protection Policies

Policies are configured per directory via `DirSettings` and inherited by
descendants unless overridden:

- **Available today**: `Replicate { n: 3, w: 2 | 3 }` (default `Replicate { n: 3, w: 2 }`).
  `w: 2` tolerates one unavailable `snode` while keeping writes available;
  `w: 3` requires all three replicas to acknowledge each write.
- **Roadmap**: erasure coding (`Ec { k, m, stripe_unit }`) and mixed
  encodings (`Compose { tail, body }`) with background repair driven by `rnode`.

## 6. Client Thread-Safety and Language Bindings

- **Rust (`client/fs`)**: `FsClient` methods take `&mut self`. Share across
  threads only with external synchronization, or create one client instance
  per thread/worker.
- **C / C++ (`morze_fs.h`)**: handles follow a single-threaded contract (do
  not use a single handle concurrently from multiple threads). Error details
  from `morze_last_error()` live in thread-local storage (TLS) and are valid
  until the next library call on the same thread.
- **Go (`morze`)**: the Go wrapper serializes access to the underlying handle
  with a `sync.Mutex`.

### Pooled Client (`FsClientPool` / `MorzeFsPool`)

For multi-threaded readers and writers, use `FsClientPool` (Rust) or
`MorzeFsPool` / `morze::FsPool` (C / C++):

- Maintains a bounded pool of `FsClient` connections created lazily up to
  `max_clients`.
- Caches immutable (all-sealed) file extent manifests (`FileExtent` lists and
  size) so `read_range_cached` / `morze_pool_read_range` serves concurrent
  reads directly from `snode` in 1 RTT without hitting `lfsnode`.
- Automatically invalidates cached entries on `put_file`, `unlink`, `rename`,
  and `reencode_file`.

### TiKV `raft-engine` Adapter (`client/tikv-adapter`)

`client/tikv-adapter` provides `MorzeRaftFs`, an adapter that backs TiKV's
`raft-engine` `FileSystem` trait on top of Morze LFS. It maps `raft-engine`
log file operations onto `client/fs` append and range-read APIs for
durable, replicated Raft log storage.

## 7. Builder Recipes

Choose the lowest layer that matches your durability and metadata needs:

| Use case | Recommended layer | Why |
| --- | --- | --- |
| `lfsnode` shard WAL, ultra-low-latency engines | `blocks/log` Layer 1 (`morze-log` + `cnode` + `snode`) | Direct `OP_POOL_SEAL` fencing and `OP_POOL_GET_RANGE` tail reads with zero `lfsnode` RPCs in the write/read path. |
| Service control logs, manifest-backed WALs | `blocks/log` Layer 2 (`client/fs::LfsManifestStore`) | Stores JSON manifests atomically in `lfsnode` (temp + `rename`) with epoch fencing via `lock_file`, while data segments still flow directly to `snode`. |
| S3 bundle ingress / large sequential objects | `AppendHandle` (`OnSealOrRollover`) | Minimizes `lfsnode` RPCs while streaming immutable/rolling chunks directly to `snode`. |
| KV / LSM WAL + SSTables | `blocks/log` Layer 2 or `AppendHandle` (`PerFlush`) for WAL; `create` + `write_append` + `rename` for SSTables | WAL needs immediate durability and crash visibility; SSTables are immutable and published atomically via same-directory `rename`. |
