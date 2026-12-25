# Low-level filesystem node (`lfsnode`)

Design for `lfsnode/`, the stateless distributed filesystem metadata layer that
sits above `cnode` (coordination and Raft) and `snode` (chunk storage).

For application usage and builder recipes, see
[../guides/lfs-client.md](../guides/lfs-client.md).

## 1. Role and architecture

`lfsnode` servers own the low-level filesystem namespace: paths, directories,
basic permissions, extended attributes, per-file chunk manifests, and
inheritable storage policies. They are intentionally NOT POSIX-compatible (no
hard links, symlinks, `atime`, byte-range locks, or random in-place mid-file
overwrites). Higher-level NFS, POSIX DFS, or S3 services will be built on top
of `client/fs` rather than inside `lfsnode`. They hold no durable local state
on disk. Every metadata shard stores its write-ahead log (WAL) and checkpoints
as replicated chunks on `snode` inside a metadata pool, and `cnode` tracks
which `lfsnode` holds the active lease for each shard.

```
  client/fs
     |   \
     |    \  (direct chunk read/write/append/delete)
     v     \
  lfsnode   +---> snode (data pools + metadata pool WAL/checkpoints)
     |
     v  (shard leases, FsShardTable, ClusterMap, epoch fencing)
   cnode (Raft + redb)
```

Responsibilities split cleanly across three layers:

- **`cnode`**: authoritative `ClusterMap`, `Pool` definitions, and generic
  Raft-replicated `KV + Leases + atomic CAS Txn` (no FS-specific types in
  `cnode`). `lfsnode` stores its `FsShardRecord` table under
  `fs/shards/{shard_id}` and acquires time-bounded, epoch-fenced leases under
  `fs/leases/shard/{shard_id}` to coordinate shard split/merge transitions.
- **`lfsnode`**: serves namespace RPCs for the shards it currently leases.
  Replays the shard checkpoint + WAL from `snode` on open, appends mutations to
  its active WAL chunk, rolls checkpoints periodically, and triggers splits or
  merges when thresholds are crossed.
- **`snode`**: stores both data chunks and `lfsnode` metadata chunks
  (WAL segments and checkpoints). Data I/O flows directly between `client/fs`
  and `snode` without passing through `lfsnode`.

## 2. Data model

Each shard manages a subtree rooted at one directory inode.

Core identifiers:

- `InodeId = u64` (allocated from per-shard non-overlapping ranges so splits
  and merges never collide or renumber inodes).
- `FsShardId = u64` (shard `0` is the filesystem root `/`).
- `Lsn = u64` (monotonically increasing log sequence number within a shard).

Inodes and entries:

- `InodeKind`: `Dir` or `File` only (no symlinks or hard links).
- Metadata: `uid`, `gid`, `mode` (basic permission bits), `size`, `ctime_ms`,
  `mtime_ms`, and `xattrs: BTreeMap<String, Vec<u8>>`.
- File semantics are append-oriented: committed extents are immutable, and
  writes append via rolling chunks or in-place tail append on an open unsealed
  chunk.
- `DirEntry`: maps `(parent_inode, name)` to either:
  - `Inode(InodeId)` for a local child inside the same shard, or
  - `Delegation { child_shard: FsShardId, child_root_inode: InodeId }` when
    that subdirectory has been split onto another shard.

Storage policy and inheritance:

- Each directory may attach optional sparse `DirSettings` fields:
  `pool_id`, `default_protection`, `default_write_mode`, `compression`,
  `split_threshold`, and `merge_threshold`.
- `FsProtectionSpec` supports:
  - `Replicate { n, w }` for simple replication (default `r=3`:
    `Replicate { n: 3, w: 2 }` when unset),
  - `Ec { k, m, stripe_unit }` for erasure coding, and
  - `Compose { tail, body }` (mixed encodings, e.g., replicate small tails and
    EC full stripes) for Colossus-style per-file placement.
- `DirSettings` supports field-level ancestor inheritance: unset (`None`)
  fields inherit from the nearest ancestor that sets them, down from `/`.

File manifests and append semantics:

- A `File` inode holds an ordered list of extents:
  `FileExtent { file_offset, len, pool_id, chunk_id, chunk_offset, protection }`.
- Two append modes are supported:
  - **Rolling append**: allocate a new chunk when the current tail chunk is
    sealed or reaches its target size, then commit the new `FileExtent` to
    `lfsnode`.
  - **In-place tail append**: append bytes at `APPEND(offset)` on the open
    unsealed tail chunk on `snode`, then advance the file's committed `size`
    and tail extent `len` on `lfsnode`.
- Readers never observe uncommitted bytes beyond the committed `size` stored
  in the `lfsnode` inode.

Native `snode` sub-chunk append wire contract:

- `OP_POOL_APPEND` (`0x19`): request `[pool_id: u32 LE][chunk_id: 16B LE][offset: u64 LE][data...]`
  (min 28 bytes), epoch-fenced (`CODE_STALE_EPOCH`). Auto-creates `(pool_id, chunk_id)`
  when `offset == 0` and the chunk is absent. Returns `[new_len: u64 LE]` (8 bytes),
  `CODE_SEALED` (`0x0013`) if sealed, `CODE_OFFSET_MISMATCH` (`0x0014`) if
  `offset != current_len`, or `CODE_NOT_FOUND` if absent with `offset != 0`.
- `OP_POOL_SEAL` (`0x1A`): request `[pool_id: u32 LE][chunk_id: 16B LE]` (20 bytes),
  epoch-fenced (`CODE_STALE_EPOCH`). Marks the chunk sealed (idempotent if already
  sealed) and returns `[final_len: u64 LE]` (8 bytes), or `CODE_NOT_FOUND` if absent.
- Replication write quorum and metadata commit cadence are client-selectable:
  `W=2` (default for `n=3`) or `W=3`, paired with `AppendCommitMode`
  (`PerFlush` commits the updated `size`/tail extent to `lfsnode` on every flush,
  while `OnSealOrRollover` batches `snode` tail appends and commits to `lfsnode`
  when the chunk seals or rolls over).

## 3. Shard storage on `snode` and `cnode` coordination

`cnode` stores one `FsShardRecord` per shard in its Raft-replicated state:

```
FsShardRecord {
    shard_id: FsShardId,
    root_inode: InodeId,
    parent_shard: Option<FsShardId>,
    leader_lfsnode: Option<NodeId>,
    lease_epoch: u64,
    lease_until_ms: u64,
    state: ShardState, // Active | Splitting | Merging | Dissolved
    meta_pool_id: u32,
    checkpoint_chunk: Option<ChunkId>,
    wal_chunks: Vec<ChunkId>,
    applied_lsn: u64,
}
```

Lifecycle:

1. **Lease acquisition**: an `lfsnode` requests a lease for `shard_id` from
   `cnode`. On grant, `cnode` increments `lease_epoch`, sets `leader_lfsnode`,
   and sets `lease_until_ms`. Each new `lease_epoch` must rotate to a fresh
   active WAL chunk ID recorded in `cnode` before serving writes, so a paused
   zombie leader cannot silently append into the new leader's open WAL chunk
   on `snode`.
2. **Open and replay**: the new owner reads `checkpoint_chunk` (if present)
   from `meta_pool_id` on `snode`, then replays `wal_chunks` in order up to the
   last valid CRC-checked record.
3. **Commit and fencing**: every mutating RPC appends a record tagged with
   `(lease_epoch, lsn)` to the active WAL chunk on `snode`. Before committing a
   new checkpoint or rotating `wal_chunks`, `lfsnode` updates `cnode` with its
   `lease_epoch`. Stale owners with an older `lease_epoch` are rejected by
   `cnode`.
4. **Checkpoint and GC**: when WAL size exceeds its threshold, `lfsnode` writes
   a fresh immutable checkpoint chunk, atomically updates `checkpoint_chunk`
   and trims `wal_chunks` in `cnode`, and then issues `DELETE` for the obsolete
   WAL and checkpoint chunks on `snode`.

Shared Raft/storage library:

- `cnode`'s `raft-rs` + `RedbRaftStorage` core is a general replicated log.
- Extract a minimal `StateMachine` trait so `cnode` (and any future control
  service) can reuse the Raft/redb engine without duplicating consensus wiring.

## 4. Dynamic subtree sharding (split and merge / dissolve)

Shards both split when hot or large and merge/dissolve when deleted or shrunk.

Split flow (parent -> new child shard):

1. Parent shard detects a subdirectory exceeds a configurable size or QPS
   high-watermark.
2. Parent proposes `BeginSplit(parent, child_root_inode, new_shard_id)` to
   `cnode`; state transitions to `Splitting`.
3. Parent quiesces mutations under `child_root_inode`, flushes its WAL, and
   exports the subtree as a checkpoint chunk on `snode`.
4. Parent proposes `CommitSplit` to `cnode` with the new shard's
   `checkpoint_chunk` and `applied_lsn`.
5. `cnode` atomically creates the child `FsShardRecord` in `Active` state and
   returns the new epoch. Parent replaces the local entry with
   `Delegation { child_shard, child_root_inode }`.

Merge / dissolve flow (child -> parent shard):

1. A child shard falls below a low-watermark (size or QPS) or its root
   directory is emptied/removed, after a hysteresis cooldown to prevent
   split/merge thrashing.
2. Child or parent proposes `BeginMerge(child_shard, parent_shard)` to `cnode`;
   child transitions to `Merging`.
3. Child quiesces new writes, flushes its WAL, and writes a final snapshot
   chunk on `snode`.
4. Parent imports the snapshot into its own namespace and WAL, removes the
   `Delegation` entry (or removes the deleted directory), and commits a
   checkpoint.
5. Parent proposes `CommitMerge` to `cnode`. Child transitions to `Dissolved`
   and its obsolete WAL and checkpoint chunks are deleted from `snode`.

## 5. Client path (`client/fs`) and direct `snode` data I/O

`client/fs` caches `ClusterMap` and `FsShardTable` from `cnode` (refreshing on
epoch mismatch or redirect).

- **Path resolution**: walk path components starting at shard `0` (`/`). When
  an `lfsnode` replies with a `Delegation`, follow it to the target `child_shard`
  and cache the mapping.
- **Metadata ops**: `mkdir`, `create`, `open`, `append`, `seal`, `read`,
  `unlink`, `rmdir`, `rename`, `stat`, `readdir`, `set_perms`, `set_policy`,
  and `get_policy` execute against the owning `lfsnode`.
- **Data path**:
  - Reads fetch the file manifest (`FileExtent` list and `size`) from `lfsnode`
    and stream chunk bytes directly from `snode` using `client/snode`.
  - Writes/appends allocate or open the tail chunk via `client/snode`, stream
    data directly to `snode` according to the file's `StoragePolicy`, and then
    commit the extent/size update to `lfsnode`.

## 6. Validation and test harness

Because `lfsnode` combines lease fencing, replicated WAL/checkpoints, and live
split/merge transitions, its core state machine is built sans-IO behind two
thin traits: `ShardStore` (chunk I/O) and `CoordClient` (`cnode` leases and
`FsShardTable`). `lfsnode` uses `blocks/log` Layer 1 (`morze-log`) as its
shard WAL, storing the WAL manifest at `fs/wal_manifests/{shard_id}` in
`cnode`. The exact same production code runs inside simulation and inside the
real `lfsnode` binary.

Validation is organized into five tiers:

1. **Quint formal model (`models/lfsnode/subtree_split_merge.qnt`)**: models
   `cnode`, multiple `lfsnode`s, `snode` chunks, and crashes. Checks six
   invariants: `SingleActiveOwner`, `UniqueOwnership`,
   `DelegationIntegrity`, `NoLiveChunkDeleted`, `CommittedDurability`, and
   `SealFencesZombie`. Suggested manual mutants are listed alongside the
   model (no automated mutant runner exists yet).
2. **Deterministic seeded simulator (`SEED=<u64>`)**: drives the real sans-IO
   `lfsnode` state machine against a single-tree reference oracle (`RefFs`)
   with tiny split/merge thresholds (e.g., split at 4, merge at 1-2). Injects
   crashes/restarts at every split, merge, and checkpoint boundary, zombie-leader
   pauses past `lease_until_ms`, dropped/reordered `snode` replies, torn WAL
   tails, and bad CRCs. Verifies full tree equality and cold-replay recovery
   from `snode` checkpoint + WAL after every sequence.
3. **Offline consistency checker (`lfsck` / `morze-ctl fs check`)**: walks
   `FsShardTable` from `cnode` and replays every shard from `snode`. Verifies
   tree acyclicity, unique `InodeId` ownership across shards, valid
   `Delegation` <-> `parent_shard` links, live `FileExtent` backing on `snode`,
   and zero leaked WAL/checkpoint chunks after GC quiescence. Run after every
   simulation and E2E test.
4. **Real-binary E2E and chaos suite (`client/fs/tests/e2e_fs.rs`,
   `lfsnode/tests/battle_e2e.rs`)**: runs real `cnode + snode + lfsnode`
   processes under `scripts/capped.sh`. Implemented coverage includes
   rolling/in-place tail appends, graceful-stop `lfsnode` failover with WAL
   replay, live split/merge with low thresholds, and 1-of-3 `snode` outage.
   Planned (not yet implemented): crash-before-commit visibility tests,
   `SIGKILL` `lfsnode` failover, and `SIGSTOP`/`SIGCONT` zombie fencing.
5. **Metadata perf and pause gate (`lfsnode-bench`)**: measures metadata
   ops/s and p99 across 1 vs. N shards, plus quiesce pause duration during
   live split/merge.

## 7. Phased implementation plan

1. **Phase 1 (core model, spec, and simulator)**: create `lfsnode/` crate with
   sans-IO tree, basic permissions, `StoragePolicy` inheritance, `FileExtent`
   manifests, WAL/checkpoint wire codec, `cnode` `FsShardTable` state/RPCs,
   Quint spec `models/lfsnode/subtree_split_merge.qnt`, and the deterministic
   seeded simulator against `RefFs`.
2. **Phase 2 (durable server, client, and `lfsck`)**: wire `lfsnode` binary to
   `snode` WAL/checkpoint storage and `cnode` leases; add `client/fs`,
   `morze-ctl fs`, and `morze-ctl fs check` (`lfsck`).
3. **Phase 3 (live split, merge, and failover)**: implement split and
   merge/dissolve end-to-end with hysteresis, lease-expiry failover and
   `e2e_fs.rs` chaos tests, and GC of dissolved shard chunks.
4. **Phase 4 (advanced EC and repair)**: enable `ProtectionSpec::Ec` and
   `Compose` tail packing, plus `rnode` repair service integration.

## 8. Out-of-RAM Metadata Storage (`blocks/lsm`) & Fiber Execution

To scale `lfsnode` shards beyond RAM without pulling in `tokio`, each shard
replaces its all-in-RAM `BTreeMap` and monolithic `ShardCheckpoint` with the
pure-Rust, sans-IO `blocks/lsm` (`morze-lsm`) crate:

- **Key schema (enables native prefix-scan `readdir`):**
  - `0x01 | inode_id (8B BE)` -> `Inode` (`InodeMeta`, `DirSettings`, `Vec<FileExtent>`)
  - `0x02 | parent_inode_id (8B BE) | name` -> `DirEntry` (`Inode` or `Delegation`)
- **Immutable `MZST` SSTables on `snode`:** MemTable flushes and compactions
  write immutable SSTable chunks (default 16 KiB CRC32-checked data blocks,
  index block, Bloom filter, 64 B `MZST` footer) via `OP_POOL_PUT`. Cold block
  misses fetch single blocks via `OP_POOL_GET_RANGE` into a bounded LRU cache.
- **User-selectable replication & EC:** both `wal_protection` (e.g. `rep:3:2`,
  `rep:5:3` on `morze-log`) and `sst_protection` (e.g. `rep:3:2`, `ec:5:2:4096`,
  `ec:8:3:4096`) are configurable per pool / `fs init`, validated against
  `pool.allowed_protections`.
- **Atomic manifest CAS:** `LsmManifest` (`manifest_gen`, `wal_checkpoint_lsn`,
  `next_sst_id`, `levels`) commits via `cnode` KV CAS fenced by `lease_epoch`;
  obsolete SSTables are deleted only after the new manifest commits.
- **Tier 2 `reactor` stackful fibers:** RPC handlers, flushes, compactions,
  and shard splits run on `reactor` stackful fibers sharing the lane's
  `laneio::Ring` (zero `tokio`, zero cross-fiber blocking).
