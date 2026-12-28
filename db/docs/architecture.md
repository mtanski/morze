# morzedb Architecture

`morzedb` is a distributed, shared-nothing transactional SQL tablet database
built on `morze` storage, logging, reactor, metrics, logging, and auth crates.

## Crate Layout

| Crate | Path | Responsibility |
| --- | --- | --- |
| `morzedb-turso-lsm` | `crates/turso-lsm` | `memcomparable` key codec, `MDBC` v2 WAL framing, MVCC/savepoint overlay, `CursorTrait` adapter over `morze-lsm` |
| `morzedb-sql` | `crates/sql` | Extended DDL parser, schema catalog, UDFs, `LocalTablet` embedded SQL execution |
| `morzedb-proto` | `crates/proto` | Bounded Cap'n Proto wire codecs for `proto/morzedb_rpc.capnp` |
| `morzedb-dbnode` | `crates/dbnode` | Multi-lane server, `Shard 0` catalog, compaction/cleanup, exact-once outbox, host-lease thread |
| `morzedb-snapshot` | `crates/snapshot` | Pinned immutable snapshots, split planning, direct-to-`snode` SST streaming reads |
| `morzedb-client` | `crates/client` | Synchronous TCP client, `ShardRouter`, typed params/rows, retries, range/skip scans |
| `morzedb-cli` | `crates/cli` | Interactive REPL and scriptable CLI (`--local` and `--anchor`) |
| `morzedb-fsck` | `crates/fsck` | Cluster metadata/manifest integrity auditor and barrier-guarded orphan GC library |
| `morzedb-bench` | `crates/bench` | Workload generator (`oltp-kv`, `range-scan`, `skip-scan`, `split-under-load`) |

Vendored `turso_core 0.8.4` lives under `vendor/turso_core/` with a minimal
`RowStorageEngine` hook that routes SQL table and index storage directly to
`morze-lsm` column families.

## Sans-IO Core vs. `dbnode` Shell

- **Sans-IO core (`morze-lsm`, `morzedb-turso-lsm`, `morzedb-sql`):**
  Pure state machines for key encoding, commit-batch framing/replay, SST and
  manifest encoding, k-way merge compaction, and SQL execution. No threads,
  sockets, or direct disk syscalls.
- **`dbnode` lane/fiber shell (`morzedb-dbnode`):**
  Runs shared-nothing `io_uring` lane threads (`dbnode-lane-*`) via
  `laneio::LaneRuntime` and `TcpSource::bind_reuseport` (`SO_REUSEPORT`), an
  `N x N` lock-free `rtrb` cross-lane steering mesh, multiplexed
  `reactor::GenericFiber` connection handlers, a lane-local `PreparedStmtCache`
  (cap 128, invalidated on DDL / split / eviction), lane-local route caches
  invalidated by a generation counter, bounded TCP framing, `(shard_id,
  request_id)` dedupe, CLOCK idle-shard eviction, cooperative `ShardLock` wait
  queues, short-TTL interactive transactions, an off-lane background worker
  (`Compact`, `AutoSplit`, `DrainOutbox`, `TempPin`, `GcManifests` gated on
  durable `Shard 0` `MZR2` snapshots), an optional off-lane Tier-2 local NVMe
  CRC32 read cache, and an isolated host-lease renewal thread.
- Synchronous disk/database calls (`pread64`, `pwrite64`, `fsync`, `fdatasync`)
  are kept off steady-state lane reactor threads; `scripts/check-hotpath-syscalls.sh`
  verifies this with `strace`.

## Control Plane: `cnode` Raft Keys

`cnode` Raft stores only minimal cluster topology, host session leases, and
the root pointer to `Shard 0`. All keys are tenant-namespaced:

- `morzedb/<tenant_id>/root_meta_shard` -- root pointer to `Shard 0`
- `morzedb/<tenant_id>/lease/dbnode/<node_id>` -- host session lease
- `morzedb/<tenant_id>/lease/dbnode/<node_id>/addr` -- owner address companion key
- `morzedb/<tenant_id>/lease/shard0` -- `Shard 0` leader lease

Per-shard routing, manifest pointers, shared SST refcounts, and DDL history
never live in `cnode` Raft.

## `Shard 0` Metadata Catalog

`Shard 0` (`metadb_meta`) holds:

- `sys_table_groups` -- group ID, name, shard strategy, DDL SQL, schema version
- `sys_shards` -- shard ID, group ID, `[low_key, high_key)` bounds, owner node/lane/addr,
  `host_lease_epoch`, `log_manifest_chunk_id`, `manifest_chunk_id`, `manifest_gen`,
  `route_epoch`, `size_bytes`, `state`
- `sys_shared_sst_refs` -- refcounts (`2 -> 1 -> 0`) for split-shared SST chunks
- `sys_ddl_history` -- monotonic DDL sequence and SQL history
- `log_manifests` -- pointers to each user shard's `LogManifest` (`ShardZeroLogManifestStore`)

`Shard 0` snapshots are persisted as pure binary `morze-lsm` (`MZST` + `MZMF`)
and `morze-log` (`LogManifest`) chunks in `ClusterMetaStore`, referenced via a
56-byte CRC32-checked `MZR2` root pointer CAS on
`morzedb/<tenant_id>/root_meta_shard` and fenced by the `Shard 0` leader lease.
In-process persistence calls are serialized via `persist_mu` (`persist_mu` ->
`inner` lock order) while cross-process failover relies on root-pointer CAS.

## Multi-CF `TABLE GROUP` Co-Location

A `TABLE GROUP` is the unit of sharding, ownership, WAL, and splitting:

- **Inlined (`INTERLEAVE IN PARENT`):** parent, child, and local index rows
  share a column family and are stored physically adjacent in the same SST block.
- **Co-located un-inlined (`IN TABLE GROUP`):** separate column families inside
  the same shard manifest with zero block mixing, correlated zero-copy
  `SPLIT AT`, shared single-shard ACID WAL, and `O(1)` `DROP TABLE` CF drop.
- **Single-tablet (`SHARD BY NONE`):** multiple small tables co-located in one
  unsharded tablet.

## `SPLIT AT` State Machine

Shards split on explicit `SPLIT AT` or when exceeding `split_threshold_bytes`
using a median split-key selector:

1. Flush pending memtable state and freeze a consistent manifest view.
2. Create left (`[low_key, split_key)`) and right (`[split_key, high_key)`)
   sibling manifests sharing immutable SST chunks via `clamp_low` / `clamp_high`
   and `shared = true` (zero data copy during split).
3. Record or increment `sys_shared_sst_refs` for shared SST chunks (`2 -> 1 -> 0`
   as each sibling compacts or rewrites clamped SSTs).
4. Atomically advance `Shard 0` routing metadata (`route_epoch`) so clients
   observe the new shard bounds and retry stale-epoch requests cleanly.

## Failover and `OP_POOL_SEAL`

On owner failover, the new owner must seal the old shard WAL/chunk via
`OP_POOL_SEAL` (`ClusterMetaStore::seal_chunk(chunk_id, epoch)`) to obtain the
finalized length and fence further writes from the stale owner before replaying
trailing `MDBC` v2 frames and resuming traffic under a higher lease/route epoch.
When `failover_poll_ms > 0`, an autonomous watchdog polls for expired host
leases at that interval (default `0` disables background polling).

## Exact-Once Outbox, `TempPin`, and Global Barrier GC

- **Exact-once `OutboxDrainer`:** cross-shard updates (such as shared SST
  refcount decrements) are queued per `(source_shard_id, target_shard_id)` in
  ascending `outbox_seq` order. Source rows with `outbox_seq <= acked_seq` are
  deleted only after the target shard durably acknowledges the batch. Retries
  replay retained rows and are deduplicated by the target shard's watermark.
  If applying a negative delta (`-1`) would drive the target refcount below
  zero, `handle_outbox_apply` stops applying the batch without applying that
  entry or advancing the watermark past the last contiguous applied sequence,
  deferring it until the causal `+1` arrives and the source retries.
- **Refcounted `TempPinTable`:** TTL-based pinning protects live snapshot
  manifests and SST chunks (used by `morzedb-snapshot`) from compaction and
  orphan GC until released or expired. Capacity is checked atomically before
  inserting new pins. `handle_temp_pin` hands off `BgJob::TempPin` to the
  background worker over the lock-free ring and waits on a bounded reply
  channel (`reply_timeout_ms.max(100)`) so the RPC ACKs only after the worker
  records and persists the pin.
- **Global outbox-barrier GC:** orphan chunk reclamation (`gc_orphans_with_barrier`
  in `morzedb-fsck`) refuses to delete candidate chunks unless `TempPinTable`
  allows deletion, the chunk has survived `min_age_secs` in the persistent
  `--seen-state` file, and the global outbox is caught up (`OutboxBarrier` /
  `--assume-outbox-caught-up`), preventing premature deletion of live chunks.

## Formal Models (Quint)

Protocol state machines are checked with Quint via `scripts/quint.sh`:

- `models/split_and_failover.qnt` -- shard range splitting, shared SST
  refcounting, sibling compaction, host-lease expiry with `OP_POOL_SEAL`
  failover, and zombie write rejection (`NoOverlapOrGap`, `NoLiveSstDeleted`,
  `RefCountMatchesLiveRefs`, `NoZombieCommitAfterSeal`).
- `models/outbox_gc_barrier.qnt` -- outbox draining, monotonic exact-once
  watermarks, refcounted `TempPin`, and barrier-gated pack GC
  (`NoLivePackDeleted`, `NoDoubleApply`, `WatermarkMonotonic`,
  `RefCountNonNegative`).
- `models/shard_zero_election.qnt` -- `Shard 0` cold-start bootstrap CAS,
  lease election with monotonic epochs, root manifest pointer CAS updates, and
  stale-leader fencing (`AtMostOneValidLeaseHolder`, `RootPointerMonotonic`,
  `NoDivergentCatalog`).

`scripts/quint.sh` parses, typechecks, runs invariant simulations, and checks
reachability witnesses (`commitSplit`, `abortSplit`, `sealAndFailover`,
`gcDeletePack`, `bootstrapContention`).
