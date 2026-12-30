# morzedb Architecture

`morzedb` executes SQL over a layered storage stack. Neither `dbnode`,
`morzedb-cli`, nor `morzedb-bench` accesses raw block devices or `snode`
clients directly.

```text
+-------------------------------------------------------------------+
|  Applications / morzedb-cli / morzedb-bench                       |
+-------------------------------------------------------------------+
                               |
                               | shinkansen UDP (OP_MORZEDB_RPC = 0x40)
                               v
+-------------------------------------------------------------------+
|  dbnode  (multi-lane shared-nothing SQL server)                   |
|    - dbnode-lane-0..N: io_uring + shinkansen + fibers             |
|    - nonblocking LFS bridge: SST reads + WAL appends              |
|    - dbnode-bg: off-lane flush, compaction, GC, outbox, failover  |
+-------------------------------------------------------------------+
          |                              |
          | morze-fs-client              | morze-cnode-client
          v                              v
+-------------------------+    +------------------------------------+
|  lfsnode  (LFS)         |    |  cnode  (Raft + KV + leases)       |
|  inodes, extents,       |    |  ClusterMap, manifest_ptr CAS,     |
|  reflink extent sharing |    |  shard-zero root ptr, host leases  |
+-------------------------+    +------------------------------------+
          |
          v
+-------------------------------------------------------------------+
|  snode  (extent store / replicated / EC / ULRC chunks)            |
+-------------------------------------------------------------------+
```

Through `lfsnode` and `cnode`, `dbnode` uses HRW placement, mixed
replication, erasure coding, and ULRC pools, automated repair, durable
pending-GC tombstones, and `reflink` shard splits that share immutable SST
extents. Co-locating a table group inside one shard commits each transaction
with a single WAL append and no cross-node two-phase commit on the OLTP path.
Cross-shard propagation runs through an outbox with idempotency watermarks.

## 1. Inside `dbnode`

Server components inside `dbnode` use single-owner state with no `Mutex`,
`RwLock`, or `Condvar` in production code. `db/crates/dbnode/clippy.toml` and
`scripts/check-hygiene.sh` enforce this rule.

```text
    UDP (SO_REUSEPORT + cBPF steering, OP_MORZEDB_RPC = 0x40)
                              |
              +---------------+---------------+
              v                               v
  +-----------------------+       +-----------------------+
  | dbnode-lane-0         |       | dbnode-lane-N-1       |
  |  shinkansen session   |       |  shinkansen session   |
  |  1 laneio ring        |       |  1 laneio ring        |
  |  route snapshot (RO)  |       |  route snapshot (RO)  |
  |  shard cache + WAL    |       |  shard cache + WAL    |
  |  nonblocking LFS      |       |  nonblocking LFS      |
  |  metrics + log writer |       |  metrics + log writer |
  +-----------+-----------+       +-----------+-----------+
              ^                               ^
              |  N x N reactor::LaneMesh      |
              +----> + reactor::WakeDoorbell <+
              |  (RPC steer, DDL coord, drain)|
              |                               |
     reactor::WakeChannel            reactor::WakeChannel
              |                      + route snapshot broadcast
              v                               ^
  +-------------------------------------------------------+
  | dbnode-bg  (single owner, no locks)                   |
  |  - shard-zero metadata + LFS shard storage            |
  |  - cold open + WAL replay, L0 flush + MDMF/MDFP CAS   |
  |  - compaction + WAL trim, reflink splits              |
  |  - deferred unlink GC, exact-once outbox drainer      |
  |  - dead-lease failover watchdog                       |
  +------+--------------------+---------------------------+
         ^                    |
         | bounded channel    | LFS / cnode RPC
         |                    v
  +------+--------+    +----------------------------------+
  | control plane |    | Lease threads (private cnode     |
  |               |    | connections; atomic status)      |
  +---------------+    +----------------------------------+

  Off-lane observability:
   morze-log-writer (lock-free dump queue)
   HTTP metrics server (/healthz, /readyz, /metrics, /debug/*)
```

## 2. Components and Invariants

### Shared-Nothing Lane Reactor

Defined in `db/crates/dbnode/src/server/lane_loop.rs`. Each
`dbnode-lane-<i>` thread exclusively owns one `laneio` ring, its
`shinkansen` UDP session, its open-shard cache, and a read-only route
snapshot updated via `reactor::lane_broadcast` without acquiring locks. Lanes
wake on `reactor::WakeDoorbell` (an `eventfd` paired with a Dekker flag) and
fail closed if synchronous SST I/O is attempted on a real LFS lane.
`scripts/check-dbnode-syscalls.sh` verifies that no blocking syscalls run on
attached lane threads.

### Cross-Lane Steering Mesh

Lanes steer incoming RPCs, DDL coordination messages, and drain requests to
owning lanes over `reactor::LaneMesh` paired with `reactor::WakeDoorbell`.
This avoids locks and multi-millisecond `io_uring::wait` timeouts.

### Nonblocking LFS Bridge

Defined in `db/crates/dbnode/src/lane_fs.rs`. Hot-path SST range reads and
`MDBC` v2 WAL appends execute as stackful fibers sharing the lane's `laneio`
ring. No synchronous disk or database calls execute on lane threads.

### Single-Owner Background Worker (`dbnode-bg`)

Defined in `db/crates/dbnode/src/server/bg_worker.rs`. `dbnode-bg`
exclusively owns shard-zero state and LFS storage handles. It communicates
with lanes through `reactor::WakeChannel` and `reactor::lane_broadcast`, and
with control-plane callers through a bounded channel. `dbnode-bg` handles:

- Cold-start bootstrap (see Section 3).
- Cold shard opens, `ddl_history` replay, and `MDBC` v2 WAL replay.
- Memtable flushes to L0 SSTables, `MDMF` writes, and fenced `MDFP` CAS.
- Automatic compaction and WAL trimming (`seg_seq < flushed_wal_seg`).
- Deferred manifest and SST deletion, honoring
  `/morzedb/<tenant>/shard0/temp_pins.bin`. Persistence failures increment
  `temp_pin_persist_errors`.
- Cross-shard outbox forwarding with idempotency watermarks.
- Dead-lease failover watching (see Lease Threads and Failover Watchdog).
- Route snapshot broadcasts and `AdvanceDdlSeq` notifications to all lanes.

### Multi-Lane DDL

DDL coordinates across all lanes owning active shards of the target table
group. The coordinator acquires a bounded-TTL lock (default `5000 ms`),
appends WAL barrier frames, and drives prepare, commit, and abort steps.

After commit, `dbnode-bg` writes a `DdlHistoryRecord` to `ShardZero` via
fenced `MDR2` compare-and-swap. It registers any new table group in the same
snapshot and broadcasts `AdvanceDdlSeq` so all lanes update
`catalog.last_applied_ddl_seq`. On cold open or failover, unseen entries
(`seq > catalog.last_applied_ddl_seq`) replay idempotently before WAL replay.
Unflushed DDL therefore survives `SIGKILL`.

### Reflink-Based Shard Splits

To split a shard, `dbnode-bg` allocates child shard IDs and clones immutable
SST files and manifests into left and right children using LFS `reflink` with
key-range clamping. Bulk SST data is not copied. Both children commit to
shard-zero metadata with an incremented `route_epoch`, followed by a route
snapshot broadcast.

Child shards inherit the parent's `owner_node_id` and `owner_lane`. Splits
support single-table `INTEGER PRIMARY KEY` range shards only. Secondary
indexes, implicit auto-indexes (`INT PRIMARY KEY` or `UNIQUE`), interleaved
tables, and hash-sharded table groups fail closed.

### Lease Threads and Failover Watchdog

Host-lease and shard-zero-lease renewal each run on a dedicated thread with a
private `cnode` connection. Each thread publishes atomic lease status read in
`O(1)` time by lanes and `dbnode-bg`.

When `failover_poll_ms > 0` (default `1000`), `dbnode-bg` polls `cnode` host
leases and acquires the shard-zero leader lease. For each shard owned by an
expired host, it seals every WAL segment via `OP_LFS_SEAL_FILE`. A shard whose
WAL listing or seal fails is skipped while other dead shards proceed. After
sealing, `dbnode-bg` re-checks its own host lease, reassigns the sealed
shards with an incremented `route_epoch`, persists a new `MDS0` snapshot via
fenced `MDR2` CAS, and broadcasts the route snapshot.

Nodes reload shard-zero metadata and evict shards they no longer own. If a
node's own host lease expires permanently, `Health` reports `"lease_lost"`
and `dbnode` exits cleanly.

## 3. Distributed Multi-Node Cluster

```text
                Clients / morzedb-cli / morzedb-bench
                  (SyncRoutes cache + redirect retry)
                     |                         |
                     v                         v
          +------------------+      +------------------+
          | dbnode-1         |      | dbnode-2         |
          |  lanes 0..N-1    |      |  lanes 0..N-1    |
          |  shard A (owner) |      |  shard B (owner) |
          +---------+--------+      +---------+--------+
                    |                         |
        +-----------+-------------------------+-----------+
        |                         |                       |
        v                         v                       v
  +-----------+             +-----------+           +-----------+
  | cnode     |             | lfsnode   |           | snode     |
  | Raft KV + |             | inodes,   |           | replicated|
  | leases +  |             | reflinks, |           | / EC /    |
  | MDR2/MDFP |             | SEAL_FILE |           | ULRC      |
  +-----------+             +-----------+           +-----------+
```

### Ownership and Routing

`morzedb` uses active-passive shared-storage ownership per shard. Each active
shard has one owning `dbnode` and one owning lane at a time. Multiple
`dbnode` processes serve disjoint shards concurrently against shared LFS
storage. Clients cache `ShardZero` route snapshots via `SyncRoutes` and follow
`NotOwner` and `StaleEpoch` redirects on ownership changes.

### Cold-Start Bootstrap

When `bootstrap_default_shard = true` (default) and `ShardZero` is empty, the
`ShardZero` leader registers table group `"default"` and creates shard `1`.
Followers reload the persisted snapshot instead of allocating duplicate IDs.

### Nonblocking Fiber Execution

Read RPCs (`Query`, `ScanRange`, `SkipScanPrefixes`) and mutating DML RPCs
(`Exec`, `ExecBatch`, `TxStep`) run as cooperative stackful fibers on
`LaneLfsBridge`. Cold SSTable reads suspend on `StepResult::IO` without
blocking lane reactor threads.

### Current Distributed Boundaries

- Single active owner per shard. There are no per-shard Raft follower
  replicas or follower reads.
- No `MoveShard`, `MergeShard`, or background rebalancer yet. Adding a node
  does not migrate existing shards onto it.
- Splits stay pinned to the parent node and lane (see Reflink-Based Shard
  Splits).
- Failover assigns dead shards to the `ShardZero` leader rather than
  spreading them across multiple survivors.
- DDL on a table group with active shards on two or more nodes fails closed
  with `NotOwner`.
- Clients require seed `dbnode` addresses until `cnode` `lease_list`
  discovery is wired.

## 4. Session-Level Authentication

Authentication runs once during `shinkansen` `Frame::Hello` session setup and
caches a `Copy` capability bitmask for the peer session. Data-plane RPCs check
authorization in `O(1)` time using integer bitmask checks, with no
per-operation credential parsing or heap allocation.

## See Also

[README.md](README.md), [storage-format.md](storage-format.md),
[sql.md](sql.md), [operations.md](operations.md).
