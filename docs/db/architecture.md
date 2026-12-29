# morzedb Architecture

`morzedb` uses a strict layered storage stack with zero direct raw-block or
`snode` client shortcuts inside `dbnode`, `morzedb-cli`, or `morzedb-bench`:

```text
+-------------------------------------------------------------------+
|  Applications / morzedb-cli / morzedb-bench                       |
|  (MorzeDbClient | FiberDbReactor | TokioDbClient)                 |
+-------------------------------------------------------------------+
                               |
                               | shinkansen UDP (OP_MORZEDB_RPC = 0x40)
                               v
+-------------------------------------------------------------------+
|  dbnode  (multi-lane shared-nothing SQL server)                   |
|    - dbnode-lane-0..N: io_uring + shinkansen + GenericFibers      |
|    - LaneLfsBridge: non-blocking SST reads + WAL appends          |
|    - dbnode-bg: off-lane flush, compaction, GC, outbox, failover  |
+-------------------------------------------------------------------+
          |                              |
          | morze-fs-client              | morze-cnode-client
          v                              v
+-------------------------+    +------------------------------------+
|  lfsnode  (LFS)         |    |  cnode  (Raft + KV + leases)       |
|  inodes, extents,       |    |  ClusterMap, manifest_ptr CAS,     |
|  zero-copy reflink      |    |  ShardZero root ptr, host leases   |
+-------------------------+    +------------------------------------+
          |
          v
+-------------------------------------------------------------------+
|  snode  (ExtentFs / replicated / EC / ULRC chunks)                |
+-------------------------------------------------------------------+
```

## Inside `dbnode`

Every server component inside `dbnode` is single-owner and lock-free (zero
`Mutex`, `RwLock`, or `Condvar` in production code, enforced by
`db/crates/dbnode/clippy.toml` and `scripts/check-hygiene.sh`):

```text
    UDP (SO_REUSEPORT + cBPF steering, OP_MORZEDB_RPC = 0x40)
                              |
              +---------------+---------------+
              v                               v
  +-----------------------+       +-----------------------+
  | dbnode-lane-0         |       | dbnode-lane-N-1       |
  |  shinkansen Session   |       |  shinkansen Session   |
  |  IncomingQueue        |       |  IncomingQueue        |
  |  (reactor::LaneQueue) |       |  (reactor::LaneQueue) |
  |                       |       |                       |
  |  Arc<laneio::Ring>    |       |  Arc<laneio::Ring>    |
  |  ArmedDoorbell        |       |  ArmedDoorbell        |
  |  BroadcastReceiver    |       |  BroadcastReceiver    |
  |   <Arc<RouteSnapshot>>|       |   <Arc<RouteSnapshot>>|
  |                       |       |                       |
  |  OpenShardCache       |       |  OpenShardCache       |
  |   Turso Database      |       |   Turso Database      |
  |   LaneRowEngine       |       |   LaneRowEngine       |
  |   LsmEngine, Catalog  |       |   LsmEngine, Catalog  |
  |   TxTable, LaneWalSink|       |   TxTable, LaneWalSink|
  |                       |       |                       |
  |  LaneLfsBridge        |       |  LaneLfsBridge        |
  |   FiberFsReactor      |       |   FiberFsReactor      |
  |   AsyncOnlySstStore   |       |   AsyncOnlySstStore   |
  |                       |       |                       |
  |  LaneMetricsWriter    |       |  LaneMetricsWriter    |
  |  LaneLogger           |       |  LaneLogger           |
  +-----------+-----------+       +-----------+-----------+
              ^                               ^
              |  N x N reactor::LaneMeshHandle<LaneMsg>
              +------->  + WakeDoorbell  <----+
              |  (RPC steer, DDL coord, cluster Drain)
              |                               |
     WakeSender<BgJob>               WakeSender<ServerBgResp>
     WakeSender<BgOffloadReq>        WakeSender<LaneControl>
              |                      BroadcastSender<Arc<RouteSnapshot>>
              v                               ^
  +-------------------------------------------------------+
  | dbnode-bg  (single owner, zero locks)                 |
  |  - ShardZero (&mut)   - LfsShardStorage (&mut)        |
  |  - LfsFsBackend (LaneCell<FsClient + CnodeClient>)    |
  |  - cold open + WAL replay, L0 flush + MDMF/MDFP CAS   |
  |  - compaction + WAL trim, reflink splits              |
  |  - DeferredUnlinkQueue GC, OutboxDrainer              |
  |  - dead-lease failover watchdog                       |
  +------+--------------------+---------------------------+
         ^                    |
         | SyncSender         | LFS / cnode RPC
         | <BgExternalCmd>    v
  +------+--------+    +----------------------------------+
  | DbnodeServer  |    | Lease threads (private           |
  | control plane |    | CnodeLeaseBackend each)          |
  | + unpark()    |    |  - HostLeaseManager ->LeaseStatus|
  +---------------+    |  - Shard0LeaseManager (if leader)|
                       +----------------------------------+

  Off-lane observability:
   morze-log-writer (sole FlightRecorder owner, lock-free DumpQueue)
   MetricsServer    (/healthz, /readyz, /metrics, /debug/*)
```

## 1. Design Rationale (Why This and Not X)

- **Why build on `lfsnode` + `cnode` instead of directly on `snode`?**
  Layering on LFS lets `dbnode` inherit HRW placement, mixed replication /
  EC / ULRC pools, background repair, durable pending-GC tombstones, and
  zero-copy `reflink` shard splits instead of re-implementing chunk lifecycle
  and repair logic inside the SQL engine.
- **Why single-shard ACID first instead of global 2PC on every write?**
  Co-locating a table group's related rows inside a shard gives low-latency,
  single-WAL-commit transactions (`Exec`, `ExecBatch`, `TxHandle`) without
  paying cross-node prepare/commit round-trips on the OLTP hot path.
  Cross-shard propagation uses an outbox (`OutboxDrainer`) with exact-once
  idempotency, keeping single-shard writes fast while preserving clean room
  for future distributed transactions.
- **Why shared-nothing lane reactors + single-owner `dbnode-bg` instead of locks?**
  Each `dbnode-lane-{i}` thread owns its `io_uring` ring, `OpenShardCache`,
  and `shinkansen` sessions, while `dbnode-bg` exclusively owns `ShardZero`,
  `LfsShardStorage`, and `LfsFsBackend`. Lanes read immutable
  `Arc<RouteSnapshot>` broadcasts with zero locks or atomics on the hot path,
  and `scripts/check-dbnode-syscalls.sh` verifies zero blocking syscalls on
  attached lane threads.

## 2. Key Components

### Shared-Nothing Lane Reactor

Implemented in `db/crates/dbnode/src/server/lane_loop.rs`. Each
`dbnode-lane-{i}` thread owns:

- Its `io_uring` ring (`laneio::Ring`) and `shinkansen` UDP session.
- `IncomingQueue` and `LaneWalSink` backed by `reactor::LaneQueue`.
- `OpenShardCache` (with `LaneRowEngine`, `LsmEngine`, `Catalog`, `TxTable`).
- A `BroadcastReceiver<Arc<RouteSnapshot>>` refreshed lock-free via
  `reactor::lane_broadcast`.
- An `ArmedDoorbell` wrapping `reactor::WakeDoorbell` (`eventfd` + Dekker
  sleeping flag).
- Zero mutexes, `RwLock`s, or synchronous backend handles on real LFS lanes
  (`AsyncOnlySstStore` fails closed if synchronous SST I/O is attempted).

### Cross-Lane Steering Mesh

Lanes communicate via `reactor::LaneMeshHandle<LaneMsg>` (`N x N` lock-free
SPSC rings paired with `WakeDoorbell`s) so any lane can steer an incoming RPC
or DDL/drain coordination message to the shard's owning lane without locks or
multi-millisecond `io_uring::wait` timeouts.

### `LaneLfsBridge`

Implemented in `db/crates/dbnode/src/lane_fs.rs`. `LaneLfsBridge` is a
single-threaded cooperative bridge over `morze_fs_client::FiberFsReactor`:

- Hot-path SST range reads and `MDBC` v2 WAL appends execute as stackful
  fibers sharing the lane's `laneio::Ring`.
- No synchronous disk or database calls run on any lane reactor thread.

### Background Worker (`dbnode-bg`)

Implemented in `db/crates/dbnode/src/server/bg_worker.rs`. `dbnode-bg` is the
sole owner of `ShardZero`, `LfsShardStorage`, and `LfsFsBackend`
(`reactor::LaneCell<FsClient + CnodeClient>`), connected to lanes via
`reactor::wake_channel` and `reactor::lane_broadcast`, and to `DbnodeServer`
control-plane callers via a bounded `mpsc::sync_channel` + `thread::unpark()`.
It runs:

- Cold shard open and `MDBC` v2 WAL replay.
- Memtable L0 SST flush, immutable `MDMF` manifest write, and fenced `cnode`
  CAS (`MDFP`).
- Compaction and WAL segment trimming (`seg_seq < flushed_wal_seg`).
- `DeferredUnlinkQueue` grace-windowed cleanup with exponential backoff.
- `OutboxDrainer` exact-once cross-shard delivery.
- Autonomous dead-lease failover watchdog (default `failover_poll_ms = 1000`).
- Publishing a fresh `Arc<RouteSnapshot>` to all lanes after every `ShardZero`
  mutation or reload.

### Multi-Lane DDL

`Ddl` statements coordinate across all lanes owning active shards of the target
table group using a bounded-TTL prepared DDL lock
(`DEFAULT_DDL_LOCK_TTL_MS = 5000`), WAL barrier frames (`FLAG_DDL_BARRIER`),
and prepare/commit/abort coordination. New table groups are registered and
persisted on `dbnode-bg` only after commit succeeds (no speculative
`ShardZero` mutation or rollback on lanes).

### Zero-Copy `lfs.reflink` Shard Splits

Splitting a shard allocates child IDs on `dbnode-bg`, clones immutable SST
files and manifest metadata into left and right children via LFS `reflink`
with key-range clamping (`clamp_low`, `clamp_high`), persists both children in
`ShardZero` under a bumped `route_epoch`, broadcasts the updated
`Arc<RouteSnapshot>`, and avoids copying bulk SST data.

### Independent Lease Threads & Failover Watchdog

`HostLeaseManager` and `Shard0LeaseManager` each own a private
`CnodeLeaseBackend` on their dedicated renewal thread (publishing lock-free
atomic `LeaseStatus` checked O(1) by lanes and `dbnode-bg`). When enabled
(`failover_poll_ms > 0`), `dbnode-bg` polls `cnode` host leases, holds the
`ShardZero` leader lease, reassigns shards belonging to expired hosts to live
owners with bumped `route_epoch`, persists a new `ShardZero` snapshot (`MDS0`)
via fenced CAS (`MDR2`), and broadcasts the new `Arc<RouteSnapshot>`.

## 3. Session-Level Auth

Authentication runs once at `shinkansen` `Frame::Hello` / session setup and
caches a `Copy` capability bitmask per peer session. Every data-plane RPC
checks authorization in `O(1)` time with zero per-op credential parsing or
heap allocations.
