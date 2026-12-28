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

## Key Components

- **Shared-nothing lane reactor (`db/crates/dbnode/src/server/lane_loop.rs`)**:
  Each `dbnode-lane-{i}` thread owns its `io_uring` ring, `shinkansen` UDP
  session, `LaneState`, `OpenShardCache` (with `UnsafeCell`-backed
  `LaneRowEngine`), and `WakeDoorbell` eventfd. Zero mutexes sit on the
  hot path.
- **Cross-lane steering mesh**: Lanes communicate via an `N x N` grid of
  lock-free `rtrb` SPSC rings paired with eventfd doorbells so any lane can
  steer an incoming RPC to the shard's owning lane without locks.
- **`LaneLfsBridge` (`db/crates/dbnode/src/lane_fs.rs`)**: Single-threaded
  cooperative bridge over `morze_fs_client::FiberFsReactor`. Hot-path SST
  range reads and `MDBC` v2 WAL appends run as stackful fibers sharing the
  lane's `laneio::Ring` with no synchronous disk or DB calls on the lane
  thread.
- **Background worker (`db/crates/dbnode/src/server/bg_worker.rs`)**:
  `dbnode-bg` owns all blocking control-plane and storage work via
  `LfsFsBackend`:
  - Cold shard open and WAL replay.
  - Memtable L0 SST flush + immutable manifest write + fenced `cnode` CAS.
  - Compaction and WAL segment trimming (`seg_seq < flushed_wal_seg`).
  - `DeferredUnlinkQueue` grace-windowed cleanup with exponential backoff.
  - `OutboxDrainer` exact-once cross-shard delivery.
  - Autonomous dead-lease failover watchdog (default `failover_poll_ms = 1000`).
- **Multi-lane DDL**: `Ddl` statements coordinate across all lanes owning
  active shards of the target table group using a bounded-TTL prepared DDL
  lock (`DEFAULT_DDL_LOCK_TTL_MS = 5000`), WAL barrier frames, and
  prepare/commit/abort coordination.
- **Zero-copy `lfs.reflink` shard splits**: Splitting a shard clones its
  immutable SST files and manifest metadata into left and right children via
  LFS `reflink` with key-range clamping (`clamp_low`, `clamp_high`),
  registers both children in `ShardZero` under a new `route_epoch`, and
  avoids copying bulk SST data.
- **Failover watchdog**: When enabled (`failover_poll_ms > 0`), `dbnode-bg`
  polls `cnode` host leases, holds the `ShardZero` leader lease, reassigns
  shards belonging to expired hosts to live owners with bumped `route_epoch`,
  and persists a new `ShardZero` snapshot via fenced CAS.

## Session-Level Auth

Authentication runs once at `shinkansen` `Frame::Hello` / session setup and
caches a `Copy` capability bitmask per peer session. Every data-plane RPC
checks authorization in `O(1)` time with zero per-op credential parsing or
heap allocations.
