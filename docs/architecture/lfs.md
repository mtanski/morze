# Low-Level Filesystem Metadata Server (`lfsnode`)

`lfsnode` is the thread-per-core, non-blocking distributed filesystem metadata
shard server. Each shard owns a subtree of the filesystem namespace backed by a
replicated write-ahead log (WAL) and an LSM metadata store stored in `snode`
chunks, coordinated by `cnode` leases and shard-table transactions.

## Lane Reactor Architecture

Each lane thread (`lfsnode-lane-<i>`) runs a shared-nothing event loop over a
single `Arc<laneio::Ring>` with zero locks on the hot path:

- **Inbound RPCs:** `shinkansen::Session<BatchIoUring>` bound via
  `BatchIoUring::bind_on_ring` on the lane's ring. The anchor auth token is
  forwarded into session handshake authentication.
- **Outbound coordination:** `AsyncCnodeClient::on_ring` sharing the same ring.
- **Outbound storage:** `AsyncSnodeClient::from_map_on_ring` sharing the same
  ring for both WAL group-commit appends and cold LSM/checkpoint/admin I/O.
- **Wakeup doorbell:** An `eventfd` read SQE armed on the ring paired with a
  Dekker `sleeping` flag so sibling lanes and the control thread wake parked
  lanes immediately without polling delays or `thread::sleep`.
- **Cross-lane forwarding:** Shards are deterministically owned by
  `shard_id % num_lanes`. Requests arriving on another lane forward over an
  `N x N` lock-free `rtrb` SPSC mesh.

## Module Layout

- `lfsnode/src/server/mod.rs` - `LfsConfig`, `LfsHandle`, `LfsServer::spawn`,
  shared ring creation, auth token propagation, forwarding mesh, and control
  thread startup.
- `lfsnode/src/server/lane.rs` - `LaneState` reactor loop, inbound/outbound
  polling, direct WAL group-commit completion handling, cross-lane forwarding,
  and per-shard fiber scheduling.
- `lfsnode/src/server/fibers.rs` - `LfsFiberOp`, `LfsFiberOutcome`,
  `FiberCoordClient`, `FiberShardStore`, and `GenericFiber` tasks for shard
  open/promote, cold LSM reads, WAL rollover, LSM flush/checkpoint, and admin
  operations (`Checkpoint`, `SplitSubtree`, `PrepareMerge`, `CompleteMerge`,
  `AbortMerge`).
- `lfsnode/src/server/control.rs` - Background control thread handling node
  registration, prioritized lease renewal, optional `follow_shards` standby
  polling, and background LSM compaction, plus `WakeDoorbell`.
- `lfsnode/src/server/dedupe.rs` - Bounded per-lane FIFO idempotency cache
  keyed by `(shard_id, client_id, request_id)` (falling back to `peer_key` when
  `client_id == 0`). Transient replies (`CODE_NOT_OWNER`, `CODE_OVERLOADED`,
  `CODE_FS_ERR`) are never cached.
- `lfsnode/src/metrics.rs` - Lane-owned non-atomic `LaneMetricsWriter` counters
  flushed periodically with store-only `Ordering::Relaxed` writes, exposed via
  `MetricsServer` on `OffLaneRuntime` with bearer auth for `/debug/*` when an
  anchor token is configured.

## Per-Shard Fibers

Slow or multi-step operations never block the lane reactor thread. When a shard
requires cold open/promotion, a cold LSM SST read, WAL segment rollover,
memtable flush/checkpoint, or an admin RPC, ownership of `Box<LsmShard>` moves
into a `GenericFiber` driven by `AsyncCnodeClient` and `AsyncSnodeClient` on
the lane's ring. Additional requests for that shard queue in a bounded
per-shard queue while all other shards on the same lane continue running.

## Durability and Lease Correctness

- **Epoch-change reload:** On `LeaseRenewed` with a newer `lease_epoch`, the
  lane evicts stale in-memory shard state and clears `frozen` so the shard
  reloads from its durable manifest and WAL.
- **Checkpoint failure accounting:** Non-`StaleLease` checkpoint errors
  increment `checkpoint_errors`, emit a structured warning through
  `LaneLogger`, and never truncate the WAL.
- **Resilient lease renewal:** The control thread prioritizes lease renewals
  ahead of standby polling, retrying transient errors across election windows.
  `LeaseLost` is emitted only when `cnode` confirms another owner or monotonic
  time reaches `lease_expires_at - safety_margin`.
- **Merge abort:** `OP_LFS_ABORT_MERGE` rolls a `Merging` shard back to
  `Active` and clears `frozen`.

## Observability and CLI

`lfsnode` uses `LoggerSystem` and lock-free `LaneLogger` instances with zero
`eprintln!` calls inside lane reactor loops. It accepts consistent
`--cnode-anchor <path>` and `--cnode-peers <[id=]addr,...>` flags, reads
`MORZE_AUTH_TOKEN` when peers are passed directly, and exits with code `2` on
usage errors. Signal handling in `lfsnode/src/main.rs` uses `signal-hook`.

## Formal Model and Verification

- `models/lfs_multilane/lfs_multilane.qnt` - Quint model of multi-lane shard
  ownership, lease renewal/fencing, forwarding, and split/merge transitions.
- `lfsnode/tests/multilane_chaos.rs` - End-to-end multi-lane forwarding,
  failover, hot-cache, and heat-tracker tests.
- `scripts/check-hotpath-syscalls.sh --lfsnode` - Verifies under `strace` that
  zero synchronous `pread64`, `pwrite64`, `fsync`, `fdatasync`, `poll`,
  `ppoll`, or `recvfrom` syscalls occur on `lfsnode-lane-*` threads during
  steady-state metadata traffic.
