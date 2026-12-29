# Low-Level Filesystem Metadata Server (`lfsnode`)

`lfsnode` is the thread-per-core, non-blocking distributed filesystem metadata
shard server. Each shard owns a subtree of the namespace backed by a
replicated write-ahead log (WAL) and an LSM metadata store stored in `snode`
chunks, coordinated by `cnode` leases and shard-table transactions.

For client-side usage and wire operations, see
[../guides/lfs-client.md](../guides/lfs-client.md).

## 1. Role & Guarantees

- **Shared-nothing lane reactors:** `lfsnode` spawns `N` lane threads
  (`lfsnode-lane-<i>`), each running a non-blocking event loop over a single
  `Arc<laneio::Ring>` with zero locks on the hot path.
- **Deterministic shard ownership:** each active shard belongs to exactly one
  lane on its lease-holding node: `lane = shard_id % num_lanes`.
- **Durable metadata mutations:** mutating operations append to the shard's
  WAL via `AsyncSnodeClient` group commit before acknowledging callers; LSM
  checkpoints compact cold state into SSTables in `snode`.
- **At-most-once mutation retries:** each lane keeps a bounded FIFO
  idempotency cache keyed by `(shard_id, client_id, request_id)` (falling back
  to `peer_key` when `client_id == 0`). Transient replies (`CODE_NOT_OWNER`,
  `CODE_OVERLOADED`, `CODE_FS_ERR`) are never cached.
- **Fenced failover:** `cnode` leases with monotonic `lease_epoch` values
  prevent split-brain ownership during network partitions or crashes.

## 2. Design Rationale (Why This, Not X)

| Decision | Why chosen | Why not the obvious alternative |
| --- | --- | --- |
| Append-only extents + single-shard atomic rename | Keeps the hot path lock-free, avoids read/append races, and makes crash recovery and re-encoding simple. | Full distributed POSIX byte-range locking and cross-directory semantics add high coordination latency for cloud/analytics workloads. |
| Single-owner shard subtrees without cross-shard 2PC | Normal metadata ops hit one lane on one node with one WAL group commit; hot subtrees scale by splitting. | Cross-shard 2PC introduces blocking locks, coordinator failure windows, and tail-latency spikes across normal creates/renames. |
| Per-shard async fibers on the lane's `io_uring` ring | Slow cold opens, SST reads, checkpoints, and split/merge admin ops yield without stalling sibling shards on the same lane. | Blocking the lane thread freezes every other shard mapped to that core; spawning a thread pool reintroduces mutexes around shard state. |

## 3. How It Works

```text
                      +------------------------------+
  Client RPCs ------->| shinkansen Session           |
                      | (BatchIoUring on lane ring)  |
                      +--------------+---------------+
                                     |
              wrong lane             | owner lane (shard_id % N)
          +--------------------------v---------------------------+
          |   N x N lock-free rtrb SPSC forwarding mesh          |
          +--------------------------+---------------------------+
                                     v
          +------------------------------------------------------+
          |  Lane i Reactor (lfsnode-lane-i, 1 Arc<laneio::Ring>) |
          |   - Fast path: RAM/LSM hit + async WAL group commit  |
          |   - Slow path: per-shard fiber (cold open, SST read, |
          |                WAL rollover, flush, split/merge)     |
          |   - Shared ring: AsyncCnodeClient + AsyncSnodeClient |
          |   - WakeDoorbell (eventfd + Dekker sleeping flag)    |
          +--------------------------+---------------------------+
                                     ^
                                     | ControlEvent (LeaseRenewed / LeaseLost)
          +--------------------------+---------------------------+
          |  Background Control Thread                           |
          |   - Node registration & prioritized lease renewal    |
          |   - Optional follow_shards warm standby polling      |
          |   - Background LSM compaction                        |
          +------------------------------------------------------+
```

### Shared-Nothing Ring & Wakeup Doorbell

Each lane binds inbound RPCs (`BatchIoUring::bind_on_ring`), `cnode`
coordination (`AsyncCnodeClient::on_ring`), and `snode` storage
(`AsyncSnodeClient::from_map_on_ring`) onto the same `Arc<laneio::Ring>`.
Anchor auth tokens propagate into the `shinkansen` session handshake.

When a sibling lane pushes a forwarded request over the `rtrb` mesh or the
control thread delivers a `ControlEvent`, it rings the target lane's
`WakeDoorbell` (`eventfd` paired with a Dekker `sleeping` flag). Parked lanes
wake immediately with no `thread::sleep` or multi-millisecond poll stall.

### Per-Shard Fibers

Slow or multi-step operations never block the lane reactor loop. When a shard
needs a cold open/promotion, a cold LSM SST read, a WAL segment rollover, a
memtable flush/checkpoint, or an admin command (`Checkpoint`, `SplitSubtree`,
`PrepareMerge`, `CompleteMerge`, `AbortMerge`), ownership of `Box<LsmShard>`
moves temporarily into a fiber driven by `AsyncCnodeClient` and
`AsyncSnodeClient` on the lane's ring.

While a shard's fiber is active, additional requests for that shard wait in a
bounded per-shard queue (returning `CODE_OVERLOADED` if full). All other
shards assigned to the same lane continue running at full speed.

### WAL + LSM Durability

With `use_lsm` enabled (the default), hot updates land in the shard's memtable
and append asynchronously to the shard's WAL in `snode`. Once the WAL offset
passes `wal_checkpoint_bytes`, the lane schedules a checkpoint fiber to flush
cold SSTables and advance the durable manifest before truncating old WAL
segments.

## 4. Data/Control Flow & Failure Modes

### Shard Split & Merge Lifecycle

Coordinator records store `ShardState` (`proto/lfsnode/src/model.rs`):

```text
  Active --(SplitSubtree)--> Splitting --> Active (parent + new child shard)
    |
    +--(PrepareMerge)--> Merging (frozen=true) --(CompleteMerge)--> Dissolved
                            |
                            +--(AbortMerge / expired deadline)--> Active
```

- While a shard is in `Merging`, its in-memory `frozen` flag rejects new
  mutations with `CODE_NOT_OWNER`.
- `OP_LFS_ABORT_MERGE` rolls a `Merging` shard back to `Active` and clears
  `frozen`. Reopening a shard whose merge deadline has expired auto-aborts
  only after a fenced coordinator CAS succeeds.

### Lease Renewal, Epoch Reload & Checkpoint Errors

- **Prioritized lease renewal:** the control thread renews owned leases ahead
  of optional `follow_shards` standby polling and retries transient errors
  across `cnode` leader elections. It emits `LeaseLost` only when `cnode`
  confirms another owner or monotonic time reaches
  `lease_expires_at - safety_margin`.
- **Epoch-change reload:** when `LeaseRenewed` arrives with a newer
  `lease_epoch`, the lane evicts stale in-memory state and clears `frozen` so
  the shard reloads cleanly from its durable manifest and WAL.
- **Fail-safe checkpoint errors:** non-`StaleLease` checkpoint errors
  increment `checkpoint_errors`, emit a structured warning via `LaneLogger`,
  and never truncate the WAL.

## 5. Operator & Verification Notes

`lfsnode` emits lock-free per-lane counters via `MetricsServer` on
`OffLaneRuntime` (with bearer auth on `/debug/*` when an anchor token is
configured) and logs via `LoggerSystem` / `LaneLogger` with zero `eprintln!`
calls on lane threads. It uses `signal-hook` for clean `SIGINT`/`SIGTERM`
shutdown and exits with code `2` on CLI usage errors.

Example commands:

```bash
# Start a 4-lane lfsnode following warm standbys and auto-splitting hot dirs
lfsnode --id 1 --bind 127.0.0.1:8101 \
  --cnode-anchor ./anchor.json --lanes 4 --lease-ttl-ms 10000 \
  --follow --auto-split --metrics-bind 127.0.0.1:9201

# Initialize and inspect the filesystem namespace
morze-ctl --cnode-anchor ./anchor.json fs init --meta-pool 1
morze-ctl --cnode-anchor ./anchor.json fs nodes
morze-ctl --cnode-anchor ./anchor.json fs shards
morze-ctl --cnode-anchor ./anchor.json fs ls /

# Resume interrupted GC or run cluster fsck
morze-ctl --cnode-anchor ./anchor.json fs gc
morze-ctl --cnode-anchor ./anchor.json fs fsck

# Verify zero blocking syscalls on lfsnode-lane-* threads under strace
scripts/check-hotpath-syscalls.sh --lfsnode
```

Verification artifacts:

- `models/lfs_multilane/lfs_multilane.qnt` -- Quint model of multi-lane shard
  ownership, lease renewal/fencing, forwarding, and split/merge transitions.
- `models/lfsnode/subtree_split_merge.qnt` and
  `models/lfsnode/reflink_pending_gc.qnt` -- subtree split/merge and reflink
  pending-GC safety models.
- `lfsnode/tests/multilane_chaos.rs` -- end-to-end multi-lane forwarding,
  failover, hot-cache, and heat-tracker chaos tests.
