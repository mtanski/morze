# Low-Level Filesystem Metadata Server (`lfsnode`)

`lfsnode` is the thread-per-core, nonblocking distributed filesystem metadata
shard server. Each shard owns a namespace subtree backed by a replicated
write-ahead log (WAL) and an LSM metadata store placed in `snode` chunks, and
is coordinated by `cnode` leases and shard-table transactions.

## 1. Guarantees

`lfsnode` spawns `N` lane threads (`lfsnode-lane-<i>`). Each lane executes a
nonblocking event loop over a single `laneio` ring without acquiring locks on
the hot path. Every active shard belongs to exactly one lane on the node that
holds its lease, given by `lane = shard_id % num_lanes`. Assigning each shard
subtree to a single owner avoids cross-shard two-phase commit on normal
metadata operations; heavily loaded subtrees scale by splitting.

Metadata mutations are appended to the shard's WAL in `snode` via group commit
before acknowledging callers. LSM checkpoints periodically compact cold state
into SSTables stored in `snode`.

Each lane maintains a bounded FIFO idempotency cache keyed by
`(shard_id, client_id, request_id)` (falling back to the peer key when
`client_id == 0`), providing at-most-once mutation retries within the cache
window. Transient replies (`CODE_NOT_OWNER`, `CODE_OVERLOADED`, and
`CODE_FS_ERR`) are never cached.

`cnode` leases with monotonic `lease_epoch` values fence ownership across
network partitions and process crashes.

## 2. Execution Model

```text
                      +------------------------------+
  Client RPCs ------->| shinkansen session           |
                      | (io_uring on lane ring)      |
                      +--------------+---------------+
                                     |
              wrong lane             | owner lane (shard_id % N)
          +--------------------------v---------------------------+
          |        N x N reactor::LaneMesh forwarding            |
          +--------------------------+---------------------------+
                                     v
          +------------------------------------------------------+
          |  Lane i reactor (lfsnode-lane-i, 1 laneio ring)      |
          |   - Fast path: RAM/LSM hit + async WAL group commit  |
          |   - Slow path: per-shard fiber (cold open, SST read, |
          |                WAL rollover, flush, split/merge)     |
          |   - Shared ring: cnode + snode async clients         |
          |   - reactor::WakeDoorbell (eventfd + Dekker flag)    |
          +--------------------------+---------------------------+
                                     ^
                                     | reactor::WakeChannel (lease events)
          +--------------------------+---------------------------+
          |  Background control thread                           |
          |   - Node registration & prioritized lease renewal    |
          |   - Optional follow_shards warm standby polling      |
          |   - Background LSM compaction                        |
          +------------------------------------------------------+
```

Each lane binds inbound `shinkansen` RPCs, `cnode` coordination traffic, and
`snode` storage I/O onto the same `laneio` ring. Anchor authentication tokens
propagate into the `shinkansen` session handshake. Cross-lane forwards use
`reactor::LaneMesh`, and control-thread lease events use `reactor::WakeChannel`;
both are paired with `reactor::WakeDoorbell` so parked lanes wake immediately
without waiting on multi-millisecond polling timeouts.

Cold opens and promotions, cold SST reads, WAL segment rollovers, memtable
flushes and checkpoints, and split or merge administrative commands move shard
ownership into a per-shard fiber driven on the lane's `io_uring` ring. Running
slow multi-step work in fibers avoids blocking sibling shards and requires no
thread-pool mutexes. While a shard fiber is active, additional requests for that
shard wait in a bounded per-shard queue (returning `CODE_OVERLOADED` if the
queue is full); sibling shards continue executing.

With `use_lsm` enabled (the default), hot updates land in the memtable and
append asynchronously to the shard's WAL in `snode`. When the WAL offset
exceeds `wal_checkpoint_bytes`, a checkpoint fiber flushes cold SSTables and
advances the durable manifest before truncating old WAL segments.

## 3. Lifecycle and Failure Modes

### Shard Split and Merge

```text
  Active --(SplitSubtree)--> Splitting --> Active (parent + new child shard)
    |
    +--(PrepareMerge)--> Merging (frozen=true) --(CompleteMerge)--> Dissolved
                            |
                            +--(AbortMerge / expired deadline)--> Active
```

While a shard is in `Merging`, its in-memory `frozen` flag rejects new
mutations with `CODE_NOT_OWNER`. `OP_LFS_ABORT_MERGE` rolls a `Merging` shard
back to `Active` and clears `frozen`. Reopening a shard whose merge deadline
has expired aborts the merge automatically only after a fenced coordinator CAS
succeeds.

### Lease Renewal, Epoch Reload, and Checkpoint Errors

The background control thread renews owned leases ahead of optional
warm-standby polling and retries transient errors across `cnode` leader
elections. Lease loss is emitted only when `cnode` confirms another owner or
monotonic time reaches `lease_expires_at - safety_margin`.

When a lease renewal arrives with a newer `lease_epoch`, the lane evicts stale
in-memory state and clears `frozen` so the shard reloads from its durable
manifest and WAL.

Non-stale-lease checkpoint errors increment `checkpoint_errors` and emit a
structured warning. The WAL is not truncated after a failed checkpoint.

## 4. Operator Commands and Verification

`lfsnode` exports lock-free per-lane counters over an off-lane HTTP metrics
server, gating `/debug/*` with bearer authentication when an anchor token is
configured, and emits structured logs without calling `eprintln!` on lane
threads. It traps `SIGINT` and `SIGTERM` for orderly shutdown and exits with
status `2` on command-line usage errors.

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

# Verify no blocking system calls on lfsnode-lane-* threads under strace
scripts/check-hotpath-syscalls.sh --lfsnode
```

The following verification artifacts cover `lfsnode`:

- `models/lfs_multilane/lfs_multilane.qnt` -- multi-lane shard ownership,
  lease renewal and fencing, forwarding, and split/merge transitions.
- `models/lfsnode/subtree_split_merge.qnt` and
  `models/lfsnode/reflink_pending_gc.qnt` -- subtree split/merge and reflink
  pending-GC safety.
- `lfsnode/tests/multilane_chaos.rs` -- end-to-end multi-lane forwarding,
  failover, hot-cache, and heat-tracker chaos tests.

## See Also

- [../guides/lfs-client.md](../guides/lfs-client.md) -- client usage and wire
  operations
- [cnode.md](cnode.md) -- lease and shard-table coordination
- [multi-lane-storage.md](multi-lane-storage.md) -- chunk storage daemon
