# Repair Node (`rnode`) Design

Status: implemented (Section 5 rate limiting planned)
Scope: stateless background repair daemon using `cnode` generic KV

## 1. Role and Stateless Autoscaling

`rnode` is the background repair daemon for morze. It detects degraded
placement groups (PGs) and individual chunks, prioritizes reconstruction
work by failure proximity and blast radius, and coordinates repair execution
across a horizontally scalable fleet of stateless workers.

`rnode` requires zero changes to `cnode`. All durable coordination state
lives in `cnode`'s generic KV namespace under four key prefixes:

| Key prefix | Value | Purpose |
| --- | --- | --- |
| `rnode/jobs/{job_id}` | `RepairJob` (packed Cap'n Proto) | Target, protection spec, surviving count, priority inputs, state |
| `rnode/prio/{inv_prio:05}/{job_id}` | empty | Ascending lexicographic priority index for `Pending` jobs |
| `rnode/leases/job/{job_id}` | `LeaseRecord` | Current owner worker ID, monotonic `lease_epoch`, expiry |
| `rnode/nodes/{worker_id}` | JSON heartbeat | Liveness, pool assignment, last heartbeat timestamp |

Because `rnode` workers hold no authoritative local state, operators can
scale the worker pool up or down at any time. Adding workers increases
aggregate reconstruction throughput; killing a worker causes its leases to
expire so surviving workers reclaim the jobs.

## 2. Repair Targets and Encoding Filtering

The repair queue tracks two granularities of degradation:

- `RepairTarget::Pg`: A whole placement group is degraded (for example,
  after a drive failure or node evacuation). Reconstructing a PG queries
  `snode` via `OP_POOL_LIST_PG` filtered by `(pg_id, Some(encoding_id))`,
  so mixed-encoding pools never probe unrelated shard headers or mix
  replicated, RS, and ULRC chunks in the same PG.
- `RepairTarget::Chunk`: A single `(pool_id, chunk_id)` is missing one or
  more shards (for example, detected by a background scrub checksum mismatch
  or a degraded read).

Both target kinds share the same `RepairJob` lifecycle and priority index so
that a critical single-chunk repair can preempt a normal PG backfill.

## 3. EC-Aware Failure-Proximity Prioritization

Jobs are ordered by `RepairPriority`, which captures how close a target is
to permanent data loss and how exposed it is to another failure:

1. `slack = surviving - min_recoverable` (ascending):
   - `slack == 0`: `CRITICAL` (any single additional failure loses data).
   - `slack == 1`: `HIGH` (two additional failures lose data).
   - `slack >= 2`: `NORMAL`.
   - `surviving < min_recoverable`: `Unrecoverable` (terminal; removed from
     `rnode/prio/` and never claimed by workers).
2. `hazard_drives = min_recoverable` (descending):
   Among jobs with the same `slack`, wider stripes are exposed to more
   independent drive failures. For example, `Ec(8, 2)` at `slack == 0`
   (`hazard_drives = 8`) preempts `Replicate(3, 2)` at `slack == 0`
   (`hazard_drives = 1`) because it carries 8x the drive failure exposure.
3. `domain_risk_bps` (descending):
   Basis-point score reflecting correlated failure-domain risk.
4. `is_meta_pool` (descending boolean boost):
   Metadata pools holding `lfsnode` WAL segments and checkpoints break ties
   ahead of user-data pools so namespace availability recovers first.
5. `age_inv` (older `created_at_ms` first):
   Deterministic FIFO tie-breaker within the same priority tier.

Each `Pending` job also maintains a monotonic inverted 16-bit bucket key
`rnode/prio/{inv_prio:05}/{job_id}` updated atomically alongside
`rnode/jobs/{job_id}`. When claiming, workers paginate `rnode/prio/` in
ascending key order via `kv_list_page` and stop as soon as they pass the
highest-urgency bucket containing a claimable job.

## 4. Scanner, Circuit Breaker, and Batched Transactions

On every daemon tick, `rnode` refreshes its `ClusterMap` from `cnode` and
fails closed (skips scanning and repairing) if the refresh fails so it never
acts on a stale map.

The PG scanner (`scan_cluster_map_for_degraded_pgs_with_limit`):

- Enforces the `max_out_fraction` circuit breaker (default `0.15`,
  configurable via `--max-out-fraction`): if
  `out_or_down_devices / total_devices > max_out_fraction`, auto-enqueue
  halts for that tick and increments `circuit_breaker_trips_total`.
- Validates every pool's `pg_count` is a non-zero power of two within
  `MAX_POOL_PG_COUNT`.
- Builds a reusable `PlacementIndex` and `PlacementScratch` per pool and
  scans every registered `(encoding_id, ProtectionSpec)` from
  `Pool::all_encoding_specs()`.
- Batches enqueue and GC `KvTxn` proposals at up to `32` jobs per
  `OP_PROPOSE` so payloads stay safely below the 65,507 B UDP frame limit.

## 5. Worker Loop and Recovery Semantics

A `RepairJob` moves through four states:

```text
Pending -> InProgress -> Completed
    \           \
     \           -> Pending (lease expired, requeued on retryable error)
      ------------> Unrecoverable (below min recoverable or divergent bytes)
```

1. **Discover and claim**: Check expired `InProgress` leases under
   `rnode/leases/job/`, then scan `rnode/prio/` in bounded pages. Acquire
   the job lease and execute a `KvTxn` fenced by `LeaseEpochEq` and
   `VersionEq` that transitions the job to `InProgress` and deletes its
   `rnode/prio/` entry. If the claim CAS fails or observes another owner,
   the worker always issues `ReleaseLease` immediately.
2. **Renew**: Call `LeaseRenewer::maybe_renew` in single-chunk repairs and
   inside every chunk, strip, and target loop iteration.
3. **Reconstruct and verify**:
   - **Replicated** (`worker/replicate.rs`): Reads candidate devices via
     `OP_POOL_GET_VER`, selects the max `(ver_epoch, ver_seq, len)` winner,
     and fails closed (`Unrecoverable`) if equal-version replicas disagree
     on bytes. Writes missing and stale replicas via `OP_POOL_PUT_VER` and
     verifies both version and bytes.
   - **Reed-Solomon** (`worker/ec.rs`): Reconstructs missing framed shards
     using `RsCodec` and verifies each restored shard.
   - **Uniform Cauchy LRC** (`worker/ulrc.rs`): Performs strip-streamed
     pure-XOR local repair reading only local-group siblings, falling back
     to global Cauchy RS only when two or more shards are missing in the
     same local group.
4. **Complete or quarantine**: Issue a fenced `KvTxn` to mark the job
   `Completed` or terminal `Unrecoverable` (deleting any `rnode/prio/` entry)
   and release the lease via `CnodeCommand::ReleaseLease`. Retryable
   failures transition the job back to `Pending`, re-insert its
   `rnode/prio/` entry, and release the lease.

## 6. Per-Device Rate Limiting (planned)

Not yet implemented in `rnode`. In the planned design, workers will track
per-device token buckets capped by each device's configured repair bandwidth
share and advertise active load via `rnode/nodes/{worker_id}`.

## 7. Zombie Fencing via `LeaseEpochEq`

If a worker pauses past its lease TTL, a second worker reclaims the job and
increments `lease_epoch` in `rnode/leases/job/{job_id}`. When the stalled
worker later attempts to complete, requeue, or quarantine the job, its
`KvTxn` fails deterministically on `LeaseEpochEq(old_epoch)` without
overwriting the new owner's state.
