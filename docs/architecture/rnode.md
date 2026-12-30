# Repair Node (`rnode`)

`rnode` is the stateless background repair daemon for `morze`. It detects
degraded placement groups (PGs) and individual chunks, ranks repair work by
failure proximity, and coordinates reconstruction across workers using `cnode`
KV state and leases. Running `rnode` as a separate daemon outside `lfsnode`
keeps namespace lanes free of rebuild I/O and covers all pools uniformly.

## 1. State Schema and Guarantees

All durable repair state is stored under five `cnode` KV prefixes using
existing Raft CAS and lease primitives, without requiring changes to the
`cnode` schema:

| Key prefix | Value | Purpose |
| --- | --- | --- |
| `rnode/jobs/{job_id}` | Cap'n Proto job record | Target, protection spec, surviving count, priority inputs, state |
| `rnode/prio/{inv_prio:05}/{job_id}` | empty | Ascending lexicographic priority index for `Pending` jobs |
| `rnode/leases/job/{job_id}` | Lease record | Owner worker ID, monotonic `lease_epoch`, expiry |
| `rnode/leases/worker/{worker_id}` | Lease record | Worker liveness lease acquired on heartbeat |
| `rnode/nodes/{worker_id}` | JSON heartbeat | Liveness, pool ID, last heartbeat timestamp (attached to worker lease) |

Workers hold no authoritative local state. Adding workers increases repair
throughput; terminating a worker lets its leases expire so surviving workers
reclaim its jobs.

`rnode` fails closed on unsafe conditions. It halts automatic enqueue when too
many devices are out or down, skips ticks if refreshing the cluster map fails,
refuses to overwrite divergent equal-version replicas, and quarantines
unrecoverable jobs instead of retrying them indefinitely.

## 2. Job Lifecycle and Prioritization

```text
  Scanner / report-corrupt
             |
             v
         +---------+  claim CAS (lease_epoch + version)      +------------+
         | Pending |---------------------------------------->| InProgress |
         +---------+<----------------------------------------+------------+
             |         lease expired / retryable error         |        |
             |                                                 |        |
             | surviving < min_recoverable                     |        |
             +----------------------+--------------------------+        |
                                    |                                   |
                                    v                                   v
                            +---------------+                    +-----------+
                            | Unrecoverable |                    | Completed |
                            +---------------+                    +-----------+
```

A job targets either an entire degraded PG (workers filter chunks by
`(pg_id, encoding_id)` via `OP_POOL_LIST_PG`) or a single `(pool_id, chunk_id)`
reported by a scrub mismatch or degraded read.

Jobs are ranked by failure proximity so stripes with `slack == 0` do not starve
behind bulk backfills. Keys compare in the following order:

1. `slack = surviving - min_recoverable` (ascending): `0` is `Critical`, `1`
   is `High`, `>= 2` is `Normal`, and `< 0` is `Unrecoverable`. Unrecoverable
   jobs are removed from `rnode/prio/` and are not claimed.
2. `hazard_drives = min_recoverable` (descending): wider stripes at `slack == 0`
   preempt narrower replicated stripes because they have greater failure
   exposure.
3. `domain_risk_bps` (descending): correlated failure-domain risk score.
4. `is_meta_pool` (descending): metadata pools recover before user-data pools.
5. Age (older `created_at_ms` first): FIFO tie-breaker within a tier.

Each `Pending` job indexes an inverted 16-bit bucket key under `rnode/prio/`
(MSB to LSB: 4-bit slack, 6-bit inverted hazard, 5-bit inverted risk, and 1-bit
inverted `is_meta_pool`). Claiming scans in ascending order in bounded pages
of `64` entries, examining up to `256` candidates per attempt.

## 3. Reconstruction Paths

1. Replicated chunks are read from candidate drives via `OP_POOL_GET_VER`. The
   worker selects the maximum `(ver_epoch, ver_seq, len)` winner and marks the
   job `Unrecoverable` if equal-version replicas disagree on bytes. It writes
   missing and stale replicas via `OP_POOL_PUT_VER` and verifies both version
   and bytes.
2. Reed-Solomon chunks are reconstructed by reading surviving framed `MZEC`
   shards, decoding the missing shards, writing them to ranked live replacement
   drives, and verifying each restored shard.
3. Uniform Cauchy LRC reconstruction runs in three steps:
   - Header-only discovery fetches only the `MZEC` header from each device to
     locate available shards and verify a consistent original length.
   - Pass 1 (pure-XOR local repair) runs for each missing shard whose local
     group siblings are all present. It streams `256 KiB` strips and reads only
     those local siblings.
   - Pass 2 (global Cauchy RS fallback) runs only when two or more shards in
     the same local group are missing or a local helper read fails. The worker
     re-plans after a helper read failure, then writes and verifies each
     target.

## 4. Scanner, Circuit Breaker, and Zombie Fencing

On each tick, `rnode` refreshes the cluster map from `cnode` and skips both
scanning and repairing if the refresh fails.

The circuit breaker checks whether
`out_or_down_devices / total_devices > max_out_fraction` (default `0.15`, flag
`--max-out-fraction`). When tripped, auto-enqueue halts for that tick and
`circuit_breaker_trips_total` is incremented.

Pool scanning validates each pool's `pg_count`, scans every registered
`(encoding_id, protection)` pair, and batches enqueue and GC KV transactions up
to `32` jobs (soft cap `48 KiB`) so requests stay below the 65,507 B UDP frame
limit.

After acquiring a job lease, the worker executes a CAS fenced by lease epoch
and version to move the job to `InProgress` and delete its `rnode/prio/` entry.
If the CAS fails or observes another owner, the worker releases the lease
immediately.

Lease renewal runs across every chunk, strip, and target iteration. If a
stalled worker loses its lease and another worker reclaims the job with a
higher `lease_epoch`, any late complete, requeue, or quarantine transaction
from the old worker fails deterministically on the epoch predicate.

## 5. Metrics, Operator Commands, and Formal Model

When `--metrics-bind` is set, `rnode` exports counters (`ticks_total`,
`jobs_completed_total`, `tick_errors_total`, and `circuit_breaker_trips_total`)
and gauges (`ready` and `uptime_s`).

```bash
# Run a continuous repair worker for pool 1
rnode --id 101 --cnode-anchor ./anchor.json --pool 1 \
  --poll-ms 1000 --lease-ttl-ms 30000 --max-out-fraction 0.15 \
  --metrics-bind 127.0.0.1:9301

# Run a single repair tick and exit (smoke tests / cron probes)
rnode --id 101 --cnode-anchor ./anchor.json --pool 1 --once

# Trigger a cluster-map scan and inspect the prioritized repair queue
morze-ctl --cnode-anchor ./anchor.json repair scan
morze-ctl --cnode-anchor ./anchor.json repair queue

# Report a corrupt or missing chunk detected by scrubbing
morze-ctl --cnode-anchor ./anchor.json repair report-corrupt \
  --pool 1 --chunk 42 --device 7
```

## Notes

Per-device repair rate limiting using token buckets advertised via
`rnode/nodes/{worker_id}` is planned and is not yet implemented.

## See Also

- [placement-replication-codes.md](placement-replication-codes.md) --
  `Replicate -> RS -> ULRC` ladder and `encoding_id`
- [../blocks/ec.md](../blocks/ec.md) -- `MZEC` framing and GF(2^8) codecs
- [../../models/rnode/README.md](../../models/rnode/README.md) -- Quint formal
  model for repair queue and lease fencing
