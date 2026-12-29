# Repair Node (`rnode`)

`rnode` is the stateless background repair daemon for `morze`. It detects
degraded placement groups (PGs) and individual chunks, ranks work by failure
proximity, and coordinates reconstruction across any number of workers using
`cnode`'s generic KV store and leases.

See [placement-replication-codes.md](placement-replication-codes.md) for the
`Replicate -> RS -> ULRC` ladder and [../blocks/ec.md](../blocks/ec.md) for
`MZEC` framing and GF(2^8) codecs.

## 1. Role & Guarantees

- **Zero `cnode` schema changes:** all durable repair state lives under five
  `cnode` KV prefixes:

  | Key prefix | Value | Purpose |
  | --- | --- | --- |
  | `rnode/jobs/{job_id}` | `RepairJob` (Cap'n Proto) | Target, protection spec, surviving count, priority inputs, state |
  | `rnode/prio/{inv_prio:05}/{job_id}` | empty | Ascending lexicographic priority index for `Pending` jobs |
  | `rnode/leases/job/{job_id}` | `LeaseRecord` | Owner worker ID, monotonic `lease_epoch`, expiry |
  | `rnode/leases/worker/{worker_id}` | `LeaseRecord` | Worker liveness lease acquired on heartbeat (`rnode/src/main.rs`) |
  | `rnode/nodes/{worker_id}` | JSON heartbeat | Liveness, pool ID, last heartbeat timestamp (attached to worker lease) |

- **Horizontally scalable & disposable:** workers hold no authoritative local
  state. Adding workers adds repair throughput; killing a worker lets its
  leases expire so surviving workers reclaim its jobs.
- **Fail-closed safety:** `rnode` halts auto-enqueue when too many devices are
  out/down, skips ticks if `ClusterMap` refresh fails, refuses to overwrite
  divergent equal-version replicas, and quarantines unrecoverable jobs instead
  of looping forever.

## 2. Design Rationale (Why This, Not X)

| Decision | Why chosen | Why not the obvious alternative |
| --- | --- | --- |
| Stateless workers coordinated via `cnode` KV | Reuses existing Raft KV/CAS/lease primitives, scales linearly across workers, and survives worker crashes cleanly via lease expiry. | A stateful central repair coordinator becomes a single point of failure and complicates `cnode` with heavy background scanning logic. |
| Decoupled from `lfsnode` | Repairs any pool (metadata or user data) uniformly, keeps `lfsnode` lane reactors completely free of rebuild I/O, and survives namespace outages. | Coupling repair into `lfsnode` mixes cold bulk data movement with low-latency metadata lanes and leaves non-FS pools uncovered. |
| Priority index + `OP_POOL_LIST_PG` encoding filter | Lets workers claim the most urgent bucket in bounded pages and skip unrelated encodings inside mixed-encoding pools. | FIFO repair queues let bulk backfills starve `slack == 0` stripes; unfiltered scans waste I/O probing every chunk header in a PG. |

## 3. How It Works

### Job Lifecycle

```text
  Scanner / report-corrupt
             |
             v
         +---------+  claim CAS (LeaseEpochEq + VersionEq)   +------------+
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

### Targets & Failure-Proximity Prioritization

- **`RepairTarget::Pg`:** a whole degraded PG. Workers list only chunks of
  the matching `(pg_id, Some(encoding_id))` via `OP_POOL_LIST_PG`.
- **`RepairTarget::Chunk`:** a single `(pool_id, chunk_id)` reported by a
  scrub mismatch or degraded read.

Jobs sort by `RepairPriority` (`rnode/src/priority.rs`):

1. `slack = surviving - min_recoverable` (ascending):
   - `slack == 0`: `Critical` (one more failure loses data).
   - `slack == 1`: `High` (two more failures lose data).
   - `slack >= 2`: `Normal`.
   - `surviving < min_recoverable`: `Unrecoverable` (removed from
     `rnode/prio/` and never claimed).
2. `hazard_drives = min_recoverable` (descending): `Ec(8, 2)` at `slack == 0`
   (`hazard_drives = 8`) preempts `Replicate(3, 2)` at `slack == 0`
   (`hazard_drives = 1`) because it has 8x the drive failure exposure.
3. `domain_risk_bps` (descending): correlated failure-domain risk score.
4. `is_meta_pool` (descending): metadata pools recover before user-data pools.
5. `age_inv` (older `created_at_ms` first): FIFO tie-breaker within a tier.

Each `Pending` job stores an inverted 16-bit bucket key
`rnode/prio/{inv_prio:05}/{job_id}` (MSB to LSB: 4-bit slack, 6-bit inverted
hazard, 5-bit inverted risk, 1-bit inverted `is_meta_pool`). Claiming scans
`rnode/prio/` in ascending order in bounded pages (`CLAIM_SCAN_PAGE_LIMIT = 64`,
up to `MAX_CLAIM_SCAN_CANDIDATES = 256`).

### Reconstruction Paths

1. **Replicated (`rnode/src/worker/replicate.rs`):** reads candidates via
   `OP_POOL_GET_VER`, selects the max `(ver_epoch, ver_seq, len)` winner, and
   fails closed (`Unrecoverable`) if equal-version replicas disagree on bytes.
   Writes missing and stale replicas via `OP_POOL_PUT_VER` and verifies both
   version and bytes.
2. **Reed-Solomon (`rnode/src/worker/ec.rs`):** reads surviving framed `MZEC`
   shards, reconstructs missing shards using `RsCodec`, writes them to ranked
   live replacement drives, and verifies each restored shard.
3. **Uniform Cauchy LRC (`rnode/src/worker/ulrc.rs`):** runs in three steps:
   - *Header-only discovery:* fetches only `MZEC_HEADER_LEN` bytes per device
     to locate available shards and validate consistent `orig_len`.
   - *Pass 1 (pure-XOR local repair):* for each missing shard whose local
     group siblings are all present (`codec.local_helpers_for`), streams
     `256 KiB` strips (`ULRC_REPAIR_STRIP_BYTES`) through
     `reconstruct_ulrc_local_strip` reading only those local siblings.
   - *Pass 2 (global Cauchy RS fallback):* runs only when two or more shards
     in the same local group are missing or a local helper read fails. Uses
     `codec.plan_repair` (re-planning if a helper read fails) and
     `reconstruct_missing_shards`, then writes and verifies each target.

## 4. Data/Control Flow & Failure Modes

### Scanner, Circuit Breaker & Batched Transactions

On every tick, `rnode` refreshes `ClusterMap` from `cnode` and skips both
scanning and repairing if the refresh fails so it never acts on a stale map.

- **Circuit breaker:** `scan_cluster_map_for_degraded_pgs_with_limit` checks
  `out_or_down_devices / total_devices > max_out_fraction` (default `0.15`,
  configurable via `--max-out-fraction`). When tripped, auto-enqueue halts
  for that tick and increments `circuit_breaker_trips_total`.
- **Pool validation & scanning:** validates each pool's `pg_count`, builds a
  reusable `PlacementIndex` and `PlacementScratch`, and scans every registered
  `(encoding_id, ProtectionSpec)` from `Pool::all_encoding_specs()`.
- **Bounded UDP batches:** enqueue and GC `KvTxn` proposals batch up to
  `MAX_JOBS_PER_TXN = 32` jobs (soft cap `48 KiB`) to stay safely under the
  65,507 B UDP frame limit.

### Zombie Fencing & Lease Renewal

- **Claim & release safety:** after acquiring a job lease, the worker executes
  a `KvTxn` fenced by `LeaseEpochEq` and `VersionEq` to move the job to
  `InProgress` and delete its `rnode/prio/` key. If the claim CAS fails or
  sees another owner, it releases the lease immediately.
- **Continuous renewal:** `LeaseRenewer::maybe_renew` runs across every chunk,
  strip, and target iteration.
- **Zombie fencing:** if a stalled worker loses its lease and a second worker
  reclaims the job with a higher `lease_epoch`, any late complete, requeue, or
  quarantine `KvTxn` from the old worker fails deterministically on
  `LeaseEpochEq`.

### Per-Device Rate Limiting (planned)

Not yet implemented in `rnode`. The planned design adds per-device token
buckets capped by each device's repair bandwidth share and advertised via
`rnode/nodes/{worker_id}`.

## 5. Operator & Verification Notes

`rnode` exports Prometheus counters (`ticks_total`, `jobs_completed_total`,
`tick_errors_total`, `circuit_breaker_trips_total`) and gauges (`ready`,
`uptime_s`) when `--metrics-bind` is set.

```bash
# Run a continuous repair worker for pool 1
rnode --id 101 --cnode-anchor ./anchor.json --pool 1 \
  --poll-ms 1000 --lease-ttl-ms 30000 --max-out-fraction 0.15 \
  --metrics-bind 127.0.0.1:9301

# Run a single repair tick and exit (useful for smoke tests / cron probes)
rnode --id 101 --cnode-anchor ./anchor.json --pool 1 --once

# Trigger a cluster-map scan and inspect the prioritized repair queue
morze-ctl --cnode-anchor ./anchor.json repair scan
morze-ctl --cnode-anchor ./anchor.json repair queue

# Report a corrupt or missing chunk detected by scrubbing
morze-ctl --cnode-anchor ./anchor.json repair report-corrupt \
  --pool 1 --chunk 42 --device 7
```

Formal model: [../../models/rnode/README.md](../../models/rnode/README.md).
