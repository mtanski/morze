# Repair Node (`rnode`) Design

Status: design
Scope: stateless background repair daemon using `cnode` generic KV

## 1. Role and Stateless Autoscaling

`rnode` is the background repair daemon for morze. It detects degraded
placement groups (PGs) and individual chunks, prioritizes reconstruction
work by failure proximity and blast radius, and coordinates repair execution
across a horizontally scalable fleet of stateless workers.

`rnode` requires zero changes to `cnode`. All durable coordination state
lives in `cnode`'s generic KV namespace under three key prefixes:

| Key prefix | Value | Purpose |
| --- | --- | --- |
| `rnode/jobs/{job_id}` | `RepairJob` record | Target, protection spec, surviving count, priority, state |
| `rnode/leases/job/{job_id}` | `JobLease` record | Current owner worker ID, monotonic `lease_epoch`, expiry |
| `rnode/nodes/{worker_id}` | `WorkerHeartbeat` record | Liveness, active job count, per-device bandwidth budget |

Because `rnode` workers hold no authoritative local state, operators can
scale the worker pool up or down at any time. Adding workers increases
aggregate reconstruction throughput; killing a worker causes its leases to
expire so surviving workers reclaim the jobs.

## 2. Repair Targets

The repair queue tracks two granularities of degradation:

- `RepairTarget::Pg`: A whole placement group is degraded (for example,
  after a drive failure or node evacuation). Reconstructing a PG iterates
  its chunk inventory and rebuilds every missing shard.
- `RepairTarget::Chunk`: A single `(pool_id, chunk_id)` is missing one or
  more shards (for example, detected by a background scrub checksum mismatch
  or a degraded read).

Both target kinds share the same `RepairJob` lifecycle and priority key so
that a critical single-chunk repair can preempt a normal PG backfill.

## 3. EC-Aware Failure-Proximity Prioritization

Jobs are ordered by `RepairPriority`, which captures how close a target is
to permanent data loss and how exposed it is to another failure:

1. `slack = surviving - min_recoverable` (ascending):
   - `slack == 0`: `CRITICAL` (any single additional failure loses data).
   - `slack == 1`: `HIGH` (two additional failures lose data).
   - `slack >= 2`: `NORMAL`.
   - `surviving < min_recoverable`: `Unrecoverable` (quarantined; never
     claimed by workers; requires operator intervention or restore).
2. `hazard_drives = min_recoverable` (descending):
   Among jobs with the same `slack`, wider stripes are exposed to more
   independent drive failures. For example, `Ec(8, 2)` at `slack == 0`
   (`hazard_drives = 8`) preempts `Replicate(3, 2)` at `slack == 0`
   (`hazard_drives = 1`) because it carries 8x the drive failure exposure.
3. `domain_risk_bps` (descending):
   Basis-point score reflecting correlated failure-domain risk (such as
   multiple shards sharing a degraded drive, host, or rack).
4. `is_meta_pool` (descending boolean boost):
   Metadata pools holding `lfsnode` WAL segments and checkpoints are
   boosted ahead of equally urgent user-data pools so namespace availability
   recovers first.
5. `age_inv` (older `created_at_ms` first):
   Deterministic FIFO tie-breaker preventing starvation within the same
   priority tier.

When a new failure hits an already-degraded target, the detector updates
`surviving` and recomputes `RepairPriority`, dynamically escalating the job
(for example, from `HIGH` to `CRITICAL`, or quarantining it as
`Unrecoverable` if `surviving < min_recoverable`).

## 4. Worker Loop and Lifecycle

A `RepairJob` moves through four states:

```text
Pending -> InProgress -> Completed
    \           \
     \           -> Pending (lease expired or retryable failure)
      ------------> Unrecoverable (surviving < min_recoverable)
```

Each worker runs the same claim/reconstruct/verify/complete loop:

1. **Discover and scan**: Read `rnode/jobs/` from `cnode` KV, filter out
   `Completed` and `Unrecoverable` jobs, and pick the highest-priority
   `Pending` job (or an `InProgress` job whose lease has expired).
2. **Claim**: Issue a `cnode` KV transaction creating or overwriting
   `rnode/leases/job/{job_id}` with the worker's ID, a monotonically
   increasing `lease_epoch`, and a new expiry timestamp. The transaction
   sets `rnode/jobs/{job_id}` to `InProgress` with the same `lease_epoch`.
3. **Reconstruct**: Read surviving shards from `snode` members and write
   reconstructed shards to replacement targets selected from the current
   cluster map. *(Planned: the current implementation writes back to the
   failed devices rather than selecting replacement targets.)*
4. **Verify**: Check content checksums on reconstructed shards and confirm
   the target meets its `ProtectionSpec`.
5. **Complete**: Issue a `cnode` KV CAS transaction guarded by
   `LeaseEpochEq(expected_epoch)` to transition `rnode/jobs/{job_id}` to
   `Completed` and release `rnode/leases/job/{job_id}`. *(Note: the current
   implementation leaves the lease to expire naturally after its TTL.)*

## 5. Per-Device Rate Limiting (planned)

Not yet implemented in `rnode`. In the planned design, workers coordinate
reconstruction I/O budgets against `snode` devices to avoid starving
foreground traffic. Each worker will track a per-device token bucket capped
by the device's configured repair bandwidth share and advertise its active
load via `rnode/nodes/{worker_id}`. Critical jobs (`slack == 0`) may draw
from reserved repair headroom ahead of `HIGH` and `NORMAL` jobs.

## 6. Zombie Fencing via `LeaseEpochEq`

If a worker pauses (for example, due to a GC stall or network partition),
its lease can expire while it is still reconstructing or verifying a job.
A second worker then claims the job and increments `lease_epoch` in
`rnode/leases/job/{job_id}`.

When the stalled (zombie) worker later tries to complete or fail the job,
its `cnode` KV transaction includes the precondition
`LeaseEpochEq(old_epoch)`. Because `cnode` stores `new_epoch > old_epoch`,
the CAS fails deterministically and the zombie worker discards its local
result without regressing or overwriting the new owner's state.
