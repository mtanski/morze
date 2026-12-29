# `lfs_multilane` Quint Model

Formal specification for multi-lane `lfsnode` ownership, cross-lane
forwarding, double-buffered WAL group commit, segment roll retries, bounded
backpressure, graceful shutdown, and warm-follower promotion.

## Why Quint + Reachability + Counterexamples (and Not Only Unit/Chaos Tests)

- Combining `SO_REUSEPORT` ingress forwarding, per-shard lease takeover,
  double-buffered WAL commits, and quorum-loss segment rolls creates subtle
  races that single-lane unit tests rarely trigger.
- Quint exercises all of these state transitions together to verify
  durability-before-ACK, fencing, and bounded queues before multi-lane e2e
  stress tests.

## Spec

| File | What it models |
| --- | --- |
| `models/lfs_multilane/lfs_multilane.qnt` | Deterministic `lane = shard_id % N_LANES` ownership, per-shard lease epochs with `cnode`/`snode` fencing, double-buffered WAL group commit (`pending_batch` + `next_batch`), `rtrb` forwarding, two-phase subtree auto-split, `seal_and_roll_wal` single retry on quorum loss, `CODE_OVERLOADED` backpressure caps, graceful shutdown (`ReleaseLease`), and warm follower WAL tailing/promotion. |

## Invariants (`AllInvariants`)

- `inv_durability_before_ack`: every acked op is durable in `snode` WAL at a strictly monotonic LSN.
- `inv_zombie_fenced`: stale-epoch lanes cannot commit WAL batches after lease takeover.
- `inv_single_owner`: at most one active owner per `(shard_id, lease_epoch)`.
- `inv_no_double_apply`: forwarded requests apply at most once.
- `inv_wal_roll_retry`: quorum-loss roll opens a fresh unsealed segment at offset 0 without duplicate commits.
- `inv_bounded_backpressure`: `next_batch` and `pending_fwd_out` stay within caps; `CODE_OVERLOADED` requests are never applied or acked.
- `inv_graceful_shutdown_and_promotion`: draining requires ownership, released leases do not exceed `snode_epoch`, warm followers never pass `durable_lsn`, and promotion never starts from a stale LSN.

## Running

```bash
bash scripts/quint.sh --quick
# or full gate:
just quint
```
