# rnode Quint Model

Formal model for the stateless `rnode` repair queue and lease fencing
protocol described in [docs/architecture/rnode.md](../../docs/architecture/rnode.md).

## Spec

- `repair_queue.qnt`: Models `RepairJob` lifecycle (`Pending`, `InProgress`,
  `Completed`, `Unrecoverable`), multi-worker lease claims, lease expiry,
  zombie worker CAS fencing (`LeaseEpochEq`), and dynamic priority
  escalation when a second drive fails.

## Invariants (`AllInvariants`)

- `AtMostOneWorkerPerJob`
- `CompletedJobNeverRegresses`
- `ZombieWorkerFenced`
- `UnrecoverableNeverClaimed`
- `SlackNonNegativeForRecoverable`

## Running

```bash
bash scripts/quint.sh --quick
```
