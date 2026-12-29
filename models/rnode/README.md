# `rnode` Quint Model

Formal model for the stateless `rnode` repair queue and lease fencing
protocol described in [docs/architecture/rnode.md](../../docs/architecture/rnode.md).

## Why Quint + Reachability + Counterexamples (and Not Only Unit/Chaos Tests)

- Lease expiry, stolen jobs, zombie worker completions, and cascading drive
  failures overlap in ways that unit tests rarely cover exhaustively.
- Checking the queue state machine directly in Quint verifies `LeaseEpochEq`
  fencing and slack/priority accounting before running multi-node chaos tests.

## Spec

- `models/rnode/repair_queue.qnt`: models `RepairJob` lifecycle (`Pending`,
  `InProgress`, `Completed`, `Unrecoverable`), multi-worker lease claims,
  lease expiry, zombie worker CAS fencing (`LeaseEpochEq`), and dynamic
  priority escalation when an additional drive fails.

## Invariants (`AllInvariants`)

- `AtMostOneWorkerPerJob`
- `CompletedJobNeverRegresses`
- `ZombieWorkerFenced`
- `UnrecoverableNeverClaimed`
- `SlackNonNegativeForRecoverable`

## Running

```bash
bash scripts/quint.sh --quick
# or full gate:
just quint
```
