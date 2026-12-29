# Models: reactor

Formal Quint specification for the Dekker sleeping flag + `eventfd` wakeup
doorbell used by `laneio::{WakeDoorbell, ArmedDoorbell}` in `lfsnode` and
`dbnode`.

## Why Quint + Reachability + Counterexamples (and Not Only Unit/Chaos Tests)

- Unit tests rarely trigger the exact store-buffer reordering where a
  producer pushes work and reads `sleeping == false` while a consumer sets
  `sleeping = true` and reads an empty ring before either write drains.
- Explicit reachability observations (`ObsProducerWokeParkedConsumer`,
  `ObsConsumerCaughtPushBeforePark`) confirm the simulation actually enters
  both the wake-parked-consumer and caught-before-park schedules.
- Pairing the fenced module with a deliberately unfenced counterexample
  (`wakeupDoorbellUnfenced`) proves `NoLostWakeup` is non-vacuous and catches
  a missing fence immediately.

## Spec

| File | Modules | What it models |
| --- | --- | --- |
| `models/reactor/wakeup_doorbell.qnt` | `wakeupDoorbellCore(USE_FENCE)`, `wakeup_doorbell` (`USE_FENCE = true`), `wakeupDoorbellUnfenced` (`USE_FENCE = false`) | Store-buffered `ring_buffered -> ring_committed` and `sleeping_local -> sleeping_committed`, producer and consumer `SeqCst` fences, kernel `eventfd` counter, and background store-buffer drain (`flushBuffers`) when unfenced. |

## Invariants (`AllInvariants`)

- `NoLostWakeup`: never leaves the consumer `PARKED` with the producer `IDLE`,
  pending work in `ring_committed + ring_buffered > 0`, and `eventfd == 0`.
- `RingCommittedNonNeg`, `RingBufferedNonNeg`, `EventfdNonNeg`: counters stay
  non-negative.
- `FencedProdConsistent`, `FencedConsConsistent`: reaching the `FENCED` state
  is only possible with `USE_FENCE = true` and after flushing the corresponding
  store buffer.

## Reachability Observations & Counterexample Check

- `ObsProducerWokeParkedConsumer`: confirms the producer signals `eventfd` and
  wakes a parked consumer.
- `ObsConsumerCaughtPushBeforePark`: confirms the consumer observes a
  committed push after setting `sleeping` and stays running without parking.
- `wakeupDoorbellUnfenced::NoLostWakeup`: expected to FAIL when `USE_FENCE =
  false`, proving the fence is load-bearing.

## Running

Via the unified gate:

```sh
bash scripts/quint.sh --quick
# or via just:
just quint
```

Directly:

```sh
Q=models/shinkansen/node_modules/.bin/quint

$Q parse models/reactor/wakeup_doorbell.qnt
$Q typecheck models/reactor/wakeup_doorbell.qnt
$Q run --invariant=AllInvariants models/reactor/wakeup_doorbell.qnt
$Q run --main=wakeupDoorbellUnfenced --invariant=NoLostWakeup models/reactor/wakeup_doorbell.qnt
```
