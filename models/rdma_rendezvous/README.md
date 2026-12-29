# `rdma_rendezvous` Quint Model

Formal specification for the two-plane read-only RDMA rendezvous protocol
between a client and a single `snode` lane.

## Why Quint + Reachability + Counterexamples (and Not Only Unit/Chaos Tests)

- Fixed-buffer MR slot leaks, premature slot release before RDMA CQE
  completion, and QP fault eviction races (`QpReset`, `RemAccessErr`,
  `WrFlushErr`) are hard to reproduce deterministically in mock tests alone.
- Reachability observations verify that stale in-flight read fencing and QP
  fault recovery actually occur during simulation rather than passing
  vacuously.

## Spec

| File | What it models |
| --- | --- |
| `models/rdma_rendezvous/rdma_rendezvous.qnt` | QP lifecycle (`OP_RDMA_CONNECT` `RESET -> INIT -> RTR -> RTS`, `OP_RDMA_DISCONNECT`, fault eviction), finite `laneio` MR slot pool, `OP_POOL_GET_RDMA` (`ReadFixed` -> `RDMA_WRITE` -> CQE -> release slot -> `Ok`), `SIGKILL`/crash recovery, and `map_epoch` fencing. |

## Invariants (`AllInvariants`)

- `noDoubleSlotUse`: no MR slot is held by two in-flight ops simultaneously.
- `noRdmaOnDeadQp`: active RDMA transfers only run on an `RTS` QP with current `qpGen` and `mrGen`.
- `slotConservation`: `inUseSlots` and `freeSlots` partition `SLOTS` and match active op ownership.
- `noPrematureSlotRelease`: slots remain held through RDMA CQE completion.
- `noStaleReadStarted`: stale-epoch reads never start `RDMA_WRITE`.

## Reachability Observations Checked by `scripts/quint.sh`

- `ObsStaleReadFenced`: confirms at least one stale-epoch read was fenced with `CODE_STALE_EPOCH` before `RDMA_WRITE`.
- `ObsQpFaultRecovered`: confirms QP fault eviction and recovery paths executed.

## Running

```bash
bash scripts/quint.sh --quick
# or full gate:
just quint
```
