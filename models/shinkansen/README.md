# Models: shinkansen

Declarative Quint models for the `shinkansen` transport engine and its
validation suite.

## Why Model the Transport

Slot leaks, window-base bugs, and `io_uring` SQ/CQ overflows only
appear under rare packet-loss or ring-pressure interleavings. Unit
tests rarely hit those exact schedules. These models state the safety
and liveness invariants directly so Quint and TLC can search for
counterexamples.

## Specs

| File | What it models |
| --- | --- |
| `models/shinkansen/smalls.qnt` | Latency class under sequential ids (`docs/network/sequential-ids.md`): contiguous-prefix window, out-of-order parking, too-old/too-far rejection, idempotent re-run-and-replace, and client slot conservation |
| `models/shinkansen/smalls_shrunk.qnt` | Shrunk exhaustive-verify variant of `smalls.qnt` (`WINDOW=2`, `SEQ_MAX=3`) |
| `models/shinkansen/blk.qnt` | Bulk traffic class: unit-and-grant streaming, step-bitmap repair, and replay resume |
| `models/shinkansen/peer.qnt` | Per-peer memory ladder: shared pool, joint floor reserve, contested ceiling, watermark hysteresis, and bulk shedding |
| `models/shinkansen/hello.qnt` | `HELLO` session assignment, single-use nonces, wrap recovery, and dynamic-threshold advertised cap |
| `models/shinkansen/lanering.qnt` | Single shared `io_uring` ring per lane (`laneio/src/lib.rs`): multi-domain SQ submission, domain-tagged CQ routing, SQ/CQ overflow prevention, completion conservation, backlog order, wait-only-when-idle, and liveness under fairness |

### Ring Sizing in `lanering.qnt`

`DOMAINS` parameterizes the number of sources (network and device; both
run configs use `2`). The lemma `sized(sq, cq)` checks the SQ/CQ budget
rules from `laneio/src/lib.rs`:

- Sized config (`SQ 5`, `CQ 6`, demands `2+3` / `3+3`): overflow drop is
  unreachable.
- Undersized config (`CQ 5 < 6`): reaches overflow drop and violates
  `overflow_never_enabled` and `no_completion_lost`.

Manual commands for running the shrunk TLC liveness variants are in
the header of `lanering.qnt`.

## Setup and Running

Install the Quint CLI locally (never committed):

```sh
cd models/shinkansen
npm install --no-save @informalsystems/quint
```

Run the full validation suite:

```sh
bash models/shinkansen/validate.sh
```

`validate.sh` runs in two steps:

1. `quint typecheck` and `quint run` in parallel for the specs in
   `models/shinkansen/`.
2. `cargo test` in `shinkansen/` using the shared `CARGO_TARGET_DIR`
   (override via the environment).

Exhaustive model checking (`quint verify`) is run manually against
shrunk variants (for example `smalls_shrunk.qnt`). See
[docs/network/models.md](../../docs/network/models.md) for invariants,
mutants, and verification results.
