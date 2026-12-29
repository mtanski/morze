# Models: shinkansen

Declarative Quint models for the `shinkansen` transport engine and its
validation suite.

## Why Quint + Reachability + Counterexamples (and Not Only Unit/Chaos Tests)

- Slot leaks, window-base bugs, and `io_uring` SQ/CQ overflows only appear
  under rare packet-loss or ring-pressure interleavings that unit tests rarely
  hit.
- Stating safety and liveness invariants directly lets Quint and TLC search
  for counterexamples across schedules before relying on integration tests.
- Undersized/shrunk configs (such as the undersized `CQ` case in
  `lanering.qnt`) prove invariants are non-vacuous and catch sizing mistakes.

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

Run the unified repository Quint gate:

```sh
bash scripts/quint.sh --quick
# or full gate:
just quint
```

Or run the `shinkansen`-focused validation script (parallel `quint
typecheck` + `quint run` for `models/shinkansen/*.qnt` and
`models/snode/extent_store.qnt`, followed by `cargo test` in `shinkansen/`):

```sh
bash models/shinkansen/validate.sh
```

Exhaustive model checking (`quint verify`) is run manually against
shrunk variants (for example `smalls_shrunk.qnt`). See
[docs/network/models.md](../../docs/network/models.md) for invariants,
mutants, and verification results.
