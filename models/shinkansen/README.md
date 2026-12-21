# Models: shinkansen

The declarative model of the transport engine and the validation suite.

## What this directory holds

- `smalls.qnt` -- the small-RPC protocol under sequential ids
  (sequential-ids.md): the seq window with contiguous-prefix base,
  out-of-order parking, too-old/too-far rejection, idempotent
  re-run-and-replace, client slot conservation.
- `blk.qnt` -- the bulk class: unit-and-grant streaming.
- `peer.qnt` -- the per-peer memory ladder.
- `lanering.qnt` -- the lane's one shared io_uring ring
  (laneio/src/lib.rs): N sources (network + device, `DOMAINS` is the
  N parameter, both run configs use 2) queue on one SQ, the loop
  submits once, completions route by domain tag into per-domain
  inboxes with a catch-all. Proves SQ/CQ never overflow
  (`push_many`'s backpressure / the kernel's cap), completion
  conservation, no misdelivery, backlog order, wait-only-when-idle,
  and -- under fairness -- every-op-completes. The sizing rule
  (`iouring_batch.rs` SQ/CQ budgets) is the lemma `sized(sq, cq)`: the
  sized config (SQ 5, CQ 6, demands 2+3 / 3+3) keeps the overflow
  drop unreachable, the undersized config (CQ 5 < 6) reaches it and
  fails `overflow_never_enabled` + `no_completion_lost` (manual
  commands in the spec header; TLC liveness on the shrunk variant
  passes, and finds the drop counterexample undersized).
- (`shinkansen.qnt` -- RETIRED 2026-12-08: it modelled random ids
  with no window and no client slots, the regime sequential ids
  replaced; it could not express the slot-leak deadlock or the
  window-base bug. Recoverable from git history.)
- `validate.sh` -- the validation procedure; `package.json` -- the
  Quint CLI.

## Getting and running

`npm install --no-save @informalsystems/quint` in this directory gets
the CLI (local, never committed); then `bash validate.sh` runs
`quint typecheck` + `quint run` of the specs in this directory and in
`../snode/` (`diskstore.qnt`, `flush.qnt`, documented in
`../snode/README.md`), in parallel -- each call is a fresh node
process, then the Rust suite
(`cargo test` in `../../shinkansen/`, with a shared tmpfs
`CARGO_TARGET_DIR` -- overridable via the environment). The exhaustive check
(`quint verify`) is not part of `validate.sh`; it is run by hand
against shrunk verify variants (CAP=2/SEQ_MAX=3 for smalls) and
documented with the models in `docs/network/models.md` (smalls:
good variant verified clean; mutants M8/M9 distinguished).
