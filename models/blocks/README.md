# `blocks` Quint Models

Formal models for `blocks/log` ([../../docs/blocks/log.md](../../docs/blocks/log.md))
and `blocks/ec` re-encoding workflows ([../../docs/blocks/ec.md](../../docs/blocks/ec.md)).

## Specs

- `log.qnt`: models writer epochs, `OP_POOL_SEAL` quorum fencing on takeover,
  normal and degraded `W=2` appends, degraded-segment rollover with `rnode`
  repair hints, manifest-first `trim_before` garbage collection, and crashes.
- `ec_reencode.qnt`: models crash-safe transcode and add-parity EC re-encoding
  workflows with atomic metadata swap before dropping extra replicas.

## Invariants (`AllInvariants`)

`log.qnt`:

- `SingleEpochWriter`: active segment and manifest match the current writer epoch.
- `ZombieFencedBySeal`: stale-epoch appends after `OP_POOL_SEAL` are never accepted.
- `TrimNeverDeletesLiveLsn`: deleted segments are absent from the manifest and have `maxLsn < manifest.trimBefore`.
- `CommittedPrefixDurable`: every committed LSN at or above `manifest.trimBefore` resides in a non-deleted quorum-acked segment.
- `SegmentLsnMonotonic`: non-empty segments have valid, monotonic LSN bounds below `nextLsn`.

`ec_reencode.qnt`:

- `ReadableAtEveryStep`: data stays readable before and after metadata commit.
- `NoPrematureReplicaDrop`: old/extra replicas are never dropped before metadata commits.
- `NoDanglingMeta`: metadata never references an unwritten stripe or incomplete parity set.

## Running

```bash
bash scripts/quint.sh --quick
```
