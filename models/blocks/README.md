# `blocks/log` Quint Models

Formal model for the `blocks/log` replicated append-only log design
([../../docs/design/blocks-log.md](../../docs/design/blocks-log.md)).

## Specs

- `log.qnt`: models writer epochs, `OP_POOL_SEAL` quorum fencing on takeover,
  normal and degraded `W=2` appends, degraded-segment rollover with `rnode`
  repair hints, manifest-first `trim_before` garbage collection, and crashes.

## Invariants (`AllInvariants`)

- `SingleEpochWriter`: active segment and manifest match the current writer epoch.
- `ZombieFencedBySeal`: stale-epoch appends after `OP_POOL_SEAL` are never accepted.
- `TrimNeverDeletesLiveLsn`: deleted segments are absent from the manifest and have `maxLsn < manifest.trimBefore`.
- `CommittedPrefixDurable`: every committed LSN at or above `manifest.trimBefore` resides in a non-deleted quorum-acked segment.
- `SegmentLsnMonotonic`: non-empty segments have valid, monotonic LSN bounds below `nextLsn`.

## Running

```bash
bash scripts/quint.sh --quick
```
