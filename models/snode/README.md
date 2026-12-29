# Models: snode

Quint models for the `snode` storage node, its fixed-unit extent store, and
3-way quorum replication error/repair semantics.

## Why Quint + Reachability + Counterexamples (and Not Only Unit/Chaos Tests)

- Power-loss reordering, coalesced `fdatasync` calls, dynamic lane resharding,
  and lagging-replica error precedence (`SEALED` vs `OFFSET_MISMATCH`) are hard
  to hit deterministically in ordinary unit tests.
- Reachability observations confirm that stale in-flight appends, restart
  resharding, mixed `SEALED`/`OFFSET_MISMATCH` fanout replies, and replica
  version repairs actually occur during simulation instead of passing vacuously.
- Quint verifies these invariants explicitly before relying on multi-node
  fault-injection and chaos tests.

## Specs

| File | What it models |
| --- | --- |
| `models/snode/extent_store.qnt` | Multi-lane fixed-unit extent store (`docs/architecture/multi-lane-storage.md`, `docs/blocks/diskio.md`): `M` shards, `K` lanes (`lane = shard % K`) with dynamic `K` restart resharding, `UnitManager` free pool, per-lane SPSC `standby` caches, off-lane `in_discard`, strict `data_fsync -> morze-mdb commit`, strict `durable DELETE -> push -> discard -> free`, and `EpochFence` stale-write rejection. |
| `models/snode/replicated_extent.qnt` | 3-way quorum (`QUORUM = 2`) extent append/seal error precedence (`SEALED > OFFSET_MISMATCH > ERR`), concurrent `quorumSeal` fencing, versioned PUT, and fail-closed replica version repair. |

## Invariants (`AllInvariants`)

`extent_store.qnt`:

- `InvDisjointOwnership`: no unit belongs to more than one pool, chunk, or lane.
- `InvNoUnitLeakAfterRestart`: every unit is accounted for across restarts.
- `InvDurableAckSurvivesCrash`: durably ACKed chunks and units survive crashes and dynamic-`K` resharding.
- `InvNoResurrectedUnit`: deleted units never reappear before async discard completes.
- `InvStaleEpochRejected`: rejected epochs trail `map_epoch` and no stale write succeeds.

`replicated_extent.qnt`:

- `SealedDominatesOffsetMismatch`: any `SEALED` reply forces `reduced_err == "SEALED"`.
- `NoZombieQuorumAppendAfterSeal`: a fanout started after `quorumSeal` never collects `>= QUORUM` OK replies.
- `NoVersionRegression`: repair never lowers a replica's version.
- `ReadQuorumSeesCommittedVersion`: every quorum (`>= 2` replicas) contains `version >= committed_version`.

## Reachability Observations Checked by `scripts/quint.sh`

- `extent_store.qnt`:
  - `ObsStaleInFlightAppendFenced`
  - `ObsRestartResharded`
- `replicated_extent.qnt`:
  - `ObsMixedSealedAndOffsetMismatch`
  - `ObsVersionRepairCompleted`

## Running

These specs reuse the Quint CLI installed in `models/shinkansen/node_modules`.
If it is not installed yet, run `npm install --no-save @informalsystems/quint`
in `models/shinkansen/`.

Run the unified repository Quint gate:

```sh
bash scripts/quint.sh --quick
# or full gate:
just quint
```

Or run an individual spec directly:

```sh
Q=models/shinkansen/node_modules/.bin/quint

$Q parse models/snode/extent_store.qnt
$Q typecheck models/snode/extent_store.qnt
$Q run --invariant=AllInvariants models/snode/extent_store.qnt
$Q run --invariant=AllInvariants models/snode/replicated_extent.qnt
```
