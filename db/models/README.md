# Models: db (`morzedb`)

Formal Quint specifications for `dbnode` and `turso-lsm` durability ordering,
garbage-collection barriers, shard bootstrapping, and split/failover fencing.

## Why Quint + Reachability + Counterexamples (and Not Only Unit/Chaos Tests)

- Multi-actor races -- concurrent off-lane flush vs `DropCf`, cold-start
  bootstrap CAS contention, stale leaders, and mid-split failover -- depend
  on rare interleavings that deterministic unit tests rarely enumerate.
- Randomized Quint exploration checks safety invariants across thousands of
  interleavings in seconds before committing to heavier integration or chaos
  suites.
- Reachability observations (and `WitnessNo*` predicates) prove the modeled
  scenarios actually fire during simulation rather than passing vacuously.

## Specs

| File | What it models | Key invariants (`AllInvariants`) |
| --- | --- | --- |
| `db/models/lsm_clear_flush_schema.qnt` | `ClearPrefix` / `DropCf` on shared and exclusive CFs (including secondary index `I0` with stable `index_id`), concurrent off-lane flush with `uncommitted_dropped_cfs`, SST ID monotonicity, restart rootpage swapping, and fail-closed unregistered rootpages. | `StorageMatchesLogical`, `SiblingIntact`, `UnregisteredRootRejected`, `NextSstIdMonotonic` |
| `db/models/outbox_gc_barrier.qnt` | Cross-shard refcount outbox draining, crash/retry delivery, monotonic exact-once watermarks, refcounted `TempPin`s, and barrier-gated pack GC. | `NoLivePackDeleted`, `NoDoubleApply`, `WatermarkMonotonic`, `RefCountNonNegative` |
| `db/models/shard_zero_election.qnt` | `ShardZero` cold-start bootstrap CAS (with orphan candidate cleanup), lease election/renewal with monotonic epochs, root manifest pointer CAS, and stale-leader write fencing. | `AtMostOneValidLeaseHolder`, `RootPointerMonotonic`, `NoDivergentCatalog` |
| `db/models/split_and_failover.qnt` | Shard range splitting with shared SST refcounting, sibling compaction, split abort, host lease expiry with `OP_POOL_SEAL` failover, and late zombie write attempts. | `NoOverlapOrGap`, `NoLiveSstDeleted`, `RefCountMatchesLiveRefs`, `NoZombieCommitAfterSeal` |

> **Implementation status note:** `dbnode` seals dead-owner WAL segments on
> failover via `lfsnode`'s `OP_LFS_SEAL_FILE` (the LFS analogue of
> `OP_POOL_SEAL` in `split_and_failover.qnt`) and persists `TempPinTable` at
> `/morzedb/<tenant>/shard0/temp_pins.bin` (honored by `dbnode-bg` GC and
> `morzedb-cli fsck --gc-orphans`). SQL-level cross-shard refcount outbox
> production in `outbox_gc_barrier.qnt` is not yet wired into SQL DML.

## Reachability Observations Checked by `scripts/quint.sh`

- `lsm_clear_flush_schema.qnt`:
  - `ObsDropCfWithConcurrentFlush`
  - `ObsReinsertAfterDropCf`
  - `ObsReopenWithSwappedRootpages`
  - `ObsConcurrentReclearPreserved`
- `shard_zero_election.qnt`:
  - `ObsBootstrapContention`
  - `ObsStaleLeaderFenced`

`scripts/quint.sh` also checks four `WitnessNo*` reachability predicates
(`outbox_gc_barrier::WitnessNoGcDelete`,
`split_and_failover::WitnessNoSplitCommit`,
`split_and_failover::WitnessNoSplitAbort`, and
`split_and_failover::WitnessNoSealAndFailover`) automatically using at least
2,000 samples and 40 steps; each is expected to fail when its scenario fires.

## Running

All four specs are included in the unified gate (which reuses the Quint CLI
in `models/shinkansen/node_modules`):

```sh
bash scripts/quint.sh --quick
# or full run:
bazel test //:quint
```

To run a single spec directly:

```sh
Q=models/shinkansen/node_modules/.bin/quint

$Q parse db/models/lsm_clear_flush_schema.qnt
$Q typecheck db/models/lsm_clear_flush_schema.qnt
$Q run --invariant=AllInvariants db/models/lsm_clear_flush_schema.qnt
```
