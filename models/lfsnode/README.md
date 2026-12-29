# `lfsnode` Quint Models

Formal specifications for `lfsnode` shard lease fencing, subtree split/merge,
shared-chunk reflinks, atomic `pending_gc` staging, and fail-closed GC.

## Why Quint + Reachability + Counterexamples (and Not Only Unit/Chaos Tests)

- Multi-actor shard ownership transitions (split, merge, merge auto-abort,
  zombie lease holders) and crash/unreachable-peer GC retries hide subtle
  data-loss bugs under rare interleavings.
- Reachability observations verify that stale aborts, shared-chunk unlinks,
  fail-closed GC retries, and post-crash `pending_gc` draining actually execute
  during simulation rather than passing vacuously.
- Quint narrows the state-machine design space cheaply before relying on
  full multi-process e2e and crash-recovery tests.

## Specs

| File | What it models |
| --- | --- |
| `models/lfsnode/subtree_split_merge.qnt` | `cnode` `FsShardTable` leases, per-`lease_epoch` WAL chunk rotation, sealing of superseded WAL chunks (`zombie_wal_attempt`), zombie-leader fencing, subtree split, merge/dissolve, merge-deadline auto-abort (`abort_merge`) with stale-epoch CAS rejection (`zombie_abort_merge`), and GC of dissolved shard chunks. |
| `models/lfsnode/reflink_pending_gc.qnt` | Hardlinks and reflinks (shared backing chunks), atomic `pending_gc` staging inside the `unlink` metadata commit, asynchronous `startGc` / `finishGc` that fail closed when `snode` is unhealthy, and `crashAndResume` (`resume_pending_gc`). |

## Invariants (`AllInvariants`)

`subtree_split_merge.qnt`:

- `SingleActiveOwner`
- `UniqueOwnership`
- `DelegationIntegrity`
- `NoLiveChunkDeleted`
- `CommittedDurability`
- `SealFencesZombie`
- `AbortCasFencesZombie`

`reflink_pending_gc.qnt`:

- `RefcountMatchesLiveInodes`: `chunk_refcount[c]` equals live inodes referencing `c`.
- `NoLiveChunkInPendingOrDeleted`: no chunk with `chunk_refcount > 0` enters `pending_gc` or `deleted_chunks`, and every live chunk stays in `stored_chunks`.
- `PendingGcDisjointFromDeleted`: `pending_gc` and `deleted_chunks` never overlap.
- `NoOrphanUnreferencedChunk`: every stored chunk either has `chunk_refcount > 0` or is staged in `pending_gc`.

## Reachability Observations Checked by `scripts/quint.sh`

- `subtree_split_merge.qnt`:
  - `ObsSplitMergeCycle`
  - `ObsStaleAbortFenced`
- `reflink_pending_gc.qnt`:
  - `ObsReflinkSharedSurvivedUnlink`
  - `ObsFailClosedGcRetry`
  - `ObsCrashDrainedPendingGc`

## Suggested Mutants

1. Remove `lease_holder.put(1, 0)` on `commit_merge` -> violates `SingleActiveOwner`.
2. Flip `delegated_to_child` without updating `inode_owner` -> violates `UniqueOwnership`.
3. Add `shard_checkpoint.get(0)` to `deleted_chunks` -> violates `NoLiveChunkDeleted`.
4. Omit sealing `prev_wal` in `acquire_lease` -> violates `SealFencesZombie` on `zombie_wal_attempt`.
5. Delete directly inside `unlinkFile` when `snode` is unhealthy -> violates `NoOrphanUnreferencedChunk` or `NoLiveChunkInPendingOrDeleted`.

## Running

```bash
bash scripts/quint.sh --quick
# or full gate:
just quint
```
