# `lfsnode` formal models

- `subtree_split_merge.qnt`: models `cnode` `FsShardTable` leases, per-`lease_epoch`
  WAL chunk rotation, sealing of superseded WAL chunks (`zombie_wal_attempt`),
  zombie-leader fencing, subtree split, merge/dissolve, merge-deadline
  auto-abort (`abort_merge`) with stale-epoch CAS rejection (`zombie_abort_merge`),
  and GC of dissolved shard chunks.

Invariants checked:

- `SingleActiveOwner`
- `UniqueOwnership`
- `DelegationIntegrity`
- `NoLiveChunkDeleted`
- `CommittedDurability`
- `SealFencesZombie`
- `AbortCasFencesZombie`

Suggested mutants (if `quint` is installed):

1. Remove `lease_holder.put(1, 0)` on `commit_merge` -> violates `SingleActiveOwner`.
2. Flip `delegated_to_child` without updating `inode_owner` -> violates `UniqueOwnership`.
3. Add `shard_checkpoint.get(0)` to `deleted_chunks` -> violates `NoLiveChunkDeleted`.
4. Omit sealing `prev_wal` in `acquire_lease` -> violates `SealFencesZombie` on `zombie_wal_attempt`.
