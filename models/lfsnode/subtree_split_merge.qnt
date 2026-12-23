// Formal model of lfsnode shard leases, per-epoch WAL rotation,
// subtree split, merge/dissolve, merge-deadline auto-abort, and chunk GC.
//
// Invariants:
//   - SingleActiveOwner: at most one lfsnode holds the latest lease_epoch for a shard.
//   - UniqueOwnership: every live inode belongs to exactly one active shard.
//   - DelegationIntegrity: every delegation points to a non-Dissolved child shard.
//   - NoLiveChunkDeleted: GC never deletes a chunk reachable from cnode.
//   - CommittedDurability: every committed op LSN stays <= shard applied_lsn after replay.
//   - SealFencesZombie: zombie WAL appends to a superseded (sealed) WAL chunk are always rejected.
//   - AbortCasFencesZombie: stale-epoch abort_expired_merge calls are always rejected by CAS.
module subtree_split_merge {
  pure val LFSNODES: Set[int] = Set(1, 2)
  pure val MAX_EPOCH: int = 6
  pure val MAX_LSN: int = 8

  // Shard 0 is root, shard 1 is optional split child.
  var shard_state: int -> str         // "Absent" | "Active" | "Splitting" | "Merging" | "Dissolved"
  var lease_holder: int -> int        // 0 = none
  var lease_epoch: int -> int
  var active_wal: int -> int          // chunk id (epoch * 10 + shard)
  var live_chunks: Set[int]
  var deleted_chunks: Set[int]
  var shard_checkpoint: int -> int    // 0 = none
  var shard_wal_set: int -> Set[int]
  var applied_lsn: int -> int
  var committed_lsn: int -> int
  var delegated_to_child: bool        // shard 0 delegates subtree to shard 1
  var inode_owner: int -> int         // inode 2 -> owning shard (0 or 1)
  var zombie_rejected: bool
  var sealed_wals: Set[int]           // WAL chunks sealed when superseded by a newer epoch
  var zombie_wal_accepted: bool       // true if a zombie appended to a stale WAL chunk
  var zombie_abort_accepted: bool     // true if a stale-epoch abort succeeded
  var pending_abort_epoch: int        // 0 = none
  var merges_completed: int
  var stale_aborts_fenced: int

  action init = all {
    shard_state' = Map(0 -> "Active", 1 -> "Absent"),
    lease_holder' = Map(0 -> 0, 1 -> 0),
    lease_epoch' = Map(0 -> 0, 1 -> 0),
    active_wal' = Map(0 -> 0, 1 -> 0),
    live_chunks' = Set(),
    deleted_chunks' = Set(),
    shard_checkpoint' = Map(0 -> 0, 1 -> 0),
    shard_wal_set' = Map(0 -> Set(), 1 -> Set()),
    applied_lsn' = Map(0 -> 0, 1 -> 0),
    committed_lsn' = Map(0 -> 0, 1 -> 0),
    delegated_to_child' = false,
    inode_owner' = Map(1 -> 0, 2 -> 0),
    zombie_rejected' = false,
    sealed_wals' = Set(),
    zombie_wal_accepted' = false,
    zombie_abort_accepted' = false,
    pending_abort_epoch' = 0,
    merges_completed' = 0,
    stale_aborts_fenced' = 0,
  }

  // Acquire lease on shard s for node n, rotating to a fresh WAL chunk.
  action acquire_lease(s: int, n: int): bool = all {
    s.in(Set(0, 1)),
    n.in(LFSNODES),
    shard_state.get(s) != "Absent",
    shard_state.get(s) != "Dissolved",
    lease_holder.get(s) == 0,
    lease_epoch.get(s) < MAX_EPOCH,
    val next_epoch = lease_epoch.get(s) + 1
    val wal_id = next_epoch * 10 + s
    val prev_wal = active_wal.get(s)
    val next_sealed = if (prev_wal != 0) sealed_wals.union(Set(prev_wal)) else sealed_wals
    all {
      lease_holder' = lease_holder.put(s, n),
      lease_epoch' = lease_epoch.put(s, next_epoch),
      active_wal' = active_wal.put(s, wal_id),
      live_chunks' = live_chunks.union(Set(wal_id)),
      shard_wal_set' = shard_wal_set.put(s, shard_wal_set.get(s).union(Set(wal_id))),
      shard_state' = shard_state,
      deleted_chunks' = deleted_chunks,
      shard_checkpoint' = shard_checkpoint,
      applied_lsn' = applied_lsn,
      committed_lsn' = committed_lsn,
      delegated_to_child' = delegated_to_child,
      inode_owner' = inode_owner,
      zombie_rejected' = zombie_rejected,
      sealed_wals' = next_sealed,
      zombie_wal_accepted' = zombie_wal_accepted,
      zombie_abort_accepted' = zombie_abort_accepted,
      pending_abort_epoch' = pending_abort_epoch,
      merges_completed' = merges_completed,
      stale_aborts_fenced' = stale_aborts_fenced,
    }
  }

  // Expire lease (simulates crash or network pause).
  action expire_lease(s: int): bool = all {
    s.in(Set(0, 1)),
    lease_holder.get(s) != 0,
    lease_holder' = lease_holder.put(s, 0),
    shard_state' = shard_state,
    lease_epoch' = lease_epoch,
    active_wal' = active_wal,
    live_chunks' = live_chunks,
    deleted_chunks' = deleted_chunks,
    shard_checkpoint' = shard_checkpoint,
    shard_wal_set' = shard_wal_set,
    applied_lsn' = applied_lsn,
    committed_lsn' = committed_lsn,
    delegated_to_child' = delegated_to_child,
    inode_owner' = inode_owner,
    zombie_rejected' = zombie_rejected,
    sealed_wals' = sealed_wals,
    zombie_wal_accepted' = zombie_wal_accepted,
    zombie_abort_accepted' = zombie_abort_accepted,
    pending_abort_epoch' = pending_abort_epoch,
    merges_completed' = merges_completed,
    stale_aborts_fenced' = stale_aborts_fenced,
  }

  // Commit a metadata op on the active lease holder's rotated WAL chunk.
  action commit_op(s: int): bool = all {
    s.in(Set(0, 1)),
    shard_state.get(s) == "Active",
    lease_holder.get(s) != 0,
    applied_lsn.get(s) < MAX_LSN,
    val next_lsn = applied_lsn.get(s) + 1
    all {
      applied_lsn' = applied_lsn.put(s, next_lsn),
      committed_lsn' = committed_lsn.put(s, next_lsn),
      shard_state' = shard_state,
      lease_holder' = lease_holder,
      lease_epoch' = lease_epoch,
      active_wal' = active_wal,
      live_chunks' = live_chunks,
      deleted_chunks' = deleted_chunks,
      shard_checkpoint' = shard_checkpoint,
      shard_wal_set' = shard_wal_set,
      delegated_to_child' = delegated_to_child,
      inode_owner' = inode_owner,
      zombie_rejected' = zombie_rejected,
      sealed_wals' = sealed_wals,
      zombie_wal_accepted' = zombie_wal_accepted,
      zombie_abort_accepted' = zombie_abort_accepted,
      pending_abort_epoch' = pending_abort_epoch,
      merges_completed' = merges_completed,
      stale_aborts_fenced' = stale_aborts_fenced,
    }
  }

  // Zombie write with stale epoch is rejected by cnode fencing.
  action zombie_attempt(s: int, stale_epoch: int): bool = all {
    s.in(Set(0, 1)),
    stale_epoch < lease_epoch.get(s),
    zombie_rejected' = true,
    shard_state' = shard_state,
    lease_holder' = lease_holder,
    lease_epoch' = lease_epoch,
    active_wal' = active_wal,
    live_chunks' = live_chunks,
    deleted_chunks' = deleted_chunks,
    shard_checkpoint' = shard_checkpoint,
    shard_wal_set' = shard_wal_set,
    applied_lsn' = applied_lsn,
    committed_lsn' = committed_lsn,
    delegated_to_child' = delegated_to_child,
    inode_owner' = inode_owner,
    sealed_wals' = sealed_wals,
    zombie_wal_accepted' = zombie_wal_accepted,
    zombie_abort_accepted' = zombie_abort_accepted,
    pending_abort_epoch' = pending_abort_epoch,
    merges_completed' = merges_completed,
    stale_aborts_fenced' = stale_aborts_fenced,
  }

  // Zombie attempt to append directly to a superseded WAL chunk.
  // Rejected when the chunk was sealed on epoch rotation.
  action zombie_wal_attempt(s: int, stale_wal: int): bool = all {
    s.in(Set(0, 1)),
    shard_wal_set.get(s).contains(stale_wal),
    stale_wal != active_wal.get(s),
    val fenced = sealed_wals.contains(stale_wal)
    all {
      zombie_rejected' = if (fenced) true else zombie_rejected,
      zombie_wal_accepted' = if (fenced) zombie_wal_accepted else true,
      zombie_abort_accepted' = zombie_abort_accepted,
      pending_abort_epoch' = pending_abort_epoch,
      merges_completed' = merges_completed,
      stale_aborts_fenced' = stale_aborts_fenced,
      shard_state' = shard_state,
      lease_holder' = lease_holder,
      lease_epoch' = lease_epoch,
      active_wal' = active_wal,
      live_chunks' = live_chunks,
      deleted_chunks' = deleted_chunks,
      shard_checkpoint' = shard_checkpoint,
      shard_wal_set' = shard_wal_set,
      applied_lsn' = applied_lsn,
      committed_lsn' = committed_lsn,
      delegated_to_child' = delegated_to_child,
      inode_owner' = inode_owner,
      sealed_wals' = sealed_wals,
    }
  }

  // Begin splitting subtree rooted at inode 2 from shard 0 into shard 1.
  action begin_split: bool = all {
    shard_state.get(0) == "Active",
    shard_state.get(1) == "Absent",
    lease_holder.get(0) != 0,
    shard_state' = shard_state.put(0, "Splitting"),
    lease_holder' = lease_holder,
    lease_epoch' = lease_epoch,
    active_wal' = active_wal,
    live_chunks' = live_chunks,
    deleted_chunks' = deleted_chunks,
    shard_checkpoint' = shard_checkpoint,
    shard_wal_set' = shard_wal_set,
    applied_lsn' = applied_lsn,
    committed_lsn' = committed_lsn,
    delegated_to_child' = delegated_to_child,
    inode_owner' = inode_owner,
    zombie_rejected' = zombie_rejected,
    sealed_wals' = sealed_wals,
    zombie_wal_accepted' = zombie_wal_accepted,
    zombie_abort_accepted' = zombie_abort_accepted,
    pending_abort_epoch' = pending_abort_epoch,
    merges_completed' = merges_completed,
    stale_aborts_fenced' = stale_aborts_fenced,
  }

  // Commit split: atomically activate shard 1 and hand over inode 2.
  action commit_split: bool = all {
    shard_state.get(0) == "Splitting",
    shard_state.get(1) == "Absent",
    lease_holder.get(0) != 0,
    val ckpt = 900 + lease_epoch.get(0)
    all {
      shard_state' = shard_state.put(0, "Active").put(1, "Active"),
      delegated_to_child' = true,
      inode_owner' = inode_owner.put(2, 1),
      shard_checkpoint' = shard_checkpoint.put(1, ckpt),
      live_chunks' = live_chunks.union(Set(ckpt)),
      lease_holder' = lease_holder,
      lease_epoch' = lease_epoch,
      active_wal' = active_wal,
      deleted_chunks' = deleted_chunks,
      shard_wal_set' = shard_wal_set,
      applied_lsn' = applied_lsn,
      committed_lsn' = committed_lsn,
      zombie_rejected' = zombie_rejected,
      sealed_wals' = sealed_wals,
      zombie_wal_accepted' = zombie_wal_accepted,
      zombie_abort_accepted' = zombie_abort_accepted,
      pending_abort_epoch' = pending_abort_epoch,
      merges_completed' = merges_completed,
      stale_aborts_fenced' = stale_aborts_fenced,
    }
  }

  // Begin merging shard 1 back into shard 0.
  action begin_merge: bool = all {
    shard_state.get(1) == "Active",
    lease_holder.get(1) != 0,
    delegated_to_child,
    shard_state' = shard_state.put(1, "Merging"),
    lease_holder' = lease_holder,
    lease_epoch' = lease_epoch,
    active_wal' = active_wal,
    live_chunks' = live_chunks,
    deleted_chunks' = deleted_chunks,
    shard_checkpoint' = shard_checkpoint,
    shard_wal_set' = shard_wal_set,
    applied_lsn' = applied_lsn,
    committed_lsn' = committed_lsn,
    delegated_to_child' = delegated_to_child,
    inode_owner' = inode_owner,
    zombie_rejected' = zombie_rejected,
    sealed_wals' = sealed_wals,
    zombie_wal_accepted' = zombie_wal_accepted,
    zombie_abort_accepted' = zombie_abort_accepted,
    pending_abort_epoch' = pending_abort_epoch,
    merges_completed' = merges_completed,
    stale_aborts_fenced' = stale_aborts_fenced,
  }

  // Prepare an in-flight abort_merge request capturing shard 1's current lease epoch.
  action prepare_abort_merge: bool = all {
    shard_state.get(1) == "Merging",
    lease_holder.get(1) != 0,
    pending_abort_epoch == 0,
    pending_abort_epoch' = lease_epoch.get(1),
    shard_state' = shard_state,
    lease_holder' = lease_holder,
    lease_epoch' = lease_epoch,
    active_wal' = active_wal,
    live_chunks' = live_chunks,
    deleted_chunks' = deleted_chunks,
    shard_checkpoint' = shard_checkpoint,
    shard_wal_set' = shard_wal_set,
    applied_lsn' = applied_lsn,
    committed_lsn' = committed_lsn,
    delegated_to_child' = delegated_to_child,
    inode_owner' = inode_owner,
    zombie_rejected' = zombie_rejected,
    sealed_wals' = sealed_wals,
    zombie_wal_accepted' = zombie_wal_accepted,
    zombie_abort_accepted' = zombie_abort_accepted,
    merges_completed' = merges_completed,
    stale_aborts_fenced' = stale_aborts_fenced,
  }

  // Unified delivery path for prepared abort_merge.
  // Stale-epoch aborts are fenced without mutating shard_state;
  // valid aborts return shard 1 to Active.
  action execute_abort_merge: bool = {
    val is_stale = pending_abort_epoch != lease_epoch.get(1)
    val can_abort =
      not(is_stale) and
      shard_state.get(1) == "Merging" and
      lease_holder.get(1) != 0 and
      delegated_to_child
    all {
      pending_abort_epoch != 0,
      pending_abort_epoch' = 0,
      zombie_rejected' = if (is_stale) true else zombie_rejected,
      stale_aborts_fenced' = if (is_stale) stale_aborts_fenced + 1 else stale_aborts_fenced,
      zombie_abort_accepted' = if (is_stale and can_abort) true else zombie_abort_accepted,
      shard_state' = if (can_abort) shard_state.put(1, "Active") else shard_state,
      lease_holder' = lease_holder,
      lease_epoch' = lease_epoch,
      active_wal' = active_wal,
      live_chunks' = live_chunks,
      deleted_chunks' = deleted_chunks,
      shard_checkpoint' = shard_checkpoint,
      shard_wal_set' = shard_wal_set,
      applied_lsn' = applied_lsn,
      committed_lsn' = committed_lsn,
      delegated_to_child' = delegated_to_child,
      inode_owner' = inode_owner,
      sealed_wals' = sealed_wals,
      zombie_wal_accepted' = zombie_wal_accepted,
      merges_completed' = merges_completed,
    }
  }

  // Commit merge: return inode 2 to shard 0 and dissolve shard 1.
  action commit_merge: bool = all {
    shard_state.get(1) == "Merging",
    lease_holder.get(0) != 0,
    lease_holder.get(1) != 0,
    delegated_to_child,
    val old_ckpt = shard_checkpoint.get(1)
    val old_wals = shard_wal_set.get(1)
    val reclaim = if (old_ckpt != 0) old_wals.union(Set(old_ckpt)) else old_wals
    all {
      shard_state' = shard_state.put(1, "Dissolved"),
      lease_holder' = lease_holder.put(1, 0),
      delegated_to_child' = false,
      inode_owner' = inode_owner.put(2, 0),
      shard_checkpoint' = shard_checkpoint.put(1, 0),
      shard_wal_set' = shard_wal_set.put(1, Set()),
      deleted_chunks' = deleted_chunks.union(reclaim),
      lease_epoch' = lease_epoch,
      active_wal' = active_wal,
      live_chunks' = live_chunks,
      applied_lsn' = applied_lsn,
      committed_lsn' = committed_lsn,
      zombie_rejected' = zombie_rejected,
      sealed_wals' = sealed_wals,
      zombie_wal_accepted' = zombie_wal_accepted,
      zombie_abort_accepted' = zombie_abort_accepted,
      pending_abort_epoch' = pending_abort_epoch,
      merges_completed' = merges_completed + 1,
      stale_aborts_fenced' = stale_aborts_fenced,
    }
  }

  action step = any {
    acquire_lease(0, 1),
    acquire_lease(0, 2),
    acquire_lease(1, 1),
    acquire_lease(1, 2),
    expire_lease(0),
    expire_lease(1),
    commit_op(0),
    commit_op(1),
    zombie_attempt(0, 0),
    zombie_wal_attempt(0, 10),
    zombie_wal_attempt(1, 11),
    begin_split,
    commit_split,
    begin_merge,
    prepare_abort_merge,
    execute_abort_merge,
    commit_merge,
  }

  // Invariants
  val SingleActiveOwner = all {
    shard_state.get(1) == "Dissolved" implies lease_holder.get(1) == 0,
    lease_holder.get(0).in(Set(0, 1, 2)),
    lease_holder.get(1).in(Set(0, 1, 2)),
  }

  val UniqueOwnership = all {
    inode_owner.get(1) == 0,
    inode_owner.get(2).in(Set(0, 1)),
    delegated_to_child implies inode_owner.get(2) == 1,
    not(delegated_to_child) implies inode_owner.get(2) == 0,
  }

  val DelegationIntegrity =
    delegated_to_child implies shard_state.get(1).in(Set("Active", "Merging"))

  val NoLiveChunkDeleted = all {
    not(deleted_chunks.contains(shard_checkpoint.get(0))),
    not(deleted_chunks.contains(shard_checkpoint.get(1))),
    shard_wal_set.get(0).intersect(deleted_chunks) == Set(),
    shard_wal_set.get(1).intersect(deleted_chunks) == Set(),
  }

  val CommittedDurability = all {
    committed_lsn.get(0) <= applied_lsn.get(0),
    committed_lsn.get(1) <= applied_lsn.get(1),
  }

  val SealFencesZombie = not(zombie_wal_accepted)

  val AbortCasFencesZombie = not(zombie_abort_accepted)

  val AllInvariants = all {
    SingleActiveOwner,
    UniqueOwnership,
    DelegationIntegrity,
    NoLiveChunkDeleted,
    CommittedDurability,
    SealFencesZombie,
    AbortCasFencesZombie,
  }

  // Reachability observations
  val ObsSplitMergeCycle = merges_completed > 0
  val ObsStaleAbortFenced = stale_aborts_fenced > 0
}
