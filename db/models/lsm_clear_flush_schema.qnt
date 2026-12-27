// Formal model of turso-lsm + dbnode ClearPrefix / DropCf, concurrent
// off-lane flush, restart schema-restore rootpage remapping, and stable
// secondary index bindings.
//
// Models:
//   - T0 (shared CF 0, table_id 1), T1 (exclusive CF 1, table_id 2),
//     T2 (sibling on shared CF 0, table_id 3), and secondary index I0
//     attached to T0 (shared CF 0, stable index_id 0, table_id 10).
//   - Ground-truth logical_rows for T0, T1, T2 and logical_idx_rows for I0.
//   - Memtable entries, flushed data SSTs, prefix-clear tombstone SSTs,
//     per-(cf, tid) cleared_prefixes with monotonic clear_gen,
//     pending_cf_drops, uncommitted_dropped_cfs, and per-CF cf_drop_gens.
//   - Off-lane flush that still runs when uncommitted_dropped_cfs is
//     non-empty even if memtables and cleared_prefixes are empty.
//   - Flush completion that drops stale data and tombstone SSTs for CFs
//     dropped since the snapshot, preserves cleared_prefixes whose clear_gen
//     advanced after the snapshot, advances manifest_next_sst_id past every
//     allocated flush/tombstone SST id, and removes only dropped_cfs_snapshot
//     from uncommitted_dropped_cfs.
//   - Restart/reopen rootpage swapping (alphabetical schema restore) with
//     sync_table_bindings rebuilding bindings and restoring I0 via index_id,
//     plus fail-closed rejection of unregistered rootpages.
module lsm_clear_flush_schema {
  // ---- Bounded model parameters ----
  pure val CF_SHARED: int = 0
  pure val CF_EXCL: int = 1
  pure val CFS: Set[int] = Set(0, 1)

  pure val TID_T0: int = 1
  pure val TID_T1: int = 2
  pure val TID_T2: int = 3
  pure val TID_I0: int = 10

  pure val TABLE_IDS: Set[int] = Set(1, 2, 3)
  pure val ALL_TIDS: Set[int] = Set(1, 2, 3, 10)
  pure val KEYS: Set[int] = Set(1, 2)

  pure val RP_POOL: Set[int] = Set(2, 3, 4)
  pure val RP_I0: int = 5
  pure val UNREGISTERED_RP: int = 9
  pure val INDEX_ID_I0: int = 0

  pure val MAX_SEQ: int = 32

  pure def tidCf(tid: int): int =
    if (tid == TID_T1) { CF_EXCL } else { CF_SHARED }

  pure def maxInt(a: int, b: int): int =
    if (a >= b) { a } else { b }

  // ---- Record types ----
  type DataEntry = {
    cf: int,
    tid: int,
    key: int,
    seq: int
  }

  type DataSst = {
    id: int,
    cf: int,
    entries: Set[DataEntry]
  }

  type TombSst = {
    id: int,
    cf: int,
    tid: int,
    max_seq: int
  }

  type ClearMask = {
    clear_gen: int,
    clear_seq: int,
    live_keys: Set[int]
  }

  type ClearSnapEntry = {
    cf: int,
    tid: int,
    clear_gen: int,
    clear_seq: int
  }

  type RootMap = {
    rp_t0: int,
    rp_t1: int,
    rp_t2: int
  }

  // ---- Pure helpers ----
  pure val EMPTY_CLEAR_MASK: ClearMask = {
    clear_gen: 0,
    clear_seq: 0,
    live_keys: Set()
  }

  pure val ALL_ROOT_PERMS: Set[RootMap] = Set(
    { rp_t0: 2, rp_t1: 3, rp_t2: 4 },
    { rp_t0: 2, rp_t1: 4, rp_t2: 3 },
    { rp_t0: 3, rp_t1: 2, rp_t2: 4 },
    { rp_t0: 3, rp_t1: 4, rp_t2: 2 },
    { rp_t0: 4, rp_t1: 2, rp_t2: 3 },
    { rp_t0: 4, rp_t1: 3, rp_t2: 2 }
  )

  pure def tableRoot(m: int -> int, tid: int): int =
    RP_POOL.union(Set(RP_I0)).fold(-1, (acc, rp) =>
      if (m.get(rp) == tid) { rp } else { acc }
    )

  pure def hasClearMask(masks: int -> ClearMask, tid: int): bool =
    masks.get(tid).clear_gen > 0

  pure def isKeyMaskedByClear(masks: int -> ClearMask, tid: int, k: int): bool = {
    val cm = masks.get(tid)
    cm.clear_gen > 0 and not(k.in(cm.live_keys))
  }

  pure def maxSstSeqForKey(ssts: Set[DataSst], cf: int, tid: int, k: int): int =
    ssts
      .filter(s => s.cf == cf)
      .fold(0, (acc, s) =>
        s.entries
          .filter(e => e.tid == tid and e.key == k)
          .fold(acc, (m, e) => maxInt(m, e.seq))
      )

  pure def maxTombSeqForTid(tombs: Set[TombSst], cf: int, tid: int): int =
    tombs
      .filter(t => t.cf == cf and t.tid == tid)
      .fold(0, (acc, t) => maxInt(acc, t.max_seq))

  pure def hasMemKey(mem: Set[DataEntry], cf: int, tid: int, k: int): bool =
    mem.exists(e => e.cf == cf and e.tid == tid and e.key == k)

  pure def readTidKeys(
    mem: Set[DataEntry],
    data_ssts: Set[DataSst],
    tomb_ssts: Set[TombSst],
    masks: int -> ClearMask,
    tid: int
  ): Set[int] = {
    val cf = tidCf(tid)
    KEYS.filter(k => {
      val masked = isKeyMaskedByClear(masks, tid, k)
      if (masked) {
        false
      } else if (hasMemKey(mem, cf, tid, k)) {
        true
      } else {
        val sst_seq = maxSstSeqForKey(data_ssts, cf, tid, k)
        val tomb_seq = maxTombSeqForTid(tomb_ssts, cf, tid)
        sst_seq > 0 and sst_seq > tomb_seq
      }
    })
  }

  // ---- State variables ----
  // Logical ground truth
  var logical_rows: int -> Set[int]
  var logical_idx_rows: Set[int]

  // Physical LSM state
  var next_seq: int
  var mem_entries: Set[DataEntry]
  var manifest_data_ssts: Set[DataSst]
  var manifest_tomb_ssts: Set[TombSst]
  var manifest_next_sst_id: int
  var prev_manifest_next_sst_id: int
  var alloc_next_sst_id: int

  // Prefix-clear and DropCf tracking
  var next_clear_gen: int
  var cleared_prefixes: int -> ClearMask
  var pending_cf_drops: Set[int]
  var uncommitted_dropped_cfs: Set[int]
  var cf_drop_gens: int -> int

  // Off-lane flush snapshot state
  var flush_in_flight: bool
  var flush_data_snap: Set[DataEntry]
  var flush_data_ssts: Set[DataSst]
  var flush_tomb_ssts: Set[TombSst]
  var flush_clear_snap: Set[ClearSnapEntry]
  var flush_cf_drop_gens_snap: int -> int
  var flush_dropped_cfs_snap: Set[int]
  var flush_high_sst_id: int

  // Schema / rootpage bindings (production fail-closed: no auto-register)
  var rootpage_map: int -> int
  var bindings: int -> int
  var index_bindings: int -> int
  var unregistered_accepted: bool

  // Observation counters
  var drop_during_flush_count: int
  var t1_dropped_once: bool
  var reinsert_after_drop_count: int
  var swapped_reopen_count: int
  var reclear_during_flush_count: int

  // ---- Initialization ----
  action init: bool = all {
    logical_rows' = Map(TID_T0 -> Set(), TID_T1 -> Set(), TID_T2 -> Set()),
    logical_idx_rows' = Set(),

    next_seq' = 1,
    mem_entries' = Set(),
    manifest_data_ssts' = Set(),
    manifest_tomb_ssts' = Set(),
    manifest_next_sst_id' = 1,
    prev_manifest_next_sst_id' = 1,
    alloc_next_sst_id' = 1,

    next_clear_gen' = 1,
    cleared_prefixes' = ALL_TIDS.mapBy(_ => EMPTY_CLEAR_MASK),
    pending_cf_drops' = Set(),
    uncommitted_dropped_cfs' = Set(),
    cf_drop_gens' = CFS.mapBy(_ => 0),

    flush_in_flight' = false,
    flush_data_snap' = Set(),
    flush_data_ssts' = Set(),
    flush_tomb_ssts' = Set(),
    flush_clear_snap' = Set(),
    flush_cf_drop_gens_snap' = CFS.mapBy(_ => 0),
    flush_dropped_cfs_snap' = Set(),
    flush_high_sst_id' = 1,

    rootpage_map' = Map(2 -> TID_T0, 3 -> TID_T1, 4 -> TID_T2, 5 -> TID_I0),
    bindings' = Map(2 -> TID_T0, 3 -> TID_T1, 4 -> TID_T2, 5 -> TID_I0),
    index_bindings' = Map(INDEX_ID_I0 -> TID_I0),
    unregistered_accepted' = false,

    drop_during_flush_count' = 0,
    t1_dropped_once' = false,
    reinsert_after_drop_count' = 0,
    swapped_reopen_count' = 0,
    reclear_during_flush_count' = 0
  }

  // ---- Actions ----

  // Insert or overwrite row `k` in table `tid`.
  // Inserts into T0 also maintain secondary index I0 atomically.
  action insertRow(tid: int, k: int): bool = {
    val cf = tidCf(tid)
    val s = next_seq
    val entry: DataEntry = { cf: cf, tid: tid, key: k, seq: s }
    val idx_entry: DataEntry = { cf: CF_SHARED, tid: TID_I0, key: k, seq: s }
    val cleared_mem =
      if (tid == TID_T0) {
        mem_entries.filter(e =>
          not(e.tid == TID_T0 and e.key == k) and
          not(e.tid == TID_I0 and e.key == k)
        )
      } else {
        mem_entries.filter(e => not(e.tid == tid and e.key == k))
      }
    val new_mem =
      if (tid == TID_T0) {
        cleared_mem.union(Set(entry, idx_entry))
      } else {
        cleared_mem.union(Set(entry))
      }
    val cur_mask = cleared_prefixes.get(tid)
    val next_mask =
      if (hasClearMask(cleared_prefixes, tid)) {
        { ...cur_mask, live_keys: cur_mask.live_keys.union(Set(k)) }
      } else {
        cur_mask
      }
    val idx_mask = cleared_prefixes.get(TID_I0)
    val next_idx_mask =
      if (hasClearMask(cleared_prefixes, TID_I0)) {
        { ...idx_mask, live_keys: idx_mask.live_keys.union(Set(k)) }
      } else {
        idx_mask
      }
    val new_masks =
      if (tid == TID_T0) {
        cleared_prefixes.put(TID_T0, next_mask).put(TID_I0, next_idx_mask)
      } else {
        cleared_prefixes.put(tid, next_mask)
      }
    all {
      tid.in(TABLE_IDS),
      k.in(KEYS),
      next_seq < MAX_SEQ,
      logical_rows' = logical_rows.put(tid, logical_rows.get(tid).union(Set(k))),
      logical_idx_rows' =
        if (tid == TID_T0) { logical_idx_rows.union(Set(k)) } else { logical_idx_rows },
      next_seq' = next_seq + 1,
      mem_entries' = new_mem,
      cleared_prefixes' = new_masks,
      reinsert_after_drop_count' =
        if (tid == TID_T1 and t1_dropped_once) {
          reinsert_after_drop_count + 1
        } else {
          reinsert_after_drop_count
        },
      manifest_data_ssts' = manifest_data_ssts,
      manifest_tomb_ssts' = manifest_tomb_ssts,
      manifest_next_sst_id' = manifest_next_sst_id,
      prev_manifest_next_sst_id' = prev_manifest_next_sst_id,
      alloc_next_sst_id' = alloc_next_sst_id,
      next_clear_gen' = next_clear_gen,
      pending_cf_drops' = pending_cf_drops,
      uncommitted_dropped_cfs' = uncommitted_dropped_cfs,
      cf_drop_gens' = cf_drop_gens,
      flush_in_flight' = flush_in_flight,
      flush_data_snap' = flush_data_snap,
      flush_data_ssts' = flush_data_ssts,
      flush_tomb_ssts' = flush_tomb_ssts,
      flush_clear_snap' = flush_clear_snap,
      flush_cf_drop_gens_snap' = flush_cf_drop_gens_snap,
      flush_dropped_cfs_snap' = flush_dropped_cfs_snap,
      flush_high_sst_id' = flush_high_sst_id,
      rootpage_map' = rootpage_map,
      bindings' = bindings,
      index_bindings' = index_bindings,
      unregistered_accepted' = unregistered_accepted,
      drop_during_flush_count' = drop_during_flush_count,
      t1_dropped_once' = t1_dropped_once,
      swapped_reopen_count' = swapped_reopen_count,
      reclear_during_flush_count' = reclear_during_flush_count
    }
  }

  // Truncate T0 (shared CF 0) via ClearPrefix, leaving sibling T2 intact.
  // Also clears T0's attached secondary index I0.
  action truncateShared: bool = {
    val g0 = next_clear_gen
    val g1 = next_clear_gen + 1
    val s = next_seq
    val reclear_hit =
      flush_in_flight and
      flush_clear_snap.exists(c => c.cf == CF_SHARED and c.tid == TID_T0)
    all {
      next_seq < MAX_SEQ,
      logical_rows' = logical_rows.put(TID_T0, Set()),
      logical_idx_rows' = Set(),
      next_seq' = next_seq + 1,
      mem_entries' = mem_entries.filter(e =>
        e.tid != TID_T0 and e.tid != TID_I0
      ),
      next_clear_gen' = next_clear_gen + 2,
      cleared_prefixes' = cleared_prefixes
        .put(TID_T0, { clear_gen: g0, clear_seq: s, live_keys: Set() })
        .put(TID_I0, { clear_gen: g1, clear_seq: s, live_keys: Set() }),
      reclear_during_flush_count' =
        if (reclear_hit) { reclear_during_flush_count + 1 } else { reclear_during_flush_count },
      manifest_data_ssts' = manifest_data_ssts,
      manifest_tomb_ssts' = manifest_tomb_ssts,
      manifest_next_sst_id' = manifest_next_sst_id,
      prev_manifest_next_sst_id' = prev_manifest_next_sst_id,
      alloc_next_sst_id' = alloc_next_sst_id,
      pending_cf_drops' = pending_cf_drops,
      uncommitted_dropped_cfs' = uncommitted_dropped_cfs,
      cf_drop_gens' = cf_drop_gens,
      flush_in_flight' = flush_in_flight,
      flush_data_snap' = flush_data_snap,
      flush_data_ssts' = flush_data_ssts,
      flush_tomb_ssts' = flush_tomb_ssts,
      flush_clear_snap' = flush_clear_snap,
      flush_cf_drop_gens_snap' = flush_cf_drop_gens_snap,
      flush_dropped_cfs_snap' = flush_dropped_cfs_snap,
      flush_high_sst_id' = flush_high_sst_id,
      rootpage_map' = rootpage_map,
      bindings' = bindings,
      index_bindings' = index_bindings,
      unregistered_accepted' = unregistered_accepted,
      drop_during_flush_count' = drop_during_flush_count,
      t1_dropped_once' = t1_dropped_once,
      reinsert_after_drop_count' = reinsert_after_drop_count,
      swapped_reopen_count' = swapped_reopen_count
    }
  }

  // Truncate T1 (exclusive CF 1) via DropCf.
  action truncateExclusive: bool = {
    val new_drop_gen = cf_drop_gens.get(CF_EXCL) + 1
    all {
      next_seq < MAX_SEQ,
      logical_rows' = logical_rows.put(TID_T1, Set()),
      next_seq' = next_seq + 1,
      mem_entries' = mem_entries.filter(e => e.cf != CF_EXCL),
      manifest_data_ssts' = manifest_data_ssts.filter(s => s.cf != CF_EXCL),
      manifest_tomb_ssts' = manifest_tomb_ssts.filter(t => t.cf != CF_EXCL),
      cleared_prefixes' = cleared_prefixes.put(TID_T1, EMPTY_CLEAR_MASK),
      cf_drop_gens' = cf_drop_gens.put(CF_EXCL, new_drop_gen),
      uncommitted_dropped_cfs' = uncommitted_dropped_cfs.union(Set(CF_EXCL)),
      pending_cf_drops' =
        if (flush_in_flight) {
          pending_cf_drops.union(Set(CF_EXCL))
        } else {
          pending_cf_drops
        },
      drop_during_flush_count' =
        if (flush_in_flight) { drop_during_flush_count + 1 } else { drop_during_flush_count },
      t1_dropped_once' = true,
      logical_idx_rows' = logical_idx_rows,
      manifest_next_sst_id' = manifest_next_sst_id,
      prev_manifest_next_sst_id' = prev_manifest_next_sst_id,
      alloc_next_sst_id' = alloc_next_sst_id,
      next_clear_gen' = next_clear_gen,
      flush_in_flight' = flush_in_flight,
      flush_data_snap' = flush_data_snap,
      flush_data_ssts' = flush_data_ssts,
      flush_tomb_ssts' = flush_tomb_ssts,
      flush_clear_snap' = flush_clear_snap,
      flush_cf_drop_gens_snap' = flush_cf_drop_gens_snap,
      flush_dropped_cfs_snap' = flush_dropped_cfs_snap,
      flush_high_sst_id' = flush_high_sst_id,
      rootpage_map' = rootpage_map,
      bindings' = bindings,
      index_bindings' = index_bindings,
      unregistered_accepted' = unregistered_accepted,
      reinsert_after_drop_count' = reinsert_after_drop_count,
      swapped_reopen_count' = swapped_reopen_count,
      reclear_during_flush_count' = reclear_during_flush_count
    }
  }

  // Start an off-lane flush. Critically, this MUST proceed even when
  // mem_entries and cleared_prefixes are empty if uncommitted_dropped_cfs
  // is non-empty, so DropCf is durably committed.
  action startOfflaneFlush: bool = {
    val has_clears = ALL_TIDS.exists(tid => hasClearMask(cleared_prefixes, tid))
    val has_drops = uncommitted_dropped_cfs.size() > 0
    val shared_mem = mem_entries.filter(e => e.cf == CF_SHARED)
    val excl_mem = mem_entries.filter(e => e.cf == CF_EXCL)
    val id0 = alloc_next_sst_id
    val ds_shared: Set[DataSst] =
      if (shared_mem.size() > 0) {
        Set({ id: id0, cf: CF_SHARED, entries: shared_mem })
      } else {
        Set()
      }
    val id1 = id0 + ds_shared.size()
    val ds_excl: Set[DataSst] =
      if (excl_mem.size() > 0) {
        Set({ id: id1, cf: CF_EXCL, entries: excl_mem })
      } else {
        Set()
      }
    val base_tomb_id = id1 + ds_excl.size()
    val t0_active = hasClearMask(cleared_prefixes, TID_T0)
    val t1_active = hasClearMask(cleared_prefixes, TID_T1)
    val t2_active = hasClearMask(cleared_prefixes, TID_T2)
    val i0_active = hasClearMask(cleared_prefixes, TID_I0)
    val tomb_t0: Set[TombSst] =
      if (t0_active) {
        Set({
          id: base_tomb_id,
          cf: CF_SHARED,
          tid: TID_T0,
          max_seq: cleared_prefixes.get(TID_T0).clear_seq
        })
      } else {
        Set()
      }
    val id_t1 = base_tomb_id + tomb_t0.size()
    val tomb_t1: Set[TombSst] =
      if (t1_active) {
        Set({
          id: id_t1,
          cf: CF_EXCL,
          tid: TID_T1,
          max_seq: cleared_prefixes.get(TID_T1).clear_seq
        })
      } else {
        Set()
      }
    val id_t2 = id_t1 + tomb_t1.size()
    val tomb_t2: Set[TombSst] =
      if (t2_active) {
        Set({
          id: id_t2,
          cf: CF_SHARED,
          tid: TID_T2,
          max_seq: cleared_prefixes.get(TID_T2).clear_seq
        })
      } else {
        Set()
      }
    val id_i0 = id_t2 + tomb_t2.size()
    val tomb_i0: Set[TombSst] =
      if (i0_active) {
        Set({
          id: id_i0,
          cf: CF_SHARED,
          tid: TID_I0,
          max_seq: cleared_prefixes.get(TID_I0).clear_seq
        })
      } else {
        Set()
      }
    val next_id = id_i0 + tomb_i0.size()
    val clear_snap: Set[ClearSnapEntry] =
      ALL_TIDS
        .filter(tid => hasClearMask(cleared_prefixes, tid))
        .map(tid => {
          cf: tidCf(tid),
          tid: tid,
          clear_gen: cleared_prefixes.get(tid).clear_gen,
          clear_seq: cleared_prefixes.get(tid).clear_seq
        })
    all {
      not(flush_in_flight),
      mem_entries.size() > 0 or has_clears or has_drops,
      flush_in_flight' = true,
      flush_data_snap' = mem_entries,
      flush_data_ssts' = ds_shared.union(ds_excl),
      flush_tomb_ssts' = tomb_t0.union(tomb_t1).union(tomb_t2).union(tomb_i0),
      flush_clear_snap' = clear_snap,
      flush_cf_drop_gens_snap' = cf_drop_gens,
      flush_dropped_cfs_snap' = uncommitted_dropped_cfs,
      flush_high_sst_id' = next_id,
      alloc_next_sst_id' = next_id,
      logical_rows' = logical_rows,
      logical_idx_rows' = logical_idx_rows,
      next_seq' = next_seq,
      mem_entries' = mem_entries,
      manifest_data_ssts' = manifest_data_ssts,
      manifest_tomb_ssts' = manifest_tomb_ssts,
      manifest_next_sst_id' = manifest_next_sst_id,
      prev_manifest_next_sst_id' = prev_manifest_next_sst_id,
      next_clear_gen' = next_clear_gen,
      cleared_prefixes' = cleared_prefixes,
      pending_cf_drops' = pending_cf_drops,
      uncommitted_dropped_cfs' = uncommitted_dropped_cfs,
      cf_drop_gens' = cf_drop_gens,
      rootpage_map' = rootpage_map,
      bindings' = bindings,
      index_bindings' = index_bindings,
      unregistered_accepted' = unregistered_accepted,
      drop_during_flush_count' = drop_during_flush_count,
      t1_dropped_once' = t1_dropped_once,
      reinsert_after_drop_count' = reinsert_after_drop_count,
      swapped_reopen_count' = swapped_reopen_count,
      reclear_during_flush_count' = reclear_during_flush_count
    }
  }

  // Complete the in-flight off-lane flush and merge results safely.
  action completeOfflaneFlush: bool = {
    val stale_cfs = CFS.filter(cf =>
      cf.in(pending_cf_drops) or
      cf_drop_gens.get(cf) != flush_cf_drop_gens_snap.get(cf)
    )
    val valid_data_ssts = flush_data_ssts.filter(s => not(s.cf.in(stale_cfs)))
    val valid_tomb_ssts = flush_tomb_ssts.filter(t => not(t.cf.in(stale_cfs)))
    val surviving_mem = mem_entries.exclude(flush_data_snap)
    val pruned_masks = ALL_TIDS.mapBy(tid => {
      val cur = cleared_prefixes.get(tid)
      val snap_matches = flush_clear_snap.exists(c =>
        c.tid == tid and c.clear_gen == cur.clear_gen
      )
      if (snap_matches) { EMPTY_CLEAR_MASK } else { cur }
    })
    val next_manifest_id = maxInt(manifest_next_sst_id, flush_high_sst_id)
    all {
      flush_in_flight,
      flush_in_flight' = false,
      manifest_data_ssts' = manifest_data_ssts.union(valid_data_ssts),
      manifest_tomb_ssts' = manifest_tomb_ssts.union(valid_tomb_ssts),
      mem_entries' = surviving_mem,
      cleared_prefixes' = pruned_masks,
      prev_manifest_next_sst_id' = manifest_next_sst_id,
      manifest_next_sst_id' = next_manifest_id,
      uncommitted_dropped_cfs' = uncommitted_dropped_cfs.exclude(flush_dropped_cfs_snap),
      pending_cf_drops' = Set(),
      flush_data_snap' = Set(),
      flush_data_ssts' = Set(),
      flush_tomb_ssts' = Set(),
      flush_clear_snap' = Set(),
      flush_cf_drop_gens_snap' = CFS.mapBy(_ => 0),
      flush_dropped_cfs_snap' = Set(),
      flush_high_sst_id' = next_manifest_id,
      logical_rows' = logical_rows,
      logical_idx_rows' = logical_idx_rows,
      next_seq' = next_seq,
      alloc_next_sst_id' = alloc_next_sst_id,
      next_clear_gen' = next_clear_gen,
      cf_drop_gens' = cf_drop_gens,
      rootpage_map' = rootpage_map,
      bindings' = bindings,
      index_bindings' = index_bindings,
      unregistered_accepted' = unregistered_accepted,
      drop_during_flush_count' = drop_during_flush_count,
      t1_dropped_once' = t1_dropped_once,
      reinsert_after_drop_count' = reinsert_after_drop_count,
      swapped_reopen_count' = swapped_reopen_count,
      reclear_during_flush_count' = reclear_during_flush_count
    }
  }

  // Reopen shard: restore schema possibly assigning permuted rootpages to
  // T0/T1/T2 (alphabetical restore_sqlite_schema), restore I0 using its
  // stable index_id binding, and run sync_table_bindings to rebuild bindings.
  action reopenShard: bool = {
    nondet perm = ALL_ROOT_PERMS.oneOf()
    val new_rp_map: int -> int = Map(
      perm.rp_t0 -> TID_T0,
      perm.rp_t1 -> TID_T1,
      perm.rp_t2 -> TID_T2,
      RP_I0 -> index_bindings.get(INDEX_ID_I0)
    )
    val swapped = new_rp_map != rootpage_map
    all {
      not(flush_in_flight),
      rootpage_map' = new_rp_map,
      bindings' = new_rp_map,
      swapped_reopen_count' =
        if (swapped) { swapped_reopen_count + 1 } else { swapped_reopen_count },
      logical_rows' = logical_rows,
      logical_idx_rows' = logical_idx_rows,
      next_seq' = next_seq,
      mem_entries' = mem_entries,
      manifest_data_ssts' = manifest_data_ssts,
      manifest_tomb_ssts' = manifest_tomb_ssts,
      manifest_next_sst_id' = manifest_next_sst_id,
      prev_manifest_next_sst_id' = prev_manifest_next_sst_id,
      alloc_next_sst_id' = alloc_next_sst_id,
      next_clear_gen' = next_clear_gen,
      cleared_prefixes' = cleared_prefixes,
      pending_cf_drops' = pending_cf_drops,
      uncommitted_dropped_cfs' = uncommitted_dropped_cfs,
      cf_drop_gens' = cf_drop_gens,
      flush_in_flight' = flush_in_flight,
      flush_data_snap' = flush_data_snap,
      flush_data_ssts' = flush_data_ssts,
      flush_tomb_ssts' = flush_tomb_ssts,
      flush_clear_snap' = flush_clear_snap,
      flush_cf_drop_gens_snap' = flush_cf_drop_gens_snap,
      flush_dropped_cfs_snap' = flush_dropped_cfs_snap,
      flush_high_sst_id' = flush_high_sst_id,
      index_bindings' = index_bindings,
      unregistered_accepted' = unregistered_accepted,
      drop_during_flush_count' = drop_during_flush_count,
      t1_dropped_once' = t1_dropped_once,
      reinsert_after_drop_count' = reinsert_after_drop_count,
      reclear_during_flush_count' = reclear_during_flush_count
    }
  }

  // Attempt to open a cursor on an unregistered rootpage. Production engines
  // have auto_register_bindings = false and must fail closed.
  action accessUnregisteredRoot: bool = {
    val auto_register = false
    val allowed = UNREGISTERED_RP.in(bindings.keys()) or auto_register
    all {
      unregistered_accepted' = (unregistered_accepted or allowed),
      logical_rows' = logical_rows,
      logical_idx_rows' = logical_idx_rows,
      next_seq' = next_seq,
      mem_entries' = mem_entries,
      manifest_data_ssts' = manifest_data_ssts,
      manifest_tomb_ssts' = manifest_tomb_ssts,
      manifest_next_sst_id' = manifest_next_sst_id,
      prev_manifest_next_sst_id' = prev_manifest_next_sst_id,
      alloc_next_sst_id' = alloc_next_sst_id,
      next_clear_gen' = next_clear_gen,
      cleared_prefixes' = cleared_prefixes,
      pending_cf_drops' = pending_cf_drops,
      uncommitted_dropped_cfs' = uncommitted_dropped_cfs,
      cf_drop_gens' = cf_drop_gens,
      flush_in_flight' = flush_in_flight,
      flush_data_snap' = flush_data_snap,
      flush_data_ssts' = flush_data_ssts,
      flush_tomb_ssts' = flush_tomb_ssts,
      flush_clear_snap' = flush_clear_snap,
      flush_cf_drop_gens_snap' = flush_cf_drop_gens_snap,
      flush_dropped_cfs_snap' = flush_dropped_cfs_snap,
      flush_high_sst_id' = flush_high_sst_id,
      rootpage_map' = rootpage_map,
      bindings' = bindings,
      index_bindings' = index_bindings,
      drop_during_flush_count' = drop_during_flush_count,
      t1_dropped_once' = t1_dropped_once,
      reinsert_after_drop_count' = reinsert_after_drop_count,
      swapped_reopen_count' = swapped_reopen_count,
      reclear_during_flush_count' = reclear_during_flush_count
    }
  }

  // ---- Next-state relation ----
  action step: bool = any {
    nondet tid = TABLE_IDS.oneOf()
    nondet k = KEYS.oneOf()
    insertRow(tid, k),
    truncateShared,
    truncateExclusive,
    startOfflaneFlush,
    completeOfflaneFlush,
    reopenShard,
    accessUnregisteredRoot
  }

  // ---- Invariants ----

  // Reading T0, T1, T2, and I0 via rootpage_map -> bindings yields exact
  // logical_rows / logical_idx_rows.
  val StorageMatchesLogical: bool = all {
    TABLE_IDS.forall(tid => {
      val rp = tableRoot(rootpage_map, tid)
      all {
        rp.in(bindings.keys()),
        val bound_tid = bindings.get(rp)
        readTidKeys(
          mem_entries,
          manifest_data_ssts,
          manifest_tomb_ssts,
          cleared_prefixes,
          bound_tid
        ) == logical_rows.get(tid)
      }
    }),
    {
      val idx_rp = tableRoot(rootpage_map, TID_I0)
      all {
        idx_rp.in(bindings.keys()),
        index_bindings.get(INDEX_ID_I0) == TID_I0,
        val bound_idx_tid = bindings.get(idx_rp)
        all {
          readTidKeys(
            mem_entries,
            manifest_data_ssts,
            manifest_tomb_ssts,
            cleared_prefixes,
            bound_idx_tid
          ) == logical_idx_rows,
          logical_idx_rows == logical_rows.get(TID_T0)
        }
      }
    }
  }

  // Truncating T0 on shared CF 0 never deletes sibling T2's rows.
  val SiblingIntact: bool =
    readTidKeys(
      mem_entries,
      manifest_data_ssts,
      manifest_tomb_ssts,
      cleared_prefixes,
      TID_T2
    ) == logical_rows.get(TID_T2)

  // Unregistered rootpage accesses always fail closed.
  val UnregisteredRootRejected: bool = not(unregistered_accepted)

  // manifest_next_sst_id never regresses and strictly exceeds every live SST id.
  val NextSstIdMonotonic: bool = all {
    manifest_next_sst_id >= prev_manifest_next_sst_id,
    manifest_data_ssts.forall(s => s.id < manifest_next_sst_id),
    manifest_tomb_ssts.forall(t => t.id < manifest_next_sst_id),
    alloc_next_sst_id >= manifest_next_sst_id
  }

  val AllInvariants: bool = all {
    StorageMatchesLogical,
    SiblingIntact,
    UnregisteredRootRejected,
    NextSstIdMonotonic
  }

  // ---- Observations (run separately from --invariant) ----
  val ObsDropCfWithConcurrentFlush: bool = drop_during_flush_count > 0
  val ObsReinsertAfterDropCf: bool = reinsert_after_drop_count > 0
  val ObsReopenWithSwappedRootpages: bool = swapped_reopen_count > 0
  val ObsConcurrentReclearPreserved: bool = reclear_during_flush_count > 0
}
