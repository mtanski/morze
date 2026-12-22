/// Multi-lane fixed-unit extent store (`UnitManager` + `M` `RedbMetaStore`
/// shards + `K` lock-free lanes + `EpochFence` + async discard).
///
/// Models:
///   - `M` shards, `K` lanes (`lane = shard % K`), dynamic `K` restart resharding
///   - `UnitManager` free pool, per-lane SPSC `standby` caches, off-lane
///     `in_discard` state, and `pending_release` SPSC queue
///   - Strict `data_fsync -> redb commit` ordering on `APPEND`/`SEAL`
///   - Strict `durable DELETE -> push to UnitManager -> async discard -> free pool`
///     ordering with crashes at any step
///   - `EpochFence` (`map_epoch` monotonic advance + stale write rejection)
///
/// Mirrors:
///   - `docs/architecture/multi-lane-storage.md`
module extent_store {
  // ---- Bounded model parameters ----
  pure val NUM_SHARDS: int = 4
  pure val SHARDS: Set[int] = Set(0, 1, 2, 3)
  pure val VALID_K: Set[int] = Set(1, 2, 4)
  pure val ALL_UNITS: Set[int] = Set(1, 2, 3, 4, 5, 6)
  pure val ALL_CHUNKS: Set[int] = Set(1, 2, 3, 4)
  pure val MAX_EPOCH: int = 3

  // ---- Pure placement helpers ----
  pure def chunk_shard(c: int): int = c % NUM_SHARDS
  pure def shard_lane(s: int, k: int): int = s % k

  pure val empty_standby_map: int -> Set[int] =
    SHARDS.mapBy(_ => Set())

  pure val empty_chunk_units_map: int -> Set[int] =
    ALL_CHUNKS.mapBy(_ => Set())

  pure val empty_chunk_sealed_map: int -> bool =
    ALL_CHUNKS.mapBy(_ => false)

  pure def union_chunk_units(m: int -> Set[int]): Set[int] =
    ALL_CHUNKS.fold(Set(), (acc, c) => acc.union(m.get(c)))

  pure def union_standby_units(m: int -> Set[int]): Set[int] =
    SHARDS.fold(Set(), (acc, l) => acc.union(m.get(l)))

  pure def pending_unit_set(u: int): Set[int] =
    if (u == 0) { Set() } else { Set(u) }

  // ---- State variables ----
  var k_lanes: int
  var map_epoch: int
  var rejected_stale_epochs: Set[int]
  var stale_write_accepted: bool

  // Unit lifecycle pools
  var free_pool: Set[int]
  var standby: int -> Set[int]
  var pending_release: Set[int]
  var in_discard: Set[int]
  var deleted_units: Set[int]

  // In-flight APPEND staging (models `data_fsync -> redb commit`)
  var pending_append_unit: int
  var pending_append_chunk: int
  var pending_append_fsynced: bool
  var pending_append_epoch: int
  var in_flight_stale_fenced: int
  var restarts: int

  // Durable `RedbMetaStore` state (survives crashes)
  var durable_chunk_units: int -> Set[int]
  var durable_chunk_sealed: int -> bool

  // External ACK tracking (survives crashes unless explicitly deleted)
  var acked_chunks: Set[int]
  var acked_units: Set[int]

  // Crash state
  var crashed: bool

  // ---- Initialization ----
  action init: bool = {
    nondet k = VALID_K.oneOf()
    all {
      k_lanes' = k,
      map_epoch' = 1,
      rejected_stale_epochs' = Set(),
      stale_write_accepted' = false,
      free_pool' = ALL_UNITS,
      standby' = empty_standby_map,
      pending_release' = Set(),
      in_discard' = Set(),
      deleted_units' = Set(),
      pending_append_unit' = 0,
      pending_append_chunk' = 0,
      pending_append_fsynced' = false,
      pending_append_epoch' = 0,
      in_flight_stale_fenced' = 0,
      restarts' = 0,
      durable_chunk_units' = empty_chunk_units_map,
      durable_chunk_sealed' = empty_chunk_sealed_map,
      acked_chunks' = Set(),
      acked_units' = Set(),
      crashed' = false,
    }
  }

  // ---- Actions ----

  /// `UnitManager` grants one free unit over SPSC to lane `l`.
  action grant_standby: bool = {
    nondet u = free_pool.oneOf()
    nondet l = SHARDS.oneOf()
    all {
      not(crashed),
      l < k_lanes,
      free_pool != Set(),
      free_pool' = free_pool.exclude(Set(u)),
      standby' = standby.set(l, standby.get(l).union(Set(u))),
      k_lanes' = k_lanes,
      map_epoch' = map_epoch,
      rejected_stale_epochs' = rejected_stale_epochs,
      stale_write_accepted' = stale_write_accepted,
      pending_release' = pending_release,
      in_discard' = in_discard,
      deleted_units' = deleted_units,
      pending_append_unit' = pending_append_unit,
      pending_append_chunk' = pending_append_chunk,
      pending_append_fsynced' = pending_append_fsynced,
      pending_append_epoch' = pending_append_epoch,
      in_flight_stale_fenced' = in_flight_stale_fenced,
      restarts' = restarts,
      durable_chunk_units' = durable_chunk_units,
      durable_chunk_sealed' = durable_chunk_sealed,
      acked_chunks' = acked_chunks,
      acked_units' = acked_units,
      crashed' = crashed,
    }
  }

  /// Begin an `APPEND` on chunk `c` with sender epoch `req_epoch`.
  /// Stale epochs are rejected by `EpochFence`.
  action begin_append: bool = {
    nondet c = ALL_CHUNKS.oneOf()
    nondet req_epoch = 1.to(MAX_EPOCH).oneOf()
    val lane = shard_lane(chunk_shard(c), k_lanes)
    val lane_units = standby.get(lane)
    all {
      not(crashed),
      if (req_epoch < map_epoch) {
        all {
          rejected_stale_epochs' = rejected_stale_epochs.union(Set(req_epoch)),
          standby' = standby,
          pending_append_unit' = pending_append_unit,
          pending_append_chunk' = pending_append_chunk,
          pending_append_fsynced' = pending_append_fsynced,
          pending_append_epoch' = pending_append_epoch,
        }
      } else {
        nondet u = lane_units.oneOf()
        all {
          req_epoch == map_epoch,
          pending_append_unit == 0,
          not(durable_chunk_sealed.get(c)),
          lane_units != Set(),
          standby' = standby.set(lane, lane_units.exclude(Set(u))),
          pending_append_unit' = u,
          pending_append_chunk' = c,
          pending_append_fsynced' = false,
          pending_append_epoch' = req_epoch,
          rejected_stale_epochs' = rejected_stale_epochs,
        }
      },
      k_lanes' = k_lanes,
      map_epoch' = map_epoch,
      stale_write_accepted' = stale_write_accepted,
      in_flight_stale_fenced' = in_flight_stale_fenced,
      restarts' = restarts,
      free_pool' = free_pool,
      pending_release' = pending_release,
      in_discard' = in_discard,
      deleted_units' = deleted_units,
      durable_chunk_units' = durable_chunk_units,
      durable_chunk_sealed' = durable_chunk_sealed,
      acked_chunks' = acked_chunks,
      acked_units' = acked_units,
      crashed' = crashed,
    }
  }

  /// Complete `data_fsync` for the in-flight `APPEND` before `redb` commit.
  action fsync_append_data: bool = all {
    not(crashed),
    pending_append_unit != 0,
    not(pending_append_fsynced),
    pending_append_fsynced' = true,
    k_lanes' = k_lanes,
    map_epoch' = map_epoch,
    rejected_stale_epochs' = rejected_stale_epochs,
    stale_write_accepted' = stale_write_accepted,
    free_pool' = free_pool,
    standby' = standby,
    pending_release' = pending_release,
    in_discard' = in_discard,
    deleted_units' = deleted_units,
    pending_append_unit' = pending_append_unit,
    pending_append_chunk' = pending_append_chunk,
    pending_append_epoch' = pending_append_epoch,
    in_flight_stale_fenced' = in_flight_stale_fenced,
    restarts' = restarts,
    durable_chunk_units' = durable_chunk_units,
    durable_chunk_sealed' = durable_chunk_sealed,
    acked_chunks' = acked_chunks,
    acked_units' = acked_units,
    crashed' = crashed,
  }

  /// Commit the fsynced `APPEND` into the owning shard's `RedbMetaStore` and ACK.
  /// Enforces `EpochFence` against current `map_epoch`.
  action commit_append: bool = {
    val c = pending_append_chunk
    val u = pending_append_unit
    val ep = pending_append_epoch
    all {
      not(crashed),
      u != 0,
      pending_append_fsynced,
      if (ep < map_epoch) {
        all {
          durable_chunk_units' = durable_chunk_units,
          acked_chunks' = acked_chunks,
          acked_units' = acked_units,
          free_pool' = free_pool.union(Set(u)),
          rejected_stale_epochs' = rejected_stale_epochs.union(Set(ep)),
          in_flight_stale_fenced' = in_flight_stale_fenced + 1,
          stale_write_accepted' = stale_write_accepted,
        }
      } else if (ep == map_epoch) {
        all {
          durable_chunk_units' = durable_chunk_units.set(c, durable_chunk_units.get(c).union(Set(u))),
          acked_chunks' = acked_chunks.union(Set(c)),
          acked_units' = acked_units.union(Set(u)),
          free_pool' = free_pool,
          rejected_stale_epochs' = rejected_stale_epochs,
          in_flight_stale_fenced' = in_flight_stale_fenced,
          stale_write_accepted' = stale_write_accepted,
        }
      } else {
        all {
          durable_chunk_units' = durable_chunk_units,
          acked_chunks' = acked_chunks,
          acked_units' = acked_units,
          free_pool' = free_pool.union(Set(u)),
          rejected_stale_epochs' = rejected_stale_epochs,
          in_flight_stale_fenced' = in_flight_stale_fenced,
          stale_write_accepted' = true,
        }
      },
      pending_append_unit' = 0,
      pending_append_chunk' = 0,
      pending_append_fsynced' = false,
      pending_append_epoch' = 0,
      k_lanes' = k_lanes,
      map_epoch' = map_epoch,
      standby' = standby,
      pending_release' = pending_release,
      in_discard' = in_discard,
      deleted_units' = deleted_units,
      durable_chunk_sealed' = durable_chunk_sealed,
      restarts' = restarts,
      crashed' = crashed,
    }
  }

  /// `SEAL(chunk_id)` after all pending writes are committed (`data_fsync -> redb commit`).
  /// Stale epochs are rejected by `EpochFence`.
  action seal_chunk: bool = {
    nondet c = ALL_CHUNKS.oneOf()
    nondet req_epoch = 1.to(MAX_EPOCH).oneOf()
    all {
      not(crashed),
      if (req_epoch < map_epoch) {
        all {
          rejected_stale_epochs' = rejected_stale_epochs.union(Set(req_epoch)),
          durable_chunk_sealed' = durable_chunk_sealed,
        }
      } else {
        all {
          req_epoch == map_epoch,
          pending_append_chunk != c,
          not(durable_chunk_sealed.get(c)),
          durable_chunk_units.get(c) != Set(),
          durable_chunk_sealed' = durable_chunk_sealed.set(c, true),
          rejected_stale_epochs' = rejected_stale_epochs,
        }
      },
      k_lanes' = k_lanes,
      map_epoch' = map_epoch,
      stale_write_accepted' = stale_write_accepted,
      free_pool' = free_pool,
      standby' = standby,
      pending_release' = pending_release,
      in_discard' = in_discard,
      deleted_units' = deleted_units,
      pending_append_unit' = pending_append_unit,
      pending_append_chunk' = pending_append_chunk,
      pending_append_fsynced' = pending_append_fsynced,
      pending_append_epoch' = pending_append_epoch,
      in_flight_stale_fenced' = in_flight_stale_fenced,
      restarts' = restarts,
      durable_chunk_units' = durable_chunk_units,
      acked_chunks' = acked_chunks,
      acked_units' = acked_units,
      crashed' = crashed,
    }
  }

  /// Step 1 of delete ordering: durably commit `DELETE(chunk_id)` in the owning
  /// shard's `RedbMetaStore`, queueing freed units in `pending_release`.
  action delete_chunk: bool = {
    nondet c = ALL_CHUNKS.oneOf()
    val us = durable_chunk_units.get(c)
    all {
      not(crashed),
      pending_append_chunk != c,
      us != Set(),
      durable_chunk_units' = durable_chunk_units.set(c, Set()),
      durable_chunk_sealed' = durable_chunk_sealed.set(c, false),
      pending_release' = pending_release.union(us),
      deleted_units' = deleted_units.union(us),
      acked_chunks' = acked_chunks.exclude(Set(c)),
      acked_units' = acked_units.exclude(us),
      k_lanes' = k_lanes,
      map_epoch' = map_epoch,
      rejected_stale_epochs' = rejected_stale_epochs,
      stale_write_accepted' = stale_write_accepted,
      free_pool' = free_pool,
      standby' = standby,
      in_discard' = in_discard,
      pending_append_unit' = pending_append_unit,
      pending_append_chunk' = pending_append_chunk,
      pending_append_fsynced' = pending_append_fsynced,
      pending_append_epoch' = pending_append_epoch,
      in_flight_stale_fenced' = in_flight_stale_fenced,
      restarts' = restarts,
      crashed' = crashed,
    }
  }

  /// Step 2 of delete ordering: push a durably deleted unit over SPSC to
  /// `UnitManager`, starting off-lane async `discard_range`.
  action push_release_to_manager: bool = {
    nondet u = pending_release.oneOf()
    all {
      not(crashed),
      pending_release != Set(),
      pending_release' = pending_release.exclude(Set(u)),
      in_discard' = in_discard.union(Set(u)),
      k_lanes' = k_lanes,
      map_epoch' = map_epoch,
      rejected_stale_epochs' = rejected_stale_epochs,
      stale_write_accepted' = stale_write_accepted,
      free_pool' = free_pool,
      standby' = standby,
      deleted_units' = deleted_units,
      pending_append_unit' = pending_append_unit,
      pending_append_chunk' = pending_append_chunk,
      pending_append_fsynced' = pending_append_fsynced,
      pending_append_epoch' = pending_append_epoch,
      in_flight_stale_fenced' = in_flight_stale_fenced,
      restarts' = restarts,
      durable_chunk_units' = durable_chunk_units,
      durable_chunk_sealed' = durable_chunk_sealed,
      acked_chunks' = acked_chunks,
      acked_units' = acked_units,
      crashed' = crashed,
    }
  }

  /// Step 3 of delete ordering: async `discard_range` completes; return unit
  /// to `UnitManager`'s free pool for reuse.
  action finish_discard: bool = {
    nondet u = in_discard.oneOf()
    all {
      not(crashed),
      in_discard != Set(),
      in_discard' = in_discard.exclude(Set(u)),
      free_pool' = free_pool.union(Set(u)),
      deleted_units' = deleted_units.exclude(Set(u)),
      k_lanes' = k_lanes,
      map_epoch' = map_epoch,
      rejected_stale_epochs' = rejected_stale_epochs,
      stale_write_accepted' = stale_write_accepted,
      standby' = standby,
      pending_release' = pending_release,
      pending_append_unit' = pending_append_unit,
      pending_append_chunk' = pending_append_chunk,
      pending_append_fsynced' = pending_append_fsynced,
      pending_append_epoch' = pending_append_epoch,
      in_flight_stale_fenced' = in_flight_stale_fenced,
      restarts' = restarts,
      durable_chunk_units' = durable_chunk_units,
      durable_chunk_sealed' = durable_chunk_sealed,
      acked_chunks' = acked_chunks,
      acked_units' = acked_units,
      crashed' = crashed,
    }
  }

  /// Monotonically advance `map_epoch`.
  action advance_epoch: bool = all {
    not(crashed),
    map_epoch < MAX_EPOCH,
    map_epoch' = map_epoch + 1,
    k_lanes' = k_lanes,
    rejected_stale_epochs' = rejected_stale_epochs,
    stale_write_accepted' = stale_write_accepted,
    free_pool' = free_pool,
    standby' = standby,
    pending_release' = pending_release,
    in_discard' = in_discard,
    deleted_units' = deleted_units,
    pending_append_unit' = pending_append_unit,
    pending_append_chunk' = pending_append_chunk,
    pending_append_fsynced' = pending_append_fsynced,
    pending_append_epoch' = pending_append_epoch,
    in_flight_stale_fenced' = in_flight_stale_fenced,
    restarts' = restarts,
    durable_chunk_units' = durable_chunk_units,
    durable_chunk_sealed' = durable_chunk_sealed,
    acked_chunks' = acked_chunks,
    acked_units' = acked_units,
    crashed' = crashed,
  }

  /// Crash at any step: drop all volatile pools and in-flight appends;
  /// durable `RedbMetaStore` metadata and `map_epoch` survive.
  action crash: bool = all {
    not(crashed),
    crashed' = true,
    free_pool' = Set(),
    standby' = empty_standby_map,
    pending_release' = Set(),
    in_discard' = Set(),
    deleted_units' = Set(),
    pending_append_unit' = 0,
    pending_append_chunk' = 0,
    pending_append_fsynced' = false,
    pending_append_epoch' = 0,
    in_flight_stale_fenced' = in_flight_stale_fenced,
    restarts' = restarts,
    k_lanes' = k_lanes,
    map_epoch' = map_epoch,
    rejected_stale_epochs' = rejected_stale_epochs,
    stale_write_accepted' = stale_write_accepted,
    durable_chunk_units' = durable_chunk_units,
    durable_chunk_sealed' = durable_chunk_sealed,
    acked_chunks' = acked_chunks,
    acked_units' = acked_units,
  }

  /// Restart with a possibly different lane count `K` (zero-copy resharding):
  /// rebuild `free_pool` as every unit not referenced by any durable shard.
  action restart: bool = {
    nondet new_k = VALID_K.oneOf()
    val live_units = union_chunk_units(durable_chunk_units)
    all {
      crashed,
      crashed' = false,
      k_lanes' = new_k,
      free_pool' = ALL_UNITS.exclude(live_units),
      standby' = empty_standby_map,
      pending_release' = Set(),
      in_discard' = Set(),
      deleted_units' = Set(),
      pending_append_unit' = 0,
      pending_append_chunk' = 0,
      pending_append_fsynced' = false,
      pending_append_epoch' = 0,
      in_flight_stale_fenced' = in_flight_stale_fenced,
      restarts' = restarts + 1,
      map_epoch' = map_epoch,
      rejected_stale_epochs' = rejected_stale_epochs,
      stale_write_accepted' = stale_write_accepted,
      durable_chunk_units' = durable_chunk_units,
      durable_chunk_sealed' = durable_chunk_sealed,
      acked_chunks' = acked_chunks,
      acked_units' = acked_units,
    }
  }

  action step: bool = any {
    grant_standby,
    begin_append,
    fsync_append_data,
    commit_append,
    seal_chunk,
    delete_chunk,
    push_release_to_manager,
    finish_discard,
    advance_epoch,
    crash,
    restart,
  }

  // ---- Invariants ----

  /// No unit is owned by more than one pool/chunk/lane at the same time.
  val InvDisjointOwnership: bool = {
    val dur = union_chunk_units(durable_chunk_units)
    val sb = union_standby_units(standby)
    val pend = pending_unit_set(pending_append_unit)
    val chunks_disjoint = ALL_CHUNKS.forall(c1 =>
      ALL_CHUNKS.forall(c2 =>
        (c1 != c2) implies (durable_chunk_units.get(c1).intersect(durable_chunk_units.get(c2)) == Set())
      )
    )
    val lanes_disjoint = SHARDS.forall(l1 =>
      SHARDS.forall(l2 =>
        (l1 != l2) implies (standby.get(l1).intersect(standby.get(l2)) == Set())
      )
    )
    chunks_disjoint
      and lanes_disjoint
      and free_pool.intersect(sb) == Set()
      and free_pool.intersect(pending_release) == Set()
      and free_pool.intersect(in_discard) == Set()
      and free_pool.intersect(pend) == Set()
      and free_pool.intersect(dur) == Set()
      and sb.intersect(pending_release) == Set()
      and sb.intersect(in_discard) == Set()
      and sb.intersect(pend) == Set()
      and sb.intersect(dur) == Set()
      and pending_release.intersect(in_discard) == Set()
      and pending_release.intersect(pend) == Set()
      and pending_release.intersect(dur) == Set()
      and in_discard.intersect(pend) == Set()
      and in_discard.intersect(dur) == Set()
      and pend.intersect(dur) == Set()
  }

  /// Every unit is accounted for when running (no leak after restart).
  val InvNoUnitLeakAfterRestart: bool = {
    val accounted = free_pool
      .union(union_standby_units(standby))
      .union(pending_release)
      .union(in_discard)
      .union(pending_unit_set(pending_append_unit))
      .union(union_chunk_units(durable_chunk_units))
    not(crashed) implies (accounted == ALL_UNITS)
  }

  /// Every durably ACKed chunk and unit survives crashes and dynamic-K restarts.
  val InvDurableAckSurvivesCrash: bool =
    acked_units.subseteq(union_chunk_units(durable_chunk_units))
      and ALL_CHUNKS.forall(c =>
        acked_chunks.contains(c) implies (durable_chunk_units.get(c) != Set())
      )

  /// A durably deleted unit cannot reappear in durable metadata or standby
  /// caches before async discard completes.
  val InvNoResurrectedUnit: bool =
    deleted_units.intersect(union_chunk_units(durable_chunk_units)) == Set()
      and deleted_units.intersect(union_standby_units(standby)) == Set()
      and deleted_units.intersect(pending_unit_set(pending_append_unit)) == Set()

  /// Every rejected epoch is strictly behind `map_epoch`, and no stale write
  /// is ever accepted.
  val InvStaleEpochRejected: bool =
    not(stale_write_accepted)
      and rejected_stale_epochs.forall(e => e < map_epoch)

  val AllInvariants: bool =
    InvDisjointOwnership
      and InvNoUnitLeakAfterRestart
      and InvDurableAckSurvivesCrash
      and InvNoResurrectedUnit
      and InvStaleEpochRejected

  // ---- Reachability observations ----
  val ObsStaleInFlightAppendFenced: bool = in_flight_stale_fenced > 0
  val ObsRestartResharded: bool = restarts > 0
}
