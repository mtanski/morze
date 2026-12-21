// peer.qnt -- the node's memory hierarchy: per-peer floors and ceilings
// over one pool, and the watermark ladder (design.md, N16).
//
// A SEPARATE, standalone spec, like blk.qnt: two abstract peers, one
// pool of POOL_UNITS, and an abstract "other" load standing for every
// other user of the pool. Grants are tagged lat (0) or blk (1). What is
// checked: a peer never exceeds its ceiling, the peers' floors stay
// reachable, the pool is never over-issued, the shed removes only bulk
// grants, and the watermark level, once engaged, clears only below the
// resume threshold.
//
// The numbers are chosen so every guard binds within a few steps of
// init (a random trace then has a fair chance of showing a mutant, and
// the exhaustive check has a small state space):
//
// - The pool is 7 units. The watermark thresholds are unit counts
//   standing in for the percentages: 70 / 85 / 95 percent of 7 is 5, 6
//   and 7 units, and the level clears below 4 (50 percent).
// - Each peer's floor is 2 units: together more than the 15 percent the
//   shrink level leaves free, so the floor rule, not the watermark, is
//   what stops a peer from taking the reserve.
// - The floor is a JOINT reserve: the free pool must always cover the
//   SUM of the peers' shortfalls. A per-peer reading would let both
//   peers be promised the same unit. A peer may always claim towards
//   its own floor (that lowers the sum by what it takes); anyone else
//   may take a unit only if the sum still fits in what remains.
// - The "other" load is not stopped by the watermark level: it stands
//   for bulk that was admitted earlier and keeps flowing, which is the
//   situation the ladder exists for.
// - init is not part of step, so a trace never resets itself.
//
//   quint run peer.qnt --max-samples=3000 --max-steps=40
//   quint verify peer.qnt --max-steps 12

module peer {
  pure val POOL_UNITS: int = 7
  /// A peer's reserved share, and the most it may hold.
  pure val PEER_FLOOR: int = 2
  pure val PEER_CEILING: int = 4
  /// The watermark thresholds, in units of the pool (70 / 85 / 95
  /// percent of 7, rounded), and where the level clears (below 50).
  pure val PAUSE_AT: int = 5
  pure val SHRINK_AT: int = 6
  pure val SHED_AT: int = 7
  pure val RESUME_BELOW: int = 4
  /// Grant classes, as a tag.
  pure val LAT: int = 0
  pure val BLK: int = 1

  /// Units held per peer (0 and 1), per class. Four plain counts: the
  /// state is small and the SMT queries stay free of arrays.
  var lat0: int
  var blk0: int
  var lat1: int
  var blk1: int
  /// Units taken by everyone else on the node: the abstract load.
  var other: int
  /// The conservation accounts: what was granted leaves only by a
  /// peer's release or, for bulk only, by a shed.
  var granted_lat: int
  var granted_blk: int
  var released_lat: int
  var released_blk: int
  var shed_blk: int
  /// The watermark level: 0 none, 1 pause, 2 shrink, 3 shed.
  var level: int
  /// True from the moment the level first engages until the pool
  /// drains below the resume threshold: the hysteresis latch.
  var latched: boolean

  /// What peer p holds of one class.
  def held(p: int, cls: int): int =
    if (p == 0) { if (cls == LAT) { lat0 } else { blk0 } } else {
      if (cls == LAT) { lat1 } else { blk1 }
    }

  /// What peer p holds in total.
  def in_use(p: int): int = if (p == 0) { lat0 + blk0 } else { lat1 + blk1 }

  /// How far peer p is below its floor (0 once it holds it).
  def need(p: int): int = if (in_use(p) < PEER_FLOOR) { PEER_FLOOR - in_use(p) } else { 0 }

  /// The joint reserve: what both peers still need to reach their
  /// floors.
  def needs: int = need(0) + need(1)

  /// The pool's fill: both peers and the rest of the node.
  def total: int = lat0 + blk0 + lat1 + blk1 + other

  /// The pool's free units.
  def free_units: int = POOL_UNITS - total

  /// The level a fill demands when it rises.
  pure def level_for(t: int): int =
    if (t >= SHED_AT) { 3 } else if (t >= SHRINK_AT) { 2 } else if (t >= PAUSE_AT) { 1 } else { 0 }

  /// The level after the fill becomes t: it rises at once to what the
  /// fill demands, and falls only below the resume threshold.
  def level_after(t: int): int =
    if (t < RESUME_BELOW) { 0 } else if (level_for(t) > level) { level_for(t) } else { level }

  /// The latch after the fill becomes t.
  def latch_after(t: int): bool =
    if (t < RESUME_BELOW) { false } else { latched or (t >= PAUSE_AT) }

  action init: bool = all {
    lat0' = 0,
    blk0' = 0,
    lat1' = 0,
    blk1' = 0,
    other' = 0,
    granted_lat' = 0,
    granted_blk' = 0,
    released_lat' = 0,
    released_blk' = 0,
    shed_blk' = 0,
    level' = 0,
    latched' = false,
  }

  /// A peer takes one more unit of a class when the pool, its ceiling,
  /// the joint reserve and the watermark policy allow it. Above the
  /// pause level no NEW bulk grant goes to a peer that already holds
  /// its floor; at shrink and above nothing new is granted. A peer may
  /// always claim towards its own floor; above it, only while the
  /// reserve still fits in what would remain.
  action peer_grant: bool = {
    nondet p = Set(0, 1).oneOf()
    nondet cls = Set(LAT, BLK).oneOf()
    all {
      total < POOL_UNITS,
      in_use(p) < PEER_CEILING,
      level < 2,
      level == 0 or cls == LAT or in_use(p) < PEER_FLOOR,
      in_use(p) < PEER_FLOOR or needs <= free_units - 1,
      lat0' = if (p == 0 and cls == LAT) { lat0 + 1 } else { lat0 },
      blk0' = if (p == 0 and cls == BLK) { blk0 + 1 } else { blk0 },
      lat1' = if (p == 1 and cls == LAT) { lat1 + 1 } else { lat1 },
      blk1' = if (p == 1 and cls == BLK) { blk1 + 1 } else { blk1 },
      granted_lat' = if (cls == LAT) { granted_lat + 1 } else { granted_lat },
      granted_blk' = if (cls == BLK) { granted_blk + 1 } else { granted_blk },
      released_lat' = released_lat,
      released_blk' = released_blk,
      shed_blk' = shed_blk,
      other' = other,
      level' = level_after(total + 1),
      latched' = latch_after(total + 1),
    }
  }

  /// A peer releases one unit it holds.
  action peer_release: bool = {
    nondet p = Set(0, 1).oneOf()
    nondet cls = Set(LAT, BLK).oneOf()
    all {
      held(p, cls) > 0,
      lat0' = if (p == 0 and cls == LAT) { lat0 - 1 } else { lat0 },
      blk0' = if (p == 0 and cls == BLK) { blk0 - 1 } else { blk0 },
      lat1' = if (p == 1 and cls == LAT) { lat1 - 1 } else { lat1 },
      blk1' = if (p == 1 and cls == BLK) { blk1 - 1 } else { blk1 },
      granted_lat' = granted_lat,
      granted_blk' = granted_blk,
      released_lat' = if (cls == LAT) { released_lat + 1 } else { released_lat },
      released_blk' = if (cls == BLK) { released_blk + 1 } else { released_blk },
      shed_blk' = shed_blk,
      other' = other,
      level' = level_after(total - 1),
      latched' = latch_after(total - 1),
    }
  }

  /// The rest of the node takes or gives back one unit. It may take one
  /// only while the joint reserve still fits in what would remain; the
  /// watermark level does not stop it (bulk admitted earlier keeps
  /// flowing).
  action other_step: bool = {
    nondet up = Set(true, false).oneOf()
    all {
      (up implies (other < POOL_UNITS and total < POOL_UNITS)),
      (up implies (needs <= free_units - 1)),
      (not(up) implies (other > 0)),
      lat0' = lat0,
      blk0' = blk0,
      lat1' = lat1,
      blk1' = blk1,
      other' = if (up) { other + 1 } else { other - 1 },
      granted_lat' = granted_lat,
      granted_blk' = granted_blk,
      released_lat' = released_lat,
      released_blk' = released_blk,
      shed_blk' = shed_blk,
      level' = if (up) { level_after(total + 1) } else { level_after(total - 1) },
      latched' = if (up) { latch_after(total + 1) } else { latch_after(total - 1) },
    }
  }

  /// At the shed level the node cancels bulk grants, one unit at a
  /// time, until the pool drains below the resume threshold. Only bulk
  /// is ever shed (invariant shed_only_blk).
  action shed: bool = {
    nondet p = Set(0, 1).oneOf()
    all {
      level == 3,
      held(p, BLK) > 0,
      lat0' = lat0,
      blk0' = if (p == 0) { blk0 - 1 } else { blk0 },
      lat1' = lat1,
      blk1' = if (p == 1) { blk1 - 1 } else { blk1 },
      other' = other,
      granted_lat' = granted_lat,
      granted_blk' = granted_blk,
      released_lat' = released_lat,
      released_blk' = released_blk,
      shed_blk' = shed_blk + 1,
      level' = level_after(total - 1),
      latched' = latch_after(total - 1),
    }
  }

  /// init is deliberately not among the alternatives: a trace never
  /// resets itself, so a deep state stays reachable in a short run.
  action step: bool = any {
    peer_grant,
    peer_release,
    other_step,
    shed,
  }

  // ---- invariants -------------------------------------------------------

  /// A peer never holds more than its ceiling.
  invariant ceiling_respected = in_use(0) <= PEER_CEILING and in_use(1) <= PEER_CEILING

  /// The joint reserve: the free pool always covers the sum of the
  /// peers' shortfalls towards their floors. Nobody else's grant, and
  /// no other load, ever takes a floor away.
  invariant floor_reserved = needs <= free_units

  /// The pool is never over-issued, the other load never goes negative,
  /// and no held count does either.
  invariant pool_bounded =
    total <= POOL_UNITS
    and other >= 0
    and lat0 >= 0
    and blk0 >= 0
    and lat1 >= 0
    and blk1 >= 0

  /// Latency grants leave only through a release: a shed never removes
  /// one.
  invariant shed_only_blk = lat0 + lat1 + released_lat == granted_lat

  /// Bulk grants leave through a release or through a shed.
  invariant blk_grants_conserved = blk0 + blk1 + released_blk + shed_blk == granted_blk

  /// Hysteresis: once engaged, the level stays engaged until the pool
  /// drains below the resume threshold, and the latch clears only there.
  invariant watermark_hysteresis =
    (latched implies (level > 0)) and (latched implies (total >= RESUME_BELOW))

  /// The level is never below what a rising fill demands.
  invariant level_matches_fill =
    (total >= PAUSE_AT implies (level >= 1))
    and (total >= SHRINK_AT implies (level >= 2))
    and (total >= SHED_AT implies (level == 3))
}
