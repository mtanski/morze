// Formal model of 3-way quorum extent append/seal error precedence,
// versioned PUT, and fail-closed replica version repair.
//
// Models:
//   - REPLICAS = Set(1, 2, 3), QUORUM = 2.
//   - Independent per-replica (offset, sealed, version, alive) so degraded
//     writes leave lagging replicas.
//   - Concurrent failover quorumSeal bumping epoch and sealing >= 2 replicas.
//   - In-flight fanout append delivering replies in nondeterministic order
//     and reducing errors with strict priority SEALED > OFFSET_MISMATCH > ERR.
//   - Versioned PUT bumping committed_version on >= 2 alive replicas.
//   - Fail-closed repairReplica reading >= 2 alive replicas, taking max_ver,
//     and advancing a lagging replica only when max_ver > replica.version.
module replicated_extent {
  // ---- Bounded model parameters ----
  pure val REPLICAS: Set[int] = Set(1, 2, 3)
  pure val QUORUM: int = 2
  pure val MAX_OFFSET: int = 12
  pure val MAX_EPOCH: int = 10
  pure val MAX_VERSION: int = 12

  pure val QUORUMS: Set[Set[int]] =
    REPLICAS.powerset().filter(s => s.size() >= QUORUM)

  type Replica = {
    offset: int,
    sealed: bool,
    version: int,
    alive: bool
  }

  pure val INIT_REPLICA: Replica = {
    offset: 0,
    sealed: false,
    version: 0,
    alive: true
  }

  pure def reduceErr(cur: str, incoming: str): str =
    if (incoming == "SEALED" or cur == "SEALED") {
      "SEALED"
    } else if (incoming == "OFFSET_MISMATCH" or cur == "OFFSET_MISMATCH") {
      "OFFSET_MISMATCH"
    } else if (incoming == "ERR" or cur == "ERR") {
      "ERR"
    } else {
      "NONE"
    }

  pure def maxInt(a: int, b: int): int =
    if (a >= b) { a } else { b }

  pure def aliveCount(rs: int -> Replica): int =
    REPLICAS.filter(r => rs.get(r).alive).size()

  // ---- State variables ----
  var replicas: int -> Replica

  // Writer / extent state
  var writer_epoch: int
  var cluster_epoch: int
  var cluster_sealed: bool
  var expected_offset: int
  var committed_version: int

  // In-flight fanout append state
  var fanout_active: bool
  var fanout_epoch: int
  var fanout_offset: int
  var fanout_started_after_seal: bool
  var fanout_replies: int -> str
  var reduced_err: str

  // Safety and observation tracking
  var zombie_quorum_accepted: bool
  var saw_mixed_sealed_and_offset: int
  var version_regressed: bool
  var repairs_completed: int

  // ---- Initialization ----
  action init: bool = all {
    replicas' = REPLICAS.mapBy(_ => INIT_REPLICA),
    writer_epoch' = 1,
    cluster_epoch' = 1,
    cluster_sealed' = false,
    expected_offset' = 0,
    committed_version' = 0,
    fanout_active' = false,
    fanout_epoch' = 1,
    fanout_offset' = 0,
    fanout_started_after_seal' = false,
    fanout_replies' = REPLICAS.mapBy(_ => "PENDING"),
    reduced_err' = "NONE",
    zombie_quorum_accepted' = false,
    saw_mixed_sealed_and_offset' = 0,
    version_regressed' = false,
    repairs_completed' = 0
  }

  // ---- Actions ----

  // Toggle availability of replica `r` without leaving all 3 replicas dead.
  action replicaLagOrRecover(r: int): bool = {
    val rep = replicas.get(r)
    val can_toggle = if (rep.alive) { aliveCount(replicas) > 1 } else { true }
    all {
      r.in(REPLICAS),
      can_toggle,
      replicas' = replicas.put(r, { ...rep, alive: not(rep.alive) }),
      writer_epoch' = writer_epoch,
      cluster_epoch' = cluster_epoch,
      cluster_sealed' = cluster_sealed,
      expected_offset' = expected_offset,
      committed_version' = committed_version,
      fanout_active' = fanout_active,
      fanout_epoch' = fanout_epoch,
      fanout_offset' = fanout_offset,
      fanout_started_after_seal' = fanout_started_after_seal,
      fanout_replies' = fanout_replies,
      reduced_err' = reduced_err,
      zombie_quorum_accepted' = zombie_quorum_accepted,
      saw_mixed_sealed_and_offset' = saw_mixed_sealed_and_offset,
      version_regressed' = version_regressed,
      repairs_completed' = repairs_completed
    }
  }

  // Advance offset on any quorum (>= 2) of alive unsealed replicas whose
  // offset matches expected_offset, possibly leaving the 3rd replica lagging.
  action quorumAppend: bool = {
    nondet q = QUORUMS.oneOf()
    val next_off = expected_offset + 1
    all {
      expected_offset < MAX_OFFSET,
      q.forall(r => {
        val rep = replicas.get(r)
        rep.alive and not(rep.sealed) and rep.offset == expected_offset
      }),
      replicas' = REPLICAS.mapBy(r => {
        val rep = replicas.get(r)
        if (r.in(q)) { { ...rep, offset: next_off } } else { rep }
      }),
      expected_offset' = next_off,
      writer_epoch' = writer_epoch,
      cluster_epoch' = cluster_epoch,
      cluster_sealed' = cluster_sealed,
      committed_version' = committed_version,
      fanout_active' = fanout_active,
      fanout_epoch' = fanout_epoch,
      fanout_offset' = fanout_offset,
      fanout_started_after_seal' = fanout_started_after_seal,
      fanout_replies' = fanout_replies,
      reduced_err' = reduced_err,
      zombie_quorum_accepted' = zombie_quorum_accepted,
      saw_mixed_sealed_and_offset' = saw_mixed_sealed_and_offset,
      version_regressed' = version_regressed,
      repairs_completed' = repairs_completed
    }
  }

  // Failover sealer seals any quorum (>= 2) of alive replicas and bumps epoch.
  action quorumSeal: bool = {
    nondet q = QUORUMS.oneOf()
    all {
      cluster_epoch < MAX_EPOCH,
      q.forall(r => replicas.get(r).alive),
      replicas' = REPLICAS.mapBy(r => {
        val rep = replicas.get(r)
        if (r.in(q)) { { ...rep, sealed: true } } else { rep }
      }),
      cluster_epoch' = cluster_epoch + 1,
      cluster_sealed' = true,
      writer_epoch' = writer_epoch,
      expected_offset' = expected_offset,
      committed_version' = committed_version,
      fanout_active' = fanout_active,
      fanout_epoch' = fanout_epoch,
      fanout_offset' = fanout_offset,
      fanout_started_after_seal' = fanout_started_after_seal,
      fanout_replies' = fanout_replies,
      reduced_err' = reduced_err,
      zombie_quorum_accepted' = zombie_quorum_accepted,
      saw_mixed_sealed_and_offset' = saw_mixed_sealed_and_offset,
      version_regressed' = version_regressed,
      repairs_completed' = repairs_completed
    }
  }

  // Active or stale writer starts a fanout append targeting some offset.
  action startFanoutAppend: bool = {
    nondet ep = Set(writer_epoch, cluster_epoch).oneOf()
    nondet target_off = 0.to(expected_offset).oneOf()
    all {
      not(fanout_active),
      fanout_active' = true,
      fanout_epoch' = ep,
      fanout_offset' = target_off,
      fanout_started_after_seal' = cluster_sealed,
      fanout_replies' = REPLICAS.mapBy(_ => "PENDING"),
      reduced_err' = "NONE",
      replicas' = replicas,
      writer_epoch' = writer_epoch,
      cluster_epoch' = cluster_epoch,
      cluster_sealed' = cluster_sealed,
      expected_offset' = expected_offset,
      committed_version' = committed_version,
      zombie_quorum_accepted' = zombie_quorum_accepted,
      saw_mixed_sealed_and_offset' = saw_mixed_sealed_and_offset,
      version_regressed' = version_regressed,
      repairs_completed' = repairs_completed
    }
  }

  // Deliver replica `r`'s reply to the in-flight fanout in arbitrary order,
  // reducing errors with strict precedence SEALED > OFFSET_MISMATCH > ERR.
  action replicaReplyFanout(r: int): bool = {
    val rep = replicas.get(r)
    val reply =
      if (not(rep.alive)) {
        "ERR"
      } else if (rep.sealed) {
        "SEALED"
      } else if (rep.offset != fanout_offset) {
        "OFFSET_MISMATCH"
      } else {
        "OK"
      }
    val next_reduced =
      if (reply == "OK") { reduced_err } else { reduceErr(reduced_err, reply) }
    all {
      r.in(REPLICAS),
      fanout_active,
      fanout_replies.get(r) == "PENDING",
      fanout_replies' = fanout_replies.put(r, reply),
      reduced_err' = next_reduced,
      replicas' = replicas,
      writer_epoch' = writer_epoch,
      cluster_epoch' = cluster_epoch,
      cluster_sealed' = cluster_sealed,
      expected_offset' = expected_offset,
      committed_version' = committed_version,
      fanout_active' = fanout_active,
      fanout_epoch' = fanout_epoch,
      fanout_offset' = fanout_offset,
      fanout_started_after_seal' = fanout_started_after_seal,
      zombie_quorum_accepted' = zombie_quorum_accepted,
      saw_mixed_sealed_and_offset' = saw_mixed_sealed_and_offset,
      version_regressed' = version_regressed,
      repairs_completed' = repairs_completed
    }
  }

  // Complete the in-flight fanout once all replicas have replied.
  action finishFanout: bool = {
    val ok_count = REPLICAS.filter(r => fanout_replies.get(r) == "OK").size()
    val has_sealed = REPLICAS.exists(r => fanout_replies.get(r) == "SEALED")
    val has_offset = REPLICAS.exists(r => fanout_replies.get(r) == "OFFSET_MISMATCH")
    val mixed = has_sealed and has_offset
    val zombie = fanout_started_after_seal and ok_count >= QUORUM
    all {
      fanout_active,
      REPLICAS.forall(r => fanout_replies.get(r) != "PENDING"),
      fanout_active' = false,
      zombie_quorum_accepted' = (zombie_quorum_accepted or zombie),
      saw_mixed_sealed_and_offset' =
        if (mixed) { saw_mixed_sealed_and_offset + 1 } else { saw_mixed_sealed_and_offset },
      replicas' = replicas,
      writer_epoch' = writer_epoch,
      cluster_epoch' = cluster_epoch,
      cluster_sealed' = cluster_sealed,
      expected_offset' = expected_offset,
      committed_version' = committed_version,
      fanout_epoch' = fanout_epoch,
      fanout_offset' = fanout_offset,
      fanout_started_after_seal' = false,
      fanout_replies' = REPLICAS.mapBy(_ => "PENDING"),
      reduced_err' = "NONE",
      version_regressed' = version_regressed,
      repairs_completed' = repairs_completed
    }
  }

  // Versioned PUT bumps committed_version on >= 2 alive replicas.
  action versionedPut: bool = {
    nondet q = QUORUMS.oneOf()
    val next_ver = committed_version + 1
    all {
      committed_version < MAX_VERSION,
      q.forall(r => replicas.get(r).alive),
      replicas' = REPLICAS.mapBy(r => {
        val rep = replicas.get(r)
        if (r.in(q)) { { ...rep, version: next_ver } } else { rep }
      }),
      committed_version' = next_ver,
      writer_epoch' = writer_epoch,
      cluster_epoch' = cluster_epoch,
      cluster_sealed' = cluster_sealed,
      expected_offset' = expected_offset,
      fanout_active' = fanout_active,
      fanout_epoch' = fanout_epoch,
      fanout_offset' = fanout_offset,
      fanout_started_after_seal' = fanout_started_after_seal,
      fanout_replies' = fanout_replies,
      reduced_err' = reduced_err,
      zombie_quorum_accepted' = zombie_quorum_accepted,
      saw_mixed_sealed_and_offset' = saw_mixed_sealed_and_offset,
      version_regressed' = version_regressed,
      repairs_completed' = repairs_completed
    }
  }

  // Fail-closed repair: reads >= 2 alive replicas, selects max_ver, and
  // updates a lagging alive replica only when max_ver > replica.version.
  action repairReplica: bool = {
    nondet rq = QUORUMS.oneOf()
    nondet target = REPLICAS.oneOf()
    val max_ver = rq.fold(0, (acc, r) => maxInt(acc, replicas.get(r).version))
    val trep = replicas.get(target)
    all {
      rq.forall(r => replicas.get(r).alive),
      trep.alive,
      max_ver > trep.version,
      replicas' = replicas.put(target, { ...trep, version: max_ver }),
      version_regressed' = (version_regressed or (max_ver < trep.version)),
      repairs_completed' = repairs_completed + 1,
      writer_epoch' = writer_epoch,
      cluster_epoch' = cluster_epoch,
      cluster_sealed' = cluster_sealed,
      expected_offset' = expected_offset,
      committed_version' = committed_version,
      fanout_active' = fanout_active,
      fanout_epoch' = fanout_epoch,
      fanout_offset' = fanout_offset,
      fanout_started_after_seal' = fanout_started_after_seal,
      fanout_replies' = fanout_replies,
      reduced_err' = reduced_err,
      zombie_quorum_accepted' = zombie_quorum_accepted,
      saw_mixed_sealed_and_offset' = saw_mixed_sealed_and_offset
    }
  }

  // ---- Next-state relation ----
  action step: bool = any {
    nondet r = REPLICAS.oneOf()
    replicaLagOrRecover(r),
    quorumAppend,
    quorumSeal,
    startFanoutAppend,
    nondet r = REPLICAS.oneOf()
    replicaReplyFanout(r),
    finishFanout,
    versionedPut,
    repairReplica
  }

  // ---- Invariants ----

  // Whenever any reply in fanout_replies is SEALED, reduced_err must be SEALED.
  val SealedDominatesOffsetMismatch: bool =
    REPLICAS.exists(r => fanout_replies.get(r) == "SEALED") implies (reduced_err == "SEALED")

  // A fanout started after a quorum seal can never collect >= QUORUM OK replies.
  val NoZombieQuorumAppendAfterSeal: bool = not(zombie_quorum_accepted)

  // Repair never regresses a replica's version.
  val NoVersionRegression: bool = not(version_regressed)

  // Every subset of size >= QUORUM has max(version) >= committed_version.
  val ReadQuorumSeesCommittedVersion: bool =
    QUORUMS.forall(q =>
      q.exists(r => replicas.get(r).version >= committed_version)
    )

  val AllInvariants: bool = all {
    SealedDominatesOffsetMismatch,
    NoZombieQuorumAppendAfterSeal,
    NoVersionRegression,
    ReadQuorumSeesCommittedVersion
  }

  // ---- Observations (run separately from --invariant) ----
  val ObsMixedSealedAndOffsetMismatch: bool = saw_mixed_sealed_and_offset > 0
  val ObsVersionRepairCompleted: bool = repairs_completed > 0
}
