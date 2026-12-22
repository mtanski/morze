// Formal model of blocks/log: writer epochs, OP_POOL_SEAL quorum fencing on
// takeover, append, degraded W=2 segment rollover, manifest-first trim_before
// GC, and crashes.
module log {
  pure val REPLICAS = Set(1, 2, 3)
  pure val QUORUM = 2
  pure val MAX_EPOCHS = 4
  pure val MAX_LSN = 8
  pure val MAX_SEGMENTS = 6

  type Segment = {
    id: int,
    epoch: int,
    sealed: bool,
    degraded: bool,
    minLsn: int,
    maxLsn: int,
    acks: Set[int],
    deleted: bool
  }

  type Manifest = {
    epoch: int,
    activeSeg: int,
    trimBefore: int,
    liveSegs: Set[int]
  }

  var writerEpoch: int
  var activeSeg: int
  var nextSegId: int
  var nextLsn: int
  var committedLsn: int
  var segments: int -> Segment
  var manifest: Manifest
  var replicaSealedEpoch: int -> int
  var repairHints: Set[int]
  var zombieAttempted: bool
  var zombieAccepted: bool
  var crashed: bool

  pure def mkSegment(id: int, epoch: int, startLsn: int): Segment = {
    id: id,
    epoch: epoch,
    sealed: false,
    degraded: false,
    minLsn: startLsn,
    maxLsn: startLsn - 1,
    acks: Set(),
    deleted: false
  }

  action init = all {
    writerEpoch' = 1,
    activeSeg' = 1,
    nextSegId' = 2,
    nextLsn' = 1,
    committedLsn' = 0,
    segments' = Map(1 -> mkSegment(1, 1, 1)),
    manifest' = { epoch: 1, activeSeg: 1, trimBefore: 1, liveSegs: Set(1) },
    replicaSealedEpoch' = Map(1 -> 0, 2 -> 0, 3 -> 0),
    repairHints' = Set(),
    zombieAttempted' = false,
    zombieAccepted' = false,
    crashed' = false
  }

  // Normal or degraded W=2 append to the active segment at current writerEpoch.
  action appendRecord(degraded: bool): bool = all {
    not(crashed),
    nextLsn <= MAX_LSN,
    val seg = segments.get(activeSeg)
    all {
      not(seg.sealed),
      not(seg.deleted),
      seg.epoch == writerEpoch,
      val ackSet = if (degraded) Set(1, 2) else REPLICAS
      val newSeg = {
        ...seg,
        maxLsn: nextLsn,
        degraded: seg.degraded or degraded,
        acks: ackSet
      }
      all {
        segments' = segments.put(activeSeg, newSeg),
        committedLsn' = nextLsn,
        nextLsn' = nextLsn + 1,
        writerEpoch' = writerEpoch,
        activeSeg' = activeSeg,
        nextSegId' = nextSegId,
        manifest' = manifest,
        replicaSealedEpoch' = replicaSealedEpoch,
        repairHints' = repairHints,
        zombieAttempted' = zombieAttempted,
        zombieAccepted' = zombieAccepted,
        crashed' = crashed
      }
    }
  }

  // Rollover a degraded segment: seal it, record an rnode repair hint, and
  // open a fresh active segment in the same writer epoch.
  action rolloverDegraded: bool = all {
    not(crashed),
    nextSegId <= MAX_SEGMENTS,
    val seg = segments.get(activeSeg)
    all {
      seg.degraded,
      not(seg.sealed),
      not(seg.deleted),
      val sealedOld = { ...seg, sealed: true }
      val newId = nextSegId
      val newSeg = mkSegment(newId, writerEpoch, nextLsn)
      all {
        segments' = segments.put(activeSeg, sealedOld).put(newId, newSeg),
        activeSeg' = newId,
        nextSegId' = newId + 1,
        manifest' = { ...manifest, activeSeg: newId, liveSegs: manifest.liveSegs.union(Set(newId)) },
        repairHints' = repairHints.union(Set(activeSeg)),
        writerEpoch' = writerEpoch,
        nextLsn' = nextLsn,
        committedLsn' = committedLsn,
        replicaSealedEpoch' = replicaSealedEpoch,
        zombieAttempted' = zombieAttempted,
        zombieAccepted' = zombieAccepted,
        crashed' = crashed
      }
    }
  }

  // Takeover with OP_POOL_SEAL quorum fencing: bump writerEpoch, seal the old
  // active segment on a quorum of replicas, and open a new active segment.
  action sealTakeover: bool = all {
    writerEpoch < MAX_EPOCHS,
    nextSegId <= MAX_SEGMENTS,
    val oldSeg = segments.get(activeSeg)
    val newEpoch = writerEpoch + 1
    val newId = nextSegId
    val sealedOld = { ...oldSeg, sealed: true }
    val newSeg = mkSegment(newId, newEpoch, nextLsn)
    all {
      segments' = segments.put(activeSeg, sealedOld).put(newId, newSeg),
      writerEpoch' = newEpoch,
      activeSeg' = newId,
      nextSegId' = newId + 1,
      manifest' = {
        ...manifest,
        epoch: newEpoch,
        activeSeg: newId,
        liveSegs: manifest.liveSegs.union(Set(newId))
      },
      // Quorum of replicas (1 and 2) durably record the seal epoch.
      replicaSealedEpoch' = replicaSealedEpoch.put(1, newEpoch).put(2, newEpoch),
      nextLsn' = nextLsn,
      committedLsn' = committedLsn,
      repairHints' = repairHints,
      zombieAttempted' = zombieAttempted,
      zombieAccepted' = zombieAccepted,
      crashed' = false
    }
  }

  // A zombie writer from a stale epoch tries to append after a seal takeover.
  // Because quorum replicas have sealed at a higher epoch, they return
  // CODE_SEALED and the write is rejected.
  action zombieAppendAttempt(staleEpoch: int): bool = all {
    staleEpoch >= 1,
    staleEpoch < writerEpoch,
    val sealedCount = REPLICAS.filter(r => replicaSealedEpoch.get(r) > staleEpoch).size()
    val accepted = (sealedCount < QUORUM)
    all {
      zombieAttempted' = true,
      zombieAccepted' = if (accepted) true else zombieAccepted,
      writerEpoch' = writerEpoch,
      activeSeg' = activeSeg,
      nextSegId' = nextSegId,
      nextLsn' = nextLsn,
      committedLsn' = committedLsn,
      segments' = segments,
      manifest' = manifest,
      replicaSealedEpoch' = replicaSealedEpoch,
      repairHints' = repairHints,
      crashed' = crashed
    }
  }

  // Phase 1 of trim_before: commit the updated manifest first, advancing
  // trimBefore and dropping sealed segments strictly below the new watermark.
  action trimManifest(newTrim: int): bool = all {
    not(crashed),
    newTrim > manifest.trimBefore,
    newTrim <= committedLsn + 1,
    val toDrop = manifest.liveSegs.filter(sid =>
      val s = segments.get(sid)
      sid != activeSeg and s.sealed and s.maxLsn < newTrim
    )
    all {
      manifest' = {
        ...manifest,
        trimBefore: newTrim,
        liveSegs: manifest.liveSegs.exclude(toDrop)
      },
      writerEpoch' = writerEpoch,
      activeSeg' = activeSeg,
      nextSegId' = nextSegId,
      nextLsn' = nextLsn,
      committedLsn' = committedLsn,
      segments' = segments,
      replicaSealedEpoch' = replicaSealedEpoch,
      repairHints' = repairHints,
      zombieAttempted' = zombieAttempted,
      zombieAccepted' = zombieAccepted,
      crashed' = crashed
    }
  }

  // Phase 2 of trim_before: delete a sealed segment only after the manifest
  // has already dropped it and all its LSNs are below manifest.trimBefore.
  action deleteTrimmedSegment(sid: int): bool = all {
    not(crashed),
    sid.in(segments.keys()),
    val s = segments.get(sid)
    all {
      s.sealed,
      not(s.deleted),
      not(sid.in(manifest.liveSegs)),
      s.maxLsn < manifest.trimBefore,
      segments' = segments.put(sid, { ...s, deleted: true }),
      writerEpoch' = writerEpoch,
      activeSeg' = activeSeg,
      nextSegId' = nextSegId,
      nextLsn' = nextLsn,
      committedLsn' = committedLsn,
      manifest' = manifest,
      replicaSealedEpoch' = replicaSealedEpoch,
      repairHints' = repairHints,
      zombieAttempted' = zombieAttempted,
      zombieAccepted' = zombieAccepted,
      crashed' = crashed
    }
  }

  // Crash resets volatile state; recovery must proceed via sealTakeover.
  action crash: bool = all {
    not(crashed),
    crashed' = true,
    writerEpoch' = writerEpoch,
    activeSeg' = activeSeg,
    nextSegId' = nextSegId,
    nextLsn' = nextLsn,
    committedLsn' = committedLsn,
    segments' = segments,
    manifest' = manifest,
    replicaSealedEpoch' = replicaSealedEpoch,
    repairHints' = repairHints,
    zombieAttempted' = zombieAttempted,
    zombieAccepted' = zombieAccepted
  }

  action step = any {
    appendRecord(false),
    appendRecord(true),
    rolloverDegraded,
    sealTakeover,
    nondet stale = oneOf(1.to(MAX_EPOCHS))
    zombieAppendAttempt(stale),
    nondet newTrim = oneOf(1.to(MAX_LSN + 1))
    trimManifest(newTrim),
    nondet sid = oneOf(1.to(MAX_SEGMENTS))
    deleteTrimmedSegment(sid),
    crash
  }

  // Invariant 1: The active segment belongs to the single current writer epoch.
  val SingleEpochWriter =
    segments.get(activeSeg).epoch == writerEpoch and manifest.epoch == writerEpoch

  // Invariant 2: A zombie append from a stale epoch after OP_POOL_SEAL is never accepted.
  val ZombieFencedBySeal = not(zombieAccepted)

  // Invariant 3: No deleted segment is still live in the manifest or contains a live LSN.
  val TrimNeverDeletesLiveLsn = segments.keys().forall(sid =>
    val s = segments.get(sid)
    s.deleted implies (not(sid.in(manifest.liveSegs)) and s.maxLsn < manifest.trimBefore)
  )

  // Invariant 4: Every committed LSN >= manifest.trimBefore is durable on a quorum
  // of replicas in a non-deleted segment.
  val CommittedPrefixDurable =
    (manifest.trimBefore <= committedLsn) implies
      manifest.trimBefore.to(committedLsn).forall(lsn =>
        segments.keys().exists(sid =>
          val s = segments.get(sid)
          not(s.deleted) and s.minLsn <= lsn and lsn <= s.maxLsn and s.acks.size() >= QUORUM
        )
      )

  // Invariant 5: Every non-empty segment has monotonically increasing LSN bounds.
  val SegmentLsnMonotonic = segments.keys().forall(sid =>
    val s = segments.get(sid)
    (s.maxLsn >= s.minLsn) implies (s.minLsn >= 1 and s.maxLsn < nextLsn)
  )

  val AllInvariants = all {
    SingleEpochWriter,
    ZombieFencedBySeal,
    TrimNeverDeletesLiveLsn,
    CommittedPrefixDurable,
    SegmentLsnMonotonic
  }
}
