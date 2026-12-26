// Formal model of morzedb shard range splitting, shared SST refcounting,
// sibling compaction, host lease expiry with OP_POOL_SEAL failover, and
// late zombie write rejection.
//
// Invariants:
//   - NoOverlapOrGap: non-removed shards always partition [0, MAX_KEY) exactly.
//   - NoLiveSstDeleted: no SST referenced by any non-removed shard is deleted.
//   - RefCountMatchesLiveRefs: shared_sst_refs[cid] equals exact live shard
//     reference count when no split is in progress, and >= live count mid-split.
//   - NoZombieCommitAfterSeal: sealed chunks never accept new writes.
module split_and_failover {
  pure val MAX_KEY: int = 4
  pure val NODES: Set[int] = Set(1, 2)
  pure val MAX_SHARDS: int = 5
  pure val MAX_SSTS: int = 10
  pure val MAX_EPOCH: int = 6

  type SstRef = {
    cid: int,
    clamp_low: int,
    clamp_high: int
  }

  type Shard = {
    id: int,
    state: str,        // "ACTIVE" | "SPLITTING" | "REMOVED"
    low: int,
    high: int,
    owner: int,        // 0 = lease expired / unowned, 1 or 2 = owning node
    epoch: int,
    ssts: Set[SstRef],
    split_point: int
  }

  type Chunk = {
    cid: int,
    origin_shard: int,
    owner: int,
    epoch: int,
    sealed: bool,
    deleted: bool,
    writes: int
  }

  var shards: int -> Shard
  var chunks: int -> Chunk
  var shared_sst_refs: int -> int
  var next_shard_id: int
  var next_sst_id: int
  var pending_split_parent: int
  var pending_split_owner: int
  var pending_split_epoch: int
  var pending_left_id: int
  var pending_right_id: int
  var pending_shared_cids: Set[int]
  var pending_newly_shared: Set[int]
  var split_aborted: bool
  var zombie_rejected: bool
  var zombie_accepted: bool
  var sealed_write_snapshot: int -> int

  pure def mkShard(id: int, low: int, high: int, owner: int, epoch: int, ssts: Set[SstRef]): Shard = {
    id: id,
    state: "ACTIVE",
    low: low,
    high: high,
    owner: owner,
    epoch: epoch,
    ssts: ssts,
    split_point: 0
  }

  pure def sstSetForRange(ssts: Set[SstRef], lo: int, hi: int): Set[SstRef] =
    ssts.filter(r => r.clamp_low < hi and r.clamp_high > lo).map(r => {
      cid: r.cid,
      clamp_low: if (r.clamp_low < lo) lo else r.clamp_low,
      clamp_high: if (r.clamp_high > hi) hi else r.clamp_high
    })

  pure def liveRefCount(sh_map: int -> Shard, cid: int): int =
    sh_map.keys().filter(sid => {
      val s = sh_map.get(sid)
      s.state != "REMOVED" and s.ssts.exists(r => r.cid == cid)
    }).size()

  action init = all {
    shards' = Map(1 -> mkShard(1, 0, MAX_KEY, 1, 1, Set())),
    chunks' = Map(),
    shared_sst_refs' = Map(),
    next_shard_id' = 2,
    next_sst_id' = 1,
    pending_split_parent' = 0,
    pending_split_owner' = 0,
    pending_split_epoch' = 0,
    pending_left_id' = 0,
    pending_right_id' = 0,
    pending_shared_cids' = Set(),
    pending_newly_shared' = Set(),
    split_aborted' = false,
    zombie_rejected' = false,
    zombie_accepted' = false,
    sealed_write_snapshot' = Map()
  }

  // Allocate a new SST chunk on write/flush and attach it to shard sid with [lo, hi).
  action flushSst(sid: int, lo: int, hi: int): bool = all {
    sid.in(shards.keys()),
    next_sst_id <= MAX_SSTS,
    val s = shards.get(sid)
    all {
      s.state == "ACTIVE",
      s.owner != 0,
      lo >= s.low,
      hi <= s.high,
      lo < hi,
      val cid = next_sst_id
      val ref: SstRef = { cid: cid, clamp_low: lo, clamp_high: hi }
      val chk: Chunk = {
        cid: cid,
        origin_shard: sid,
        owner: s.owner,
        epoch: s.epoch,
        sealed: false,
        deleted: false,
        writes: 1
      }
      all {
        shards' = shards.put(sid, { ...s, ssts: s.ssts.union(Set(ref)) }),
        chunks' = chunks.put(cid, chk),
        next_sst_id' = next_sst_id + 1,
        shared_sst_refs' = shared_sst_refs,
        next_shard_id' = next_shard_id,
        pending_split_parent' = pending_split_parent,
        pending_split_owner' = pending_split_owner,
        pending_split_epoch' = pending_split_epoch,
        pending_left_id' = pending_left_id,
        pending_right_id' = pending_right_id,
        pending_shared_cids' = pending_shared_cids,
        pending_newly_shared' = pending_newly_shared,
        split_aborted' = split_aborted,
        zombie_rejected' = zombie_rejected,
        zombie_accepted' = zombie_accepted,
        sealed_write_snapshot' = sealed_write_snapshot
      }
    }
  }

  // Append a write to an active, unsealed chunk owned by the current shard epoch.
  action writeChunk(sid: int, cid: int): bool = all {
    sid.in(shards.keys()),
    cid.in(chunks.keys()),
    val s = shards.get(sid)
    val c = chunks.get(cid)
    all {
      s.state == "ACTIVE",
      s.owner != 0,
      not(c.sealed),
      not(c.deleted),
      c.origin_shard == sid,
      c.owner == s.owner,
      c.epoch == s.epoch,
      chunks' = chunks.put(cid, { ...c, writes: c.writes + 1 }),
      shards' = shards,
      shared_sst_refs' = shared_sst_refs,
      next_shard_id' = next_shard_id,
      next_sst_id' = next_sst_id,
      pending_split_parent' = pending_split_parent,
      pending_split_owner' = pending_split_owner,
      pending_split_epoch' = pending_split_epoch,
      pending_left_id' = pending_left_id,
      pending_right_id' = pending_right_id,
      pending_shared_cids' = pending_shared_cids,
      pending_newly_shared' = pending_newly_shared,
      split_aborted' = split_aborted,
      zombie_rejected' = zombie_rejected,
      zombie_accepted' = zombie_accepted,
      sealed_write_snapshot' = sealed_write_snapshot
    }
  }

  // Phase 1 of SPLIT AT: fence parent (SPLITTING), reserve child manifest IDs,
  // and conservatively register shared_sst_refs for spanning SSTs before the
  // atomic Shard 0 flip.
  action beginSplit(sid: int, split_pt: int): bool = all {
    pending_split_parent == 0,
    sid.in(shards.keys()),
    next_shard_id + 1 <= MAX_SHARDS,
    val s = shards.get(sid)
    all {
      s.state == "ACTIVE",
      s.owner != 0,
      s.low < split_pt,
      split_pt < s.high,
      val spanning = s.ssts.filter(r => r.clamp_low < split_pt and r.clamp_high > split_pt).map(r => r.cid)
      val newly = spanning.filter(cid => not(cid.in(shared_sst_refs.keys())))
      val nextRefs = spanning.fold(shared_sst_refs, (acc, cid) =>
        if (cid.in(acc.keys())) acc.put(cid, acc.get(cid) + 1)
        else acc.put(cid, 2)
      )
      all {
        shards' = shards.put(sid, { ...s, state: "SPLITTING", split_point: split_pt }),
        shared_sst_refs' = nextRefs,
        next_shard_id' = next_shard_id + 2,
        pending_split_parent' = sid,
        pending_split_owner' = s.owner,
        pending_split_epoch' = s.epoch,
        pending_left_id' = next_shard_id,
        pending_right_id' = next_shard_id + 1,
        pending_shared_cids' = spanning,
        pending_newly_shared' = newly,
        split_aborted' = split_aborted,
        chunks' = chunks,
        next_sst_id' = next_sst_id,
        zombie_rejected' = zombie_rejected,
        zombie_accepted' = zombie_accepted,
        sealed_write_snapshot' = sealed_write_snapshot
      }
    }
  }

  // Phase 2 of SPLIT AT: atomic Shard 0 flip removing parent and activating left + right.
  // Guarded by the owner and epoch recorded in beginSplit so a failover mid-split
  // forces abortSplit instead of committing under a stale split plan.
  action commitSplit: bool = all {
    pending_split_parent != 0,
    val pid = pending_split_parent
    val p = shards.get(pid)
    all {
      p.state == "SPLITTING",
      p.owner == pending_split_owner,
      p.epoch == pending_split_epoch,
      val pt = p.split_point
      val leftSsts = sstSetForRange(p.ssts, p.low, pt)
      val rightSsts = sstSetForRange(p.ssts, pt, p.high)
      val leftShard = mkShard(pending_left_id, p.low, pt, p.owner, p.epoch, leftSsts)
      val rightShard = mkShard(pending_right_id, pt, p.high, p.owner, p.epoch, rightSsts)
      all {
        shards' = shards
          .put(pid, { ...p, state: "REMOVED" })
          .put(pending_left_id, leftShard)
          .put(pending_right_id, rightShard),
        pending_split_parent' = 0,
        pending_split_owner' = 0,
        pending_split_epoch' = 0,
        pending_left_id' = 0,
        pending_right_id' = 0,
        pending_shared_cids' = Set(),
        pending_newly_shared' = Set(),
        split_aborted' = split_aborted,
        chunks' = chunks,
        shared_sst_refs' = shared_sst_refs,
        next_shard_id' = next_shard_id,
        next_sst_id' = next_sst_id,
        zombie_rejected' = zombie_rejected,
        zombie_accepted' = zombie_accepted,
        sealed_write_snapshot' = sealed_write_snapshot
      }
    }
  }

  // Crash/abort before Shard 0 flip (including after a mid-split lease failover):
  // un-fence parent back to ACTIVE and roll back conservative shared_sst_refs.
  action abortSplit: bool = all {
    pending_split_parent != 0,
    val pid = pending_split_parent
    val p = shards.get(pid)
    val rolledKeys = shared_sst_refs.keys().exclude(pending_newly_shared)
    val rolledRefs = rolledKeys.mapBy(cid =>
      if (cid.in(pending_shared_cids)) shared_sst_refs.get(cid) - 1
      else shared_sst_refs.get(cid)
    )
    all {
      shards' = shards.put(pid, { ...p, state: "ACTIVE", split_point: 0 }),
      shared_sst_refs' = rolledRefs,
      pending_split_parent' = 0,
      pending_split_owner' = 0,
      pending_split_epoch' = 0,
      pending_left_id' = 0,
      pending_right_id' = 0,
      pending_shared_cids' = Set(),
      pending_newly_shared' = Set(),
      split_aborted' = true,
      chunks' = chunks,
      next_shard_id' = next_shard_id,
      next_sst_id' = next_sst_id,
      zombie_rejected' = zombie_rejected,
      zombie_accepted' = zombie_accepted,
      sealed_write_snapshot' = sealed_write_snapshot
    }
  }

  // Sibling compaction drops an SST from an active shard.
  // For shared SSTs, decrement shared_sst_refs and delete chunk ONLY on 1 -> 0.
  action compactAwaySst(sid: int, cid: int): bool = all {
    sid.in(shards.keys()),
    cid.in(chunks.keys()),
    val s = shards.get(sid)
    all {
      s.state == "ACTIVE",
      s.owner != 0,
      s.ssts.exists(r => r.cid == cid),
      val newSsts = s.ssts.filter(r => r.cid != cid)
      val c = chunks.get(cid)
      val isShared = cid.in(shared_sst_refs.keys())
      val newRefCount = if (isShared) shared_sst_refs.get(cid) - 1 else 0
      val shouldDelete = newRefCount == 0
      val nextShared =
        if (not(isShared)) shared_sst_refs
        else if (newRefCount == 0) shared_sst_refs.keys().exclude(Set(cid)).mapBy(k => shared_sst_refs.get(k))
        else shared_sst_refs.put(cid, newRefCount)
      val nextChunks =
        if (shouldDelete) chunks.put(cid, { ...c, deleted: true })
        else chunks
      all {
        shards' = shards.put(sid, { ...s, ssts: newSsts }),
        chunks' = nextChunks,
        shared_sst_refs' = nextShared,
        next_shard_id' = next_shard_id,
        next_sst_id' = next_sst_id,
        pending_split_parent' = pending_split_parent,
        pending_split_owner' = pending_split_owner,
        pending_split_epoch' = pending_split_epoch,
        pending_left_id' = pending_left_id,
        pending_right_id' = pending_right_id,
        pending_shared_cids' = pending_shared_cids,
        pending_newly_shared' = pending_newly_shared,
        split_aborted' = split_aborted,
        zombie_rejected' = zombie_rejected,
        zombie_accepted' = zombie_accepted,
        sealed_write_snapshot' = sealed_write_snapshot
      }
    }
  }

  // Host lease expires: shard loses its owner and awaits OP_POOL_SEAL + failover.
  action expireLease(sid: int): bool = all {
    sid.in(shards.keys()),
    val s = shards.get(sid)
    all {
      s.state != "REMOVED",
      s.owner != 0,
      shards' = shards.put(sid, { ...s, owner: 0 }),
      chunks' = chunks,
      shared_sst_refs' = shared_sst_refs,
      next_shard_id' = next_shard_id,
      next_sst_id' = next_sst_id,
      pending_split_parent' = pending_split_parent,
      pending_split_owner' = pending_split_owner,
      pending_split_epoch' = pending_split_epoch,
      pending_left_id' = pending_left_id,
      pending_right_id' = pending_right_id,
      pending_shared_cids' = pending_shared_cids,
      pending_newly_shared' = pending_newly_shared,
      split_aborted' = split_aborted,
      zombie_rejected' = zombie_rejected,
      zombie_accepted' = zombie_accepted,
      sealed_write_snapshot' = sealed_write_snapshot
    }
  }

  // OP_POOL_SEAL previous owner's chunks and claim failover lease with monotonic epoch.
  action sealAndFailover(sid: int, new_owner: int): bool = all {
    sid.in(shards.keys()),
    new_owner.in(NODES),
    val s = shards.get(sid)
    all {
      s.state != "REMOVED",
      s.owner == 0,
      s.epoch < MAX_EPOCH,
      val newEpoch = s.epoch + 1
      val toSeal = chunks.keys().filter(cid => {
        val c = chunks.get(cid)
        not(c.sealed) and c.epoch <= s.epoch and (c.origin_shard == sid or s.ssts.exists(r => r.cid == cid))
      })
      val nextChunks = chunks.keys().mapBy(cid =>
        if (cid.in(toSeal)) { ...chunks.get(cid), sealed: true }
        else chunks.get(cid)
      )
      val nextSnapshot = toSeal.fold(sealed_write_snapshot, (acc, cid) =>
        acc.put(cid, chunks.get(cid).writes)
      )
      all {
        shards' = shards.put(sid, { ...s, owner: new_owner, epoch: newEpoch }),
        chunks' = nextChunks,
        sealed_write_snapshot' = nextSnapshot,
        shared_sst_refs' = shared_sst_refs,
        next_shard_id' = next_shard_id,
        next_sst_id' = next_sst_id,
        pending_split_parent' = pending_split_parent,
        pending_split_owner' = pending_split_owner,
        pending_split_epoch' = pending_split_epoch,
        pending_left_id' = pending_left_id,
        pending_right_id' = pending_right_id,
        pending_shared_cids' = pending_shared_cids,
        pending_newly_shared' = pending_newly_shared,
        split_aborted' = split_aborted,
        zombie_rejected' = zombie_rejected,
        zombie_accepted' = zombie_accepted
      }
    }
  }

  // Late zombie write attempt on a superseded chunk: rejected when OP_POOL_SEAL ran.
  action zombieWriteAttempt(cid: int): bool = all {
    cid.in(chunks.keys()),
    val c = chunks.get(cid)
    val origin = shards.get(c.origin_shard)
    all {
      c.epoch < origin.epoch or c.sealed,
      val fenced = c.sealed
      all {
        zombie_rejected' = if (fenced) true else zombie_rejected,
        zombie_accepted' = if (fenced) zombie_accepted else true,
        shards' = shards,
        chunks' = chunks,
        shared_sst_refs' = shared_sst_refs,
        next_shard_id' = next_shard_id,
        next_sst_id' = next_sst_id,
        pending_split_parent' = pending_split_parent,
        pending_split_owner' = pending_split_owner,
        pending_split_epoch' = pending_split_epoch,
        pending_left_id' = pending_left_id,
        pending_right_id' = pending_right_id,
        pending_shared_cids' = pending_shared_cids,
        pending_newly_shared' = pending_newly_shared,
        split_aborted' = split_aborted,
        sealed_write_snapshot' = sealed_write_snapshot
      }
    }
  }

  action step = any {
    nondet sid = oneOf(1.to(MAX_SHARDS))
    nondet lo = oneOf(0.to(MAX_KEY - 1))
    nondet hi = oneOf(1.to(MAX_KEY))
    flushSst(sid, lo, hi),

    nondet sid = oneOf(1.to(MAX_SHARDS))
    nondet cid = oneOf(1.to(MAX_SSTS))
    writeChunk(sid, cid),

    nondet sid = oneOf(1.to(MAX_SHARDS))
    nondet pt = oneOf(1.to(MAX_KEY - 1))
    beginSplit(sid, pt),

    commitSplit,
    abortSplit,

    nondet sid = oneOf(1.to(MAX_SHARDS))
    nondet cid = oneOf(1.to(MAX_SSTS))
    compactAwaySst(sid, cid),

    nondet sid = oneOf(1.to(MAX_SHARDS))
    expireLease(sid),

    nondet sid = oneOf(1.to(MAX_SHARDS))
    nondet n = oneOf(NODES)
    sealAndFailover(sid, n),

    nondet cid = oneOf(1.to(MAX_SSTS))
    zombieWriteAttempt(cid)
  }

  // Invariant 1: non-removed shards always partition [0, MAX_KEY) exactly.
  val NoOverlapOrGap =
    0.to(MAX_KEY - 1).forall(k =>
      shards.keys().filter(sid => {
        val s = shards.get(sid)
        s.state != "REMOVED" and s.low <= k and k < s.high
      }).size() == 1
    )

  // Invariant 2: no SST referenced by any non-removed shard is ever deleted.
  val NoLiveSstDeleted =
    shards.keys().forall(sid => {
      val s = shards.get(sid)
      s.state != "REMOVED" implies s.ssts.forall(r => not(chunks.get(r.cid).deleted))
    })

  // Invariant 3: shared_sst_refs matches exact live refcount when no split is
  // in progress, and is safely >= live refcount mid-split before Shard 0 flip.
  val RefCountMatchesLiveRefs =
    shared_sst_refs.keys().forall(cid => {
      val live = liveRefCount(shards, cid)
      if (pending_split_parent == 0) shared_sst_refs.get(cid) == live
      else shared_sst_refs.get(cid) >= live
    })

  // Invariant 4: sealed chunks never accept new writes and stale chunks on live
  // shards are always sealed.
  val NoZombieCommitAfterSeal = all {
    not(zombie_accepted),
    chunks.keys().forall(cid => {
      val c = chunks.get(cid)
      val origin = shards.get(c.origin_shard)
      all {
        c.sealed implies (cid.in(sealed_write_snapshot.keys()) and c.writes == sealed_write_snapshot.get(cid)),
        (origin.state != "REMOVED" and c.epoch < origin.epoch) implies c.sealed
      }
    }),
    sealed_write_snapshot.keys().forall(cid =>
      cid.in(chunks.keys()) and chunks.get(cid).sealed and chunks.get(cid).writes == sealed_write_snapshot.get(cid)
    )
  }

  val AllInvariants = all {
    NoOverlapOrGap,
    NoLiveSstDeleted,
    RefCountMatchesLiveRefs,
    NoZombieCommitAfterSeal
  }

  // Reachability witnesses (violated when the scenario is reached).
  val WitnessNoSplitCommit = shards.keys().size() == 1
  val WitnessNoSplitAbort = not(split_aborted)
  val WitnessNoSealAndFailover = shards.keys().forall(sid => shards.get(sid).epoch == 1)
}
