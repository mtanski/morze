// Formal model of morzedb refcount outbox draining, monotonic exact-once
// watermarks, refcounted TempPin, and barrier-gated pack GC.
//
// Invariants:
//   - NoLivePackDeleted: GC never deletes a pack with live refs or active pins.
//   - NoDoubleApply: no outbox entry (src, seq) is ever applied more than once.
//   - WatermarkMonotonic: target shard watermarks never regress.
//   - RefCountNonNegative: target shard pack refcounts never go negative.
module outbox_gc_barrier {
  pure val SRC_SHARDS: Set[int] = Set(1, 2)
  pure val PACKS: Set[int] = Set(1, 2, 3)
  pure val MAX_SEQ: int = 8
  pure val MAX_EPOCH: int = 12

  type OutboxEntry = {
    src: int,
    seq: int,
    pack_id: int,
    delta: int,    // +1 or -1
    epoch: int
  }

  type Pack = {
    id: int,
    exists: bool,
    created_epoch: int,
    ref_count: int,           // applied on target shard
    live_data_refs: int,      // ground-truth refs on source shards
    pin_count: int,           // active unexpired TempPins
    last_pin_expire_epoch: int,
    src_barrier: int -> int,  // minimum watermark[src] required before GC
    deleted: bool
  }

  var epoch: int
  var next_seq: int -> int
  var outbox: Set[OutboxEntry]
  var in_flight: Set[OutboxEntry]
  var watermark: int -> int
  var prev_watermark: int -> int
  var global_watermark_epoch: int
  var packs: int -> Pack
  var applied_seqs: int -> Set[int]

  pure def mkPack(id: int): Pack = {
    id: id,
    exists: false,
    created_epoch: 0,
    ref_count: 0,
    live_data_refs: 0,
    pin_count: 0,
    last_pin_expire_epoch: 0,
    src_barrier: Map(1 -> 0, 2 -> 0),
    deleted: false
  }

  action init = all {
    epoch' = 1,
    next_seq' = Map(1 -> 1, 2 -> 1),
    outbox' = Set(),
    in_flight' = Set(),
    watermark' = Map(1 -> 0, 2 -> 0),
    prev_watermark' = Map(1 -> 0, 2 -> 0),
    global_watermark_epoch' = 0,
    packs' = Map(1 -> mkPack(1), 2 -> mkPack(2), 3 -> mkPack(3)),
    applied_seqs' = Map(1 -> Set(), 2 -> Set())
  }

  // Source shard creates a pack and atomically appends (seq, pack_id, +1) to morze_ref_outbox.
  action createPackWithRef(src: int, pid: int): bool = all {
    src.in(SRC_SHARDS),
    pid.in(PACKS),
    epoch < MAX_EPOCH,
    next_seq.get(src) <= MAX_SEQ,
    val p = packs.get(pid)
    all {
      not(p.exists),
      not(p.deleted),
      val seq = next_seq.get(src)
      val e: OutboxEntry = { src: src, seq: seq, pack_id: pid, delta: 1, epoch: epoch }
      val newP: Pack = {
        ...p,
        exists: true,
        created_epoch: epoch,
        live_data_refs: 1,
        src_barrier: p.src_barrier.put(src, seq)
      }
      all {
        epoch' = epoch + 1,
        next_seq' = next_seq.put(src, seq + 1),
        outbox' = outbox.union(Set(e)),
        packs' = packs.put(pid, newP),
        in_flight' = in_flight,
        watermark' = watermark,
        prev_watermark' = prev_watermark,
        global_watermark_epoch' = global_watermark_epoch,
        applied_seqs' = applied_seqs
      }
    }
  }

  // Source shard adds a reference and atomically appends (seq, pack_id, +1).
  action addRef(src: int, pid: int): bool = all {
    src.in(SRC_SHARDS),
    pid.in(PACKS),
    epoch < MAX_EPOCH,
    next_seq.get(src) <= MAX_SEQ,
    val p = packs.get(pid)
    all {
      p.exists,
      not(p.deleted),
      p.live_data_refs > 0,
      val seq = next_seq.get(src)
      val e: OutboxEntry = { src: src, seq: seq, pack_id: pid, delta: 1, epoch: epoch }
      val newP: Pack = {
        ...p,
        live_data_refs: p.live_data_refs + 1,
        src_barrier: p.src_barrier.put(src, seq)
      }
      all {
        epoch' = epoch + 1,
        next_seq' = next_seq.put(src, seq + 1),
        outbox' = outbox.union(Set(e)),
        packs' = packs.put(pid, newP),
        in_flight' = in_flight,
        watermark' = watermark,
        prev_watermark' = prev_watermark,
        global_watermark_epoch' = global_watermark_epoch,
        applied_seqs' = applied_seqs
      }
    }
  }

  // Source shard removes a reference and atomically appends (seq, pack_id, -1).
  action removeRef(src: int, pid: int): bool = all {
    src.in(SRC_SHARDS),
    pid.in(PACKS),
    epoch < MAX_EPOCH,
    next_seq.get(src) <= MAX_SEQ,
    val p = packs.get(pid)
    all {
      p.exists,
      not(p.deleted),
      p.live_data_refs > 0,
      val seq = next_seq.get(src)
      val e: OutboxEntry = { src: src, seq: seq, pack_id: pid, delta: -1, epoch: epoch }
      val newP: Pack = {
        ...p,
        live_data_refs: p.live_data_refs - 1,
        src_barrier: p.src_barrier.put(src, seq)
      }
      all {
        epoch' = epoch + 1,
        next_seq' = next_seq.put(src, seq + 1),
        outbox' = outbox.union(Set(e)),
        packs' = packs.put(pid, newP),
        in_flight' = in_flight,
        watermark' = watermark,
        prev_watermark' = prev_watermark,
        global_watermark_epoch' = global_watermark_epoch,
        applied_seqs' = applied_seqs
      }
    }
  }

  // OutboxDrainer sends an entry (may duplicate or reorder across retries).
  action drainerSend(e: OutboxEntry): bool = all {
    e.in(outbox),
    in_flight' = in_flight.union(Set(e)),
    epoch' = epoch,
    next_seq' = next_seq,
    outbox' = outbox,
    watermark' = watermark,
    prev_watermark' = prev_watermark,
    global_watermark_epoch' = global_watermark_epoch,
    packs' = packs,
    applied_seqs' = applied_seqs
  }

  // Network/drainer crash drops in-flight messages; outbox retains them for retry.
  action drainerCrash: bool = all {
    in_flight.size() > 0,
    in_flight' = Set(),
    epoch' = epoch,
    next_seq' = next_seq,
    outbox' = outbox,
    watermark' = watermark,
    prev_watermark' = prev_watermark,
    global_watermark_epoch' = global_watermark_epoch,
    packs' = packs,
    applied_seqs' = applied_seqs
  }

  // Target shard delivers an in-flight entry using monotonic outbox watermarks:
  //   - seq <= watermark[src]: duplicate/stale -> ignored (no-op)
  //   - seq == watermark[src] + 1: exact-once apply, advance watermark
  //   - seq > watermark[src] + 1: out-of-order -> leave for retry
  action targetDeliver(e: OutboxEntry): bool = all {
    e.in(in_flight),
    val curWm = watermark.get(e.src)
    if (e.seq <= curWm) {
      // Duplicate or replayed message: safely deduplicated.
      all {
        in_flight' = in_flight.exclude(Set(e)),
        epoch' = epoch,
        next_seq' = next_seq,
        outbox' = outbox,
        watermark' = watermark,
        prev_watermark' = prev_watermark,
        global_watermark_epoch' = global_watermark_epoch,
        packs' = packs,
        applied_seqs' = applied_seqs
      }
    } else if (e.seq == curWm + 1 and packs.get(e.pack_id).ref_count + e.delta >= 0) {
      val p = packs.get(e.pack_id)
      val nextRef = p.ref_count + e.delta
      val nextWmEpoch = if (e.epoch > global_watermark_epoch) e.epoch else global_watermark_epoch
      all {
        prev_watermark' = watermark,
        watermark' = watermark.put(e.src, e.seq),
        global_watermark_epoch' = nextWmEpoch,
        packs' = packs.put(e.pack_id, { ...p, ref_count: nextRef }),
        applied_seqs' = applied_seqs.put(e.src, applied_seqs.get(e.src).union(Set(e.seq))),
        in_flight' = in_flight.exclude(Set(e)),
        epoch' = epoch,
        next_seq' = next_seq,
        outbox' = outbox
      }
    } else {
      // Out-of-order arrival or cross-shard -1 arriving before +1: defer for retry.
      all {
        in_flight' = in_flight,
        epoch' = epoch,
        next_seq' = next_seq,
        outbox' = outbox,
        watermark' = watermark,
        prev_watermark' = prev_watermark,
        global_watermark_epoch' = global_watermark_epoch,
        packs' = packs,
        applied_seqs' = applied_seqs
      }
    }
  }

  // Acquire a refcounted TempPin on an existing non-deleted pack.
  action tempPin(pid: int): bool = all {
    pid.in(PACKS),
    val p = packs.get(pid)
    all {
      p.exists,
      not(p.deleted),
      packs' = packs.put(pid, { ...p, pin_count: p.pin_count + 1 }),
      epoch' = epoch,
      next_seq' = next_seq,
      outbox' = outbox,
      in_flight' = in_flight,
      watermark' = watermark,
      prev_watermark' = prev_watermark,
      global_watermark_epoch' = global_watermark_epoch,
      applied_seqs' = applied_seqs
    }
  }

  // Release or expire a TempPin, advancing the pack's barrier epoch.
  action tempUnpinOrExpire(pid: int): bool = all {
    pid.in(PACKS),
    epoch < MAX_EPOCH,
    val p = packs.get(pid)
    all {
      p.exists,
      not(p.deleted),
      p.pin_count > 0,
      val newPinEpoch = if (p.pin_count == 1) epoch else p.last_pin_expire_epoch
      all {
        epoch' = epoch + 1,
        packs' = packs.put(pid, { ...p, pin_count: p.pin_count - 1, last_pin_expire_epoch: newPinEpoch }),
        next_seq' = next_seq,
        outbox' = outbox,
        in_flight' = in_flight,
        watermark' = watermark,
        prev_watermark' = prev_watermark,
        global_watermark_epoch' = global_watermark_epoch,
        applied_seqs' = applied_seqs
      }
    }
  }

  // Idle barrier tick: when all source shards have zero pending undelivered outbox
  // entries, advance global_watermark_epoch to the current epoch so expired
  // TempPins do not deadlock pack GC.
  action idleBarrierTick: bool = all {
    SRC_SHARDS.forall(src => watermark.get(src) == next_seq.get(src) - 1),
    global_watermark_epoch < epoch,
    global_watermark_epoch' = epoch,
    epoch' = epoch,
    next_seq' = next_seq,
    outbox' = outbox,
    in_flight' = in_flight,
    watermark' = watermark,
    prev_watermark' = prev_watermark,
    packs' = packs,
    applied_seqs' = applied_seqs
  }

  // GC deletes a pack ONLY when ref_count == 0, no unexpired pin exists, AND
  // the global outbox watermark barrier has caught up past the pack's creation,
  // pin-expiry epoch, and per-source mutation sequence barriers.
  action gcDeletePack(pid: int): bool = all {
    pid.in(PACKS),
    val p = packs.get(pid)
    all {
      p.exists,
      not(p.deleted),
      p.ref_count == 0,
      p.pin_count == 0,
      SRC_SHARDS.forall(src => watermark.get(src) >= p.src_barrier.get(src)),
      global_watermark_epoch >= p.created_epoch,
      global_watermark_epoch >= p.last_pin_expire_epoch,
      packs' = packs.put(pid, { ...p, deleted: true }),
      epoch' = epoch,
      next_seq' = next_seq,
      outbox' = outbox,
      in_flight' = in_flight,
      watermark' = watermark,
      prev_watermark' = prev_watermark,
      global_watermark_epoch' = global_watermark_epoch,
      applied_seqs' = applied_seqs
    }
  }

  action step = any {
    nondet src = oneOf(SRC_SHARDS)
    nondet pid = oneOf(PACKS)
    createPackWithRef(src, pid),

    nondet src = oneOf(SRC_SHARDS)
    nondet pid = oneOf(PACKS)
    addRef(src, pid),

    nondet src = oneOf(SRC_SHARDS)
    nondet pid = oneOf(PACKS)
    removeRef(src, pid),

    all {
      outbox.size() > 0,
      nondet e = oneOf(outbox)
      drainerSend(e)
    },

    drainerCrash,

    all {
      in_flight.size() > 0,
      nondet e = oneOf(in_flight)
      targetDeliver(e)
    },

    nondet pid = oneOf(PACKS)
    tempPin(pid),

    nondet pid = oneOf(PACKS)
    tempUnpinOrExpire(pid),

    idleBarrierTick,

    nondet pid = oneOf(PACKS)
    gcDeletePack(pid)
  }

  // Invariant 1: GC never deletes a pack that still has live refs or active pins.
  val NoLivePackDeleted =
    PACKS.forall(pid => {
      val p = packs.get(pid)
      p.deleted implies (p.live_data_refs == 0 and p.pin_count == 0 and p.ref_count == 0)
    })

  // Invariant 2: applied_seqs is the exact contiguous prefix 1..watermark[src]
  // and each pack's ref_count matches the exact sum of applied outbox deltas.
  val NoDoubleApply = all {
    SRC_SHARDS.forall(src =>
      applied_seqs.get(src) == 1.to(watermark.get(src))
    ),
    PACKS.forall(pid => {
      val expectedRef = outbox
        .filter(e => e.pack_id == pid and e.seq.in(applied_seqs.get(e.src)))
        .fold(0, (acc, e) => acc + e.delta)
      packs.get(pid).ref_count == expectedRef
    })
  }

  // Invariant 3: monotonic watermarks never regress and stay bounded by next_seq.
  val WatermarkMonotonic = all {
    SRC_SHARDS.forall(src => all {
      watermark.get(src) >= prev_watermark.get(src),
      watermark.get(src) >= 0,
      watermark.get(src) < next_seq.get(src)
    }),
    global_watermark_epoch <= epoch
  }

  // Invariant 4: target shard pack refcounts never go negative.
  val RefCountNonNegative =
    PACKS.forall(pid => packs.get(pid).ref_count >= 0)

  val AllInvariants = all {
    NoLivePackDeleted,
    NoDoubleApply,
    WatermarkMonotonic,
    RefCountNonNegative
  }

  // Reachability witness (violated when gcDeletePack fires).
  val WitnessNoGcDelete = PACKS.forall(pid => not(packs.get(pid).deleted))
}
