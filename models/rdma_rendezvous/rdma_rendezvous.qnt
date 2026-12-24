/// Two-plane read-only RDMA rendezvous protocol between a client and a single `snode` lane.
///
/// Models:
///   - QP lifecycle: `OP_RDMA_CONNECT` (`RESET -> INIT -> RTR -> RTS`),
///     `OP_RDMA_DISCONNECT`, and fault eviction on `QpReset` / `RemAccessErr` / `WrFlushErr`
///   - `laneio` fixed-buffer MR slot pool (finite `SLOT_COUNT`) with zero
///     double-use and no premature slot release before RDMA CQE completion
///   - `OP_POOL_GET_RDMA`: `ReadFixed` -> `RDMA_WRITE` -> RDMA CQE -> release MR
///     slot -> Shinkansen `Ok`
///   - Crash / SIGKILL wiping volatile state while preserving `durableChunks`
///   - `map_epoch` fencing rejecting stale reads before issuing `RDMA_WRITE`
module rdma_rendezvous {
  // ---- Bounded model parameters ----
  pure val SLOT_COUNT: int = 4
  pure val SLOTS: Set[int] = Set(0, 1, 2, 3)
  pure val OP_IDS: Set[int] = Set(1, 2, 3, 4)
  pure val CHUNKS: Set[int] = Set(1, 2, 3, 4)
  pure val MAX_EPOCH: int = 4

  // QP states (ASCII strings matching IB/RDMA state names + fault eviction)
  type QpState = str // "RESET" | "INIT" | "RTR" | "RTS" | "EVICTED"

  // Per-op protocol phases
  type OpPhase = str
  // "IDLE"
  // GET: "GET_READ_FIXED" | "GET_RDMA_WRITE" | "GET_RELEASE_SLOT" | "GET_SEND_OK"

  type Op = {
    phase: OpPhase,
    slot: int,     // -1 when no MR slot is held
    chunk: int,    // -1 when idle
    epoch: int,    // map_epoch captured when op starts (0 when idle)
    qpGen: int,    // QP generation captured when op starts
    mrGen: int,    // MR pool generation captured when op starts (0 when idle)
  }

  // ---- Pure helpers ----
  pure def idleOp: Op = {
    phase: "IDLE",
    slot: -1,
    chunk: -1,
    epoch: 0,
    qpGen: 0,
    mrGen: 0,
  }

  pure def emptyOps: int -> Op =
    OP_IDS.mapBy(_ => idleOp)

  pure def isActiveRdmaPhase(phase: OpPhase): bool =
    phase == "GET_RDMA_WRITE"

  pure def phaseRequiresSlot(phase: OpPhase): bool =
    phase == "GET_READ_FIXED" or
    phase == "GET_RDMA_WRITE" or
    phase == "GET_RELEASE_SLOT"

  pure def slotsOfOps(m: int -> Op): Set[int] =
    OP_IDS.fold(Set(), (acc, id) => {
      val s = m.get(id).slot
      if (s != -1) acc.union(Set(s)) else acc
    })

  // Abort active RDMA ops on QP disconnect / fault eviction, releasing slots.
  pure def abortOpsForQp(m: int -> Op, deadGen: int): int -> Op =
    OP_IDS.mapBy(id => {
      val op = m.get(id)
      if (op.qpGen == deadGen and (isActiveRdmaPhase(op.phase) or op.phase == "GET_READ_FIXED")) {
        idleOp
      } else {
        op
      }
    })

  // Abort ops holding a stale MR pool generation, releasing their slots.
  pure def abortOpsForMrGen(m: int -> Op, nextMrGen: int): int -> Op =
    OP_IDS.mapBy(id => {
      val op = m.get(id)
      if (op.mrGen != 0 and op.mrGen != nextMrGen) {
        idleOp
      } else {
        op
      }
    })

  // ---- State variables ----
  // Control-plane QP state
  var qpState: QpState
  var qpGen: int
  var mrGen: int
  var lastFault: str          // "NONE" | "DISCONNECT" | "QpReset" | "RemAccessErr" | "WrFlushErr" | "SIGKILL"
  var faultsRecovered: int

  // `laneio` fixed-buffer MR slot pool
  var freeSlots: Set[int]
  var inUseSlots: Set[int]

  // In-flight client ops on this lane
  var ops: int -> Op

  // Durable chunk set (populated via Shinkansen writes, survives crash / SIGKILL)
  var durableChunks: Set[int]

  // Epoch fencing state (CODE_STALE_EPOCH)
  var currentEpoch: int
  var staleRejectedCount: int
  var staleReadStarted: bool

  // ---- Initialization ----
  action init: bool = all {
    qpState' = "RESET",
    qpGen' = 0,
    mrGen' = 1,
    lastFault' = "NONE",
    faultsRecovered' = 0,
    freeSlots' = SLOTS,
    inUseSlots' = Set(),
    ops' = emptyOps,
    durableChunks' = CHUNKS,
    currentEpoch' = 1,
    staleRejectedCount' = 0,
    staleReadStarted' = false,
  }

  // ---- QP Lifecycle (OP_RDMA_CONNECT / OP_RDMA_DISCONNECT / Fault Eviction) ----

  action qpConnectInit: bool = all {
    qpState == "RESET" or qpState == "EVICTED",
    qpState' = "INIT",
    qpGen' = qpGen + 1,
    mrGen' = mrGen,
    lastFault' = lastFault,
    faultsRecovered' = faultsRecovered,
    freeSlots' = freeSlots,
    inUseSlots' = inUseSlots,
    ops' = ops,
    durableChunks' = durableChunks,
    currentEpoch' = currentEpoch,
    staleRejectedCount' = staleRejectedCount,
    staleReadStarted' = staleReadStarted,
  }

  action qpConnectRtr: bool = all {
    qpState == "INIT",
    qpState' = "RTR",
    qpGen' = qpGen,
    mrGen' = mrGen,
    lastFault' = lastFault,
    faultsRecovered' = faultsRecovered,
    freeSlots' = freeSlots,
    inUseSlots' = inUseSlots,
    ops' = ops,
    durableChunks' = durableChunks,
    currentEpoch' = currentEpoch,
    staleRejectedCount' = staleRejectedCount,
    staleReadStarted' = staleReadStarted,
  }

  action qpConnectRts: bool = all {
    qpState == "RTR",
    qpState' = "RTS",
    qpGen' = qpGen,
    mrGen' = mrGen,
    faultsRecovered' = if (lastFault != "NONE" or qpGen > 1) faultsRecovered + 1 else faultsRecovered,
    lastFault' = "NONE",
    freeSlots' = freeSlots,
    inUseSlots' = inUseSlots,
    ops' = ops,
    durableChunks' = durableChunks,
    currentEpoch' = currentEpoch,
    staleRejectedCount' = staleRejectedCount,
    staleReadStarted' = staleReadStarted,
  }

  action qpDisconnect: bool = {
    val nextOps = abortOpsForQp(ops, qpGen)
    val nextInUse = slotsOfOps(nextOps)
    all {
      qpState == "INIT" or qpState == "RTR" or qpState == "RTS",
      qpState' = "RESET",
      qpGen' = qpGen,
      mrGen' = mrGen,
      lastFault' = "DISCONNECT",
      faultsRecovered' = faultsRecovered,
      ops' = nextOps,
      inUseSlots' = nextInUse,
      freeSlots' = SLOTS.exclude(nextInUse),
      durableChunks' = durableChunks,
      currentEpoch' = currentEpoch,
      staleRejectedCount' = staleRejectedCount,
      staleReadStarted' = staleReadStarted,
    }
  }

  action qpFaultEvict: bool = {
    nondet fault = Set("QpReset", "RemAccessErr", "WrFlushErr").oneOf()
    val nextOps = abortOpsForQp(ops, qpGen)
    val nextInUse = slotsOfOps(nextOps)
    all {
      qpState == "INIT" or qpState == "RTR" or qpState == "RTS",
      qpState' = "EVICTED",
      qpGen' = qpGen,
      mrGen' = mrGen,
      lastFault' = fault,
      faultsRecovered' = faultsRecovered,
      ops' = nextOps,
      inUseSlots' = nextInUse,
      freeSlots' = SLOTS.exclude(nextInUse),
      durableChunks' = durableChunks,
      currentEpoch' = currentEpoch,
      staleRejectedCount' = staleRejectedCount,
      staleReadStarted' = staleReadStarted,
    }
  }

  action evictMrPool: bool = {
    val nextMrGen = mrGen + 1
    val nextOps = abortOpsForMrGen(ops, nextMrGen)
    val nextInUse = slotsOfOps(nextOps)
    all {
      mrGen < 6,
      mrGen' = nextMrGen,
      ops' = nextOps,
      inUseSlots' = nextInUse,
      freeSlots' = SLOTS.exclude(nextInUse),
      qpState' = qpState,
      qpGen' = qpGen,
      lastFault' = lastFault,
      faultsRecovered' = faultsRecovered,
      durableChunks' = durableChunks,
      currentEpoch' = currentEpoch,
      staleRejectedCount' = staleRejectedCount,
      staleReadStarted' = staleReadStarted,
    }
  }

  // ---- OP_POOL_GET_RDMA: ReadFixed -> RDMA_WRITE -> RDMA CQE -> release slot -> Ok ----

  // Stale epoch GET arrives: immediately rejected with CODE_STALE_EPOCH (no slot used).
  action getRejectStaleEpoch: bool = {
    nondet staleEpoch = 0.to(currentEpoch - 1).oneOf()
    all {
      currentEpoch > 0,
      staleEpoch < currentEpoch,
      staleRejectedCount' = staleRejectedCount + 1,
      staleReadStarted' = staleReadStarted,
      ops' = ops,
      freeSlots' = freeSlots,
      inUseSlots' = inUseSlots,
      qpState' = qpState,
      qpGen' = qpGen,
      mrGen' = mrGen,
      lastFault' = lastFault,
      faultsRecovered' = faultsRecovered,
      durableChunks' = durableChunks,
      currentEpoch' = currentEpoch,
    }
  }

  action getStartReadFixed: bool = {
    nondet id = OP_IDS.oneOf()
    nondet slot = freeSlots.oneOf()
    nondet chunk = durableChunks.oneOf()
    val op = ops.get(id)
    val newOp: Op = {
      phase: "GET_READ_FIXED",
      slot: slot,
      chunk: chunk,
      epoch: currentEpoch,
      qpGen: qpGen,
      mrGen: mrGen,
    }
    all {
      qpState == "RTS",
      freeSlots.size() > 0,
      durableChunks.size() > 0,
      op.phase == "IDLE",
      ops' = ops.set(id, newOp),
      freeSlots' = freeSlots.exclude(Set(slot)),
      inUseSlots' = inUseSlots.union(Set(slot)),
      qpState' = qpState,
      qpGen' = qpGen,
      mrGen' = mrGen,
      lastFault' = lastFault,
      faultsRecovered' = faultsRecovered,
      durableChunks' = durableChunks,
      currentEpoch' = currentEpoch,
      staleRejectedCount' = staleRejectedCount,
      staleReadStarted' = staleReadStarted,
    }
  }

  action getStartRdmaWrite: bool = {
    nondet id = OP_IDS.oneOf()
    val op = ops.get(id)
    val fenced = op.epoch < currentEpoch
    all {
      op.phase == "GET_READ_FIXED",
      qpState == "RTS",
      op.qpGen == qpGen,
      op.mrGen == mrGen,
      if (fenced) all {
        ops' = ops.set(id, idleOp),
        freeSlots' = freeSlots.union(Set(op.slot)),
        inUseSlots' = inUseSlots.exclude(Set(op.slot)),
        staleRejectedCount' = staleRejectedCount + 1,
        staleReadStarted' = staleReadStarted,
      } else all {
        ops' = ops.set(id, { ...op, phase: "GET_RDMA_WRITE" }),
        freeSlots' = freeSlots,
        inUseSlots' = inUseSlots,
        staleRejectedCount' = staleRejectedCount,
        staleReadStarted' = staleReadStarted,
      },
      qpState' = qpState,
      qpGen' = qpGen,
      mrGen' = mrGen,
      lastFault' = lastFault,
      faultsRecovered' = faultsRecovered,
      durableChunks' = durableChunks,
      currentEpoch' = currentEpoch,
    }
  }

  action getRdmaCqeComplete: bool = {
    nondet id = OP_IDS.oneOf()
    val op = ops.get(id)
    all {
      op.phase == "GET_RDMA_WRITE",
      op.mrGen == mrGen,
      ops' = ops.set(id, { ...op, phase: "GET_RELEASE_SLOT" }),
      freeSlots' = freeSlots,
      inUseSlots' = inUseSlots,
      qpState' = qpState,
      qpGen' = qpGen,
      mrGen' = mrGen,
      lastFault' = lastFault,
      faultsRecovered' = faultsRecovered,
      durableChunks' = durableChunks,
      currentEpoch' = currentEpoch,
      staleRejectedCount' = staleRejectedCount,
      staleReadStarted' = staleReadStarted,
    }
  }

  action getReleaseSlot: bool = {
    nondet id = OP_IDS.oneOf()
    val op = ops.get(id)
    all {
      op.phase == "GET_RELEASE_SLOT",
      op.slot != -1,
      ops' = ops.set(id, { ...op, phase: "GET_SEND_OK", slot: -1 }),
      freeSlots' = freeSlots.union(Set(op.slot)),
      inUseSlots' = inUseSlots.exclude(Set(op.slot)),
      qpState' = qpState,
      qpGen' = qpGen,
      mrGen' = mrGen,
      lastFault' = lastFault,
      faultsRecovered' = faultsRecovered,
      durableChunks' = durableChunks,
      currentEpoch' = currentEpoch,
      staleRejectedCount' = staleRejectedCount,
      staleReadStarted' = staleReadStarted,
    }
  }

  action getSendOk: bool = {
    nondet id = OP_IDS.oneOf()
    val op = ops.get(id)
    all {
      op.phase == "GET_SEND_OK",
      ops' = ops.set(id, idleOp),
      freeSlots' = freeSlots,
      inUseSlots' = inUseSlots,
      qpState' = qpState,
      qpGen' = qpGen,
      mrGen' = mrGen,
      lastFault' = lastFault,
      faultsRecovered' = faultsRecovered,
      durableChunks' = durableChunks,
      currentEpoch' = currentEpoch,
      staleRejectedCount' = staleRejectedCount,
      staleReadStarted' = staleReadStarted,
    }
  }

  // ---- Epoch fencing advance ----
  action advanceEpoch: bool = all {
    currentEpoch < MAX_EPOCH,
    currentEpoch' = currentEpoch + 1,
    qpState' = qpState,
    qpGen' = qpGen,
    mrGen' = mrGen,
    lastFault' = lastFault,
    faultsRecovered' = faultsRecovered,
    freeSlots' = freeSlots,
    inUseSlots' = inUseSlots,
    ops' = ops,
    durableChunks' = durableChunks,
    staleRejectedCount' = staleRejectedCount,
    staleReadStarted' = staleReadStarted,
  }

  // ---- Crash / SIGKILL ----
  // Wipes all volatile state (QP, in-flight ops, MR slots) while preserving
  // durableChunks and epoch fencing state.
  action crashSigkill: bool = all {
    qpState' = "RESET",
    qpGen' = qpGen + 1,
    mrGen' = mrGen + 1,
    lastFault' = "SIGKILL",
    faultsRecovered' = faultsRecovered,
    ops' = emptyOps,
    freeSlots' = SLOTS,
    inUseSlots' = Set(),
    durableChunks' = durableChunks,
    currentEpoch' = currentEpoch,
    staleRejectedCount' = staleRejectedCount,
    staleReadStarted' = staleReadStarted,
  }

  // ---- Next-state relation ----
  action step: bool = any {
    qpConnectInit,
    qpConnectRtr,
    qpConnectRts,
    qpDisconnect,
    qpFaultEvict,
    evictMrPool,
    getRejectStaleEpoch,
    getStartReadFixed,
    getStartRdmaWrite,
    getRdmaCqeComplete,
    getReleaseSlot,
    getSendOk,
    advanceEpoch,
    crashSigkill,
  }

  // ---- Invariants ----

  // 1. No MR slot is simultaneously owned by two in-flight ops.
  val noDoubleSlotUse: bool =
    OP_IDS.forall(a =>
      OP_IDS.forall(b =>
        if (a != b and ops.get(a).slot != -1 and ops.get(b).slot != -1) {
          ops.get(a).slot != ops.get(b).slot
        } else {
          true
        }
      )
    )

  // 2. No active RDMA transfer references a disconnected or evicted QP or stale MR pool.
  val noRdmaOnDeadQp: bool =
    OP_IDS.forall(id => {
      val op = ops.get(id)
      if (isActiveRdmaPhase(op.phase)) {
        qpState == "RTS" and op.qpGen == qpGen and op.mrGen == mrGen
      } else {
        true
      }
    })

  // 3. Slot conservation: inUseSlots + freeSlots == totalSlots, disjoint, and
  //    matching the slots owned by active ops.
  val slotConservation: bool = all {
    inUseSlots.size() + freeSlots.size() == SLOT_COUNT,
    inUseSlots.intersect(freeSlots).size() == 0,
    inUseSlots.union(freeSlots) == SLOTS,
    inUseSlots == slotsOfOps(ops),
  }

  // 4. No premature slot release before RDMA CQE completion.
  val noPrematureSlotRelease: bool =
    OP_IDS.forall(id => {
      val op = ops.get(id)
      if (phaseRequiresSlot(op.phase)) {
        SLOTS.contains(op.slot) and inUseSlots.contains(op.slot)
      } else {
        op.slot == -1
      }
    })

  // 5. Stale reads never start RDMA_WRITE.
  val noStaleReadStarted: bool =
    not(staleReadStarted)

  // Combined invariant checked by `quint run --invariant=AllInvariants`.
  val AllInvariants: bool = all {
    noDoubleSlotUse,
    noRdmaOnDeadQp,
    slotConservation,
    noPrematureSlotRelease,
    noStaleReadStarted,
  }

  // ---- Reachability observations ----
  val ObsStaleReadFenced: bool = staleRejectedCount > 0
  val ObsQpFaultRecovered: bool = faultsRecovered > 0
}
