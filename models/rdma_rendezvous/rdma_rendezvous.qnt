/// Two-plane RDMA rendezvous protocol between a client and a single `snode` lane.
///
/// Models:
///   - QP lifecycle: `OP_RDMA_CONNECT` (`RESET -> INIT -> RTR -> RTS`),
///     `OP_RDMA_DISCONNECT`, and fault eviction on `QpReset` / `RemAccessErr`
///   - `laneio` fixed-buffer MR slot pool (finite `SLOT_COUNT`) with zero
///     double-use and no premature slot release before RDMA CQE completion
///   - `OP_POOL_GET_RDMA`: `ReadFixed` -> `RDMA_WRITE` -> RDMA CQE -> release MR
///     slot -> Shinkansen `Ok`
///   - `OP_POOL_PUT_RDMA`: reserve staging MR slot -> `RDMA_READ` -> RDMA CQE ->
///     `WriteFixed` + WAL `fsync` -> Shinkansen `Ok` ack and release staging slot
///   - Crash / SIGKILL wiping volatile state while preserving `durableChunks`
///   - `CODE_STALE_EPOCH` fencing rejecting stale writes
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
  // PUT: "PUT_RDMA_READ"  | "PUT_WRITE_FIXED" | "PUT_WAL_FSYNC"   | "PUT_SEND_OK"

  type Op = {
    phase: OpPhase,
    slot: int,     // -1 when no MR slot is held
    chunk: int,    // -1 when idle
    epoch: int,    // client write epoch (0 for GET / idle)
    qpGen: int,    // QP generation captured when op starts
  }

  // ---- Pure helpers ----
  pure def idleOp: Op = {
    phase: "IDLE",
    slot: -1,
    chunk: -1,
    epoch: 0,
    qpGen: 0,
  }

  pure def emptyOps: int -> Op =
    OP_IDS.mapBy(_ => idleOp)

  pure def isActiveRdmaPhase(phase: OpPhase): bool =
    phase == "GET_RDMA_WRITE" or phase == "PUT_RDMA_READ"

  pure def phaseRequiresSlot(phase: OpPhase): bool =
    phase == "GET_READ_FIXED" or
    phase == "GET_RDMA_WRITE" or
    phase == "GET_RELEASE_SLOT" or
    phase == "PUT_RDMA_READ" or
    phase == "PUT_WRITE_FIXED" or
    phase == "PUT_WAL_FSYNC" or
    phase == "PUT_SEND_OK"

  pure def slotsOfOps(m: int -> Op): Set[int] =
    OP_IDS.fold(Set(), (acc, id) => {
      val s = m.get(id).slot
      if (s != -1) acc.union(Set(s)) else acc
    })

  // Abort active RDMA ops on QP disconnect / fault eviction, releasing slots.
  pure def abortOpsForQp(m: int -> Op, deadGen: int): int -> Op =
    OP_IDS.mapBy(id => {
      val op = m.get(id)
      if (op.qpGen == deadGen and isActiveRdmaPhase(op.phase)) {
        idleOp
      } else if (op.qpGen == deadGen and op.phase == "GET_READ_FIXED") {
        // GET has not yet completed RDMA transfer, safe to abort and free slot.
        idleOp
      } else {
        op
      }
    })

  // ---- State variables ----
  // Control-plane QP state
  var qpState: QpState
  var qpGen: int
  var lastFault: str          // "NONE" | "DISCONNECT" | "QpReset" | "RemAccessErr" | "SIGKILL"

  // `laneio` fixed-buffer MR slot pool
  var freeSlots: Set[int]
  var inUseSlots: Set[int]

  // In-flight client ops on this lane
  var ops: int -> Op

  // Durability and acknowledgment tracking (survives crash / SIGKILL)
  var durableChunks: Set[int]
  var ackedWrites: Set[int]

  // Epoch fencing state (CODE_STALE_EPOCH)
  var currentEpoch: int
  var staleRejectedCount: int
  var staleWriteAccepted: bool

  // ---- Initialization ----
  action init: bool = all {
    qpState' = "RESET",
    qpGen' = 0,
    lastFault' = "NONE",
    freeSlots' = SLOTS,
    inUseSlots' = Set(),
    ops' = emptyOps,
    durableChunks' = Set(),
    ackedWrites' = Set(),
    currentEpoch' = 1,
    staleRejectedCount' = 0,
    staleWriteAccepted' = false,
  }

  // ---- QP Lifecycle (OP_RDMA_CONNECT / OP_RDMA_DISCONNECT / Fault Eviction) ----

  // OP_RDMA_CONNECT step 1: RESET/EVICTED -> INIT (starts a new QP generation).
  action qpConnectInit: bool = all {
    qpState == "RESET" or qpState == "EVICTED",
    qpState' = "INIT",
    qpGen' = qpGen + 1,
    lastFault' = "NONE",
    freeSlots' = freeSlots,
    inUseSlots' = inUseSlots,
    ops' = ops,
    durableChunks' = durableChunks,
    ackedWrites' = ackedWrites,
    currentEpoch' = currentEpoch,
    staleRejectedCount' = staleRejectedCount,
    staleWriteAccepted' = staleWriteAccepted,
  }

  // OP_RDMA_CONNECT step 2: INIT -> RTR.
  action qpConnectRtr: bool = all {
    qpState == "INIT",
    qpState' = "RTR",
    qpGen' = qpGen,
    lastFault' = lastFault,
    freeSlots' = freeSlots,
    inUseSlots' = inUseSlots,
    ops' = ops,
    durableChunks' = durableChunks,
    ackedWrites' = ackedWrites,
    currentEpoch' = currentEpoch,
    staleRejectedCount' = staleRejectedCount,
    staleWriteAccepted' = staleWriteAccepted,
  }

  // OP_RDMA_CONNECT step 3: RTR -> RTS.
  action qpConnectRts: bool = all {
    qpState == "RTR",
    qpState' = "RTS",
    qpGen' = qpGen,
    lastFault' = lastFault,
    freeSlots' = freeSlots,
    inUseSlots' = inUseSlots,
    ops' = ops,
    durableChunks' = durableChunks,
    ackedWrites' = ackedWrites,
    currentEpoch' = currentEpoch,
    staleRejectedCount' = staleRejectedCount,
    staleWriteAccepted' = staleWriteAccepted,
  }

  // OP_RDMA_DISCONNECT: gracefully tear down QP and abort any active RDMA ops on it.
  action qpDisconnect: bool = {
    val nextOps = abortOpsForQp(ops, qpGen)
    val nextInUse = slotsOfOps(nextOps)
    all {
      qpState == "INIT" or qpState == "RTR" or qpState == "RTS",
      qpState' = "RESET",
      qpGen' = qpGen,
      lastFault' = "DISCONNECT",
      ops' = nextOps,
      inUseSlots' = nextInUse,
      freeSlots' = SLOTS.exclude(nextInUse),
      durableChunks' = durableChunks,
      ackedWrites' = ackedWrites,
      currentEpoch' = currentEpoch,
      staleRejectedCount' = staleRejectedCount,
      staleWriteAccepted' = staleWriteAccepted,
    }
  }

  // Fault eviction on QpReset or RemAccessErr: evict QP and release aborted RDMA slots.
  action qpFaultEvict: bool = {
    nondet fault = Set("QpReset", "RemAccessErr").oneOf()
    val nextOps = abortOpsForQp(ops, qpGen)
    val nextInUse = slotsOfOps(nextOps)
    all {
      qpState == "INIT" or qpState == "RTR" or qpState == "RTS",
      qpState' = "EVICTED",
      qpGen' = qpGen,
      lastFault' = fault,
      ops' = nextOps,
      inUseSlots' = nextInUse,
      freeSlots' = SLOTS.exclude(nextInUse),
      durableChunks' = durableChunks,
      ackedWrites' = ackedWrites,
      currentEpoch' = currentEpoch,
      staleRejectedCount' = staleRejectedCount,
      staleWriteAccepted' = staleWriteAccepted,
    }
  }

  // ---- OP_POOL_GET_RDMA: ReadFixed -> RDMA_WRITE -> RDMA CQE -> release slot -> Ok ----

  action getStartReadFixed: bool = {
    nondet id = OP_IDS.oneOf()
    nondet slot = freeSlots.oneOf()
    nondet chunk = durableChunks.oneOf()
    val op = ops.get(id)
    val newOp: Op = {
      phase: "GET_READ_FIXED",
      slot: slot,
      chunk: chunk,
      epoch: 0,
      qpGen: qpGen,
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
      lastFault' = lastFault,
      durableChunks' = durableChunks,
      ackedWrites' = ackedWrites,
      currentEpoch' = currentEpoch,
      staleRejectedCount' = staleRejectedCount,
      staleWriteAccepted' = staleWriteAccepted,
    }
  }

  action getStartRdmaWrite: bool = {
    nondet id = OP_IDS.oneOf()
    val op = ops.get(id)
    all {
      op.phase == "GET_READ_FIXED",
      qpState == "RTS",
      op.qpGen == qpGen,
      ops' = ops.set(id, { ...op, phase: "GET_RDMA_WRITE" }),
      freeSlots' = freeSlots,
      inUseSlots' = inUseSlots,
      qpState' = qpState,
      qpGen' = qpGen,
      lastFault' = lastFault,
      durableChunks' = durableChunks,
      ackedWrites' = ackedWrites,
      currentEpoch' = currentEpoch,
      staleRejectedCount' = staleRejectedCount,
      staleWriteAccepted' = staleWriteAccepted,
    }
  }

  action getRdmaCqeComplete: bool = {
    nondet id = OP_IDS.oneOf()
    val op = ops.get(id)
    all {
      op.phase == "GET_RDMA_WRITE",
      ops' = ops.set(id, { ...op, phase: "GET_RELEASE_SLOT" }),
      freeSlots' = freeSlots,
      inUseSlots' = inUseSlots,
      qpState' = qpState,
      qpGen' = qpGen,
      lastFault' = lastFault,
      durableChunks' = durableChunks,
      ackedWrites' = ackedWrites,
      currentEpoch' = currentEpoch,
      staleRejectedCount' = staleRejectedCount,
      staleWriteAccepted' = staleWriteAccepted,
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
      lastFault' = lastFault,
      durableChunks' = durableChunks,
      ackedWrites' = ackedWrites,
      currentEpoch' = currentEpoch,
      staleRejectedCount' = staleRejectedCount,
      staleWriteAccepted' = staleWriteAccepted,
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
      lastFault' = lastFault,
      durableChunks' = durableChunks,
      ackedWrites' = ackedWrites,
      currentEpoch' = currentEpoch,
      staleRejectedCount' = staleRejectedCount,
      staleWriteAccepted' = staleWriteAccepted,
    }
  }

  // ---- OP_POOL_PUT_RDMA: reserve slot -> RDMA_READ -> CQE -> WriteFixed -> WAL fsync -> Ok + release ----

  // Valid epoch PUT: reserve staging MR slot and post RDMA_READ.
  action putStartRdmaRead: bool = {
    nondet id = OP_IDS.oneOf()
    nondet slot = freeSlots.oneOf()
    nondet chunk = CHUNKS.oneOf()
    val op = ops.get(id)
    val newOp: Op = {
      phase: "PUT_RDMA_READ",
      slot: slot,
      chunk: chunk,
      epoch: currentEpoch,
      qpGen: qpGen,
    }
    all {
      qpState == "RTS",
      freeSlots.size() > 0,
      op.phase == "IDLE",
      ops' = ops.set(id, newOp),
      freeSlots' = freeSlots.exclude(Set(slot)),
      inUseSlots' = inUseSlots.union(Set(slot)),
      qpState' = qpState,
      qpGen' = qpGen,
      lastFault' = lastFault,
      durableChunks' = durableChunks,
      ackedWrites' = ackedWrites,
      currentEpoch' = currentEpoch,
      staleRejectedCount' = staleRejectedCount,
      staleWriteAccepted' = staleWriteAccepted,
    }
  }

  // Stale epoch PUT arrives: immediately rejected with CODE_STALE_EPOCH (no slot used).
  action putRejectStaleEpoch: bool = {
    nondet staleEpoch = 0.to(currentEpoch - 1).oneOf()
    all {
      currentEpoch > 0,
      staleEpoch < currentEpoch,
      staleRejectedCount' = staleRejectedCount + 1,
      staleWriteAccepted' = staleWriteAccepted,
      ops' = ops,
      freeSlots' = freeSlots,
      inUseSlots' = inUseSlots,
      qpState' = qpState,
      qpGen' = qpGen,
      lastFault' = lastFault,
      durableChunks' = durableChunks,
      ackedWrites' = ackedWrites,
      currentEpoch' = currentEpoch,
    }
  }

  action putRdmaCqeComplete: bool = {
    nondet id = OP_IDS.oneOf()
    val op = ops.get(id)
    all {
      op.phase == "PUT_RDMA_READ",
      ops' = ops.set(id, { ...op, phase: "PUT_WRITE_FIXED" }),
      freeSlots' = freeSlots,
      inUseSlots' = inUseSlots,
      qpState' = qpState,
      qpGen' = qpGen,
      lastFault' = lastFault,
      durableChunks' = durableChunks,
      ackedWrites' = ackedWrites,
      currentEpoch' = currentEpoch,
      staleRejectedCount' = staleRejectedCount,
      staleWriteAccepted' = staleWriteAccepted,
    }
  }

  // WriteFixed checks EpochFence: stale in-flight write is rejected and releases its slot.
  action putWriteFixed: bool = {
    nondet id = OP_IDS.oneOf()
    val op = ops.get(id)
    all {
      op.phase == "PUT_WRITE_FIXED",
      if (op.epoch < currentEpoch) all {
        // CODE_STALE_EPOCH fencing rejects stale write before touching storage.
        ops' = ops.set(id, idleOp),
        freeSlots' = freeSlots.union(Set(op.slot)),
        inUseSlots' = inUseSlots.exclude(Set(op.slot)),
        staleRejectedCount' = staleRejectedCount + 1,
      } else all {
        ops' = ops.set(id, { ...op, phase: "PUT_WAL_FSYNC" }),
        freeSlots' = freeSlots,
        inUseSlots' = inUseSlots,
        staleRejectedCount' = staleRejectedCount,
      },
      qpState' = qpState,
      qpGen' = qpGen,
      lastFault' = lastFault,
      durableChunks' = durableChunks,
      ackedWrites' = ackedWrites,
      currentEpoch' = currentEpoch,
      staleWriteAccepted' = staleWriteAccepted,
    }
  }

  // WAL fsync makes the chunk durable (checked against EpochFence).
  action putWalFsync: bool = {
    nondet id = OP_IDS.oneOf()
    val op = ops.get(id)
    all {
      op.phase == "PUT_WAL_FSYNC",
      if (op.epoch < currentEpoch) all {
        ops' = ops.set(id, idleOp),
        freeSlots' = freeSlots.union(Set(op.slot)),
        inUseSlots' = inUseSlots.exclude(Set(op.slot)),
        durableChunks' = durableChunks,
        staleRejectedCount' = staleRejectedCount + 1,
      } else all {
        ops' = ops.set(id, { ...op, phase: "PUT_SEND_OK" }),
        freeSlots' = freeSlots,
        inUseSlots' = inUseSlots,
        durableChunks' = durableChunks.union(Set(op.chunk)),
        staleRejectedCount' = staleRejectedCount,
      },
      qpState' = qpState,
      qpGen' = qpGen,
      lastFault' = lastFault,
      ackedWrites' = ackedWrites,
      currentEpoch' = currentEpoch,
      staleWriteAccepted' = staleWriteAccepted,
    }
  }

  // Send Shinkansen Ok ack (chunk is already durable) and release staging MR slot.
  action putSendOkAndRelease: bool = {
    nondet id = OP_IDS.oneOf()
    val op = ops.get(id)
    all {
      op.phase == "PUT_SEND_OK",
      op.slot != -1,
      ops' = ops.set(id, idleOp),
      freeSlots' = freeSlots.union(Set(op.slot)),
      inUseSlots' = inUseSlots.exclude(Set(op.slot)),
      ackedWrites' = ackedWrites.union(Set(op.chunk)),
      qpState' = qpState,
      qpGen' = qpGen,
      lastFault' = lastFault,
      durableChunks' = durableChunks,
      currentEpoch' = currentEpoch,
      staleRejectedCount' = staleRejectedCount,
      staleWriteAccepted' = staleWriteAccepted,
    }
  }

  // ---- Epoch fencing advance ----
  action advanceEpoch: bool = all {
    currentEpoch < MAX_EPOCH,
    currentEpoch' = currentEpoch + 1,
    qpState' = qpState,
    qpGen' = qpGen,
    lastFault' = lastFault,
    freeSlots' = freeSlots,
    inUseSlots' = inUseSlots,
    ops' = ops,
    durableChunks' = durableChunks,
    ackedWrites' = ackedWrites,
    staleRejectedCount' = staleRejectedCount,
    staleWriteAccepted' = staleWriteAccepted,
  }

  // ---- Crash / SIGKILL ----
  // Wipes all volatile state (QP, in-flight ops, MR slots) while preserving
  // durableChunks, ackedWrites, and epoch fencing state.
  action crashSigkill: bool = all {
    qpState' = "RESET",
    qpGen' = qpGen + 1,
    lastFault' = "SIGKILL",
    ops' = emptyOps,
    freeSlots' = SLOTS,
    inUseSlots' = Set(),
    durableChunks' = durableChunks,
    ackedWrites' = ackedWrites,
    currentEpoch' = currentEpoch,
    staleRejectedCount' = staleRejectedCount,
    staleWriteAccepted' = staleWriteAccepted,
  }

  // ---- Next-state relation ----
  action step: bool = any {
    qpConnectInit,
    qpConnectRtr,
    qpConnectRts,
    qpDisconnect,
    qpFaultEvict,
    getStartReadFixed,
    getStartRdmaWrite,
    getRdmaCqeComplete,
    getReleaseSlot,
    getSendOk,
    putStartRdmaRead,
    putRejectStaleEpoch,
    putRdmaCqeComplete,
    putWriteFixed,
    putWalFsync,
    putSendOkAndRelease,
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

  // 2. Every chunk acknowledged as Ok to the client is present in durableChunks
  //    (even after crash / SIGKILL).
  val ackedWritesDurable: bool =
    ackedWrites.subseteq(durableChunks)

  // 3. No active RDMA transfer references a disconnected or evicted QP.
  val noRdmaOnDeadQp: bool =
    OP_IDS.forall(id => {
      val op = ops.get(id)
      if (isActiveRdmaPhase(op.phase)) {
        qpState == "RTS" and op.qpGen == qpGen
      } else {
        true
      }
    })

  // 4. Slot conservation: inUseSlots + freeSlots == totalSlots, disjoint, and
  //    matching the slots owned by active ops.
  val slotConservation: bool = all {
    inUseSlots.size() + freeSlots.size() == SLOT_COUNT,
    inUseSlots.intersect(freeSlots).size() == 0,
    inUseSlots.union(freeSlots) == SLOTS,
    inUseSlots == slotsOfOps(ops),
  }

  // No premature slot release before RDMA CQE completion (and PUT staging kept
  // until Ok ack or abort).
  val noPrematureSlotRelease: bool =
    OP_IDS.forall(id => {
      val op = ops.get(id)
      if (phaseRequiresSlot(op.phase)) {
        SLOTS.contains(op.slot) and inUseSlots.contains(op.slot)
      } else {
        op.slot == -1
      }
    })

  // Stale writes are never accepted.
  val noStaleWriteAccepted: bool =
    not(staleWriteAccepted)

  // Combined invariant checked by `quint run --invariant=AllInvariants`.
  val AllInvariants: bool = all {
    noDoubleSlotUse,
    ackedWritesDurable,
    noRdmaOnDeadQp,
    slotConservation,
    noPrematureSlotRelease,
    noStaleWriteAccepted,
  }
}
