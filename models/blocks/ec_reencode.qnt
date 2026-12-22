// Formal model of blocks/ec in-place re-encoding workflows:
//   1. Transcode: read old replicated extent -> write new EC stripe ->
//      atomic meta swap -> drop old replicas.
//   2. AddParity: read k data chunks -> write m parity chunks ->
//      atomic meta commit -> drop extra (r - 1) replicas.
// Both workflows allow crash and idempotent retry at any step.
module ec_reencode {
  pure val K = 4
  pure val M = 2
  pure val R = 3

  // Transcode workflow state
  var tcOldReplicas: int
  var tcNewWritten: bool
  var tcMetaSwapped: bool
  var tcPhase: str
  var tcCrashed: bool

  // AddParity workflow state
  var apDataReplicas: int
  var apDataRead: bool
  var apParityWritten: int
  var apMetaCommitted: bool
  var apPhase: str
  var apCrashed: bool

  action init = all {
    tcOldReplicas' = R,
    tcNewWritten' = false,
    tcMetaSwapped' = false,
    tcPhase' = "idle",
    tcCrashed' = false,

    apDataReplicas' = R,
    apDataRead' = false,
    apParityWritten' = 0,
    apMetaCommitted' = false,
    apPhase' = "idle",
    apCrashed' = false,
  }

  // ---- Transcode transitions ----

  action tcReadOld = all {
    not(tcCrashed),
    tcPhase == "idle",
    not(tcMetaSwapped),
    tcOldReplicas >= 1,
    tcPhase' = "read_old",
    tcOldReplicas' = tcOldReplicas,
    tcNewWritten' = tcNewWritten,
    tcMetaSwapped' = tcMetaSwapped,
    tcCrashed' = tcCrashed,
    apDataReplicas' = apDataReplicas,
    apDataRead' = apDataRead,
    apParityWritten' = apParityWritten,
    apMetaCommitted' = apMetaCommitted,
    apPhase' = apPhase,
    apCrashed' = apCrashed,
  }

  action tcWriteNewStripe = all {
    not(tcCrashed),
    tcPhase == "read_old",
    not(tcMetaSwapped),
    tcNewWritten' = true,
    tcPhase' = "new_written",
    tcOldReplicas' = tcOldReplicas,
    tcMetaSwapped' = tcMetaSwapped,
    tcCrashed' = tcCrashed,
    apDataReplicas' = apDataReplicas,
    apDataRead' = apDataRead,
    apParityWritten' = apParityWritten,
    apMetaCommitted' = apMetaCommitted,
    apPhase' = apPhase,
    apCrashed' = apCrashed,
  }

  action tcSwapMeta = all {
    not(tcCrashed),
    tcPhase == "new_written",
    tcNewWritten,
    not(tcMetaSwapped),
    tcMetaSwapped' = true,
    tcPhase' = "meta_swapped",
    tcOldReplicas' = tcOldReplicas,
    tcNewWritten' = tcNewWritten,
    tcCrashed' = tcCrashed,
    apDataReplicas' = apDataReplicas,
    apDataRead' = apDataRead,
    apParityWritten' = apParityWritten,
    apMetaCommitted' = apMetaCommitted,
    apPhase' = apPhase,
    apCrashed' = apCrashed,
  }

  action tcDropOldReplicas = all {
    not(tcCrashed),
    tcMetaSwapped,
    tcOldReplicas > 0,
    tcOldReplicas' = 0,
    tcPhase' = "done",
    tcNewWritten' = tcNewWritten,
    tcMetaSwapped' = tcMetaSwapped,
    tcCrashed' = tcCrashed,
    apDataReplicas' = apDataReplicas,
    apDataRead' = apDataRead,
    apParityWritten' = apParityWritten,
    apMetaCommitted' = apMetaCommitted,
    apPhase' = apPhase,
    apCrashed' = apCrashed,
  }

  action tcCrash = all {
    not(tcCrashed),
    tcPhase != "done",
    tcCrashed' = true,
    tcOldReplicas' = tcOldReplicas,
    tcNewWritten' = tcNewWritten,
    tcMetaSwapped' = tcMetaSwapped,
    tcPhase' = tcPhase,
    apDataReplicas' = apDataReplicas,
    apDataRead' = apDataRead,
    apParityWritten' = apParityWritten,
    apMetaCommitted' = apMetaCommitted,
    apPhase' = apPhase,
    apCrashed' = apCrashed,
  }

  // Idempotent retry after a crash in Transcode.
  // If meta was already swapped, resume directly at meta_swapped to drop old replicas.
  // Otherwise, restart from idle (any partial/complete new stripe write is safely overwritten).
  action tcRetry = all {
    tcCrashed,
    tcCrashed' = false,
    tcPhase' = if (tcMetaSwapped) "meta_swapped" else "idle",
    tcOldReplicas' = tcOldReplicas,
    tcNewWritten' = tcNewWritten,
    tcMetaSwapped' = tcMetaSwapped,
    apDataReplicas' = apDataReplicas,
    apDataRead' = apDataRead,
    apParityWritten' = apParityWritten,
    apMetaCommitted' = apMetaCommitted,
    apPhase' = apPhase,
    apCrashed' = apCrashed,
  }

  // ---- AddParity transitions ----

  action apReadDataChunks = all {
    not(apCrashed),
    apPhase == "idle",
    not(apMetaCommitted),
    apDataReplicas >= 1,
    apDataRead' = true,
    apPhase' = "read_data",
    apDataReplicas' = apDataReplicas,
    apParityWritten' = apParityWritten,
    apMetaCommitted' = apMetaCommitted,
    apCrashed' = apCrashed,
    tcOldReplicas' = tcOldReplicas,
    tcNewWritten' = tcNewWritten,
    tcMetaSwapped' = tcMetaSwapped,
    tcPhase' = tcPhase,
    tcCrashed' = tcCrashed,
  }

  action apWriteParityChunk = all {
    not(apCrashed),
    apPhase == "read_data" or apPhase == "writing_parity",
    apDataRead,
    not(apMetaCommitted),
    apParityWritten < M,
    val nextCount = apParityWritten + 1
    all {
      apParityWritten' = nextCount,
      apPhase' = if (nextCount == M) "parity_written" else "writing_parity",
      apDataReplicas' = apDataReplicas,
      apDataRead' = apDataRead,
      apMetaCommitted' = apMetaCommitted,
      apCrashed' = apCrashed,
      tcOldReplicas' = tcOldReplicas,
      tcNewWritten' = tcNewWritten,
      tcMetaSwapped' = tcMetaSwapped,
      tcPhase' = tcPhase,
      tcCrashed' = tcCrashed,
    }
  }

  action apCommitMeta = all {
    not(apCrashed),
    apPhase == "parity_written",
    apParityWritten == M,
    not(apMetaCommitted),
    apMetaCommitted' = true,
    apPhase' = "meta_committed",
    apDataReplicas' = apDataReplicas,
    apDataRead' = apDataRead,
    apParityWritten' = apParityWritten,
    apCrashed' = apCrashed,
    tcOldReplicas' = tcOldReplicas,
    tcNewWritten' = tcNewWritten,
    tcMetaSwapped' = tcMetaSwapped,
    tcPhase' = tcPhase,
    tcCrashed' = tcCrashed,
  }

  action apDropExtraReplicas = all {
    not(apCrashed),
    apMetaCommitted,
    apDataReplicas > 1,
    apDataReplicas' = 1,
    apPhase' = "done",
    apDataRead' = apDataRead,
    apParityWritten' = apParityWritten,
    apMetaCommitted' = apMetaCommitted,
    apCrashed' = apCrashed,
    tcOldReplicas' = tcOldReplicas,
    tcNewWritten' = tcNewWritten,
    tcMetaSwapped' = tcMetaSwapped,
    tcPhase' = tcPhase,
    tcCrashed' = tcCrashed,
  }

  action apCrash = all {
    not(apCrashed),
    apPhase != "done",
    apCrashed' = true,
    apDataReplicas' = apDataReplicas,
    apDataRead' = apDataRead,
    apParityWritten' = apParityWritten,
    apMetaCommitted' = apMetaCommitted,
    apPhase' = apPhase,
    tcOldReplicas' = tcOldReplicas,
    tcNewWritten' = tcNewWritten,
    tcMetaSwapped' = tcMetaSwapped,
    tcPhase' = tcPhase,
    tcCrashed' = tcCrashed,
  }

  // Idempotent retry after a crash in AddParity.
  // If meta was already committed, resume directly at meta_committed to drop extra replicas.
  // Otherwise, restart from idle (parity writes are idempotent).
  action apRetry = all {
    apCrashed,
    apCrashed' = false,
    apPhase' = if (apMetaCommitted) "meta_committed" else "idle",
    apDataRead' = if (apMetaCommitted) apDataRead else false,
    apDataReplicas' = apDataReplicas,
    apParityWritten' = apParityWritten,
    apMetaCommitted' = apMetaCommitted,
    tcOldReplicas' = tcOldReplicas,
    tcNewWritten' = tcNewWritten,
    tcMetaSwapped' = tcMetaSwapped,
    tcPhase' = tcPhase,
    tcCrashed' = tcCrashed,
  }

  action step = any {
    tcReadOld,
    tcWriteNewStripe,
    tcSwapMeta,
    tcDropOldReplicas,
    tcCrash,
    tcRetry,
    apReadDataChunks,
    apWriteParityChunk,
    apCommitMeta,
    apDropExtraReplicas,
    apCrash,
    apRetry,
  }

  // ---- Invariants ----

  // Data remains readable at every step, before and after metadata commit.
  val ReadableAtEveryStep = and {
    if (tcMetaSwapped) tcNewWritten else (tcOldReplicas >= 1),
    if (apMetaCommitted) (apDataReplicas >= 1 and apParityWritten == M) else (apDataReplicas >= 1),
  }

  // Replicas are never dropped before the corresponding metadata transition commits.
  val NoPrematureReplicaDrop = and {
    if (tcOldReplicas < R) tcMetaSwapped else true,
    if (apDataReplicas < R) apMetaCommitted else true,
  }

  // Metadata never points to unwritten EC stripe or incomplete parity set.
  val NoDanglingMeta = and {
    if (tcMetaSwapped) tcNewWritten else true,
    if (apMetaCommitted) (apParityWritten == M) else true,
  }

  val AllInvariants = and {
    ReadableAtEveryStep,
    NoPrematureReplicaDrop,
    NoDanglingMeta,
  }
}
