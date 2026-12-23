// Quint formal model for morze-lsm:
// Models cnode LsmManifest CAS commits, monotonic WAL tail trimming,
// atomic compaction cutover, and safe GC of obsolete SSTable chunks.

module lsm {
  type Manifest = {
    gen: int,
    walCheckpointLsn: int,
    liveSsts: Set[int],
  }

  // Durable state on cnode / snode
  var manifest: Manifest
  var storedSsts: Set[int]         // SST IDs physically present in snode chunks
  var walDurableLsn: int           // highest LSN durably appended to WAL
  var walTrimmedBelow: int         // WAL entries strictly below this LSN are trimmed
  var nextSstId: int

  // In-flight flush state (memtable -> L0 SST -> CAS manifest)
  var memMaxLsn: int
  var flushInFlight: bool
  var flushSstId: int
  var flushLsn: int
  var flushBaseGen: int

  // In-flight compaction state (inputs -> new SSTs -> CAS manifest)
  var compactInFlight: bool
  var compactInputs: Set[int]
  var compactOutputs: Set[int]
  var compactBaseGen: int

  // Obsolete SSTs awaiting delayed GC after manifest CAS
  var gcQueue: Set[int]

  // Last acknowledged durable LSN at the time of each commit
  var lastCommittedLsn: int

  pure val MAX_OPS = 20

  action init = all {
    manifest' = { gen: 0, walCheckpointLsn: 0, liveSsts: Set() },
    storedSsts' = Set(),
    walDurableLsn' = 0,
    walTrimmedBelow' = 0,
    nextSstId' = 1,
    memMaxLsn' = 0,
    flushInFlight' = false,
    flushSstId' = -1,
    flushLsn' = 0,
    flushBaseGen' = 0,
    compactInFlight' = false,
    compactInputs' = Set(),
    compactOutputs' = Set(),
    compactBaseGen' = 0,
    gcQueue' = Set(),
    lastCommittedLsn' = 0,
  }

  // Client appends a mutation to active memtable and WAL.
  action writeWal = all {
    walDurableLsn < MAX_OPS,
    walDurableLsn' = walDurableLsn + 1,
    memMaxLsn' = walDurableLsn + 1,
    manifest' = manifest,
    storedSsts' = storedSsts,
    walTrimmedBelow' = walTrimmedBelow,
    nextSstId' = nextSstId,
    flushInFlight' = flushInFlight,
    flushSstId' = flushSstId,
    flushLsn' = flushLsn,
    flushBaseGen' = flushBaseGen,
    compactInFlight' = compactInFlight,
    compactInputs' = compactInputs,
    compactOutputs' = compactOutputs,
    compactBaseGen' = compactBaseGen,
    gcQueue' = gcQueue,
    lastCommittedLsn' = lastCommittedLsn,
  }

  // Begin flushing a frozen memtable into a new immutable L0 SSTable.
  action startFlush = all {
    not(flushInFlight),
    memMaxLsn > manifest.walCheckpointLsn,
    flushInFlight' = true,
    flushSstId' = nextSstId,
    flushLsn' = memMaxLsn,
    flushBaseGen' = manifest.gen,
    storedSsts' = storedSsts.union(Set(nextSstId)),
    nextSstId' = nextSstId + 1,
    manifest' = manifest,
    walDurableLsn' = walDurableLsn,
    walTrimmedBelow' = walTrimmedBelow,
    memMaxLsn' = memMaxLsn,
    compactInFlight' = compactInFlight,
    compactInputs' = compactInputs,
    compactOutputs' = compactOutputs,
    compactBaseGen' = compactBaseGen,
    gcQueue' = gcQueue,
    lastCommittedLsn' = lastCommittedLsn,
  }

  // CAS-commit the flushed L0 SST into cnode manifest.
  action commitFlush = all {
    flushInFlight,
    flushBaseGen == manifest.gen,
    flushSstId.in(storedSsts),
    manifest' = {
      gen: manifest.gen + 1,
      walCheckpointLsn: if (flushLsn > manifest.walCheckpointLsn) flushLsn else manifest.walCheckpointLsn,
      liveSsts: manifest.liveSsts.union(Set(flushSstId)),
    },
    lastCommittedLsn' = if (flushLsn > lastCommittedLsn) flushLsn else lastCommittedLsn,
    flushInFlight' = false,
    flushSstId' = -1,
    flushLsn' = 0,
    flushBaseGen' = 0,
    storedSsts' = storedSsts,
    walDurableLsn' = walDurableLsn,
    walTrimmedBelow' = walTrimmedBelow,
    nextSstId' = nextSstId,
    memMaxLsn' = memMaxLsn,
    compactInFlight' = compactInFlight,
    compactInputs' = compactInputs,
    compactOutputs' = compactOutputs,
    compactBaseGen' = compactBaseGen,
    gcQueue' = gcQueue,
  }

  // If manifest gen advanced while flush was in-flight, CAS rejects and SST becomes GC-eligible.
  action abortFlushCasConflict = all {
    flushInFlight,
    flushBaseGen != manifest.gen,
    gcQueue' = gcQueue.union(Set(flushSstId)),
    flushInFlight' = false,
    flushSstId' = -1,
    flushLsn' = 0,
    flushBaseGen' = 0,
    manifest' = manifest,
    storedSsts' = storedSsts,
    walDurableLsn' = walDurableLsn,
    walTrimmedBelow' = walTrimmedBelow,
    nextSstId' = nextSstId,
    memMaxLsn' = memMaxLsn,
    compactInFlight' = compactInFlight,
    compactInputs' = compactInputs,
    compactOutputs' = compactOutputs,
    compactBaseGen' = compactBaseGen,
    lastCommittedLsn' = lastCommittedLsn,
  }

  // Trim WAL entries strictly covered by the durable manifest checkpoint.
  action trimWal = all {
    manifest.walCheckpointLsn > walTrimmedBelow,
    walTrimmedBelow' = manifest.walCheckpointLsn,
    manifest' = manifest,
    storedSsts' = storedSsts,
    walDurableLsn' = walDurableLsn,
    nextSstId' = nextSstId,
    memMaxLsn' = memMaxLsn,
    flushInFlight' = flushInFlight,
    flushSstId' = flushSstId,
    flushLsn' = flushLsn,
    flushBaseGen' = flushBaseGen,
    compactInFlight' = compactInFlight,
    compactInputs' = compactInputs,
    compactOutputs' = compactOutputs,
    compactBaseGen' = compactBaseGen,
    gcQueue' = gcQueue,
    lastCommittedLsn' = lastCommittedLsn,
  }

  // Start compaction over a non-empty subset of live SSTs.
  action startCompaction = all {
    not(compactInFlight),
    manifest.liveSsts.size() > 0,
    nondet chosen = manifest.liveSsts.oneOf()
    all {
      compactInFlight' = true,
      compactInputs' = Set(chosen),
      compactOutputs' = Set(nextSstId),
      compactBaseGen' = manifest.gen,
      storedSsts' = storedSsts.union(Set(nextSstId)),
      nextSstId' = nextSstId + 1,
      manifest' = manifest,
      walDurableLsn' = walDurableLsn,
      walTrimmedBelow' = walTrimmedBelow,
      memMaxLsn' = memMaxLsn,
      flushInFlight' = flushInFlight,
      flushSstId' = flushSstId,
      flushLsn' = flushLsn,
      flushBaseGen' = flushBaseGen,
      gcQueue' = gcQueue,
      lastCommittedLsn' = lastCommittedLsn,
    }
  }

  // CAS-commit compaction: atomically replace inputs with outputs and queue obsolete SSTs for GC.
  action commitCompaction = all {
    compactInFlight,
    compactBaseGen == manifest.gen,
    compactOutputs.subseteq(storedSsts),
    manifest' = {
      gen: manifest.gen + 1,
      walCheckpointLsn: manifest.walCheckpointLsn,
      liveSsts: manifest.liveSsts.exclude(compactInputs).union(compactOutputs),
    },
    gcQueue' = gcQueue.union(compactInputs),
    compactInFlight' = false,
    compactInputs' = Set(),
    compactOutputs' = Set(),
    compactBaseGen' = 0,
    storedSsts' = storedSsts,
    walDurableLsn' = walDurableLsn,
    walTrimmedBelow' = walTrimmedBelow,
    nextSstId' = nextSstId,
    memMaxLsn' = memMaxLsn,
    flushInFlight' = flushInFlight,
    flushSstId' = flushSstId,
    flushLsn' = flushLsn,
    flushBaseGen' = flushBaseGen,
    lastCommittedLsn' = lastCommittedLsn,
  }

  // CAS rejects a stale compaction; unreferenced outputs become GC-eligible.
  action abortCompactionCasConflict = all {
    compactInFlight,
    compactBaseGen != manifest.gen,
    gcQueue' = gcQueue.union(compactOutputs),
    compactInFlight' = false,
    compactInputs' = Set(),
    compactOutputs' = Set(),
    compactBaseGen' = 0,
    manifest' = manifest,
    storedSsts' = storedSsts,
    walDurableLsn' = walDurableLsn,
    walTrimmedBelow' = walTrimmedBelow,
    nextSstId' = nextSstId,
    memMaxLsn' = memMaxLsn,
    flushInFlight' = flushInFlight,
    flushSstId' = flushSstId,
    flushLsn' = flushLsn,
    flushBaseGen' = flushBaseGen,
    lastCommittedLsn' = lastCommittedLsn,
  }

  // Garbage-collect one SST that is NOT live in the committed manifest.
  action gcObsoleteSst = all {
    gcQueue.size() > 0,
    nondet deadId = gcQueue.oneOf()
    all {
      not(deadId.in(manifest.liveSsts)),
      storedSsts' = storedSsts.exclude(Set(deadId)),
      gcQueue' = gcQueue.exclude(Set(deadId)),
      manifest' = manifest,
      walDurableLsn' = walDurableLsn,
      walTrimmedBelow' = walTrimmedBelow,
      nextSstId' = nextSstId,
      memMaxLsn' = memMaxLsn,
      flushInFlight' = flushInFlight,
      flushSstId' = flushSstId,
      flushLsn' = flushLsn,
      flushBaseGen' = flushBaseGen,
      compactInFlight' = compactInFlight,
      compactInputs' = compactInputs,
      compactOutputs' = compactOutputs,
      compactBaseGen' = compactBaseGen,
      lastCommittedLsn' = lastCommittedLsn,
    }
  }

  // Crash resets all volatile in-flight state; durable manifest, WAL, and stored SSTs remain.
  action crashAndRecover = all {
    gcQueue' = gcQueue.union(
      (if (flushInFlight) Set(flushSstId) else Set())
        .union(if (compactInFlight) compactOutputs else Set())
    ),
    flushInFlight' = false,
    flushSstId' = -1,
    flushLsn' = 0,
    flushBaseGen' = 0,
    compactInFlight' = false,
    compactInputs' = Set(),
    compactOutputs' = Set(),
    compactBaseGen' = 0,
    memMaxLsn' = walDurableLsn,
    manifest' = manifest,
    storedSsts' = storedSsts,
    walDurableLsn' = walDurableLsn,
    walTrimmedBelow' = walTrimmedBelow,
    nextSstId' = nextSstId,
    lastCommittedLsn' = lastCommittedLsn,
  }

  action step = any {
    writeWal,
    startFlush,
    commitFlush,
    abortFlushCasConflict,
    trimWal,
    startCompaction,
    commitCompaction,
    abortCompactionCasConflict,
    gcObsoleteSst,
    crashAndRecover,
  }

  // Safety invariants
  val LiveSstsExist = manifest.liveSsts.subseteq(storedSsts)
  val WalTrimSafe = walTrimmedBelow <= manifest.walCheckpointLsn
  val CheckpointBoundedByWal = manifest.walCheckpointLsn <= walDurableLsn
  val GcDisjointFromLive = gcQueue.intersect(manifest.liveSsts).size() == 0
  val CommittedLsnMonotonic = manifest.walCheckpointLsn >= lastCommittedLsn

  val AllInvariants = all {
    LiveSstsExist,
    WalTrimSafe,
    CheckpointBoundedByWal,
    GcDisjointFromLive,
    CommittedLsnMonotonic,
  }
}
