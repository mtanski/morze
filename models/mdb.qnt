// Quint formal model for morze-mdb:
// Models dual A/B Manifest flips, CoW B+Tree page allocation/reclamation,
// monotonic WAL tail advancement, in-flight CoW abort, and crash recovery
// safety invariants.

module mdb {
  type Slot = str // "A" or "B"

  type Manifest = {
    valid: bool,
    gen: int,
    root: int,       // page id, -1 for empty
    ckpt_seq: int,
    wal_tail: int,
  }

  // On-disk durable state
  var manifestA: Manifest
  var manifestB: Manifest
  var activeSlot: Slot
  var diskPages: int -> int         // pageId -> version (seq encoded in page)
  var walDurableSeq: int            // highest seq durably written to WAL ring

  // In-memory / in-flight CoW flush state
  var memSeq: int                   // highest seq mutated in RAM
  var cowInFlight: bool
  var cowNewRoot: int
  var cowNewGen: int
  var cowNewCkptSeq: int
  var cowNewPages: Set[int]         // newly allocated pages for in-flight flush
  var cowSuperseded: Set[int]       // old committed pages pending reclamation
  var committedPages: Set[int]      // pages reachable from latest valid manifest
  var freePages: Set[int]           // safe-to-allocate free page pool

  // Last recovered state (for checking recovery invariants)
  var lastRecoveredSeq: int
  var lastCommittedSeq: int

  pure val ALL_PAGES = 0.to(7)

  pure def emptyManifest: Manifest = {
    valid: true,
    gen: 0,
    root: -1,
    ckpt_seq: 0,
    wal_tail: 0,
  }

  pure def invalidManifest: Manifest = {
    valid: false,
    gen: 0,
    root: -1,
    ckpt_seq: 0,
    wal_tail: 0,
  }

  pure def pickLatest(a: Manifest, b: Manifest): Manifest = {
    if (a.valid and b.valid) {
      if (b.gen > a.gen) b else a
    } else if (a.valid) {
      a
    } else {
      b
    }
  }

  action init = all {
    manifestA' = emptyManifest,
    manifestB' = invalidManifest,
    activeSlot' = "A",
    diskPages' = ALL_PAGES.mapBy(_ => 0),
    walDurableSeq' = 0,
    memSeq' = 0,
    cowInFlight' = false,
    cowNewRoot' = -1,
    cowNewGen' = 0,
    cowNewCkptSeq' = 0,
    cowNewPages' = Set(),
    cowSuperseded' = Set(),
    committedPages' = Set(),
    freePages' = ALL_PAGES,
    lastRecoveredSeq' = 0,
    lastCommittedSeq' = 0,
  }

  // Client mutates in RAM (appends delta to pending WAL buffer).
  action clientPut = all {
    memSeq' = memSeq + 1,
    manifestA' = manifestA,
    manifestB' = manifestB,
    activeSlot' = activeSlot,
    diskPages' = diskPages,
    walDurableSeq' = walDurableSeq,
    cowInFlight' = cowInFlight,
    cowNewRoot' = cowNewRoot,
    cowNewGen' = cowNewGen,
    cowNewCkptSeq' = cowNewCkptSeq,
    cowNewPages' = cowNewPages,
    cowSuperseded' = cowSuperseded,
    committedPages' = committedPages,
    freePages' = freePages,
    lastRecoveredSeq' = lastRecoveredSeq,
    lastCommittedSeq' = lastCommittedSeq,
  }

  // Flush pending WAL deltas durably (never regresses walDurableSeq).
  action flushWal = all {
    memSeq > walDurableSeq,
    walDurableSeq' = memSeq,
    lastCommittedSeq' = memSeq,
    manifestA' = manifestA,
    manifestB' = manifestB,
    activeSlot' = activeSlot,
    diskPages' = diskPages,
    memSeq' = memSeq,
    cowInFlight' = cowInFlight,
    cowNewRoot' = cowNewRoot,
    cowNewGen' = cowNewGen,
    cowNewCkptSeq' = cowNewCkptSeq,
    cowNewPages' = cowNewPages,
    cowSuperseded' = cowSuperseded,
    committedPages' = committedPages,
    freePages' = freePages,
    lastRecoveredSeq' = lastRecoveredSeq,
  }

  // Begin CoW flush: allocate a free page, write new root page without touching committed pages.
  action prepareCowFlush = all {
    not(cowInFlight),
    freePages.size() > 0,
    walDurableSeq > pickLatest(manifestA, manifestB).ckpt_seq,
    nondet newRoot = freePages.oneOf()
    val cur = pickLatest(manifestA, manifestB)
    all {
      cowInFlight' = true,
      cowNewRoot' = newRoot,
      cowNewGen' = cur.gen + 1,
      cowNewCkptSeq' = walDurableSeq,
      cowNewPages' = Set(newRoot),
      cowSuperseded' = committedPages,
      diskPages' = diskPages.set(newRoot, walDurableSeq),
      freePages' = freePages.exclude(Set(newRoot)),
      manifestA' = manifestA,
      manifestB' = manifestB,
      activeSlot' = activeSlot,
      walDurableSeq' = walDurableSeq,
      memSeq' = memSeq,
      committedPages' = committedPages,
      lastRecoveredSeq' = lastRecoveredSeq,
      lastCommittedSeq' = lastCommittedSeq,
    }
  }

  // Commit CoW flush by atomically writing the inactive A/B Manifest slot and
  // only THEN reclaiming superseded pages back to freePages.
  action completeCowFlush = all {
    cowInFlight,
    val nextSlot = if (activeSlot == "A") "B" else "A"
    val nextM: Manifest = {
      valid: true,
      gen: cowNewGen,
      root: cowNewRoot,
      ckpt_seq: cowNewCkptSeq,
      wal_tail: cowNewCkptSeq,
    }
    all {
      manifestA' = if (nextSlot == "A") nextM else manifestA,
      manifestB' = if (nextSlot == "B") nextM else manifestB,
      activeSlot' = nextSlot,
      committedPages' = cowNewPages,
      freePages' = freePages.union(cowSuperseded),
      cowInFlight' = false,
      cowNewRoot' = -1,
      cowNewGen' = 0,
      cowNewCkptSeq' = 0,
      cowNewPages' = Set(),
      cowSuperseded' = Set(),
      diskPages' = diskPages,
      walDurableSeq' = walDurableSeq,
      memSeq' = memSeq,
      lastRecoveredSeq' = lastRecoveredSeq,
      lastCommittedSeq' = lastCommittedSeq,
    }
  }

  // Abort an in-flight CoW flush before inactive manifest commit (Mdb::abort_cow_flush).
  // Clears in-flight CoW metadata and reclaims cowNewPages back to freePages without
  // modifying committedPages, manifests, WAL state, or recovery cursors.
  action abortCowFlush = all {
    cowInFlight,
    cowInFlight' = false,
    cowNewRoot' = -1,
    cowNewGen' = 0,
    cowNewCkptSeq' = 0,
    freePages' = freePages.union(cowNewPages),
    cowNewPages' = Set(),
    cowSuperseded' = Set(),
    manifestA' = manifestA,
    manifestB' = manifestB,
    activeSlot' = activeSlot,
    diskPages' = diskPages,
    walDurableSeq' = walDurableSeq,
    memSeq' = memSeq,
    committedPages' = committedPages,
    lastRecoveredSeq' = lastRecoveredSeq,
    lastCommittedSeq' = lastCommittedSeq,
  }

  // Crash during an in-flight CoW flush (pages written, inactive manifest optionally torn).
  action crashMidCow = all {
    cowInFlight,
    val nextSlot = if (activeSlot == "A") "B" else "A"
    val cur = pickLatest(manifestA, manifestB)
    val recoveredSeq = if (walDurableSeq > cur.ckpt_seq) walDurableSeq else cur.ckpt_seq
    all {
      manifestA' = if (nextSlot == "A") invalidManifest else manifestA,
      manifestB' = if (nextSlot == "B") invalidManifest else manifestB,
      cowInFlight' = false,
      cowNewRoot' = -1,
      cowNewGen' = 0,
      cowNewCkptSeq' = 0,
      // Reclaim never-committed in-flight pages on recovery; keep committedPages intact.
      freePages' = freePages.union(cowNewPages),
      cowNewPages' = Set(),
      cowSuperseded' = Set(),
      lastRecoveredSeq' = recoveredSeq,
      activeSlot' = activeSlot,
      diskPages' = diskPages,
      walDurableSeq' = walDurableSeq,
      memSeq' = recoveredSeq,
      committedPages' = committedPages,
      lastCommittedSeq' = lastCommittedSeq,
    }
  }

  // Clean recovery from the latest valid A/B manifest + WAL tail.
  action recover = {
    val cur = pickLatest(manifestA, manifestB)
    val recoveredSeq = if (walDurableSeq > cur.ckpt_seq) walDurableSeq else cur.ckpt_seq
    all {
      lastRecoveredSeq' = recoveredSeq,
      memSeq' = recoveredSeq,
      manifestA' = manifestA,
      manifestB' = manifestB,
      activeSlot' = activeSlot,
      diskPages' = diskPages,
      walDurableSeq' = walDurableSeq,
      cowInFlight' = cowInFlight,
      cowNewRoot' = cowNewRoot,
      cowNewGen' = cowNewGen,
      cowNewCkptSeq' = cowNewCkptSeq,
      cowNewPages' = cowNewPages,
      cowSuperseded' = cowSuperseded,
      committedPages' = committedPages,
      freePages' = freePages,
      lastCommittedSeq' = lastCommittedSeq,
    }
  }

  action step = any {
    clientPut,
    flushWal,
    prepareCowFlush,
    completeCowFlush,
    abortCowFlush,
    crashMidCow,
    recover,
  }

  // Safety Invariant 1: At least one A/B Manifest is always valid (no torn root).
  val inv_valid_manifest_exists = manifestA.valid or manifestB.valid

  // Safety Invariant 2: No reclaimed-while-referenced page.
  val inv_no_reclaimed_while_referenced =
    committedPages.intersect(freePages).size() == 0

  // Safety Invariant 3: In-flight CoW pages never overlap committed or free pages.
  val inv_cow_pages_disjoint =
    cowNewPages.intersect(committedPages).size() == 0 and
    cowNewPages.intersect(freePages).size() == 0

  // Safety Invariant 4: No lost committed sequence across recovery.
  val inv_no_lost_committed_seq =
    lastRecoveredSeq >= lastCommittedSeq or (memSeq > lastRecoveredSeq)

  // Combined invariant: durable checkpoint seq never exceeds durable WAL seq.
  val inv_ckpt_le_wal =
    pickLatest(manifestA, manifestB).ckpt_seq <= walDurableSeq

  val safety =
    inv_valid_manifest_exists and
    inv_no_reclaimed_while_referenced and
    inv_cow_pages_disjoint and
    inv_ckpt_le_wal

  val AllInvariants = safety and inv_no_lost_committed_seq
}
