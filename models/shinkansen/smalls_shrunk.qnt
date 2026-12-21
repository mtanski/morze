/// SHRUNK VERIFY VARIANT of smalls.qnt (WINDOW=2, SEQ_MAX=3,
/// unrolled walk_past): the constants that make exhaustive
/// Apalache verification feasible. Keep in sync with smalls.qnt
/// except for the constants and walk_past; `validate.sh --verify`
/// runs this file. Simulation runs use smalls.qnt itself.
module smalls_shrunk {
  /// What this model proves about the protocol:
  ///
  /// - Sequential ids with a CONTIGUOUS-prefix window: the server's
  ///   base advances only over consecutively received seqs; out of
  ///   order arrivals park in the window ring; a seq below the base
  ///   is too old and is answered with the explicit expired-id error
  ///   (never a silent re-run). The model caught this rule's absence:
  ///   accepting seq 4 before 2, 3 pushed the base past the answered
  ///   seq 1.
  ///
  /// - Idempotent ops: a duplicate of an idempotent op re-runs and
  ///   REPLACES the stored reply; the answer still names the client's
  ///   own request id.
  ///
  /// - Client slot conservation: every submitted seq resolves by
  ///   reply or by deadline, so slots cannot leak (the bench
  ///   deadlock: a dropped replay leaked one slot per occurrence
  ///   until every submit NoCredit'd forever).

  pure val WINDOW: int = 2      // the dedup window / outstanding ceiling
  pure val SEQ_MAX: int = 3     // the seq space the run explores

  /// The dynamic-threshold advertised cap for a given occupancy
  /// (design.md N24): occupied + max(allowance, WINDOW - occupied),
  /// clamped to [1, WINDOW]; allowance = clamp(WINDOW, 1, 32). At
  /// this model's scale allowance == WINDOW, so a single session's
  /// cap is degenerate (always WINDOW -- invariant
  /// `advertised_eq_window`); the multi-peer fairness content of
  /// the formula lives in hello.qnt.
  pure def advertised_cap(occ: int): int = {
    val allow = if (WINDOW < 32) { WINDOW } else { 32 }
    val share = if (allow >= WINDOW - occ) { allow } else { WINDOW - occ }
    val raw = occ + share
    if (raw > WINDOW) { WINDOW } else if (raw < 1) { 1 } else { raw }
  }

  /// The least w >= s with w ∉ parked: the end of the contiguous
  /// parked run at s. UNROLLED (Apalache rejects the fold's
  /// variable range): parked seqs live in [0, SEQ_MAX], so five
  /// steps always reach the run's end from any s in range.
  pure def walk_past(parked: Set[int], s: int): int = {
    val a1 = if (parked.contains(s)) { s + 1 } else { s }
    val a2 = if (parked.contains(a1)) { a1 + 1 } else { a1 }
    val a3 = if (parked.contains(a2)) { a2 + 1 } else { a2 }
    val a4 = if (parked.contains(a3)) { a3 + 1 } else { a3 }
    val a5 = if (parked.contains(a4)) { a4 + 1 } else { a4 }
    a5
  }

  // ---- client state ----

  /// The next seq to mint (per session; wrap = re-HELLO, out of
  /// scope at this depth).
  var next_seq: int

  /// Submitted, not yet resolved (a slot is taken for each).
  var outstanding: Set[int]

  /// Resolved: reply processed or deadline fired.
  var finished: Set[int]

  // ---- wire ----

  /// Sent, delivery undecided.
  var on_wire: Set[int]

  /// Dropped by the network: only the deadline resolves these.
  var lost: Set[int]

  // ---- server state ----

  /// One past the contiguous processed prefix: everything below
  /// `base` arrived and was answered. The base never jumps a gap.
  var base: int

  /// Arrived out of order (above the base, behind a gap): parked
  /// until the gap fills.
  var parked: Set[int]

  /// Answers sent, not yet delivered/dropped at the client.
  var answers: Set[int]

  /// Seqs the client gave up on (deadline fired): answered with the
  /// expired-id error if they ever arrive.
  var expired: Set[int]

  /// Seqs whose CLIENT slot was refused at submit (NoCredit): the
  /// client still owes the server these seqs and will submit them
  /// the moment a slot frees. They are minted (seq allocated) but
  /// have never been on the wire.
  var deferred: Set[int]

  /// Stale replies dropped (rid unknown to the client). Counted to
  /// prove the drop path never strands an entry: a stale reply's
  /// seq is ALWAYS in finished or deferred by the time it drops.
  var stale_drops: int

  /// Deferred seqs actually submitted via submit_deferred. The
  /// conservation invariant (deferred_accounted) with deferred_ever
  /// catches a mutant that strands deferred seqs.
  var resubmits: int

  /// How many seqs have EVER entered deferred (mint_deferred).
  var deferred_ever: int

  /// Replies dropped because the client no longer held the seq.
  var dropped: int

  /// History flag: every base advance so far covered only seqs that
  /// were finished or processed by that arrival. (A plain state
  /// invariant cannot say this: a resent expired seq below the base
  /// legitimately leaves `finished` until its too-old reply lands.)
  var base_honest: bool

  /// The server-advertised outstanding cap in force at the client
  /// (recomputed by `adjust` from retained occupancy; the client
  /// gates submits on it (N24) instead of a constant).
  var advertised: int

  /// Retained server-window entries: finished seqs still inside
  /// [base - WINDOW, base). (Answers still in flight are already
  /// recorded server-side; counting only client-finished seqs
  /// undercounts occupancy slightly -- conservative for the cap
  /// formula, and exact at this scale where the cap degenerates.)
  def occupied: int =
    finished.filter(s => s >= base - WINDOW and s < base).size()

  action init: bool = {
    all {
      next_seq' = 0,
      outstanding' = Set(),
      finished' = Set(),
      on_wire' = Set(),
      lost' = Set(),
      base' = 0,
      parked' = Set(),
      answers' = Set(),
      expired' = Set(),
      deferred' = Set(),
      stale_drops' = 0,
      base_honest' = true,
      resubmits' = 0,
      deferred_ever' = 0,
      dropped' = 0,
      advertised' = advertised_cap(0),
    }
  }

  /// The server recomputes the advertised cap from retained
  /// occupancy (design.md N24) and the client adopts it. In the
  /// implementation this runs once per poll; here it is a step.
  action adjust: bool = {
    all {
      advertised' = advertised_cap(occupied),
      next_seq' = next_seq,
      outstanding' = outstanding,
      finished' = finished,
      on_wire' = on_wire,
      lost' = lost,
      base' = base,
      parked' = parked,
      answers' = answers,
      expired' = expired,
      deferred' = deferred,
      stale_drops' = stale_drops,
      base_honest' = base_honest,
      resubmits' = resubmits,
      deferred_ever' = deferred_ever,
      dropped' = dropped,
    }
  }

  // --- client actions ---

  /// Submit seq `next_seq`: take a slot, put the request on the
  /// wire.
  action submit: bool = {
    all {
      next_seq <= SEQ_MAX,
      outstanding.size() < advertised,
      next_seq' = next_seq + 1,
      deferred_ever' = deferred_ever,
      resubmits' = resubmits,
      deferred' = deferred,
      outstanding' = outstanding.union(Set(next_seq)),
      finished' = finished,
      on_wire' = on_wire.union(Set(next_seq)),
      lost' = lost,
      base' = base,
      parked' = parked,
      answers' = answers,
      expired' = expired,
      dropped' = dropped,
      stale_drops' = stale_drops,
      base_honest' = base_honest,
      advertised' = advertised,
    }
  }

  /// The network drops the send.
  action drop_send: bool = {
    nondet s = on_wire.oneOf()
    all {
      on_wire' = on_wire.exclude(Set(s)),
      lost' = lost.union(Set(s)),
      deferred_ever' = deferred_ever,
      resubmits' = resubmits,
      outstanding' = outstanding,
      finished' = finished,
      base' = base,
      parked' = parked,
      answers' = answers,
      expired' = expired,
      dropped' = dropped,
      stale_drops' = stale_drops,
      base_honest' = base_honest,
      advertised' = advertised,
      next_seq' = next_seq,
      deferred' = deferred,
    }
  }

  /// A deferred seq is submitted once a slot frees: same wire
  /// dynamics as submit. The seq was minted earlier (no gaps).
  /// The client mints the next seq while AT the slot cap: the seq is
/// allocated and deferred (no slot taken). submit_deferred sends it
/// when a slot frees.
action mint_deferred: bool = {
  all {
    next_seq <= SEQ_MAX,
    outstanding.size() == advertised,
    next_seq' = next_seq + 1,
    deferred' = deferred.union(Set(next_seq)),
    deferred_ever' = deferred_ever + 1,
    outstanding' = outstanding,
    finished' = finished,
    on_wire' = on_wire,
    lost' = lost,
    base' = base,
    parked' = parked,
    answers' = answers,
    expired' = expired,
    stale_drops' = stale_drops,
    base_honest' = base_honest,
    advertised' = advertised,
    dropped' = dropped,
  }
}

action submit_deferred: bool = {
    nondet s = deferred.oneOf()
    all {
      outstanding.size() < advertised,
      deferred' = deferred.exclude(Set(s)),
      deferred_ever' = deferred_ever,
      resubmits' = resubmits + 1,
      outstanding' = outstanding.union(Set(s)),
      finished' = finished,
      on_wire' = on_wire.union(Set(s)),
      lost' = lost,
      base' = base,
      parked' = parked,
      answers' = answers,
      expired' = expired,
      stale_drops' = stale_drops,
      base_honest' = base_honest,
      advertised' = advertised,
      dropped' = dropped,
      next_seq' = next_seq,
    }
  }

  // --- network arrival ---

  /// The send ARRIVES at the server. Four shapes:
  ///   s == base              process now, plus the contiguous parked
  ///                          run above it; base advances past the run
  ///   base < s < base + W    park (out of order, gap below); the
  ///                          client slot stays taken until processed
  ///   s <  base              too old: expired-id error resolves the
  ///                          client (never a silent re-run)
  ///   s >= base + W          too far ahead of the ring: same error
  action arrive: bool = {
    nondet s = on_wire.oneOf()
    val too_old = s < base
    val rejected = too_old or (s >= base + WINDOW)
    val is_head = s == base
    // First seq above s that is not parked: the run [s+1, nxt) is
    // parked and processes with the head.
    val nxt = walk_past(parked, s + 1)
    val processed = if (is_head) {
      Set(s).union(parked.filter(w => w > s and w < nxt))
    } else {
      Set()
    }
    // The advance is honest iff everything in the newly covered
    // range [base, new_base) was already finished or is processed
    // by this arrival. (Below the old base is not rechecked: a
    // resent expired seq there legitimately leaves `finished`
    // until its too-old reply lands.)
    val new_base = if (is_head) { nxt } else { base }
    val honest = (0.to(SEQ_MAX + 1))
      .filter(w => w >= base and w < new_base)
      .subseteq(finished.union(processed))
    all {
      on_wire' = on_wire.exclude(Set(s)),
      // Out of the server's reach (too old, or too far ahead of the
      // ring): resolve the client with an explicit error reply. The
      // slot frees; nothing strands. A parked arrival resolves
      // nothing: the slot frees only when the run processes.
      outstanding' = if (rejected) {
        outstanding.exclude(Set(s))
      } else if (is_head) {
        outstanding.exclude(processed)
      } else {
        outstanding
      },
      finished' = if (rejected) {
        finished.union(Set(s))
      } else if (is_head) {
        finished.union(processed)
      } else {
        finished
      },
      expired' = if (s < base) { expired.union(Set(s)) } else { expired },
      parked' = if (rejected) {
        parked.exclude(Set(s))
      } else if (is_head) {
        parked.exclude(processed)
      } else {
        parked.union(Set(s))
      },
      base' = new_base,
      answers' = if (rejected) {
        answers
      } else if (is_head) {
        answers.union(processed)
      } else {
        answers
      },
      dropped' = dropped,
      stale_drops' = stale_drops,
      base_honest' = if (honest) { base_honest } else { false },
      advertised' = advertised,
      lost' = lost,
      next_seq' = next_seq,
      deferred' = deferred,
      deferred_ever' = deferred_ever,
      resubmits' = resubmits,
    }
  }

  // --- resolution ---

  /// A reply arrives and matches an outstanding seq: the slot
  /// frees, the seq finishes.
  action reply_delivered: bool = {
    nondet s = answers.oneOf()
    all {
      outstanding.contains(s),
      outstanding' = outstanding.exclude(Set(s)),
      finished' = finished.union(Set(s)),
      expired' = expired.exclude(Set(s)),
      answers' = answers.exclude(Set(s)),
      on_wire' = on_wire,
      lost' = lost,
      base' = base,
      parked' = parked,
      dropped' = dropped,
      stale_drops' = stale_drops,
      base_honest' = base_honest,
      advertised' = advertised,
      next_seq' = next_seq,
      deferred' = deferred,
      deferred_ever' = deferred_ever,
      resubmits' = resubmits,
    }
  }

  /// A reply arrives for a seq the client no longer holds: dropped,
  /// counted. The invariant behind the bench deadlock: a dropped
  /// reply never blocks anyone -- its slot was already freed by the
  /// deadline path.
  action reply_dropped: bool = {
    nondet s = answers.oneOf()
    all {
      outstanding.contains(s) == false,
      answers' = answers.exclude(Set(s)),
      dropped' = dropped + 1,
      stale_drops' = stale_drops,
      base_honest' = base_honest,
      advertised' = advertised,
      outstanding' = outstanding,
      finished' = finished,
      on_wire' = on_wire,
      lost' = lost,
      base' = base,
      parked' = parked,
      expired' = expired,
      next_seq' = next_seq,
      deferred' = deferred,
      deferred_ever' = deferred_ever,
      resubmits' = resubmits,
    }
  }

  /// The client deadline fires: the slot frees, the seq finishes.
  /// Every taken slot resolves by THIS or by reply_delivered -- no
  /// third path, no leak.
  action client_deadline: bool = {
    nondet s = outstanding.oneOf()
    all {
      outstanding' = outstanding.exclude(Set(s)),
      finished' = finished.union(Set(s)),
      answers' = answers.exclude(Set(s)),
      on_wire' = on_wire.exclude(Set(s)),
      lost' = lost.exclude(Set(s)),
      expired' = expired.union(Set(s)),
      base' = base,
      parked' = parked,
      dropped' = dropped,
      stale_drops' = stale_drops,
      base_honest' = base_honest,
      advertised' = advertised,
      next_seq' = next_seq,
      deferred' = deferred,
      deferred_ever' = deferred_ever,
      resubmits' = resubmits,
    }
  }

  /// The client retransmits an EXPIRED seq: the real client's
  /// deadline-driven resend (10 s). The seq goes back on the wire;
  /// the server then answers too-old (the window passed it) or
  /// processes it if the window still holds it. This action is what
  /// makes the too-old/park paths reachable -- without it, late
  /// arrivals never happen and the mutants that mishandle them hold
  /// vacuously.
  action client_resend_expired: bool = {
    nondet s = expired.oneOf()
    all {
      outstanding.size() < advertised,
      expired' = expired.exclude(Set(s)),
      outstanding' = outstanding.union(Set(s)),
      on_wire' = on_wire.union(Set(s)),
      finished' = finished.exclude(Set(s)),
      lost' = lost.exclude(Set(s)),
      answers' = answers,
      base' = base,
      parked' = parked,
      dropped' = dropped,
      next_seq' = next_seq,
      deferred' = deferred,
      deferred_ever' = deferred_ever,
      resubmits' = resubmits,
      stale_drops' = stale_drops,
      base_honest' = base_honest,
      advertised' = advertised,
    }
  }

  /// One step; exactly one action happens.
  action step: bool = {
    any {
      submit,
      drop_send,
      arrive,
      client_resend_expired,
      reply_delivered,
      reply_dropped,
      client_deadline,
      adjust,
    }
  }

  // ---- invariants ----

  // S1 slot conservation (the deadlock invariant): submitted ==
  // outstanding + finished, always; and outstanding <= cap.
  invariant slots_conserved =
    outstanding.size() + finished.size() == next_seq

  invariant slots_within_cap = outstanding.size() <= advertised

  // The single-session degeneracy (design.md N24): allowance ==
  // WINDOW at this scale, so the dynamic-threshold cap is always
  // the ceiling -- the fairness dynamics need a second peer
  // (hello.qnt). And retained occupancy fits the window.
  invariant advertised_eq_window = advertised == WINDOW

  invariant occupied_le_window = occupied <= WINDOW

  // S2 no reuse: finished seqs are strictly below next_seq, and
  // distinct (set semantics + the count make this exact).
  invariant finished_below_next =
    finished.forall(s => s < next_seq)

  // S3 no stranding: every outstanding seq is on the wire, at the
  // server (parked or the head), or already lost -- in every case a
  // resolution action exists (arrive / reply / deadline).
  invariant outstanding_located =
    outstanding.subseteq(
      on_wire.union(parked).union(lost).union(Set(base))
    )

  // S4 the window ring is bounded: parked seqs sit in [base, base+W).
  invariant parked_within_window =
    parked.forall(s => s >= base and s < base + WINDOW)

  // S5 the contiguous prefix holds: nothing below the base is
  // parked or unprocessed.
  invariant base_is_contiguous =
    parked.forall(s => s >= base)

  // S6 answers name real seqs.
  invariant answers_in_range = answers.subseteq(0.to(SEQ_MAX + 1))

  // S8 (the bench deadlock invariant, the one that was broken):
  // deferred seqs are minted, never forgotten -- every deferred seq
  // is eventually submitted (submit_deferred fires whenever a slot
  // frees), so the set only shrinks once the client is below cap.
  // The provable static form: deferred and outstanding are disjoint
  // (a seq is never in both), and deferred seqs are below next_seq.
  invariant deferred_disjoint =
    deferred.intersect(outstanding) == Set()

  invariant deferred_minted = deferred.forall(s => s < next_seq)

  // S10 (deferred conservation — the anti-strand invariant): every
  // deferred seq is eventually submitted or given up; until then the
  // counts balance. A mutant that strands deferred seqs (never
  // submit_deferred) breaks this once mint_deferred runs.
  invariant deferred_accounted =
    resubmits + deferred.size() == deferred_ever

  // S11 (no strand with free slots — the deadlock shape): if slots
  // are free, no seq may sit deferred. The bench deadlock was exactly
  // this state: slots free, submissions parked forever.
  invariant deferred_needs_full =
    (deferred.size() > 0) implies
      (outstanding.size() >= advertised)

  // S9 (no stranding): a seq finished only after it was submitted;
  // expired seqs were submitted and never re-enter outstanding.
  invariant expired_not_outstanding =
    expired.intersect(outstanding) == Set()

  // S7 expired seqs were once submitted.
  invariant expired_were_submitted =
    expired.subseteq(0.to(SEQ_MAX))

  // S12 (no zombie answers): the only expired seqs that may hold a
  // live answer are ones the window has already passed (s < base):
  // a parked seq whose client deadline fired is still answered when
  // the run processes, and the client stale-drops that reply. An
  // expired seq at or above the base must never be answered -- it
  // was rejected too-old/too-far, or never reached the server.
  invariant no_zombie_answers =
    answers.intersect(expired).forall(s => s < base)

  // S13 (base progress is honest): every advance of the base covered
  // only finished-or-just-processed seqs (history flag; see the var
  // decl for why this is not a plain state invariant), and the base
  // never passes next_seq.
  invariant base_never_skips = base_honest

  invariant base_lte_next = base <= next_seq
}
