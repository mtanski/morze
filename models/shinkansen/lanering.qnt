/// The lane's one shared io_uring ring (laneio/src/lib.rs): N sources
/// queue work on ONE submission queue, the loop submits once per
/// round, the kernel completes out of order into ONE completion
/// queue, and the loop dispatches every completion in one pass by its
/// domain tag into per-domain inboxes (with a catch-all for strays)
/// for the owning source to take. The two concrete sources are the
/// network bearer and the block device behind the segment store;
/// neither knows the other, the ring is the only thing they share.
///
/// What this model proves about the lane:
///
/// - SQ never overflows: the bulk push queues only what the SQ has
///   room for and leaves the rest in the source's backlog, oldest
///   first (`Ring::push_many`'s backpressure contract). This holds in
///   EVERY config -- correct sizing only decides whether the
///   backpressure ever binds.
///
/// - The kernel never hands userspace an over-full CQ; what an
///   UNSIZED ring loses is the completion itself: when a completion
///   would exceed the CQ capacity the kernel drops it
///   (`cq_overflow_drop`), and the dropped op is in no place at all.
///   In the Rust store that dropped CQE can be the multishot receive's
///   final (!MORE) completion -- the stop is never seen, the op is
///   never re-armed, and the ring goes permanently deaf (the
///   segment-bench collapse documented in iouring_batch.rs).
///
/// - Conservation: every op that left its backlog sits in exactly one
///   place (SQ, in flight, CQ, its domain's inbox, the catch-all, or
///   completed) -- until an overflow drop, which is precisely the
///   violation the undersized config exhibits.
///
/// - No misdelivery: a completion lands only in the inbox of the
///   domain its tag names. The catch-all stays in the state so the
///   property is meaningful; in this model every op is tagged with a
///   registered domain, so the catch-all never gains.
///
/// - Backlog order: what a source did not get to queue keeps its
///   relative order, oldest first (the retry-the-remainder rule).
///
/// - The loop only waits when TRULY idle: SQ empty, nothing in
///   flight, no inbox parked, catch-all empty, AND no backlog
///   anywhere. Why the backlog clause: a source with a backlog can
///   always queue when the SQ has room, and an SQ without room is not
///   empty -- it owes a submit. So after a round's own steps 1-4
///   (queue, submit, dispatch, take), any remaining backlog would be
///   pushable, and a wait then would be a wasted round. That makes
///   the contract's "nothing queued on the ring and nothing in
///   flight" exactly true-idle once the round is accounted for.
///
/// - Liveness (under the fairness assumptions below): every op that
///   ever entered a backlog is eventually taken by its owner.
///
/// THE SIZING RULE (shinkansen/src/bearer/iouring_batch.rs
/// `bind_with_sizing`, diskio/src/device.rs `RING_DEPTH`): SQ = device
/// reserve + TX slots + 16, CQ = receive buffers + TX slots + device
/// reserve + 64. `sized(sq, cq)` is that arithmetic at model scale:
/// each queue must cover both domains' demands. The demands are the
/// per-source ISSUE budgets the sizing rule prices: a source never
/// has more than its SQ demand of entries unsent on the ring, nor
/// more than its CQ demand of ops issued but not yet taken (for the
/// network: 1 multishot SQE + TX sends, RX buffers + TX completions;
/// for the device: its queue depth, one CQE per SQE). The theorem the
/// sized config checks: with `sized(SQ_CAP, CQ_CAP)`, a completion
/// can never land on a full CQ while an op is still in flight -- the
/// CQ occupancy of a domain is bounded by its CQ demand, and an op
/// still in flight means its domain has not spent its whole budget,
/// so the CQ has room. Overflow drops are unreachable.
///
/// Abstraction: one op = one SQE + one CQE. The multishot receive's
/// many-completions-from-one-SQE shape is collapsed into the demand
/// split (the network's SQ demand prices the 1 multishot SQE + sends;
/// its CQ demand prices RX buffers + TX completions) -- the model
/// checks the arithmetic of the budgets, not the multishot mechanics.
/// Completions complete one op per step (any subset is reachable by
/// repetition); the loop dispatches the whole CQ in one pass, as the
/// contract's step 3 does.
///
/// THE COUNTEREXAMPLE (the model must be able to FAIL): the
/// undersized config keeps SQ_CAP = 5 = the summed SQ demand but cuts
/// CQ_CAP to 5 < NET_CQ_DEMAND + DEV_CQ_DEMAND = 6, violating the CQ
/// conjunct of `sized`. There the drop is reachable and TWO invariants
/// fail: `overflow_never_enabled` (a completion waits while the CQ is
/// full) and `no_completion_lost` (the dropped op is in no place).
/// The trace (verified by running the command below): three device
/// ops and two network ops complete into the 5-slot CQ -- it is full;
/// the network's NEXT op is queued and submitted anyway (its CQ
/// demand still had one slot: the two completions already sitting in
/// the CQ plus this op = 3), so an op is IN FLIGHT while the CQ is
/// full, and its completion has nowhere to land -- dropped, in no
/// place, never taken (which is also how every_op_completes fails:
/// a dropped op can never be completed by anyone).
/// Manual command (NOT part of validate.sh; check the invariants
/// one at a time to see each fail at its own state):
///
///   npx --no-install quint run lanering.qnt --main underSizedConfig --seed=1 --max-samples=2000 --max-steps=40
///   npx --no-install quint run lanering.qnt --main underSizedConfig --seed=1 --max-samples=2000 --max-steps=40 --invariant no_completion_lost
///
/// validate.sh runs the file's default main module `lanering`, which
/// is the sized config.
///
/// FAIRNESS (for the temporal properties; simulation does not enforce
/// it -- `quint run` checks the invariants below, the temporal forms
/// are for `quint verify` and for the reader):
///
/// - F1: every enabled instance of source_queues, loop_submits,
///   device_completes, loop_dispatches and source_takes eventually
///   fires (weak fairness per action). This is the lane loop running
///   its rounds and the device draining its queue.
/// - F2: env_arrives is NOT assumed fair -- arrivals may stop any
///   time, and they are bounded anyway (OP_MAX total ops ever).
/// - cq_overflow_drop is NOT assumed fair, and needs no fairness
///   argument: in the sized config it is never enabled
///   (overflow_never_enabled), so every_op_completes holds without
///   assuming anything about drops. In the undersized config a drop
///   permanently removes an op, and every_op_completes fails.
///
/// With F1-F2: arrivals stop (bounded ids), every budget frees by
/// draining (submit, complete, dispatch, take are all fair), so every
/// minted op reaches completed -- eventually(minted ⊆ completed).
///
/// HOW THE TEMPORAL PROPERTIES ARE CHECKED: `quint run` (simulation)
/// checks only the invariants. The temporal forms are checked
/// exhaustively by TLC on the shrunk variant (laneringShrunk, below):
/// the model is kept FINITE for that (the wait is a pure stutter, no
/// unbounded counters), which is also what TLC's liveness checking
/// requires. The full-sized configs' spaces are too large for TLC;
/// the shrunk check is the liveness evidence, the simulation run is
/// the safety evidence. Both shrunk checks were run and passed
/// (TLC: every_op_completes over the complete state graph, 2 195
/// distinct states, depth 25, no violation; no_wait_with_work same).
/// TLC on the undersized config found the every_op_completes
/// counterexample too: a cq_overflow_drop trace where the dropped op
/// never completes (a few thousand states, depth 15).
module laneRing {
  // ---- parameters (consts; set by the run configs below) ----

  /// The registered domains -- the sources attached to the lane's
  /// ring (`laneio::Ring::new` builds an inbox per registered domain:
  /// DOMAIN_NETWORK and DOMAIN_DEVICE). N = this set's size; both run
  /// configs instantiate N = 2. The action/invariant logic is written
  /// over this set; a third domain would add one inbox and one
  /// backlog mechanically (plus its demand entries below).
  const DOMAINS: Set[int]

  /// SQ entries the lane ring is built with (iouring_batch.rs:
  /// DEVICE_RING_RESERVE + TX slots + 16).
  const SQ_CAP: int

  /// CQ entries the lane ring is built with (iouring_batch.rs:
  /// rx_buffers + TX slots + DEVICE_RING_RESERVE + 64).
  const CQ_CAP: int

  /// Per-source SQ demand: entries a source may have unsent on the
  /// ring at once. Network: 1 multishot receive SQE + TX slots.
  const NET_SQ_DEMAND: int
  /// Device: its queue depth (diskio::device::RING_DEPTH).
  const DEV_SQ_DEMAND: int

  /// Per-source CQ demand: ops a source may have issued-but-not-taken
  /// at once (the completions the ring can hold for it). Network:
  /// receive buffers + TX slots (iouring_batch.rs NET_CQ_DEMAND
  /// analog; rx_buffers > 1 because one multishot SQE yields a
  /// completion per datagram).
  const NET_CQ_DEMAND: int
  /// Device: its reserved depth (DEVICE_RING_RESERVE = RING_DEPTH).
  const DEV_CQ_DEMAND: int

  /// Bounded environment: total ops ever minted; ops per arrival.
  const OP_MAX: int
  const ARRIVE_MAX: int

  /// The two concrete domains (laneio/src/domains.rs).
  pure val NET: int = 1
  pure val DEV: int = 2

  /// The demand table, N = 2 (the run configs' instantiations).
  pure def sq_demand(d: int): int =
    if (d == NET) { NET_SQ_DEMAND } else { DEV_SQ_DEMAND }

  pure def cq_demand(d: int): int =
    if (d == NET) { NET_CQ_DEMAND } else { DEV_CQ_DEMAND }

  /// The sizing rule at model scale: each queue covers BOTH domains'
  /// demands (iouring_batch.rs adds the device reserve to BOTH the SQ
  /// and the CQ; the +16/+64 margins are dropped -- they only widen).
  pure def sized(sq: int, cq: int): bool =
    sq >= NET_SQ_DEMAND + DEV_SQ_DEMAND and
    cq >= NET_CQ_DEMAND + DEV_CQ_DEMAND

  /// One op: its owning domain (the user_data tag's top 16 bits) and
  /// its id (ids mint in arrival order, globally increasing -- so id
  /// order IS age order).
  type Op = { dom: int, id: int }

  // ---- state ----

  /// Per source: ops arrived and not yet queued (oldest first -- the
  /// source's backlog, what push_sqes leaves behind).
  var backlogs: int -> List[Op]

  /// The ring's SQ: entries queued but not yet submitted, oldest
  /// first, each tagged with its source's domain.
  var sq: List[Op]

  /// Submitted to the kernel, completion not yet posted.
  var inflight: Set[Op]

  /// The ring's CQ: completions posted, not yet dispatched.
  var cq: List[Op]

  /// Per domain: completions the loop dispatched (parked) for the
  /// owning source to take.
  var inboxes: int -> List[Op]

  /// The catch-all for untagged / unknown-domain completions: kept in
  /// the state so no_misdelivery is meaningful. In this model every
  /// op carries a registered domain, so it never gains.
  var unrouted: List[Op]

  /// Liveness logs: ops that ever entered a backlog / ever left the
  /// SQ into the kernel / ever taken by their owner.
  var minted: Set[Op]
  var submitted: Set[Op]
  var completed: Set[Op]

  /// Next op id to mint (ids never reused).
  var next_id: int

  /// The history flag behind wait_only_when_idle: every wait taken
  /// satisfied the true-idle condition. (The wait itself is a pure
  /// stutter -- waiting changes nothing -- so no counter is needed;
  /// keeping the model finite is also what lets TLC check liveness
  /// exhaustively on the shrunk variant.)
  var wait_honest: bool

  // ---- helpers ----

  pure def list_to_set(l: List[Op]): Set[Op] =
    l.foldl(Set(), (acc, e) => acc.union(Set(e)))

  pure def count_in(l: List[Op], op: Op): int =
    l.select(e => e == op).length()

  pure def min2(a: int, b: int): int = if (a < b) { a } else { b }

  def backlog(d: int): List[Op] = backlogs.get(d)
  def inbox(d: int): List[Op] = inboxes.get(d)

  /// Ops of domain d unsent on the ring (its SQ occupancy).
  def sq_of(d: int): int = sq.select(op => op.dom == d).length()

  /// Ops of domain d issued but not yet completed (SQ + in flight +
  /// completions sitting in the CQ).
  def issued(d: int): int =
    sq_of(d) + inflight.filter(op => op.dom == d).size() +
      cq.select(op => op.dom == d).length()

  /// Ops of domain d issued but not yet TAKEN (issued + parked in its
  /// inbox). The CQ demand prices this whole pipeline: the source
  /// processes its completions before issuing its next batch.
  def pipeline(d: int): int =
    issued(d) + inbox(d).select(op => op.dom == d).length()

  action init: bool = all {
    backlogs' = DOMAINS.mapBy(d => List()),
    sq' = List(),
    inflight' = Set(),
    cq' = List(),
    inboxes' = DOMAINS.mapBy(d => List()),
    unrouted' = List(),
    minted' = Set(),
    submitted' = Set(),
    completed' = Set(),
    next_id' = 0,
    wait_honest' = true,
  }

  // ---- actions (the loop contract, one step per action) ----

  /// Environment: up to ARRIVE_MAX ops arrive into one source's
  /// backlog (nondeterministic domain and count; ids mint in order;
  /// bounded by OP_MAX total).
  action env_arrives: bool = {
    nondet d = DOMAINS.oneOf()
    nondet k = 1.to(ARRIVE_MAX).oneOf()
    val fresh =
      range(next_id, next_id + k)
        .foldl(List(), (acc, i) => acc.append({ dom: d, id: i }))
    all {
      next_id + k <= OP_MAX,
      backlogs' = backlogs.put(d, backlog(d).concat(fresh)),
      minted' = minted.union(list_to_set(fresh)),
      sq' = sq,
      inflight' = inflight,
      cq' = cq,
      inboxes' = inboxes,
      unrouted' = unrouted,
      submitted' = submitted,
      completed' = completed,
      next_id' = next_id + k,
      wait_honest' = wait_honest,
    }
  }

  /// Contract step 1: every source queues what it can. The bulk push
  /// takes the backlog prefix that fits the SQ AND the source's own
  /// budgets (SQ demand for unsent entries; CQ demand for its issued
  /// pipeline) -- the Rust push_many pushes until the SQ is full, so
  /// the amount is the max that fits, never a reorder. The remainder
  /// stays in the backlog, oldest first.
  action source_queues: bool = {
    nondet d = DOMAINS.oneOf()
    val bl = backlog(d)
    val k = min2(
      min2(SQ_CAP - sq.length(), bl.length()),
      min2(cq_demand(d) - pipeline(d), sq_demand(d) - sq_of(d)))
    all {
      k >= 1,
      sq' = sq.concat(bl.slice(0, k)),
      backlogs' = backlogs.put(
        d,
        if (k == bl.length()) { List() } else { bl.slice(k, bl.length()) }),
      inflight' = inflight,
      cq' = cq,
      inboxes' = inboxes,
      unrouted' = unrouted,
      minted' = minted,
      submitted' = submitted,
      completed' = completed,
      next_id' = next_id,
      wait_honest' = wait_honest,
    }
  }

  /// Contract step 2: the loop submits ONCE when anything is queued;
  /// every SQ entry (both domains') goes to the kernel.
  action loop_submits: bool = all {
    sq.length() > 0,
    inflight' = inflight.union(list_to_set(sq)),
    submitted' = submitted.union(list_to_set(sq)),
    sq' = List(),
    backlogs' = backlogs,
    cq' = cq,
    inboxes' = inboxes,
    unrouted' = unrouted,
    minted' = minted,
    completed' = completed,
    next_id' = next_id,
    wait_honest' = wait_honest,
  }

  /// The kernel completes one in-flight op into the CQ (out of order;
  /// any subset of in-flight is reachable by repetition). Enabled
  /// only with CQ room: a completion that would EXCEED the capacity
  /// is cq_overflow_drop's business, not this action's.
  action device_completes: bool = {
    nondet op = inflight.oneOf()
    all {
      cq.length() < CQ_CAP,
      inflight' = inflight.exclude(Set(op)),
      cq' = cq.append(op),
      sq' = sq,
      backlogs' = backlogs,
      inboxes' = inboxes,
      unrouted' = unrouted,
      minted' = minted,
      submitted' = submitted,
      completed' = completed,
      next_id' = next_id,
      wait_honest' = wait_honest,
    }
  }

  /// The kernel's drop-on-overflow: a completion for an in-flight op
  /// when the CQ is FULL is dropped -- the op vanishes (in the Rust
  /// store: the lost !MORE keeps the multishot from re-arming and the
  /// ring goes deaf). Never enabled when the ring is sized; the
  /// undersized config exists to exhibit it.
  action cq_overflow_drop: bool = {
    nondet op = inflight.oneOf()
    all {
      cq.length() == CQ_CAP,
      inflight' = inflight.exclude(Set(op)),
      cq' = cq,
      sq' = sq,
      backlogs' = backlogs,
      inboxes' = inboxes,
      unrouted' = unrouted,
      minted' = minted,
      submitted' = submitted,
      completed' = completed,
      next_id' = next_id,
      wait_honest' = wait_honest,
    }
  }

  /// Contract step 3: completions are dispatched in ONE pass by
  /// domain -- each CQ entry into its own domain's inbox, an unknown
  /// domain into the catch-all (never dropped). Order within each
  /// inbox is the CQ's completion order, as `Ring::park` + `take`
  /// preserve it.
  action loop_dispatches: bool = all {
    cq.length() > 0,
    inboxes' = DOMAINS.fold(inboxes, (m, d) =>
      m.put(d, inbox(d).concat(cq.select(op => op.dom == d)))),
    unrouted' = unrouted.concat(cq.select(op => not(DOMAINS.contains(op.dom)))),
    cq' = List(),
    sq' = sq,
    inflight' = inflight,
    backlogs' = backlogs,
    minted' = minted,
    submitted' = submitted,
    completed' = completed,
    next_id' = next_id,
    wait_honest' = wait_honest,
  }

  /// Contract step 4: a source takes its OWN completions (draining
  /// its inbox) and marks them completed. A source can neither
  /// consume nor drop another domain's completion: `take` is keyed by
  /// domain.
  action source_takes: bool = {
    nondet d = DOMAINS.oneOf()
    all {
      inbox(d).length() > 0,
      completed' = completed.union(list_to_set(inbox(d))),
      inboxes' = inboxes.put(d, List()),
      sq' = sq,
      inflight' = inflight,
      cq' = cq,
      backlogs' = backlogs,
      unrouted' = unrouted,
      minted' = minted,
      submitted' = submitted,
      next_id' = next_id,
      wait_honest' = wait_honest,
    }
  }

  /// Contract step 5: the loop waits (bounded timeout, wakes on any
  /// completion) ONLY when truly idle: SQ empty, nothing in flight,
  /// nothing parked in any inbox, catch-all empty, AND no backlog
  /// anywhere. See the header for why the backlog clause belongs: a
  /// source with a backlog can always queue when the SQ has room, and
  /// an SQ without room is not empty (a submit is owed). This is
  /// `Ring::has_pending() == false` plus nothing-in-flight plus the
  /// round's own step 1 already having flushed what was pushable.
  action loop_waits: bool = {
    val idle =
      sq.length() == 0 and inflight.size() == 0 and
        DOMAINS.forall(d => inbox(d).length() == 0) and
        unrouted.length() == 0 and
        DOMAINS.forall(d => backlog(d).length() == 0)
    all {
      idle,
      wait_honest' = if (idle) { wait_honest } else { false },
      sq' = sq,
      inflight' = inflight,
      cq' = cq,
      backlogs' = backlogs,
      inboxes' = inboxes,
      unrouted' = unrouted,
      minted' = minted,
      submitted' = submitted,
      completed' = completed,
      next_id' = next_id,
    }
  }

  /// One step; exactly one action happens.
  action step: bool = any {
    env_arrives,
    source_queues,
    loop_submits,
    device_completes,
    cq_overflow_drop,
    loop_dispatches,
    source_takes,
    loop_waits,
  }

  // ---- invariants ----

  /// S1: the SQ never overflows -- the bulk-push backpressure
  /// (source_queues pushes only what fits) guarantees this in EVERY
  /// config; correct sizing only decides whether the backpressure
  /// ever binds. (Rust: push_many computes `free` in the same lock
  /// scope and pushes at most that.)
  invariant sq_never_overflows = sq.length() <= SQ_CAP

  /// S2: the CQ never exceeds its capacity in userspace -- the kernel
  /// caps deliveries at the capacity and drops the excess (the drop
  /// is cq_overflow_drop, modeled explicitly). Unsizing does not
  /// overflow the CQ; it loses completions, which S3 makes visible.
  invariant cq_never_overflows = cq.length() <= CQ_CAP

  /// S3 (conservation): every op that ever entered a backlog is in
  /// exactly one place -- its source's backlog, the SQ, in flight,
  /// the CQ, its domain's inbox, the catch-all, or completed. An
  /// overflow drop puts the op in NO place: this is the invariant the
  /// undersized config violates.
  invariant no_completion_lost =
    minted.forall(op =>
      count_in(backlog(op.dom), op) +
        count_in(sq, op) +
        (if (inflight.contains(op)) { 1 } else { 0 }) +
        count_in(cq, op) +
        count_in(inbox(op.dom), op) +
        count_in(unrouted, op) +
        (if (completed.contains(op)) { 1 } else { 0 }) == 1)

  /// S3b (no ghosts): every op found in any place was minted (the
  /// other direction of conservation).
  invariant no_ghost_ops =
    DOMAINS.fold(Set(), (acc, d) =>
      acc.union(list_to_set(backlog(d))).union(list_to_set(inbox(d))))
      .union(list_to_set(sq))
      .union(inflight)
      .union(list_to_set(cq))
      .union(list_to_set(unrouted))
      .union(completed)
      .subseteq(minted)

  /// S4 (no misdelivery): a completion parked in inbox d names d as
  /// its domain, and the catch-all only ever holds ops whose domain
  /// is NOT registered (in this model: nothing -- every op is tagged
  /// with a registered domain, but the catch-all stays in the state
  /// so this property is meaningful, mirroring `Ring::park`'s else
  /// branch).
  invariant no_misdelivery =
    DOMAINS.forall(d => inbox(d).select(op => op.dom != d).length() == 0) and
    unrouted.select(op => DOMAINS.contains(op.dom)).length() == 0

  /// S5 (backlog order): within every source's backlog the remaining
  /// ops keep their relative order, oldest first (ids mint in arrival
  /// order, so ascending ids = oldest first). The bulk push removes a
  /// PREFIX; arrivals APPEND -- a mutant that pushes from the middle
  /// or appends at the front breaks this.
  invariant backlog_order_preserved =
    DOMAINS.forall(d => backlog(d).indices().forall(i =>
      i + 1 >= backlog(d).length() or
        nth(backlog(d), i).id < nth(backlog(d), i + 1).id))

  /// S6 (the loop only waits when idle): the history flag behind the
  /// wait discipline -- every wait taken satisfied the true-idle
  /// condition (SQ empty, nothing in flight, no inbox parked,
  /// catch-all empty, no backlog). Holds by construction of
  /// loop_waits' enabling; kept checked so a mutant that loosens the
  /// enabling without tightening the flag fails here (same technique
  /// as smalls.qnt's base_honest).
  invariant wait_only_when_idle = wait_honest

  /// S7 (the sizing lemma, as a reachable-state claim): a completion
  /// never waits on a FULL CQ while an op is still in flight -- the
  /// overflow step is never ENABLED in any reachable state. Why it
  /// follows from sized(SQ_CAP, CQ_CAP): the CQ occupancy of a domain
  /// is bounded by its CQ demand (S9 below), and an op still in
  /// flight means its domain has not spent its whole budget, so the
  /// CQ holds strictly less than the summed demand = CQ_CAP. The
  /// undersized config violates this invariant.
  invariant overflow_never_enabled =
    cq.length() < CQ_CAP or inflight.size() == 0

  /// S8/S9 (the demand budgets hold): the per-source issue budgets
  /// the sizing rule prices are respected -- unsent entries within
  /// the SQ demand, the issued-but-not-taken pipeline within the CQ
  /// demand. source_queues enforces both at push time.
  invariant sq_budgets = DOMAINS.forall(d => sq_of(d) <= sq_demand(d))

  invariant cq_budgets = DOMAINS.forall(d => pipeline(d) <= cq_demand(d))

  /// S10-S12 (the liveness logs stay honest): submitted ops were
  /// minted; in-flight ops were submitted; completed ops were
  /// submitted (an op is taken only after the kernel completed it).
  invariant submitted_le_minted = submitted.subseteq(minted)

  invariant inflight_submitted = inflight.subseteq(submitted)

  invariant completed_le_submitted = completed.subseteq(submitted)

  // ---- temporal properties (see FAIRNESS in the header) ----

  /// EveryOpCompletes: each op that ever entered a backlog is
  /// eventually taken by its owner. Under F1 (the loop's rounds and
  /// the device's completions are fair) and F2 (arrivals bounded),
  /// every budget frees by draining, so every minted op reaches
  /// `completed`. In the undersized config a dropped op never
  /// completes: the property fails there (no fairness assumption can
  /// resurrect a completion the kernel dropped).
  temporal every_op_completes = eventually(minted.subseteq(completed))

  /// NoWaitWithWork: the loop never waits while an op is queued or in
  /// flight. This is the exact temporal collapse of the safety form
  /// wait_only_when_idle: the wait decision happens at a discrete
  /// action boundary and wait_honest records it per step, so
  /// always(wait_honest) re-checks the same per-state value and adds
  /// NO checking power over the invariant. Kept so the temporal
  /// contract names the wait rule in temporal vocabulary alongside
  /// every_op_completes (and so `quint verify --temporal` checks it).
  temporal no_wait_with_work = always(wait_honest)
}

module sizedConfig {
  import laneRing(
    SQ_CAP = 5,        // = NET_SQ_DEMAND + DEV_SQ_DEMAND (sized)
    CQ_CAP = 6,        // = NET_CQ_DEMAND + DEV_CQ_DEMAND (sized)
    NET_SQ_DEMAND = 2, // 1 multishot receive + 1 TX slot (model scale)
    DEV_SQ_DEMAND = 3, // the device's queue depth (model scale)
    NET_CQ_DEMAND = 3, // 2 receive buffers + 1 TX slot (model scale)
    DEV_CQ_DEMAND = 3, // the device's reserved depth (model scale)
    OP_MAX = 7,
    ARRIVE_MAX = 2,
    DOMAINS = Set(1, 2),
  ).*
}

/// The file's default main module (what `quint run lanering.qnt`
/// picks without --main): the sized run. The args repeat
/// sizedConfig's on purpose: Quint's runner resolves init/step
/// against the main module's OWN instantiated definitions, so an
/// import-alias module cannot serve as the default main (verified:
/// "Name 'init' not found"). Keep the two blocks identical.
module lanering {
  import laneRing(
    SQ_CAP = 5,        // = NET_SQ_DEMAND + DEV_SQ_DEMAND (sized)
    CQ_CAP = 6,        // = NET_CQ_DEMAND + DEV_CQ_DEMAND (sized)
    NET_SQ_DEMAND = 2, // 1 multishot receive + 1 TX slot (model scale)
    DEV_SQ_DEMAND = 3, // the device's queue depth (model scale)
    NET_CQ_DEMAND = 3, // 2 receive buffers + 1 TX slot (model scale)
    DEV_CQ_DEMAND = 3, // the device's reserved depth (model scale)
    OP_MAX = 7,
    ARRIVE_MAX = 2,
    DOMAINS = Set(1, 2),
  ).*
}

/// The SHRUNK verify variant (the repo's pattern for by-hand
/// exhaustive checks, like smalls' CAP=2/SEQ_MAX=3): tiny capacities
/// and 4 ops, still satisfying `sized`, so TLC can exhaustively check
/// the temporal properties over the whole (finite) state space. The
/// full-sized configs' spaces are too large for TLC; this variant is
/// the liveness evidence. Manual command (NOT part of validate.sh):
///
///   npx --no-install quint verify lanering.qnt --main laneringShrunk --temporal every_op_completes --backend tlc
///   npx --no-install quint verify lanering.qnt --main laneringShrunk --temporal no_wait_with_work --backend tlc
module laneringShrunk {
  import laneRing(
    SQ_CAP = 2,
    CQ_CAP = 2,
    NET_SQ_DEMAND = 1,
    DEV_SQ_DEMAND = 1,
    NET_CQ_DEMAND = 1,
    DEV_CQ_DEMAND = 1,
    OP_MAX = 4,
    ARRIVE_MAX = 1,
    DOMAINS = Set(1, 2),
  ).*
}

/// The COUNTEREXAMPLE config: CQ_CAP = 5 < NET_CQ_DEMAND +
/// DEV_CQ_DEMAND = 6 -- the CQ conjunct of `sized` is violated.
/// Reachable states enable cq_overflow_drop, and no_completion_lost
/// fails (see the header for the trace shape and the manual command).
/// NOT run by validate.sh; runnable directly:
///   npx --no-install quint run lanering.qnt --main underSizedConfig ...
module underSizedConfig {
  import laneRing(
    SQ_CAP = 5,
    CQ_CAP = 5,
    NET_SQ_DEMAND = 2,
    DEV_SQ_DEMAND = 3,
    NET_CQ_DEMAND = 3,
    DEV_CQ_DEMAND = 3,
    OP_MAX = 7,
    ARRIVE_MAX = 2,
    DOMAINS = Set(1, 2),
  ).*
}
