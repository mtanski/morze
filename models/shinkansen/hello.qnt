/// HELLO session assignment and the dynamic-threshold advertised
/// cap (docs/network/sequential-ids.md, protocol.md section 5,
/// design.md N24): two client peers against one server allocator.
///
/// The server assigns session ids at HELLO_ACK from a counter
/// starting at 1 (0 is the unassigned sentinel), keyed by
/// (peer, nonce) in a cache so a retransmitted HELLO (lost ACK)
/// replays the same assignment instead of allocating again. A
/// HELLO whose version mask lacks the wire version is rejected:
/// dropped, nothing allocated. The client mints nothing before
/// its ACK lands (Unassigned/HelloSent submits refuse and burn
/// no seq), minting the last seq of a session drops it back to
/// Unassigned, and the re-HELLO takes a FRESH nonce and a fresh
/// session at seq 0 while old-session requests complete under
/// the old id.
///
/// The advertised outstanding cap is recomputed from live
/// occupancy (dynamic threshold, design.md N24):
///   advertised(peer) = clamp(occupied(peer)
///                            + max(allowance, ceiling - occupied_total),
///                            1, ceiling)
/// Fair under contention (every peer keeps occupancy + allowance),
/// burstable when idle (a lone peer sees the whole free window).
/// In this spec the advertisement is a pure function of the
/// occupancy counters, folded into the actions that change them
/// (the implementation recomputes it once per poll -- the lag is
/// abstracted away, as in smalls.qnt's atomic answers).
///
/// State is per-peer scalars (the peer.qnt idiom): the cache is
/// four slots (2 peers x 2 nonces), 0 = absent. Constants are
/// shrunk so the exhaustive check stays small: ceiling 4,
/// allowance 2, seq space 3 per session (wrap is exercised),
/// allocator bound 6.
///
///   quint run hello.qnt --max-samples=3000 --max-steps=40
///   quint verify hello.qnt

module hello {
  pure val CEILING: int = 4
  pure val ALLOWANCE: int = 2
  pure val SEQ_MAX: int = 3
  pure val ID_MAX: int = 6

  // Handshake states.
  pure val UNASSIGNED: int = 0
  pure val HELLO_SENT: int = 1
  pure val ESTABLISHED: int = 2

  // ---- client state (per peer 0/1, scalar vars) ----

  var hs0: int
  var hs1: int
  /// Current session id (0 = none).
  var sess0: int
  var sess1: int
  /// The nonce of the in-flight handshake (0 = none yet).
  var nonce0: int
  var nonce1: int
  /// The last nonce ever used (fresh-nonce guard across wraps).
  var used0: Set[int]
  var used1: Set[int]
  /// Next seq to mint in the current session.
  var nseq0: int
  var nseq1: int
  /// Minted, unresolved requests (all sessions of the peer: a
  /// wrap does not cancel the old session's flights).
  var out0: int
  var out1: int
  /// Completed-but-retained server window entries (the occupancy
  /// the advertisement reads, minus what pruning dropped).
  var ret0: int
  var ret1: int
  /// ACK in flight to the client (0 = none): its session id.
  var ackp0: int
  var ackp1: int
  /// ACKs delivered to the peer (epoch counter).
  var acks0: int
  var acks1: int
  /// Sessions ever established for the peer.
  var ever0: Set[int]
  var ever1: Set[int]

  // ---- server state ----

  /// Next id to allocate (starts at 1; 0 is never assigned).
  var next_id: int
  /// (peer, nonce) -> session id, as four slots c<peer><nonce-1>.
  var c00: int
  var c01: int
  var c10: int
  var c11: int

  /// History counter: mints that happened outside Established
  /// (must stay 0; the submit guard makes it structurally 0, a
  /// guard-removing mutant increments it -- the smalls.qnt
  /// history-flag pattern).
  var bad_mints: int

  def hs(p: int): int = if (p == 0) { hs0 } else { hs1 }
  def sess(p: int): int = if (p == 0) { sess0 } else { sess1 }
  def nonce_of(p: int): int = if (p == 0) { nonce0 } else { nonce1 }
  def used_of(p: int): Set[int] = if (p == 0) { used0 } else { used1 }
  def nseq_of(p: int): int = if (p == 0) { nseq0 } else { nseq1 }
  def out_of(p: int): int = if (p == 0) { out0 } else { out1 }
  def ret_of(p: int): int = if (p == 0) { ret0 } else { ret1 }
  def ackp_of(p: int): int = if (p == 0) { ackp0 } else { ackp1 }
  def acks_of(p: int): int = if (p == 0) { acks0 } else { acks1 }
  def ever_of(p: int): Set[int] = if (p == 0) { ever0 } else { ever1 }

  /// Cache slot for (peer, nonce), 0 = absent.
  def cache_id(p: int, n: int): int =
    if (p == 0) {
      if (n == 1) { c00 } else { c01 }
    } else {
      if (n == 1) { c10 } else { c11 }
    }

  /// Live occupancy of a peer: outstanding + retained entries.
  def occ(p: int): int = out_of(p) + ret_of(p)

  /// The dynamic-threshold advertised cap (design.md N24).
  def advertised(p: int): int = {
    val free = CEILING - (occ(0) + occ(1))
    val share = if (ALLOWANCE >= free) { ALLOWANCE } else { free }
    val raw = occ(p) + share
    if (raw > CEILING) { CEILING } else if (raw < 1) { 1 } else { raw }
  }

  action init: bool = all {
    hs0' = UNASSIGNED,
    hs1' = UNASSIGNED,
    sess0' = 0,
    sess1' = 0,
    nonce0' = 0,
    nonce1' = 0,
    used0' = Set(),
    used1' = Set(),
    nseq0' = 0,
    nseq1' = 0,
    out0' = 0,
    out1' = 0,
    ret0' = 0,
    ret1' = 0,
    ackp0' = 0,
    ackp1' = 0,
    acks0' = 0,
    acks1' = 0,
    ever0' = Set(),
    ever1' = Set(),
    next_id' = 1,
    c00' = 0,
    c01' = 0,
    c10' = 0,
    c11' = 0,
    bad_mints' = 0,
  }

  /// The client opens (or re-offers) its handshake. From
  /// Unassigned it picks a FRESH nonce (never the previous
  /// handshake's: a reused nonce would resurrect the old session
  /// at seq 0 against its retained window); while HelloSent a
  /// retry re-offers the same nonce.
  action hello_send: bool = {
    nondet p = Set(0, 1).oneOf()
    nondet n = Set(1, 2).oneOf()
    all {
      hs(p) == UNASSIGNED or hs(p) == HELLO_SENT,
      (hs(p) == UNASSIGNED implies used_of(p).contains(n) == false),
      (hs(p) == HELLO_SENT implies n == nonce_of(p)),
      hs0' = if (p == 0) { HELLO_SENT } else { hs0 },
      hs1' = if (p == 1) { HELLO_SENT } else { hs1 },
      nonce0' = if (p == 0) { n } else { nonce0 },
      nonce1' = if (p == 1) { n } else { nonce1 },
      used0' = if (p == 0) { used0.union(Set(n)) } else { used0 },
      used1' = if (p == 1) { used1.union(Set(n)) } else { used1 },
      sess0' = sess0,
      sess1' = sess1,
      nseq0' = nseq0,
      nseq1' = nseq1,
      out0' = out0,
      out1' = out1,
      ret0' = ret0,
      ret1' = ret1,
      ackp0' = ackp0,
      ackp1' = ackp1,
      acks0' = acks0,
      acks1' = acks1,
      ever0' = ever0,
      ever1' = ever1,
      next_id' = next_id,
      c00' = c00,
      c01' = c01,
      c10' = c10,
      c11' = c11,
      bad_mints' = bad_mints,
    }
  }

  /// The server answers a HELLO in flight. A version-rejected
  /// HELLO (nondet ok = false) allocates nothing and replies
  /// nothing. A cached (peer, nonce) replays its id; a fresh one
  /// allocates the next id (bounded by ID_MAX for the state
  /// space; past it the deliver simply does not fire).
  action hello_deliver: bool = {
    nondet p = Set(0, 1).oneOf()
    nondet ok = Set(true, false).oneOf()
    val cached = cache_id(p, nonce_of(p))
    val allocate = ok and cached == 0 and next_id <= ID_MAX
    all {
      hs(p) == HELLO_SENT,
      (ok implies (cached > 0 or next_id <= ID_MAX)),
      ackp0' = if (p == 0 and ok) {
        if (cached > 0) { cached } else { next_id }
      } else { ackp0 },
      ackp1' = if (p == 1 and ok) {
        if (cached > 0) { cached } else { next_id }
      } else { ackp1 },
      next_id' = if (allocate) { next_id + 1 } else { next_id },
      c00' = if (p == 0 and nonce_of(p) == 1 and allocate) { next_id } else { c00 },
      c01' = if (p == 0 and nonce_of(p) == 2 and allocate) { next_id } else { c01 },
      c10' = if (p == 1 and nonce_of(p) == 1 and allocate) { next_id } else { c10 },
      c11' = if (p == 1 and nonce_of(p) == 2 and allocate) { next_id } else { c11 },
      hs0' = hs0,
      hs1' = hs1,
      sess0' = sess0,
      sess1' = sess1,
      nonce0' = nonce0,
      nonce1' = nonce1,
      used0' = used0,
      used1' = used1,
      nseq0' = nseq0,
      nseq1' = nseq1,
      out0' = out0,
      out1' = out1,
      ret0' = ret0,
      ret1' = ret1,
      acks0' = acks0,
      acks1' = acks1,
      ever0' = ever0,
      ever1' = ever1,
      bad_mints' = bad_mints,
    }
  }

  /// The ACK lands: the client is Established under the assigned
  /// session, seq restarts at 0, the session joins the peer's
  /// epoch history.
  action ack_deliver: bool = {
    nondet p = Set(0, 1).oneOf()
    all {
      hs(p) == HELLO_SENT,
      ackp_of(p) > 0,
      hs0' = if (p == 0) { ESTABLISHED } else { hs0 },
      hs1' = if (p == 1) { ESTABLISHED } else { hs1 },
      sess0' = if (p == 0) { ackp0 } else { sess0 },
      sess1' = if (p == 1) { ackp1 } else { sess1 },
      ackp0' = if (p == 0) { 0 } else { ackp0 },
      ackp1' = if (p == 1) { 0 } else { ackp1 },
      nseq0' = if (p == 0) { 0 } else { nseq0 },
      nseq1' = if (p == 1) { 0 } else { nseq1 },
      acks0' = if (p == 0) { acks0 + 1 } else { acks0 },
      acks1' = if (p == 1) { acks1 + 1 } else { acks1 },
      ever0' = if (p == 0) { ever0.union(Set(ackp0)) } else { ever0 },
      ever1' = if (p == 1) { ever1.union(Set(ackp1)) } else { ever1 },
      nonce0' = nonce0,
      nonce1' = nonce1,
      used0' = used0,
      used1' = used1,
      out0' = out0,
      out1' = out1,
      ret0' = ret0,
      ret1' = ret1,
      next_id' = next_id,
      c00' = c00,
      c01' = c01,
      c10' = c10,
      c11' = c11,
      bad_mints' = bad_mints,
    }
  }

  /// The ACK is lost on the wire: the client stays HelloSent and
  /// its retry hits the cache (idempotent assignment).
  action ack_drop: bool = {
    nondet p = Set(0, 1).oneOf()
    all {
      ackp_of(p) > 0,
      ackp0' = if (p == 0) { 0 } else { ackp0 },
      ackp1' = if (p == 1) { 0 } else { ackp1 },
      hs0' = hs0,
      hs1' = hs1,
      sess0' = sess0,
      sess1' = sess1,
      nonce0' = nonce0,
      nonce1' = nonce1,
      used0' = used0,
      used1' = used1,
      nseq0' = nseq0,
      nseq1' = nseq1,
      out0' = out0,
      out1' = out1,
      ret0' = ret0,
      ret1' = ret1,
      acks0' = acks0,
      acks1' = acks1,
      ever0' = ever0,
      ever1' = ever1,
      next_id' = next_id,
      c00' = c00,
      c01' = c01,
      c10' = c10,
      c11' = c11,
      bad_mints' = bad_mints,
    }
  }

  /// Mint one request under the current session, gated by the
  /// advertised cap. Minting the LAST seq of the session drops
  /// the client back to Unassigned (wrap = re-HELLO): in-flight
  /// requests under the old session resolve normally.
  action submit: bool = {
    nondet p = Set(0, 1).oneOf()
    val last = nseq_of(p) == SEQ_MAX - 1
    all {
      hs(p) == ESTABLISHED,
      out_of(p) < advertised(p),
      out0' = if (p == 0) { out0 + 1 } else { out0 },
      out1' = if (p == 1) { out1 + 1 } else { out1 },
      nseq0' = if (p == 0) { if (last) { 0 } else { nseq0 + 1 } } else { nseq0 },
      nseq1' = if (p == 1) { if (last) { 0 } else { nseq1 + 1 } } else { nseq1 },
      hs0' = if (p == 0 and last) { UNASSIGNED } else { hs0 },
      hs1' = if (p == 1 and last) { UNASSIGNED } else { hs1 },
      sess0' = if (p == 0 and last) { 0 } else { sess0 },
      sess1' = if (p == 1 and last) { 0 } else { sess1 },
      nonce0' = nonce0,
      nonce1' = nonce1,
      used0' = used0,
      used1' = used1,
      ret0' = ret0,
      ret1' = ret1,
      ackp0' = ackp0,
      ackp1' = ackp1,
      acks0' = acks0,
      acks1' = acks1,
      ever0' = ever0,
      ever1' = ever1,
      next_id' = next_id,
      c00' = c00,
      c01' = c01,
      c10' = c10,
      c11' = c11,
      bad_mints' = bad_mints + (if (hs(p) == ESTABLISHED) { 0 } else { 1 }),
    }
  }

  /// One outstanding request resolves: its slot frees and its
  /// server entry joins the retained occupancy.
  action complete: bool = {
    nondet p = Set(0, 1).oneOf()
    all {
      out_of(p) > 0,
      out0' = if (p == 0) { out0 - 1 } else { out0 },
      out1' = if (p == 1) { out1 - 1 } else { out1 },
      ret0' = if (p == 0) { ret0 + 1 } else { ret0 },
      ret1' = if (p == 1) { ret1 + 1 } else { ret1 },
      hs0' = hs0,
      hs1' = hs1,
      sess0' = sess0,
      sess1' = sess1,
      nonce0' = nonce0,
      nonce1' = nonce1,
      used0' = used0,
      used1' = used1,
      nseq0' = nseq0,
      nseq1' = nseq1,
      ackp0' = ackp0,
      ackp1' = ackp1,
      acks0' = acks0,
      acks1' = acks1,
      ever0' = ever0,
      ever1' = ever1,
      next_id' = next_id,
      c00' = c00,
      c01' = c01,
      c10' = c10,
      c11' = c11,
      bad_mints' = bad_mints,
    }
  }

  /// The window slides: a retained entry prunes out of occupancy.
  action prune: bool = {
    nondet p = Set(0, 1).oneOf()
    all {
      ret_of(p) > 0,
      ret0' = if (p == 0) { ret0 - 1 } else { ret0 },
      ret1' = if (p == 1) { ret1 - 1 } else { ret1 },
      hs0' = hs0,
      hs1' = hs1,
      sess0' = sess0,
      sess1' = sess1,
      nonce0' = nonce0,
      nonce1' = nonce1,
      used0' = used0,
      used1' = used1,
      nseq0' = nseq0,
      nseq1' = nseq1,
      out0' = out0,
      out1' = out1,
      ackp0' = ackp0,
      ackp1' = ackp1,
      acks0' = acks0,
      acks1' = acks1,
      ever0' = ever0,
      ever1' = ever1,
      next_id' = next_id,
      c00' = c00,
      c01' = c01,
      c10' = c10,
      c11' = c11,
      bad_mints' = bad_mints,
    }
  }

  /// init is deliberately not among the alternatives: a trace never
  /// resets itself.
  action step: bool = any {
    hello_send,
    hello_deliver,
    ack_deliver,
    ack_drop,
    submit,
    complete,
    prune,
  }

  // ---- invariants -------------------------------------------------------

  /// Filled cache slots: allocation accounting's ground truth.
  def filled: int =
    (if (c00 > 0) { 1 } else { 0 })
    + (if (c01 > 0) { 1 } else { 0 })
    + (if (c10 > 0) { 1 } else { 0 })
    + (if (c11 > 0) { 1 } else { 0 })

  /// Every allocation is accounted: ids are spent only into cache
  /// slots, so next_id - 1 == filled slots. A version reject that
  /// allocated, or a retransmit that allocated twice, breaks this.
  invariant alloc_accounted = next_id == 1 + filled

  /// Allocation uniqueness: no two cache slots hold the same id,
  /// and every assigned id is below the counter (never 0, never
  /// reused, never from the future).
  invariant alloc_unique =
    (c00 == 0 or (c00 > 0 and c00 < next_id))
    and (c01 == 0 or (c01 > 0 and c01 < next_id))
    and (c10 == 0 or (c10 > 0 and c10 < next_id))
    and (c11 == 0 or (c11 > 0 and c11 < next_id))
    and (c00 == 0 or c01 == 0 or c00 != c01)
    and (c00 == 0 or c10 == 0 or c00 != c10)
    and (c00 == 0 or c11 == 0 or c00 != c11)
    and (c01 == 0 or c10 == 0 or c01 != c10)
    and (c01 == 0 or c11 == 0 or c01 != c11)
    and (c10 == 0 or c11 == 0 or c10 != c11)

  /// Nothing was ever minted outside an established session.
  invariant minted_only_established = bad_mints == 0

  /// Epochs never repeat: each delivered ACK installed exactly
  /// one new session into the peer's history (wrap gets a fresh
  /// id from the allocator, never a recycled one).
  invariant epochs_never_repeat =
    ever0.size() == acks0 and ever1.size() == acks1

  /// The current session (when established) is one the peer
  /// established through an ACK.
  invariant session_was_established =
    (hs0 != ESTABLISHED or ever0.contains(sess0))
    and (hs1 != ESTABLISHED or ever1.contains(sess1))

  /// The advertised cap respects the ceiling.
  invariant advertised_bounded =
    advertised(0) <= CEILING and advertised(1) <= CEILING

  /// The allowance floor: every peer's cap reaches at least its
  /// occupancy plus the allowance, clamped by the ceiling --
  /// contention can shrink the free share to nothing but never
  /// eats the floor.
  invariant advertised_floor =
    (advertised(0) >= (if (occ(0) + ALLOWANCE > CEILING) { CEILING } else { occ(0) + ALLOWANCE }))
    and (advertised(1) >= (if (occ(1) + ALLOWANCE > CEILING) { CEILING } else { occ(1) + ALLOWANCE }))

  /// Client discipline: outstanding never exceeds the advertised
  /// cap in force.
  invariant outstanding_within_advertised =
    out0 <= advertised(0) and out1 <= advertised(1)
}
