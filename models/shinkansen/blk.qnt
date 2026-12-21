// blk.qnt -- the bulk class ("blk") of shinkansen: units over slots.
//
// A SEPARATE spec from shinkansen.qnt on purpose. The main spec models
// the latency class (packet numbers, per-frame ACKs, the request and
// reply lifecycle) and its exhaustive check already takes about a
// quarter of an hour. The bulk class has none of that machinery: the
// receiver GRANTS units, the sender writes only granted slots, the
// application's RELEASE of a unit is what returns the slot, and the
// grant is the window. This file checks that lifecycle (grants), grant-ahead
// (grant-ahead) and loss with repair (a lost fragment never arrives, the
// receiver reports an incomplete unit, the sender re-sends from its
// retention ring at the same address) of
// docs/network/design.md (N6, the slot-driven bulk class).
//
// Scope: one stream, one receiver (the client), one sender (the
// server). The constants are tiny so the state space stays small:
// 4 units of 2 fragments, a grant of at most 2 units.
//
//   quint run blk.qnt --max-samples=3000 --max-steps=40
//   quint verify blk.qnt --max-steps 12

module blk {
  /// The stream is this many units long (units are numbered 1..MAX_UNITS).
  pure val MAX_UNITS: int = 4
  /// Fragments per unit (the wire's 16, shrunk to 2 for the state space).
  pure val UNIT_FRAGS: int = 2
  /// The per-stream grant cap, in units (design.md, N19: the grant, 16 units).
  pure val GRANT_MAX_UNITS: int = 2
  /// Bytes per unit (the wire's 1 MiB): the byte view of the grant.
  pure val UNIT_BYTES: int = 8

  /// A fragment is addressed by its code: (unit - 1) * UNIT_FRAGS + frag.
  /// Units run 1..MAX_UNITS and fragments 0..UNIT_FRAGS - 1, so the
  /// codes are 0..MAX_UNITS * UNIT_FRAGS - 1.

  /// The stream is open.
  var stream_open: boolean
  /// The grant in force: units grant_base .. grant_base + grant_len - 1.
  var grant_base: int
  var grant_len: int
  /// The byte view of the same grant: always grant_len x UNIT_BYTES
  /// (invariant grant_bytes_match_units). It is what the pool accounts.
  var granted_bytes: int
  /// The units whose slots the sender HOLDS: granted and not yet
  /// released to the sender (at or below the GRANT-carried frontier,
  /// `server_released`). This is N6's slot rule, per unit.
  var held: Set[int]
  /// Fragments put on the wire, and fragments that have arrived.
  var sent_frags: Set[int]
  var arrived_frags: Set[int]
  /// Fragments that were sent and then LOST by the network: they will
  /// never arrive unless the sender re-sends them.
  var lost_frags: Set[int]
  /// Fragments the sender has re-sent that have not been lost again:
  /// re-sends in flight or arrived. A re-send that is lost again
  /// leaves this set and goes back to `lost_frags`.
  var resent_frags: Set[int]
  /// Fragments the receiver has asked to be repaired (a report whose
  /// bitmap is not full): a subset of the lost fragments.
  var repairs: Set[int]

  /// Replay resume. A replay of the request is a separate event
  /// from the first delivery: the client states a resume point ("I
  /// have every unit through r"), the sender has kept a DIGEST of each
  /// unit it completed, and the replay re-sends only the units above r.
  /// Units whose digest is stored (delivered and released).
  var digest_units: Set[int]
  /// The resume point of the latest replay (0 = no replay yet).
  var resume_point: int
  /// The units a replay put back on the wire.
  var replay_units: Set[int]
  /// Units delivered to the application: always the prefix 1..n
  /// (invariant units_delivered_in_order).
  var delivered: Set[int]
  /// The units the application has released are always 1..released.
  /// This is CLIENT state: the application releasing a unit does not
  /// by itself free the sender's slot.
  var released: int
  /// The released frontier the SENDER knows: advanced only when a
  /// GRANT carries it (a re-grant, or the final pure release). The
  /// sender frees held slots at or below it.
  /// Invariant: never past the client's own `released`.
  var server_released: int
  /// The stream finished: every unit delivered and released.
  var finished: boolean

  /// The fragments of unit u. Ranges here have CONSTANT bounds and a
  /// filter: Apalache's translation rejects a range whose bounds are
  /// variables or expressions.
  pure def frags_of_unit(u: int): Set[int] =
    0.to(MAX_UNITS * UNIT_FRAGS - 1).filter(code => unit_of(code) == u)

  /// The unit a fragment code belongs to.
  pure def unit_of(code: int): int = (code / UNIT_FRAGS) + 1

  /// A unit is complete when all of its fragments have arrived.
  def unit_complete(u: int): bool = frags_of_unit(u).subseteq(arrived_frags)

  /// The units the grant in force covers (empty while closed: then
  /// grant_base is 0 and grant_len is 0).
  def granted_units: Set[int] =
    1.to(MAX_UNITS).filter(u => (grant_base <= u) and (u <= ((grant_base + grant_len) - 1)))

  /// The units 1..n (empty for n <= 0).
  pure def first_units(n: int): Set[int] = 1.to(MAX_UNITS).filter(u => u <= n)

  /// Every unit granted so far: the grant only ever advances, so this
  /// is 1..grant_base + grant_len - 1.
  def ever_granted: Set[int] = first_units((grant_base + grant_len) - 1)

  /// The units the application released so far.
  def released_units: Set[int] = first_units(released)

  /// The next grant's length after a re-grant: the cap, or whatever is
  /// left of the stream, whichever is smaller.
  def next_grant_len: int =
    if (GRANT_MAX_UNITS < MAX_UNITS - released) { GRANT_MAX_UNITS } else { MAX_UNITS - released }

  action init: bool = all {
    stream_open' = false,
    grant_base' = 0,
    grant_len' = 0,
    granted_bytes' = 0,
    held' = Set(),
    sent_frags' = Set(),
    arrived_frags' = Set(),
    delivered' = Set(),
    released' = 0,
    server_released' = 0,
    finished' = false,
    lost_frags' = Set(),
    resent_frags' = Set(),
    repairs' = Set(),
    digest_units' = Set(),
    resume_point' = 0,
    replay_units' = Set(),
  }

  /// The receiver opens the stream and issues the first grant.
  /// Under the unified `submit()` API (`shinkansen/src/client/session/client/submit.rs`),
  /// small requests carry `FLAG_IMPLICIT_GRANT` so a streaming reply seeds
  /// this same initial grant window lazily on the first `CLASS_BLK` reply
  /// frame; release-wait stream headroom keeps the pool bounded across
  /// `released` -> `server_released`.
  action open_blk_stream: bool = all {
    not(stream_open),
    stream_open' = true,
    grant_base' = 1,
    grant_len' = GRANT_MAX_UNITS,
    granted_bytes' = GRANT_MAX_UNITS * UNIT_BYTES,
    held' = 1.to(GRANT_MAX_UNITS),
    sent_frags' = Set(),
    arrived_frags' = Set(),
    delivered' = Set(),
    released' = 0,
    server_released' = 0,
    finished' = false,
    lost_frags' = Set(),
    resent_frags' = Set(),
    repairs' = Set(),
    digest_units' = Set(),
    resume_point' = 0,
    replay_units' = Set(),
  }

  /// The sender puts one fragment of a held unit on the wire. Only a
  /// held slot may be written: the guard is what a dropped slot is
  /// never written again (invariant frags_within_grant).
  action send_frag: bool = {
    nondet u = held.oneOf()
    nondet f = 0.to(UNIT_FRAGS - 1).oneOf()
    all {
      stream_open,
      not(finished),
      held != Set(),
      not(sent_frags.contains(((u - 1) * UNIT_FRAGS) + f)),
      sent_frags' = sent_frags.union(Set(((u - 1) * UNIT_FRAGS) + f)),
      stream_open' = stream_open,
      grant_base' = grant_base,
      grant_len' = grant_len,
      granted_bytes' = granted_bytes,
      held' = held,
      arrived_frags' = arrived_frags,
      delivered' = delivered,
      released' = released,
      finished' = finished,
      lost_frags' = lost_frags,
      resent_frags' = resent_frags,
      repairs' = repairs,
      digest_units' = digest_units,
      resume_point' = resume_point,
      replay_units' = replay_units,
    server_released' = server_released,
    }
  }

  /// A sent fragment that is in flight (sent, not arrived, not lost)
  /// arrives. A lost fragment never arrives unless it was re-sent.
  action arrive_frag: bool = {
    nondet code = sent_frags.exclude(arrived_frags).exclude(lost_frags).oneOf()
    all {
      sent_frags.exclude(arrived_frags).exclude(lost_frags) != Set(),
      arrived_frags' = arrived_frags.union(Set(code)),
      stream_open' = stream_open,
      grant_base' = grant_base,
      grant_len' = grant_len,
      granted_bytes' = granted_bytes,
      held' = held,
      sent_frags' = sent_frags,
      delivered' = delivered,
      released' = released,
      finished' = finished,
      lost_frags' = lost_frags,
      resent_frags' = resent_frags,
      // A fragment the receiver asked for and then received (it may
      // have been merely in flight, not lost) is no longer asked for:
      // the next report's bitmap has its bit set.
      repairs' = repairs.exclude(Set(code)),
      digest_units' = digest_units,
      resume_point' = resume_point,
      replay_units' = replay_units,
    server_released' = server_released,
    }
  }

  /// The receiver delivers the next unit, in order, once it is complete.
  action deliver_unit: bool = all {
    stream_open,
    not(finished),
    delivered.size() < MAX_UNITS,
    unit_complete(delivered.size() + 1),
    delivered' = delivered.union(Set(delivered.size() + 1)),
    stream_open' = stream_open,
    grant_base' = grant_base,
    grant_len' = grant_len,
    granted_bytes' = granted_bytes,
    held' = held,
    sent_frags' = sent_frags,
    arrived_frags' = arrived_frags,
    released' = released,
    finished' = finished,
    lost_frags' = lost_frags,
    resent_frags' = resent_frags,
    repairs' = repairs,
    digest_units' = digest_units,
    resume_point' = resume_point,
    replay_units' = replay_units,
    server_released' = server_released,
  }

  /// The application releases the oldest delivered unit. This is
  /// client-local state: the sender's slot comes back only when a
  /// GRANT carries the frontier (regrant_units or finish_blk_stream).
  action release_unit: bool = all {
    released < delivered.size(),
    released' = released + 1,
    held' = held,
    stream_open' = stream_open,
    grant_base' = grant_base,
    grant_len' = grant_len,
    granted_bytes' = granted_bytes,
    sent_frags' = sent_frags,
    arrived_frags' = arrived_frags,
    delivered' = delivered,
    finished' = finished,
    lost_frags' = lost_frags,
    resent_frags' = resent_frags,
    repairs' = repairs,
    digest_units' = digest_units,
    resume_point' = resume_point,
    replay_units' = replay_units,
    server_released' = server_released,
  }

  /// Grant-ahead: once at least half the units of the grant in force
  /// have been released, the receiver re-grants. The new grant starts
  /// at the first unreleased unit and is as long as the cap allows,
  /// never past the end of the stream; the sender's held slots grow
  /// with it. The re-grant GRANT also CARRIES the released frontier:
  /// the sender frees every held unit at or below it (this folded
  /// frontier replaced the separate CREDIT frame). The half-consumed trigger is a LIVENESS rule, chosen so
  /// the sender does not run dry: this spec checks the cap and the
  /// conservation, not liveness.
  action regrant_units: bool = all {
    stream_open,
    not(finished),
    MAX_UNITS - released > 0,
    (released - (grant_base - 1)) >= (grant_len / 2),
    grant_base' = released + 1,
    grant_len' = next_grant_len,
    granted_bytes' = next_grant_len * UNIT_BYTES,
    held' = held.union(
      1.to(MAX_UNITS).filter(u => (u > released) and (u <= released + next_grant_len))
    ).exclude(first_units(released)),
    stream_open' = stream_open,
    sent_frags' = sent_frags,
    arrived_frags' = arrived_frags,
    delivered' = delivered,
    released' = released,
    finished' = finished,
    lost_frags' = lost_frags,
    resent_frags' = resent_frags,
    repairs' = repairs,
    digest_units' = digest_units,
    resume_point' = resume_point,
    replay_units' = replay_units,
    server_released' = released,
  }

  /// Every unit delivered and released: the stream is done. The
  /// final pure-release GRANT (no new units) carries the frontier:
  /// the sender frees the tail slots here.
  action finish_blk_stream: bool = all {
    stream_open,
    not(finished),
    delivered.size() == MAX_UNITS,
    released == MAX_UNITS,
    finished' = true,
    stream_open' = stream_open,
    grant_base' = grant_base,
    grant_len' = grant_len,
    granted_bytes' = granted_bytes,
    held' = held.exclude(first_units(released)),
    sent_frags' = sent_frags,
    arrived_frags' = arrived_frags,
    delivered' = delivered,
    released' = released,
    lost_frags' = lost_frags,
    resent_frags' = resent_frags,
    repairs' = repairs,
    digest_units' = digest_units,
    resume_point' = resume_point,
    replay_units' = replay_units,
    server_released' = released,
  }

  /// The network drops a sent fragment that has not arrived yet. It is
  /// now lost: it will not arrive unless the sender re-sends it.
  action lose_frag: bool = {
    nondet code = sent_frags.exclude(arrived_frags).exclude(lost_frags).oneOf()
    all {
      sent_frags.exclude(arrived_frags).exclude(lost_frags) != Set(),
      lost_frags' = lost_frags.union(Set(code)),
      // A re-sent fragment can be lost again: it leaves the re-sent
      // set (those are re-sends in flight) and waits for another
      // re-send, which a new report asks for.
      resent_frags' = resent_frags.exclude(Set(code)),
      stream_open' = stream_open,
      grant_base' = grant_base,
      grant_len' = grant_len,
      granted_bytes' = granted_bytes,
      held' = held,
      sent_frags' = sent_frags,
      arrived_frags' = arrived_frags,
      delivered' = delivered,
      released' = released,
      repairs' = repairs,
      finished' = finished,
      digest_units' = digest_units,
      resume_point' = resume_point,
      replay_units' = replay_units,
    server_released' = server_released,
    }
  }

  /// The receiver reports a unit whose fragments were all sent but
  /// which is not complete: every fragment of it that has not arrived
  /// is asked for. (The timer that triggers a report is a liveness
  /// rule and is not modelled.)
  action repair_report: bool = {
    nondet u = 1.to(MAX_UNITS).oneOf()
    all {
      stream_open,
      not(unit_complete(u)),
      frags_of_unit(u).subseteq(sent_frags),
      frags_of_unit(u).exclude(arrived_frags) != Set(),
      repairs' = repairs.union(frags_of_unit(u).exclude(arrived_frags)),
      stream_open' = stream_open,
      grant_base' = grant_base,
      grant_len' = grant_len,
      granted_bytes' = granted_bytes,
      held' = held,
      sent_frags' = sent_frags,
      arrived_frags' = arrived_frags,
      delivered' = delivered,
      released' = released,
      lost_frags' = lost_frags,
      resent_frags' = resent_frags,
      finished' = finished,
      digest_units' = digest_units,
      resume_point' = resume_point,
      replay_units' = replay_units,
    server_released' = server_released,
    }
  }

  /// The sender re-sends a requested fragment from its retention ring:
  /// the same unit and fragment address, no fresh number. Only a unit
  /// at or above the retention frontier (server_released + 1) is still held;
  /// a report for anything older is a stream error, which this
  /// happy-path model never reaches (invariant repairable_within_
  /// retention). The fragment leaves the lost set and may arrive again.
  action resend_frag: bool = {
    nondet code = repairs.oneOf()
    all {
      repairs != Set(),
      unit_of(code) >= server_released + 1,
      lost_frags' = lost_frags.exclude(Set(code)),
      resent_frags' = resent_frags.union(Set(code)),
      repairs' = repairs.exclude(Set(code)),
      stream_open' = stream_open,
      grant_base' = grant_base,
      grant_len' = grant_len,
      granted_bytes' = granted_bytes,
      held' = held,
      sent_frags' = sent_frags,
      arrived_frags' = arrived_frags,
      delivered' = delivered,
      released' = released,
      finished' = finished,
      digest_units' = digest_units,
      resume_point' = resume_point,
      replay_units' = replay_units,
    server_released' = server_released,
    }
  }

  /// The units the original stream has put on the wire.
  def sent_units: Set[int] = sent_frags.map(code => unit_of(code))

  /// The sender stores the digest of a unit it completed: the unit
  /// was delivered and its release reached the sender (the carried
  /// frontier covers it). The digest is what a later replay checks the
  /// client's claim against.
  action store_digest: bool = all {
    stream_open,
    server_released > 0,
    digest_units' = digest_units.union(Set(server_released)),
    stream_open' = stream_open,
    grant_base' = grant_base,
    grant_len' = grant_len,
    granted_bytes' = granted_bytes,
    held' = held,
    sent_frags' = sent_frags,
    arrived_frags' = arrived_frags,
    delivered' = delivered,
    released' = released,
    lost_frags' = lost_frags,
    resent_frags' = resent_frags,
    repairs' = repairs,
    resume_point' = resume_point,
    replay_units' = replay_units,
    server_released' = server_released,
    finished' = finished,
  }

  /// A replay of the request carries a resume point r: the client has
  /// every unit through r. Every unit it claims must be one the
  /// sender completed (a digest is stored for it), and the replay
  /// re-sends only the units above r that the original stream sent --
  /// never a unit the client already has. What carries r on the wire
  /// is not modelled here.
  action replay_request: bool = {
    nondet r = 0.to(MAX_UNITS).oneOf()
    all {
      stream_open,
      first_units(r).subseteq(digest_units),
      r > resume_point,
      resume_point' = r,
      replay_units' = sent_units.exclude(first_units(r)),
      stream_open' = stream_open,
      grant_base' = grant_base,
      grant_len' = grant_len,
      granted_bytes' = granted_bytes,
      held' = held,
      sent_frags' = sent_frags,
      arrived_frags' = arrived_frags,
      delivered' = delivered,
      released' = released,
      lost_frags' = lost_frags,
      resent_frags' = resent_frags,
      repairs' = repairs,
      digest_units' = digest_units,
      server_released' = server_released,
      finished' = finished,
    }
  }

  /// init is deliberately not among the alternatives: a trace never
  /// resets itself, so a late state (a re-grant, a finished stream)
  /// stays reachable in a short run.
  action step: bool = any {
    open_blk_stream,
    send_frag,
    lose_frag,
    arrive_frag,
    repair_report,
    resend_frag,
    deliver_unit,
    release_unit,
    store_digest,
    replay_request,
    regrant_units,
    finish_blk_stream,
  }

  // ---- invariants -------------------------------------------------------

  /// Every fragment ever sent belongs to a unit that was granted.
  invariant sent_within_grant =
    sent_frags.map(code => unit_of(code)).subseteq(ever_granted)

  /// Nothing is in flight outside the grant: a fragment in flight (sent,
  /// its unit not yet known-released to the sender) belongs to a unit the sender still
  /// holds. A slot freed by the carried frontier is never written again.
  invariant frags_within_grant =
    sent_frags.map(code => unit_of(code)).exclude(released_units).subseteq(held)

  /// Delivered units are exactly the prefix 1..n: in order, no gaps.
  invariant units_delivered_in_order = delivered == first_units(delivered.size())

  /// A unit is delivered only when all of its fragments arrived. The
  /// codes of units 1..n are the codes below n * UNIT_FRAGS.
  invariant delivered_unit_complete =
    0.to(MAX_UNITS * UNIT_FRAGS - 1)
      .filter(code => code < delivered.size() * UNIT_FRAGS)
      .subseteq(arrived_frags)

  /// A unit is released only after it was delivered.
  invariant released_implies_delivered = released <= delivered.size()

  /// Frontier balance: every unit the sender knows released (via a
  /// GRANT-carried frontier) was delivered, granted, and actually
  /// released by the application -- the carried frontier never
  /// passes the client's own released prefix, and none is released
  /// twice (the known-released set is always the prefix
  /// 1..server_released).
  invariant frontier_balance =
    first_units(server_released).subseteq(delivered)
    and first_units(server_released).subseteq(ever_granted)
    and server_released <= released

  /// The grant in force never exceeds the cap, in units or in the
  /// units still live (granted and unreleased), and never passes the
  /// end of the stream.
  invariant granted_within_cap =
    (grant_len <= GRANT_MAX_UNITS)
    and ((grant_base + grant_len) - 1 <= MAX_UNITS)
    and (((grant_base + grant_len) - 1 - released) <= GRANT_MAX_UNITS)

  /// The byte view of the grant always equals its unit view.
  invariant grant_bytes_match_units = granted_bytes == grant_len * UNIT_BYTES

  /// The slot rule, per unit (N6): the sender holds exactly the
  /// granted units not yet known-released to it (past the
  /// GRANT-carried frontier). Client-side releases past the frontier
  /// still occupy slots until a GRANT carries them.
  invariant slot_rule_units = held == granted_units.exclude(first_units(server_released))

  // ---- loss and repair --------------------------------------------------

  /// Fragment conservation: every fragment is in exactly one of four
  /// states -- in flight (sent, not arrived, not lost), arrived, lost,
  /// or re-sent and in flight again -- and nothing is arrived or lost
  /// that was never sent. A lost fragment is never arrived.
  invariant arrived_within_sent = arrived_frags.subseteq(sent_frags)
  invariant lost_within_sent =
    lost_frags.subseteq(sent_frags) and (lost_frags.intersect(arrived_frags)) == Set()
  /// A fragment that left the lost set did so by a re-send.
  invariant resent_within_sent =
    resent_frags.subseteq(sent_frags) and (resent_frags.intersect(lost_frags)) == Set()

  /// A repair is only ever asked for a fragment that is missing, and
  /// only for a unit the sender still retains (at or above the
  /// retention frontier, server_released + 1): a report for something the
  /// ring no longer holds is the impossible state this rules out.
  invariant repairs_within_missing =
    repairs.subseteq(sent_frags) and (repairs.intersect(arrived_frags)) == Set()
  invariant repairable_within_retention =
    repairs.map(code => unit_of(code)).subseteq(1.to(MAX_UNITS).filter(u => u >= server_released + 1))

  /// Repairs do their job: nothing stays asked-for once the stream is
  /// finished (every requested fragment was re-sent and then arrived).
  invariant finished_leaves_no_repairs = not(finished) or repairs == Set()

  // ---- replay resume --------------------------------------------------

  /// A replay never re-sends a unit the client said it has.
  invariant replay_never_repeats =
    (replay_units.intersect(first_units(resume_point))) == Set()

  /// A replay re-sends only units the original stream sent.
  invariant replay_within_sent = replay_units.subseteq(sent_units)

  /// A digest is stored only for a unit that was delivered and
  /// released.
  invariant digests_within_released = digest_units.subseteq(first_units(released))

  /// The client may claim only units the sender completed.
  invariant replay_claims_stored = first_units(resume_point).subseteq(digest_units)
}
