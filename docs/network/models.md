# The models

The declarative model of the transport engine and the validation suite.
Five specs (plus the shrunk verify variant of smalls), one per
concern the engine and its store have:

- `smalls.qnt` -- the latency class (the small RPC) under sequential
  ids: the per-session dedup window, parking and slot conservation.
  (Successor to the retired `shinkansen.qnt`.)
- `blk.qnt` -- the bulk class: unit-and-grant streaming.
- `peer.qnt` -- the node's memory hierarchy: two peers over one pool.
- `models/snode/diskstore.qnt` -- the on-disk segment store: append, group
  commit, crash recovery (section 9).
- `hello.qnt` -- HELLO session assignment and the dynamic-threshold
  advertised cap (section 10). Its shrunk sibling for the
  exhaustive check is `smalls_shrunk.qnt` (section 2).

The rule for changes: anything the model expresses is changed in the
model first and checked there (`quint run`, model mutants, `quint
verify`) before the Rust is touched. The simulation found two real gaps
through this path -- an uncharged first stream send and a refusal
issued for a request that already had a recorded reply -- which is
why the rule exists.

## 1. What is modelled and why

The model is the spec for the crate's state machine; `validate.sh`
runs the specs and the Rust suite together. The three specs cover:

- the protocol on the latency class: sequential ids, the dedup
  window with contiguous-prefix base, out-of-order parking,
  too-old/too-far rejection, idempotent re-run, client slot
  conservation (smalls.qnt; the invariants are S1-S13 in the spec);
- the bulk path: the receiver grants units the sender writes, the
  application's RELEASE of a unit is what returns the slot, replay
  resume holds the client's units past the resume point, and repair
  works from a per-unit bitmap (`blk.qnt` counts fragments via
  `UNIT_FRAGS` and needs no change for the wire's 16 KiB step
  bitmaps: the model's fragment-level repair is a strict refinement
  of the step rule);
- the memory hierarchy: the pool, the floors and ceilings, the
  watermark ladder, and the shed;
- the disk store: append-only records, commit blocks, flush
  watermark, crash recovery by scan (`models/snode/diskstore.qnt`; section 9).

## 2. The latency class: smalls.qnt

One client session against the server's per-session dedup window
(sequential-ids.md): sequential request ids, a contiguous-prefix
base that advances only over finished seqs, out-of-order parking
inside the window, too-old/too-far explicit rejection, idempotent
re-run-and-replace, and client slot conservation including the
deferred-mint path (a submit refused for lack of a slot mints
nothing and re-queues). Wire loss is nondeterministic; the client
retransmits expired seqs and re-submits answers the window has
passed only to collect the explicit too-old error.

Scope is deliberately one session and the small-RPC lifecycle. Two
refinements the implementation has that the model does not draw
(sequential-ids.md names both): the base advances on ADMIT, not on
answer (the model answers atomically at the head), and admission
refusals (token bucket, per-peer caps, watermarks) are recorded
answers in the implementation -- the model has no overload, so its
`rejected` shape covers only the window-driven too-old/too-far
errors. Fragmented streamed requests (client-side splitting,
server-side reassembly) sit BELOW this abstraction: `arrive` is a
completed request reaching the gate; assembly ordering and caps
are covered by Rust sim tests (`tests/window.rs`), not here.

The advertised cap is modeled, not constant: the server recomputes
it from retained occupancy (`adjust`: occupied + max(allowance,
free window), clamped -- design.md N24) and the client gates
submits on it. For ONE session at this scale the formula is
degenerate (allowance == WINDOW, so the cap is always WINDOW --
invariant `advertised_eq_window`); the multi-peer fairness content
is checked in `hello.qnt` (section 10). Occupancy here counts
client-finished seqs still inside the retained window (answers in
flight are already recorded server-side; the count lags slightly,
conservative for the formula).

Actions: `init`, `client_submit`, `client_mint_deferred`,
`client_resend_expired`, `client_expire`, `arrive` (head / park /
reject), `step`.

Invariants (all must hold; this is the spec's full list, in its order):

- `slots_conserved` -- S1: submitted == outstanding + deferred +
  finished (the bench-deadlock invariant).
- `slots_within_cap` -- outstanding never exceeds the advertised
  cap in force.
- `advertised_eq_window` -- single-session degeneracy: the
  advertised cap is always the window (allowance == WINDOW here).
- `occupied_le_window` -- retained occupancy fits the window.
- `finished_below_next` -- every finished seq is below `next_seq`.
- `outstanding_located` -- every outstanding seq is on the wire,
  parked, or deferred-minted: nothing strands unlocatable.
- `parked_within_window` -- parked seqs sit inside [base, base+WINDOW).
- `base_is_contiguous` -- everything below the base is processed.
- `answers_in_range` -- answers stay inside the seq space.
- `deferred_disjoint` / `deferred_minted` / `deferred_accounted` /
  `deferred_needs_full` -- S8-S11: the deferred set is disjoint from
  outstanding/finished, only ever holds minted seqs, is fully
  accounted (submitted == outstanding + deferred + finished counts
  it), and exists only when the window was full.
- `expired_not_outstanding` -- an expired (deadline-dropped) seq
  holds no slot.
- `expired_were_submitted` -- expired seqs were genuinely submitted.
- `no_zombie_answers` -- an expired seq at or above the base is
  never answered (below the base its answer is the too-old error,
  expected and dropped by the client).
- `base_never_skips` -- S13: every base advance covered only
  finished-or-just-processed seqs (history flag; a plain state
  invariant cannot say it -- a resent expired seq below the base
  legitimately leaves `finished` until its error lands).
- `base_lte_next` -- the base never passes `next_seq`.

Retired with `shinkansen.qnt` (the pre-sequential random-id model):
its streaming-half invariants live on in `blk.qnt`:

| retired invariant | successor in blk.qnt |
| ----------------- | -------------------- |
| `stream_within_grant` | `granted_within_cap` |
| `stream_delivered_prefix` | `units_delivered_in_order` |
| `stream_delivered_within_sent` | `units_delivered_in_order` (the prefix rule) |
| `stream_datagram_balance` | `arrived_within_sent` / `lost_within_sent` |
| `duplicates_within_retransmits` and `retransmit_within_loss` | `resent_within_sent` and `repairs_within_missing` |
| `slot_rule` and `messages_within_credits` | `slot_rule_units` |
| `stream_delivered_within_arrived` and `stream_arrived_within_sent` | `delivered_unit_complete` and `arrived_within_sent` |

The model checks safety only; there is no liveness claim ("every
request eventually completes") -- traces bound every request's fate
within the modelled steps. There is no `observation` block; the
invariants above are the only checks.

Run: `quint run smalls.qnt` (seeds vary; `validate.sh` runs the
default seed). Exhaustive `quint verify` needs the shrunk verify
variant -- checked in as `smalls_shrunk.qnt` (WINDOW=2, SEQ_MAX=3,
unrolled `walk_past`, static ranges -- Apalache rejects dynamic
ranges and folds; the main spec's fold is exactly such a range):
mutants M8/M9 below are distinguished (M8 exhaustively, M9 in
simulation). `validate.sh --verify` runs the shrunk variant plus
`hello.qnt`.

## 3. The bulk class: blk.qnt

One stream, one receiver (the client), one sender (the server): the
receiver grants units, the sender writes only granted slots, and a
GRANT carrying the released frontier (`server_released`, set only
by a re-grant or the final pure release) is what returns the slot
to the sender -- a client-side release alone frees nothing. The
grant is the window (no packet numbers and no flow budget here). It
checks loss and repair: a lost fragment never arrives unless re-sent,
the receiver reports an incomplete unit, the sender re-sends from its
retention ring at the same address, a re-sent fragment can be lost
again, a fragment the receiver asked for and then received is no
longer asked for. It checks replay resume: a replay of the request is
a separate event carrying a resume point ("I have every unit through
r"), every unit it claims must be one the sender completed (a digest
is stored for it), and the replay re-sends only the units above the
resume point that the original stream sent -- never a unit the client
already has.

The grant has a unit view and a byte view that must always match;
grant-ahead re-grants once at least half the grant's units are
released, capped and never past the end of the stream. Ranges have
constant bounds with a filter: Apalache's translation rejects a range
whose bounds are variables or expressions. `init` is deliberately not
part of `step`, so a trace never resets itself. Constants are shrunk
for the state space: 4 units of 2 fragments, a grant of at most 2
units (8 bytes a unit).

Actions: `init`, `open_blk_stream`, `send_frag`, `deliver_unit`,
`release_unit`, `regrant_units`, `finish_blk_stream`, `lose_frag`,
`repair_report`, `resend_frag`, `store_digest`, `replay_request`,
`step`.

Invariants (all must hold; the spec's full list, in its order):

- `sent_within_grant` -- every fragment ever sent belongs to a unit
  that was granted.
- `frags_within_grant` -- nothing is in flight outside the grant: a
  fragment in flight belongs to a unit the sender still holds; a
  slot freed by the carried frontier is never written again.
- `units_delivered_in_order` -- delivered units are exactly the prefix
  1..n: in order, no gaps.
- `delivered_unit_complete` -- a unit is delivered only when all of
  its fragments arrived.
- `released_implies_delivered` -- a unit is released only after it was
  delivered.
- `frontier_balance` -- every unit the sender knows released (via a
  GRANT-carried frontier) was delivered, granted, and actually
  released by the application; the carried frontier never passes
  the client's own released prefix, and none is released twice.
- `granted_within_cap` -- the grant in force never exceeds the cap, in
  units or in the units still live, and never passes the end of the
  stream.
- `grant_bytes_match_units` -- the byte view of the grant always
  equals its unit view.
- `slot_rule_units` -- the sender holds exactly the granted units
  not yet known-released to it (past the GRANT-carried frontier).
- `arrived_within_sent` -- nothing is arrived that was never sent.
- `lost_within_sent` -- every lost fragment was sent, and a lost
  fragment is never arrived.
- `resent_within_sent` -- every re-sent fragment was sent, and a
  fragment that left the lost set did so by a re-send.
- `repairs_within_missing` -- a repair is only asked for a fragment
  that was sent and has not arrived.
- `repairable_within_retention` -- a repair is only asked for a unit
  the sender still retains (at or above server_released + 1).
- `finished_leaves_no_repairs` -- once the stream is finished, no
  fragment is still asked for.
- `replay_never_repeats` -- a replay never re-sends a unit the client
  said it has.
- `replay_within_sent` -- a replay re-sends only units the original
  stream sent.
- `digests_within_released` -- a digest is stored only for a unit that
  was delivered and released.
- `replay_claims_stored` -- the client may claim only units the sender
  completed.

Run: `quint run blk.qnt --max-samples=3000 --max-steps=40`; verify:
`quint verify blk.qnt --max-steps 12`.

## 4. The per-peer ladder: peer.qnt

The node's memory hierarchy, standalone. Two abstract peers over one
pool of 7 units and an abstract "other" load; grants are tagged lat or
blk. A peer's floor is 2 units, as a JOINT reserve: the free pool must
always cover the sum of the peers' shortfalls, so nobody else's grant
and no other load can take a floor away (a per-peer reading would let
both peers be promised the same unit). The ceiling is 4. The watermark
thresholds are unit counts standing in for the percentages: 5, 6 and
7 units for 70 / 85 / 95 percent of 7, and the level clears below 4
(50 percent); the "other" load is not stopped by the watermark level
(it stands for bulk admitted earlier that keeps flowing, which is what
the ladder exists for). `init` is deliberately not part of `step`, so
a trace never resets itself.

Actions: `init`, `peer_grant`, `peer_release`, `other_step`, `shed`,
`step`.

Invariants (all must hold; the spec's full list, in its order):

- `ceiling_respected` -- a peer never holds more than its ceiling.
- `floor_reserved` -- every peer can still reach its floor: no grant,
  and no other load, ever took it away.
- `pool_bounded` -- the pool is never over-issued, and the other load
  never goes negative.
- `shed_only_blk` -- latency grants leave only through a release: a
  shed never removes one.
- `blk_grants_conserved` -- bulk grants leave through a release or
  through a shed.
- `watermark_hysteresis` -- once engaged, the level stays engaged
  until the pool drains below the resume threshold, and the latch
  clears only there.
- `level_matches_fill` -- the level is never below what a rising fill
  demands.

Run: `quint run peer.qnt --max-samples=3000 --max-steps=40`; verify:
`quint verify peer.qnt --max-steps 12`.

## 5. Model mutants

Model mutants run against the main spec, each breaking exactly the
invariant that guards it: a stream send that charges no bytes
(`bytes_match_frames`), a stream send without the byte guard
(`bytes_within_budget`), a refusal recorded as the answer
(`refused_not_answered`).

`smalls.qnt` mutants:

- `M8` (too-old check disabled: an expired seq arriving at the head
  processes again instead of erroring) -- exhaustive verify finds a
  counterexample (invariant 4); in simulation it can hold for long
  stretches because late-arrival shapes are rare without a resend
  action.
- `M9` (park skipped: an out-of-order arrival is dropped
  server-side) -- broke `outstanding_located` in simulation: the
  client's slot strands with the seq nowhere.
- Head-processes-out-of-order mutants -- broke
  `outstanding_located`; base-skips-gap -- broke
  `parked_within_window`; deadline-no-free -- broke slot
  conservation (all in simulation).

Model mutants run against `blk.qnt` (seed 3, 3000 samples):

- `b1_stale_write` (sender writes from `ever_granted` instead of
  `held`) -- no violation: vacuous without loss. A released unit's
  fragments were all sent already, so the not-already-sent guard
  blocks every stale write; `frags_within_grant` has no teeth until
  repair re-sends exist.
- `b2_never_granted` (sender writes from any unit) -- broke
  `sent_within_grant` and `frags_within_grant`.
- `b3_incomplete_delivery` (deliver without the complete check) --
  broke `delivered_unit_complete`.
- `b4_release_undelivered` (release without the delivered guard) --
  broke `released_implies_delivered` and `frontier_balance`.
- `b5_skip_delivery` (delivers any complete undelivered unit, not
  just the next one) -- broke `units_delivered_in_order` and
  `delivered_unit_complete`.
- `b6_cap_ignored` (re-grant one unit past the cap) -- broke
  `granted_within_cap`.
- `b7_overlap` (re-grant reaches back over released units) -- broke
  `slot_rule_units`.
- `b8_credit_on_arrival` (the arriving fragment that completes its
  unit also releases it, before delivery) -- broke
  `released_implies_delivered` and `frontier_balance`: the unit is
  released one delivery before it was delivered.
- `b9_frontier_overclaim` (a re-grant GRANT carries `released + 1`
  and frees that unit) -- broke `frontier_balance` (and, downstream,
  `frags_within_grant` and `repairable_within_retention`): the
  sender's known frontier passes the client's own released prefix.
  Added with the CREDIT deletion; the folded frontier is explicit
  state on the GRANT, never inferred.

Loss and repair (seed 3, 3000 samples), each breaking exactly the
invariant that guards it:

- `l1_arrive_lost` (a lost fragment is able to arrive) -- broke
  `lost_within_sent`.
- `l2_resend_keeps_lost` (a re-send does not remove the fragment
  from the lost set) -- broke `resent_within_sent`.
- `l3_arrive_keeps_repair` (an arrived fragment is not removed from
  the asked-for set) -- broke `repairs_within_missing`.
- `l4_lose_keeps_resent` (a re-sent fragment lost again stays in the
  re-sent set) -- broke `resent_within_sent`.

Replay resume (seed 3, 3000 samples), each breaking exactly the
invariant that guards it:

- `r1_replay_ignores_resume` (a replay re-sends everything the
  original stream sent, ignoring the resume point) -- broke
  `replay_never_repeats`.
- `r2_claim_unchecked` (a replay without the check that every claimed
  unit has a stored digest) -- broke `replay_claims_stored`.
- `r3_digest_early` (the digest of a unit is stored one release too
  early) -- broke `digests_within_released`.

`peer.qnt` (seed 3, 3000 samples):

- `p1_ceiling` (grant without the ceiling guard) -- broke
  `ceiling_respected`.
- `p2_floor` (grant without the joint-reserve guard) -- broke
  `floor_reserved`.
- `p3_shed_lat` (shed takes latency grants instead of bulk) -- broke
  `shed_only_blk`.
- `p4_early_resume` (level clears below PAUSE_AT instead of
  `RESUME_BELOW`) -- broke `watermark_hysteresis`.

`hello.qnt` (seed 3, 3000 samples):

- `h1_cache_ignored` (every HELLO deliver allocates a fresh id,
  cache never consulted) -- broke `alloc_accounted`: the counter
  grows past the filled cache slots on the first retry.
- `h2_nonce_reuse` (the post-wrap HELLO may re-offer an already
  used nonce) -- broke `epochs_never_repeat`: the resurrected
  session's ACK is a second establishment under an old id.
- `h3_mint_before_ack` (submit without the Established guard) --
  broke `minted_only_established`.

`models/snode/diskstore.qnt` (seed 42, 3000 samples):

- `m1_flush_noop` (flush records ghost intent but never advances
  the watermark) -- broke `flushed_present`: a crash loses
  ghost-durable records.
- `m2_index_without_record` (put flips the index without appending
  to disk) -- broke `no_wrong_data` and `tails_honest`.
- `m3_recover_oldest` (recovery keeps the oldest survivor per id)
  -- broke `newest_wins` and `flushed_present`.

Simulation gate, per spec, seeds 3, 11 and 37 (`--max-samples=3000
--max-steps=40`): `No violation found` at every seed, every spec.

## 6. Validation

`bash validate.sh` runs:

1. `quint typecheck` of each spec (subsumes parse), the four specs
   in parallel (each `quint` call is a fresh node process; sequential
   was ~6 s of process-start overhead)
2. `quint run` of all four specs (no invariant violations)
3. `cargo test` (the Rust suite is green)

The Rust simulator (`quint run`, step 2) is the automated fallback; for
a real sample use `quint run --max-samples=3000 --max-steps=40`.

The formal Apalache check (`quint verify`) is NOT part of
`validate.sh` -- it runs by hand when the model changes:
`quint verify --max-steps 12`. The results on this box:

- the main spec (12 invariants, 7 actions besides `init` and `step`): depth 12, `NoError` in about 74 s;
- `smalls.qnt` (shrunk verify variant `smalls_shrunk.qnt`,
  WINDOW=2): exhaustive, `No violation found` in about 48 min
  historically; the M8 mutant breaks invariant 4 exhaustively.
  Re-running after the advertised-cap update (2026-12-12):
  shrunk exhaustive launched in the background, result pending
  at the time of writing;
- `hello.qnt`: exhaustive, `No violation found` in about 23 s
  (2026-12-12, default depth -- the state space is small);
- `blk.qnt`: depth 12, `NoError` in about 224 s (2026-12-12, after
  the frontier rework: `server_released` set only by GRANT-carried
  frontiers, `credits_balance` restated as `frontier_balance`; the
  over-claim mutant `b9_frontier_overclaim` breaks it in simulation);
- `peer.qnt`: depth 12, `NoError`, about 3 h 40 min of wall time when
  run alone in the background (the first attempts at depth 12 and
  depth 10 were stopped by a 540 s cap, which is why it is run that
  way).

Run it in the background and keep working; it is not part of
`validate.sh`. The working files are left in `_apalache-out/` (a few
MB), which can be deleted afterwards.

## 7. Relation to the implementation

The model is the spec for the crate's pure state machine
(`shinkansen/src/transport/` for blk/peer, the session gate in
`shinkansen/src/client/session/mod.rs` + `rpc/dispatch.rs` for
smalls, the HELLO allocation/handshake and the advertised-cap
formula in `session/mod.rs` for hello, `snode/src/disk_fs.rs` for
diskstore), and `validate.sh` runs both. Fragmented streamed
requests assemble BELOW the modelled gate (a completed request
arrives whole), mint-after-charge is client discipline the model
assumes (its `next_seq` only advances on a successful submit),
and the Rust sim tests (`tests/window.rs`) pin those two seams
plus wire-level behavior the models abstract away.

The slot rule invariant in the spec and the grant guard in
`shinkansen/src/transport/slots.rs` are the same check, in two
places; keep them in sync.

## 8. Writing Quint for Apalache

- Ranges have constant bounds with a filter: Apalache's translation
  rejects a range whose bounds are variables or expressions.
- `init` is deliberately not part of `step`, so a trace never resets
  itself (both the streaming and the peer specs).
- Constants are shrunk for the state space (4 units of 2 fragments,
  a grant of at most 2 units, 8 bytes a unit).
- The main spec keeps its invariants tight against the crate's
  state machine; when the spec grows, keep the check cheap (verify
  time grows with depth and the number of invariants).
- `peer.qnt` is slow: a first attempt is stopped by a 540 s cap at
  depth 12, so `quint verify` is run in the background and kept
  working, not joined.

## 9. The disk store: models/snode/diskstore.qnt

`snode/src/disk_fs.rs` is modelled at record granularity: append
to the open segment, commit blocks, group-commit flush (watermark
plus a ghost durable set), crash + scan recovery. Invariants
D1-D7 in the spec mirror the store's documented model (I1-I5 in
its module doc): no wrong data (index subseteq disk), newest
wins per id, one winner per id, flushed records survive crashes
and are not shadowed below, live accounting equals the index,
tails honest.

Crash abstraction: a crash loses ALL unflushed records (worst
case). The store may keep any subset (per-record CRCs decide at
scan); every invariant is monotone in that choice -- flushed
records survive in both models, and the index is always the
newest survivor. Records are atomic (present or absent); torn
records are absent, matching CRC rejection in the scan.

Validation: simulation seeds 42/7/1234/99999/2024 (3000 samples)
clean; mutants m1-m3 in section 5 distinguish in simulation.
Exhaustive verify: shrunk variant (SEG_CAP=2, two ids,
seq <= 6) clean at depth 10 (`[ok] No violation found`, ~9 min
on this box); depth 12 exceeds a 10 min budget.

## 10. HELLO assignment and the advertised cap: hello.qnt

Two client peers against one server allocator (sequential-ids.md,
protocol.md section 5, design.md N24), modelled at the assignment
level: per-peer handshake state (Unassigned / HelloSent /
Established), a fresh nonce per episode (single-use ever -- reuse
would resurrect the old session at seq 0 against its retained
window), the server's (peer, nonce) cache, and the allocator
counter. Version-rejected HELLOs allocate nothing. Minting the
last seq of a session wraps the client back to Unassigned; the
re-HELLO takes a fresh nonce and a fresh session while old-session
requests complete normally. The advertised cap is the
dynamic-threshold formula over live occupancy (outstanding +
retained), folded into the actions that change occupancy -- the
implementation recomputes it once per poll, and the multi-peer
fairness content (hello.qnt) is what smalls.qnt's single-session
degeneracy cannot show.

Actions: `init`, `hello_send`, `hello_deliver`, `ack_deliver`,
`ack_drop`, `submit`, `complete`, `prune`, `step`.

Invariants (all must hold; the spec's full list, in its order):

- `alloc_accounted` -- ids are spent only into cache slots:
  `next_id == 1 + filled slots` (a reject that allocated, or a
  retry that allocated twice, breaks this).
- `alloc_unique` -- no two cache slots hold the same id; every
  assigned id is in `[1, next_id)` (never 0, never reused).
- `minted_only_established` -- nothing was ever minted outside an
  established session (history counter; the submit guard is what
  keeps it at zero -- mutant h3).
- `epochs_never_repeat` -- each delivered ACK installed exactly
  one new session into the peer's history (wrap cannot resurrect
  an old id -- mutant h2).
- `session_was_established` -- the current session (when
  established) came through an ACK.
- `advertised_bounded` -- the cap never exceeds the ceiling.
- `advertised_floor` -- every peer's cap reaches at least
  `min(ceiling, occupied + allowance)`: contention can shrink
  the free share to nothing but never eats the floor.
- `outstanding_within_advertised` -- client discipline: no peer
  holds more than its advertised cap.

Run: `quint run hello.qnt --max-samples=3000 --max-steps=40`;
verify: `quint verify hello.qnt` (clean in about 23 s,
2026-12-12). Mutants h1-h3 in section 5 distinguish in
simulation.
