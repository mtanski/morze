# The models

Declarative Quint specifications for the transport engine and disk
store.

Why model first: simulation catches protocol bugs before Rust code is
written (such as an uncharged first stream send or a refusal issued
for an already-answered request). Rule: change the model first, check
it with `quint run`, mutants, and `quint verify`, then touch Rust.

| Spec | Concern |
| --- | --- |
| `models/shinkansen/smalls.qnt` | Latency class: sequential ids, dedup window, parking, slot conservation |
| `models/shinkansen/smalls_shrunk.qnt` | Shrunk verify variant of `smalls.qnt` (`WINDOW=2`, `SEQ_MAX=3`) |
| `models/shinkansen/blk.qnt` | Bulk class: unit-and-grant streaming, loss repair, replay resume |
| `models/shinkansen/peer.qnt` | Memory hierarchy: two peers sharing one pool with floors, ceilings, watermarks |
| `models/shinkansen/hello.qnt` | `HELLO` session assignment and dynamic-threshold advertised cap |
| `models/snode/diskstore.qnt` | On-disk segment store: append, group commit, crash recovery |

## 1. What is modelled and why

Each spec isolates one state machine:

- **Latency class** (`smalls.qnt`): sequential ids, contiguous-prefix
  base, out-of-order parking, too-old/too-far rejection, idempotent
  re-run, and client slot conservation.
- **Bulk class** (`blk.qnt`): receiver-issued grants, release via
  carried frontier, per-unit bitmap repair (a strict refinement of the
  wire's 16 KiB steps), and replay resume.
- **Memory hierarchy** (`peer.qnt`): shared pool, joint floor reserve,
  contested ceiling, watermark hysteresis, and bulk shedding.
- **Session handshake** (`hello.qnt`): monotonic session allocation,
  single-use nonces, wrap recovery, and multi-peer cap fairness.
- **Disk store** (`diskstore.qnt`): append-only records, commit
  blocks, flush watermark, and scan recovery after crash.

## 2. The latency class: smalls.qnt

Models one client session against the server's per-session dedup
window (sequential-ids.md): sequential ids, contiguous-prefix `base`,
out-of-order parking, explicit too-old/too-far errors, idempotent
re-run-and-replace, and deferred-mint slot conservation.

Scope notes:

- The implementation advances `base` on admit (not answer) and records
  admission refusals as answers (sequential-ids.md).
- Fragmented streamed requests assemble below this gate; `arrive`
  models a completed request.
- The advertised cap is degenerate for one session
  (`advertised_eq_window`). Multi-peer fairness is checked in
  `hello.qnt` (section 10).

Actions: `init`, `client_submit`, `client_mint_deferred`,
`client_resend_expired`, `client_expire`, `arrive`, `step`.

Key invariants:

- `slots_conserved` -- submitted == outstanding + deferred + finished.
- `slots_within_cap` -- outstanding never exceeds advertised cap.
- `advertised_eq_window`, `occupied_le_window`.
- `finished_below_next`, `outstanding_located`, `parked_within_window`.
- `base_is_contiguous`, `base_never_skips`, `base_lte_next`.
- `answers_in_range`.
- `deferred_disjoint`, `deferred_minted`, `deferred_accounted`,
  `deferred_needs_full`.
- `expired_not_outstanding`, `expired_were_submitted`,
  `no_zombie_answers`.

Run: `quint run smalls.qnt`. Exhaustive verify uses
`smalls_shrunk.qnt` because Apalache rejects dynamic ranges and folds.

## 3. The bulk class: blk.qnt

Models one stream between one sender (server) and one receiver
(client). The receiver grants units; the sender writes only granted
slots. Only a `GRANT`-carried `server_released` frontier returns a
slot to the sender.

Also covers loss/repair (reporting incomplete units, re-sending from
retention, repeated loss) and replay resume (re-sending only units
above a client's digest-backed resume point).

Constants are shrunk for tractable checking: 4 units of 2 fragments,
max grant 2 units (8 bytes/unit).

Actions: `init`, `open_blk_stream`, `send_frag`, `deliver_unit`,
`release_unit`, `regrant_units`, `finish_blk_stream`, `lose_frag`,
`repair_report`, `resend_frag`, `store_digest`, `replay_request`,
`step`.

Key invariants:

- `sent_within_grant`, `frags_within_grant`, `granted_within_cap`,
  `grant_bytes_match_units`, `slot_rule_units`.
- `units_delivered_in_order`, `delivered_unit_complete`,
  `released_implies_delivered`, `frontier_balance`.
- `arrived_within_sent`, `lost_within_sent`, `resent_within_sent`.
- `repairs_within_missing`, `repairable_within_retention`,
  `finished_leaves_no_repairs`.
- `replay_never_repeats`, `replay_within_sent`,
  `digests_within_released`, `replay_claims_stored`.

Run: `quint run blk.qnt --max-samples=3000 --max-steps=40`.
Verify: `quint verify blk.qnt --max-steps 12`.

## 4. The per-peer ladder: peer.qnt

Models two peers sharing a 7-unit pool alongside background "other"
load. Grants are tagged `lat` or `blk`.

- Floor (2 units) is a **joint reserve**: free pool must cover the sum
  of peers' shortfalls so no grant or other load can steal a floor.
- Ceiling is 4 units.
- Watermark thresholds stand in for 70 / 85 / 95 / 50 percent (5, 6,
  7, and `< 4` units).

Actions: `init`, `peer_grant`, `peer_release`, `other_step`, `shed`,
`step`.

Key invariants:

- `ceiling_respected`, `floor_reserved`, `pool_bounded`.
- `shed_only_blk`, `blk_grants_conserved`.
- `watermark_hysteresis`, `level_matches_fill`.

Run: `quint run peer.qnt --max-samples=3000 --max-steps=40`.
Verify: `quint verify peer.qnt --max-steps 12`.

## 5. Model mutants

Each mutant breaks one guard to verify the invariants have teeth:

| Spec | Mutant | Breaks |
| --- | --- | --- |
| `smalls.qnt` | `M8` (too-old check disabled) | invariant 4 (exhaustive verify) |
| `smalls.qnt` | `M9` (out-of-order park skipped) | `outstanding_located` |
| `blk.qnt` | `b2_never_granted` | `sent_within_grant`, `frags_within_grant` |
| `blk.qnt` | `b3_incomplete_delivery` | `delivered_unit_complete` |
| `blk.qnt` | `b4_release_undelivered` | `released_implies_delivered`, `frontier_balance` |
| `blk.qnt` | `b5_skip_delivery` | `units_delivered_in_order`, `delivered_unit_complete` |
| `blk.qnt` | `b6_cap_ignored` | `granted_within_cap` |
| `blk.qnt` | `b7_overlap` | `slot_rule_units` |
| `blk.qnt` | `b8_credit_on_arrival` | `released_implies_delivered`, `frontier_balance` |
| `blk.qnt` | `b9_frontier_overclaim` | `frontier_balance`, `frags_within_grant`, `repairable_within_retention` |
| `blk.qnt` | `l1_arrive_lost` | `lost_within_sent` |
| `blk.qnt` | `l2_resend_keeps_lost` | `resent_within_sent` |
| `blk.qnt` | `l3_arrive_keeps_repair` | `repairs_within_missing` |
| `blk.qnt` | `l4_lose_keeps_resent` | `resent_within_sent` |
| `blk.qnt` | `r1_replay_ignores_resume` | `replay_never_repeats` |
| `blk.qnt` | `r2_claim_unchecked` | `replay_claims_stored` |
| `blk.qnt` | `r3_digest_early` | `digests_within_released` |
| `peer.qnt` | `p1_ceiling` | `ceiling_respected` |
| `peer.qnt` | `p2_floor` | `floor_reserved` |
| `peer.qnt` | `p3_shed_lat` | `shed_only_blk` |
| `peer.qnt` | `p4_early_resume` | `watermark_hysteresis` |
| `hello.qnt` | `h1_cache_ignored` | `alloc_accounted` |
| `hello.qnt` | `h2_nonce_reuse` | `epochs_never_repeat` |
| `hello.qnt` | `h3_mint_before_ack` | `minted_only_established` |
| `diskstore.qnt` | `m1_flush_noop` | `flushed_present` |
| `diskstore.qnt` | `m2_index_without_record` | `no_wrong_data`, `tails_honest` |
| `diskstore.qnt` | `m3_recover_oldest` | `newest_wins`, `flushed_present` |

Note: `b1_stale_write` is vacuous without loss because every released
unit's fragments were already sent.

## 6. Validation

`bash validate.sh` runs:

1. `quint typecheck` on the specs in parallel.
2. `quint run` simulation across the specs (no invariant violations).
3. `cargo test` for the Rust suite.

Exhaustive Apalache checking (`quint verify --max-steps 12`) runs
manually when a model changes:

| Spec | Verify scope | Typical wall time |
| --- | --- | --- |
| `hello.qnt` | default depth | ~23 s |
| `blk.qnt` | `--max-steps 12` | ~4 min |
| `diskstore.qnt` (shrunk) | `--max-steps 10` | ~9 min |
| `smalls_shrunk.qnt` | exhaustive (`WINDOW=2`) | ~48 min |
| `peer.qnt` | `--max-steps 12` | ~3 h 40 min |

Apalache writes temporary output to `_apalache-out/`, which can be
deleted afterward.

## 7. Relation to the implementation

| Spec | Implementation |
| --- | --- |
| `blk.qnt` / `peer.qnt` | `shinkansen/src/transport/` (`slots.rs` mirrors the slot rule) |
| `smalls.qnt` | `shinkansen/src/client/session/mod.rs` and `rpc/dispatch.rs` |
| `hello.qnt` | `shinkansen/src/client/session/handshake.rs` and `session/mod.rs` |
| `diskstore.qnt` | `snode/src/disk_fs.rs` |

Fragmented-request assembly and mint-after-charge discipline sit below
the `smalls.qnt` gate and are tested in `shinkansen/tests/window.rs`.

## 8. Writing Quint for Apalache

- Use constant range bounds with a filter; Apalache rejects dynamic
  range bounds and folds.
- Keep `init` outside `step` so traces never reset mid-run.
- Shrink constants to keep state spaces tractable while preserving
  protocol semantics.
- Run slow `quint verify` jobs (such as `peer.qnt`) in the background.

## 9. The disk store: models/snode/diskstore.qnt

Models `snode/src/disk_fs.rs` at record granularity: append to open
segment, commit blocks, group-commit flush (watermark plus ghost
durable set), and crash/scan recovery.

Invariants check: no wrong data (index subset of disk), newest wins
per id, one winner per id, flushed records survive crashes, live
accounting equals index, and tails are honest.

Crash abstraction: crashes lose all unflushed records (worst case).
Real CRC scans may retain a subset; every invariant is monotone in
that choice. Records are atomic (torn records are absent).

Run: `quint run diskstore.qnt --max-samples=3000`.

## 10. HELLO assignment and the advertised cap: hello.qnt

Models two peers against one server session allocator
(sequential-ids.md,
protocol.md section 5, design.md N24): handshake
states (`Unassigned`, `HelloSent`, `Established`), single-use nonces,
the `(peer, nonce)` cache, wrap-triggered re-`HELLO`, and the
dynamic-threshold advertised cap over live occupancy.

Actions: `init`, `hello_send`, `hello_deliver`, `ack_deliver`,
`ack_drop`, `submit`, `complete`, `prune`, `step`.

Key invariants:

- `alloc_accounted` -- `next_id == 1 + filled cache slots`.
- `alloc_unique` -- assigned session ids are unique and in
  `[1, next_id)`.
- `minted_only_established` -- nothing is minted outside an
  established session.
- `epochs_never_repeat` -- wraps never resurrect an old session id.
- `session_was_established` -- active sessions came through an ACK.
- `advertised_bounded`, `advertised_floor`,
  `outstanding_within_advertised`.

Run: `quint run hello.qnt --max-samples=3000 --max-steps=40`.
Verify: `quint verify hello.qnt`.
