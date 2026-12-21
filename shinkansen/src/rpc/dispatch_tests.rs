use super::*;

#[test]
fn dedup_records_first_reply() {
    let mut dedup = DedupTable::new();
    let first = dedup.record_or_replay(1, 1, Reply::ok(b"hello".to_vec()), 60_000);
    assert_eq!(first, Reply::ok(b"hello".to_vec()));
    let replay = dedup.stored(1, 1);
    assert!(
        matches!(replay, Some(StoredReply::Single(ref r)) if *r == Reply::ok(b"hello".to_vec())),
        "expected the stored single reply"
    );
    assert_eq!(dedup.len(), 1);
}

#[test]
fn a_streamed_reply_records_no_payload() {
    let mut dedup = DedupTable::new();
    // record_stream takes no messages: by construction there is
    // nothing to hash -- the path has no digest function left, and
    // the Streamed variant is field-less, so it cannot hold bodies.
    dedup.record_stream(1, 1, 0);
    let stored = dedup.stored(1, 1).expect("recorded");
    assert!(
        matches!(stored, StoredReply::Streamed),
        "a streamed reply stores the executed-id marker only"
    );
    assert_eq!(dedup.len(), 1, "one entry per streamed request id");
    assert_eq!(
        dedup.held_bytes(),
        0,
        "a Streamed entry accounts for zero stored bytes"
    );
}

#[test]
fn a_duplicate_streamed_request_gets_the_table_answer() {
    let mut dedup = DedupTable::new();
    dedup.record_stream(1, 1, 0);
    // A re-send that reaches record_or_replay is answered from the
    // table (pinned behaviour: the small-RPC re-entry point never
    // replays a stream); peek_single never serves one either.
    let answer = dedup.record_or_replay(1, 1, Reply::ok(b"x".to_vec()), 60_000);
    assert_eq!(
        answer,
        Reply::err(CODE_UNKNOWN_OP, "stream replay mismatch"),
        "a duplicate streamed request id is answered, not re-run"
    );
    assert!(dedup.peek_single(1, 1).is_none());
    assert_eq!(dedup.len(), 1, "the duplicate stored nothing new");
}

// The base advances WITHOUT pruning: the entry it passes stays retained
// below it, until the entry's own retention bound (the request's deadline
// + the skew grace) or a per-peer budget drops it. A re-send below the
// base inside that bound is Unretained-at-worst (never TooOld); past the
// bound it is dead and TooOld stays. The gate's other decisions are
// unchanged.
#[test]
fn base_advance_retains_entries_behind_it() {
    let mut dedup = DedupTable::new();
    dedup.set_window(2);
    // Session 0, seqs 0, 1, 2 admitted and recorded in order; the
    // first expires before the others (its deadline is earlier).
    for (seq, body, deadline) in [
        (0u64, b"a".to_vec(), 60_000u64),
        (1, b"b".to_vec(), 120_000),
        (2, b"c".to_vec(), 120_000),
    ] {
        dedup.admit(1, seq);
        dedup.record_or_replay(1, seq, Reply::ok(body), deadline);
    }
    assert_eq!(dedup.advance_window(1, 0), 1);
    assert_eq!(dedup.advance_window(1, 0), 1);
    assert_eq!(dedup.advance_window(1, 0), 1);
    assert_eq!(dedup.window_base(1, 0), 3);
    // Seq 0 is below the base and STILL retained (the window no
    // longer bounds retention; the deadline bound does).
    assert!(dedup.stored(1, 0).is_some(), "below-base entries are retained");
    assert!(dedup.stored(1, 2).is_some());
    // Arrival decisions at the new base (3, window 2): a re-send
    // of seq 0 inside its deadline finds its entry still held and
    // processes (the caller replays it); past the bound the
    // request is dead and TooOld stays.
    assert_eq!(dedup.window_decide(1, 0, 60_000, 0), WindowGate::Process);
    assert_eq!(dedup.window_decide(1, 0, 60_000, 61_000), WindowGate::TooOld);
    assert_eq!(dedup.window_decide(1, 0, 0, 0), WindowGate::Process);
    assert_eq!(dedup.window_decide(1, 3, 0, 0), WindowGate::Process);
    assert_eq!(dedup.window_decide(1, 4, 0, 0), WindowGate::Park);
    assert_eq!(dedup.window_decide(1, 5, 0, 0), WindowGate::TooFar);
    // Unretained: below the base, inside the deadline, and NO
    // entry held (a budget let it go, or it was forgotten).
    dedup.forget(1, 2);
    assert_eq!(dedup.window_decide(1, 2, 60_000, 0), WindowGate::Unretained);
    // The deadline prune drops only the expired BELOW-base front:
    // seq 0's bound is 60_000 + 1_000 (the skew grace).
    dedup.prune_expired(60_999);
    assert!(dedup.stored(1, 0).is_some(), "nothing prunes before the bound");
    dedup.prune_expired(61_000);
    assert!(dedup.stored(1, 0).is_none(), "the expired front is pruned at its bound");
    assert!(dedup.stored(1, 1).is_some(), "the younger entries stay");
}

// The deadline prune walks the below-base front oldest-first and stops
// at the first unexpired or in-span slot: entries at or above the base
// are never pruned (the base's ordering role must not break). Bounds
// are deadline + the skew grace (OUTBOX_DEADLINE_GRACE_MS).
#[test]
fn deadline_prune_drops_expired_below_base_entries_oldest_first() {
    let mut dedup = DedupTable::new();
    // Bounds out of seq order: seq 0 expires first.
    dedup.record_or_replay(1, 0, Reply::ok(b"a".to_vec()), 99); // keep 1_099
    dedup.record_or_replay(1, 1, Reply::ok(b"b".to_vec()), 199); // keep 1_199
    dedup.record_or_replay(1, 2, Reply::ok(b"c".to_vec()), 10_000); // keep 11_000
    for seq in 0..3u64 {
        dedup.admit(1, seq);
        assert_eq!(dedup.advance_window(1, 0), 1);
    }
    assert_eq!(dedup.window_base(1, 0), 3);
    // An in-span seq whose bound has ALREADY passed: it must
    // survive every prune (the base sits at it).
    dedup.record_or_replay(1, 3, Reply::ok(b"d".to_vec()), 1); // keep 1_001
    dedup.admit(1, 3);
    dedup.prune_expired(1_098);
    assert!(dedup.stored(1, 0).is_some(), "nothing prunes before the bound");
    dedup.prune_expired(1_099);
    assert!(dedup.stored(1, 0).is_none(), "the oldest expired entry goes first");
    assert!(dedup.stored(1, 1).is_some(), "the younger bound holds");
    assert!(dedup.stored(1, 3).is_some(), "in-span entries never prune");
    dedup.prune_expired(1_199);
    assert!(dedup.stored(1, 1).is_none());
    assert!(dedup.stored(1, 2).is_some());
    assert!(dedup.stored(1, 3).is_some(), "in-span entries never prune");
    assert_eq!(dedup.len(), 2);
    assert_eq!(dedup.held_bytes(), single_bytes(&Reply::ok(b"c".to_vec())) + single_bytes(&Reply::ok(b"d".to_vec())));
}

// The per-peer ENTRY budget evicts the OLDEST below-base entries first,
// and never an entry at or above the base (the window's live span is
// budget-exempt).
#[test]
fn budget_evicts_the_oldest_below_base_entries_first() {
    let mut dedup = DedupTable::new();
    dedup.set_budgets(3, 0); // entry cap 3, bytes unlimited
    for seq in 0..6u64 {
        dedup.admit(1, seq);
        dedup.record_or_replay(1, seq, Reply::ok(vec![seq as u8]), 60_000);
        dedup.advance_window(1, 0);
    }
    assert_eq!(dedup.window_base(1, 0), 6);
    assert_eq!(dedup.len(), 3, "the cap holds");
    assert!(dedup.stored(1, 0).is_none());
    assert!(dedup.stored(1, 1).is_none());
    assert!(dedup.stored(1, 2).is_none());
    assert!(dedup.stored(1, 3).is_some());
    assert!(dedup.stored(1, 4).is_some());
    assert!(dedup.stored(1, 5).is_some());
    assert_eq!(dedup.occupied_for(1), 3, "per-peer occupancy tracks the evictions");
    // An idempotent re-run re-stores the entry below the base --
    // and the budget still governs that re-store: the cap
    // immediately evicts it again (the table keeps its newest
    // `cap` entries, the re-run burns nothing but the work).
    let again = dedup.record_idempotent(1, 2, Reply::ok(b"again".to_vec()), 60_000);
    assert_eq!(again, Reply::ok(b"again".to_vec()));
    assert_eq!(dedup.len(), 3, "the cap holds a re-store too");
    assert!(dedup.stored(1, 2).is_none());
}

// A re-store of a PRUNED seq lands BELOW the retained span: the deque
// grows downward (tombstone fill, the entry at the new front) and the
// seq addressing holds.
#[test]
fn re_store_below_the_span_grows_the_deque_downward() {
    let mut dedup = DedupTable::new();
    dedup.set_budgets(0, 0); // unlimited: only the deadline prune acts
    dedup.record_or_replay(1, 0, Reply::ok(b"a".to_vec()), 99); // keep 1_099
    dedup.record_or_replay(1, 1, Reply::ok(b"b".to_vec()), 0);
    dedup.record_or_replay(1, 2, Reply::ok(b"c".to_vec()), 0);
    for seq in 0..3u64 {
        dedup.admit(1, seq);
        dedup.advance_window(1, 0);
    }
    dedup.prune_expired(2_000);
    assert!(dedup.stored(1, 0).is_none(), "seq 0 pruned at its bound");
    assert_eq!(dedup.len(), 2);
    // An idempotent re-run of the pruned seq 0: the entry is
    // re-stored below the span (tail_seq was 1).
    let _ = dedup.record_idempotent(1, 0, Reply::ok(b"again".to_vec()), 60_000);
    assert_eq!(dedup.len(), 3);
    assert!(
        matches!(dedup.stored(1, 0), Some(StoredReply::Single(ref r)) if *r == Reply::ok(b"again".to_vec())),
        "the re-run's reply is the stored one"
    );
    assert!(dedup.stored(1, 1).is_some(), "seq addressing holds after the downward growth");
    assert!(dedup.stored(1, 2).is_some());
    assert_eq!(dedup.window_decide(1, 0, 60_000, 0), WindowGate::Process);
}

// Out-of-order removal (`forget`) leaves the EMPTY tombstone:
// the deque's seq addressing holds, the counters move only for
// live entries, and the prune drops tombstones at the front for
// free.
#[test]
fn forget_tombstones_out_of_order_and_counts_honestly() {
    let mut dedup = DedupTable::new();
    for seq in 0..3u64 {
        dedup.record_or_replay(1, seq, Reply::ok(vec![seq as u8]), 0);
        dedup.admit(1, seq);
        dedup.advance_window(1, 0);
    }
    assert_eq!(dedup.len(), 3);
    // Forget the MIDDLE seq: a tombstone, counters drop by one,
    // the neighbours keep their replies.
    dedup.forget(1, 1);
    assert_eq!(dedup.len(), 2);
    assert!(dedup.stored(1, 1).is_none());
    assert!(dedup.stored(1, 0).is_some());
    assert!(dedup.stored(1, 2).is_some());
    // A forget of an empty slot moves nothing.
    dedup.forget(1, 1);
    assert_eq!(dedup.len(), 2);
    // A re-run of the forgotten id re-stores through the
    // tombstone: one live entry again.
    let _ = dedup.record_idempotent(1, 1, Reply::ok(b"x".to_vec()), 0);
    assert_eq!(dedup.len(), 3);
    assert!(dedup.stored(1, 1).is_some());
    // The prune sweeps the front tombstones away for free (the
    // deadline-less entries stay: their bound is u64::MAX).
    dedup.forget(1, 0);
    dedup.forget(1, 1);
    dedup.forget(1, 2);
    assert_eq!(dedup.len(), 0);
    assert_eq!(dedup.held_bytes(), 0);
    assert_eq!(dedup.occupied_for(1), 0);
    dedup.prune_expired(1);
    assert!(dedup.stored(1, 2).is_none(), "tombstones are gone, nothing resurrects");
}

// Shrinking the window re-rings only the ADMIT bits: the retained
// entries are keyed by seq (the deque), so a shrink evicts NOTHING and
// the table-wide counters must match the windows' live slots.
#[test]
fn set_window_shrink_keeps_counters_consistent() {
    let mut dedup = DedupTable::new();
    dedup.set_window(8);
    for seq in 0..14u64 {
        dedup.admit(1, seq);
        dedup.record_or_replay(1, seq, Reply::ok(vec![seq as u8]), 0);
        assert_eq!(dedup.advance_window(1, 0), 1);
    }
    assert_eq!(dedup.window_base(1, 0), 14);
    assert_eq!(dedup.total_entries, 14, "every entry is retained below the base");
    dedup.set_window(2);
    let sum: usize = dedup
        .sessions
        .values()
        .map(|w| w.slots.iter().filter(|e| matches!(e, DedupEntry::Live { .. })).count())
        .sum();
    assert_eq!(
        dedup.total_entries, sum,
        "table total must match the windows' live slots after shrink"
    );
    assert_eq!(dedup.total_entries, 14, "the shrink evicted nothing");
    assert!(dedup.stored(1, 12).is_some());
    assert!(dedup.stored(1, 13).is_some());
    assert!(dedup.stored(1, 0).is_some(), "the below-base entries survive a shrink");
    assert_eq!(dedup.held_bytes(), (0..14usize).map(|s| single_bytes(&Reply::ok(vec![s as u8]))).sum());
}

// The same id from two peers is two requests, not a replay.
#[test]
fn dedup_keys_by_peer_and_id() {
    let mut dedup = DedupTable::new();
    let a = dedup.record_or_replay(1, 1, Reply::ok(b"A".to_vec()), 60_000);
    let b = dedup.record_or_replay(2, 1, Reply::ok(b"B".to_vec()), 60_000);
    assert_eq!(a, Reply::ok(b"A".to_vec()));
    assert_eq!(b, Reply::ok(b"B".to_vec()), "peer B's fresh id 1 must not replay peer A's reply");
    assert_eq!(dedup.len(), 2);
    assert!(
        matches!(dedup.stored(2, 1), Some(StoredReply::Single(ref r)) if *r == Reply::ok(b"B".to_vec())),
        "peer B's stored reply must be its own"
    );
}

#[test]
fn in_flight_expires_and_is_retained() {
    let mut table = InFlightTable::new();
    table.insert(InFlight {
        flags: 0,
        request_id: 1,
        packet_number: 1,
        op: Op::Small(0x01),
        deadline_ms: 100,
        payload: bytes::Bytes::from_static(&[1, 2, 3]),
        message_seq: 1,
        tenant: 0,
        epoch: 0,
        sent_ms: 0,
        original_sent_ms: 0,
        sent_us: 0,
        original_sent_us: 0,
        retransmitted: false,
        asm_bitmap: None,
        asm_prev_bitmap: None,
        asm_probes: 0,
        asm_bitmap_ms: 0,
        asm_repeat_ms: 0,
        asm_repeat_shift: 0,
    });
    let expired = table.expired(100);
    assert_eq!(expired.iter().map(|e| e.request_id).collect::<Vec<_>>(), vec![1]);
    assert_eq!(table.len(), 0);
}

#[test]
fn in_flight_orders_expiry_by_deadline() {
    let mut table = InFlightTable::new();
    for (id, deadline) in [(1u64, 300u64), (2, 100), (3, 200)] {
        table.insert(InFlight {
            request_id: id,
            flags: 0,
            packet_number: id,
            op: Op::Small(0x01),
            deadline_ms: deadline,
            payload: bytes::Bytes::new(),
            message_seq: 1,
            tenant: 0,
            epoch: 0,
            sent_ms: 0,
            original_sent_ms: 0,
            sent_us: 0,
            original_sent_us: 0,
            retransmitted: false,
            asm_bitmap: None,
            asm_prev_bitmap: None,
            asm_probes: 0,
            asm_bitmap_ms: 0,
            asm_repeat_ms: 0,
            asm_repeat_shift: 0,
        });
    }
    assert_eq!(
        table.expired(150).iter().map(|e| e.request_id).collect::<Vec<_>>(),
        vec![2]
    );
    assert_eq!(
        table.expired(250).iter().map(|e| e.request_id).collect::<Vec<_>>(),
        vec![3]
    );
    assert_eq!(
        table.expired(300).iter().map(|e| e.request_id).collect::<Vec<_>>(),
        vec![1]
    );
}

#[test]
fn in_flight_none_deadline_never_expires() {
    let mut table = InFlightTable::new();
    table.insert(InFlight {
        request_id: 7,
        flags: 0,
        packet_number: 1,
        op: Op::Small(0x01),
        deadline_ms: 0,
        payload: bytes::Bytes::new(),
        message_seq: 1,
        tenant: 0,
        epoch: 0,
        sent_ms: 0,
        original_sent_ms: 0,
        sent_us: 0,
        original_sent_us: 0,
        retransmitted: false,
        asm_bitmap: None,
        asm_prev_bitmap: None,
        asm_probes: 0,
        asm_bitmap_ms: 0,
        asm_repeat_ms: 0,
        asm_repeat_shift: 0,
    });
    assert!(table.expired(1_000_000).is_empty());
    assert_eq!(table.get(7).map(|e| e.request_id), Some(7));
}

#[test]
fn reply_wire_fields_by_variant() {
    assert_eq!(Reply::ok(b"x".to_vec()).status(), STATUS_OK);
    assert_eq!(Reply::chunk(b"x".to_vec()).status(), STATUS_OK);
    assert_eq!(Reply::err(7, "no").status(), STATUS_ERROR);
    assert_eq!(Reply::chunk_err(7, "no").status(), STATUS_ERROR);
    assert_eq!(Reply::err(7, "no").code(), 7);
    assert_eq!(Reply::chunk_err(9, "no").code(), 9);
    assert_eq!(Reply::chunk(b"body".to_vec()).body(), b"body".to_vec());
    assert_eq!(Reply::chunk_err(1, "body").body(), b"body".to_vec());
}

#[test]
fn status_code_try_from_round_trip() {
    let all = [
        StatusCode::Ok,
        StatusCode::Decode,
        StatusCode::Handler,
        StatusCode::Overloaded,
        StatusCode::ResourceExhausted,
        StatusCode::TooLarge,
        StatusCode::RepairUnavailable,
        StatusCode::Expired,
        StatusCode::IdAhead,
        StatusCode::NotFound,
        StatusCode::EmptyStream,
        StatusCode::UnknownOp,
    ];
    for code in all {
        assert_eq!(StatusCode::try_from(code.as_u16()), Ok(code));
    }
    assert_eq!(StatusCode::try_from(0x1234), Err(0x1234));
}

#[test]
fn r29_huge_gap_seq_does_not_pad_unbounded() {
    let mut t = DedupTable::new();
    let peer = 42u64;
    let s = 1u64;
    let id0 = s << 32;
    let id_huge = (s << 32) | 0x7fff_ffff;
    t.record_or_replay(peer, id0, Reply::ok(b"a".to_vec()), 100);
    t.record_or_replay(peer, id_huge, Reply::ok(b"b".to_vec()), 100);
    assert_eq!(t.occupied(), 1);
}

#[test]
fn r34_prune_reclaims_empty_windows_and_caps_sessions_per_peer() {
    let mut t = DedupTable::new();
    let peer = 7u64;
    for s in 0..(DEDUP_MAX_SESSIONS_PER_PEER as u64 + 10) {
        let rid = s << 32;
        t.admit(peer, rid);
        t.record_or_replay(peer, rid, Reply::ok(b"x".to_vec()), 10);
        t.advance_window(peer, s as u32);
    }
    assert!(
        t.sessions.len() <= DEDUP_MAX_SESSIONS_PER_PEER,
        "sessions per peer exceeded cap: {}",
        t.sessions.len()
    );
    // Advance past deadline+grace to prune entries; window stays
    // until idle TTL when `base > 0`, then is reclaimed.
    let pruned_at = 10 + OUTBOX_DEADLINE_GRACE_MS + 1;
    t.prune_expired(pruned_at);
    t.prune_expired(pruned_at + EMPTY_WINDOW_IDLE_MS);
    assert_eq!(t.sessions.len(), 0, "empty windows must be reclaimed");
}

#[test]
fn prune_keeps_in_flight_window_with_unset_last_active_ms() {
    let mut t = DedupTable::new();
    let peer = 1u64;
    let session = 2u32;
    // Admit and advance seq 0..16 without recording replies yet (deferred
    // handlers): `slots` is empty, `admitted` is all false, `base == 16`,
    // and `last_active_ms` is still 0.
    for seq in 0u32..16 {
        let rid = ((session as u64) << 32) | seq as u64;
        t.admit(peer, rid);
        assert_eq!(t.advance_window(peer, session), 1);
    }
    assert_eq!(t.window_base(peer, session), 16);

    // Even when `now_ms >= EMPTY_WINDOW_IDLE_MS`, the live window must NOT
    // be reclaimed and reset to base 0.
    let now_ms = EMPTY_WINDOW_IDLE_MS + 1_000;
    t.prune_expired(now_ms);
    assert_eq!(t.window_base(peer, session), 16);
    assert_eq!(
        t.window_decide(peer, ((session as u64) << 32) | 16, 0, now_ms),
        WindowGate::Process
    );
}

#[test]
fn dedup_admit_does_not_alias_and_mark_repairing_caps_at_4096() {
    let mut t = DedupTable::new();
    let peer = 99u64;
    let session = 3u32;
    let base_rid = u64::from(session) << 32;
    assert!(t.admit(peer, base_rid));
    let len = t.slots_len() as u64;
    // Clear admitted bit at base by inspecting after admitting base + len.
    let mut t2 = DedupTable::new();
    let ahead_rid = (u64::from(session) << 32) | len;
    assert!(t2.admit(peer, ahead_rid));
    assert_eq!(
        t2.advance_window(peer, session),
        0,
        "admitting seq == base + len must not alias win.admitted[base % len]"
    );

    // mark_repairing caps repairing.len() at 4096.
    for seq in 0u32..4200 {
        let rid = (u64::from(session) << 32) | u64::from(seq);
        t.mark_repairing(peer, rid, 0, 100);
    }
    assert_eq!(t.repairing.len(), 4096);
}

#[test]
fn dedup_seen_does_not_alias_at_ring_edge() {
    let mut t = DedupTable::new();
    let peer = 7u64;
    let session = 5u32;
    let base_rid = u64::from(session) << 32;
    assert!(t.admit(peer, base_rid));
    assert!(t.seen(peer, base_rid));

    let ring_len = t.slots_len() as u64;
    let edge_rid = (u64::from(session) << 32) | ring_len;
    assert!(
        !t.seen(peer, edge_rid),
        "seen() must return false at exact boundary seq == base + admitted.len()"
    );
}
