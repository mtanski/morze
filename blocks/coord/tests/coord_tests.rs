use std::collections::BTreeSet;

use morze_coord::{
    CoordError, EpochIdGen, HlcTimestamp, InMemoryJobStore, JobLeaseStore, JobRunner, JobState,
    MAX_EPOCH, MAX_NODE_ID, MAX_PHYSICAL_MS,
};

#[test]
fn hlc_pack_unpack_and_backward_clock_monotonicity() {
    let mut hlc = HlcTimestamp::new(1_000, 0).unwrap();
    let t1 = hlc.next(1_000).unwrap();
    assert_eq!(t1, HlcTimestamp { physical_ms: 1_000, logical: 1 });

    // Clock jumps backward; HLC must stay strictly monotonic.
    let t2 = hlc.next(900).unwrap();
    assert_eq!(t2, HlcTimestamp { physical_ms: 1_000, logical: 2 });
    assert!(t2 > t1);

    // Clock jumps forward; logical resets to 0.
    let t3 = hlc.next(1_050).unwrap();
    assert_eq!(t3, HlcTimestamp { physical_ms: 1_050, logical: 0 });
    assert!(t3 > t2);

    // Pack/unpack round-trip preserves ordering.
    let p1 = t1.pack_u64().unwrap();
    let p2 = t2.pack_u64().unwrap();
    let p3 = t3.pack_u64().unwrap();
    assert!(p1 < p2 && p2 < p3);
    assert_eq!(HlcTimestamp::unpack_u64(p3), t3);

    // Physical overflow rejected without mutating state.
    assert_eq!(
        hlc.next(MAX_PHYSICAL_MS + 1),
        Err(CoordError::PhysicalOverflow {
            physical_ms: MAX_PHYSICAL_MS + 1
        })
    );
    assert_eq!(hlc, t3);

    // Logical overflow rejected without mutating state.
    let mut full = HlcTimestamp::new(500, u16::MAX).unwrap();
    assert_eq!(
        full.next(500),
        Err(CoordError::LogicalOverflow { physical_ms: 500 })
    );
    assert_eq!(full.logical, u16::MAX);
}

#[test]
fn hlc_observe_merge_and_skew_rejection() {
    let mut hlc = HlcTimestamp::new(1_000, 3).unwrap();

    // Remote timestamp ahead beyond max_skew_ms is rejected without mutating.
    let too_far = HlcTimestamp::new(2_001, 0).unwrap();
    assert_eq!(
        hlc.observe(too_far, 1_000, 1_000),
        Err(CoordError::ExcessiveClockSkew {
            remote_ms: 2_001,
            local_ms: 1_000,
            max_skew_ms: 1_000,
        })
    );
    assert_eq!(hlc, HlcTimestamp { physical_ms: 1_000, logical: 3 });

    // Remote at exact skew boundary is accepted and merged strictly ahead.
    let remote = HlcTimestamp::new(1_500, 7).unwrap();
    let merged = hlc.observe(remote, 1_000, 500).unwrap();
    assert_eq!(merged, HlcTimestamp { physical_ms: 1_500, logical: 8 });
    assert!(merged > remote);

    // Same physical timestamp with backward local wall clock increments max logical.
    let peer = HlcTimestamp::new(1_500, 12).unwrap();
    let merged2 = hlc.observe(peer, 800, 1_000).unwrap();
    assert_eq!(merged2, HlcTimestamp { physical_ms: 1_500, logical: 13 });
    assert!(merged2 > merged && merged2 > peer);

    // Local wall time strictly ahead of both resets logical to 0.
    let merged3 = hlc.observe(peer, 2_000, 1_000).unwrap();
    assert_eq!(merged3, HlcTimestamp { physical_ms: 2_000, logical: 0 });
}

#[test]
fn epoch_id_gen_uniqueness_and_overflow() {
    let mut seen = BTreeSet::new();
    for node_id in [0u16, 1, MAX_NODE_ID] {
        for epoch in [0u32, 1, 7] {
            let mut gen = EpochIdGen::new(node_id, epoch).unwrap();
            let mut prev = None;
            for _ in 0..16 {
                let id = gen.next_id().unwrap();
                assert!(seen.insert(id), "collision detected for id={id}");
                if let Some(p) = prev {
                    assert!(id > p);
                }
                prev = Some(id);
                assert_eq!(EpochIdGen::unpack_id(id), (node_id, epoch, id as u32));
            }
        }
    }

    // Invalid bounds rejected.
    assert!(matches!(
        EpochIdGen::new(MAX_NODE_ID + 1, 0),
        Err(CoordError::InvalidNodeId { .. })
    ));
    assert!(matches!(
        EpochIdGen::new(0, MAX_EPOCH + 1),
        Err(CoordError::InvalidEpoch { .. })
    ));

    // Sequence exhaustion fails cleanly until epoch advances.
    let mut gen = EpochIdGen::with_start_seq(4, 10, u32::MAX - 1).unwrap();
    let a = gen.next_id().unwrap();
    let b = gen.next_id().unwrap();
    assert!(b > a);
    assert_eq!(
        gen.next_id(),
        Err(CoordError::SequenceOverflow {
            node_id: 4,
            epoch: 10,
        })
    );
    assert_eq!(
        gen.advance_epoch(10),
        Err(CoordError::EpochRegression {
            current: 10,
            requested: 10,
        })
    );
    gen.advance_epoch(11).unwrap();
    let c = gen.next_id().unwrap();
    assert!(c > b);
    assert_eq!(EpochIdGen::unpack_id(c), (4, 11, 0));
}

#[test]
fn job_runner_failover_resume_and_stale_epoch_fencing() {
    let mut store = InMemoryJobStore::new();
    store.create_pending(42, 100).unwrap();
    assert_eq!(
        store.create_pending(42, 100),
        Err(CoordError::JobAlreadyExists { job_id: 42 })
    );

    // Worker 1 acquires job 42 at t=100 with TTL=500 (expires at 600).
    let mut w1 = JobRunner::new(store, 1, 500);
    let p1 = w1.acquire(42, 100).unwrap();
    assert_eq!(p1.state, JobState::Running);
    assert_eq!(p1.lease_owner, Some(1));
    assert_eq!(p1.lease_epoch, 1);
    assert_eq!(p1.attempts, 1);

    // Checkpoint progress and renew lease before expiry.
    let cp = w1.checkpoint(42, p1.lease_epoch, b"offset=128".to_vec(), 250).unwrap();
    assert_eq!(cp.checkpoint, b"offset=128");
    let renewed = w1.renew(42, p1.lease_epoch, 400).unwrap();
    assert_eq!(renewed.lease_expires_at_ms, 900);

    // Worker 2 cannot steal an active unexpired lease.
    let mut w2 = JobRunner::new(w1.into_store(), 2, 500);
    assert_eq!(
        w2.acquire(42, 899),
        Err(CoordError::LeaseHeld {
            job_id: 42,
            holder: 1,
            epoch: 1,
            expires_at_ms: 900,
        })
    );

    // After expiry at t=900, Worker 2 takes over with epoch=2 and resumes from checkpoint.
    let p2 = w2.acquire(42, 900).unwrap();
    assert_eq!(p2.lease_owner, Some(2));
    assert_eq!(p2.lease_epoch, 2);
    assert_eq!(p2.attempts, 2);
    assert_eq!(p2.checkpoint, b"offset=128");

    // Stale Worker 1 (epoch=1) is fenced out on checkpoint and complete.
    let mut w1 = JobRunner::new(w2.into_store(), 1, 500);
    assert!(matches!(
        w1.checkpoint(42, 1, b"bad".to_vec(), 950),
        Err(CoordError::StaleLeaseEpoch { .. })
    ));
    assert!(matches!(
        w1.complete(42, 1, None, 950),
        Err(CoordError::StaleLeaseEpoch { .. })
    ));

    // Worker 2 saves retryable failure, then re-acquires as epoch=3 and completes.
    let mut w2 = JobRunner::new(w1.into_store(), 2, 500);
    let failed_retry = w2.fail(42, 2, "transient io", true, 960).unwrap();
    assert_eq!(failed_retry.state, JobState::Pending);
    assert_eq!(failed_retry.checkpoint, b"offset=128");
    assert_eq!(failed_retry.last_error.as_deref(), Some("transient io"));

    let p3 = w2.acquire(42, 1_000).unwrap();
    assert_eq!(p3.lease_epoch, 3);
    assert_eq!(p3.attempts, 3);
    let done = w2
        .complete(42, 3, Some(b"offset=256".to_vec()), 1_100)
        .unwrap();
    assert_eq!(done.state, JobState::Completed);
    assert_eq!(done.checkpoint, b"offset=256");

    // Terminal job cannot be re-acquired or modified.
    assert_eq!(
        w2.acquire(42, 2_000),
        Err(CoordError::JobTerminal {
            job_id: 42,
            state: JobState::Completed,
        })
    );
}
