use super::*;
use io_uring::opcode;
use std::sync::Mutex;

/// Reap the ring's CQ into the domain inboxes, the way the lane
/// loop does: submit first (coop-taskrun rings post completions
/// on the submitting thread's enter -- an SQE submitted in one
/// enter can complete on the NEXT one), then park every CQE.
/// Two consecutive quiet passes (each with its own enter) prove
/// the ring drained.
fn reap_and_park(ring: &Ring) {
    let mut quiet_rounds = 0;
    for _ in 0..10_000 {
        let _ = ring.submit();
        let mut got: Vec<(u64, i32)> = Vec::new();
        ring.with(|io| {
            for cqe in io.completion() {
                got.push((cqe.user_data(), cqe.result()));
            }
        });
        for (user_data, result) in got {
            ring.park(user_data, result);
        }
        let quiet = ring.with(|io| {
            io.submission().is_empty() && io.completion().is_empty()
        });
        if quiet {
            quiet_rounds += 1;
            if quiet_rounds >= 2 {
                break;
            }
        } else {
            quiet_rounds = 0;
        }
        std::thread::yield_now();
    }
}

#[test]
fn tag_and_domain_round_trip() {
    assert_eq!(tag(DOMAIN_DEVICE), 0x4456_0000_0000_0000);
    assert_eq!(tag(DOMAIN_NETWORK), 0x4E53_0000_0000_0000);
    assert_eq!(domain_of(tag(DOMAIN_DEVICE)), DOMAIN_DEVICE);
    assert_eq!(domain_of(tag(DOMAIN_NETWORK)), DOMAIN_NETWORK);
    // Untagged shapes: an arbitrary scalar, and the bearer's
    // existing RX/TX user_data values (top 16 bits zero --
    // "SH" sits in the LOW bits, not the domain field).
    assert_eq!(domain_of(0xABCD), 0);
    assert_eq!(domain_of(0x0000_5348_494E_4B53), 0);
    // The domain lives in the TOP 16 bits only.
    assert_eq!(domain_of(tag(DOMAIN_DEVICE) | 0x1234_5678_9abc), DOMAIN_DEVICE);
}

#[test]
fn park_and_take_keep_domains_separate() {
    let ring = Ring::new(8, 8).unwrap();
    ring.park(tag(DOMAIN_DEVICE) | 1, 0);
    ring.park(tag(DOMAIN_NETWORK) | 9, -5);
    ring.park(0x1234, 7);
    assert!(ring.pending(DOMAIN_DEVICE));
    assert!(ring.pending(DOMAIN_NETWORK));
    assert!(ring.has_pending());

    let mut dev = Vec::new();
    ring.take(DOMAIN_DEVICE, &mut dev);
    assert_eq!(dev, vec![(tag(DOMAIN_DEVICE) | 1, 0)]);
    assert!(!ring.pending(DOMAIN_DEVICE));

    let mut net = Vec::new();
    ring.take(DOMAIN_NETWORK, &mut net);
    assert_eq!(net, vec![(tag(DOMAIN_NETWORK) | 9, -5)]);

    let mut stray = Vec::new();
    ring.take_unrouted(&mut stray);
    assert_eq!(stray, vec![(0x1234, 7)]);

    assert!(!ring.has_pending());
}

#[test]
fn reap_and_park_routes_multi_domain_nops() {
    let ring = Ring::new(8, 16).unwrap();
    assert_eq!(ring.reap_and_park(), 0);
    let net_ud = tag(DOMAIN_NETWORK) | 22;
    let dev_ud = tag(DOMAIN_DEVICE) | 33;
    let odd_ud = 0x5555u64;
    assert!(ring.push_nop_for(DOMAIN_NETWORK, net_ud));
    assert!(ring.push_nop_for(DOMAIN_DEVICE, dev_ud));
    assert!(ring.push_nop(odd_ud));
    ring.submit().unwrap();
    let _ = ring.wait(3, 100_000).unwrap();

    let reaped = ring.reap_and_park();
    assert_eq!(reaped, 3);
    assert_eq!(ring.enters_snapshot().cqes, 3);

    let mut net_out = Vec::new();
    let mut dev_out = Vec::new();
    let mut unrouted = Vec::new();
    ring.take_with_flags(DOMAIN_NETWORK, &mut net_out);
    ring.take(DOMAIN_DEVICE, &mut dev_out);
    ring.take_unrouted(&mut unrouted);
    assert_eq!(net_out, vec![(net_ud, 0, 0)]);
    assert_eq!(dev_out, vec![(dev_ud, 0)]);
    assert_eq!(unrouted, vec![(odd_ud, 0)]);
    assert!(!ring.has_pending());
}

#[test]
fn park_with_flags_and_wait_if_idle_preserve_flags_without_blocking() {
    let ring = Ring::new(8, 8).unwrap();
    let ud = tag(DOMAIN_NETWORK) | 0x42;
    ring.park_with_flags(ud, 128, 0xCAFE_0003);
    let mut out = Vec::new();
    ring.take_with_flags(DOMAIN_NETWORK, &mut out);
    assert_eq!(out, vec![(ud, 128, 0xCAFE_0003)]);
    assert!(!ring.parked());

    // Ready kernel CQE: wait_if_idle returns immediately without blocking.
    let nop_ud = tag(DOMAIN_DEVICE) | 0x99;
    assert!(ring.push_nop(nop_ud));
    ring.submit().unwrap();
    let _ = ring.wait(1, 100_000).unwrap();
    let t0 = std::time::Instant::now();
    let n = ring.wait_if_idle(1, 500_000).unwrap();
    assert_eq!(n, 0);
    assert!(
        t0.elapsed() < std::time::Duration::from_millis(50),
        "wait_if_idle blocked despite ready kernel CQE"
    );
    assert_eq!(ring.reap_and_park(), 1);
    let mut dev_out = Vec::new();
    ring.take(DOMAIN_DEVICE, &mut dev_out);
    assert_eq!(dev_out, vec![(nop_ud, 0)]);
}

#[test]
fn unknown_domain_lands_in_the_catch_all() {
    let ring = Ring::new(8, 8).unwrap();
    // A tagged user_data for a domain with no inbox: parked,
    // readable, never dropped, and does not pin has_pending().
    ring.park(tag(0x9999) | 3, -22);
    assert!(!ring.pending(0x9999));
    assert!(ring.parked());
    assert!(!ring.has_pending());
    let mut out = Vec::new();
    ring.take_unrouted(&mut out);
    assert_eq!(out, vec![(tag(0x9999) | 3, -22)]);
}

#[test]
fn push_submit_nop_completes_and_parks() {
    let ring = Ring::new(64, 64).unwrap();
    let ud = tag(DOMAIN_DEVICE) | 7;
    assert!(ring.push_nop(ud));
    assert!(ring.queued(), "pushed SQE sits unsent on the ring");
    assert_eq!(ring.submit().unwrap(), 1);
    assert!(!ring.queued(), "the kernel consumed the submitted SQE");

    reap_and_park(&ring);
    let mut out = Vec::new();
    ring.take(DOMAIN_DEVICE, &mut out);
    assert_eq!(out, vec![(ud, 0)]);
    assert!(!ring.has_pending());
}

#[test]
fn wait_times_out_with_ok_zero() {
    let ring = Ring::new(8, 8).unwrap();
    let t0 = std::time::Instant::now();
    let n = ring.wait(1, 20_000).unwrap();
    let elapsed = t0.elapsed();
    assert_eq!(n, 0, "nothing completed: the wait caps out");
    assert!(
        elapsed >= std::time::Duration::from_millis(10),
        "the wait honored the timeout, not a busy loop ({elapsed:?})"
    );
    assert!(
        elapsed < std::time::Duration::from_secs(2),
        "the wait capped at the timeout ({elapsed:?})"
    );
}

#[test]
fn push_many_accepts_up_to_sq_capacity_and_keeps_the_backlog_in_order() {
    let ring = Ring::new(16, 16).unwrap();
    let mut entries: Vec<io_uring::squeue::Entry> = (1u64..=24)
        .map(|i| opcode::Nop::new().build().user_data(i))
        .collect();
    // Round 1: the SQ takes exactly the first 16, in order.
    // SAFETY: `Nop` SQEs reference no userspace buffers or file descriptors.
    assert_eq!(unsafe { ring.push_many(&mut entries) }, 16);
    assert!(ring.queued());
    assert_eq!(entries.len(), 8);
    for (k, e) in entries.iter().enumerate() {
        assert_eq!(e.get_user_data(), 17 + k as u64);
    }
    // SQ is full now: nothing more fits, the backlog is kept.
    // SAFETY: `Nop` SQEs reference no userspace buffers or file descriptors.
    assert_eq!(unsafe { ring.push_many(&mut entries) }, 0);
    assert_eq!(entries.len(), 8);

    // Submit: the kernel consumes the 16, SQ space frees.
    assert_eq!(ring.submit().unwrap(), 16);
    assert!(!ring.queued());
    // Round 2: the backlog goes in, in order, on the retry.
    // SAFETY: `Nop` SQEs reference no userspace buffers or file descriptors.
    assert_eq!(unsafe { ring.push_many(&mut entries) }, 8);
    assert!(entries.is_empty());
    assert_eq!(ring.submit().unwrap(), 8);

    // Reap both rounds (untagged user_data -> catch-all): all
    // 24 completions, none dropped, none reordered.
    reap_and_park(&ring);
    let mut parked = Vec::new();
    ring.take_unrouted(&mut parked);
    assert_eq!(parked.len(), 24);
    let mut uds: Vec<u64> = parked.iter().map(|(ud, _)| *ud).collect();
    uds.sort();
    assert_eq!(uds, (1u64..=24).collect::<Vec<u64>>());
    assert!(!ring.queued());
    assert!(!ring.has_pending());
}

/// A minimal source that accepts only `limit` pushes, for the
/// default-`push_sqes` check.
struct TinySource {
    accepted: Mutex<Vec<u64>>,
    limit: usize,
}

impl Source for TinySource {
    fn domain(&self) -> u16 {
        DOMAIN_DEVICE
    }
    unsafe fn push_sqe(&self, entry: io_uring::squeue::Entry) -> bool {
        let mut a = self.accepted.lock().unwrap();
        if a.len() >= self.limit {
            return false;
        }
        a.push(entry.get_user_data());
        true
    }
    fn submit(&self) -> io::Result<usize> {
        Ok(0)
    }
    fn take_completions(&self, _out: &mut Vec<(u64, i32)>) {}
    fn has_work(&self) -> bool {
        false
    }
}

#[test]
fn default_push_sqes_matches_single_pushes() {
    let source = TinySource {
        accepted: Mutex::new(Vec::new()),
        limit: 4,
    };
    let mut entries: Vec<io_uring::squeue::Entry> = (1u64..=10)
        .map(|i| opcode::Nop::new().build().user_data(i))
        .collect();
    // SAFETY: `Nop` SQEs reference no userspace buffers or file descriptors.
    assert_eq!(unsafe { Source::push_sqes(&source, &mut entries) }, 4);
    // Accepted entries removed from the front; the backlog is
    // the remainder, in order.
    assert_eq!(entries.len(), 6);
    for (k, e) in entries.iter().enumerate() {
        assert_eq!(e.get_user_data(), 5 + k as u64);
    }
    assert_eq!(
        source.accepted.lock().unwrap().clone(),
        vec![1, 2, 3, 4],
        "the default pushed exactly the singles it accepted"
    );
    // A second round accepts nothing (limit reached).
    // SAFETY: `Nop` SQEs reference no userspace buffers or file descriptors.
    assert_eq!(unsafe { Source::push_sqes(&source, &mut entries) }, 0);
    assert_eq!(entries.len(), 6);
}

#[test]
fn ring_source_push_sqes_batches_and_reports_backpressure() {
    let ring = Arc::new(Ring::new(32, 32).unwrap());
    let source = RingSource::new(Arc::clone(&ring), DOMAIN_DEVICE);
    let mut entries: Vec<io_uring::squeue::Entry> = (1u64..=40)
        .map(|i| opcode::Nop::new().build().user_data(tag(DOMAIN_DEVICE) | i))
        .collect();
    // SAFETY: `Nop` SQEs reference no userspace buffers or file descriptors.
    assert_eq!(unsafe { source.push_sqes(&mut entries) }, 32);
    assert_eq!(entries.len(), 8);
    assert_eq!(entries[0].get_user_data(), tag(DOMAIN_DEVICE) | 33);
    assert!(source.has_queued(), "SQEs queued on the ring");
    assert_eq!(source.submit().unwrap(), 32);
    reap_and_park(&ring);
    // The inbox held only this domain's completions.
    let mut out = Vec::new();
    assert!(source.has_work(), "the round's completions parked");
    source.take_completions(&mut out);
    let uds: Vec<u64> = out.iter().map(|(ud, _)| *ud).collect();
    assert_eq!(uds, (1u64..=32).map(|i| tag(DOMAIN_DEVICE) | i).collect::<Vec<u64>>());
    assert!(!source.has_work());
    // Now the backlog goes in, in order.
    // SAFETY: `Nop` SQEs reference no userspace buffers or file descriptors.
    assert_eq!(unsafe { source.push_sqes(&mut entries) }, 8);
    assert!(entries.is_empty());
    assert!(source.has_queued(), "SQEs queued again");
    assert_eq!(source.submit().unwrap(), 8);
    assert!(!source.has_queued(), "submit drained the SQ");
    reap_and_park(&ring);
    let mut out = Vec::new();
    source.take_completions(&mut out);
    let uds: Vec<u64> = out.iter().map(|(ud, _)| *ud).collect();
    assert_eq!(uds, (33u64..=40).map(|i| tag(DOMAIN_DEVICE) | i).collect::<Vec<u64>>());
    assert!(!source.has_queued());
    assert!(!source.has_work());
}

// -- Budget + fair-share cap tests ----------------------------------

#[test]
fn budget_sums_demands_and_margins() {
    let b = Budget::new(
        Demand {
            sq: 65,
            cq: 320,
        },
        Demand {
            sq: 1024,
            cq: 1024,
        },
        16,
        64,
    );
    assert_eq!(b.sq(), 65 + 1024 + 16);
    assert_eq!(b.cq(), 320 + 1024 + 64);
    assert_eq!(b.network(), Demand { sq: 65, cq: 320 });
    assert_eq!(b.device(), Demand { sq: 1024, cq: 1024 });
    assert!(b.check().is_ok(), "a real budget covers its demands");
}

#[test]
fn budget_check_accepts_equal_and_refuses_less_naming_the_side() {
    // Equal: zero margins -- the sizes are exactly the sums of
    // the demands, and `sized` accepts equality.
    let b = Budget::new(Demand { sq: 5, cq: 6 }, Demand { sq: 0, cq: 0 }, 0, 0);
    assert_eq!(b.sq(), 5);
    assert_eq!(b.cq(), 6);
    assert!(b.check().is_ok(), "equal sizes cover the demand sums");

    // Less: a demand sum beyond u32 saturates the computed size
    // below the true demand sum -- `check` refuses and names the
    // side that falls short.
    let sq_bad = Budget::new(
        Demand {
            sq: u32::MAX,
            cq: 1,
        },
        Demand { sq: 2, cq: 1 },
        0,
        0,
    );
    let err = sq_bad.check().unwrap_err();
    assert!(err.contains("SQ"), "must name the side: {err}");
    let cq_bad = Budget::new(
        Demand { sq: 1, cq: u32::MAX },
        Demand { sq: 1, cq: 2 },
        0,
        0,
    );
    let err = cq_bad.check().unwrap_err();
    assert!(err.contains("CQ"), "must name the side: {err}");
}

#[test]
fn for_budget_builds_a_ring_with_the_budget_sizes() {
    let b = Budget::new(Demand { sq: 4, cq: 6 }, Demand { sq: 3, cq: 3 }, 16, 64);
    let ring = Ring::for_budget(&b).unwrap();
    assert_eq!(ring.budget(), (b.sq(), b.cq()));
    assert_eq!(ring.budget().0, 23, "SQ = 4 + 3 + 16");
    assert_eq!(ring.budget().1, 73, "CQ = 6 + 3 + 64");
    assert_eq!(ring.network_sq_demand(), Some(4));

    // An impossible budget is refused with its reason, never
    // built.
    let bad = Budget::new(
        Demand {
            sq: u32::MAX,
            cq: 1,
        },
        Demand { sq: 2, cq: 1 },
        0,
        0,
    );
    let err = match Ring::for_budget(&bad) {
        Err(e) => e,
        Ok(_) => panic!("impossible budget must be refused"),
    };
    assert!(err.to_string().contains("SQ"), "{err}");
}

/// The fair-share shape: a capped device source filling its
/// queue still leaves room for the network; the network's
/// pushes succeed while the device's are refused; a submit
/// drops both per-domain counts to zero and the device can
/// push again.
#[test]
fn capped_source_leaves_room_for_another_source() {
    let ring = Arc::new(Ring::new(8, 32).unwrap());
    let dev = RingSource::with_cap(Arc::clone(&ring), DOMAIN_DEVICE, 6);
    let net = RingSource::new(Arc::clone(&ring), DOMAIN_NETWORK);
    assert_eq!(dev.max_queued(), Some(6));
    assert_eq!(net.max_queued(), None, "new stays uncapped");

    // The device fills up to its cap: 6 of its 8 accepted, the
    // backlog kept with the caller, oldest first.
    let mut entries: Vec<io_uring::squeue::Entry> = (1u64..=8)
        .map(|i| opcode::Nop::new().build().user_data(tag(DOMAIN_DEVICE) | i))
        .collect();
    // SAFETY: `Nop` SQEs reference no userspace buffers or file descriptors.
    assert_eq!(unsafe { dev.push_sqes(&mut entries) }, 6);
    assert_eq!(entries.len(), 2, "the backlog is the tail");
    assert_eq!(entries[0].get_user_data(), tag(DOMAIN_DEVICE) | 7);
    assert_eq!(ring.queued_of(DOMAIN_DEVICE), 6);
    assert_eq!(ring.queued_of(DOMAIN_NETWORK), 0);

    // At the cap the device is refused -- 2 SQ slots stay free.
    assert!(!unsafe { dev.push_sqe(opcode::Nop::new().build().user_data(tag(DOMAIN_DEVICE) | 9)) });
    assert_eq!(ring.queued_of(DOMAIN_DEVICE), 6, "refusal pushed nothing");

    // The network takes exactly the 2 free slots...
    assert!(unsafe { net.push_sqe(opcode::Nop::new().build().user_data(tag(DOMAIN_NETWORK) | 1)) });
    assert!(unsafe { net.push_sqe(opcode::Nop::new().build().user_data(tag(DOMAIN_NETWORK) | 2)) });
    assert_eq!(ring.queued_of(DOMAIN_NETWORK), 2);
    // ...and then hits the plain SQ-full backpressure itself.
    assert!(!unsafe { net.push_sqe(opcode::Nop::new().build().user_data(tag(DOMAIN_NETWORK) | 3)) });
    assert_eq!(ring.queued_of(DOMAIN_NETWORK), 2);

    // Submit: the kernel consumes everything; both counts drop
    // to zero and the device can push again.
    assert_eq!(net.submit().unwrap(), 8);
    assert_eq!(ring.queued_of(DOMAIN_DEVICE), 0);
    assert_eq!(ring.queued_of(DOMAIN_NETWORK), 0);
    assert!(!ring.queued());
    assert!(unsafe { dev.push_sqe(opcode::Nop::new().build().user_data(tag(DOMAIN_DEVICE) | 10)) });
    assert_eq!(ring.queued_of(DOMAIN_DEVICE), 1);

    reap_and_park(&ring);
    let mut out = Vec::new();
    ring.take(DOMAIN_DEVICE, &mut out);
    ring.take(DOMAIN_NETWORK, &mut out);
    assert!(!ring.has_pending());
}

/// The per-domain counts are exact while the two sources
/// interleave pushes and across a submit (the kernel consumes
/// interleaved entries FIFO; each decrement lands on the right
/// domain).
#[test]
fn per_domain_queued_counts_stay_exact_under_interleaving() {
    let ring = Arc::new(Ring::new(16, 64).unwrap());
    let dev = RingSource::with_cap(Arc::clone(&ring), DOMAIN_DEVICE, 6);
    let net = RingSource::new(Arc::clone(&ring), DOMAIN_NETWORK);

    // Interleave d n d n ... twelve times: the device's cap
    // binds after its 6th, the network keeps going.
    for i in 0..12u64 {
        let (source, domain) = if i % 2 == 0 {
            (&dev, DOMAIN_DEVICE)
        } else {
            (&net, DOMAIN_NETWORK)
        };
        // SAFETY: `Nop` SQEs reference no userspace buffers or file descriptors.
        let pushed =
            unsafe { source.push_sqe(opcode::Nop::new().build().user_data(tag(domain) | (100 + i))) };
        assert_eq!(pushed, i < 12, "entry {i}: nothing refused yet");
    }
    // The device's 7th push is refused by its cap; the network's
    // next push still succeeds.
    assert!(!unsafe { dev.push_sqe(opcode::Nop::new().build().user_data(tag(DOMAIN_DEVICE) | 999)) });
    assert!(unsafe { net.push_sqe(opcode::Nop::new().build().user_data(tag(DOMAIN_NETWORK) | 998)) });
    assert_eq!(ring.queued_of(DOMAIN_DEVICE), 6, "device: exactly its cap");
    assert_eq!(ring.queued_of(DOMAIN_NETWORK), 7, "network: every push counted");
    assert!(ring.queued());

    // Submit consumes all 13 (interleaved); both counters land
    // on zero exactly.
    assert_eq!(net.submit().unwrap(), 13);
    assert_eq!(ring.queued_of(DOMAIN_DEVICE), 0);
    assert_eq!(ring.queued_of(DOMAIN_NETWORK), 0);

    // Another interleave across a reap + park: the counts stay
    // exact through the completions.
    assert!(unsafe { dev.push_sqe(opcode::Nop::new().build().user_data(tag(DOMAIN_DEVICE) | 1)) });
    assert!(unsafe { net.push_sqe(opcode::Nop::new().build().user_data(tag(DOMAIN_NETWORK) | 2)) });
    assert!(unsafe { dev.push_sqe(opcode::Nop::new().build().user_data(tag(DOMAIN_DEVICE) | 3)) });
    assert_eq!(ring.queued_of(DOMAIN_DEVICE), 2);
    assert_eq!(ring.queued_of(DOMAIN_NETWORK), 1);
    assert_eq!(dev.submit().unwrap(), 3);
    assert_eq!(ring.queued_of(DOMAIN_DEVICE), 0);
    assert_eq!(ring.queued_of(DOMAIN_NETWORK), 0);
    reap_and_park(&ring);
    let mut out = Vec::new();
    ring.take(DOMAIN_DEVICE, &mut out);
    ring.take(DOMAIN_NETWORK, &mut out);
    assert!(!ring.has_pending());
}

#[test]
fn cq_ready_reports_completed_nop() {
    let ring = Ring::new(8, 8).unwrap();
    assert_eq!(ring.cq_ready(), 0);
    assert!(ring.push_nop(1));
    assert_eq!(ring.submit().unwrap(), 1);
    for _ in 0..10_000 {
        if ring.cq_ready() >= 1 {
            break;
        }
        let _ = ring.submit();
        std::thread::yield_now();
    }
    assert_eq!(ring.cq_ready(), 1);
    reap_and_park(&ring);
    assert_eq!(ring.cq_ready(), 0);
}

#[test]
#[should_panic(expected = "re-entrant access to laneio::Ring")]
fn ring_with_panics_on_reentry() {
    let ring = Ring::new(8, 8).unwrap();
    ring.with(|_| {
        let _ = ring.sq_len();
    });
}

#[test]
fn ensure_read_buf_pool_rejects_mismatched_shape() {
    let ring = Ring::new(8, 8).unwrap();
    if ring.ensure_read_buf_pool(16, 4096).is_none() {
        // Memlock limit may reject registration in constrained environments.
        return;
    }
    assert!(ring.ensure_read_buf_pool(16, 4096).is_some());
    assert!(ring.ensure_read_buf_pool(16, 8192).is_none());
    assert!(ring.ensure_tiered_read_buf_pool(1).is_none());
}
