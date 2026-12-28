use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use morze_coord::{
    CasError, CoordError, HostLeaseConfig, HostLeaseManager, InMemoryKvCas, KvCas,
    LeaderRootPointer, LeaseGrant, LeaseTransport, MonotonicEpochAllocator, RootCodec,
};

struct MockLeaseState {
    renews: AtomicUsize,
    releases: AtomicUsize,
    fail_renew: AtomicBool,
    drift_fencing_epoch: AtomicBool,
    host_epoch: u64,
    fencing_epoch: u64,
}

struct MockLeaseTransport {
    state: Arc<MockLeaseState>,
}

impl LeaseTransport for MockLeaseTransport {
    fn acquire(&mut self, _key: &str, owner: u64, ttl_ms: u64) -> Result<LeaseGrant, String> {
        Ok(LeaseGrant {
            owner,
            host_lease_epoch: self.state.host_epoch,
            fencing_epoch: self.state.fencing_epoch,
            lease_until_ms: 1_000 + ttl_ms,
        })
    }

    fn renew(
        &mut self,
        _key: &str,
        owner: u64,
        host_lease_epoch: u64,
        ttl_ms: u64,
    ) -> Result<LeaseGrant, String> {
        self.state.renews.fetch_add(1, Ordering::SeqCst);
        if self.state.fail_renew.load(Ordering::SeqCst) {
            return Err("renew rpc timeout".into());
        }
        let fencing_epoch = if self.state.drift_fencing_epoch.load(Ordering::SeqCst) {
            self.state.fencing_epoch + 1
        } else {
            self.state.fencing_epoch
        };
        Ok(LeaseGrant {
            owner,
            host_lease_epoch,
            fencing_epoch,
            lease_until_ms: 2_000 + ttl_ms,
        })
    }

    fn release(&mut self, _key: &str, _owner: u64, _host_lease_epoch: u64) -> Result<(), String> {
        self.state.releases.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[test]
fn host_lease_renewal_loss_latch_and_drop_release() {
    let state = Arc::new(MockLeaseState {
        renews: AtomicUsize::new(0),
        releases: AtomicUsize::new(0),
        fail_renew: AtomicBool::new(false),
        drift_fencing_epoch: AtomicBool::new(false),
        host_epoch: 11,
        fencing_epoch: 99,
    });

    let cfg = HostLeaseConfig::new(
        "host/node-1",
        1,
        Duration::from_millis(500),
        Duration::from_millis(15),
    );
    let mgr = HostLeaseManager::start(
        cfg,
        MockLeaseTransport {
            state: Arc::clone(&state),
        },
    )
    .unwrap();

    assert_eq!(mgr.host_lease_epoch(), 11);
    assert_eq!(mgr.fencing_epoch(), 99);
    assert!(!mgr.is_lease_lost());
    assert_eq!(mgr.check_valid().unwrap(), (11, 99));
    let latch = mgr.lease_lost_flag();

    // Wait for at least one successful renewal.
    thread::sleep(Duration::from_millis(50));
    assert!(state.renews.load(Ordering::SeqCst) >= 1);
    assert!(!latch.load(Ordering::Acquire));

    // Inject renewal failure -> latch trips permanently even if transport recovers.
    state.fail_renew.store(true, Ordering::SeqCst);
    let deadline = std::time::Instant::now() + Duration::from_millis(500);
    while !mgr.is_lease_lost() && std::time::Instant::now() < deadline {
        thread::sleep(Duration::from_millis(5));
    }
    assert!(mgr.is_lease_lost());
    assert!(latch.load(Ordering::Acquire));
    assert!(matches!(
        mgr.check_valid(),
        Err(CoordError::HostLeaseLost { .. })
    ));

    state.fail_renew.store(false, Ordering::SeqCst);
    thread::sleep(Duration::from_millis(40));
    assert!(mgr.is_lease_lost(), "lease_lost latch must stay sticky");

    // Drop triggers exactly one clean release.
    drop(mgr);
    assert_eq!(state.releases.load(Ordering::SeqCst), 1);
}

#[test]
fn host_lease_epoch_drift_trips_latch() {
    let state = Arc::new(MockLeaseState {
        renews: AtomicUsize::new(0),
        releases: AtomicUsize::new(0),
        fail_renew: AtomicBool::new(false),
        drift_fencing_epoch: AtomicBool::new(true),
        host_epoch: 5,
        fencing_epoch: 20,
    });

    let cfg = HostLeaseConfig::new(
        "host/node-2",
        2,
        Duration::from_millis(500),
        Duration::from_millis(10),
    );
    let mgr = HostLeaseManager::start(
        cfg,
        MockLeaseTransport {
            state: Arc::clone(&state),
        },
    )
    .unwrap();

    let deadline = std::time::Instant::now() + Duration::from_millis(500);
    while !mgr.is_lease_lost() && std::time::Instant::now() < deadline {
        thread::sleep(Duration::from_millis(5));
    }
    assert!(mgr.is_lease_lost());
    assert!(mgr.last_error().unwrap().contains("epoch changed"));
    drop(mgr);
    assert_eq!(state.releases.load(Ordering::SeqCst), 1);
}

struct U64Codec;

impl RootCodec<u64> for U64Codec {
    fn encode(&self, value: &u64) -> Vec<u8> {
        value.to_le_bytes().to_vec()
    }

    fn decode(&self, bytes: &[u8]) -> Result<u64, String> {
        let arr: [u8; 8] = bytes
            .try_into()
            .map_err(|_| format!("invalid u64 len {}", bytes.len()))?;
        Ok(u64::from_le_bytes(arr))
    }
}

struct ConflictInjectingCas {
    inner: InMemoryKvCas,
    conflicts_left: usize,
}

impl KvCas for ConflictInjectingCas {
    fn get(&self, key: &str) -> Result<Option<(u64, Vec<u8>)>, String> {
        self.inner.get(key)
    }

    fn cas(&mut self, key: &str, expected_version: u64, value: Vec<u8>) -> Result<u64, CasError> {
        if self.conflicts_left > 0 {
            self.conflicts_left -= 1;
            let cur = self.inner.force_put(key, 777u64.to_le_bytes().to_vec());
            return Err(CasError::Conflict {
                current_version: cur,
            });
        }
        self.inner.cas(key, expected_version, value)
    }
}

#[test]
fn leader_root_pointer_cas_contention_retry_and_proof() {
    let store = ConflictInjectingCas {
        inner: InMemoryKvCas::new(),
        conflicts_left: 2,
    };
    let root = LeaderRootPointer::new("meta/root", store, U64Codec).with_max_retries(4);

    // Committing without leadership fails closed.
    assert!(matches!(
        root.commit(|_| 1),
        Err(CoordError::NotLeader { .. })
    ));

    root.acquire_leadership(3).unwrap();
    let (ver, proof) = root.commit(|cur| cur.copied().unwrap_or(0) + 1).unwrap();
    assert_eq!(proof.epoch(), 3);
    assert_eq!(proof.version(), ver);
    assert_eq!(ver, 3); // 2 forced writes + 1 winning CAS

    let loaded = root.refresh().unwrap();
    assert_eq!(loaded, Some((3, 778)));

    // Step down blocks further commits.
    root.step_down();
    assert!(matches!(
        root.commit(|cur| cur.copied().unwrap_or(0) + 1),
        Err(CoordError::NotLeader { .. })
    ));

    // Re-acquiring leadership at the same or lower epoch after step_down fails.
    assert!(matches!(
        root.acquire_leadership(3),
        Err(CoordError::CasConflict { .. })
    ));
    assert!(matches!(
        root.acquire_leadership(2),
        Err(CoordError::CasConflict { .. })
    ));
    // Strictly higher epoch succeeds.
    root.acquire_leadership(4).unwrap();
    assert_eq!(root.leader_epoch(), Some(4));
}

#[test]
fn leader_root_pointer_exhausted_retries_and_concurrent_commits() {
    let store = ConflictInjectingCas {
        inner: InMemoryKvCas::new(),
        conflicts_left: 10,
    };
    let root = LeaderRootPointer::new("meta/hot", store, U64Codec).with_max_retries(3);
    root.acquire_leadership(1).unwrap();
    assert!(matches!(
        root.commit(|cur| cur.copied().unwrap_or(0) + 1),
        Err(CoordError::CasConflict { attempts: 3, .. })
    ));

    // Concurrent commits across threads are serialized by persist_mu.
    let shared = Arc::new(LeaderRootPointer::new("meta/conc", InMemoryKvCas::new(), U64Codec));
    shared.acquire_leadership(9).unwrap();
    let versions = Arc::new(Mutex::new(Vec::new()));
    let mut handles = Vec::new();
    for _ in 0..4 {
        let s = Arc::clone(&shared);
        let vs = Arc::clone(&versions);
        handles.push(thread::spawn(move || {
            for _ in 0..10 {
                let (v, proof) = s.commit(|cur| cur.copied().unwrap_or(0) + 1).unwrap();
                assert_eq!(proof.epoch(), 9);
                vs.lock().unwrap().push(v);
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    let mut vs = versions.lock().unwrap().clone();
    vs.sort_unstable();
    assert_eq!(vs, (1u64..=40).collect::<Vec<_>>());
    assert_eq!(shared.refresh().unwrap(), Some((40, 40)));
}

#[test]
fn monotonic_epoch_allocator_strictly_increasing_contention_and_overflow() {
    let cas = ConflictInjectingCas {
        inner: InMemoryKvCas::new(),
        conflicts_left: 2,
    };
    let mut alloc = MonotonicEpochAllocator::new("epoch/cluster", cas).with_max_retries(5);
    assert_eq!(alloc.current_epoch().unwrap(), 0);

    let e1 = alloc.next_epoch().unwrap();
    assert_eq!(e1, 778);
    let e2 = alloc.next_epoch().unwrap();
    let e3 = alloc.next_epoch().unwrap();
    assert_eq!(e2, e1 + 1);
    assert_eq!(e3, e2 + 1);

    // Overflow at u64::MAX fails cleanly.
    let mut full = InMemoryKvCas::new();
    full.force_put("epoch/full", u64::MAX.to_le_bytes().to_vec());
    let mut full_alloc = MonotonicEpochAllocator::new("epoch/full", full);
    assert!(matches!(
        full_alloc.next_epoch(),
        Err(CoordError::EpochAllocatorOverflow { .. })
    ));
}
