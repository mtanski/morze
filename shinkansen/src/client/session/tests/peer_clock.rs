use super::*;

#[test]
fn peer_clock_eviction_keeps_hot_referenced_idle_peers() {
    let mut server = Session::server(NullBearer, Budget::new(64, 4096));
    let mut limits = Limits::default();
    limits.max_tracked_peers = 3;
    server.set_limits(limits);

    assert!(server.admit_datagram(&1, 10));
    assert!(server.admit_datagram(&2, 11));
    assert!(server.admit_datagram(&3, 12));
    assert_eq!(server.tracked_peers(), 3);

    // First eviction clears reference bits on peers 1, 2, 3 and evicts peer 1.
    // Ring becomes [3, 2, 4] with clock hand at 0.
    // Peers 3 and 2 are now cold (referenced = false); peer 4 is referenced.
    assert!(server.admit_datagram(&4, 13));
    assert_eq!(server.tracked_peers(), 3);
    assert!(!server.peers.contains_key(&1));
    assert!(server.peers.contains_key(&2));
    assert!(server.peers.contains_key(&3));
    assert!(server.peers.contains_key(&4));

    // Re-admit peer 3 (at clock hand index 0) so it becomes hot (referenced = true)
    // while peer 2 remains cold (referenced = false).
    assert!(server.admit_datagram(&3, 14));

    // Admitting peer 5 must give peer 3 a second chance and evict cold peer 2.
    assert!(server.admit_datagram(&5, 15));
    assert_eq!(server.tracked_peers(), 3);
    assert!(
        server.peers.contains_key(&3),
        "hot referenced idle peer 3 must survive eviction"
    );
    assert!(
        !server.peers.contains_key(&2),
        "cold unreferenced idle peer 2 must be evicted"
    );
    assert!(server.peers.contains_key(&4));
    assert!(server.peers.contains_key(&5));
}

#[test]
fn peer_clock_eviction_drops_when_all_peers_busy() {
    let mut server = Session::server(NullBearer, Budget::new(64, 4096));
    let mut limits = Limits::default();
    limits.max_tracked_peers = 2;
    server.set_limits(limits);

    assert!(server.admit_datagram(&10, 100));
    assert!(server.admit_datagram(&20, 100));
    server.peers.get_mut(&10).unwrap().pending = 1;
    server.peers.get_mut(&20).unwrap().assembling = 1;

    assert!(!server.admit_datagram(&30, 100));
    assert_eq!(server.evict_empty_at_ms, Some(100));
    assert_eq!(server.dropped(), 1);
    assert_eq!(server.tracked_peers(), 2);

    // Same millisecond fast-drops without re-scanning.
    assert!(!server.admit_datagram(&31, 100));
    assert_eq!(server.dropped(), 2);
}
