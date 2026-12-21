use super::*;

#[test]
fn peer_clock_eviction_keeps_hot_referenced_idle_peers() {
    let mut server = Session::server(NullBearer, Budget::new(64, 4096));
    let limits = Limits {
        max_tracked_peers: 3,
        ..Default::default()
    };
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
    let limits = Limits {
        max_tracked_peers: 2,
        ..Default::default()
    };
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

#[test]
fn peer_eviction_and_goodbye_surface_peer_keys() {
    use crate::rpc::frame::FRAME_TYPE_GOODBYE;
    use crate::rpc::wire::build_datagram;

    let mut server = Session::server(NullBearer, Budget::new(64, 4096));
    let limits = Limits {
        max_tracked_peers: 2,
        ..Default::default()
    };
    server.set_limits(limits);

    let mut evicted = Vec::new();
    // Empty drain clears caller buffer and yields nothing.
    evicted.push(0xdead);
    server.drain_evicted_peers_into(&mut evicted);
    assert!(evicted.is_empty());

    assert!(server.admit_datagram(&1, 10));
    assert!(server.admit_datagram(&2, 11));
    // Evicts peer 1 via CLOCK admission.
    assert!(server.admit_datagram(&3, 12));
    assert!(!server.peers.contains_key(&1));

    // Malformed non-empty Goodbye must not evict peer 2.
    let bad_goodbye = build_datagram(FRAME_TYPE_GOODBYE, 0, 1, &[0x42]);
    let mut events = Vec::new();
    server.handle_datagram(&bad_goodbye, 2, 13, &mut events, None);
    assert!(server.peers.contains_key(&2));
    assert_eq!(server.malformed, 1);

    // Valid idle Goodbye removes peer 2 and records its key.
    let goodbye = build_datagram(FRAME_TYPE_GOODBYE, 0, 2, &[]);
    server.handle_datagram(&goodbye, 2, 14, &mut events, None);
    assert!(!server.peers.contains_key(&2));

    // Valid Goodbye on busy peer 3 resets session metadata and records its key
    // while keeping its entry alive so live counters stay consistent.
    server.peers.get_mut(&3).unwrap().pending = 1;
    server.peers.get_mut(&3).unwrap().session = 99;
    server.peers.get_mut(&3).unwrap().frame_bytes = 1400;
    server.handle_datagram(&goodbye, 3, 15, &mut events, None);
    assert!(server.peers.contains_key(&3));
    assert_eq!(server.peers.get(&3).unwrap().session, 0);
    assert_eq!(server.peers.get(&3).unwrap().frame_bytes, 0);

    server.drain_evicted_peers_into(&mut evicted);
    assert_eq!(evicted, vec![peer_key(&1), peer_key(&2), peer_key(&3)]);

    // Second drain is empty.
    server.drain_evicted_peers_into(&mut evicted);
    assert!(evicted.is_empty());

    // Cap prevents unbounded growth when undrained.
    for i in 0..(MAX_EVICTED_PEERS + 50) as u64 {
        server.record_evicted_peer(i);
    }
    server.drain_evicted_peers_into(&mut evicted);
    assert_eq!(evicted.len(), MAX_EVICTED_PEERS);
}
