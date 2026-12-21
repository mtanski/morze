use super::*;

/// The frame size follows the path MTU (REVIEW.md R1): loopback
/// 65536 gives the loopback 63 KiB frame; 9000 gives 8908 (9000 -
/// 28 IP/UDP - 64 datagram/DATA/reply headers); 1500 gives 1408.
/// The unit is the constant 1 MiB at every MTU (REVIEW.md R1
/// step 4, decision D6). A session holds its MTU from
/// construction, before HELLO.
#[test]
fn frame_bytes_follow_the_path_mtu() {
    let mut client = Session::client(NullBearer, Budget::new(64, 4096), 7u32);
    assert_eq!(client.path_mtu(), 65536, "the default is the loopback MTU");
    assert_eq!(client.frame_bytes(), 64512);
    assert_eq!(client.unit_bytes(), UNIT_BYTES);

    client.set_path_mtu(9000);
    assert_eq!(client.path_mtu(), 9000);
    assert_eq!(client.frame_bytes(), 8908);
    assert_eq!(client.unit_bytes(), UNIT_BYTES);

    client.set_path_mtu(1500);
    assert_eq!(client.frame_bytes(), 1408);
    assert_eq!(client.unit_bytes(), UNIT_BYTES);

    // The constant cap: below 64 412 (65536 - 92) the MTU binds;
    // above it the 63 KiB frame cap does (65536 - 92 = 65444
    // already exceeds FRAME_BYTES_BLK, so the loopback case above
    // exercises the cap).
    client.set_path_mtu(65536);
    assert_eq!(client.frame_bytes(), FRAME_BYTES_BLK);
}

/// Out-of-range MTUs are refused, not clamped: a bad MTU is a
/// programmer error and the session refuses rather than silently
/// sizing frames for a wire the caller does not mean.
#[test]
#[should_panic(expected = "outside the valid range")]
fn set_path_mtu_refuses_out_of_range() {
    let mut client = Session::client(NullBearer, Budget::new(64, 4096), 7u32);
    client.set_path_mtu(1279);
}

#[test]
#[should_panic(expected = "outside the valid range")]
fn set_path_mtu_refuses_above_the_loopback_mtu() {
    let mut client = Session::client(NullBearer, Budget::new(64, 4096), 7u32);
    client.set_path_mtu(65537);
}
