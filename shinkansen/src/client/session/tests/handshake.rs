use super::*;
use crate::rpc::codec::encode_frame;
use crate::rpc::wire::encode_datagram;
use std::sync::atomic::Ordering;
use std::sync::Arc;

pub(super) fn hello_ack_datagram(session_id: u64) -> Vec<u8> {
    hello_ack_datagram_sized(session_id, 64512)
}

/// A wire v2 HELLO_ACK with a chosen negotiated frame size (the
/// malformed-negotiation tests feed an ACK naming more than the
/// client asked).
fn hello_ack_datagram_sized(session_id: u64, frame_size: u32) -> Vec<u8> {
    let mut body = Vec::new();
    encode_frame(
        &Frame::HelloAck {
            session_id,
            version: VER,
            features: 0,
            initial_packet_number: 1,
            time: 0,
            reset_token: 0,
            frame_size,
        },
        &[],
        &mut body,
    );
    let header = Header::new(HeaderSpec {
        ver: VER,
        type_: FRAME_TYPE_HELLO_ACK,
        flags: 0,
        length: (HEADER_LEN + body.len()) as u32,
        class: 0,
        hlen: 0,
        session_id,
        packet_number: 900,
    });
    let mut datagram = Vec::new();
    encode_datagram(&header, &body, &mut datagram);
    datagram
}

/// Seq wrap re-HELLOs (sequential-ids.md): minting the last
/// seq of a session drops the client back to Unassigned --
/// submits refuse Handshake and burn nothing -- and the next
/// HELLO_ACK installs a fresh session at seq 0.
#[test]
fn seq_wrap_forces_a_re_hello_with_a_fresh_session() {
    let mut client = Session::client(NullBearer, Budget::new(64, 4096), 7u32);
    let mut events = Vec::new();
    // First poll opens the handshake (HELLO queued into the sink).
    let _ = client.poll(0);
    assert_eq!(client.handshake, HandshakeState::HelloSent);
    client.handle_datagram(&hello_ack_datagram(41), 7, 0, &mut events, None);
    assert_eq!(client.session_id(), 41);
    assert!(client.established());

    client.seq_counter = u32::MAX - 1;
    assert_eq!(client.mint_request_id(), (41u64 << 32) | (u32::MAX - 1) as u64);
    assert_eq!(client.mint_request_id(), (41u64 << 32) | u32::MAX as u64);
    assert_eq!(
        client.handshake,
        HandshakeState::Unassigned,
        "minting the last seq unassigns the session"
    );
    assert_eq!(
        client.submit_small(0x01, 0, 0, b"p", 60_000, 0, false),
        Err(SubmitError::Handshake),
        "post-wrap submits gate until the re-HELLO lands"
    );

    // The next poll re-opens the handshake with a fresh nonce;
    // the ACK installs the new session at seq 0.
    let _ = client.poll(0);
    assert_eq!(client.handshake, HandshakeState::HelloSent);
    client.handle_datagram(&hello_ack_datagram(42), 7, 0, &mut events, None);
    assert_eq!(client.session_id(), 42);
    assert_eq!(client.mint_request_id(), 42u64 << 32, "fresh session, seq 0");
}

// -- Handshake version and negotiation (REVIEW.md R1, step 2) -----

/// A sink bearer that counts sends and keeps the last datagram
/// it was handed (so a test can capture the client's HELLO).
struct CountingNull(
    Arc<std::sync::atomic::AtomicUsize>,
    Arc<std::sync::Mutex<Vec<u8>>>,
);

impl Bearer for CountingNull {
    type Peer = u32;

    fn send(&mut self, bytes: &[u8], _peer: &u32) -> std::io::Result<usize> {
        self.0.fetch_add(1, Ordering::SeqCst);
        *self.1.lock().unwrap() = bytes.to_vec();
        Ok(bytes.len())
    }

    fn poll_recv(&mut self, _buf: &mut [u8]) -> std::io::Result<Option<(usize, u32)>> {
        Ok(None)
    }

    fn capabilities(&self) -> crate::bearer::Capabilities {
        crate::bearer::Capabilities::default()
    }

    fn sent_packets(&self) -> usize {
        self.0.load(Ordering::SeqCst)
    }

    fn received_packets(&self) -> usize {
        0
    }
}

fn counting_null() -> (CountingNull, Arc<std::sync::atomic::AtomicUsize>, Arc<std::sync::Mutex<Vec<u8>>>) {
    let sends = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let last = Arc::new(std::sync::Mutex::new(Vec::new()));
    (
        CountingNull(Arc::clone(&sends), Arc::clone(&last)),
        sends,
        last,
    )
}

/// A datagram stamped as wire version 1 with a valid header CRC:
/// what a peer on the previous protocol version sends.
fn v1_datagram(type_: u8, session_id: u64, body: &[u8]) -> Vec<u8> {
    let header = Header::new(HeaderSpec {
        ver: 1,
        type_,
        flags: 0,
        length: (HEADER_LEN + body.len()) as u32,
        class: 0,
        hlen: 0,
        session_id,
        packet_number: 1,
    });
    let mut out = Vec::new();
    encode_datagram(&header, body, &mut out);
    out
}

fn version_mismatches(events: &[Event]) -> usize {
    events
        .iter()
        .filter(|e| {
            matches!(
                e,
                Event::HandshakeFailed {
                    reason: HandshakeReason::VersionMismatch
                }
            )
        })
        .count()
}

/// A v1 HELLO_ACK (the old 49-byte body) fails the handshake ONCE,
/// parks it in the terminal state, and no further HELLO leaves --
/// a clean refusal, where an unversioned peer would retry forever.
#[test]
fn a_v1_hello_ack_fails_the_handshake_once_and_no_further_hello_leaves() {
    let (bearer, sends, _last) = counting_null();
    let mut client = Session::client(bearer, Budget::new(64, 4096), 7u32);
    let mut events = Vec::new();
    let _ = client.poll(0);
    assert_eq!(client.handshake, HandshakeState::HelloSent);
    assert_eq!(sends.load(Ordering::SeqCst), 1, "one HELLO so far");

    let ack = hello_ack_datagram(41);
    let v1 = v1_datagram(FRAME_TYPE_HELLO_ACK, 41, &ack[HEADER_LEN..HEADER_LEN + 49]);
    client.handle_datagram(&v1, 7, 0, &mut events, None);
    client.handle_datagram(&v1, 7, 0, &mut events, None);
    assert_eq!(version_mismatches(&events), 1, "reported exactly once");
    assert_eq!(client.handshake, HandshakeState::VersionMismatch);

    for now in [0u64, 5_000, 60_000, 1_000_000] {
        let _ = client.poll(now);
    }
    assert_eq!(sends.load(Ordering::SeqCst), 1, "no HELLO after the refusal");
    assert_eq!(
        client.submit_small(0x01, 0, 0, b"p", 60_000, 0, false),
        Err(SubmitError::Handshake),
        "submits stay gated on the dead handshake"
    );
}

/// The symmetric case: a v1 HELLO is reported once for that peer
/// on the server, and the peer's later v2 HELLO is served.
#[test]
fn a_v1_hello_fails_that_peer_once_on_the_server() {
    let (bearer, _sends, last) = counting_null();
    let mut probe = Session::client(bearer, Budget::new(64, 4096), 7u32);
    let _ = probe.poll(0);
    let hello = last.lock().unwrap().clone();
    let sid = Header::from_bytes(&hello[..HEADER_LEN]).unwrap().session_id;
    let v1 = v1_datagram(FRAME_TYPE_HELLO, sid, &hello[HEADER_LEN..]);

    let mut server = Session::server(NullBearer, Budget::new(64, 4096));
    let mut events = Vec::new();
    server.handle_datagram(&v1, 7u32, 0, &mut events, None);
    server.handle_datagram(&v1, 7, 0, &mut events, None);
    assert_eq!(version_mismatches(&events), 1, "reported once per peer");

    // The same peer's v2 HELLO is a normal handshake: it
    // negotiates the loopback frame size.
    server.handle_datagram(&hello, 7u32, 0, &mut events, None);
    assert_eq!(
        server.peer_frame_bytes(&7u32),
        64512,
        "the v2 HELLO installed the negotiated frame size"
    );
}

/// An ACK may shrink the frame size (that is the server's offer)
/// but never name more than the client asked for.
#[test]
fn an_ack_naming_more_than_the_client_asked_is_malformed() {
    let mut client = Session::client(NullBearer, Budget::new(64, 4096), 7u32);
    client.set_path_mtu(9000);
    assert_eq!(client.frame_bytes(), 8908, "the client asks for its path's frame");
    let mut events = Vec::new();
    let _ = client.poll(0);
    assert_eq!(client.handshake, HandshakeState::HelloSent);

    let before = client.malformed();
    client.handle_datagram(&hello_ack_datagram_sized(41, 64512), 7, 0, &mut events, None);
    assert_eq!(client.malformed(), before + 1, "counted, not negotiated");
    assert_eq!(client.negotiated_frame_bytes(), None);
    assert_eq!(client.handshake, HandshakeState::HelloSent, "still trying");

    client.handle_datagram(&hello_ack_datagram_sized(41, 4096), 7, 0, &mut events, None);
    assert!(client.established());
    assert_eq!(client.negotiated_frame_bytes(), Some(4096));
    assert_eq!(client.frame_bytes(), 4096);
}

#[test]
fn hello_auth_rejects_missing_and_wrong_token_and_accepts_match() {
    let (server_bearer, server_sends, server_last) = counting_null();
    let mut server = Session::server(server_bearer, Budget::new(64, 4096));
    server.set_auth_token(Some(b"secret".to_vec()));
    let mut events = Vec::new();

    // Missing token HELLO is dropped with no HELLO_ACK.
    let (b_missing, sends_missing, last_missing) = counting_null();
    let mut c_missing = Session::client(b_missing, Budget::new(64, 4096), 7u32);
    let _ = c_missing.poll(0);
    assert_eq!(sends_missing.load(Ordering::Relaxed), 1);
    let hello_missing = last_missing.lock().unwrap().clone();
    server.handle_datagram(&hello_missing, 10u32, 0, &mut events, None);
    let _ = server.poll(0);
    assert_eq!(server.hello_auth_rejected(), 1);
    assert_eq!(server_sends.load(Ordering::Relaxed), 0);

    // Wrong token HELLO is dropped with no HELLO_ACK.
    let (b_wrong, sends_wrong, last_wrong) = counting_null();
    let mut c_wrong = Session::client(b_wrong, Budget::new(64, 4096), 7u32);
    c_wrong.set_auth_token(Some(b"secreT".to_vec()));
    let _ = c_wrong.poll(0);
    assert_eq!(sends_wrong.load(Ordering::Relaxed), 1);
    let hello_wrong = last_wrong.lock().unwrap().clone();
    server.handle_datagram(&hello_wrong, 11u32, 0, &mut events, None);
    let _ = server.poll(0);
    assert_eq!(server.hello_auth_rejected(), 2);
    assert_eq!(server_sends.load(Ordering::Relaxed), 0);

    // Matching token HELLO establishes the session and emits HELLO_ACK.
    let (b_ok, sends_ok, last_ok) = counting_null();
    let mut c_ok = Session::client(b_ok, Budget::new(64, 4096), 7u32);
    c_ok.set_auth_token(Some(b"secret".to_vec()));
    let _ = c_ok.poll(0);
    assert_eq!(sends_ok.load(Ordering::Relaxed), 1);
    let hello_ok = last_ok.lock().unwrap().clone();
    server.handle_datagram(&hello_ok, 12u32, 0, &mut events, None);
    let _ = server.poll(0);
    assert_eq!(server.hello_auth_rejected(), 2);
    assert_eq!(server_sends.load(Ordering::Relaxed), 1);
    let ack = server_last.lock().unwrap().clone();
    assert_eq!(Header::from_bytes(&ack[..HEADER_LEN]).unwrap().type_, FRAME_TYPE_HELLO_ACK);
    c_ok.handle_datagram(&ack, 7u32, 1, &mut events, None);
    assert!(c_ok.established());
}

#[test]
fn hello_without_server_auth_token_accepts_any_client() {
    let mut server = Session::server(NullBearer, Budget::new(64, 4096));
    let mut events = Vec::new();

    let (b_client, _, last_client) = counting_null();
    let mut client = Session::client(b_client, Budget::new(64, 4096), 7u32);
    client.set_auth_token(Some(b"anything".to_vec()));
    let _ = client.poll(0);
    let hello = last_client.lock().unwrap().clone();
    server.handle_datagram(&hello, 20u32, 0, &mut events, None);
    assert_eq!(server.hello_auth_rejected(), 0);
    assert_eq!(server.peer_frame_bytes(&20u32), 64512);
}
