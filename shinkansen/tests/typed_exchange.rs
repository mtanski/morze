//! The typed authoring layer end to end: `service!`-generated
//! server registration and client calls over a real ring pair
//! (docs/network/rpc-layer.md). Covers the runtime paths the
//! compiler cannot see: server errors, malformed payloads, unknown
//! tags (dispatch layer), deadlines, and buffered streaming.

mod support;

use shinkansen::bearer::BatchIoUring;
use shinkansen::client::session::{Session, SubmitError};
use shinkansen::rpc::service::{ClientError, ServiceError, StreamNext, CODE_DECODE, CODE_HANDLER};
use shinkansen::rpc::typed::{Decodable, Encodable};
use shinkansen::service;
use std::time::Duration;

/// The service's own error type (the archived findings): codes distinguish "not found"
/// from other handler failures without parsing the message text.
#[derive(Debug, Clone, PartialEq, Eq)]
enum StoreError {
    NotFound,
    /// A runtime-parameterized error: a service can carry its own
    /// code and message values (unused here; the shape is the point).
    #[allow(dead_code)]
    Custom(u16, String),
}

impl ServiceError for StoreError {
    fn code(&self) -> u16 {
        match self {
            StoreError::NotFound => 0x0F10,
            StoreError::Custom(code, _) => *code,
        }
    }
    fn message(&self) -> String {
        match self {
            StoreError::NotFound => "not found".to_string(),
            StoreError::Custom(_, m) => m.clone(),
        }
    }
}

service! {
    service store {
        rpc get(tag = 0x10, error crate::StoreError) -> (crate::GetReq, crate::GetReply);
        stream list as list_each(tag = 0x11, error crate::StoreError) -> (crate::ListReq, crate::ListReply);
    }
}

/// A typed request: u32 tenant id + name.
#[derive(Debug)]
struct GetReq {
    id: u32,
    name: String,
}

impl Encodable for GetReq {
    fn encode(&self, out: &mut Vec<u8>) {
        self.id.encode(out);
        self.name.encode(out);
    }
    fn encoded_len(&self) -> usize {
        self.id.encoded_len() + self.name.encoded_len()
    }
}

impl Decodable for GetReq {
    fn decode(bytes: &[u8]) -> Option<(Self, usize)> {
        let (id, n) = u32::decode(bytes)?;
        let (name, m) = String::decode(&bytes[n..])?;
        Some((Self { id, name }, n + m))
    }
}

/// A typed reply echoing the request.
#[derive(Debug)]
struct GetReply {
    id: u32,
    upper: String,
}

impl Encodable for GetReply {
    fn encode(&self, out: &mut Vec<u8>) {
        self.id.encode(out);
        self.upper.encode(out);
    }
    fn encoded_len(&self) -> usize {
        self.id.encoded_len() + self.upper.encoded_len()
    }
}

impl Decodable for GetReply {
    fn decode(bytes: &[u8]) -> Option<(Self, usize)> {
        let (id, n) = u32::decode(bytes)?;
        let (upper, m) = String::decode(&bytes[n..])?;
        Some((Self { id, upper }, n + m))
    }
}

/// Streaming request: how many numbered chunks.
#[derive(Debug)]
struct ListReq(u32);

impl Encodable for ListReq {
    fn encode(&self, out: &mut Vec<u8>) {
        self.0.encode(out);
    }
    fn encoded_len(&self) -> usize {
        4
    }
}

impl Decodable for ListReq {
    fn decode(bytes: &[u8]) -> Option<(Self, usize)> {
        let (v, n) = u32::decode(bytes)?;
        Some((ListReq(v), n))
    }
}

#[derive(Debug)]
struct ListReply(u32);

impl Encodable for ListReply {
    fn encode(&self, out: &mut Vec<u8>) {
        self.0.encode(out);
    }
    fn encoded_len(&self) -> usize {
        4
    }
}

impl Decodable for ListReply {
    fn decode(bytes: &[u8]) -> Option<(Self, usize)> {
        let (v, n) = u32::decode(bytes)?;
        Some((ListReply(v), n))
    }
}

/// Wall-clock milliseconds, the clock these UDP tests run on.
fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn pair() -> (Session<BatchIoUring>, Session<BatchIoUring>) {
    let (client_bearer, server_bearer, _caddr, server_addr) = support::io_pair();
    let mut server = Session::server(server_bearer, shinkansen::transport::Budget::new(64, 4096));
    let mut client = Session::client(client_bearer, shinkansen::transport::Budget::new(16, 4096), server_addr);
    support::drive_handshake(&mut client, &mut server);
    (server, client)
}

/// Run the server poll loop on a background thread while the
/// foreground does the typed client call (the client loop polls its
/// own session). The closure runs inside the pump window; the server
/// is returned when the window closes.
///
/// The pump stops as soon as `body` returns (stop flag), not at
/// the end of the nominal window: the window is only a bound for
/// a stuck body. Before the flag, `join` burned the full real
/// 2000ms per test in 1ms sleeps -- the largest single cost in
/// the test suite and the reason `validate.sh` felt slow.
fn with_server_pump<R>(
    server: Session<BatchIoUring>,
    ms: u64,
    body: impl FnOnce() -> R,
) -> (R, Session<BatchIoUring>) {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    let stop = Arc::new(AtomicBool::new(false));
    let pump_stop = Arc::clone(&stop);
    let end = std::time::Instant::now() + Duration::from_millis(ms);
    let handle = std::thread::spawn(move || {
        let mut server = server;
        while std::time::Instant::now() < end && !pump_stop.load(Ordering::Relaxed) {
            server.poll(0);
            std::thread::sleep(Duration::from_millis(1));
        }
        server
    });
    let result = body();
    stop.store(true, Ordering::Relaxed);
    let server = handle.join().unwrap();
    (result, server)
}

#[test]
fn typed_small_rpc_round_trip() {
    let (mut server, mut client_session) = pair();
    store::Server
        .get(&mut server, |req: &GetReq| -> Result<GetReply, StoreError> {
            Ok(GetReply {
                id: req.id,
                upper: req.name.to_uppercase(),
            })
        })
        .add_to(&mut server);

    // The typed call loop owns the client; the server pumps on a
    // thread for the call's duration. Both sides run on wall-clock
    // milliseconds (the server stamps dedup entries with poll's
    // now_ms), so the client passes the real clock, not 0.
    let (rep, _server) = with_server_pump(server, 2000, || {
        let mut client = store::Client::new(&mut client_session).unwrap();
        client
            .get(
                7,
                1,
                &GetReq {
                    id: 42,
                    name: "shinkansen".to_string(),
                },
                Duration::from_secs(2),
                now_ms(),
            )
            .expect("typed call must complete")
    });
    assert_eq!(rep.id, 42);
    assert_eq!(rep.upper, "SHINKANSEN");
}

#[test]
fn typed_handler_error_surfaces_with_the_service_error_code() {
    // the archived finding: the hook's typed error decides the wire code, so "not
    // found" arrives as 0x0F10 without parsing the message.
    let (mut server, mut client_session) = pair();
    store::Server
        .get(&mut server, |_req: &GetReq| -> Result<GetReply, StoreError> {
            Err(StoreError::NotFound)
        })
        .add_to(&mut server);

    let (err, _server) = with_server_pump(server, 2000, || {
        let mut client = store::Client::new(&mut client_session).unwrap();
        client
            .get(7, 1, &GetReq { id: 1, name: "x".into() }, Duration::from_secs(2), now_ms())
            .expect_err("handler error must surface")
    });
    assert_eq!(
        err,
        ClientError::Server {
            code: 0x0F10,
            message: "not found".to_string(),
        }
    );
}

#[test]
fn typed_handler_string_error_keeps_the_handler_code() {
    // String implements ServiceError with CODE_HANDLER: a service can
    // start with String and grow a real error enum later.
    let (mut server, mut client_session) = pair();
    service! {
        service stringly {
            rpc get(tag = 0x20, error String) -> (crate::GetReq, crate::GetReply);
        }
    }
    stringly::Server
        .get(&mut server, |_req: &GetReq| -> Result<GetReply, String> {
            Err("boom".to_string())
        })
        .add_to(&mut server);

    let (err, _server) = with_server_pump(server, 2000, || {
        let mut client = stringly::Client::new(&mut client_session).unwrap();
        // Type pairing is baked in: get takes GetReq, returns GetReply.
        client
            .get(7, 1, &GetReq { id: 1, name: "x".into() }, Duration::from_secs(2), now_ms())
            .expect_err("handler error must surface")
    });
    assert_eq!(
        err,
        ClientError::Server {
            code: CODE_HANDLER,
            message: "boom".to_string(),
        }
    );
}

#[test]
fn typed_handler_rejects_malformed_payload_with_decode_code() {
    let (mut server, client_session) = pair();
    store::Server
        .get(&mut server, |_req: &GetReq| -> Result<GetReply, StoreError> {
            panic!("hook must never see a malformed payload");
        })
        .add_to(&mut server);

    // Send raw garbage under the service tag with a raw session call.
    // Using the typed client with a well-formed request cannot make
    // garbage, so submit the malformed payload through the inner
    // session directly.
    let mut raw_session = client_session;
    let mut payload = Vec::new();
    // A length prefix claiming 100 bytes, only 3 present: decode fails.
    payload.extend_from_slice(&100u32.to_le_bytes());
    payload.extend_from_slice(b"abc");
    raw_session
        .submit_small(0x10, 7, 1, &payload, 2000, 0, false).unwrap();
    // Pump both sides until the client gets the error reply, and pin
    // WHICH reply: the decode failure must be CODE_DECODE, not the
    // handler code: the mutant must not pass here.
    let (reply, _server) = with_server_pump(server, 2000, || {
        for _ in 0..2000 {
            for event in raw_session.poll(0) {
                if let shinkansen::rpc::dispatch::Event::Completed { reply, .. } = event {
                    return Some(reply);
                }
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        None
    });
    let reply = reply.expect("the decode-failure error reply must arrive");
    assert_eq!(reply.code(), CODE_DECODE, "a malformed payload is CODE_DECODE");
    assert_eq!(reply.status(), shinkansen::rpc::dispatch::STATUS_ERROR);
}

#[test]
fn service_client_wraps_server_session_as_rejection() {
    let (_server, mut _client) = pair();
    let server_session = {
        let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
        Session::server(bearer, shinkansen::transport::Budget::new(64, 4096))
    };
    let mut server_session = server_session;
    let err = match store::Client::new(&mut server_session) {
        Err(e) => e,
        Ok(_) => panic!("server session must be rejected"),
    };
    assert_eq!(err, SubmitError::WrongDirection);
}

#[test]
fn typed_streaming_incremental_delivers_in_order_and_can_stop_early() {
    // The typed per-message surface: each reply arrives through the
    // callback as it is delivered, in stream order, and StreamNext::
    // Stop cancels the rest -- the consumer keeps what it collected
    // and the session's window is released (rpc-layer.md section 6).
    let (mut server, mut client_session) = pair();
    store::Server
        .list(&mut server, |req: &ListReq| -> Result<Vec<ListReply>, StoreError> {
            Ok((1..=req.0).map(ListReply).collect())
        })
        .add_to(&mut server);

    // Full consumption: order 1..5, same content as the buffered form.
    let (seen, _server) = with_server_pump(server, 2000, || {
        let mut collected = Vec::new();
        {
            let mut client = store::Client::new(&mut client_session).unwrap();
            client
                .list_each(7, 1, &ListReq(5), Duration::from_secs(2), now_ms(), |reply, meta| {
                    assert_eq!(meta.message_seq, (meta.delivered + 1) as u32, "in-order delivery");
                    assert_eq!(meta.delivered, collected.len());
                    collected.push(reply.0);
                    StreamNext::Continue
                })
                .expect("incremental stream must complete");
        }
        collected
    });
    assert_eq!(
        seen,
        vec![1, 2, 3, 4, 5],
        "messages arrive in stream order"
    );

    // Early stop: ask for 5, take 2, cancel the rest. The server's
    // window is 2, so at Stop time messages 3..5 are still in the
    // server's outbox -- the cancel must release the client's entry
    // and credit right here (a mutant that returns without cancelling
    // leaks both). The consumer's two messages stand, and a fresh
    // stream can start (a cancelled stream must not wedge the session).
    let (client_bearer, server_bearer, _caddr, server_addr) = support::io_pair();
    let mut server = Session::server(server_bearer, shinkansen::transport::Budget::new(2, 4096));
    store::Server
        .list(&mut server, |req: &ListReq| -> Result<Vec<ListReply>, StoreError> {
            Ok((1..=req.0).map(ListReply).collect())
        })
        .add_to(&mut server);
    // A fresh client pointed at THIS server (the part-1 session's
    // destination is the old, now-dead port).
    let mut client_session = Session::client(client_bearer, shinkansen::transport::Budget::new(16, 4096), server_addr);
    // Establish before the pump thread takes the server (the
    // typed submit path surfaces Handshake rather than waiting).
    support::drive_handshake(&mut client_session, &mut server);
    let (stopped, _server) = with_server_pump(server, 2000, || {
        let mut collected = Vec::new();
        {
            let mut client = store::Client::new(&mut client_session).unwrap();
            client
                .list_each(7, 1, &ListReq(5), Duration::from_secs(2), now_ms(), |reply, _meta| {
                    collected.push(reply.0);
                    if collected.len() == 2 {
                        StreamNext::Stop
                    } else {
                        StreamNext::Continue
                    }
                })
                .expect("early-stopped stream returns Ok");
        }
        collected
    });
    assert_eq!(stopped, vec![1, 2], "Stop keeps the messages delivered so far");
    assert_eq!(client_session.flow_outstanding(), 0, "the cancel released the credits");
    assert_eq!(client_session.in_flight_count(), 0, "the entry is gone");
}

#[test]
fn typed_unknown_tag_surfaces_as_unknown_op_error() {
    // the missing path (the archived findings): a typed call to a server with no handler
    // for the tag gets the session's UnknownOp reply, surfaced.
    let (mut server, mut client_session) = pair();
    // Register nothing: store::Server with no hooks, added anyway.
    store::Server.add_to(&mut server);
    let (err, _server) = with_server_pump(server, 2000, || {
        let mut client = store::Client::new(&mut client_session).unwrap();
        client
            .get(7, 1, &GetReq { id: 1, name: "x".into() }, Duration::from_secs(2), now_ms())
            .expect_err("unknown op must surface as an error")
    });
    assert_eq!(
        err,
        ClientError::Server {
            code: shinkansen::rpc::dispatch::CODE_UNKNOWN_OP,
            message: "unknown op".to_string(),
        }
    );
}

#[test]
fn typed_deadline_times_out_cleanly() {
    // No server handler: the request is never answered. (The server
    // session is dropped; the client is alone with its clock.)
    let (server, mut client_session) = pair();
    drop(server);
    let mut client = store::Client::new(&mut client_session).unwrap();
    let err = client
        .get(7, 1, &GetReq { id: 1, name: "x".into() }, Duration::from_millis(300), now_ms())
        .expect_err("unanswered call must time out");
    assert_eq!(err, ClientError::TimedOut);
    // the timeout must not wedge the session. The call's own
    // clock cancelled the entry, so the credit is back and a fresh
    // submit is accepted even though the session never polled a
    // now_ms past the first deadline.
    assert_eq!(client_session.flow_outstanding(), 0, "cancel must release the credit");
    assert_eq!(client_session.in_flight_count(), 0, "cancel must drop the in-flight entry");
    let mut client = store::Client::new(&mut client_session).unwrap();
    let err2 = client
        .get(7, 1, &GetReq { id: 2, name: "y".into() }, Duration::from_millis(100), now_ms())
        .expect_err("second unanswered call must also time out");
    assert_eq!(err2, ClientError::TimedOut);
}

#[test]
fn decode_code_is_distinct_from_handler_code() {
    // The layered codes: dispatch owns 0xFFFF, this layer owns
    // decode + handler. Guard the constants so error-mapping tests
    // cannot drift.
    assert_ne!(CODE_DECODE, CODE_HANDLER);
    assert_ne!(CODE_DECODE, shinkansen::rpc::dispatch::CODE_UNKNOWN_OP);
}
