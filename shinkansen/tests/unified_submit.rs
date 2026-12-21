//! Tests for the unified `Session::submit()` API and decoupled reply framing:
//! - small request -> small reply (`Event::Completed`)
//! - small request -> large single-value reply streamed without pre-GRANT
//! - small request -> multi-chunk `HandlerOutcome::Stream` without pre-GRANT
//! - large streamed request -> streamed reply

mod support;

use shinkansen::client::session::Session;
use shinkansen::rpc::dispatch::{Event, HandlerOutcome, Reply, Request, RpcHandler};
use shinkansen::transport::Budget;
use shinkansen::Mutability;
use support::sim::{SimBearer, SimNet};

const SERVER_ID: u32 = 1;
const CLIENT_ID: u32 = 2;

const OP_SMALL: u8 = 0x40;
const OP_LARGE_REPLY: u8 = 0x41;
const OP_MULTI_CHUNK: u8 = 0x42;

const LARGE_BODY_LEN: usize = 128 * 1024;

struct EchoSmall;
impl RpcHandler for EchoSmall {
    fn name(&self) -> &'static str {
        "echo_small"
    }
    fn tag(&self) -> u8 {
        OP_SMALL
    }
    fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
        HandlerOutcome::Reply(Reply::ok(req.payload.to_vec()))
    }
}

struct LargeReply;
impl RpcHandler for LargeReply {
    fn name(&self) -> &'static str {
        "large_reply"
    }
    fn tag(&self) -> u8 {
        OP_LARGE_REPLY
    }
    fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
        let fill = req.payload.first().copied().unwrap_or(0xAB);
        HandlerOutcome::Reply(Reply::ok(vec![fill; LARGE_BODY_LEN]))
    }
}

struct MultiChunk;
impl RpcHandler for MultiChunk {
    fn name(&self) -> &'static str {
        "multi_chunk"
    }
    fn tag(&self) -> u8 {
        OP_MULTI_CHUNK
    }
    fn handle(&mut self, _req: &Request<'_>) -> HandlerOutcome {
        HandlerOutcome::Stream(vec![
            Reply::chunk(b"part-1".to_vec()),
            Reply::chunk(b"part-2".to_vec()),
            Reply::chunk(b"part-3".to_vec()),
        ])
    }
}

fn setup() -> (Session<SimBearer>, Session<SimBearer>) {
    let net = SimNet::shared();
    let server_b = SimBearer::new(&net, SERVER_ID);
    let client_b = SimBearer::new(&net, CLIENT_ID);
    let mut server = Session::server(server_b, Budget::new(64, 1 << 20));
    server.add_handler(Box::new(EchoSmall));
    server.add_handler(Box::new(LargeReply));
    server.add_handler(Box::new(MultiChunk));
    let mut client = Session::client(client_b, Budget::new(64, 1 << 20), SERVER_ID);
    support::drive_handshake(&mut client, &mut server);
    (client, server)
}

#[test]
fn submit_small_to_small_completes() {
    let (mut client, mut server) = setup();
    let rid = client
        .submit(OP_SMALL, 0, 0, b"hello", Mutability::ReadOnlyIdempotent, 5_000, 0)
        .expect("submit");
    let mut got = None;
    for t in 0..32u64 {
        let _ = server.poll(t);
        for ev in client.poll(t) {
            if let Event::Completed { request_id, reply } = ev {
                assert_eq!(request_id, rid);
                got = Some(reply);
            }
        }
        if got.is_some() {
            break;
        }
    }
    assert_eq!(got, Some(Reply::ok(b"hello".to_vec())));
    assert_eq!(client.small_in_flight(), 0);
}

#[test]
fn submit_small_to_large_streamed_reply_without_pregrant() {
    let (mut client, mut server) = setup();
    let rid = client
        .submit(
            OP_LARGE_REPLY,
            0,
            0,
            &[0x5Au8],
            Mutability::ReadOnlyIdempotent,
            5_000,
            0,
        )
        .expect("submit");
    let mut chunks = Vec::new();
    let mut completed = None;
    for t in 0..64u64 {
        let _ = server.poll(t);
        for ev in client.poll(t) {
            match ev {
                Event::StreamChunk { request_id, reply, .. } if request_id == rid => {
                    chunks.push(reply.body());
                }
                Event::StreamCompleted { request_id, delivered } if request_id == rid => {
                    completed = Some(delivered);
                }
                Event::TimedOut { request_id } if request_id == rid => {
                    panic!("small request stalled waiting for streamed reply");
                }
                _ => {}
            }
        }
        if completed.is_some() {
            break;
        }
    }
    assert_eq!(completed, Some(1));
    assert_eq!(chunks.len(), 1);
    assert_eq!(chunks[0].len(), LARGE_BODY_LEN);
    assert!(chunks[0].iter().all(|&b| b == 0x5A));
    assert_eq!(client.small_in_flight(), 0);
}

#[test]
fn submit_small_to_multi_chunk_stream_without_pregrant() {
    let (mut client, mut server) = setup();
    let rid = client
        .submit(OP_MULTI_CHUNK, 0, 0, b"go", Mutability::Mutating, 5_000, 0)
        .expect("submit");
    let mut chunks = Vec::new();
    let mut completed = None;
    for t in 0..64u64 {
        let _ = server.poll(t);
        for ev in client.poll(t) {
            match ev {
                Event::StreamChunk { request_id, reply, .. } if request_id == rid => {
                    chunks.push(reply.body());
                }
                Event::StreamCompleted { request_id, delivered } if request_id == rid => {
                    completed = Some(delivered);
                }
                Event::TimedOut { request_id } if request_id == rid => {
                    panic!("small request stalled on multi-chunk stream");
                }
                _ => {}
            }
        }
        if completed.is_some() {
            break;
        }
    }
    assert_eq!(completed, Some(3));
    assert_eq!(
        chunks,
        vec![b"part-1".to_vec(), b"part-2".to_vec(), b"part-3".to_vec()]
    );
    assert_eq!(client.small_in_flight(), 0);
}

#[test]
fn submit_large_request_to_streamed_reply() {
    let (mut client, mut server) = setup();
    let big_req = vec![0x3Cu8; LARGE_BODY_LEN];
    let rid = client
        .submit(
            OP_LARGE_REPLY,
            0,
            0,
            &big_req,
            Mutability::ReadOnlyIdempotent,
            5_000,
            0,
        )
        .expect("submit");
    let mut chunks = Vec::new();
    let mut completed = None;
    for t in 0..128u64 {
        let _ = server.poll(t);
        for ev in client.poll(t) {
            match ev {
                Event::StreamChunk { request_id, reply, .. } if request_id == rid => {
                    chunks.push(reply.body());
                }
                Event::StreamCompleted { request_id, delivered } if request_id == rid => {
                    completed = Some(delivered);
                }
                _ => {}
            }
        }
        if completed.is_some() {
            break;
        }
    }
    assert_eq!(completed, Some(1));
    assert_eq!(chunks.len(), 1);
    assert_eq!(chunks[0].len(), LARGE_BODY_LEN);
    assert!(chunks[0].iter().all(|&b| b == 0x3C));
}
