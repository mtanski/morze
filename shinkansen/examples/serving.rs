//! The serving example: a crude server and a client, driven by a plain
//! `while` loop that polls both sessions once per tick, talking a small
//! RPC over localhost UDP. The reactor-driven equivalent of this shape
//! is `examples/iouring_batch_bench.rs` (`reactor::drive`); this one
//! stays deliberately manual to show the bare session/bearer seam.
//!
//! This is the first thing `snode` builds on: the session owns the
//! transport state machine, the bearer owns the socket.
//!
//! Run:
//!   cargo run --example serving

use std::net::SocketAddr;
use std::time::Instant;

use shinkansen::bearer::BatchIoUring;
use shinkansen::client::Session;
use shinkansen::rpc::dispatch::{Event, Reply};
use shinkansen::rpc_op;
use shinkansen::transport::Budget;

fn main() {
    let server_local: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let client_local: SocketAddr = "127.0.0.1:0".parse().unwrap();

    let server_bearer = BatchIoUring::bind(server_local, 4096).expect("server bind");
    let server_addr = server_bearer.local_addr();
    let client_bearer = BatchIoUring::bind(client_local, 4096).expect("client bind");
    let _client_addr = client_bearer.local_addr();

    let mut server = Session::server(server_bearer, Budget::new(64, 4096));
    server.add_handler(Box::new(rpc_op!(
        0x01,
        "echo",
        |req: &shinkansen::rpc::dispatch::Request<'_>| Reply::ok(req.payload.to_vec())
    )));

    let mut client = Session::client(client_bearer, Budget::new(8, 4096), server_addr);

    // One clock: the wire deadline is now_ms + relative
    // deadline, and the same clock drives poll. The session has no
    // clock of its own; examples pass wall-clock ms like an engine
    // would.
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let request_id = client
        .submit_small(0x01, 0x0, 0x0, b"hello from the serving example", 5_000, now_ms, false)
        .expect("submitted");
    println!("serving example: request id {:#x} submitted", request_id);

    let deadline = Instant::now() + std::time::Duration::from_secs(10);
    let mut completed = false;
    while Instant::now() < deadline && !completed {
        let _ = server.poll(now_ms);
        for event in client.poll(now_ms) {
            match event {
                Event::Completed { reply, .. } => match reply {
                    Reply::Ok { body } => {
                        println!("serving example: reply: {:?}", String::from_utf8_lossy(&body));
                        completed = true;
                    }
                    Reply::Err { code, message } => {
                        println!("serving example: error (code={}, msg={})", code, message);
                    }
                    Reply::Chunk { .. } | Reply::ChunkErr { .. } => {
                        unreachable!("a small op never streams chunks")
                    }
                },
                Event::StreamChunk { .. } => {}
                Event::StreamCompleted { .. } => {}
                Event::TimedOut { .. } => {
                    println!("serving example: request timed out");
                }
                Event::Answered { .. } => {}
                Event::HandshakeFailed { reason } => {
                    panic!("serving example: handshake failed: {reason:?}");
                }
            }
        }
        std::thread::yield_now();
    }

    if !completed {
        panic!("serving example: no completion within 10s");
    }

    println!("serving example OK");
}
