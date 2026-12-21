//! A minimal benchmark: N rounds of a ping-pong through the ring bearer.
//!
//! No HdrHistogram, no parallelism, no output formatting beyond
//! ops/sec and an average round trip over loopback.

use shinkansen::bearer::BatchIoUring;
use shinkansen::rpc::header::{Header, VER};
use shinkansen::rpc::{HeaderSpec, FRAME_TYPE_DATA, FRAME_TYPE_ACK};
use std::net::SocketAddr;
use std::time::Instant;

const ROUNDS: u32 = 50;

fn main() {
    // Server and client over loopback.
    let server_local: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let client_local: SocketAddr = "127.0.0.1:0".parse().unwrap();

    let mut server = BatchIoUring::bind(server_local, 2048).expect("server bind");
    let server_set = server.local_addr();
    let mut client = BatchIoUring::bind(client_local, 2048).expect("client bind");
    let _client_set = client.local_addr();

    let start = Instant::now();
    let mut rtt_sum_us: u128 = 0;

    for round in 0..ROUNDS {
        let client_header = Header::new(HeaderSpec {
            ver: VER,
            type_: FRAME_TYPE_DATA,
            flags: 0,
            length: shinkansen::rpc::header::HEADER_LEN as u32,
            class: 0,
            hlen: 0,
            session_id: 0xdead,
            packet_number: round as u64,
        });
        let t0 = Instant::now();
        client.send(&client_header.to_bytes(), &server_set).expect("client send");

        // Server receives the client's DATA frame...
        let mut buf = [0u8; 64];
        let (n, src) = server.poll_recv(&mut buf).expect("server recv").expect("server datagram");
        let parsed = Header::from_bytes(&buf[..n]).expect("server parse");
        assert!(parsed.check());

        // ...replies with an ACK header...
        let reply = Header::new(HeaderSpec {
            ver: VER,
            type_: FRAME_TYPE_ACK,
            flags: 0,
            length: shinkansen::rpc::header::HEADER_LEN as u32,
            class: 0,
            hlen: 0,
            session_id: 0xdead,
            packet_number: parsed.packet_number.wrapping_add(1),
        });
        server.send(&reply.to_bytes(), &src).expect("server reply");

        // ...and the client receives and verifies the reply.
        let (n2, _) = client.poll_recv(&mut buf).expect("client recv").expect("client reply");
        let parsed2 = Header::from_bytes(&buf[..n2]).expect("client parse");
        assert!(parsed2.check());

        rtt_sum_us += t0.elapsed().as_micros();
    }

    let elapsed = start.elapsed();
    let avg_rtt_us = rtt_sum_us / ROUNDS as u128;
    let ops_per_sec = ROUNDS as f64 / elapsed.as_secs_f64();

    println!(
        "ping-pong benchmark: {} rounds in {:?}: {:.0} ops/sec, avg RTT {:.2} us",
        ROUNDS,
        elapsed,
        ops_per_sec,
        avg_rtt_us as f64,
    );
}
