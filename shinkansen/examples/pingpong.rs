//! Two ring-bearer peers talking through the engine. Demonstrates the
//! bearer, the header and the transport accounting; the reactor loop is
//! shown in its own unit tests.

use shinkansen::bearer::BatchIoUring;
use shinkansen::rpc::{HeaderSpec, FRAME_TYPE_DATA, FRAME_TYPE_ACK};
use shinkansen::rpc::header::{Header, HEADER_LEN, VER};

fn main() {
    let server_local: std::net::SocketAddr = "127.0.0.1:0".parse().unwrap();
    let client_local: std::net::SocketAddr = "127.0.0.1:0".parse().unwrap();

    let mut server = BatchIoUring::bind(server_local, 4096).expect("server bind");
    let server_addr = server.local_addr();
    let mut client = BatchIoUring::bind(client_local, 4096).expect("client bind");

    // The client sends a DATA header.
    let header = Header::new(HeaderSpec {
        ver: VER,
        type_: FRAME_TYPE_DATA,
        flags: 0,
        length: HEADER_LEN as u32,
        class: 0,
        hlen: 0,
        session_id: 0xdead_beef,
        packet_number: 1,
    });
    let bytes = header.to_bytes();
    client.send(&bytes, &server_addr).expect("client send");

    // The server receives it.
    let mut buf = [0u8; 256];
    let (n, src) = server
        .poll_recv(&mut buf)
        .expect("server receive")
        .expect("datagram");
    let parsed = Header::from_bytes(&buf[..n]).expect("parse");
    assert!(parsed.check());
    assert_eq!(parsed.packet_number, 1);
    assert_eq!(parsed.session_id, 0xdead_beef);

    // The server replies with an ACK header.
    let ack = Header::new(HeaderSpec {
        ver: VER,
        type_: FRAME_TYPE_ACK,
        flags: 0,
        length: HEADER_LEN as u32,
        class: 0,
        hlen: 0,
        session_id: 0xdead_beef,
        packet_number: 2,
    });
    let bytes = ack.to_bytes();
    server.send(&bytes, &src).expect("server reply");

    let mut buf = [0u8; 256];
    let (n, _src) = client.poll_recv(&mut buf).expect("client recv").unwrap();
    let parsed = Header::from_bytes(&buf[..n]).expect("client parse");
    assert!(parsed.check());

    println!(
        "ping-pong OK: client {} -> server {} -> client {}",
        client.local_addr(),
        server.local_addr(),
        src,
    );
}
