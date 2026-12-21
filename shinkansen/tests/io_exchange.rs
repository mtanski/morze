//! The two-peer loop: client sends, server receives and replies, client
//! receives and acks. This is the smallest end-to-end proof that the
//! reactor pieces work together over real sockets.

mod support;

use shinkansen::rpc::header::{Header, HEADER_LEN, VER};
use shinkansen::rpc::{HeaderSpec, FRAME_TYPE_ACK, FRAME_TYPE_DATA};

#[test]
fn client_sends_and_server_receives_and_replies() {
    let (mut client, mut server, _caddr, server_addr) = support::io_pair();

    // The client sends a DATA header.
    let header = Header::new(HeaderSpec {
        ver: VER,
        type_: FRAME_TYPE_DATA,
        flags: 0,
        length: HEADER_LEN as u32,
        class: 0,
        hlen: 0,
        session_id: 0xdead,
        packet_number: 1,
    });
    let bytes = header.to_bytes();
    client.send(&bytes, &server_addr).expect("client send");

    let mut buf = [0u8; 64];
    let (n, src) = server.poll_recv(&mut buf).expect("recv").expect("datagram");
    let parsed = Header::from_bytes(&buf[..n]).expect("parse");
    assert!(parsed.check());
    assert_eq!(parsed.type_, FRAME_TYPE_DATA);
    assert_eq!(parsed.packet_number, 1);

    // The server replies with an ACK header.
    let reply = Header::new(HeaderSpec {
        ver: VER,
        type_: FRAME_TYPE_ACK,
        flags: 0,
        length: HEADER_LEN as u32,
        class: 0,
        hlen: 0,
        session_id: 0xdead,
        packet_number: 2,
    });
    let bytes = reply.to_bytes();
    server.send(&bytes, &src).expect("server reply");

    let (n, _) = client.poll_recv(&mut buf).expect("client recv").expect("reply");
    let parsed = Header::from_bytes(&buf[..n]).expect("client parse");
    assert!(parsed.check());
    assert_eq!(parsed.type_, FRAME_TYPE_ACK);
}
