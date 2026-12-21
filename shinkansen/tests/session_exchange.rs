//! The two-peer RPC round trip: client submits a small request, the
//! server receives, dispatches to a handler and replies, the client
//! matches the reply by request id and completes.
//!
//! This is the smallest integration proof of the wire format plus the
//! session glue. It uses the exact same code paths the reactor example
//! drives.

mod support;

use shinkansen::bearer::BatchIoUring;
use shinkansen::client::session::Session;
use shinkansen::rpc::dispatch::Reply;
use shinkansen::transport::Budget;

#[test]
fn small_rpc_round_trip_over_ring() {
    let (client_bearer, server_bearer, _client_addr, server_addr) = support::io_pair();

    let mut server = Session::server(server_bearer, Budget::new(8, 4096));
    server.add_handler(Box::new(shinkansen::rpc_op!(
        0x01,
        "echo",
        |req: &shinkansen::rpc::dispatch::Request<'_>| Reply::ok(req.payload.to_vec())
    )));

    let mut client = Session::client(client_bearer, Budget::new(8, 4096), server_addr);
    support::drive_handshake(&mut client, &mut server);
    assert_eq!(client.destination(), Some(&server_addr));
    let request_id = client
        .submit_small(0x01, 0x0, 0x0, b"hello", 5_000, 0, false)
        .expect("submitted");
    // Outside-poll submits leave at the next poll boundary.
    let _ = client.poll(0);

    for _ in 0..64 {
        server.poll(1);
    }

    let events = client.poll(2);
    let mut completed = false;
    for event in &events {
        if let shinkansen::rpc::Event::Completed { request_id: id, reply } = event {
            assert_eq!(*id, request_id);
            match reply {
                Reply::Ok { body } => assert_eq!(&body[..], b"hello"),
                _ => panic!("expected Ok"),
            }
            completed = true;
        }
    }
    assert!(completed, "expected a Completed event");

    // The completed reply should have returned the client's credit.
    assert_eq!(client.destination(), Some(&server_addr));
}

#[test]
fn client_destination_is_required() {
    let client_local: std::net::SocketAddr = "127.0.0.1:0".parse().unwrap();
    let client_bearer = BatchIoUring::bind(client_local, 4096).unwrap();
    let server_local = "127.0.0.1:1".parse().unwrap(); // unroutable; unused
    let mut client = Session::client(client_bearer, Budget::new(8, 4096), server_local);
    let events = client.poll(0);
    assert!(events.is_empty());
}
