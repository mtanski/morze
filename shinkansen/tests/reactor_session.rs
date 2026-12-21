//! The two-peer RPC round trip through the reactor: a client session and a
//! server session, both wrapped in shinkansen::reactor::drive and driven by
//! one Engine -- no plain poll loop, no manual session.poll calls.

mod support;

use shinkansen::client::Session;
use shinkansen::reactor::{drive, Engine};
use shinkansen::rpc::dispatch::Reply;
use shinkansen::transport::Budget;

#[test]
fn a_two_peer_round_trip_completes_through_the_reactor() {
    let (client_bearer, server_bearer, _caddr, server_addr) = support::io_pair();

    let mut server = Session::server(server_bearer, Budget::new(64, 65536));
    server.add_handler(Box::new(shinkansen::rpc_op!(
        0x01,
        "echo",
        |req: &shinkansen::rpc::dispatch::Request<'_>| {
            Reply::ok(req.payload.to_vec())
        }
    )));

    let mut client = Session::client(client_bearer, Budget::new(64, 65536), server_addr);
    support::drive_handshake(&mut client, &mut server);
    let request_id = client
        .submit_small(0x01, 0x0, 0x0, b"hello", 0, 0, false)
        .expect("submitted");

    let (server_events, _rx_server) = std::sync::mpsc::channel();
    let (client_events, rx_client) = std::sync::mpsc::channel();

    let mut engine = Engine::new();
    engine.exec.spawn(drive(server, server_events));
    engine.exec.spawn(drive(client, client_events));

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let mut completed = false;

    while std::time::Instant::now() < deadline && !completed {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        let outcome = engine.poll(now_ms);
        assert_eq!(outcome.tasks_polled, 2, "each tick must drive both sessions");
        let Ok(event) = rx_client.recv_timeout(std::time::Duration::from_millis(10)) else {
            continue;
        };
        if let shinkansen::rpc::Event::Completed { request_id: id, reply } = event {
            assert_eq!(id, request_id);
            match reply {
                Reply::Ok { body } => assert_eq!(&body[..], b"hello"),
                _ => panic!("expected Ok"),
            }
            completed = true;
        }
    }

    assert!(completed, "expected a Completed event through the reactor");
}
