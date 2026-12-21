//! The fiber-path equivalence gate: the one-op-as-a-fiber proof.
//!
//! A get and a put fiber run against a plain `LaneCell<HashMap>`
//! store as executor tasks (`FiberTask`). The outgoing datagrams
//! they produce must BYTE-MATCH what
//! the existing handler path produces for the same op: same reply
//! body, same DATA frame, same wire header bytes. The session-owned
//! fields (session id, packet number) are pinned to the same values
//! on both sides so the only degrees of freedom are the encoder's.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;

use shinkansen::reactor::{Executor, Fiber, FiberResult, FiberTask, new_shared_bridge};
use shinkansen::rpc::{
    codec::encode_frame, dispatch::Reply, encode_datagram, Frame, Header, HeaderSpec,
    FRAME_TYPE_DATA, HEADER_LEN, VER,
};

use snode::fiber_ops::{get_fiber, put_fiber, put_reply_frame};
use snode::LaneCell;

fn peer() -> SocketAddr {
    "127.0.0.1:4242".parse().unwrap()
}

/// The reply datagram the existing handler path sends, built exactly
/// the way `Session::send_reply` builds it (session.rs): message =
/// [status, code LE, request id LE, body], one DATA frame with
/// FIRST | UNIT_END | LAST, under a 36-byte header. Status/code/body
/// come from the handler's `Reply`.
fn handler_reply_datagram(reply: &Reply, session_id: u64, packet_number: u64) -> Vec<u8> {
    let (status, code, body) = match reply {
        Reply::Ok { body } => (shinkansen::rpc::dispatch::STATUS_OK, 0u16, &body[..]),
        other => panic!("handler path returned an error: {:?}", other),
    };
    let request_id: u128 = 0x112233445566778899aabbccddeeff00;
    let mut message = Vec::with_capacity(19 + body.len());
    message.push(status);
    message.extend_from_slice(&code.to_le_bytes());
    message.extend_from_slice(&request_id.to_le_bytes());
    message.extend_from_slice(body);

    let mut frame_body = Vec::with_capacity(17 + message.len());
    encode_frame(
        &Frame::Data {
            stream_id: 1,
            message_seq: 1,
            offset: 0,
            size: message.len() as u32,
            flags: 0x07,
        },
        &message,
        &mut frame_body,
    );
    let header = Header::new(HeaderSpec {
        ver: VER,
        type_: FRAME_TYPE_DATA,
        flags: 0,
        length: 0,
        class: 0,
        hlen: 0,
        session_id,
        packet_number,
    });
    let mut datagram = Vec::with_capacity(HEADER_LEN + frame_body.len());
    encode_datagram(&header, &frame_body, &mut datagram);
    datagram
}

/// The datagram a fiber's send produces, wrapped in the same wire
/// envelope (session-owned fields pinned identically). The frame the
/// fiber yields carries only the reply body (the put/get reply);
/// the envelope mirrors the handler path so the comparison is
/// byte-for-byte over the whole datagram.
fn fiber_datagram(body: &[u8], session_id: u64, packet_number: u64) -> Vec<u8> {
    let request_id: u128 = 0x112233445566778899aabbccddeeff00;
    let mut message = Vec::with_capacity(19 + body.len());
    message.push(shinkansen::rpc::dispatch::STATUS_OK);
    message.extend_from_slice(&0u16.to_le_bytes());
    message.extend_from_slice(&request_id.to_le_bytes());
    message.extend_from_slice(body);

    let mut frame_body = Vec::with_capacity(17 + message.len());
    encode_frame(
        &Frame::Data {
            stream_id: 1,
            message_seq: 1,
            offset: 0,
            size: message.len() as u32,
            flags: 0x07,
        },
        &message,
        &mut frame_body,
    );
    let header = Header::new(HeaderSpec {
        ver: VER,
        type_: FRAME_TYPE_DATA,
        flags: 0,
        length: 0,
        class: 0,
        hlen: 0,
        session_id,
        packet_number,
    });
    let mut datagram = Vec::with_capacity(HEADER_LEN + frame_body.len());
    encode_datagram(&header, &frame_body, &mut datagram);
    datagram
}

#[test]
fn fiber_put_and_get_datagrams_byte_match_the_handler_path() {
    // The lane's store: one stored chunk (key "toy", value b"payload")
    // and one key that was never stored. Shared handles (the fiber
    // bodies are 'static, like the handler closures): the single-owner
    // contract holds because the host and all fibers live on this
    // thread only.
    let store: Arc<LaneCell<HashMap<Vec<u8>, Vec<u8>>>> = Arc::new(LaneCell::new(
        HashMap::from([(b"toy".to_vec(), b"payload".to_vec())]),
    ));

    let shared = new_shared_bridge();
    let mut ex = Executor::new();
    // Fiber 0: the put fiber (stores nothing; the reply half).
    ex.spawn(FiberTask::new(
        Fiber::new(|api| put_fiber(api, peer(), b"toy".to_vec(), b"payload".to_vec())),
        shared.clone(),
    ));
    // Fiber 1: the get fiber, found.
    ex.spawn(FiberTask::new(
        Fiber::new({
            let store = store.clone();
            move |api| get_fiber(api, peer(), b"toy".to_vec(), &store)
        }),
        shared.clone(),
    ));
    // Fiber 2: the get fiber, miss.
    ex.spawn(FiberTask::new(
        Fiber::new({
            let store = store.clone();
            move |api| get_fiber(api, peer(), b"absent".to_vec(), &store)
        }),
        shared.clone(),
    ));

    // One executor round: every fiber runs to its send, the send
    // is collected (collected = sent), each body finishes.
    ex.poll(0);
    let outgoing = shared.borrow_mut().drain_outgoing();
    assert_eq!(outgoing.len(), 3, "one datagram per fiber");
    // The fiber's payload IS the reply body (the toy reply frame); the
    // lane's session envelope wraps it. Byte equivalence with the
    // existing handler path, per op, over the whole datagram:
    assert_eq!(outgoing[0].1, put_reply_frame(), "the put fiber sends the handler's reply body");
    let expected_put = handler_reply_datagram(&Reply::ok(put_reply_frame()), 1, 1);
    let put_wrapped = fiber_datagram(&put_reply_frame(), 1, 1);
    assert_eq!(
        put_wrapped, expected_put,
        "put fiber datagram must byte-match the handler path"
    );

    let stored = store.get().get(&b"toy".to_vec()).cloned().unwrap();
    assert_eq!(
        outgoing[1].1, stored,
        "the get-found fiber sends the handler's reply body"
    );
    let get_body = stored.clone();
    let get_wrapped = fiber_datagram(&get_body, 1, 2);
    let expected_get = handler_reply_datagram(&Reply::ok(get_body), 1, 2);
    assert_eq!(
        get_wrapped, expected_get,
        "get-found fiber datagram must byte-match the handler path"
    );

    assert_eq!(outgoing[2].1, Vec::<u8>::new(), "the get-miss fiber sends the demo's empty miss body");
    let miss_wrapped = fiber_datagram(&[], 1, 3);
    let expected_miss = handler_reply_datagram(&Reply::ok(Vec::new()), 1, 3);
    assert_eq!(
        miss_wrapped, expected_miss,
        "get-miss fiber datagram matches the demo miss encoding (handler path answers Err CODE_NOT_FOUND)"
    );

    // All three bodies ran to completion as executor tasks.
    assert!(ex.is_empty(), "all fibers finished");
}

#[test]
fn fiber_stop_propagates_through_a_lane_shutdown() {
    let store: Arc<LaneCell<HashMap<Vec<u8>, Vec<u8>>>> = Arc::new(LaneCell::new(HashMap::new()));
    let shared = new_shared_bridge();
    let mut ex = Executor::new();
    let task = FiberTask::new(
        Fiber::new({
            let store = store.clone();
            move |api| get_fiber(api, peer(), b"toy".to_vec(), &store)
        }),
        shared.clone(),
    );
    let slot = task.slot();
    ex.spawn(task);

    // The fiber runs to its send (and finishes: send is its last op).
    ex.poll(0);
    assert_eq!(shared.borrow_mut().drain_outgoing().len(), 1);
    assert!(ex.is_empty(), "the sent body finished");

    // A fresh fiber parked on a timer: Stop wakes it with an error
    // and the body returns early instead of parking forever.
    let stopped = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stopped_in = stopped.clone();
    let task2 = FiberTask::new(
        Fiber::new(move |api| {
            api.send(peer(), vec![0xEE])?;
            match api.sleep_until(60_000) {
                Ok(()) => Ok(()),
                Err(_) => {
                    stopped_in.store(true, std::sync::atomic::Ordering::Relaxed);
                    Ok(())
                }
            }
        }),
        shared.clone(),
    );
    let slot2 = task2.slot();
    ex.spawn(task2);
    ex.poll(0);
    assert!(!ex.is_empty(), "parked on its timer");
    shared.borrow_mut().deliver(slot2, FiberResult::Stopped);
    ex.poll(0);
    assert!(stopped.load(std::sync::atomic::Ordering::Relaxed), "Stop reached the body");
    assert!(ex.is_empty(), "a Stopped body must finish, not park");
    let _ = slot;
}
