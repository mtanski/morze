//! The sequential-id window, pinned deterministically (C4; model:
//! models/shinkansen/smalls.qnt, design: docs/network/sequential-ids.md).
//!
//! Every test drives a client+server pair over the sim bearer
//! (support::sim): datagrams move only when the test injects them,
//! and both clocks are the explicit `now_ms` arguments, so arrival
//! order, loss, and replay are scripted exactly. The assertions are
//! the model's invariants in Rust form: parked seqs stay unprocessed
//! behind a gap (S4/S5), the base never skips (S13), too-old/too-far
//! arrivals get explicit errors and free their slots (S1/S12), and
//! idempotent duplicates re-run instead of replaying.

mod support;

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

use shinkansen::client::session::Session;
use shinkansen::config::Limits;
use shinkansen::rpc::codec::{decode_body, encode_frame};
use shinkansen::rpc::dispatch::{
    CODE_ID_AHEAD, CODE_ID_EXPIRED, CODE_TOO_LARGE, Event, HandlerOutcome, Reply, Request,
    RpcHandler,
};
use shinkansen::rpc::frame::FRAME_TYPE_DATA;
use shinkansen::rpc::wire::{decode_datagram, encode_datagram};
use shinkansen::rpc_op;
use shinkansen::transport::Budget;
use support::sim::{SimBearer, SimNet};

const CLIENT: u32 = 10;
const SERVER: u32 = 20;
type Net = support::sim::SharedNet;

/// A client+server pair on a fresh sim network; the server's dedup
/// window depth is `window` (derived from its outstanding cap).
fn pair_raw(window: usize) -> (Session<SimBearer>, Session<SimBearer>, Net) {
    let net = SimNet::shared();
    let mut client = Session::client(
        SimBearer::new(&net, CLIENT),
        Budget::new(64, 65536),
        SERVER,
    );
    let mut server = Session::server(
        SimBearer::new(&net, SERVER),
        Budget::new(64, 65536),
    );
    server.set_limits(Limits {
        max_outstanding_smalls: window,
        ..Limits::default()
    });
    support::drive_handshake(&mut client, &mut server);
    (client, server, net)
}

/// Install an echo handler on op 0x01 recording payload order.
fn install_echo(server: &mut Session<SimBearer>, seen: &Arc<Mutex<Vec<String>>>) {
    let seen = Arc::clone(seen);
    server.add_handler(Box::new(rpc_op!(
        0x01,
        "echo",
        move |req: &Request<'_>| {
            seen.lock()
                .unwrap()
                .push(String::from_utf8_lossy(req.payload).into_owned());
            Reply::ok(req.payload.to_vec())
        }
    )));
}

fn submit(
    client: &mut Session<SimBearer>,
    op: u8,
    payload: &[u8],
    idempotent: bool,
) -> u64 {
    client
        .submit_small(op, 0, 0, payload, 60_000, 0, idempotent)
        .unwrap()
}

/// Flush the client's outbox into the sim queues (submit alone does
/// not send; the poll round does).
fn flush(client: &mut Session<SimBearer>) {
    let _ = client.poll(0);
}

/// Deliver the held datagram containing `needle` to the server and
/// poll it once. `held` is a drained server inbox.
fn deliver(
    net: &Net,
    server: &mut Session<SimBearer>,
    held: &mut Vec<(u32, Vec<u8>)>,
    needle: &[u8],
) {
    let pos = held
        .iter()
        .position(|(_, bytes)| {
            decode_datagram(bytes)
                .filter(|(h, _)| h.type_ == FRAME_TYPE_DATA)
                .and_then(|(_, body)| decode_body(FRAME_TYPE_DATA, body))
                .is_some_and(|(_, payload)| payload.ends_with(needle))
        })
        .unwrap_or_else(|| panic!("no held datagram contains {needle:?}"));
    let (from, bytes) = held.remove(pos);
    SimNet::push_back(net, SERVER, from, bytes);
    let _ = server.poll(0);
}

/// Completed (rid, reply) pairs from one client poll.
fn completions(client: &mut Session<SimBearer>) -> Vec<(u64, Reply)> {
    client
        .poll(0)
        .into_iter()
        .filter_map(|e| match e {
            Event::Completed { request_id, reply } => Some((request_id, reply)),
            _ => None,
        })
        .collect()
}

/// (rid, code) of every DATA reply waiting at `to`, draining the
/// queue. Reply layout: status(1) code(2 LE) id(8 LE) body.
fn reply_codes(net: &Net, to: u32) -> Vec<(u64, u16)> {
    let mut out = Vec::new();
    for (_, bytes) in SimNet::drain(net, to) {
        let Some((header, body)) = decode_datagram(&bytes) else {
            continue;
        };
        if header.type_ != FRAME_TYPE_DATA {
            continue;
        }
        let Some((_, payload)) = decode_body(FRAME_TYPE_DATA, body) else {
            continue;
        };
        if payload.len() >= 11 {
            let code = u16::from_le_bytes([payload[1], payload[2]]);
            let rid = u64::from_le_bytes(payload[3..11].try_into().unwrap());
            out.push((rid, code));
        }
    }
    out
}

#[test]
fn out_of_order_arrival_parks_until_gap_fills() {
    let (mut client, mut server, net) = pair_raw(32);
    let seen = Arc::new(Mutex::new(Vec::new()));
    install_echo(&mut server, &seen);

    let a = submit(&mut client, 0x01, b"a", false);
    let b = submit(&mut client, 0x01, b"b", false);
    let c = submit(&mut client, 0x01, b"c", false);
    flush(&mut client);
    let mut held = SimNet::drain(&net, SERVER);
    assert_eq!(held.len(), 3);

    // seq 2, then seq 1: both park behind the missing head; the
    // handler must not run (S5: no processing past a gap).
    deliver(&net, &mut server, &mut held, b"c");
    deliver(&net, &mut server, &mut held, b"b");
    assert!(seen.lock().unwrap().is_empty(), "parked seqs never reach the handler");

    // The head fills the gap: the run processes in seq order (S13).
    deliver(&net, &mut server, &mut held, b"a");
    assert_eq!(*seen.lock().unwrap(), vec!["a", "b", "c"]);

    let done = completions(&mut client);
    assert_eq!(done.len(), 3);
    for rid in [a, b, c] {
        assert!(
            done.iter().any(|(id, r)| *id == rid && matches!(r, Reply::Ok { .. })),
            "seq for rid {rid} completed"
        );
    }
    assert_eq!(client.small_in_flight(), 0, "S1: no slot strands");
}

#[test]
fn too_far_ahead_is_refused_explicitly_and_frees_its_slot() {
    let (mut client, mut server, net) = pair_raw(2);
    let seen = Arc::new(Mutex::new(Vec::new()));
    install_echo(&mut server, &seen);

    let a = submit(&mut client, 0x01, b"a", false);
    let b = submit(&mut client, 0x01, b"b", false);
    let c = submit(&mut client, 0x01, b"c", false);
    flush(&mut client);
    let mut held = SimNet::drain(&net, SERVER);

    // seq 2 with window 2 at base 0: at the ring's far edge. The
    // server refuses it now (CODE_ID_AHEAD) instead of parking past
    // the window, and the client's slot frees on the error reply.
    deliver(&net, &mut server, &mut held, b"c");
    assert!(seen.lock().unwrap().is_empty());
    let done = completions(&mut client);
    assert_eq!(done.len(), 1);
    assert_eq!(done[0].0, c);
    assert!(
        matches!(done[0].1, Reply::Err { code, .. } if code == CODE_ID_AHEAD),
        "too-far gets the explicit ahead error, code={:?}", done[0].1
    );
    assert_eq!(client.small_in_flight(), 2, "only the refused slot freed");

    deliver(&net, &mut server, &mut held, b"a");
    deliver(&net, &mut server, &mut held, b"b");
    assert_eq!(*seen.lock().unwrap(), vec!["a", "b"]);
    let done = completions(&mut client);
    assert_eq!(done.len(), 2);
    assert!(done.iter().any(|(id, _)| *id == a) && done.iter().any(|(id, _)| *id == b));
    assert_eq!(client.small_in_flight(), 0);
}

/// (REVIEW.md R3) A re-send below the window base is NOT expired
/// while its request's deadline is ahead: the entry is retained
/// (the deadline bound, not the window, governs retention) and the
/// replay answers with the stored reply; the handler never re-runs.
/// Past the deadline the request is dead and the replay is refused
/// with CODE_ID_EXPIRED -- explicitly, still never a silent re-run.
#[test]
fn a_below_base_replay_inside_its_deadline_is_answered_and_past_it_expired() {
    let (mut client, mut server, net) = pair_raw(2);
    let seen = Arc::new(Mutex::new(Vec::new()));
    install_echo(&mut server, &seen);

    // seq 0, captured byte for byte before delivery.
    let a = submit(&mut client, 0x01, b"a", false);
    flush(&mut client);
    let mut held = SimNet::drain(&net, SERVER);
    let saved_a = held[0].1.clone();
    deliver(&net, &mut server, &mut held, b"a");
    assert_eq!(completions(&mut client).len(), 1);

    // seq 1 and seq 2 complete in order; the third advance moves the
    // base past seq 0 (base 3, window 2) -- its entry stays retained.
    for payload in [b"b".as_ref(), b"c".as_ref()] {
        submit(&mut client, 0x01, payload, false);
        flush(&mut client);
        let _ = server.poll(0);
        assert_eq!(completions(&mut client).len(), 1);
    }
    assert_eq!(seen.lock().unwrap().len(), 3);

    // Replay seq 0 byte for byte, inside its deadline (now 0,
    // deadline 60,000): the stored reply, and the handler does not
    // run again.
    SimNet::push_back(&net, SERVER, CLIENT, saved_a.clone());
    let _ = server.poll(0);
    assert_eq!(seen.lock().unwrap().len(), 3, "the below-base replay did not re-run");
    let codes = reply_codes(&net, CLIENT);
    assert!(
        codes.iter().any(|(id, code)| *id == a && *code == 0),
        "a replay inside its deadline answers with the stored reply, saw {codes:?}"
    );

    // The same replay past the deadline (60,000 + the 1,000 skew
    // grace): expired, explicitly; still no re-run.
    SimNet::push_back(&net, SERVER, CLIENT, saved_a);
    let _ = server.poll(61_000);
    assert_eq!(seen.lock().unwrap().len(), 3, "the expired replay did not re-run");
    let codes = reply_codes(&net, CLIENT);
    assert!(
        codes.contains(&(a, CODE_ID_EXPIRED)),
        "expired id answered with CODE_ID_EXPIRED, saw {codes:?}"
    );
    assert_eq!(client.small_in_flight(), 0, "S1: the drop strands nothing");
}

/// (REVIEW.md R3) A held single reply is replayed for BOTH
/// idempotency classes: the handler runs exactly once. The old
/// re-run-always rule for idempotent duplicates was tolerated, not
/// required (protocol.md section 6: a replayed request is answered
/// from the window without the handler re-running), and re-running
/// an idempotent op only burned the lane.
#[test]
fn a_held_single_replays_for_both_idempotency_classes() {
    let (mut client, mut server, net) = pair_raw(32);
    let runs = Arc::new(AtomicU32::new(0));
    let counter = Arc::clone(&runs);
    server.add_handler(Box::new(rpc_op!(
        0x01,
        "counted",
        move |_req: &Request<'_>| {
            let n = counter.fetch_add(1, Ordering::Relaxed) + 1;
            Reply::ok(format!("run-{n}").into_bytes())
        }
    )));

    // Idempotent: the byte-identical replay is answered with the
    // stored reply (run-1); the handler does not run again.
    submit(&mut client, 0x01, b"x", true);
    flush(&mut client);
    let mut held = SimNet::drain(&net, SERVER);
    let saved = held[0].1.clone();
    deliver(&net, &mut server, &mut held, b"x");
    let done = completions(&mut client);
    assert!(matches!(&done[0].1, Reply::Ok { body } if &body[..] == b"run-1"));
    SimNet::push_back(&net, SERVER, CLIENT, saved);
    let _ = server.poll(0);
    assert_eq!(runs.load(Ordering::Relaxed), 1, "idempotent duplicate replayed, did not re-run");
    assert!(completions(&mut client).is_empty(), "second reply names a finished rid: dropped");
    let codes = reply_codes(&net, CLIENT);
    assert!(
        codes.iter().all(|(_, code)| *code == 0),
        "the idempotent replay answered with the stored reply, saw {codes:?}"
    );
    assert_eq!(client.small_in_flight(), 0);

    // Non-idempotent: the replay returns the stored reply; the
    // handler runs exactly once (the second run overall).
    submit(&mut client, 0x01, b"y", false);
    flush(&mut client);
    let mut held = SimNet::drain(&net, SERVER);
    let saved = held[0].1.clone();
    deliver(&net, &mut server, &mut held, b"y");
    let done = completions(&mut client);
    assert!(matches!(&done[0].1, Reply::Ok { body } if &body[..] == b"run-2"));
    SimNet::push_back(&net, SERVER, CLIENT, saved);
    let _ = server.poll(0);
    assert_eq!(runs.load(Ordering::Relaxed), 2, "non-idempotent replay must not re-run");
    let codes = reply_codes(&net, CLIENT);
    assert!(codes.iter().all(|(_, code)| *code == 0), "replay answered with the stored reply");
    assert_eq!(client.small_in_flight(), 0);
}

struct Deferred;
impl RpcHandler for Deferred {
    fn name(&self) -> &'static str {
        "deferred"
    }
    fn tag(&self) -> u8 {
        0x03
    }
    fn handle(&mut self, _req: &Request<'_>) -> HandlerOutcome {
        HandlerOutcome::Pending
    }
}

#[test]
fn deferred_head_does_not_block_successor_admission() {
    let (mut client, mut server, _net) = pair_raw(32);
    let seen = Arc::new(Mutex::new(Vec::new()));
    install_echo(&mut server, &seen);
    server.add_handler(Box::new(Deferred));

    let d = submit(&mut client, 0x03, b"d", false);
    let e = submit(&mut client, 0x01, b"e", false);
    flush(&mut client);
    let _ = server.poll(0);

    // The base advances on admit: seq 1's handler ran while seq 0
    // is still deferred -- one slow head does not serialise the
    // session. (Answer-order advance would park seq 1.)
    assert_eq!(*seen.lock().unwrap(), vec!["e"]);
    assert_eq!(server.pending_count(), 1);
    let done = completions(&mut client);
    assert!(done.iter().any(|(id, r)| *id == e && matches!(r, Reply::Ok { .. })));
    assert!(!done.iter().any(|(id, _)| *id == d));

    let mut events = Vec::new();
    assert!(server.complete(&CLIENT, d, Reply::ok(b"done".to_vec()), 0, &mut events));
    assert_eq!(server.pending_count(), 0);
    let done = completions(&mut client);
    assert!(done.iter().any(|(id, r)| *id == d && matches!(r, Reply::Ok { .. })));
    assert_eq!(client.small_in_flight(), 0);
}

#[test]
fn lost_datagram_retransmit_conserves_slots_and_order() {
    let (mut client, mut server, net) = pair_raw(32);
    let seen = Arc::new(Mutex::new(Vec::new()));
    install_echo(&mut server, &seen);

    submit(&mut client, 0x01, b"a", false);
    submit(&mut client, 0x01, b"b", false);
    submit(&mut client, 0x01, b"c", false);
    flush(&mut client);
    let mut held = SimNet::drain(&net, SERVER);

    // a completes; c parks behind the missing b; b's first datagram
    // is lost (held, never delivered yet).
    deliver(&net, &mut server, &mut held, b"a");
    deliver(&net, &mut server, &mut held, b"c");
    assert_eq!(*seen.lock().unwrap(), vec!["a"]);
    let done = completions(&mut client);
    assert_eq!(done.len(), 1, "only a resolved");
    assert_eq!(client.small_in_flight(), 2, "b and c hold their slots (S1)");

    // The client's retransmit of b lands: b processes, c drains
    // behind it in order, every slot resolves (S1/S13).
    deliver(&net, &mut server, &mut held, b"b");
    assert_eq!(*seen.lock().unwrap(), vec!["a", "b", "c"]);
    let done = completions(&mut client);
    assert_eq!(done.len(), 2);
    assert_eq!(client.small_in_flight(), 0);
}

/// What the recorder handler saw: (payload len, first byte, last byte).
type SeenLog = Arc<Mutex<Vec<(usize, u8, u8)>>>;

/// A handler that records the payload it saw (len + edge bytes) and
/// replies small -- the big-block echo would itself not fit one
/// datagram, which is the reply side's own streaming concern.
fn install_recorder(server: &mut Session<SimBearer>, seen: &SeenLog) {
    let seen = Arc::clone(seen);
    server.add_handler(Box::new(rpc_op!(
        0x01,
        "record",
        move |req: &Request<'_>| {
            let p = req.payload;
            seen.lock().unwrap().push((
                p.len(),
                p.first().copied().unwrap_or(0),
                p.last().copied().unwrap_or(0),
            ));
            Reply::ok(b"ok".to_vec())
        }
    )));
}

fn big_payload(n: usize) -> Vec<u8> {
    (0..n).map(|i| (i % 251) as u8).collect()
}

#[test]
fn nocredit_refusal_does_not_burn_sequence_numbers() {
    // Regression: minting the request id BEFORE the flow-credit
    // check burned a sequence number on every NoCredit refusal;
    // client retries raced ahead of the server window into
    // CODE_ID_AHEAD refusals and every later seq stranded behind
    // the burned gap. The id must mint only after the charge lands.
    let net = SimNet::shared();
    let mut client = Session::client(
        SimBearer::new(&net, CLIENT),
        Budget::new(1, 65536), // one unacked frame of window
        SERVER,
    );
    let mut server = Session::server(
        SimBearer::new(&net, SERVER),
        Budget::new(64, 65536),
    );
    install_echo(&mut server, &Arc::new(Mutex::new(Vec::new())));
    support::drive_handshake(&mut client, &mut server);

    let first = client.submit_stream(0x01, 0, 0, b"a", 60_000, 0).unwrap();
    let sid = client.session_id() as u64;
    assert_eq!(first, sid << 32, "first submit is seq 0");
    // Window full (one unacked frame): refused twice.
    for _ in 0..2 {
        assert!(matches!(
            client.submit_stream(0x01, 0, 0, b"b", 60_000, 0),
            Err(shinkansen::client::session::SubmitError::NoCredit)
        ));
    }
    // Complete the first request (replies release the charge), then
    // the retry must land on seq 1 -- the refusals burned nothing.
    flush(&mut client);
    let mut second = None;
    for _ in 0..50 {
        let _ = server.poll(0);
        let _ = client.poll(0);
        if let Ok(rid) = client.submit_stream(0x01, 0, 0, b"b", 60_000, 0) {
            second = Some(rid);
            break;
        }
    }
    assert_eq!(
        second,
        Some((sid << 32) | 1),
        "retries after NoCredit take the next seq, gaps would strand the window"
    );
}

#[test]
fn advertised_limit_releases_free_window_under_demand() {
    // Dynamic-threshold caps (design.md, N24): the client starts
    // at the 32 allowance; the server's first adjust sees an idle
    // pool and advertises occupancy + free = the whole 128
    // ceiling, which stays pinned for this lone peer (occupancy
    // + free sums to the ceiling throughout). Under contention
    // the free term shrinks and caps converge to occupancy +
    // allowance (tests/limits.rs,
    // advertised_caps_share_free_window_fairly).
    let net = SimNet::shared();
    let mut client = Session::client(
        SimBearer::new(&net, CLIENT),
        Budget::new(512, 65536),
        SERVER,
    );
    let mut server = Session::server(
        SimBearer::new(&net, SERVER),
        Budget::new(512, 65536),
    );
    let lim = Limits {
        max_outstanding_smalls: 128,
        ..Limits::default()
    };
    client.set_limits(lim.clone());
    server.set_limits(lim);
    install_echo(&mut server, &Arc::new(Mutex::new(Vec::new())));

    assert_eq!(client.advertised_smalls(), 32, "slow-start initial window");

    let mut submitted = 0usize;
    let mut done = 0usize;
    for _ in 0..200 {
        while submitted < 40 {
            match client.submit_small(0x01, 0, 0, b"x", 60_000, 0, false) {
                Ok(_) => submitted += 1,
                Err(_) => break,
            }
        }
        let _ = server.poll(0);
        done += completions(&mut client).len();
        if done >= 40 {
            break;
        }
    }
    assert_eq!(submitted, 40, "every submit eventually admitted");
    assert_eq!(done, 40, "every admitted request completed");
    assert_eq!(
        server.advertised_smalls_for(&CLIENT),
        128,
        "lone peer: occupied(40) + free(88) = ceiling throughout"
    );
}

#[test]
fn fragmented_streamed_request_reassembles_and_processes() {
    let (mut client, mut server, _net) = pair_raw(32);
    let seen = Arc::new(Mutex::new(Vec::new()));
    install_recorder(&mut server, &seen);

    let payload = big_payload(1048592);
    client
        .submit_stream(0x01, 0, 0, &payload, 60_000, 0)
        .unwrap();
    flush(&mut client);
    let _ = server.poll(0);

    let got = seen.lock().unwrap();
    assert_eq!(got.len(), 1, "handler ran exactly once");
    assert_eq!(got[0].0, payload.len(), "full payload reassembled");
    assert_eq!(got[0].1, payload[0]);
    assert_eq!(got[0].2, payload[payload.len() - 1]);
    drop(got);

    // The small reply completes the stream (StreamCompleted, or a
    // plain Completed on the small path).
    let mut completed = false;
    for _ in 0..10 {
        for ev in client.poll(0) {
            match ev {
                Event::Completed { reply, .. } => {
                    assert!(matches!(reply, Reply::Ok { body } if &body[..] == b"ok"));
                    completed = true;
                }
                Event::StreamCompleted { .. } => completed = true,
                _ => {}
            }
        }
        if completed {
            break;
        }
    }
    assert!(completed, "the small reply completed the stream");
}

#[test]
fn fragmented_request_reassembles_out_of_order() {
    let (mut client, mut server, net) = pair_raw(32);
    let seen = Arc::new(Mutex::new(Vec::new()));
    install_recorder(&mut server, &seen);

    let payload = big_payload(150_000);
    client
        .submit_stream(0x01, 0, 0, &payload, 60_000, 0)
        .unwrap();
    flush(&mut client);

    // Deliver the fragments in REVERSE order: the assembly's offset
    // map must still produce the whole payload, in order.
    let held = SimNet::drain(&net, SERVER);
    assert!(held.len() > 2, "150KB fragments into several datagrams");
    for (from, bytes) in held.into_iter().rev() {
        SimNet::push_back(&net, SERVER, from, bytes);
    }
    let _ = server.poll(0);

    let got = seen.lock().unwrap();
    assert_eq!(got.len(), 1, "handler ran exactly once despite reordering");
    assert_eq!(got[0].0, 150_000);
    assert_eq!(got[0].1, payload[0]);
    assert_eq!(got[0].2, payload[payload.len() - 1]);
}

#[test]
fn streamed_reply_units_reassemble_at_client() {
    let (mut client, mut server, net) = pair_raw(32);
    // Handler answers a streamed request with a multi-unit stream
    // (200KB total): the reply-side mirror of the fragmented
    // request path.
    struct BigReply;
    impl RpcHandler for BigReply {
        fn name(&self) -> &'static str {
            "bigreply"
        }
        fn tag(&self) -> u8 {
            0x01
        }
        fn handle(&mut self, _req: &Request<'_>) -> HandlerOutcome {
            HandlerOutcome::Stream(
                (0..4)
                    .map(|i| Reply::ok(vec![0xC0 + i as u8; 50_000]))
                    .collect(),
            )
        }
    }
    server.add_handler(Box::new(BigReply));

    client
        .submit_stream(0x01, 0, 0, b"want-big", 60_000, 0)
        .unwrap();
    flush(&mut client);
    let mut held = SimNet::drain(&net, SERVER);
    assert!(held.len() >= 2, "request + grant datagrams queued");
    deliver(&net, &mut server, &mut held, b"want-big");
    // The grant datagram (queued behind the request) goes too: the
    // server pumps nothing until units are granted.
    for (from, bytes) in held {
        SimNet::push_back(&net, SERVER, from, bytes);
    }

    // Shuttle reply datagrams server -> client until the stream
    // completes; collect StreamChunk bodies.
    let mut got: Vec<u8> = Vec::new();
    let mut completed = false;
    for _ in 0..64 {
        let _ = server.poll(0);
        for ev in client.poll(0) {
            match ev {
                Event::StreamChunk { reply, .. } => match reply {
                    Reply::Ok { body } | Reply::Chunk { body } => {
                        got.extend_from_slice(&body)
                    }
                    other => panic!("unexpected mid-stream reply: {other:?}"),
                },
                Event::StreamCompleted { .. } => completed = true,
                Event::Completed { reply, .. } => {
                    match reply {
                        Reply::Ok { body } => got.extend_from_slice(&body),
                        other => panic!("unexpected completion reply: {other:?}"),
                    }
                    completed = true;
                }
                _ => {}
            }
        }
        if completed {
            break;
        }
        // Move whatever the server queued to the client (FIFO is
        // the sim default; polls above already consumed in order).
        let _ = server.poll(0);
    }
    assert!(completed, "streamed reply completed");
    assert_eq!(got.len(), 200_000, "all four units reassembled");
    assert!(got[..50_000].iter().all(|b| *b == 0xC0));
    assert!(got[150_000..].iter().all(|b| *b == 0xC3));
}

#[test]
fn fragmented_request_past_unit_bound_is_refused() {
    let (mut client, mut server, net) = pair_raw(32);
    let seen = Arc::new(Mutex::new(Vec::new()));
    install_recorder(&mut server, &seen);

    // Client-side: submit_stream refuses past the unit bound
    // (unit + header slack) before anything leaves.
    let bound = shinkansen::config::UNIT_BYTES + shinkansen::rpc::REQUEST_HEADER_LEN;
    let too_big = big_payload(bound + 1);
    assert!(client.submit_stream(0x01, 0, 0, &too_big, 60_000, 0).is_err());

    // Server-side: a crafted first fragment declaring an over-bound
    // total is refused with CODE_TOO_LARGE; the handler never runs.
    let rid: u64 = (1u64 << 32) | 7;
    let mut hdr_bytes = Vec::new();
    shinkansen::rpc::RequestHeader::new(
        0x01,
        0,
        0,
        rid,
        60_000,
        (bound + 1) as u32,
        [0u8; 16],
    )
    .encode(&mut hdr_bytes);
    let mut frame_payload = hdr_bytes;
    frame_payload.extend_from_slice(&[0xABu8; 100]);
    let mut frame_body = Vec::new();
    encode_frame(
        &shinkansen::rpc::Frame::Data {
            stream_id: 1,
            message_seq: 1,
            offset: 0,
            size: frame_payload.len() as u32,
            flags: 0x01, // FRAME_FLAG_FIRST (session-private const)
        },
        &frame_payload,
        &mut frame_body,
    );
    let header = shinkansen::rpc::Header::new(shinkansen::rpc::HeaderSpec {
        ver: shinkansen::rpc::header::VER,
        type_: FRAME_TYPE_DATA,
        flags: 0,
        length: 0,
        class: 0,
        hlen: 0,
        session_id: 1,
        packet_number: 1,
    });
    let mut datagram = Vec::new();
    encode_datagram(&header, &frame_body, &mut datagram);
    SimNet::push_back(&net, SERVER, CLIENT, datagram);
    let _ = server.poll(0);

    assert!(seen.lock().unwrap().is_empty(), "handler never ran");
    let codes = reply_codes(&net, CLIENT);
    assert!(
        codes.contains(&(rid, CODE_TOO_LARGE)),
        "over-bound assembly refused with CODE_TOO_LARGE, saw {codes:?}"
    );
}
