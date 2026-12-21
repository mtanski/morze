use super::*;

use crate::client::session::stream_types::StreamOutbox;
use crate::config::PUSH_BACKLOG_BYTES;
use crate::rpc::dispatch::Reply;
use std::sync::mpsc::{channel, Sender};

/// The body each pushed batch carries: 100 KiB. At the loopback frame
/// (64 512) this is 2 fragments per message; at MTU 1500 (1 408) it
/// is 73. The OLD piece-count rule stopped the producer at 64 pieces:
/// 32 messages at the loopback frame, ONE message at MTU 1500 -- 90
/// KiB of backlog. The byte budget stops it at the same backlog
/// whichever frame the path negotiated.
const BODY: usize = 100 * 1024;

/// An outbox whose producer pushed 50 batches of one 100 KiB message
/// each (sender kept alive, so the drain never sees a disconnect).
/// The receiver lives in `outbox.push_rx` before and after the drain,
/// exactly as the pump leaves it.
fn pushed_outbox(frame_bytes: usize) -> (StreamOutbox<u32>, Sender<Vec<Reply>>) {
    let (tx, rx) = channel::<Vec<Reply>>();
    for i in 0..50 {
        tx.send(vec![Reply::chunk(vec![b'a' + (i % 26) as u8; BODY])])
            .expect("an unbounded channel holds 50 batches");
    }
    let mut outbox = StreamOutbox::new_finite(7u32, 0, 0, Vec::new(), 0, Vec::new(), frame_bytes);
    outbox.push_done = false;
    outbox.push_rx = Some(rx);
    (outbox, tx)
}

/// Push backpressure is a BYTE budget (R1 step 4f): `drain_push`
/// stops once the unsent backlog -- indexed-but-unsent fragments plus
/// the held batch -- reaches `PUSH_BACKLOG_BYTES` of body bytes,
/// whatever frame size the session negotiated. With 100 KiB messages
/// the stop is after 41 batches (41 x 102 400 = 4 198 400 >= 4 MiB;
/// 40 batches are 4 096 000 < 4 MiB), at the loopback frame AND at
/// MTU 1500. The old 64-piece count stopped at 32 batches (loopback)
/// or 1 batch (MTU 1500) instead.
#[test]
fn push_backpressure_is_a_byte_budget_at_any_frame() {
    for path_mtu in [65536u32, 1500] {
        let mut server = Session::server(NullBearer, Budget::new(256, 65536));
        server.set_path_mtu(path_mtu);
        let frame = server.frame_bytes();
        let (mut outbox, tx) = pushed_outbox(frame);

        server.drain_push(&(7u32, 1u64), &mut outbox);
        // How many batches the drain consumed: the channel had 50.
        let frag_per_msg = BODY.div_ceil(frame).max(1);
        let rx = outbox.push_rx.take().expect("the drain restored the receiver");
        let mut left = 0;
        while rx.try_recv().is_ok() {
            left += 1;
        }
        outbox.push_rx = Some(rx);
        let consumed = 50 - left;
        assert_eq!(
            consumed,
            PUSH_BACKLOG_BYTES.div_ceil(BODY),
            "at path MTU {path_mtu} (frame {frame}) the drain stops at the \
             byte budget, not at a piece count"
        );
        assert_eq!(
            outbox.index.len(),
            (consumed - 1) * frag_per_msg,
            "all but the held batch are indexed at the frame's stride"
        );
        assert!(
            outbox.held.as_ref().is_some_and(|h| h.len() == 1),
            "one batch is held back"
        );
        // A second drain cannot pass the budget either: the backlog
        // is still over it, so nothing more is consumed.
        server.drain_push(&(7u32, 1u64), &mut outbox);
        let rx = outbox.push_rx.take().expect("the second drain kept the receiver");
        let mut left2 = 0;
        while rx.try_recv().is_ok() {
            left2 += 1;
        }
        assert_eq!(left2, 0, "the second drain consumed nothing: still at budget");
        drop(tx);
    }
}

/// The poll's expiry walks are gated to one sweep per clock tick
/// (`expiry_sweep_ms`): a lane rounds far faster than deadlines move
/// (graces are seconds), so rounds that cannot expire anything must
/// not walk every outbox. The `expiry_sweeps` counter pins the gate:
/// 64 rounds at one tick sweep once, the next tick sweeps again, and
/// a live outbox survives untouched throughout.
#[test]
fn expiry_walks_run_once_per_tick_not_per_round() {
    let mut server = Session::server(NullBearer, Budget::new(256, 65536));
    let frame = server.frame_bytes();
    // A live outbox (unsent backlog, producer attached): an empty one
    // would be retired by the pump as fully released after round one.
    let (outbox, _tx) = pushed_outbox(frame);
    server.outbox.insert((7u32, 1u64), outbox);
    for _ in 0..64 {
        server.poll(5_000);
    }
    assert_eq!(
        server.expiry_sweeps,
        1,
        "64 rounds at one tick: exactly one sweep, not one walk per round"
    );
    assert!(
        server.outbox.contains_key(&(7u32, 1u64)),
        "a live outbox is untouched by the rounds between ticks"
    );
    for _ in 0..64 {
        server.poll(5_001);
    }
    assert_eq!(
        server.expiry_sweeps,
        2,
        "a new tick sweeps again -- once, not once per round"
    );
}
