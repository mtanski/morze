use super::*;

use crate::client::session::stream_types::PieceRef;
use crate::rpc::dispatch::STATUS_OK;
use crate::transport::pool::{SLOT_BYTES_BLK, SLOT_BYTES_HDR};
use bytes::Bytes;

/// The frame at a 1500-byte path: 1500 - 28 (IP+UDP) - 64 (datagram
/// + DATA + reply headers) = 1408.
const SMALL_BODY: usize = 1408;
/// The piece's real datagram length: 64 bytes of headers + the body.
const SMALL_DATAGRAM: usize = 64 + SMALL_BODY;

fn small_piece() -> PieceRef {
    PieceRef {
        unit: 1,
        offset: 0,
        flags: 0,
        status: STATUS_OK,
        code: 0,
        body: Bytes::from(vec![0x5au8; SMALL_BODY]),
    }
}

/// Pool retention is charged in REAL bytes (R1 step 4f, decision D1):
/// each sent-and-flushed 1472-byte piece (64 header + 1408 body at
/// the 1500-byte path) raises the pool's in-use by exactly its
/// datagram length -- not one 64 KiB slot quantum, which at this
/// frame overcharged retention 46x, shed the watermark and starved
/// the pool long before the real bytes justified it.
///
/// The pool is budgeted one bulk slot plus seven pieces of retention
/// (75 840 bytes). The flush releases the physical slot, so the
/// budget binds on retention alone: pieces pass the gate while
/// retained + one datagram fits (51 pieces of 1472 bytes), the next
/// is refused, and the watermark reads the real fill.
#[test]
fn retained_bytes_are_the_real_datagram_length() {
    let mut server = Session::server(NullBearer, Budget::new(256, 65536));
    let pool_bytes = SLOT_BYTES_BLK + 7 * SMALL_DATAGRAM;
    server.limits.pool_bytes = pool_bytes;

    let mut sent = 0usize;
    loop {
        let (ok, _, _) = server.send_stream_piece(&7u32, 1, sent, &small_piece());
        assert!(
            ok,
            "send {}: the retention gate refused a piece whose real \
             bytes still fit the pool",
            sent + 1
        );
        sent += 1;
        // The flush releases the physical slot and charges the real
        // retained bytes (the cached header + body).
        server.flush_outbox();
        assert_eq!(
            server.retained_gather_bytes,
            sent * SMALL_DATAGRAM,
            "after {sent} flushed pieces the retention is exactly their \
             datagram bytes"
        );
        // The physical slot went back at flush: the pool holds only
        // the retention.
        assert_eq!(
            server.pool_in_use_bytes(),
            sent * SMALL_DATAGRAM,
            "pool in use after {sent} pieces is the retention alone"
        );
        // Next piece's gate: retained + one datagram vs the budget.
        if (sent + 1) * SMALL_DATAGRAM > pool_bytes {
            break;
        }
    }
    assert_eq!(
        sent,
        51,
        "51 retained pieces of {SMALL_DATAGRAM} bytes fit the {}-byte budget",
        pool_bytes
    );
    let (ok, _, _) = server.send_stream_piece(&7u32, 1, sent, &small_piece());
    assert!(
        !ok,
        "the 52nd piece must wait: its real bytes do not fit the pool"
    );
    assert_eq!(
        server.retained_gather_bytes,
        51 * SMALL_DATAGRAM,
        "a refused send charges nothing"
    );

    // The watermark reads the real fill: 75088 / 75840 is 99 percent,
    // past the 95 percent shed level.
    server.update_watermark();
    assert_eq!(
        server.watermark_level(),
        3,
        "the pool is full of retained bytes: the watermark sheds"
    );
}

/// The same accounting at the loopback frame: a full 64512-byte frame
/// piece charges 64576 bytes (64 header + body) -- one header set
/// less than the old 64 KiB slot quantum, and the gate moves with it.
#[test]
fn retained_bytes_at_the_loopback_frame() {
    let mut server = Session::server(NullBearer, Budget::new(256, 65536));
    // Four loopback-frame pieces of budget: the flush releases the
    // physical slot, so the retention alone binds the gate.
    const BIG_BODY: usize = 64512;
    const BIG_DATAGRAM: usize = 64 + BIG_BODY;
    server.limits.pool_bytes = 4 * BIG_DATAGRAM;

    for sent in 1..=4 {
        let piece = PieceRef {
            body: Bytes::from(vec![0xaau8; BIG_BODY]),
            ..small_piece()
        };
        let (ok, _, _) = server.send_stream_piece(&7u32, 1, sent - 1, &piece);
        assert!(ok, "send {sent}: the gate refused a fitting piece");
        server.flush_outbox();
        assert_eq!(
            server.retained_gather_bytes,
            sent * BIG_DATAGRAM,
            "loopback pieces charge header + body, not the slot quantum"
        );
    }
    let (ok, _, _) = server.send_stream_piece(&7u32, 1, 4, &small_piece());
    assert!(!ok, "the fifth retained piece does not fit the budget");
}

/// R26: a queued gather piece holds only a small header slot
/// (`SLOT_BYTES_HDR`), not a 64 KiB bulk slot. Queuing a full 1 MiB
/// unit at MTU 1500 (745 pieces of up to 1408 body bytes) before
/// flushing uses `745 * SLOT_BYTES_HDR` (~186 KiB) of pool instead
/// of the old 44 MiB.
#[test]
fn queued_gather_pieces_hold_header_slots_not_bulk_slots() {
    const UNIT_BYTES: usize = 1 << 20;
    const PIECES: usize = UNIT_BYTES.div_ceil(SMALL_BODY);
    assert_eq!(PIECES, 745, "1 MiB at MTU 1500 splits into 745 pieces");

    let mut server = Session::server(NullBearer, Budget::new(256, 65536));
    // A 2 MiB budget easily holds the queued header slots (~186 KiB)
    // and the eventual retention (~1.05 MiB), while the old 44 MiB
    // bulk-slot footprint would have exhausted it after ~32 pieces.
    server.limits.pool_bytes = 2 << 20;

    let mut remaining = UNIT_BYTES;
    for i in 0..PIECES {
        let len = remaining.min(SMALL_BODY);
        remaining -= len;
        let piece = PieceRef {
            offset: (i * SMALL_BODY) as u32,
            body: Bytes::from(vec![0x33u8; len]),
            ..small_piece()
        };
        let (ok, _, _) = server.send_stream_piece(&7u32, 1, i, &piece);
        assert!(ok, "piece {} must fit in a header slot", i + 1);
    }

    assert_eq!(
        server.pool_in_use_bytes(),
        PIECES * SLOT_BYTES_HDR,
        "745 queued gather pieces hold only header slots, not 64 KiB bulk slots"
    );

    while !server.tx_outbox.is_empty() {
        server.flush_outbox();
    }
    let expected_retained = PIECES * 64 + UNIT_BYTES;
    assert_eq!(server.retained_gather_bytes, expected_retained);
    assert_eq!(server.pool_in_use_bytes(), expected_retained);
}
