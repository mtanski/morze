use super::*;
use super::server::outbox::{piece_step_mask, unit_range, unit_repair_steps};
use crate::client::session::stream_types::CachedPiece;

/// The fragment splitter (protocol.md, section 8.2): a 200 KiB body is 4
/// fragments at 63 KiB strides, the tail 11 264 bytes; a 1 MiB
/// body is 17 fragments; a 1-byte body is one fragment carrying
/// FIRST | UNIT_END | LAST. Every payload starts with the reply
/// header, whose request id routes the datagram. The stride is
/// the session frame size, passed in (the loopback default here).
#[test]
fn build_pieces_cuts_a_body_into_frame_sized_fragments() {
    // Walk the outbox cursor: collect (unit, offset, flags, body)
    // per fragment, advancing with record_sent like the pump.
    fn collect(messages: Vec<Reply>) -> Vec<(u32, u32, u8, Vec<u8>)> {
        let mut ob = StreamOutbox::new_finite(
            0u32,
            0,
            0,
            messages,
            u32::MAX,
            Vec::new(),
            FRAME_BYTES_BLK,
        );
        let mut out = Vec::new();
        while let Some(p) = ob.next_sendable(ob.granted_units()) {
            out.push((p.unit, p.offset, p.flags, p.body.to_vec()));
            let n = p.body.len();
            ob.record_sent(0, None, 0, 0, n);
        }
        out
    }

    // 200 KiB: 3 full 63 KiB fragments plus an 11 264-byte tail.
    let full = vec![7u8; 200 * 1024];
    let pieces = collect(vec![Reply::chunk(full.clone())]);
    assert_eq!(pieces.len(), 4);
    let expected_offsets = [0u32, 63 * 1024, 126 * 1024, 189 * 1024];
    for (i, (unit, offset, _flags, body)) in pieces.iter().enumerate() {
        assert_eq!(*unit, 1);
        assert_eq!(*offset, expected_offsets[i], "fragment {i} offset");
        let start = *offset as usize;
        let end = start + body.len();
        assert_eq!(body.as_slice(), &full[start..end]);
    }
    assert_eq!(pieces[0].2, FRAME_FLAG_FIRST);
    assert_eq!(pieces[1].2, 0);
    assert_eq!(pieces[2].2, 0);
    assert_eq!(pieces[3].2, FRAME_FLAG_UNIT_END | FRAME_FLAG_LAST);

    // 1 MiB: exactly 17 fragments (why the repair bitmap is 32
    // bits).
    let pieces = collect(vec![Reply::chunk(vec![0u8; UNIT_BYTES])]);
    assert_eq!(pieces.len(), 17);
    assert_eq!(pieces[16].2, FRAME_FLAG_UNIT_END | FRAME_FLAG_LAST);

    // One byte: one fragment ending the one-message stream.
    let pieces = collect(vec![Reply::chunk(b"x".to_vec())]);
    assert_eq!(pieces.len(), 1);
    assert_eq!(
        pieces[0].2,
        FRAME_FLAG_FIRST | FRAME_FLAG_UNIT_END | FRAME_FLAG_LAST
    );
    assert_eq!(pieces[0].1, 0);

    // A two-message stream: only the second unit carries LAST,
    // and units are numbered from 1.
    let pieces = collect(vec![
        Reply::chunk(b"a".to_vec()),
        Reply::chunk(b"bb".to_vec()),
    ]);
    assert_eq!(pieces.len(), 2);
    assert_eq!(pieces[0].0, 1);
    assert_eq!(pieces[1].0, 2);
    assert_eq!(pieces[0].2, FRAME_FLAG_FIRST | FRAME_FLAG_UNIT_END);
    assert_eq!(pieces[1].2, FRAME_FLAG_FIRST | FRAME_FLAG_UNIT_END | FRAME_FLAG_LAST);
}

/// A step is repaired only once all of its pieces have been SENT
/// (REVIEW.md R1 step 4, decision D6). The repair bitmap counts 16
/// KiB steps; the pieces are cut at the frame size; so a step can
/// straddle two pieces. While the second of them is still unsent (the
/// window or the pool holds it) the step is clear in every report --
/// not because the client lost anything. Re-sending the first piece
/// then duplicates data the client holds: with no loss at all, a
/// two-frame window once sent 31 datagrams for 17 fragments.
#[test]
fn a_clear_step_with_an_unsent_piece_is_not_repaired() {
    let link = LinkParams::from_mtu(65536);
    // A 200 KiB body at the 63 KiB frame: three full fragments and an
    // 11 264-byte tail. Fragment 2 ends at byte 193 536, the tail ends
    // at 200 704: both touch step 11 ([180 224, 196 608)).
    let full = 63 * 1024;
    let body = 200 * 1024;
    let cached = || {
        Some(CachedPiece {
            header: [0u8; 64],
            header_len: 11,
            body: bytes::Bytes::new(),
        })
    };
    let mut ob = StreamOutbox::new_finite(
        0u32,
        0,
        0,
        vec![Reply::chunk(vec![7u8; body])],
        u32::MAX,
        Vec::new(),
        full,
    );
    assert_eq!(ob.index.len(), 4);
    let range = unit_range(&ob.index, 1);
    let piece = |ob: &StreamOutbox<u32>, i: usize| {
        let (_, off, len) = ob.index[i];
        (off as usize, len as usize)
    };
    let (o2, l2) = piece(&ob, 2);
    let (o3, l3) = piece(&ob, 3);
    assert_eq!((o2, l2), (2 * full, full));
    assert_eq!((o3, l3), (3 * full, body - 3 * full));
    assert!(
        link.steps_of(o2, l2).contains(&11) && link.steps_of(o3, l3).contains(&11),
        "fragment 2 and the tail share step 11"
    );
    // Steps 0..=10 held, step 11 clear.
    let bitmap = (1u64 << 11) - 1;

    // Nothing sent yet: no piece needs a repair (every clear step has
    // unsent pieces).
    let need = unit_repair_steps(bitmap, range.clone(), &ob, link);
    assert_eq!(need, 0, "no clear step is fully sent yet");
    for i in range.clone() {
        let (_, off, len) = ob.index[i];
        assert_eq!(piece_step_mask(off, len, link) & need, 0, "piece {i} unsent");
    }
    // Fragments 0..=2 sent and held, the tail NOT sent yet (the window
    // holds it): fragment 2 overlaps the clear step 11, but that step
    // has an unsent piece -- the server's own pause. Nothing to repair.
    for _ in 0..3 {
        let p = ob.next_sendable(ob.granted_units()).expect("sendable");
        let n = p.body.len();
        ob.record_sent(0, cached(), 0, 0, n);
    }
    let need = unit_repair_steps(bitmap, range.clone(), &ob, link);
    assert_eq!(need, 0, "step 11 still has an unsent piece");
    for i in range.clone() {
        let (_, off, len) = ob.index[i];
        assert_eq!(piece_step_mask(off, len, link) & need, 0, "piece {i}");
    }
    // The tail sent too (so all of step 11 left) and still clear: a
    // real loss now -- both pieces of the step are re-sent, and only
    // those (the D6 amplification: a step straddling two frames).
    let p = ob.next_sendable(ob.granted_units()).expect("sendable");
    let n = p.body.len();
    ob.record_sent(0, cached(), 0, 0, n);
    let need = unit_repair_steps(bitmap, range.clone(), &ob, link);
    let needs: Vec<usize> = range
        .clone()
        .filter(|&i| {
            let (_, off, len) = ob.index[i];
            piece_step_mask(off, len, link) & need != 0
        })
        .collect();
    assert_eq!(needs, vec![2, 3], "exactly the two pieces of the clear step");

    // Every step held but step 5, which lies in fragment 1 alone
    // (fragment 1 spans steps 3..=7; the 200 KiB unit is 12.5 steps
    // long, so its last piece also overlaps step 12, which is held):
    // only fragment 1 is re-sent.
    let bitmap = !(1u64 << 5);
    let need = unit_repair_steps(bitmap, range.clone(), &ob, link);
    let needs: Vec<usize> = range
        .clone()
        .filter(|&i| {
            let (_, off, len) = ob.index[i];
            piece_step_mask(off, len, link) & need != 0
        })
        .collect();
    assert_eq!(needs, vec![1]);
}

/// Linear `unit_repair_steps` over a 1,024-piece unit (1,024 bytes per
/// piece = 1 MiB, 16 pieces per 16 KiB step) plus step-straddling
/// pieces: verifies identical semantics to checking every step's
/// sent-state explicitly, without nested scanning.
#[test]
fn unit_repair_steps_matches_reference_on_1024_piece_unit() {
    let link = LinkParams::from_mtu(1500);
    let piece_len = 1024usize;
    let total_pieces = 1024usize;
    let body = piece_len * total_pieces;
    let cached = || {
        Some(CachedPiece {
            header: [0u8; 64],
            header_len: 11,
            body: bytes::Bytes::new(),
        })
    };
    let mut ob = StreamOutbox::new_finite(
        0u32,
        0,
        0,
        vec![Reply::chunk(vec![0u8; body])],
        u32::MAX,
        Vec::new(),
        piece_len,
    );
    assert_eq!(ob.index.len(), total_pieces);
    let range = unit_range(&ob.index, 1);

    // Send 1,000 pieces (leaving pieces 1000..1024 unsent: steps 62 and 63
    // are partially/fully unsent).
    for _ in 0..1000 {
        let p = ob.next_sendable(ob.granted_units()).expect("sendable");
        let n = p.body.len();
        ob.record_sent(0, cached(), 0, 0, n);
    }

    // Clear steps 5, 17, 62 (partially unsent), and 63 (fully unsent).
    let bitmap = !((1u64 << 5) | (1u64 << 17) | (1u64 << 62) | (1u64 << 63));
    let need = unit_repair_steps(bitmap, range.clone(), &ob, link);
    assert_eq!(need, (1u64 << 5) | (1u64 << 17));
    let needs: Vec<usize> = range
        .clone()
        .filter(|&i| {
            let (_, off, len) = ob.index[i];
            piece_step_mask(off, len, link) & need != 0
        })
        .collect();
    let mut expected: Vec<usize> = (5 * 16..6 * 16).collect();
    expected.extend(17 * 16..18 * 16);
    assert_eq!(needs, expected);

    // Shift piece 1000's offset back by 512 bytes so it straddles steps
    // 61 and 62; while unsent, step 61 must NOT be requested for repair.
    ob.index[1000] = (1, (62 * 16 * 1024 - 512) as u32, 1024);
    let bitmap = !(1u64 << 61);
    assert_eq!(
        unit_repair_steps(bitmap, range.clone(), &ob, link),
        0,
        "unsent straddling piece suppresses repair for step 61"
    );

    // Once all remaining pieces are sent, step 61 is requested and both
    // the full step-61 pieces and the straddling piece 1000 match.
    for _ in 1000..total_pieces {
        let p = ob.next_sendable(ob.granted_units()).expect("sendable");
        let n = p.body.len();
        ob.record_sent(0, cached(), 0, 0, n);
    }
    let need = unit_repair_steps(bitmap, range.clone(), &ob, link);
    assert_eq!(need, 1u64 << 61);
    assert_ne!(
        piece_step_mask(ob.index[1000].1, ob.index[1000].2, link) & need,
        0,
        "sent straddling piece is selected for repair"
    );
}
