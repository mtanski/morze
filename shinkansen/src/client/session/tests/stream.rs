use super::*;
use super::server::outbox::{piece_needs_repair, unit_range};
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
        while let Some(p) = ob.next_sendable(ob.granted_units(), FRAME_BYTES_BLK) {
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
    for i in range.clone() {
        assert!(!piece_needs_repair(bitmap, i, range.clone(), &ob, link), "piece {i} unsent");
    }
    // Fragments 0..=2 sent and held, the tail NOT sent yet (the window
    // holds it): fragment 2 overlaps the clear step 11, but that step
    // has an unsent piece -- the server's own pause. Nothing to repair.
    for _ in 0..3 {
        let p = ob.next_sendable(ob.granted_units(), full).expect("sendable");
        let n = p.body.len();
        ob.record_sent(0, cached(), 0, 0, n);
    }
    for i in range.clone() {
        assert!(!piece_needs_repair(bitmap, i, range.clone(), &ob, link), "piece {i}");
    }
    // The tail sent too (so all of step 11 left) and still clear: a
    // real loss now -- both pieces of the step are re-sent, and only
    // those (the D6 amplification: a step straddling two frames).
    let p = ob.next_sendable(ob.granted_units(), full).expect("sendable");
    let n = p.body.len();
    ob.record_sent(0, cached(), 0, 0, n);
    let needs: Vec<usize> = range
        .clone()
        .filter(|&i| piece_needs_repair(bitmap, i, range.clone(), &ob, link))
        .collect();
    assert_eq!(needs, vec![2, 3], "exactly the two pieces of the clear step");

    // Every step held but step 5, which lies in fragment 1 alone
    // (fragment 1 spans steps 3..=7; the 200 KiB unit is 12.5 steps
    // long, so its last piece also overlaps step 12, which is held):
    // only fragment 1 is re-sent.
    let bitmap = !(1u64 << 5);
    let needs: Vec<usize> = range
        .clone()
        .filter(|&i| piece_needs_repair(bitmap, i, range.clone(), &ob, link))
        .collect();
    assert_eq!(needs, vec![1]);
}
