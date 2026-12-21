use super::*;
use super::handshake::hello_ack_datagram;
use crate::config::{REPAIR_STEP_BYTES, UNIT_BYTES};
use crate::rpc::codec::encode_frame;
use crate::rpc::frame::Frame;
use crate::rpc::request::REQUEST_HEADER_LEN;

/// Repair is in bytes, not frames (REVIEW.md R1 step 4, decision
/// D6): one bitmap bit is a 16 KiB step of the unit at any frame
/// size. A 1 MiB request missing step 5 reports exactly that step
/// on the server and is repaired with exactly that step's bytes on
/// the client.
#[test]
fn repair_steps_name_16kib_slices_of_a_one_mib_request() {
    const STEP: usize = 16 * 1024;
    assert_eq!(REPAIR_STEP_BYTES, STEP, "the step is 16 KiB");

    // Server side: the assembly holds everything but step 5.
    let gap = |from: usize, to: usize| bytes::Bytes::from(vec![0u8; to - from]);
    let mut a = RequestAssembly::new(0);
    a.segs.insert(0, gap(0, 5 * STEP));
    a.segs.insert((6 * STEP) as u32, gap(6 * STEP, UNIT_BYTES));
    assert_eq!(a.coverage_bitmap(), u64::MAX ^ (1u64 << 5));

    // Client side: with that report fresh, the repair names step 5.
    let mut client = Session::client(NullBearer, Budget::new(256, 65536), 7u32);
    let mut events = Vec::new();
    let _ = client.poll(0);
    client.handle_datagram(&hello_ack_datagram(41), 7, 0, &mut events, None);
    assert!(client.established());
    let body = vec![0u8; UNIT_BYTES - REQUEST_HEADER_LEN];
    let rid = client
        .submit_stream(0x21, 0, 0, &body, 60_000, 0)
        .expect("a 1 MiB request fits the unit");
    let mut report = Vec::new();
    encode_frame(
        &Frame::AsmReport {
            request_id: rid,
            bitmap: u64::MAX ^ (1u64 << 5),
        },
        &[],
        &mut report,
    );
    client.handle_asm_report(&report, 1_000);
    let ranges: Vec<(u32, u32)> = client
        .asm_repair_ranges(rid, body.len(), 1_100)
        .into_iter()
        .collect();
    assert_eq!(
        ranges,
        vec![((5 * STEP) as u32, (6 * STEP) as u32)],
        "exactly the missing step is re-sent"
    );

    // Without a report: a one-step probe (16 KiB, not a frame). A
    // fresh client: the first one's flow credit is still spent on
    // its unrepaired 1 MiB request.
    let mut client2 = Session::client(NullBearer, Budget::new(256, 65536), 7u32);
    let _ = client2.poll(0);
    client2.handle_datagram(&hello_ack_datagram(42), 7, 0, &mut events, None);
    let rid2 = client2
        .submit_stream(0x21, 0, 0, &body, 60_000, 0)
        .expect("a request without a report");
    let probe: Vec<(u32, u32)> = client2
        .asm_repair_ranges(rid2, body.len(), 1_100)
        .into_iter()
        .collect();
    assert_eq!(probe, vec![(0, STEP as u32)]);
}

/// The assembler holds BYTES, not fragments: a repair re-sends whole
/// 16 KiB steps whose bounds cut through the fragments it retained,
/// so a re-sent fragment can be partly old. Before the trim, the
/// sliver that filled the gap was dropped as a duplicate and the
/// request expired (loss_recovery T1 under 16 KiB steps). This is
/// that trace, fragment by fragment.
#[test]
fn assembly_trims_a_partly_duplicate_fragment_and_completes() {
    // The request: five 63 KiB frames. The third is lost.
    const F: usize = 63 * 1024;
    let len = 5 * F;
    let seg = |from: usize, to: usize| bytes::Bytes::from(vec![0u8; to - from]);
    let mut a = RequestAssembly::new(0);
    assert!(a.insert_segment(0, seg(0, F)).is_none());
    assert!(a.insert_segment(F as u32, seg(F, 2 * F)).is_none());
    assert!(a.insert_segment((3 * F) as u32, seg(3 * F, 4 * F)).is_none());
    assert!(a.insert_segment((4 * F) as u32, seg(4 * F, len)).is_none());
    assert_eq!(a.covered, 2 * F);

    // Repair steps 8..10: [131072, 180224), a 49152-byte fragment
    // starting 1 KiB past the gap's start (the step boundary cuts
    // through the second frame) and ending 13 KiB before the
    // retained fourth frame.
    assert!(a.insert_segment(131_072, seg(131_072, 180_224)).is_none());
    assert_eq!(a.covered, 2 * F, "the 1 KiB sliver is still missing");
    // Steps 0..6 held, 8..10 held, 12..18 held (the fourth and
    // fifth frames merge); 7 and 11 are short. (Step 19, the tail
    // past the payload, is not compared.)
    let short = (a.coverage_bitmap() ^ u64::MAX) & ((1 << 19) - 1);
    assert_eq!(short, (1 << 7) | (1 << 11), "exactly the two short steps");

    // Repair step 7: [114688, 131072), mostly below the covered mark.
    // The old assembler dropped it wholesale as a duplicate.
    assert!(
        a.insert_segment(114_688, seg(114_688, 131_072)).is_none(),
        "partly new: inserted"
    );
    assert_eq!(a.covered, 180_224, "the sliver completed up to the repair");

    // Repair step 11: [180224, 196608), ending inside the retained
    // fourth frame: trimmed to its new 13 KiB.
    assert!(a.insert_segment(180_224, seg(180_224, 196_608)).is_none());
    assert_eq!(a.covered, len, "the chain is complete");
    assert!(!a.complete(), "no header yet: `complete` needs one");
    // Steps 19 (the tail, 322560..) are past the payload.
    assert_eq!(
        (a.coverage_bitmap() ^ u64::MAX) & ((1 << 19) - 1),
        0,
        "every step of the payload is held"
    );

    // A fully duplicate fragment is still handed back for recycling.
    let dup = a
        .insert_segment(200_000, seg(200_000, 200_512))
        .expect("already held");
    assert_eq!(dup.len(), 512);
}

#[test]
fn assembly_cap_expires_oldest_of_peer() {
    let mut server = Session::server(NullBearer, Budget::new(64, 4096));
    server.set_limits(crate::config::Limits {
        assembly_bytes_per_peer: 1_000,
        ..Default::default()
    });
    for (rid, first_seen) in [(1u64, 100u64), (2u64, 200u64)] {
        let mut a = RequestAssembly::new(first_seen);
        a.insert_segment(0, bytes::Bytes::from(vec![0u8; 600]));
        let bytes = a.seg_bytes;
        server.assembling.insert((7u32, rid), a);
        let st = server.peers.entry(7u32).or_default();
        st.assembling += 1;
        st.assembly_bytes += bytes;
        st.assembly_rids.insert(rid);
    }
    let mut events = Vec::new();
    server.enforce_assembly_cap(&7u32, 300, &mut events);
    assert_eq!(server.assembling.len(), 1, "oldest expired over cap");
    assert!(
        server.assembling.contains_key(&(7u32, 2)),
        "newest survives"
    );
    // Under cap now: no-op.
    server.enforce_assembly_cap(&7u32, 300, &mut events);
    assert_eq!(server.assembling.len(), 1);
}

/// Multi-fragment request assemblies must copy fragment bytes out of
/// zero-copy RX/UMEM handles and return the handles immediately for
/// recycling so concurrent PUTs cannot starve the fixed-size RX ring
/// (mirror of the client-side R16 fix in `client/reply.rs`).
#[cfg(feature = "iouring")]
#[test]
fn assembly_does_not_pin_zero_copy_rx_handles() {
    use crate::bearer::OwnedRecv;
    use crate::rpc::request::RequestHeader;

    let arena = reactor_core::buf::BufArena::new(0, 4, 4096).expect("arena");
    let make_owned = |bid: u16, bytes: &[u8]| {
        let mut buf = arena.take_bid(bid).expect("buf");
        buf.as_mut_slice()[..bytes.len()].copy_from_slice(bytes);
        buf.set_len(bytes.len());
        OwnedRecv::new(buf)
    };

    let mut server = Session::server(NullBearer, Budget::new(64, 4096));
    let mut events = Vec::new();
    let header = RequestHeader {
        op: 0x21,
        flags: 0,
        tenant: 0,
        epoch: 0,
        request_id: 99,
        deadline_ms: 0,
        length: 20,
        digest: [0u8; 16],
    };
    let mut header_vec = Vec::with_capacity(REQUEST_HEADER_LEN);
    header.encode(&mut header_vec);
    let header_wire: [u8; REQUEST_HEADER_LEN] = header_vec.try_into().expect("header len");

    // First fragment: REQUEST_HEADER_LEN + 8 body bytes (incomplete; total = 20).
    let mut frag0 = Vec::with_capacity(REQUEST_HEADER_LEN + 8);
    frag0.extend_from_slice(&header_wire);
    frag0.extend_from_slice(b"01234567");
    let owned0 = make_owned(0, &frag0);
    let returned0 = server.assembly_first(
        header,
        header_wire,
        20,
        frag0.len(),
        &7u32,
        10,
        &mut events,
        Some(owned0),
        None,
    );
    assert!(
        returned0.is_some(),
        "first fragment RX handle must be returned immediately for recycling"
    );
    drop(returned0);

    // Continuation fragment: 8-byte rid + 4 body bytes (still incomplete; covered = 12 < 20).
    let mut frag1 = Vec::with_capacity(12);
    frag1.extend_from_slice(&99u64.to_le_bytes());
    frag1.extend_from_slice(b"89ab");
    let owned1 = make_owned(1, &frag1);
    let returned1 = server.assembly_continuation(
        8,
        99,
        frag1.len(),
        &7u32,
        10,
        &mut events,
        Some(owned1),
        None,
    );
    assert!(
        returned1.is_some(),
        "continuation fragment RX handle must be returned immediately for recycling"
    );
    drop(returned1);

    let a = server
        .assembling
        .get(&(7u32, 99))
        .expect("assembly still open");
    assert_eq!(a.covered, 12);
}

#[test]
fn r28_crafted_empty_first_and_continuation_are_malformed() {
    use crate::client::session::wire::FRAME_FLAG_FIRST;
    use crate::rpc::codec::encode_frame;
    use crate::rpc::frame::{Frame, FRAME_TYPE_DATA};
    use crate::rpc::header::{Header, HeaderSpec, HEADER_LEN, VER};
    use crate::rpc::wire::encode_datagram;

    let mut server = Session::server(NullBearer, Budget::new(64, 4096));
    let mut events = Vec::new();
    let req_header = RequestHeader {
        op: 1,
        flags: 0,
        request_id: 77,
        tenant: 0,
        epoch: 0,
        deadline_ms: 0,
        length: 100,
        digest: [0u8; 16],
    };
    let mut header_wire = Vec::with_capacity(REQUEST_HEADER_LEN);
    req_header.encode(&mut header_wire);
    let mut body0 = Vec::new();
    encode_frame(
        &Frame::Data {
            stream_id: 1,
            message_seq: 1,
            offset: 0,
            size: header_wire.len() as u32,
            flags: FRAME_FLAG_FIRST,
        },
        &header_wire,
        &mut body0,
    );
    let mut dg0 = Vec::new();
    let h0 = Header::new(HeaderSpec {
        ver: VER,
        type_: FRAME_TYPE_DATA,
        flags: 0,
        length: body0.len() as u32,
        class: 0,
        hlen: HEADER_LEN as u8,
        session_id: 1,
        packet_number: 1,
    });
    encode_datagram(&h0, &body0, &mut dg0);
    let before = server.malformed;
    let _ = server.handle_datagram(&dg0, 7u32, 10, &mut events, None);
    assert_eq!(server.malformed, before + 1);
    assert!(server.assembling.is_empty());

    // Continuation with 8-byte rid and zero body bytes at offset 0.
    let rid_wire = 77u64.to_le_bytes();
    let mut body1 = Vec::new();
    encode_frame(
        &Frame::Data {
            stream_id: 1,
            message_seq: 1,
            offset: 0,
            size: rid_wire.len() as u32,
            flags: 0,
        },
        &rid_wire,
        &mut body1,
    );
    let mut dg1 = Vec::new();
    let h1 = Header::new(HeaderSpec {
        ver: VER,
        type_: FRAME_TYPE_DATA,
        flags: 0,
        length: body1.len() as u32,
        class: 0,
        hlen: HEADER_LEN as u8,
        session_id: 1,
        packet_number: 2,
    });
    encode_datagram(&h1, &body1, &mut dg1);
    let before = server.malformed;
    let _ = server.handle_datagram(&dg1, 7u32, 10, &mut events, None);
    assert_eq!(server.malformed, before + 1);
    assert!(server.assembling.is_empty());
}

#[test]
fn r38_handle_limit_zero_clamps_to_one() {
    use crate::rpc::codec::encode_frame;
    use crate::rpc::frame::Frame;

    let mut client = Session::client(NullBearer, Budget::new(64, 4096), 1u32);
    let mut body = Vec::new();
    encode_frame(
        &Frame::Limit {
            max_outstanding_smalls: 0,
        },
        &[],
        &mut body,
    );
    client.handle_limit(&body);
    assert_eq!(client.advertised_smalls, 1);
}

#[test]
fn storage_pressure_scales_credits_with_nonzero_floor() {
    let mut s = Session::server(NullBearer, Budget::new(64, 4096));

    // At 0% and 50%, full credits are preserved.
    s.set_storage_pressure_pct(0);
    assert_eq!(s.storage_pressure_pct(), 0);
    assert_eq!(s.apply_storage_pressure(64, 1), 64);

    s.set_storage_pressure_pct(50);
    assert_eq!(s.storage_pressure_pct(), 50);
    assert_eq!(s.apply_storage_pressure(64, 1), 64);

    // At 75%, halfway between base (64) and floor (1).
    s.set_storage_pressure_pct(75);
    let mid = s.apply_storage_pressure(64, 1);
    assert!(mid > 1 && mid < 64, "expected throttled credit, got {mid}");
    assert_eq!(mid, 33);

    // At 100% (and clamped above 100%), minimum non-zero floor.
    s.set_storage_pressure_pct(100);
    assert_eq!(s.apply_storage_pressure(64, 1), 1);
    assert_eq!(s.apply_storage_pressure(64, 0), 1);

    s.set_storage_pressure_pct(250);
    assert_eq!(s.storage_pressure_pct(), 100);
    assert_eq!(s.apply_storage_pressure(64, 4), 4);
}

#[test]
fn regrant_stays_capped_at_effective_len_under_100pct_pressure() {
    use crate::client::session::stream_types::StreamReceive;
    use crate::client::session::wire::{FRAME_FLAG_FIRST, FRAME_FLAG_UNIT_END, REPLY_HEADER_LEN};
    use crate::rpc::codec::encode_frame;
    use crate::rpc::dispatch::STATUS_OK;
    use crate::rpc::frame::{Frame, FRAME_TYPE_DATA};
    use crate::rpc::header::{Header, HeaderSpec, CLASS_BLK, HEADER_LEN, VER};
    use crate::rpc::wire::encode_datagram;

    let mut client = Session::client(NullBearer, Budget::new(64, 65536), 1u32);
    client.handshake = HandshakeState::Established;
    client.id = 1;
    client.set_storage_pressure_pct(100);

    let request_id = 42u64;
    let mut recv = StreamReceive::new(Default::default());
    recv.grant_len = 16;
    recv.granted_units = 8;
    recv.delivered_to = 0;
    client.receiving.insert(request_id, recv);

    let make_unit = |seq: u32| -> Vec<u8> {
        let mut msg = vec![0u8; REPLY_HEADER_LEN + 4];
        msg[0] = STATUS_OK;
        msg[3..11].copy_from_slice(&request_id.to_le_bytes());
        msg[REPLY_HEADER_LEN..].copy_from_slice(b"data");
        let frame = Frame::Data {
            stream_id: 0,
            message_seq: seq,
            offset: 0,
            flags: FRAME_FLAG_FIRST | FRAME_FLAG_UNIT_END,
            size: msg.len() as u32,
        };
        let mut body = Vec::new();
        encode_frame(&frame, &msg, &mut body);
        let h = Header::new(HeaderSpec {
            ver: VER,
            type_: FRAME_TYPE_DATA,
            flags: 0,
            length: body.len() as u32,
            class: CLASS_BLK,
            hlen: HEADER_LEN as u8,
            session_id: 1,
            packet_number: seq as u64,
        });
        let mut dg = Vec::new();
        encode_datagram(&h, &body, &mut dg);
        dg
    };

    let mut events = Vec::new();
    // Units 1..=7 arrive while 8 were previously granted. Under 100% pressure,
    // effective_len is 1, so re-grant must NOT fire and granted_units stays 8.
    for seq in 1..=7u32 {
        let dg = make_unit(seq);
        let _ = client.handle_reply_path(&dg, seq as u64, 100, &mut events, None);
        assert_eq!(
            client.receiving.get(&request_id).unwrap().granted_units,
            8,
            "re-grant must stay throttled at seq={seq}"
        );
        assert_eq!(
            client.grants_sent, 0,
            "must not send re-grant while above effective_len at seq={seq}"
        );
    }

    // When unit 8 arrives, remaining granted window hits 0, so a single
    // forward-progress grant of 1 unit is sent (9 total, never growing to 16).
    let dg = make_unit(8);
    let _ = client.handle_reply_path(&dg, 8, 100, &mut events, None);
    assert_eq!(client.receiving.get(&request_id).unwrap().granted_units, 9);
    assert_eq!(client.grants_sent, 1);
}

#[test]
fn mid_stream_lost_grant_retransmits_grant_on_repair_tick() {
    use crate::client::session::stream_types::StreamReceive;
    use crate::client::session::UNIT_REPAIR_AFTER_MS;

    let mut client = Session::client(NullBearer, Budget::new(64, 65536), 1u32);
    client.handshake = HandshakeState::Established;
    client.id = 1;

    let request_id = 55u64;
    let mut recv = StreamReceive::new(Default::default());
    recv.delivered_to = 4;
    recv.granted_units = 10;
    recv.grant_len = 6;
    recv.last_progress_ms = 100;

    client.check_incomplete_units(request_id, &mut recv, 100 + UNIT_REPAIR_AFTER_MS);
    assert_eq!(client.reports_sent, 1, "report sent for silent head unit");
    assert_eq!(
        client.grants_sent, 1,
        "mid-stream silent head with remaining granted units must retransmit GRANT"
    );
}

#[test]
fn active_receiving_stream_is_not_chased_by_small_pto() {
    let mut client = Session::client(NullBearer, Budget::new(256, 65536), 7u32);
    let mut events = Vec::new();
    let _ = client.poll(0);
    client.handle_datagram(&hello_ack_datagram(41), 7, 0, &mut events, None);
    assert!(client.established());

    let body = vec![0xABu8; 64];
    let rid = client
        .submit_stream(0x21, 0, 0, &body, 60_000, 0)
        .expect("stream submit");
    client
        .receiving
        .get_mut(&rid)
        .expect("submit_stream opens a receiving entry")
        .last_arrival_ms = 1;

    let sent_before = client.sent;
    let resends_before = client.resends_sent();
    let pto_before = client.pto_us();
    client.resend_stalled_small(10_000);
    assert_eq!(
        client.sent, sent_before,
        "active receiving stream must not be re-sent by small PTO"
    );
    assert_eq!(
        client.resends_sent(),
        resends_before,
        "active receiving stream must not emit RESEND on small PTO"
    );
    assert_eq!(
        client.pto_us(),
        pto_before,
        "active receiving stream must not ratchet PTO backoff"
    );

    // Without any reply fragment received yet, the streamed request IS still chased on PTO.
    client.receiving.remove(&rid);
    client.resend_stalled_small(10_001);
    assert!(
        client.sent > sent_before,
        "streamed request without receiving entry must be re-sent on PTO"
    );
    assert_eq!(
        client.resends_sent(),
        resends_before + 1,
        "streamed request without receiving entry must emit RESEND on PTO"
    );
    assert!(
        client.pto_us() > pto_before,
        "streamed request without receiving entry must ratchet PTO backoff"
    );
}

#[test]
fn assembly_cap_skips_scan_on_duplicate_continuation_and_enforces_on_new_bytes() {
    use crate::rpc::request::RequestHeader;

    let mut server = Session::server(NullBearer, Budget::new(64, 4096));
    server.set_limits(crate::config::Limits {
        assembly_bytes_per_peer: 1_000,
        ..Default::default()
    });
    // Manually seed two existing assemblies exceeding the cap.
    let mut a1 = RequestAssembly::new(100);
    a1.header = Some(RequestHeader {
        op: 0x21,
        flags: 0,
        tenant: 0,
        epoch: 0,
        request_id: 1,
        deadline_ms: 0,
        length: 2_000,
        digest: [0u8; 16],
    });
    a1.total = Some(2_000);
    a1.insert_segment(0, bytes::Bytes::from(vec![0u8; 600]));
    let a1_bytes = a1.seg_bytes;
    server.assembling.insert((7u32, 1), a1);

    let mut a2 = RequestAssembly::new(200);
    a2.insert_segment(0, bytes::Bytes::from(vec![0u8; 600]));
    let a2_bytes = a2.seg_bytes;
    server.assembling.insert((7u32, 2), a2);
    let st = server.peers.entry(7u32).or_default();
    st.assembling += 2;
    st.assembly_bytes += a1_bytes + a2_bytes;
    st.assembly_rids.insert(1);
    st.assembly_rids.insert(2);

    // Duplicate continuation adds zero bytes and must NOT scan/expire.
    let mut events = Vec::new();
    let _ = server.assembly_continuation(
        0,
        1,
        12,
        &7u32,
        250,
        &mut events,
        None,
        Some(bytes::Bytes::from_static(b"abcd")),
    );
    assert_eq!(
        server.assembling.len(),
        2,
        "duplicate continuation with zero new bytes must not run enforce_assembly_cap"
    );

    // Continuation adding new bytes MUST enforce assembly_bytes_per_peer.
    let _ = server.assembly_continuation(
        600,
        1,
        12,
        &7u32,
        250,
        &mut events,
        None,
        Some(bytes::Bytes::from_static(b"abcd")),
    );
    assert_eq!(
        server.assembling.len(),
        1,
        "continuation adding bytes must expire oldest assembly over cap"
    );
    assert!(server.assembling.contains_key(&(7u32, 2)));
}

#[test]
fn asm_report_carries_client_sub_session_id() {
    use std::sync::{Arc, Mutex};

    struct CaptureBearer {
        sent: Arc<Mutex<Vec<Vec<u8>>>>,
    }

    impl Bearer for CaptureBearer {
        type Peer = u32;

        fn send(&mut self, bytes: &[u8], _peer: &u32) -> std::io::Result<usize> {
            self.sent.lock().unwrap().push(bytes.to_vec());
            Ok(bytes.len())
        }

        fn poll_recv(&mut self, _buf: &mut [u8]) -> std::io::Result<Option<(usize, u32)>> {
            Ok(None)
        }

        fn capabilities(&self) -> crate::bearer::Capabilities {
            crate::bearer::Capabilities::default()
        }

        fn sent_packets(&self) -> usize {
            self.sent.lock().unwrap().len()
        }

        fn received_packets(&self) -> usize {
            0
        }
    }

    let sent = Arc::new(Mutex::new(Vec::new()));
    let mut server = Session::server(
        CaptureBearer { sent: sent.clone() },
        Budget::new(64, 4096),
    );
    let session_id = 0x1234_5678u64;
    let request_id = (session_id << 32) | 42;
    server.send_asm_report(&7u32, request_id, 0b1011);
    let _ = server.poll(0);

    let captured = sent.lock().unwrap();
    assert_eq!(captured.len(), 1, "expected one ASM_REPORT datagram");
    let (hdr, _body) = crate::rpc::wire::decode_datagram(&captured[0]).expect("valid datagram");
    assert_eq!(hdr.type_, crate::rpc::frame::FRAME_TYPE_ASM_REPORT);
    assert_eq!(hdr.session_id, session_id, "ASM_REPORT must route to request_id >> 32");
    assert_ne!(hdr.session_id, 0);
}

#[test]
fn out_of_order_continuation_flood_without_header_is_capped() {
    let mut server = Session::server(NullBearer, Budget::new(64, 4096));
    let unit_limit = server.link_for(&7u32).unit_bytes();
    let peer_cap = unit_limit.min(8192);
    server.set_limits(crate::config::Limits {
        assembly_bytes_per_peer: peer_cap,
        ..Default::default()
    });
    let mut events = Vec::new();

    // 1. Offset + seg_len exceeding unit_bytes must be rejected before allocating/inserting.
    let bad_chunk = bytes::Bytes::from(vec![0xabu8; 64]);
    let _ = server.assembly_continuation(
        (unit_limit - 32) as u32,
        10,
        8 + bad_chunk.len(),
        &7u32,
        10,
        &mut events,
        None,
        Some(bad_chunk),
    );
    assert!(!server.assembling.contains_key(&(7u32, 10)));
    assert_eq!(server.malformed, 1);

    // 2. Flood out-of-order continuations (withholding fragment 0) across multiple rids.
    let chunk_size = 1024usize;
    let max_chunks = (peer_cap / chunk_size) + 12;
    for rid in 1u64..=3u64 {
        for i in 1..=max_chunks {
            let off = i * chunk_size;
            if off + chunk_size > unit_limit {
                break;
            }
            let chunk = bytes::Bytes::from(vec![rid as u8; chunk_size]);
            let _ = server.assembly_continuation(
                off as u32,
                rid,
                8 + chunk.len(),
                &7u32,
                10 + rid * 100 + i as u64,
                &mut events,
                None,
                Some(chunk),
            );
            let held = server
                .peers
                .get(&7u32)
                .map(|st| st.assembly_bytes)
                .unwrap_or(0);
            assert!(
                held <= peer_cap,
                "peer assembly bytes {held} exceeded cap {peer_cap} on rid={rid} i={i}"
            );
            for a in server.assembling.values() {
                assert!(
                    a.seg_bytes <= unit_limit,
                    "assembly seg_bytes {} exceeded unit_limit {unit_limit}",
                    a.seg_bytes
                );
            }
        }
    }

    // 3. Tiny non-contiguous out-of-order fragments past the pending cap (4096) are dropped.
    server.set_limits(crate::config::Limits {
        assembly_bytes_per_peer: 1 << 20,
        ..Default::default()
    });
    let malformed_before = server.malformed;
    for i in 0..4097u32 {
        let off = 2 + i * 2;
        if (off as usize) + 1 > unit_limit {
            break;
        }
        let chunk = bytes::Bytes::from_static(b"x");
        let _ = server.assembly_continuation(
            off,
            999,
            8 + chunk.len(),
            &8u32,
            500,
            &mut events,
            None,
            Some(chunk),
        );
    }
    assert!(
        !server.assembling.contains_key(&(8u32, 999)),
        "assembly exceeding 4096 pending segments must be dropped"
    );
    assert_eq!(server.malformed, malformed_before + 1);
}
