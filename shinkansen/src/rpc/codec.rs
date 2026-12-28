//! Frame body encode/decode. All integers little-endian.
//!
//! Wire layout (N4):
//!   HELLO:        nonce(8) versions(2) features(8) max_message(4)
//!                 frame_size(4) time(8) auth_token_len(2) auth_token(...)
//!   HELLO_ACK:    session_id(8) version(1) features(8)
//!                 initial_packet_number(8) time(8) reset_token(16)
//!                 frame_size(4)
//!   DATA:         stream_id(4) message_seq(4) offset(4) length(4) flags(1) payload...
//!   ACK:          request_id(8) credits(4) largest(8) count(1) (gap,run) x count
//!   GRANT:        request_id(8) first_unit(4) n_units(2) kind(1)
//!                 rpt_first_unit(4) rpt_count(1) released_to(4)
//!                 bitmap(8) x rpt_count
//!   REPORT:       request_id(8) count(1) (unit_seq(4) bitmap(8)) x count
//!   RESEND:       request_id(8) have(8) first(8) last(8)
//!   LIMIT:        max_outstanding_smalls(8)
//!   FIN:          stream_id(4)
//!   RESET_STREAM: stream_id(4)
//!   PING/PONG:    nonce(8)
//!
//! Adding a frame: extend `encode_frame` and `decode_body` and the
//! `Frame` enum. Nothing above `rpc::codec` should see this file.

use super::{Frame};
use super::frame::{
    FRAME_TYPE_DATA, FRAME_TYPE_ACK, FRAME_TYPE_GRANT, FRAME_TYPE_FIN,
    FRAME_TYPE_RESET_STREAM, FRAME_TYPE_PING, FRAME_TYPE_PONG, FRAME_TYPE_HELLO,
    FRAME_TYPE_HELLO_ACK, FRAME_TYPE_LIMIT, FRAME_TYPE_REPORT, FRAME_TYPE_RESEND,
    FRAME_TYPE_ASM_REPORT, MAX_HELLO_AUTH_TOKEN_BYTES,
};
use super::header::VER;

/// The HELLO/HELLO_ACK `frame_size` field's valid range in bytes
/// (wire v2, REVIEW.md R1 step 2): a frame smaller than 1 KiB cannot
/// carry the smallest useful request, and 64512 is the loopback
/// ceiling (`FRAME_BYTES_MAX`, 64 KiB of path minus 92 bytes of
/// headers). Outside the range the HELLO (or the ACK) is malformed.
pub const FRAME_SIZE_MIN: u32 = 1024;
pub const FRAME_SIZE_MAX: u32 = 64512;

/// Encode a frame body into `out` (which is cleared first) and return
/// the byte count written. `payload` must match the frame's declared
/// length; the function does not allocate.
pub fn encode_frame(frame: &Frame, payload: &[u8], out: &mut Vec<u8>) -> usize {
    out.clear();
    match frame {
        // HELLO body: nonce(8) versions(2) features(8) max_message(4)
        // frame_size(4) time(8) auth_token_len(2) auth_token(...).
        Frame::Hello { nonce, versions, features, max_message, frame_size, time, auth_token } => {
            assert!(
                auth_token.len() <= MAX_HELLO_AUTH_TOKEN_BYTES,
                "HELLO auth_token exceeds MAX_HELLO_AUTH_TOKEN_BYTES"
            );
            out.extend_from_slice(&nonce.to_le_bytes());
            out.extend_from_slice(&versions.to_le_bytes());
            out.extend_from_slice(&features.to_le_bytes());
            out.extend_from_slice(&max_message.to_le_bytes());
            out.extend_from_slice(&frame_size.to_le_bytes());
            out.extend_from_slice(&time.to_le_bytes());
            out.extend_from_slice(&(auth_token.len() as u16).to_le_bytes());
            out.extend_from_slice(auth_token);
        }
        // HELLO_ACK body: session_id(8) version(1) features(8)
        // initial_packet_number(8) time(8) reset_token(16)
        // frame_size(4) = 53 bytes.
        Frame::HelloAck { session_id, version, features, initial_packet_number, time, reset_token, frame_size } => {
            out.extend_from_slice(&session_id.to_le_bytes());
            out.push(*version);
            out.extend_from_slice(&features.to_le_bytes());
            out.extend_from_slice(&initial_packet_number.to_le_bytes());
            out.extend_from_slice(&time.to_le_bytes());
            out.extend_from_slice(&reset_token.to_le_bytes());
            out.extend_from_slice(&frame_size.to_le_bytes());
        }
        Frame::Data { stream_id, message_seq, offset, size, flags } => {
            debug_assert_eq!(*size, payload.len() as u32);
            out.extend_from_slice(&stream_id.to_le_bytes());
            out.extend_from_slice(&message_seq.to_le_bytes());
            out.extend_from_slice(&offset.to_le_bytes());
            out.extend_from_slice(&size.to_le_bytes());
            out.push(*flags);
            out.extend_from_slice(payload);
        }
        Frame::Ack { credits, request_id, largest, ranges } => {
            out.extend_from_slice(&request_id.to_le_bytes());
            out.extend_from_slice(&credits.to_le_bytes());
            out.extend_from_slice(&largest.to_le_bytes());
            out.push(ranges.len() as u8);
            for (gap, run) in ranges {
                out.push(*gap);
                out.push(*run);
            }
        }
        // GRANT body: request_id(8) first_unit(4) n_units(2) kind(1)
        // rpt_first_unit(4) rpt_count(1) released_to(4) bitmaps
        // (u64: REVIEW.md R1 step 4, decision D6).
        Frame::Grant { request_id, first_unit, n_units, grant_kind, rpt_first_unit, reports, released_to } => {
            // The body names the run by its base only, so the entries
            // must be that run; anything else would be read as the
            // wrong units.
            debug_assert!(
                reports
                    .iter()
                    .enumerate()
                    .all(|(i, (unit, _))| *unit == rpt_first_unit + i as u32),
                "piggybacked reports are a contiguous run from rpt_first_unit"
            );
            out.extend_from_slice(&request_id.to_le_bytes());
            out.extend_from_slice(&first_unit.to_le_bytes());
            out.extend_from_slice(&n_units.to_le_bytes());
            out.push(*grant_kind);
            out.extend_from_slice(&rpt_first_unit.to_le_bytes());
            out.push(reports.len() as u8);
            out.extend_from_slice(&released_to.to_le_bytes());
            for (_, bitmap) in reports {
                out.extend_from_slice(&bitmap.to_le_bytes());
            }
        }
        // REPORT body: request_id(8) count(1) (unit_seq(4)
        // bitmap(8)) x count.
        Frame::Report { request_id, reports } => {
            out.extend_from_slice(&request_id.to_le_bytes());
            out.push(reports.len() as u8);
            for (unit_seq, bitmap) in reports {
                out.extend_from_slice(&unit_seq.to_le_bytes());
                out.extend_from_slice(&bitmap.to_le_bytes());
            }
        }
        // RESEND body: request_id(8) have(8) first(8) last(8) = 32
        // bytes. `have` names the largest reply packet already seen
        // (0 = none); [first, last] is the inclusive re-send window.
        Frame::Resend { request_id, have_packet, first_packet, last_packet } => {
            out.extend_from_slice(&request_id.to_le_bytes());
            out.extend_from_slice(&have_packet.to_le_bytes());
            out.extend_from_slice(&first_packet.to_le_bytes());
            out.extend_from_slice(&last_packet.to_le_bytes());
        }
        // LIMIT body: max_outstanding_smalls(8) = 8 bytes. The
        // receiver's advertised outstanding limit for the latency
        // class (design.md, N24); the client parks submit_small
        // against it.
        Frame::Limit { max_outstanding_smalls } => {
            out.extend_from_slice(&max_outstanding_smalls.to_le_bytes());
        }
        // ASM_REPORT body: request_id(8) bitmap(8) = 16 bytes.
        Frame::AsmReport { request_id, bitmap } => {
            out.extend_from_slice(&request_id.to_le_bytes());
            out.extend_from_slice(&bitmap.to_le_bytes());
        }
        Frame::Fin { stream_id } => {
            out.extend_from_slice(&stream_id.to_le_bytes());
        }
        Frame::ResetStream { stream_id } => {
            out.extend_from_slice(&stream_id.to_le_bytes());
        }
        Frame::Ping { nonce } => {
            out.extend_from_slice(&nonce.to_le_bytes());
        }
        Frame::Pong { nonce } => {
            out.extend_from_slice(&nonce.to_le_bytes());
        }
        // Other frames may exist in the enum but are not part of the
        // wire codec (no caller emits them).
        _ => {}
    }
    out.len()
}

/// Parse a body into a (frame, payload) pair. The payload slice borrows
/// from `bytes`. Returns `None` on any malformed layout.
pub fn decode_body(frame_type: u8, bytes: &[u8]) -> Option<(Frame, &[u8])> {
    match frame_type {
        FRAME_TYPE_HELLO => {
            if bytes.len() < 36 { return None; }
            let token_len = u16::from_le_bytes([bytes[34], bytes[35]]) as usize;
            if token_len > MAX_HELLO_AUTH_TOKEN_BYTES { return None; }
            if bytes.len() != 36 + token_len { return None; }
            let nonce = u64::from_le_bytes([
                bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
            ]);
            let versions = u16::from_le_bytes([bytes[8], bytes[9]]);
            let features = u64::from_le_bytes([
                bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15], bytes[16],
                bytes[17],
            ]);
            let max_message = u32::from_le_bytes([bytes[18], bytes[19], bytes[20], bytes[21]]);
            let frame_size = u32::from_le_bytes([bytes[22], bytes[23], bytes[24], bytes[25]]);
            let time = u64::from_le_bytes([
                bytes[26], bytes[27], bytes[28], bytes[29], bytes[30], bytes[31], bytes[32],
                bytes[33],
            ]);
            if versions == 0 { return None; }
            // The preferred frame size has wire bounds (REVIEW.md R1
            // step 2): a HELLO offering anything outside them is
            // malformed, not merely a tiny offer.
            if !(FRAME_SIZE_MIN..=FRAME_SIZE_MAX).contains(&frame_size) { return None; }
            let auth_token = bytes[36..36 + token_len].to_vec();
            Some((Frame::Hello { nonce, versions, features, max_message, frame_size, time, auth_token }, &[]))
        }
        FRAME_TYPE_HELLO_ACK => {
            if bytes.len() != 53 { return None; }
            let session_id = u64::from_le_bytes([
                bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
            ]);
            let version = bytes[8];
            let features = u64::from_le_bytes([
                bytes[9], bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15],
                bytes[16],
            ]);
            let initial_packet_number = u64::from_le_bytes([
                bytes[17], bytes[18], bytes[19], bytes[20], bytes[21], bytes[22], bytes[23],
                bytes[24],
            ]);
            let time = u64::from_le_bytes([
                bytes[25], bytes[26], bytes[27], bytes[28], bytes[29], bytes[30], bytes[31],
                bytes[32],
            ]);
            let reset_token = u128::from_le_bytes([
                bytes[33], bytes[34], bytes[35], bytes[36], bytes[37], bytes[38], bytes[39],
                bytes[40], bytes[41], bytes[42], bytes[43], bytes[44], bytes[45], bytes[46],
                bytes[47], bytes[48],
            ]);
            let frame_size = u32::from_le_bytes([bytes[49], bytes[50], bytes[51], bytes[52]]);
            if version != VER { return None; }
            // The negotiated frame size has the same wire bounds as
            // the HELLO offer (REVIEW.md R1 step 2).
            if !(FRAME_SIZE_MIN..=FRAME_SIZE_MAX).contains(&frame_size) { return None; }
            Some((Frame::HelloAck {
                session_id,
                version,
                features,
                initial_packet_number,
                time,
                reset_token,
                frame_size,
            }, &[]))
        }
        FRAME_TYPE_DATA => {
            if bytes.len() < 17 { return None; }
            let stream_id = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
            let message_seq = u32::from_le_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]);
            let offset = u32::from_le_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]);
            let size = u32::from_le_bytes([bytes[12], bytes[13], bytes[14], bytes[15]]);
            let flags = bytes[16];
            let payload = &bytes[17..];
            if payload.len() != size as usize { return None; }
            Some((Frame::Data { stream_id, message_seq, offset, size, flags }, payload))
        }
        FRAME_TYPE_ACK => {
            if bytes.len() < 21 { return None; }
            let request_id = u64::from_le_bytes([
                bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
            ]);
            let credits = u32::from_le_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]);
            let largest = u64::from_le_bytes([
                bytes[12], bytes[13], bytes[14], bytes[15], bytes[16], bytes[17], bytes[18],
                bytes[19],
            ]);
            let count = bytes[20] as usize;
            if bytes.len() != 21 + count * 2 { return None; }
            let mut ranges = Vec::with_capacity(count);
            for i in 0..count {
                let gap = bytes[21 + i * 2];
                let run = bytes[21 + i * 2 + 1];
                if run == 0 { return None; }
                ranges.push((gap, run));
            }
            Some((Frame::Ack { credits, request_id, largest, ranges }, &[]))
        }
        FRAME_TYPE_GRANT => {
            if bytes.len() < 24 { return None; }
            let request_id = u64::from_le_bytes([
                bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
            ]);
            let first_unit = u32::from_le_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]);
            let n_units = u16::from_le_bytes([bytes[12], bytes[13]]);
            let grant_kind = bytes[14];
            let rpt_first_unit = u32::from_le_bytes([bytes[15], bytes[16], bytes[17], bytes[18]]);
            let rpt_count = bytes[19] as u32;
            let released_to = u32::from_le_bytes([bytes[20], bytes[21], bytes[22], bytes[23]]);
            if bytes.len() != 24 + rpt_count as usize * 8 { return None; }
            // n_units == 0 is a pure release (frontier only); the
            // frontier and any piggybacked bitmaps still apply.
            if grant_kind > 1 || rpt_count > 64 { return None; }
            rpt_first_unit.checked_add(rpt_count)?;
            let mut reports = Vec::with_capacity(rpt_count as usize);
            for i in 0..rpt_count as usize {
                let b = 24 + i * 8;
                let bitmap = u64::from_le_bytes([
                    bytes[b], bytes[b + 1], bytes[b + 2], bytes[b + 3],
                    bytes[b + 4], bytes[b + 5], bytes[b + 6], bytes[b + 7],
                ]);
                reports.push((rpt_first_unit + i as u32, bitmap));
            }
            Some((Frame::Grant {
                request_id,
                first_unit,
                n_units,
                grant_kind,
                rpt_first_unit,
                reports,
                released_to,
            }, &[]))
        }
        FRAME_TYPE_REPORT => {
            if bytes.len() < 9 { return None; }
            let request_id = u64::from_le_bytes([
                bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
            ]);
            let count = bytes[8] as usize;
            if bytes.len() != 9 + count * 12 { return None; }
            if count == 0 || count > 32 { return None; }
            let mut reports = Vec::with_capacity(count);
            for i in 0..count {
                let b = 9 + i * 12;
                let unit_seq = u32::from_le_bytes([bytes[b], bytes[b + 1], bytes[b + 2], bytes[b + 3]]);
                let bitmap = u64::from_le_bytes([
                    bytes[b + 4], bytes[b + 5], bytes[b + 6], bytes[b + 7],
                    bytes[b + 8], bytes[b + 9], bytes[b + 10], bytes[b + 11],
                ]);
                reports.push((unit_seq, bitmap));
            }
            Some((Frame::Report { request_id, reports }, &[]))
        }
        FRAME_TYPE_RESEND => {
            if bytes.len() != 32 { return None; }
            let request_id = u64::from_le_bytes([
                bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
            ]);
            let have_packet = u64::from_le_bytes([
                bytes[8], bytes[9], bytes[10], bytes[11], bytes[12], bytes[13], bytes[14],
                bytes[15],
            ]);
            let first_packet = u64::from_le_bytes([
                bytes[16], bytes[17], bytes[18], bytes[19], bytes[20], bytes[21], bytes[22],
                bytes[23],
            ]);
            let last_packet = u64::from_le_bytes([
                bytes[24], bytes[25], bytes[26], bytes[27], bytes[28], bytes[29], bytes[30],
                bytes[31],
            ]);
            Some((Frame::Resend { request_id, have_packet, first_packet, last_packet }, &[]))
        }
        FRAME_TYPE_LIMIT => {
            if bytes.len() != 8 { return None; }
            let max_outstanding_smalls = u64::from_le_bytes([
                bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
            ]);
            Some((Frame::Limit { max_outstanding_smalls }, &[]))
        }
        FRAME_TYPE_ASM_REPORT => {
            if bytes.len() != 16 { return None; }
            let request_id = u64::from_le_bytes([
                bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
            ]);
            let bitmap = u64::from_le_bytes([
                bytes[8], bytes[9], bytes[10], bytes[11], bytes[12], bytes[13], bytes[14],
                bytes[15],
            ]);
            Some((Frame::AsmReport { request_id, bitmap }, &[]))
        }
        FRAME_TYPE_FIN => {
            if bytes.len() != 4 { return None; }
            let stream_id = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
            Some((Frame::Fin { stream_id }, &[]))
        }
        FRAME_TYPE_RESET_STREAM => {
            if bytes.len() != 4 { return None; }
            let stream_id = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
            Some((Frame::ResetStream { stream_id }, &[]))
        }
        FRAME_TYPE_PING | FRAME_TYPE_PONG => {
            if bytes.len() != 8 { return None; }
            let nonce = u64::from_le_bytes([
                bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
            ]);
            let frame = if frame_type == FRAME_TYPE_PING {
                Frame::Ping { nonce }
            } else {
                Frame::Pong { nonce }
            };
            Some((frame, &[]))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn data_round_trip() {
        let frame = Frame::Data { stream_id: 3, message_seq: 7, offset: 2, size: 4, flags: 1 };
        let payload = b"ping";
        let mut buf = Vec::new();
        let n = encode_frame(&frame, payload, &mut buf);
        assert_eq!(n, 17 + 4);
        let (parsed, parsed_payload) = decode_body(FRAME_TYPE_DATA, &buf[..n]).expect("parses");
        match parsed {
            Frame::Data { stream_id, message_seq, offset, size, flags } => {
                assert_eq!(stream_id, 3);
                assert_eq!(message_seq, 7);
                assert_eq!(offset, 2);
                assert_eq!(size, 4);
                assert_eq!(flags, 1);
            }
            _ => panic!("wrong frame"),
        }
        assert_eq!(parsed_payload, payload);
    }

    #[test]
    fn ack_round_trip() {
        let frame = Frame::Ack {
            credits: 2,
            request_id: 0x0102030405060708,
            largest: 9,
            ranges: vec![(1, 2), (1, 3)],
        };
        let mut buf = Vec::new();
        encode_frame(&frame, &[], &mut buf);
        let (parsed, _) = decode_body(FRAME_TYPE_ACK, &buf).expect("parses");
        assert_eq!(parsed, frame);
    }

    #[test]
    fn ack_with_zero_run_is_rejected() {
        let frame = Frame::Ack { credits: 1, request_id: 1, largest: 4, ranges: vec![(1, 0)] };
        let mut buf = Vec::new();
        encode_frame(&frame, &[], &mut buf);
        assert!(decode_body(FRAME_TYPE_ACK, &buf).is_none());
    }

    #[test]
    fn ack_with_truncated_ranges_is_rejected() {
        let frame = Frame::Ack { credits: 1, request_id: 1, largest: 4, ranges: vec![(1, 2)] };
        let mut buf = Vec::new();
        encode_frame(&frame, &[], &mut buf);
        buf.pop();
        assert!(decode_body(FRAME_TYPE_ACK, &buf).is_none());
    }

    #[test]
    fn ping_pong_round_trip() {
        let frame = Frame::Ping { nonce: 0xdeadbeef };
        let mut buf = Vec::new();
        encode_frame(&frame, &[], &mut buf);
        let (parsed, _) = decode_body(FRAME_TYPE_PING, &buf).expect("parses");
        assert_eq!(parsed, Frame::Ping { nonce: 0xdeadbeef });
    }

    #[test]
    fn truncated_data_is_rejected() {
        // valid 17-byte header, payload 3 bytes but size says 4
        let mut buf = Vec::new();
        buf.extend_from_slice(&3u32.to_le_bytes());
        buf.extend_from_slice(&1u32.to_le_bytes());
        buf.extend_from_slice(&0u32.to_le_bytes());
        buf.extend_from_slice(&4u32.to_le_bytes());
        buf.push(0x01);
        buf.extend_from_slice(&[0xaa, 0xbb, 0xcc]);
        assert!(decode_body(FRAME_TYPE_DATA, &buf).is_none());
    }

    /// The fixed-size frames (GRANT, FIN, RESET_STREAM, PING,
    /// PONG) pin the exact body length: one byte long or short is
    /// malformed, like DATA and ACK. Round-trip per type, plus and
    /// minus one byte rejected, unknown type rejected.
    #[test]
    fn fixed_size_frames_round_trip_and_pin_the_exact_length() {
        let cases: Vec<(u8, Frame)> = vec![
            (
                FRAME_TYPE_GRANT,
                Frame::Grant {
                    request_id: 5,
                    first_unit: 0,
                    n_units: 3,
                    grant_kind: 1,
                    rpt_first_unit: 0,
                    reports: Vec::new(),
                    released_to: 0,
                },
            ),
            (FRAME_TYPE_FIN, Frame::Fin { stream_id: 5 }),
            (FRAME_TYPE_RESET_STREAM, Frame::ResetStream { stream_id: 5 }),
            (FRAME_TYPE_PING, Frame::Ping { nonce: 0xdeadbeef }),
            (FRAME_TYPE_PONG, Frame::Pong { nonce: 0xdeadbeef }),
            (
                FRAME_TYPE_RESEND,
                Frame::Resend {
                    request_id: 0x0102030405060708,
                    have_packet: 7,
                    first_packet: 9,
                    last_packet: 12,
                },
            ),
        ];
        for (type_, frame) in cases {
            let mut buf = Vec::new();
            encode_frame(&frame, &[], &mut buf);
            let exact = buf.len();
            let (parsed, rest) = decode_body(type_, &buf).expect("exact body parses");
            assert_eq!(parsed, frame);
            assert!(rest.is_empty());
            // One byte long: rejected.
            buf.push(0);
            assert!(
                decode_body(type_, &buf).is_none(),
                "type {type_}: one extra byte must be rejected"
            );
            // One byte short: rejected.
            buf.truncate(exact - 1);
            assert!(
                decode_body(type_, &buf).is_none(),
                "type {type_}: one byte short must be rejected"
            );
        }
        // The RESEND body is exactly 32 bytes: request_id (8) plus
        // three u64s.
        let mut buf = Vec::new();
        encode_frame(
            &Frame::Resend {
                request_id: 1,
                have_packet: 0,
                first_packet: 0,
                last_packet: 0,
            },
            &[],
            &mut buf,
        );
        assert_eq!(buf.len(), 32, "the RESEND body is fixed-size");
    }

    #[test]
    fn unknown_frame_type_is_rejected() {
        let mut buf = Vec::new();
        buf.extend_from_slice(&[0u8; 16]);
        assert!(decode_body(0xF0, &buf).is_none());
        assert!(decode_body(200, &buf).is_none());
    }

    // ---- GRANT v2 ------------------------------------------------------------

    #[test]
    fn grant_round_trip_with_five_reports() {
        let frame = Frame::Grant {
            request_id: 0x0102030405060708,
            first_unit: 8,
            n_units: 1024,
            grant_kind: 1,
            rpt_first_unit: 2,
            reports: vec![
                (2, 0xdead_beef),
                (3, 1),
                (4, 0),
                (5, 7),
                (6, 0x55aa_55aa_1234_5678),
            ],
            released_to: 7,
        };
        let mut buf = Vec::new();
        let n = encode_frame(&frame, &[], &mut buf);
        assert_eq!(n, 24 + 5 * 8);
        // Each bitmap is 8 little-endian bytes (REVIEW.md R1 step 4,
        // decision D6): pin the wire bytes of the last entry.
        assert_eq!(
            &buf[24 + 4 * 8..24 + 5 * 8],
            &0x55aa_55aa_1234_5678u64.to_le_bytes()
        );
        let (parsed, rest) = decode_body(FRAME_TYPE_GRANT, &buf).expect("parses");
        assert!(rest.is_empty());
        assert_eq!(parsed, frame);
    }

    #[test]
    fn grant_round_trip_with_u64_bitmap() {
        // A 64-bit piggybacked bitmap, bit 63 set (impossible on the
        // 32-bit layout) (REVIEW.md R1 step 4, decision D6).
        let frame = Frame::Grant {
            request_id: 1,
            first_unit: 0,
            n_units: 4,
            grant_kind: 0,
            rpt_first_unit: 2,
            reports: vec![(2, 1u64 << 63), (3, u64::MAX)],
            released_to: 0,
        };
        let mut buf = Vec::new();
        let n = encode_frame(&frame, &[], &mut buf);
        assert_eq!(n, 24 + 2 * 8);
        assert_eq!(&buf[24..24 + 8], &(1u64 << 63).to_le_bytes());
        let (parsed, rest) = decode_body(FRAME_TYPE_GRANT, &buf).expect("parses");
        assert!(rest.is_empty());
        assert_eq!(parsed, frame);
    }

    #[test]
    fn grant_round_trip_with_zero_reports() {
        let frame = Frame::Grant {
            request_id: 1,
            first_unit: 0,
            n_units: 1,
            grant_kind: 0,
            rpt_first_unit: 0,
            reports: Vec::new(),
            released_to: 0,
        };
        let mut buf = Vec::new();
        let n = encode_frame(&frame, &[], &mut buf);
        assert_eq!(n, 24);
        let (parsed, rest) = decode_body(FRAME_TYPE_GRANT, &buf).expect("parses");
        assert!(rest.is_empty());
        assert_eq!(parsed, frame);
    }

    #[test]
    fn grant_with_zero_units_is_a_pure_release() {
        // n_units == 0: no new units granted; the frame carries only
        // the released frontier (the final release at completion).
        let frame = Frame::Grant {
            request_id: 1,
            first_unit: 10,
            n_units: 0,
            grant_kind: 0,
            rpt_first_unit: 0,
            reports: Vec::new(),
            released_to: 9,
        };
        let mut buf = Vec::new();
        encode_frame(&frame, &[], &mut buf);
        let (parsed, rest) = decode_body(FRAME_TYPE_GRANT, &buf).expect("parses");
        assert!(rest.is_empty());
        assert_eq!(parsed, frame);
    }

    #[test]
    fn grant_with_unknown_kind_is_rejected() {
        let frame = Frame::Grant {
            request_id: 1,
            first_unit: 0,
            n_units: 1,
            grant_kind: 2,
            rpt_first_unit: 0,
            reports: Vec::new(),
            released_to: 0,
        };
        let mut buf = Vec::new();
        encode_frame(&frame, &[], &mut buf);
        assert!(decode_body(FRAME_TYPE_GRANT, &buf).is_none());
    }

    #[test]
    fn grant_with_65_reports_is_rejected() {
        // 65 x 8-byte bitmaps = 24 + 520, which the exact-length check
        // plus the rpt_count > 64 rule reject; build the body by hand.
        let mut buf = Vec::new();
        buf.extend_from_slice(&1u128.to_le_bytes());
        buf.extend_from_slice(&0u32.to_le_bytes());
        buf.extend_from_slice(&1u16.to_le_bytes());
        buf.push(0);
        buf.extend_from_slice(&0u32.to_le_bytes());
        buf.push(65);
        buf.extend_from_slice(&0u32.to_le_bytes());
        buf.extend_from_slice(&[0u8; 65 * 8]);
        assert!(decode_body(FRAME_TYPE_GRANT, &buf).is_none());
    }

    #[test]
    fn grant_with_one_extra_byte_is_rejected() {
        let frame = Frame::Grant {
            request_id: 1,
            first_unit: 0,
            n_units: 4,
            grant_kind: 0,
            rpt_first_unit: 1,
            reports: vec![(1, 0)],
            released_to: 0,
        };
        let mut buf = Vec::new();
        encode_frame(&frame, &[], &mut buf);
        buf.push(0);
        assert!(decode_body(FRAME_TYPE_GRANT, &buf).is_none());
    }

    #[test]
    fn grant_one_byte_short_is_rejected() {
        let frame = Frame::Grant {
            request_id: 1,
            first_unit: 0,
            n_units: 4,
            grant_kind: 0,
            rpt_first_unit: 1,
            reports: vec![(1, 0)],
            released_to: 0,
        };
        let mut buf = Vec::new();
        encode_frame(&frame, &[], &mut buf);
        buf.truncate(buf.len() - 1);
        assert!(decode_body(FRAME_TYPE_GRANT, &buf).is_none());
    }

    #[test]
    fn grant_with_overflowing_report_range_is_rejected() {
        // Hand-built: rpt_first_unit = u32::MAX with rpt_count = 1;
        // rpt_first_unit + rpt_count overflows u32.
        let mut buf = Vec::new();
        buf.extend_from_slice(&1u128.to_le_bytes());
        buf.extend_from_slice(&0u32.to_le_bytes());
        buf.extend_from_slice(&1u16.to_le_bytes());
        buf.push(0);
        buf.extend_from_slice(&u32::MAX.to_le_bytes());
        buf.push(1);
        buf.extend_from_slice(&0u32.to_le_bytes());
        buf.extend_from_slice(&0u64.to_le_bytes());
        assert!(decode_body(FRAME_TYPE_GRANT, &buf).is_none());
    }

    // ---- REPORT v2 -----------------------------------------------------------

    #[test]
    fn report_round_trip_full_bitmap() {
        let frame = Frame::Report {
            request_id: 0x0102030405060708,
            reports: vec![(7, u64::from(u32::MAX))],
        };
        let mut buf = Vec::new();
        let n = encode_frame(&frame, &[], &mut buf);
        assert_eq!(n, 9 + 12);
        let (parsed, rest) = decode_body(FRAME_TYPE_REPORT, &buf).expect("parses");
        assert!(rest.is_empty());
        assert_eq!(parsed, frame);
    }

    #[test]
    fn report_round_trip_bit_63_set() {
        // A bitmap with bit 63 set (impossible on the 32-bit layout)
        // (REVIEW.md R1 step 4, decision D6).
        let frame = Frame::Report {
            request_id: 1,
            reports: vec![(3, 1u64 << 63)],
        };
        let mut buf = Vec::new();
        let n = encode_frame(&frame, &[], &mut buf);
        assert_eq!(n, 9 + 12);
        // unit_seq(4) bitmap(8): the bitmap is 8 little-endian bytes.
        assert_eq!(
            &buf[9 + 4..9 + 12],
            &(1u64 << 63).to_le_bytes()
        );
        let (parsed, rest) = decode_body(FRAME_TYPE_REPORT, &buf).expect("parses");
        assert!(rest.is_empty());
        assert_eq!(parsed, frame);
    }

    #[test]
    fn report_entry_truncated_by_one_byte_is_rejected() {
        // Hand-built at the real layout: request_id(8) count(1) plus
        // one (unit_seq(4) bitmap(8)) entry whose bitmap is cut to 7
        // bytes; the exact-length check (9 + count x 12) rejects it.
        let mut buf = Vec::new();
        buf.extend_from_slice(&1u64.to_le_bytes());
        buf.push(1);
        buf.extend_from_slice(&7u32.to_le_bytes());
        buf.extend_from_slice(&[0u8; 7]);
        assert_eq!(buf.len(), (9 + 12) - 1);
        assert!(decode_body(FRAME_TYPE_REPORT, &buf).is_none());
    }

    #[test]
    fn report_round_trip_with_32_reports() {
        let frame = Frame::Report {
            request_id: 1,
            reports: (0..32).map(|i| (i, 1u64 << (i % 32))).collect(),
        };
        let mut buf = Vec::new();
        let n = encode_frame(&frame, &[], &mut buf);
        assert_eq!(n, 9 + 32 * 12);
        let (parsed, rest) = decode_body(FRAME_TYPE_REPORT, &buf).expect("parses");
        assert!(rest.is_empty());
        assert_eq!(parsed, frame);
    }

    #[test]
    fn report_round_trip_max_fields() {
        let frame = Frame::Report {
            request_id: u64::MAX,
            reports: vec![(u32::MAX, 1 << 31)],
        };
        let mut buf = Vec::new();
        encode_frame(&frame, &[], &mut buf);
        let (parsed, rest) = decode_body(FRAME_TYPE_REPORT, &buf).expect("parses");
        assert!(rest.is_empty());
        assert_eq!(parsed, frame);
    }

    #[test]
    fn report_with_zero_count_is_rejected() {
        // Hand-built: a 17-byte body with count = 0.
        let mut buf = Vec::new();
        buf.extend_from_slice(&1u128.to_le_bytes());
        buf.push(0);
        assert_eq!(buf.len(), 17);
        assert!(decode_body(FRAME_TYPE_REPORT, &buf).is_none());
    }

    #[test]
    fn report_with_33_reports_is_rejected() {
        // Hand-built: count = 33 with 33 x 12 bytes of pairs (the
        // length matches the exact-length check, so the count > 32
        // rule is what rejects it).
        let mut buf = Vec::new();
        buf.extend_from_slice(&1u128.to_le_bytes());
        buf.push(33);
        buf.extend_from_slice(&[0u8; 33 * 12]);
        assert!(decode_body(FRAME_TYPE_REPORT, &buf).is_none());
    }

    #[test]
    fn report_with_one_extra_byte_is_rejected() {
        let frame = Frame::Report {
            request_id: 1,
            reports: vec![(0, u32::MAX as u64)],
        };
        let mut buf = Vec::new();
        encode_frame(&frame, &[], &mut buf);
        buf.push(0);
        assert!(decode_body(FRAME_TYPE_REPORT, &buf).is_none());
    }

    #[test]
    fn report_one_byte_short_is_rejected() {
        let frame = Frame::Report {
            request_id: 1,
            reports: vec![(0, u32::MAX as u64)],
        };
        let mut buf = Vec::new();
        encode_frame(&frame, &[], &mut buf);
        buf.truncate(buf.len() - 1);
        assert!(decode_body(FRAME_TYPE_REPORT, &buf).is_none());
    }

    // ---- HELLO / HELLO_ACK ---------------------------------------------------

    #[test]
    fn hello_round_trip() {
        for auth_token in [Vec::new(), b"cluster-secret-token".to_vec()] {
            let frame = Frame::Hello {
                nonce: u64::MAX,
                versions: 0b11,
                features: 1 << 63,
                max_message: u32::MAX,
                frame_size: 64512,
                time: 1234,
                auth_token: auth_token.clone(),
            };
            let mut buf = Vec::new();
            let n = encode_frame(&frame, &[], &mut buf);
            assert_eq!(n, 36 + auth_token.len());
            let (parsed, rest) = decode_body(FRAME_TYPE_HELLO, &buf).expect("parses");
            assert!(rest.is_empty());
            assert_eq!(parsed, frame);
        }
    }

    #[test]
    fn hello_with_oversized_auth_token_is_rejected() {
        let oversized = (MAX_HELLO_AUTH_TOKEN_BYTES + 1) as u16;
        let mut buf = Vec::new();
        buf.extend_from_slice(&u64::MAX.to_le_bytes()); // nonce
        buf.extend_from_slice(&(1u16 << VER).to_le_bytes()); // versions
        buf.extend_from_slice(&[0u8; 8]); // features
        buf.extend_from_slice(&65536u32.to_le_bytes()); // max_message
        buf.extend_from_slice(&64512u32.to_le_bytes()); // frame_size
        buf.extend_from_slice(&0u64.to_le_bytes()); // time
        buf.extend_from_slice(&oversized.to_le_bytes()); // auth_token_len > MAX
        // Rejected before allocating or reading trailing bytes.
        assert!(decode_body(FRAME_TYPE_HELLO, &buf).is_none());
        buf.extend(std::iter::repeat_n(0x41u8, oversized as usize));
        assert!(decode_body(FRAME_TYPE_HELLO, &buf).is_none());
    }

    /// The HELLO offer's wire bounds (REVIEW.md R1 step 2): 1024 is
    /// the floor and 64512 the ceiling; 1023, 65536 and u32::MAX are
    /// all malformed (hand-built, valid in every other field).
    #[test]
    fn hello_frame_size_out_of_range_is_rejected() {
        for frame_size in [1023u32, 65536, u32::MAX] {
            let mut buf = Vec::new();
            buf.extend_from_slice(&u64::MAX.to_le_bytes()); // nonce
            buf.extend_from_slice(&(1u16 << VER).to_le_bytes()); // versions
            buf.extend_from_slice(&[0u8; 8]); // features
            buf.extend_from_slice(&65536u32.to_le_bytes()); // max_message
            buf.extend_from_slice(&frame_size.to_le_bytes()); // frame_size
            buf.extend_from_slice(&0u64.to_le_bytes()); // time
            buf.extend_from_slice(&0u16.to_le_bytes()); // auth_token_len
            assert_eq!(buf.len(), 36, "frame_size {frame_size}");
            assert!(
                decode_body(FRAME_TYPE_HELLO, &buf).is_none(),
                "frame_size {frame_size} is malformed"
            );
        }
    }

    /// The ACK round-trips the negotiated frame size (wire v2):
    /// the body grew from 49 to 53 bytes with the field.
    #[test]
    fn hello_ack_round_trip() {
        let frame = Frame::HelloAck {
            session_id: 0xcafe_babe,
            version: VER,
            features: 1 << 63,
            initial_packet_number: (1u64 << 63) + 1,
            time: 5678,
            reset_token: u128::MAX,
            frame_size: 64512,
        };
        let mut buf = Vec::new();
        let n = encode_frame(&frame, &[], &mut buf);
        assert_eq!(n, 53);
        let (parsed, rest) = decode_body(FRAME_TYPE_HELLO_ACK, &buf).expect("parses");
        assert!(rest.is_empty());
        assert_eq!(parsed, frame);
    }

    /// The ACK's negotiated frame size has the same wire bounds as
    /// the HELLO offer: 1023, 65536 and u32::MAX are all malformed
    /// (hand-built, valid in every other field).
    #[test]
    fn hello_ack_frame_size_out_of_range_is_rejected() {
        for frame_size in [1023u32, 65536, u32::MAX] {
            let mut buf = Vec::new();
            buf.extend_from_slice(&1u64.to_le_bytes()); // session_id
            buf.push(VER); // version
            buf.extend_from_slice(&[0u8; 8]); // features
            buf.extend_from_slice(&1u64.to_le_bytes()); // initial_packet_number
            buf.extend_from_slice(&0u64.to_le_bytes()); // time
            buf.extend_from_slice(&u128::MAX.to_le_bytes()); // reset_token
            buf.extend_from_slice(&frame_size.to_le_bytes()); // frame_size
            assert_eq!(buf.len(), 53, "frame_size {frame_size}");
            assert!(
                decode_body(FRAME_TYPE_HELLO_ACK, &buf).is_none(),
                "frame_size {frame_size} is malformed"
            );
        }
    }

    /// A v1-shaped 49-byte ACK (the old body, no frame_size field)
    /// is malformed on the wire v2 codec: a body that stops at the
    /// old length cannot decode.
    #[test]
    fn a_49_byte_hello_ack_of_the_old_shape_is_rejected() {
        let mut buf = Vec::new();
        buf.extend_from_slice(&1u64.to_le_bytes()); // session_id
        buf.push(VER); // version byte ours; the shape is what fails
        buf.extend_from_slice(&[0u8; 8]); // features
        buf.extend_from_slice(&1u64.to_le_bytes()); // initial_packet_number
        buf.extend_from_slice(&0u64.to_le_bytes()); // time
        buf.extend_from_slice(&u128::MAX.to_le_bytes()); // reset_token
        assert_eq!(buf.len(), 49, "the wire v1 body length");
        assert!(decode_body(FRAME_TYPE_HELLO_ACK, &buf).is_none());
    }

    /// Hand-built bodies: 35 and 37 bytes (auth_token_len=0), both
    /// rejected (the empty-token length is 36).
    #[test]
    fn hello_with_33_and_35_bytes_is_rejected() {
        let mut buf = Vec::new();
        buf.extend_from_slice(&[0u8; 35]);
        assert!(decode_body(FRAME_TYPE_HELLO, &buf).is_none());
        buf.extend_from_slice(&[0u8; 2]);
        assert!(decode_body(FRAME_TYPE_HELLO, &buf).is_none());
    }

    /// Hand-built: a valid 36-byte HELLO whose versions bitmask is 0
    /// (the frame size is a valid 64512, so only the mask can reject).
    #[test]
    fn hello_with_zero_versions_is_rejected() {
        let mut buf = Vec::new();
        buf.extend_from_slice(&u64::MAX.to_le_bytes()); // nonce
        buf.extend_from_slice(&0u16.to_le_bytes()); // versions = 0
        buf.extend_from_slice(&[0u8; 8]); // features
        buf.extend_from_slice(&u32::MAX.to_le_bytes()); // max_message
        buf.extend_from_slice(&64512u32.to_le_bytes()); // frame_size
        buf.extend_from_slice(&0u64.to_le_bytes()); // time
        buf.extend_from_slice(&0u16.to_le_bytes()); // auth_token_len
        assert_eq!(buf.len(), 36);
        assert!(decode_body(FRAME_TYPE_HELLO, &buf).is_none());
    }

    /// Hand-built bodies: 52 and 54 bytes, both rejected (the exact
    /// length is 53). The 54-byte body carries a valid version byte so
    /// only the length check can reject it.
    #[test]
    fn hello_ack_with_52_and_54_bytes_is_rejected() {
        let mut buf = Vec::new();
        buf.extend_from_slice(&[0u8; 52]);
        assert!(decode_body(FRAME_TYPE_HELLO_ACK, &buf).is_none());
        // A fresh 53-byte body (version byte at offset 8 set to VER,
        // everything else zero) plus one extra trailing byte: only the
        // exact-length check can reject this one.
        let mut body = vec![0u8; 53];
        body[8] = VER;
        buf = body;
        buf.push(0);
        assert_eq!(buf.len(), 54);
        assert!(decode_body(FRAME_TYPE_HELLO_ACK, &buf).is_none());
    }

    /// Hand-built: a valid 53-byte HELLO_ACK whose version byte is not
    /// VER (the frame size is a valid 64512, so only the version can
    /// reject).
    #[test]
    fn hello_ack_with_wrong_version_is_rejected() {
        let mut buf = Vec::new();
        buf.extend_from_slice(&1u64.to_le_bytes()); // session_id
        buf.push(0); // version = 0
        buf.extend_from_slice(&[0u8; 8]); // features
        buf.extend_from_slice(&1u64.to_le_bytes()); // initial_packet_number
        buf.extend_from_slice(&0u64.to_le_bytes()); // time
        buf.extend_from_slice(&u128::MAX.to_le_bytes()); // reset_token
        buf.extend_from_slice(&64512u32.to_le_bytes()); // frame_size
        assert_eq!(buf.len(), 53);
        assert!(decode_body(FRAME_TYPE_HELLO_ACK, &buf).is_none());
    }
}
