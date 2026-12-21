use super::*;
use crate::rpc::codec::encode_frame;
use crate::rpc::wire::{decode_datagram, encode_datagram};

/// The byte window charges a computed length; it is only a true
/// bound if that length is what the encoder puts on the wire
/// (design.md, N16 and config.md). Pinned for the request and the reply
/// shapes, at a few payload sizes.
#[test]
fn charged_datagram_len_matches_the_encoder() {
    for payload_len in [0usize, 1, 7, 1500, 4096, 60_000] {
        let mut message = Vec::new();
        RequestHeader::new(1, 0, 0, 7, 0, payload_len as u32, [0u8; 16])
            .encode(&mut message);
        message.extend(std::iter::repeat_n(b'x', payload_len));
        let mut body = Vec::new();
        encode_frame(
            &Frame::Data {
                stream_id: 1,
                message_seq: 1,
                offset: 0,
                size: message.len() as u32,
                flags: 0x03,
            },
            &message,
            &mut body,
        );
        let header = Header::new(HeaderSpec {
            ver: VER,
            type_: FRAME_TYPE_DATA,
            flags: 0,
            length: 0,
            class: 0,
            hlen: 0,
            session_id: 1,
            packet_number: 1,
        });
        let mut datagram = Vec::new();
        encode_datagram(&header, &body, &mut datagram);
        assert_eq!(
            datagram.len(),
            request_datagram_len(payload_len),
            "request datagram of payload {payload_len}"
        );
        // A reply message is the reply header plus the body; the
        // frame and datagram headers are the same.
        let reply_message_len = REPLY_HEADER_LEN + payload_len;
        let mut reply_body = Vec::new();
        encode_frame(
            &Frame::Data {
                stream_id: 1,
                message_seq: 1,
                offset: 0,
                size: reply_message_len as u32,
                flags: 0x03,
            },
            &vec![0u8; reply_message_len],
            &mut reply_body,
        );
        let mut reply_datagram = Vec::new();
        encode_datagram(&header, &reply_body, &mut reply_datagram);
        assert_eq!(
            reply_datagram.len(),
            reply_datagram_len(payload_len),
            "reply datagram of body {payload_len}"
        );
    }
}

/// re-stamped datagram carries a CRC that matches its new
/// packet number -- the receiver's decode must accept it, and must
/// reject the stale CRC.
#[test]
fn re_stamp_packet_recomputes_the_header_crc() {
    let mut message = Vec::new();
    message.push(0u8);
    message.extend_from_slice(&0u16.to_le_bytes());
    message.extend_from_slice(&7u128.to_le_bytes());
    message.extend_from_slice(b"body");
    let mut body = Vec::new();
    encode_frame(
        &Frame::Data {
            stream_id: 1,
            message_seq: 1,
            offset: 0,
            size: message.len() as u32,
            flags: 0x03,
        },
        &message,
        &mut body,
    );
    let header = Header::new(HeaderSpec {
        ver: VER,
        type_: FRAME_TYPE_DATA,
        flags: 0,
        length: 0,
        class: 0,
        hlen: 0,
        session_id: 1,
        packet_number: 1,
    });
    let mut datagram = Vec::new();
    encode_datagram(&header, &body, &mut datagram);
    re_stamp_packet(&mut datagram, 99);
    let (decoded, _) = decode_datagram(&datagram).expect("re-stamped datagram decodes");
    assert_eq!(decoded.packet_number, 99);
    // Without the CRC recompute the re-stamp would be rejected.
    let mut stale = datagram.clone();
    stale[CRC_OFFSET..HEADER_LEN].copy_from_slice(&header.header_crc32c.to_le_bytes());
    assert!(
        decode_datagram(&stale).is_none(),
        "a re-stamp with the old CRC must not decode"
    );
}

/// A retransmitted streaming request carries the client's resume
/// point in the request header's 16-byte field (protocol.md, section 6).
#[test]
fn a_retransmitted_stream_request_carries_the_resume_point() {
    let mut hdr = RequestHeader::new(1, 0, 0, 7, 60_000, 4, [0u8; 16]);
    assert_eq!(hdr.resume_point(), 0);
    hdr.set_resume_point(2);
    let mut out = Vec::new();
    hdr.encode(&mut out);
    let decoded = RequestHeader::decode(&out).expect("decodes");
    assert_eq!(decoded.resume_point(), 2);
}
