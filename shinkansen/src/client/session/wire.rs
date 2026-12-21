use crate::rpc::dispatch::Reply;
use crate::rpc::header::{crc32c, CRC_OFFSET, HEADER_LEN, PACKET_NUMBER_OFFSET};
use crate::rpc::request::REQUEST_HEADER_LEN;

/// Reply header layout: status(1) code(2) request_id(8) --
/// session(4) seq(4), the sequential id (sequential-ids.md).
pub const REPLY_HEADER_LEN: usize = 11;

/// DATA frame flag bits. UNIT_END marks the last fragment of every
/// streaming unit; LAST marks the last unit of the stream
/// (protocol.md, section 8.2).
pub(super) const FRAME_FLAG_FIRST: u8 = 0x01;
pub(super) const FRAME_FLAG_LAST: u8 = 0x02;
pub(super) const FRAME_FLAG_UNIT_END: u8 = 0x04;

/// The DATA frame header length on the wire (codec.rs).
pub(super) const FRAME_HEADER_LEN: usize = 17;

/// The datagram length of a DATA frame carrying a message of
/// `message_len` bytes. This is what the flow's byte window charges
/// (design.md, N16; config.md): a unit test pins it to the encoder.
pub(super) fn datagram_len(message_len: usize) -> usize {
    HEADER_LEN + FRAME_HEADER_LEN + message_len
}

/// A request datagram's length: the RPC header plus the payload.
pub(super) fn request_datagram_len(payload_len: usize) -> usize {
    datagram_len(REQUEST_HEADER_LEN + payload_len)
}

/// A reply datagram's length: the reply header plus the body.
pub(super) fn reply_datagram_len(body_len: usize) -> usize {
    datagram_len(REPLY_HEADER_LEN + body_len)
}

/// Extract the wire fields of a reply: status, numeric code and body.
/// `Ok`/`Chunk` borrow the body they already own; error variants
/// encode their message into a fresh buffer (the wire body IS the
/// message text). The borrowed form saves the `body().clone()` of a
/// full copy per reply before the encode copies (design.md, N20).
pub(super) enum ReplyBody<'a> {
    Borrowed(&'a [u8]),
    Owned(Vec<u8>),
}

impl<'a> AsRef<[u8]> for ReplyBody<'a> {
    fn as_ref(&self) -> &[u8] {
        match self {
            ReplyBody::Borrowed(b) => b,
            ReplyBody::Owned(v) => v.as_slice(),
        }
    }
}

pub(super) fn reply_fields<'a>(reply: &'a Reply) -> (u8, u16, ReplyBody<'a>) {
    match reply {
        Reply::Ok { body } | Reply::Chunk { body } => {
            (reply.status(), reply.code(), ReplyBody::Borrowed(&body[..]))
        }
        _ => (reply.status(), reply.code(), ReplyBody::Owned(reply.body())),
    }
}

/// Join a unit's fragments into its body: sorted by offset, then
/// concatenated. Arrival order is only right for a one-fragment unit;
/// a reassembled unit is its byte ranges in offset order
/// (protocol.md, section 8.4).
pub(super) fn join_in_offset_order(frames: Vec<(usize, bytes::Bytes)>) -> bytes::Bytes {
    if frames.len() == 1 {
        // The common case (whole message in one frame): move the
        // payload out instead of copying it byte-by-byte.
        return frames.into_iter().next().expect("len checked").1;
    }
    let mut frames = frames;
    frames.sort_by_key(|(offset, _)| *offset);
    let total: usize = frames.iter().map(|(_, p)| p.len()).sum();
    let mut out = bytes::BytesMut::with_capacity(total);
    for (_, payload) in frames {
        out.extend_from_slice(&payload);
    }
    out.freeze()
}

/// Re-stamp the packet number of an encoded datagram (the 36-byte
/// header's number field at offsets PACKET_NUMBER_OFFSET..CRC_OFFSET)
/// so a retransmit carries a fresh number without re-encoding the whole
/// message (protocol.md, section 2; packet numbers never
/// repeat). The header CRC covers the packet number, so it is
/// recomputed from the re-stamped bytes; a re-stamp that leaves the
/// old CRC in place produces a datagram every receiver drops as
/// malformed.
pub(super) fn re_stamp_packet(datagram: &mut [u8], packet_number: u64) {
    if datagram.len() < HEADER_LEN {
        return;
    }
    datagram[PACKET_NUMBER_OFFSET..CRC_OFFSET]
        .copy_from_slice(&packet_number.to_le_bytes());
    let crc = crc32c(&{
        let mut bytes = [0u8; HEADER_LEN];
        bytes.copy_from_slice(&datagram[..HEADER_LEN]);
        bytes[CRC_OFFSET..HEADER_LEN].fill(0);
        bytes
    });
    datagram[CRC_OFFSET..HEADER_LEN].copy_from_slice(&crc.to_le_bytes());
}
