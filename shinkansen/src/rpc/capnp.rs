//! Zero-copy wire and dense (packed) on-disk Cap'n Proto helpers for `shinkansen`.
//!
//! Two encodings:
//! - **Wire (unpacked):** `read_unpacked` borrows directly from the receive slice
//!   (`BufferSegments<&'_ [u8]>`) with zero heap allocations for strings/bytes.
//! - **On-disk (packed/dense):** `write_packed` / `read_packed` applies Cap'n Proto's
//!   zero-byte RLE packing, which shrinks sparse structs and WAL records substantially.

use bytes::Bytes;
use capnp::message::{Builder, HeapAllocator, Reader, ReaderOptions};
use capnp::serialize::{self, BufferSegments, OwnedSegments};
use capnp::serialize_packed;

use crate::rpc::dispatch::{HandlerOutcome, Mutability, Reply, Request, RpcHandler, CODE_EMPTY_STREAM};

/// Default reader options protecting against malformed/oversized messages.
pub const DEFAULT_READER_OPTIONS: ReaderOptions = ReaderOptions {
    traversal_limit_in_words: Some(64 * 1024 * 1024),
    nesting_limit: 64,
};

/// Wire status code returned when a Cap'n Proto request cannot be decoded.
pub const CODE_CAPNP_DECODE: u16 = 0x0FF0;

/// Serialize a Cap'n Proto message unpacked (zero-copy friendly for wire RPCs).
pub fn write_unpacked(msg: &Builder<HeapAllocator>) -> Vec<u8> {
    let mut out = Vec::new();
    let _ = serialize::write_message(&mut out, msg);
    out
}

/// Serialize a Cap'n Proto message unpacked into a reused buffer.
pub fn write_unpacked_into(msg: &Builder<HeapAllocator>, out: &mut Vec<u8>) -> capnp::Result<()> {
    out.clear();
    serialize::write_message(out, msg)
}

/// Read an unpacked Cap'n Proto message directly from a borrowed slice (zero-copy).
pub fn read_unpacked(mut slice: &[u8]) -> capnp::Result<Reader<BufferSegments<&'_ [u8]>>> {
    serialize::read_message_from_flat_slice(&mut slice, DEFAULT_READER_OPTIONS)
}

/// Serialize a Cap'n Proto message using dense packing (recommended for WAL / SST / KV).
pub fn write_packed(msg: &Builder<HeapAllocator>) -> capnp::Result<Vec<u8>> {
    let mut out = Vec::new();
    serialize_packed::write_message(&mut out, msg)?;
    Ok(out)
}

/// Serialize a Cap'n Proto message using dense packing into a reused buffer.
pub fn write_packed_into(msg: &Builder<HeapAllocator>, out: &mut Vec<u8>) -> capnp::Result<()> {
    out.clear();
    serialize_packed::write_message(out, msg)
}

/// Read a densely packed Cap'n Proto message from a byte slice.
pub fn read_packed(mut slice: &[u8]) -> capnp::Result<Reader<OwnedSegments>> {
    serialize_packed::read_message(&mut slice, DEFAULT_READER_OPTIONS)
}

/// A `shinkansen` RPC handler receiving a zero-copy Cap'n Proto `Reader<BufferSegments<&[u8]>>`
/// and returning a Cap'n Proto `Builder<HeapAllocator>` (or typed `Reply::Err`).
pub struct CapnpOp<F> {
    tag: u8,
    name: &'static str,
    mutability: Mutability,
    f: F,
}

impl<F> CapnpOp<F>
where
    F: Fn(&Reader<BufferSegments<&'_ [u8]>>, &mut Builder<HeapAllocator>) -> Result<(), Reply>
        + Send
        + Sync,
{
    pub fn new(tag: u8, name: &'static str, mutability: Mutability, f: F) -> Self {
        Self {
            tag,
            name,
            mutability,
            f,
        }
    }

    pub fn read_only(tag: u8, name: &'static str, f: F) -> Self {
        Self::new(tag, name, Mutability::ReadOnlyIdempotent, f)
    }

    pub fn mutating(tag: u8, name: &'static str, f: F) -> Self {
        Self::new(tag, name, Mutability::Mutating, f)
    }

    pub fn mutability(&self) -> Mutability {
        self.mutability
    }
}

impl<F> RpcHandler for CapnpOp<F>
where
    F: Fn(&Reader<BufferSegments<&'_ [u8]>>, &mut Builder<HeapAllocator>) -> Result<(), Reply>
        + Send
        + Sync,
{
    fn tag(&self) -> u8 {
        self.tag
    }

    fn name(&self) -> &'static str {
        self.name
    }

    fn handle(&mut self, request: &Request<'_>) -> HandlerOutcome {
        let reader = match read_unpacked(request.payload) {
            Ok(r) => r,
            Err(e) => {
                return HandlerOutcome::Reply(Reply::err_owned(
                    CODE_CAPNP_DECODE,
                    format!("capnp decode: {e}"),
                ))
            }
        };
        let mut out = Builder::new_default();
        match (self.f)(&reader, &mut out) {
            Ok(()) => {
                let mut buf = Vec::new();
                if let Err(e) = write_unpacked_into(&out, &mut buf) {
                    return HandlerOutcome::Reply(Reply::err_owned(
                        CODE_EMPTY_STREAM,
                        format!("capnp encode: {e}"),
                    ));
                }
                HandlerOutcome::Reply(Reply::Ok {
                    body: Bytes::from(buf),
                })
            }
            Err(err_reply) => HandlerOutcome::Reply(err_reply),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unpacked_zero_copy_and_packed_dense_roundtrip() {
        let mut msg = Builder::new_default();
        msg.set_root("hello morze capnp world!").expect("set root");
        let unpacked = write_unpacked(&msg);
        let packed = write_packed(&msg).expect("pack");
        assert!(
            packed.len() < unpacked.len(),
            "packed ({}) should be smaller than unpacked ({})",
            packed.len(),
            unpacked.len()
        );

        let r_unpacked = read_unpacked(&unpacked).expect("read unpacked");
        let s1 = r_unpacked.get_root::<capnp::text::Reader<'_>>().unwrap();
        assert_eq!(s1.to_str().unwrap(), "hello morze capnp world!");

        let r_packed = read_packed(&packed).expect("read packed");
        let s2 = r_packed.get_root::<capnp::text::Reader<'_>>().unwrap();
        assert_eq!(s2.to_str().unwrap(), "hello morze capnp world!");
    }

    #[test]
    fn capnp_op_roundtrip_and_decode_error() {
        let mut handler = CapnpOp::read_only(0x42, "echo_capnp", |req, out| {
            let s = req
                .get_root::<capnp::text::Reader<'_>>()
                .map_err(|e| Reply::err_owned(CODE_CAPNP_DECODE, e.to_string()))?
                .to_str()
                .map_err(|e| Reply::err_owned(CODE_CAPNP_DECODE, e.to_string()))?;
            out.set_root(s)
                .map_err(|e| Reply::err_owned(CODE_EMPTY_STREAM, e.to_string()))?;
            Ok(())
        });

        let mut req_msg = Builder::new_default();
        req_msg.set_root("morze").expect("set root");
        let req_bytes = write_unpacked(&req_msg);
        let req = Request {
            op: 0x42,
            flags: 0,
            tenant: 0,
            epoch: 0,
            request_id: 1,
            deadline_ms: 0,
            peer_key: 0,
            payload: &req_bytes,
            segments: None,
        };
        let HandlerOutcome::Reply(reply) = handler.handle(&req) else {
            panic!("expected ready reply");
        };
        let body = reply.as_bytes().expect("ok reply");
        let r = read_unpacked(body).expect("decode reply");
        assert_eq!(
            r.get_root::<capnp::text::Reader<'_>>()
                .unwrap()
                .to_str()
                .unwrap(),
            "morze"
        );

        let bad_req = Request {
            op: 0x42,
            flags: 0,
            tenant: 0,
            epoch: 0,
            request_id: 2,
            deadline_ms: 0,
            peer_key: 0,
            payload: &[0xFF],
            segments: None,
        };
        let HandlerOutcome::Reply(bad_reply) = handler.handle(&bad_req) else {
            panic!("expected ready error reply");
        };
        assert_eq!(bad_reply.code(), CODE_CAPNP_DECODE);
    }
}
