//! Wire encoders and decoders for `snode` pool RPCs, including out-of-band
//! versioned PUT/GET/GET_RANGE opcodes (`0x1C` / `0x1D` / `0x1E`).

use bytes::Bytes;
use cnode::map::{ChunkId, PoolId};

use crate::{SnodeClientError, CODE_OFFSET_MISMATCH, CODE_SEALED};

/// Length in bytes of the out-of-band wire version header:
/// `[ver_epoch: u64 LE][ver_seq: u32 LE]`.
pub const VERSION_HEADER_WIRE_LEN: usize = 12;

/// Record a priority RPC error (`CODE_SEALED` always wins over `CODE_OFFSET_MISMATCH`).
pub(crate) fn update_priority_rpc_error(
    slot: &mut Option<(u16, String)>,
    code: u16,
    message: &str,
) {
    if code == CODE_SEALED {
        *slot = Some((code, message.to_string()));
    } else if code == CODE_OFFSET_MISMATCH && !matches!(slot, Some((CODE_SEALED, _))) {
        *slot = Some((code, message.to_string()));
    }
}

pub(crate) fn encode_key_payload(pool_id: PoolId, chunk_id: ChunkId) -> [u8; 20] {
    let mut buf = [0u8; 20];
    buf[0..4].copy_from_slice(&pool_id.to_le_bytes());
    buf[4..20].copy_from_slice(&chunk_id.to_le_bytes());
    buf
}

/// Encode `OP_POOL_PUT` (`0x15`) request payload:
/// `[pool_id: u32 LE][chunk_id: 16B LE][encoding_id: u8][data...]`.
pub(crate) fn write_put_payload(
    out: &mut Vec<u8>,
    pool_id: PoolId,
    chunk_id: ChunkId,
    encoding_id: u8,
    data: &[u8],
) {
    out.clear();
    out.reserve(21 + data.len());
    out.extend_from_slice(&pool_id.to_le_bytes());
    out.extend_from_slice(&chunk_id.to_le_bytes());
    out.push(encoding_id);
    out.extend_from_slice(data);
}

/// Encode `OP_POOL_PUT_VER` (`0x1C`) request payload:
/// `[pool_id: u32 LE][chunk_id: 16B LE][ver_epoch: u64 LE][ver_seq: u32 LE][encoding_id: u8][raw_body...]`.
pub(crate) fn write_versioned_put_ver_payload(
    out: &mut Vec<u8>,
    pool_id: PoolId,
    chunk_id: ChunkId,
    ver_epoch: u64,
    ver_seq: u32,
    encoding_id: u8,
    raw_body: &[u8],
) {
    out.clear();
    out.reserve(33 + raw_body.len());
    out.extend_from_slice(&pool_id.to_le_bytes());
    out.extend_from_slice(&chunk_id.to_le_bytes());
    out.extend_from_slice(&ver_epoch.to_le_bytes());
    out.extend_from_slice(&ver_seq.to_le_bytes());
    out.push(encoding_id);
    out.extend_from_slice(raw_body);
}

/// Encode `OP_POOL_LIST_PG` (`0x1F`) request payload (41 bytes):
/// `[pool_id: u32 LE][pg_id: u64 LE][pg_count: u64 LE][encoding_filter: u8][cursor: 16B LE][limit: u32 LE]`.
/// Note: `Some(ENCODING_ID_ANY)` (`0xFF`) encodes identically to `None` (unfiltered).
pub(crate) fn encode_list_pg_payload(
    pool_id: PoolId,
    pg_id: u64,
    pg_count: u64,
    encoding_filter: Option<u8>,
    cursor: ChunkId,
    limit: u32,
) -> [u8; 41] {
    let mut buf = [0u8; 41];
    buf[0..4].copy_from_slice(&pool_id.to_le_bytes());
    buf[4..12].copy_from_slice(&pg_id.to_le_bytes());
    buf[12..20].copy_from_slice(&pg_count.to_le_bytes());
    buf[20] = encoding_filter.unwrap_or(crate::ENCODING_ID_ANY);
    buf[21..37].copy_from_slice(&cursor.to_le_bytes());
    buf[37..41].copy_from_slice(&limit.to_le_bytes());
    buf
}

/// Encode `OP_POOL_RETAG` (`0x20`) request payload (21 bytes):
/// `[pool_id: u32 LE][chunk_id: 16B LE][encoding_id: u8]`.
pub(crate) fn encode_retag_payload(
    pool_id: PoolId,
    chunk_id: ChunkId,
    encoding_id: u8,
) -> [u8; 21] {
    let mut buf = [0u8; 21];
    buf[0..4].copy_from_slice(&pool_id.to_le_bytes());
    buf[4..20].copy_from_slice(&chunk_id.to_le_bytes());
    buf[20] = encoding_id;
    buf
}

/// Encode `OP_POOL_APPEND` (`0x19`) request payload with pure unprefixed user bytes:
/// `[pool_id: u32 LE][chunk_id: 16B LE][offset: u64 LE][data...]`.
pub(crate) fn write_append_payload(
    out: &mut Vec<u8>,
    pool_id: PoolId,
    chunk_id: ChunkId,
    offset: u64,
    data: &[u8],
) {
    out.clear();
    out.reserve(28 + data.len());
    out.extend_from_slice(&pool_id.to_le_bytes());
    out.extend_from_slice(&chunk_id.to_le_bytes());
    out.extend_from_slice(&offset.to_le_bytes());
    out.extend_from_slice(data);
}

/// Encode `OP_POOL_GET_RANGE` (`0x1B`) / `OP_POOL_GET_RANGE_VER` (`0x1E`) request payload:
/// `[pool_id: u32 LE][chunk_id: 16B LE][offset: u64 LE][len: u32 LE]`.
pub(crate) fn write_get_range_payload(
    out: &mut Vec<u8>,
    pool_id: PoolId,
    chunk_id: ChunkId,
    offset: u64,
    len: u32,
) {
    out.clear();
    out.reserve(32);
    out.extend_from_slice(&pool_id.to_le_bytes());
    out.extend_from_slice(&chunk_id.to_le_bytes());
    out.extend_from_slice(&offset.to_le_bytes());
    out.extend_from_slice(&len.to_le_bytes());
}

#[cfg(test)]
pub(crate) fn encode_append_payload(
    pool_id: PoolId,
    chunk_id: ChunkId,
    offset: u64,
    data: &[u8],
) -> Vec<u8> {
    let mut out = Vec::with_capacity(28 + data.len());
    write_append_payload(&mut out, pool_id, chunk_id, offset, data);
    out
}

#[cfg(test)]
pub(crate) fn encode_get_range_payload(
    pool_id: PoolId,
    chunk_id: ChunkId,
    offset: u64,
    len: u32,
) -> Vec<u8> {
    let mut out = Vec::with_capacity(32);
    write_get_range_payload(&mut out, pool_id, chunk_id, offset, len);
    out
}

#[cfg(test)]
pub(crate) fn encode_versioned_put_ver_payload(
    pool_id: PoolId,
    chunk_id: ChunkId,
    ver_epoch: u64,
    ver_seq: u32,
    encoding_id: u8,
    raw_body: &[u8],
) -> Vec<u8> {
    let mut out = Vec::with_capacity(33 + raw_body.len());
    write_versioned_put_ver_payload(
        &mut out,
        pool_id,
        chunk_id,
        ver_epoch,
        ver_seq,
        encoding_id,
        raw_body,
    );
    out
}

/// Decode an 8-byte little-endian `u64` reply (returned by `OP_POOL_APPEND` and `OP_POOL_SEAL`).
pub(crate) fn decode_u64_reply(bytes: &[u8]) -> Result<u64, SnodeClientError> {
    if bytes.len() != 8 {
        return Err(SnodeClientError::MalformedResponse(
            "expected 8-byte u64 reply",
        ));
    }
    Ok(u64::from_le_bytes(bytes.try_into().unwrap()))
}

/// Decode an `OP_POOL_LIST` response payload.
pub(crate) fn decode_list_response(bytes: &[u8]) -> Result<Vec<ChunkId>, SnodeClientError> {
    if bytes.len() < 4 {
        return Err(SnodeClientError::MalformedResponse(
            "list response shorter than 4 bytes",
        ));
    }
    let count = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
    let rest = &bytes[4..];
    if rest.len() < count.saturating_mul(16) {
        return Err(SnodeClientError::MalformedResponse(
            "truncated chunk list response",
        ));
    }
    let mut out = Vec::with_capacity(count);
    for i in 0..count {
        let start = i * 16;
        out.push(ChunkId::from_le_bytes(
            rest[start..start + 16].try_into().unwrap(),
        ));
    }
    Ok(out)
}

/// Decode an `OP_POOL_LIST_PG` response payload:
/// `[count: u32 LE][{chunk_id: 16B LE, encoding_id: u8} * count]`.
pub(crate) fn decode_list_pg_response(bytes: &[u8]) -> Result<Vec<(ChunkId, u8)>, SnodeClientError> {
    if bytes.len() < 4 {
        return Err(SnodeClientError::MalformedResponse(
            "list_pg response shorter than 4 bytes",
        ));
    }
    let count = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
    let rest = &bytes[4..];
    let need = count
        .checked_mul(17)
        .ok_or(SnodeClientError::MalformedResponse(
            "list_pg count overflow",
        ))?;
    if rest.len() != need {
        return Err(SnodeClientError::MalformedResponse(
            "list_pg response length mismatch",
        ));
    }
    let mut out = Vec::with_capacity(count);
    for i in 0..count {
        let start = i * 17;
        let cid = ChunkId::from_le_bytes(rest[start..start + 16].try_into().unwrap());
        let enc = rest[start + 16];
        out.push((cid, enc));
    }
    Ok(out)
}

/// Parse an out-of-band versioned wire reply from `OP_POOL_GET_VER` (`0x1D`)
/// or `OP_POOL_GET_RANGE_VER` (`0x1E`):
/// `[ver_epoch: u64 LE][ver_seq: u32 LE][raw_body...]`.
pub(crate) fn decode_versioned_reply(
    body: &[u8],
) -> Result<((u64, u32), &[u8]), SnodeClientError> {
    if body.len() < VERSION_HEADER_WIRE_LEN {
        return Err(SnodeClientError::MalformedResponse(
            "versioned reply shorter than 12-byte header",
        ));
    }
    let epoch = u64::from_le_bytes(body[0..8].try_into().unwrap());
    let seq = u32::from_le_bytes(body[8..12].try_into().unwrap());
    Ok(((epoch, seq), &body[VERSION_HEADER_WIRE_LEN..]))
}

/// Zero-copy variant of [`decode_versioned_reply`] operating on [`Bytes`].
pub(crate) fn decode_versioned_reply_bytes(
    body: Bytes,
) -> Result<((u64, u32), Bytes), SnodeClientError> {
    if body.len() < VERSION_HEADER_WIRE_LEN {
        return Err(SnodeClientError::MalformedResponse(
            "versioned reply shorter than 12-byte header",
        ));
    }
    let epoch = u64::from_le_bytes(body[0..8].try_into().unwrap());
    let seq = u32::from_le_bytes(body[8..12].try_into().unwrap());
    Ok(((epoch, seq), body.slice(VERSION_HEADER_WIRE_LEN..)))
}

/// Select the winning replica reply by maximum `(ver_epoch, ver_seq, data.len())`.
pub(crate) fn select_highest_version(
    reads: Vec<((u64, u32), Vec<u8>)>,
) -> Option<((u64, u32), Vec<u8>)> {
    reads
        .into_iter()
        .max_by_key(|((epoch, seq), data)| (*epoch, *seq, data.len()))
}

/// Zero-copy variant of [`select_highest_version`] operating on [`Bytes`].
pub(crate) fn select_highest_version_bytes(
    reads: &mut Vec<((u64, u32), Bytes)>,
) -> Option<((u64, u32), Bytes)> {
    let mut best_idx: Option<usize> = None;
    for (idx, ((epoch, seq), data)) in reads.iter().enumerate() {
        let replace = match best_idx {
            None => true,
            Some(bi) => {
                let ((be, bs), bdata) = &reads[bi];
                (*epoch, *seq, data.len()) > (*be, *bs, bdata.len())
            }
        };
        if replace {
            best_idx = Some(idx);
        }
    }
    best_idx.map(|idx| reads.swap_remove(idx))
}
