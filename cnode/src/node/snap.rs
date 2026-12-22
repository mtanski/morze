//! Chunked Raft snapshot wire encoding and bounded reassembly.

use std::collections::HashMap;

pub(super) const MAX_SNAPSHOT_PACKED_BYTES: usize = 32 * 1024 * 1024;
pub(super) const RAFT_SNAP_CHUNK_BYTES: usize = 512 * 1024;
pub(super) const RAFT_SNAP_CHUNK_HEADER_LEN: usize = 32;
pub(super) const RAFT_SNAP_STALE_MS: u64 = 30_000;
pub(super) const RAFT_SNAP_MAX_INFLIGHT: usize = 8;
pub(super) const RAFT_SNAP_MAX_BYTES: usize = MAX_SNAPSHOT_PACKED_BYTES + 1024 * 1024;
pub(super) const RAFT_SNAP_MAX_CHUNKS: u32 =
    (RAFT_SNAP_MAX_BYTES / RAFT_SNAP_CHUNK_BYTES + 2) as u32;

/// Split a serialized `RaftMessage` into `OP_RAFT_SNAP_CHUNK` frames.
pub(super) fn encode_raft_snap_chunks(
    from_id: u64,
    transfer_id: u64,
    payload: &[u8],
) -> Vec<Vec<u8>> {
    let total_bytes = payload.len();
    let total_chunks = total_bytes.div_ceil(RAFT_SNAP_CHUNK_BYTES).max(1);
    let mut out = Vec::with_capacity(total_chunks);
    for chunk_idx in 0..total_chunks {
        let start = chunk_idx * RAFT_SNAP_CHUNK_BYTES;
        let end = (start + RAFT_SNAP_CHUNK_BYTES).min(total_bytes);
        let slice = &payload[start..end];
        let mut frame = Vec::with_capacity(RAFT_SNAP_CHUNK_HEADER_LEN + slice.len());
        frame.extend_from_slice(&from_id.to_le_bytes());
        frame.extend_from_slice(&transfer_id.to_le_bytes());
        frame.extend_from_slice(&(chunk_idx as u32).to_le_bytes());
        frame.extend_from_slice(&(total_chunks as u32).to_le_bytes());
        frame.extend_from_slice(&(total_bytes as u32).to_le_bytes());
        frame.extend_from_slice(&(slice.len() as u32).to_le_bytes());
        frame.extend_from_slice(slice);
        out.push(frame);
    }
    out
}

struct InflightSnapTransfer {
    peer_key: u64,
    total_chunks: u32,
    total_bytes: usize,
    received: Vec<bool>,
    received_count: u32,
    buf: Vec<u8>,
    last_updated_ms: u64,
}

/// Bounded reassembler for chunked `OP_RAFT_SNAP_CHUNK` messages.
pub(super) struct RaftSnapReassembler {
    inflight: HashMap<(u64, u64), InflightSnapTransfer>,
}

impl RaftSnapReassembler {
    pub(super) fn new() -> Self {
        Self {
            inflight: HashMap::new(),
        }
    }

    pub(super) fn evict_stale(&mut self, now_ms: u64) {
        self.inflight
            .retain(|_, t| now_ms.saturating_sub(t.last_updated_ms) <= RAFT_SNAP_STALE_MS);
    }

    #[cfg(test)]
    pub(super) fn inflight_len(&self) -> usize {
        self.inflight.len()
    }

    pub(super) fn ingest(
        &mut self,
        peer_key: u64,
        frame: &[u8],
        now_ms: u64,
        known_peer: impl Fn(u64) -> bool,
    ) -> Option<(u64, Vec<u8>)> {
        self.evict_stale(now_ms);
        if frame.len() < RAFT_SNAP_CHUNK_HEADER_LEN {
            return None;
        }
        let from_id = u64::from_le_bytes(frame[0..8].try_into().ok()?);
        let transfer_id = u64::from_le_bytes(frame[8..16].try_into().ok()?);
        let chunk_idx = u32::from_le_bytes(frame[16..20].try_into().ok()?);
        let total_chunks = u32::from_le_bytes(frame[20..24].try_into().ok()?);
        let total_bytes = u32::from_le_bytes(frame[24..28].try_into().ok()?) as usize;
        let chunk_len = u32::from_le_bytes(frame[28..32].try_into().ok()?) as usize;
        let data = &frame[RAFT_SNAP_CHUNK_HEADER_LEN..];

        if !known_peer(from_id)
            || total_bytes == 0
            || total_bytes > RAFT_SNAP_MAX_BYTES
            || total_chunks == 0
            || total_chunks > RAFT_SNAP_MAX_CHUNKS
            || total_chunks as usize != total_bytes.div_ceil(RAFT_SNAP_CHUNK_BYTES)
            || chunk_idx >= total_chunks
            || data.len() != chunk_len
            || data.len() > RAFT_SNAP_CHUNK_BYTES
        {
            return None;
        }
        let offset = (chunk_idx as usize).checked_mul(RAFT_SNAP_CHUNK_BYTES)?;
        let expected_len = if chunk_idx + 1 == total_chunks {
            total_bytes.checked_sub(offset)?
        } else {
            RAFT_SNAP_CHUNK_BYTES
        };
        if chunk_len != expected_len {
            return None;
        }
        let end = offset.checked_add(chunk_len)?;
        if end > total_bytes {
            return None;
        }

        let key = (from_id, transfer_id);
        if !self.inflight.contains_key(&key) {
            if self.inflight.len() >= RAFT_SNAP_MAX_INFLIGHT {
                if let Some(oldest_key) = self
                    .inflight
                    .iter()
                    .min_by_key(|(_, t)| t.last_updated_ms)
                    .map(|(k, _)| *k)
                {
                    self.inflight.remove(&oldest_key);
                }
            }
            self.inflight.insert(
                key,
                InflightSnapTransfer {
                    peer_key,
                    total_chunks,
                    total_bytes,
                    received: vec![false; total_chunks as usize],
                    received_count: 0,
                    buf: vec![0u8; total_bytes],
                    last_updated_ms: now_ms,
                },
            );
        }

        let entry = self.inflight.get_mut(&key)?;
        if entry.peer_key != peer_key {
            return None;
        }
        if entry.total_chunks != total_chunks || entry.total_bytes != total_bytes {
            self.inflight.remove(&key);
            return None;
        }
        entry.last_updated_ms = now_ms;
        if !entry.received[chunk_idx as usize] {
            entry.buf[offset..end].copy_from_slice(data);
            entry.received[chunk_idx as usize] = true;
            entry.received_count += 1;
        }
        if entry.received_count == entry.total_chunks {
            let done = self.inflight.remove(&key)?;
            Some((from_id, done.buf))
        } else {
            None
        }
    }
}
