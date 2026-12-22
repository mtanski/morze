//! Core types and errors for `morze-log`.

use cnode::{ChunkId, PoolId, ProtectionSpec};
use thiserror::Error;

pub const DEFAULT_MAX_SEGMENT_BYTES: u64 = 64 * 1024 * 1024;
/// Default max single-RPC append/read payload size (960 KiB).
///
/// Sits below `shinkansen::UNIT_BYTES` (1 MiB) to leave headroom for RPC and
/// pool-append framing; `shinkansen` fragments payloads above path MTU into
/// MTU-sized frames with selective retransmission automatically.
pub const DEFAULT_MAX_RPC_BYTES: usize = 960 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum LogError {
    #[error("log segment is sealed")]
    Sealed,
    #[error("offset mismatch: expected {expected}, actual {actual}")]
    OffsetMismatch { expected: u64, actual: u64 },
    #[error("stale writer epoch: expected {expected}, actual {actual}")]
    StaleEpoch { expected: u64, actual: u64 },
    #[error("lease is currently held by owner {owner} until {expires_at_ms}ms")]
    LeaseHeld { owner: u64, expires_at_ms: u64 },
    #[error("corrupt log data: {0}")]
    Corrupt(String),
    #[error("io error: {0}")]
    Io(String),
    #[error("requested lsn {requested} has been trimmed (trimmed_lsn {trimmed_lsn})")]
    Trimmed { requested: u64, trimmed_lsn: u64 },
    #[error("missing segment {seg_id} (chunk {chunk_id})")]
    MissingSegment { seg_id: u64, chunk_id: ChunkId },
    #[error("invalid argument: {0}")]
    InvalidArg(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogConfig {
    pub pool_id: PoolId,
    pub protection: ProtectionSpec,
    pub max_segment_bytes: u64,
    pub max_rpc_bytes: usize,
}

impl LogConfig {
    pub fn new(pool_id: PoolId, protection: ProtectionSpec) -> Self {
        Self {
            pool_id,
            protection,
            max_segment_bytes: DEFAULT_MAX_SEGMENT_BYTES,
            max_rpc_bytes: DEFAULT_MAX_RPC_BYTES,
        }
    }
}

impl Default for LogConfig {
    fn default() -> Self {
        Self::new(0, ProtectionSpec::Replicate { n: 3, w: 2 })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SegmentMeta {
    pub seg_id: u64,
    pub pool_id: PoolId,
    pub chunk_id: ChunkId,
    pub start_lsn: u64,
    pub end_lsn: Option<u64>,
    pub byte_len: u64,
    pub sealed: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogManifest {
    pub log_name: String,
    pub epoch: u64,
    pub next_seg_id: u64,
    pub trimmed_lsn: u64,
    pub segments: Vec<SegmentMeta>,
}

impl LogManifest {
    /// Encode this manifest using self-contained packed Cap'n Proto framing.
    pub fn encode(&self) -> Result<Vec<u8>, String> {
        crate::codec::encode_manifest(self)
    }

    /// Decode a manifest from self-contained packed Cap'n Proto bytes.
    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        crate::codec::decode_manifest(bytes)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RepairHint {
    pub pool_id: PoolId,
    pub chunk_id: ChunkId,
    pub reason: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AppendOutcome {
    pub new_len: u64,
    pub degraded: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn log_manifest_encode_decode_roundtrip_and_rejects_corrupt() {
        let m = LogManifest {
            log_name: "wal-test".to_string(),
            epoch: 5,
            next_seg_id: 2,
            trimmed_lsn: 10,
            segments: vec![SegmentMeta {
                seg_id: 1,
                pool_id: 0,
                chunk_id: 0x0102_0304,
                start_lsn: 10,
                end_lsn: Some(20),
                byte_len: 1024,
                sealed: true,
            }],
        };
        let bytes = m.encode().unwrap();
        assert_eq!(LogManifest::decode(&bytes).unwrap(), m);
        assert!(LogManifest::decode(&[]).is_err());
        assert!(LogManifest::decode(b"corrupt").is_err());
    }
}
