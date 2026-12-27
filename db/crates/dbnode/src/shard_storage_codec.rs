//! CRC32-framed binary codecs for shard manifests and fixed 32-byte pointers.

use crc32fast::Hasher;

use crate::backend::DbStorageError;

/// Magic bytes identifying a shard manifest file (`MDMF`).
pub const SHARD_MANIFEST_MAGIC: [u8; 4] = *b"MDMF";

/// Current shard manifest file format version.
pub const SHARD_MANIFEST_VERSION: u16 = 1;

/// Magic bytes identifying a fixed 32-byte shard manifest pointer (`MDFP`).
pub const SHARD_MANIFEST_PTR_MAGIC: [u8; 4] = *b"MDFP";

/// Exact encoded byte length of [`ShardManifestPtr`].
pub const SHARD_MANIFEST_PTR_LEN: usize = 32;

/// Maximum permitted byte size for either manifest or catalog payload section.
pub const MAX_MANIFEST_PAYLOAD_BYTES: usize = 64 * 1024 * 1024;

// magic(4) + version(2) + reserved(2) + manifest_gen(8) + flushed_wal_seg(8)
// + flushed_tx_seq(8) + lsm_len(4) + cat_len(4) = 40 bytes
const MANIFEST_HEADER_LEN: usize = 40;
const CRC_LEN: usize = 4;

fn crc32(bytes: &[u8]) -> u32 {
    let mut hasher = Hasher::new();
    hasher.update(bytes);
    hasher.finalize()
}

fn read_u16(buf: &[u8], off: usize) -> Result<u16, DbStorageError> {
    let end = off
        .checked_add(2)
        .ok_or_else(|| DbStorageError::Corrupt("manifest offset overflow".to_string()))?;
    let slice = buf
        .get(off..end)
        .ok_or_else(|| DbStorageError::Corrupt("manifest truncated reading u16".to_string()))?;
    Ok(u16::from_le_bytes([slice[0], slice[1]]))
}

fn read_u32(buf: &[u8], off: usize) -> Result<u32, DbStorageError> {
    let end = off
        .checked_add(4)
        .ok_or_else(|| DbStorageError::Corrupt("manifest offset overflow".to_string()))?;
    let slice = buf
        .get(off..end)
        .ok_or_else(|| DbStorageError::Corrupt("manifest truncated reading u32".to_string()))?;
    Ok(u32::from_le_bytes([slice[0], slice[1], slice[2], slice[3]]))
}

fn read_u64(buf: &[u8], off: usize) -> Result<u64, DbStorageError> {
    let end = off
        .checked_add(8)
        .ok_or_else(|| DbStorageError::Corrupt("manifest offset overflow".to_string()))?;
    let slice = buf
        .get(off..end)
        .ok_or_else(|| DbStorageError::Corrupt("manifest truncated reading u64".to_string()))?;
    Ok(u64::from_le_bytes([
        slice[0], slice[1], slice[2], slice[3], slice[4], slice[5], slice[6], slice[7],
    ]))
}

/// Authoritative 32-byte pointer stored in `cnode` KV at
/// `morzedb/<tenant>/shards/<shard_id:016x>/manifest_ptr`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShardManifestPtr {
    pub manifest_gen: u64,
    pub flushed_wal_seg: u64,
    pub flushed_tx_seq: u64,
}

impl ShardManifestPtr {
    /// Encode into a fixed 32-byte little-endian array protected by CRC32.
    pub fn encode(&self) -> [u8; SHARD_MANIFEST_PTR_LEN] {
        let mut buf = [0u8; SHARD_MANIFEST_PTR_LEN];
        buf[0..4].copy_from_slice(&SHARD_MANIFEST_PTR_MAGIC);
        buf[4..12].copy_from_slice(&self.manifest_gen.to_le_bytes());
        buf[12..20].copy_from_slice(&self.flushed_wal_seg.to_le_bytes());
        buf[20..28].copy_from_slice(&self.flushed_tx_seq.to_le_bytes());
        let crc = crc32(&buf[0..28]);
        buf[28..32].copy_from_slice(&crc.to_le_bytes());
        buf
    }

    /// Decode and strictly validate exact length, magic, and CRC32.
    pub fn decode(bytes: &[u8]) -> Result<Self, DbStorageError> {
        if bytes.len() != SHARD_MANIFEST_PTR_LEN {
            return Err(DbStorageError::Corrupt(format!(
                "invalid shard manifest pointer length: {} (expected {SHARD_MANIFEST_PTR_LEN})",
                bytes.len()
            )));
        }
        if bytes[0..4] != SHARD_MANIFEST_PTR_MAGIC {
            return Err(DbStorageError::Corrupt(
                "invalid shard manifest pointer magic".to_string(),
            ));
        }
        let expected_crc = read_u32(bytes, 28)?;
        let actual_crc = crc32(&bytes[0..28]);
        if expected_crc != actual_crc {
            return Err(DbStorageError::Corrupt(format!(
                "shard manifest pointer CRC32 mismatch: expected {expected_crc:#010x}, actual {actual_crc:#010x}"
            )));
        }
        Ok(Self {
            manifest_gen: read_u64(bytes, 4)?,
            flushed_wal_seg: read_u64(bytes, 12)?,
            flushed_tx_seq: read_u64(bytes, 20)?,
        })
    }
}

/// Immutable CRC32-framed shard manifest stored at
/// `/morzedb/<tenant>/shards/<shard_id:016x>/manifests/<gen:016x>.manifest`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardManifestFile {
    pub manifest_gen: u64,
    pub flushed_wal_seg: u64,
    pub flushed_tx_seq: u64,
    pub lsm_manifest_bytes: Vec<u8>,
    pub catalog_bytes: Vec<u8>,
}

impl ShardManifestFile {
    /// Produce the matching fixed 32-byte pointer for `cnode` CAS.
    pub fn to_pointer(&self) -> ShardManifestPtr {
        ShardManifestPtr {
            manifest_gen: self.manifest_gen,
            flushed_wal_seg: self.flushed_wal_seg,
            flushed_tx_seq: self.flushed_tx_seq,
        }
    }

    /// Encode with strict payload bounds and trailing IEEE CRC32.
    pub fn encode(&self) -> Result<Vec<u8>, DbStorageError> {
        if self.lsm_manifest_bytes.len() > MAX_MANIFEST_PAYLOAD_BYTES {
            return Err(DbStorageError::InvalidArgument(format!(
                "lsm_manifest_bytes length {} exceeds max {MAX_MANIFEST_PAYLOAD_BYTES}",
                self.lsm_manifest_bytes.len()
            )));
        }
        if self.catalog_bytes.len() > MAX_MANIFEST_PAYLOAD_BYTES {
            return Err(DbStorageError::InvalidArgument(format!(
                "catalog_bytes length {} exceeds max {MAX_MANIFEST_PAYLOAD_BYTES}",
                self.catalog_bytes.len()
            )));
        }
        let total = MANIFEST_HEADER_LEN
            .checked_add(self.lsm_manifest_bytes.len())
            .and_then(|n| n.checked_add(self.catalog_bytes.len()))
            .and_then(|n| n.checked_add(CRC_LEN))
            .ok_or_else(|| DbStorageError::InvalidArgument("manifest size overflow".to_string()))?;

        let mut out = Vec::with_capacity(total);
        out.extend_from_slice(&SHARD_MANIFEST_MAGIC);
        out.extend_from_slice(&SHARD_MANIFEST_VERSION.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes());
        out.extend_from_slice(&self.manifest_gen.to_le_bytes());
        out.extend_from_slice(&self.flushed_wal_seg.to_le_bytes());
        out.extend_from_slice(&self.flushed_tx_seq.to_le_bytes());
        out.extend_from_slice(&(self.lsm_manifest_bytes.len() as u32).to_le_bytes());
        out.extend_from_slice(&(self.catalog_bytes.len() as u32).to_le_bytes());
        out.extend_from_slice(&self.lsm_manifest_bytes);
        out.extend_from_slice(&self.catalog_bytes);
        let crc = crc32(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        Ok(out)
    }

    /// Decode and strictly validate magic, version, bounds, CRC32, and no trailing bytes.
    pub fn decode(bytes: &[u8]) -> Result<Self, DbStorageError> {
        if bytes.len() < MANIFEST_HEADER_LEN + CRC_LEN {
            return Err(DbStorageError::Corrupt(format!(
                "shard manifest too short: {} bytes",
                bytes.len()
            )));
        }
        let payload_end = bytes.len() - CRC_LEN;
        let expected_crc = read_u32(bytes, payload_end)?;
        let actual_crc = crc32(&bytes[..payload_end]);
        if expected_crc != actual_crc {
            return Err(DbStorageError::Corrupt(format!(
                "shard manifest CRC32 mismatch: expected {expected_crc:#010x}, actual {actual_crc:#010x}"
            )));
        }
        if bytes[0..4] != SHARD_MANIFEST_MAGIC {
            return Err(DbStorageError::Corrupt(
                "invalid shard manifest magic".to_string(),
            ));
        }
        let version = read_u16(bytes, 4)?;
        if version != SHARD_MANIFEST_VERSION {
            return Err(DbStorageError::Corrupt(format!(
                "unsupported shard manifest version {version}"
            )));
        }
        let reserved = read_u16(bytes, 6)?;
        if reserved != 0 {
            return Err(DbStorageError::Corrupt(format!(
                "non-zero shard manifest reserved field: {reserved:#x}"
            )));
        }
        let manifest_gen = read_u64(bytes, 8)?;
        let flushed_wal_seg = read_u64(bytes, 16)?;
        let flushed_tx_seq = read_u64(bytes, 24)?;
        let lsm_len = read_u32(bytes, 32)? as usize;
        let cat_len = read_u32(bytes, 36)? as usize;

        if lsm_len > MAX_MANIFEST_PAYLOAD_BYTES {
            return Err(DbStorageError::Corrupt(format!(
                "lsm_manifest_bytes length {lsm_len} exceeds max {MAX_MANIFEST_PAYLOAD_BYTES}"
            )));
        }
        if cat_len > MAX_MANIFEST_PAYLOAD_BYTES {
            return Err(DbStorageError::Corrupt(format!(
                "catalog_bytes length {cat_len} exceeds max {MAX_MANIFEST_PAYLOAD_BYTES}"
            )));
        }
        let expected_payload_end = MANIFEST_HEADER_LEN
            .checked_add(lsm_len)
            .and_then(|n| n.checked_add(cat_len))
            .ok_or_else(|| DbStorageError::Corrupt("manifest payload length overflow".to_string()))?;
        if expected_payload_end != payload_end {
            return Err(DbStorageError::Corrupt(format!(
                "shard manifest length mismatch: expected payload {expected_payload_end}, got {payload_end}"
            )));
        }

        let lsm_start = MANIFEST_HEADER_LEN;
        let cat_start = lsm_start + lsm_len;
        let mut lsm_manifest_bytes = Vec::new();
        lsm_manifest_bytes
            .try_reserve_exact(lsm_len)
            .map_err(|_| DbStorageError::Corrupt("manifest LSM buffer OOM".to_string()))?;
        lsm_manifest_bytes.extend_from_slice(&bytes[lsm_start..cat_start]);

        let mut catalog_bytes = Vec::new();
        catalog_bytes
            .try_reserve_exact(cat_len)
            .map_err(|_| DbStorageError::Corrupt("manifest catalog buffer OOM".to_string()))?;
        catalog_bytes.extend_from_slice(&bytes[cat_start..payload_end]);

        Ok(Self {
            manifest_gen,
            flushed_wal_seg,
            flushed_tx_seq,
            lsm_manifest_bytes,
            catalog_bytes,
        })
    }
}
