//! CRC32-framed binary codecs for `ShardZero` snapshots and fixed 32-byte
//! root metadata pointers.

use crc32fast::Hasher;
use morzedb_proto::{ShardRouteInfo, TableGroupInfo};
use serde::{Deserialize, Serialize};

use crate::backend::DbStorageError;

/// Magic bytes identifying a `ShardZero` root metadata pointer (`MDR2`).
pub const ROOT_META_MAGIC: [u8; 4] = *b"MDR2";

/// Exact encoded byte length of [`RootMetaPointer`].
pub const ROOT_META_LEN: usize = 32;

/// Magic bytes identifying a `ShardZero` snapshot file (`MDS0`).
pub const SHARD0_SNAP_MAGIC: [u8; 4] = *b"MDS0";

/// Current `ShardZero` snapshot format version.
pub const SHARD0_SNAP_VERSION: u16 = 1;

/// Maximum permitted record counts and field lengths when decoding a snapshot.
pub const MAX_SNAP_GROUPS: usize = 100_000;
pub const MAX_SNAP_SHARDS: usize = 1_000_000;
pub const MAX_SNAP_DDL_HISTORY: usize = 1_000_000;
pub const MAX_SNAP_STRING_BYTES: usize = 16 * 1024 * 1024;
pub const MAX_SNAP_KEY_BYTES: usize = 1024 * 1024;

fn crc32(bytes: &[u8]) -> u32 {
    let mut hasher = Hasher::new();
    hasher.update(bytes);
    hasher.finalize()
}

fn put_bytes_bounded(
    out: &mut Vec<u8>,
    bytes: &[u8],
    max_len: usize,
) -> Result<(), DbStorageError> {
    if bytes.len() > max_len {
        return Err(DbStorageError::InvalidArgument(format!(
            "snapshot field length {} exceeds max {max_len}",
            bytes.len()
        )));
    }
    let len = u32::try_from(bytes.len())
        .map_err(|_| DbStorageError::InvalidArgument("field length exceeds u32::MAX".to_string()))?;
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(bytes);
    Ok(())
}

fn put_str(out: &mut Vec<u8>, s: &str) -> Result<(), DbStorageError> {
    put_bytes_bounded(out, s.as_bytes(), MAX_SNAP_STRING_BYTES)
}

fn put_key(out: &mut Vec<u8>, bytes: &[u8]) -> Result<(), DbStorageError> {
    put_bytes_bounded(out, bytes, MAX_SNAP_KEY_BYTES)
}

fn read_u16(buf: &[u8], cur: &mut usize) -> Result<u16, DbStorageError> {
    let end = cur
        .checked_add(2)
        .ok_or_else(|| DbStorageError::Corrupt("snapshot offset overflow".to_string()))?;
    let s = buf
        .get(*cur..end)
        .ok_or_else(|| DbStorageError::Corrupt("snapshot truncated reading u16".to_string()))?;
    *cur = end;
    Ok(u16::from_le_bytes([s[0], s[1]]))
}

fn read_u32(buf: &[u8], cur: &mut usize) -> Result<u32, DbStorageError> {
    let end = cur
        .checked_add(4)
        .ok_or_else(|| DbStorageError::Corrupt("snapshot offset overflow".to_string()))?;
    let s = buf
        .get(*cur..end)
        .ok_or_else(|| DbStorageError::Corrupt("snapshot truncated reading u32".to_string()))?;
    *cur = end;
    Ok(u32::from_le_bytes([s[0], s[1], s[2], s[3]]))
}

fn read_u64(buf: &[u8], cur: &mut usize) -> Result<u64, DbStorageError> {
    let end = cur
        .checked_add(8)
        .ok_or_else(|| DbStorageError::Corrupt("snapshot offset overflow".to_string()))?;
    let s = buf
        .get(*cur..end)
        .ok_or_else(|| DbStorageError::Corrupt("snapshot truncated reading u64".to_string()))?;
    *cur = end;
    Ok(u64::from_le_bytes([
        s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
    ]))
}

fn read_bytes(buf: &[u8], cur: &mut usize, max_len: usize) -> Result<Vec<u8>, DbStorageError> {
    let len = read_u32(buf, cur)? as usize;
    if len > max_len {
        return Err(DbStorageError::Corrupt(format!(
            "snapshot field length {len} exceeds max {max_len}"
        )));
    }
    let end = cur
        .checked_add(len)
        .ok_or_else(|| DbStorageError::Corrupt("snapshot offset overflow".to_string()))?;
    let s = buf
        .get(*cur..end)
        .ok_or_else(|| DbStorageError::Corrupt("snapshot truncated reading bytes".to_string()))?;
    *cur = end;
    let mut out = Vec::new();
    out.try_reserve_exact(len)
        .map_err(|_| DbStorageError::Corrupt("snapshot field buffer OOM".to_string()))?;
    out.extend_from_slice(s);
    Ok(out)
}

fn read_str(buf: &[u8], cur: &mut usize) -> Result<String, DbStorageError> {
    let bytes = read_bytes(buf, cur, MAX_SNAP_STRING_BYTES)?;
    String::from_utf8(bytes)
        .map_err(|e| DbStorageError::Corrupt(format!("invalid UTF-8 in snapshot: {e}")))
}

/// Authoritative 32-byte `ShardZero` root pointer stored in `cnode` KV at
/// `morzedb/<tenant>/root_meta_shard`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RootMetaPointer {
    pub snapshot_gen: u64,
    pub leader_epoch: u64,
}

impl RootMetaPointer {
    /// Encode into a fixed 32-byte little-endian array protected by CRC32.
    pub fn encode(&self) -> [u8; ROOT_META_LEN] {
        let mut buf = [0u8; ROOT_META_LEN];
        buf[0..4].copy_from_slice(&ROOT_META_MAGIC);
        buf[4..12].copy_from_slice(&self.snapshot_gen.to_le_bytes());
        buf[12..20].copy_from_slice(&self.leader_epoch.to_le_bytes());
        let crc = crc32(&buf[0..28]);
        buf[28..32].copy_from_slice(&crc.to_le_bytes());
        buf
    }

    /// Decode and strictly validate exact length, magic, and CRC32.
    pub fn decode(bytes: &[u8]) -> Result<Self, DbStorageError> {
        if bytes.len() != ROOT_META_LEN {
            return Err(DbStorageError::Corrupt(format!(
                "invalid root meta pointer length: {} (expected {ROOT_META_LEN})",
                bytes.len()
            )));
        }
        if bytes[0..4] != ROOT_META_MAGIC {
            return Err(DbStorageError::Corrupt(
                "invalid root meta pointer magic".to_string(),
            ));
        }
        let mut cur = 28usize;
        let expected_crc = read_u32(bytes, &mut cur)?;
        let actual_crc = crc32(&bytes[0..28]);
        if expected_crc != actual_crc {
            return Err(DbStorageError::Corrupt(format!(
                "root meta pointer CRC32 mismatch: expected {expected_crc:#010x}, actual {actual_crc:#010x}"
            )));
        }
        let mut c1 = 4usize;
        let snapshot_gen = read_u64(bytes, &mut c1)?;
        let leader_epoch = read_u64(bytes, &mut c1)?;
        let padding = read_u64(bytes, &mut c1)?;
        if padding != 0 {
            return Err(DbStorageError::Corrupt(format!(
                "non-zero root meta pointer padding: {padding:#x}"
            )));
        }
        Ok(Self {
            snapshot_gen,
            leader_epoch,
        })
    }
}

/// Table group metadata stored in `ShardZero`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableGroupRecord {
    pub group_id: u64,
    pub group_name: String,
    pub shard_strategy: String,
    pub ddl_sql: String,
    pub schema_version: u64,
    pub created_at_ms: u64,
}

impl TableGroupRecord {
    pub fn to_info(&self) -> TableGroupInfo {
        TableGroupInfo {
            group_id: self.group_id,
            group_name: self.group_name.clone(),
            shard_strategy: self.shard_strategy.clone(),
            schema_version: self.schema_version,
            ddl_sql: self.ddl_sql.clone(),
        }
    }
}

/// Shard routing and manifest generation metadata stored in `ShardZero`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardRecord {
    pub shard_id: u64,
    pub group_id: u64,
    pub low_key: Vec<u8>,
    pub high_key: Vec<u8>,
    pub owner_node_id: u64,
    pub owner_addr: String,
    pub owner_lane: u16,
    pub host_lease_epoch: u64,
    pub manifest_gen: u64,
    pub route_epoch: u64,
    pub size_bytes: u64,
    pub state: String,
}

impl ShardRecord {
    pub fn to_route_info(&self) -> ShardRouteInfo {
        ShardRouteInfo {
            shard_id: self.shard_id,
            group_id: self.group_id,
            low_key: self.low_key.clone(),
            high_key: self.high_key.clone(),
            owner_node_id: self.owner_node_id,
            owner_addr: self.owner_addr.clone(),
            host_lease_epoch: self.host_lease_epoch,
            route_epoch: self.route_epoch,
            size_bytes: self.size_bytes,
            state: self.state.clone(),
            owner_lane: self.owner_lane,
        }
    }
}

/// DDL history entry stored in `ShardZero`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DdlHistoryRecord {
    pub seq: u64,
    pub group_id: u64,
    pub schema_version: u64,
    pub ddl_sql: String,
    pub applied_at_ms: u64,
}

/// Complete CRC32-framed `ShardZero` snapshot payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardZeroSnapshot {
    pub snapshot_gen: u64,
    pub next_group_id: u64,
    pub next_shard_id: u64,
    pub next_ddl_seq: u64,
    pub latest_route_epoch: u64,
    pub table_groups: Vec<TableGroupRecord>,
    pub shards: Vec<ShardRecord>,
    pub ddl_history: Vec<DdlHistoryRecord>,
}

impl ShardZeroSnapshot {
    /// Encode into a CRC32-framed binary snapshot.
    pub fn encode(&self) -> Result<Vec<u8>, DbStorageError> {
        if self.table_groups.len() > MAX_SNAP_GROUPS {
            return Err(DbStorageError::InvalidArgument(format!(
                "table_groups count {} exceeds max {MAX_SNAP_GROUPS}",
                self.table_groups.len()
            )));
        }
        if self.shards.len() > MAX_SNAP_SHARDS {
            return Err(DbStorageError::InvalidArgument(format!(
                "shards count {} exceeds max {MAX_SNAP_SHARDS}",
                self.shards.len()
            )));
        }
        if self.ddl_history.len() > MAX_SNAP_DDL_HISTORY {
            return Err(DbStorageError::InvalidArgument(format!(
                "ddl_history count {} exceeds max {MAX_SNAP_DDL_HISTORY}",
                self.ddl_history.len()
            )));
        }

        let mut out = Vec::new();
        out.extend_from_slice(&SHARD0_SNAP_MAGIC);
        out.extend_from_slice(&SHARD0_SNAP_VERSION.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes());
        out.extend_from_slice(&self.snapshot_gen.to_le_bytes());
        out.extend_from_slice(&self.next_group_id.to_le_bytes());
        out.extend_from_slice(&self.next_shard_id.to_le_bytes());
        out.extend_from_slice(&self.next_ddl_seq.to_le_bytes());
        out.extend_from_slice(&self.latest_route_epoch.to_le_bytes());

        out.extend_from_slice(&(self.table_groups.len() as u32).to_le_bytes());
        for g in &self.table_groups {
            out.extend_from_slice(&g.group_id.to_le_bytes());
            put_str(&mut out, &g.group_name)?;
            put_str(&mut out, &g.shard_strategy)?;
            put_str(&mut out, &g.ddl_sql)?;
            out.extend_from_slice(&g.schema_version.to_le_bytes());
            out.extend_from_slice(&g.created_at_ms.to_le_bytes());
        }

        out.extend_from_slice(&(self.shards.len() as u32).to_le_bytes());
        for s in &self.shards {
            out.extend_from_slice(&s.shard_id.to_le_bytes());
            out.extend_from_slice(&s.group_id.to_le_bytes());
            put_key(&mut out, &s.low_key)?;
            put_key(&mut out, &s.high_key)?;
            out.extend_from_slice(&s.owner_node_id.to_le_bytes());
            put_str(&mut out, &s.owner_addr)?;
            out.extend_from_slice(&s.owner_lane.to_le_bytes());
            out.extend_from_slice(&s.host_lease_epoch.to_le_bytes());
            out.extend_from_slice(&s.manifest_gen.to_le_bytes());
            out.extend_from_slice(&s.route_epoch.to_le_bytes());
            out.extend_from_slice(&s.size_bytes.to_le_bytes());
            put_str(&mut out, &s.state)?;
        }

        out.extend_from_slice(&(self.ddl_history.len() as u32).to_le_bytes());
        for d in &self.ddl_history {
            out.extend_from_slice(&d.seq.to_le_bytes());
            out.extend_from_slice(&d.group_id.to_le_bytes());
            out.extend_from_slice(&d.schema_version.to_le_bytes());
            put_str(&mut out, &d.ddl_sql)?;
            out.extend_from_slice(&d.applied_at_ms.to_le_bytes());
        }

        let crc = crc32(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        Ok(out)
    }

    /// Decode and strictly validate magic, version, CRC32, and all bounds.
    pub fn decode(bytes: &[u8]) -> Result<Self, DbStorageError> {
        const MIN_LEN: usize = 4 + 2 + 2 + 40 + 12 + 4;
        if bytes.len() < MIN_LEN {
            return Err(DbStorageError::Corrupt(format!(
                "shard0 snapshot too short: {} bytes",
                bytes.len()
            )));
        }
        let payload_end = bytes.len() - 4;
        let mut crc_cur = payload_end;
        let expected_crc = read_u32(bytes, &mut crc_cur)?;
        let actual_crc = crc32(&bytes[..payload_end]);
        if expected_crc != actual_crc {
            return Err(DbStorageError::Corrupt(format!(
                "shard0 snapshot CRC32 mismatch: expected {expected_crc:#010x}, actual {actual_crc:#010x}"
            )));
        }
        let payload = &bytes[..payload_end];
        if payload[0..4] != SHARD0_SNAP_MAGIC {
            return Err(DbStorageError::Corrupt(
                "invalid shard0 snapshot magic".to_string(),
            ));
        }
        let mut cur = 4usize;
        let version = read_u16(payload, &mut cur)?;
        if version != SHARD0_SNAP_VERSION {
            return Err(DbStorageError::Corrupt(format!(
                "unsupported shard0 snapshot version {version}"
            )));
        }
        let reserved = read_u16(payload, &mut cur)?;
        if reserved != 0 {
            return Err(DbStorageError::Corrupt(format!(
                "non-zero shard0 snapshot reserved field: {reserved:#x}"
            )));
        }
        let snapshot_gen = read_u64(payload, &mut cur)?;
        let next_group_id = read_u64(payload, &mut cur)?;
        let next_shard_id = read_u64(payload, &mut cur)?;
        let next_ddl_seq = read_u64(payload, &mut cur)?;
        let latest_route_epoch = read_u64(payload, &mut cur)?;

        let group_count = read_u32(payload, &mut cur)? as usize;
        if group_count > MAX_SNAP_GROUPS {
            return Err(DbStorageError::Corrupt(format!(
                "snapshot table_groups count {group_count} exceeds max {MAX_SNAP_GROUPS}"
            )));
        }
        let mut table_groups = Vec::with_capacity(group_count.min(256));
        for _ in 0..group_count {
            let group_id = read_u64(payload, &mut cur)?;
            let group_name = read_str(payload, &mut cur)?;
            let shard_strategy = read_str(payload, &mut cur)?;
            let ddl_sql = read_str(payload, &mut cur)?;
            let schema_version = read_u64(payload, &mut cur)?;
            let created_at_ms = read_u64(payload, &mut cur)?;
            table_groups.push(TableGroupRecord {
                group_id,
                group_name,
                shard_strategy,
                ddl_sql,
                schema_version,
                created_at_ms,
            });
        }

        let shard_count = read_u32(payload, &mut cur)? as usize;
        if shard_count > MAX_SNAP_SHARDS {
            return Err(DbStorageError::Corrupt(format!(
                "snapshot shards count {shard_count} exceeds max {MAX_SNAP_SHARDS}"
            )));
        }
        let mut shards = Vec::with_capacity(shard_count.min(256));
        for _ in 0..shard_count {
            let shard_id = read_u64(payload, &mut cur)?;
            let group_id = read_u64(payload, &mut cur)?;
            let low_key = read_bytes(payload, &mut cur, MAX_SNAP_KEY_BYTES)?;
            let high_key = read_bytes(payload, &mut cur, MAX_SNAP_KEY_BYTES)?;
            let owner_node_id = read_u64(payload, &mut cur)?;
            let owner_addr = read_str(payload, &mut cur)?;
            let owner_lane = read_u16(payload, &mut cur)?;
            let host_lease_epoch = read_u64(payload, &mut cur)?;
            let manifest_gen = read_u64(payload, &mut cur)?;
            let route_epoch = read_u64(payload, &mut cur)?;
            let size_bytes = read_u64(payload, &mut cur)?;
            let state = read_str(payload, &mut cur)?;
            shards.push(ShardRecord {
                shard_id,
                group_id,
                low_key,
                high_key,
                owner_node_id,
                owner_addr,
                owner_lane,
                host_lease_epoch,
                manifest_gen,
                route_epoch,
                size_bytes,
                state,
            });
        }

        let ddl_count = read_u32(payload, &mut cur)? as usize;
        if ddl_count > MAX_SNAP_DDL_HISTORY {
            return Err(DbStorageError::Corrupt(format!(
                "snapshot ddl_history count {ddl_count} exceeds max {MAX_SNAP_DDL_HISTORY}"
            )));
        }
        let mut ddl_history = Vec::with_capacity(ddl_count.min(256));
        for _ in 0..ddl_count {
            let seq = read_u64(payload, &mut cur)?;
            let group_id = read_u64(payload, &mut cur)?;
            let schema_version = read_u64(payload, &mut cur)?;
            let ddl_sql = read_str(payload, &mut cur)?;
            let applied_at_ms = read_u64(payload, &mut cur)?;
            ddl_history.push(DdlHistoryRecord {
                seq,
                group_id,
                schema_version,
                ddl_sql,
                applied_at_ms,
            });
        }

        if cur != payload_end {
            return Err(DbStorageError::Corrupt(format!(
                "trailing bytes in shard0 snapshot: {}",
                payload_end - cur
            )));
        }

        Ok(Self {
            snapshot_gen,
            next_group_id,
            next_shard_id,
            next_ddl_seq,
            latest_route_epoch,
            table_groups,
            shards,
            ddl_history,
        })
    }
}
