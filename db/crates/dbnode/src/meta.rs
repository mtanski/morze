//! `Shard 0` (`metadb_meta`) system catalog and log manifest pointer store.
//!
//! All per-shard routing, manifest pointers, shared SST refcounts, and DDL
//! history live here -- never in `cnode` Raft.
//!
//! Persistence uses a pure binary `morze-lsm` tablet (MZST SSTables + `LsmManifest`)
//! paired with a `morze-log` binary `LogManifest`, referenced by a 56-byte `MZR2`
//! root pointer in `cnode` Raft KV (`morzedb/<tenant_id>/root_meta_shard`).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use morze_log::{decode_manifest, encode_manifest, LogManifest, SegmentMeta};
use morze_lsm::{
    LsmConfig, LsmEngine, LsmManifest, SstBlock, SstFooter, SstIndex, ValueEntry, SST_FOOTER_SIZE,
};
use morzedb_proto::{ShardRouteInfo, TableGroupInfo};
use serde::{Deserialize, Serialize};

use crate::cluster::{now_ms, ClusterMetaStore};

/// High tag bits reserved for `Shard 0` chunks in `ClusterMetaStore`.
const SHARD_ZERO_CHUNK_TAG: u128 = 0xFFFF_0000_0000_0000_0000_0000_0000_0000;

/// Process-local monotonic salt generator so multiple nodes/instances do not collide.
static SNAPSHOT_SALT_COUNTER: AtomicU64 = AtomicU64::new(1);
/// Monotonic per-chunk counter so concurrent snapshot writes never collide on chunk ID.
static SNAPSHOT_CHUNK_COUNTER: AtomicU64 = AtomicU64::new(1);

/// Magic bytes identifying a binary `Shard 0` root pointer.
pub const ROOT_POINTER_MAGIC: [u8; 4] = *b"MZR2";
/// Exact byte length of an encoded `MZR2` root pointer.
pub const ROOT_POINTER_LEN: usize = 56;

/// `Shard 0` LSM column family holding header counters (`next_group_id`, etc.).
pub const CF_META: u32 = 0;
/// `Shard 0` LSM column family holding `sys_table_groups` records.
pub const CF_TABLE_GROUPS: u32 = 1;
/// `Shard 0` LSM column family holding `sys_shards` records.
pub const CF_SHARDS: u32 = 2;
/// `Shard 0` LSM column family holding `sys_shared_sst_refs` records.
pub const CF_SHARED_SST_REFS: u32 = 3;
/// `Shard 0` LSM column family holding `sys_ddl_history` records.
pub const CF_DDL_HISTORY: u32 = 4;
/// `Shard 0` LSM column family holding `log_manifests` pointers.
pub const CF_LOG_MANIFESTS: u32 = 5;

const ALL_CFS: [u32; 6] = [
    CF_META,
    CF_TABLE_GROUPS,
    CF_SHARDS,
    CF_SHARED_SST_REFS,
    CF_DDL_HISTORY,
    CF_LOG_MANIFESTS,
];

const KEY_NEXT_GROUP_ID: &[u8] = b"next_group_id";
const KEY_NEXT_SHARD_ID: &[u8] = b"next_shard_id";
const KEY_NEXT_DDL_SEQ: &[u8] = b"next_ddl_seq";
const KEY_LATEST_ROUTE_EPOCH: &[u8] = b"latest_route_epoch";
const KEY_SNAPSHOT_GEN: &[u8] = b"snapshot_gen";

const MAX_DECODE_STRING_BYTES: usize = 16 * 1024 * 1024;
const MAX_DECODE_KEY_BYTES: usize = 1024 * 1024;

fn next_snapshot_salt() -> u64 {
    let seq = SNAPSHOT_SALT_COUNTER.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id() as u64;
    let mixed = pid.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ seq.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    mixed & 0x0000_FFFF_FFFF_FFFF
}

fn next_shard0_chunk_id(salt: u64, next_gen: u64) -> u128 {
    let attempt = SNAPSHOT_CHUNK_COUNTER.fetch_add(1, Ordering::Relaxed);
    let mixed_hi = (salt.wrapping_mul(0x9e37_79b9_7f4a_7c15)
        ^ attempt.wrapping_mul(0xbf58_476d_1ce4_e5b9))
        & 0x0000_FFFF_FFFF_FFFF;
    SHARD_ZERO_CHUNK_TAG | ((mixed_hi as u128) << 64) | (next_gen as u128)
}

/// Binary `MZR2` root pointer stored in `cnode` Raft KV at
/// `morzedb/<tenant_id>/root_meta_shard`.
///
/// Layout (56 bytes, little-endian):
/// `[magic: b"MZR2" (4B)][manifest_chunk_id: u128 (16B)][log_manifest_chunk_id: u128 (16B)]`
/// `[leader_epoch: u64 (8B)][snapshot_gen: u64 (8B)][crc32_ieee: u32 (4B)]`
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RootMetaPointer {
    pub manifest_chunk_id: u128,
    pub log_manifest_chunk_id: u128,
    pub leader_epoch: u64,
    pub snapshot_gen: u64,
}

impl RootMetaPointer {
    /// Encode into a fixed 56-byte `MZR2` array with IEEE CRC32 over bytes `0..52`.
    pub fn encode(&self) -> [u8; ROOT_POINTER_LEN] {
        let mut buf = [0u8; ROOT_POINTER_LEN];
        buf[0..4].copy_from_slice(&ROOT_POINTER_MAGIC);
        buf[4..20].copy_from_slice(&self.manifest_chunk_id.to_le_bytes());
        buf[20..36].copy_from_slice(&self.log_manifest_chunk_id.to_le_bytes());
        buf[36..44].copy_from_slice(&self.leader_epoch.to_le_bytes());
        buf[44..52].copy_from_slice(&self.snapshot_gen.to_le_bytes());
        let crc = morze_log::crc32_ieee(&buf[0..52]);
        buf[52..56].copy_from_slice(&crc.to_le_bytes());
        buf
    }

    /// Decode and strictly validate magic, exact byte length, and IEEE CRC32.
    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        if bytes.len() != ROOT_POINTER_LEN {
            return Err(format!(
                "invalid shard 0 root pointer length: {} bytes (expected {ROOT_POINTER_LEN})",
                bytes.len()
            ));
        }
        if bytes[0..4] != ROOT_POINTER_MAGIC {
            return Err(format!(
                "invalid shard 0 root pointer magic: {:?} (expected {:?})",
                &bytes[0..4],
                ROOT_POINTER_MAGIC
            ));
        }
        let expected_crc = u32::from_le_bytes([bytes[52], bytes[53], bytes[54], bytes[55]]);
        let actual_crc = morze_log::crc32_ieee(&bytes[0..52]);
        if expected_crc != actual_crc {
            return Err(format!(
                "shard 0 root pointer CRC32 mismatch: expected {expected_crc:#010x}, actual {actual_crc:#010x}"
            ));
        }
        let manifest_chunk_id = u128::from_le_bytes(bytes[4..20].try_into().unwrap());
        let log_manifest_chunk_id = u128::from_le_bytes(bytes[20..36].try_into().unwrap());
        let leader_epoch = u64::from_le_bytes(bytes[36..44].try_into().unwrap());
        let snapshot_gen = u64::from_le_bytes(bytes[44..52].try_into().unwrap());
        Ok(Self {
            manifest_chunk_id,
            log_manifest_chunk_id,
            leader_epoch,
            snapshot_gen,
        })
    }
}

/// Record stored in `sys_table_groups`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableGroupRecord {
    pub group_id: u64,
    pub group_name: String,
    pub shard_strategy: String,
    pub ddl_sql: String,
    pub schema_version: u64,
    pub created_at_ms: u64,
}

/// Record stored in `sys_shards`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardRecord {
    pub shard_id: u64,
    pub group_id: u64,
    pub low_key: Vec<u8>,
    pub high_key: Vec<u8>,
    pub owner_node_id: u64,
    pub owner_addr: String,
    #[serde(default)]
    pub owner_lane: u16,
    pub host_lease_epoch: u64,
    pub log_manifest_chunk_id: u128,
    pub manifest_chunk_id: u128,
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

/// Record stored in `sys_shared_sst_refs`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SharedSstRefRecord {
    pub chunk_id: u128,
    pub ref_count: u64,
    pub created_at_ms: u64,
}

/// Record stored in `sys_ddl_history`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DdlHistoryRecord {
    pub seq: u64,
    pub group_id: u64,
    pub schema_version: u64,
    pub ddl_sql: String,
    pub applied_at_ms: u64,
}

/// Pointer to a user shard's `LogManifest` stored inside `Shard 0`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogManifestPointer {
    pub shard_id: u64,
    pub chunk_id: u128,
    pub generation: u64,
    pub updated_at_ms: u64,
}

#[derive(Debug, Clone, Default)]
struct ShardZeroState {
    next_group_id: u64,
    next_shard_id: u64,
    next_ddl_seq: u64,
    latest_route_epoch: u64,
    snapshot_gen: u64,
    sys_table_groups: BTreeMap<u64, TableGroupRecord>,
    group_name_to_id: BTreeMap<String, u64>,
    sys_shards: BTreeMap<u64, ShardRecord>,
    sys_shared_sst_refs: BTreeMap<u128, SharedSstRefRecord>,
    sys_ddl_history: Vec<DdlHistoryRecord>,
    log_manifests: BTreeMap<u64, LogManifestPointer>,
    last_persisted_ptr: Option<[u8; ROOT_POINTER_LEN]>,
    leader_lease_epoch: Option<u64>,
    require_leader_lease: bool,
    dirty: bool,
    dirty_gen: u64,
}

// ---------------------------------------------------------------------------
// Compact binary record codecs (little-endian, strictly bounds-checked)
// ---------------------------------------------------------------------------

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    let len = u32::try_from(bytes.len()).expect("encoded field length exceeds u32::MAX");
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(bytes);
}

fn put_str(out: &mut Vec<u8>, s: &str) {
    put_bytes(out, s.as_bytes());
}

fn read_u16(buf: &[u8], cur: &mut usize) -> Result<u16, String> {
    let end = cur.checked_add(2).ok_or("offset overflow")?;
    if end > buf.len() {
        return Err("truncated u16".to_string());
    }
    let v = u16::from_le_bytes(buf[*cur..end].try_into().unwrap());
    *cur = end;
    Ok(v)
}

fn read_u64(buf: &[u8], cur: &mut usize) -> Result<u64, String> {
    let end = cur.checked_add(8).ok_or("offset overflow")?;
    if end > buf.len() {
        return Err("truncated u64".to_string());
    }
    let v = u64::from_le_bytes(buf[*cur..end].try_into().unwrap());
    *cur = end;
    Ok(v)
}

fn read_u128(buf: &[u8], cur: &mut usize) -> Result<u128, String> {
    let end = cur.checked_add(16).ok_or("offset overflow")?;
    if end > buf.len() {
        return Err("truncated u128".to_string());
    }
    let v = u128::from_le_bytes(buf[*cur..end].try_into().unwrap());
    *cur = end;
    Ok(v)
}

fn read_bytes(buf: &[u8], cur: &mut usize, max_len: usize) -> Result<Vec<u8>, String> {
    let len_end = cur.checked_add(4).ok_or("offset overflow")?;
    if len_end > buf.len() {
        return Err("truncated length prefix".to_string());
    }
    let len = u32::from_le_bytes(buf[*cur..len_end].try_into().unwrap()) as usize;
    *cur = len_end;
    if len > max_len {
        return Err(format!("field length {len} exceeds max {max_len}"));
    }
    let end = cur.checked_add(len).ok_or("offset overflow")?;
    if end > buf.len() {
        return Err("truncated byte field".to_string());
    }
    let v = buf[*cur..end].to_vec();
    *cur = end;
    Ok(v)
}

fn read_str(buf: &[u8], cur: &mut usize) -> Result<String, String> {
    let b = read_bytes(buf, cur, MAX_DECODE_STRING_BYTES)?;
    String::from_utf8(b).map_err(|e| format!("invalid UTF-8 string field: {e}"))
}

fn encode_table_group(rec: &TableGroupRecord) -> Vec<u8> {
    let mut out = Vec::with_capacity(
        8 + 4 + rec.group_name.len() + 4 + rec.shard_strategy.len() + 4 + rec.ddl_sql.len() + 16,
    );
    out.extend_from_slice(&rec.group_id.to_le_bytes());
    put_str(&mut out, &rec.group_name);
    put_str(&mut out, &rec.shard_strategy);
    put_str(&mut out, &rec.ddl_sql);
    out.extend_from_slice(&rec.schema_version.to_le_bytes());
    out.extend_from_slice(&rec.created_at_ms.to_le_bytes());
    out
}

fn decode_table_group(buf: &[u8]) -> Result<TableGroupRecord, String> {
    let mut cur = 0;
    let group_id = read_u64(buf, &mut cur)?;
    let group_name = read_str(buf, &mut cur)?;
    let shard_strategy = read_str(buf, &mut cur)?;
    let ddl_sql = read_str(buf, &mut cur)?;
    let schema_version = read_u64(buf, &mut cur)?;
    let created_at_ms = read_u64(buf, &mut cur)?;
    if cur != buf.len() {
        return Err("trailing bytes in TableGroupRecord".to_string());
    }
    Ok(TableGroupRecord {
        group_id,
        group_name,
        shard_strategy,
        ddl_sql,
        schema_version,
        created_at_ms,
    })
}

fn encode_shard_record(rec: &ShardRecord) -> Vec<u8> {
    let mut out = Vec::with_capacity(
        98 + rec.low_key.len() + rec.high_key.len() + rec.owner_addr.len() + rec.state.len(),
    );
    out.extend_from_slice(&rec.shard_id.to_le_bytes());
    out.extend_from_slice(&rec.group_id.to_le_bytes());
    put_bytes(&mut out, &rec.low_key);
    put_bytes(&mut out, &rec.high_key);
    out.extend_from_slice(&rec.owner_node_id.to_le_bytes());
    put_str(&mut out, &rec.owner_addr);
    out.extend_from_slice(&rec.owner_lane.to_le_bytes());
    out.extend_from_slice(&rec.host_lease_epoch.to_le_bytes());
    out.extend_from_slice(&rec.log_manifest_chunk_id.to_le_bytes());
    out.extend_from_slice(&rec.manifest_chunk_id.to_le_bytes());
    out.extend_from_slice(&rec.manifest_gen.to_le_bytes());
    out.extend_from_slice(&rec.route_epoch.to_le_bytes());
    out.extend_from_slice(&rec.size_bytes.to_le_bytes());
    put_str(&mut out, &rec.state);
    out
}

/// Decode a binary `ShardRecord` stored in `Shard 0` `CF_SHARDS`.
pub fn decode_shard_record(buf: &[u8]) -> Result<ShardRecord, String> {
    let mut cur = 0;
    let shard_id = read_u64(buf, &mut cur)?;
    let group_id = read_u64(buf, &mut cur)?;
    let low_key = read_bytes(buf, &mut cur, MAX_DECODE_KEY_BYTES)?;
    let high_key = read_bytes(buf, &mut cur, MAX_DECODE_KEY_BYTES)?;
    let owner_node_id = read_u64(buf, &mut cur)?;
    let owner_addr = read_str(buf, &mut cur)?;
    let owner_lane = read_u16(buf, &mut cur)?;
    let host_lease_epoch = read_u64(buf, &mut cur)?;
    let log_manifest_chunk_id = read_u128(buf, &mut cur)?;
    let manifest_chunk_id = read_u128(buf, &mut cur)?;
    let manifest_gen = read_u64(buf, &mut cur)?;
    let route_epoch = read_u64(buf, &mut cur)?;
    let size_bytes = read_u64(buf, &mut cur)?;
    let state = read_str(buf, &mut cur)?;
    if cur != buf.len() {
        return Err("trailing bytes in ShardRecord".to_string());
    }
    Ok(ShardRecord {
        shard_id,
        group_id,
        low_key,
        high_key,
        owner_node_id,
        owner_addr,
        owner_lane,
        host_lease_epoch,
        log_manifest_chunk_id,
        manifest_chunk_id,
        manifest_gen,
        route_epoch,
        size_bytes,
        state,
    })
}

fn encode_shared_sst_ref(rec: &SharedSstRefRecord) -> Vec<u8> {
    let mut out = Vec::with_capacity(32);
    out.extend_from_slice(&rec.chunk_id.to_le_bytes());
    out.extend_from_slice(&rec.ref_count.to_le_bytes());
    out.extend_from_slice(&rec.created_at_ms.to_le_bytes());
    out
}

/// Decode a binary `SharedSstRefRecord` stored in `Shard 0` `CF_SHARED_SST_REFS`.
pub fn decode_shared_sst_ref_record(buf: &[u8]) -> Result<SharedSstRefRecord, String> {
    let mut cur = 0;
    let chunk_id = read_u128(buf, &mut cur)?;
    let ref_count = read_u64(buf, &mut cur)?;
    let created_at_ms = read_u64(buf, &mut cur)?;
    if cur != buf.len() {
        return Err("trailing bytes in SharedSstRefRecord".to_string());
    }
    Ok(SharedSstRefRecord {
        chunk_id,
        ref_count,
        created_at_ms,
    })
}

fn encode_ddl_history(rec: &DdlHistoryRecord) -> Vec<u8> {
    let mut out = Vec::with_capacity(36 + rec.ddl_sql.len());
    out.extend_from_slice(&rec.seq.to_le_bytes());
    out.extend_from_slice(&rec.group_id.to_le_bytes());
    out.extend_from_slice(&rec.schema_version.to_le_bytes());
    put_str(&mut out, &rec.ddl_sql);
    out.extend_from_slice(&rec.applied_at_ms.to_le_bytes());
    out
}

fn decode_ddl_history(buf: &[u8]) -> Result<DdlHistoryRecord, String> {
    let mut cur = 0;
    let seq = read_u64(buf, &mut cur)?;
    let group_id = read_u64(buf, &mut cur)?;
    let schema_version = read_u64(buf, &mut cur)?;
    let ddl_sql = read_str(buf, &mut cur)?;
    let applied_at_ms = read_u64(buf, &mut cur)?;
    if cur != buf.len() {
        return Err("trailing bytes in DdlHistoryRecord".to_string());
    }
    Ok(DdlHistoryRecord {
        seq,
        group_id,
        schema_version,
        ddl_sql,
        applied_at_ms,
    })
}

fn encode_log_manifest_ptr(rec: &LogManifestPointer) -> Vec<u8> {
    let mut out = Vec::with_capacity(40);
    out.extend_from_slice(&rec.shard_id.to_le_bytes());
    out.extend_from_slice(&rec.chunk_id.to_le_bytes());
    out.extend_from_slice(&rec.generation.to_le_bytes());
    out.extend_from_slice(&rec.updated_at_ms.to_le_bytes());
    out
}

/// Decode a binary `LogManifestPointer` stored in `Shard 0` `CF_LOG_MANIFESTS`.
pub fn decode_log_manifest_pointer(buf: &[u8]) -> Result<LogManifestPointer, String> {
    let mut cur = 0;
    let shard_id = read_u64(buf, &mut cur)?;
    let chunk_id = read_u128(buf, &mut cur)?;
    let generation = read_u64(buf, &mut cur)?;
    let updated_at_ms = read_u64(buf, &mut cur)?;
    if cur != buf.len() {
        return Err("trailing bytes in LogManifestPointer".to_string());
    }
    Ok(LogManifestPointer {
        shard_id,
        chunk_id,
        generation,
        updated_at_ms,
    })
}

/// Decode all `(key, ValueEntry)` pairs from a complete MZST SSTable chunk.
pub fn read_sst_entries(bytes: &[u8]) -> Result<Vec<(Vec<u8>, ValueEntry)>, String> {
    if bytes.len() < SST_FOOTER_SIZE {
        return Err(format!(
            "shard 0 SST chunk truncated: {} bytes (expected >= {SST_FOOTER_SIZE})",
            bytes.len()
        ));
    }
    let footer = SstFooter::decode(&bytes[bytes.len() - SST_FOOTER_SIZE..])
        .map_err(|e| format!("decode shard 0 SST footer: {e}"))?;
    let idx_start = usize::try_from(footer.index_off)
        .map_err(|_| "shard 0 SST index offset overflow".to_string())?;
    let idx_len = usize::try_from(footer.index_len)
        .map_err(|_| "shard 0 SST index length overflow".to_string())?;
    let idx_end = idx_start
        .checked_add(idx_len)
        .ok_or_else(|| "shard 0 SST index range overflow".to_string())?;
    if idx_end > bytes.len() {
        return Err("shard 0 SST index out of bounds".to_string());
    }
    let index = SstIndex::decode(&bytes[idx_start..idx_end])
        .map_err(|e| format!("decode shard 0 SST index: {e}"))?;
    let mut out = Vec::new();
    for entry in index.entries() {
        let start = usize::try_from(entry.offset)
            .map_err(|_| "shard 0 SST block offset overflow".to_string())?;
        let block_len = usize::try_from(entry.len)
            .map_err(|_| "shard 0 SST block length overflow".to_string())?;
        let end = start
            .checked_add(block_len)
            .ok_or_else(|| "shard 0 SST block range overflow".to_string())?;
        if end > bytes.len() {
            return Err("shard 0 SST block out of bounds".to_string());
        }
        let block = SstBlock::decode(&bytes[start..end])
            .map_err(|e| format!("decode shard 0 SST block: {e}"))?;
        for kv in block.iter() {
            out.push(kv);
        }
    }
    Ok(out)
}

fn read_cf_live_entries(
    store: &dyn ClusterMetaStore,
    manifest: &LsmManifest,
    cf_id: u32,
) -> Result<BTreeMap<Vec<u8>, Vec<u8>>, String> {
    let mut out = BTreeMap::new();
    let Some(levels) = manifest.cf_levels(cf_id) else {
        return Ok(out);
    };
    // Iterate oldest level -> newest L0 so newer puts and tombstones win.
    for level in levels.iter().rev() {
        for sst in level {
            let cid = sst.chunk_id_128();
            let bytes = store
                .get_chunk(cid)?
                .ok_or_else(|| format!("missing shard 0 SST chunk {cid:#x} for cf {cf_id}"))?;
            for (k, v) in read_sst_entries(&bytes)? {
                match v {
                    ValueEntry::Put(val) => {
                        out.insert(k, val);
                    }
                    ValueEntry::Tombstone => {
                        out.remove(&k);
                    }
                }
            }
        }
    }
    Ok(out)
}

fn load_state_from_store(
    store: &dyn ClusterMetaStore,
) -> Result<Option<(RootMetaPointer, ShardZeroState)>, String> {
    let Some(ptr_bytes) = store.get_root_meta_pointer()? else {
        return Ok(None);
    };
    let ptr = RootMetaPointer::decode(&ptr_bytes)?;

    // Validate the paired morze-log binary manifest.
    let lm_bytes = store
        .get_chunk(ptr.log_manifest_chunk_id)?
        .ok_or_else(|| format!("missing shard 0 log manifest chunk {:#x}", ptr.log_manifest_chunk_id))?;
    let _log_manifest =
        decode_manifest(&lm_bytes).map_err(|e| format!("decode shard 0 log manifest: {e}"))?;

    // Load and decode the binary LsmManifest.
    let manifest_bytes = store
        .get_chunk(ptr.manifest_chunk_id)?
        .ok_or_else(|| format!("missing shard 0 manifest chunk {:#x}", ptr.manifest_chunk_id))?;
    let manifest =
        LsmManifest::decode(&manifest_bytes).map_err(|e| format!("decode shard 0 manifest: {e}"))?;

    // CF 0: header counters.
    let meta_kv = read_cf_live_entries(store, &manifest, CF_META)?;
    let read_counter = |key: &[u8], default: u64| -> Result<u64, String> {
        match meta_kv.get(key) {
            Some(v) if v.len() == 8 => Ok(u64::from_le_bytes(v[..8].try_into().unwrap())),
            Some(v) => Err(format!(
                "invalid shard 0 counter length for {:?}: {} bytes",
                String::from_utf8_lossy(key),
                v.len()
            )),
            None => Ok(default),
        }
    };
    let next_group_id = read_counter(KEY_NEXT_GROUP_ID, 1)?;
    let next_shard_id = read_counter(KEY_NEXT_SHARD_ID, 1)?;
    let next_ddl_seq = read_counter(KEY_NEXT_DDL_SEQ, 1)?;
    let latest_route_epoch = read_counter(KEY_LATEST_ROUTE_EPOCH, 1)?;
    let snapshot_gen = read_counter(KEY_SNAPSHOT_GEN, ptr.snapshot_gen)?;

    // CF 1: sys_table_groups.
    let mut sys_table_groups = BTreeMap::new();
    let mut group_name_to_id = BTreeMap::new();
    for val in read_cf_live_entries(store, &manifest, CF_TABLE_GROUPS)?.into_values() {
        let rec = decode_table_group(&val)?;
        group_name_to_id.insert(rec.group_name.clone(), rec.group_id);
        sys_table_groups.insert(rec.group_id, rec);
    }

    // CF 2: sys_shards.
    let mut sys_shards = BTreeMap::new();
    for val in read_cf_live_entries(store, &manifest, CF_SHARDS)?.into_values() {
        let rec = decode_shard_record(&val)?;
        sys_shards.insert(rec.shard_id, rec);
    }

    // CF 3: sys_shared_sst_refs.
    let mut sys_shared_sst_refs = BTreeMap::new();
    for val in read_cf_live_entries(store, &manifest, CF_SHARED_SST_REFS)?.into_values() {
        let rec = decode_shared_sst_ref_record(&val)?;
        sys_shared_sst_refs.insert(rec.chunk_id, rec);
    }

    // CF 4: sys_ddl_history.
    let mut sys_ddl_history = Vec::new();
    for val in read_cf_live_entries(store, &manifest, CF_DDL_HISTORY)?.into_values() {
        sys_ddl_history.push(decode_ddl_history(&val)?);
    }

    // CF 5: log_manifests.
    let mut log_manifests = BTreeMap::new();
    for val in read_cf_live_entries(store, &manifest, CF_LOG_MANIFESTS)?.into_values() {
        let rec = decode_log_manifest_pointer(&val)?;
        log_manifests.insert(rec.shard_id, rec);
    }

    let mut ptr_arr = [0u8; ROOT_POINTER_LEN];
    ptr_arr.copy_from_slice(&ptr_bytes);
    let state = ShardZeroState {
        next_group_id,
        next_shard_id,
        next_ddl_seq,
        latest_route_epoch,
        snapshot_gen,
        sys_table_groups,
        group_name_to_id,
        sys_shards,
        sys_shared_sst_refs,
        sys_ddl_history,
        log_manifests,
        last_persisted_ptr: Some(ptr_arr),
        leader_lease_epoch: None,
        require_leader_lease: false,
        dirty: false,
        dirty_gen: 0,
    };
    Ok(Some((ptr, state)))
}

fn verify_shard0_lease(
    store: &dyn ClusterMetaStore,
    expected_epoch: Option<u64>,
    require_leader_lease: bool,
) -> Result<u64, String> {
    let Some(epoch) = expected_epoch else {
        if require_leader_lease {
            return Err("shard 0 leader lease required but not held".to_string());
        }
        return Ok(0);
    };
    let Some((_, current_epoch, _)) = store.get_shard0_lease(now_ms())? else {
        return Err(format!(
            "shard 0 lease lost or expired (expected epoch {epoch})"
        ));
    };
    if current_epoch != epoch {
        return Err(format!(
            "shard 0 lease fenced: expected epoch {epoch}, active epoch {current_epoch}"
        ));
    }
    Ok(epoch)
}

fn persist_state(
    state: &ShardZeroState,
    salt: u64,
    next_gen: u64,
    expected_ptr: Option<&[u8]>,
    store: &dyn ClusterMetaStore,
) -> Result<([u8; ROOT_POINTER_LEN], u128), String> {
    let leader_epoch =
        verify_shard0_lease(store, state.leader_lease_epoch, state.require_leader_lease)?;

    let mut engine = LsmEngine::new(LsmConfig::default());
    let lsn = next_gen.max(1);

    // CF 0: header counters.
    engine.put_cf(
        CF_META,
        KEY_NEXT_GROUP_ID.to_vec(),
        state.next_group_id.to_le_bytes().to_vec(),
        lsn,
    );
    engine.put_cf(
        CF_META,
        KEY_NEXT_SHARD_ID.to_vec(),
        state.next_shard_id.to_le_bytes().to_vec(),
        lsn,
    );
    engine.put_cf(
        CF_META,
        KEY_NEXT_DDL_SEQ.to_vec(),
        state.next_ddl_seq.to_le_bytes().to_vec(),
        lsn,
    );
    engine.put_cf(
        CF_META,
        KEY_LATEST_ROUTE_EPOCH.to_vec(),
        state.latest_route_epoch.to_le_bytes().to_vec(),
        lsn,
    );
    engine.put_cf(
        CF_META,
        KEY_SNAPSHOT_GEN.to_vec(),
        next_gen.to_le_bytes().to_vec(),
        lsn,
    );

    // CF 1: sys_table_groups.
    for (&gid, rec) in &state.sys_table_groups {
        engine.put_cf(
            CF_TABLE_GROUPS,
            gid.to_be_bytes().to_vec(),
            encode_table_group(rec),
            lsn,
        );
    }

    // CF 2: sys_shards.
    for (&sid, rec) in &state.sys_shards {
        engine.put_cf(
            CF_SHARDS,
            sid.to_be_bytes().to_vec(),
            encode_shard_record(rec),
            lsn,
        );
    }

    // CF 3: sys_shared_sst_refs.
    for (&cid, rec) in &state.sys_shared_sst_refs {
        engine.put_cf(
            CF_SHARED_SST_REFS,
            cid.to_be_bytes().to_vec(),
            encode_shared_sst_ref(rec),
            lsn,
        );
    }

    // CF 4: sys_ddl_history.
    for rec in &state.sys_ddl_history {
        engine.put_cf(
            CF_DDL_HISTORY,
            rec.seq.to_be_bytes().to_vec(),
            encode_ddl_history(rec),
            lsn,
        );
    }

    // CF 5: log_manifests.
    for (&sid, rec) in &state.log_manifests {
        engine.put_cf(
            CF_LOG_MANIFESTS,
            sid.to_be_bytes().to_vec(),
            encode_log_manifest_ptr(rec),
            lsn,
        );
    }

    let mut written_chunks: Vec<u128> = Vec::new();
    let cleanup = |store: &dyn ClusterMetaStore, chunks: &[u128]| {
        for &cid in chunks {
            let _ = store.delete_chunk(cid);
        }
    };

    // Flush every non-empty CF into an immutable MZST SST chunk.
    for cf_id in ALL_CFS {
        engine.freeze_memtable_cf(cf_id);
        let sst_cid = next_shard0_chunk_id(salt, next_gen);
        let chunk_lo = sst_cid as u64;
        let chunk_hi = (sst_cid >> 64) as u64;
        if let Some((meta, sst_bytes)) = engine.build_l0_sst_cf(cf_id, chunk_lo, chunk_hi) {
            if let Err(e) = store.put_chunk(sst_cid, sst_bytes) {
                cleanup(store, &written_chunks);
                return Err(e);
            }
            written_chunks.push(sst_cid);
            engine.commit_flush_cf(cf_id, meta, lsn);
        }
    }

    // Persist binary LsmManifest.
    let manifest_bytes = engine.manifest().encode();
    let manifest_len = manifest_bytes.len() as u64;
    let manifest_chunk_id = next_shard0_chunk_id(salt, next_gen);
    if let Err(e) = store.put_chunk(manifest_chunk_id, manifest_bytes) {
        cleanup(store, &written_chunks);
        return Err(e);
    }
    written_chunks.push(manifest_chunk_id);

    // Persist paired morze-log binary LogManifest.
    let log_manifest = LogManifest {
        log_name: "shard0".to_string(),
        epoch: leader_epoch,
        next_seg_id: next_gen.saturating_add(1),
        trimmed_lsn: next_gen,
        segments: vec![SegmentMeta {
            seg_id: next_gen,
            pool_id: 0,
            chunk_id: manifest_chunk_id,
            start_lsn: next_gen,
            end_lsn: Some(next_gen),
            byte_len: manifest_len,
            sealed: true,
        }],
    };
    let lm_bytes = match encode_manifest(&log_manifest) {
        Ok(b) => b,
        Err(e) => {
            cleanup(store, &written_chunks);
            return Err(format!("encode shard 0 log manifest: {e}"));
        }
    };
    let log_manifest_chunk_id = next_shard0_chunk_id(salt, next_gen);
    if let Err(e) = store.put_chunk(log_manifest_chunk_id, lm_bytes) {
        cleanup(store, &written_chunks);
        return Err(e);
    }
    written_chunks.push(log_manifest_chunk_id);

    // Re-check leader lease immediately before CAS commit.
    if let Err(e) =
        verify_shard0_lease(store, state.leader_lease_epoch, state.require_leader_lease)
    {
        cleanup(store, &written_chunks);
        return Err(e);
    }

    let ptr = RootMetaPointer {
        manifest_chunk_id,
        log_manifest_chunk_id,
        leader_epoch,
        snapshot_gen: next_gen,
    }
    .encode();

    let won = match store.cas_root_meta_pointer(expected_ptr, &ptr) {
        Ok(won) => won,
        Err(e) => {
            // Re-read the root pointer on ambiguous CAS errors: only delete
            // newly written chunks when the store is confirmed NOT to hold
            // `ptr` (fail closed on re-read failure or match).
            match store.get_root_meta_pointer() {
                Ok(current) if current.as_deref() != Some(ptr.as_slice()) => {
                    cleanup(store, &written_chunks);
                }
                _ => {}
            }
            return Err(e);
        }
    };
    if !won {
        cleanup(store, &written_chunks);
        return Err("shard 0 snapshot CAS failed: lost root pointer race".to_string());
    }
    Ok((ptr, manifest_chunk_id))
}

/// Proof token returned only after a `Shard 0` `MZR2` root-pointer CAS has
/// durably committed in `ClusterMetaStore`.
///
/// Used to gate obsolete-manifest GC enqueue calls via
/// [`crate::cleanup::PendingManifestGc::enqueue_after_snapshot`].
#[must_use = "a DurableSnapshotProof attests to a committed MZR2 root CAS"]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DurableSnapshotProof {
    manifest_chunk_id: u128,
    snapshot_gen: u64,
    leader_epoch: u64,
}

impl DurableSnapshotProof {
    /// Chunk ID of the committed `LsmManifest` snapshot.
    #[inline]
    pub fn manifest_chunk_id(&self) -> u128 {
        self.manifest_chunk_id
    }

    /// Monotonic `snapshot_gen` written in the committed `MZR2` root pointer.
    #[inline]
    pub fn snapshot_gen(&self) -> u64 {
        self.snapshot_gen
    }

    /// Leader lease epoch verified at CAS commit time (`0` when lease enforcement is disabled).
    #[inline]
    pub fn leader_epoch(&self) -> u64 {
        self.leader_epoch
    }
}

/// Shared handle to `Shard 0` (`metadb_meta`) state.
///
/// Accessed on control-plane operations (DDL, split, route sync, manifest
/// flush, startup/shutdown) -- never inside inner lane cursor loops.
#[derive(Clone)]
pub struct ShardZero {
    inner: Arc<RwLock<ShardZeroState>>,
    persist_mu: Arc<Mutex<()>>,
    route_gen: Arc<AtomicU64>,
    snapshot_salt: u64,
}

impl Default for ShardZero {
    fn default() -> Self {
        Self::new()
    }
}

impl ShardZero {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(RwLock::new(ShardZeroState {
                next_group_id: 1,
                next_shard_id: 1,
                next_ddl_seq: 1,
                latest_route_epoch: 1,
                snapshot_gen: 0,
                ..ShardZeroState::default()
            })),
            persist_mu: Arc::new(Mutex::new(())),
            route_gen: Arc::new(AtomicU64::new(1)),
            snapshot_salt: next_snapshot_salt(),
        }
    }

    /// Set a deterministic node-specific salt for snapshot chunk IDs.
    pub fn with_node_id(mut self, node_id: u64) -> Self {
        let mixed = node_id
            .wrapping_mul(0x9e37_79b9_7f4a_7c15)
            ^ (self.snapshot_salt.wrapping_mul(0xbf58_476d_1ce4_e5b9));
        self.snapshot_salt = mixed & 0x0000_FFFF_FFFF_FFFF;
        self
    }

    /// Require an active `Shard 0` leader lease before every `MZR2` snapshot persist.
    ///
    /// Defaults to `false` for bare unit tests calling `ShardZero::new()` without a lease;
    /// enabled to `true` by `DbnodeServer` so a non-leader node cannot overwrite `MZR2`.
    pub fn require_leader_lease(&self, require: bool) {
        let mut st = self.inner.write().expect("shard 0 lock poisoned");
        st.require_leader_lease = require;
    }

    /// Configure the expected `Shard 0` leader lease epoch enforced before every
    /// `save_snapshot` / `put_durable` root-pointer CAS.
    pub fn set_leader_lease(&self, epoch: u64) {
        let mut st = self.inner.write().expect("shard 0 lock poisoned");
        st.leader_lease_epoch = Some(epoch);
    }

    /// Clear the local `Shard 0` leader lease epoch (e.g. after release or loss).
    pub fn clear_leader_lease(&self) {
        let mut st = self.inner.write().expect("shard 0 lock poisoned");
        st.leader_lease_epoch = None;
    }

    /// Return the currently configured `Shard 0` leader lease epoch, if any.
    pub fn leader_lease_epoch(&self) -> Option<u64> {
        self.inner
            .read()
            .expect("shard 0 lock poisoned")
            .leader_lease_epoch
    }

    /// Acquire or renew the `Shard 0` leader lease in `store` and bind it to this handle.
    pub fn try_acquire_shard0_lease(
        &self,
        store: &dyn ClusterMetaStore,
        owner_node_id: u64,
        owner_addr: &str,
        ttl_ms: u64,
    ) -> Result<u64, String> {
        let epoch = store.acquire_or_renew_shard0_lease(owner_node_id, owner_addr, ttl_ms, now_ms())?;
        self.set_leader_lease(epoch);
        Ok(epoch)
    }

    /// Load `Shard 0` from the cluster `MZR2` root pointer if present, otherwise initialize empty.
    pub fn load_or_new(store: &dyn ClusterMetaStore) -> Result<Self, String> {
        let Some((_ptr, state)) = load_state_from_store(store)? else {
            return Ok(Self::new());
        };
        Ok(Self {
            inner: Arc::new(RwLock::new(state)),
            persist_mu: Arc::new(Mutex::new(())),
            route_gen: Arc::new(AtomicU64::new(1)),
            snapshot_salt: next_snapshot_salt(),
        })
    }

    /// Persist a binary `morze-lsm` + `morze-log` snapshot of `Shard 0` into
    /// `ClusterMetaStore` and CAS-update `morzedb/<tenant_id>/root_meta_shard` (`MZR2`),
    /// returning a [`DurableSnapshotProof`] attesting to the committed root pointer.
    #[must_use = "snapshot commit failure must be handled"]
    pub fn save_snapshot_with_proof(
        &self,
        store: &dyn ClusterMetaStore,
    ) -> Result<DurableSnapshotProof, String> {
        let _persist_guard = self
            .persist_mu
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let (expected, copy, next_gen, leader_epoch, saved_dirty_gen) = {
            let st = self.inner.read().expect("shard 0 lock poisoned");
            let expected = st.last_persisted_ptr;
            let next_gen = st.snapshot_gen.saturating_add(1);
            let mut copy = st.clone();
            copy.snapshot_gen = next_gen;
            (
                expected,
                copy,
                next_gen,
                st.leader_lease_epoch.unwrap_or(0),
                st.dirty_gen,
            )
        };
        let (ptr, manifest_chunk_id) = persist_state(
            &copy,
            self.snapshot_salt,
            next_gen,
            expected.as_ref().map(|a| a.as_slice()),
            store,
        )?;
        {
            let mut st = self.inner.write().expect("shard 0 lock poisoned");
            st.snapshot_gen = st.snapshot_gen.max(next_gen);
            st.last_persisted_ptr = Some(ptr);
            if st.dirty_gen == saved_dirty_gen {
                st.dirty = false;
            }
        }
        Ok(DurableSnapshotProof {
            manifest_chunk_id,
            snapshot_gen: next_gen,
            leader_epoch,
        })
    }

    /// Persist a binary `morze-lsm` + `morze-log` snapshot of `Shard 0` into
    /// `ClusterMetaStore` and CAS-update `morzedb/<tenant_id>/root_meta_shard` (`MZR2`).
    #[must_use = "snapshot commit failure must be handled"]
    pub fn save_snapshot(&self, store: &dyn ClusterMetaStore) -> Result<u128, String> {
        self.save_snapshot_with_proof(store)
            .map(|p| p.manifest_chunk_id())
    }

    /// Refresh `Shard 0` from `ClusterMetaStore` if a newer snapshot has been committed.
    ///
    /// Returns `Ok(true)` when the local in-memory state was replaced with a newer
    /// remote snapshot, `Ok(false)` when no root pointer exists or the remote snapshot
    /// is not newer than the local copy.
    #[must_use = "check whether a newer snapshot was reloaded or an error occurred"]
    pub fn reload_from_store(&self, store: &dyn ClusterMetaStore) -> Result<bool, String> {
        let _persist_guard = self
            .persist_mu
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let Some((_ptr, mut remote)) = load_state_from_store(store)? else {
            return Ok(false);
        };
        let mut local = self.inner.write().expect("shard 0 lock poisoned");
        if local.dirty {
            return Ok(false);
        }
        if remote.snapshot_gen > local.snapshot_gen
            || (remote.snapshot_gen == local.snapshot_gen
                && remote.latest_route_epoch > local.latest_route_epoch)
        {
            remote.leader_lease_epoch = local.leader_lease_epoch;
            remote.require_leader_lease = local.require_leader_lease;
            *local = remote;
            drop(local);
            self.route_gen.fetch_add(1, Ordering::Release);
            return Ok(true);
        }
        Ok(false)
    }

    /// Return `(routes, latest_route_epoch, has_more)` ordered by `(route_epoch, shard_id)` ascending.
    pub fn sync_routes(&self, since_route_epoch: u64, limit: u32) -> (Vec<ShardRouteInfo>, u64, bool) {
        let st = self.inner.read().expect("shard 0 lock poisoned");
        let cap = if limit == 0 {
            morzedb_proto::MAX_ROUTES_PER_PAGE
        } else {
            (limit as usize).min(morzedb_proto::MAX_ROUTES_PER_PAGE)
        };
        let mut matching: Vec<&ShardRecord> = st
            .sys_shards
            .values()
            .filter(|rec| rec.route_epoch > since_route_epoch)
            .collect();
        matching.sort_by_key(|rec| (rec.route_epoch, rec.shard_id));
        let has_more = matching.len() > cap;
        let routes = matching
            .into_iter()
            .take(cap)
            .map(ShardRecord::to_route_info)
            .collect();
        (routes, st.latest_route_epoch, has_more)
    }

    /// Register or update a table group and record its DDL history entry, returning
    /// `(record, ddl_seq)` atomically under the write lock.
    pub fn register_table_group_with_seq(
        &self,
        group_name: &str,
        shard_strategy: &str,
        ddl_sql: &str,
    ) -> (TableGroupRecord, u64) {
        let mut st = self.inner.write().expect("shard 0 lock poisoned");
        let norm = group_name.to_ascii_lowercase();
        let ts = now_ms();
        let rec = if let Some(&gid) = st.group_name_to_id.get(&norm) {
            let existing = st.sys_table_groups.get_mut(&gid).expect("group exists");
            existing.schema_version = existing.schema_version.saturating_add(1);
            existing.ddl_sql = ddl_sql.to_string();
            existing.clone()
        } else {
            let gid = st.next_group_id;
            st.next_group_id = st.next_group_id.saturating_add(1);
            let rec = TableGroupRecord {
                group_id: gid,
                group_name: norm.clone(),
                shard_strategy: shard_strategy.to_string(),
                ddl_sql: ddl_sql.to_string(),
                schema_version: 1,
                created_at_ms: ts,
            };
            st.group_name_to_id.insert(norm, gid);
            st.sys_table_groups.insert(gid, rec.clone());
            rec
        };
        let seq = st.next_ddl_seq;
        st.next_ddl_seq = st.next_ddl_seq.saturating_add(1);
        st.sys_ddl_history.push(DdlHistoryRecord {
            seq,
            group_id: rec.group_id,
            schema_version: rec.schema_version,
            ddl_sql: ddl_sql.to_string(),
            applied_at_ms: ts,
        });
        st.dirty = true;
        st.dirty_gen = st.dirty_gen.wrapping_add(1);
        (rec, seq)
    }

    /// Roll back the most recent DDL history entry if it matches `(group_id, seq)`.
    ///
    /// Returns `true` when rolled back. If the rolled-back entry created the table group
    /// (`schema_version == 1`), the group record is removed as well.
    pub fn rollback_last_ddl(&self, group_id: u64, seq: u64) -> bool {
        let mut st = self.inner.write().expect("shard 0 lock poisoned");
        let Some(last) = st.sys_ddl_history.last() else {
            return false;
        };
        if last.group_id != group_id || last.seq != seq {
            return false;
        }
        let popped = st.sys_ddl_history.pop().expect("checked non-empty");
        if popped.schema_version <= 1 {
            if let Some(removed) = st.sys_table_groups.remove(&group_id) {
                st.group_name_to_id.remove(&removed.group_name);
            }
        } else {
            let prev_sql = st
                .sys_ddl_history
                .iter()
                .rev()
                .find(|h| h.group_id == group_id)
                .map(|h| h.ddl_sql.clone());
            if let Some(group) = st.sys_table_groups.get_mut(&group_id) {
                group.schema_version = popped.schema_version.saturating_sub(1);
                if let Some(sql) = prev_sql {
                    group.ddl_sql = sql;
                }
            }
        }
        true
    }

    /// Register or update a table group and record its DDL history entry.
    pub fn register_table_group(
        &self,
        group_name: &str,
        shard_strategy: &str,
        ddl_sql: &str,
    ) -> TableGroupRecord {
        self.register_table_group_with_seq(group_name, shard_strategy, ddl_sql)
            .0
    }

    /// Ensure a shard record exists (inserting with default range if absent).
    pub fn ensure_shard(
        &self,
        shard_id: u64,
        group_id: u64,
        owner_node_id: u64,
        owner_addr: &str,
        host_lease_epoch: u64,
    ) -> ShardRecord {
        let mut st = self.inner.write().expect("shard 0 lock poisoned");
        if let Some(rec) = st.sys_shards.get(&shard_id) {
            return rec.clone();
        }
        st.latest_route_epoch = st.latest_route_epoch.saturating_add(1);
        let epoch = st.latest_route_epoch;
        if st.next_shard_id <= shard_id {
            st.next_shard_id = shard_id.saturating_add(1);
        }
        let rec = ShardRecord {
            shard_id,
            group_id,
            low_key: Vec::new(),
            high_key: Vec::new(),
            owner_node_id,
            owner_addr: owner_addr.to_string(),
            owner_lane: 0,
            host_lease_epoch,
            log_manifest_chunk_id: 0,
            manifest_chunk_id: 0,
            manifest_gen: 0,
            route_epoch: epoch,
            size_bytes: 0,
            state: "active".to_string(),
        };
        st.sys_shards.insert(shard_id, rec.clone());
        drop(st);
        self.route_gen.fetch_add(1, Ordering::Release);
        rec
    }

    /// Fetch a single shard record by ID.
    pub fn get_shard(&self, shard_id: u64) -> Option<ShardRecord> {
        let st = self.inner.read().expect("shard 0 lock poisoned");
        st.sys_shards.get(&shard_id).cloned()
    }

    /// List all shard IDs known to `Shard 0`.
    pub fn all_shard_ids(&self) -> Vec<u64> {
        let st = self.inner.read().expect("shard 0 lock poisoned");
        st.sys_shards.keys().copied().collect()
    }

    /// Allocate a fresh monotonic shard ID.
    pub fn alloc_shard_id(&self) -> u64 {
        let mut st = self.inner.write().expect("shard 0 lock poisoned");
        let id = st.next_shard_id;
        st.next_shard_id = st.next_shard_id.saturating_add(1);
        id
    }

    /// Current lock-free route-change generation counter.
    #[inline]
    pub fn route_gen(&self) -> u64 {
        self.route_gen.load(Ordering::Acquire)
    }

    /// Current global route epoch.
    pub fn latest_route_epoch(&self) -> u64 {
        self.inner.read().expect("shard 0 lock poisoned").latest_route_epoch
    }

    /// Update a shard's approximate size and manifest pointer.
    pub fn update_shard_manifest(
        &self,
        shard_id: u64,
        manifest_chunk_id: u128,
        size_bytes: u64,
    ) {
        let mut st = self.inner.write().expect("shard 0 lock poisoned");
        if let Some(rec) = st.sys_shards.get_mut(&shard_id) {
            rec.manifest_chunk_id = manifest_chunk_id;
            rec.manifest_gen = rec.manifest_gen.saturating_add(1);
            rec.size_bytes = size_bytes;
        }
    }

    /// Owner-, lease-epoch-, and manifest-generation-guarded manifest pointer update.
    ///
    /// Returns `Ok(true)` if the shard exists, is not `"split"`, and
    /// `owner_node_id`, `host_lease_epoch`, and `manifest_gen` all match, updating
    /// the manifest pointer and bumping `manifest_gen`. Returns `Ok(false)` if the
    /// shard is absent, `"split"`, or fenced out by a different owner, lease epoch,
    /// or manifest generation.
    #[must_use = "check whether the fenced manifest CAS succeeded or failed"]
    pub fn update_shard_manifest_fenced(
        &self,
        shard_id: u64,
        expected_owner_node_id: u64,
        expected_lease_epoch: u64,
        expected_manifest_gen: u64,
        manifest_chunk_id: u128,
        size_bytes: u64,
    ) -> Result<bool, String> {
        if expected_lease_epoch == 0 {
            return Err(
                "update_shard_manifest_fenced rejected: expected_lease_epoch must be > 0"
                    .to_string(),
            );
        }
        let mut st = self.inner.write().expect("shard 0 lock poisoned");
        let Some(rec) = st.sys_shards.get_mut(&shard_id) else {
            return Ok(false);
        };
        if rec.state == "split"
            || rec.owner_node_id != expected_owner_node_id
            || rec.host_lease_epoch != expected_lease_epoch
            || rec.manifest_gen != expected_manifest_gen
        {
            return Ok(false);
        }
        rec.manifest_chunk_id = manifest_chunk_id;
        rec.manifest_gen = rec.manifest_gen.saturating_add(1);
        rec.size_bytes = size_bytes;
        Ok(true)
    }

    /// Update a shard's owning lane index.
    pub fn set_owner_lane(&self, shard_id: u64, owner_lane: u16) {
        let mut st = self.inner.write().expect("shard 0 lock poisoned");
        let next_route = st.latest_route_epoch.saturating_add(1);
        if let Some(rec) = st.sys_shards.get_mut(&shard_id) {
            if rec.owner_lane != owner_lane {
                rec.owner_lane = owner_lane;
                rec.route_epoch = next_route;
                st.latest_route_epoch = next_route;
                drop(st);
                self.route_gen.fetch_add(1, Ordering::Release);
            }
        }
    }

    /// CAS-guarded shard claim for failover and zombie writer fencing.
    pub fn claim_shard(
        &self,
        shard_id: u64,
        expected_epoch: u64,
        new_owner_id: u64,
        new_owner_addr: &str,
        new_epoch: u64,
    ) -> Result<ShardRecord, String> {
        if new_epoch <= expected_epoch {
            return Err(format!(
                "claim rejected: new_epoch {new_epoch} must be > expected_epoch {expected_epoch}"
            ));
        }
        let mut st = self.inner.write().expect("shard 0 lock poisoned");
        let next_route = st.latest_route_epoch.saturating_add(1);
        let rec = st
            .sys_shards
            .get_mut(&shard_id)
            .ok_or_else(|| format!("shard {shard_id} not found"))?;
        if rec.host_lease_epoch != expected_epoch {
            return Err(format!(
                "claim CAS failed: expected host_lease_epoch {expected_epoch}, found {}",
                rec.host_lease_epoch
            ));
        }
        rec.owner_node_id = new_owner_id;
        rec.owner_addr = new_owner_addr.to_string();
        rec.host_lease_epoch = new_epoch;
        rec.route_epoch = next_route;
        let out = rec.clone();
        st.latest_route_epoch = next_route;
        drop(st);
        self.route_gen.fetch_add(1, Ordering::Release);
        Ok(out)
    }

    /// Claim all active shards owned by `dead_node_id` in `Shard 0`.
    ///
    /// Strictly rejects `new_lease_epoch <= rec.host_lease_epoch` -- callers must
    /// mint a fresh cluster-wide fencing epoch via [`ClusterMetaStore::next_cluster_epoch`].
    pub fn claim_orphaned_shards(
        &self,
        dead_node_id: u64,
        new_owner_node_id: u64,
        new_owner_addr: &str,
        new_owner_lane: u16,
        new_lease_epoch: u64,
    ) -> Result<Vec<ShardRecord>, String> {
        if new_lease_epoch == 0 {
            return Err("claim_orphaned_shards rejected: new_lease_epoch must be > 0".to_string());
        }
        let mut st = self.inner.write().expect("shard 0 lock poisoned");
        // Validate all target shards before mutating any record.
        for rec in st.sys_shards.values() {
            if rec.state == "split" || rec.owner_node_id != dead_node_id {
                continue;
            }
            if new_lease_epoch <= rec.host_lease_epoch {
                return Err(format!(
                    "claim_orphaned_shards rejected for shard {}: new_lease_epoch {} must be > {}",
                    rec.shard_id, new_lease_epoch, rec.host_lease_epoch
                ));
            }
        }
        let mut claimed = Vec::new();
        let mut next_route = st.latest_route_epoch;

        for rec in st.sys_shards.values_mut() {
            if rec.state == "split" || rec.owner_node_id != dead_node_id {
                continue;
            }
            next_route = next_route.saturating_add(1);
            rec.owner_node_id = new_owner_node_id;
            rec.owner_addr = new_owner_addr.to_string();
            rec.owner_lane = new_owner_lane;
            rec.host_lease_epoch = new_lease_epoch;
            rec.route_epoch = next_route;
            claimed.push(rec.clone());
        }

        if !claimed.is_empty() {
            st.latest_route_epoch = next_route;
            drop(st);
            self.route_gen.fetch_add(1, Ordering::Release);
        }
        Ok(claimed)
    }

    /// Stage orphaned shard claims on a cloned `ShardZeroState`, persist `MZR2` and CAS
    /// the root pointer FIRST, and commit to in-memory `ShardZero` only on CAS win.
    ///
    /// Assigns `owner_lane = (shard_id as usize % lane_count.max(1)) as u16` for every
    /// claimed shard. On CAS failure or store error, in-memory state is left untouched.
    #[allow(clippy::too_many_arguments)]
    pub fn claim_orphaned_shards_durable(
        &self,
        dead_node_id: u64,
        new_owner_node_id: u64,
        new_owner_addr: &str,
        lane_count: usize,
        new_lease_epoch: u64,
        store: &dyn ClusterMetaStore,
    ) -> Result<Vec<ShardRecord>, String> {
        if new_lease_epoch == 0 {
            return Err(
                "claim_orphaned_shards_durable rejected: new_lease_epoch must be > 0".to_string(),
            );
        }
        let lc = lane_count.max(1);
        let _persist_guard = self
            .persist_mu
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let (expected, copy, next_gen, claimed) = {
            let st = self.inner.read().expect("shard 0 lock poisoned");
            // Validate all target shards before staging any mutation.
            for rec in st.sys_shards.values() {
                if rec.state == "split" || rec.owner_node_id != dead_node_id {
                    continue;
                }
                if new_lease_epoch <= rec.host_lease_epoch {
                    return Err(format!(
                        "claim_orphaned_shards_durable rejected for shard {}: new_lease_epoch {} must be > {}",
                        rec.shard_id, new_lease_epoch, rec.host_lease_epoch
                    ));
                }
            }
            let expected = st.last_persisted_ptr;
            let next_gen = st.snapshot_gen.saturating_add(1);
            let mut copy = st.clone();
            copy.snapshot_gen = next_gen;
            let mut next_route = copy.latest_route_epoch;
            let mut claimed = Vec::new();
            for rec in copy.sys_shards.values_mut() {
                if rec.state == "split" || rec.owner_node_id != dead_node_id {
                    continue;
                }
                next_route = next_route.saturating_add(1);
                rec.owner_node_id = new_owner_node_id;
                rec.owner_addr = new_owner_addr.to_string();
                rec.owner_lane = (rec.shard_id as usize % lc) as u16;
                rec.host_lease_epoch = new_lease_epoch;
                rec.route_epoch = next_route;
                claimed.push(rec.clone());
            }
            if claimed.is_empty() {
                return Ok(Vec::new());
            }
            copy.latest_route_epoch = next_route;
            (expected, copy, next_gen, claimed)
        };

        let (ptr, _manifest_chunk_id) = persist_state(
            &copy,
            self.snapshot_salt,
            next_gen,
            expected.as_ref().map(|a| a.as_slice()),
            store,
        )?;

        {
            let mut st = self.inner.write().expect("shard 0 lock poisoned");
            for rec in &claimed {
                st.sys_shards.insert(rec.shard_id, rec.clone());
            }
            st.latest_route_epoch = st.latest_route_epoch.max(copy.latest_route_epoch);
            st.snapshot_gen = st.snapshot_gen.max(next_gen);
            st.last_persisted_ptr = Some(ptr);
        }
        self.route_gen.fetch_add(1, Ordering::Release);
        Ok(claimed)
    }

    /// Atomically transition a parent shard into two child shards and record shared SST refs.
    pub fn apply_split(
        &self,
        parent_shard_id: u64,
        split_key: &[u8],
        mut left_shard: ShardRecord,
        mut right_shard: ShardRecord,
        shared_ssts: &[u128],
    ) -> Result<u64, String> {
        if left_shard.shard_id == right_shard.shard_id {
            return Err(format!(
                "apply_split rejected: left and right shard IDs must differ (both {})",
                left_shard.shard_id
            ));
        }
        let mut st = self.inner.write().expect("shard 0 lock poisoned");
        let parent = st
            .sys_shards
            .get(&parent_shard_id)
            .ok_or_else(|| format!("parent shard {parent_shard_id} not found"))?
            .clone();
        if parent.state == "split" {
            return Err(format!("parent shard {parent_shard_id} already split"));
        }
        if split_key <= parent.low_key.as_slice() {
            return Err(format!(
                "apply_split rejected: split_key must be > parent.low_key for shard {parent_shard_id}"
            ));
        }
        if !parent.high_key.is_empty() && split_key >= parent.high_key.as_slice() {
            return Err(format!(
                "apply_split rejected: split_key must be < parent.high_key for shard {parent_shard_id}"
            ));
        }
        let next_epoch = st.latest_route_epoch.saturating_add(1);
        st.latest_route_epoch = next_epoch;

        left_shard.low_key = parent.low_key.clone();
        left_shard.high_key = split_key.to_vec();
        left_shard.route_epoch = next_epoch;
        left_shard.state = "active".to_string();

        right_shard.low_key = split_key.to_vec();
        right_shard.high_key = parent.high_key.clone();
        right_shard.route_epoch = next_epoch;
        right_shard.state = "active".to_string();

        if let Some(p) = st.sys_shards.get_mut(&parent_shard_id) {
            p.state = "split".to_string();
            p.route_epoch = next_epoch;
        }
        st.sys_shards.insert(left_shard.shard_id, left_shard);
        st.sys_shards.insert(right_shard.shard_id, right_shard);
        st.dirty = true;
        st.dirty_gen = st.dirty_gen.wrapping_add(1);

        let ts = now_ms();
        for &cid in shared_ssts {
            let entry = st.sys_shared_sst_refs.entry(cid).or_insert(SharedSstRefRecord {
                chunk_id: cid,
                ref_count: 1,
                created_at_ms: ts,
            });
            entry.ref_count = entry.ref_count.saturating_add(1);
        }

        drop(st);
        self.route_gen.fetch_add(1, Ordering::Release);

        Ok(next_epoch)
    }

    /// Stage a split on a cloned `ShardZeroState`, persist `MZR2` and CAS the root
    /// pointer FIRST, and commit to in-memory `ShardZero` only on success.
    ///
    /// Returns `Ok(Ok(new_route_epoch))` on full commit, `Ok(Err(validation_err))`
    /// if the split failed local validation (no store write attempted), or
    /// `Err(persist_err)` if persisting `ShardZero` failed (in-memory state unchanged).
    pub fn apply_split_and_save(
        &self,
        parent_shard_id: u64,
        split_key: &[u8],
        mut left_shard: ShardRecord,
        mut right_shard: ShardRecord,
        shared_ssts: &[u128],
        store: &dyn ClusterMetaStore,
    ) -> Result<Result<u64, String>, String> {
        if split_key.is_empty() {
            return Ok(Err(
                "apply_split rejected: split_key must be non-empty".to_string(),
            ));
        }
        let _persist_guard = self
            .persist_mu
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let (expected, copy, next_gen, next_epoch, saved_dirty_gen, committed_left, committed_right) = {
            let st = self.inner.read().expect("shard 0 lock poisoned");
            let parent = match st.sys_shards.get(&parent_shard_id) {
                Some(p) => p.clone(),
                None => {
                    return Ok(Err(format!("parent shard {parent_shard_id} not found")));
                }
            };
            if parent.state == "split" {
                return Ok(Err(format!("parent shard {parent_shard_id} already split")));
            }
            if split_key <= parent.low_key.as_slice() {
                return Ok(Err(format!(
                    "apply_split rejected: split_key must be > parent.low_key for shard {parent_shard_id}"
                )));
            }
            if !parent.high_key.is_empty() && split_key >= parent.high_key.as_slice() {
                return Ok(Err(format!(
                    "apply_split rejected: split_key must be < parent.high_key for shard {parent_shard_id}"
                )));
            }
            let expected = st.last_persisted_ptr;
            let saved_dirty_gen = st.dirty_gen;
            let next_gen = st.snapshot_gen.saturating_add(1);
            let mut copy = st.clone();
            copy.snapshot_gen = next_gen;
            let next_epoch = copy.latest_route_epoch.saturating_add(1);
            copy.latest_route_epoch = next_epoch;

            left_shard.low_key = parent.low_key.clone();
            left_shard.high_key = split_key.to_vec();
            left_shard.route_epoch = next_epoch;
            left_shard.state = "active".to_string();

            right_shard.low_key = split_key.to_vec();
            right_shard.high_key = parent.high_key.clone();
            right_shard.route_epoch = next_epoch;
            right_shard.state = "active".to_string();

            if let Some(p) = copy.sys_shards.get_mut(&parent_shard_id) {
                p.state = "split".to_string();
                p.route_epoch = next_epoch;
            }
            copy.sys_shards
                .insert(left_shard.shard_id, left_shard.clone());
            copy.sys_shards
                .insert(right_shard.shard_id, right_shard.clone());
            let ts = now_ms();
            for &cid in shared_ssts {
                let entry = copy.sys_shared_sst_refs.entry(cid).or_insert(SharedSstRefRecord {
                    chunk_id: cid,
                    ref_count: 1,
                    created_at_ms: ts,
                });
                entry.ref_count = entry.ref_count.saturating_add(1);
            }
            copy.dirty = false;
            (
                expected,
                copy,
                next_gen,
                next_epoch,
                saved_dirty_gen,
                left_shard,
                right_shard,
            )
        };
        let (ptr, _manifest_chunk_id) = persist_state(
            &copy,
            self.snapshot_salt,
            next_gen,
            expected.as_ref().map(|a| a.as_slice()),
            store,
        )?;
        {
            let mut st = self.inner.write().expect("shard 0 lock poisoned");
            // Patch only split-owned fields so concurrent mutations made while
            // persist_state I/O was in flight are never reverted.
            if let Some(p) = st.sys_shards.get_mut(&parent_shard_id) {
                p.state = "split".to_string();
                p.route_epoch = p.route_epoch.max(next_epoch);
            }
            st.sys_shards
                .insert(committed_left.shard_id, committed_left);
            st.sys_shards
                .insert(committed_right.shard_id, committed_right);
            let ts = now_ms();
            for &cid in shared_ssts {
                let entry = st.sys_shared_sst_refs.entry(cid).or_insert(SharedSstRefRecord {
                    chunk_id: cid,
                    ref_count: 1,
                    created_at_ms: ts,
                });
                entry.ref_count = entry.ref_count.saturating_add(1);
            }
            st.latest_route_epoch = st.latest_route_epoch.max(next_epoch);
            st.snapshot_gen = st.snapshot_gen.max(next_gen);
            st.last_persisted_ptr = Some(ptr);
            if st.dirty_gen == saved_dirty_gen {
                st.dirty = false;
            }
        }
        self.route_gen.fetch_add(1, Ordering::Release);
        Ok(Ok(next_epoch))
    }

    /// Update a shared SST chunk reference count (`2 -> 1 -> 0`).
    /// Removes the record and returns `0` when the refcount reaches zero.
    pub fn update_shared_ref(&self, chunk_id: u128, delta: i64) -> u64 {
        let mut st = self.inner.write().expect("shard 0 lock poisoned");
        let ts = now_ms();
        let entry = st.sys_shared_sst_refs.entry(chunk_id).or_insert(SharedSstRefRecord {
            chunk_id,
            ref_count: 0,
            created_at_ms: ts,
        });
        let updated = if delta >= 0 {
            entry.ref_count.saturating_add(delta as u64)
        } else {
            entry.ref_count.saturating_sub(delta.unsigned_abs())
        };
        if updated == 0 {
            st.sys_shared_sst_refs.remove(&chunk_id);
        } else {
            entry.ref_count = updated;
        }
        updated
    }

    /// Return the current reference count of a shared SST chunk.
    pub fn shared_ref_count(&self, chunk_id: u128) -> u64 {
        self.inner
            .read()
            .expect("shard 0 lock poisoned")
            .sys_shared_sst_refs
            .get(&chunk_id)
            .map(|r| r.ref_count)
            .unwrap_or(0)
    }

    /// Return all recorded DDL history entries.
    pub fn ddl_history(&self) -> Vec<DdlHistoryRecord> {
        self.inner
            .read()
            .expect("shard 0 lock poisoned")
            .sys_ddl_history
            .clone()
    }

    /// Return all registered table groups.
    pub fn table_groups(&self) -> Vec<TableGroupRecord> {
        self.inner
            .read()
            .expect("shard 0 lock poisoned")
            .sys_table_groups
            .values()
            .cloned()
            .collect()
    }

    /// Return all registered table groups formatted for wire `syncRoutes` responses.
    pub fn table_groups_info(&self) -> Vec<TableGroupInfo> {
        self.inner
            .read()
            .expect("shard 0 lock poisoned")
            .sys_table_groups
            .values()
            .map(|g| TableGroupInfo {
                group_id: g.group_id,
                group_name: g.group_name.clone(),
                shard_strategy: g.shard_strategy.clone(),
                schema_version: g.schema_version,
                ddl_sql: g.ddl_sql.clone(),
            })
            .collect()
    }

    /// Return a `ShardZeroLogManifestStore` view backed by this `Shard 0`.
    pub fn log_manifest_store(&self) -> ShardZeroLogManifestStore {
        ShardZeroLogManifestStore {
            shard_zero: self.clone(),
        }
    }
}

/// Stores user shard `LogManifest` pointers inside `Shard 0` (never in `cnode` Raft).
#[derive(Clone)]
pub struct ShardZeroLogManifestStore {
    shard_zero: ShardZero,
}

impl ShardZeroLogManifestStore {
    pub fn put(&self, shard_id: u64, chunk_id: u128, generation: u64) {
        let mut st = self.shard_zero.inner.write().expect("shard 0 lock poisoned");
        st.log_manifests.insert(
            shard_id,
            LogManifestPointer {
                shard_id,
                chunk_id,
                generation,
                updated_at_ms: now_ms(),
            },
        );
        if let Some(rec) = st.sys_shards.get_mut(&shard_id) {
            rec.log_manifest_chunk_id = chunk_id;
        }
    }

    /// Persist the updated log manifest pointer in a durable binary `Shard 0` snapshot first,
    /// committing the in-memory update only after the `MZR2` root-pointer CAS succeeds.
    #[must_use = "handle durable log manifest commit errors"]
    pub fn put_durable(
        &self,
        shard_id: u64,
        chunk_id: u128,
        generation: u64,
        store: &dyn ClusterMetaStore,
    ) -> Result<u128, String> {
        let updated_at_ms = now_ms();
        let _persist_guard = self
            .shard_zero
            .persist_mu
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let (expected, copy, next_gen) = {
            let st = self.shard_zero.inner.read().expect("shard 0 lock poisoned");
            let expected = st.last_persisted_ptr;
            let next_gen = st.snapshot_gen.saturating_add(1);
            let mut copy = st.clone();
            copy.snapshot_gen = next_gen;
            copy.log_manifests.insert(
                shard_id,
                LogManifestPointer {
                    shard_id,
                    chunk_id,
                    generation,
                    updated_at_ms,
                },
            );
            if let Some(rec) = copy.sys_shards.get_mut(&shard_id) {
                rec.log_manifest_chunk_id = chunk_id;
            }
            (expected, copy, next_gen)
        };
        let (ptr, manifest_chunk_id) = persist_state(
            &copy,
            self.shard_zero.snapshot_salt,
            next_gen,
            expected.as_ref().map(|a| a.as_slice()),
            store,
        )?;
        {
            let mut st = self.shard_zero.inner.write().expect("shard 0 lock poisoned");
            st.snapshot_gen = st.snapshot_gen.max(next_gen);
            st.last_persisted_ptr = Some(ptr);
            st.log_manifests.insert(
                shard_id,
                LogManifestPointer {
                    shard_id,
                    chunk_id,
                    generation,
                    updated_at_ms,
                },
            );
            if let Some(rec) = st.sys_shards.get_mut(&shard_id) {
                rec.log_manifest_chunk_id = chunk_id;
            }
        }
        Ok(manifest_chunk_id)
    }

    pub fn get(&self, shard_id: u64) -> Option<LogManifestPointer> {
        let st = self.shard_zero.inner.read().expect("shard 0 lock poisoned");
        st.log_manifests.get(&shard_id).cloned()
    }

    pub fn remove(&self, shard_id: u64) -> Option<LogManifestPointer> {
        let mut st = self.shard_zero.inner.write().expect("shard 0 lock poisoned");
        if let Some(rec) = st.sys_shards.get_mut(&shard_id) {
            rec.log_manifest_chunk_id = 0;
        }
        st.log_manifests.remove(&shard_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::InMemoryClusterStore;

    enum CasFaultMode {
        CommitThenErr,
        FailWithoutCommit,
        CommitThenErrAndFailReread,
    }

    struct FaultyCasStore {
        inner: InMemoryClusterStore,
        mode: CasFaultMode,
        written: Mutex<Vec<u128>>,
        deleted: Mutex<Vec<u128>>,
    }

    impl FaultyCasStore {
        fn new(mode: CasFaultMode) -> Self {
            Self {
                inner: InMemoryClusterStore::new(),
                mode,
                written: Mutex::new(Vec::new()),
                deleted: Mutex::new(Vec::new()),
            }
        }
    }

    impl ClusterMetaStore for FaultyCasStore {
        fn acquire_or_renew_lease(
            &self,
            node_id: u64,
            addr: &str,
            ttl_ms: u64,
            now_ms: u64,
        ) -> Result<u64, String> {
            self.inner
                .acquire_or_renew_lease(node_id, addr, ttl_ms, now_ms)
        }
        fn release_lease(&self, node_id: u64, epoch: u64) -> Result<(), String> {
            self.inner.release_lease(node_id, epoch)
        }
        fn get_lease(
            &self,
            node_id: u64,
            now_ms: u64,
        ) -> Result<Option<(String, u64, u64)>, String> {
            self.inner.get_lease(node_id, now_ms)
        }
        fn list_leases(&self, now_ms: u64) -> Result<Vec<(u64, String, u64, u64)>, String> {
            self.inner.list_leases(now_ms)
        }
        fn get_chunk(&self, chunk_id: u128) -> Result<Option<Vec<u8>>, String> {
            self.inner.get_chunk(chunk_id)
        }
        fn get_range(&self, chunk_id: u128, offset: u64, len: u32) -> Result<Vec<u8>, String> {
            self.inner.get_range(chunk_id, offset, len)
        }
        fn put_chunk(&self, chunk_id: u128, data: Vec<u8>) -> Result<(), String> {
            self.written.lock().unwrap().push(chunk_id);
            self.inner.put_chunk(chunk_id, data)
        }
        fn append_chunk(&self, chunk_id: u128, offset: u64, bytes: &[u8]) -> Result<u64, String> {
            self.inner.append_chunk(chunk_id, offset, bytes)
        }
        fn seal_chunk(&self, chunk_id: u128, epoch: u64) -> Result<u64, String> {
            self.inner.seal_chunk(chunk_id, epoch)
        }
        fn delete_chunk(&self, chunk_id: u128) -> Result<(), String> {
            self.deleted.lock().unwrap().push(chunk_id);
            self.inner.delete_chunk(chunk_id)
        }
        fn get_root_meta_pointer(&self) -> Result<Option<Vec<u8>>, String> {
            if matches!(self.mode, CasFaultMode::CommitThenErrAndFailReread) {
                return Err("reread unavailable".to_string());
            }
            self.inner.get_root_meta_pointer()
        }
        fn cas_root_meta_pointer(
            &self,
            expected: Option<&[u8]>,
            new_val: &[u8],
        ) -> Result<bool, String> {
            match self.mode {
                CasFaultMode::CommitThenErr | CasFaultMode::CommitThenErrAndFailReread => {
                    let _ = self.inner.cas_root_meta_pointer(expected, new_val)?;
                    Err("ambiguous cas timeout".to_string())
                }
                CasFaultMode::FailWithoutCommit => Err("ambiguous cas timeout".to_string()),
            }
        }
        fn acquire_or_renew_shard0_lease(
            &self,
            owner_node_id: u64,
            owner_addr: &str,
            ttl_ms: u64,
            now_ms: u64,
        ) -> Result<u64, String> {
            self.inner
                .acquire_or_renew_shard0_lease(owner_node_id, owner_addr, ttl_ms, now_ms)
        }
        fn release_shard0_lease(&self, epoch: u64) -> Result<(), String> {
            self.inner.release_shard0_lease(epoch)
        }
        fn get_shard0_lease(&self, now_ms: u64) -> Result<Option<(String, u64, u64)>, String> {
            self.inner.get_shard0_lease(now_ms)
        }
        fn next_cluster_epoch(&self) -> Result<u64, String> {
            self.inner.next_cluster_epoch()
        }
    }

    #[test]
    fn ambiguous_cas_preserves_chunks_when_committed() {
        let store = FaultyCasStore::new(CasFaultMode::CommitThenErr);
        let state = ShardZeroState::default();
        let err = persist_state(&state, 42, 1, None, &store).expect_err("expected cas err");
        assert!(err.contains("ambiguous cas timeout"));
        assert!(
            store.deleted.lock().unwrap().is_empty(),
            "no chunks must be deleted when CAS actually committed"
        );

        let raw_ptr = store
            .inner
            .get_root_meta_pointer()
            .expect("get ptr")
            .expect("ptr committed");
        let ptr = RootMetaPointer::decode(&raw_ptr).expect("decode ptr");
        assert!(
            store
                .inner
                .get_chunk(ptr.manifest_chunk_id)
                .unwrap()
                .is_some(),
            "committed manifest chunk must NOT be deleted on ambiguous CAS error"
        );
        assert!(
            store
                .inner
                .get_chunk(ptr.log_manifest_chunk_id)
                .unwrap()
                .is_some(),
            "committed log manifest chunk must NOT be deleted on ambiguous CAS error"
        );
    }

    #[test]
    fn ambiguous_cas_preserves_chunks_when_reread_fails() {
        let store = FaultyCasStore::new(CasFaultMode::CommitThenErrAndFailReread);
        let state = ShardZeroState::default();
        let err = persist_state(&state, 43, 1, None, &store).expect_err("expected cas err");
        assert!(err.contains("ambiguous cas timeout"));
        assert!(
            !store.written.lock().unwrap().is_empty(),
            "expected chunks to have been written"
        );
        assert!(
            store.deleted.lock().unwrap().is_empty(),
            "written chunks must NOT be deleted when CAS re-read fails"
        );
    }

    #[test]
    fn ambiguous_cas_cleans_up_when_confirmed_uncommitted() {
        let store = FaultyCasStore::new(CasFaultMode::FailWithoutCommit);
        let state = ShardZeroState::default();
        let err = persist_state(&state, 44, 1, None, &store).expect_err("expected cas err");
        assert!(err.contains("ambiguous cas timeout"));

        let written = store.written.lock().unwrap().clone();
        assert!(!written.is_empty(), "expected chunks to have been written");
        for cid in written {
            assert!(
                store.inner.get_chunk(cid).unwrap().is_none(),
                "uncommitted chunk {cid:#x} should be cleaned up when pointer did not commit"
            );
        }
    }
}
