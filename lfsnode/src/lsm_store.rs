//! LSM-backed shard metadata store integrating `morze_lsm::LsmEngine` with
//! `lfsnode`'s [`ShardStore`] and [`CoordClient`].
//!
//! Key schema:
//! - Inode record: `0x01 | inode_id (8B BE)` -> JSON-encoded [`Inode`]
//! - Directory entry: `0x02 | parent_inode_id (8B BE) | name (UTF-8)` -> JSON-encoded [`DirEntry`]
//!
//! WAL and SSTable protection specs (`wal_protection`, `sst_protection`) are
//! independently configurable per [`LsmStoreConfig`], supporting both
//! replication (`rep:<n>:<w>`) and erasure coding (`ec:<k>:<m>:<stripe_unit>`).

use std::collections::BTreeSet;

use cnode::{ChunkId, CnodeCommand, KvCompare, KvOp, PoolId, ProtectionSpec};
use crc32fast::Hasher as Crc32Hasher;
use morze_lsm::{
    BlockCache, CompactionJob, LsmConfig, LsmEngine, LsmGet, LsmManifest, LsmScan, SstMeta,
};
use serde::{Deserialize, Serialize};

use crate::model::{DirEntry, FsError, Inode};
use crate::shard_table::{self, FsShardId, InodeId};
use crate::traits::{CoordClient, CoordError, ShardStore, StoreError};

/// Magic bytes identifying a framed LSM memtable WAL record (`MLWL`).
pub const WAL_MAGIC: [u8; 4] = *b"MLWL";

/// WAL record kind for a live key/value write.
pub const WAL_KIND_PUT: u8 = 1;

/// WAL record kind for a tombstone delete.
pub const WAL_KIND_DELETE: u8 = 2;

/// Header size of one `MLWL` record: `magic(4) + kind(1) + key_len(4) + val_len(4)`.
const WAL_RECORD_HEADER_SIZE: usize = 13;

/// Trailer size of one `MLWL` record: `crc32(4)`.
const WAL_RECORD_TRAILER_SIZE: usize = 4;

/// Maximum exclusive shard ID that fits in the top 24 bits of a 64-bit chunk ID.
pub const SHARD_ID_LIMIT: u64 = 1u64 << 24;

/// 40-bit per-shard chunk ID window mask.
pub const SST_ID_WINDOW_MASK: u64 = (1u64 << 40) - 1;

/// Upper-half base offset inside a shard's 40-bit window reserved for SSTable chunks.
pub const SST_ID_BASE_OFFSET: u64 = 0x0080_0000_0000u64;

/// Maximum number of SSTable IDs allowed inside one shard's reserved SST window (`2^39`).
pub const SST_ID_WINDOW_LIMIT: u64 = 1u64 << 39;

/// Base offset inside a shard's 40-bit window reserved for LSM memtable WAL chunks.
pub const WAL_ID_BASE_OFFSET: u64 = 0x0040_0000_0000u64;

/// Maximum number of rotated LSM WAL chunk IDs inside one shard's reserved window (`2^38`).
pub const WAL_ID_WINDOW_LIMIT: u64 = 1u64 << 38;

/// Key prefix byte for [`Inode`] records (`0x01 | inode_id (8B BE)`).
pub const KEY_PREFIX_INODE: u8 = 0x01;

/// Key prefix byte for [`DirEntry`] records (`0x02 | parent_inode_id (8B BE) | name`).
pub const KEY_PREFIX_DIRENT: u8 = 0x02;

/// Default MemTable entry count threshold that triggers an L0 SSTable flush.
pub const DEFAULT_MEMTABLE_FLUSH_THRESHOLD: usize = 256;

/// Default L0 SSTable count that triggers automatic L0 -> L1 compaction.
pub const DEFAULT_L0_COMPACTION_TRIGGER: usize = 8;

/// Default target maximum byte size for compacted output SSTables (4 MiB).
pub const DEFAULT_TARGET_SST_BYTES: u64 = 4 * 1024 * 1024;

/// Guardrail against runaway sans-IO fetch loops on corrupted metadata.
const DEFAULT_MAX_FETCH_STEPS: usize = 100_000;

/// Default `ProtectionSpec` for WAL and SSTable chunks (`rep:3:2`).
pub const DEFAULT_PROTECTION: ProtectionSpec = ProtectionSpec::Replicate { n: 3, w: 2 };

/// `cnode` KV key storing the binary-encoded [`LsmManifest`] (`MZMF`) for `shard_id`.
pub fn lsm_manifest_key(shard_id: FsShardId) -> String {
    format!("fs/lsm_manifests/{shard_id}")
}

/// Legacy `cnode` KV key storing the binary-encoded [`LsmManifest`] for `shard_id`.
pub fn legacy_lsm_manifest_key(shard_id: FsShardId) -> String {
    format!("fs/shards/{shard_id}/lsm_manifest")
}

/// `cnode` KV key tracking the active LSM memtable WAL chunk for `shard_id`.
pub fn lsm_wal_key(shard_id: FsShardId) -> String {
    format!("fs/lsm_wal/{shard_id}")
}

/// Legacy `cnode` KV key tracking the active LSM memtable WAL chunk for `shard_id`.
pub fn legacy_lsm_wal_key(shard_id: FsShardId) -> String {
    format!("fs/shards/{shard_id}/lsm_wal")
}

/// Metadata persisted in `cnode` KV at [`lsm_wal_key`] identifying the active WAL chunk.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LsmWalState {
    /// Active chunk ID holding framed `MLWL` records for the unflushed memtable.
    pub chunk_id: ChunkId,
    /// Monotonic rotation sequence number inside the shard's WAL ID window.
    pub seq: u64,
}

/// Decoded `MLWL` WAL record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LsmWalRecord {
    Put { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
}

fn wal_crc32(data: &[u8]) -> u32 {
    let mut hasher = Crc32Hasher::new();
    hasher.update(data);
    hasher.finalize()
}

/// Encode one framed `MLWL` record:
/// `[magic: 4B b"MLWL"][kind: 1B][key_len: u32 LE][val_len: u32 LE][key][val][crc32: u32 LE]`.
pub fn encode_wal_record(kind: u8, key: &[u8], val: &[u8]) -> Vec<u8> {
    let mut out =
        Vec::with_capacity(WAL_RECORD_HEADER_SIZE + key.len() + val.len() + WAL_RECORD_TRAILER_SIZE);
    out.extend_from_slice(&WAL_MAGIC);
    out.push(kind);
    out.extend_from_slice(&(key.len() as u32).to_le_bytes());
    out.extend_from_slice(&(val.len() as u32).to_le_bytes());
    out.extend_from_slice(key);
    out.extend_from_slice(val);
    let crc = wal_crc32(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    out
}

/// Decode all valid `MLWL` records from `bytes`.
///
/// A partial trailing record (torn tail at EOF) is ignored and returned as truncated bytes
/// discarded. A corrupt magic/kind or CRC mismatch followed by additional bytes (i.e. a
/// corrupt middle record) returns `Err(FsError::Corrupt(...))`.
pub fn decode_wal_records(bytes: &[u8]) -> Result<Vec<LsmWalRecord>, FsError> {
    let mut records = Vec::new();
    let mut offset = 0usize;

    while offset < bytes.len() {
        let remaining = bytes.len() - offset;
        if remaining < WAL_RECORD_HEADER_SIZE + WAL_RECORD_TRAILER_SIZE {
            // Torn tail: not enough bytes for a full minimal frame.
            if remaining >= 4 && bytes[offset..offset + 4] != WAL_MAGIC {
                return Err(FsError::Corrupt(format!(
                    "corrupt lsm wal magic at offset {offset}"
                )));
            }
            break;
        }
        if bytes[offset..offset + 4] != WAL_MAGIC {
            return Err(FsError::Corrupt(format!(
                "corrupt lsm wal magic at offset {offset}"
            )));
        }
        let kind = bytes[offset + 4];
        let key_len = u32::from_le_bytes([
            bytes[offset + 5],
            bytes[offset + 6],
            bytes[offset + 7],
            bytes[offset + 8],
        ]) as usize;
        let val_len = u32::from_le_bytes([
            bytes[offset + 9],
            bytes[offset + 10],
            bytes[offset + 11],
            bytes[offset + 12],
        ]) as usize;
        let Some(frame_len) = WAL_RECORD_HEADER_SIZE
            .checked_add(key_len)
            .and_then(|n| n.checked_add(val_len))
            .and_then(|n| n.checked_add(WAL_RECORD_TRAILER_SIZE))
        else {
            return Err(FsError::Corrupt(format!(
                "lsm wal record length overflow at offset {offset}"
            )));
        };
        if remaining < frame_len {
            // Partial frame at the very end of the WAL chunk: ignore torn tail.
            break;
        }
        let frame_end = offset + frame_len;
        let crc_off = frame_end - WAL_RECORD_TRAILER_SIZE;
        let stored_crc = u32::from_le_bytes([
            bytes[crc_off],
            bytes[crc_off + 1],
            bytes[crc_off + 2],
            bytes[crc_off + 3],
        ]);
        let actual_crc = wal_crc32(&bytes[offset..crc_off]);
        if stored_crc != actual_crc {
            if frame_end < bytes.len() {
                return Err(FsError::Corrupt(format!(
                    "corrupt middle lsm wal record at offset {offset}: crc mismatch"
                )));
            }
            // Corrupt trailing frame (torn write at tail): stop replaying.
            break;
        }
        let key_start = offset + WAL_RECORD_HEADER_SIZE;
        let val_start = key_start + key_len;
        let key = bytes[key_start..val_start].to_vec();
        match kind {
            WAL_KIND_PUT => {
                let value = bytes[val_start..crc_off].to_vec();
                records.push(LsmWalRecord::Put { key, value });
            }
            WAL_KIND_DELETE => {
                if val_len != 0 {
                    return Err(FsError::Corrupt(format!(
                        "lsm wal delete record has non-zero val_len at offset {offset}"
                    )));
                }
                records.push(LsmWalRecord::Delete { key });
            }
            other => {
                return Err(FsError::Corrupt(format!(
                    "unknown lsm wal record kind {other} at offset {offset}"
                )));
            }
        }
        offset = frame_end;
    }

    Ok(records)
}

/// Load a shard's active [`LsmWalState`] from `cnode` KV (or `None` if unset).
/// Falls back to [`legacy_lsm_wal_key`] if the primary key is absent.
pub fn load_lsm_wal_state(
    coord: &dyn CoordClient,
    shard_id: FsShardId,
) -> Result<Option<LsmWalState>, FsError> {
    let key = lsm_wal_key(shard_id);
    let entry = match coord.kv_get(&key)? {
        Some(e) => e,
        None => {
            let legacy = legacy_lsm_wal_key(shard_id);
            let Some(e) = coord.kv_get(&legacy)? else {
                return Ok(None);
            };
            e
        }
    };
    crate::disk_codec::decode_lsm_wal_state_packed(&entry.value)
        .map(Some)
        .map_err(|e| FsError::Corrupt(format!("invalid lsm wal state for shard {shard_id}: {e}")))
}

/// Atomically CAS a shard's active [`LsmWalState`] under the shard's `lease_epoch`.
pub fn cas_lsm_wal_state(
    coord: &dyn CoordClient,
    shard_id: FsShardId,
    expected_epoch: u64,
    state: &LsmWalState,
) -> Result<(), FsError> {
    let lkey = shard_table::lease_key(shard_id);
    let wkey = lsm_wal_key(shard_id);
    let value = crate::disk_codec::encode_lsm_wal_state_packed(state)
        .map_err(|e| FsError::Corrupt(format!("encode lsm wal state: {e}")))?;
    let cmd = CnodeCommand::KvTxn {
        compares: vec![KvCompare::LeaseEpochEq {
            lease_key: lkey.clone(),
            epoch: expected_epoch,
        }],
        ops: vec![KvOp::Put {
            key: wkey,
            value,
            lease_key: Some(lkey),
        }],
    };
    coord.propose(cmd).map(|_| ()).map_err(|e| {
        let msg = e.to_string();
        if is_stale_lease_msg(&msg) {
            FsError::StaleLease(msg)
        } else {
            FsError::Coord(e)
        }
    })
}

/// Encode an inode lookup key: `0x01 | inode_id (8B BE)`.
pub fn inode_key(inode_id: InodeId) -> Vec<u8> {
    let mut key = Vec::with_capacity(9);
    key.push(KEY_PREFIX_INODE);
    key.extend_from_slice(&inode_id.to_be_bytes());
    key
}

/// Decode an inode key produced by [`inode_key`].
pub fn decode_inode_key(key: &[u8]) -> Option<InodeId> {
    if key.len() != 9 || key[0] != KEY_PREFIX_INODE {
        return None;
    }
    let mut buf = [0u8; 8];
    buf.copy_from_slice(&key[1..9]);
    Some(u64::from_be_bytes(buf))
}

/// Encode the scan prefix covering all directory entries under `parent_inode_id`.
pub fn dirent_prefix(parent_inode_id: InodeId) -> Vec<u8> {
    let mut prefix = Vec::with_capacity(9);
    prefix.push(KEY_PREFIX_DIRENT);
    prefix.extend_from_slice(&parent_inode_id.to_be_bytes());
    prefix
}

/// Encode a directory entry key: `0x02 | parent_inode_id (8B BE) | name`.
pub fn dirent_key(parent_inode_id: InodeId, name: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(9 + name.len());
    key.push(KEY_PREFIX_DIRENT);
    key.extend_from_slice(&parent_inode_id.to_be_bytes());
    key.extend_from_slice(name.as_bytes());
    key
}

/// Decode a directory entry key produced by [`dirent_key`].
pub fn decode_dirent_key(key: &[u8]) -> Option<(InodeId, &str)> {
    if key.len() < 9 || key[0] != KEY_PREFIX_DIRENT {
        return None;
    }
    let mut buf = [0u8; 8];
    buf.copy_from_slice(&key[1..9]);
    let parent = u64::from_be_bytes(buf);
    let name = std::str::from_utf8(&key[9..]).ok()?;
    Some((parent, name))
}

/// Parse a protection specification string such as `rep:3:2`, `ec:5:2:4096`,
/// `ulrc:24:3:3`, or `ulrc:24:3:3:4096`.
pub fn parse_protection_spec(spec: &str) -> Result<ProtectionSpec, FsError> {
    let parts: Vec<&str> = spec.split(':').collect();
    let parsed = match parts.as_slice() {
        ["rep", n, w] => {
            let n = n
                .parse::<u8>()
                .map_err(|_| FsError::InvalidState(format!("invalid rep n in {spec:?}")))?;
            let w = w
                .parse::<u8>()
                .map_err(|_| FsError::InvalidState(format!("invalid rep w in {spec:?}")))?;
            ProtectionSpec::Replicate { n, w }
        }
        ["ec", k, m, stripe_unit] => {
            let k = k
                .parse::<u8>()
                .map_err(|_| FsError::InvalidState(format!("invalid ec k in {spec:?}")))?;
            let m = m
                .parse::<u8>()
                .map_err(|_| FsError::InvalidState(format!("invalid ec m in {spec:?}")))?;
            let stripe_unit = stripe_unit.parse::<u32>().map_err(|_| {
                FsError::InvalidState(format!("invalid ec stripe_unit in {spec:?}"))
            })?;
            ProtectionSpec::Ec { k, m, stripe_unit }
        }
        ["ulrc", k, l, g] => {
            let k = k
                .parse::<u8>()
                .map_err(|_| FsError::InvalidState(format!("invalid ulrc k in {spec:?}")))?;
            let l = l
                .parse::<u8>()
                .map_err(|_| FsError::InvalidState(format!("invalid ulrc l in {spec:?}")))?;
            let g = g
                .parse::<u8>()
                .map_err(|_| FsError::InvalidState(format!("invalid ulrc g in {spec:?}")))?;
            ProtectionSpec::UniformLrc {
                k,
                l,
                g,
                stripe_unit: 4096,
            }
        }
        ["ulrc", k, l, g, stripe_unit] => {
            let k = k
                .parse::<u8>()
                .map_err(|_| FsError::InvalidState(format!("invalid ulrc k in {spec:?}")))?;
            let l = l
                .parse::<u8>()
                .map_err(|_| FsError::InvalidState(format!("invalid ulrc l in {spec:?}")))?;
            let g = g
                .parse::<u8>()
                .map_err(|_| FsError::InvalidState(format!("invalid ulrc g in {spec:?}")))?;
            let stripe_unit = stripe_unit.parse::<u32>().map_err(|_| {
                FsError::InvalidState(format!("invalid ulrc stripe_unit in {spec:?}"))
            })?;
            ProtectionSpec::UniformLrc {
                k,
                l,
                g,
                stripe_unit,
            }
        }
        _ => {
            return Err(FsError::InvalidState(format!(
                "invalid protection spec {spec:?}: expected rep:<n>:<w>, ec:<k>:<m>:<stripe_unit>, or ulrc:<k>:<l>:<g>[:<stripe_unit>]"
            )));
        }
    };
    parsed.validate()?;
    Ok(parsed)
}

/// Format a [`ProtectionSpec`] into canonical `rep:<n>:<w>`, `ec:<k>:<m>:<stripe_unit>`,
/// or `ulrc:<k>:<l>:<g>:<stripe_unit>` form.
pub fn format_protection_spec(spec: &ProtectionSpec) -> String {
    match *spec {
        ProtectionSpec::Replicate { n, w } => format!("rep:{n}:{w}"),
        ProtectionSpec::Ec { k, m, stripe_unit } => format!("ec:{k}:{m}:{stripe_unit}"),
        ProtectionSpec::UniformLrc {
            k,
            l,
            g,
            stripe_unit,
        } => format!("ulrc:{k}:{l}:{g}:{stripe_unit}"),
    }
}

/// Encode an [`LsmManifest`] into its compact `MZMF` binary frame with CRC32 trailer.
pub fn encode_lsm_manifest(manifest: &LsmManifest) -> Vec<u8> {
    manifest.encode()
}

/// Decode and CRC32-verify an [`LsmManifest`] binary frame.
pub fn decode_lsm_manifest(bytes: &[u8]) -> Result<LsmManifest, FsError> {
    LsmManifest::decode(bytes).map_err(|e| FsError::Corrupt(format!("invalid lsm manifest: {e}")))
}

/// Load a shard's [`LsmManifest`] from `cnode` KV (or `None` if unset).
/// Falls back to [`legacy_lsm_manifest_key`] if the primary key is absent.
pub fn load_lsm_manifest(
    coord: &dyn CoordClient,
    shard_id: FsShardId,
) -> Result<Option<LsmManifest>, FsError> {
    Ok(load_lsm_manifest_with_version(coord, shard_id)?.map(|(m, _)| m))
}

/// Load a shard's [`LsmManifest`] and KV version for the primary key.
/// When falling back to [`legacy_lsm_manifest_key`], returns version `0` so the
/// next CAS write creates the new primary key cleanly without version mismatch.
fn load_lsm_manifest_with_version(
    coord: &dyn CoordClient,
    shard_id: FsShardId,
) -> Result<Option<(LsmManifest, u64)>, FsError> {
    let key = lsm_manifest_key(shard_id);
    if let Some(entry) = coord.kv_get(&key)? {
        return decode_lsm_manifest(&entry.value).map(|m| Some((m, entry.version)));
    }
    let legacy = legacy_lsm_manifest_key(shard_id);
    if let Some(entry) = coord.kv_get(&legacy)? {
        return decode_lsm_manifest(&entry.value).map(|m| Some((m, 0)));
    }
    Ok(None)
}

/// Atomically CAS a shard's [`LsmManifest`] under the shard's `lease_epoch`.
pub fn cas_lsm_manifest(
    coord: &dyn CoordClient,
    shard_id: FsShardId,
    expected_epoch: u64,
    expected_version: u64,
    manifest: &LsmManifest,
) -> Result<(), FsError> {
    let lkey = shard_table::lease_key(shard_id);
    let mkey = lsm_manifest_key(shard_id);
    let value = encode_lsm_manifest(manifest);
    let version_cmp = if expected_version == 0 {
        KvCompare::NotExists(mkey.clone())
    } else {
        KvCompare::VersionEq {
            key: mkey.clone(),
            version: expected_version,
        }
    };
    let cmd = CnodeCommand::KvTxn {
        compares: vec![
            KvCompare::LeaseEpochEq {
                lease_key: lkey.clone(),
                epoch: expected_epoch,
            },
            version_cmp,
        ],
        ops: vec![KvOp::Put {
            key: mkey,
            value,
            lease_key: Some(lkey),
        }],
    };
    coord.propose(cmd).map(|_| ()).map_err(|e| {
        let msg = e.to_string();
        if is_stale_lease_msg(&msg) {
            FsError::StaleLease(msg)
        } else {
            FsError::Coord(e)
        }
    })
}

fn is_stale_lease_msg(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("kv transaction failed")
        || lower.contains("txnfailed")
        || lower.contains("epoch mismatch")
        || lower.contains("lease")
}

/// Return `true` only when a manifest CAS failure is an explicit rejection
/// (`StaleLease` / `TxnFailed`), never on ambiguous transport or timeout errors.
fn is_explicit_cas_rejection(err: &FsError) -> bool {
    match err {
        FsError::StaleLease(_) => true,
        FsError::Coord(CoordError::Map(e)) => is_stale_lease_msg(&e.to_string()),
        _ => false,
    }
}

/// Configuration for [`LsmMetadataStore`].
#[derive(Debug, Clone)]
pub struct LsmStoreConfig {
    /// Owning filesystem shard ID.
    pub shard_id: FsShardId,
    /// Pool ID storing WAL and SSTable metadata chunks.
    pub meta_pool_id: PoolId,
    /// Protection policy for WAL chunks (e.g. `rep:3:2`).
    pub wal_protection: ProtectionSpec,
    /// Protection policy for immutable `MZST` SSTable chunks (e.g. `ec:5:2:4096`).
    pub sst_protection: ProtectionSpec,
    /// Inner `morze-lsm` configuration (levels, block size, cache size, triggers).
    pub lsm: LsmConfig,
    /// Flush the active MemTable once it reaches this many entries.
    pub memtable_flush_threshold: usize,
    /// Starting chunk ID offset reserved for SSTable chunks owned by this shard.
    pub sst_chunk_id_base: u64,
}

impl LsmStoreConfig {
    /// Create a default configuration for `(shard_id, meta_pool_id)` with `rep:3:2` protection.
    pub fn new(shard_id: FsShardId, meta_pool_id: PoolId) -> Self {
        let sst_chunk_id_base = (shard_id << 40) | SST_ID_BASE_OFFSET;
        let mut lsm = LsmConfig::default();
        lsm.l0_compaction_trigger = DEFAULT_L0_COMPACTION_TRIGGER;
        lsm.target_sst_bytes = DEFAULT_TARGET_SST_BYTES;
        Self {
            shard_id,
            meta_pool_id,
            wal_protection: DEFAULT_PROTECTION,
            sst_protection: DEFAULT_PROTECTION,
            lsm,
            memtable_flush_threshold: DEFAULT_MEMTABLE_FLUSH_THRESHOLD,
            sst_chunk_id_base,
        }
    }

    /// Validate protection specs.
    pub fn validate(&self) -> Result<(), FsError> {
        self.wal_protection.validate()?;
        self.sst_protection.validate()?;
        Ok(())
    }
}

/// Summary of one completed compaction cycle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionOutcome {
    /// Source LSM level.
    pub source_level: usize,
    /// Target LSM level.
    pub target_level: usize,
    /// Newly written SSTables committed into the manifest.
    pub new_ssts: Vec<SstMeta>,
    /// Superseded SSTables that were removed from the manifest.
    pub obsolete_ssts: Vec<SstMeta>,
    /// Chunk IDs deleted after the manifest CAS succeeded.
    pub deleted_chunk_ids: Vec<ChunkId>,
}

/// LSM-backed metadata store wrapping [`LsmEngine`] with a bounded LRU block cache,
/// on-demand `read_range` fetching, immutable `MZST` flushes, atomic manifest CAS,
/// and leveled compaction with obsolete SST cleanup.
pub struct LsmMetadataStore {
    config: LsmStoreConfig,
    engine: LsmEngine,
    max_fetch_steps: usize,
    active_wal: Option<LsmWalState>,
    wal_buf: Vec<u8>,
    manifest_version: u64,
}

impl LsmMetadataStore {
    /// Create a fresh empty LSM metadata store.
    pub fn new(config: LsmStoreConfig) -> Result<Self, FsError> {
        config.validate()?;
        let engine = LsmEngine::new(config.lsm.clone());
        Ok(Self {
            config,
            engine,
            max_fetch_steps: DEFAULT_MAX_FETCH_STEPS,
            active_wal: None,
            wal_buf: Vec::new(),
            manifest_version: 0,
        })
    }

    /// Open an LSM metadata store from a durable [`LsmManifest`].
    pub fn open(config: LsmStoreConfig, manifest: LsmManifest) -> Result<Self, FsError> {
        config.validate()?;
        let engine = LsmEngine::open(config.lsm.clone(), manifest);
        Ok(Self {
            config,
            engine,
            max_fetch_steps: DEFAULT_MAX_FETCH_STEPS,
            active_wal: None,
            wal_buf: Vec::new(),
            manifest_version: 0,
        })
    }

    /// Load the shard's [`LsmManifest`] from `cnode` (or start empty if unset).
    /// Falls back to legacy KV keys if the new keys are absent, keeping
    /// `manifest_version = 0` so the next CAS write migrates cleanly.
    pub fn open_from_coord(
        config: LsmStoreConfig,
        coord: &dyn CoordClient,
    ) -> Result<Self, FsError> {
        config.validate()?;
        let _map = coord.get_map()?;
        let manifest_with_ver = load_lsm_manifest_with_version(coord, config.shard_id)?;
        let active_wal = load_lsm_wal_state(coord, config.shard_id)?;
        let (engine, manifest_version) = match manifest_with_ver {
            Some((m, ver)) => (LsmEngine::open(config.lsm.clone(), m), ver),
            None => (LsmEngine::new(config.lsm.clone()), 0),
        };
        Ok(Self {
            config,
            engine,
            max_fetch_steps: DEFAULT_MAX_FETCH_STEPS,
            active_wal,
            wal_buf: Vec::new(),
            manifest_version,
        })
    }

    /// Load the shard's [`LsmManifest`] and replay any active `MLWL` memtable WAL
    /// chunk referenced by `lsm_wal_key(shard_id)`.
    pub fn open_with_wal(
        config: LsmStoreConfig,
        coord: &dyn CoordClient,
        store: &dyn ShardStore,
    ) -> Result<Self, FsError> {
        let mut s = Self::open_from_coord(config, coord)?;
        s.replay_active_wal(store)?;
        Ok(s)
    }

    /// Replay the currently tracked active WAL chunk (if any) into the active memtable.
    pub fn replay_active_wal(&mut self, store: &dyn ShardStore) -> Result<usize, FsError> {
        let Some(ref wal_state) = self.active_wal else {
            return Ok(0);
        };
        let bytes = match store.get_chunk_protected(
            self.config.meta_pool_id,
            wal_state.chunk_id,
            &self.config.wal_protection,
        ) {
            Ok(b) => b,
            Err(StoreError::NotFound { .. }) => {
                // Freshly rotated WAL chunk that has not received any records yet.
                self.wal_buf.clear();
                return Ok(0);
            }
            Err(e) => return Err(FsError::Store(e)),
        };
        let records = decode_wal_records(&bytes)?;
        let mut lsn = self.engine.manifest().wal_checkpoint_lsn.saturating_add(1);
        for rec in &records {
            match rec {
                LsmWalRecord::Put { key, value } => {
                    self.engine.put(key.clone(), value.clone(), lsn);
                }
                LsmWalRecord::Delete { key } => {
                    self.engine.delete(key.clone(), lsn);
                }
            }
            lsn = lsn.saturating_add(1);
        }
        self.wal_buf = bytes;
        Ok(records.len())
    }

    /// Currently tracked active WAL state, if any.
    pub fn active_wal(&self) -> Option<&LsmWalState> {
        self.active_wal.as_ref()
    }

    /// Borrow store configuration.
    pub fn config(&self) -> &LsmStoreConfig {
        &self.config
    }

    /// Configured WAL chunk protection policy.
    pub fn wal_protection(&self) -> &ProtectionSpec {
        &self.config.wal_protection
    }

    /// Configured SSTable chunk protection policy.
    pub fn sst_protection(&self) -> &ProtectionSpec {
        &self.config.sst_protection
    }

    /// Borrow the underlying [`LsmEngine`].
    pub fn engine(&self) -> &LsmEngine {
        &self.engine
    }

    /// Current manifest snapshot.
    pub fn manifest(&self) -> &LsmManifest {
        self.engine.manifest()
    }

    /// Current manifest KV version tracked for the primary manifest key.
    pub fn manifest_version(&self) -> u64 {
        self.manifest_version
    }

    /// Total number of unflushed entries/tables pending in the memtable.
    pub fn memtable_len(&self) -> usize {
        self.engine
            .active_memtable_len()
            .saturating_add(self.engine.frozen_memtable_count())
    }

    /// Return `true` when `LsmEngine` has an eligible compaction job.
    pub fn needs_compaction(&self) -> bool {
        self.engine.pick_compaction().is_some()
    }

    /// Install a compacted manifest produced by the background control thread
    /// if its version is newer than the locally installed manifest version.
    pub fn apply_compacted_manifest(&mut self, manifest: LsmManifest, version: u64) {
        if version <= self.manifest_version {
            return;
        }
        let new_ids: BTreeSet<u64> = manifest
            .levels
            .iter()
            .flat_map(|lvl| lvl.iter().map(|m| m.sst_id))
            .collect();
        let obsolete: Vec<SstMeta> = self
            .engine
            .manifest()
            .levels
            .iter()
            .flat_map(|lvl| lvl.iter())
            .filter(|m| !new_ids.contains(&m.sst_id))
            .cloned()
            .collect();
        self.engine.commit_compaction(manifest, &obsolete);
        self.manifest_version = version;
    }

    /// Borrow the bounded LRU block cache.
    pub fn block_cache(&self) -> &BlockCache {
        self.engine.block_cache()
    }

    /// Deterministic `u64` chunk ID mapping for a given `sst_id` bounded strictly
    /// inside this shard's non-overlapping 39-bit SST ID window.
    pub fn chunk_id_for_sst(&self, sst_id: u64) -> Result<u64, FsError> {
        if self.config.shard_id >= SHARD_ID_LIMIT {
            return Err(FsError::InvalidState(format!(
                "shard_id {} exceeds 24-bit limit {SHARD_ID_LIMIT}",
                self.config.shard_id
            )));
        }
        if sst_id >= SST_ID_WINDOW_LIMIT {
            return Err(FsError::InvalidState(format!(
                "sst_id {sst_id} exceeds shard {} SST ID window limit {SST_ID_WINDOW_LIMIT}",
                self.config.shard_id
            )));
        }
        let cid = self
            .config
            .sst_chunk_id_base
            .checked_add(sst_id)
            .ok_or_else(|| {
                FsError::InvalidState(format!(
                    "sst_id {sst_id} overflows sst_chunk_id_base {}",
                    self.config.sst_chunk_id_base
                ))
            })?;
        let base_shard_bits = self.config.sst_chunk_id_base & !SST_ID_WINDOW_MASK;
        if (cid & !SST_ID_WINDOW_MASK) != base_shard_bits {
            return Err(FsError::InvalidState(format!(
                "sst_id {sst_id} crosses shard {} SST ID window boundary",
                self.config.shard_id
            )));
        }
        Ok(cid)
    }

    /// Deterministic `ChunkId` for a rotated LSM WAL sequence number inside this shard's window.
    pub fn chunk_id_for_wal(&self, seq: u64) -> Result<ChunkId, FsError> {
        if self.config.shard_id >= SHARD_ID_LIMIT {
            return Err(FsError::InvalidState(format!(
                "shard_id {} exceeds 24-bit limit {SHARD_ID_LIMIT}",
                self.config.shard_id
            )));
        }
        if seq >= WAL_ID_WINDOW_LIMIT {
            return Err(FsError::InvalidState(format!(
                "wal seq {seq} exceeds shard {} WAL ID window limit {WAL_ID_WINDOW_LIMIT}",
                self.config.shard_id
            )));
        }
        let base = (self.config.shard_id << 40) | WAL_ID_BASE_OFFSET;
        let cid = base.checked_add(seq).ok_or_else(|| {
            FsError::InvalidState(format!(
                "wal seq {seq} overflows shard {} WAL chunk base",
                self.config.shard_id
            ))
        })?;
        Ok(u128::from(cid))
    }

    fn append_wal_durable(
        &mut self,
        store: &dyn ShardStore,
        coord: &dyn CoordClient,
        lease_epoch: u64,
        kind: u8,
        key: &[u8],
        value: &[u8],
    ) -> Result<(), FsError> {
        let wal_state = match self.active_wal.clone() {
            Some(st) => st,
            None => {
                let st = LsmWalState {
                    chunk_id: self.chunk_id_for_wal(0)?,
                    seq: 0,
                };
                cas_lsm_wal_state(coord, self.config.shard_id, lease_epoch, &st)?;
                self.active_wal = Some(st.clone());
                st
            }
        };
        let frame = encode_wal_record(kind, key, value);
        let prev_len = self.wal_buf.len();
        self.wal_buf.extend_from_slice(&frame);
        if let Err(err) = store.put_chunk_protected(
            self.config.meta_pool_id,
            wal_state.chunk_id,
            &self.wal_buf,
            &self.config.wal_protection,
        ) {
            self.wal_buf.truncate(prev_len);
            return Err(FsError::Store(err));
        }
        Ok(())
    }

    fn rotate_wal_after_flush(
        &mut self,
        store: &dyn ShardStore,
        coord: &dyn CoordClient,
        lease_epoch: u64,
    ) -> Result<(), FsError> {
        let Some(old_state) = self.active_wal.clone() else {
            return Ok(());
        };
        let next_seq = old_state
            .seq
            .checked_add(1)
            .ok_or_else(|| FsError::InvalidState("lsm wal sequence overflow".into()))?;
        let next_state = LsmWalState {
            chunk_id: self.chunk_id_for_wal(next_seq)?,
            seq: next_seq,
        };
        cas_lsm_wal_state(coord, self.config.shard_id, lease_epoch, &next_state)?;
        self.active_wal = Some(next_state);
        self.wal_buf.clear();
        // Best-effort cleanup of the superseded WAL chunk strictly after KV update succeeds.
        let _ = store.delete_chunk_protected(
            self.config.meta_pool_id,
            old_state.chunk_id,
            &self.config.wal_protection,
        );
        Ok(())
    }

    /// Insert or overwrite a raw key/value pair in the active MemTable.
    pub fn put_raw(&mut self, key: Vec<u8>, value: Vec<u8>, lsn: u64) {
        self.engine.put(key, value, lsn);
    }

    /// Record a tombstone for `key` in the active MemTable.
    pub fn delete_raw(&mut self, key: Vec<u8>, lsn: u64) {
        self.engine.delete(key, lsn);
    }

    /// Point lookup driving [`LsmGet`] with on-demand `get_range_protected` fetches.
    pub fn get_raw(
        &mut self,
        store: &dyn ShardStore,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, FsError> {
        let pool_id = self.config.meta_pool_id;
        let prot = self.config.sst_protection;
        for _ in 0..self.max_fetch_steps {
            match self.engine.get(key) {
                LsmGet::Hit(val) => return Ok(val),
                LsmGet::NeedMeta {
                    sst_id,
                    chunk_id,
                    offset,
                    len,
                } => {
                    let bytes = store.get_range_protected(
                        pool_id,
                        u128::from(chunk_id),
                        offset,
                        len as usize,
                        &prot,
                    )?;
                    self.engine
                        .on_meta_loaded(sst_id, &bytes)
                        .map_err(|e| FsError::Corrupt(format!("sst {sst_id} meta decode: {e}")))?;
                }
                LsmGet::NeedBlock {
                    sst_id,
                    chunk_id,
                    offset,
                    len,
                } => {
                    let bytes = store.get_range_protected(
                        pool_id,
                        u128::from(chunk_id),
                        offset,
                        len as usize,
                        &prot,
                    )?;
                    self.engine
                        .on_block_loaded(sst_id, offset, &bytes)
                        .map_err(|e| FsError::Corrupt(format!("sst {sst_id} block decode: {e}")))?;
                }
            }
        }
        Err(FsError::Corrupt(
            "lsm get exceeded maximum fetch steps".into(),
        ))
    }

    /// Prefix scan driving [`LsmScan`] with on-demand `get_range_protected` fetches.
    #[allow(clippy::type_complexity)]
    pub fn scan_prefix_raw(
        &mut self,
        store: &dyn ShardStore,
        prefix: &[u8],
        cursor: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, FsError> {
        let pool_id = self.config.meta_pool_id;
        let prot = self.config.sst_protection;
        for _ in 0..self.max_fetch_steps {
            match self.engine.scan_prefix(prefix, cursor, limit) {
                LsmScan::Done(items) => return Ok(items),
                LsmScan::NeedMeta {
                    sst_id,
                    chunk_id,
                    offset,
                    len,
                } => {
                    let bytes = store.get_range_protected(
                        pool_id,
                        u128::from(chunk_id),
                        offset,
                        len as usize,
                        &prot,
                    )?;
                    self.engine
                        .on_meta_loaded(sst_id, &bytes)
                        .map_err(|e| FsError::Corrupt(format!("sst {sst_id} meta decode: {e}")))?;
                }
                LsmScan::NeedBlock {
                    sst_id,
                    chunk_id,
                    offset,
                    len,
                } => {
                    let bytes = store.get_range_protected(
                        pool_id,
                        u128::from(chunk_id),
                        offset,
                        len as usize,
                        &prot,
                    )?;
                    self.engine
                        .on_block_loaded(sst_id, offset, &bytes)
                        .map_err(|e| FsError::Corrupt(format!("sst {sst_id} block decode: {e}")))?;
                }
            }
        }
        Err(FsError::Corrupt(
            "lsm scan_prefix exceeded maximum fetch steps".into(),
        ))
    }

    /// Put an [`Inode`] under key `0x01 | inode_id (8B BE)`.
    pub fn put_inode(&mut self, inode: &Inode, lsn: u64) -> Result<(), FsError> {
        let val = morze_lfs_proto::disk_codec::encode_inode_packed(inode)
            .map_err(|e| FsError::Corrupt(format!("encode inode {}: {e}", inode.id)))?;
        self.engine.put(inode_key(inode.id), val, lsn);
        Ok(())
    }

    /// Read an [`Inode`] by ID, fetching cold SSTable blocks on demand.
    pub fn get_inode(
        &mut self,
        store: &dyn ShardStore,
        inode_id: InodeId,
    ) -> Result<Option<Inode>, FsError> {
        let key = inode_key(inode_id);
        let Some(bytes) = self.get_raw(store, &key)? else {
            return Ok(None);
        };
        let inode = morze_lfs_proto::disk_codec::decode_inode_packed(&bytes)
            .map_err(|e| FsError::Corrupt(format!("decode inode {inode_id}: {e}")))?;
        Ok(Some(inode))
    }

    /// Record a tombstone for an inode.
    pub fn delete_inode(&mut self, inode_id: InodeId, lsn: u64) {
        self.engine.delete(inode_key(inode_id), lsn);
    }

    /// Put a [`DirEntry`] under key `0x02 | parent_inode_id (8B BE) | name`.
    pub fn put_dirent(
        &mut self,
        parent: InodeId,
        name: &str,
        entry: &DirEntry,
        lsn: u64,
    ) -> Result<(), FsError> {
        let val = morze_lfs_proto::disk_codec::encode_dir_entry_packed(entry)
            .map_err(|e| FsError::Corrupt(format!("encode dirent {parent}/{name}: {e}")))?;
        self.engine.put(dirent_key(parent, name), val, lsn);
        Ok(())
    }

    /// Read a [`DirEntry`] by `(parent, name)`, fetching cold SSTable blocks on demand.
    pub fn get_dirent(
        &mut self,
        store: &dyn ShardStore,
        parent: InodeId,
        name: &str,
    ) -> Result<Option<DirEntry>, FsError> {
        let key = dirent_key(parent, name);
        let Some(bytes) = self.get_raw(store, &key)? else {
            return Ok(None);
        };
        let entry = morze_lfs_proto::disk_codec::decode_dir_entry_packed(&bytes)
            .map_err(|e| FsError::Corrupt(format!("decode dirent {parent}/{name}: {e}")))?;
        Ok(Some(entry))
    }

    /// Record a tombstone for a directory entry.
    pub fn delete_dirent(&mut self, parent: InodeId, name: &str, lsn: u64) {
        self.engine.delete(dirent_key(parent, name), lsn);
    }

    /// Durably append a raw put record to the active `MLWL` WAL and insert into the MemTable.
    pub fn put_raw_durable(
        &mut self,
        store: &dyn ShardStore,
        coord: &dyn CoordClient,
        lease_epoch: u64,
        key: Vec<u8>,
        value: Vec<u8>,
        lsn: u64,
    ) -> Result<(), FsError> {
        self.append_wal_durable(store, coord, lease_epoch, WAL_KIND_PUT, &key, &value)?;
        self.engine.put(key, value, lsn);
        Ok(())
    }

    /// Durably append a raw delete record to the active `MLWL` WAL and tombstone in the MemTable.
    pub fn delete_raw_durable(
        &mut self,
        store: &dyn ShardStore,
        coord: &dyn CoordClient,
        lease_epoch: u64,
        key: Vec<u8>,
        lsn: u64,
    ) -> Result<(), FsError> {
        self.append_wal_durable(store, coord, lease_epoch, WAL_KIND_DELETE, &key, &[])?;
        self.engine.delete(key, lsn);
        Ok(())
    }

    /// Durably append an [`Inode`] put to the active `MLWL` WAL and insert into the MemTable.
    pub fn put_inode_durable(
        &mut self,
        store: &dyn ShardStore,
        coord: &dyn CoordClient,
        lease_epoch: u64,
        inode: &Inode,
        lsn: u64,
    ) -> Result<(), FsError> {
        let key = inode_key(inode.id);
        let val = morze_lfs_proto::disk_codec::encode_inode_packed(inode)
            .map_err(|e| FsError::Corrupt(format!("encode inode {}: {e}", inode.id)))?;
        self.put_raw_durable(store, coord, lease_epoch, key, val, lsn)
    }

    /// Durably append an inode tombstone to the active `MLWL` WAL and delete from the MemTable.
    pub fn delete_inode_durable(
        &mut self,
        store: &dyn ShardStore,
        coord: &dyn CoordClient,
        lease_epoch: u64,
        inode_id: InodeId,
        lsn: u64,
    ) -> Result<(), FsError> {
        self.delete_raw_durable(store, coord, lease_epoch, inode_key(inode_id), lsn)
    }

    /// Durably append a [`DirEntry`] put to the active `MLWL` WAL and insert into the MemTable.
    #[allow(clippy::too_many_arguments)]
    pub fn put_dirent_durable(
        &mut self,
        store: &dyn ShardStore,
        coord: &dyn CoordClient,
        lease_epoch: u64,
        parent: InodeId,
        name: &str,
        entry: &DirEntry,
        lsn: u64,
    ) -> Result<(), FsError> {
        let key = dirent_key(parent, name);
        let val = morze_lfs_proto::disk_codec::encode_dir_entry_packed(entry)
            .map_err(|e| FsError::Corrupt(format!("encode dirent {parent}/{name}: {e}")))?;
        self.put_raw_durable(store, coord, lease_epoch, key, val, lsn)
    }

    /// Durably append a dirent tombstone to the active `MLWL` WAL and delete from the MemTable.
    pub fn delete_dirent_durable(
        &mut self,
        store: &dyn ShardStore,
        coord: &dyn CoordClient,
        lease_epoch: u64,
        parent: InodeId,
        name: &str,
        lsn: u64,
    ) -> Result<(), FsError> {
        self.delete_raw_durable(store, coord, lease_epoch, dirent_key(parent, name), lsn)
    }

    /// Paginated `readdir` prefix scan returning up to `limit` entries strictly after `after_name`.
    pub fn readdir(
        &mut self,
        store: &dyn ShardStore,
        parent: InodeId,
        after_name: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(String, DirEntry)>, FsError> {
        let prefix = dirent_prefix(parent);
        let cursor = after_name.map(|name| dirent_key(parent, name));
        let raw = self.scan_prefix_raw(store, &prefix, cursor.as_deref(), limit)?;
        let mut out = Vec::with_capacity(raw.len());
        for (k, v) in raw {
            let (p, name) = decode_dirent_key(&k)
                .ok_or_else(|| FsError::Corrupt("invalid dirent key in scan".into()))?;
            if p != parent {
                continue;
            }
            let entry = morze_lfs_proto::disk_codec::decode_dir_entry_packed(&v)
                .map_err(|e| FsError::Corrupt(format!("decode dirent {parent}/{name}: {e}")))?;
            out.push((name.to_string(), entry));
        }
        Ok(out)
    }

    /// Paginated directory scan returning `(entries, has_more, next_cursor)` strictly after `cursor`.
    pub fn scan_dir_page(
        &mut self,
        store: &dyn ShardStore,
        parent: InodeId,
        cursor: &str,
        limit: usize,
    ) -> Result<(Vec<(String, DirEntry)>, bool, String), FsError> {
        let after = if cursor.is_empty() {
            None
        } else {
            Some(cursor)
        };
        let page_cap = limit.max(1);
        let mut entries = self.readdir(store, parent, after, page_cap + 1)?;
        let has_more = entries.len() > page_cap;
        if has_more {
            entries.truncate(page_cap);
        }
        let next_cursor = if has_more {
            entries
                .last()
                .map(|(name, _)| name.clone())
                .unwrap_or_default()
        } else {
            String::new()
        };
        Ok((entries, has_more, next_cursor))
    }

    /// Populate a [`ShardEngine`] from all live inodes and directory entries
    /// stored in this LSM metadata store without needing a monolithic `ShardCheckpoint`.
    /// Returns `(inodes_loaded, dirents_loaded)`.
    pub fn load_snapshot_into(
        &mut self,
        store: &dyn ShardStore,
        engine: &mut crate::shard::ShardEngine,
    ) -> Result<(usize, usize), FsError> {
        let mut inodes_loaded = 0usize;
        let mut dirents_loaded = 0usize;

        let inode_prefix = [KEY_PREFIX_INODE];
        let mut inode_cursor: Option<Vec<u8>> = None;
        const PAGE: usize = 4096;
        loop {
            let batch =
                self.scan_prefix_raw(store, &inode_prefix, inode_cursor.as_deref(), PAGE)?;
            if batch.is_empty() {
                break;
            }
            let fetched = batch.len();
            inode_cursor = batch.last().map(|(k, _)| k.clone());
            for (k, v) in batch {
                let id = decode_inode_key(&k)
                    .ok_or_else(|| FsError::Corrupt("invalid inode key in snapshot scan".into()))?;
                let inode = morze_lfs_proto::disk_codec::decode_inode_packed(&v)
                    .map_err(|e| FsError::Corrupt(format!("decode inode {id}: {e}")))?;
                if id >= engine.next_inode && id < engine.inode_hi {
                    engine.next_inode = id + 1;
                }
                engine.inodes.insert(id, inode);
                inodes_loaded += 1;
            }
            if fetched < PAGE {
                break;
            }
        }

        let dirent_prefix = [KEY_PREFIX_DIRENT];
        let mut dirent_cursor: Option<Vec<u8>> = None;
        loop {
            let batch =
                self.scan_prefix_raw(store, &dirent_prefix, dirent_cursor.as_deref(), PAGE)?;
            if batch.is_empty() {
                break;
            }
            let fetched = batch.len();
            dirent_cursor = batch.last().map(|(k, _)| k.clone());
            for (k, v) in batch {
                let (parent, name) = decode_dirent_key(&k).ok_or_else(|| {
                    FsError::Corrupt("invalid dirent key in snapshot scan".into())
                })?;
                let entry = morze_lfs_proto::disk_codec::decode_dir_entry_packed(&v)
                    .map_err(|e| FsError::Corrupt(format!("decode dirent {parent}/{name}: {e}")))?;
                engine
                    .dir_entries
                    .insert((parent, name.to_string()), entry);
                dirents_loaded += 1;
            }
            if fetched < PAGE {
                break;
            }
        }

        let ckpt_lsn = self.engine.manifest().wal_checkpoint_lsn;
        if ckpt_lsn > engine.applied_lsn {
            engine.applied_lsn = ckpt_lsn;
        }
        Ok((inodes_loaded, dirents_loaded))
    }

    /// Return `true` when the active MemTable has reached `memtable_flush_threshold`.
    pub fn should_flush(&self) -> bool {
        self.config.memtable_flush_threshold > 0
            && self.engine.active_memtable_len() >= self.config.memtable_flush_threshold
    }

    /// Flush the active MemTable if it has reached `memtable_flush_threshold`
    /// WITHOUT running compaction (for lane threads offloading compaction to
    /// the background control thread).
    pub fn flush_memtable_no_compact(
        &mut self,
        store: &dyn ShardStore,
        coord: &dyn CoordClient,
        lease_epoch: u64,
    ) -> Result<Option<SstMeta>, FsError> {
        if !self.should_flush() {
            return Ok(None);
        }
        self.flush(store, coord, lease_epoch)
    }

    /// Flush the active MemTable if it has reached `memtable_flush_threshold`,
    /// and automatically run compaction when L0 reaches `l0_compaction_trigger`.
    pub fn flush_if_needed(
        &mut self,
        store: &dyn ShardStore,
        coord: &dyn CoordClient,
        lease_epoch: u64,
    ) -> Result<Option<SstMeta>, FsError> {
        if !self.should_flush() {
            return Ok(None);
        }
        let flushed = self.flush(store, coord, lease_epoch)?;
        if flushed.is_some() {
            self.compact_if_needed(store, coord, lease_epoch)?;
        }
        Ok(flushed)
    }

    /// Freeze and flush pending MemTables to immutable `MZST` SSTable chunks,
    /// then atomically CAS the updated [`LsmManifest`] to `cnode`.
    pub fn flush(
        &mut self,
        store: &dyn ShardStore,
        coord: &dyn CoordClient,
        lease_epoch: u64,
    ) -> Result<Option<SstMeta>, FsError> {
        self.engine.freeze_memtable();
        let pool_id = self.config.meta_pool_id;
        let prot = self.config.sst_protection;
        let mut last_meta = None;

        while let Some(checkpoint_lsn) = self.engine.oldest_frozen_lsn() {
            let next_id = self.engine.manifest().next_sst_id;
            let chunk_id = self.chunk_id_for_sst(next_id)?;
            let prev_manifest = self.engine.manifest().clone();
            let Some((meta, bytes)) = self.engine.build_l0_sst(chunk_id) else {
                break;
            };
            store.put_chunk_protected(pool_id, u128::from(meta.chunk_id), &bytes, &prot)?;

            let mut candidate_manifest = prev_manifest.clone();
            candidate_manifest.next_sst_id = meta.sst_id + 1;
            candidate_manifest.levels[0].push(meta.clone());
            candidate_manifest.manifest_gen += 1;
            if checkpoint_lsn > candidate_manifest.wal_checkpoint_lsn {
                candidate_manifest.wal_checkpoint_lsn = checkpoint_lsn;
            }

            if let Err(err) = cas_lsm_manifest(
                coord,
                self.config.shard_id,
                lease_epoch,
                self.manifest_version,
                &candidate_manifest,
            )
            {
                if is_explicit_cas_rejection(&err) {
                    let _ = store.delete_chunk_protected(pool_id, u128::from(meta.chunk_id), &prot);
                }
                return Err(err);
            }

            self.engine.commit_flush(meta.clone(), checkpoint_lsn);
            self.manifest_version = self.manifest_version.saturating_add(1);
            last_meta = Some(meta);
        }

        if last_meta.is_some() {
            self.rotate_wal_after_flush(store, coord, lease_epoch)?;
        }

        Ok(last_meta)
    }

    /// Run one compaction job if `LsmEngine::pick_compaction` selects one:
    /// read input SSTs, merge into new immutable SST chunk(s), CAS the new manifest,
    /// and delete obsolete SST chunks only after the manifest CAS succeeds.
    pub fn compact_once(
        &mut self,
        store: &dyn ShardStore,
        coord: &dyn CoordClient,
        lease_epoch: u64,
    ) -> Result<Option<CompactionOutcome>, FsError> {
        let Some(job) = self.engine.pick_compaction() else {
            return Ok(None);
        };
        let outcome = self.run_compaction_job(&job, store, coord, lease_epoch)?;
        Ok(Some(outcome))
    }

    /// Run compaction automatically when L0 SST count reaches `l0_compaction_trigger`
    /// or any deeper level exceeds its byte budget.
    pub fn compact_if_needed(
        &mut self,
        store: &dyn ShardStore,
        coord: &dyn CoordClient,
        lease_epoch: u64,
    ) -> Result<Vec<CompactionOutcome>, FsError> {
        self.compact_all(store, coord, lease_epoch)
    }

    /// Force an L0 -> L1 compaction when L0 is non-empty, even if below
    /// `l0_compaction_trigger`. Merges all L0 SSTs and overlapping L1 SSTs into
    /// sorted non-overlapping L1 SST(s), drops tombstones at the bottom level,
    /// commits the new manifest via CAS, and best-effort deletes obsolete SST chunks.
    pub fn compact(
        &mut self,
        store: &dyn ShardStore,
        coord: &dyn CoordClient,
        lease_epoch: u64,
    ) -> Result<Option<CompactionOutcome>, FsError> {
        if let Some(outcome) = self.compact_once(store, coord, lease_epoch)? {
            return Ok(Some(outcome));
        }
        let manifest = self.engine.manifest();
        if manifest.levels.len() < 2 || manifest.levels[0].is_empty() {
            return Ok(None);
        }
        let mut inputs: Vec<SstMeta> = manifest.levels[0].clone();
        let mut min_k = inputs[0].min_key.clone();
        let mut max_k = inputs[0].max_key.clone();
        for m in inputs.iter().skip(1) {
            if m.min_key < min_k {
                min_k = m.min_key.clone();
            }
            if m.max_key > max_k {
                max_k = m.max_key.clone();
            }
        }
        for m in &manifest.levels[1] {
            if m.overlaps_range(&min_k, &max_k) {
                inputs.push(m.clone());
            }
        }
        let mut full_min = min_k;
        let mut full_max = max_k;
        for m in &inputs {
            if m.min_key < full_min {
                full_min = m.min_key.clone();
            }
            if m.max_key > full_max {
                full_max = m.max_key.clone();
            }
        }
        let has_deeper_overlap = manifest
            .levels
            .iter()
            .skip(2)
            .any(|lvl| lvl.iter().any(|m| m.overlaps_range(&full_min, &full_max)));
        let job = CompactionJob {
            source_level: 0,
            target_level: 1,
            input_ssts: inputs,
            is_bottom_level: !has_deeper_overlap,
        };
        let outcome = self.run_compaction_job(&job, store, coord, lease_epoch)?;
        Ok(Some(outcome))
    }

    /// Run compaction repeatedly until no more jobs are eligible.
    pub fn compact_all(
        &mut self,
        store: &dyn ShardStore,
        coord: &dyn CoordClient,
        lease_epoch: u64,
    ) -> Result<Vec<CompactionOutcome>, FsError> {
        let mut outcomes = Vec::new();
        while let Some(outcome) = self.compact_once(store, coord, lease_epoch)? {
            outcomes.push(outcome);
        }
        Ok(outcomes)
    }

    fn run_compaction_job(
        &mut self,
        job: &CompactionJob,
        store: &dyn ShardStore,
        coord: &dyn CoordClient,
        lease_epoch: u64,
    ) -> Result<CompactionOutcome, FsError> {
        let pool_id = self.config.meta_pool_id;
        let prot = self.config.sst_protection;
        let prev_manifest = self.engine.manifest().clone();

        let mut loaded: Vec<(u64, Vec<u8>)> = Vec::with_capacity(job.input_ssts.len());
        for meta in &job.input_ssts {
            let bytes = store.get_chunk_protected(pool_id, u128::from(meta.chunk_id), &prot)?;
            loaded.push((meta.sst_id, bytes));
        }
        let borrowed: Vec<(u64, &[u8])> = loaded.iter().map(|(id, b)| (*id, b.as_slice())).collect();

        let placeholder_chunk = self.chunk_id_for_sst(prev_manifest.next_sst_id)?;
        let result = match self
            .engine
            .build_compaction(job, &borrowed, placeholder_chunk)
        {
            Ok(res) => res,
            Err(e) => {
                return Err(FsError::Corrupt(format!("lsm compaction failed: {e}")));
            }
        };

        // Assign each output SST its own unique chunk_id so multi-SST compaction
        // outputs never overwrite each other in the chunk store.
        let mut final_manifest = result.new_manifest.clone();
        let mut final_new_ssts = Vec::with_capacity(result.new_ssts.len());
        let mut written_chunks = Vec::with_capacity(result.new_ssts.len());

        for (mut meta, bytes) in result.new_ssts {
            let target_chunk = self.chunk_id_for_sst(meta.sst_id)?;
            if meta.chunk_id != target_chunk {
                meta.chunk_id = target_chunk;
                if let Some(level) = final_manifest.levels.get_mut(meta.level as usize) {
                    if let Some(entry) = level.iter_mut().find(|m| m.sst_id == meta.sst_id) {
                        entry.chunk_id = target_chunk;
                    }
                }
            }
            if let Err(err) =
                store.put_chunk_protected(pool_id, u128::from(meta.chunk_id), &bytes, &prot)
            {
                for cid in &written_chunks {
                    let _ = store.delete_chunk_protected(pool_id, *cid, &prot);
                }
                return Err(err.into());
            }
            written_chunks.push(u128::from(meta.chunk_id));
            final_new_ssts.push(meta);
        }

        if let Err(err) = cas_lsm_manifest(
            coord,
            self.config.shard_id,
            lease_epoch,
            self.manifest_version,
            &final_manifest,
        )
        {
            if is_explicit_cas_rejection(&err) {
                for cid in &written_chunks {
                    let _ = store.delete_chunk_protected(pool_id, *cid, &prot);
                }
            }
            return Err(err);
        }

        self.engine
            .commit_compaction(final_manifest.clone(), &result.obsolete_ssts);
        self.manifest_version = self.manifest_version.saturating_add(1);

        // Best-effort deletion of obsolete SST chunks strictly after the new manifest
        // is durably committed via CAS.
        let live_chunks: BTreeSet<u64> = final_manifest.all_live_chunk_ids();
        let mut deleted_chunk_ids: Vec<ChunkId> = Vec::new();
        for old in &result.obsolete_ssts {
            if live_chunks.contains(&old.chunk_id) {
                continue;
            }
            let cid = u128::from(old.chunk_id);
            match store.delete_chunk_protected(pool_id, cid, &prot) {
                Ok(()) | Err(StoreError::NotFound { .. }) => {
                    deleted_chunk_ids.push(cid);
                }
                Err(e) => {
                    eprintln!(
                        "lfsnode: best-effort obsolete SST delete failed for shard {} chunk {cid}: {e}",
                        self.config.shard_id
                    );
                }
            }
        }

        Ok(CompactionOutcome {
            source_level: job.source_level,
            target_level: job.target_level,
            new_ssts: final_new_ssts,
            obsolete_ssts: result.obsolete_ssts,
            deleted_chunk_ids,
        })
    }
}

#[cfg(test)]
mod ulrc_spec_tests {
    use super::*;

    #[test]
    fn parse_and_format_ulrc_protection_spec() {
        let p1 = parse_protection_spec("ulrc:24:3:3").expect("parse ulrc default stripe_unit");
        assert_eq!(
            p1,
            ProtectionSpec::UniformLrc {
                k: 24,
                l: 3,
                g: 3,
                stripe_unit: 4096,
            }
        );
        assert_eq!(format_protection_spec(&p1), "ulrc:24:3:3:4096");

        let p2 = parse_protection_spec("ulrc:16:2:3:65536").expect("parse ulrc custom stripe_unit");
        assert_eq!(
            p2,
            ProtectionSpec::UniformLrc {
                k: 16,
                l: 2,
                g: 3,
                stripe_unit: 65536,
            }
        );
        assert_eq!(format_protection_spec(&p2), "ulrc:16:2:3:65536");
        assert!(parse_protection_spec("ulrc:16:1:3").is_err());
    }
}
