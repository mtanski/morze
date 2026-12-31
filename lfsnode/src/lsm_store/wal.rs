//! `MLWL` WAL framing, CRC32 verification, key codecs, protection-spec parsing,
//! and `cnode` KV CAS helpers for [`super::LsmMetadataStore`].

use cnode::{CnodeCommand, KvCompare, KvOp, ProtectionSpec};
use crc32fast::Hasher as Crc32Hasher;
use morze_lsm::LsmManifest;

pub use morze_lfs_proto::model::LsmWalState;

use crate::model::FsError;
use crate::shard_table::{self, FsShardId, InodeId};
use crate::traits::{CoordClient, CoordError};

/// Magic bytes identifying a framed LSM memtable WAL record (`MLWL`).
pub const WAL_MAGIC: [u8; 4] = *b"MLWL";

/// WAL record kind for a live key/value write.
pub const WAL_KIND_PUT: u8 = 1;

/// WAL record kind for a tombstone delete.
pub const WAL_KIND_DELETE: u8 = 2;

const WAL_RECORD_HEADER_SIZE: usize = 13;
const WAL_RECORD_TRAILER_SIZE: usize = 4;

/// Key prefix byte for [`crate::model::Inode`] header records (`0x01 | inode_id (8B BE)`).
pub const KEY_PREFIX_INODE: u8 = 0x01;

/// Key prefix byte for [`crate::model::DirEntry`] records (`0x02 | parent_inode_id (8B BE) | name`).
pub const KEY_PREFIX_DIRENT: u8 = 0x02;

/// Key prefix byte for individual [`crate::model::FileExtent`] records
/// (`0x03 | inode_id (8B BE) | extent_idx (4B BE)`).
pub const KEY_PREFIX_EXTENT: u8 = 0x03;

/// Key prefix byte for shard-level LSM metadata entries (e.g. `applied_lsn`).
pub const KEY_PREFIX_META: u8 = 0x04;

/// `cnode` KV key storing the binary-encoded [`LsmManifest`] (`MZMF`) for `shard_id`.
pub fn lsm_manifest_key(shard_id: FsShardId) -> String {
    format!("fs/lsm_manifests/{shard_id}")
}

/// `cnode` KV key tracking the active LSM memtable WAL chunk for `shard_id`.
pub fn lsm_wal_key(shard_id: FsShardId) -> String {
    format!("fs/lsm_wal/{shard_id}")
}

/// LSM key holding the shard's durable `applied_lsn` watermark (`u64` BE).
pub fn applied_lsn_key() -> Vec<u8> {
    vec![KEY_PREFIX_META, b'l', b's', b'n']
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

/// Decode all valid `MLWL` records from a WAL chunk buffer.
/// Stops cleanly on a torn trailing record; fails on corruption in the middle.
pub fn decode_wal_records(bytes: &[u8]) -> Result<Vec<LsmWalRecord>, FsError> {
    let mut records = Vec::new();
    let mut offset = 0usize;

    while offset < bytes.len() {
        let remaining = bytes.len() - offset;
        if remaining < WAL_RECORD_HEADER_SIZE + WAL_RECORD_TRAILER_SIZE {
            break;
        }
        if bytes[offset..offset + 4] != WAL_MAGIC {
            return Err(FsError::Corrupt(format!(
                "bad lsm wal magic at offset {offset}"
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
        let frame_len = WAL_RECORD_HEADER_SIZE
            .checked_add(key_len)
            .and_then(|n| n.checked_add(val_len))
            .and_then(|n| n.checked_add(WAL_RECORD_TRAILER_SIZE))
            .ok_or_else(|| FsError::Corrupt("lsm wal record length overflow".into()))?;
        let frame_end = offset
            .checked_add(frame_len)
            .ok_or_else(|| FsError::Corrupt("lsm wal frame offset overflow".into()))?;
        if frame_end > bytes.len() {
            break;
        }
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
pub fn load_lsm_wal_state(
    coord: &dyn CoordClient,
    shard_id: FsShardId,
) -> Result<Option<LsmWalState>, FsError> {
    let key = lsm_wal_key(shard_id);
    let Some(entry) = coord.kv_get(&key)? else {
        return Ok(None);
    };
    morze_lfs_proto::disk_codec::decode_lsm_wal_state_packed(&entry.value)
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
    let value = morze_lfs_proto::disk_codec::encode_lsm_wal_state_packed(state)
        .map_err(|e| FsError::Corrupt(format!("encode lsm wal state: {e}")))?;
    let cmd = CnodeCommand::KvTxn {
        compares: vec![KvCompare::LeaseEpochEq {
            lease_key: lkey.clone(),
            epoch: expected_epoch,
        }],
        ops: vec![KvOp::Put {
            key: wkey,
            value,
            lease_key: Some(lkey.clone()),
        }],
        now_ms: 0,
    };
    coord.propose(cmd).map(|_| ()).map_err(|e| {
        let msg = e.to_string();
        if is_stale_lease_msg(&msg) {
            if let Ok(Some(lease)) = coord.lease_get(&lkey) {
                if lease.lease_epoch == expected_epoch {
                    return FsError::InvalidState(format!(
                        "lsm manifest CAS version conflict on shard {shard_id}: {msg}"
                    ));
                }
            }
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

/// Encode the scan prefix covering all extent records for `inode_id`.
pub fn extent_prefix(inode_id: InodeId) -> Vec<u8> {
    let mut prefix = Vec::with_capacity(9);
    prefix.push(KEY_PREFIX_EXTENT);
    prefix.extend_from_slice(&inode_id.to_be_bytes());
    prefix
}

/// Encode a single extent record key: `0x03 | inode_id (8B BE) | extent_idx (4B BE)`.
pub fn extent_key(inode_id: InodeId, extent_idx: u32) -> Vec<u8> {
    let mut key = Vec::with_capacity(13);
    key.push(KEY_PREFIX_EXTENT);
    key.extend_from_slice(&inode_id.to_be_bytes());
    key.extend_from_slice(&extent_idx.to_be_bytes());
    key
}

/// Decode an extent key produced by [`extent_key`].
pub fn decode_extent_key(key: &[u8]) -> Option<(InodeId, u32)> {
    if key.len() != 13 || key[0] != KEY_PREFIX_EXTENT {
        return None;
    }
    let mut ibuf = [0u8; 8];
    ibuf.copy_from_slice(&key[1..9]);
    let mut idxbuf = [0u8; 4];
    idxbuf.copy_from_slice(&key[9..13]);
    Some((u64::from_be_bytes(ibuf), u32::from_be_bytes(idxbuf)))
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
                "invalid protection spec {spec:?} (expected rep:n:w, ec:k:m:stripe_unit, or ulrc:k:l:g[:stripe_unit])"
            )));
        }
    };
    parsed.validate()?;
    Ok(parsed)
}

/// Format a [`ProtectionSpec`] into CLI syntax (`rep:n:w`, `ec:k:m:stripe_unit`, or `ulrc:k:l:g:stripe_unit`).
pub fn format_protection_spec(spec: &ProtectionSpec) -> String {
    match spec {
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

/// Encode an [`LsmManifest`] to its binary `MZMF` frame.
pub fn encode_lsm_manifest(manifest: &LsmManifest) -> Vec<u8> {
    manifest.encode()
}

/// Decode an [`LsmManifest`] from its binary frame.
pub fn decode_lsm_manifest(bytes: &[u8]) -> Result<LsmManifest, FsError> {
    LsmManifest::decode(bytes).map_err(|e| FsError::Corrupt(format!("invalid lsm manifest: {e}")))
}

/// Load a shard's [`LsmManifest`] from `cnode` KV (or `None` if unset).
pub fn load_lsm_manifest(
    coord: &dyn CoordClient,
    shard_id: FsShardId,
) -> Result<Option<LsmManifest>, FsError> {
    Ok(load_lsm_manifest_with_version(coord, shard_id)?.map(|(m, _)| m))
}

pub(crate) fn load_lsm_manifest_with_version(
    coord: &dyn CoordClient,
    shard_id: FsShardId,
) -> Result<Option<(LsmManifest, u64)>, FsError> {
    let key = lsm_manifest_key(shard_id);
    if let Some(entry) = coord.kv_get(&key)? {
        return decode_lsm_manifest(&entry.value).map(|m| Some((m, entry.version)));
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
            lease_key: Some(lkey.clone()),
        }],
        now_ms: 0,
    };
    coord.propose(cmd).map(|_| ()).map_err(|e| {
        let msg = e.to_string();
        if is_stale_lease_msg(&msg) {
            if let Ok(Some(lease)) = coord.lease_get(&lkey) {
                if lease.lease_epoch == expected_epoch {
                    return FsError::InvalidState(format!(
                        "lsm manifest CAS version conflict on shard {shard_id}: {msg}"
                    ));
                }
            }
            FsError::StaleLease(msg)
        } else {
            FsError::Coord(e)
        }
    })
}

pub(crate) fn is_stale_lease_msg(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("kv transaction failed")
        || lower.contains("txnfailed")
        || lower.contains("epoch mismatch")
        || lower.contains("lease")
}

pub(crate) fn is_explicit_cas_rejection(err: &FsError) -> bool {
    match err {
        FsError::StaleLease(_) => true,
        FsError::Coord(CoordError::Map(e)) => is_stale_lease_msg(&e.to_string()),
        _ => false,
    }
}
