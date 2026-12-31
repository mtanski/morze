//! `lfsnode` shard table stored in `cnode`'s generic Raft-replicated KV and Leases.
//!
//! `cnode` itself has no filesystem-specific types; `lfsnode` encodes its
//! `FsShardRecord` values under `fs/shards/{shard_id}` and coordinates
//! leadership via monotonic leases at `fs/leases/shard/{shard_id}`.

use std::collections::BTreeMap;

use cnode::{ChunkId, CnodeCommand, KvCompare, KvOp, NodeId, PoolId};

pub use morze_lfs_proto::model::{FsShardId, FsShardRecord, InodeId, ShardState};

use crate::model::FsError;
use crate::traits::CoordClient;

/// Default deadline window (ms) after which an abandoned `Merging` shard is
/// eligible for automatic abort back to `Active`.
pub const DEFAULT_MERGE_TIMEOUT_MS: u64 = 30_000;

/// Outcome of attempting to auto-abort an expired merge state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MergeAbortOutcome {
    /// Expired `Merging` state was CASed back to `Active` with `merge_deadline_ms = 0`.
    Aborted,
    /// Shard was already `Active`.
    AlreadyActive,
    /// Shard is still `Merging` and its deadline has not yet elapsed (or is unset).
    StillMerging { deadline_ms: u64 },
    /// Shard has been dissolved.
    Dissolved,
}

pub fn shard_key(shard_id: FsShardId) -> String {
    format!("fs/shards/{shard_id}")
}

pub fn lease_key(shard_id: FsShardId) -> String {
    format!("fs/leases/shard/{shard_id}")
}

pub fn node_key(lfsnode_id: NodeId) -> String {
    format!("fs/nodes/{lfsnode_id}")
}

fn encode_record(rec: &FsShardRecord) -> Result<Vec<u8>, FsError> {
    morze_lfs_proto::disk_codec::encode_shard_record_packed(rec).map_err(FsError::Corrupt)
}

fn decode_record(bytes: &[u8]) -> Result<FsShardRecord, FsError> {
    morze_lfs_proto::disk_codec::decode_shard_record_packed(bytes).map_err(FsError::Corrupt)
}

/// Load all `FsShardRecord` entries from `cnode` KV under `fs/shards/`.
pub fn load_shard_table(coord: &dyn CoordClient) -> BTreeMap<FsShardId, FsShardRecord> {
    let mut table = BTreeMap::new();
    let Ok(entries) = coord.kv_list("fs/shards/") else {
        return table;
    };
    for (k, entry) in entries {
        if let Some(rest) = k.strip_prefix("fs/shards/") {
            if let Ok(shard_id) = rest.parse::<FsShardId>() {
                if let Ok(rec) = decode_record(&entry.value) {
                    table.insert(shard_id, rec);
                }
            }
        }
    }
    table
}

/// Strictly load all `FsShardRecord` entries from `cnode` KV under `fs/shards/`.
///
/// Returns `(decoded_records, decode_errors)` so callers like `fsck` can fail
/// closed if any shard key or value is malformed/undecodable.
#[allow(clippy::type_complexity)]
pub fn load_shard_table_checked(
    coord: &dyn CoordClient,
) -> Result<(BTreeMap<FsShardId, FsShardRecord>, Vec<(FsShardId, String)>), FsError> {
    let entries = coord.kv_list("fs/shards/")?;
    let mut table = BTreeMap::new();
    let mut errors = Vec::new();
    for (k, entry) in entries {
        let Some(rest) = k.strip_prefix("fs/shards/") else {
            errors.push((0, format!("unexpected shard key prefix: {k}")));
            continue;
        };
        let Ok(shard_id) = rest.parse::<FsShardId>() else {
            errors.push((0, format!("invalid shard id in key: {k}")));
            continue;
        };
        match decode_record(&entry.value) {
            Ok(rec) => {
                table.insert(shard_id, rec);
            }
            Err(e) => {
                errors.push((shard_id, format!("undecodable shard record {k}: {e}")));
            }
        }
    }
    Ok((table, errors))
}

fn get_shard_record(coord: &dyn CoordClient, shard_id: FsShardId) -> Result<FsShardRecord, FsError> {
    let key = shard_key(shard_id);
    let entry = coord
        .kv_get(&key)?
        .ok_or_else(|| FsError::InvalidState(format!("shard {shard_id} missing")))?;
    decode_record(&entry.value)
}

/// Initialize the root filesystem shard (shard `0`) if it does not already exist.
pub fn init_fs_root(
    coord: &dyn CoordClient,
    meta_pool_id: PoolId,
    root_inode: InodeId,
) -> Result<(), FsError> {
    let key = shard_key(0);
    let rec = FsShardRecord {
        shard_id: 0,
        root_inode,
        parent_shard: None,
        leader_lfsnode: None,
        lease_epoch: 0,
        lease_until_ms: 0,
        state: ShardState::Active,
        meta_pool_id,
        checkpoint_chunk: None,
        applied_lsn: 0,
        next_inode_lo: root_inode + 1,
        next_inode_hi: 1u64 << 32,
        merge_deadline_ms: 0,
    };
    coord.propose(CnodeCommand::KvTxn {
        compares: vec![KvCompare::NotExists(key.clone())],
        ops: vec![KvOp::Put {
            key,
            value: encode_record(&rec)?,
            lease_key: Some(lease_key(0)),
        }],
        now_ms: 0,
    })?;
    Ok(())
}

/// Acquire or renew a lease on `shard_id`.
pub fn acquire_shard_lease(
    coord: &dyn CoordClient,
    shard_id: FsShardId,
    lfsnode_id: NodeId,
    lease_until_ms: u64,
    now_ms: u64,
) -> Result<FsShardRecord, FsError> {
    let pre_rec = get_shard_record(coord, shard_id)?;
    if pre_rec.state == ShardState::Dissolved {
        return Err(FsError::InvalidState(format!(
            "shard {shard_id} is dissolved"
        )));
    }

    let lkey = lease_key(shard_id);
    coord.propose(CnodeCommand::AcquireLease {
        key: lkey.clone(),
        owner: lfsnode_id,
        lease_until_ms,
        now_ms,
        ttl_ms: 0,
    })?;

    let lease = coord
        .lease_get(&lkey)?
        .ok_or_else(|| FsError::InvalidState(format!("lease {lkey} missing after acquire")))?;
    if lease.owner != Some(lfsnode_id) {
        return Err(FsError::InvalidState(format!(
            "lease {lkey} held by {:?}, expected {lfsnode_id}",
            lease.owner
        )));
    }
    let mut rec = get_shard_record(coord, shard_id)?;
    let skey = shard_key(shard_id);

    if lease.lease_epoch > rec.lease_epoch || rec.lease_until_ms != lease_until_ms {
        rec.lease_epoch = rec.lease_epoch.max(lease.lease_epoch);
        rec.leader_lfsnode = Some(lfsnode_id);
        rec.lease_until_ms = lease_until_ms;
        coord.propose(CnodeCommand::KvTxn {
            compares: vec![KvCompare::LeaseEpochEq {
                lease_key: lkey.clone(),
                epoch: lease.lease_epoch,
            }],
            ops: vec![KvOp::Put {
                key: skey,
                value: encode_record(&rec)?,
                lease_key: Some(lkey),
            }],
            now_ms: 0,
        })?;
    }

    Ok(rec)
}

/// Update a shard's checkpoint chunk and `applied_lsn`. Fenced by `LeaseEpochEq`.
pub fn update_shard_checkpoint(
    coord: &dyn CoordClient,
    shard_id: FsShardId,
    lease_epoch: u64,
    checkpoint_chunk: ChunkId,
    applied_lsn: u64,
) -> Result<(), FsError> {
    let _map = coord.get_map()?;
    let mut rec = get_shard_record(coord, shard_id)?;
    rec.checkpoint_chunk = Some(checkpoint_chunk);
    rec.applied_lsn = applied_lsn;

    let lkey = lease_key(shard_id);
    coord.propose(CnodeCommand::KvTxn {
        compares: vec![KvCompare::LeaseEpochEq {
            lease_key: lkey.clone(),
            epoch: lease_epoch,
        }],
        ops: vec![KvOp::Put {
            key: shard_key(shard_id),
            value: encode_record(&rec)?,
            lease_key: Some(lkey),
        }],
        now_ms: 0,
    })?;
    Ok(())
}

/// Transition `parent_shard` to `Splitting` before exporting `child_root_inode`.
pub fn begin_split(
    coord: &dyn CoordClient,
    parent_shard: FsShardId,
    lease_epoch: u64,
    _child_shard: FsShardId,
    _child_root_inode: InodeId,
) -> Result<(), FsError> {
    let _map = coord.get_map()?;
    let mut parent = get_shard_record(coord, parent_shard)?;
    if parent.state != ShardState::Active {
        return Err(FsError::InvalidState(format!(
            "parent shard {parent_shard} cannot split from state {:?}",
            parent.state
        )));
    }
    parent.state = ShardState::Splitting;
    let lkey = lease_key(parent_shard);
    coord.propose(CnodeCommand::KvTxn {
        compares: vec![KvCompare::LeaseEpochEq {
            lease_key: lkey.clone(),
            epoch: lease_epoch,
        }],
        ops: vec![KvOp::Put {
            key: shard_key(parent_shard),
            value: encode_record(&parent)?,
            lease_key: Some(lkey),
        }],
        now_ms: 0,
    })?;
    Ok(())
}

/// Roll back `parent_shard` from `Splitting` to `Active` if a split fails mid-flight.
pub fn abort_split(
    coord: &dyn CoordClient,
    parent_shard: FsShardId,
    lease_epoch: u64,
) -> Result<(), FsError> {
    let _map = coord.get_map()?;
    let mut parent = get_shard_record(coord, parent_shard)?;
    if parent.state != ShardState::Splitting {
        return Ok(());
    }
    parent.state = ShardState::Active;
    let lkey = lease_key(parent_shard);
    coord.propose(CnodeCommand::KvTxn {
        compares: vec![KvCompare::LeaseEpochEq {
            lease_key: lkey.clone(),
            epoch: lease_epoch,
        }],
        ops: vec![KvOp::Put {
            key: shard_key(parent_shard),
            value: encode_record(&parent)?,
            lease_key: Some(lkey),
        }],
        now_ms: 0,
    })?;
    Ok(())
}

/// Atomically return `parent_shard` to `Active` and create `child_shard` in `Active`.
#[allow(clippy::too_many_arguments)]
pub fn commit_split(
    coord: &dyn CoordClient,
    parent_shard: FsShardId,
    lease_epoch: u64,
    child_shard: FsShardId,
    child_root_inode: InodeId,
    child_checkpoint_chunk: ChunkId,
    child_applied_lsn: u64,
    child_inode_lo: InodeId,
    child_inode_hi: InodeId,
) -> Result<(), FsError> {
    let _map = coord.get_map()?;
    let mut parent = get_shard_record(coord, parent_shard)?;
    let meta_pool_id = parent.meta_pool_id;
    parent.state = ShardState::Active;

    let child = FsShardRecord {
        shard_id: child_shard,
        root_inode: child_root_inode,
        parent_shard: Some(parent_shard),
        leader_lfsnode: None,
        lease_epoch: 0,
        lease_until_ms: 0,
        state: ShardState::Active,
        meta_pool_id,
        checkpoint_chunk: Some(child_checkpoint_chunk),
        applied_lsn: child_applied_lsn,
        next_inode_lo: child_inode_lo,
        next_inode_hi: child_inode_hi,
        merge_deadline_ms: 0,
    };

    let p_lkey = lease_key(parent_shard);
    let c_skey = shard_key(child_shard);
    let c_lkey = lease_key(child_shard);
    coord.propose(CnodeCommand::KvTxn {
        compares: vec![
            KvCompare::LeaseEpochEq {
                lease_key: p_lkey.clone(),
                epoch: lease_epoch,
            },
            KvCompare::NotExists(c_skey.clone()),
        ],
        ops: vec![
            KvOp::Put {
                key: shard_key(parent_shard),
                value: encode_record(&parent)?,
                lease_key: Some(p_lkey),
            },
            KvOp::Put {
                key: c_skey,
                value: encode_record(&child)?,
                lease_key: Some(c_lkey),
            },
        ],
        now_ms: 0,
    })?;
    Ok(())
}

/// Transition `child_shard` to `Merging` and durably persist its `applied_lsn`
/// watermark and `merge_deadline_ms` prior to snapshot export.
pub fn begin_merge(
    coord: &dyn CoordClient,
    child_shard: FsShardId,
    child_lease_epoch: u64,
    parent_shard: FsShardId,
    applied_lsn: u64,
    merge_deadline_ms: u64,
) -> Result<(), FsError> {
    let _map = coord.get_map()?;
    let mut child = get_shard_record(coord, child_shard)?;
    if child.parent_shard != Some(parent_shard) {
        return Err(FsError::InvalidState(format!(
            "child shard {child_shard} parent mismatch: {:?}",
            child.parent_shard
        )));
    }
    if child.state != ShardState::Active && child.state != ShardState::Merging {
        return Err(FsError::InvalidState(format!(
            "child shard {child_shard} cannot merge from state {:?}",
            child.state
        )));
    }
    child.state = ShardState::Merging;
    child.applied_lsn = child.applied_lsn.max(applied_lsn);
    child.merge_deadline_ms = merge_deadline_ms;
    let lkey = lease_key(child_shard);
    coord.propose(CnodeCommand::KvTxn {
        compares: vec![KvCompare::LeaseEpochEq {
            lease_key: lkey.clone(),
            epoch: child_lease_epoch,
        }],
        ops: vec![KvOp::Put {
            key: shard_key(child_shard),
            value: encode_record(&child)?,
            lease_key: Some(lkey),
        }],
        now_ms: 0,
    })?;
    Ok(())
}

/// Transition `child_shard` from `Merging` back to `Active` on merge abort.
/// Guarded by `LeaseEpochEq(child_lease_epoch)`.
pub fn abort_merge(
    coord: &dyn CoordClient,
    child_shard: FsShardId,
    child_lease_epoch: u64,
    parent_shard: FsShardId,
) -> Result<(), FsError> {
    let _map = coord.get_map()?;
    let mut child = get_shard_record(coord, child_shard)?;
    if child.parent_shard != Some(parent_shard) {
        return Err(FsError::InvalidState(format!(
            "child shard {child_shard} parent mismatch: {:?}",
            child.parent_shard
        )));
    }
    if child.state == ShardState::Active {
        return Ok(());
    }
    if child.state != ShardState::Merging {
        return Err(FsError::InvalidState(format!(
            "child shard {child_shard} cannot abort merge from state {:?}",
            child.state
        )));
    }
    child.state = ShardState::Active;
    child.merge_deadline_ms = 0;
    let lkey = lease_key(child_shard);
    coord.propose(CnodeCommand::KvTxn {
        compares: vec![KvCompare::LeaseEpochEq {
            lease_key: lkey.clone(),
            epoch: child_lease_epoch,
        }],
        ops: vec![KvOp::Put {
            key: shard_key(child_shard),
            value: encode_record(&child)?,
            lease_key: Some(lkey),
        }],
        now_ms: 0,
    })?;
    Ok(())
}

/// Auto-abort an abandoned merge whose `merge_deadline_ms` has elapsed.
///
/// Guarded by both `LeaseEpochEq(lease_epoch)` and `VersionEq(entry.version)`
/// so concurrent transitions (e.g. `commit_merge` -> `Dissolved`) fail closed.
pub fn abort_expired_merge(
    coord: &dyn CoordClient,
    shard_id: FsShardId,
    lease_epoch: u64,
    now_ms: u64,
) -> Result<MergeAbortOutcome, FsError> {
    let _map = coord.get_map()?;
    let skey = shard_key(shard_id);
    let entry = coord
        .kv_get(&skey)?
        .ok_or_else(|| FsError::InvalidState(format!("shard {shard_id} missing")))?;
    let mut rec = decode_record(&entry.value)?;
    match rec.state {
        ShardState::Active => return Ok(MergeAbortOutcome::AlreadyActive),
        ShardState::Dissolved => return Ok(MergeAbortOutcome::Dissolved),
        ShardState::Merging => {
            if rec.merge_deadline_ms == 0 || now_ms < rec.merge_deadline_ms {
                return Ok(MergeAbortOutcome::StillMerging {
                    deadline_ms: rec.merge_deadline_ms,
                });
            }
        }
        other => {
            return Err(FsError::InvalidState(format!(
                "shard {shard_id} unexpected state {other:?} during merge auto-abort"
            )));
        }
    }
    rec.state = ShardState::Active;
    rec.merge_deadline_ms = 0;
    let lkey = lease_key(shard_id);
    if let Err(err) = coord.propose(CnodeCommand::KvTxn {
        compares: vec![
            KvCompare::LeaseEpochEq {
                lease_key: lkey.clone(),
                epoch: lease_epoch,
            },
            KvCompare::VersionEq {
                key: skey.clone(),
                version: entry.version,
            },
        ],
        ops: vec![KvOp::Put {
            key: skey,
            value: encode_record(&rec)?,
            lease_key: Some(lkey.clone()),
        }],
        now_ms: 0,
    }) {
        if let Ok(Some(lease)) = coord.lease_get(&lkey) {
            if lease.lease_epoch != lease_epoch {
                return Err(FsError::StaleLease(format!(
                    "shard {shard_id} lease epoch changed during merge auto-abort: expected {lease_epoch}, actual {}",
                    lease.lease_epoch
                )));
            }
        }
        return Err(FsError::Coord(err));
    }
    Ok(MergeAbortOutcome::Aborted)
}

/// Mark `child_shard` as `Dissolved`, fenced by `parent_shard`'s lease epoch.
pub fn commit_merge(
    coord: &dyn CoordClient,
    child_shard: FsShardId,
    parent_shard: FsShardId,
    parent_lease_epoch: u64,
) -> Result<(), FsError> {
    let _map = coord.get_map()?;
    let mut child = get_shard_record(coord, child_shard)?;
    if child.state != ShardState::Merging {
        return Err(FsError::InvalidState(format!(
            "child shard {child_shard} expected Merging, got {:?}",
            child.state
        )));
    }
    child.state = ShardState::Dissolved;
    child.checkpoint_chunk = None;
    child.merge_deadline_ms = 0;

    let p_lkey = lease_key(parent_shard);
    let c_lkey = lease_key(child_shard);
    coord.propose(CnodeCommand::KvTxn {
        compares: vec![KvCompare::LeaseEpochEq {
            lease_key: p_lkey,
            epoch: parent_lease_epoch,
        }],
        ops: vec![
            KvOp::Put {
                key: shard_key(child_shard),
                value: encode_record(&child)?,
                lease_key: Some(c_lkey),
            },
            KvOp::Delete {
                key: crate::log_bridge::wal_manifest_key(child_shard),
            },
            KvOp::Delete {
                key: crate::lsm_store::lsm_manifest_key(child_shard),
            },
            KvOp::Delete {
                key: crate::lsm_store::lsm_wal_key(child_shard),
            },
        ],
        now_ms: 0,
    })?;
    Ok(())
}
