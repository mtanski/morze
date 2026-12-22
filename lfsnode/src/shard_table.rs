//! `lfsnode` shard table stored in `cnode`'s generic Raft-replicated KV and Leases.
//!
//! `cnode` itself has no filesystem-specific types; `lfsnode` encodes its
//! `FsShardRecord` values under `fs/shards/{shard_id}` and coordinates
//! leadership via monotonic leases at `fs/leases/shard/{shard_id}`.

use std::collections::BTreeMap;

use cnode::{ChunkId, ClusterMap, CnodeCommand, KvCompare, KvOp, NodeId, PoolId};
use serde::{Deserialize, Serialize};

use crate::model::FsError;
use crate::traits::CoordClient;

pub type FsShardId = u64;
pub type InodeId = u64;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ShardState {
    Active,
    Splitting,
    Merging,
    Dissolved,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FsShardRecord {
    pub shard_id: FsShardId,
    pub root_inode: InodeId,
    pub parent_shard: Option<FsShardId>,
    pub leader_lfsnode: Option<NodeId>,
    pub lease_epoch: u64,
    pub lease_until_ms: u64,
    pub state: ShardState,
    pub meta_pool_id: PoolId,
    pub checkpoint_chunk: Option<ChunkId>,
    pub wal_chunks: Vec<ChunkId>,
    pub applied_lsn: u64,
    pub next_inode_lo: InodeId,
    pub next_inode_hi: InodeId,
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
    serde_json::to_vec(rec).map_err(|e| FsError::Corrupt(e.to_string()))
}

fn decode_record(bytes: &[u8]) -> Result<FsShardRecord, FsError> {
    serde_json::from_slice(bytes).map_err(|e| FsError::Corrupt(e.to_string()))
}

/// Load all `FsShardRecord` entries from `map.kv`.
pub fn load_shard_table(map: &ClusterMap) -> BTreeMap<FsShardId, FsShardRecord> {
    let mut table = BTreeMap::new();
    for (k, entry) in &map.kv {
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

fn get_shard_record(map: &ClusterMap, shard_id: FsShardId) -> Result<FsShardRecord, FsError> {
    let key = shard_key(shard_id);
    let entry = map
        .kv
        .get(&key)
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
        wal_chunks: Vec::new(),
        applied_lsn: 0,
        next_inode_lo: root_inode + 1,
        next_inode_hi: 1u64 << 32,
    };
    coord.propose(CnodeCommand::KvTxn {
        compares: vec![KvCompare::NotExists(key.clone())],
        ops: vec![KvOp::Put {
            key,
            value: encode_record(&rec)?,
            lease_key: Some(lease_key(0)),
        }],
    })?;
    Ok(())
}

/// Acquire or renew a lease on `shard_id`.
///
/// If the lease epoch advances (new acquisition or takeover after expiry), uses a
/// `KvTxn` gated on `LeaseEpochEq` to update `lease_epoch`, `leader_lfsnode`,
/// `lease_until_ms`, and append `new_wal_chunk` to `wal_chunks`.
/// If the lease epoch is unchanged (renewal by the same owner), updates
/// `lease_until_ms` if needed without rotating the WAL chunk.
pub fn acquire_shard_lease(
    coord: &dyn CoordClient,
    shard_id: FsShardId,
    lfsnode_id: NodeId,
    lease_until_ms: u64,
    now_ms: u64,
    new_wal_chunk: ChunkId,
) -> Result<FsShardRecord, FsError> {
    let pre_map = coord.get_map()?;
    let pre_rec = get_shard_record(&pre_map, shard_id)?;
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
    })?;

    let map = coord.get_map()?;
    let lease = map
        .leases
        .get(&lkey)
        .ok_or_else(|| FsError::InvalidState(format!("lease {lkey} missing after acquire")))?;
    let mut rec = get_shard_record(&map, shard_id)?;
    let skey = shard_key(shard_id);

    if lease.lease_epoch > rec.lease_epoch {
        rec.lease_epoch = lease.lease_epoch;
        rec.leader_lfsnode = Some(lfsnode_id);
        rec.lease_until_ms = lease_until_ms;
        rec.wal_chunks.push(new_wal_chunk);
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
        })?;
    } else if rec.lease_until_ms != lease_until_ms {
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
        })?;
    }

    Ok(rec)
}

/// Update a shard's checkpoint chunk, trim obsolete WAL chunks, and optionally
/// append a new active WAL chunk. Fenced by `LeaseEpochEq`.
pub fn update_shard_checkpoint(
    coord: &dyn CoordClient,
    shard_id: FsShardId,
    lease_epoch: u64,
    checkpoint_chunk: ChunkId,
    trim_wal_count: usize,
    new_wal_chunk: Option<ChunkId>,
    applied_lsn: u64,
) -> Result<(), FsError> {
    let map = coord.get_map()?;
    let mut rec = get_shard_record(&map, shard_id)?;
    rec.checkpoint_chunk = Some(checkpoint_chunk);
    let trim = trim_wal_count.min(rec.wal_chunks.len());
    rec.wal_chunks.drain(0..trim);
    if let Some(w) = new_wal_chunk {
        rec.wal_chunks.push(w);
    }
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
    let map = coord.get_map()?;
    let mut parent = get_shard_record(&map, parent_shard)?;
    if parent.state != ShardState::Active {
        return Err(FsError::InvalidState(format!(
            "parent shard {parent_shard} not Active: {:?}",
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
    })?;
    Ok(())
}

/// Append a fresh WAL chunk to `shard_id`'s `wal_chunks` list (used when
/// rotating past a torn WAL tail during same-epoch recovery).
pub fn rotate_wal_chunk(
    coord: &dyn CoordClient,
    shard_id: FsShardId,
    lease_epoch: u64,
    new_wal_chunk: ChunkId,
) -> Result<(), FsError> {
    let map = coord.get_map()?;
    let mut rec = get_shard_record(&map, shard_id)?;
    rec.wal_chunks.push(new_wal_chunk);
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
    })?;
    Ok(())
}

/// Abort an in-progress split on `parent_shard`, returning it from `Splitting`
/// back to `Active` (used during crash recovery on `open_from_store`).
pub fn abort_split(
    coord: &dyn CoordClient,
    parent_shard: FsShardId,
    lease_epoch: u64,
) -> Result<(), FsError> {
    let map = coord.get_map()?;
    let mut parent = get_shard_record(&map, parent_shard)?;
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
    let map = coord.get_map()?;
    let mut parent = get_shard_record(&map, parent_shard)?;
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
        wal_chunks: Vec::new(),
        applied_lsn: child_applied_lsn,
        next_inode_lo: child_inode_lo,
        next_inode_hi: child_inode_hi,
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
    })?;
    Ok(())
}

/// Transition `child_shard` to `Merging` prior to snapshot export.
pub fn begin_merge(
    coord: &dyn CoordClient,
    child_shard: FsShardId,
    child_lease_epoch: u64,
    parent_shard: FsShardId,
) -> Result<(), FsError> {
    let map = coord.get_map()?;
    let mut child = get_shard_record(&map, child_shard)?;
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
    })?;
    Ok(())
}

/// Mark `child_shard` as `Dissolved`, fenced by `parent_shard`'s lease epoch.
pub fn commit_merge(
    coord: &dyn CoordClient,
    child_shard: FsShardId,
    parent_shard: FsShardId,
    parent_lease_epoch: u64,
) -> Result<(), FsError> {
    let map = coord.get_map()?;
    let mut child = get_shard_record(&map, child_shard)?;
    if child.state != ShardState::Merging {
        return Err(FsError::InvalidState(format!(
            "child shard {child_shard} expected Merging, got {:?}",
            child.state
        )));
    }
    child.state = ShardState::Dissolved;
    child.checkpoint_chunk = None;
    child.wal_chunks.clear();

    let p_lkey = lease_key(parent_shard);
    let c_lkey = lease_key(child_shard);
    coord.propose(CnodeCommand::KvTxn {
        compares: vec![KvCompare::LeaseEpochEq {
            lease_key: p_lkey,
            epoch: parent_lease_epoch,
        }],
        ops: vec![KvOp::Put {
            key: shard_key(child_shard),
            value: encode_record(&child)?,
            lease_key: Some(c_lkey),
        }],
    })?;
    Ok(())
}
