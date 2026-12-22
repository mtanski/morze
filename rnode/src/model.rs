//! Repair job data model stored in `cnode`'s generic KV store.

use cnode::{ChunkId, DeviceId, NodeId, PgId, PoolId, ProtectionSpec};
use serde::{Deserialize, Serialize};

pub type RepairJobId = String;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RepairStatus {
    Pending,
    InProgress,
    Completed,
    Unrecoverable,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RepairTarget {
    Pg {
        pool_id: PoolId,
        pg_id: PgId,
        failed_devices: Vec<DeviceId>,
        protection: ProtectionSpec,
    },
    Chunk {
        pool_id: PoolId,
        chunk_id: ChunkId,
        pg_id: PgId,
        bad_devices: Vec<DeviceId>,
        protection: ProtectionSpec,
    },
}

impl RepairTarget {
    pub fn protection(&self) -> &ProtectionSpec {
        match self {
            RepairTarget::Pg { protection, .. } => protection,
            RepairTarget::Chunk { protection, .. } => protection,
        }
    }

    pub fn pool_id(&self) -> PoolId {
        match self {
            RepairTarget::Pg { pool_id, .. } => *pool_id,
            RepairTarget::Chunk { pool_id, .. } => *pool_id,
        }
    }

    pub fn pg_id(&self) -> PgId {
        match self {
            RepairTarget::Pg { pg_id, .. } => *pg_id,
            RepairTarget::Chunk { pg_id, .. } => *pg_id,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RepairJob {
    pub job_id: RepairJobId,
    pub target: RepairTarget,
    pub surviving_shards: u8,
    pub domain_risk_bps: u16,
    pub is_meta_pool: bool,
    pub created_at_ms: u64,
    pub status: RepairStatus,
    pub assigned_worker: Option<NodeId>,
    pub lease_epoch: u64,
    pub repaired_chunks: u64,
    pub last_error: Option<String>,
}
