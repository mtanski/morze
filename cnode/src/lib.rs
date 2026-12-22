//! Cluster control plane (`cnode`) core library.
//!
//! See `docs/design/cnode.md` for architecture, hierarchies, and phased rollout.

pub mod kv;
pub mod map;
pub mod node;
pub mod placement;
pub mod raft_store;
pub mod wire;

pub use kv::{KvCompare, KvEntry, KvOp, LeaseRecord};

pub use map::{
    ChunkId, ClusterMap, CnodeCommand, DeviceId, DeviceRecord, DeviceState, DriveCaps,
    FailureDomain, MapEpoch, MapError, NodeId, NodeRecord, NodeState, PgId, Pool, PoolId,
    PoolPolicy, ProtectionSpec,
};
pub use morze_placement::DomainConstraint;
pub use node::{CnodeConfig, CnodeHandle, CnodeServer};
pub use placement::{chunk_pg, place_chunk, rank_drives, PlacementError, PlacementTarget};
pub use raft_store::RedbRaftStorage;
pub use wire::{
    Anchor, AnchorPeer, CnodeStatus, ConfChangeReq, CODE_INVALID_REQ, CODE_NOT_LEADER,
    CODE_RAFT_ERR, OP_CONF_CHANGE, OP_GET_MAP, OP_PROPOSE, OP_RAFT_STEP, OP_STATUS,
};
