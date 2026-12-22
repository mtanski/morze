//! Cluster control plane (`cnode`) core library.
//!
//! See `docs/design/cnode.md` for architecture, hierarchies, and phased rollout.

pub mod map;
pub mod placement;
pub mod raft_store;

pub use map::{
    ChunkId, ClusterMap, CnodeCommand, DeviceId, DeviceRecord, DeviceState, DriveCaps,
    FailureDomain, MapEpoch, MapError, NodeId, NodeRecord, NodeState, PgId, Pool, PoolId,
    PoolPolicy, ProtectionSpec,
};
pub use placement::{chunk_pg, place_chunk, rank_drives, PlacementError, PlacementTarget};
pub use raft_store::RedbRaftStorage;
