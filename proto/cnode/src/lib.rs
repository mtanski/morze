//! Protocol, map, placement, and KV definitions for `cnode`.
//!
//! See `docs/architecture/cnode.md` for architecture, hierarchies, and phased rollout.

#[cfg(bazel)]
pub use cnode_capnp;
#[cfg(not(bazel))]
#[allow(dead_code, unused_parens, clippy::all)]
pub mod cnode_capnp {
    include!(concat!(env!("OUT_DIR"), "/cnode_capnp.rs"));
}

pub mod capnp_codec;
pub mod chunk_alloc;
pub mod kv;
pub mod map;
pub mod placement;
pub mod placement_index;
pub mod state;
pub mod wire;

pub use capnp_codec::{
    GetMapBody, GetMapReq, GetMapResp, KvGetReq, KvGetResp, KvListReq, KvListResp, LeaseGetReq,
    LeaseGetResp, LeaseListReq, LeaseListResp,
};
pub use chunk_alloc::{
    chunk_instance_id, chunk_kind, chunk_placement_set_hint, chunk_seq, encode_chunk_id,
    AtomicChunkIdAllocator, ChunkIdAllocator, ChunkIdRange, ChunkKind,
};
pub use diskio::{DeviceClass, FlushPolicy};
pub use kv::{KvCompare, KvEntry, KvOp, LeaseRecord};

pub use map::{
    validate_pg_count, ChunkId, ClusterMap, CnodeCommand, DeviceId, DeviceRecord, DeviceState,
    DriveCaps, FailureDomain, MapDelta, MapEpoch, MapError, NodeId, NodeRecord, NodeState, PgId,
    Pool, PoolId, PoolPolicy, ProtectionSpec, RdmaCaps, RdmaTransport, MAX_POOL_PG_COUNT,
};
pub use morze_placement::DomainConstraint;
pub use placement::{
    assess_pool_feasibility, chunk_pg, chunk_shard, place_chunk, rank_drives, FeasibilitySeverity,
    PlacementError, PlacementTarget, PoolFeasibility, ProtectionFeasibility,
};
pub use placement_index::{
    rank_drives_indexed, rank_drives_indexed_into, rank_ideal_drives_indexed, PlacementIndex,
    PlacementScratch,
};
pub use state::{CnodeState, ProposeEnvelope, MAX_APPLIED_PROPOSALS};
pub use wire::{
    Anchor, AnchorPeer, CnodeStatus, ConfChangeReq, CODE_DEVICE_NOT_FOUND, CODE_INVALID_ARG,
    CODE_INVALID_REQ, CODE_LEASE_HELD, CODE_NODE_NOT_FOUND, CODE_NOT_LEADER, CODE_POOL_EXISTS,
    CODE_POOL_NOT_FOUND, CODE_RAFT_ERR, CODE_TXN_FAILED, CODE_VERSION_MISMATCH,
    MORZE_PROTOCOL_VERSION, OP_CONF_CHANGE, OP_GET_MAP, OP_KV_GET, OP_KV_LIST, OP_LEASE_GET,
    OP_LEASE_LIST, OP_PROPOSE, OP_RAFT_SNAP_CHUNK, OP_RAFT_STEP, OP_STATUS,
};
