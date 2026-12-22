//! Cluster control plane (`cnode`) core library.
//!
//! See `docs/architecture/cnode.md` for architecture, hierarchies, and phased rollout.

pub mod node;
pub mod raft_store;

pub use morze_cnode_proto::*;
pub use morze_cnode_proto::{kv, map, placement, wire};
pub use node::{
    CnodeConfig, CnodeCounters, CnodeHandle, CnodeServer, CNODE_COUNTER_DEFS,
    CNODE_CTR_RAFT_INBOUND_QUEUE_DROPS, CNODE_CTR_RAFT_OUTBOUND_QUEUE_DROPS,
    CNODE_CTR_RAFT_OUTBOUND_SUBMIT_ERRORS, CNODE_CTR_RAFT_STEP_DECODE_ERRORS,
    CNODE_CTR_RAFT_UNKNOWN_PEER_DROPS,
};
pub use raft_store::RedbRaftStorage;
