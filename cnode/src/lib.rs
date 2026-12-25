//! Cluster control plane (`cnode`) core library.
//!
//! See `docs/architecture/cnode.md` for architecture, hierarchies, and phased rollout.

pub mod node;
pub mod raft_store;

pub use morze_cnode_proto::*;
pub use morze_cnode_proto::{kv, map, placement, wire};
pub use node::{CnodeConfig, CnodeHandle, CnodeServer};
pub use raft_store::RedbRaftStorage;
