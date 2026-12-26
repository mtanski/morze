//! Synchronous Rust client for `morzedb`.
//!
//! Uses pure `std::net::TcpStream` with bounded per-owner connection pooling,
//! timeouts, pre-allocation frame length checks, shard route caching with
//! delta sync, and idempotent retries on stale routing or transient errors.

pub mod client;
pub mod error;
pub mod router;
pub mod transport;
pub mod types;

pub use client::{
    ClientConfig, CompactResult, DrainResult, ExecBatchResult, InteractiveTx, MorzeDb,
    PartitionHandle, PreparedStmt, QueryOutboxResult, RangeScanIter, SavepointGuard, SkipScanIter,
    TxBatch,
};
pub use error::MorzeDbError;
pub use morze_cnode_proto::wire::AnchorPeer;
pub use morzedb_proto::{
    BatchStmtResult, KvPair, OutboxWatermark, ShardRouteInfo, SqlValue, TableGroupInfo,
};
pub use router::ShardRouter;
pub use transport::{ClusterHealth, RpcTransport, TcpTransport};
pub use types::{
    encode_partition_key, encode_partition_key_into, FromRow, FromSql, Row, ToSql,
};
