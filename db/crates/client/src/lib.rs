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
    ClientConfig, InteractiveTx, MorzeDb, PartitionHandle, PreparedStmt, RangeScanIter,
    SavepointGuard, SkipScanIter, TxBatch,
};
pub use error::MorzeDbError;
pub use morzedb_proto::{KvPair, ShardRouteInfo, SqlValue};
pub use router::ShardRouter;
pub use transport::{ClusterHealth, RpcTransport, TcpTransport};
pub use types::{FromRow, FromSql, Row, ToSql};
