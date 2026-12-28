//! Client library for `morzedb` over unified `shinkansen` UDP (`OP_MORZEDB_RPC`).
//!
//! Provides three execution models sharing the same routing, auth, and error types:
//! - [`MorzeDbClient`] (blocking synchronous client with [`TxHandle`])
//! - [`FiberDbReactor`] / [`FiberDbClient`] (single-threaded stackful fiber client
//!   sharing a caller-owned `Arc<laneio::Ring>`)
//! - [`TokioDbClient`] (`feature = "tokio"`, native async client driving
//!   [`peer_core::DbPeerCore`] over `tokio::net::UdpSocket`)

pub mod client;
pub mod config;
pub mod error;
#[cfg(feature = "fiber")]
pub mod fiber;
#[cfg(feature = "fiber")]
mod fiber_client;
mod op_machine;
pub mod peer_core;
pub mod router;
#[cfg(feature = "tokio")]
pub mod tokio_client;
pub mod transport;
pub mod tx;
pub mod types;

pub(crate) use morze_client_core::DefaultBlockingBearer;

#[cfg(feature = "iouring")]
pub(crate) type RingHandle = std::sync::Arc<laneio::Ring>;
#[cfg(not(feature = "iouring"))]
pub(crate) type RingHandle = ();

pub use client::{collect_query_pages, MorzeDbClient};
pub use config::{
    mint_client_instance_id, validate_tenant_id, DbClientConfig, RetryAction, RetryPolicy,
    DEFAULT_MAX_RETRIES, DEFAULT_REQUEST_TIMEOUT, DEFAULT_RETRY_BASE_BACKOFF,
    DEFAULT_RETRY_MAX_BACKOFF, DEFAULT_ROUTE_SYNC_LIMIT, DEFAULT_TX_TTL, MAX_TENANT_ID_LEN,
};
pub use error::DbClientError;
#[cfg(feature = "fiber")]
pub use fiber::{DbFiberOp, DbFiberOutcome, FiberDbClient, FiberDbReactor};
pub use peer_core::{DbPeerCompletion, DbPeerCore, DbPeerOpId};
pub use morzedb_proto::{
    BatchStmt, BatchStmtResult, ErrorCode, KvPair, OutboxWatermark, SavepointOp, ShardRouteInfo,
    SqlValue, TableGroupInfo, OP_MORZEDB_RPC,
};
pub use router::RouteTable;
#[cfg(feature = "tokio")]
pub use tokio_client::TokioDbClient;
pub use transport::ShinkansenPeerPool;
pub use tx::TxHandle;
pub use types::{
    BatchResult, CompactResult, DrainResult, ExecResult, HealthInfo, HelloInfo, OutboxStatus,
    QueryResult, Row, ScanRangeResult, SkipScanResult, SplitResult, SyncRoutesPage, TxStepResult,
};
