//! Synchronous Rust client for `morzedb`.
//!
//! Uses pure `std::net::TcpStream` with bounded per-owner connection pooling,
//! timeouts, pre-allocation frame length checks, shard route caching with
//! delta sync, and idempotent retries on stale routing or transient errors.

pub mod client;
pub mod error;
pub mod reactor_client;
pub mod router;
pub mod sansio;
#[cfg(feature = "tokio")]
pub mod tokio_client;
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
pub use reactor_client::{
    db_direct, db_routed, db_rpc, db_sync_routes, DbFiberOp, DbFiberOutcome, DbFiberReactor,
    DbReactorClient, FiberDbHandle,
};
pub use router::ShardRouter;
#[cfg(feature = "tokio")]
pub use tokio_client::{AsyncMorzeDb, AsyncPartitionHandle, AsyncTransaction};
pub use transport::{ClusterHealth, RpcTransport, TcpTransport};
pub use types::{
    encode_partition_key, encode_partition_key_into, FromRow, FromSql, Row, ToSql,
};

/// Generates a non-zero initial `request_id` seed mixed from wall clock time,
/// process ID, and randomized hash state so client restarts do not reuse
/// recent low request IDs against server idempotency caches.
pub(crate) fn initial_request_id_seed() -> u64 {
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    static COUNTER: AtomicU64 = AtomicU64::new(1);

    let now_nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let pid = u64::from(std::process::id());
    let seq = COUNTER.fetch_add(1, Ordering::Relaxed);

    let mut hasher = RandomState::new().build_hasher();
    hasher.write_u128(now_nanos);
    hasher.write_u64(pid);
    hasher.write_u64(seq);
    let mixed = hasher.finish()
        ^ (now_nanos as u64)
        ^ ((now_nanos >> 64) as u64).rotate_left(17)
        ^ pid.rotate_left(32)
        ^ seq.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    if mixed == 0 {
        1
    } else {
        mixed
    }
}
