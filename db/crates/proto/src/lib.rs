//! Wire protocol and Cap'n Proto codec for `morzedb`.
//!
//! Pure synchronous sans-IO Rust. Every decode validates `MAX_FRAME_BYTES`,
//! uses bounded `READER_OPTIONS`, and checks explicit `MAX_*` caps before
//! reserving any `Vec`.

#[cfg(bazel)]
pub use morzedb_rpc_capnp;
#[cfg(not(bazel))]
#[allow(dead_code, unused_parens, clippy::all)]
pub mod morzedb_rpc_capnp {
    include!(concat!(env!("OUT_DIR"), "/morzedb_rpc_capnp.rs"));
}

pub mod codec;

pub use codec::{
    decode_request, decode_request_envelope, decode_response, encode_request,
    encode_request_envelope, encode_response,
};

/// Current `morzedb` RPC protocol version carried on request envelopes.
pub const PROTOCOL_VERSION: u16 = 1;

/// `shinkansen` RPC op tag for `morzedb` Cap'n Proto frames.
pub const OP_MORZEDB_RPC: u8 = 0x40;

/// Maximum serialized wire frame size in bytes (4 MiB).
pub const MAX_FRAME_BYTES: usize = 4 * 1024 * 1024;
/// Maximum number of bound SQL parameters per request.
pub const MAX_PARAMS: usize = 1024;
/// Maximum number of statements per `ExecBatch` request/response.
pub const MAX_BATCH_STMTS: usize = 1024;
/// Maximum number of rows or KV pairs per paginated response.
pub const MAX_ROWS_PER_PAGE: usize = 10_000;
/// Maximum number of columns per query/tx_step response.
pub const MAX_COLUMNS: usize = 1024;
/// Maximum number of prefixes returned per skip-scan response.
pub const MAX_PREFIXES_PER_SKIP_SCAN: usize = 4_096;
/// Maximum number of outbox entries per batch.
pub const MAX_OUTBOX_BATCH: usize = 4_096;
/// Maximum number of outbox watermarks per `QueryOutbox` response.
pub const MAX_WATERMARKS: usize = 10_000;
/// Maximum number of route records per `syncRoutes` response.
pub const MAX_ROUTES_PER_PAGE: usize = 4_096;
/// Maximum number of table groups per `syncRoutes` response.
pub const MAX_TABLE_GROUPS: usize = 4_096;
/// Maximum authentication token length in bytes (4 KiB).
pub const MAX_AUTH_TOKEN_BYTES: usize = 4_096;
/// Maximum SQL string length in bytes (256 KiB).
pub const MAX_SQL_BYTES: usize = 256 * 1024;
/// Maximum key / cursor / target hash length in bytes (64 KiB).
pub const MAX_KEY_BYTES: usize = 64 * 1024;
/// Maximum value / blob / text payload length in bytes (4 MiB, `<= MAX_FRAME_BYTES`).
pub const MAX_VAL_BYTES: usize = 4 * 1024 * 1024;
/// Maximum short identifier / metadata text length in bytes (4 KiB).
pub const MAX_TEXT_FIELD_BYTES: usize = 4 * 1024;

/// Bounded Cap'n Proto reader options enforced on all untrusted wire frames.
pub const READER_OPTIONS: capnp::message::ReaderOptions = capnp::message::ReaderOptions {
    traversal_limit_in_words: Some(512 * 1024),
    nesting_limit: 64,
};

#[derive(Debug, thiserror::Error)]
pub enum ProtoError {
    #[error("frame too large: {len} bytes (max {max})")]
    FrameTooLarge { len: usize, max: usize },

    #[error("field '{field}' exceeds limit: {len} (max {max})")]
    LimitExceeded {
        field: &'static str,
        len: usize,
        max: usize,
    },

    #[error("invalid UTF-8 in '{field}': {source}")]
    InvalidUtf8 {
        field: &'static str,
        source: std::str::Utf8Error,
    },

    #[error("allocation failed for '{field}' ({count} items)")]
    OutOfMemory { field: &'static str, count: usize },

    #[error("trailing bytes after frame: {trailing} bytes")]
    TrailingBytes { trailing: usize },

    #[error("invalid encoding: {0}")]
    InvalidEncoding(String),

    #[error("capnp error: {0}")]
    Capnp(#[from] capnp::Error),

    #[error("capnp not-in-schema discriminant: {0}")]
    NotInSchema(#[from] capnp::NotInSchema),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ErrorCode {
    Ok,
    StaleEpoch,
    NotOwner,
    LeaseLost,
    ShardSplitting,
    TxExpired,
    Overloaded,
    InvalidArgument,
    SqlError,
    IoError,
    Unauthenticated,
    PermissionDenied,
    DataCorruption,
}

#[derive(Debug, Clone, PartialEq)]
pub enum SqlValue {
    Null,
    Int(i64),
    /// Raw IEEE-754 `f64` passthrough with no silent coercion or NaN canonicalization on the wire.
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}

#[derive(Debug, Clone, PartialEq)]
pub struct SqlRow {
    pub values: Vec<SqlValue>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KvPair {
    pub key: Vec<u8>,
    pub val: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardRouteInfo {
    pub shard_id: u64,
    pub group_id: u64,
    pub low_key: Vec<u8>,
    pub high_key: Vec<u8>,
    pub owner_node_id: u64,
    pub owner_addr: String,
    pub host_lease_epoch: u64,
    pub route_epoch: u64,
    pub size_bytes: u64,
    pub state: String,
    pub owner_lane: u16,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableGroupInfo {
    pub group_id: u64,
    pub group_name: String,
    pub shard_strategy: String,
    pub schema_version: u64,
    pub ddl_sql: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BatchStmt {
    pub sql: String,
    pub params: Vec<SqlValue>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchStmtResult {
    pub rows_affected: u64,
    pub last_insert_rowid: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboxWatermark {
    pub source_shard_id: u64,
    pub applied_seq: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RequestEnvelope {
    pub protocol_version: u16,
    pub deadline_ms: u64,
    pub request: RpcRequest,
}

impl RequestEnvelope {
    pub fn new(request: RpcRequest) -> Self {
        Self {
            protocol_version: PROTOCOL_VERSION,
            deadline_ms: 0,
            request,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboxEntry {
    pub outbox_seq: u64,
    pub op_kind: String,
    pub target_hash: Vec<u8>,
    pub delta: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SavepointOp {
    None,
    Begin(String),
    Release(String),
    RollbackTo(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RpcErrorPayload {
    pub code: ErrorCode,
    pub message: String,
    pub latest_route_epoch: u64,
    pub owner_node_id: u64,
    pub owner_addr: String,
}

#[derive(Debug, Clone, PartialEq)]
pub enum RpcRequest {
    Hello {
        auth_token: Vec<u8>,
        tenant_id: String,
    },
    Exec {
        shard_id: u64,
        route_epoch: u64,
        client_instance_id: u64,
        request_id: u64,
        sql: String,
        params: Vec<SqlValue>,
    },
    Query {
        shard_id: u64,
        route_epoch: u64,
        sql: String,
        params: Vec<SqlValue>,
        limit: u32,
        cursor: Vec<u8>,
    },
    TxBegin {
        shard_id: u64,
        route_epoch: u64,
        ttl_ms: u64,
    },
    TxStep {
        shard_id: u64,
        tx_id: u64,
        sql: String,
        params: Vec<SqlValue>,
        savepoint_op: SavepointOp,
    },
    TxCommit {
        shard_id: u64,
        tx_id: u64,
        client_instance_id: u64,
        request_id: u64,
    },
    TxRollback {
        shard_id: u64,
        tx_id: u64,
    },
    Ddl {
        group_name: String,
        ddl_sql: String,
        client_instance_id: u64,
        request_id: u64,
    },
    Split {
        shard_id: u64,
        split_key: Vec<u8>,
        client_instance_id: u64,
        request_id: u64,
    },
    Compact {
        shard_id: u64,
        cf_id: Option<u32>,
        force_rewrite_clamped: bool,
        major: bool,
    },
    ScanRange {
        shard_id: u64,
        route_epoch: u64,
        cf_id: u32,
        low_key: Vec<u8>,
        high_key: Vec<u8>,
        limit: u32,
    },
    SkipScanPrefixes {
        shard_id: u64,
        route_epoch: u64,
        cf_id: u32,
        prefix_len: u32,
        start_key: Vec<u8>,
        limit: u32,
    },
    OutboxApply {
        target_shard_id: u64,
        source_shard_id: u64,
        entries: Vec<OutboxEntry>,
    },
    TempPin {
        target_hash: Vec<u8>,
        ttl_ms: u64,
        client_instance_id: u64,
        request_id: u64,
    },
    SyncRoutes {
        since_route_epoch: u64,
        after_shard_id: u64,
        limit: u32,
    },
    Health,
    ExecBatch {
        shard_id: u64,
        route_epoch: u64,
        client_instance_id: u64,
        request_id: u64,
        statements: Vec<BatchStmt>,
    },
    QueryOutbox {
        shard_id: u64,
        limit: u32,
    },
    Drain {
        timeout_ms: u64,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub enum RpcResponse {
    Error(RpcErrorPayload),
    Hello {
        authenticated: bool,
        capabilities: u32,
        expires_at_ms: u64,
    },
    Exec {
        rows_affected: u64,
        last_insert_rowid: i64,
    },
    Query {
        columns: Vec<String>,
        rows: Vec<SqlRow>,
        next_cursor: Vec<u8>,
        has_more: bool,
    },
    TxBegin {
        tx_id: u64,
        expires_at_ms: u64,
    },
    TxStep {
        rows_affected: u64,
        columns: Vec<String>,
        rows: Vec<SqlRow>,
    },
    TxCommit {
        committed_seq: u64,
    },
    TxRollback,
    Ddl {
        schema_version: u64,
    },
    Split {
        left_shard_id: u64,
        right_shard_id: u64,
        route_epoch: u64,
    },
    Compact {
        files_compacted: u64,
        bytes_rewritten: u64,
    },
    ScanRange {
        pairs: Vec<KvPair>,
        has_more: bool,
    },
    SkipScanPrefixes {
        prefixes: Vec<Vec<u8>>,
        has_more: bool,
    },
    OutboxApply {
        applied_count: u64,
        last_seq: u64,
    },
    TempPin {
        expires_at_ms: u64,
    },
    SyncRoutes {
        routes: Vec<ShardRouteInfo>,
        latest_route_epoch: u64,
        next_route_epoch: u64,
        next_after_shard_id: u64,
        has_more: bool,
        table_groups: Vec<TableGroupInfo>,
    },
    Health {
        node_id: u64,
        shard_count: u32,
        uptime_ms: u64,
        status: String,
    },
    ExecBatch {
        results: Vec<BatchStmtResult>,
        tx_seq: u64,
    },
    QueryOutbox {
        pending_count: u64,
        max_outbox_seq: u64,
        watermarks: Vec<OutboxWatermark>,
    },
    Drain {
        drained_shards: u32,
        ok: bool,
    },
}
