use std::io::ErrorKind;

use morzedb_proto::{ErrorCode, ProtoError, RpcErrorPayload};

/// Structured error type returned by `morzedb-client`.
#[derive(Debug, thiserror::Error)]
pub enum MorzeDbError {
    #[error("stale route epoch (latest={latest_route_epoch}, owner={owner_addr})")]
    StaleEpoch {
        latest_route_epoch: u64,
        owner_addr: String,
    },

    #[error("not shard owner (owner_node_id={owner_node_id}, owner={owner_addr})")]
    NotOwner {
        owner_node_id: u64,
        owner_addr: String,
    },

    #[error("host lease lost: {0}")]
    LeaseLost(String),

    #[error("shard is splitting: {0}")]
    ShardSplitting(String),

    #[error("transaction expired: {0}")]
    TxExpired(String),

    #[error("server overloaded: {0}")]
    Overloaded(String),

    #[error("request timed out: {0}")]
    Timeout(String),

    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    #[error("sql error: {message}")]
    SqlError { message: String },

    #[error("type mismatch on column '{column}': expected {expected}, got {got}")]
    TypeMismatch {
        column: String,
        expected: &'static str,
        got: &'static str,
    },

    #[error("query returned no rows")]
    NoRows,

    #[error("query returned more than one row")]
    TooManyRows,

    #[error("no route found for group '{group}' (key len={})", key.len())]
    NoRoute { group: String, key: Vec<u8> },

    #[error("protocol error: {0}")]
    Proto(#[from] ProtoError),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("unauthenticated: {0}")]
    Unauthenticated(String),

    #[error("permission denied: {0}")]
    PermissionDenied(String),

    #[error("data corruption: {0}")]
    DataCorruption(String),

    #[error("cluster error: {0}")]
    Cluster(String),
}

impl MorzeDbError {
    /// Returns `true` if the operation may succeed if retried.
    pub fn is_retryable(&self) -> bool {
        match self {
            MorzeDbError::StaleEpoch { .. }
            | MorzeDbError::NotOwner { .. }
            | MorzeDbError::LeaseLost(_)
            | MorzeDbError::ShardSplitting(_)
            | MorzeDbError::Timeout(_) => true,
            MorzeDbError::Io(err) => is_transient_io(err),
            MorzeDbError::TxExpired(_)
            | MorzeDbError::Overloaded(_)
            | MorzeDbError::InvalidArgument(_)
            | MorzeDbError::SqlError { .. }
            | MorzeDbError::TypeMismatch { .. }
            | MorzeDbError::NoRows
            | MorzeDbError::TooManyRows
            | MorzeDbError::NoRoute { .. }
            | MorzeDbError::Proto(_)
            | MorzeDbError::Unauthenticated(_)
            | MorzeDbError::PermissionDenied(_)
            | MorzeDbError::DataCorruption(_)
            | MorzeDbError::Cluster(_) => false,
        }
    }

    /// Returns `true` if cached shard routes should be refreshed before retrying.
    pub(crate) fn needs_route_refresh(&self) -> bool {
        match self {
            MorzeDbError::StaleEpoch { .. }
            | MorzeDbError::NotOwner { .. }
            | MorzeDbError::LeaseLost(_)
            | MorzeDbError::ShardSplitting(_)
            | MorzeDbError::NoRoute { .. } => true,
            MorzeDbError::Io(err) => is_transient_io(err),
            MorzeDbError::Timeout(_) => true,
            _ => false,
        }
    }

    /// Converts a wire-level `RpcErrorPayload` into a structured `MorzeDbError`.
    pub fn from_rpc_error(payload: RpcErrorPayload) -> Self {
        match payload.code {
            ErrorCode::StaleEpoch => MorzeDbError::StaleEpoch {
                latest_route_epoch: payload.latest_route_epoch,
                owner_addr: payload.owner_addr,
            },
            ErrorCode::NotOwner => MorzeDbError::NotOwner {
                owner_node_id: payload.owner_node_id,
                owner_addr: payload.owner_addr,
            },
            ErrorCode::LeaseLost => MorzeDbError::LeaseLost(payload.message),
            ErrorCode::ShardSplitting => MorzeDbError::ShardSplitting(payload.message),
            ErrorCode::TxExpired => MorzeDbError::TxExpired(payload.message),
            ErrorCode::Overloaded => MorzeDbError::Overloaded(payload.message),
            ErrorCode::InvalidArgument => MorzeDbError::InvalidArgument(payload.message),
            ErrorCode::SqlError => MorzeDbError::SqlError {
                message: payload.message,
            },
            ErrorCode::IoError => MorzeDbError::Cluster(format!("io error: {}", payload.message)),
            ErrorCode::Unauthenticated => MorzeDbError::Unauthenticated(payload.message),
            ErrorCode::PermissionDenied => MorzeDbError::PermissionDenied(payload.message),
            ErrorCode::DataCorruption => MorzeDbError::DataCorruption(payload.message),
            ErrorCode::Ok => MorzeDbError::Cluster("unexpected OK error payload".to_string()),
        }
    }
}

pub(crate) fn is_transient_io(err: &std::io::Error) -> bool {
    matches!(
        err.kind(),
        ErrorKind::ConnectionReset
            | ErrorKind::ConnectionAborted
            | ErrorKind::ConnectionRefused
            | ErrorKind::BrokenPipe
            | ErrorKind::UnexpectedEof
            | ErrorKind::TimedOut
            | ErrorKind::WouldBlock
            | ErrorKind::Interrupted
            | ErrorKind::NotConnected
    )
}
