//! Typed error definitions for `morzedb-client`.

use std::time::Duration;

use morze_cnode_client::CnodeClientError;
use morzedb_proto::{ErrorCode, ProtoError, RpcErrorPayload};
use thiserror::Error;

/// Error type returned by `morzedb-client` operations.
#[derive(Debug, Clone, Error)]
pub enum DbClientError {
    #[error("unauthenticated: {0}")]
    Unauthenticated(String),

    #[error("permission denied: {0}")]
    PermissionDenied(String),

    #[error("stale route epoch (latest={latest_route_epoch}, owner={owner_node_id}@{owner_addr}): {message}")]
    StaleEpoch {
        message: String,
        latest_route_epoch: u64,
        owner_node_id: u64,
        owner_addr: String,
    },

    #[error("not shard owner (latest={latest_route_epoch}, owner={owner_node_id}@{owner_addr}): {message}")]
    NotOwner {
        message: String,
        latest_route_epoch: u64,
        owner_node_id: u64,
        owner_addr: String,
    },

    #[error("lease lost: {0}")]
    LeaseLost(String),

    #[error("shard splitting (latest={latest_route_epoch}, owner={owner_node_id}@{owner_addr}): {message}")]
    ShardSplitting {
        message: String,
        latest_route_epoch: u64,
        owner_node_id: u64,
        owner_addr: String,
    },

    #[error("transaction expired: {0}")]
    TxExpired(String),

    #[error("overloaded: {0}")]
    Overloaded(String),

    #[error("route sync error: {0}")]
    RouteSync(String),

    #[error("transport error: {0}")]
    Transport(String),

    #[error("request timed out after {0:?}")]
    Timeout(Duration),

    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    #[error("sql error: {0}")]
    SqlError(String),

    #[error("io error: {0}")]
    IoError(String),

    #[error("data corruption: {0}")]
    DataCorruption(String),

    #[error("protocol error: {0}")]
    Protocol(String),
}

impl DbClientError {
    /// Convert a wire [`RpcErrorPayload`] into a typed [`DbClientError`].
    pub fn from_rpc_error(payload: RpcErrorPayload) -> Self {
        match payload.code {
            ErrorCode::Ok => Self::Protocol(format!(
                "server returned ErrorCode::Ok inside error payload: {}",
                payload.message
            )),
            ErrorCode::StaleEpoch => Self::StaleEpoch {
                message: payload.message,
                latest_route_epoch: payload.latest_route_epoch,
                owner_node_id: payload.owner_node_id,
                owner_addr: payload.owner_addr,
            },
            ErrorCode::NotOwner => Self::NotOwner {
                message: payload.message,
                latest_route_epoch: payload.latest_route_epoch,
                owner_node_id: payload.owner_node_id,
                owner_addr: payload.owner_addr,
            },
            ErrorCode::LeaseLost => Self::LeaseLost(payload.message),
            ErrorCode::ShardSplitting => Self::ShardSplitting {
                message: payload.message,
                latest_route_epoch: payload.latest_route_epoch,
                owner_node_id: payload.owner_node_id,
                owner_addr: payload.owner_addr,
            },
            ErrorCode::TxExpired => Self::TxExpired(payload.message),
            ErrorCode::Overloaded => Self::Overloaded(payload.message),
            ErrorCode::InvalidArgument => Self::InvalidArgument(payload.message),
            ErrorCode::SqlError => Self::SqlError(payload.message),
            ErrorCode::IoError => Self::IoError(payload.message),
            ErrorCode::Unauthenticated => Self::Unauthenticated(payload.message),
            ErrorCode::PermissionDenied => Self::PermissionDenied(payload.message),
            ErrorCode::DataCorruption => Self::DataCorruption(payload.message),
        }
    }

    /// Returns `true` for errors that indicate stale client routing metadata.
    pub fn is_routing_error(&self) -> bool {
        matches!(
            self,
            Self::StaleEpoch { .. } | Self::NotOwner { .. } | Self::ShardSplitting { .. }
        )
    }

    /// Returns `true` when the server signaled transient overload/contention.
    pub fn is_overloaded(&self) -> bool {
        matches!(self, Self::Overloaded(_))
    }

    /// Returns `true` when the error is eligible for bounded client retry.
    pub fn is_retryable(&self) -> bool {
        self.is_routing_error() || self.is_overloaded()
    }

    /// Returns `true` when the peer rejected the request as unauthenticated.
    pub fn is_unauthenticated(&self) -> bool {
        matches!(self, Self::Unauthenticated(_))
    }

    /// Returns `true` when a transport session likely dropped or timed out.
    pub fn is_session_drop(&self) -> bool {
        matches!(self, Self::Transport(_) | Self::Timeout(_))
    }

    pub(crate) fn should_abort_route_refresh(&self) -> bool {
        matches!(self, Self::Unauthenticated(_) | Self::PermissionDenied(_))
    }

    /// Returns the `(owner_node_id, owner_addr)` hint if carried by a routing error.
    pub fn owner_hint(&self) -> Option<(u64, &str)> {
        match self {
            Self::StaleEpoch {
                owner_node_id,
                owner_addr,
                ..
            }
            | Self::NotOwner {
                owner_node_id,
                owner_addr,
                ..
            }
            | Self::ShardSplitting {
                owner_node_id,
                owner_addr,
                ..
            } if !owner_addr.is_empty() => Some((*owner_node_id, owner_addr.as_str())),
            _ => None,
        }
    }
}

impl From<ProtoError> for DbClientError {
    fn from(err: ProtoError) -> Self {
        Self::Protocol(err.to_string())
    }
}

impl From<std::io::Error> for DbClientError {
    fn from(err: std::io::Error) -> Self {
        Self::IoError(err.to_string())
    }
}

impl From<CnodeClientError> for DbClientError {
    fn from(err: CnodeClientError) -> Self {
        Self::RouteSync(format!("cnode error: {err}"))
    }
}
