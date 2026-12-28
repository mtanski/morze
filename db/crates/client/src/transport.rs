//! Blocking `shinkansen` UDP peer pool (`OP_MORZEDB_RPC = 0x40`) backed by
//! [`DbPeerCore<BatchIoUring>`].

use std::net::SocketAddr;
use std::time::Duration;

use morze_client_core::now_ms;
use morzedb_proto::{RpcRequest, RpcResponse};

use crate::config::DEFAULT_REQUEST_TIMEOUT;
use crate::error::DbClientError;
use crate::peer_core::DbPeerCore;
use crate::types::{decode_hello, HelloInfo};
use crate::DefaultBlockingBearer;

/// Manages `shinkansen` UDP sessions with one-time `Hello` auth and bounded
/// re-authentication on server-side eviction using a shared ring per address family.
pub struct ShinkansenPeerPool {
    core: DbPeerCore<DefaultBlockingBearer>,
    tenant_id: String,
    auth_token: Option<Vec<u8>>,
}

impl ShinkansenPeerPool {
    /// Create a new empty peer pool.
    pub fn new(
        tenant_id: String,
        auth_token: Option<Vec<u8>>,
        transport_auth_token: Option<Vec<u8>>,
    ) -> Self {
        let core = DbPeerCore::new_default(
            tenant_id.clone(),
            auth_token.clone(),
            transport_auth_token,
            DEFAULT_REQUEST_TIMEOUT,
        );
        Self {
            core,
            tenant_id,
            auth_token,
        }
    }

    /// Returns `true` if a live session exists for `addr`.
    pub fn contains(&self, addr: SocketAddr) -> bool {
        self.core.contains(addr)
    }

    /// Returns `true` if `addr` currently holds a cached authenticated session.
    pub fn is_authenticated(&self, addr: SocketAddr) -> bool {
        self.core.is_authenticated(addr, now_ms())
    }

    /// Drop and evict any cached session for `addr`.
    pub fn evict(&mut self, addr: SocketAddr) {
        self.core.evict(addr);
    }

    /// Explicitly establish a session and authenticate once with `Hello`.
    pub fn authenticate_peer(
        &mut self,
        addr: SocketAddr,
        timeout: Duration,
    ) -> Result<HelloInfo, DbClientError> {
        let req = RpcRequest::Hello {
            auth_token: self.auth_token.clone().unwrap_or_default(),
            tenant_id: self.tenant_id.clone(),
        };
        let res = self.core.call_blocking(addr, &req, timeout, false);
        let info = match res.and_then(decode_hello) {
            Ok(info) if info.authenticated => info,
            Ok(_) => {
                self.evict(addr);
                return Err(DbClientError::Unauthenticated(
                    "server rejected Hello handshake".to_string(),
                ));
            }
            Err(err) => {
                self.evict(addr);
                return Err(err);
            }
        };
        Ok(info)
    }

    /// Send one [`RpcRequest`] to `addr`, automatically performing one-time
    /// `Hello` authentication when `require_auth` is `true` and an auth token
    /// is configured.
    pub fn call(
        &mut self,
        addr: SocketAddr,
        req: RpcRequest,
        timeout: Duration,
        require_auth: bool,
    ) -> Result<RpcResponse, DbClientError> {
        self.core.call_blocking(addr, &req, timeout, require_auth)
    }
}
