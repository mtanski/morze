//! `CoordClient` adapter backed by `morze_cnode_client::CnodeClient`.

use std::cell::RefCell;
use std::collections::BTreeMap;

use cnode::wire::Anchor;
use cnode::{ClusterMap, CnodeCommand, KvEntry, LeaseRecord, MapEpoch};
use morze_cnode_client::{CnodeClient, CnodeClientError};

use crate::traits::{CoordClient, CoordError};

/// Single-threaded [`CoordClient`] wrapping a `CnodeClient` in a `RefCell`.
pub struct CnodeCoordClient {
    inner: RefCell<CnodeClient>,
    cached_map: RefCell<Option<ClusterMap>>,
}

impl CnodeCoordClient {
    pub fn from_anchor(anchor: &Anchor) -> Result<Self, CnodeClientError> {
        let client = CnodeClient::from_anchor(anchor)?;
        Ok(Self {
            inner: RefCell::new(client),
            cached_map: RefCell::new(None),
        })
    }

    pub fn new(client: CnodeClient) -> Self {
        Self {
            inner: RefCell::new(client),
            cached_map: RefCell::new(None),
        }
    }
}

pub(crate) fn map_cnode_err(err: CnodeClientError) -> CoordError {
    match err {
        CnodeClientError::Rpc {
            code: cnode::wire::CODE_TXN_FAILED,
            message,
        } => CoordError::TxnFailed(message),
        CnodeClientError::Rpc {
            code: cnode::wire::CODE_LEASE_HELD,
            message,
        } => CoordError::LeaseHeld(message),
        other => CoordError::Unavailable(other.to_string()),
    }
}

impl CoordClient for CnodeCoordClient {
    fn get_map(&self) -> Result<ClusterMap, CoordError> {
        let mut cached = self.cached_map.borrow_mut();
        self.inner
            .borrow_mut()
            .sync_map(&mut cached)
            .map_err(map_cnode_err)?;
        cached
            .clone()
            .ok_or_else(|| CoordError::Unavailable("cnode sync_map returned empty map".into()))
    }

    fn propose(&self, cmd: CnodeCommand) -> Result<MapEpoch, CoordError> {
        self.inner
            .borrow_mut()
            .propose(&cmd)
            .map_err(map_cnode_err)
    }

    fn kv_get(&self, key: &str) -> Result<Option<KvEntry>, CoordError> {
        self.inner
            .borrow_mut()
            .kv_get(key)
            .map_err(map_cnode_err)
    }

    fn kv_list(&self, prefix: &str) -> Result<BTreeMap<String, KvEntry>, CoordError> {
        self.inner
            .borrow_mut()
            .kv_list(prefix)
            .map_err(map_cnode_err)
    }

    fn lease_get(&self, key: &str) -> Result<Option<LeaseRecord>, CoordError> {
        self.inner
            .borrow_mut()
            .lease_get(key)
            .map_err(map_cnode_err)
    }

    fn lease_list(&self, prefix: &str) -> Result<BTreeMap<String, LeaseRecord>, CoordError> {
        self.inner
            .borrow_mut()
            .lease_list(prefix)
            .map_err(map_cnode_err)
    }
}
