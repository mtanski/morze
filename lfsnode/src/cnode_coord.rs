//! `CoordClient` adapter backed by `morze_cnode_client::CnodeClient`.

use std::cell::RefCell;

use cnode::wire::Anchor;
use cnode::{ClusterMap, CnodeCommand, MapEpoch};
use morze_cnode_client::{CnodeClient, CnodeClientError};

use crate::traits::{CoordClient, CoordError};

/// Single-threaded [`CoordClient`] wrapping a `CnodeClient` in a `RefCell`.
pub struct CnodeCoordClient {
    inner: RefCell<CnodeClient>,
}

impl CnodeCoordClient {
    pub fn from_anchor(anchor: &Anchor) -> Result<Self, CnodeClientError> {
        let client = CnodeClient::from_anchor(anchor)?;
        Ok(Self {
            inner: RefCell::new(client),
        })
    }

    pub fn new(client: CnodeClient) -> Self {
        Self {
            inner: RefCell::new(client),
        }
    }
}

impl CoordClient for CnodeCoordClient {
    fn get_map(&self) -> Result<ClusterMap, CoordError> {
        self.inner
            .borrow_mut()
            .get_map(0)
            .map_err(|e| CoordError::Unavailable(e.to_string()))
    }

    fn propose(&self, cmd: CnodeCommand) -> Result<MapEpoch, CoordError> {
        self.inner
            .borrow_mut()
            .propose(&cmd)
            .map_err(|e| CoordError::Unavailable(e.to_string()))
    }

    fn kv_get(&self, key: &str) -> Result<Option<cnode::KvEntry>, CoordError> {
        self.inner
            .borrow_mut()
            .kv_get(key)
            .map_err(|e| CoordError::Unavailable(e.to_string()))
    }

    fn kv_list(
        &self,
        prefix: &str,
    ) -> Result<std::collections::BTreeMap<String, cnode::KvEntry>, CoordError> {
        self.inner
            .borrow_mut()
            .kv_list(prefix)
            .map_err(|e| CoordError::Unavailable(e.to_string()))
    }

    fn lease_get(&self, key: &str) -> Result<Option<cnode::LeaseRecord>, CoordError> {
        self.inner
            .borrow_mut()
            .lease_get(key)
            .map_err(|e| CoordError::Unavailable(e.to_string()))
    }

    fn lease_list(
        &self,
        prefix: &str,
    ) -> Result<std::collections::BTreeMap<String, cnode::LeaseRecord>, CoordError> {
        self.inner
            .borrow_mut()
            .lease_list(prefix)
            .map_err(|e| CoordError::Unavailable(e.to_string()))
    }
}
