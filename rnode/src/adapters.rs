//! Concrete `cnode` and `snode` adapters for the sans-IO `rnode` repair engine.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::net::{IpAddr, SocketAddr};

use cnode::wire::{Anchor, CODE_LEASE_HELD, CODE_TXN_FAILED};
use cnode::{
    ChunkId, ClusterMap, CnodeCommand, DeviceId, KvEntry, LeaseRecord, MapEpoch, MapError, PoolId,
};
use morze_cnode_client::{CnodeClient, CnodeClientError};
use morze_snode_client::SnodeClient;

use crate::queue::{RepairCoord, RepairError};
use crate::worker::RepairStore;

const DEFAULT_LIST_LIMIT: u32 = 1024;

/// `RepairCoord` adapter backed by a live `CnodeClient`.
pub struct CnodeRepairCoord {
    client: RefCell<CnodeClient>,
    map: Option<ClusterMap>,
}

impl CnodeRepairCoord {
    pub fn new(mut client: CnodeClient) -> Result<Self, RepairError> {
        let map = client
            .get_map(0)
            .map_err(|e| RepairError::Execution(format!("cnode get_map failed: {e}")))?;
        Ok(Self {
            client: RefCell::new(client),
            map: Some(map),
        })
    }

    pub fn from_anchor(anchor: &Anchor) -> Result<Self, RepairError> {
        let client = CnodeClient::from_anchor(anchor)
            .map_err(|e| RepairError::Execution(format!("cnode connect failed: {e}")))?;
        Self::new(client)
    }

    fn sync_cached_map(&mut self, context: &str) -> Result<(), RepairError> {
        self.client
            .borrow_mut()
            .sync_map(&mut self.map)
            .map_err(|e| RepairError::Execution(format!("cnode sync_map {context} failed: {e}")))?;
        Ok(())
    }

    pub fn refresh(&mut self) -> Result<&ClusterMap, RepairError> {
        self.sync_cached_map("refresh")?;
        Ok(self.map.as_ref().expect("cached map present"))
    }

    pub fn client(&self) -> &RefCell<CnodeClient> {
        &self.client
    }
}

impl RepairCoord for CnodeRepairCoord {
    fn get_map(&self) -> &ClusterMap {
        self.map.as_ref().expect("cached map present")
    }

    fn propose(&mut self, cmd: CnodeCommand) -> Result<MapEpoch, RepairError> {
        let epoch = self
            .client
            .borrow_mut()
            .propose(&cmd)
            .map_err(|e| match e {
                CnodeClientError::Rpc {
                    code: CODE_LEASE_HELD,
                    ..
                } => RepairError::Map(MapError::LeaseHeld {
                    key: String::new(),
                    holder: 0,
                    until_ms: 0,
                }),
                CnodeClientError::Rpc {
                    code: CODE_TXN_FAILED,
                    message,
                } => RepairError::Map(MapError::TxnFailed(message)),
                other => RepairError::Execution(format!("cnode propose failed: {other}")),
            })?;
        // Incrementally sync cached ClusterMap so subsequent topology reads see committed state.
        self.sync_cached_map("after propose")?;
        Ok(epoch)
    }

    fn kv_get(&self, key: &str) -> Result<Option<KvEntry>, RepairError> {
        self.client
            .borrow_mut()
            .kv_get(key)
            .map_err(|e| RepairError::Execution(format!("cnode kv_get failed: {e}")))
    }

    fn kv_list(&self, prefix: &str) -> Result<BTreeMap<String, KvEntry>, RepairError> {
        self.client
            .borrow_mut()
            .kv_list(prefix)
            .map_err(|e| RepairError::Execution(format!("cnode kv_list failed: {e}")))
    }

    fn lease_get(&self, key: &str) -> Result<Option<LeaseRecord>, RepairError> {
        self.client
            .borrow_mut()
            .lease_get(key)
            .map_err(|e| RepairError::Execution(format!("cnode lease_get failed: {e}")))
    }

    fn lease_list(&self, prefix: &str) -> Result<BTreeMap<String, LeaseRecord>, RepairError> {
        self.client
            .borrow_mut()
            .lease_list(prefix)
            .map_err(|e| RepairError::Execution(format!("cnode lease_list failed: {e}")))
    }
}

/// `RepairStore` adapter backed by a live `SnodeClient`.
pub struct SnodeRepairStore {
    client: RefCell<SnodeClient>,
    pool_id: PoolId,
    device_addrs: BTreeMap<DeviceId, SocketAddr>,
}

impl SnodeRepairStore {
    pub fn new(client: SnodeClient, pool_id: PoolId) -> Self {
        let device_addrs = collect_device_addrs(client.map());
        Self {
            client: RefCell::new(client),
            pool_id,
            device_addrs,
        }
    }

    pub fn from_anchor(anchor: &Anchor, pool_id: PoolId) -> Result<Self, RepairError> {
        let client = SnodeClient::from_anchor(anchor)
            .map_err(|e| RepairError::Execution(format!("snode client init failed: {e}")))?;
        Ok(Self::new(client, pool_id))
    }

    pub fn pool_id(&self) -> PoolId {
        self.pool_id
    }

    pub fn update_from_map(&mut self, map: &ClusterMap) {
        if self.client.borrow().map().map_epoch != map.map_epoch {
            if let Err(e) = self.client.borrow_mut().refresh_map() {
                eprintln!("snode repair store: failed to refresh map: {e}");
            }
        }
        self.device_addrs = collect_device_addrs(map);
    }

    pub fn device_addr(&self, device_id: DeviceId) -> Option<SocketAddr> {
        self.device_addrs.get(&device_id).copied()
    }

    pub fn client(&self) -> &RefCell<SnodeClient> {
        &self.client
    }
}

impl RepairStore for SnodeRepairStore {
    fn list_device_chunks(
        &self,
        pool_id: PoolId,
        device_id: DeviceId,
    ) -> Result<Vec<ChunkId>, RepairError> {
        let Some(&addr) = self.device_addrs.get(&device_id) else {
            return Err(RepairError::Execution(format!(
                "unknown device {device_id} for pool {pool_id}"
            )));
        };
        let mut out = Vec::new();
        let mut cursor: ChunkId = 0;
        loop {
            let batch = self
                .client
                .borrow_mut()
                .list_device_chunks(addr, pool_id, cursor, DEFAULT_LIST_LIMIT)
                .map_err(|e| {
                    RepairError::Execution(format!(
                        "list_device_chunks failed on device {device_id} ({addr}) pool {pool_id}: {e}"
                    ))
                })?;
            if batch.is_empty() {
                break;
            }
            let last = *batch.last().expect("non-empty batch");
            let count = batch.len();
            out.extend(batch);
            if count < DEFAULT_LIST_LIMIT as usize || last == u128::MAX {
                break;
            }
            cursor = last + 1;
        }
        Ok(out)
    }

    fn get_from_device(
        &self,
        pool_id: PoolId,
        device_id: DeviceId,
        chunk_id: ChunkId,
    ) -> Option<Vec<u8>> {
        let &addr = self.device_addrs.get(&device_id)?;
        self.client
            .borrow_mut()
            .get_from_device(addr, pool_id, chunk_id)
            .ok()
    }

    fn get_range_from_device(
        &self,
        pool_id: PoolId,
        device_id: DeviceId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
    ) -> Option<Vec<u8>> {
        let &addr = self.device_addrs.get(&device_id)?;
        self.client
            .borrow_mut()
            .get_range_from_device(addr, pool_id, chunk_id, offset, len)
            .ok()
    }

    fn put_to_device(
        &mut self,
        pool_id: PoolId,
        device_id: DeviceId,
        chunk_id: ChunkId,
        data: &[u8],
    ) -> Result<(), RepairError> {
        let addr = *self
            .device_addrs
            .get(&device_id)
            .ok_or_else(|| RepairError::Execution(format!("unknown device_id {device_id}")))?;
        self.client
            .borrow_mut()
            .put_to_device(addr, pool_id, chunk_id, data)
            .map_err(|e| {
                RepairError::Execution(format!(
                    "put_to_device failed for pool {pool_id} device {device_id} chunk {chunk_id}: {e}"
                ))
            })
    }

    fn verify_chunk(
        &self,
        pool_id: PoolId,
        device_id: DeviceId,
        chunk_id: ChunkId,
        expected: &[u8],
    ) -> bool {
        match self.get_from_device(pool_id, device_id, chunk_id) {
            Some(actual) => actual == expected,
            None => false,
        }
    }
}

fn collect_device_addrs(map: &ClusterMap) -> BTreeMap<DeviceId, SocketAddr> {
    let mut addrs = BTreeMap::new();
    for node in map.nodes.values() {
        for dev in node.devices.values() {
            if let Some(addr) = parse_device_addr(&node.addr, dev.udp_port) {
                addrs.insert(dev.device_id, addr);
            }
        }
    }
    addrs
}

fn parse_device_addr(host: &str, port: u16) -> Option<SocketAddr> {
    if let Ok(ip) = host.parse::<IpAddr>() {
        return Some(SocketAddr::new(ip, port));
    }
    if let Ok(mut sock) = host.parse::<SocketAddr>() {
        sock.set_port(port);
        return Some(sock);
    }
    None
}
