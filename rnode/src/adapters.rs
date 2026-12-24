//! Concrete `cnode` and `snode` adapters for the sans-IO `rnode` repair engine.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::net::{IpAddr, SocketAddr};

use cnode::wire::{Anchor, CODE_LEASE_HELD, CODE_TXN_FAILED};
use cnode::{
    ChunkId, ClusterMap, CnodeCommand, DeviceId, KvEntry, KvListResp, LeaseRecord, MapEpoch,
    MapError, PgId, PoolId,
};
use morze_cnode_client::{CnodeClient, CnodeClientError};
use morze_snode_client::{SnodeClient, SnodeClientError, CODE_NOT_FOUND};

use crate::queue::{RepairCoord, RepairError};
use crate::worker::RepairStore;

const DEFAULT_LIST_LIMIT: usize = 1024;

/// `RepairCoord` adapter backed by a live `CnodeClient`.
pub struct CnodeRepairCoord {
    client: RefCell<CnodeClient>,
    map: Option<ClusterMap>,
    map_dirty: bool,
}

impl CnodeRepairCoord {
    pub fn new(mut client: CnodeClient) -> Result<Self, RepairError> {
        let map = client
            .get_map(0)
            .map_err(|e| RepairError::Execution(format!("cnode get_map failed: {e}")))?;
        Ok(Self {
            client: RefCell::new(client),
            map: Some(map),
            map_dirty: false,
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
        self.map_dirty = false;
        Ok(())
    }

    pub fn is_map_dirty(&self) -> bool {
        self.map_dirty
    }

    pub fn refresh_if_dirty(&mut self) -> Result<&ClusterMap, RepairError> {
        if self.map_dirty {
            self.sync_cached_map("refresh_if_dirty")?;
        }
        Ok(self.map.as_ref().expect("cached map present"))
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
        let cached_epoch = self.map.as_ref().map(|m| m.map_epoch).unwrap_or(0);
        if epoch > cached_epoch {
            self.map_dirty = true;
        }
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

    fn kv_list_page(
        &self,
        prefix: &str,
        cursor: &str,
        limit: u32,
    ) -> Result<KvListResp, RepairError> {
        self.client
            .borrow_mut()
            .kv_list_page(prefix, cursor, limit)
            .map_err(|e| RepairError::Execution(format!("cnode kv_list_page failed: {e}")))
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

    pub fn update_from_map(&mut self, map: &ClusterMap) -> Result<(), RepairError> {
        if self.client.borrow().map().map_epoch != map.map_epoch {
            self.client.borrow_mut().refresh_map().map_err(|e| {
                RepairError::Execution(format!("snode repair store refresh_map failed: {e}"))
            })?;
        }
        self.device_addrs = collect_device_addrs(map);
        Ok(())
    }

    pub fn device_addr(&self, device_id: DeviceId) -> Option<SocketAddr> {
        self.device_addrs.get(&device_id).copied()
    }

    pub fn client(&self) -> &RefCell<SnodeClient> {
        &self.client
    }
}

impl RepairStore for SnodeRepairStore {
    fn list_pg_chunks_from_device(
        &self,
        pool_id: PoolId,
        device_id: DeviceId,
        pg_id: PgId,
        pg_count: u64,
        encoding_filter: Option<u8>,
    ) -> Result<Vec<(ChunkId, u8)>, RepairError> {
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
                .list_pg_chunks_from_device(
                    addr,
                    pool_id,
                    pg_id,
                    pg_count,
                    encoding_filter,
                    cursor,
                    DEFAULT_LIST_LIMIT,
                )
                .map_err(|e| {
                    RepairError::Execution(format!(
                        "list_pg_chunks_from_device failed on device {device_id} ({addr}) pool {pool_id} pg {pg_id}: {e}"
                    ))
                })?;
            if batch.is_empty() {
                break;
            }
            let last = batch.last().expect("non-empty batch").0;
            let count = batch.len();
            out.extend(batch);
            if count < DEFAULT_LIST_LIMIT || last == u128::MAX {
                break;
            }
            cursor = last;
        }
        Ok(out)
    }

    fn get_from_device(
        &self,
        pool_id: PoolId,
        device_id: DeviceId,
        chunk_id: ChunkId,
    ) -> Result<Option<Vec<u8>>, RepairError> {
        let addr = *self.device_addrs.get(&device_id).ok_or_else(|| {
            RepairError::Execution(format!("unknown device {device_id} for pool {pool_id}"))
        })?;
        match self
            .client
            .borrow_mut()
            .get_from_device(addr, pool_id, chunk_id)
        {
            Ok(bytes) => Ok(Some(bytes)),
            Err(SnodeClientError::Rpc {
                code: CODE_NOT_FOUND,
                ..
            }) => Ok(None),
            Err(e) => Err(RepairError::Execution(format!(
                "get_from_device failed on device {device_id} ({addr}) pool {pool_id} chunk {chunk_id}: {e}"
            ))),
        }
    }

    fn get_versioned_from_device(
        &self,
        pool_id: PoolId,
        device_id: DeviceId,
        chunk_id: ChunkId,
    ) -> Result<Option<((u64, u32), Vec<u8>)>, RepairError> {
        let addr = *self.device_addrs.get(&device_id).ok_or_else(|| {
            RepairError::Execution(format!("unknown device {device_id} for pool {pool_id}"))
        })?;
        match self
            .client
            .borrow_mut()
            .get_versioned_from_device(addr, pool_id, chunk_id)
        {
            Ok(res) => Ok(Some(res)),
            Err(SnodeClientError::Rpc {
                code: CODE_NOT_FOUND,
                ..
            }) => Ok(None),
            Err(e) => Err(RepairError::Execution(format!(
                "get_versioned_from_device failed on device {device_id} ({addr}) pool {pool_id} chunk {chunk_id}: {e}"
            ))),
        }
    }

    fn get_range_from_device(
        &self,
        pool_id: PoolId,
        device_id: DeviceId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
    ) -> Result<Option<Vec<u8>>, RepairError> {
        let addr = *self.device_addrs.get(&device_id).ok_or_else(|| {
            RepairError::Execution(format!("unknown device {device_id} for pool {pool_id}"))
        })?;
        match self
            .client
            .borrow_mut()
            .get_range_from_device(addr, pool_id, chunk_id, offset, len)
        {
            Ok(bytes) => Ok(Some(bytes)),
            Err(SnodeClientError::Rpc {
                code: CODE_NOT_FOUND,
                ..
            }) => Ok(None),
            Err(e) => Err(RepairError::Execution(format!(
                "get_range_from_device failed on device {device_id} ({addr}) pool {pool_id} chunk {chunk_id} off {offset} len {len}: {e}"
            ))),
        }
    }

    fn put_to_device(
        &mut self,
        pool_id: PoolId,
        device_id: DeviceId,
        chunk_id: ChunkId,
        encoding_id: u8,
        data: &[u8],
    ) -> Result<(), RepairError> {
        let addr = *self
            .device_addrs
            .get(&device_id)
            .ok_or_else(|| RepairError::Execution(format!("unknown device_id {device_id}")))?;
        self.client
            .borrow_mut()
            .put_to_device(addr, pool_id, chunk_id, encoding_id, data)
            .map_err(|e| {
                RepairError::Execution(format!(
                    "put_to_device failed for pool {pool_id} device {device_id} chunk {chunk_id}: {e}"
                ))
            })
    }

    fn put_versioned_to_device(
        &mut self,
        pool_id: PoolId,
        device_id: DeviceId,
        chunk_id: ChunkId,
        ver_epoch: u64,
        ver_seq: u32,
        encoding_id: u8,
        data: &[u8],
    ) -> Result<(), RepairError> {
        let addr = *self
            .device_addrs
            .get(&device_id)
            .ok_or_else(|| RepairError::Execution(format!("unknown device_id {device_id}")))?;
        self.client
            .borrow_mut()
            .put_versioned_to_device(addr, pool_id, chunk_id, ver_epoch, ver_seq, encoding_id, data)
            .map_err(|e| {
                RepairError::Execution(format!(
                    "put_versioned_to_device failed for pool {pool_id} device {device_id} chunk {chunk_id}: {e}"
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
            Ok(Some(actual)) => actual == expected,
            Ok(None) | Err(_) => false,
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::UdpSocket;
    use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

    use cnode::wire::AnchorPeer;
    use cnode::{DeviceRecord, DeviceState, FailureDomain};
    use cnode_server::node::{CnodeConfig, CnodeServer};

    fn free_udp_port() -> u16 {
        UdpSocket::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    }

    #[test]
    fn cnode_repair_coord_marks_map_dirty_lazily_after_propose() {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let tmp = std::env::temp_dir().join(format!(
            "morze_rnode_coord_dirty_{}_{}",
            std::process::id(),
            nanos
        ));
        std::fs::create_dir_all(&tmp).unwrap();
        let port = free_udp_port();
        let anchor = Anchor {
            cluster_uuid: 0xC00D_0001,
            peers: vec![AnchorPeer {
                id: 1,
                addr: format!("127.0.0.1:{port}"),
                raft_secret: None,
            }],
            auth_token: None,
            raft_token: None,
        };
        let addr: SocketAddr = anchor.peers[0].addr.parse().unwrap();
        let mut handle = CnodeServer::spawn(CnodeConfig::new(
            1,
            anchor.clone(),
            tmp.join("cnode.redb"),
            addr,
        ))
        .unwrap();

        let mut client = CnodeClient::from_anchor(&anchor).unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Ok(st) = client.status() {
                if st.leader_id != 0 {
                    break;
                }
            }
            assert!(Instant::now() < deadline, "cnode failed to elect leader");
            std::thread::sleep(Duration::from_millis(25));
        }

        let mut coord = CnodeRepairCoord::new(client).unwrap();
        assert!(!coord.is_map_dirty());
        let initial_epoch = coord.get_map().map_epoch;

        let dev = DeviceRecord {
            device_id: 1,
            udp_port: 4001,
            caps: serde_json::from_str(
                r#"{"device_class":"Nvme","alloc_unit_bytes":4096,"lanes":1}"#,
            )
            .unwrap(),
            shard_count: 1,
            capacity_bytes: 1_000_000,
            used_bytes: 0,
            state: DeviceState::In,
            rdma: None,
        };
        let committed = coord
            .propose(CnodeCommand::RegisterNode {
                node_id: 1,
                addr: "127.0.0.1:5001".to_string(),
                failure_domain: FailureDomain(vec![("rack".to_string(), "r1".to_string())]),
                devices: vec![dev],
                lease_until_ms: 9_999_999_999_999,
            })
            .unwrap();
        assert!(committed > initial_epoch);
        assert!(coord.is_map_dirty());
        assert_eq!(coord.get_map().map_epoch, initial_epoch);

        let refreshed = coord.refresh_if_dirty().unwrap();
        assert_eq!(refreshed.map_epoch, committed);
        assert!(!coord.is_map_dirty());

        // Non-topology lease command does not mark map dirty.
        let now_ms = morze_cnode_client::unix_now_ms();
        let _ = coord
            .propose(CnodeCommand::AcquireLease {
                key: "rnode/leases/test".to_string(),
                owner: 1,
                lease_until_ms: now_ms.saturating_add(60_000),
                now_ms,
            })
            .unwrap();
        assert!(!coord.is_map_dirty());

        handle.stop();
        let _ = handle.join();
        let _ = std::fs::remove_dir_all(&tmp);
    }
}
