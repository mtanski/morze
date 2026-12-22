//! Protection-dispatch operations, pool/device listing, and direct device
//! RPC helpers for [`SnodeClient`].

use std::collections::BTreeSet;
use std::net::{IpAddr, SocketAddr};

use cnode::map::{ChunkId, PoolId, ProtectionSpec};

use crate::{
    decode_list_response, encode_key_payload, ensure_replicate, full_replica_count,
    next_pool_list_cursor, write_get_range_payload, write_put_payload, SnodeClient,
    SnodeClientError, CODE_STALE_EPOCH, OP_POOL_DELETE, OP_POOL_GET, OP_POOL_GET_RANGE,
    OP_POOL_LIST, OP_POOL_PUT,
};

const OVERLOADED_RETRY_MAX: usize = 8;

fn is_overloaded_err(err: &SnodeClientError) -> bool {
    matches!(
        err,
        SnodeClientError::Rpc { code, .. }
            if *code == shinkansen::rpc::dispatch::CODE_OVERLOADED
    )
}

fn sleep_overloaded_backoff(attempt: usize) {
    let ms = (1u64 << attempt.min(4)).min(20);
    std::thread::sleep(std::time::Duration::from_millis(ms));
}

impl SnodeClient {
    /// Dispatch PUT on [`ProtectionSpec::Replicate`], returning `degraded = true`
    /// when fewer than `full_n` targets acknowledged.
    pub fn put_protected_checked(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
        protection: &ProtectionSpec,
    ) -> Result<bool, SnodeClientError> {
        ensure_replicate(protection)?;
        let full_n = full_replica_count(protection);
        let acked = self.put_replicated(pool_id, chunk_id, data, protection)?;
        Ok(acked < full_n)
    }

    /// Dispatch PUT on [`ProtectionSpec::Replicate`].
    pub fn put_protected(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
        protection: &ProtectionSpec,
    ) -> Result<usize, SnodeClientError> {
        ensure_replicate(protection)?;
        self.put_replicated(pool_id, chunk_id, data, protection)
    }

    /// Dispatch GET on [`ProtectionSpec::Replicate`].
    pub fn get_protected(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
    ) -> Result<Vec<u8>, SnodeClientError> {
        ensure_replicate(protection)?;
        self.get_replicated(pool_id, chunk_id, protection)
    }

    /// Dispatch byte-range GET on [`ProtectionSpec::Replicate`].
    pub fn get_range_protected(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
        protection: &ProtectionSpec,
    ) -> Result<Vec<u8>, SnodeClientError> {
        ensure_replicate(protection)?;
        self.get_range_replicated(pool_id, chunk_id, offset, len, protection)
    }

    /// Dispatch DELETE on [`ProtectionSpec::Replicate`].
    pub fn delete_protected(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
    ) -> Result<usize, SnodeClientError> {
        ensure_replicate(protection)?;
        self.delete_replicated(pool_id, chunk_id, protection)
    }

    /// List chunk IDs stored on a single `snode` device for `pool_id`.
    ///
    /// On multi-lane devices each lane owns a disjoint subset of shards, so
    /// every lane is queried and the results are merged in ascending `u128`
    /// order, capped at `limit`.
    pub fn list_pool_chunks(
        &mut self,
        addr: SocketAddr,
        pool_id: PoolId,
        cursor: ChunkId,
        limit: u32,
    ) -> Result<Vec<ChunkId>, SnodeClientError> {
        let mut payload = [0u8; 24];
        payload[0..4].copy_from_slice(&pool_id.to_le_bytes());
        payload[4..20].copy_from_slice(&cursor.to_le_bytes());
        payload[20..24].copy_from_slice(&limit.to_le_bytes());
        let lanes = self.lanes_for_addr(addr);
        if lanes <= 1 {
            return self.call_list_lane(addr, 0, &payload);
        }
        let mut merged: BTreeSet<ChunkId> = BTreeSet::new();
        for lane in 0..lanes {
            let page = self.call_list_lane(addr, lane, &payload)?;
            merged.extend(page);
        }
        Ok(merged.into_iter().take(limit as usize).collect())
    }

    fn call_list_lane(
        &mut self,
        addr: SocketAddr,
        lane: u8,
        payload: &[u8; 24],
    ) -> Result<Vec<ChunkId>, SnodeClientError> {
        for attempt in 0..OVERLOADED_RETRY_MAX {
            match self.call_addr((addr, lane), OP_POOL_LIST, self.map.map_epoch, payload) {
                Ok(body) => return decode_list_response(&body),
                Err(ref e) if is_overloaded_err(e) && attempt + 1 < OVERLOADED_RETRY_MAX => {
                    sleep_overloaded_backoff(attempt);
                }
                Err(e) => return Err(e),
            }
        }
        unreachable!()
    }

    /// Return the sorted, deduplicated union of all chunk IDs in `pool_id` across
    /// every matching non-`Out` device in the cluster.
    ///
    /// Fails closed if any matching device belongs to a `Down` node or is unreachable.
    pub fn list_all_pool_chunks(
        &mut self,
        pool_id: PoolId,
    ) -> Result<Vec<ChunkId>, SnodeClientError> {
        const PAGE_LIMIT: u32 = 1024;
        self.refresh_map()?;

        let pool_policy = self
            .map
            .pools
            .get(&pool_id)
            .ok_or(cnode::placement::PlacementError::UnknownPool(pool_id))?
            .policy
            .clone();

        let mut addrs: Vec<SocketAddr> = Vec::new();
        for node in self.map.nodes.values() {
            let matching_devs: Vec<_> = node
                .devices
                .values()
                .filter(|d| {
                    d.state != cnode::map::DeviceState::Out
                        && pool_policy
                            .device_class
                            .map(|want| d.caps.device_class == want)
                            .unwrap_or(true)
                })
                .collect();
            if matching_devs.is_empty() {
                continue;
            }
            if node.state == cnode::map::NodeState::Down {
                return Err(SnodeClientError::AllReplicasFailed {
                    chunk_id: 0,
                    last_error: format!(
                        "node {} ({}) is Down with {} matching non-Out device(s) for pool {pool_id}",
                        node.node_id,
                        node.addr,
                        matching_devs.len()
                    ),
                    last_status_code: None,
                });
            }
            for dev in matching_devs {
                let ip: IpAddr = node.addr.parse().map_err(|e: std::net::AddrParseError| {
                    SnodeClientError::InvalidAddr {
                        addr: node.addr.clone(),
                        port: dev.udp_port,
                        message: e.to_string(),
                    }
                })?;
                let sock = SocketAddr::new(ip, dev.udp_port);
                if !addrs.contains(&sock) {
                    addrs.push(sock);
                }
            }
        }

        let mut all_ids: BTreeSet<ChunkId> = BTreeSet::new();
        for addr in addrs {
            let mut cursor: ChunkId = 0;
            loop {
                let page = self.list_pool_chunks(addr, pool_id, cursor, PAGE_LIMIT)?;
                let page_len = page.len();
                let last_id = page.last().copied();
                all_ids.extend(page);
                if (page_len as u32) < PAGE_LIMIT {
                    break;
                }
                let Some(last) = last_id else {
                    break;
                };
                match next_pool_list_cursor(cursor, last)? {
                    Some(next) => cursor = next,
                    None => break,
                }
            }
        }
        Ok(all_ids.into_iter().collect())
    }

    /// Fetch raw chunk bytes directly from a single `snode` device.
    pub fn get_from_device(
        &mut self,
        addr: SocketAddr,
        pool_id: PoolId,
        chunk_id: ChunkId,
    ) -> Result<Vec<u8>, SnodeClientError> {
        let payload = encode_key_payload(pool_id, chunk_id);
        let lane = self.lane_for_addr(addr, pool_id, chunk_id);
        self.call_addr((addr, lane), OP_POOL_GET, self.map.map_epoch, &payload)
    }

    /// Fetch a byte range directly from a single `snode` device.
    pub fn get_range_from_device(
        &mut self,
        addr: SocketAddr,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
    ) -> Result<Vec<u8>, SnodeClientError> {
        write_get_range_payload(&mut self.payload_scratch, pool_id, chunk_id, offset, len);
        let payload = std::mem::take(&mut self.payload_scratch);
        let lane = self.lane_for_addr(addr, pool_id, chunk_id);
        let res = self.call_addr((addr, lane), OP_POOL_GET_RANGE, self.map.map_epoch, &payload);
        self.payload_scratch = payload;
        res
    }

    /// Write raw chunk bytes directly to a single `snode` device.
    pub fn put_to_device(
        &mut self,
        addr: SocketAddr,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
    ) -> Result<(), SnodeClientError> {
        write_put_payload(&mut self.payload_scratch, pool_id, chunk_id, data);
        let payload = std::mem::take(&mut self.payload_scratch);
        let mut out = Ok(());
        for attempt in 0..4 {
            let lane = self.lane_for_addr(addr, pool_id, chunk_id);
            match self.call_addr((addr, lane), OP_POOL_PUT, self.map.map_epoch, &payload) {
                Ok(_) => {
                    out = Ok(());
                    break;
                }
                Err(SnodeClientError::Rpc { code, .. })
                    if code == CODE_STALE_EPOCH && attempt < 3 =>
                {
                    if let Err(e) = self.refresh_map() {
                        out = Err(e);
                        break;
                    }
                }
                Err(e) => {
                    out = Err(e);
                    break;
                }
            }
        }
        self.payload_scratch = payload;
        out
    }

    /// Delete a chunk directly from a single `snode` device.
    pub fn delete_from_device(
        &mut self,
        addr: SocketAddr,
        pool_id: PoolId,
        chunk_id: ChunkId,
    ) -> Result<(), SnodeClientError> {
        let payload = encode_key_payload(pool_id, chunk_id);
        for attempt in 0..4 {
            let lane = self.lane_for_addr(addr, pool_id, chunk_id);
            match self.call_addr((addr, lane), OP_POOL_DELETE, self.map.map_epoch, &payload) {
                Ok(_) => return Ok(()),
                Err(SnodeClientError::Rpc { code, .. })
                    if code == CODE_STALE_EPOCH && attempt < 3 =>
                {
                    self.refresh_map()?;
                }
                Err(e) => return Err(e),
            }
        }
        unreachable!()
    }
}
