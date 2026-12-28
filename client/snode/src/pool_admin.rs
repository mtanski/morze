//! Protection-dispatch operations, pool/device listing, and direct device
//! RPC helpers for [`SnodeClient`].

use std::collections::BTreeSet;
use std::net::{IpAddr, SocketAddr};

use cnode::map::{ChunkId, PoolId, ProtectionSpec};

use super::{
    decode_list_response, decode_versioned_data, encode_key_payload, full_replica_count,
    merge_list_chunks, next_pool_list_cursor, read_quorum, select_highest_version,
    write_get_range_payload, write_put_payload, SessionKey, SnodeClient, SnodeClientError,
    CODE_NOT_FOUND, CODE_STALE_EPOCH, OP_POOL_DELETE, OP_POOL_GET, OP_POOL_GET_RANGE,
    OP_POOL_LIST, OP_POOL_PUT,
};

impl SnodeClient {
    /// Dispatch PUT on [`ProtectionSpec::Replicate`], [`ProtectionSpec::Ec`], or
    /// [`ProtectionSpec::UniformLrc`], returning `degraded = true` when fewer than
    /// `full_n` targets acknowledged.
    pub fn put_protected_checked(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
        protection: &ProtectionSpec,
    ) -> Result<bool, SnodeClientError> {
        match *protection {
            ProtectionSpec::Replicate { .. } => {
                let full_n = full_replica_count(protection);
                let acked = self.put_replicated(pool_id, chunk_id, data, protection)?;
                Ok(acked < full_n)
            }
            ProtectionSpec::Ec { k, m, stripe_unit } => {
                self.put_ec_checked(pool_id, chunk_id, data, k, m, stripe_unit)
            }
            ProtectionSpec::UniformLrc {
                k,
                l,
                g,
                stripe_unit,
            } => self.put_ulrc_checked(pool_id, chunk_id, data, k, l, g, stripe_unit),
        }
    }

    /// Dispatch PUT on [`ProtectionSpec::Replicate`], [`ProtectionSpec::Ec`], or
    /// [`ProtectionSpec::UniformLrc`].
    pub fn put_protected(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
        protection: &ProtectionSpec,
    ) -> Result<usize, SnodeClientError> {
        match *protection {
            ProtectionSpec::Replicate { .. } => {
                self.put_replicated(pool_id, chunk_id, data, protection)
            }
            ProtectionSpec::Ec { k, m, stripe_unit } => {
                self.put_ec(pool_id, chunk_id, data, k, m, stripe_unit)
            }
            ProtectionSpec::UniformLrc {
                k,
                l,
                g,
                stripe_unit,
            } => self.put_ulrc(pool_id, chunk_id, data, k, l, g, stripe_unit),
        }
    }

    /// Dispatch GET on [`ProtectionSpec::Replicate`], [`ProtectionSpec::Ec`], or
    /// [`ProtectionSpec::UniformLrc`].
    pub fn get_protected(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
    ) -> Result<Vec<u8>, SnodeClientError> {
        match *protection {
            ProtectionSpec::Replicate { .. } => {
                self.get_replicated(pool_id, chunk_id, protection)
            }
            ProtectionSpec::Ec { k, m, stripe_unit } => {
                self.get_ec(pool_id, chunk_id, k, m, stripe_unit)
            }
            ProtectionSpec::UniformLrc {
                k,
                l,
                g,
                stripe_unit,
            } => self.get_ulrc(pool_id, chunk_id, k, l, g, stripe_unit),
        }
    }

    /// Dispatch byte-range GET on [`ProtectionSpec::Replicate`], [`ProtectionSpec::Ec`],
    /// or [`ProtectionSpec::UniformLrc`].
    pub fn get_range_protected(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
        protection: &ProtectionSpec,
    ) -> Result<Vec<u8>, SnodeClientError> {
        match *protection {
            ProtectionSpec::Replicate { .. } => {
                self.get_range_replicated(pool_id, chunk_id, offset, len, protection)
            }
            ProtectionSpec::Ec { k, m, stripe_unit } => {
                self.get_range_ec(pool_id, chunk_id, offset, len, k, m, stripe_unit)
            }
            ProtectionSpec::UniformLrc {
                k,
                l,
                g,
                stripe_unit,
            } => self.get_range_ulrc(pool_id, chunk_id, offset, len, k, l, g, stripe_unit),
        }
    }

    /// Dispatch DELETE on [`ProtectionSpec::Replicate`], [`ProtectionSpec::Ec`], or
    /// [`ProtectionSpec::UniformLrc`].
    pub fn delete_protected(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
    ) -> Result<usize, SnodeClientError> {
        match *protection {
            ProtectionSpec::Replicate { .. } => {
                self.delete_replicated(pool_id, chunk_id, protection)
            }
            ProtectionSpec::Ec { k, m, stripe_unit } => {
                self.delete_ec(pool_id, chunk_id, k, m, stripe_unit)
            }
            ProtectionSpec::UniformLrc {
                k,
                l,
                g,
                stripe_unit,
            } => self.delete_ulrc(pool_id, chunk_id, k, l, g, stripe_unit),
        }
    }

    /// Dispatch repair on [`ProtectionSpec::Replicate`], [`ProtectionSpec::Ec`], or
    /// [`ProtectionSpec::UniformLrc`].
    pub fn repair_protected(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
    ) -> Result<usize, SnodeClientError> {
        match *protection {
            ProtectionSpec::Ec { k, m, stripe_unit } => {
                self.repair_ec(pool_id, chunk_id, k, m, stripe_unit)
            }
            ProtectionSpec::UniformLrc {
                k,
                l,
                g,
                stripe_unit,
            } => self.repair_ulrc(pool_id, chunk_id, k, l, g, stripe_unit),
            ProtectionSpec::Replicate { .. } => {
                let need = read_quorum(protection);
                let cache_idx =
                    self.resolve_cached_targets(pool_id, chunk_id, protection, need)?;
                let addrs = self.placement_cache[cache_idx].1.clone();
                let mut present: Vec<((u64, u32), Vec<u8>)> = Vec::new();
                let mut missing_addrs: Vec<SessionKey> = Vec::new();
                for &key in &addrs {
                    let req = encode_key_payload(pool_id, chunk_id);
                    match self.call_addr(key, OP_POOL_GET, self.map.map_epoch, &req) {
                        Ok(raw) => {
                            let (ver, _) = decode_versioned_data(&raw);
                            present.push((ver, raw));
                        }
                        Err(_) => missing_addrs.push(key),
                    }
                }
                if missing_addrs.is_empty() {
                    return Ok(0);
                }
                let Some((_, best_raw)) = select_highest_version(present) else {
                    return Err(SnodeClientError::AllReplicasFailed {
                        chunk_id,
                        last_error: "no healthy replica found for repair".to_string(),
                        last_status_code: None,
                    });
                };
                let mut repaired = 0usize;
                for key in missing_addrs {
                    self.put_to_device(key.0, pool_id, chunk_id, &best_raw)?;
                    repaired += 1;
                }
                Ok(repaired)
            }
        }
    }

    fn list_pool_chunks_lane(
        &mut self,
        key: SessionKey,
        pool_id: PoolId,
        start_cursor: ChunkId,
        limit: u32,
    ) -> Result<Vec<ChunkId>, SnodeClientError> {
        const MAX_LIST_PAGE: u32 = 1024;
        if limit == 0 {
            return Ok(Vec::new());
        }
        let mut out = Vec::new();
        let mut cursor = start_cursor;
        let mut payload = [0u8; 24];
        payload[0..4].copy_from_slice(&pool_id.to_le_bytes());
        loop {
            let remaining = limit.saturating_sub(out.len() as u32);
            if remaining == 0 {
                break;
            }
            let page_limit = remaining.min(MAX_LIST_PAGE);
            payload[4..20].copy_from_slice(&cursor.to_le_bytes());
            payload[20..24].copy_from_slice(&page_limit.to_le_bytes());
            let body = self.call_addr(key, OP_POOL_LIST, self.map.map_epoch, &payload)?;
            let page = decode_list_response(&body)?;
            let page_len = page.len();
            let last_id = page.last().copied();
            out.extend(page);
            if (page_len as u32) < page_limit {
                break;
            }
            let Some(last) = last_id else {
                break;
            };
            if last == ChunkId::MAX {
                break;
            }
            cursor = last.saturating_add(1);
        }
        Ok(out)
    }

    /// List chunk IDs in `pool_id` on a specific `snode` address starting at `cursor`.
    pub fn list_pool_chunks(
        &mut self,
        addr: SocketAddr,
        pool_id: PoolId,
        cursor: ChunkId,
        limit: u32,
    ) -> Result<Vec<ChunkId>, SnodeClientError> {
        let lanes = self.device_lanes_for_addr(addr);
        if lanes <= 1 {
            return self.list_pool_chunks_lane((addr, 0), pool_id, cursor, limit);
        }

        let mut merged: Vec<ChunkId> = Vec::new();
        for lane_id in 0..lanes {
            merged.extend(self.list_pool_chunks_lane((addr, lane_id), pool_id, cursor, limit)?);
        }
        merge_list_chunks(&mut merged, limit);
        Ok(merged)
    }

    /// List chunk IDs in `pool_id` on a specific `snode` device address.
    pub fn list_device_chunks(
        &mut self,
        addr: SocketAddr,
        pool_id: PoolId,
        cursor: ChunkId,
        limit: u32,
    ) -> Result<Vec<ChunkId>, SnodeClientError> {
        self.list_pool_chunks(addr, pool_id, cursor, limit)
    }

    /// Enumerate all chunk IDs in `pool_id` across every matching `Up` and
    /// `Draining` snode device in the cached cluster map.
    pub fn list_all_pool_chunks(
        &mut self,
        pool_id: PoolId,
    ) -> Result<Vec<ChunkId>, SnodeClientError> {
        const PAGE_LIMIT: u32 = 1024;
        let pool = self.map.pools.get(&pool_id).ok_or_else(|| SnodeClientError::Rpc {
            code: CODE_NOT_FOUND,
            message: format!("unknown pool {pool_id}"),
        })?;
        let required_class = pool.policy.device_class;

        let mut addrs: Vec<SocketAddr> = Vec::new();
        for node in self.map.nodes.values() {
            let matching_devs: Vec<_> = node
                .devices
                .values()
                .filter(|d| {
                    d.state != cnode::map::DeviceState::Out
                        && required_class.map_or(true, |c| d.caps.device_class == c)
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
