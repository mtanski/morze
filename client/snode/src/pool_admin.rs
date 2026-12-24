//! Protection-dispatch operations, pool/device listing, and direct device
//! RPC helpers for [`SnodeClient`].

use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, SocketAddr};

use cnode::map::{ChunkId, PoolId, ProtectionSpec};

use crate::{
    decode_list_pg_response, decode_list_response, decode_versioned_reply, encode_key_payload,
    encode_list_pg_payload, encode_retag_payload, encoding_id_for_pool, full_replica_count,
    next_pool_list_cursor, read_quorum, select_highest_version, write_get_range_payload,
    write_key_payload, write_put_payload, write_versioned_put_ver_payload, SessionKey, SnodeClient,
    SnodeClientError, CODE_NOT_FOUND, CODE_STALE_EPOCH, OP_POOL_DELETE, OP_POOL_GET,
    OP_POOL_GET_RANGE, OP_POOL_GET_VER, OP_POOL_LIST, OP_POOL_LIST_PG, OP_POOL_PUT,
    OP_POOL_PUT_VER, OP_POOL_RETAG,
};

const OVERLOADED_RETRY_MAX: usize = 8;

fn is_overloaded_err(err: &SnodeClientError) -> bool {
    matches!(
        err,
        SnodeClientError::Rpc { code, .. }
            if *code == shinkansen::rpc::dispatch::CODE_OVERLOADED
    )
}

fn is_overloaded_err_code(code: Option<u16>) -> bool {
    code == Some(shinkansen::rpc::dispatch::CODE_OVERLOADED)
}

fn sleep_overloaded_backoff(attempt: usize) {
    let ms = (1u64 << attempt.min(4)).min(20);
    std::thread::sleep(std::time::Duration::from_millis(ms));
}

impl SnodeClient {
    fn pool_default_protection(
        &mut self,
        pool_id: PoolId,
    ) -> Result<ProtectionSpec, SnodeClientError> {
        if let Some(pool) = self.map.pools.get(&pool_id) {
            return Ok(pool.policy.default_protection);
        }
        self.refresh_map()?;
        self.map
            .pools
            .get(&pool_id)
            .map(|p| p.policy.default_protection)
            .ok_or_else(|| cnode::placement::PlacementError::UnknownPool(pool_id).into())
    }

    /// Dispatch PUT using `pool_id`'s `default_protection` from the cluster map.
    pub fn put_auto(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
    ) -> Result<usize, SnodeClientError> {
        let prot = self.pool_default_protection(pool_id)?;
        self.put_protected(pool_id, chunk_id, data, &prot)
    }

    /// Dispatch GET using `pool_id`'s `default_protection` from the cluster map.
    pub fn get_auto(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
    ) -> Result<Vec<u8>, SnodeClientError> {
        let prot = self.pool_default_protection(pool_id)?;
        self.get_protected(pool_id, chunk_id, &prot)
    }

    /// Dispatch DELETE using `pool_id`'s `default_protection` from the cluster map.
    pub fn delete_auto(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
    ) -> Result<usize, SnodeClientError> {
        let prot = self.pool_default_protection(pool_id)?;
        self.delete_protected(pool_id, chunk_id, &prot)
    }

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
                let mut refreshed = false;
                loop {
                    let cache_idx = self.resolve_cached_targets_with_refresh(
                        pool_id,
                        chunk_id,
                        protection,
                        need,
                        &mut refreshed,
                    )?;
                    let addrs = self.placement_cache[cache_idx].1.clone();
                    let req = encode_key_payload(pool_id, chunk_id);
                    let mut present: Vec<((u64, u32), Vec<u8>)> = Vec::new();
                    let mut missing_addrs: Vec<SessionKey> = Vec::new();
                    let mut stale = false;
                    for &key in &addrs {
                        match self.call_addr(key, OP_POOL_GET_VER, self.map.map_epoch, &req) {
                            Ok(wire) => {
                                let (ver, raw) = decode_versioned_reply(&wire)?;
                                present.push((ver, raw.to_vec()));
                            }
                            Err(SnodeClientError::Rpc { code, .. })
                                if code == CODE_STALE_EPOCH =>
                            {
                                stale = true;
                                break;
                            }
                            Err(_) => missing_addrs.push(key),
                        }
                    }
                    if stale && !refreshed {
                        refreshed = true;
                        self.refresh_map()?;
                        continue;
                    }
                    if missing_addrs.is_empty() {
                        return Ok(0);
                    }
                    let Some(((best_epoch, best_seq), best_raw)) = select_highest_version(present)
                    else {
                        return Err(SnodeClientError::AllReplicasFailed {
                            chunk_id,
                            last_error: "no healthy replica found for repair".to_string(),
                            last_status_code: None,
                        });
                    };
                    let encoding_id = encoding_id_for_pool(&self.map, pool_id, protection)?;
                    let mut repaired = 0usize;
                    for key in missing_addrs {
                        self.put_versioned_to_device(
                            key.0,
                            pool_id,
                            chunk_id,
                            best_epoch,
                            best_seq,
                            encoding_id,
                            &best_raw,
                        )?;
                        repaired += 1;
                    }
                    return Ok(repaired);
                }
            }
        }
    }

    pub(crate) fn put_stripe_shards(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
        shards: &[Vec<u8>],
        need: usize,
        total: usize,
    ) -> Result<(usize, bool), SnodeClientError> {
        let mut refreshed = false;
        let mut overloaded_retries = 0usize;
        let shard_count = total.min(shards.len());

        'refresh: loop {
            let cache_idx = self.resolve_cached_targets_with_refresh(
                pool_id,
                chunk_id,
                protection,
                need,
                &mut refreshed,
            )?;
            let addrs = self.placement_cache[cache_idx].1.clone();
            let epoch = self.map.map_epoch;
            let encoding_id = encoding_id_for_pool(&self.map, pool_id, protection)?;
            let count = shard_count.min(addrs.len());
            let mut pending = std::mem::take(&mut self.stripe_indices_scratch);
            pending.clear();
            pending.extend(0..count);
            let mut acked_total = 0usize;

            loop {
                let res = self.fanout_put_shards(
                    &addrs,
                    &pending,
                    pool_id,
                    chunk_id,
                    encoding_id,
                    epoch,
                    &shards[..shard_count],
                );
                acked_total += res.acked;
                if res.stale && !refreshed && acked_total < need {
                    pending.clear();
                    self.stripe_indices_scratch = pending;
                    refreshed = true;
                    self.refresh_map()?;
                    continue 'refresh;
                }
                if !res.overloaded_indices.is_empty()
                    && overloaded_retries + 1 < OVERLOADED_RETRY_MAX
                {
                    pending.clear();
                    pending.extend_from_slice(&res.overloaded_indices);
                    sleep_overloaded_backoff(overloaded_retries);
                    overloaded_retries += 1;
                    continue;
                }
                pending.clear();
                self.stripe_indices_scratch = pending;
                if acked_total >= need {
                    return Ok((acked_total, acked_total < total));
                }
                return Err(SnodeClientError::QuorumNotReached {
                    acked: acked_total,
                    need,
                    last_error: res.last_error,
                    last_status_code: res.last_status_code,
                });
            }
        }
    }

    pub(crate) fn delete_stripe_targets(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
        need: usize,
        total: usize,
    ) -> Result<usize, SnodeClientError> {
        write_key_payload(&mut self.payload_scratch, pool_id, chunk_id);
        let mut refreshed = false;
        let mut overloaded_retries = 0usize;

        loop {
            let cache_idx = self.resolve_cached_targets_with_refresh(
                pool_id,
                chunk_id,
                protection,
                need,
                &mut refreshed,
            )?;
            let epoch = self.map.map_epoch;
            let result = self.fanout_call_cached(cache_idx, OP_POOL_DELETE, epoch, total);
            let acked = result.replies.len();

            if acked >= need {
                return Ok(acked);
            }
            if result.stale && !refreshed {
                refreshed = true;
                self.refresh_map()?;
                continue;
            }
            if is_overloaded_err_code(result.last_status_code)
                && overloaded_retries + 1 < OVERLOADED_RETRY_MAX
            {
                sleep_overloaded_backoff(overloaded_retries);
                overloaded_retries += 1;
                continue;
            }
            if acked == 0 && !result.not_found && !refreshed {
                refreshed = true;
                self.refresh_map()?;
                continue;
            }
            let last_status_code = if result.not_found && acked == 0 {
                Some(CODE_NOT_FOUND)
            } else {
                result.last_status_code
            };
            return Err(SnodeClientError::QuorumNotReached {
                acked,
                need,
                last_error: result.last_error,
                last_status_code,
            });
        }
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

    /// List `(chunk_id, encoding_id)` pairs stored on a single `snode` device
    /// for `(pool_id, pg_id)` with optional `encoding_filter`, strictly ascending
    /// by native `u128` `chunk_id > cursor`, capped at `limit`.
    ///
    /// Queries all lanes `0..K` on `addr` and merges their pages in ascending
    /// native `u128` order.
    #[allow(clippy::too_many_arguments)]
    pub fn list_pg_chunks_from_device(
        &mut self,
        addr: SocketAddr,
        pool_id: PoolId,
        pg_id: u64,
        pg_count: u64,
        encoding_filter: Option<u8>,
        cursor: ChunkId,
        limit: usize,
    ) -> Result<Vec<(ChunkId, u8)>, SnodeClientError> {
        let clamped_limit = limit.min(1024);
        let payload = encode_list_pg_payload(
            pool_id,
            pg_id,
            pg_count,
            encoding_filter,
            cursor,
            clamped_limit as u32,
        );
        let lanes = self.lanes_for_addr(addr);
        if lanes <= 1 {
            return self.call_list_pg_lane(addr, 0, &payload);
        }
        let mut merged: BTreeMap<ChunkId, u8> = BTreeMap::new();
        for lane in 0..lanes {
            let page = self.call_list_pg_lane(addr, lane, &payload)?;
            for (cid, enc) in page {
                merged.insert(cid, enc);
            }
        }
        Ok(merged.into_iter().take(clamped_limit).collect())
    }

    fn call_list_pg_lane(
        &mut self,
        addr: SocketAddr,
        lane: u8,
        payload: &[u8; 41],
    ) -> Result<Vec<(ChunkId, u8)>, SnodeClientError> {
        for attempt in 0..OVERLOADED_RETRY_MAX {
            match self.call_addr((addr, lane), OP_POOL_LIST_PG, self.map.map_epoch, payload) {
                Ok(body) => return decode_list_pg_response(&body),
                Err(ref e) if is_overloaded_err(e) && attempt + 1 < OVERLOADED_RETRY_MAX => {
                    sleep_overloaded_backoff(attempt);
                }
                Err(e) => return Err(e),
            }
        }
        unreachable!()
    }

    /// Zero-copy metadata-only update of a chunk's `encoding_id` on `addr`,
    /// retrying on `CODE_STALE_EPOCH` after refreshing the cluster map.
    pub fn retag_chunk_on_device(
        &mut self,
        addr: SocketAddr,
        pool_id: PoolId,
        chunk_id: ChunkId,
        encoding_id: u8,
    ) -> Result<(), SnodeClientError> {
        let payload = encode_retag_payload(pool_id, chunk_id, encoding_id);
        for attempt in 0..4 {
            let lane = self.lane_for_addr(addr, pool_id, chunk_id);
            match self.call_addr((addr, lane), OP_POOL_RETAG, self.map.map_epoch, &payload) {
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

    /// Fetch versioned chunk metadata and raw body directly from a single
    /// `snode` device via `OP_POOL_GET_VER` (`0x1D`).
    pub fn get_versioned_from_device(
        &mut self,
        addr: SocketAddr,
        pool_id: PoolId,
        chunk_id: ChunkId,
    ) -> Result<((u64, u32), Vec<u8>), SnodeClientError> {
        let payload = encode_key_payload(pool_id, chunk_id);
        let lane = self.lane_for_addr(addr, pool_id, chunk_id);
        let wire = self.call_addr((addr, lane), OP_POOL_GET_VER, self.map.map_epoch, &payload)?;
        let (ver, raw) = decode_versioned_reply(&wire)?;
        Ok((ver, raw.to_vec()))
    }

    /// Write versioned chunk bytes directly to a single `snode` device via
    /// `OP_POOL_PUT_VER` (`0x1C`), retrying on `CODE_STALE_EPOCH`.
    #[allow(clippy::too_many_arguments)]
    pub fn put_versioned_to_device(
        &mut self,
        addr: SocketAddr,
        pool_id: PoolId,
        chunk_id: ChunkId,
        ver_epoch: u64,
        ver_seq: u32,
        encoding_id: u8,
        data: &[u8],
    ) -> Result<(), SnodeClientError> {
        write_versioned_put_ver_payload(
            &mut self.payload_scratch,
            pool_id,
            chunk_id,
            ver_epoch,
            ver_seq,
            encoding_id,
            data,
        );
        let payload = std::mem::take(&mut self.payload_scratch);
        let mut out = Ok(());
        for attempt in 0..4 {
            let lane = self.lane_for_addr(addr, pool_id, chunk_id);
            match self.call_addr((addr, lane), OP_POOL_PUT_VER, self.map.map_epoch, &payload) {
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
        encoding_id: u8,
        data: &[u8],
    ) -> Result<(), SnodeClientError> {
        write_put_payload(&mut self.payload_scratch, pool_id, chunk_id, encoding_id, data);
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
