//! Reed-Solomon erasure-coded operations (`put_ec`, `get_ec`, `get_range_ec`,
//! `delete_ec`, `repair_ec`) for [`SnodeClient`].

use cnode::map::{ChunkId, PoolId, ProtectionSpec};
use morze_ec::{
    decode_stripe, encode_stripe, parse_shard_header, reconstruct_missing_shards, EcCodec, EcError,
    RsCodec,
};

use super::{
    encode_key_payload, SnodeClient, SnodeClientError, CODE_STALE_EPOCH, OP_POOL_DELETE,
    OP_POOL_GET,
};

impl SnodeClient {
    /// Erasure-coded PUT: encodes `data` into `k + m` framed `MZEC` shards and
    /// writes shard `i` to `targets[i]` via `OP_POOL_PUT`. Returns `degraded = true`
    /// when `acked < k + m`.
    pub fn put_ec_checked(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
        k: u8,
        m: u8,
        stripe_unit: u32,
    ) -> Result<bool, SnodeClientError> {
        let (_acked, degraded) = self.put_ec_inner(pool_id, chunk_id, data, k, m, stripe_unit)?;
        Ok(degraded)
    }

    /// Erasure-coded PUT: encodes `data` into `k + m` framed `MZEC` shards and
    /// writes shard `i` to `targets[i]` via `OP_POOL_PUT`.
    pub fn put_ec(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
        k: u8,
        m: u8,
        stripe_unit: u32,
    ) -> Result<usize, SnodeClientError> {
        let (acked, _degraded) = self.put_ec_inner(pool_id, chunk_id, data, k, m, stripe_unit)?;
        Ok(acked)
    }

    fn put_ec_inner(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
        k: u8,
        m: u8,
        stripe_unit: u32,
    ) -> Result<(usize, bool), SnodeClientError> {
        let codec = RsCodec::new(k, m)?;
        let shards = encode_stripe(&codec, data)?;
        let protection = ProtectionSpec::Ec { k, m, stripe_unit };
        let need = k as usize;
        let total = k as usize + m as usize;
        let mut refreshed = false;

        loop {
            let cache_idx = self.resolve_cached_targets_with_refresh(
                pool_id,
                chunk_id,
                &protection,
                need,
                &mut refreshed,
            )?;
            let addrs = self.placement_cache[cache_idx].1.clone();
            let epoch = self.map.map_epoch;
            let (acked, stale, last_error) = self.fanout_put_shards(
                &addrs,
                pool_id,
                chunk_id,
                epoch,
                &shards[..total.min(shards.len())],
            );

            if acked >= need {
                return Ok((acked, acked < total));
            }
            if stale && !refreshed {
                refreshed = true;
                self.refresh_map()?;
                continue;
            }
            return Err(SnodeClientError::QuorumNotReached {
                acked,
                need,
                last_error,
                last_status_code: None,
            });
        }
    }

    /// Erasure-coded GET: fetches data targets `0..k` first; if any are missing
    /// or fail, fetches parity targets `k..k+m` until `k` shards arrive.
    pub fn get_ec(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        k: u8,
        m: u8,
        stripe_unit: u32,
    ) -> Result<Vec<u8>, SnodeClientError> {
        let codec = RsCodec::new(k, m)?;
        let protection = ProtectionSpec::Ec { k, m, stripe_unit };
        let need = k as usize;
        let total = k as usize + m as usize;
        let key_payload = encode_key_payload(pool_id, chunk_id);
        let mut refreshed = false;

        loop {
            let cache_idx = self.resolve_cached_targets_with_refresh(
                pool_id,
                chunk_id,
                &protection,
                need,
                &mut refreshed,
            )?;
            let addrs = self.placement_cache[cache_idx].1.clone();
            let epoch = self.map.map_epoch;
            let mut shards = std::mem::take(&mut self.stripe_shards_scratch);
            shards.clear();
            shards.resize(total, None);
            let mut stale = false;
            let mut last_error = String::new();

            let mut indices = std::mem::take(&mut self.stripe_indices_scratch);
            indices.clear();
            let data_end = need.min(addrs.len());
            indices.extend(0..data_end);
            self.fanout_get_shards(
                &addrs,
                &indices,
                pool_id,
                chunk_id,
                epoch,
                &key_payload,
                k,
                m,
                total,
                need,
                &mut shards,
                &mut stale,
                &mut last_error,
            );

            let mut have = shards.iter().filter(|s| s.is_some()).count();
            if have < need && addrs.len() > data_end {
                indices.clear();
                indices.extend(data_end..total.min(addrs.len()));
                self.fanout_get_shards(
                    &addrs,
                    &indices,
                    pool_id,
                    chunk_id,
                    epoch,
                    &key_payload,
                    k,
                    m,
                    total,
                    need,
                    &mut shards,
                    &mut stale,
                    &mut last_error,
                );
                have = shards.iter().filter(|s| s.is_some()).count();
            }
            self.stripe_indices_scratch = indices;

            if have >= need {
                let decoded = decode_stripe(&codec, &shards);
                shards.clear();
                self.stripe_shards_scratch = shards;
                return Ok(decoded?);
            }
            shards.clear();
            self.stripe_shards_scratch = shards;
            if stale && !refreshed {
                refreshed = true;
                self.refresh_map()?;
                continue;
            }
            return Err(SnodeClientError::QuorumNotReached {
                acked: have,
                need,
                last_error,
                last_status_code: None,
            });
        }
    }

    /// Erasure-coded byte-range GET: decodes the stripe and returns `[offset..offset+len]`.
    #[allow(clippy::too_many_arguments)]
    pub fn get_range_ec(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
        k: u8,
        m: u8,
        stripe_unit: u32,
    ) -> Result<Vec<u8>, SnodeClientError> {
        let data = self.get_ec(pool_id, chunk_id, k, m, stripe_unit)?;
        let start = (offset as usize).min(data.len());
        let end = start.saturating_add(len as usize).min(data.len());
        Ok(data[start..end].to_vec())
    }

    /// Erasure-coded DELETE: sends `OP_POOL_DELETE` to all `k + m` targets.
    pub fn delete_ec(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        k: u8,
        m: u8,
        stripe_unit: u32,
    ) -> Result<usize, SnodeClientError> {
        let protection = ProtectionSpec::Ec { k, m, stripe_unit };
        let need = k as usize;
        let total = k as usize + m as usize;
        let key_payload = encode_key_payload(pool_id, chunk_id);
        let mut refreshed = false;

        loop {
            let cache_idx = self.resolve_cached_targets_with_refresh(
                pool_id,
                chunk_id,
                &protection,
                need,
                &mut refreshed,
            )?;
            let addrs = self.placement_cache[cache_idx].1.clone();
            let epoch = self.map.map_epoch;
            let mut acked = 0usize;
            let mut stale = false;
            let mut last_error = String::new();
            let mut last_status_code: Option<u16> = None;

            for &addr in addrs.iter().take(total) {
                match self.call_addr(addr, OP_POOL_DELETE, epoch, &key_payload) {
                    Ok(_) => acked += 1,
                    Err(SnodeClientError::Rpc { code, .. }) if code == CODE_STALE_EPOCH => {
                        stale = true;
                        last_status_code = Some(code);
                        last_error = format!("stale epoch (code={code:#x})");
                    }
                    Err(SnodeClientError::Rpc { code, message }) => {
                        last_status_code = Some(code);
                        last_error = SnodeClientError::Rpc { code, message }.to_string();
                    }
                    Err(e) => {
                        last_error = e.to_string();
                    }
                }
            }

            if acked >= need {
                return Ok(acked);
            }
            let is_not_found = last_status_code == Some(shinkansen::rpc::dispatch::CODE_NOT_FOUND);
            if (stale || (acked == 0 && !is_not_found)) && !refreshed {
                refreshed = true;
                self.refresh_map()?;
                continue;
            }
            return Err(SnodeClientError::QuorumNotReached {
                acked,
                need,
                last_error,
                last_status_code,
            });
        }
    }

    /// Client-side erasure-coded repair.
    pub fn repair_ec(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        k: u8,
        m: u8,
        stripe_unit: u32,
    ) -> Result<usize, SnodeClientError> {
        let codec = RsCodec::new(k, m)?;
        let protection = ProtectionSpec::Ec { k, m, stripe_unit };
        let need = k as usize;
        let total = k as usize + m as usize;
        let cache_idx = self.resolve_cached_targets(pool_id, chunk_id, &protection, need)?;
        let addrs = self.placement_cache[cache_idx].1.clone();
        let epoch = self.map.map_epoch;
        let key_payload = encode_key_payload(pool_id, chunk_id);

        let mut shards: Vec<Option<Vec<u8>>> = vec![None; total];
        for &addr in addrs.iter().take(total) {
            if let Ok(body) = self.call_addr(addr, OP_POOL_GET, epoch, &key_payload) {
                if let Ok(hdr) = parse_shard_header(&body) {
                    let idx = hdr.shard_idx as usize;
                    if hdr.k == k && hdr.m == m && idx < total && shards[idx].is_none() {
                        shards[idx] = Some(body);
                    }
                }
            }
        }

        let available: Vec<bool> = shards.iter().map(|s| s.is_some()).collect();
        let missing: Vec<usize> = (0..total).filter(|&i| shards[i].is_none()).collect();
        if missing.is_empty() {
            return Ok(0);
        }

        for &idx in &missing {
            if codec.plan_repair(idx, &available).is_none() {
                return Err(SnodeClientError::Ec(EcError::TooFewShards {
                    required: need,
                    available: available.iter().filter(|&&b| b).count(),
                }));
            }
        }

        let reconstructed = reconstruct_missing_shards(&codec, &mut shards)?;
        let mut repaired = 0usize;
        for idx in reconstructed {
            if let (Some(key), Some(shard_bytes)) = (addrs.get(idx), shards[idx].as_deref()) {
                self.put_to_device(key.0, pool_id, chunk_id, shard_bytes)?;
                repaired += 1;
            }
        }
        Ok(repaired)
    }
}
