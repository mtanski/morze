//! Reed-Solomon erasure-coded operations (`put_ec`, `get_ec`, `get_range_ec`,
//! `delete_ec`, `repair_ec`) for [`SnodeClient`].

use cnode::map::{ChunkId, PoolId, ProtectionSpec};
use morze_ec::{
    decode_stripe, encode_stripe, parse_shard_header, reconstruct_missing_shards, EcCodec, EcError,
    RsCodec,
};

use crate::fanout::ShardGetState;
use crate::{
    encode_key_payload, encoding_id_for_pool, SnodeClient, SnodeClientError, CODE_STALE_EPOCH,
    OP_POOL_GET,
};

const OVERLOADED_RETRY_MAX: usize = 8;

#[inline]
fn is_overloaded_code(code: Option<u16>) -> bool {
    code == Some(shinkansen::rpc::dispatch::CODE_OVERLOADED)
}

#[inline]
fn sleep_overloaded_backoff(attempt: usize) {
    let ms = (1u64 << attempt.min(4)).min(20);
    std::thread::sleep(std::time::Duration::from_millis(ms));
}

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
        self.put_stripe_shards(
            pool_id,
            chunk_id,
            &protection,
            &shards,
            k as usize,
            k as usize + m as usize,
        )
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
        let mut overloaded_retries = 0usize;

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
            let mut not_found = false;
            let mut last_error = String::new();
            let mut last_status_code = None;

            let mut indices = std::mem::take(&mut self.stripe_indices_scratch);
            indices.clear();
            let data_end = need.min(addrs.len());
            indices.extend(0..data_end);
            {
                let mut state = ShardGetState {
                    shards: &mut shards,
                    stale: &mut stale,
                    not_found: &mut not_found,
                    last_error: &mut last_error,
                    last_status_code: &mut last_status_code,
                };
                self.fanout_get_shards(
                    &addrs,
                    &indices,
                    epoch,
                    &key_payload,
                    k,
                    m,
                    total,
                    need,
                    &mut state,
                );
            }

            let mut have = shards.iter().filter(|s| s.is_some()).count();
            if have < need && addrs.len() > data_end {
                indices.clear();
                indices.extend(data_end..total.min(addrs.len()));
                {
                    let mut state = ShardGetState {
                        shards: &mut shards,
                        stale: &mut stale,
                        not_found: &mut not_found,
                        last_error: &mut last_error,
                        last_status_code: &mut last_status_code,
                    };
                    self.fanout_get_shards(
                        &addrs,
                        &indices,
                        epoch,
                        &key_payload,
                        k,
                        m,
                        total,
                        need,
                        &mut state,
                    );
                }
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
            if is_overloaded_code(last_status_code)
                && overloaded_retries + 1 < OVERLOADED_RETRY_MAX
            {
                sleep_overloaded_backoff(overloaded_retries);
                overloaded_retries += 1;
                continue;
            }
            return Err(SnodeClientError::QuorumNotReached {
                acked: have,
                need,
                last_error,
                last_status_code: if not_found && have == 0 {
                    Some(crate::CODE_NOT_FOUND)
                } else {
                    last_status_code
                },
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

    /// Erasure-coded DELETE: sends `OP_POOL_DELETE` to all `k + m` targets,
    /// preserving `CODE_NOT_FOUND` semantics when the chunk is absent.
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
        self.delete_stripe_targets(pool_id, chunk_id, &protection, need, total)
    }

    /// Client-side erasure-coded repair. Refreshes `ClusterMap` on
    /// `CODE_STALE_EPOCH` before retrying.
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
            for &addr in addrs.iter().take(total) {
                match self.call_addr(addr, OP_POOL_GET, epoch, &key_payload) {
                    Ok(body) => {
                        if let Ok(hdr) = parse_shard_header(&body) {
                            let idx = hdr.shard_idx as usize;
                            if hdr.k == k && hdr.m == m && idx < total && shards[idx].is_none() {
                                shards[idx] = Some(body);
                            }
                        }
                    }
                    Err(SnodeClientError::Rpc { code, .. }) if code == CODE_STALE_EPOCH => {
                        stale = true;
                        break;
                    }
                    Err(_) => {}
                }
            }
            if stale && !refreshed {
                shards.clear();
                self.stripe_shards_scratch = shards;
                refreshed = true;
                self.refresh_map()?;
                continue;
            }

            let available: Vec<bool> = shards.iter().map(Option::is_some).collect();
            let missing: Vec<usize> = (0..total).filter(|&i| shards[i].is_none()).collect();
            if missing.is_empty() {
                shards.clear();
                self.stripe_shards_scratch = shards;
                return Ok(0);
            }

            for &idx in &missing {
                if codec.plan_repair(idx, &available).is_none() {
                    let avail_count = available.iter().filter(|&&b| b).count();
                    shards.clear();
                    self.stripe_shards_scratch = shards;
                    return Err(SnodeClientError::Ec(EcError::TooFewShards {
                        required: need,
                        available: avail_count,
                    }));
                }
            }

            let reconstructed = match reconstruct_missing_shards(&codec, &mut shards) {
                Ok(r) => r,
                Err(e) => {
                    shards.clear();
                    self.stripe_shards_scratch = shards;
                    return Err(e.into());
                }
            };
            let encoding_id = match encoding_id_for_pool(&self.map, pool_id, &protection) {
                Ok(id) => id,
                Err(e) => {
                    shards.clear();
                    self.stripe_shards_scratch = shards;
                    return Err(e);
                }
            };
            let mut repaired = 0usize;
            for idx in reconstructed {
                if let (Some(key), Some(shard_bytes)) = (addrs.get(idx), shards[idx].as_deref()) {
                    if let Err(e) =
                        self.put_to_device(key.0, pool_id, chunk_id, encoding_id, shard_bytes)
                    {
                        shards.clear();
                        self.stripe_shards_scratch = shards;
                        return Err(e);
                    }
                    repaired += 1;
                }
            }
            shards.clear();
            self.stripe_shards_scratch = shards;
            return Ok(repaired);
        }
    }
}
