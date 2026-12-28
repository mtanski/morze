//! Uniform Cauchy LRC operations (`put_ulrc`, `get_ulrc`, `get_range_ulrc`,
//! `delete_ulrc`, `repair_ulrc`) for [`SnodeClient`].

use cnode::map::{ChunkId, PoolId, ProtectionSpec};
use morze_ec::{
    decode_stripe, encode_stripe, parse_shard_header, reconstruct_missing_shards,
    reconstruct_ulrc_local_shard, reconstruct_ulrc_local_strip, stripe_range_shard_spans, EcCodec,
    EcError, UniformCauchyLrcCodec, MZEC_HEADER_LEN,
};

use super::{
    encode_key_payload, write_get_range_payload, SessionKey, SnodeClient, SnodeClientError,
    CODE_STALE_EPOCH, OP_POOL_DELETE, OP_POOL_GET, OP_POOL_GET_RANGE,
};

impl SnodeClient {
    /// Uniform LRC PUT: encodes `data` into `k + g + l` framed `MZEC` shards and
    /// writes shard `i` to `targets[i]` via `OP_POOL_PUT`. Returns `degraded = true`
    /// when `acked < k + g + l`.
    #[allow(clippy::too_many_arguments)]
    pub fn put_ulrc_checked(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
        k: u8,
        l: u8,
        g: u8,
        stripe_unit: u32,
    ) -> Result<bool, SnodeClientError> {
        let (_acked, degraded) =
            self.put_ulrc_inner(pool_id, chunk_id, data, k, l, g, stripe_unit)?;
        Ok(degraded)
    }

    /// Uniform LRC PUT: encodes `data` into `k + g + l` framed `MZEC` shards and
    /// writes shard `i` to `targets[i]` via `OP_POOL_PUT`.
    #[allow(clippy::too_many_arguments)]
    pub fn put_ulrc(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
        k: u8,
        l: u8,
        g: u8,
        stripe_unit: u32,
    ) -> Result<usize, SnodeClientError> {
        let (acked, _degraded) =
            self.put_ulrc_inner(pool_id, chunk_id, data, k, l, g, stripe_unit)?;
        Ok(acked)
    }

    #[allow(clippy::too_many_arguments)]
    fn put_ulrc_inner(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
        k: u8,
        l: u8,
        g: u8,
        stripe_unit: u32,
    ) -> Result<(usize, bool), SnodeClientError> {
        let codec = UniformCauchyLrcCodec::new(k, l, g)?;
        let shards = encode_stripe(&codec, data)?;
        let protection = ProtectionSpec::UniformLrc {
            k,
            l,
            g,
            stripe_unit,
        };
        let need = k as usize;
        let total = codec.total_shards();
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

    pub(crate) fn call_get_range_addr(
        &mut self,
        addr: SessionKey,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
        epoch: u64,
    ) -> Result<Vec<u8>, SnodeClientError> {
        #[cfg(feature = "rdma")]
        if let Some(res) =
            self.try_rdma_get_range_to_vec(addr, pool_id, chunk_id, offset, len, epoch)
        {
            return res;
        }
        write_get_range_payload(&mut self.payload_scratch, pool_id, chunk_id, offset, len);
        let payload = std::mem::take(&mut self.payload_scratch);
        let res = self.call_addr(addr, OP_POOL_GET_RANGE, epoch, &payload);
        self.payload_scratch = payload;
        res
    }

    /// Uniform LRC GET with local-group pure-XOR degraded read optimization.
    pub fn get_ulrc(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        k: u8,
        l: u8,
        g: u8,
        stripe_unit: u32,
    ) -> Result<Vec<u8>, SnodeClientError> {
        let codec = UniformCauchyLrcCodec::new(k, l, g)?;
        let m = g + l;
        let protection = ProtectionSpec::UniformLrc {
            k,
            l,
            g,
            stripe_unit,
        };
        let need = k as usize;
        let total = codec.total_shards();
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
            let mut fetched: Vec<bool> = vec![false; total];
            let mut stale = false;
            let mut last_error = String::new();

            let mut indices = std::mem::take(&mut self.stripe_indices_scratch);
            indices.clear();
            for slot_idx in 0..need.min(addrs.len()) {
                fetched[slot_idx] = true;
                indices.push(slot_idx);
            }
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
            if shards[..need].iter().all(Option::is_some) {
                let decoded = decode_stripe(&codec, &shards);
                shards.clear();
                self.stripe_shards_scratch = shards;
                self.stripe_indices_scratch = indices;
                return Ok(decoded?);
            }

            let mut missing_by_group: Vec<Vec<usize>> = vec![Vec::new(); l as usize];
            for idx in 0..need {
                if shards[idx].is_none() {
                    missing_by_group[codec.group_of(idx)].push(idx);
                }
            }
            indices.clear();
            for grp_missing in &missing_by_group {
                if grp_missing.len() != 1 {
                    continue;
                }
                let missing_idx = grp_missing[0];
                for &h in &codec.local_helpers_for(missing_idx) {
                    if h < addrs.len() && shards[h].is_none() && !fetched[h] {
                        fetched[h] = true;
                        indices.push(h);
                    }
                }
            }
            if !indices.is_empty() {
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
                    total,
                    &mut shards,
                    &mut stale,
                    &mut last_error,
                );
            }
            for grp_missing in &missing_by_group {
                if grp_missing.len() != 1 {
                    continue;
                }
                let missing_idx = grp_missing[0];
                let helper_indices = codec.local_helpers_for(missing_idx);
                if helper_indices.iter().all(|&h| shards[h].is_some()) {
                    let helpers: Vec<(usize, &[u8])> = helper_indices
                        .iter()
                        .map(|&h| (h, shards[h].as_deref().unwrap()))
                        .collect();
                    match reconstruct_ulrc_local_shard(&codec, missing_idx, &helpers) {
                        Ok(recovered) => shards[missing_idx] = Some(recovered),
                        Err(e) => last_error = e.to_string(),
                    }
                }
            }
            if shards[..need].iter().all(Option::is_some) {
                let decoded = decode_stripe(&codec, &shards);
                shards.clear();
                self.stripe_shards_scratch = shards;
                self.stripe_indices_scratch = indices;
                return Ok(decoded?);
            }

            let can_decode = |s: &[Option<Vec<u8>>]| -> bool {
                let have = s.iter().filter(|x| x.is_some()).count();
                if have < need {
                    return false;
                }
                let avail: Vec<bool> = s.iter().map(Option::is_some).collect();
                (0..need).all(|i| avail[i] || codec.plan_repair(i, &avail).is_some())
            };

            if !can_decode(&shards) {
                indices.clear();
                for slot_idx in 0..addrs.len().min(total) {
                    if !fetched[slot_idx] {
                        fetched[slot_idx] = true;
                        indices.push(slot_idx);
                    }
                }
                if !indices.is_empty() {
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
                        total,
                        &mut shards,
                        &mut stale,
                        &mut last_error,
                    );
                }
            }
            self.stripe_indices_scratch = indices;

            if can_decode(&shards) {
                let decoded = decode_stripe(&codec, &shards);
                shards.clear();
                self.stripe_shards_scratch = shards;
                return Ok(decoded?);
            }
            let have = shards.iter().filter(|x| x.is_some()).count();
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

    /// Uniform LRC byte-range GET using `OP_POOL_GET_RANGE` on only the touched
    /// data shard spans, with local-group pure-XOR strip recovery on single-shard
    /// failure and full `get_ulrc` fallback on multi-shard failures.
    #[allow(clippy::too_many_arguments)]
    pub fn get_range_ulrc(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
        k: u8,
        l: u8,
        g: u8,
        stripe_unit: u32,
    ) -> Result<Vec<u8>, SnodeClientError> {
        let codec = UniformCauchyLrcCodec::new(k, l, g)?;
        let m = g + l;
        let protection = ProtectionSpec::UniformLrc {
            k,
            l,
            g,
            stripe_unit,
        };
        let need = k as usize;
        let total = codec.total_shards();
        let mut refreshed = false;

        'retry: loop {
            let cache_idx = self.resolve_cached_targets_with_refresh(
                pool_id,
                chunk_id,
                &protection,
                need,
                &mut refreshed,
            )?;
            let addrs = self.placement_cache[cache_idx].1.clone();
            if addrs.len() < total {
                break 'retry;
            }
            let epoch = self.map.map_epoch;

            let mut orig_len: Option<u64> = None;
            let mut stale = false;
            for (probe_idx, &addr) in addrs.iter().take(total).enumerate() {
                match self.call_get_range_addr(
                    addr,
                    pool_id,
                    chunk_id,
                    0,
                    MZEC_HEADER_LEN as u32,
                    epoch,
                ) {
                    Ok(hdr_bytes) => match parse_shard_header(&hdr_bytes) {
                        Ok(hdr) if hdr.k == k && hdr.m == m => {
                            if hdr.shard_idx as usize != probe_idx {
                                break 'retry;
                            }
                            orig_len = Some(hdr.orig_len);
                            break;
                        }
                        _ => {}
                    },
                    Err(SnodeClientError::Rpc { code, .. }) if code == CODE_STALE_EPOCH => {
                        stale = true;
                    }
                    Err(_) => {}
                }
            }

            let Some(orig_len) = orig_len else {
                if stale && !refreshed {
                    refreshed = true;
                    self.refresh_map()?;
                    continue 'retry;
                }
                break 'retry;
            };

            let spans = stripe_range_shard_spans(orig_len, need, offset, len as usize);
            if spans.is_empty() {
                return Ok(Vec::new());
            }

            let total_out: usize = spans.iter().map(|&(_, _, s_len)| s_len).sum();
            let mut out = Vec::with_capacity(total_out);

            for (shard_idx, payload_off, span_len) in spans {
                let range_off = (MZEC_HEADER_LEN + payload_off) as u64;
                let Ok(range_len) = u32::try_from(span_len) else {
                    break 'retry;
                };
                match self.call_get_range_addr(
                    addrs[shard_idx],
                    pool_id,
                    chunk_id,
                    range_off,
                    range_len,
                    epoch,
                ) {
                    Ok(bytes) if bytes.len() == span_len => {
                        out.extend_from_slice(&bytes);
                        continue;
                    }
                    Err(SnodeClientError::Rpc { code, .. })
                        if code == CODE_STALE_EPOCH && !refreshed =>
                    {
                        refreshed = true;
                        self.refresh_map()?;
                        continue 'retry;
                    }
                    _ => {}
                }

                let helper_indices = codec.local_helpers_for(shard_idx);
                let mut helper_bufs: Vec<Vec<u8>> = Vec::with_capacity(helper_indices.len());
                let mut local_ok = true;
                for &h in &helper_indices {
                    match self.call_get_range_addr(
                        addrs[h],
                        pool_id,
                        chunk_id,
                        range_off,
                        range_len,
                        epoch,
                    ) {
                        Ok(buf) if buf.len() == span_len => {
                            helper_bufs.push(buf);
                        }
                        Err(SnodeClientError::Rpc { code, .. })
                            if code == CODE_STALE_EPOCH && !refreshed =>
                        {
                            refreshed = true;
                            self.refresh_map()?;
                            continue 'retry;
                        }
                        _ => {
                            local_ok = false;
                            break;
                        }
                    }
                }
                if local_ok {
                    let helper_refs: Vec<&[u8]> =
                        helper_bufs.iter().map(Vec::as_slice).collect();
                    let mut recovered = vec![0u8; span_len];
                    if reconstruct_ulrc_local_strip(&helper_refs, &mut recovered).is_ok() {
                        out.extend_from_slice(&recovered);
                        continue;
                    }
                }

                break 'retry;
            }

            return Ok(out);
        }

        let data = self.get_ulrc(pool_id, chunk_id, k, l, g, stripe_unit)?;
        let start = (offset as usize).min(data.len());
        let end = start.saturating_add(len as usize).min(data.len());
        Ok(data[start..end].to_vec())
    }

    /// Uniform LRC DELETE: sends `OP_POOL_DELETE` to all `k + g + l` targets.
    pub fn delete_ulrc(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        k: u8,
        l: u8,
        g: u8,
        stripe_unit: u32,
    ) -> Result<usize, SnodeClientError> {
        let protection = ProtectionSpec::UniformLrc {
            k,
            l,
            g,
            stripe_unit,
        };
        let need = k as usize;
        let total = k as usize + l as usize + g as usize;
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

    /// Client-side Uniform LRC repair.
    pub fn repair_ulrc(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        k: u8,
        l: u8,
        g: u8,
        stripe_unit: u32,
    ) -> Result<usize, SnodeClientError> {
        let codec = UniformCauchyLrcCodec::new(k, l, g)?;
        let m = g + l;
        let protection = ProtectionSpec::UniformLrc {
            k,
            l,
            g,
            stripe_unit,
        };
        let need = k as usize;
        let total = codec.total_shards();
        let cache_idx = self.resolve_cached_targets(pool_id, chunk_id, &protection, need)?;
        let addrs = self.placement_cache[cache_idx].1.clone();
        let epoch = self.map.map_epoch;

        let mut present = vec![false; total];
        for (slot_idx, &addr) in addrs.iter().take(total).enumerate() {
            if let Ok(hdr_bytes) = self.call_get_range_addr(
                addr,
                pool_id,
                chunk_id,
                0,
                MZEC_HEADER_LEN as u32,
                epoch,
            ) {
                if let Ok(hdr) = parse_shard_header(&hdr_bytes) {
                    if hdr.k == k && hdr.m == m && hdr.shard_idx as usize == slot_idx {
                        present[slot_idx] = true;
                    }
                }
            }
        }

        if present.iter().all(|&ok| ok) {
            return Ok(0);
        }

        let key_payload = encode_key_payload(pool_id, chunk_id);
        let mut shards: Vec<Option<Vec<u8>>> = vec![None; total];
        let mut repaired = 0usize;
        let mut still_missing: Vec<usize> = Vec::new();

        for grp in 0..(l as usize) {
            let local_parity_idx = need + (g as usize) + grp;
            let grp_members: Vec<usize> = codec.local_group_of(local_parity_idx).to_vec();
            let grp_missing: Vec<usize> = grp_members
                .iter()
                .copied()
                .filter(|&s| !present[s])
                .collect();
            if grp_missing.is_empty() {
                continue;
            }
            if grp_missing.len() == 1 {
                let target_idx = grp_missing[0];
                let helper_indices = codec.local_helpers_for(target_idx);
                let mut helpers_ok = true;
                for &h in &helper_indices {
                    if shards[h].is_some() {
                        continue;
                    }
                    let Some(&addr) = addrs.get(h) else {
                        helpers_ok = false;
                        break;
                    };
                    match self.call_addr(addr, OP_POOL_GET, epoch, &key_payload) {
                        Ok(body) => match parse_shard_header(&body) {
                            Ok(hdr) if hdr.k == k && hdr.m == m && hdr.shard_idx as usize == h => {
                                shards[h] = Some(body);
                            }
                            _ => {
                                present[h] = false;
                                helpers_ok = false;
                                break;
                            }
                        },
                        Err(_) => {
                            present[h] = false;
                            helpers_ok = false;
                            break;
                        }
                    }
                }
                if helpers_ok {
                    let helpers: Vec<(usize, &[u8])> = helper_indices
                        .iter()
                        .map(|&h| (h, shards[h].as_deref().unwrap()))
                        .collect();
                    if let Ok(reconstructed) =
                        reconstruct_ulrc_local_shard(&codec, target_idx, &helpers)
                    {
                        if let Some(key) = addrs.get(target_idx) {
                            self.put_to_device(key.0, pool_id, chunk_id, &reconstructed)?;
                            repaired += 1;
                        }
                        shards[target_idx] = Some(reconstructed);
                        present[target_idx] = true;
                        continue;
                    }
                }
                still_missing.push(target_idx);
            } else {
                still_missing.extend(grp_missing);
            }
        }

        if still_missing.is_empty() {
            return Ok(repaired);
        }

        for (slot_idx, &addr) in addrs.iter().take(total).enumerate() {
            if !present[slot_idx] || shards[slot_idx].is_some() {
                continue;
            }
            if let Ok(body) = self.call_addr(addr, OP_POOL_GET, epoch, &key_payload) {
                if let Ok(hdr) = parse_shard_header(&body) {
                    let idx = hdr.shard_idx as usize;
                    if hdr.k == k && hdr.m == m && idx < total && shards[idx].is_none() {
                        shards[idx] = Some(body);
                    }
                }
            }
        }

        let available: Vec<bool> = shards.iter().map(Option::is_some).collect();
        let missing: Vec<usize> = (0..total).filter(|&i| shards[i].is_none()).collect();
        if missing.is_empty() {
            return Ok(repaired);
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
        for idx in reconstructed {
            if let (Some(key), Some(shard_bytes)) = (addrs.get(idx), shards[idx].as_deref()) {
                self.put_to_device(key.0, pool_id, chunk_id, &shard_bytes)?;
                repaired += 1;
            }
        }
        Ok(repaired)
    }
}
