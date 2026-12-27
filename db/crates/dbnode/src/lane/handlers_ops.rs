//! Range scan, skip-scan, outbox, temp-pin, route sync, and drain handlers for [`LaneState`].

use std::collections::HashSet;

use morze_lsm::{next_prefix, CursorStep, LsmCursor, LsmError};
use morzedb_proto::{
    ErrorCode, KvPair, OutboxEntry, OutboxWatermark, RpcResponse, MAX_OUTBOX_BATCH,
    MAX_PREFIXES_PER_SKIP_SCAN, MAX_ROWS_PER_PAGE, MAX_WATERMARKS,
};
use morzedb_turso_lsm::{
    drive_cursor_op, AsyncSstIo, LaneDbHandle, SstReadKind, FLAG_HAS_OUTBOX_ROWS,
};
use turso_core::RowStorageEngine;

use super::{LaneState, CTR_OUTBOX_APPLIED, OUTBOX_WM_KEY_PREFIX, SYS_META_CF_ID};

const MAX_SKIP_SCAN_STEPS: usize = 4096;
const MAX_CURSOR_CACHE_MISS_RETRIES: usize = 8192;

fn drive_lsm_cursor_step_async<F, Y>(
    db: &LaneDbHandle,
    cf_id: u32,
    aio: &dyn AsyncSstIo,
    seen_metas: &mut HashSet<(u64, u64, u32)>,
    seen_blocks: &mut HashSet<(u64, u64, u32)>,
    yield_fn: &mut Y,
    mut op: F,
) -> Result<Option<(Vec<u8>, Vec<u8>)>, String>
where
    F: FnMut(&mut LsmCursor<'_>) -> Result<CursorStep, LsmError>,
    Y: FnMut() -> Result<(), String>,
{
    for _ in 0..MAX_CURSOR_CACHE_MISS_RETRIES {
        let step = db
            .engine
            .with_lsm_mut_no_bump(|lsm| {
                let mut cursor = lsm.cursor_cf(cf_id);
                op(&mut cursor).map_err(|e| e.to_string())
            })
            .map_err(|e| e.to_string())??;
        match step {
            CursorStep::Ready(entry) => {
                seen_metas.clear();
                seen_blocks.clear();
                return Ok(entry);
            }
            CursorStep::NeedMeta {
                sst_id,
                chunk_id,
                offset,
                len,
            } => {
                if !seen_metas.insert((sst_id, offset, len)) {
                    return Err(format!(
                        "SST meta cache miss loop on sst_id={sst_id} offset={offset} len={len}"
                    ));
                }
                seen_blocks.clear();
                let pending = aio.submit_read(SstReadKind::Meta, sst_id, chunk_id, offset, len);
                while !pending.is_finished() {
                    yield_fn()?;
                }
                let bytes = pending.take_result()?;
                db.engine
                    .with_lsm_mut_no_bump(|lsm| {
                        lsm.on_meta_loaded(sst_id, &bytes)
                            .map_err(|e| e.to_string())
                    })
                    .map_err(|e| e.to_string())??;
            }
            CursorStep::NeedBlock {
                sst_id,
                chunk_id,
                offset,
                len,
            } => {
                if !seen_blocks.insert((sst_id, offset, len)) {
                    return Err(format!(
                        "SST block cache miss loop on sst_id={sst_id} offset={offset} len={len}"
                    ));
                }
                let pending = aio.submit_read(SstReadKind::Block, sst_id, chunk_id, offset, len);
                while !pending.is_finished() {
                    yield_fn()?;
                }
                let bytes = pending.take_result()?;
                db.engine
                    .with_lsm_mut_no_bump(|lsm| {
                        lsm.on_block_loaded(sst_id, offset, &bytes)
                            .map_err(|e| e.to_string())
                    })
                    .map_err(|e| e.to_string())??;
            }
        }
    }
    Err("exceeded maximum async SST cache miss retries".to_string())
}

/// Cooperatively execute a bounded forward `ScanRange` via `AsyncSstIo` without
/// blocking the owning lane reactor thread.
#[allow(clippy::too_many_arguments)]
pub(crate) fn execute_scan_range_async<Y>(
    db: &LaneDbHandle,
    cf_id: u32,
    low_key: &[u8],
    high_key: &[u8],
    cap: usize,
    aio: &dyn AsyncSstIo,
    mut yield_fn: Y,
) -> Result<(Vec<KvPair>, bool), String>
where
    Y: FnMut() -> Result<(), String>,
{
    let mut resume = low_key.to_vec();
    let mut pairs = Vec::with_capacity(cap.min(64));
    let mut has_more = false;
    let mut seen_metas = HashSet::new();
    let mut seen_blocks = HashSet::new();
    let limit = cap.saturating_add(1);
    let mut collected = 0usize;

    loop {
        let mut need_io = None;
        let mut done = false;
        db.engine
            .with_lsm_mut_no_bump(|lsm| -> Result<(), String> {
                let mut cursor = lsm.cursor_cf(cf_id);
                let mut step = cursor.seek_ge(&resume).map_err(|e| e.to_string())?;
                loop {
                    match step {
                        CursorStep::Ready(None) => {
                            done = true;
                            break;
                        }
                        CursorStep::Ready(Some((k, v))) => {
                            seen_metas.clear();
                            seen_blocks.clear();
                            if !high_key.is_empty() && k.as_slice() >= high_key {
                                done = true;
                                break;
                            }
                            if pairs.len() >= cap {
                                has_more = true;
                                done = true;
                                break;
                            }
                            resume.clear();
                            resume.extend_from_slice(&k);
                            resume.push(0x00);
                            pairs.push(KvPair { key: k, val: v });
                            collected += 1;
                            if collected >= limit {
                                done = true;
                                break;
                            }
                            step = cursor.next().map_err(|e| e.to_string())?;
                        }
                        CursorStep::NeedMeta {
                            sst_id,
                            chunk_id,
                            offset,
                            len,
                        } => {
                            need_io = Some((SstReadKind::Meta, sst_id, chunk_id, offset, len));
                            break;
                        }
                        CursorStep::NeedBlock {
                            sst_id,
                            chunk_id,
                            offset,
                            len,
                        } => {
                            need_io = Some((SstReadKind::Block, sst_id, chunk_id, offset, len));
                            break;
                        }
                    }
                }
                Ok(())
            })
            .map_err(|e| e.to_string())??;

        if done {
            break;
        }
        if let Some((kind, sst_id, chunk_id, offset, len)) = need_io {
            match kind {
                SstReadKind::Meta => {
                    if !seen_metas.insert((sst_id, offset, len)) {
                        return Err(format!(
                            "SST meta cache miss loop on sst_id={sst_id} offset={offset} len={len}"
                        ));
                    }
                    seen_blocks.clear();
                }
                SstReadKind::Block => {
                    if !seen_blocks.insert((sst_id, offset, len)) {
                        return Err(format!(
                            "SST block cache miss loop on sst_id={sst_id} offset={offset} len={len}"
                        ));
                    }
                }
            }
            let pending = aio.submit_read(kind, sst_id, chunk_id, offset, len);
            while !pending.is_finished() {
                yield_fn()?;
            }
            let bytes = pending.take_result()?;
            db.engine
                .with_lsm_mut_no_bump(|lsm| match kind {
                    SstReadKind::Meta => lsm.on_meta_loaded(sst_id, &bytes).map_err(|e| e.to_string()),
                    SstReadKind::Block => {
                        lsm.on_block_loaded(sst_id, offset, &bytes).map_err(|e| e.to_string())
                    }
                })
                .map_err(|e| e.to_string())??;
        }
    }
    Ok((pairs, has_more))
}

/// Cooperatively execute a bounded `SkipScanPrefixes` via `AsyncSstIo` without
/// blocking the owning lane reactor thread.
pub(crate) fn execute_skip_scan_async<Y>(
    db: &LaneDbHandle,
    cf_id: u32,
    plen: usize,
    start_key: &[u8],
    cap: usize,
    aio: &dyn AsyncSstIo,
    mut yield_fn: Y,
) -> Result<(Vec<Vec<u8>>, bool), String>
where
    Y: FnMut() -> Result<(), String>,
{
    let mut prefixes: Vec<Vec<u8>> = Vec::new();
    let mut has_more = false;
    let mut seek_key = start_key.to_vec();
    let mut short_steps = 0usize;
    let mut seen_metas = HashSet::new();
    let mut seen_blocks = HashSet::new();

    loop {
        let found = drive_lsm_cursor_step_async(
            db,
            cf_id,
            aio,
            &mut seen_metas,
            &mut seen_blocks,
            &mut yield_fn,
            |c| c.seek_ge(&seek_key),
        )?;
        match found {
            Some((k, _)) => {
                if k.len() < plen {
                    short_steps += 1;
                    if short_steps >= MAX_SKIP_SCAN_STEPS {
                        has_more = true;
                        break;
                    }
                    let mut next = k;
                    next.push(0);
                    seek_key = next;
                    continue;
                }
                let prefix = k[..plen].to_vec();
                if prefixes.len() >= cap {
                    has_more = true;
                    break;
                }
                let Some(upper) = next_prefix(&prefix) else {
                    prefixes.push(prefix);
                    break;
                };
                prefixes.push(prefix);
                seek_key = upper;
            }
            None => break,
        }
    }
    Ok((prefixes, has_more))
}

impl LaneState {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn handle_scan_range(
        &mut self,
        shard_id: u64,
        route_epoch: u64,
        cf_id: u32,
        low_key: &[u8],
        high_key: &[u8],
        limit: u32,
        now_ms: u64,
    ) -> RpcResponse {
        if let Err(err) = self.ensure_shard_open(shard_id, now_ms) {
            return RpcResponse::Error(err);
        }
        let _ = self.reap_shard_if_expired(shard_id, now_ms);
        let Some(shard) = self.shards.get(shard_id) else {
            return self.err_response(ErrorCode::IoError, format!("shard {shard_id} missing"));
        };
        if shard.pending_evict {
            return self.err_response(
                ErrorCode::NotOwner,
                format!("shard {shard_id} is being evicted"),
            );
        }
        if route_epoch != 0 && route_epoch != shard.route_epoch {
            return self.err_response(
                ErrorCode::StaleEpoch,
                format!(
                    "stale route_epoch {route_epoch}, current {}",
                    shard.route_epoch
                ),
            );
        }
        if shard.splitting {
            return self.err_response(
                ErrorCode::ShardSplitting,
                format!("shard {shard_id} is splitting"),
            );
        }
        if shard.lock.is_held(now_ms) {
            return self.err_response(
                ErrorCode::Overloaded,
                format!("shard {shard_id} is locked by an active transaction"),
            );
        }
        let cap = if limit == 0 {
            MAX_ROWS_PER_PAGE
        } else {
            (limit as usize).min(MAX_ROWS_PER_PAGE)
        };
        let store = self.sst_store_for_shard(shard_id);
        let Some(shard) = self.shards.get(shard_id) else {
            return self.err_response(ErrorCode::IoError, format!("shard {shard_id} missing"));
        };
        let mut pairs = Vec::with_capacity(cap.min(64));
        let mut has_more = false;
        let mut resume = Vec::with_capacity(low_key.len() + 1);
        resume.extend_from_slice(low_key);
        let mut seen_blocks: HashSet<(u64, u64, u32)> = HashSet::new();
        let mut seen_metas: HashSet<(u64, u64, u32)> = HashSet::new();
        let scan_res = shard.db.engine.with_lsm_mut_no_bump(|lsm| -> Result<(), String> {
            loop {
                let mut need_io = None;
                let mut done = false;
                {
                    let mut cursor = lsm.cursor_cf(cf_id);
                    let mut step = cursor.seek_ge(&resume).map_err(|e| e.to_string())?;
                    loop {
                        match step {
                            CursorStep::Ready(None) => {
                                done = true;
                                break;
                            }
                            CursorStep::Ready(Some((k, v))) => {
                                seen_blocks.clear();
                                seen_metas.clear();
                                if !high_key.is_empty() && k.as_slice() >= high_key {
                                    done = true;
                                    break;
                                }
                                if pairs.len() >= cap {
                                    has_more = true;
                                    done = true;
                                    break;
                                }
                                resume.clear();
                                resume.extend_from_slice(&k);
                                resume.push(0x00);
                                pairs.push(KvPair { key: k, val: v });
                                step = cursor.next().map_err(|e| e.to_string())?;
                            }
                            CursorStep::NeedMeta {
                                sst_id,
                                chunk_id,
                                offset,
                                len,
                            } => {
                                need_io = Some((true, sst_id, chunk_id, offset, len));
                                break;
                            }
                            CursorStep::NeedBlock {
                                sst_id,
                                chunk_id,
                                offset,
                                len,
                            } => {
                                need_io = Some((false, sst_id, chunk_id, offset, len));
                                break;
                            }
                        }
                    }
                }
                if done {
                    break;
                }
                if let Some((is_meta, sst_id, chunk_id, offset, len)) = need_io {
                    if is_meta {
                        if !seen_metas.insert((sst_id, offset, len)) {
                            return Err(format!(
                                "SST meta cache miss loop on sst_id={sst_id} offset={offset} len={len}"
                            ));
                        }
                        seen_blocks.clear();
                        let bytes = store.get_range(chunk_id, offset, len)?;
                        lsm.on_meta_loaded(sst_id, &bytes).map_err(|e| e.to_string())?;
                    } else {
                        if !seen_blocks.insert((sst_id, offset, len)) {
                            return Err(format!(
                                "SST block cache miss loop on sst_id={sst_id} offset={offset} len={len}"
                            ));
                        }
                        let bytes = store.get_range(chunk_id, offset, len)?;
                        lsm.on_block_loaded(sst_id, offset, &bytes)
                            .map_err(|e| e.to_string())?;
                    }
                }
            }
            Ok(())
        });
        match scan_res {
            Ok(Ok(())) => RpcResponse::ScanRange { pairs, has_more },
            Ok(Err(e)) => self.err_response(ErrorCode::IoError, e),
            Err(e) => self.err_response(ErrorCode::IoError, e.to_string()),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn handle_skip_scan(
        &mut self,
        shard_id: u64,
        route_epoch: u64,
        cf_id: u32,
        prefix_len: u32,
        start_key: &[u8],
        limit: u32,
        now_ms: u64,
    ) -> RpcResponse {
        if prefix_len == 0 {
            return self.err_response(
                ErrorCode::InvalidArgument,
                "prefix_len must be > 0".to_string(),
            );
        }
        if let Err(err) = self.ensure_shard_open(shard_id, now_ms) {
            return RpcResponse::Error(err);
        }
        let _ = self.reap_shard_if_expired(shard_id, now_ms);
        let Some(shard) = self.shards.get(shard_id) else {
            return self.err_response(ErrorCode::IoError, format!("shard {shard_id} missing"));
        };
        if shard.pending_evict {
            return self.err_response(
                ErrorCode::NotOwner,
                format!("shard {shard_id} is being evicted"),
            );
        }
        if route_epoch != 0 && route_epoch != shard.route_epoch {
            return self.err_response(
                ErrorCode::StaleEpoch,
                format!(
                    "stale route_epoch {route_epoch}, current {}",
                    shard.route_epoch
                ),
            );
        }
        if shard.splitting {
            return self.err_response(
                ErrorCode::ShardSplitting,
                format!("shard {shard_id} is splitting"),
            );
        }
        if shard.lock.is_held(now_ms) {
            return self.err_response(
                ErrorCode::Overloaded,
                format!("shard {shard_id} is locked by an active transaction"),
            );
        }
        let cap = if limit == 0 {
            MAX_PREFIXES_PER_SKIP_SCAN
        } else {
            (limit as usize).min(MAX_PREFIXES_PER_SKIP_SCAN)
        };
        let plen = prefix_len as usize;
        let store = self.sst_store_for_shard(shard_id);
        let Some(shard) = self.shards.get(shard_id) else {
            return self.err_response(ErrorCode::IoError, format!("shard {shard_id} missing"));
        };
        let mut prefixes: Vec<Vec<u8>> = Vec::new();
        let mut has_more = false;
        let mut seek_key = start_key.to_vec();
        let mut short_steps = 0usize;

        loop {
            let step_res = shard.db.engine.with_lsm_mut_no_bump(|lsm| {
                drive_cursor_op(lsm, cf_id, store.as_ref(), |c| c.seek_ge(&seek_key))
            });
            match step_res {
                Ok(Ok(Some((k, _)))) => {
                    if k.len() < plen {
                        short_steps += 1;
                        if short_steps >= MAX_SKIP_SCAN_STEPS {
                            has_more = true;
                            break;
                        }
                        let mut next = k;
                        next.push(0);
                        seek_key = next;
                        continue;
                    }
                    let prefix = k[..plen].to_vec();
                    if prefixes.len() >= cap {
                        has_more = true;
                        break;
                    }
                    let Some(upper) = next_prefix(&prefix) else {
                        prefixes.push(prefix);
                        break;
                    };
                    prefixes.push(prefix);
                    seek_key = upper;
                }
                Ok(Ok(None)) => break,
                Ok(Err(e)) => return self.err_response(ErrorCode::IoError, e),
                Err(e) => return self.err_response(ErrorCode::IoError, e.to_string()),
            }
        }
        RpcResponse::SkipScanPrefixes { prefixes, has_more }
    }

    pub(crate) fn handle_outbox_apply(
        &mut self,
        target_shard_id: u64,
        source_shard_id: u64,
        entries: &[OutboxEntry],
        now_ms: u64,
    ) -> RpcResponse {
        if entries.len() > MAX_OUTBOX_BATCH {
            return self.err_response(
                ErrorCode::InvalidArgument,
                format!(
                    "outbox batch size {} exceeds max {MAX_OUTBOX_BATCH}",
                    entries.len()
                ),
            );
        }
        if let Err(err) = self.ensure_shard_open(target_shard_id, now_ms) {
            return RpcResponse::Error(err);
        }
        let _ = self.reap_shard_if_expired(target_shard_id, now_ms);
        let wal_sink = self.wal_sinks.get(&target_shard_id).cloned();
        let resp = {
            let Some(shard) = self.shards.get_mut(target_shard_id) else {
                return self.err_response(
                    ErrorCode::IoError,
                    format!("shard {target_shard_id} missing"),
                );
            };
            // Never commit another client's open interactive transaction or prepared DDL.
            if shard.lock.is_held(now_ms) {
                return self.err_response(
                    ErrorCode::Overloaded,
                    format!(
                        "target shard {target_shard_id} locked by active interactive transaction"
                    ),
                );
            }
            if shard.pending_wal_commit {
                return self.err_response(
                    ErrorCode::Overloaded,
                    format!("target shard {target_shard_id} has pending WAL commit"),
                );
            }
            if shard.splitting {
                return self.err_response(
                    ErrorCode::ShardSplitting,
                    format!("target shard {target_shard_id} is splitting"),
                );
            }
            if let Some(reason) = shard.wal_poisoned.clone() {
                return self.err_response(
                    ErrorCode::IoError,
                    format!("target shard {target_shard_id} WAL poisoned: {reason}"),
                );
            }
            let mut applied_count = 0u64;
            let orig_wm = shard
                .outbox_watermarks
                .get(&source_shard_id)
                .copied()
                .unwrap_or(0);
            let mut last_seq = orig_wm;
            let mut staged_keys: Vec<(u64, u64)> = Vec::new();
            for entry in entries {
                if shard.is_outbox_applied(source_shard_id, entry.outbox_seq) {
                    if entry.outbox_seq > last_seq {
                        last_seq = entry.outbox_seq;
                    }
                    continue;
                }
                let mut key = Vec::with_capacity(16 + entry.target_hash.len());
                key.extend_from_slice(&source_shard_id.to_be_bytes());
                key.extend_from_slice(&entry.outbox_seq.to_be_bytes());
                key.extend_from_slice(&entry.target_hash);
                let mut val = Vec::with_capacity(16 + entry.op_kind.len());
                val.extend_from_slice(&entry.delta.to_le_bytes());
                val.extend_from_slice(entry.op_kind.as_bytes());
                if let Err(e) = shard.db.engine.stage_system_put(SYS_META_CF_ID, key, val) {
                    let msg = e.to_string();
                    if self.rollback_shard_or_evict(target_shard_id, now_ms, false, false) {
                        if let Some(shard) = self.shards.get_mut(target_shard_id) {
                            let _ = shard.apply_pending_reload(now_ms);
                        }
                    }
                    return self.err_response(ErrorCode::IoError, msg);
                }
                staged_keys.push((source_shard_id, entry.outbox_seq));
                applied_count = applied_count.saturating_add(1);
                if entry.outbox_seq > last_seq {
                    last_seq = entry.outbox_seq;
                }
            }
            if !staged_keys.is_empty() {
                if last_seq > orig_wm {
                    let mut wm_key = Vec::with_capacity(OUTBOX_WM_KEY_PREFIX.len() + 8);
                    wm_key.extend_from_slice(OUTBOX_WM_KEY_PREFIX);
                    wm_key.extend_from_slice(&source_shard_id.to_be_bytes());
                    let wm_val = last_seq.to_be_bytes().to_vec();
                    if let Err(e) = shard
                        .db
                        .engine
                        .stage_system_put(SYS_META_CF_ID, wm_key, wm_val)
                    {
                        let msg = e.to_string();
                        if self.rollback_shard_or_evict(target_shard_id, now_ms, false, false) {
                            if let Some(shard) = self.shards.get_mut(target_shard_id) {
                                let _ = shard.apply_pending_reload(now_ms);
                            }
                        }
                        return self.err_response(ErrorCode::IoError, msg);
                    }
                }
                shard.db.engine.set_pending_flags(FLAG_HAS_OUTBOX_ROWS);
                if let Err(e) = RowStorageEngine::commit(&*shard.db.engine) {
                    let msg = e.to_string();
                    if self.rollback_shard_or_evict(target_shard_id, now_ms, false, false) {
                        if let Some(shard) = self.shards.get_mut(target_shard_id) {
                            let _ = shard.apply_pending_reload(now_ms);
                        }
                    }
                    return self.err_response(ErrorCode::IoError, msg);
                }
                for (src, seq) in staged_keys {
                    shard.record_outbox_applied(src, seq);
                }
                if let Ok(next_seq) = shard.db.engine.next_tx_seq() {
                    shard.next_tx_seq = next_seq;
                }
                if let Some(ws) = wal_sink {
                    shard.wal_seg_seq = shard.wal_seg_seq.max(ws.last_seg_seq());
                }
                shard.dirty = true;
            }
            let _ = shard.apply_pending_reload(now_ms);
            RpcResponse::OutboxApply {
                applied_count,
                last_seq,
            }
        };
        self.shards.refresh_shard_memtable_bytes(target_shard_id);
        if let RpcResponse::OutboxApply { applied_count, .. } = &resp {
            if let Some(m) = self.metrics.as_mut() {
                m.add_counter_id(CTR_OUTBOX_APPLIED, *applied_count);
            }
        }
        resp
    }

    pub(crate) fn handle_query_outbox(
        &mut self,
        shard_id: u64,
        limit: u32,
        now_ms: u64,
    ) -> RpcResponse {
        if let Err(err) = self.ensure_shard_open(shard_id, now_ms) {
            return RpcResponse::Error(err);
        }
        let Some(shard) = self.shards.get(shard_id) else {
            return self.err_response(ErrorCode::IoError, format!("shard {shard_id} missing"));
        };
        let cap = if limit == 0 {
            MAX_WATERMARKS
        } else {
            (limit as usize).min(MAX_WATERMARKS)
        };
        let watermarks = shard
            .outbox_watermarks
            .iter()
            .take(cap)
            .map(|(&source_shard_id, &applied_seq)| OutboxWatermark {
                source_shard_id,
                applied_seq,
            })
            .collect();
        RpcResponse::QueryOutbox {
            pending_count: shard.outbox_pending_count,
            max_outbox_seq: shard.outbox_max_seq,
            watermarks,
        }
    }

    pub(crate) fn handle_temp_pin(
        &mut self,
        target_hash: Vec<u8>,
        ttl_ms: u64,
        _client_instance_id: u64,
        _request_id: u64,
        now_ms: u64,
    ) -> RpcResponse {
        if let Err(err) = self.require_valid_host_lease(now_ms) {
            return RpcResponse::Error(err);
        }
        match self.temp_pins.pin(target_hash.clone(), ttl_ms, now_ms) {
            Ok(expires_at_ms) => {
                if !self.try_enqueue_bg(super::BgJob::TempPin { target_hash, ttl_ms }) {
                    return self.err_response(
                        ErrorCode::Overloaded,
                        "background job queue full; cannot propagate temp pin".to_string(),
                    );
                }
                RpcResponse::TempPin { expires_at_ms }
            }
            Err(e) => self.err_response(ErrorCode::InvalidArgument, e),
        }
    }

    pub(crate) fn handle_sync_routes(
        &self,
        since_route_epoch: u64,
        after_shard_id: u64,
        limit: u32,
    ) -> RpcResponse {
        let page = self.sync_routes(since_route_epoch, after_shard_id, limit);
        RpcResponse::SyncRoutes {
            routes: page.routes,
            latest_route_epoch: page.latest_route_epoch,
            next_route_epoch: page.next_route_epoch,
            next_after_shard_id: page.next_after_shard_id,
            has_more: page.has_more,
            table_groups: self.table_groups_info(),
        }
    }

    pub(crate) fn handle_drain(&mut self, timeout_ms: u64, now_ms: u64) -> RpcResponse {
        let deadline = if timeout_ms > 0 {
            std::time::Instant::now().checked_add(std::time::Duration::from_millis(timeout_ms))
        } else {
            None
        };
        let _ = self.reap_expired_txs(now_ms);
        let sids = self.shards.shard_ids();
        let mut drained_shards = 0u32;
        let mut ok = true;
        for sid in sids {
            if deadline.is_some_and(|d| std::time::Instant::now() >= d) {
                ok = false;
                break;
            }
            let is_split = self
                .shards
                .get(sid)
                .is_some_and(|s| s.state == "split")
                || self.get_shard(sid).is_some_and(|r| r.state == "split");
            if is_split {
                self.shards.remove(sid);
                self.wal_sinks.remove(&sid);
                continue;
            }
            let (is_dirty, busy) = match self.shards.get(sid) {
                Some(s) => (
                    s.dirty,
                    s.pending_reload.is_some()
                        || s.lock.is_held(now_ms)
                        || s.flush_in_flight
                        || s.compact_in_flight
                        || s.splitting
                        || s.pending_wal_commit,
                ),
                None => continue,
            };
            if busy {
                ok = false;
                continue;
            }
            if is_dirty {
                if self.flush_shard_sync(sid, now_ms).is_ok() {
                    drained_shards = drained_shards.saturating_add(1);
                } else {
                    ok = false;
                }
            } else {
                drained_shards = drained_shards.saturating_add(1);
            }
        }
        RpcResponse::Drain { drained_shards, ok }
    }
}
