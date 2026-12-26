//! Pluggable SSTable chunk store, WAL sink traits, and sans-IO LSM drivers.

use std::collections::{HashMap, HashSet};
use std::sync::RwLock;

use morze_lsm::{CursorStep, LsmCursor, LsmEngine, LsmError, LsmGet};

use crate::async_io::{AsyncSstIo, PendingSstRead, SstReadKind};

/// Synchronous chunk reader/writer used to satisfy `morze-lsm` `NeedMeta` and
/// `NeedBlock` requests.
pub trait SstChunkStore: Send + Sync {
    fn get_range(&self, chunk_id: u128, offset: u64, len: u32) -> Result<Vec<u8>, String>;
    fn put_chunk(&self, chunk_id: u128, data: Vec<u8>) -> Result<(), String>;
}

/// In-memory [`SstChunkStore`] implementation for local engines and tests.
#[derive(Debug, Default)]
pub struct InMemoryChunkStore {
    chunks: RwLock<HashMap<u128, Vec<u8>>>,
}

impl InMemoryChunkStore {
    pub fn new() -> Self {
        Self::default()
    }
}

impl SstChunkStore for InMemoryChunkStore {
    fn get_range(&self, chunk_id: u128, offset: u64, len: u32) -> Result<Vec<u8>, String> {
        let chunks = self
            .chunks
            .read()
            .map_err(|_| "chunk store lock poisoned".to_string())?;
        let chunk = chunks
            .get(&chunk_id)
            .ok_or_else(|| format!("missing chunk {chunk_id}"))?;
        let start =
            usize::try_from(offset).map_err(|_| "chunk range offset overflow".to_string())?;
        let length =
            usize::try_from(len).map_err(|_| "chunk range length overflow".to_string())?;
        let end = start
            .checked_add(length)
            .ok_or_else(|| "chunk range overflow".to_string())?;
        if end > chunk.len() {
            return Err(format!(
                "chunk {chunk_id} range {start}..{end} out of bounds (len {})",
                chunk.len()
            ));
        }
        Ok(chunk[start..end].to_vec())
    }

    fn put_chunk(&self, chunk_id: u128, data: Vec<u8>) -> Result<(), String> {
        let mut chunks = self
            .chunks
            .write()
            .map_err(|_| "chunk store lock poisoned".to_string())?;
        chunks.insert(chunk_id, data);
        Ok(())
    }
}

/// Synchronous WAL sink receiving encoded `MDBC` commit-batch frames.
pub trait WalSink: Send + Sync {
    fn append(&self, frame: &[u8]) -> Result<(), String>;
}

/// In-memory [`WalSink`] retaining all appended `MDBC` frames in commit order.
#[derive(Debug, Default)]
pub struct InMemoryWalSink {
    frames: RwLock<Vec<Vec<u8>>>,
}

impl InMemoryWalSink {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn snapshot_frames(&self) -> Vec<Vec<u8>> {
        self.frames
            .read()
            .map(|g| g.clone())
            .unwrap_or_default()
    }
}

impl WalSink for InMemoryWalSink {
    fn append(&self, frame: &[u8]) -> Result<(), String> {
        let mut frames = self
            .frames
            .write()
            .map_err(|_| "WAL sink lock poisoned".to_string())?;
        frames.push(frame.to_vec());
        Ok(())
    }
}

const MAX_SEEN_BLOCKS: usize = 65_536;
const MAX_SEEN_METAS: usize = 65_536;

/// Result of a single non-blocking step against an [`AsyncSstIo`] backend.
pub enum AsyncStep<T> {
    Ready(T),
    Pending(PendingSstRead),
}

/// Record a `NeedMeta` key and abort if it forms a cycle or exceeds `MAX_SEEN_METAS`.
pub(crate) fn record_seen_meta(
    seen_metas: &mut HashSet<(u64, u64, u32)>,
    sst_id: u64,
    offset: u64,
    len: u32,
) -> Result<(), String> {
    let key = (sst_id, offset, len);
    if !seen_metas.insert(key) {
        return Err(format!(
            "SST meta ({sst_id}, {offset}, {len}) could not be cached or thrashed; aborting cursor loop"
        ));
    }
    if seen_metas.len() > MAX_SEEN_METAS {
        return Err(format!(
            "exceeded {MAX_SEEN_METAS} consecutive distinct SST meta loads without progress; aborting cursor loop"
        ));
    }
    Ok(())
}

/// Record a `NeedBlock` key and abort if it forms a cycle or exceeds `MAX_SEEN_BLOCKS`.
pub(crate) fn record_seen_block(
    seen_blocks: &mut HashSet<(u64, u64, u32)>,
    sst_id: u64,
    offset: u64,
    len: u32,
) -> Result<(), String> {
    let key = (sst_id, offset, len);
    if !seen_blocks.insert(key) {
        return Err(format!(
            "SST block ({sst_id}, {offset}, {len}) could not be cached or thrashed; aborting cursor loop"
        ));
    }
    if seen_blocks.len() > MAX_SEEN_BLOCKS {
        return Err(format!(
            "exceeded {MAX_SEEN_BLOCKS} consecutive distinct SST block loads without progress; aborting cursor loop"
        ));
    }
    Ok(())
}

/// Feed a completed [`PendingSstRead`] into `engine`.
pub(crate) fn apply_completed_read(
    engine: &mut LsmEngine,
    pending: PendingSstRead,
) -> Result<(), String> {
    let kind = pending.kind;
    let sst_id = pending.sst_id;
    let offset = pending.offset;
    let bytes = pending.take_result()?;
    match kind {
        SstReadKind::Meta => engine
            .on_meta_loaded(sst_id, &bytes)
            .map_err(|e| e.to_string()),
        SstReadKind::Block => engine
            .on_block_loaded(sst_id, offset, &bytes)
            .map_err(|e| e.to_string()),
    }
}

/// Perform a direct point lookup via [`LsmEngine::get_cf`] (no `LsmCursor`
/// allocation or `SstMeta` cloning), driving `NeedMeta`/`NeedBlock`
/// synchronously against `store`.
pub fn drive_get_cf(
    engine: &mut LsmEngine,
    cf_id: u32,
    key: &[u8],
    store: &dyn SstChunkStore,
) -> Result<Option<Vec<u8>>, String> {
    let mut seen_blocks: HashSet<(u64, u64, u32)> = HashSet::new();
    let mut seen_metas: HashSet<(u64, u64, u32)> = HashSet::new();
    loop {
        match engine.get_cf(cf_id, key) {
            LsmGet::Hit(val) => return Ok(val),
            LsmGet::NeedMeta {
                sst_id,
                chunk_id,
                offset,
                len,
            } => {
                record_seen_meta(&mut seen_metas, sst_id, offset, len)?;
                seen_blocks.clear();
                let bytes = store.get_range(chunk_id, offset, len)?;
                engine
                    .on_meta_loaded(sst_id, &bytes)
                    .map_err(|e| e.to_string())?;
            }
            LsmGet::NeedBlock {
                sst_id,
                chunk_id,
                offset,
                len,
            } => {
                record_seen_block(&mut seen_blocks, sst_id, offset, len)?;
                let bytes = store.get_range(chunk_id, offset, len)?;
                engine
                    .on_block_loaded(sst_id, offset, &bytes)
                    .map_err(|e| e.to_string())?;
            }
        }
    }
}

/// Perform a single non-blocking direct point lookup via [`LsmEngine::get_cf`],
/// submitting an async read on cache miss instead of blocking.
pub(crate) fn step_get_cf_async(
    engine: &mut LsmEngine,
    cf_id: u32,
    key: &[u8],
    async_io: &dyn AsyncSstIo,
    seen_metas: &mut HashSet<(u64, u64, u32)>,
    seen_blocks: &mut HashSet<(u64, u64, u32)>,
) -> Result<AsyncStep<Option<Vec<u8>>>, String> {
    match engine.get_cf(cf_id, key) {
        LsmGet::Hit(val) => {
            seen_metas.clear();
            seen_blocks.clear();
            Ok(AsyncStep::Ready(val))
        }
        LsmGet::NeedMeta {
            sst_id,
            chunk_id,
            offset,
            len,
        } => {
            record_seen_meta(seen_metas, sst_id, offset, len)?;
            seen_blocks.clear();
            Ok(AsyncStep::Pending(async_io.submit_read(
                SstReadKind::Meta,
                sst_id,
                chunk_id,
                offset,
                len,
            )))
        }
        LsmGet::NeedBlock {
            sst_id,
            chunk_id,
            offset,
            len,
        } => {
            record_seen_block(seen_blocks, sst_id, offset, len)?;
            Ok(AsyncStep::Pending(async_io.submit_read(
                SstReadKind::Block,
                sst_id,
                chunk_id,
                offset,
                len,
            )))
        }
    }
}

/// Perform a single non-blocking [`LsmCursor`] step, submitting an async read
/// on cache miss instead of blocking.
///
/// Because each step recreates a fresh [`LsmCursor`] around cache misses,
/// general multi-block and multi-SST L0 scans require
/// `max_cached_blocks >= max(2, overlapping L0 SSTs)` (the default is `256`).
pub(crate) fn step_cursor_op_async<F>(
    engine: &mut LsmEngine,
    cf_id: u32,
    async_io: &dyn AsyncSstIo,
    seen_metas: &mut HashSet<(u64, u64, u32)>,
    seen_blocks: &mut HashSet<(u64, u64, u32)>,
    mut op: F,
) -> Result<AsyncStep<Option<(Vec<u8>, Vec<u8>)>>, String>
where
    F: FnMut(&mut LsmCursor<'_>) -> Result<CursorStep, LsmError>,
{
    let step = {
        let mut cursor = engine.cursor_cf(cf_id);
        op(&mut cursor).map_err(|e| e.to_string())?
    };
    match step {
        CursorStep::Ready(entry) => {
            seen_metas.clear();
            seen_blocks.clear();
            Ok(AsyncStep::Ready(entry))
        }
        CursorStep::NeedMeta {
            sst_id,
            chunk_id,
            offset,
            len,
        } => {
            record_seen_meta(seen_metas, sst_id, offset, len)?;
            seen_blocks.clear();
            Ok(AsyncStep::Pending(async_io.submit_read(
                SstReadKind::Meta,
                sst_id,
                chunk_id,
                offset,
                len,
            )))
        }
        CursorStep::NeedBlock {
            sst_id,
            chunk_id,
            offset,
            len,
        } => {
            record_seen_block(seen_blocks, sst_id, offset, len)?;
            Ok(AsyncStep::Pending(async_io.submit_read(
                SstReadKind::Block,
                sst_id,
                chunk_id,
                offset,
                len,
            )))
        }
    }
}

/// Drive a single [`LsmCursor`] operation synchronously against `store` until
/// it produces `CursorStep::Ready`.
pub fn drive_cursor_op<F>(
    engine: &mut LsmEngine,
    cf_id: u32,
    store: &dyn SstChunkStore,
    mut op: F,
) -> Result<Option<(Vec<u8>, Vec<u8>)>, String>
where
    F: FnMut(&mut LsmCursor<'_>) -> Result<CursorStep, LsmError>,
{
    let mut seen_blocks: HashSet<(u64, u64, u32)> = HashSet::new();
    let mut seen_metas: HashSet<(u64, u64, u32)> = HashSet::new();
    loop {
        let step = {
            let mut cursor = engine.cursor_cf(cf_id);
            op(&mut cursor).map_err(|e| e.to_string())?
        };
        match step {
            CursorStep::Ready(entry) => return Ok(entry),
            CursorStep::NeedMeta {
                sst_id,
                chunk_id,
                offset,
                len,
            } => {
                record_seen_meta(&mut seen_metas, sst_id, offset, len)?;
                seen_blocks.clear();
                let bytes = store.get_range(chunk_id, offset, len)?;
                engine
                    .on_meta_loaded(sst_id, &bytes)
                    .map_err(|e| e.to_string())?;
            }
            CursorStep::NeedBlock {
                sst_id,
                chunk_id,
                offset,
                len,
            } => {
                record_seen_block(&mut seen_blocks, sst_id, offset, len)?;
                let bytes = store.get_range(chunk_id, offset, len)?;
                engine
                    .on_block_loaded(sst_id, offset, &bytes)
                    .map_err(|e| e.to_string())?;
            }
        }
    }
}

/// Drive a forward scan of up to `limit` LSM entries starting at `start_key`
/// within `prefix`, reusing a single [`LsmCursor`] across consecutive steps.
pub fn drive_cursor_batch_forward(
    engine: &mut LsmEngine,
    cf_id: u32,
    prefix: &[u8],
    start_key: &[u8],
    limit: usize,
    store: &dyn SstChunkStore,
    out: &mut Vec<(Vec<u8>, Vec<u8>)>,
) -> Result<bool, String> {
    let mut resume = Vec::with_capacity(start_key.len() + 1);
    resume.extend_from_slice(start_key);
    drive_cursor_batch_forward_with_scratch(
        engine,
        cf_id,
        prefix,
        limit,
        store,
        &mut resume,
        out,
    )
}

/// Variant of [`drive_cursor_batch_forward`] reusing a caller-owned `resume_key`
/// scratch buffer (initialized to the inclusive start key by the caller).
pub fn drive_cursor_batch_forward_with_scratch(
    engine: &mut LsmEngine,
    cf_id: u32,
    prefix: &[u8],
    limit: usize,
    store: &dyn SstChunkStore,
    resume_key: &mut Vec<u8>,
    out: &mut Vec<(Vec<u8>, Vec<u8>)>,
) -> Result<bool, String> {
    if limit == 0 {
        return Ok(false);
    }
    let mut exhausted = false;
    let mut pushed = 0usize;
    let mut seen_blocks: HashSet<(u64, u64, u32)> = HashSet::new();
    let mut seen_metas: HashSet<(u64, u64, u32)> = HashSet::new();
    loop {
        let mut need_io = None;
        {
            let mut cursor = engine.cursor_cf(cf_id);
            let mut step = cursor.seek_ge(resume_key).map_err(|e| e.to_string())?;
            loop {
                match step {
                    CursorStep::Ready(None) => {
                        exhausted = true;
                        break;
                    }
                    CursorStep::Ready(Some((k, v))) => {
                        seen_blocks.clear();
                        seen_metas.clear();
                        if pushed >= limit {
                            break;
                        }
                        if !k.starts_with(prefix) {
                            exhausted = true;
                            break;
                        }
                        resume_key.clear();
                        resume_key.extend_from_slice(&k);
                        resume_key.push(0x00);
                        out.push((k, v));
                        pushed += 1;
                        if pushed >= limit {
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
        match need_io {
            None => return Ok(exhausted),
            Some((true, sst_id, chunk_id, offset, len)) => {
                record_seen_meta(&mut seen_metas, sst_id, offset, len)?;
                seen_blocks.clear();
                let bytes = store.get_range(chunk_id, offset, len)?;
                engine
                    .on_meta_loaded(sst_id, &bytes)
                    .map_err(|e| e.to_string())?;
            }
            Some((false, sst_id, chunk_id, offset, len)) => {
                record_seen_block(&mut seen_blocks, sst_id, offset, len)?;
                let bytes = store.get_range(chunk_id, offset, len)?;
                engine
                    .on_block_loaded(sst_id, offset, &bytes)
                    .map_err(|e| e.to_string())?;
            }
        }
    }
}

/// Drive a backward scan of up to `limit` LSM entries strictly `< max_key`
/// within `prefix`, reusing a single [`LsmCursor`] across consecutive steps.
pub fn drive_cursor_batch_backward(
    engine: &mut LsmEngine,
    cf_id: u32,
    prefix: &[u8],
    max_key: &[u8],
    limit: usize,
    store: &dyn SstChunkStore,
    out: &mut Vec<(Vec<u8>, Vec<u8>)>,
) -> Result<bool, String> {
    let mut resume = max_key.to_vec();
    drive_cursor_batch_backward_with_scratch(
        engine,
        cf_id,
        prefix,
        limit,
        store,
        &mut resume,
        out,
    )
}

/// Variant of [`drive_cursor_batch_backward`] reusing a caller-owned
/// `resume_key` scratch buffer (initialized to the exclusive upper bound).
pub fn drive_cursor_batch_backward_with_scratch(
    engine: &mut LsmEngine,
    cf_id: u32,
    prefix: &[u8],
    limit: usize,
    store: &dyn SstChunkStore,
    resume_key: &mut Vec<u8>,
    out: &mut Vec<(Vec<u8>, Vec<u8>)>,
) -> Result<bool, String> {
    if limit == 0 {
        return Ok(false);
    }
    let mut exhausted = false;
    let mut pushed = 0usize;
    let mut seen_blocks: HashSet<(u64, u64, u32)> = HashSet::new();
    let mut seen_metas: HashSet<(u64, u64, u32)> = HashSet::new();
    loop {
        let mut need_io = None;
        {
            let mut cursor = engine.cursor_cf(cf_id);
            let mut step = cursor.seek_lt(resume_key).map_err(|e| e.to_string())?;
            loop {
                match step {
                    CursorStep::Ready(None) => {
                        exhausted = true;
                        break;
                    }
                    CursorStep::Ready(Some((k, v))) => {
                        seen_blocks.clear();
                        seen_metas.clear();
                        if pushed >= limit {
                            break;
                        }
                        if !k.starts_with(prefix) {
                            exhausted = true;
                            break;
                        }
                        resume_key.clear();
                        resume_key.extend_from_slice(&k);
                        out.push((k, v));
                        pushed += 1;
                        if pushed >= limit {
                            break;
                        }
                        step = cursor.prev().map_err(|e| e.to_string())?;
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
        match need_io {
            None => return Ok(exhausted),
            Some((true, sst_id, chunk_id, offset, len)) => {
                record_seen_meta(&mut seen_metas, sst_id, offset, len)?;
                seen_blocks.clear();
                let bytes = store.get_range(chunk_id, offset, len)?;
                engine
                    .on_meta_loaded(sst_id, &bytes)
                    .map_err(|e| e.to_string())?;
            }
            Some((false, sst_id, chunk_id, offset, len)) => {
                record_seen_block(&mut seen_blocks, sst_id, offset, len)?;
                let bytes = store.get_range(chunk_id, offset, len)?;
                engine
                    .on_block_loaded(sst_id, offset, &bytes)
                    .map_err(|e| e.to_string())?;
            }
        }
    }
}

const CLEAR_PREFIX_BATCH_SIZE: usize = 256;

/// Materialize per-key tombstones into `lsm`'s active MemTables for every live
/// key masked by `cleared` so subsequent SST flushes and WAL truncation never
/// resurrect rows removed by `ClearPrefix`.
///
/// Returns the sorted, deduplicated list of column family IDs where at least
/// one tombstone was written.
pub fn materialize_cleared_prefixes_into_lsm(
    lsm: &mut LsmEngine,
    store: &dyn SstChunkStore,
    cleared: &crate::engine::ClearedPrefixesSnapshot,
    lsn: u64,
) -> Result<Vec<u32>, String> {
    let mut touched_cfs = Vec::new();
    let mut batch: Vec<(Vec<u8>, Vec<u8>)> = Vec::with_capacity(CLEAR_PREFIX_BATCH_SIZE);
    let mut resume: Vec<u8> = Vec::new();

    for (&cf_id, prefixes) in &cleared.entries {
        if prefixes.is_empty() {
            continue;
        }
        let mut cf_touched = false;
        for (prefix, (_gen, live_keys)) in prefixes {
            resume.clear();
            resume.extend_from_slice(prefix);
            loop {
                batch.clear();
                let exhausted = drive_cursor_batch_forward_with_scratch(
                    lsm,
                    cf_id,
                    prefix,
                    CLEAR_PREFIX_BATCH_SIZE,
                    store,
                    &mut resume,
                    &mut batch,
                )?;
                for (k, _v) in batch.drain(..) {
                    if !live_keys.contains(&k) {
                        lsm.delete_cf(cf_id, k, lsn);
                        cf_touched = true;
                    }
                }
                if exhausted {
                    break;
                }
            }
        }
        if cf_touched {
            touched_cfs.push(cf_id);
        }
    }
    Ok(touched_cfs)
}

#[cfg(test)]
mod tests {
    use super::*;
    use morze_lsm::{LsmConfig, LsmManifest};

    fn make_engine_with_one_sst() -> (LsmEngine, InMemoryChunkStore, u64, u128, u32) {
        let mut engine = LsmEngine::open(LsmConfig::default(), LsmManifest::new(4));
        let store = InMemoryChunkStore::new();
        engine.put(b"k".to_vec(), b"v".to_vec(), 1);
        engine.freeze_memtable();
        let chunk_id: u128 = 42;
        let (meta, bytes) = engine
            .build_l0_sst_cf(0, chunk_id as u64, (chunk_id >> 64) as u64)
            .expect("build sst");
        let sst_id = meta.sst_id;
        let first_block_len = meta.index_off as u32;
        store.put_chunk(chunk_id, bytes).expect("put chunk");
        engine.commit_flush(meta, 1);
        (engine, store, sst_id, chunk_id, first_block_len)
    }

    #[test]
    fn drive_cursor_op_breaks_two_block_thrashing() {
        let (mut engine, store, sst_id, chunk_id, block_len) = make_engine_with_one_sst();
        struct AliasBlockStore(InMemoryChunkStore, u32);
        impl SstChunkStore for AliasBlockStore {
            fn get_range(&self, chunk_id: u128, _offset: u64, _len: u32) -> Result<Vec<u8>, String> {
                self.0.get_range(chunk_id, 0, self.1)
            }
            fn put_chunk(&self, chunk_id: u128, data: Vec<u8>) -> Result<(), String> {
                self.0.put_chunk(chunk_id, data)
            }
        }
        let store = AliasBlockStore(store, block_len);
        let mut calls = 0usize;
        let err = drive_cursor_op(&mut engine, 0, &store, |_cursor| {
            let call = calls;
            calls += 1;
            let offset = if call % 2 == 0 { 0 } else { 4096 };
            Ok(CursorStep::NeedBlock {
                sst_id,
                chunk_id,
                offset,
                len: block_len,
            })
        })
        .expect_err("alternating NeedBlock(A)/NeedBlock(B) must abort immediately on cycle");
        assert!(err.contains("thrashed"), "unexpected error: {err}");
        assert_eq!(calls, 3, "A -> B -> A cycle must abort on 3rd step");
    }

    #[test]
    fn drive_cursor_op_allows_100_distinct_consecutive_block_loads() {
        let (mut engine, store, sst_id, chunk_id, block_len) = make_engine_with_one_sst();
        struct AliasBlockStore(InMemoryChunkStore, u32);
        impl SstChunkStore for AliasBlockStore {
            fn get_range(&self, chunk_id: u128, _offset: u64, _len: u32) -> Result<Vec<u8>, String> {
                self.0.get_range(chunk_id, 0, self.1)
            }
            fn put_chunk(&self, chunk_id: u128, data: Vec<u8>) -> Result<(), String> {
                self.0.put_chunk(chunk_id, data)
            }
        }
        let store = AliasBlockStore(store, block_len);
        let mut calls = 0usize;
        let res = drive_cursor_op(&mut engine, 0, &store, |_cursor| {
            let call = calls;
            calls += 1;
            if call < 100 {
                Ok(CursorStep::NeedBlock {
                    sst_id,
                    chunk_id,
                    offset: (call as u64) * 4096,
                    len: block_len,
                })
            } else {
                Ok(CursorStep::Ready(Some((b"k".to_vec(), b"v".to_vec()))))
            }
        })
        .expect("100 distinct consecutive block loads must succeed");
        assert_eq!(res, Some((b"k".to_vec(), b"v".to_vec())));
        assert_eq!(calls, 101);
    }

    #[test]
    fn drive_cursor_op_breaks_repeated_need_meta_loop() {
        let (mut engine, store, sst_id, chunk_id, _) = make_engine_with_one_sst();
        let (meta_off, meta_len) = engine.manifest().find_sst(sst_id).unwrap().meta_region();
        let mut calls = 0usize;
        let err = drive_cursor_op(&mut engine, 0, &store, |_cursor| {
            calls += 1;
            Ok(CursorStep::NeedMeta {
                sst_id,
                chunk_id,
                offset: meta_off,
                len: meta_len,
            })
        })
        .expect_err("repeated NeedMeta must abort");
        assert!(
            err.contains("SST meta") && err.contains("thrashed"),
            "unexpected error: {err}"
        );
        assert_eq!(calls, 2, "repeat NeedMeta must abort on 2nd step");
    }

    #[test]
    fn drive_get_cf_direct_lookup_hits_flushed_sst() {
        let (mut engine, store, _, _, _) = make_engine_with_one_sst();
        assert_eq!(
            drive_get_cf(&mut engine, 0, b"k", &store).unwrap(),
            Some(b"v".to_vec())
        );
        assert_eq!(drive_get_cf(&mut engine, 0, b"missing", &store).unwrap(), None);
    }
}
