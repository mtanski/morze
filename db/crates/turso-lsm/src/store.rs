//! Pluggable SSTable chunk store and WAL sink traits.

use std::collections::{HashMap, HashSet};
use std::sync::RwLock;

use morze_lsm::{CursorStep, LsmCursor, LsmEngine, LsmError};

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
        let start = offset as usize;
        let end = start
            .checked_add(len as usize)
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

/// Record a `NeedMeta` key and abort if it forms a cycle or exceeds `MAX_SEEN_METAS`.
fn record_seen_meta(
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
fn record_seen_block(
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
/// within `prefix`, reusing a single [`LsmCursor`] across consecutive steps
/// and only recreating the cursor if `NeedMeta`/`NeedBlock` I/O is needed.
pub fn drive_cursor_batch_forward(
    engine: &mut LsmEngine,
    cf_id: u32,
    prefix: &[u8],
    start_key: &[u8],
    limit: usize,
    store: &dyn SstChunkStore,
    out: &mut Vec<(Vec<u8>, Vec<u8>)>,
) -> Result<bool, String> {
    if limit == 0 {
        return Ok(false);
    }
    let mut resume_key = start_key.to_vec();
    let mut exhausted = false;
    let mut pushed = 0usize;
    let mut seen_blocks: HashSet<(u64, u64, u32)> = HashSet::new();
    let mut seen_metas: HashSet<(u64, u64, u32)> = HashSet::new();
    loop {
        let mut need_io = None;
        {
            let mut cursor = engine.cursor_cf(cf_id);
            let mut step = cursor.seek_ge(&resume_key).map_err(|e| e.to_string())?;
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
            Some((is_meta, sst_id, chunk_id, offset, len)) => {
                if is_meta {
                    record_seen_meta(&mut seen_metas, sst_id, offset, len)?;
                    seen_blocks.clear();
                } else {
                    record_seen_block(&mut seen_blocks, sst_id, offset, len)?;
                }
                let bytes = store.get_range(chunk_id, offset, len)?;
                if is_meta {
                    engine
                        .on_meta_loaded(sst_id, &bytes)
                        .map_err(|e| e.to_string())?;
                } else {
                    engine
                        .on_block_loaded(sst_id, offset, &bytes)
                        .map_err(|e| e.to_string())?;
                }
            }
            None => return Ok(exhausted),
        }
    }
}

/// Drive a reverse scan of up to `limit` LSM entries strictly below `max_key`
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
    if limit == 0 {
        return Ok(false);
    }
    let mut resume_key = max_key.to_vec();
    let mut exhausted = false;
    let mut pushed = 0usize;
    let mut seen_blocks: HashSet<(u64, u64, u32)> = HashSet::new();
    let mut seen_metas: HashSet<(u64, u64, u32)> = HashSet::new();
    loop {
        let mut need_io = None;
        {
            let mut cursor = engine.cursor_cf(cf_id);
            let mut step = cursor.seek_lt(&resume_key).map_err(|e| e.to_string())?;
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
            Some((is_meta, sst_id, chunk_id, offset, len)) => {
                if is_meta {
                    record_seen_meta(&mut seen_metas, sst_id, offset, len)?;
                    seen_blocks.clear();
                } else {
                    record_seen_block(&mut seen_blocks, sst_id, offset, len)?;
                }
                let bytes = store.get_range(chunk_id, offset, len)?;
                if is_meta {
                    engine
                        .on_meta_loaded(sst_id, &bytes)
                        .map_err(|e| e.to_string())?;
                } else {
                    engine
                        .on_block_loaded(sst_id, offset, &bytes)
                        .map_err(|e| e.to_string())?;
                }
            }
            None => return Ok(exhausted),
        }
    }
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
        // Store the single valid block at offset 0; for offset 4096 return the same valid bytes.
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
        assert!(
            err.contains("thrashed"),
            "unexpected error: {err}"
        );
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
    fn record_seen_meta_aborts_on_repeat() {
        let mut seen = HashSet::new();
        assert!(record_seen_meta(&mut seen, 7, 0, 64).is_ok());
        assert!(record_seen_meta(&mut seen, 8, 0, 64).is_ok());
        let err = record_seen_meta(&mut seen, 7, 0, 64).expect_err("repeat meta must abort");
        assert!(err.contains("SST meta"), "unexpected error: {err}");
    }
}
