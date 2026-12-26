//! Pluggable SSTable chunk store and WAL sink traits.

use std::collections::HashMap;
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
    let mut last_need_block: Option<(u64, u64, u32)> = None;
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
                last_need_block = None;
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
                let key = (sst_id, offset, len);
                if last_need_block == Some(key) {
                    return Err(format!(
                        "SST block ({sst_id}, {offset}, {len}) could not be cached; aborting cursor loop"
                    ));
                }
                last_need_block = Some(key);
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
    let mut last_need_block: Option<(u64, u64, u32)> = None;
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
                        last_need_block = None;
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
                    last_need_block = None;
                } else {
                    let key = (sst_id, offset, len);
                    if last_need_block == Some(key) {
                        return Err(format!(
                            "SST block ({sst_id}, {offset}, {len}) could not be cached; aborting cursor loop"
                        ));
                    }
                    last_need_block = Some(key);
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
    let mut last_need_block: Option<(u64, u64, u32)> = None;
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
                        last_need_block = None;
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
                    last_need_block = None;
                } else {
                    let key = (sst_id, offset, len);
                    if last_need_block == Some(key) {
                        return Err(format!(
                            "SST block ({sst_id}, {offset}, {len}) could not be cached; aborting cursor loop"
                        ));
                    }
                    last_need_block = Some(key);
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
