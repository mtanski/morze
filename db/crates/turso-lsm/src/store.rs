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
                let bytes = store.get_range(chunk_id, offset, len)?;
                engine
                    .on_block_loaded(sst_id, offset, &bytes)
                    .map_err(|e| e.to_string())?;
            }
        }
    }
}
