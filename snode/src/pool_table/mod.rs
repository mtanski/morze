//! Per-lane pool-scoped chunk fallback table and RPC handlers (`0x15..=0x1E`).

mod handlers;
mod versioned;

use std::cell::UnsafeCell;
use std::collections::BTreeSet;
use std::io;

use diskio::FxHashMap;
use rustc_hash::FxHashSet;

use crate::cluster_caps;
use crate::wire_decode::{read_arr16, read_u32_le, read_u64_le};

pub(crate) use handlers::{
    PoolAppend, PoolDelete, PoolGet, PoolGetRange, PoolList, PoolPut, PoolSeal,
};
pub(crate) use versioned::{PoolGetRangeVersioned, PoolGetVersioned, PoolPutVersioned};

pub(crate) fn split_pool_put_segments(
    segs: &[bytes::Bytes],
    out_body: &mut Vec<bytes::Bytes>,
) -> Option<(u32, [u8; 16], u8)> {
    let mut hdr = [0u8; 21];
    let mut filled = 0usize;
    out_body.clear();
    for seg in segs {
        if filled < 21 {
            let take = (21 - filled).min(seg.len());
            hdr[filled..filled + take].copy_from_slice(&seg[..take]);
            filled += take;
            if take < seg.len() {
                out_body.push(seg.slice(take..));
            }
        } else if !seg.is_empty() {
            out_body.push(seg.clone());
        }
    }
    if filled < 21 {
        out_body.clear();
        return None;
    }
    let pool_id = read_u32_le(&hdr, 0)?;
    let chunk_id = read_arr16(&hdr, 4)?;
    let encoding_id = hdr[20];
    Some((pool_id, chunk_id, encoding_id))
}

pub(crate) fn split_pool_put_ver_segments(
    segs: &[bytes::Bytes],
    out_body: &mut Vec<bytes::Bytes>,
) -> Option<(u32, [u8; 16], (u64, u32), u8)> {
    let mut hdr = [0u8; 33];
    let mut filled = 0usize;
    out_body.clear();
    for seg in segs {
        if filled < 33 {
            let take = (33 - filled).min(seg.len());
            hdr[filled..filled + take].copy_from_slice(&seg[..take]);
            filled += take;
            if take < seg.len() {
                out_body.push(seg.slice(take..));
            }
        } else if !seg.is_empty() {
            out_body.push(seg.clone());
        }
    }
    if filled < 33 {
        out_body.clear();
        return None;
    }
    let pool_id = read_u32_le(&hdr, 0)?;
    let chunk_id = read_arr16(&hdr, 4)?;
    let ver_epoch = read_u64_le(&hdr, 20)?;
    let ver_seq = read_u32_le(&hdr, 28)?;
    let encoding_id = hdr[32];
    Some((pool_id, chunk_id, (ver_epoch, ver_seq), encoding_id))
}

/// Pool-scoped chunk RPC opcodes.
pub const OP_POOL_PUT: u8 = 0x15;
pub const OP_POOL_GET: u8 = 0x16;
pub const OP_POOL_LIST: u8 = 0x17;
pub const OP_POOL_DELETE: u8 = 0x18;
pub const OP_POOL_APPEND: u8 = 0x19;
pub const OP_POOL_SEAL: u8 = 0x1A;
pub const OP_POOL_GET_RANGE: u8 = 0x1B;
pub const OP_POOL_PUT_VER: u8 = 0x1C;
pub const OP_POOL_GET_VER: u8 = 0x1D;
pub const OP_POOL_GET_RANGE_VER: u8 = 0x1E;
pub const OP_POOL_LIST_PG: u8 = 0x1F;
pub const OP_POOL_RETAG: u8 = 0x20;
pub const OP_POOL_STAT: u8 = 0x27;

/// Sentinel `encoding_filter` matching any encoding in `OP_POOL_LIST_PG`.
pub const ENCODING_ID_ANY: u8 = 0xFF;

/// Error code returned when appending to a sealed chunk.
pub const CODE_SEALED: u16 = 0x0013;
/// Error code returned when append offset does not match the chunk length.
pub const CODE_OFFSET_MISMATCH: u16 = 0x0014;

/// Error code returned when the per-lane RAM fallback pool exceeds its byte cap.
pub const CODE_RESOURCE_EXHAUSTED: u16 = shinkansen::rpc::dispatch::CODE_RESOURCE_EXHAUSTED;

/// Per-lane byte cap for the RAM fallback `PoolChunkTable` (256 MiB).
pub const RAM_POOL_CAP_BYTES: usize = 256 * 1024 * 1024;
/// Per-lane entry-count cap for the RAM fallback `PoolChunkTable`.
pub const RAM_POOL_MAX_ENTRIES: usize = 1_000_000;

pub(crate) enum PoolAppendErr {
    Sealed,
    OffsetMismatch { expected: u64, got: u64 },
    NotFound,
    ResourceExhausted,
}

type PoolChunkMap = FxHashMap<(u32, [u8; 16]), Vec<u8>>;
type PoolChunkSet = FxHashSet<(u32, [u8; 16])>;
type PoolVersionMap = FxHashMap<(u32, [u8; 16]), (u64, u32)>;
type PoolEncodingMap = FxHashMap<(u32, [u8; 16]), u8>;

/// Per-lane pool-scoped chunk store (`UnsafeCell`, zero mutexes/atomics).
/// One instance is created per lane inside `build_server_with_limits`.
pub struct PoolChunkTable {
    map: UnsafeCell<PoolChunkMap>,
    versions: UnsafeCell<PoolVersionMap>,
    encodings: UnsafeCell<PoolEncodingMap>,
    ordered_keys: UnsafeCell<BTreeSet<(u32, u128)>>,
    sealed: UnsafeCell<PoolChunkSet>,
    total_bytes: UnsafeCell<usize>,
    cap_bytes: usize,
    max_entries: usize,
}

// SAFETY: accessed exclusively from the single owning lane thread.
unsafe impl Sync for PoolChunkTable {}

impl PoolChunkTable {
    pub fn new() -> Self {
        Self::with_limits(RAM_POOL_CAP_BYTES, RAM_POOL_MAX_ENTRIES)
    }

    pub(crate) fn with_limits(cap_bytes: usize, max_entries: usize) -> Self {
        Self {
            map: UnsafeCell::new(PoolChunkMap::default()),
            versions: UnsafeCell::new(PoolVersionMap::default()),
            encodings: UnsafeCell::new(PoolEncodingMap::default()),
            ordered_keys: UnsafeCell::new(BTreeSet::new()),
            sealed: UnsafeCell::new(PoolChunkSet::default()),
            total_bytes: UnsafeCell::new(0),
            cap_bytes,
            max_entries,
        }
    }

    #[cfg(test)]
    pub(crate) fn put(&self, pool_id: u32, chunk_id: [u8; 16], body: &[u8]) -> Result<(), ()> {
        self.put_versioned(pool_id, chunk_id, (0, 0), 0, body)
    }

    pub fn put_versioned(
        &self,
        pool_id: u32,
        chunk_id: [u8; 16],
        version: (u64, u32),
        encoding_id: u8,
        body: &[u8],
    ) -> Result<(), ()> {
        // SAFETY: lane-local single-threaded access.
        unsafe {
            let map = &mut *self.map.get();
            let versions = &mut *self.versions.get();
            let encodings = &mut *self.encodings.get();
            let sealed = &mut *self.sealed.get();
            let total = &mut *self.total_bytes.get();
            let key = (pool_id, chunk_id);
            if !map.contains_key(&key) && map.len() >= self.max_entries {
                return Err(());
            }
            let prev_len = map.get(&key).map_or(0, Vec::len);
            let new_total = total.saturating_sub(prev_len).saturating_add(body.len());
            if new_total > self.cap_bytes {
                return Err(());
            }
            map.insert(key, body.to_vec());
            if version == (0, 0) {
                versions.remove(&key);
            } else {
                versions.insert(key, version);
            }
            if encoding_id == 0 {
                encodings.remove(&key);
            } else {
                encodings.insert(key, encoding_id);
            }
            (*self.ordered_keys.get()).insert((pool_id, u128::from_le_bytes(chunk_id)));
            sealed.remove(&key);
            *total = new_total;
        }
        Ok(())
    }

    pub(crate) fn put_segments(
        &self,
        pool_id: u32,
        chunk_id: &[u8; 16],
        encoding_id: u8,
        body_segs: &[bytes::Bytes],
    ) -> Result<(), &'static str> {
        self.put_segments_versioned(pool_id, chunk_id, (0, 0), encoding_id, body_segs)
    }

    pub(crate) fn put_segments_versioned(
        &self,
        pool_id: u32,
        chunk_id: &[u8; 16],
        version: (u64, u32),
        encoding_id: u8,
        body_segs: &[bytes::Bytes],
    ) -> Result<(), &'static str> {
        let total_len: usize = body_segs.iter().map(|s| s.len()).sum();
        // SAFETY: lane-local single-threaded access.
        unsafe {
            let map = &mut *self.map.get();
            let versions = &mut *self.versions.get();
            let encodings = &mut *self.encodings.get();
            let sealed = &mut *self.sealed.get();
            let total = &mut *self.total_bytes.get();
            let key = (pool_id, *chunk_id);
            if !map.contains_key(&key) && map.len() >= self.max_entries {
                return Err("ram pool capacity exceeded");
            }
            let prev_len = map.get(&key).map_or(0, Vec::len);
            let new_total = total.saturating_sub(prev_len).saturating_add(total_len);
            if new_total > self.cap_bytes {
                return Err("ram pool capacity exceeded");
            }
            let mut dst = Vec::with_capacity(total_len);
            for seg in body_segs {
                dst.extend_from_slice(seg);
            }
            map.insert(key, dst);
            if version == (0, 0) {
                versions.remove(&key);
            } else {
                versions.insert(key, version);
            }
            if encoding_id == 0 {
                encodings.remove(&key);
            } else {
                encodings.insert(key, encoding_id);
            }
            (*self.ordered_keys.get()).insert((pool_id, u128::from_le_bytes(*chunk_id)));
            sealed.remove(&key);
            *total = new_total;
        }
        Ok(())
    }

    pub(crate) fn version(&self, pool_id: u32, chunk_id: &[u8; 16]) -> (u64, u32) {
        // SAFETY: lane-local single-threaded access.
        unsafe {
            (*self.versions.get())
                .get(&(pool_id, *chunk_id))
                .copied()
                .unwrap_or((0, 0))
        }
    }

    pub(crate) fn stat(&self, pool_id: u32, chunk_id: &[u8; 16]) -> Option<((u64, u32), u64)> {
        // SAFETY: lane-local single-threaded access.
        unsafe {
            let key = (pool_id, *chunk_id);
            let len = (*self.map.get()).get(&key)?.len() as u64;
            let ver = (*self.versions.get()).get(&key).copied().unwrap_or((0, 0));
            Some((ver, len))
        }
    }

    pub(crate) fn encoding_id(&self, pool_id: u32, chunk_id: &[u8; 16]) -> u8 {
        // SAFETY: lane-local single-threaded access.
        unsafe {
            (*self.encodings.get())
                .get(&(pool_id, *chunk_id))
                .copied()
                .unwrap_or(0)
        }
    }

    pub(crate) fn retag(&self, pool_id: u32, chunk_id: &[u8; 16], encoding_id: u8) -> bool {
        // SAFETY: lane-local single-threaded access.
        unsafe {
            let map = &*self.map.get();
            let key = (pool_id, *chunk_id);
            if !map.contains_key(&key) {
                return false;
            }
            let encodings = &mut *self.encodings.get();
            if encoding_id == 0 {
                encodings.remove(&key);
            } else {
                encodings.insert(key, encoding_id);
            }
            true
        }
    }

    pub(crate) fn append(
        &self,
        pool_id: u32,
        chunk_id: [u8; 16],
        offset: u64,
        body: &[u8],
    ) -> Result<u64, PoolAppendErr> {
        // SAFETY: lane-local single-threaded access.
        unsafe {
            let map = &mut *self.map.get();
            let sealed = &*self.sealed.get();
            let total = &mut *self.total_bytes.get();
            let key = (pool_id, chunk_id);
            if sealed.contains(&key) {
                return Err(PoolAppendErr::Sealed);
            }
            match map.get_mut(&key) {
                None => {
                    if offset != 0 {
                        return Err(PoolAppendErr::NotFound);
                    }
                    if map.len() >= self.max_entries {
                        return Err(PoolAppendErr::ResourceExhausted);
                    }
                    let new_total = total.saturating_add(body.len());
                    if new_total > self.cap_bytes {
                        return Err(PoolAppendErr::ResourceExhausted);
                    }
                    map.insert(key, body.to_vec());
                    (*self.ordered_keys.get()).insert((pool_id, u128::from_le_bytes(chunk_id)));
                    *total = new_total;
                    Ok(body.len() as u64)
                }
                Some(existing) => {
                    let cur_len = existing.len() as u64;
                    if offset != cur_len {
                        if !body.is_empty()
                            && offset.checked_add(body.len() as u64) == Some(cur_len)
                            && &existing[offset as usize..] == body
                        {
                            return Ok(cur_len);
                        }
                        return Err(PoolAppendErr::OffsetMismatch {
                            expected: cur_len,
                            got: offset,
                        });
                    }
                    let new_total = total.saturating_add(body.len());
                    if new_total > self.cap_bytes {
                        return Err(PoolAppendErr::ResourceExhausted);
                    }
                    existing.extend_from_slice(body);
                    *total = new_total;
                    Ok(existing.len() as u64)
                }
            }
        }
    }

    pub(crate) fn seal(&self, pool_id: u32, chunk_id: &[u8; 16]) -> Option<u64> {
        // SAFETY: lane-local single-threaded access.
        unsafe {
            let map = &*self.map.get();
            let key = (pool_id, *chunk_id);
            let existing = map.get(&key)?;
            (*self.sealed.get()).insert(key);
            Some(existing.len() as u64)
        }
    }

    pub fn get(&self, pool_id: u32, chunk_id: &[u8; 16]) -> Option<Vec<u8>> {
        // SAFETY: lane-local single-threaded access.
        unsafe { (*self.map.get()).get(&(pool_id, *chunk_id)).cloned() }
    }

    pub(crate) fn get_range(
        &self,
        pool_id: u32,
        chunk_id: &[u8; 16],
        offset: u64,
        len: usize,
    ) -> Option<Vec<u8>> {
        // SAFETY: lane-local single-threaded access.
        unsafe {
            let data = (*self.map.get()).get(&(pool_id, *chunk_id))?;
            let total = data.len() as u64;
            if offset >= total {
                return Some(Vec::new());
            }
            let start = offset as usize;
            let end = start.saturating_add(len).min(data.len());
            Some(data[start..end].to_vec())
        }
    }

    pub(crate) fn delete(&self, pool_id: u32, chunk_id: &[u8; 16]) -> bool {
        // SAFETY: lane-local single-threaded access.
        unsafe {
            let map = &mut *self.map.get();
            let sealed = &mut *self.sealed.get();
            let total = &mut *self.total_bytes.get();
            let key = (pool_id, *chunk_id);
            (*self.versions.get()).remove(&key);
            (*self.encodings.get()).remove(&key);
            sealed.remove(&key);
            if let Some(removed) = map.remove(&key) {
                (*self.ordered_keys.get()).remove(&(pool_id, u128::from_le_bytes(*chunk_id)));
                *total = total.saturating_sub(removed.len());
                true
            } else {
                false
            }
        }
    }

    pub(crate) fn list(&self, pool_id: u32, cursor: &[u8; 16], limit: usize) -> Vec<[u8; 16]> {
        // SAFETY: lane-local single-threaded access.
        let ordered = unsafe { &*self.ordered_keys.get() };
        let start = u128::from_le_bytes(*cursor);
        ordered
            .range((pool_id, start)..=(pool_id, u128::MAX))
            .take(limit)
            .map(|&(_, id)| id.to_le_bytes())
            .collect()
    }

    pub fn list_pg(
        &self,
        pool_id: u32,
        pg_id: u64,
        pg_count: u64,
        encoding_filter: Option<u8>,
        cursor: u128,
        limit: usize,
    ) -> Vec<(u128, u8)> {
        if limit == 0 || cursor == u128::MAX {
            return Vec::new();
        }
        // SAFETY: lane-local single-threaded access.
        let ordered = unsafe { &*self.ordered_keys.get() };
        let mut out = Vec::with_capacity(limit.min(64));
        for &(_, id) in ordered.range((
            std::ops::Bound::Excluded((pool_id, cursor)),
            std::ops::Bound::Included((pool_id, u128::MAX)),
        )) {
            if cluster_caps::chunk_pg(id, pg_count) != pg_id {
                continue;
            }
            let enc = self.encoding_id(pool_id, &id.to_le_bytes());
            if let Some(want) = encoding_filter {
                if enc != want {
                    continue;
                }
            }
            out.push((id, enc));
            if out.len() >= limit {
                break;
            }
        }
        out
    }
}

pub(crate) fn pool_append_err_reply(e: io::Error) -> shinkansen::rpc::dispatch::Reply {
    use shinkansen::rpc::dispatch::Reply;
    match e.kind() {
        io::ErrorKind::PermissionDenied => {
            Reply::err_owned(CODE_SEALED, format!("chunk is sealed: {e}"))
        }
        io::ErrorKind::InvalidInput => {
            Reply::err_owned(CODE_OFFSET_MISMATCH, format!("offset mismatch: {e}"))
        }
        io::ErrorKind::NotFound => Reply::err_owned(
            shinkansen::rpc::dispatch::CODE_NOT_FOUND,
            format!("not found: {e}"),
        ),
        _ => Reply::err_owned(crate::CODE_FS_ERR, format!("pool_append failed: {e}")),
    }
}
