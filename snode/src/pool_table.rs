//! Per-lane pool-scoped chunk fallback table and RPC handlers (`0x15..=0x1B`).

use std::cell::UnsafeCell;
use std::collections::BTreeSet;
use std::io;
use std::sync::Arc;

use diskio::FxHashMap;
use rustc_hash::FxHashSet;

use crate::{cluster_caps, FsBackend, PendingReply, Submit, TicketOutcome, CODE_BAD_REQUEST};

fn split_pool_put_segments(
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
    let pool_id = u32::from_le_bytes(hdr[..4].try_into().unwrap());
    let chunk_id: [u8; 16] = hdr[4..20].try_into().unwrap();
    let encoding_id = hdr[20];
    Some((pool_id, chunk_id, encoding_id))
}

fn split_pool_put_ver_segments(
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
    let pool_id = u32::from_le_bytes(hdr[..4].try_into().unwrap());
    let chunk_id: [u8; 16] = hdr[4..20].try_into().unwrap();
    let ver_epoch = u64::from_le_bytes(hdr[20..28].try_into().unwrap());
    let ver_seq = u32::from_le_bytes(hdr[28..32].try_into().unwrap());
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

/// Pool-scoped PUT handler (tag `0x15`).
/// Payload: `[pool_id: u32 LE][chunk_id: 16 bytes][encoding_id: u8][body...]`.
pub(crate) struct PoolPut<B: FsBackend + ?Sized> {
    pub(crate) fs: Arc<B>,
    pub(crate) table: Arc<PoolChunkTable>,
    pub(crate) fence: Arc<cluster_caps::LaneEpochFence>,
    pub(crate) lane_count: usize,
    pub(crate) seg_scratch: Vec<bytes::Bytes>,
}

impl<B: FsBackend + ?Sized> shinkansen::rpc::dispatch::RpcHandler for PoolPut<B> {
    fn name(&self) -> &'static str {
        "pool_put"
    }
    fn tag(&self) -> u8 {
        OP_POOL_PUT
    }
    fn wants_segments(&self) -> bool {
        true
    }
    fn handle(
        &mut self,
        req: &shinkansen::rpc::dispatch::Request<'_>,
    ) -> shinkansen::rpc::dispatch::HandlerOutcome {
        use shinkansen::rpc::dispatch::Reply;
        if let Err(err) = self.fence.check_write(req.epoch) {
            return Reply::err_owned(cluster_caps::CODE_STALE_EPOCH, err.to_string()).into();
        }
        if let Some(segs) = req.segments {
            if segs.len() > 1 {
                let Some((pool_id, chunk_id, encoding_id)) =
                    split_pool_put_segments(segs, &mut self.seg_scratch)
                else {
                    return Reply::err(
                        CODE_BAD_REQUEST,
                        "pool_put expects [pool_id:4][chunk_id:16][encoding_id:1][body]",
                    )
                    .into();
                };
                if encoding_id == ENCODING_ID_ANY {
                    self.seg_scratch.clear();
                    return Reply::err(
                        CODE_BAD_REQUEST,
                        "pool_put encoding_id 0xFF is reserved",
                    )
                    .into();
                }
                if self.fs.supports_durable_pools() {
                    let res = self.fs.submit_pool_put_segments(
                        pool_id,
                        chunk_id,
                        encoding_id,
                        &self.seg_scratch,
                    );
                    self.seg_scratch.clear();
                    return match res {
                        Ok(Submit::Ticket(ticket)) => {
                            self.fs.register_completion(
                                ticket,
                                req.peer_key,
                                req.request_id,
                                PendingReply::PoolPut,
                            );
                            shinkansen::rpc::dispatch::HandlerOutcome::Pending
                        }
                        Ok(Submit::Done(Ok(()))) => {
                            Reply::ok_bytes(bytes::Bytes::from_static(b"ok")).into()
                        }
                        Ok(Submit::Done(Err(e))) => {
                            Reply::err_owned(crate::CODE_FS_ERR, format!("pool_put failed: {e}"))
                                .into()
                        }
                        Ok(Submit::Refused(code)) => {
                            Reply::err_owned(code, "pool_put refused: overloaded".to_string())
                                .into()
                        }
                        Err(e) => {
                            Reply::err_owned(crate::CODE_FS_ERR, format!("pool_put failed: {e}"))
                                .into()
                        }
                    };
                } else if self.lane_count > 1 {
                    self.seg_scratch.clear();
                    return Reply::err(
                        crate::CODE_FS_ERR,
                        "pool ops on in-memory backend require --lanes 1",
                    )
                    .into();
                } else {
                    let res = self.table.put_segments(
                        pool_id,
                        &chunk_id,
                        encoding_id,
                        &self.seg_scratch,
                    );
                    self.seg_scratch.clear();
                    return match res {
                        Ok(()) => Reply::ok_bytes(bytes::Bytes::from_static(b"ok")).into(),
                        Err(msg) => Reply::err(CODE_RESOURCE_EXHAUSTED, msg).into(),
                    };
                }
            }
        }
        let payload: &[u8] = if let Some(segs) = req.segments {
            if segs.len() == 1 {
                &segs[0]
            } else {
                &[]
            }
        } else {
            req.payload
        };
        if payload.len() < 21 {
            return Reply::err(
                CODE_BAD_REQUEST,
                "pool_put expects [pool_id:4][chunk_id:16][encoding_id:1][body]",
            )
            .into();
        }
        let pool_id = u32::from_le_bytes(payload[..4].try_into().unwrap());
        let chunk_id: [u8; 16] = payload[4..20].try_into().unwrap();
        let encoding_id = payload[20];
        if encoding_id == ENCODING_ID_ANY {
            return Reply::err(CODE_BAD_REQUEST, "pool_put encoding_id 0xFF is reserved").into();
        }
        let body = &payload[21..];
        if self.fs.supports_durable_pools() {
            match self.fs.submit_pool_put(pool_id, chunk_id, encoding_id, body) {
                Ok(Submit::Ticket(ticket)) => {
                    self.fs.register_completion(
                        ticket,
                        req.peer_key,
                        req.request_id,
                        PendingReply::PoolPut,
                    );
                    shinkansen::rpc::dispatch::HandlerOutcome::Pending
                }
                Ok(Submit::Done(Ok(()))) => Reply::ok_bytes(bytes::Bytes::from_static(b"ok")).into(),
                Ok(Submit::Done(Err(e))) => {
                    Reply::err_owned(crate::CODE_FS_ERR, format!("pool_put failed: {e}")).into()
                }
                Ok(Submit::Refused(code)) => {
                    Reply::err_owned(code, "pool_put refused: overloaded".to_string()).into()
                }
                Err(e) => {
                    Reply::err_owned(crate::CODE_FS_ERR, format!("pool_put failed: {e}")).into()
                }
            }
        } else if self.lane_count > 1 {
            Reply::err(
                crate::CODE_FS_ERR,
                "pool ops on in-memory backend require --lanes 1",
            )
            .into()
        } else {
            match self
                .table
                .put_versioned(pool_id, chunk_id, (0, 0), encoding_id, body)
            {
                Ok(()) => Reply::ok_bytes(bytes::Bytes::from_static(b"ok")).into(),
                Err(()) => {
                    Reply::err(CODE_RESOURCE_EXHAUSTED, "ram pool capacity exceeded").into()
                }
            }
        }
    }
}

/// Pool-scoped GET handler (tag `0x16`).
/// Payload: `[pool_id: u32 LE][chunk_id: 16 bytes]`.
pub(crate) struct PoolGet<B: FsBackend + ?Sized> {
    pub(crate) fs: Arc<B>,
    pub(crate) table: Arc<PoolChunkTable>,
    pub(crate) lane_count: usize,
}

impl<B: FsBackend + ?Sized> shinkansen::rpc::dispatch::RpcHandler for PoolGet<B> {
    fn name(&self) -> &'static str {
        "pool_get"
    }
    fn tag(&self) -> u8 {
        OP_POOL_GET
    }
    fn handle(
        &mut self,
        req: &shinkansen::rpc::dispatch::Request<'_>,
    ) -> shinkansen::rpc::dispatch::HandlerOutcome {
        use shinkansen::rpc::dispatch::Reply;
        if req.payload.len() != 20 {
            return Reply::err(CODE_BAD_REQUEST, "pool_get expects [pool_id:4][chunk_id:16]").into();
        }
        let pool_id = u32::from_le_bytes(req.payload[..4].try_into().unwrap());
        let chunk_id: [u8; 16] = req.payload[4..20].try_into().unwrap();
        if self.fs.supports_durable_pools() {
            match self
                .fs
                .submit_pool_get_range(pool_id, chunk_id, 0, usize::MAX)
            {
                Ok(Submit::Ticket(ticket)) => {
                    self.fs.register_completion(
                        ticket,
                        req.peer_key,
                        req.request_id,
                        PendingReply::Get {
                            id: chunk_id,
                            trace: None,
                        },
                    );
                    shinkansen::rpc::dispatch::HandlerOutcome::Pending
                }
                Ok(Submit::Done(res)) => {
                    crate::get_outcome(&None, &chunk_id, TicketOutcome::Get(res))
                }
                Ok(Submit::Refused(code)) => {
                    Reply::err_owned(code, "pool_get refused: overloaded".to_string()).into()
                }
                Err(e) => {
                    Reply::err_owned(crate::CODE_FS_ERR, format!("pool_get failed: {e}")).into()
                }
            }
        } else if self.lane_count > 1 {
            Reply::err(
                crate::CODE_FS_ERR,
                "pool ops on in-memory backend require --lanes 1",
            )
            .into()
        } else {
            match self.table.get(pool_id, &chunk_id) {
                Some(data) => Reply::ok(data).into(),
                None => Reply::err(shinkansen::rpc::dispatch::CODE_NOT_FOUND, "not found").into(),
            }
        }
    }
}

/// Pool-scoped GET_RANGE handler (tag `0x1B`).
/// Payload: `[pool_id: u32 LE][chunk_id: 16 bytes][offset: u64 LE][len: u32 LE]` (32 bytes).
pub(crate) struct PoolGetRange<B: FsBackend + ?Sized> {
    pub(crate) fs: Arc<B>,
    pub(crate) table: Arc<PoolChunkTable>,
    pub(crate) lane_count: usize,
}

impl<B: FsBackend + ?Sized> shinkansen::rpc::dispatch::RpcHandler for PoolGetRange<B> {
    fn name(&self) -> &'static str {
        "pool_get_range"
    }
    fn tag(&self) -> u8 {
        OP_POOL_GET_RANGE
    }
    fn handle(
        &mut self,
        req: &shinkansen::rpc::dispatch::Request<'_>,
    ) -> shinkansen::rpc::dispatch::HandlerOutcome {
        use shinkansen::rpc::dispatch::Reply;
        if req.payload.len() != 32 {
            return Reply::err(
                CODE_BAD_REQUEST,
                "pool_get_range expects [pool_id:4][chunk_id:16][offset:8][len:4]",
            )
            .into();
        }
        let pool_id = u32::from_le_bytes(req.payload[..4].try_into().unwrap());
        let chunk_id: [u8; 16] = req.payload[4..20].try_into().unwrap();
        let offset = u64::from_le_bytes(req.payload[20..28].try_into().unwrap());
        let len = u32::from_le_bytes(req.payload[28..32].try_into().unwrap()) as usize;
        if self.fs.supports_durable_pools() {
            match self
                .fs
                .submit_pool_get_range(pool_id, chunk_id, offset, len)
            {
                Ok(Submit::Ticket(ticket)) => {
                    self.fs.register_completion(
                        ticket,
                        req.peer_key,
                        req.request_id,
                        PendingReply::Get {
                            id: chunk_id,
                            trace: None,
                        },
                    );
                    shinkansen::rpc::dispatch::HandlerOutcome::Pending
                }
                Ok(Submit::Done(res)) => {
                    crate::get_outcome(&None, &chunk_id, TicketOutcome::Get(res))
                }
                Ok(Submit::Refused(code)) => {
                    Reply::err_owned(code, "pool_get_range refused: overloaded".to_string()).into()
                }
                Err(e) => {
                    Reply::err_owned(crate::CODE_FS_ERR, format!("pool_get_range failed: {e}"))
                        .into()
                }
            }
        } else if self.lane_count > 1 {
            Reply::err(
                crate::CODE_FS_ERR,
                "pool ops on in-memory backend require --lanes 1",
            )
            .into()
        } else {
            match self.table.get_range(pool_id, &chunk_id, offset, len) {
                Some(data) => Reply::ok(data).into(),
                None => Reply::err(shinkansen::rpc::dispatch::CODE_NOT_FOUND, "not found").into(),
            }
        }
    }
}

/// Pool-scoped LIST handler (tag `0x17`).
/// Payload: `[pool_id: u32 LE][cursor: 16 bytes][limit: u32 LE]`.
/// Response: `[count: u32 LE][id: 16 bytes]...`.
pub(crate) struct PoolList<B: FsBackend + ?Sized> {
    pub(crate) fs: Arc<B>,
    pub(crate) table: Arc<PoolChunkTable>,
    pub(crate) lane_count: usize,
}

impl<B: FsBackend + ?Sized> shinkansen::rpc::dispatch::RpcHandler for PoolList<B> {
    fn name(&self) -> &'static str {
        "pool_list"
    }
    fn tag(&self) -> u8 {
        OP_POOL_LIST
    }
    fn handle(
        &mut self,
        req: &shinkansen::rpc::dispatch::Request<'_>,
    ) -> shinkansen::rpc::dispatch::HandlerOutcome {
        use shinkansen::rpc::dispatch::Reply;
        if req.payload.len() != 24 {
            return Reply::err(
                CODE_BAD_REQUEST,
                "pool_list expects [pool_id:4][cursor:16][limit:4]",
            )
            .into();
        }
        let pool_id = u32::from_le_bytes(req.payload[..4].try_into().unwrap());
        let cursor: [u8; 16] = req.payload[4..20].try_into().unwrap();
        let limit = u32::from_le_bytes(req.payload[20..24].try_into().unwrap()) as usize;
        let ids: Vec<[u8; 16]> = if self.fs.supports_durable_pools() {
            match self
                .fs
                .pool_list(pool_id, u128::from_le_bytes(cursor), limit.min(1024))
            {
                Ok(v) => v.into_iter().map(u128::to_le_bytes).collect(),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    return Reply::err_owned(
                        shinkansen::rpc::dispatch::CODE_OVERLOADED,
                        format!("pool_list retrying: {e}"),
                    )
                    .into();
                }
                Err(e) => {
                    return Reply::err_owned(0x0003, format!("pool_list failed: {e}")).into()
                }
            }
        } else if self.lane_count > 1 {
            return Reply::err(
                crate::CODE_FS_ERR,
                "pool ops on in-memory backend require --lanes 1",
            )
            .into();
        } else {
            self.table.list(pool_id, &cursor, limit.min(1024))
        };
        let mut out = Vec::with_capacity(4 + ids.len() * 16);
        out.extend_from_slice(&(ids.len() as u32).to_le_bytes());
        for id in ids {
            out.extend_from_slice(&id);
        }
        Reply::ok(out).into()
    }
}

/// Pool-scoped DELETE handler (tag `0x18`).
/// Payload: `[pool_id: u32 LE][chunk_id: 16 bytes]`.
pub(crate) struct PoolDelete<B: FsBackend + ?Sized> {
    pub(crate) fs: Arc<B>,
    pub(crate) table: Arc<PoolChunkTable>,
    pub(crate) fence: Arc<cluster_caps::LaneEpochFence>,
    pub(crate) lane_count: usize,
}

impl<B: FsBackend + ?Sized> shinkansen::rpc::dispatch::RpcHandler for PoolDelete<B> {
    fn name(&self) -> &'static str {
        "pool_delete"
    }
    fn tag(&self) -> u8 {
        OP_POOL_DELETE
    }
    fn handle(
        &mut self,
        req: &shinkansen::rpc::dispatch::Request<'_>,
    ) -> shinkansen::rpc::dispatch::HandlerOutcome {
        use shinkansen::rpc::dispatch::Reply;
        if let Err(err) = self.fence.check_write(req.epoch) {
            return Reply::err_owned(cluster_caps::CODE_STALE_EPOCH, err.to_string()).into();
        }
        if req.payload.len() != 20 {
            return Reply::err(
                CODE_BAD_REQUEST,
                "pool_delete expects [pool_id:4][chunk_id:16]",
            )
            .into();
        }
        let pool_id = u32::from_le_bytes(req.payload[..4].try_into().unwrap());
        let chunk_id: [u8; 16] = req.payload[4..20].try_into().unwrap();
        if self.fs.supports_durable_pools() {
            match self.fs.submit_pool_delete(pool_id, chunk_id) {
                Ok(Submit::Ticket(ticket)) => {
                    self.fs.register_completion(
                        ticket,
                        req.peer_key,
                        req.request_id,
                        PendingReply::PoolDelete,
                    );
                    shinkansen::rpc::dispatch::HandlerOutcome::Pending
                }
                Ok(Submit::Done(Ok(true))) => {
                    Reply::ok_bytes(bytes::Bytes::from_static(b"ok")).into()
                }
                Ok(Submit::Done(Ok(false))) => {
                    Reply::err(shinkansen::rpc::dispatch::CODE_NOT_FOUND, "not found").into()
                }
                Ok(Submit::Done(Err(e))) => {
                    Reply::err_owned(crate::CODE_FS_ERR, format!("pool_delete failed: {e}")).into()
                }
                Ok(Submit::Refused(code)) => {
                    Reply::err_owned(code, "pool_delete refused: overloaded".to_string()).into()
                }
                Err(e) => {
                    Reply::err_owned(crate::CODE_FS_ERR, format!("pool_delete failed: {e}")).into()
                }
            }
        } else if self.lane_count > 1 {
            Reply::err(
                crate::CODE_FS_ERR,
                "pool ops on in-memory backend require --lanes 1",
            )
            .into()
        } else if self.table.delete(pool_id, &chunk_id) {
            Reply::ok_bytes(bytes::Bytes::from_static(b"ok")).into()
        } else {
            Reply::err(shinkansen::rpc::dispatch::CODE_NOT_FOUND, "not found").into()
        }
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

/// Pool-scoped APPEND handler (tag `0x19`).
/// Payload: `[pool_id: u32 LE][chunk_id: 16 bytes][offset: u64 LE][data...]`.
/// Reply: `[new_len: u64 LE]` (8 bytes).
pub(crate) struct PoolAppend<B: FsBackend + ?Sized> {
    pub(crate) fs: Arc<B>,
    pub(crate) table: Arc<PoolChunkTable>,
    pub(crate) fence: Arc<cluster_caps::LaneEpochFence>,
    pub(crate) lane_count: usize,
    pub(crate) scratch: Vec<u8>,
}

impl<B: FsBackend + ?Sized> shinkansen::rpc::dispatch::RpcHandler for PoolAppend<B> {
    fn name(&self) -> &'static str {
        "pool_append"
    }
    fn tag(&self) -> u8 {
        OP_POOL_APPEND
    }
    fn wants_segments(&self) -> bool {
        true
    }
    fn handle(
        &mut self,
        req: &shinkansen::rpc::dispatch::Request<'_>,
    ) -> shinkansen::rpc::dispatch::HandlerOutcome {
        use shinkansen::rpc::dispatch::Reply;
        if let Err(err) = self.fence.check_write(req.epoch) {
            return Reply::err_owned(cluster_caps::CODE_STALE_EPOCH, err.to_string()).into();
        }
        let payload: &[u8] = if let Some(segs) = req.segments {
            if segs.len() == 1 {
                &segs[0]
            } else {
                self.scratch.clear();
                for s in segs {
                    self.scratch.extend_from_slice(s);
                }
                &self.scratch
            }
        } else {
            req.payload
        };
        if payload.len() < 28 {
            return Reply::err(
                CODE_BAD_REQUEST,
                "pool_append expects [pool_id:4][chunk_id:16][offset:8][data]",
            )
            .into();
        }
        let pool_id = u32::from_le_bytes(payload[..4].try_into().unwrap());
        let chunk_id: [u8; 16] = payload[4..20].try_into().unwrap();
        let offset = u64::from_le_bytes(payload[20..28].try_into().unwrap());
        let body = &payload[28..];
        if self.fs.supports_durable_pools() {
            match self
                .fs
                .submit_pool_append(pool_id, chunk_id, offset, body)
            {
                Ok(Submit::Ticket(ticket)) => {
                    self.fs.register_completion(
                        ticket,
                        req.peer_key,
                        req.request_id,
                        PendingReply::PoolAppend,
                    );
                    shinkansen::rpc::dispatch::HandlerOutcome::Pending
                }
                Ok(Submit::Done(Ok(new_len))) => Reply::ok(new_len.to_le_bytes().to_vec()).into(),
                Ok(Submit::Done(Err(e))) => pool_append_err_reply(e).into(),
                Ok(Submit::Refused(code)) => {
                    Reply::err_owned(code, "pool_append refused: overloaded".to_string()).into()
                }
                Err(e) => pool_append_err_reply(e).into(),
            }
        } else if self.lane_count > 1 {
            Reply::err(
                crate::CODE_FS_ERR,
                "pool ops on in-memory backend require --lanes 1",
            )
            .into()
        } else {
            match self.table.append(pool_id, chunk_id, offset, body) {
                Ok(new_len) => Reply::ok(new_len.to_le_bytes().to_vec()).into(),
                Err(PoolAppendErr::Sealed) => Reply::err(CODE_SEALED, "chunk is sealed").into(),
                Err(PoolAppendErr::OffsetMismatch { expected, got }) => Reply::err_owned(
                    CODE_OFFSET_MISMATCH,
                    format!("offset mismatch: expected {expected}, got {got}"),
                )
                .into(),
                Err(PoolAppendErr::NotFound) => {
                    Reply::err(shinkansen::rpc::dispatch::CODE_NOT_FOUND, "not found").into()
                }
                Err(PoolAppendErr::ResourceExhausted) => {
                    Reply::err(CODE_RESOURCE_EXHAUSTED, "ram pool capacity exceeded").into()
                }
            }
        }
    }
}

/// Pool-scoped SEAL handler (tag `0x1A`).
/// Payload: `[pool_id: u32 LE][chunk_id: 16 bytes]`.
/// Reply: `[final_len: u64 LE]` (8 bytes).
pub(crate) struct PoolSeal<B: FsBackend + ?Sized> {
    pub(crate) fs: Arc<B>,
    pub(crate) table: Arc<PoolChunkTable>,
    pub(crate) fence: Arc<cluster_caps::LaneEpochFence>,
    pub(crate) lane_count: usize,
}

impl<B: FsBackend + ?Sized> shinkansen::rpc::dispatch::RpcHandler for PoolSeal<B> {
    fn name(&self) -> &'static str {
        "pool_seal"
    }
    fn tag(&self) -> u8 {
        OP_POOL_SEAL
    }
    fn handle(
        &mut self,
        req: &shinkansen::rpc::dispatch::Request<'_>,
    ) -> shinkansen::rpc::dispatch::HandlerOutcome {
        use shinkansen::rpc::dispatch::Reply;
        if let Err(err) = self.fence.check_write(req.epoch) {
            return Reply::err_owned(cluster_caps::CODE_STALE_EPOCH, err.to_string()).into();
        }
        if req.payload.len() != 20 {
            return Reply::err(
                CODE_BAD_REQUEST,
                "pool_seal expects [pool_id:4][chunk_id:16]",
            )
            .into();
        }
        let pool_id = u32::from_le_bytes(req.payload[..4].try_into().unwrap());
        let chunk_id: [u8; 16] = req.payload[4..20].try_into().unwrap();
        if self.fs.supports_durable_pools() {
            match self.fs.submit_pool_seal(pool_id, chunk_id) {
                Ok(Submit::Ticket(ticket)) => {
                    self.fs.register_completion(
                        ticket,
                        req.peer_key,
                        req.request_id,
                        PendingReply::PoolSeal,
                    );
                    shinkansen::rpc::dispatch::HandlerOutcome::Pending
                }
                Ok(Submit::Done(Ok(final_len))) => Reply::ok(final_len.to_le_bytes().to_vec()).into(),
                Ok(Submit::Done(Err(e))) if e.kind() == io::ErrorKind::NotFound => {
                    Reply::err(shinkansen::rpc::dispatch::CODE_NOT_FOUND, "not found").into()
                }
                Ok(Submit::Done(Err(e))) => {
                    Reply::err_owned(crate::CODE_FS_ERR, format!("pool_seal failed: {e}")).into()
                }
                Ok(Submit::Refused(code)) => {
                    Reply::err_owned(code, "pool_seal refused: overloaded".to_string()).into()
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    Reply::err(shinkansen::rpc::dispatch::CODE_NOT_FOUND, "not found").into()
                }
                Err(e) => {
                    Reply::err_owned(crate::CODE_FS_ERR, format!("pool_seal failed: {e}")).into()
                }
            }
        } else if self.lane_count > 1 {
            Reply::err(
                crate::CODE_FS_ERR,
                "pool ops on in-memory backend require --lanes 1",
            )
            .into()
        } else {
            match self.table.seal(pool_id, &chunk_id) {
                Some(final_len) => Reply::ok(final_len.to_le_bytes().to_vec()).into(),
                None => Reply::err(shinkansen::rpc::dispatch::CODE_NOT_FOUND, "not found").into(),
            }
        }
    }
}

/// Pool-scoped versioned PUT handler (tag `0x1C`).
/// Payload: `[pool_id: u32 LE][chunk_id: 16 bytes][ver_epoch: u64 LE][ver_seq: u32 LE][encoding_id: u8][body...]`.
pub(crate) struct PoolPutVersioned<B: FsBackend + ?Sized> {
    pub(crate) fs: Arc<B>,
    pub(crate) table: Arc<PoolChunkTable>,
    pub(crate) fence: Arc<cluster_caps::LaneEpochFence>,
    pub(crate) lane_count: usize,
    pub(crate) seg_scratch: Vec<bytes::Bytes>,
}

impl<B: FsBackend + ?Sized> shinkansen::rpc::dispatch::RpcHandler for PoolPutVersioned<B> {
    fn name(&self) -> &'static str {
        "pool_put_ver"
    }
    fn tag(&self) -> u8 {
        OP_POOL_PUT_VER
    }
    fn wants_segments(&self) -> bool {
        true
    }
    fn handle(
        &mut self,
        req: &shinkansen::rpc::dispatch::Request<'_>,
    ) -> shinkansen::rpc::dispatch::HandlerOutcome {
        use shinkansen::rpc::dispatch::Reply;
        if let Err(err) = self.fence.check_write(req.epoch) {
            return Reply::err_owned(cluster_caps::CODE_STALE_EPOCH, err.to_string()).into();
        }
        if let Some(segs) = req.segments {
            if segs.len() > 1 {
                let Some((pool_id, chunk_id, version, encoding_id)) =
                    split_pool_put_ver_segments(segs, &mut self.seg_scratch)
                else {
                    return Reply::err(
                        CODE_BAD_REQUEST,
                        "pool_put_ver expects [pool_id:4][chunk_id:16][ver_epoch:8][ver_seq:4][encoding_id:1][body]",
                    )
                    .into();
                };
                if encoding_id == ENCODING_ID_ANY {
                    self.seg_scratch.clear();
                    return Reply::err(
                        CODE_BAD_REQUEST,
                        "pool_put_ver encoding_id 0xFF is reserved",
                    )
                    .into();
                }
                if self.fs.supports_durable_pools() {
                    let res = self.fs.submit_pool_put_segments_versioned(
                        pool_id,
                        chunk_id,
                        version,
                        encoding_id,
                        &self.seg_scratch,
                    );
                    self.seg_scratch.clear();
                    return match res {
                        Ok(Submit::Ticket(ticket)) => {
                            self.fs.register_completion(
                                ticket,
                                req.peer_key,
                                req.request_id,
                                PendingReply::PoolPut,
                            );
                            shinkansen::rpc::dispatch::HandlerOutcome::Pending
                        }
                        Ok(Submit::Done(Ok(()))) => {
                            Reply::ok_bytes(bytes::Bytes::from_static(b"ok")).into()
                        }
                        Ok(Submit::Done(Err(e))) => Reply::err_owned(
                            crate::CODE_FS_ERR,
                            format!("pool_put_ver failed: {e}"),
                        )
                        .into(),
                        Ok(Submit::Refused(code)) => {
                            Reply::err_owned(code, "pool_put_ver refused: overloaded".to_string())
                                .into()
                        }
                        Err(e) => Reply::err_owned(
                            crate::CODE_FS_ERR,
                            format!("pool_put_ver failed: {e}"),
                        )
                        .into(),
                    };
                } else if self.lane_count > 1 {
                    self.seg_scratch.clear();
                    return Reply::err(
                        crate::CODE_FS_ERR,
                        "pool ops on in-memory backend require --lanes 1",
                    )
                    .into();
                } else {
                    let res = self.table.put_segments_versioned(
                        pool_id,
                        &chunk_id,
                        version,
                        encoding_id,
                        &self.seg_scratch,
                    );
                    self.seg_scratch.clear();
                    return match res {
                        Ok(()) => Reply::ok_bytes(bytes::Bytes::from_static(b"ok")).into(),
                        Err(msg) => Reply::err(CODE_RESOURCE_EXHAUSTED, msg).into(),
                    };
                }
            }
        }
        let payload: &[u8] = if let Some(segs) = req.segments {
            if segs.len() == 1 {
                &segs[0]
            } else {
                &[]
            }
        } else {
            req.payload
        };
        if payload.len() < 33 {
            return Reply::err(
                CODE_BAD_REQUEST,
                "pool_put_ver expects [pool_id:4][chunk_id:16][ver_epoch:8][ver_seq:4][encoding_id:1][body]",
            )
            .into();
        }
        let pool_id = u32::from_le_bytes(payload[..4].try_into().unwrap());
        let chunk_id: [u8; 16] = payload[4..20].try_into().unwrap();
        let ver_epoch = u64::from_le_bytes(payload[20..28].try_into().unwrap());
        let ver_seq = u32::from_le_bytes(payload[28..32].try_into().unwrap());
        let encoding_id = payload[32];
        if encoding_id == ENCODING_ID_ANY {
            return Reply::err(
                CODE_BAD_REQUEST,
                "pool_put_ver encoding_id 0xFF is reserved",
            )
            .into();
        }
        let body = &payload[33..];
        if self.fs.supports_durable_pools() {
            match self.fs.submit_pool_put_versioned(
                pool_id,
                chunk_id,
                (ver_epoch, ver_seq),
                encoding_id,
                body,
            ) {
                Ok(Submit::Ticket(ticket)) => {
                    self.fs.register_completion(
                        ticket,
                        req.peer_key,
                        req.request_id,
                        PendingReply::PoolPut,
                    );
                    shinkansen::rpc::dispatch::HandlerOutcome::Pending
                }
                Ok(Submit::Done(Ok(()))) => Reply::ok_bytes(bytes::Bytes::from_static(b"ok")).into(),
                Ok(Submit::Done(Err(e))) => {
                    Reply::err_owned(crate::CODE_FS_ERR, format!("pool_put_ver failed: {e}")).into()
                }
                Ok(Submit::Refused(code)) => {
                    Reply::err_owned(code, "pool_put_ver refused: overloaded".to_string()).into()
                }
                Err(e) => {
                    Reply::err_owned(crate::CODE_FS_ERR, format!("pool_put_ver failed: {e}")).into()
                }
            }
        } else if self.lane_count > 1 {
            Reply::err(
                crate::CODE_FS_ERR,
                "pool ops on in-memory backend require --lanes 1",
            )
            .into()
        } else {
            match self.table.put_versioned(
                pool_id,
                chunk_id,
                (ver_epoch, ver_seq),
                encoding_id,
                body,
            ) {
                Ok(()) => Reply::ok_bytes(bytes::Bytes::from_static(b"ok")).into(),
                Err(()) => {
                    Reply::err(CODE_RESOURCE_EXHAUSTED, "ram pool capacity exceeded").into()
                }
            }
        }
    }
}

/// Pool-scoped versioned GET handler (tag `0x1D`).
/// Payload: `[pool_id: u32 LE][chunk_id: 16 bytes]` (20 bytes).
/// Reply: `[ver_epoch: u64 LE][ver_seq: u32 LE][raw_body...]`.
pub(crate) struct PoolGetVersioned<B: FsBackend + ?Sized> {
    pub(crate) fs: Arc<B>,
    pub(crate) table: Arc<PoolChunkTable>,
    pub(crate) lane_count: usize,
}

impl<B: FsBackend + ?Sized> shinkansen::rpc::dispatch::RpcHandler for PoolGetVersioned<B> {
    fn name(&self) -> &'static str {
        "pool_get_ver"
    }
    fn tag(&self) -> u8 {
        OP_POOL_GET_VER
    }
    fn handle(
        &mut self,
        req: &shinkansen::rpc::dispatch::Request<'_>,
    ) -> shinkansen::rpc::dispatch::HandlerOutcome {
        use shinkansen::rpc::dispatch::Reply;
        if req.payload.len() != 20 {
            return Reply::err(
                CODE_BAD_REQUEST,
                "pool_get_ver expects [pool_id:4][chunk_id:16]",
            )
            .into();
        }
        let pool_id = u32::from_le_bytes(req.payload[..4].try_into().unwrap());
        let chunk_id: [u8; 16] = req.payload[4..20].try_into().unwrap();
        if self.fs.supports_durable_pools() {
            let version = self.fs.pool_chunk_version(pool_id, &chunk_id);
            match self
                .fs
                .submit_pool_get_range(pool_id, chunk_id, 0, usize::MAX)
            {
                Ok(Submit::Ticket(ticket)) => {
                    self.fs.register_completion(
                        ticket,
                        req.peer_key,
                        req.request_id,
                        PendingReply::GetVersioned {
                            id: chunk_id,
                            version,
                            trace: None,
                        },
                    );
                    shinkansen::rpc::dispatch::HandlerOutcome::Pending
                }
                Ok(Submit::Done(res)) => {
                    crate::get_versioned_outcome(&None, &chunk_id, version, TicketOutcome::Get(res))
                }
                Ok(Submit::Refused(code)) => {
                    Reply::err_owned(code, "pool_get_ver refused: overloaded".to_string()).into()
                }
                Err(e) => {
                    Reply::err_owned(crate::CODE_FS_ERR, format!("pool_get_ver failed: {e}")).into()
                }
            }
        } else if self.lane_count > 1 {
            Reply::err(
                crate::CODE_FS_ERR,
                "pool ops on in-memory backend require --lanes 1",
            )
            .into()
        } else {
            match self.table.get(pool_id, &chunk_id) {
                Some(data) => {
                    let version = self.table.version(pool_id, &chunk_id);
                    crate::get_versioned_outcome(
                        &None,
                        &chunk_id,
                        version,
                        TicketOutcome::Get(Ok(Some(bytes::Bytes::from(data)))),
                    )
                }
                None => Reply::err(shinkansen::rpc::dispatch::CODE_NOT_FOUND, "not found").into(),
            }
        }
    }
}

/// Pool-scoped versioned GET_RANGE handler (tag `0x1E`).
/// Payload: `[pool_id: u32 LE][chunk_id: 16 bytes][offset: u64 LE][len: u32 LE]` (32 bytes).
/// Reply: `[ver_epoch: u64 LE][ver_seq: u32 LE][raw_range_body...]`.
pub(crate) struct PoolGetRangeVersioned<B: FsBackend + ?Sized> {
    pub(crate) fs: Arc<B>,
    pub(crate) table: Arc<PoolChunkTable>,
    pub(crate) lane_count: usize,
}

impl<B: FsBackend + ?Sized> shinkansen::rpc::dispatch::RpcHandler for PoolGetRangeVersioned<B> {
    fn name(&self) -> &'static str {
        "pool_get_range_ver"
    }
    fn tag(&self) -> u8 {
        OP_POOL_GET_RANGE_VER
    }
    fn handle(
        &mut self,
        req: &shinkansen::rpc::dispatch::Request<'_>,
    ) -> shinkansen::rpc::dispatch::HandlerOutcome {
        use shinkansen::rpc::dispatch::Reply;
        if req.payload.len() != 32 {
            return Reply::err(
                CODE_BAD_REQUEST,
                "pool_get_range_ver expects [pool_id:4][chunk_id:16][offset:8][len:4]",
            )
            .into();
        }
        let pool_id = u32::from_le_bytes(req.payload[..4].try_into().unwrap());
        let chunk_id: [u8; 16] = req.payload[4..20].try_into().unwrap();
        let offset = u64::from_le_bytes(req.payload[20..28].try_into().unwrap());
        let len = u32::from_le_bytes(req.payload[28..32].try_into().unwrap()) as usize;
        if self.fs.supports_durable_pools() {
            let version = self.fs.pool_chunk_version(pool_id, &chunk_id);
            match self
                .fs
                .submit_pool_get_range(pool_id, chunk_id, offset, len)
            {
                Ok(Submit::Ticket(ticket)) => {
                    self.fs.register_completion(
                        ticket,
                        req.peer_key,
                        req.request_id,
                        PendingReply::GetVersioned {
                            id: chunk_id,
                            version,
                            trace: None,
                        },
                    );
                    shinkansen::rpc::dispatch::HandlerOutcome::Pending
                }
                Ok(Submit::Done(res)) => {
                    crate::get_versioned_outcome(&None, &chunk_id, version, TicketOutcome::Get(res))
                }
                Ok(Submit::Refused(code)) => {
                    Reply::err_owned(code, "pool_get_range_ver refused: overloaded".to_string())
                        .into()
                }
                Err(e) => Reply::err_owned(
                    crate::CODE_FS_ERR,
                    format!("pool_get_range_ver failed: {e}"),
                )
                .into(),
            }
        } else if self.lane_count > 1 {
            Reply::err(
                crate::CODE_FS_ERR,
                "pool ops on in-memory backend require --lanes 1",
            )
            .into()
        } else {
            match self.table.get_range(pool_id, &chunk_id, offset, len) {
                Some(data) => {
                    let version = self.table.version(pool_id, &chunk_id);
                    crate::get_versioned_outcome(
                        &None,
                        &chunk_id,
                        version,
                        TicketOutcome::Get(Ok(Some(bytes::Bytes::from(data)))),
                    )
                }
                None => Reply::err(shinkansen::rpc::dispatch::CODE_NOT_FOUND, "not found").into(),
            }
        }
    }
}
