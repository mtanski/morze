//! Unversioned pool-scoped RPC handlers (`0x15..=0x1B`).

use std::io;
use std::sync::Arc;

use super::{
    pool_append_err_reply, split_pool_put_segments, PoolAppendErr, PoolChunkTable,
    CODE_OFFSET_MISMATCH, CODE_RESOURCE_EXHAUSTED, CODE_SEALED, ENCODING_ID_ANY, OP_POOL_APPEND,
    OP_POOL_DELETE, OP_POOL_GET, OP_POOL_GET_RANGE, OP_POOL_LIST, OP_POOL_PUT, OP_POOL_SEAL,
};
use crate::wire_decode::{read_arr16, read_u32_le, read_u64_le};
use crate::{cluster_caps, FsBackend, PendingReply, Submit, TicketOutcome, CODE_BAD_REQUEST};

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
        let (Some(pool_id), Some(chunk_id)) = (read_u32_le(payload, 0), read_arr16(payload, 4))
        else {
            return Reply::err(
                CODE_BAD_REQUEST,
                "pool_put expects [pool_id:4][chunk_id:16][encoding_id:1][body]",
            )
            .into();
        };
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
        let (Some(pool_id), Some(chunk_id)) =
            (read_u32_le(req.payload, 0), read_arr16(req.payload, 4))
        else {
            return Reply::err(CODE_BAD_REQUEST, "pool_get expects [pool_id:4][chunk_id:16]").into();
        };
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
        let (Some(pool_id), Some(chunk_id), Some(offset), Some(len_u32)) = (
            read_u32_le(req.payload, 0),
            read_arr16(req.payload, 4),
            read_u64_le(req.payload, 20),
            read_u32_le(req.payload, 28),
        ) else {
            return Reply::err(
                CODE_BAD_REQUEST,
                "pool_get_range expects [pool_id:4][chunk_id:16][offset:8][len:4]",
            )
            .into();
        };
        let len = len_u32 as usize;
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
        let (Some(pool_id), Some(cursor), Some(limit_u32)) = (
            read_u32_le(req.payload, 0),
            read_arr16(req.payload, 4),
            read_u32_le(req.payload, 20),
        ) else {
            return Reply::err(
                CODE_BAD_REQUEST,
                "pool_list expects [pool_id:4][cursor:16][limit:4]",
            )
            .into();
        };
        let limit = limit_u32 as usize;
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
        let (Some(pool_id), Some(chunk_id)) =
            (read_u32_le(req.payload, 0), read_arr16(req.payload, 4))
        else {
            return Reply::err(
                CODE_BAD_REQUEST,
                "pool_delete expects [pool_id:4][chunk_id:16]",
            )
            .into();
        };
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
        let (Some(pool_id), Some(chunk_id), Some(offset)) = (
            read_u32_le(payload, 0),
            read_arr16(payload, 4),
            read_u64_le(payload, 20),
        ) else {
            return Reply::err(
                CODE_BAD_REQUEST,
                "pool_append expects [pool_id:4][chunk_id:16][offset:8][data]",
            )
            .into();
        };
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
        let (Some(pool_id), Some(chunk_id)) =
            (read_u32_le(req.payload, 0), read_arr16(req.payload, 4))
        else {
            return Reply::err(
                CODE_BAD_REQUEST,
                "pool_seal expects [pool_id:4][chunk_id:16]",
            )
            .into();
        };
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
