//! Versioned pool-scoped RPC handlers (`0x1C..=0x1E`).

use std::sync::Arc;

use super::{
    split_pool_put_ver_segments, PoolChunkTable, CODE_RESOURCE_EXHAUSTED, ENCODING_ID_ANY,
    OP_POOL_GET_RANGE_VER, OP_POOL_GET_VER, OP_POOL_PUT_VER,
};
use crate::wire_decode::{read_arr16, read_u32_le, read_u64_le};
use crate::{cluster_caps, FsBackend, PendingReply, Submit, TicketOutcome, CODE_BAD_REQUEST};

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
        let (Some(pool_id), Some(chunk_id), Some(ver_epoch), Some(ver_seq)) = (
            read_u32_le(payload, 0),
            read_arr16(payload, 4),
            read_u64_le(payload, 20),
            read_u32_le(payload, 28),
        ) else {
            return Reply::err(
                CODE_BAD_REQUEST,
                "pool_put_ver expects [pool_id:4][chunk_id:16][ver_epoch:8][ver_seq:4][encoding_id:1][body]",
            )
            .into();
        };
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
        let (Some(pool_id), Some(chunk_id)) =
            (read_u32_le(req.payload, 0), read_arr16(req.payload, 4))
        else {
            return Reply::err(
                CODE_BAD_REQUEST,
                "pool_get_ver expects [pool_id:4][chunk_id:16]",
            )
            .into();
        };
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
        let (Some(pool_id), Some(chunk_id), Some(offset), Some(len_u32)) = (
            read_u32_le(req.payload, 0),
            read_arr16(req.payload, 4),
            read_u64_le(req.payload, 20),
            read_u32_le(req.payload, 28),
        ) else {
            return Reply::err(
                CODE_BAD_REQUEST,
                "pool_get_range_ver expects [pool_id:4][chunk_id:16][offset:8][len:4]",
            )
            .into();
        };
        let len = len_u32 as usize;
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
