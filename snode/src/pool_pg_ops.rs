//! Pool-scoped PG-filtered listing (`OP_POOL_LIST_PG = 0x1F`) and zero-copy
//! encoding retagging (`OP_POOL_RETAG = 0x20`) RPC handlers.

use std::io;
use std::sync::Arc;

use crate::pool_table::{
    PoolChunkTable, ENCODING_ID_ANY, OP_POOL_LIST_PG, OP_POOL_RETAG, OP_POOL_STAT,
};
use crate::wire_decode::{read_arr16, read_u128_le, read_u32_le, read_u64_le};
use crate::{cluster_caps, FsBackend, PendingReply, Submit, CODE_BAD_REQUEST, CODE_FS_ERR};

/// Pool-scoped PG-filtered LIST handler (tag `0x1F`).
/// Request (41 B): `[pool_id:4][pg_id:8][pg_count:8][encoding_filter:1][cursor:16][limit:4]`.
/// Reply: `[count:4][{chunk_id:16, encoding_id:1} * count]`.
pub(crate) struct PoolListPg<B: FsBackend + ?Sized> {
    pub(crate) fs: Arc<B>,
    pub(crate) table: Arc<PoolChunkTable>,
    pub(crate) lane_count: usize,
}

impl<B: FsBackend + ?Sized> shinkansen::rpc::dispatch::RpcHandler for PoolListPg<B> {
    fn name(&self) -> &'static str {
        "pool_list_pg"
    }
    fn tag(&self) -> u8 {
        OP_POOL_LIST_PG
    }
    fn handle(
        &mut self,
        req: &shinkansen::rpc::dispatch::Request<'_>,
    ) -> shinkansen::rpc::dispatch::HandlerOutcome {
        use shinkansen::rpc::dispatch::Reply;
        if req.payload.len() != 41 {
            return Reply::err(
                CODE_BAD_REQUEST,
                "pool_list_pg expects [pool_id:4][pg_id:8][pg_count:8][encoding_filter:1][cursor:16][limit:4]",
            )
            .into();
        }
        let (Some(pool_id), Some(pg_id), Some(pg_count), Some(cursor), Some(limit_u32)) = (
            read_u32_le(req.payload, 0),
            read_u64_le(req.payload, 4),
            read_u64_le(req.payload, 12),
            read_u128_le(req.payload, 21),
            read_u32_le(req.payload, 37),
        ) else {
            return Reply::err(
                CODE_BAD_REQUEST,
                "pool_list_pg expects [pool_id:4][pg_id:8][pg_count:8][encoding_filter:1][cursor:16][limit:4]",
            )
            .into();
        };
        let enc_byte = req.payload[20];
        let limit = limit_u32 as usize;
        if pg_count == 0 || !pg_count.is_power_of_two() || pg_id >= pg_count {
            return Reply::err(
                CODE_BAD_REQUEST,
                "pool_list_pg requires power-of-two pg_count > 0 and pg_id < pg_count",
            )
            .into();
        }
        let encoding_filter = if enc_byte == ENCODING_ID_ANY {
            None
        } else {
            Some(enc_byte)
        };
        let clamped_limit = limit.min(1024);
        let entries: Vec<(u128, u8)> = if self.fs.supports_durable_pools() {
            match self.fs.pool_list_pg(
                pool_id,
                pg_id,
                pg_count,
                encoding_filter,
                cursor,
                clamped_limit,
            ) {
                Ok(v) => v,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    return Reply::err_owned(
                        shinkansen::rpc::dispatch::CODE_OVERLOADED,
                        format!("pool_list_pg retrying: {e}"),
                    )
                    .into();
                }
                Err(e) if e.kind() == io::ErrorKind::InvalidInput => {
                    return Reply::err_owned(CODE_BAD_REQUEST, format!("pool_list_pg: {e}")).into();
                }
                Err(e) => {
                    return Reply::err_owned(
                        crate::CODE_LIST_ERR,
                        format!("pool_list_pg failed: {e}"),
                    )
                    .into();
                }
            }
        } else if self.lane_count > 1 {
            return Reply::err(
                CODE_FS_ERR,
                "pool ops on in-memory backend require --lanes 1",
            )
            .into();
        } else {
            self.table
                .list_pg(pool_id, pg_id, pg_count, encoding_filter, cursor, clamped_limit)
        };
        let mut out = Vec::with_capacity(4 + entries.len() * 17);
        out.extend_from_slice(&(entries.len() as u32).to_le_bytes());
        for (cid, enc_id) in entries {
            out.extend_from_slice(&cid.to_le_bytes());
            out.push(enc_id);
        }
        Reply::ok(out).into()
    }
}

/// Pool-scoped zero-copy RETAG handler (tag `0x20`).
/// Request (21 B): `[pool_id:4][chunk_id:16][encoding_id:1]`.
pub(crate) struct PoolRetag<B: FsBackend + ?Sized> {
    pub(crate) fs: Arc<B>,
    pub(crate) table: Arc<PoolChunkTable>,
    pub(crate) fence: Arc<cluster_caps::LaneEpochFence>,
    pub(crate) lane_count: usize,
}

impl<B: FsBackend + ?Sized> shinkansen::rpc::dispatch::RpcHandler for PoolRetag<B> {
    fn name(&self) -> &'static str {
        "pool_retag"
    }
    fn tag(&self) -> u8 {
        OP_POOL_RETAG
    }
    fn handle(
        &mut self,
        req: &shinkansen::rpc::dispatch::Request<'_>,
    ) -> shinkansen::rpc::dispatch::HandlerOutcome {
        use shinkansen::rpc::dispatch::Reply;
        if let Err(err) = self.fence.check_write(req.epoch) {
            return Reply::err_owned(cluster_caps::CODE_STALE_EPOCH, err.to_string()).into();
        }
        if req.payload.len() != 21 {
            return Reply::err(
                CODE_BAD_REQUEST,
                "pool_retag expects [pool_id:4][chunk_id:16][encoding_id:1]",
            )
            .into();
        }
        let (Some(pool_id), Some(chunk_id)) = (
            read_u32_le(req.payload, 0),
            read_arr16(req.payload, 4),
        ) else {
            return Reply::err(
                CODE_BAD_REQUEST,
                "pool_retag expects [pool_id:4][chunk_id:16][encoding_id:1]",
            )
            .into();
        };
        let encoding_id = req.payload[20];
        if encoding_id == ENCODING_ID_ANY {
            return Reply::err(
                CODE_BAD_REQUEST,
                "pool_retag encoding_id 0xFF is reserved",
            )
            .into();
        }
        if self.fs.supports_durable_pools() {
            match self.fs.submit_pool_retag(pool_id, chunk_id, encoding_id) {
                Ok(Submit::Ticket(ticket)) => {
                    self.fs.register_completion(
                        ticket,
                        req.peer_key,
                        req.request_id,
                        PendingReply::PoolRetag,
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
                    Reply::err_owned(CODE_FS_ERR, format!("pool_retag failed: {e}")).into()
                }
                Ok(Submit::Refused(code)) => {
                    Reply::err_owned(code, "pool_retag refused: overloaded".to_string()).into()
                }
                Err(e) => Reply::err_owned(CODE_FS_ERR, format!("pool_retag failed: {e}")).into(),
            }
        } else if self.lane_count > 1 {
            Reply::err(
                CODE_FS_ERR,
                "pool ops on in-memory backend require --lanes 1",
            )
            .into()
        } else if self.table.retag(pool_id, &chunk_id, encoding_id) {
            Reply::ok_bytes(bytes::Bytes::from_static(b"ok")).into()
        } else {
            Reply::err(shinkansen::rpc::dispatch::CODE_NOT_FOUND, "not found").into()
        }
    }
}

/// Pool-scoped metadata-only STAT handler (tag `0x27`).
/// Request (20 B): `[pool_id:4][chunk_id:16]`.
/// Reply (20 B): `[ver_epoch:8][ver_seq:4][chunk_len:8]`.
pub(crate) struct PoolStat<B: FsBackend + ?Sized> {
    pub(crate) fs: Arc<B>,
    pub(crate) table: Arc<PoolChunkTable>,
    pub(crate) fence: Arc<cluster_caps::LaneEpochFence>,
    pub(crate) lane_count: usize,
}

impl<B: FsBackend + ?Sized> shinkansen::rpc::dispatch::RpcHandler for PoolStat<B> {
    fn name(&self) -> &'static str {
        "pool_stat"
    }
    fn tag(&self) -> u8 {
        OP_POOL_STAT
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
                "pool_stat expects [pool_id:4][chunk_id:16]",
            )
            .into();
        }
        let (Some(pool_id), Some(chunk_id)) = (
            read_u32_le(req.payload, 0),
            read_arr16(req.payload, 4),
        ) else {
            return Reply::err(
                CODE_BAD_REQUEST,
                "pool_stat expects [pool_id:4][chunk_id:16]",
            )
            .into();
        };
        let entry = if self.fs.supports_durable_pools() {
            match self.fs.pool_stat(pool_id, &chunk_id) {
                Ok(v) => v,
                Err(code) => {
                    return Reply::err_owned(code, "pool_stat refused: overloaded".to_string())
                        .into();
                }
            }
        } else if self.lane_count > 1 {
            return Reply::err(
                CODE_FS_ERR,
                "pool ops on in-memory backend require --lanes 1",
            )
            .into();
        } else {
            self.table.stat(pool_id, &chunk_id)
        };
        match entry {
            Some(((ver_epoch, ver_seq), len)) => {
                let mut reply = [0u8; 20];
                reply[0..8].copy_from_slice(&ver_epoch.to_le_bytes());
                reply[8..12].copy_from_slice(&ver_seq.to_le_bytes());
                reply[12..20].copy_from_slice(&len.to_le_bytes());
                Reply::ok(reply.to_vec()).into()
            }
            None => Reply::err(shinkansen::rpc::dispatch::CODE_NOT_FOUND, "not found").into(),
        }
    }
}
