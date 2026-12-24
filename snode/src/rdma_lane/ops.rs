//! RDMA data-plane work submission, completion handling, and data RPC handlers.

use std::sync::Arc;

use morze_rdma::wire::{
    RdmaDesc, OP_POOL_GET_RANGE_RDMA, OP_POOL_GET_RDMA, OP_POOL_GET_SHARD_RDMA,
};
use morze_rdma::{RdmaBackend, RdmaError, WcStatus};
use shinkansen::bearer::Bearer;
use shinkansen::client::Session;
use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler, CODE_NOT_FOUND};

use crate::cluster_caps::LaneEpochFence;
use crate::pool_table::PoolChunkTable;
use crate::rdma_lane::qp::{
    lookup_owned_qp, next_wr_id, record_inflight, validate_get_args, StagedRdmaStream,
};
use crate::rdma_lane::{
    decode_key_desc, decode_offset_desc, decode_shard_desc, encode_rdma_get_reply,
    encode_rdma_shard_get_reply, parse_mzec_header, RdmaCompletion, RdmaGetSink, RdmaLane,
    ShardReadMode, CODE_BUFFER_TOO_SMALL, CODE_RDMA_BAD_REQUEST, CODE_RDMA_FAILED,
    CODE_SHARD_MISMATCH, MZEC_HEADER_LEN,
};
use crate::{FsBackend, PendingReply, Submit, TicketOutcome, CODE_FS_ERR};

impl<B: RdmaBackend> RdmaLane<B> {
    /// Submit `OP_POOL_GET_RDMA` or `OP_POOL_GET_RANGE_RDMA` as a one-sided
    /// `RDMA_WRITE` from the registered `FixedReadPool` MR slot at `local_offset`.
    #[allow(clippy::too_many_arguments)]
    pub fn submit_get_rdma(
        &self,
        opcode: u8,
        qp_id: u32,
        peer_key: u64,
        request_id: u64,
        local_offset: usize,
        len: usize,
        remote: &RdmaDesc,
    ) -> Result<u64, RdmaError> {
        self.submit_get_rdma_versioned(
            opcode,
            qp_id,
            peer_key,
            request_id,
            local_offset,
            len,
            (0, 0),
            remote,
        )
    }

    /// Versioned variant of [`Self::submit_get_rdma`].
    #[allow(clippy::too_many_arguments)]
    pub fn submit_get_rdma_versioned(
        &self,
        opcode: u8,
        qp_id: u32,
        peer_key: u64,
        request_id: u64,
        local_offset: usize,
        len: usize,
        version: (u64, u32),
        remote: &RdmaDesc,
    ) -> Result<u64, RdmaError> {
        validate_get_args(opcode, len, remote)?;
        let s = self.state_mut();
        let qp_handle = lookup_owned_qp(s, qp_id, peer_key)?;
        let wr_id = next_wr_id(s);
        let local_info = s.read_pool_mr.info;
        match s
            .backend
            .post_rdma_write(qp_handle, wr_id, &local_info, local_offset, len, remote, true)
        {
            Ok(()) => {
                record_inflight(
                    s,
                    wr_id,
                    qp_id,
                    opcode,
                    peer_key,
                    request_id,
                    len as u32,
                    version,
                    None,
                    None,
                    None,
                    None,
                );
                Ok(wr_id)
            }
            Err(err) => {
                if matches!(err, RdmaError::InvalidState { .. }) {
                    s.evict_qp(qp_id);
                }
                Err(err)
            }
        }
    }

    /// Submit `OP_POOL_GET_RDMA` or `OP_POOL_GET_RANGE_RDMA` from an owned
    /// `bytes::Bytes` buffer (zero-copy when backed by `FixedReadPool`).
    #[allow(clippy::too_many_arguments)]
    pub fn submit_get_rdma_bytes(
        &self,
        opcode: u8,
        qp_id: u32,
        peer_key: u64,
        request_id: u64,
        data: bytes::Bytes,
        remote: &RdmaDesc,
    ) -> Result<u64, RdmaError> {
        self.submit_get_rdma_bytes_versioned(
            opcode,
            qp_id,
            peer_key,
            request_id,
            data,
            (0, 0),
            remote,
        )
    }

    /// Versioned variant of [`Self::submit_get_rdma_bytes`].
    #[allow(clippy::too_many_arguments)]
    pub fn submit_get_rdma_bytes_versioned(
        &self,
        opcode: u8,
        qp_id: u32,
        peer_key: u64,
        request_id: u64,
        data: bytes::Bytes,
        version: (u64, u32),
        remote: &RdmaDesc,
    ) -> Result<u64, RdmaError> {
        self.submit_get_rdma_bytes_versioned_with_orig_len(
            opcode, qp_id, peer_key, request_id, data, version, None, remote,
        )
    }

    /// Versioned variant of [`Self::submit_get_rdma_bytes`] carrying optional
    /// verified `MZEC` `orig_len` for `OP_POOL_GET_SHARD_RDMA` replies.
    #[allow(clippy::too_many_arguments)]
    pub fn submit_get_rdma_bytes_versioned_with_orig_len(
        &self,
        opcode: u8,
        qp_id: u32,
        peer_key: u64,
        request_id: u64,
        data: bytes::Bytes,
        version: (u64, u32),
        shard_orig_len: Option<u64>,
        remote: &RdmaDesc,
    ) -> Result<u64, RdmaError> {
        let len = data.len();
        validate_get_args(opcode, len, remote)?;
        let s = self.state_mut();
        let qp_handle = lookup_owned_qp(s, qp_id, peer_key)?;
        let (base, region_len) = s._read_pool.backing_region();
        let local_offset = (data.as_ptr() as usize)
            .checked_sub(base as usize)
            .filter(|off| off.checked_add(len).is_some_and(|end| end <= region_len));
        if let Some(local_offset) = local_offset {
            let wr_id = next_wr_id(s);
            let local_info = s.read_pool_mr.info;
            return match s.backend.post_rdma_write(
                qp_handle,
                wr_id,
                &local_info,
                local_offset,
                len,
                remote,
                true,
            ) {
                Ok(()) => {
                    record_inflight(
                        s,
                        wr_id,
                        qp_id,
                        opcode,
                        peer_key,
                        request_id,
                        len as u32,
                        version,
                        shard_orig_len,
                        None,
                        Some(data),
                        None,
                    );
                    Ok(wr_id)
                }
                Err(err) => {
                    if matches!(err, RdmaError::InvalidState { .. }) {
                        s.evict_qp(qp_id);
                    }
                    Err(err)
                }
            };
        }
        let slot = s.staging_pool.lease()?;
        let first_len = len.min(slot.len());
        s.staging_pool.slot_slice_mut(&slot)[..first_len].copy_from_slice(&data[..first_len]);
        let wr_id = next_wr_id(s);
        let first_desc = RdmaDesc {
            remote_addr: remote.remote_addr,
            rkey: remote.rkey,
            len: first_len as u32,
            qp_id,
        };
        let staged_stream = if first_len < len {
            Some(StagedRdmaStream {
                data,
                sent_offset: first_len,
                remote_base_addr: remote.remote_addr,
                remote_rkey: remote.rkey,
            })
        } else {
            None
        };
        match s.backend.post_rdma_write(
            qp_handle,
            wr_id,
            &slot.info,
            0,
            first_len,
            &first_desc,
            true,
        ) {
            Ok(()) => {
                record_inflight(
                    s,
                    wr_id,
                    qp_id,
                    opcode,
                    peer_key,
                    request_id,
                    len as u32,
                    version,
                    shard_orig_len,
                    Some(slot),
                    None,
                    staged_stream,
                );
                Ok(wr_id)
            }
            Err(err) => {
                let _ = s.staging_pool.release(slot);
                if matches!(err, RdmaError::InvalidState { .. }) {
                    s.evict_qp(qp_id);
                }
                Err(err)
            }
        }
    }

    /// Submit `OP_POOL_GET_RDMA` or `OP_POOL_GET_RANGE_RDMA` via a leased slot
    /// from the lane-private `staging_pool` (streaming across multiple WRs if
    /// `data.len()` exceeds one staging slot).
    #[allow(clippy::too_many_arguments)]
    pub fn submit_get_rdma_staged(
        &self,
        opcode: u8,
        qp_id: u32,
        peer_key: u64,
        request_id: u64,
        data: &[u8],
        remote: &RdmaDesc,
    ) -> Result<u64, RdmaError> {
        self.submit_get_rdma_staged_versioned(
            opcode,
            qp_id,
            peer_key,
            request_id,
            data,
            (0, 0),
            remote,
        )
    }

    /// Versioned variant of [`Self::submit_get_rdma_staged`].
    #[allow(clippy::too_many_arguments)]
    pub fn submit_get_rdma_staged_versioned(
        &self,
        opcode: u8,
        qp_id: u32,
        peer_key: u64,
        request_id: u64,
        data: &[u8],
        version: (u64, u32),
        remote: &RdmaDesc,
    ) -> Result<u64, RdmaError> {
        self.submit_get_rdma_bytes_versioned(
            opcode,
            qp_id,
            peer_key,
            request_id,
            bytes::Bytes::copy_from_slice(data),
            version,
            remote,
        )
    }

    /// Convert a completed read-only `RdmaCompletion` into a shinkansen `HandlerOutcome`.
    pub fn complete_rdma_op<F: FsBackend + ?Sized>(
        &self,
        c: RdmaCompletion,
        _fs: &F,
    ) -> HandlerOutcome {
        if c.status != WcStatus::Success {
            return HandlerOutcome::Reply(Reply::err_owned(
                CODE_RDMA_FAILED,
                format!("rdma completion failed: {:?}", c.status),
            ));
        }
        if c.opcode == OP_POOL_GET_SHARD_RDMA {
            let reply = encode_rdma_shard_get_reply(
                c.version,
                c.byte_len as u64,
                c.shard_orig_len.unwrap_or(0),
            );
            return HandlerOutcome::Reply(Reply::ok(reply.to_vec()));
        }
        if c.opcode == OP_POOL_GET_RDMA || c.opcode == OP_POOL_GET_RANGE_RDMA {
            let reply = encode_rdma_get_reply(c.version, c.byte_len as u64);
            return HandlerOutcome::Reply(Reply::ok(reply.to_vec()));
        }
        HandlerOutcome::Reply(Reply::err_owned(
            CODE_RDMA_FAILED,
            format!("unsupported RDMA opcode: 0x{:02x}", c.opcode),
        ))
    }
}

#[allow(clippy::too_many_arguments)]
fn handle_get_rdma_common<B: RdmaBackend + Send + 'static, F: FsBackend + ?Sized>(
    lane: &Arc<RdmaLane<B>>,
    fs: &F,
    table: &PoolChunkTable,
    fence: &LaneEpochFence,
    lane_count: usize,
    op: u8,
    pool_id: u32,
    chunk_id: [u8; 16],
    offset: u64,
    max_len: usize,
    desc: RdmaDesc,
    req: &Request<'_>,
) -> HandlerOutcome {
    if let Err(err) = fence.check_write(req.epoch) {
        return Reply::err_owned(crate::cluster_caps::CODE_STALE_EPOCH, err.to_string()).into();
    }
    if fs.lane_attached() && fs.supports_durable_pools() {
        if op == OP_POOL_GET_RDMA {
            if let Some(chunk_len) = fs.pool_chunk_len(pool_id, &chunk_id) {
                if chunk_len > desc.len as u64 {
                    return Reply::err_owned(
                        CODE_BUFFER_TOO_SMALL,
                        format!(
                            "chunk len {chunk_len} exceeds remote descriptor len {}",
                            desc.len
                        ),
                    )
                    .into();
                }
            }
        }
        let version = fs.pool_chunk_version(pool_id, &chunk_id);
        return match fs.submit_pool_get_range(pool_id, chunk_id, offset, max_len) {
            Ok(Submit::Ticket(ticket)) => {
                let sink: Arc<dyn RdmaGetSink> = Arc::clone(lane) as Arc<dyn RdmaGetSink>;
                fs.register_completion(
                    ticket,
                    req.peer_key,
                    req.request_id,
                    PendingReply::RdmaGet {
                        lane: sink,
                        op,
                        peer_key: req.peer_key,
                        request_id: req.request_id,
                        desc,
                        version,
                        shard_mode: ShardReadMode::Raw,
                    },
                );
                HandlerOutcome::Pending
            }
            Ok(Submit::Done(res)) => complete_get_rdma_ticket(
                lane,
                op,
                req.peer_key,
                req.request_id,
                desc,
                version,
                ShardReadMode::Raw,
                TicketOutcome::Get(res),
            ),
            Ok(Submit::Refused(code)) => {
                Reply::err_owned(code, "rdma get refused: overloaded".to_string()).into()
            }
            Err(e) => Reply::err_owned(CODE_RDMA_FAILED, format!("get failed: {e}")).into(),
        };
    }
    let (data, version) = if fs.supports_durable_pools() {
        let version = fs.pool_chunk_version(pool_id, &chunk_id);
        let res = if op == OP_POOL_GET_RDMA {
            fs.pool_get(pool_id, &chunk_id)
        } else {
            fs.pool_get_range(pool_id, &chunk_id, offset, max_len)
        };
        match res {
            Ok(Some(v)) => (v, version),
            Ok(None) => return Reply::err(CODE_NOT_FOUND, "not found").into(),
            Err(e) => return Reply::err_owned(CODE_RDMA_FAILED, format!("get failed: {e}")).into(),
        }
    } else if lane_count > 1 {
        return Reply::err(
            CODE_FS_ERR,
            "pool ops on in-memory backend require --lanes 1",
        )
        .into();
    } else {
        let version = table.version(pool_id, &chunk_id);
        let opt = if op == OP_POOL_GET_RDMA {
            table.get(pool_id, &chunk_id)
        } else {
            table.get_range(pool_id, &chunk_id, offset, max_len)
        };
        match opt {
            Some(v) => (v, version),
            None => return Reply::err(CODE_NOT_FOUND, "not found").into(),
        }
    };
    if data.len() > desc.len as usize {
        return Reply::err_owned(
            CODE_BUFFER_TOO_SMALL,
            format!(
                "chunk len {} exceeds remote descriptor len {}",
                data.len(),
                desc.len
            ),
        )
        .into();
    }
    match lane.submit_get_rdma_bytes_versioned(
        op,
        desc.qp_id,
        req.peer_key,
        req.request_id,
        bytes::Bytes::from(data),
        version,
        &desc,
    ) {
        Ok(_) => HandlerOutcome::Pending,
        Err(e) => Reply::err_owned(CODE_RDMA_FAILED, format!("submit get rdma failed: {e}")).into(),
    }
}

pub(crate) struct RdmaGetHandler<B: RdmaBackend + Send + 'static, F: FsBackend + ?Sized> {
    pub(crate) lane: Arc<RdmaLane<B>>,
    pub(crate) fs: Arc<F>,
    pub(crate) table: Arc<PoolChunkTable>,
    pub(crate) fence: Arc<LaneEpochFence>,
    pub(crate) lane_count: usize,
}

impl<B: RdmaBackend + Send + 'static, F: FsBackend + ?Sized> RpcHandler for RdmaGetHandler<B, F> {
    fn name(&self) -> &'static str {
        "pool_get_rdma"
    }
    fn tag(&self) -> u8 {
        OP_POOL_GET_RDMA
    }
    fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
        let (pool_id, chunk_id, desc) = match decode_key_desc(req.payload) {
            Ok(v) => v,
            Err(msg) => return Reply::err(CODE_RDMA_BAD_REQUEST, msg).into(),
        };
        handle_get_rdma_common(
            &self.lane,
            &*self.fs,
            &self.table,
            &self.fence,
            self.lane_count,
            OP_POOL_GET_RDMA,
            pool_id,
            chunk_id,
            0,
            usize::MAX,
            desc,
            req,
        )
    }
}

struct RdmaGetRangeHandler<B: RdmaBackend + Send + 'static, F: FsBackend + ?Sized> {
    lane: Arc<RdmaLane<B>>,
    fs: Arc<F>,
    table: Arc<PoolChunkTable>,
    fence: Arc<LaneEpochFence>,
    lane_count: usize,
}

impl<B: RdmaBackend + Send + 'static, F: FsBackend + ?Sized> RpcHandler
    for RdmaGetRangeHandler<B, F>
{
    fn name(&self) -> &'static str {
        "pool_get_range_rdma"
    }
    fn tag(&self) -> u8 {
        OP_POOL_GET_RANGE_RDMA
    }
    fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
        let (pool_id, chunk_id, offset, desc) = match decode_offset_desc(req.payload) {
            Ok(v) => v,
            Err(msg) => return Reply::err(CODE_RDMA_BAD_REQUEST, msg).into(),
        };
        handle_get_rdma_common(
            &self.lane,
            &*self.fs,
            &self.table,
            &self.fence,
            self.lane_count,
            OP_POOL_GET_RANGE_RDMA,
            pool_id,
            chunk_id,
            offset,
            desc.len as usize,
            desc,
            req,
        )
    }
}

pub(crate) fn verify_shard_header(
    hdr_bytes: &[u8],
    expected_k: u8,
    expected_m: u8,
    expected_shard_idx: u8,
) -> Result<u64, HandlerOutcome> {
    let (got_idx, got_k, got_m, orig_len) = match parse_mzec_header(hdr_bytes) {
        Ok(v) => v,
        Err(msg) => {
            return Err(Reply::err(CODE_SHARD_MISMATCH, msg).into());
        }
    };
    if got_k != expected_k || got_m != expected_m || got_idx != expected_shard_idx {
        return Err(Reply::err_owned(
            CODE_SHARD_MISMATCH,
            format!(
                "shard mismatch: expected (k={expected_k},m={expected_m},idx={expected_shard_idx}), got (k={got_k},m={got_m},idx={got_idx})"
            ),
        )
        .into());
    }
    Ok(orig_len)
}

const FAST_SHARD_PREFIX_MAX_OFFSET: u64 = 4080;

#[allow(clippy::too_many_arguments)]
fn submit_shard_payload_rdma<B: RdmaBackend + Send + 'static>(
    lane: &RdmaLane<B>,
    op: u8,
    peer_key: u64,
    request_id: u64,
    desc: &RdmaDesc,
    version: (u64, u32),
    orig_len: u64,
    payload: bytes::Bytes,
) -> HandlerOutcome {
    if payload.len() > desc.len as usize {
        return HandlerOutcome::Reply(Reply::err_owned(
            CODE_BUFFER_TOO_SMALL,
            format!(
                "shard payload len {} exceeds remote descriptor len {}",
                payload.len(),
                desc.len
            ),
        ));
    }
    if payload.is_empty() {
        let reply = encode_rdma_shard_get_reply(version, 0, orig_len);
        return HandlerOutcome::Reply(Reply::ok(reply.to_vec()));
    }
    match lane.submit_get_rdma_bytes_versioned_with_orig_len(
        op,
        desc.qp_id,
        peer_key,
        request_id,
        payload,
        version,
        Some(orig_len),
        desc,
    ) {
        Ok(_) => HandlerOutcome::Pending,
        Err(e) => HandlerOutcome::Reply(Reply::err_owned(
            CODE_RDMA_FAILED,
            format!("submit get shard rdma failed: {e}"),
        )),
    }
}

pub(crate) struct RdmaGetShardHandler<B: RdmaBackend + Send + 'static, F: FsBackend + ?Sized> {
    pub(crate) lane: Arc<RdmaLane<B>>,
    pub(crate) fs: Arc<F>,
    pub(crate) table: Arc<PoolChunkTable>,
    pub(crate) fence: Arc<LaneEpochFence>,
    pub(crate) lane_count: usize,
}

impl<B: RdmaBackend + Send + 'static, F: FsBackend + ?Sized> RpcHandler
    for RdmaGetShardHandler<B, F>
{
    fn name(&self) -> &'static str {
        "pool_get_shard_rdma"
    }
    fn tag(&self) -> u8 {
        OP_POOL_GET_SHARD_RDMA
    }
    fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
        let sreq = match decode_shard_desc(req.payload) {
            Ok(v) => v,
            Err(msg) => return Reply::err(CODE_RDMA_BAD_REQUEST, msg).into(),
        };
        if let Err(err) = self.fence.check_write(req.epoch) {
            return Reply::err_owned(crate::cluster_caps::CODE_STALE_EPOCH, err.to_string()).into();
        }
        let Some(abs_offset) = (MZEC_HEADER_LEN as u64).checked_add(sreq.payload_offset) else {
            return Reply::err(CODE_RDMA_BAD_REQUEST, "shard offset overflow").into();
        };
        if self.fs.lane_attached() && self.fs.supports_durable_pools() {
            match self.fs.pool_chunk_len(sreq.pool_id, &sreq.chunk_id) {
                None => return Reply::err(CODE_NOT_FOUND, "not found").into(),
                Some(total) if total < MZEC_HEADER_LEN as u64 => {
                    return Reply::err(CODE_SHARD_MISMATCH, "truncated MZEC header").into();
                }
                Some(_) => {}
            }
            let version = self.fs.pool_chunk_version(sreq.pool_id, &sreq.chunk_id);
            if sreq.payload_offset <= FAST_SHARD_PREFIX_MAX_OFFSET {
                let read_len = (abs_offset as usize).saturating_add(sreq.desc.len as usize);
                let shard_mode = ShardReadMode::VerifyPrefix {
                    expected_k: sreq.k,
                    expected_m: sreq.m,
                    expected_shard_idx: sreq.shard_idx,
                    payload_offset: sreq.payload_offset,
                };
                return match self
                    .fs
                    .submit_pool_get_range(sreq.pool_id, sreq.chunk_id, 0, read_len)
                {
                    Ok(Submit::Ticket(ticket)) => {
                        let sink: Arc<dyn RdmaGetSink> =
                            Arc::clone(&self.lane) as Arc<dyn RdmaGetSink>;
                        self.fs.register_completion(
                            ticket,
                            req.peer_key,
                            req.request_id,
                            PendingReply::RdmaGet {
                                lane: sink,
                                op: OP_POOL_GET_SHARD_RDMA,
                                peer_key: req.peer_key,
                                request_id: req.request_id,
                                desc: sreq.desc,
                                version,
                                shard_mode,
                            },
                        );
                        HandlerOutcome::Pending
                    }
                    Ok(Submit::Done(res)) => complete_get_rdma_ticket(
                        &self.lane,
                        OP_POOL_GET_SHARD_RDMA,
                        req.peer_key,
                        req.request_id,
                        sreq.desc,
                        version,
                        shard_mode,
                        TicketOutcome::Get(res),
                    ),
                    Ok(Submit::Refused(code)) => {
                        Reply::err_owned(code, "rdma shard get refused: overloaded".to_string())
                            .into()
                    }
                    Err(e) => {
                        Reply::err_owned(CODE_RDMA_FAILED, format!("shard get failed: {e}")).into()
                    }
                };
            }
            return match self.fs.submit_pool_get_range(
                sreq.pool_id,
                sreq.chunk_id,
                0,
                MZEC_HEADER_LEN,
            ) {
                Ok(Submit::Ticket(ticket)) => {
                    let sink: Arc<dyn RdmaGetSink> =
                        Arc::clone(&self.lane) as Arc<dyn RdmaGetSink>;
                    self.fs.register_completion(
                        ticket,
                        req.peer_key,
                        req.request_id,
                        PendingReply::RdmaShardHeaderCheck {
                            lane: sink,
                            pool_id: sreq.pool_id,
                            chunk_id: sreq.chunk_id,
                            payload_offset: sreq.payload_offset,
                            expected_k: sreq.k,
                            expected_m: sreq.m,
                            expected_shard_idx: sreq.shard_idx,
                            peer_key: req.peer_key,
                            request_id: req.request_id,
                            desc: sreq.desc,
                            version,
                        },
                    );
                    HandlerOutcome::Pending
                }
                Ok(Submit::Done(Ok(Some(hdr)))) => {
                    let orig_len = match verify_shard_header(&hdr, sreq.k, sreq.m, sreq.shard_idx) {
                        Ok(v) => v,
                        Err(outcome) => return outcome,
                    };
                    match self.fs.submit_pool_get_range(
                        sreq.pool_id,
                        sreq.chunk_id,
                        abs_offset,
                        sreq.desc.len as usize,
                    ) {
                        Ok(Submit::Ticket(ticket)) => {
                            let sink: Arc<dyn RdmaGetSink> =
                                Arc::clone(&self.lane) as Arc<dyn RdmaGetSink>;
                            self.fs.register_completion(
                                ticket,
                                req.peer_key,
                                req.request_id,
                                PendingReply::RdmaGet {
                                    lane: sink,
                                    op: OP_POOL_GET_SHARD_RDMA,
                                    peer_key: req.peer_key,
                                    request_id: req.request_id,
                                    desc: sreq.desc,
                                    version,
                                    shard_mode: ShardReadMode::VerifiedOrigLen(orig_len),
                                },
                            );
                            HandlerOutcome::Pending
                        }
                        Ok(Submit::Done(res)) => complete_get_rdma_ticket(
                            &self.lane,
                            OP_POOL_GET_SHARD_RDMA,
                            req.peer_key,
                            req.request_id,
                            sreq.desc,
                            version,
                            ShardReadMode::VerifiedOrigLen(orig_len),
                            TicketOutcome::Get(res),
                        ),
                        Ok(Submit::Refused(code)) => {
                            Reply::err_owned(code, "rdma shard get refused: overloaded".to_string())
                                .into()
                        }
                        Err(e) => Reply::err_owned(
                            CODE_RDMA_FAILED,
                            format!("shard get failed: {e}"),
                        )
                        .into(),
                    }
                }
                Ok(Submit::Done(Ok(None))) => Reply::err(CODE_NOT_FOUND, "not found").into(),
                Ok(Submit::Done(Err(e))) => {
                    Reply::err_owned(CODE_RDMA_FAILED, format!("shard header read failed: {e}"))
                        .into()
                }
                Ok(Submit::Refused(code)) => {
                    Reply::err_owned(code, "rdma shard get refused: overloaded".to_string()).into()
                }
                Err(e) => {
                    Reply::err_owned(CODE_RDMA_FAILED, format!("shard header read failed: {e}"))
                        .into()
                }
            };
        }

        let (orig_len, data, version) = if self.fs.supports_durable_pools() {
            let version = self.fs.pool_chunk_version(sreq.pool_id, &sreq.chunk_id);
            let hdr = match self
                .fs
                .pool_get_range(sreq.pool_id, &sreq.chunk_id, 0, MZEC_HEADER_LEN)
            {
                Ok(Some(v)) => v,
                Ok(None) => return Reply::err(CODE_NOT_FOUND, "not found").into(),
                Err(e) => {
                    return Reply::err_owned(
                        CODE_RDMA_FAILED,
                        format!("shard header read failed: {e}"),
                    )
                    .into()
                }
            };
            let orig_len = match verify_shard_header(&hdr, sreq.k, sreq.m, sreq.shard_idx) {
                Ok(v) => v,
                Err(outcome) => return outcome,
            };
            let data = match self.fs.pool_get_range(
                sreq.pool_id,
                &sreq.chunk_id,
                abs_offset,
                sreq.desc.len as usize,
            ) {
                Ok(Some(v)) => v,
                Ok(None) => return Reply::err(CODE_NOT_FOUND, "not found").into(),
                Err(e) => {
                    return Reply::err_owned(CODE_RDMA_FAILED, format!("shard get failed: {e}"))
                        .into()
                }
            };
            (orig_len, data, version)
        } else if self.lane_count > 1 {
            return Reply::err(
                CODE_FS_ERR,
                "pool ops on in-memory backend require --lanes 1",
            )
            .into();
        } else {
            let version = self.table.version(sreq.pool_id, &sreq.chunk_id);
            let Some(hdr) = self
                .table
                .get_range(sreq.pool_id, &sreq.chunk_id, 0, MZEC_HEADER_LEN)
            else {
                return Reply::err(CODE_NOT_FOUND, "not found").into();
            };
            let orig_len = match verify_shard_header(&hdr, sreq.k, sreq.m, sreq.shard_idx) {
                Ok(v) => v,
                Err(outcome) => return outcome,
            };
            let Some(data) = self.table.get_range(
                sreq.pool_id,
                &sreq.chunk_id,
                abs_offset,
                sreq.desc.len as usize,
            ) else {
                return Reply::err(CODE_NOT_FOUND, "not found").into();
            };
            (orig_len, data, version)
        };
        submit_shard_payload_rdma(
            &self.lane,
            OP_POOL_GET_SHARD_RDMA,
            req.peer_key,
            req.request_id,
            &sreq.desc,
            version,
            orig_len,
            bytes::Bytes::from(data),
        )
    }
}

pub(crate) fn register_data_handlers<B, F, T>(
    server: &mut Session<T>,
    lane: Arc<RdmaLane<B>>,
    fs: Arc<F>,
    table: Arc<PoolChunkTable>,
    fence: Arc<LaneEpochFence>,
    lane_count: usize,
) where
    B: RdmaBackend + Send + 'static,
    F: FsBackend + ?Sized,
    T: Bearer,
{
    server.add_handler(Box::new(RdmaGetHandler {
        lane: Arc::clone(&lane),
        fs: Arc::clone(&fs),
        table: Arc::clone(&table),
        fence: Arc::clone(&fence),
        lane_count,
    }));
    server.add_handler(Box::new(RdmaGetRangeHandler {
        lane: Arc::clone(&lane),
        fs: Arc::clone(&fs),
        table: Arc::clone(&table),
        fence: Arc::clone(&fence),
        lane_count,
    }));
    server.add_handler(Box::new(RdmaGetShardHandler {
        lane,
        fs,
        table,
        fence,
        lane_count,
    }));
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn complete_get_rdma_ticket<B: RdmaBackend + Send + 'static>(
    lane: &RdmaLane<B>,
    opcode: u8,
    peer_key: u64,
    request_id: u64,
    desc: RdmaDesc,
    version: (u64, u32),
    shard_mode: ShardReadMode,
    outcome: TicketOutcome,
) -> HandlerOutcome {
    let data = match outcome {
        TicketOutcome::Get(Ok(Some(bytes))) => bytes,
        TicketOutcome::Get(Ok(None)) => {
            return HandlerOutcome::Reply(Reply::err(CODE_NOT_FOUND, "not found"));
        }
        TicketOutcome::Get(Err(e)) => {
            return HandlerOutcome::Reply(Reply::err_owned(
                CODE_RDMA_FAILED,
                format!("get failed: {e}"),
            ));
        }
        _ => {
            return HandlerOutcome::Reply(Reply::err_owned(
                CODE_RDMA_FAILED,
                "get failed: outcome kind mismatch".to_string(),
            ));
        }
    };
    let (payload, shard_orig_len) = match shard_mode {
        ShardReadMode::Raw => (data, None),
        ShardReadMode::VerifyPrefix {
            expected_k,
            expected_m,
            expected_shard_idx,
            payload_offset,
        } => {
            let orig_len = match verify_shard_header(&data, expected_k, expected_m, expected_shard_idx)
            {
                Ok(v) => v,
                Err(outcome) => return outcome,
            };
            let start = (MZEC_HEADER_LEN as u64)
                .saturating_add(payload_offset)
                .min(data.len() as u64) as usize;
            (data.slice(start..), Some(orig_len))
        }
        ShardReadMode::VerifiedOrigLen(orig_len) => (data, Some(orig_len)),
    };
    if let Some(orig_len) = shard_orig_len {
        return submit_shard_payload_rdma(
            lane,
            opcode,
            peer_key,
            request_id,
            &desc,
            version,
            orig_len,
            payload,
        );
    }
    if payload.len() > desc.len as usize {
        return HandlerOutcome::Reply(Reply::err_owned(
            CODE_BUFFER_TOO_SMALL,
            format!(
                "chunk len {} exceeds remote descriptor len {}",
                payload.len(),
                desc.len
            ),
        ));
    }
    match lane.submit_get_rdma_bytes_versioned(
        opcode,
        desc.qp_id,
        peer_key,
        request_id,
        payload,
        version,
        &desc,
    ) {
        Ok(_) => HandlerOutcome::Pending,
        Err(e) => HandlerOutcome::Reply(Reply::err_owned(
            CODE_RDMA_FAILED,
            format!("submit get rdma failed: {e}"),
        )),
    }
}
