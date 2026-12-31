//! RC queue pair lifecycle, CLOCK eviction, CQ polling, and control handlers.

use std::sync::Arc;

use diskio::FxHashMap;
use laneio::FixedReadPool;
use morze_rdma::wire::{
    RdmaDesc, RdmaEndpointInfo, RdmaTransport, OP_POOL_GET_RANGE_RDMA, OP_POOL_GET_RDMA,
    OP_POOL_GET_SHARD_RDMA, OP_RDMA_CONNECT, OP_RDMA_DISCONNECT,
};
use morze_rdma::{
    CqHandle, MrHandle, MrInfo, MrPool, MrSlot, QpHandle, RdmaBackend, RdmaError, WcStatus,
    WorkCompletion, DEFAULT_MR_ACCESS,
};
use shinkansen::bearer::Bearer;
use shinkansen::client::Session;
use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler};

use crate::cluster_caps::LaneEpochFence;
use crate::pool_table::PoolChunkTable;
use crate::rdma_lane::{
    RdmaCompletion, RdmaLane, RdmaLaneConfig, CODE_RDMA_BAD_REQUEST, CODE_RDMA_FAILED,
};

pub(crate) struct StagedRdmaStream {
    pub(crate) data: bytes::Bytes,
    pub(crate) sent_offset: usize,
    pub(crate) remote_base_addr: u64,
    pub(crate) remote_rkey: u32,
}

pub(crate) struct InflightRdmaOp {
    pub(crate) qp_id: u32,
    pub(crate) opcode: u8,
    pub(crate) peer_key: u64,
    pub(crate) request_id: u64,
    /// Requested transfer length for `RDMA_WRITE` (`OP_POOL_GET_RDMA` /
    /// `OP_POOL_GET_RANGE_RDMA`), since `ibv_wc.byte_len` is undefined for
    /// initiator-side RDMA writes per the IB spec.
    pub(crate) requested_len: u32,
    pub(crate) version: (u64, u32),
    pub(crate) shard_orig_len: Option<u64>,
    pub(crate) staging_slot: Option<MrSlot>,
    /// Keeps zero-copy `FixedReadPool` `Bytes` pinned until the HCA finishes
    /// reading the buffer (dropped on CQE or QP eviction).
    pub(crate) _held_bytes: Option<bytes::Bytes>,
    /// Multi-chunk streaming state for non-`FixedReadPool` GETs larger than one
    /// bounce `staging_slot`.
    pub(crate) staged_stream: Option<StagedRdmaStream>,
}

pub(crate) struct PeerQp {
    pub(crate) handle: QpHandle,
    pub(crate) owner_peer_key: u64,
    pub(crate) _remote: RdmaEndpointInfo,
    pub(crate) last_activity_seq: u64,
    pub(crate) in_flight: usize,
    /// Second-chance reference bit for amortized O(1) CLOCK eviction.
    pub(crate) referenced: bool,
}

pub(crate) struct RdmaLaneState<B: RdmaBackend> {
    pub(crate) backend: B,
    pub(crate) cfg: RdmaLaneConfig,
    /// Kept alive for the lifetime of `read_pool_mr` so the registered backing
    /// memory remains valid until `dereg_mr` runs in `Drop`.
    pub(crate) _read_pool: Arc<FixedReadPool>,
    pub(crate) read_pool_mr: MrHandle,
    pub(crate) staging_pool: MrPool,
    pub(crate) cq: CqHandle,
    pub(crate) qps: FxHashMap<u32, PeerQp>,
    pub(crate) qp_ring: Vec<u32>,
    pub(crate) qp_clock_hand: usize,
    pub(crate) next_qp_id: u32,
    pub(crate) next_wr_id: u64,
    pub(crate) activity_seq: u64,
    pub(crate) inflight: FxHashMap<u64, InflightRdmaOp>,
    pub(crate) fence: Option<Arc<LaneEpochFence>>,
    pub(crate) table: Option<Arc<PoolChunkTable>>,
    pub(crate) lane_count: usize,
    pub(crate) wc_scratch: Vec<WorkCompletion>,
    pub(crate) evict_scratch: Vec<u32>,
    pub(crate) evicted_ops_scratch: Vec<u64>,
    /// Deferred `WrFlushErr` completions produced by `evict_qp` (e.g., on
    /// disconnect or `InvalidState`) and drained on the next CQ poll so no
    /// pending RPC is ever stranded silently.
    pub(crate) evicted_completions: Vec<RdmaCompletion>,
    /// Staging slots and pinned `FixedReadPool` buffers retained when
    /// `destroy_qp` fails, preventing DMA use-after-free into recycled memory.
    pub(crate) quarantined_slots: Vec<MrSlot>,
    pub(crate) quarantined_bytes: Vec<bytes::Bytes>,
    pub(crate) destroy_qp_errors: u64,
    pub(crate) local_gid: [u8; 16],
    pub(crate) local_lid: u16,
}

impl<B: RdmaBackend> RdmaLaneState<B> {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        backend: B,
        cfg: RdmaLaneConfig,
        read_pool: Arc<FixedReadPool>,
        read_pool_mr: MrHandle,
        staging_pool: MrPool,
        cq: CqHandle,
        local_gid: [u8; 16],
        local_lid: u16,
    ) -> Self {
        let cap = cfg.cq_depth.max(1) as usize;
        Self {
            backend,
            cfg,
            _read_pool: read_pool,
            read_pool_mr,
            staging_pool,
            cq,
            qps: FxHashMap::default(),
            qp_ring: Vec::with_capacity(cfg.max_qps.min(64)),
            qp_clock_hand: 0,
            next_qp_id: 1,
            next_wr_id: 1,
            activity_seq: 0,
            inflight: FxHashMap::with_capacity_and_hasher(cap, Default::default()),
            fence: None,
            table: None,
            lane_count: 1,
            wc_scratch: Vec::with_capacity(cap),
            evict_scratch: Vec::with_capacity(8),
            evicted_ops_scratch: Vec::with_capacity(16),
            evicted_completions: Vec::with_capacity(16),
            quarantined_slots: Vec::new(),
            quarantined_bytes: Vec::new(),
            destroy_qp_errors: 0,
            local_gid,
            local_lid,
        }
    }

    pub(crate) fn evict_qp(&mut self, qp_id: u32) {
        self.evict_qp_inner(qp_id, None);
    }

    pub(crate) fn evict_qp_flushing(&mut self, qp_id: u32, out: &mut Vec<RdmaCompletion>) {
        self.evict_qp_inner(qp_id, Some(out));
    }

    fn evict_qp_inner(&mut self, qp_id: u32, mut out: Option<&mut Vec<RdmaCompletion>>) {
        let destroy_ok = match self.qps.remove(&qp_id) {
            Some(peer) => {
                let ok = self.backend.destroy_qp(peer.handle).is_ok();
                if !ok {
                    self.destroy_qp_errors = self.destroy_qp_errors.saturating_add(1);
                }
                if let Some(pos) = self.qp_ring.iter().position(|&id| id == qp_id) {
                    self.qp_ring.swap_remove(pos);
                    if self.qp_clock_hand >= self.qp_ring.len() {
                        self.qp_clock_hand = 0;
                    }
                }
                ok
            }
            None => true,
        };
        self.evicted_ops_scratch.clear();
        for (&wr_id, op) in &self.inflight {
            if op.qp_id == qp_id {
                self.evicted_ops_scratch.push(wr_id);
            }
        }
        for i in 0..self.evicted_ops_scratch.len() {
            let wr_id = self.evicted_ops_scratch[i];
            if let Some(op) = self.inflight.remove(&wr_id) {
                if destroy_ok {
                    if let Some(slot) = op.staging_slot {
                        let _ = self.staging_pool.release(slot);
                    }
                } else {
                    // `destroy_qp` failed: the HCA may still DMA into these
                    // buffers, so quarantine them instead of recycling/dropping.
                    if let Some(slot) = op.staging_slot {
                        self.quarantined_slots.push(slot);
                    }
                    if let Some(held) = op._held_bytes {
                        self.quarantined_bytes.push(held);
                    }
                }
                let flushed = RdmaCompletion {
                    wr_id,
                    qp_id: op.qp_id,
                    opcode: op.opcode,
                    peer_key: op.peer_key,
                    request_id: op.request_id,
                    status: WcStatus::WrFlushErr,
                    byte_len: 0,
                    requested_len: op.requested_len,
                    version: op.version,
                    shard_orig_len: op.shard_orig_len,
                };
                if let Some(out) = out.as_deref_mut() {
                    out.push(flushed);
                } else {
                    self.evicted_completions.push(flushed);
                }
            }
        }
    }
}

impl<B: RdmaBackend> Drop for RdmaLaneState<B> {
    fn drop(&mut self) {
        let qp_handles: Vec<QpHandle> = self.qps.drain().map(|(_, p)| p.handle).collect();
        self.qp_ring.clear();
        self.qp_clock_hand = 0;
        for qp in qp_handles {
            let _ = self.backend.destroy_qp(qp);
        }
        self.inflight.clear();
        let _ = self.staging_pool.deregister(&mut self.backend);
        let _ = self.backend.dereg_mr(self.read_pool_mr);
        let _ = self.backend.destroy_cq(self.cq);
    }
}

impl<B: RdmaBackend> RdmaLane<B> {
    /// Handle `OP_RDMA_CONNECT`: allocate an RC QP, transition it
    /// `RESET -> INIT -> RTR -> RTS` against `peer_info`, bind it to
    /// `peer_key`, and return the lane-local `(qp_id, local_endpoint_info)`.
    pub fn handle_connect(
        &self,
        peer_key: u64,
        peer_info: &RdmaEndpointInfo,
    ) -> Result<(u32, RdmaEndpointInfo), RdmaError> {
        let s = self.state_mut();
        let max_qps = s.cfg.max_qps;
        if max_qps == 0 {
            return Err(RdmaError::InvalidArgument(
                "max_qps must be at least 1".into(),
            ));
        }
        if s.qps.len() >= max_qps {
            let len = s.qp_ring.len();
            let mut evict_id = None;
            for _ in 0..len.saturating_mul(2) {
                if s.qp_clock_hand >= len {
                    s.qp_clock_hand = 0;
                }
                let qp_id = s.qp_ring[s.qp_clock_hand];
                let evict = match s.qps.get_mut(&qp_id) {
                    None => true,
                    Some(p) if p.in_flight > 0 => false,
                    Some(p) if p.referenced => {
                        p.referenced = false;
                        false
                    }
                    Some(_) => true,
                };
                if evict {
                    evict_id = Some(qp_id);
                    break;
                }
                s.qp_clock_hand += 1;
                if s.qp_clock_hand >= len {
                    s.qp_clock_hand = 0;
                }
            }
            match evict_id {
                Some(qp_id) => s.evict_qp(qp_id),
                None => {
                    return Err(RdmaError::InvalidArgument(format!(
                        "qp table full (max {max_qps}) with all QPs active"
                    )));
                }
            }
        }
        let clamped_cfg = s.backend.capabilities().clamp_qp_config(&s.cfg.qp_cfg);
        let qp = s.backend.create_qp(s.cq, s.cq, &clamped_cfg)?;

        let max_rd_atomic = s.backend.capabilities().max_rd_atomic.max(1);
        let transition = (|| -> Result<(), RdmaError> {
            s.backend
                .modify_qp_init(qp, s.cfg.port, s.cfg.pkey_index, DEFAULT_MR_ACCESS)?;
            s.backend
                .modify_qp_rtr(qp, s.cfg.port, peer_info, s.cfg.gid_index)?;
            s.backend.modify_qp_rts(qp, 0, 14, 7, 7, max_rd_atomic)?;
            Ok(())
        })();

        if let Err(err) = transition {
            let _ = s.backend.destroy_qp(qp);
            return Err(err);
        }

        let qp_id = s.next_qp_id;
        s.next_qp_id = s.next_qp_id.wrapping_add(1).max(1);
        s.activity_seq = s.activity_seq.wrapping_add(1);
        let last_activity_seq = s.activity_seq;
        s.qps.insert(
            qp_id,
            PeerQp {
                handle: qp,
                owner_peer_key: peer_key,
                _remote: *peer_info,
                last_activity_seq,
                in_flight: 0,
                referenced: false,
            },
        );
        s.qp_ring.push(qp_id);

        let local_info = RdmaEndpointInfo {
            qpn: qp.qpn,
            psn: 0,
            gid: s.local_gid,
            lid: s.local_lid,
            mtu: s.backend.capabilities().active_mtu,
            gid_index: s.cfg.gid_index,
            transport: s.cfg.transport,
        };
        Ok((qp_id, local_info))
    }

    /// Handle `OP_RDMA_DISCONNECT`: verify `peer_key` owns `qp_id`, destroy the
    /// QP, and release any staging slots held by inflight operations on that QP.
    pub fn handle_disconnect(&self, peer_key: u64, qp_id: u32) -> Result<(), RdmaError> {
        let s = self.state_mut();
        if let Some(peer) = s.qps.get(&qp_id) {
            if peer.owner_peer_key != peer_key {
                return Err(RdmaError::InvalidArgument(
                    "qp_id does not belong to peer".into(),
                ));
            }
        }
        s.evict_qp(qp_id);
        Ok(())
    }

    /// Evict all RC QPs owned by `peer_key`, releasing staging slots and
    /// clearing pending PUT metadata (queueing `WrFlushErr` completions for
    /// any in-flight operations). Returns the number of QPs evicted.
    pub fn evict_peer_qps(&self, peer_key: u64) -> usize {
        let s = self.state_mut();
        s.evict_scratch.clear();
        for (&qp_id, peer) in &s.qps {
            if peer.owner_peer_key == peer_key {
                s.evict_scratch.push(qp_id);
            }
        }
        let count = s.evict_scratch.len();
        for i in 0..count {
            let qp_id = s.evict_scratch[i];
            s.evict_qp(qp_id);
        }
        count
    }

    /// Poll up to `max_entries` work completions into `out`, reusing both the
    /// lane's internal CQ scratch buffer and `out`'s existing capacity.
    ///
    /// On fatal completion errors (including `WrFlushErr`, `RemInvReqErr`, and
    /// `RemAccessErr`), releases the staging slot automatically and evicts the
    /// faulted QP along with any remaining inflight ops on it.
    pub fn poll_completions_into(
        &self,
        out: &mut Vec<RdmaCompletion>,
        max_entries: usize,
    ) -> Result<usize, RdmaError> {
        let s = self.state_mut();
        let before = out.len();
        if !s.evicted_completions.is_empty() && max_entries > 0 {
            let take = s.evicted_completions.len().min(max_entries);
            out.extend(s.evicted_completions.drain(..take));
        }
        let remaining = max_entries.saturating_sub(out.len() - before);
        if remaining == 0 {
            return Ok(out.len() - before);
        }
        s.wc_scratch.clear();
        s.evict_scratch.clear();
        let polled = s.backend.poll_cq_into(s.cq, &mut s.wc_scratch, remaining)?;

        for i in 0..polled {
            let wc = s.wc_scratch[i];
            let Some(mut op) = s.inflight.remove(&wc.wr_id) else {
                continue;
            };
            if let Some(peer) = s.qps.get_mut(&op.qp_id) {
                peer.in_flight = peer.in_flight.saturating_sub(1);
                s.activity_seq = s.activity_seq.wrapping_add(1);
                peer.last_activity_seq = s.activity_seq;
                peer.referenced = true;
            }
            let is_ok = wc.status == WcStatus::Success;
            if is_ok {
                if let Some(mut stream) = op.staged_stream.take() {
                    if stream.sent_offset < stream.data.len() {
                        if let Some(slot) = op.staging_slot.take() {
                            let next_len =
                                (stream.data.len() - stream.sent_offset).min(slot.len());
                            let next_remote_addr =
                                stream.remote_base_addr.checked_add(stream.sent_offset as u64);
                            let qp_handle = s.qps.get(&op.qp_id).map(|p| p.handle);
                            match (next_remote_addr, qp_handle) {
                                (Some(remote_addr), Some(qp_handle)) => {
                                    let end = stream.sent_offset + next_len;
                                    s.staging_pool.slot_slice_mut(&slot)[..next_len]
                                        .copy_from_slice(&stream.data[stream.sent_offset..end]);
                                    let new_wr_id = next_wr_id(s);
                                    let next_desc = RdmaDesc {
                                        remote_addr,
                                        rkey: stream.remote_rkey,
                                        len: next_len as u32,
                                        qp_id: op.qp_id,
                                    };
                                    match s.backend.post_rdma_write(
                                        qp_handle,
                                        new_wr_id,
                                        &slot.info,
                                        0,
                                        next_len,
                                        &next_desc,
                                        true,
                                    ) {
                                        Ok(()) => {
                                            stream.sent_offset = end;
                                            if let Some(peer) = s.qps.get_mut(&op.qp_id) {
                                                peer.in_flight = peer.in_flight.saturating_add(1);
                                            }
                                            op.staging_slot = Some(slot);
                                            op.staged_stream = Some(stream);
                                            s.inflight.insert(new_wr_id, op);
                                            continue;
                                        }
                                        Err(err) => {
                                            let _ = s.staging_pool.release(slot);
                                            if matches!(err, RdmaError::InvalidState { .. })
                                                && !s.evict_scratch.contains(&op.qp_id)
                                            {
                                                s.evict_scratch.push(op.qp_id);
                                            }
                                            out.push(RdmaCompletion {
                                                wr_id: wc.wr_id,
                                                qp_id: op.qp_id,
                                                opcode: op.opcode,
                                                peer_key: op.peer_key,
                                                request_id: op.request_id,
                                                status: WcStatus::LocQpOpErr,
                                                byte_len: 0,
                                                requested_len: op.requested_len,
                                                version: op.version,
                                                shard_orig_len: op.shard_orig_len,
                                            });
                                            continue;
                                        }
                                    }
                                }
                                _ => {
                                    let _ = s.staging_pool.release(slot);
                                    out.push(RdmaCompletion {
                                        wr_id: wc.wr_id,
                                        qp_id: op.qp_id,
                                        opcode: op.opcode,
                                        peer_key: op.peer_key,
                                        request_id: op.request_id,
                                        status: WcStatus::LocQpOpErr,
                                        byte_len: 0,
                                        requested_len: op.requested_len,
                                        version: op.version,
                                        shard_orig_len: op.shard_orig_len,
                                    });
                                    continue;
                                }
                            }
                        }
                    }
                }
            }
            if let Some(slot) = op.staging_slot {
                let _ = s.staging_pool.release(slot);
            }
            if !is_ok && is_fatal_wc_status(wc.status) && !s.evict_scratch.contains(&op.qp_id) {
                s.evict_scratch.push(op.qp_id);
            }
            out.push(RdmaCompletion {
                wr_id: wc.wr_id,
                qp_id: op.qp_id,
                opcode: op.opcode,
                peer_key: op.peer_key,
                request_id: op.request_id,
                status: wc.status,
                // Never trust `ibv_wc.byte_len` for initiator-side RDMA_WRITE.
                byte_len: op.requested_len,
                requested_len: op.requested_len,
                version: op.version,
                shard_orig_len: op.shard_orig_len,
            });
        }

        for i in 0..s.evict_scratch.len() {
            let qp_id = s.evict_scratch[i];
            s.evict_qp_flushing(qp_id, out);
        }

        Ok(out.len() - before)
    }

    pub fn rdma_caps(&self, device_name: &str) -> morze_cnode_proto::RdmaCaps {
        let s = self.state_ref();
        let caps = s.backend.capabilities();
        let transport = match s.cfg.transport {
            RdmaTransport::RoceV2 => morze_cnode_proto::RdmaTransport::RoceV2,
            RdmaTransport::InfiniBand => morze_cnode_proto::RdmaTransport::InfiniBand,
        };
        morze_cnode_proto::RdmaCaps {
            transport,
            gid: s.local_gid,
            lid: s.local_lid,
            mtu: caps.active_mtu,
            max_mr_bytes: caps.max_mr_size,
            device_name: device_name.to_string(),
        }
    }

    pub fn read_pool_mr(&self) -> MrInfo {
        self.state_ref().read_pool_mr.info
    }

    pub fn active_qp_count(&self) -> usize {
        self.state_ref().qps.len()
    }

    pub fn has_qp(&self, qp_id: u32) -> bool {
        self.state_ref().qps.contains_key(&qp_id)
    }

    pub fn inflight_count(&self) -> usize {
        let s = self.state_ref();
        s.inflight.len().saturating_add(s.evicted_completions.len())
    }

    pub fn staging_available(&self) -> usize {
        self.state_ref().staging_pool.available()
    }

    pub fn quarantined_buffer_count(&self) -> usize {
        let s = self.state_ref();
        s.quarantined_slots
            .len()
            .saturating_add(s.quarantined_bytes.len())
    }

    pub fn destroy_qp_error_count(&self) -> u64 {
        self.state_ref().destroy_qp_errors
    }

    #[allow(clippy::mut_from_ref)]
    pub fn with_backend_mut<R>(&self, f: impl FnOnce(&mut B) -> R) -> R {
        f(&mut self.state_mut().backend)
    }
}

#[inline]
pub(crate) fn is_fatal_wc_status(status: WcStatus) -> bool {
    matches!(
        status,
        WcStatus::RemInvReqErr
            | WcStatus::RemAccessErr
            | WcStatus::RetryExcErr
            | WcStatus::RnrRetryExcErr
            | WcStatus::LocQpOpErr
            | WcStatus::LocProtErr
            | WcStatus::RemOpErr
            | WcStatus::BadRespErr
            | WcStatus::WrFlushErr
    )
}

pub(crate) struct RdmaConnectHandler<B: RdmaBackend + Send + 'static> {
    pub(crate) lane: Arc<RdmaLane<B>>,
}

impl<B: RdmaBackend + Send + 'static> RpcHandler for RdmaConnectHandler<B> {
    fn name(&self) -> &'static str {
        "rdma_connect"
    }
    fn tag(&self) -> u8 {
        OP_RDMA_CONNECT
    }
    fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
        if req.payload.len() != RdmaEndpointInfo::ENCODED_LEN {
            return Reply::err(
                CODE_RDMA_BAD_REQUEST,
                "connect payload must be exactly 32 bytes",
            )
            .into();
        }
        let peer_info = match RdmaEndpointInfo::decode(req.payload) {
            Ok(info) => info,
            Err(e) => {
                return Reply::err_owned(CODE_RDMA_BAD_REQUEST, format!("bad connect info: {e}"))
                    .into();
            }
        };
        match self.lane.handle_connect(req.peer_key, &peer_info) {
            Ok((qp_id, local_info)) => {
                let mut reply = Vec::with_capacity(4 + RdmaEndpointInfo::ENCODED_LEN);
                reply.extend_from_slice(&qp_id.to_le_bytes());
                reply.extend_from_slice(&local_info.to_bytes());
                Reply::ok(reply).into()
            }
            Err(e) => Reply::err_owned(CODE_RDMA_FAILED, format!("rdma connect failed: {e}")).into(),
        }
    }
}

pub(crate) struct RdmaDisconnectHandler<B: RdmaBackend + Send + 'static> {
    pub(crate) lane: Arc<RdmaLane<B>>,
}

impl<B: RdmaBackend + Send + 'static> RpcHandler for RdmaDisconnectHandler<B> {
    fn name(&self) -> &'static str {
        "rdma_disconnect"
    }
    fn tag(&self) -> u8 {
        OP_RDMA_DISCONNECT
    }
    fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
        if req.payload.len() != 4 {
            return Reply::err(
                CODE_RDMA_BAD_REQUEST,
                "disconnect payload must be exactly 4 bytes",
            )
            .into();
        }
        let Some(qp_id) = crate::wire_decode::read_u32_le(req.payload, 0) else {
            return Reply::err(
                CODE_RDMA_BAD_REQUEST,
                "disconnect payload must be exactly 4 bytes",
            )
            .into();
        };
        match self.lane.handle_disconnect(req.peer_key, qp_id) {
            Ok(()) => Reply::ok_bytes(bytes::Bytes::from_static(b"ok")).into(),
            Err(e) => {
                Reply::err_owned(CODE_RDMA_FAILED, format!("rdma disconnect failed: {e}")).into()
            }
        }
    }
}

pub(crate) fn register_control_handlers<B, T>(server: &mut Session<T>, lane: Arc<RdmaLane<B>>)
where
    B: RdmaBackend + Send + 'static,
    T: Bearer,
{
    server.add_handler(Box::new(RdmaConnectHandler {
        lane: Arc::clone(&lane),
    }));
    server.add_handler(Box::new(RdmaDisconnectHandler { lane }));
}

pub(crate) fn validate_get_args(
    opcode: u8,
    len: usize,
    remote: &morze_rdma::wire::RdmaDesc,
) -> Result<(), RdmaError> {
    if opcode != OP_POOL_GET_RDMA
        && opcode != OP_POOL_GET_RANGE_RDMA
        && opcode != OP_POOL_GET_SHARD_RDMA
    {
        return Err(RdmaError::InvalidArgument(format!(
            "invalid GET RDMA opcode: 0x{opcode:02x}"
        )));
    }
    if len > remote.len as usize {
        return Err(RdmaError::InvalidArgument(format!(
            "buffer too small: GET len {len} exceeds remote descriptor len {}",
            remote.len
        )));
    }
    Ok(())
}

pub(crate) fn lookup_owned_qp<B: RdmaBackend>(
    s: &RdmaLaneState<B>,
    qp_id: u32,
    peer_key: u64,
) -> Result<QpHandle, RdmaError> {
    let peer = s
        .qps
        .get(&qp_id)
        .ok_or_else(|| RdmaError::InvalidArgument(format!("unknown qp_id {qp_id}")))?;
    if peer.owner_peer_key != peer_key {
        return Err(RdmaError::InvalidArgument(
            "qp_id does not belong to peer".into(),
        ));
    }
    Ok(peer.handle)
}

#[inline]
pub(crate) fn next_wr_id<B: RdmaBackend>(s: &mut RdmaLaneState<B>) -> u64 {
    let wr_id = s.next_wr_id;
    s.next_wr_id = s.next_wr_id.wrapping_add(1).max(1);
    wr_id
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn record_inflight<B: RdmaBackend>(
    s: &mut RdmaLaneState<B>,
    wr_id: u64,
    qp_id: u32,
    opcode: u8,
    peer_key: u64,
    request_id: u64,
    requested_len: u32,
    version: (u64, u32),
    shard_orig_len: Option<u64>,
    staging_slot: Option<MrSlot>,
    held_bytes: Option<bytes::Bytes>,
    staged_stream: Option<StagedRdmaStream>,
) {
    s.activity_seq = s.activity_seq.wrapping_add(1);
    if let Some(peer) = s.qps.get_mut(&qp_id) {
        peer.in_flight = peer.in_flight.saturating_add(1);
        peer.last_activity_seq = s.activity_seq;
        peer.referenced = true;
    }
    s.inflight.insert(
        wr_id,
        InflightRdmaOp {
            qp_id,
            opcode,
            peer_key,
            request_id,
            requested_len,
            version,
            shard_orig_len,
            staging_slot,
            _held_bytes: held_bytes,
            staged_stream,
        },
    );
}
