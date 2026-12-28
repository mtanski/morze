//! Opt-in lane-owned RDMA data plane (`--features rdma`).
//!
//! Each lane reactor thread owns one `RdmaLane<B>` wrapping its mutable state
//! in `UnsafeCell` with zero locks or cross-thread atomics on the per-lane hot
//! path (mirroring `ExtentFs`).
//!
//! At startup the lane registers:
//! - the backing region of a `laneio::FixedReadPool` once as an `ibv_mr`
//!   (for zero-copy `RDMA_WRITE` GET/GET_RANGE responses), and
//! - a lane-private `MrPool` staging MR (for `RDMA_READ` PUT/APPEND payloads).

use std::cell::UnsafeCell;
use std::net::IpAddr;
use std::os::unix::io::RawFd;
use std::path::Path;
use std::sync::Arc;

use diskio::FxHashMap;

use laneio::FixedReadPool;
use morze_rdma::verbs::VerbsBackend;
use morze_rdma::wire::{
    RdmaDesc, RdmaEndpointInfo, RdmaTransport, OP_POOL_APPEND_RDMA, OP_POOL_GET_RANGE_RDMA,
    OP_POOL_GET_RDMA, OP_POOL_PUT_RDMA, OP_RDMA_CONNECT, OP_RDMA_DISCONNECT,
};
use morze_rdma::{
    discover_gid_index, discover_gid_index_in, CqHandle, MrHandle, MrInfo, MrPool, MrSlot,
    QpHandle, QpInitConfig, RdmaBackend, RdmaError, WcStatus, WorkCompletion, DEFAULT_MR_ACCESS,
    MR_ACCESS_LOCAL_ONLY,
};
use shinkansen::bearer::Bearer;
use shinkansen::client::Session;
use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler, CODE_NOT_FOUND};

use crate::cluster_caps::{self, LaneEpochFence};
use crate::{FsBackend, PendingReply, Submit, TicketOutcome, CODE_BAD_REQUEST};

/// Serialized length of `OP_POOL_GET_RDMA` / `OP_POOL_PUT_RDMA` request payloads.
const RDMA_KEY_DESC_LEN: usize = 4 + 16 + RdmaDesc::ENCODED_LEN;
/// Serialized length of `OP_POOL_GET_RANGE_RDMA` / `OP_POOL_APPEND_RDMA` request payloads.
const RDMA_OFFSET_DESC_LEN: usize = 4 + 16 + 8 + RdmaDesc::ENCODED_LEN;
/// Wire error code for malformed RDMA control/data requests.
const CODE_RDMA_BAD_REQUEST: u16 = CODE_BAD_REQUEST;
/// Wire error code for RDMA backend/transfer failures.
const CODE_RDMA_FAILED: u16 = 0x0002;

/// Default completion queue depth per lane.
pub const DEFAULT_CQ_DEPTH: u32 = 256;
/// Default staging MR slot size (256 KiB) for RDMA staging transfers.
pub const DEFAULT_STAGING_SLOT_SIZE: usize = 256 * 1024;
/// Default number of staging MR slots per lane.
pub const DEFAULT_STAGING_SLOT_COUNT: usize = 32;
/// Maximum number of active RC QPs allowed per lane.
pub const MAX_QPS_PER_LANE: usize = 512;

/// Configuration for initializing one lane's `RdmaLane`.
#[derive(Debug, Clone, Copy)]
pub struct RdmaLaneConfig {
    pub port: u8,
    pub gid_index: u8,
    pub pkey_index: u16,
    pub cq_depth: u32,
    pub use_comp_channel: bool,
    pub staging_slot_size: usize,
    pub staging_slot_count: usize,
    pub max_qps: usize,
    pub transport: RdmaTransport,
    pub qp_cfg: QpInitConfig,
}

impl Default for RdmaLaneConfig {
    fn default() -> Self {
        Self {
            port: 1,
            gid_index: 0,
            pkey_index: 0,
            cq_depth: DEFAULT_CQ_DEPTH,
            use_comp_channel: true,
            staging_slot_size: DEFAULT_STAGING_SLOT_SIZE,
            staging_slot_count: DEFAULT_STAGING_SLOT_COUNT,
            max_qps: MAX_QPS_PER_LANE,
            transport: RdmaTransport::RoceV2,
            qp_cfg: QpInitConfig::default(),
        }
    }
}

/// Completed RDMA data-plane operation returned by `poll_completions_into`.
#[derive(Debug, PartialEq, Eq)]
pub struct RdmaCompletion {
    pub wr_id: u64,
    pub qp_id: u32,
    pub opcode: u8,
    pub peer_key: u64,
    pub request_id: u64,
    pub status: WcStatus,
    pub byte_len: u32,
    pub requested_len: u32,
    /// For successful `OP_POOL_PUT_RDMA` / `OP_POOL_APPEND_RDMA`, the staging
    /// slot holding the transferred bytes. The caller reads via `staging_slice`
    /// and returns it with `release_staging`. Always `None` on error (the lane
    /// releases the slot automatically).
    pub staging_slot: Option<MrSlot>,
}

struct InflightRdmaOp {
    qp_id: u32,
    opcode: u8,
    peer_key: u64,
    request_id: u64,
    /// Requested transfer length for `RDMA_WRITE` (`OP_POOL_GET_RDMA` /
    /// `OP_POOL_GET_RANGE_RDMA`), since `ibv_wc.byte_len` is undefined for
    /// initiator-side RDMA writes per the IB spec.
    requested_len: u32,
    staging_slot: Option<MrSlot>,
    /// Keeps zero-copy `FixedReadPool` `Bytes` pinned until the HCA finishes
    /// reading the buffer (dropped on CQE or QP eviction).
    _held_bytes: Option<bytes::Bytes>,
}

struct PendingRdmaPut {
    pool_id: u32,
    chunk_id: [u8; 16],
    offset: u64,
    is_append: bool,
    epoch: u64,
}

struct PeerQp {
    handle: QpHandle,
    owner_peer_key: u64,
    _remote: RdmaEndpointInfo,
    last_activity_seq: u64,
    in_flight: usize,
    /// Second-chance reference bit for amortized O(1) CLOCK eviction.
    referenced: bool,
}

struct RdmaLaneState<B: RdmaBackend> {
    backend: B,
    cfg: RdmaLaneConfig,
    /// Kept alive for the lifetime of `read_pool_mr` so the registered backing
    /// memory remains valid until `dereg_mr` runs in `Drop`.
    _read_pool: Arc<FixedReadPool>,
    read_pool_mr: MrHandle,
    staging_pool: MrPool,
    cq: CqHandle,
    qps: FxHashMap<u32, PeerQp>,
    qp_ring: Vec<u32>,
    qp_clock_hand: usize,
    next_qp_id: u32,
    next_wr_id: u64,
    activity_seq: u64,
    inflight: FxHashMap<u64, InflightRdmaOp>,
    pending_puts: FxHashMap<u64, PendingRdmaPut>,
    fence: Option<Arc<LaneEpochFence>>,
    wc_scratch: Vec<WorkCompletion>,
    evict_scratch: Vec<u32>,
    evicted_ops_scratch: Vec<u64>,
    local_gid: [u8; 16],
    local_lid: u16,
}

impl<B: RdmaBackend> RdmaLaneState<B> {
    fn evict_qp(&mut self, qp_id: u32) {
        self.evict_qp_inner(qp_id, None);
    }

    fn evict_qp_flushing(&mut self, qp_id: u32, out: &mut Vec<RdmaCompletion>) {
        self.evict_qp_inner(qp_id, Some(out));
    }

    fn evict_qp_inner(&mut self, qp_id: u32, mut out: Option<&mut Vec<RdmaCompletion>>) {
        if let Some(peer) = self.qps.remove(&qp_id) {
            let _ = self.backend.destroy_qp(peer.handle);
            if let Some(pos) = self.qp_ring.iter().position(|&id| id == qp_id) {
                self.qp_ring.swap_remove(pos);
                if self.qp_clock_hand >= self.qp_ring.len() {
                    self.qp_clock_hand = 0;
                }
            }
        }
        self.evicted_ops_scratch.clear();
        for (&wr_id, op) in &self.inflight {
            if op.qp_id == qp_id {
                self.evicted_ops_scratch.push(wr_id);
            }
        }
        for i in 0..self.evicted_ops_scratch.len() {
            let wr_id = self.evicted_ops_scratch[i];
            self.pending_puts.remove(&wr_id);
            if let Some(op) = self.inflight.remove(&wr_id) {
                if let Some(slot) = op.staging_slot {
                    let _ = self.staging_pool.release(slot);
                }
                if let Some(out) = out.as_deref_mut() {
                    out.push(RdmaCompletion {
                        wr_id,
                        qp_id: op.qp_id,
                        opcode: op.opcode,
                        peer_key: op.peer_key,
                        request_id: op.request_id,
                        status: WcStatus::WrFlushErr,
                        byte_len: 0,
                        requested_len: op.requested_len,
                        staging_slot: None,
                    });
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
        self.pending_puts.clear();
        let _ = self.staging_pool.deregister(&mut self.backend);
        let _ = self.backend.dereg_mr(self.read_pool_mr);
        let _ = self.backend.destroy_cq(self.cq);
    }
}

/// Lane-owned RDMA data plane state.
///
/// Accessed exclusively from the single owning lane reactor thread, mirroring
/// `ExtentFs` (`UnsafeCell` + `unsafe impl Sync`, zero locks/atomics on the
/// hot path).
pub struct RdmaLane<B: RdmaBackend> {
    state: UnsafeCell<RdmaLaneState<B>>,
}

// SAFETY: one `RdmaLane` per lane thread, accessed solely from that thread.
// `Sync` satisfies the `Arc` ownership shape shared with RPC handlers.
unsafe impl<B: RdmaBackend + Send> Sync for RdmaLane<B> {}

impl<B: RdmaBackend> RdmaLane<B> {
    /// Create a lane RDMA data plane by registering `read_pool.backing_region()`
    /// once as an `ibv_mr` and allocating a lane-private staging `MrPool`.
    pub fn new(
        mut backend: B,
        read_pool: Arc<FixedReadPool>,
        cfg: RdmaLaneConfig,
    ) -> Result<Self, RdmaError> {
        let local_gid = backend.query_gid(cfg.port, cfg.gid_index)?;
        let local_lid = backend.query_port_lid(cfg.port)?;

        let (base_ptr, region_len) = read_pool.backing_region();
        // Server initiates all one-sided RDMA ops locally; grant only
        // local write on server-owned MRs (no remote rkey exposure).
        // SAFETY: `read_pool` is stored inside `RdmaLaneState` and kept alive
        // until after `dereg_mr` completes in `Drop`.
        let read_pool_mr = unsafe {
            backend.reg_mr(base_ptr as *mut u8, region_len, MR_ACCESS_LOCAL_ONLY)?
        };

        let mut staging_pool = match MrPool::new(
            &mut backend,
            cfg.staging_slot_size,
            cfg.staging_slot_count,
            MR_ACCESS_LOCAL_ONLY,
        ) {
            Ok(pool) => pool,
            Err(err) => {
                let _ = backend.dereg_mr(read_pool_mr);
                return Err(err);
            }
        };

        let cq = match backend.create_cq(cfg.cq_depth, cfg.use_comp_channel) {
            Ok(cq) => cq,
            Err(err) => {
                let _ = staging_pool.deregister(&mut backend);
                let _ = backend.dereg_mr(read_pool_mr);
                return Err(err);
            }
        };

        let cap = cfg.cq_depth.max(1) as usize;
        Ok(Self {
            state: UnsafeCell::new(RdmaLaneState {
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
                pending_puts: FxHashMap::with_capacity_and_hasher(cap, Default::default()),
                fence: None,
                wc_scratch: Vec::with_capacity(cap),
                evict_scratch: Vec::with_capacity(8),
                evicted_ops_scratch: Vec::with_capacity(16),
                local_gid,
                local_lid,
            }),
        })
    }

    #[inline]
    #[allow(clippy::mut_from_ref)]
    fn state_mut(&self) -> &mut RdmaLaneState<B> {
        // SAFETY: accessed solely by the owning lane thread.
        unsafe { &mut *self.state.get() }
    }

    #[inline]
    fn state_ref(&self) -> &RdmaLaneState<B> {
        // SAFETY: accessed solely by the owning lane thread.
        unsafe { &*self.state.get() }
    }

    /// Handle `OP_RDMA_CONNECT` (`0x1C`): allocate an RC QP, transition it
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
            // CLOCK (second-chance) eviction: sweep at most 2 passes from
            // `qp_clock_hand`, skipping active QPs (`in_flight > 0`), clearing
            // `referenced` on idle hot QPs, and evicting the first idle QP
            // with `referenced == false`.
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
            s.backend
                .modify_qp_rts(qp, 0, 14, 7, 7, max_rd_atomic)?;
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

    /// Handle `OP_RDMA_DISCONNECT` (`0x1D`): verify `peer_key` owns `qp_id`,
    /// destroy the QP, and release any staging slots held by inflight
    /// operations on that QP.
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

    /// Submit `OP_POOL_GET_RDMA` (`0x1F`) or `OP_POOL_GET_RANGE_RDMA` (`0x20`)
    /// as a one-sided `RDMA_WRITE` from the registered `FixedReadPool` MR slot
    /// at `local_offset` to the client's `(remote_addr, rkey, len)`.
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
        if opcode != OP_POOL_GET_RDMA && opcode != OP_POOL_GET_RANGE_RDMA {
            return Err(RdmaError::InvalidArgument(format!(
                "invalid GET RDMA opcode: 0x{opcode:02x}"
            )));
        }
        if len > remote.len as usize {
            return Err(RdmaError::InvalidArgument(format!(
                "GET len {len} exceeds remote descriptor len {}",
                remote.len
            )));
        }
        let s = self.state_mut();
        let peer = s
            .qps
            .get(&qp_id)
            .ok_or_else(|| RdmaError::InvalidArgument(format!("unknown qp_id {qp_id}")))?;
        if peer.owner_peer_key != peer_key {
            return Err(RdmaError::InvalidArgument(
                "qp_id does not belong to peer".into(),
            ));
        }
        let qp_handle = peer.handle;
        let wr_id = s.next_wr_id;
        s.next_wr_id = s.next_wr_id.wrapping_add(1).max(1);
        let local_info = s.read_pool_mr.info;

        match s
            .backend
            .post_rdma_write(qp_handle, wr_id, &local_info, local_offset, len, remote, true)
        {
            Ok(()) => {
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
                        requested_len: len as u32,
                        staging_slot: None,
                        _held_bytes: None,
                    },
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

    /// Submit `OP_POOL_GET_RDMA` (`0x1F`) or `OP_POOL_GET_RANGE_RDMA` (`0x20`)
    /// from an owned `bytes::Bytes` buffer.
    ///
    /// If `[data.as_ptr(), data.as_ptr() + data.len())` lies within the lane's
    /// registered `FixedReadPool` backing region, posts a true zero-copy
    /// `RDMA_WRITE` directly from `read_pool_mr` and pins `data` inside the
    /// inflight entry until the CQE arrives (or the QP is evicted), consuming
    /// zero staging slots and zero copies. Otherwise falls back cleanly to
    /// `submit_get_rdma_staged`.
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
        if opcode != OP_POOL_GET_RDMA && opcode != OP_POOL_GET_RANGE_RDMA {
            return Err(RdmaError::InvalidArgument(format!(
                "invalid GET RDMA opcode: 0x{opcode:02x}"
            )));
        }
        let len = data.len();
        if len > remote.len as usize {
            return Err(RdmaError::InvalidArgument(format!(
                "GET len {len} exceeds remote descriptor len {}",
                remote.len
            )));
        }
        let s = self.state_mut();
        let peer = s
            .qps
            .get(&qp_id)
            .ok_or_else(|| RdmaError::InvalidArgument(format!("unknown qp_id {qp_id}")))?;
        if peer.owner_peer_key != peer_key {
            return Err(RdmaError::InvalidArgument(
                "qp_id does not belong to peer".into(),
            ));
        }
        let (base, region_len) = s._read_pool.backing_region();
        let local_offset = (data.as_ptr() as usize)
            .checked_sub(base as usize)
            .filter(|off| off.checked_add(len).is_some_and(|end| end <= region_len));
        if let Some(local_offset) = local_offset {
            let qp_handle = peer.handle;
            let wr_id = s.next_wr_id;
            s.next_wr_id = s.next_wr_id.wrapping_add(1).max(1);
            let local_info = s.read_pool_mr.info;
            match s
                .backend
                .post_rdma_write(qp_handle, wr_id, &local_info, local_offset, len, remote, true)
            {
                Ok(()) => {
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
                            requested_len: len as u32,
                            staging_slot: None,
                            _held_bytes: Some(data),
                        },
                    );
                    return Ok(wr_id);
                }
                Err(err) => {
                    if matches!(err, RdmaError::InvalidState { .. }) {
                        s.evict_qp(qp_id);
                    }
                    return Err(err);
                }
            }
        }
        self.submit_get_rdma_staged(opcode, qp_id, peer_key, request_id, &data, remote)
    }

    /// Submit `OP_POOL_GET_RDMA` (`0x1F`) or `OP_POOL_GET_RANGE_RDMA` (`0x20`)
    /// by leasing a dedicated slot from the lane-private `staging_pool`,
    /// copying `data` into it, and posting a one-sided `RDMA_WRITE`.
    ///
    /// The leased slot is held in `inflight` until the CQE completes (or the
    /// QP is evicted), so concurrent GET ops never share or overwrite an MR
    /// offset. On completion, `poll_completions_into` releases the slot back
    /// to `staging_pool` automatically.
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
        if opcode != OP_POOL_GET_RDMA && opcode != OP_POOL_GET_RANGE_RDMA {
            return Err(RdmaError::InvalidArgument(format!(
                "invalid GET RDMA opcode: 0x{opcode:02x}"
            )));
        }
        let len = data.len();
        if len > remote.len as usize {
            return Err(RdmaError::InvalidArgument(format!(
                "GET len {len} exceeds remote descriptor len {}",
                remote.len
            )));
        }
        let s = self.state_mut();
        let peer = s
            .qps
            .get(&qp_id)
            .ok_or_else(|| RdmaError::InvalidArgument(format!("unknown qp_id {qp_id}")))?;
        if peer.owner_peer_key != peer_key {
            return Err(RdmaError::InvalidArgument(
                "qp_id does not belong to peer".into(),
            ));
        }
        let qp_handle = peer.handle;
        if len > s.staging_pool.slot_size() {
            return Err(RdmaError::InvalidArgument(format!(
                "GET len {len} exceeds staging slot size {}",
                s.staging_pool.slot_size()
            )));
        }
        let slot = s.staging_pool.lease()?;
        s.staging_pool.slot_slice_mut(&slot)[..len].copy_from_slice(data);
        let wr_id = s.next_wr_id;
        s.next_wr_id = s.next_wr_id.wrapping_add(1).max(1);

        match s
            .backend
            .post_rdma_write(qp_handle, wr_id, &slot.info, 0, len, remote, true)
        {
            Ok(()) => {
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
                        requested_len: len as u32,
                        staging_slot: Some(slot),
                        _held_bytes: None,
                    },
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

    /// Submit `OP_POOL_PUT_RDMA` (`0x1E`) or `OP_POOL_APPEND_RDMA` (`0x21`):
    /// reserve a lane-private staging MR slot and post a one-sided `RDMA_READ`
    /// from the client's `(remote_addr, rkey, len)`.
    pub fn submit_put_rdma(
        &self,
        opcode: u8,
        qp_id: u32,
        peer_key: u64,
        request_id: u64,
        remote: &RdmaDesc,
    ) -> Result<u64, RdmaError> {
        if opcode != OP_POOL_PUT_RDMA && opcode != OP_POOL_APPEND_RDMA {
            return Err(RdmaError::InvalidArgument(format!(
                "invalid PUT RDMA opcode: 0x{opcode:02x}"
            )));
        }
        let s = self.state_mut();
        let peer = s
            .qps
            .get(&qp_id)
            .ok_or_else(|| RdmaError::InvalidArgument(format!("unknown qp_id {qp_id}")))?;
        if peer.owner_peer_key != peer_key {
            return Err(RdmaError::InvalidArgument(
                "qp_id does not belong to peer".into(),
            ));
        }
        let qp_handle = peer.handle;
        let len = remote.len as usize;
        if len > s.staging_pool.slot_size() {
            return Err(RdmaError::InvalidArgument(format!(
                "PUT len {len} exceeds staging slot size {}",
                s.staging_pool.slot_size()
            )));
        }
        let slot = s.staging_pool.lease()?;
        let wr_id = s.next_wr_id;
        s.next_wr_id = s.next_wr_id.wrapping_add(1).max(1);

        match s
            .backend
            .post_rdma_read(qp_handle, wr_id, &slot.info, 0, len, remote, true)
        {
            Ok(()) => {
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
                        requested_len: len as u32,
                        staging_slot: Some(slot),
                        _held_bytes: None,
                    },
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

    /// Poll up to `max_entries` work completions into `out`, reusing both the
    /// lane's internal CQ scratch buffer and `out`'s existing capacity (zero
    /// per-round `Vec` allocation).
    ///
    /// On fatal completion errors (such as `RemAccessErr`), the lane releases
    /// the staging slot automatically and evicts the faulted QP along with any
    /// remaining inflight ops on it (reported as `WcStatus::WrFlushErr`).
    pub fn poll_completions_into(
        &self,
        out: &mut Vec<RdmaCompletion>,
        max_entries: usize,
    ) -> Result<usize, RdmaError> {
        let s = self.state_mut();
        s.wc_scratch.clear();
        s.evict_scratch.clear();
        let polled = s
            .backend
            .poll_cq_into(s.cq, &mut s.wc_scratch, max_entries)?;
        let before = out.len();

        for i in 0..polled {
            let wc = s.wc_scratch[i];
            let Some(op) = s.inflight.remove(&wc.wr_id) else {
                continue;
            };
            if let Some(peer) = s.qps.get_mut(&op.qp_id) {
                peer.in_flight = peer.in_flight.saturating_sub(1);
                s.activity_seq = s.activity_seq.wrapping_add(1);
                peer.last_activity_seq = s.activity_seq;
                peer.referenced = true;
            }
            let is_ok = wc.status == WcStatus::Success;
            let is_get = op.opcode == OP_POOL_GET_RDMA || op.opcode == OP_POOL_GET_RANGE_RDMA;
            let staging_slot = if is_ok && !is_get {
                op.staging_slot
            } else {
                if let Some(slot) = op.staging_slot {
                    let _ = s.staging_pool.release(slot);
                }
                if !is_ok && is_fatal_wc_status(wc.status) && !s.evict_scratch.contains(&op.qp_id) {
                    s.evict_scratch.push(op.qp_id);
                }
                None
            };
            out.push(RdmaCompletion {
                wr_id: wc.wr_id,
                qp_id: op.qp_id,
                opcode: op.opcode,
                peer_key: op.peer_key,
                request_id: op.request_id,
                status: wc.status,
                byte_len: if op.opcode == OP_POOL_GET_RDMA || op.opcode == OP_POOL_GET_RANGE_RDMA {
                    op.requested_len
                } else {
                    wc.byte_len
                },
                requested_len: op.requested_len,
                staging_slot,
            });
        }

        for i in 0..s.evict_scratch.len() {
            let qp_id = s.evict_scratch[i];
            s.evict_qp_flushing(qp_id, out);
        }

        Ok(out.len() - before)
    }

    /// Borrow a staging slot's backing slice (e.g., to inspect received bytes
    /// after a successful `OP_POOL_PUT_RDMA` or `OP_POOL_APPEND_RDMA`).
    pub fn staging_slice(&self, slot: &MrSlot) -> &[u8] {
        self.state_ref().staging_pool.slot_slice(slot)
    }

    /// Return a staging slot back to the lane-private `MrPool`.
    pub fn release_staging(&self, slot: MrSlot) -> Result<(), RdmaError> {
        self.state_mut().staging_pool.release(slot)
    }

    /// Underlying completion channel fd for idle `io_uring` `POLL_ADD` wakeup.
    pub fn comp_channel_fd(&self) -> Option<RawFd> {
        let s = self.state_ref();
        s.backend.comp_channel_fd(s.cq)
    }

    /// Arm the completion queue notification channel before sleeping on
    /// `comp_channel_fd()`.
    pub fn arm_notify(&self, solicited_only: bool) -> Result<(), RdmaError> {
        let s = self.state_mut();
        s.backend.req_notify_cq(s.cq, solicited_only)
    }

    /// Build `cnode::RdmaCaps` for device registration with `cnode`.
    pub fn rdma_caps(&self, device_name: &str) -> cnode::RdmaCaps {
        let s = self.state_ref();
        let caps = s.backend.capabilities();
        let transport = match s.cfg.transport {
            RdmaTransport::RoceV2 => cnode::RdmaTransport::RoceV2,
            RdmaTransport::InfiniBand => cnode::RdmaTransport::InfiniBand,
        };
        cnode::RdmaCaps {
            transport,
            gid: s.local_gid,
            lid: s.local_lid,
            mtu: caps.active_mtu,
            max_mr_bytes: caps.max_mr_size,
            device_name: device_name.to_string(),
        }
    }

    /// Registered MR metadata for the lane's `FixedReadPool`.
    pub fn read_pool_mr(&self) -> MrInfo {
        self.state_ref().read_pool_mr.info
    }

    /// Number of active peer QPs currently registered on this lane.
    pub fn active_qp_count(&self) -> usize {
        self.state_ref().qps.len()
    }

    /// Whether `qp_id` is currently active on this lane.
    pub fn has_qp(&self, qp_id: u32) -> bool {
        self.state_ref().qps.contains_key(&qp_id)
    }

    /// Number of inflight RDMA work requests awaiting completion.
    pub fn inflight_count(&self) -> usize {
        self.state_ref().inflight.len()
    }

    /// Number of pending PUT/APPEND metadata entries awaiting completion.
    pub fn pending_puts_count(&self) -> usize {
        self.state_ref().pending_puts.len()
    }

    /// Number of free slots available in the lane-private staging `MrPool`.
    pub fn staging_available(&self) -> usize {
        self.state_ref().staging_pool.available()
    }

    /// Run a closure with mutable access to the underlying backend (primarily
    /// for unit-test fault injection and inspection on the owning lane thread).
    #[allow(clippy::mut_from_ref)]
    pub fn with_backend_mut<R>(&self, f: impl FnOnce(&mut B) -> R) -> R {
        f(&mut self.state_mut().backend)
    }

    /// Record target chunk metadata for an inflight `RDMA_READ` PUT/APPEND so
    /// the lane loop can commit received staging bytes when the CQE arrives.
    #[doc(hidden)]
    pub fn record_pending_put(
        &self,
        wr_id: u64,
        pool_id: u32,
        chunk_id: [u8; 16],
        offset: u64,
        is_append: bool,
    ) {
        self.record_pending_put_with_epoch(wr_id, pool_id, chunk_id, offset, is_append, 0);
    }

    pub fn record_pending_put_with_epoch(
        &self,
        wr_id: u64,
        pool_id: u32,
        chunk_id: [u8; 16],
        offset: u64,
        is_append: bool,
        epoch: u64,
    ) {
        self.state_mut().pending_puts.insert(
            wr_id,
            PendingRdmaPut {
                pool_id,
                chunk_id,
                offset,
                is_append,
                epoch,
            },
        );
    }

    /// Convert a completed `RdmaCompletion` into a shinkansen `HandlerOutcome`,
    /// committing any received PUT/APPEND staging bytes to `fs` and releasing
    /// the staging slot back to the lane-private `MrPool`.
    pub fn complete_rdma_op<F: FsBackend + ?Sized>(
        &self,
        c: RdmaCompletion,
        fs: &F,
    ) -> HandlerOutcome {
        let pending = self.state_mut().pending_puts.remove(&c.wr_id);
        if c.status != WcStatus::Success {
            if let Some(slot) = c.staging_slot {
                let _ = self.release_staging(slot);
            }
            return HandlerOutcome::Reply(Reply::err_owned(
                CODE_RDMA_FAILED,
                format!("rdma completion failed: {:?}", c.status),
            ));
        }
        if c.opcode == OP_POOL_GET_RDMA || c.opcode == OP_POOL_GET_RANGE_RDMA {
            let len = c.byte_len as u64;
            return HandlerOutcome::Reply(Reply::ok(len.to_le_bytes().to_vec()));
        }
        let Some(slot) = c.staging_slot else {
            return HandlerOutcome::Reply(Reply::err_owned(
                CODE_RDMA_FAILED,
                "missing staging slot for RDMA write completion".to_string(),
            ));
        };
        let byte_len = c.byte_len as usize;
        let slot_len = slot.len;
        if byte_len > slot_len {
            let _ = self.release_staging(slot);
            return HandlerOutcome::Reply(Reply::err_owned(
                CODE_RDMA_FAILED,
                format!(
                    "RDMA read byte_len {byte_len} exceeds staging slot len {slot_len}"
                ),
            ));
        }
        if byte_len != c.requested_len as usize {
            let _ = self.release_staging(slot);
            return HandlerOutcome::Reply(Reply::err_owned(
                CODE_RDMA_FAILED,
                format!(
                    "RDMA read byte_len {byte_len} does not match requested len {}",
                    c.requested_len
                ),
            ));
        }
        let Some(meta) = pending else {
            let _ = self.release_staging(slot);
            return HandlerOutcome::Reply(Reply::err_owned(
                CODE_RDMA_FAILED,
                "missing pending metadata for RDMA put/append".to_string(),
            ));
        };
        if let Some(fence) = &self.state_ref().fence {
            if let Err(err) = fence.check_write(meta.epoch) {
                let _ = self.release_staging(slot);
                return HandlerOutcome::Reply(Reply::err_owned(
                    cluster_caps::CODE_STALE_EPOCH,
                    err.to_string(),
                ));
            }
        }
        if fs.lane_attached() && fs.supports_durable_pools() {
            let data = &self.staging_slice(&slot)[..byte_len];
            let submit_res = if meta.is_append {
                fs.submit_pool_append(meta.pool_id, meta.chunk_id, meta.offset, data)
            } else {
                fs.submit_pool_put(meta.pool_id, meta.chunk_id, data)
                    .map(|s| match s {
                        Submit::Ticket(t) => Submit::Ticket(t),
                        Submit::Done(r) => Submit::Done(r.map(|()| byte_len as u64)),
                        Submit::Refused(code) => Submit::Refused(code),
                    })
            };
            // `ExtentFs::submit_pool_put`/`submit_pool_append` copy/stage `data`
            // synchronously before returning, so the staging slot is safe to return.
            let _ = self.release_staging(slot);
            return match submit_res {
                Ok(Submit::Ticket(ticket)) => {
                    let put_len = byte_len as u64;
                    fs.register_completion(
                        ticket,
                        c.peer_key,
                        c.request_id,
                        PendingReply::RdmaCommit { put_len },
                    );
                    HandlerOutcome::Pending
                }
                Ok(Submit::Done(Ok(len))) => {
                    HandlerOutcome::Reply(Reply::ok(len.to_le_bytes().to_vec()))
                }
                Ok(Submit::Done(Err(e))) => HandlerOutcome::Reply(Reply::err_owned(
                    CODE_RDMA_FAILED,
                    format!("rdma commit failed: {e}"),
                )),
                Ok(Submit::Refused(code)) => HandlerOutcome::Reply(Reply::err_owned(
                    code,
                    "rdma commit refused: overloaded".to_string(),
                )),
                Err(e) => HandlerOutcome::Reply(Reply::err_owned(
                    CODE_RDMA_FAILED,
                    format!("rdma commit failed: {e}"),
                )),
            };
        }
        let res = {
            let data = &self.staging_slice(&slot)[..byte_len];
            if meta.is_append {
                if fs.supports_durable_pools() {
                    fs.pool_append(meta.pool_id, &meta.chunk_id, meta.offset, data)
                } else {
                    Err(std::io::Error::new(
                        std::io::ErrorKind::Unsupported,
                        "durable pools unsupported for RDMA append",
                    ))
                }
            } else if fs.supports_durable_pools() {
                fs.pool_put(meta.pool_id, &meta.chunk_id, data)
                    .map(|()| byte_len as u64)
            } else {
                fs.put(&meta.chunk_id, data).map(|()| byte_len as u64)
            }
        };
        let _ = self.release_staging(slot);
        match res {
            Ok(len) => HandlerOutcome::Reply(Reply::ok(len.to_le_bytes().to_vec())),
            Err(e) => HandlerOutcome::Reply(Reply::err_owned(
                CODE_RDMA_FAILED,
                format!("rdma commit failed: {e}"),
            )),
        }
    }
}

/// Open a live `RdmaLane<VerbsBackend>` from a `FixedReadPool` and device name.
///
/// When `gid_index` is `None`, discovers the RoCEv2/IB GID index via sysfs for
/// `bind_ip` using `morze_rdma::discover_gid_index` (or `discover_gid_index_in`
/// when `port != 1`).
pub fn open_verbs_lane(
    dev_name: &str,
    port: u8,
    bind_ip: IpAddr,
    gid_index: Option<u8>,
    read_pool: Arc<FixedReadPool>,
    mut cfg: RdmaLaneConfig,
) -> Result<RdmaLane<VerbsBackend>, RdmaError> {
    let backend = VerbsBackend::open(dev_name, port)?;
    let resolved_gid_index = match gid_index {
        Some(idx) => idx,
        None if port == 1 => discover_gid_index(dev_name, bind_ip)?,
        None => discover_gid_index_in(Path::new("/sys/class/infiniband"), dev_name, port, bind_ip)?,
    };
    cfg.port = port;
    cfg.gid_index = resolved_gid_index;
    RdmaLane::new(backend, read_pool, cfg)
}

fn decode_key_desc(payload: &[u8]) -> Result<(u32, [u8; 16], RdmaDesc), &'static str> {
    if payload.len() != RDMA_KEY_DESC_LEN {
        return Err("RDMA key+desc payload has invalid length");
    }
    let pool_id = u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]);
    let mut chunk_id = [0u8; 16];
    chunk_id.copy_from_slice(&payload[4..20]);
    let desc = RdmaDesc::decode(&payload[20..40]).map_err(|_| "invalid RdmaDesc")?;
    Ok((pool_id, chunk_id, desc))
}

fn decode_offset_desc(payload: &[u8]) -> Result<(u32, [u8; 16], u64, RdmaDesc), &'static str> {
    if payload.len() != RDMA_OFFSET_DESC_LEN {
        return Err("RDMA offset+desc payload has invalid length");
    }
    let pool_id = u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]);
    let mut chunk_id = [0u8; 16];
    chunk_id.copy_from_slice(&payload[4..20]);
    let offset = u64::from_le_bytes([
        payload[20],
        payload[21],
        payload[22],
        payload[23],
        payload[24],
        payload[25],
        payload[26],
        payload[27],
    ]);
    let desc = RdmaDesc::decode(&payload[28..48]).map_err(|_| "invalid RdmaDesc")?;
    Ok((pool_id, chunk_id, offset, desc))
}

struct RdmaConnectHandler<B: RdmaBackend + Send + 'static> {
    lane: Arc<RdmaLane<B>>,
}

impl<B: RdmaBackend + Send + 'static> RpcHandler for RdmaConnectHandler<B> {
    fn name(&self) -> &'static str {
        "rdma_connect"
    }
    fn tag(&self) -> u8 {
        OP_RDMA_CONNECT
    }
    fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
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

struct RdmaDisconnectHandler<B: RdmaBackend + Send + 'static> {
    lane: Arc<RdmaLane<B>>,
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
        let qp_id = u32::from_le_bytes([
            req.payload[0],
            req.payload[1],
            req.payload[2],
            req.payload[3],
        ]);
        match self.lane.handle_disconnect(req.peer_key, qp_id) {
            Ok(()) => Reply::ok_bytes(bytes::Bytes::from_static(b"ok")).into(),
            Err(e) => {
                Reply::err_owned(CODE_RDMA_FAILED, format!("rdma disconnect failed: {e}")).into()
            }
        }
    }
}

struct RdmaGetHandler<B: RdmaBackend + Send + 'static, F: FsBackend + ?Sized> {
    lane: Arc<RdmaLane<B>>,
    fs: Arc<F>,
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
        if self.fs.lane_attached() && self.fs.supports_durable_pools() {
            let lane = Arc::clone(&self.lane);
            let peer_key = req.peer_key;
            let request_id = req.request_id;
            return match self
                .fs
                .submit_pool_get_range(pool_id, chunk_id, 0, usize::MAX)
            {
                Ok(Submit::Ticket(ticket)) => {
                    let sink: Arc<dyn RdmaGetSink> = lane;
                    self.fs.register_completion(
                        ticket,
                        peer_key,
                        request_id,
                        PendingReply::RdmaGet {
                            lane: sink,
                            op: OP_POOL_GET_RDMA,
                            peer_key,
                            request_id,
                            desc,
                        },
                    );
                    HandlerOutcome::Pending
                }
                Ok(Submit::Done(res)) => complete_get_rdma_ticket(
                    &self.lane,
                    OP_POOL_GET_RDMA,
                    peer_key,
                    request_id,
                    desc,
                    TicketOutcome::Get(res),
                ),
                Ok(Submit::Refused(code)) => {
                    Reply::err_owned(code, "pool_get_rdma refused: overloaded".to_string()).into()
                }
                Err(e) => Reply::err_owned(CODE_RDMA_FAILED, format!("get failed: {e}")).into(),
            };
        }
        let bytes_res = if self.fs.supports_durable_pools() {
            self.fs.pool_get(pool_id, &chunk_id)
        } else {
            self.fs.get(&chunk_id)
        };
        let Some(data) = (match bytes_res {
            Ok(v) => v,
            Err(e) => return Reply::err_owned(CODE_RDMA_FAILED, format!("get failed: {e}")).into(),
        }) else {
            return Reply::err(CODE_NOT_FOUND, "not found").into();
        };
        if data.len() > desc.len as usize {
            return Reply::err_owned(
                CODE_RDMA_FAILED,
                format!(
                    "chunk len {} exceeds remote descriptor len {}",
                    data.len(),
                    desc.len
                ),
            )
            .into();
        }
        match self.lane.submit_get_rdma_staged(
            OP_POOL_GET_RDMA,
            desc.qp_id,
            req.peer_key,
            req.request_id,
            &data,
            &desc,
        ) {
            Ok(_) => HandlerOutcome::Pending,
            Err(e) => Reply::err_owned(CODE_RDMA_FAILED, format!("submit get rdma failed: {e}"))
                .into(),
        }
    }
}

struct RdmaGetRangeHandler<B: RdmaBackend + Send + 'static, F: FsBackend + ?Sized> {
    lane: Arc<RdmaLane<B>>,
    fs: Arc<F>,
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
        if self.fs.lane_attached() && self.fs.supports_durable_pools() {
            let lane = Arc::clone(&self.lane);
            let peer_key = req.peer_key;
            let request_id = req.request_id;
            return match self
                .fs
                .submit_pool_get_range(pool_id, chunk_id, offset, desc.len as usize)
            {
                Ok(Submit::Ticket(ticket)) => {
                    let sink: Arc<dyn RdmaGetSink> = lane;
                    self.fs.register_completion(
                        ticket,
                        peer_key,
                        request_id,
                        PendingReply::RdmaGet {
                            lane: sink,
                            op: OP_POOL_GET_RANGE_RDMA,
                            peer_key,
                            request_id,
                            desc,
                        },
                    );
                    HandlerOutcome::Pending
                }
                Ok(Submit::Done(res)) => complete_get_rdma_ticket(
                    &self.lane,
                    OP_POOL_GET_RANGE_RDMA,
                    peer_key,
                    request_id,
                    desc,
                    TicketOutcome::Get(res),
                ),
                Ok(Submit::Refused(code)) => Reply::err_owned(
                    code,
                    "pool_get_range_rdma refused: overloaded".to_string(),
                )
                .into(),
                Err(e) => {
                    Reply::err_owned(CODE_RDMA_FAILED, format!("get_range failed: {e}")).into()
                }
            };
        }
        let bytes_res = if self.fs.supports_durable_pools() {
            self.fs
                .pool_get_range(pool_id, &chunk_id, offset, desc.len as usize)
        } else {
            self.fs.get(&chunk_id).map(|opt| {
                opt.map(|buf| {
                    let start = (offset as usize).min(buf.len());
                    let end = start.saturating_add(desc.len as usize).min(buf.len());
                    buf[start..end].to_vec()
                })
            })
        };
        let Some(data) = (match bytes_res {
            Ok(v) => v,
            Err(e) => {
                return Reply::err_owned(CODE_RDMA_FAILED, format!("get_range failed: {e}")).into();
            }
        }) else {
            return Reply::err(CODE_NOT_FOUND, "not found").into();
        };
        let copy_len = data.len().min(desc.len as usize);
        match self.lane.submit_get_rdma_staged(
            OP_POOL_GET_RANGE_RDMA,
            desc.qp_id,
            req.peer_key,
            req.request_id,
            &data[..copy_len],
            &desc,
        ) {
            Ok(_) => HandlerOutcome::Pending,
            Err(e) => {
                Reply::err_owned(CODE_RDMA_FAILED, format!("submit get_range rdma failed: {e}"))
                    .into()
            }
        }
    }
}

struct RdmaPutHandler<B: RdmaBackend + Send + 'static> {
    lane: Arc<RdmaLane<B>>,
    fence: Arc<LaneEpochFence>,
}

impl<B: RdmaBackend + Send + 'static> RpcHandler for RdmaPutHandler<B> {
    fn name(&self) -> &'static str {
        "pool_put_rdma"
    }
    fn tag(&self) -> u8 {
        OP_POOL_PUT_RDMA
    }
    fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
        if let Err(err) = self.fence.check_write(req.epoch) {
            return Reply::err_owned(cluster_caps::CODE_STALE_EPOCH, err.to_string()).into();
        }
        let (pool_id, chunk_id, desc) = match decode_key_desc(req.payload) {
            Ok(v) => v,
            Err(msg) => return Reply::err(CODE_RDMA_BAD_REQUEST, msg).into(),
        };
        match self
            .lane
            .submit_put_rdma(OP_POOL_PUT_RDMA, desc.qp_id, req.peer_key, req.request_id, &desc)
        {
            Ok(wr_id) => {
                self.lane
                    .record_pending_put_with_epoch(wr_id, pool_id, chunk_id, 0, false, req.epoch);
                HandlerOutcome::Pending
            }
            Err(e) => Reply::err_owned(CODE_RDMA_FAILED, format!("submit put rdma failed: {e}"))
                .into(),
        }
    }
}

struct RdmaAppendHandler<B: RdmaBackend + Send + 'static> {
    lane: Arc<RdmaLane<B>>,
    fence: Arc<LaneEpochFence>,
}

impl<B: RdmaBackend + Send + 'static> RpcHandler for RdmaAppendHandler<B> {
    fn name(&self) -> &'static str {
        "pool_append_rdma"
    }
    fn tag(&self) -> u8 {
        OP_POOL_APPEND_RDMA
    }
    fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
        if let Err(err) = self.fence.check_write(req.epoch) {
            return Reply::err_owned(cluster_caps::CODE_STALE_EPOCH, err.to_string()).into();
        }
        let (pool_id, chunk_id, offset, desc) = match decode_offset_desc(req.payload) {
            Ok(v) => v,
            Err(msg) => return Reply::err(CODE_RDMA_BAD_REQUEST, msg).into(),
        };
        match self.lane.submit_put_rdma(
            OP_POOL_APPEND_RDMA,
            desc.qp_id,
            req.peer_key,
            req.request_id,
            &desc,
        ) {
            Ok(wr_id) => {
                self.lane
                    .record_pending_put_with_epoch(wr_id, pool_id, chunk_id, offset, true, req.epoch);
                HandlerOutcome::Pending
            }
            Err(e) => {
                Reply::err_owned(CODE_RDMA_FAILED, format!("submit append rdma failed: {e}"))
                    .into()
            }
        }
    }
}

/// Register the RDMA control and data-plane RPC handlers (`0x1C..=0x21`) on a
/// lane's shinkansen `Session`.
pub fn register_rdma_handlers<B, F, T>(
    server: &mut Session<T>,
    lane: Arc<RdmaLane<B>>,
    fs: Arc<F>,
    fence: Arc<LaneEpochFence>,
) where
    B: RdmaBackend + Send + 'static,
    F: FsBackend + ?Sized,
    T: Bearer,
{
    lane.state_mut().fence = Some(Arc::clone(&fence));
    server.add_handler(Box::new(RdmaConnectHandler {
        lane: Arc::clone(&lane),
    }));
    server.add_handler(Box::new(RdmaDisconnectHandler {
        lane: Arc::clone(&lane),
    }));
    server.add_handler(Box::new(RdmaPutHandler {
        lane: Arc::clone(&lane),
        fence: Arc::clone(&fence),
    }));
    server.add_handler(Box::new(RdmaGetHandler {
        lane: Arc::clone(&lane),
        fs: Arc::clone(&fs),
    }));
    server.add_handler(Box::new(RdmaGetRangeHandler {
        lane: Arc::clone(&lane),
        fs,
    }));
    server.add_handler(Box::new(RdmaAppendHandler { lane, fence }));
}

/// Type-erased sink for async `OP_POOL_GET_RDMA` / `OP_POOL_GET_RANGE_RDMA`
/// completions stored inline in `PendingReply::RdmaGet`.
pub trait RdmaGetSink: Send + Sync {
    fn complete_get_rdma(
        &self,
        op: u8,
        peer_key: u64,
        request_id: u64,
        desc: RdmaDesc,
        outcome: TicketOutcome,
    ) -> HandlerOutcome;
}

impl<B: RdmaBackend + Send + 'static> RdmaGetSink for RdmaLane<B> {
    fn complete_get_rdma(
        &self,
        op: u8,
        peer_key: u64,
        request_id: u64,
        desc: RdmaDesc,
        outcome: TicketOutcome,
    ) -> HandlerOutcome {
        complete_get_rdma_ticket(self, op, peer_key, request_id, desc, outcome)
    }
}

fn complete_get_rdma_ticket<B: RdmaBackend + Send + 'static>(
    lane: &RdmaLane<B>,
    opcode: u8,
    peer_key: u64,
    request_id: u64,
    desc: RdmaDesc,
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
    let data = if data.len() > desc.len as usize {
        if opcode == OP_POOL_GET_RDMA {
            return HandlerOutcome::Reply(Reply::err_owned(
                CODE_RDMA_FAILED,
                format!(
                    "chunk len {} exceeds remote descriptor len {}",
                    data.len(),
                    desc.len
                ),
            ));
        }
        data.slice(..desc.len as usize)
    } else {
        data
    };
    match lane.submit_get_rdma_bytes(opcode, desc.qp_id, peer_key, request_id, data, &desc) {
        Ok(_) => HandlerOutcome::Pending,
        Err(e) => HandlerOutcome::Reply(Reply::err_owned(
            CODE_RDMA_FAILED,
            format!("submit get rdma failed: {e}"),
        )),
    }
}

#[inline]
fn is_fatal_wc_status(status: WcStatus) -> bool {
    matches!(
        status,
        WcStatus::RemAccessErr
            | WcStatus::RetryExcErr
            | WcStatus::RnrRetryExcErr
            | WcStatus::LocQpOpErr
            | WcStatus::LocProtErr
            | WcStatus::RemOpErr
            | WcStatus::BadRespErr
            | WcStatus::WrFlushErr
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use morze_rdma::mock::MockRdmaBackend;

    fn test_lane() -> RdmaLane<MockRdmaBackend> {
        let ring = io_uring::IoUring::new(8).expect("create io_uring for FixedReadPool");
        let pool = FixedReadPool::register(&ring, 4, 4096).expect("register FixedReadPool");
        let cfg = RdmaLaneConfig {
            port: 1,
            gid_index: 1,
            cq_depth: 32,
            use_comp_channel: true,
            staging_slot_size: 4096,
            staging_slot_count: 8,
            transport: RdmaTransport::RoceV2,
            ..RdmaLaneConfig::default()
        };
        RdmaLane::new(MockRdmaBackend::new(), pool, cfg).expect("RdmaLane::new")
    }

    fn test_peer(qpn: u32) -> RdmaEndpointInfo {
        RdmaEndpointInfo {
            qpn,
            psn: 7,
            gid: [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff, 127, 0, 0, 1],
            lid: 0,
            mtu: 4096,
            gid_index: 1,
            transport: RdmaTransport::RoceV2,
        }
    }

    #[test]
    fn qp_cap_evicts_oldest_idle_qp() {
        let lane = test_lane();
        let mut first_qp_id = 0u32;
        for i in 0..MAX_QPS_PER_LANE {
            let (qp_id, _) = lane
                .handle_connect(i as u64, &test_peer(0x1000 + i as u32))
                .expect("connect within cap");
            if i == 0 {
                first_qp_id = qp_id;
            }
        }
        assert_eq!(lane.active_qp_count(), MAX_QPS_PER_LANE);

        // Connecting beyond the cap must evict the oldest idle QP.
        let (new_qp_id, _) = lane
            .handle_connect(9999, &test_peer(0x9999))
            .expect("connect should evict oldest idle qp");
        assert_eq!(lane.active_qp_count(), MAX_QPS_PER_LANE);
        assert!(new_qp_id > first_qp_id);
        assert!(!lane.state_ref().qps.contains_key(&first_qp_id));
        assert!(lane.state_ref().qps.contains_key(&new_qp_id));
    }

    #[test]
    fn qp_cap_rejects_when_all_qps_active() {
        let lane = test_lane();
        for i in 0..MAX_QPS_PER_LANE {
            let (qp_id, _) = lane
                .handle_connect(i as u64, &test_peer(0x2000 + i as u32))
                .expect("connect within cap");
            let s = lane.state_mut();
            if let Some(peer) = s.qps.get_mut(&qp_id) {
                peer.in_flight = peer.in_flight.saturating_add(1);
            }
            s.inflight.insert(
                (i + 1) as u64,
                InflightRdmaOp {
                    qp_id,
                    opcode: OP_POOL_GET_RDMA,
                    peer_key: i as u64,
                    request_id: (i + 1) as u64,
                    requested_len: 0,
                    staging_slot: None,
                    _held_bytes: None,
                },
            );
        }
        assert_eq!(lane.active_qp_count(), MAX_QPS_PER_LANE);
        assert!(lane
            .handle_connect(12345, &test_peer(0x5555))
            .is_err());
        assert_eq!(lane.active_qp_count(), MAX_QPS_PER_LANE);
    }

    #[test]
    fn decode_rejects_trailing_garbage() {
        let mut key_buf = vec![0u8; RDMA_KEY_DESC_LEN + 1];
        key_buf[..4].copy_from_slice(&1u32.to_le_bytes());
        assert!(decode_key_desc(&key_buf[..RDMA_KEY_DESC_LEN]).is_ok());
        assert!(decode_key_desc(&key_buf).is_err());
        assert!(decode_key_desc(&key_buf[..RDMA_KEY_DESC_LEN - 1]).is_err());

        let mut off_buf = vec![0u8; RDMA_OFFSET_DESC_LEN + 1];
        off_buf[..4].copy_from_slice(&1u32.to_le_bytes());
        assert!(decode_offset_desc(&off_buf[..RDMA_OFFSET_DESC_LEN]).is_ok());
        assert!(decode_offset_desc(&off_buf).is_err());
        assert!(decode_offset_desc(&off_buf[..RDMA_OFFSET_DESC_LEN - 1]).is_err());

        let lane = Arc::new(test_lane());
        let mut handler = RdmaDisconnectHandler { lane };
        let short_req = Request {
            peer_key: 1,
            request_id: 1,
            op: OP_RDMA_DISCONNECT,
            flags: 0,
            tenant: 0,
            epoch: 0,
            deadline_ms: 0,
            payload: &[1, 2, 3],
            segments: None,
        };
        assert!(matches!(
            handler.handle(&short_req),
            HandlerOutcome::Reply(Reply::Err {
                code: CODE_RDMA_BAD_REQUEST,
                ..
            })
        ));
        let trailing_req = Request {
            peer_key: 1,
            request_id: 2,
            op: OP_RDMA_DISCONNECT,
            flags: 0,
            tenant: 0,
            epoch: 0,
            deadline_ms: 0,
            payload: &[1, 2, 3, 4, 5],
            segments: None,
        };
        assert!(matches!(
            handler.handle(&trailing_req),
            HandlerOutcome::Reply(Reply::Err {
                code: CODE_RDMA_BAD_REQUEST,
                ..
            })
        ));
    }
}
