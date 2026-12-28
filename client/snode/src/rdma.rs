//! Opt-in RDMA data-plane helpers for [`SnodeClient`].

use std::collections::HashMap;

use cnode::map::{ChunkId, PoolId, ProtectionSpec};
use morze_rdma::verbs::VerbsBackend;
use morze_rdma::wire::{
    RdmaDesc, RdmaEndpointInfo, RdmaTransport, OP_POOL_APPEND_RDMA, OP_POOL_GET_RANGE_RDMA,
    OP_POOL_GET_RDMA, OP_POOL_PUT_RDMA, OP_RDMA_CONNECT,
};
use morze_rdma::{
    CqHandle, MrPool, QpHandle, QpInitConfig, RdmaBackend, MR_ACCESS_REMOTE_READ,
    MR_ACCESS_REMOTE_WRITE,
};
/// Bidirectional client MR and QP access flags: client buffers serve both
/// server-initiated RDMA_WRITE (GET) and RDMA_READ (PUT/APPEND), without
/// granting remote atomics.
const CLIENT_BIDIR_MR_ACCESS: u32 = MR_ACCESS_REMOTE_WRITE | MR_ACCESS_REMOTE_READ;
use morze_client_core::{poll_call, RpcCallError};
use morze_ec::{parse_shard_header, stripe_range_shard_spans, MZEC_HEADER_LEN};

use crate::{
    decode_u64_reply, read_quorum, select_range_probe_winners, write_quorum, SessionKey,
    SnodeClient, SnodeClientError, CODE_OFFSET_MISMATCH, CODE_SEALED, CODE_STALE_EPOCH,
    VERSION_HEADER_LEN,
};

/// Return `true` when an error from an RDMA data-plane attempt should trigger
/// transparent fallback to UDP (or host-side reconstruction for striped reads)
/// rather than immediately surfacing to the caller.
pub(crate) fn is_rdma_fallback_error(err: &SnodeClientError) -> bool {
    match err {
        SnodeClientError::Rpc { code, .. } => !matches!(
            *code,
            CODE_STALE_EPOCH
                | shinkansen::rpc::dispatch::CODE_NOT_FOUND
                | CODE_SEALED
                | CODE_OFFSET_MISMATCH
        ),
        SnodeClientError::Submit(_)
        | SnodeClientError::Timeout(_)
        | SnodeClientError::Handshake(_)
        | SnodeClientError::MalformedResponse(_)
        | SnodeClientError::UnexpectedReply(_)
        | SnodeClientError::RdmaFallbackRequired(_) => true,
        SnodeClientError::Cnode(_)
        | SnodeClientError::Bind { .. }
        | SnodeClientError::InvalidAddr { .. }
        | SnodeClientError::Placement(_)
        | SnodeClientError::QuorumNotReached { .. }
        | SnodeClientError::AllReplicasFailed { .. }
        | SnodeClientError::Ec(_) => false,
    }
}

/// Compute per-data-shard `(shard_idx, remote_offset, dst_subslice)` tuples for
/// a direct zero-copy EC/ULRC striped RDMA read into `dst`.
fn compute_striped_mr_spans(
    orig_len: u64,
    k: usize,
    offset: Option<u64>,
    dst: RemoteMrSlice,
) -> Result<Vec<(usize, u64, RemoteMrSlice)>, SnodeClientError> {
    let (start, req_len) = match offset {
        None => {
            if orig_len > dst.len as u64 {
                return Err(SnodeClientError::Submit(format!(
                    "chunk len {orig_len} exceeds destination MR slice len {}",
                    dst.len
                )));
            }
            (0u64, orig_len as usize)
        }
        Some(off) => (off, dst.len),
    };
    let spans = stripe_range_shard_spans(orig_len, k, start, req_len);
    let mut out = Vec::with_capacity(spans.len());
    let mut dst_cursor = 0usize;
    for (shard_idx, payload_off, span_len) in spans {
        let range_off = (MZEC_HEADER_LEN as u64)
            .checked_add(payload_off as u64)
            .ok_or_else(|| {
                SnodeClientError::Submit("striped RDMA shard offset overflow".to_string())
            })?;
        let sub_addr = dst.addr.checked_add(dst_cursor as u64).ok_or_else(|| {
            SnodeClientError::Submit("striped RDMA destination MR address overflow".to_string())
        })?;
        out.push((
            shard_idx,
            range_off,
            RemoteMrSlice {
                addr: sub_addr,
                len: span_len,
                rkey: dst.rkey,
            },
        ));
        dst_cursor = dst_cursor.checked_add(span_len).ok_or_else(|| {
            SnodeClientError::Submit("striped RDMA destination cursor overflow".to_string())
        })?;
    }
    Ok(out)
}

/// Default threshold in bytes at which callers may prefer RDMA over UDP.
pub const DEFAULT_RDMA_THRESHOLD_BYTES: usize = 64 * 1024;
/// Default number of pre-registered MR pool slots.
pub const DEFAULT_RDMA_MR_POOL_SLOTS: usize = 64;
/// Default size of each pre-registered MR pool slot in bytes.
pub const DEFAULT_RDMA_MR_SLOT_BYTES: usize = 1024 * 1024;
/// Default client completion queue depth.
pub const DEFAULT_RDMA_CQ_DEPTH: u32 = 128;

/// Serialized length of `OP_POOL_GET_RDMA` and `OP_POOL_PUT_RDMA` request payloads.
pub const RDMA_KEY_DESC_PAYLOAD_LEN: usize = 4 + 16 + RdmaDesc::ENCODED_LEN;
/// Serialized length of `OP_POOL_GET_RANGE_RDMA` and `OP_POOL_APPEND_RDMA` request payloads.
pub const RDMA_OFFSET_DESC_PAYLOAD_LEN: usize = 4 + 16 + 8 + RdmaDesc::ENCODED_LEN;
/// Serialized length of `OP_RDMA_CONNECT` reply payload: `[qp_id: u32 LE][RdmaEndpointInfo: 32B]`.
const RDMA_CONNECT_REPLY_LEN: usize = 4 + RdmaEndpointInfo::ENCODED_LEN;

/// Client-side RDMA configuration for `snode` data-plane transfers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RdmaClientConfig {
    pub device: String,
    pub gid_index: Option<u8>,
    pub threshold_bytes: usize,
    pub mr_pool_slots: usize,
    pub mr_slot_bytes: usize,
}

impl RdmaClientConfig {
    /// Construct a config targeting `device` with sensible pool defaults.
    pub fn new(device: impl Into<String>) -> Self {
        Self {
            device: device.into(),
            gid_index: None,
            threshold_bytes: DEFAULT_RDMA_THRESHOLD_BYTES,
            mr_pool_slots: DEFAULT_RDMA_MR_POOL_SLOTS,
            mr_slot_bytes: DEFAULT_RDMA_MR_SLOT_BYTES,
        }
    }
}

impl Default for RdmaClientConfig {
    fn default() -> Self {
        Self::new("mlx5_0")
    }
}

/// Live client-side RDMA state holding the verbs device, pre-registered MR pool,
/// and per-`(SocketAddr, lane)` connected RC queue pairs.
pub struct RdmaClientState {
    backend: Option<VerbsBackend>,
    mr_pool: Option<MrPool>,
    cq: Option<CqHandle>,
    cfg: RdmaClientConfig,
    gid_index: u8,
    qps: HashMap<SessionKey, (u32, RdmaEndpointInfo)>,
    local_qps: HashMap<SessionKey, QpHandle>,
}

impl RdmaClientState {
    /// Open the configured RDMA device, create a completion queue, and register
    /// the client host `MrPool`.
    pub fn open(cfg: RdmaClientConfig) -> Result<Self, SnodeClientError> {
        let mut backend = VerbsBackend::open(&cfg.device, 1).map_err(|e| {
            SnodeClientError::Submit(format!(
                "failed to open RDMA device '{}': {e}",
                cfg.device
            ))
        })?;
        let gid_index = cfg.gid_index.unwrap_or(0);
        let cq = backend
            .create_cq(DEFAULT_RDMA_CQ_DEPTH, false)
            .map_err(|e| SnodeClientError::Submit(format!("failed to create RDMA CQ: {e}")))?;
        let mr_pool = match MrPool::new(
            &mut backend,
            cfg.mr_slot_bytes,
            cfg.mr_pool_slots,
            CLIENT_BIDIR_MR_ACCESS,
        ) {
            Ok(pool) => pool,
            Err(e) => {
                let _ = backend.destroy_cq(cq);
                return Err(SnodeClientError::Submit(format!(
                    "failed to register RDMA MrPool: {e}"
                )));
            }
        };
        Ok(Self {
            backend: Some(backend),
            mr_pool: Some(mr_pool),
            cq: Some(cq),
            cfg,
            gid_index,
            qps: HashMap::new(),
            local_qps: HashMap::new(),
        })
    }

    /// Construct an unopened state (no live verbs backend) for testing QP map
    /// management and eviction logic without RDMA hardware.
    pub fn new_unopened(cfg: RdmaClientConfig) -> Self {
        let gid_index = cfg.gid_index.unwrap_or(0);
        Self {
            backend: None,
            mr_pool: None,
            cq: None,
            cfg,
            gid_index,
            qps: HashMap::new(),
            local_qps: HashMap::new(),
        }
    }

    /// Return the configured [`RdmaClientConfig`].
    pub fn config(&self) -> &RdmaClientConfig {
        &self.cfg
    }

    /// Return the cached `(qp_id, remote_endpoint)` for `key`, if connected.
    pub fn get_qp(&self, key: &SessionKey) -> Option<(u32, RdmaEndpointInfo)> {
        self.qps.get(key).copied()
    }

    /// Insert or replace the connected QP entry for `key`.
    pub fn insert_qp(&mut self, key: SessionKey, qp_id: u32, remote: RdmaEndpointInfo) {
        self.qps.insert(key, (qp_id, remote));
    }

    /// Evict the QP entry for `key` and destroy its local verbs QP if present.
    pub fn evict_qp(&mut self, key: &SessionKey) -> Option<(u32, RdmaEndpointInfo)> {
        if let Some(qp) = self.local_qps.remove(key) {
            if let Some(backend) = self.backend.as_mut() {
                let _ = backend.destroy_qp(qp);
            }
        }
        self.qps.remove(key)
    }

    /// Number of currently cached connected QPs.
    pub fn qp_count(&self) -> usize {
        self.qps.len()
    }

    /// Return `true` when the pre-registered `MrPool` is open.
    pub fn has_mr_pool(&self) -> bool {
        self.mr_pool.is_some()
    }

    /// Return `true` when the pre-registered `MrPool` is open and each slot can
    /// hold at least `len` bytes.
    pub fn has_mr_pool_for(&self, len: usize) -> bool {
        self.mr_pool
            .as_ref()
            .is_some_and(|pool| pool.slot_size() >= len)
    }

    /// Borrow the pre-registered `MrPool`, if the device is open.
    pub fn mr_pool_mut(&mut self) -> Option<&mut MrPool> {
        self.mr_pool.as_mut()
    }

    /// Borrow the underlying verbs backend, if the device is open.
    pub fn backend_mut(&mut self) -> Option<&mut VerbsBackend> {
        self.backend.as_mut()
    }

    /// Create a local RC QP in the `INIT` state and build its `RdmaEndpointInfo`
    /// for `OP_RDMA_CONNECT`.
    fn prepare_local_qp(&mut self) -> Result<(QpHandle, RdmaEndpointInfo), SnodeClientError> {
        let Some(backend) = self.backend.as_mut() else {
            return Err(SnodeClientError::Submit(format!(
                "RDMA device '{}' is not open",
                self.cfg.device
            )));
        };
        let Some(cq) = self.cq else {
            return Err(SnodeClientError::Submit("RDMA CQ is not initialized".to_string()));
        };
        let gid = backend
            .query_gid(1, self.gid_index)
            .map_err(|e| SnodeClientError::Submit(format!("RDMA query_gid failed: {e}")))?;
        let lid = backend
            .query_port_lid(1)
            .map_err(|e| SnodeClientError::Submit(format!("RDMA query_port_lid failed: {e}")))?;
        let qp_cfg = backend.capabilities().clamp_qp_config(&QpInitConfig::default());
        let mtu = backend.capabilities().active_mtu;
        let qp = backend
            .create_qp(cq, cq, &qp_cfg)
            .map_err(|e| SnodeClientError::Submit(format!("RDMA create_qp failed: {e}")))?;
        if let Err(e) = backend.modify_qp_init(qp, 1, 0, CLIENT_BIDIR_MR_ACCESS) {
            let _ = backend.destroy_qp(qp);
            return Err(SnodeClientError::Submit(format!(
                "RDMA modify_qp_init failed: {e}"
            )));
        }
        let info = RdmaEndpointInfo {
            qpn: qp.qpn,
            psn: 0,
            gid,
            lid,
            mtu,
            gid_index: self.gid_index,
            transport: if lid == 0 {
                RdmaTransport::RoceV2
            } else {
                RdmaTransport::InfiniBand
            },
        };
        Ok((qp, info))
    }

    /// Transition `qp` from `INIT -> RTR -> RTS` against `remote` and record it
    /// under `key` with the server-assigned `qp_id`.
    fn finalize_local_qp(
        &mut self,
        key: SessionKey,
        qp: QpHandle,
        qp_id: u32,
        remote: RdmaEndpointInfo,
    ) -> Result<(), SnodeClientError> {
        let Some(backend) = self.backend.as_mut() else {
            return Err(SnodeClientError::Submit(format!(
                "RDMA device '{}' is not open",
                self.cfg.device
            )));
        };
        let max_rd_atomic = backend.capabilities().max_rd_atomic.max(1);
        let transition = backend
            .modify_qp_rtr(qp, 1, &remote, self.gid_index)
            .and_then(|()| backend.modify_qp_rts(qp, 0, 14, 7, 7, max_rd_atomic));
        if let Err(e) = transition {
            let _ = backend.destroy_qp(qp);
            return Err(SnodeClientError::Submit(format!(
                "RDMA QP transition to RTS failed: {e}"
            )));
        }
        self.local_qps.insert(key, qp);
        self.qps.insert(key, (qp_id, remote));
        Ok(())
    }

    fn destroy_local_qp(&mut self, qp: QpHandle) {
        if let Some(backend) = self.backend.as_mut() {
            let _ = backend.destroy_qp(qp);
        }
    }
}

impl Drop for RdmaClientState {
    fn drop(&mut self) {
        if let Some(backend) = self.backend.as_mut() {
            for (_, qp) in self.local_qps.drain() {
                let _ = backend.destroy_qp(qp);
            }
            if let Some(mut pool) = self.mr_pool.take() {
                let _ = pool.deregister(backend);
            }
            if let Some(cq) = self.cq.take() {
                let _ = backend.destroy_cq(cq);
            }
        }
    }
}

/// Remote-accessible memory region slice.
///
/// Works for both host `MrPool` buffers and GPU VRAM registered via `morze-gpu-rdma`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RemoteMrSlice {
    pub addr: u64,
    pub len: usize,
    pub rkey: u32,
}

impl RemoteMrSlice {
    /// Convert this slice to a wire [`RdmaDesc`] for `qp_id`.
    pub fn to_desc(&self, qp_id: u32) -> Result<RdmaDesc, SnodeClientError> {
        let len = u32::try_from(self.len).map_err(|_| {
            SnodeClientError::Submit(format!("RDMA slice length {} exceeds u32::MAX", self.len))
        })?;
        Ok(RdmaDesc {
            remote_addr: self.addr,
            rkey: self.rkey,
            len,
            qp_id,
        })
    }
}

fn write_key_desc_payload(buf: &mut Vec<u8>, pool_id: PoolId, chunk_id: ChunkId, desc: &RdmaDesc) {
    buf.clear();
    buf.reserve(RDMA_KEY_DESC_PAYLOAD_LEN);
    buf.extend_from_slice(&pool_id.to_le_bytes());
    buf.extend_from_slice(&chunk_id.to_le_bytes());
    buf.extend_from_slice(&desc.to_bytes());
}

fn write_offset_desc_payload(
    buf: &mut Vec<u8>,
    pool_id: PoolId,
    chunk_id: ChunkId,
    offset: u64,
    desc: &RdmaDesc,
) {
    buf.clear();
    buf.reserve(RDMA_OFFSET_DESC_PAYLOAD_LEN);
    buf.extend_from_slice(&pool_id.to_le_bytes());
    buf.extend_from_slice(&chunk_id.to_le_bytes());
    buf.extend_from_slice(&offset.to_le_bytes());
    buf.extend_from_slice(&desc.to_bytes());
}

fn decode_connect_reply(body: &[u8]) -> Result<(u32, RdmaEndpointInfo), SnodeClientError> {
    if body.len() < RDMA_CONNECT_REPLY_LEN {
        return Err(SnodeClientError::MalformedResponse(
            "OP_RDMA_CONNECT reply shorter than 36 bytes",
        ));
    }
    let qp_id = u32::from_le_bytes([body[0], body[1], body[2], body[3]]);
    let info = RdmaEndpointInfo::decode(&body[4..RDMA_CONNECT_REPLY_LEN]).map_err(|_| {
        SnodeClientError::MalformedResponse("invalid RdmaEndpointInfo in OP_RDMA_CONNECT reply")
    })?;
    Ok((qp_id, info))
}

impl SnodeClient {
    /// Attach an [`RdmaClientConfig`] using builder style.
    pub fn with_rdma(mut self, cfg: RdmaClientConfig) -> Self {
        self.enable_rdma(cfg);
        self
    }

    /// Return the configured [`RdmaClientConfig`], if RDMA is enabled.
    pub fn rdma_config(&self) -> Option<&RdmaClientConfig> {
        self.rdma_config.as_ref()
    }

    /// Return a shared reference to the live [`RdmaClientState`], if opened.
    pub fn rdma_state(&self) -> Option<&RdmaClientState> {
        self.rdma_state.as_ref()
    }

    /// Return a mutable reference to the live [`RdmaClientState`], if opened.
    pub fn rdma_state_mut(&mut self) -> Option<&mut RdmaClientState> {
        self.rdma_state.as_mut()
    }

    /// Return `true` when RDMA is configured and `payload_len` meets or exceeds
    /// the configured `threshold_bytes`.
    pub fn should_use_rdma(&self, payload_len: usize) -> bool {
        self.rdma_config
            .as_ref()
            .is_some_and(|cfg| payload_len >= cfg.threshold_bytes)
    }

    /// Enable or replace the client's [`RdmaClientConfig`].
    ///
    /// Attempts to open the verbs device immediately; if unavailable, keeps the
    /// config so subsequent RDMA ops retry lazily and report an explicit error.
    pub fn enable_rdma(&mut self, cfg: RdmaClientConfig) {
        self.rdma_state = RdmaClientState::open(cfg.clone()).ok();
        self.rdma_config = Some(cfg);
    }

    /// Encode an `OP_POOL_GET_RDMA` request payload:
    /// `[pool_id: u32 LE][chunk_id: 16B LE][RdmaDesc: 20B LE]`.
    pub fn encode_rdma_get_payload(
        pool_id: PoolId,
        chunk_id: ChunkId,
        desc: &RdmaDesc,
    ) -> [u8; RDMA_KEY_DESC_PAYLOAD_LEN] {
        let mut tmp = Vec::with_capacity(RDMA_KEY_DESC_PAYLOAD_LEN);
        write_key_desc_payload(&mut tmp, pool_id, chunk_id, desc);
        tmp.try_into()
            .expect("fixed RDMA key+desc payload length")
    }

    /// Encode an `OP_POOL_GET_RANGE_RDMA` request payload:
    /// `[pool_id: u32 LE][chunk_id: 16B LE][offset: u64 LE][RdmaDesc: 20B LE]`.
    pub fn encode_rdma_get_range_payload(
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        desc: &RdmaDesc,
    ) -> [u8; RDMA_OFFSET_DESC_PAYLOAD_LEN] {
        let mut tmp = Vec::with_capacity(RDMA_OFFSET_DESC_PAYLOAD_LEN);
        write_offset_desc_payload(&mut tmp, pool_id, chunk_id, offset, desc);
        tmp.try_into()
            .expect("fixed RDMA offset+desc payload length")
    }

    /// Encode an `OP_POOL_PUT_RDMA` request payload:
    /// `[pool_id: u32 LE][chunk_id: 16B LE][RdmaDesc: 20B LE]`.
    pub fn encode_rdma_put_payload(
        pool_id: PoolId,
        chunk_id: ChunkId,
        desc: &RdmaDesc,
    ) -> [u8; RDMA_KEY_DESC_PAYLOAD_LEN] {
        Self::encode_rdma_get_payload(pool_id, chunk_id, desc)
    }

    /// Encode an `OP_POOL_APPEND_RDMA` request payload:
    /// `[pool_id: u32 LE][chunk_id: 16B LE][offset: u64 LE][RdmaDesc: 20B LE]`.
    pub fn encode_rdma_append_payload(
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        desc: &RdmaDesc,
    ) -> [u8; RDMA_OFFSET_DESC_PAYLOAD_LEN] {
        Self::encode_rdma_get_range_payload(pool_id, chunk_id, offset, desc)
    }

    fn ensure_rdma_state(&mut self) -> Result<(), SnodeClientError> {
        let Some(cfg) = self.rdma_config.clone() else {
            return Err(SnodeClientError::Submit(
                "RDMA is not enabled on this SnodeClient".to_string(),
            ));
        };
        if self.rdma_state.is_none() {
            self.rdma_state = Some(RdmaClientState::open(cfg)?);
        }
        Ok(())
    }

    fn call_single_addr(
        &mut self,
        target: SessionKey,
        op: u8,
        epoch: u64,
        payload: &[u8],
        idempotent: bool,
    ) -> Result<Vec<u8>, SnodeClientError> {
        self.ensure_session(target, &[])?;
        self.mark_session_referenced(&target);
        let session = self.sessions.get_mut(&target).ok_or_else(|| {
            SnodeClientError::Submit("session missing during single-target RPC".to_string())
        })?;
        match poll_call(session, op, 0, epoch, payload, self.timeout_ms, idempotent) {
            Ok(body) => Ok(body),
            Err(RpcCallError::Submit(msg)) => Err(SnodeClientError::Submit(format!(
                "RPC op {op:#x} submit failed: {msg}"
            ))),
            Err(RpcCallError::Rpc { code, message }) => Err(SnodeClientError::Rpc { code, message }),
            Err(RpcCallError::Timeout(ms)) => {
                self.remove_session(&target);
                Err(SnodeClientError::Timeout(ms))
            }
            Err(RpcCallError::Handshake(msg)) => {
                self.remove_session(&target);
                Err(SnodeClientError::Handshake(msg))
            }
            Err(RpcCallError::UnexpectedReply(kind)) => Err(SnodeClientError::UnexpectedReply(kind)),
        }
    }

    fn send_rdma_connect(
        &mut self,
        target: SessionKey,
        local_info: &RdmaEndpointInfo,
    ) -> Result<(u32, RdmaEndpointInfo), SnodeClientError> {
        let epoch = self.map.map_epoch;
        let payload = local_info.to_bytes();
        let body = self.call_single_addr(target, OP_RDMA_CONNECT, epoch, &payload, false)?;
        decode_connect_reply(&body)
    }

    fn ensure_rdma_qp(&mut self, target: SessionKey) -> Result<u32, SnodeClientError> {
        self.ensure_rdma_state()?;
        if let Some((qp_id, _)) = self
            .rdma_state
            .as_ref()
            .and_then(|s| s.get_qp(&target))
        {
            return Ok(qp_id);
        }
        let (local_qp, local_info) = self
            .rdma_state
            .as_mut()
            .expect("rdma_state ensured above")
            .prepare_local_qp()?;
        let (qp_id, remote_info) = match self.send_rdma_connect(target, &local_info) {
            Ok(v) => v,
            Err(e) => {
                if let Some(state) = self.rdma_state.as_mut() {
                    state.destroy_local_qp(local_qp);
                }
                return Err(e);
            }
        };
        self.rdma_state
            .as_mut()
            .expect("rdma_state ensured above")
            .finalize_local_qp(target, local_qp, qp_id, remote_info)?;
        Ok(qp_id)
    }

    fn evict_rdma_qp(&mut self, target: &SessionKey) {
        if let Some(state) = self.rdma_state.as_mut() {
            state.evict_qp(target);
        }
    }

    /// Dispatch a single RDMA data-plane op across cached replica targets,
    /// establishing a per-replica QP so each `RdmaDesc` carries its target's
    /// own `qp_id`. Evicts only the specific replica QP on non-stale failure.
    #[allow(clippy::too_many_arguments)]
    fn dispatch_rdma_quorum(
        &mut self,
        op: u8,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: Option<u64>,
        mr: RemoteMrSlice,
        protection: &ProtectionSpec,
        need: usize,
        decode_len: bool,
        stop_at_quorum: bool,
    ) -> Result<(usize, u64), SnodeClientError> {
        self.ensure_rdma_state()?;
        let mut refreshed = false;

        loop {
            let cache_idx = self.resolve_cached_targets(pool_id, chunk_id, protection, need)?;
            let targets = self.placement_cache[cache_idx].1.clone();
            let epoch = self.map.map_epoch;
            let mut acked = 0usize;
            let mut max_len = 0u64;
            let mut stale = false;
            let mut priority_rpc_error: Option<(u16, String)> = None;
            let mut last_error = String::new();

            for target in targets {
                let qp_id = match self.ensure_rdma_qp(target) {
                    Ok(id) => id,
                    Err(e) => {
                        last_error = e.to_string();
                        continue;
                    }
                };
                let desc = mr.to_desc(qp_id)?;
                match offset {
                    Some(off) => write_offset_desc_payload(
                        &mut self.payload_scratch,
                        pool_id,
                        chunk_id,
                        off,
                        &desc,
                    ),
                    None => write_key_desc_payload(
                        &mut self.payload_scratch,
                        pool_id,
                        chunk_id,
                        &desc,
                    ),
                }
                let payload = std::mem::take(&mut self.payload_scratch);
                let call_res = self.call_single_addr(target, op, epoch, &payload, true);
                self.payload_scratch = payload;

                match call_res {
                    Ok(body) => {
                        acked += 1;
                        if decode_len {
                            let len = decode_u64_reply(&body)?;
                            if matches!(op, OP_POOL_GET_RDMA | OP_POOL_GET_RANGE_RDMA)
                                && len > mr.len as u64
                            {
                                return Err(SnodeClientError::MalformedResponse(
                                    "RDMA read reply length exceeds destination MR slice",
                                ));
                            }
                            max_len = max_len.max(len);
                        }
                        if stop_at_quorum && acked >= need {
                            return Ok((acked, max_len));
                        }
                    }
                    Err(SnodeClientError::Rpc { code, message }) => {
                        if code == CODE_STALE_EPOCH {
                            stale = true;
                            last_error = format!("stale epoch (code={code:#x})");
                        } else {
                            if matches!(code, CODE_SEALED | CODE_OFFSET_MISMATCH) {
                                priority_rpc_error = Some((code, message.clone()));
                            } else {
                                last_error = format!("RPC error {code:#x}: {message}");
                            }
                            self.evict_rdma_qp(&target);
                        }
                    }
                    Err(e) => {
                        last_error = e.to_string();
                        self.evict_rdma_qp(&target);
                    }
                }
            }

            if acked >= need {
                return Ok((acked, max_len));
            }
            if stale && !refreshed {
                refreshed = true;
                self.refresh_map()?;
                continue;
            }
            if let Some((code, message)) = priority_rpc_error {
                return Err(SnodeClientError::Rpc { code, message });
            }
            return Err(SnodeClientError::QuorumNotReached {
                acked,
                need,
                last_error,
                last_status_code: None,
            });
        }
    }

    /// Best-effort single-shard `OP_POOL_GET_RDMA` into a pre-registered host
    /// `MrPool` slot, copying the received bytes into a `Vec<u8>`.
    ///
    /// Returns `None` when RDMA is unavailable, the MR pool is exhausted, or the
    /// transfer fails with a fallback-eligible error so the caller can retry
    /// over UDP without failing the operation.
    pub(crate) fn try_rdma_get_to_vec(
        &mut self,
        target: SessionKey,
        pool_id: PoolId,
        chunk_id: ChunkId,
        epoch: u64,
    ) -> Option<Result<Vec<u8>, SnodeClientError>> {
        if !self
            .rdma_state
            .as_ref()
            .is_some_and(RdmaClientState::has_mr_pool)
        {
            return None;
        }
        let qp_id = match self.ensure_rdma_qp(target) {
            Ok(id) => id,
            Err(e) => {
                return if is_rdma_fallback_error(&e) {
                    None
                } else {
                    Some(Err(e))
                };
            }
        };
        let slot = self
            .rdma_state
            .as_mut()
            .and_then(RdmaClientState::mr_pool_mut)?
            .lease()
            .ok()?;
        let slot_cap = slot.len;
        let desc = match slot.remote_desc(slot_cap as u32, qp_id) {
            Ok(d) => d,
            Err(_) => {
                if let Some(pool) = self
                    .rdma_state
                    .as_mut()
                    .and_then(RdmaClientState::mr_pool_mut)
                {
                    let _ = pool.release(slot);
                }
                return None;
            }
        };
        write_key_desc_payload(&mut self.payload_scratch, pool_id, chunk_id, &desc);
        let payload = std::mem::take(&mut self.payload_scratch);
        let call_res = self.call_single_addr(target, OP_POOL_GET_RDMA, epoch, &payload, true);
        self.payload_scratch = payload;

        let out = match call_res {
            Ok(body) => match decode_u64_reply(&body) {
                Ok(len) if len <= slot_cap as u64 => {
                    let pool = self
                        .rdma_state
                        .as_mut()
                        .and_then(RdmaClientState::mr_pool_mut);
                    match pool {
                        Some(pool) => {
                            let data = pool.slot_slice(&slot)[..len as usize].to_vec();
                            let _ = pool.release(slot);
                            Some(Ok(data))
                        }
                        None => None,
                    }
                }
                Ok(_) | Err(_) => {
                    if let Some(pool) = self
                        .rdma_state
                        .as_mut()
                        .and_then(RdmaClientState::mr_pool_mut)
                    {
                        let _ = pool.release(slot);
                    }
                    self.evict_rdma_qp(&target);
                    None
                }
            },
            Err(e) => {
                if let Some(pool) = self
                    .rdma_state
                    .as_mut()
                    .and_then(RdmaClientState::mr_pool_mut)
                {
                    let _ = pool.release(slot);
                }
                if is_rdma_fallback_error(&e) {
                    self.evict_rdma_qp(&target);
                    None
                } else {
                    Some(Err(e))
                }
            }
        };
        out
    }

    /// Best-effort single-shard `OP_POOL_GET_RANGE_RDMA` into a pre-registered
    /// host `MrPool` slot, returning `None` to signal UDP fallback.
    pub(crate) fn try_rdma_get_range_to_vec(
        &mut self,
        target: SessionKey,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
        epoch: u64,
    ) -> Option<Result<Vec<u8>, SnodeClientError>> {
        if len == 0
            || !self.should_use_rdma(len as usize)
            || !self
                .rdma_state
                .as_ref()
                .is_some_and(|s| s.has_mr_pool_for(len as usize))
        {
            return None;
        }
        let qp_id = match self.ensure_rdma_qp(target) {
            Ok(id) => id,
            Err(e) => {
                return if is_rdma_fallback_error(&e) {
                    None
                } else {
                    Some(Err(e))
                };
            }
        };
        let slot = self
            .rdma_state
            .as_mut()
            .and_then(RdmaClientState::mr_pool_mut)?
            .lease()
            .ok()?;
        let desc = match slot.remote_desc(len, qp_id) {
            Ok(d) => d,
            Err(_) => {
                if let Some(pool) = self
                    .rdma_state
                    .as_mut()
                    .and_then(RdmaClientState::mr_pool_mut)
                {
                    let _ = pool.release(slot);
                }
                return None;
            }
        };
        write_offset_desc_payload(&mut self.payload_scratch, pool_id, chunk_id, offset, &desc);
        let payload = std::mem::take(&mut self.payload_scratch);
        let call_res =
            self.call_single_addr(target, OP_POOL_GET_RANGE_RDMA, epoch, &payload, true);
        self.payload_scratch = payload;

        match call_res {
            Ok(body) => match decode_u64_reply(&body) {
                Ok(got) if got <= len as u64 => {
                    let pool = self
                        .rdma_state
                        .as_mut()
                        .and_then(RdmaClientState::mr_pool_mut);
                    match pool {
                        Some(pool) => {
                            let data = pool.slot_slice(&slot)[..got as usize].to_vec();
                            let _ = pool.release(slot);
                            Some(Ok(data))
                        }
                        None => None,
                    }
                }
                Ok(_) | Err(_) => {
                    if let Some(pool) = self
                        .rdma_state
                        .as_mut()
                        .and_then(RdmaClientState::mr_pool_mut)
                    {
                        let _ = pool.release(slot);
                    }
                    self.evict_rdma_qp(&target);
                    None
                }
            },
            Err(e) => {
                if let Some(pool) = self
                    .rdma_state
                    .as_mut()
                    .and_then(RdmaClientState::mr_pool_mut)
                {
                    let _ = pool.release(slot);
                }
                if is_rdma_fallback_error(&e) {
                    self.evict_rdma_qp(&target);
                    None
                } else {
                    Some(Err(e))
                }
            }
        }
    }

    /// Best-effort single-shard `OP_POOL_PUT_RDMA` from a pre-registered host
    /// `MrPool` slot, returning `None` to signal UDP fallback.
    pub(crate) fn try_rdma_put_from_slice(
        &mut self,
        target: SessionKey,
        pool_id: PoolId,
        chunk_id: ChunkId,
        epoch: u64,
        data: &[u8],
    ) -> Option<Result<(), SnodeClientError>> {
        if data.is_empty()
            || !self.should_use_rdma(data.len())
            || !self
                .rdma_state
                .as_ref()
                .is_some_and(|s| s.has_mr_pool_for(data.len()))
        {
            return None;
        }
        let qp_id = match self.ensure_rdma_qp(target) {
            Ok(id) => id,
            Err(e) => {
                return if is_rdma_fallback_error(&e) {
                    None
                } else {
                    Some(Err(e))
                };
            }
        };
        let slot = self
            .rdma_state
            .as_mut()
            .and_then(RdmaClientState::mr_pool_mut)?
            .lease()
            .ok()?;
        let data_len = match u32::try_from(data.len()) {
            Ok(v) => v,
            Err(_) => {
                if let Some(pool) = self
                    .rdma_state
                    .as_mut()
                    .and_then(RdmaClientState::mr_pool_mut)
                {
                    let _ = pool.release(slot);
                }
                return None;
            }
        };
        let desc = match slot.remote_desc(data_len, qp_id) {
            Ok(d) => d,
            Err(_) => {
                if let Some(pool) = self
                    .rdma_state
                    .as_mut()
                    .and_then(RdmaClientState::mr_pool_mut)
                {
                    let _ = pool.release(slot);
                }
                return None;
            }
        };
        if let Some(pool) = self
            .rdma_state
            .as_mut()
            .and_then(RdmaClientState::mr_pool_mut)
        {
            pool.slot_slice_mut(&slot)[..data.len()].copy_from_slice(data);
        } else {
            return None;
        }

        write_key_desc_payload(&mut self.payload_scratch, pool_id, chunk_id, &desc);
        let payload = std::mem::take(&mut self.payload_scratch);
        let call_res = self.call_single_addr(target, OP_POOL_PUT_RDMA, epoch, &payload, true);
        self.payload_scratch = payload;

        if let Some(pool) = self
            .rdma_state
            .as_mut()
            .and_then(RdmaClientState::mr_pool_mut)
        {
            let _ = pool.release(slot);
        }
        match call_res {
            Ok(_) => Some(Ok(())),
            Err(e) => {
                if is_rdma_fallback_error(&e) {
                    self.evict_rdma_qp(&target);
                    None
                } else {
                    Some(Err(e))
                }
            }
        }
    }

    fn rdma_get_range_single(
        &mut self,
        target: SessionKey,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        dst: RemoteMrSlice,
        epoch: u64,
    ) -> Result<usize, SnodeClientError> {
        let qp_id = self.ensure_rdma_qp(target)?;
        let desc = dst.to_desc(qp_id)?;
        write_offset_desc_payload(&mut self.payload_scratch, pool_id, chunk_id, offset, &desc);
        let payload = std::mem::take(&mut self.payload_scratch);
        let call_res =
            self.call_single_addr(target, OP_POOL_GET_RANGE_RDMA, epoch, &payload, true);
        self.payload_scratch = payload;

        match call_res {
            Ok(body) => {
                let len = decode_u64_reply(&body)?;
                if len > dst.len as u64 {
                    return Err(SnodeClientError::MalformedResponse(
                        "RDMA range read reply length exceeds destination MR slice",
                    ));
                }
                Ok(len as usize)
            }
            Err(SnodeClientError::Rpc { code, message }) => {
                if code != CODE_STALE_EPOCH && code != shinkansen::rpc::dispatch::CODE_NOT_FOUND {
                    self.evict_rdma_qp(&target);
                }
                Err(SnodeClientError::Rpc { code, message })
            }
            Err(e) => {
                self.evict_rdma_qp(&target);
                Err(e)
            }
        }
    }

    /// Direct zero-copy RDMA read of healthy systematic data shards for
    /// `ProtectionSpec::Ec` or `ProtectionSpec::UniformLrc`.
    ///
    /// Probes the 16-byte `MZEC` header to determine `orig_len`, computes the
    /// touched data-shard byte spans, and RDMA-writes each span directly into
    /// `dst`. Returns `Err(SnodeClientError::RdmaFallbackRequired(_))` whenever
    /// the device is closed, placement is insufficient, header probing fails, or
    /// any required data shard cannot be fetched cleanly so callers can fall
    /// back to host-side EC/ULRC reconstruction.
    fn get_striped_into_mr(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: Option<u64>,
        dst: RemoteMrSlice,
        protection: &ProtectionSpec,
    ) -> Result<usize, SnodeClientError> {
        let (k, m) = match *protection {
            ProtectionSpec::Ec { k, m, .. } => (k, m),
            ProtectionSpec::UniformLrc { k, l, g, .. } => (k, g + l),
            ProtectionSpec::Replicate { .. } => {
                return Err(SnodeClientError::Submit(
                    "get_striped_into_mr called with ProtectionSpec::Replicate".to_string(),
                ));
            }
        };
        if self.rdma_state.is_none() {
            return Err(SnodeClientError::RdmaFallbackRequired(
                "RDMA device is not open".to_string(),
            ));
        }
        let need = k as usize;
        let total = k as usize + m as usize;
        let mut refreshed = false;

        loop {
            let cache_idx = self.resolve_cached_targets_with_refresh(
                pool_id,
                chunk_id,
                protection,
                need,
                &mut refreshed,
            )?;
            let addrs = self.placement_cache[cache_idx].1.clone();
            if addrs.len() < need {
                return Err(SnodeClientError::RdmaFallbackRequired(
                    "insufficient placement targets for direct striped RDMA".to_string(),
                ));
            }
            let epoch = self.map.map_epoch;

            let mut orig_len: Option<u64> = None;
            let mut stale = false;
            for (probe_idx, &addr) in addrs.iter().take(total).enumerate() {
                match self.call_get_range_addr(
                    addr,
                    pool_id,
                    chunk_id,
                    0,
                    MZEC_HEADER_LEN as u32,
                    epoch,
                ) {
                    Ok(hdr_bytes) => match parse_shard_header(&hdr_bytes) {
                        Ok(hdr) if hdr.k == k && hdr.m == m => {
                            if hdr.shard_idx as usize != probe_idx {
                                return Err(SnodeClientError::RdmaFallbackRequired(
                                    "striped shard placement mismatch; host reconstruction required"
                                        .to_string(),
                                ));
                            }
                            orig_len = Some(hdr.orig_len);
                            break;
                        }
                        _ => {}
                    },
                    Err(SnodeClientError::Rpc { code, .. }) if code == CODE_STALE_EPOCH => {
                        stale = true;
                    }
                    Err(_) => {}
                }
            }

            let Some(orig_len) = orig_len else {
                if stale && !refreshed {
                    refreshed = true;
                    self.refresh_map()?;
                    continue;
                }
                return Err(SnodeClientError::RdmaFallbackRequired(
                    "could not probe MZEC header for direct striped RDMA".to_string(),
                ));
            };

            let spans = compute_striped_mr_spans(orig_len, need, offset, dst)?;
            if spans.is_empty() {
                return Ok(0);
            }

            let mut total_written = 0usize;
            let mut retry_stale = false;
            for (shard_idx, range_off, sub_dst) in spans {
                match self.rdma_get_range_single(
                    addrs[shard_idx],
                    pool_id,
                    chunk_id,
                    range_off,
                    sub_dst,
                    epoch,
                ) {
                    Ok(got) if got == sub_dst.len => {
                        total_written += got;
                    }
                    Ok(got) => {
                        return Err(SnodeClientError::RdmaFallbackRequired(format!(
                            "data shard {shard_idx} direct RDMA short read ({got}/{}); host reconstruction required",
                            sub_dst.len
                        )));
                    }
                    Err(SnodeClientError::Rpc { code, .. })
                        if code == CODE_STALE_EPOCH && !refreshed =>
                    {
                        refreshed = true;
                        self.refresh_map()?;
                        retry_stale = true;
                        break;
                    }
                    Err(e) => {
                        return Err(SnodeClientError::RdmaFallbackRequired(format!(
                            "data shard {shard_idx} direct RDMA failed; host reconstruction required: {e}"
                        )));
                    }
                }
            }
            if retry_stale {
                continue;
            }
            return Ok(total_written);
        }
    }

    /// Probe `read_quorum(protection)` replicas for the optional 16-byte `MZVR`
    /// version header and return `(hdr_len, winning_targets, epoch)`.
    fn probe_replicated_rdma_winners(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
    ) -> Result<(usize, Vec<SessionKey>, u64), SnodeClientError> {
        let r_quorum = read_quorum(protection);
        let mut refreshed = false;
        loop {
            let cache_idx = self.resolve_cached_targets_with_refresh(
                pool_id,
                chunk_id,
                protection,
                r_quorum,
                &mut refreshed,
            )?;
            let targets = self.placement_cache[cache_idx].1.clone();
            let epoch = self.map.map_epoch;
            let mut probe_replies: Vec<(SessionKey, Vec<u8>)> = Vec::with_capacity(targets.len());
            let mut stale = false;
            let mut last_error = String::new();
            let mut last_status_code: Option<u16> = None;

            for target in targets {
                match self.call_get_range_addr(
                    target,
                    pool_id,
                    chunk_id,
                    0,
                    VERSION_HEADER_LEN as u32,
                    epoch,
                ) {
                    Ok(body) => {
                        probe_replies.push((target, body));
                        if probe_replies.len() >= r_quorum {
                            break;
                        }
                    }
                    Err(SnodeClientError::Rpc { code, message }) => {
                        last_status_code = Some(code);
                        if code == CODE_STALE_EPOCH {
                            stale = true;
                            last_error = format!("stale epoch (code={code:#x})");
                        } else {
                            last_error = SnodeClientError::Rpc { code, message }.to_string();
                        }
                    }
                    Err(e) => {
                        last_error = e.to_string();
                    }
                }
            }

            let reply_count = probe_replies.len();
            let is_not_found =
                last_status_code == Some(shinkansen::rpc::dispatch::CODE_NOT_FOUND);
            if reply_count < r_quorum
                && !refreshed
                && (stale || (reply_count == 0 && !is_not_found))
            {
                refreshed = true;
                self.refresh_map()?;
                continue;
            }
            if reply_count < r_quorum {
                if reply_count == 0 {
                    return Err(SnodeClientError::AllReplicasFailed {
                        chunk_id,
                        last_error,
                        last_status_code,
                    });
                }
                return Err(SnodeClientError::QuorumNotReached {
                    acked: reply_count,
                    need: r_quorum,
                    last_error,
                    last_status_code,
                });
            }

            let (hdr_len, winners) =
                select_range_probe_winners(&probe_replies).ok_or_else(|| {
                    SnodeClientError::AllReplicasFailed {
                        chunk_id,
                        last_error: "empty reply quorum".to_string(),
                        last_status_code,
                    }
                })?;
            return Ok((hdr_len, winners, epoch));
        }
    }

    fn rdma_get_full_single(
        &mut self,
        target: SessionKey,
        pool_id: PoolId,
        chunk_id: ChunkId,
        dst: RemoteMrSlice,
        epoch: u64,
    ) -> Result<usize, SnodeClientError> {
        let qp_id = self.ensure_rdma_qp(target)?;
        let desc = dst.to_desc(qp_id)?;
        write_key_desc_payload(&mut self.payload_scratch, pool_id, chunk_id, &desc);
        let payload = std::mem::take(&mut self.payload_scratch);
        let call_res = self.call_single_addr(target, OP_POOL_GET_RDMA, epoch, &payload, true);
        self.payload_scratch = payload;

        match call_res {
            Ok(body) => {
                let len = decode_u64_reply(&body)?;
                if len > dst.len as u64 {
                    return Err(SnodeClientError::MalformedResponse(
                        "RDMA read reply length exceeds destination MR slice",
                    ));
                }
                Ok(len as usize)
            }
            Err(SnodeClientError::Rpc { code, message }) => {
                if code != CODE_STALE_EPOCH && code != shinkansen::rpc::dispatch::CODE_NOT_FOUND {
                    self.evict_rdma_qp(&target);
                }
                Err(SnodeClientError::Rpc { code, message })
            }
            Err(e) => {
                self.evict_rdma_qp(&target);
                Err(e)
            }
        }
    }

    /// Issue `OP_POOL_GET_RDMA` so `snode` RDMA-writes the chunk directly into `dst`.
    ///
    /// For replicated pools, probes a read quorum (`R = n - w + 1`) for the
    /// optional 16-byte `MZVR` version header first, then fetches from a
    /// winning replica starting past the header so stale replicas never
    /// overwrite `dst` and version headers are never exposed in `dst`.
    /// For EC/ULRC pools, probes the `MZEC` header and RDMA-reads healthy data
    /// shard spans directly into `dst`, returning
    /// `Err(SnodeClientError::RdmaFallbackRequired(_))` if host reconstruction is
    /// required.
    pub fn get_into_mr(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        dst: RemoteMrSlice,
        protection: &ProtectionSpec,
    ) -> Result<usize, SnodeClientError> {
        if !matches!(protection, ProtectionSpec::Replicate { .. }) {
            return self.get_striped_into_mr(pool_id, chunk_id, None, dst, protection);
        }
        self.ensure_rdma_state()?;
        let mut refreshed = false;
        loop {
            let (hdr_len, winners, epoch) =
                self.probe_replicated_rdma_winners(pool_id, chunk_id, protection)?;
            let mut last_err = None;
            let mut retry_stale = false;
            for target in winners {
                let res = if hdr_len > 0 {
                    self.rdma_get_range_single(
                        target,
                        pool_id,
                        chunk_id,
                        hdr_len as u64,
                        dst,
                        epoch,
                    )
                } else {
                    self.rdma_get_full_single(target, pool_id, chunk_id, dst, epoch)
                };
                match res {
                    Ok(n) => return Ok(n),
                    Err(SnodeClientError::Rpc { code, .. })
                        if code == CODE_STALE_EPOCH && !refreshed =>
                    {
                        refreshed = true;
                        self.refresh_map()?;
                        retry_stale = true;
                        break;
                    }
                    Err(e) => last_err = Some(e),
                }
            }
            if retry_stale {
                continue;
            }
            return Err(last_err.unwrap_or_else(|| SnodeClientError::AllReplicasFailed {
                chunk_id,
                last_error: "all winning replicas failed RDMA read".to_string(),
                last_status_code: None,
            }));
        }
    }

    /// Issue `OP_POOL_GET_RANGE_RDMA` so `snode` RDMA-writes `[offset..offset+dst.len]` into `dst`.
    ///
    /// For replicated pools, probes a read quorum (`R = n - w + 1`) for the
    /// optional 16-byte `MZVR` version header first, adjusts `offset` past the
    /// header, and fetches from a winning replica verifying the reply length
    /// fits within `dst.len`. For EC/ULRC pools, probes the `MZEC` header and
    /// RDMA-reads only the touched data-shard spans into `dst`, returning
    /// `Err(SnodeClientError::RdmaFallbackRequired(_))` if host reconstruction is
    /// required.
    pub fn get_range_into_mr(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        dst: RemoteMrSlice,
        protection: &ProtectionSpec,
    ) -> Result<usize, SnodeClientError> {
        if !matches!(protection, ProtectionSpec::Replicate { .. }) {
            return self.get_striped_into_mr(pool_id, chunk_id, Some(offset), dst, protection);
        }
        self.ensure_rdma_state()?;
        let mut refreshed = false;
        loop {
            let (hdr_len, winners, epoch) =
                self.probe_replicated_rdma_winners(pool_id, chunk_id, protection)?;
            let raw_offset = offset.checked_add(hdr_len as u64).ok_or_else(|| {
                SnodeClientError::MalformedResponse("range offset overflow after version header")
            })?;
            let mut last_err = None;
            let mut retry_stale = false;
            for target in winners {
                match self.rdma_get_range_single(target, pool_id, chunk_id, raw_offset, dst, epoch)
                {
                    Ok(n) => return Ok(n),
                    Err(SnodeClientError::Rpc { code, .. })
                        if code == CODE_STALE_EPOCH && !refreshed =>
                    {
                        refreshed = true;
                        self.refresh_map()?;
                        retry_stale = true;
                        break;
                    }
                    Err(e) => last_err = Some(e),
                }
            }
            if retry_stale {
                continue;
            }
            return Err(last_err.unwrap_or_else(|| SnodeClientError::AllReplicasFailed {
                chunk_id,
                last_error: "all winning replicas failed RDMA range read".to_string(),
                last_status_code: None,
            }));
        }
    }

    /// Issue `OP_POOL_PUT_RDMA` so `snode` RDMA-reads chunk bytes directly from `src`.
    ///
    /// Fans out to all `n` replicas and returns the number that acknowledged.
    /// EC/ULRC pools require host-side parity encoding and return
    /// `Err(SnodeClientError::RdmaFallbackRequired(_))`.
    pub fn put_from_mr(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        src: RemoteMrSlice,
        protection: &ProtectionSpec,
    ) -> Result<usize, SnodeClientError> {
        if !matches!(protection, ProtectionSpec::Replicate { .. }) {
            return Err(SnodeClientError::RdmaFallbackRequired(
                "direct MR put only supports ProtectionSpec::Replicate; EC/ULRC requires host-side parity encoding".to_string(),
            ));
        }
        let need = write_quorum(protection);
        let (acked, _) = self.dispatch_rdma_quorum(
            OP_POOL_PUT_RDMA,
            pool_id,
            chunk_id,
            None,
            src,
            protection,
            need,
            false,
            false,
        )?;
        Ok(acked)
    }

    /// Issue `OP_POOL_APPEND_RDMA` so `snode` RDMA-reads append bytes directly from `src`.
    ///
    /// Fans out to all `n` replicas and returns the maximum confirmed chunk length.
    /// EC/ULRC pools require host-side parity encoding and return
    /// `Err(SnodeClientError::RdmaFallbackRequired(_))`.
    pub fn append_from_mr(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        src: RemoteMrSlice,
        protection: &ProtectionSpec,
    ) -> Result<u64, SnodeClientError> {
        if !matches!(protection, ProtectionSpec::Replicate { .. }) {
            return Err(SnodeClientError::RdmaFallbackRequired(
                "direct MR append only supports ProtectionSpec::Replicate; EC/ULRC requires host-side parity encoding".to_string(),
            ));
        }
        let need = write_quorum(protection);
        let (_, max_len) = self.dispatch_rdma_quorum(
            OP_POOL_APPEND_RDMA,
            pool_id,
            chunk_id,
            Some(offset),
            src,
            protection,
            need,
            true,
            false,
        )?;
        Ok(max_len)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rdma_config_defaults_and_new() {
        let cfg = RdmaClientConfig::default();
        assert_eq!(cfg.device, "mlx5_0");
        assert_eq!(cfg.gid_index, None);
        assert_eq!(cfg.threshold_bytes, DEFAULT_RDMA_THRESHOLD_BYTES);
        assert_eq!(cfg.mr_pool_slots, DEFAULT_RDMA_MR_POOL_SLOTS);
        assert_eq!(cfg.mr_slot_bytes, DEFAULT_RDMA_MR_SLOT_BYTES);

        let custom = RdmaClientConfig::new("rxe0");
        assert_eq!(custom.device, "rxe0");
        assert_eq!(custom.gid_index, None);
        assert_eq!(custom.threshold_bytes, DEFAULT_RDMA_THRESHOLD_BYTES);
    }

    #[test]
    fn remote_mr_slice_to_desc_validates_len() {
        let slice = RemoteMrSlice {
            addr: 0xDEAD_BEEF_0000,
            len: 4096,
            rkey: 0x1234_5678,
        };
        let desc = slice.to_desc(9).unwrap();
        assert_eq!(desc.remote_addr, 0xDEAD_BEEF_0000);
        assert_eq!(desc.len, 4096);
        assert_eq!(desc.rkey, 0x1234_5678);
        assert_eq!(desc.qp_id, 9);

        let huge = RemoteMrSlice {
            addr: 0x1000,
            len: (u32::MAX as usize) + 1,
            rkey: 1,
        };
        assert!(matches!(huge.to_desc(0), Err(SnodeClientError::Submit(_))));
    }

    #[test]
    fn encode_rdma_get_and_put_payload_layout() {
        let pool_id: PoolId = 7;
        let chunk_id: ChunkId = 0x0102_0304_0506_0708_090A_0B0C_0D0E_0F10;
        let desc = RdmaDesc {
            remote_addr: 0x1122_3344_5566_7788,
            rkey: 0xAABB_CCDD,
            len: 65_536,
            qp_id: 3,
        };

        let get_buf = SnodeClient::encode_rdma_get_payload(pool_id, chunk_id, &desc);
        let put_buf = SnodeClient::encode_rdma_put_payload(pool_id, chunk_id, &desc);
        assert_eq!(get_buf, put_buf);
        assert_eq!(get_buf.len(), RDMA_KEY_DESC_PAYLOAD_LEN);
        assert_eq!(u32::from_le_bytes(get_buf[0..4].try_into().unwrap()), pool_id);
        assert_eq!(
            ChunkId::from_le_bytes(get_buf[4..20].try_into().unwrap()),
            chunk_id
        );
        assert_eq!(RdmaDesc::decode(&get_buf[20..40]).unwrap(), desc);

        let mut scratch = Vec::new();
        write_key_desc_payload(&mut scratch, pool_id, chunk_id, &desc);
        assert_eq!(scratch.as_slice(), &get_buf);
    }

    #[test]
    fn encode_rdma_get_range_and_append_payload_layout() {
        let pool_id: PoolId = 11;
        let chunk_id: ChunkId = 0x1020_3040_5060_7080_90A0_B0C0_D0E0_F001;
        let offset: u64 = 128 * 1024;
        let desc = RdmaDesc {
            remote_addr: 0xCAFE_BABE_1234_5678,
            rkey: 0x0011_2233,
            len: 32_768,
            qp_id: 5,
        };

        let range_buf =
            SnodeClient::encode_rdma_get_range_payload(pool_id, chunk_id, offset, &desc);
        let append_buf =
            SnodeClient::encode_rdma_append_payload(pool_id, chunk_id, offset, &desc);
        assert_eq!(range_buf, append_buf);
        assert_eq!(range_buf.len(), RDMA_OFFSET_DESC_PAYLOAD_LEN);
        assert_eq!(
            u32::from_le_bytes(range_buf[0..4].try_into().unwrap()),
            pool_id
        );
        assert_eq!(
            ChunkId::from_le_bytes(range_buf[4..20].try_into().unwrap()),
            chunk_id
        );
        assert_eq!(
            u64::from_le_bytes(range_buf[20..28].try_into().unwrap()),
            offset
        );
        assert_eq!(RdmaDesc::decode(&range_buf[28..48]).unwrap(), desc);

        let mut scratch = Vec::new();
        write_offset_desc_payload(&mut scratch, pool_id, chunk_id, offset, &desc);
        assert_eq!(scratch.as_slice(), &range_buf);
    }

    #[test]
    fn rdma_client_state_qp_eviction_and_error_paths() {
        let mut state = RdmaClientState::new_unopened(RdmaClientConfig::new("nonexistent_rdma0"));
        let key1: SessionKey = ("127.0.0.1:9001".parse().unwrap(), 0);
        let key2: SessionKey = ("127.0.0.1:9002".parse().unwrap(), 1);
        let ep1 = RdmaEndpointInfo {
            qpn: 101,
            psn: 0,
            gid: [0u8; 16],
            lid: 0,
            mtu: 4096,
            gid_index: 0,
            transport: RdmaTransport::RoceV2,
        };
        let ep2 = RdmaEndpointInfo { qpn: 202, ..ep1 };

        assert_eq!(state.qp_count(), 0);
        state.insert_qp(key1, 7, ep1);
        state.insert_qp(key2, 8, ep2);
        assert_eq!(state.qp_count(), 2);
        assert_eq!(state.get_qp(&key1), Some((7, ep1)));

        let evicted = state.evict_qp(&key1);
        assert_eq!(evicted, Some((7, ep1)));
        assert_eq!(state.get_qp(&key1), None);
        assert_eq!(state.qp_count(), 1);
        assert_eq!(state.evict_qp(&key1), None);

        // Unopened state returns explicit Submit error when preparing a QP.
        let err = state.prepare_local_qp().unwrap_err();
        assert!(matches!(err, SnodeClientError::Submit(_)));

        // Opening a nonexistent RDMA device returns explicit Submit error.
        let open_err = RdmaClientState::open(RdmaClientConfig::new("nonexistent_rdma0"))
            .err()
            .expect("missing device must fail");
        assert!(matches!(open_err, SnodeClientError::Submit(_)));

        // Connect reply decoding rejects short buffers and round-trips valid payloads.
        assert!(matches!(
            decode_connect_reply(&[0u8; 8]),
            Err(SnodeClientError::MalformedResponse(_))
        ));
        let mut raw = Vec::with_capacity(RDMA_CONNECT_REPLY_LEN);
        raw.extend_from_slice(&42u32.to_le_bytes());
        raw.extend_from_slice(&ep2.to_bytes());
        assert_eq!(decode_connect_reply(&raw).unwrap(), (42, ep2));
    }

    #[test]
    fn is_rdma_fallback_error_classification() {
        assert!(!is_rdma_fallback_error(&SnodeClientError::Rpc {
            code: CODE_STALE_EPOCH,
            message: "stale".into(),
        }));
        assert!(!is_rdma_fallback_error(&SnodeClientError::Rpc {
            code: shinkansen::rpc::dispatch::CODE_NOT_FOUND,
            message: "missing".into(),
        }));
        assert!(!is_rdma_fallback_error(&SnodeClientError::Rpc {
            code: CODE_SEALED,
            message: "sealed".into(),
        }));
        assert!(!is_rdma_fallback_error(&SnodeClientError::Rpc {
            code: CODE_OFFSET_MISMATCH,
            message: "offset".into(),
        }));

        assert!(is_rdma_fallback_error(&SnodeClientError::Rpc {
            code: 0x0002,
            message: "rdma failed".into(),
        }));
        assert!(is_rdma_fallback_error(&SnodeClientError::Rpc {
            code: shinkansen::rpc::dispatch::CODE_UNKNOWN_OP,
            message: "unknown op".into(),
        }));
        assert!(is_rdma_fallback_error(&SnodeClientError::Submit(
            "submit".into()
        )));
        assert!(is_rdma_fallback_error(&SnodeClientError::Timeout(500)));
        assert!(is_rdma_fallback_error(&SnodeClientError::Handshake(
            "hs".into()
        )));
        assert!(is_rdma_fallback_error(
            &SnodeClientError::MalformedResponse("bad")
        ));
        assert!(is_rdma_fallback_error(&SnodeClientError::UnexpectedReply(
            "wrong"
        )));
        assert!(is_rdma_fallback_error(
            &SnodeClientError::RdmaFallbackRequired("fallback".into())
        ));
    }

    #[test]
    fn compute_striped_mr_spans_full_and_range_and_errors() {
        let base = RemoteMrSlice {
            addr: 0x10_0000,
            len: 16,
            rkey: 0x77,
        };
        // Non-multiple orig_len=10 across k=3 -> shard_len=4 ([0..4), [4..8), [8..10)).
        let full = compute_striped_mr_spans(10, 3, None, base).unwrap();
        assert_eq!(full.len(), 3);
        assert_eq!(full[0], (0, MZEC_HEADER_LEN as u64, RemoteMrSlice { addr: 0x10_0000, len: 4, rkey: 0x77 }));
        assert_eq!(full[1], (1, MZEC_HEADER_LEN as u64, RemoteMrSlice { addr: 0x10_0004, len: 4, rkey: 0x77 }));
        assert_eq!(full[2], (2, MZEC_HEADER_LEN as u64, RemoteMrSlice { addr: 0x10_0008, len: 2, rkey: 0x77 }));

        // Single-shard range [1..3) inside shard 0.
        let single_dst = RemoteMrSlice { addr: 0x20_0000, len: 2, rkey: 0x88 };
        let single = compute_striped_mr_spans(10, 3, Some(1), single_dst).unwrap();
        assert_eq!(single, vec![(0, MZEC_HEADER_LEN as u64 + 1, single_dst)]);

        // Cross-shard range [3..6) spanning shard 0 [3..4) and shard 1 [0..2).
        let cross_dst = RemoteMrSlice { addr: 0x30_0000, len: 3, rkey: 0x99 };
        let cross = compute_striped_mr_spans(10, 3, Some(3), cross_dst).unwrap();
        assert_eq!(
            cross,
            vec![
                (0, MZEC_HEADER_LEN as u64 + 3, RemoteMrSlice { addr: 0x30_0000, len: 1, rkey: 0x99 }),
                (1, MZEC_HEADER_LEN as u64, RemoteMrSlice { addr: 0x30_0001, len: 2, rkey: 0x99 }),
            ]
        );

        // Out-of-range offset returns empty spans.
        assert!(compute_striped_mr_spans(10, 3, Some(10), cross_dst).unwrap().is_empty());

        // Destination too small for full read returns Submit error.
        let tiny = RemoteMrSlice { addr: 0x40_0000, len: 9, rkey: 1 };
        assert!(matches!(
            compute_striped_mr_spans(10, 3, None, tiny),
            Err(SnodeClientError::Submit(_))
        ));

        // Destination address overflow returns Submit error.
        let overflow_dst = RemoteMrSlice { addr: u64::MAX, len: 4, rkey: 1 };
        assert!(matches!(
            compute_striped_mr_spans(10, 3, Some(3), overflow_dst),
            Err(SnodeClientError::Submit(_))
        ));
    }

    #[test]
    fn direct_mr_put_and_append_reject_ec_and_ulrc() {
        let anchor = cnode::wire::Anchor {
            cluster_uuid: 1,
            peers: vec![cnode::wire::AnchorPeer {
                id: 1,
                addr: "127.0.0.1:9001".to_string(),
            }],
            auth_token: None,
        };
        let mut client = SnodeClient::from_map_for_test(&anchor, cnode::map::ClusterMap::new(1));
        let mr = RemoteMrSlice {
            addr: 0x1000,
            len: 4096,
            rkey: 1,
        };
        let ec = ProtectionSpec::Ec {
            k: 5,
            m: 2,
            stripe_unit: 4096,
        };
        let ulrc = ProtectionSpec::UniformLrc {
            k: 4,
            l: 2,
            g: 1,
            stripe_unit: 4096,
        };
        assert!(matches!(
            client.put_from_mr(1, 1, mr, &ec),
            Err(SnodeClientError::RdmaFallbackRequired(_))
        ));
        assert!(matches!(
            client.append_from_mr(1, 1, 0, mr, &ec),
            Err(SnodeClientError::RdmaFallbackRequired(_))
        ));
        assert!(matches!(
            client.put_from_mr(1, 1, mr, &ulrc),
            Err(SnodeClientError::RdmaFallbackRequired(_))
        ));
        assert!(matches!(
            client.append_from_mr(1, 1, 0, mr, &ulrc),
            Err(SnodeClientError::RdmaFallbackRequired(_))
        ));
        assert!(matches!(
            client.get_into_mr(1, 1, mr, &ec),
            Err(SnodeClientError::RdmaFallbackRequired(_))
        ));
        assert!(matches!(
            client.get_range_into_mr(1, 1, 0, mr, &ulrc),
            Err(SnodeClientError::RdmaFallbackRequired(_))
        ));
    }

    #[test]
    fn mock_rdma_scatter_gather_striped_get_range_healthy_and_degraded() {
        use morze_ec::{encode_stripe, reconstruct_ulrc_local_shard, UniformCauchyLrcCodec};
        use morze_rdma::mock::{MockFault, MockRdmaBackend};
        use morze_rdma::{
            MrPool, QpInitConfig, RdmaBackend, WcStatus, DEFAULT_MR_ACCESS,
        };

        let (k, l, g) = (4u8, 2u8, 1u8);
        let codec = UniformCauchyLrcCodec::new(k, l, g).expect("ulrc codec");
        let payload: Vec<u8> = (0..1000u32).map(|i| (i * 37 % 251) as u8).collect();
        let encoded = encode_stripe(&codec, &payload).expect("encode");
        let orig_len = payload.len() as u64;

        let mut backend = MockRdmaBackend::new();
        let cq = backend.create_cq(32, false).expect("create_cq");
        let qp = backend
            .create_qp(cq, cq, &QpInitConfig::default())
            .expect("create_qp");
        backend
            .modify_qp_init(qp, 1, 0, DEFAULT_MR_ACCESS)
            .expect("init");
        let ep = RdmaEndpointInfo {
            transport: RdmaTransport::RoceV2,
            qpn: qp.qpn,
            psn: 0,
            lid: 0,
            gid: [0; 16],
            gid_index: 0,
            mtu: 4096,
        };
        backend.modify_qp_rtr(qp, 1, &ep, 0).expect("rtr");
        backend.modify_qp_rts(qp, 0, 14, 7, 7, 8).expect("rts");

        // Destination MR simulating a caller-owned/GPU buffer receiving scatter-gather spans.
        let mut dst_pool =
            MrPool::new(&mut backend, 2048, 1, DEFAULT_MR_ACCESS).expect("dst pool");
        let dst_slot = dst_pool.lease().expect("dst slot");

        // Source MR holding each encoded shard on the "server".
        let shard_size = encoded[0].len();
        let mut src_pool =
            MrPool::new(&mut backend, shard_size, encoded.len(), DEFAULT_MR_ACCESS)
                .expect("src pool");
        let mut src_slots = Vec::new();
        src_pool
            .lease_n(encoded.len(), &mut src_slots)
            .expect("lease src slots");
        for (i, slot) in src_slots.iter().enumerate() {
            src_pool.slot_slice_mut(slot)[..encoded[i].len()].copy_from_slice(&encoded[i]);
        }

        // Cross-shard range [100..650) touching multiple data shards.
        let req_off = 100u64;
        let req_len = 550usize;
        let dst_mr = RemoteMrSlice {
            addr: dst_slot.info.addr,
            len: req_len,
            rkey: dst_slot.info.rkey,
        };
        let spans =
            compute_striped_mr_spans(orig_len, k as usize, Some(req_off), dst_mr).expect("spans");
        assert!(spans.len() >= 2, "expected cross-shard spans");

        // Healthy scatter-gather: simulate server RDMA_WRITE into each span offset,
        // including mlx5/irdma byte_len == 0 quirk on signaled RDMA_WRITE completions.
        let mut wcs = Vec::new();
        for (wr_idx, &(shard_idx, remote_off, sub_dst)) in spans.iter().enumerate() {
            let payload_slice = SnodeClient::encode_rdma_get_range_payload(
                1,
                42,
                remote_off,
                &sub_dst.to_desc(qp.id).expect("desc"),
            );
            assert_eq!(payload_slice.len(), RDMA_OFFSET_DESC_PAYLOAD_LEN);
            backend
                .post_rdma_write(
                    qp,
                    wr_idx as u64 + 1,
                    &src_slots[shard_idx].info,
                    remote_off as usize,
                    sub_dst.len,
                    &sub_dst.to_desc(qp.id).expect("desc"),
                    true,
                )
                .expect("post_rdma_write");
        }
        let n = backend.poll_cq_into(cq, &mut wcs, 16).expect("poll_cq");
        assert_eq!(n, spans.len());
        for wc in &wcs {
            assert_eq!(wc.status, WcStatus::Success);
            // MockRdmaBackend faithfully reports byte_len == 0 on RDMA_WRITE like mlx5/irdma.
            assert_eq!(wc.byte_len, 0);
        }
        assert_eq!(
            &dst_pool.slot_slice(&dst_slot)[..req_len],
            &payload[req_off as usize..req_off as usize + req_len]
        );

        // Degraded scatter-gather: poison the first span with RemAccessErr while
        // keeping healthy shards intact in the destination MR, then recover ONLY the
        // failed shard via ULRC local-XOR and copy it into its span offset.
        dst_pool.slot_slice_mut(&dst_slot)[..req_len].fill(0);
        let failed_pos = 0usize;
        let failed_shard_idx = spans[failed_pos].0;
        let mut failed_spans = Vec::new();
        for (pos, &(shard_idx, remote_off, sub_dst)) in spans.iter().enumerate() {
            if pos == failed_pos {
                backend
                    .inject_fault(qp, MockFault::RemAccessErr)
                    .expect("inject fault");
            }
            backend
                .post_rdma_write(
                    qp,
                    100 + pos as u64,
                    &src_slots[shard_idx].info,
                    remote_off as usize,
                    sub_dst.len,
                    &sub_dst.to_desc(qp.id).expect("desc"),
                    true,
                )
                .expect("post_rdma_write degraded");
        }
        let n = backend.poll_cq_into(cq, &mut wcs, 16).expect("poll_cq degraded");
        assert_eq!(n, spans.len());
        for (pos, wc) in wcs.iter().enumerate() {
            if pos == failed_pos {
                assert_eq!(wc.status, WcStatus::RemAccessErr);
                failed_spans.push(spans[pos]);
            } else {
                assert_eq!(wc.status, WcStatus::Success);
            }
        }
        assert_eq!(failed_spans.len(), 1);

        // Reconstruct only the failed shard using ULRC local-group XOR helpers.
        let helper_indices = codec.local_helpers_for(failed_shard_idx);
        let helpers: Vec<(usize, &[u8])> = helper_indices
            .iter()
            .map(|&h| (h, encoded[h].as_slice()))
            .collect();
        let recovered =
            reconstruct_ulrc_local_shard(&codec, failed_shard_idx, &helpers).expect("local xor");
        let (_, remote_off, sub_dst) = failed_spans[0];
        let dst_off = (sub_dst.addr - dst_slot.info.addr) as usize;
        dst_pool.slot_slice_mut(&dst_slot)[dst_off..dst_off + sub_dst.len]
            .copy_from_slice(&recovered[remote_off as usize..remote_off as usize + sub_dst.len]);

        assert_eq!(
            &dst_pool.slot_slice(&dst_slot)[..req_len],
            &payload[req_off as usize..req_off as usize + req_len]
        );

        src_pool.release_n(&mut src_slots).expect("release src");
        dst_pool.release(dst_slot).expect("release dst");
        src_pool.deregister(&mut backend).expect("dereg src");
        dst_pool.deregister(&mut backend).expect("dereg dst");
        backend.destroy_qp(qp).expect("destroy qp");
        backend.destroy_cq(cq).expect("destroy cq");
    }
}
