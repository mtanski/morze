//! Opt-in RDMA data-plane helpers for [`SnodeClient`].

use std::collections::HashMap;
use std::time::Duration;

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
use shinkansen::rpc::dispatch::{Event, Reply};

use crate::{
    decode_u64_reply, now_ms, open_session, read_quorum, write_quorum, SessionKey, SnodeClient,
    SnodeClientError, CODE_OFFSET_MISMATCH, CODE_SEALED, CODE_STALE_EPOCH, POLL_SLEEP_US,
    POLL_SPIN_ITERS, POLL_YIELD_ITERS,
};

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
        if let std::collections::hash_map::Entry::Vacant(e) = self.sessions.entry(target) {
            let session = open_session(target.0, target.1, self.port_per_lane)?;
            e.insert(session);
        }
        let deadline_ms = now_ms().saturating_add(self.timeout_ms);
        let mut req_id: Option<u64> = None;
        let mut spin_iters = 0usize;
        let mut yield_iters = 0usize;

        loop {
            let now = now_ms();
            let Some(session) = self.sessions.get_mut(&target) else {
                return Err(SnodeClientError::Submit(
                    "session missing during single-target RPC".to_string(),
                ));
            };
            if req_id.is_none() {
                match session.submit_small(
                    op,
                    0,
                    epoch,
                    payload,
                    self.timeout_ms,
                    now,
                    idempotent,
                ) {
                    Ok(id) => req_id = Some(id),
                    Err(shinkansen::client::session::SubmitError::Handshake)
                    | Err(shinkansen::client::session::SubmitError::NoCredit) => {}
                    Err(e) => {
                        return Err(SnodeClientError::Submit(format!(
                            "RPC op {op:#x} submit failed: {e:?}"
                        )));
                    }
                }
            }
            for event in session.poll(now) {
                match event {
                    Event::HandshakeFailed { reason } => {
                        self.sessions.remove(&target);
                        return Err(SnodeClientError::Handshake(format!("{reason:?}")));
                    }
                    Event::Completed { request_id, reply } if req_id == Some(request_id) => {
                        return match reply {
                            Reply::Ok { body } => Ok(body.to_vec()),
                            Reply::Err { code, message } => {
                                Err(SnodeClientError::Rpc { code, message })
                            }
                            Reply::Chunk { .. } | Reply::ChunkErr { .. } => {
                                Err(SnodeClientError::UnexpectedReply("chunk"))
                            }
                        };
                    }
                    Event::TimedOut { request_id, .. } if req_id == Some(request_id) => {
                        self.sessions.remove(&target);
                        return Err(SnodeClientError::Timeout(self.timeout_ms));
                    }
                    _ => {}
                }
            }
            if now >= deadline_ms {
                self.sessions.remove(&target);
                return Err(SnodeClientError::Timeout(self.timeout_ms));
            }
            if spin_iters < POLL_SPIN_ITERS {
                spin_iters += 1;
                std::hint::spin_loop();
            } else if yield_iters < POLL_YIELD_ITERS {
                yield_iters += 1;
                std::thread::yield_now();
            } else {
                std::thread::sleep(Duration::from_micros(POLL_SLEEP_US));
            }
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
                            max_len = max_len.max(decode_u64_reply(&body)?);
                        }
                        if acked >= need {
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
            });
        }
    }

    /// Issue `OP_POOL_GET_RDMA` so `snode` RDMA-writes the chunk directly into `dst`.
    ///
    /// Returns the maximum byte length confirmed across the read quorum.
    pub fn get_into_mr(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        dst: RemoteMrSlice,
        protection: &ProtectionSpec,
    ) -> Result<usize, SnodeClientError> {
        let need = read_quorum(protection);
        let (_, max_len) = self.dispatch_rdma_quorum(
            OP_POOL_GET_RDMA,
            pool_id,
            chunk_id,
            None,
            dst,
            protection,
            need,
            true,
        )?;
        Ok(max_len as usize)
    }

    /// Issue `OP_POOL_GET_RANGE_RDMA` so `snode` RDMA-writes `[offset..offset+dst.len]` into `dst`.
    ///
    /// Returns the maximum byte length confirmed across the read quorum.
    pub fn get_range_into_mr(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        dst: RemoteMrSlice,
        protection: &ProtectionSpec,
    ) -> Result<usize, SnodeClientError> {
        let need = read_quorum(protection);
        let (_, max_len) = self.dispatch_rdma_quorum(
            OP_POOL_GET_RANGE_RDMA,
            pool_id,
            chunk_id,
            Some(offset),
            dst,
            protection,
            need,
            true,
        )?;
        Ok(max_len as usize)
    }

    /// Issue `OP_POOL_PUT_RDMA` so `snode` RDMA-reads chunk bytes directly from `src`.
    ///
    /// Returns the number of replicas that acknowledged the write quorum.
    pub fn put_from_mr(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        src: RemoteMrSlice,
        protection: &ProtectionSpec,
    ) -> Result<usize, SnodeClientError> {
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
        )?;
        Ok(acked)
    }

    /// Issue `OP_POOL_APPEND_RDMA` so `snode` RDMA-reads append bytes directly from `src`.
    ///
    /// Returns the maximum confirmed chunk length across the write quorum.
    pub fn append_from_mr(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        src: RemoteMrSlice,
        protection: &ProtectionSpec,
    ) -> Result<u64, SnodeClientError> {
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
}
