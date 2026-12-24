//! Opt-in RDMA data-plane client state, wire codecs, and WC error handling.

use std::collections::HashMap;
use std::net::IpAddr;
use std::path::Path;

use cnode::map::{ChunkId, PoolId, ProtectionSpec};
use morze_ec::{stripe_range_shard_spans, MZEC_HEADER_LEN};
use morze_rdma::verbs::VerbsBackend;
use morze_rdma::wire::{RdmaDesc, RdmaEndpointInfo, RdmaTransport};
use morze_rdma::{
    discover_gid_index_for_netdev_in, CqHandle, MrPool, QpHandle, QpInitConfig, RdmaBackend,
    WcStatus, WorkCompletion, MR_ACCESS_REMOTE_WRITE,
};

use crate::{SessionKey, SnodeClientError, CODE_OFFSET_MISMATCH, CODE_SEALED, CODE_STALE_EPOCH};

/// Read-only client MR and QP access flags: client receive buffers only grant
/// server-initiated `RDMA_WRITE` (GET / GET_RANGE), never `RDMA_READ` or atomics.
pub(crate) const CLIENT_RECV_MR_ACCESS: u32 = MR_ACCESS_REMOTE_WRITE;

/// Wire error code returned by `snode` on RDMA backend/transfer failures.
pub const CODE_RDMA_FAILED: u16 = 0x0002;
/// Wire error code returned by `snode` when a chunk exceeds the remote MR length.
pub const CODE_BUFFER_TOO_SMALL: u16 = 0x0015;
/// Wire error code returned by `snode` when an `MZEC` shard header does not match expected geometry or index.
pub const CODE_SHARD_MISMATCH: u16 = 0x0016;

/// Default threshold in bytes at which callers may prefer RDMA over UDP.
pub const DEFAULT_RDMA_THRESHOLD_BYTES: usize = 64 * 1024;
/// Default number of pre-registered MR pool slots.
pub const DEFAULT_RDMA_MR_POOL_SLOTS: usize = 64;
/// Default size of each pre-registered MR pool slot in bytes.
pub const DEFAULT_RDMA_MR_SLOT_BYTES: usize = 1024 * 1024;
/// Default client completion queue depth.
pub const DEFAULT_RDMA_CQ_DEPTH: u32 = 128;
/// Default maximum number of concurrent implicit host-RAM RDMA operations.
pub const DEFAULT_RDMA_MAX_OUTSTANDING_OPS: usize = 16;
/// Default maximum total bytes of concurrent implicit host-RAM RDMA operations (16 MiB).
pub const DEFAULT_RDMA_MAX_OUTSTANDING_BYTES: usize = 16 * 1024 * 1024;

/// Policy controlling whether host-RAM reads automatically use RDMA.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RdmaHostMode {
    /// Automatically accelerate host-RAM reads `>= threshold_bytes` over RDMA
    /// within `max_outstanding_ops` / `max_outstanding_bytes` guardrails,
    /// falling back transparently to Shinkansen UDP otherwise.
    Auto,
    /// Disable implicit host-RAM RDMA; only explicit caller-supplied
    /// [`RemoteMrSlice`] calls use RDMA.
    Manual,
}

/// Serialized length of `OP_POOL_GET_RDMA` request payloads:
/// `[pool_id: u32 LE][chunk_id: 16B LE][RdmaDesc: 20B LE]`.
pub const RDMA_KEY_DESC_PAYLOAD_LEN: usize = 4 + 16 + RdmaDesc::ENCODED_LEN;
/// Serialized length of `OP_POOL_GET_RANGE_RDMA` request payloads:
/// `[pool_id: u32 LE][chunk_id: 16B LE][offset: u64 LE][RdmaDesc: 20B LE]`.
pub const RDMA_OFFSET_DESC_PAYLOAD_LEN: usize = 4 + 16 + 8 + RdmaDesc::ENCODED_LEN;
/// Serialized length of `OP_POOL_GET_SHARD_RDMA` request payloads:
/// `[pool_id: u32 LE][chunk_id: 16B LE][payload_offset: u64 LE][k: u8][m: u8][shard_idx: u8][flags: u8][RdmaDesc: 20B LE]`.
pub const RDMA_SHARD_DESC_PAYLOAD_LEN: usize = 4 + 16 + 8 + 4 + RdmaDesc::ENCODED_LEN;
/// Serialized length of `OP_POOL_GET_RDMA` / `OP_POOL_GET_RANGE_RDMA` reply payloads:
/// `[ver_epoch: u64 LE][ver_seq: u32 LE][len: u64 LE]`.
pub const RDMA_GET_REPLY_LEN: usize = 8 + 4 + 8;
/// Serialized length of `OP_POOL_GET_SHARD_RDMA` reply payloads:
/// `[ver_epoch: u64 LE][ver_seq: u32 LE][len: u64 LE][orig_len: u64 LE]`.
pub const RDMA_SHARD_GET_REPLY_LEN: usize = 8 + 4 + 8 + 8;
/// Serialized length of `OP_RDMA_CONNECT` reply payload: `[qp_id: u32 LE][RdmaEndpointInfo: 32B]`.
pub(crate) const RDMA_CONNECT_REPLY_LEN: usize = 4 + RdmaEndpointInfo::ENCODED_LEN;

/// Return `true` when an error from an RDMA data-plane attempt should trigger
/// transparent fallback to UDP (or host-side reconstruction for striped reads)
/// rather than immediately surfacing to the caller.
pub fn is_rdma_fallback_error(err: &SnodeClientError) -> bool {
    match err {
        SnodeClientError::Rpc { code, .. } => !matches!(
            *code,
            CODE_STALE_EPOCH
                | shinkansen::rpc::dispatch::CODE_NOT_FOUND
                | CODE_SEALED
                | CODE_OFFSET_MISMATCH
                | CODE_BUFFER_TOO_SMALL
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
        | SnodeClientError::Ec(_)
        | SnodeClientError::UnsupportedProtection(_)
        | SnodeClientError::TooManyPeers(_) => false,
    }
}

/// Return `true` when an RPC error code represents an RDMA transport/backend
/// failure that warrants evicting the cached queue pair.
#[inline]
pub fn should_evict_qp_on_rpc_error(code: u16) -> bool {
    code == CODE_RDMA_FAILED
}

/// Return `true` when a work-completion status poisons the queue pair and
/// requires evicting/resetting it.
#[inline]
pub fn is_fatal_wc_status(status: WcStatus) -> bool {
    matches!(
        status,
        WcStatus::WrFlushErr
            | WcStatus::RemInvReqErr
            | WcStatus::RemAccessErr
            | WcStatus::RetryExcErr
            | WcStatus::RnrRetryExcErr
            | WcStatus::LocQpOpErr
            | WcStatus::LocProtErr
            | WcStatus::RemOpErr
            | WcStatus::BadRespErr
    )
}

/// Validate a client-side work completion.
///
/// Never inspects `wc.byte_len` for `RDMA_WRITE` completions (per IB spec and
/// `mlx5`/`irdma` behavior, `byte_len` is `0` / undefined). Evicts `target`'s
/// cached QP when `wc.status` is fatal (including `WrFlushErr` and `RemInvReqErr`).
pub fn handle_wc_completion(
    state: &mut RdmaClientState,
    target: &SessionKey,
    wc: &WorkCompletion,
) -> Result<(), SnodeClientError> {
    if wc.status == WcStatus::Success {
        return Ok(());
    }
    if is_fatal_wc_status(wc.status) {
        state.evict_qp(target);
    }
    Err(SnodeClientError::Submit(format!(
        "RDMA work completion error on qp {} wr_id {}: {:?}",
        wc.qp_num, wc.wr_id, wc.status
    )))
}

/// Client-side RDMA configuration for `snode` data-plane transfers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RdmaClientConfig {
    pub device: String,
    pub port: u8,
    pub netdev: Option<String>,
    pub bind_ip: Option<IpAddr>,
    pub gid_index: Option<u8>,
    pub threshold_bytes: usize,
    pub mr_pool_slots: usize,
    pub mr_slot_bytes: usize,
    pub host_mode: RdmaHostMode,
    pub max_outstanding_ops: usize,
    pub max_outstanding_bytes: usize,
}

impl RdmaClientConfig {
    /// Construct a config targeting `device` with sensible pool and guardrail defaults.
    pub fn new(device: impl Into<String>) -> Self {
        Self {
            device: device.into(),
            port: 1,
            netdev: None,
            bind_ip: None,
            gid_index: None,
            threshold_bytes: DEFAULT_RDMA_THRESHOLD_BYTES,
            mr_pool_slots: DEFAULT_RDMA_MR_POOL_SLOTS,
            mr_slot_bytes: DEFAULT_RDMA_MR_SLOT_BYTES,
            host_mode: RdmaHostMode::Auto,
            max_outstanding_ops: DEFAULT_RDMA_MAX_OUTSTANDING_OPS,
            max_outstanding_bytes: DEFAULT_RDMA_MAX_OUTSTANDING_BYTES,
        }
    }

    /// Set the host-RAM RDMA mode (`Auto` vs `Manual`).
    pub fn with_host_mode(mut self, mode: RdmaHostMode) -> Self {
        self.host_mode = mode;
        self
    }

    /// Disable implicit host-RAM RDMA (equivalent to `with_host_mode(RdmaHostMode::Manual)`).
    pub fn manual_only(mut self) -> Self {
        self.host_mode = RdmaHostMode::Manual;
        self
    }

    /// Override the minimum payload size in bytes for automatic host-RAM RDMA reads.
    pub fn with_threshold_bytes(mut self, bytes: usize) -> Self {
        self.threshold_bytes = bytes;
        self
    }

    /// Override the pre-registered host `MrPool` shape (`slots == 0` skips host pool allocation).
    pub fn with_mr_pool(mut self, slots: usize, slot_bytes: usize) -> Self {
        self.mr_pool_slots = slots;
        self.mr_slot_bytes = slot_bytes;
        self
    }

    /// Override the maximum concurrent implicit host-RAM RDMA operations.
    pub fn with_max_outstanding_ops(mut self, ops: usize) -> Self {
        self.max_outstanding_ops = ops;
        self
    }

    /// Override the maximum total bytes across concurrent implicit host-RAM RDMA operations.
    pub fn with_max_outstanding_bytes(mut self, bytes: usize) -> Self {
        self.max_outstanding_bytes = bytes;
        self
    }

    /// Set the InfiniBand/RoCE port number (1-indexed; defaults to `1`).
    pub fn with_port(mut self, port: u8) -> Self {
        self.port = port;
        self
    }

    /// Set an optional netdev name filter for sysfs GID discovery.
    pub fn with_netdev(mut self, netdev: impl Into<String>) -> Self {
        self.netdev = Some(netdev.into());
        self
    }

    /// Set the local IP used for sysfs GID discovery when `gid_index` is `None`.
    pub fn with_bind_ip(mut self, bind_ip: IpAddr) -> Self {
        self.bind_ip = Some(bind_ip);
        self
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
    outstanding_ops: usize,
    outstanding_bytes: usize,
}

impl RdmaClientState {
    /// Open the configured RDMA device, create a completion queue, and register
    /// the client host `MrPool`.
    pub fn open(cfg: RdmaClientConfig) -> Result<Self, SnodeClientError> {
        let mut backend = VerbsBackend::open(&cfg.device, cfg.port).map_err(|e| {
            SnodeClientError::Submit(format!(
                "failed to open RDMA device '{}': {e}",
                cfg.device
            ))
        })?;
        let gid_index = match cfg.gid_index {
            Some(idx) => idx,
            None => {
                let bind_ip = cfg.bind_ip.ok_or_else(|| {
                    SnodeClientError::Submit(
                        "RDMA gid_index is None and no bind_ip was provided for GID discovery"
                            .to_string(),
                    )
                })?;
                discover_gid_index_for_netdev_in(
                    Path::new("/sys/class/infiniband"),
                    &cfg.device,
                    cfg.port,
                    bind_ip,
                    cfg.netdev.as_deref(),
                )
                .map_err(|e| {
                    SnodeClientError::Submit(format!(
                        "failed to discover GID index on '{}': {e}",
                        cfg.device
                    ))
                })?
            }
        };
        let cq = backend
            .create_cq(DEFAULT_RDMA_CQ_DEPTH, false)
            .map_err(|e| SnodeClientError::Submit(format!("failed to create RDMA CQ: {e}")))?;
        let mr_pool = if cfg.mr_pool_slots == 0 {
            None
        } else {
            match MrPool::new(
                &mut backend,
                cfg.mr_slot_bytes,
                cfg.mr_pool_slots,
                CLIENT_RECV_MR_ACCESS,
            ) {
                Ok(pool) => Some(pool),
                Err(e) => {
                    let _ = backend.destroy_cq(cq);
                    return Err(SnodeClientError::Submit(format!(
                        "failed to register RDMA MrPool: {e}"
                    )));
                }
            }
        };
        Ok(Self {
            backend: Some(backend),
            mr_pool,
            cq: Some(cq),
            cfg,
            gid_index,
            qps: HashMap::new(),
            local_qps: HashMap::new(),
            outstanding_ops: 0,
            outstanding_bytes: 0,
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
            outstanding_ops: 0,
            outstanding_bytes: 0,
        }
    }

    /// Attempt to reserve guardrail budget for an implicit host-RAM RDMA read.
    ///
    /// Returns `false` if `host_mode != RdmaHostMode::Auto`, `ops == 0`, or
    /// either `max_outstanding_ops` / `max_outstanding_bytes` would be exceeded.
    pub fn try_acquire_host_budget(&mut self, ops: usize, bytes: usize) -> bool {
        if self.cfg.host_mode != RdmaHostMode::Auto || ops == 0 {
            return false;
        }
        let next_ops = self.outstanding_ops.saturating_add(ops);
        let next_bytes = self.outstanding_bytes.saturating_add(bytes);
        if next_ops > self.cfg.max_outstanding_ops || next_bytes > self.cfg.max_outstanding_bytes {
            return false;
        }
        self.outstanding_ops = next_ops;
        self.outstanding_bytes = next_bytes;
        true
    }

    /// Release previously acquired implicit host-RAM RDMA guardrail budget.
    pub fn release_host_budget(&mut self, ops: usize, bytes: usize) {
        self.outstanding_ops = self.outstanding_ops.saturating_sub(ops);
        self.outstanding_bytes = self.outstanding_bytes.saturating_sub(bytes);
    }

    /// Current number of outstanding implicit host-RAM RDMA operations.
    pub fn outstanding_ops(&self) -> usize {
        self.outstanding_ops
    }

    /// Current total bytes across outstanding implicit host-RAM RDMA operations.
    pub fn outstanding_bytes(&self) -> usize {
        self.outstanding_bytes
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

    pub(crate) fn cached_qps(&self) -> Vec<(SessionKey, u32)> {
        self.qps
            .iter()
            .map(|(&key, &(qp_id, _))| (key, qp_id))
            .collect()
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

    pub(crate) fn prepare_local_qp(&mut self) -> Result<(QpHandle, RdmaEndpointInfo), SnodeClientError> {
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
            .query_gid(self.cfg.port, self.gid_index)
            .map_err(|e| SnodeClientError::Submit(format!("RDMA query_gid failed: {e}")))?;
        let lid = backend
            .query_port_lid(self.cfg.port)
            .map_err(|e| SnodeClientError::Submit(format!("RDMA query_port_lid failed: {e}")))?;
        let qp_cfg = backend.capabilities().clamp_qp_config(&QpInitConfig::default());
        let mtu = backend.capabilities().active_mtu;
        let qp = backend
            .create_qp(cq, cq, &qp_cfg)
            .map_err(|e| SnodeClientError::Submit(format!("RDMA create_qp failed: {e}")))?;
        if let Err(e) = backend.modify_qp_init(qp, self.cfg.port, 0, CLIENT_RECV_MR_ACCESS) {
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

    pub(crate) fn finalize_local_qp(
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
            .modify_qp_rtr(qp, self.cfg.port, &remote, self.gid_index)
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

    pub(crate) fn destroy_local_qp(&mut self, qp: QpHandle) {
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

pub(crate) fn write_key_desc_payload(
    buf: &mut Vec<u8>,
    pool_id: PoolId,
    chunk_id: ChunkId,
    desc: &RdmaDesc,
) {
    buf.clear();
    buf.reserve(RDMA_KEY_DESC_PAYLOAD_LEN);
    buf.extend_from_slice(&pool_id.to_le_bytes());
    buf.extend_from_slice(&chunk_id.to_le_bytes());
    buf.extend_from_slice(&desc.to_bytes());
}

pub(crate) fn write_offset_desc_payload(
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

#[allow(clippy::too_many_arguments)]
pub(crate) fn write_shard_desc_payload(
    buf: &mut Vec<u8>,
    pool_id: PoolId,
    chunk_id: ChunkId,
    payload_offset: u64,
    k: u8,
    m: u8,
    shard_idx: u8,
    desc: &RdmaDesc,
) {
    buf.clear();
    buf.reserve(RDMA_SHARD_DESC_PAYLOAD_LEN);
    buf.extend_from_slice(&pool_id.to_le_bytes());
    buf.extend_from_slice(&chunk_id.to_le_bytes());
    buf.extend_from_slice(&payload_offset.to_le_bytes());
    buf.push(k);
    buf.push(m);
    buf.push(shard_idx);
    buf.push(0); // flags
    buf.extend_from_slice(&desc.to_bytes());
}

pub(crate) fn decode_connect_reply(body: &[u8]) -> Result<(u32, RdmaEndpointInfo), SnodeClientError> {
    if body.len() != RDMA_CONNECT_REPLY_LEN {
        return Err(SnodeClientError::MalformedResponse(
            "OP_RDMA_CONNECT reply must be exactly 36 bytes",
        ));
    }
    let qp_id = u32::from_le_bytes([body[0], body[1], body[2], body[3]]);
    let info = RdmaEndpointInfo::decode(&body[4..RDMA_CONNECT_REPLY_LEN]).map_err(|_| {
        SnodeClientError::MalformedResponse("invalid RdmaEndpointInfo in OP_RDMA_CONNECT reply")
    })?;
    Ok((qp_id, info))
}

/// Decode a 20-byte `OP_POOL_GET_RDMA` / `OP_POOL_GET_RANGE_RDMA` reply:
/// `[ver_epoch: u64 LE][ver_seq: u32 LE][len: u64 LE]`.
pub fn decode_rdma_get_reply(body: &[u8]) -> Result<((u64, u32), u64), SnodeClientError> {
    if body.len() != RDMA_GET_REPLY_LEN {
        return Err(SnodeClientError::MalformedResponse(
            "RDMA GET reply must be exactly 20 bytes",
        ));
    }
    let epoch = u64::from_le_bytes(body[0..8].try_into().unwrap());
    let seq = u32::from_le_bytes(body[8..12].try_into().unwrap());
    let len = u64::from_le_bytes(body[12..20].try_into().unwrap());
    Ok(((epoch, seq), len))
}

/// Decode a 28-byte `OP_POOL_GET_SHARD_RDMA` reply:
/// `[ver_epoch: u64 LE][ver_seq: u32 LE][len: u64 LE][orig_len: u64 LE]`.
pub fn decode_rdma_shard_get_reply(
    body: &[u8],
) -> Result<((u64, u32), u64, u64), SnodeClientError> {
    if body.len() != RDMA_SHARD_GET_REPLY_LEN {
        return Err(SnodeClientError::MalformedResponse(
            "RDMA shard GET reply must be exactly 28 bytes",
        ));
    }
    let epoch = u64::from_le_bytes(body[0..8].try_into().unwrap());
    let seq = u32::from_le_bytes(body[8..12].try_into().unwrap());
    let len = u64::from_le_bytes(body[12..20].try_into().unwrap());
    let orig_len = u64::from_le_bytes(body[20..28].try_into().unwrap());
    Ok(((epoch, seq), len, orig_len))
}

/// Outcome of a concurrent zero-copy striped RDMA read (`EC` or `UniformLrc`).
#[derive(Debug, PartialEq, Eq)]
pub enum StripedRdmaOutcome {
    /// Every requested data-shard span succeeded with matching versions.
    Complete(usize),
    /// At least one span succeeded and at least one span failed or had a
    /// version mismatch; callers can reconstruct only the unhealthy spans.
    Partial {
        orig_len: u64,
        /// `(shard_idx, remote_offset, dst_offset, len)`
        spans: Vec<(usize, u64, usize, usize)>,
        healthy_mask: Vec<bool>,
        addrs: Vec<SessionKey>,
        epoch: u64,
    },
}

/// One extent read slice submitted to [`crate::SnodeClient::get_extents_into_mr_pipelined`].
#[derive(Clone, Debug)]
pub struct RdmaExtentReadReq {
    pub pool_id: PoolId,
    pub chunk_id: ChunkId,
    pub chunk_offset: u64,
    pub dst: RemoteMrSlice,
    pub protection: ProtectionSpec,
    /// Optional known logical chunk length (for unshared sealed `DataExtent`s
    /// with `chunk_offset == 0`) to skip the `MZEC` header probe RTT.
    pub orig_len_hint: Option<u64>,
}

/// Per-extent outcome returned by [`crate::SnodeClient::get_extents_into_mr_pipelined`].
#[derive(Debug)]
pub enum RdmaExtentReadOutcome {
    /// All bytes for this extent were DMA'd directly into `req.dst`.
    Complete(usize),
    /// Some data-shard spans of an EC/ULRC extent succeeded and others failed;
    /// callers can reconstruct only the missing spans via CPU recovery.
    PartialStriped(StripedRdmaOutcome),
}

pub(crate) fn validate_vec_max_len(max_len: usize, slot_len: usize) -> Result<(), SnodeClientError> {
    if max_len > slot_len {
        return Err(SnodeClientError::RdmaFallbackRequired(
            "MR pool slot smaller than requested max_len".to_string(),
        ));
    }
    Ok(())
}

/// Compute per-data-shard `(shard_idx, remote_offset, dst_subslice)` tuples for
/// a direct zero-copy EC/ULRC striped RDMA read into `dst`.
pub(crate) fn compute_striped_mr_spans(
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

pub(crate) fn check_span_version(
    expected: &mut Option<(u64, u32)>,
    got: (u64, u32),
) -> Result<(), SnodeClientError> {
    match *expected {
        None => {
            *expected = Some(got);
            Ok(())
        }
        Some(prev) if prev == got => Ok(()),
        Some(prev) => Err(SnodeClientError::RdmaFallbackRequired(format!(
            "striped shard version mismatch across spans ({prev:?} vs {got:?}); host reconstruction required"
        ))),
    }
}

/// Select the index of the winning replica reply by maximum `(ver_epoch, ver_seq, len)`.
pub fn select_highest_rdma_version(replies: &[((u64, u32), u64)]) -> Option<usize> {
    let mut best: Option<(usize, (u64, u32, u64))> = None;
    for (idx, &((epoch, seq), len)) in replies.iter().enumerate() {
        let key = (epoch, seq, len);
        if best.is_none_or(|(_, best_key)| key > best_key) {
            best = Some((idx, key));
        }
    }
    best.map(|(idx, _)| idx)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SnodeClient;

    #[test]
    fn rdma_config_and_reply_codecs() {
        let cfg = RdmaClientConfig::default();
        assert_eq!(cfg.device, "mlx5_0");
        assert_eq!(cfg.gid_index, None);
        assert_eq!(cfg.threshold_bytes, DEFAULT_RDMA_THRESHOLD_BYTES);

        let desc = RdmaDesc {
            remote_addr: 0x1122_3344_5566_7788,
            rkey: 0xAABB_CCDD,
            len: 65_536,
            qp_id: 3,
        };
        let get_buf = SnodeClient::encode_rdma_get_payload(7, 42, &desc);
        assert_eq!(get_buf.len(), RDMA_KEY_DESC_PAYLOAD_LEN);
        assert_eq!(RdmaDesc::decode(&get_buf[20..40]).unwrap(), desc);

        let range_buf = SnodeClient::encode_rdma_get_range_payload(11, 99, 4096, &desc);
        assert_eq!(range_buf.len(), RDMA_OFFSET_DESC_PAYLOAD_LEN);

        let mut reply = [0u8; RDMA_GET_REPLY_LEN];
        reply[0..8].copy_from_slice(&9u64.to_le_bytes());
        reply[8..12].copy_from_slice(&5u32.to_le_bytes());
        reply[12..20].copy_from_slice(&1024u64.to_le_bytes());
        assert_eq!(decode_rdma_get_reply(&reply).unwrap(), ((9, 5), 1024));
        assert!(decode_rdma_get_reply(&reply[..19]).is_err());
        assert!(decode_rdma_get_reply(&[0u8; 8]).is_err());
    }

    #[test]
    fn fatal_wc_status_evicts_qp_and_ignores_write_byte_len() {
        let mut state = RdmaClientState::new_unopened(RdmaClientConfig::new("mock0"));
        let key: SessionKey = ("127.0.0.1:9001".parse().unwrap(), 0);
        let ep = RdmaEndpointInfo {
            qpn: 101,
            psn: 0,
            gid: [0u8; 16],
            lid: 0,
            mtu: 4096,
            gid_index: 0,
            transport: RdmaTransport::RoceV2,
        };

        for fatal in [WcStatus::WrFlushErr, WcStatus::RemInvReqErr, WcStatus::RemAccessErr] {
            state.insert_qp(key, 7, ep);
            let wc = WorkCompletion {
                wr_id: 1,
                status: fatal,
                opcode: 0,
                byte_len: 0,
                qp_num: 101,
            };
            assert!(handle_wc_completion(&mut state, &key, &wc).is_err());
            assert_eq!(state.get_qp(&key), None, "status {fatal:?} must evict QP");
        }

        state.insert_qp(key, 8, ep);
        let ok_zero_len = WorkCompletion {
            wr_id: 2,
            status: WcStatus::Success,
            opcode: 0,
            byte_len: 0,
            qp_num: 101,
        };
        assert!(handle_wc_completion(&mut state, &key, &ok_zero_len).is_ok());
        assert_eq!(state.get_qp(&key), Some((8, ep)));
    }

    #[test]
    fn rpc_error_qp_eviction_policy_and_connect_reply_exact_len() {
        assert!(should_evict_qp_on_rpc_error(CODE_RDMA_FAILED));
        for app_code in [
            CODE_STALE_EPOCH,
            shinkansen::rpc::dispatch::CODE_NOT_FOUND,
            CODE_SEALED,
            CODE_OFFSET_MISMATCH,
            CODE_BUFFER_TOO_SMALL,
            shinkansen::rpc::dispatch::CODE_OVERLOADED,
            shinkansen::rpc::dispatch::CODE_RESOURCE_EXHAUSTED,
            0x0004,
        ] {
            assert!(
                !should_evict_qp_on_rpc_error(app_code),
                "app-level code {app_code:#x} must not evict healthy QP"
            );
        }

        let ep = RdmaEndpointInfo {
            qpn: 7,
            psn: 0,
            gid: [0u8; 16],
            lid: 0,
            mtu: 4096,
            gid_index: 1,
            transport: RdmaTransport::RoceV2,
        };
        let mut raw = Vec::with_capacity(RDMA_CONNECT_REPLY_LEN + 1);
        raw.extend_from_slice(&42u32.to_le_bytes());
        raw.extend_from_slice(&ep.to_bytes());
        assert_eq!(decode_connect_reply(&raw).unwrap(), (42, ep));
        raw.push(0xFF);
        assert!(decode_connect_reply(&raw).is_err());
        assert!(decode_connect_reply(&raw[..RDMA_CONNECT_REPLY_LEN - 1]).is_err());
    }

    #[test]
    fn vec_max_len_rejects_larger_than_slot() {
        assert!(validate_vec_max_len(1024, 1024).is_ok());
        assert!(validate_vec_max_len(512, 1024).is_ok());
        assert!(matches!(
            validate_vec_max_len(1025, 1024),
            Err(SnodeClientError::RdmaFallbackRequired(_))
        ));
    }

    #[test]
    fn rdma_config_with_port_and_netdev() {
        let default_cfg = RdmaClientConfig::default();
        assert_eq!(default_cfg.port, 1);
        assert_eq!(default_cfg.netdev, None);

        let cfg = RdmaClientConfig::new("mlx5_1")
            .with_port(2)
            .with_netdev("eth1.100");
        assert_eq!(cfg.device, "mlx5_1");
        assert_eq!(cfg.port, 2);
        assert_eq!(cfg.netdev.as_deref(), Some("eth1.100"));
    }

    #[test]
    fn cached_qps_returns_entries_and_evicts_cleanly() {
        let mut state = RdmaClientState::new_unopened(RdmaClientConfig::new("mock0"));
        let k1: SessionKey = ("127.0.0.1:9001".parse().unwrap(), 0);
        let k2: SessionKey = ("127.0.0.1:9002".parse().unwrap(), 1);
        let ep = RdmaEndpointInfo {
            qpn: 11,
            psn: 0,
            gid: [0u8; 16],
            lid: 0,
            mtu: 4096,
            gid_index: 0,
            transport: RdmaTransport::RoceV2,
        };
        state.insert_qp(k1, 10, ep);
        state.insert_qp(k2, 20, ep);
        let mut cached = state.cached_qps();
        cached.sort_by_key(|&(_, qp_id)| qp_id);
        assert_eq!(cached, vec![(k1, 10), (k2, 20)]);
        state.evict_qp(&k1);
        assert_eq!(state.cached_qps(), vec![(k2, 20)]);
    }

    #[test]
    fn host_rdma_mode_and_outstanding_guardrails() {
        let auto_cfg = RdmaClientConfig::new("mock0")
            .with_max_outstanding_ops(3)
            .with_max_outstanding_bytes(8192)
            .with_threshold_bytes(1024)
            .with_mr_pool(0, 4096);
        assert_eq!(auto_cfg.host_mode, RdmaHostMode::Auto);
        assert_eq!(auto_cfg.threshold_bytes, 1024);
        assert_eq!(auto_cfg.mr_pool_slots, 0);
        assert_eq!(auto_cfg.mr_slot_bytes, 4096);

        let mut auto_state = RdmaClientState::new_unopened(auto_cfg);
        assert!(!auto_state.try_acquire_host_budget(0, 1024));
        assert!(auto_state.try_acquire_host_budget(2, 4096));
        assert_eq!(auto_state.outstanding_ops(), 2);
        assert_eq!(auto_state.outstanding_bytes(), 4096);
        // Exceeds max_outstanding_ops (2 + 2 > 3)
        assert!(!auto_state.try_acquire_host_budget(2, 1024));
        // Exceeds max_outstanding_bytes (4096 + 5000 > 8192)
        assert!(!auto_state.try_acquire_host_budget(1, 5000));
        // Fits within both caps
        assert!(auto_state.try_acquire_host_budget(1, 4096));
        assert_eq!(auto_state.outstanding_ops(), 3);
        assert_eq!(auto_state.outstanding_bytes(), 8192);
        auto_state.release_host_budget(3, 8192);
        assert_eq!(auto_state.outstanding_ops(), 0);
        assert_eq!(auto_state.outstanding_bytes(), 0);

        let manual_cfg = RdmaClientConfig::new("mock0").manual_only();
        assert_eq!(manual_cfg.host_mode, RdmaHostMode::Manual);
        let mut manual_state = RdmaClientState::new_unopened(manual_cfg);
        assert!(!manual_state.try_acquire_host_budget(1, 1024));
    }
}
