//! Opt-in lane-owned RDMA data plane.
//!
//! Each lane reactor thread owns one `RdmaLane<B>` wrapping its mutable state
//! in `UnsafeCell` with zero locks or cross-thread atomics on the per-lane hot
//! path (mirroring `ExtentFs`).
//!
//! At startup the lane registers:
//! - the backing region of a `laneio::FixedReadPool` once as an `ibv_mr`
//!   (for zero-copy `RDMA_WRITE` GET/GET_RANGE responses), and
//! - a small lane-private `MrPool` bounce MR (used only when GET/GET_RANGE
//!   bytes do not originate from `FixedReadPool`, e.g. `--mem` tests).
//!
//! RDMA is read-only (`OP_POOL_GET_RDMA` / `OP_POOL_GET_RANGE_RDMA`).
//! All writes (`PUT` / `APPEND`) go through Shinkansen so `snode` never
//! reserves large pinned write-staging buffers.

mod ops;
mod qp;

pub(crate) use ops::verify_shard_header;

use std::cell::UnsafeCell;
use std::net::IpAddr;
use std::path::Path;
use std::sync::Arc;

use laneio::FixedReadPool;
use morze_rdma::verbs::VerbsBackend;
use morze_rdma::wire::{RdmaDesc, RdmaTransport};
use morze_rdma::{
    discover_gid_index_for_netdev_in, MrPool, QpInitConfig, RdmaBackend, RdmaError, WcStatus,
    MR_ACCESS_LOCAL_ONLY,
};
use shinkansen::bearer::Bearer;
use shinkansen::client::Session;
use shinkansen::rpc::dispatch::HandlerOutcome;

use crate::cluster_caps::LaneEpochFence;
use crate::pool_table::PoolChunkTable;
use crate::{FsBackend, TicketOutcome, CODE_BAD_REQUEST};

/// Serialized length of `OP_POOL_GET_RDMA` request payloads:
/// `[pool_id: u32 LE][chunk_id: 16B LE][RdmaDesc: 20B LE]`.
pub const RDMA_KEY_DESC_LEN: usize = 4 + 16 + RdmaDesc::ENCODED_LEN;
/// Serialized length of `OP_POOL_GET_RANGE_RDMA` request payloads:
/// `[pool_id: u32 LE][chunk_id: 16B LE][offset: u64 LE][RdmaDesc: 20B LE]`.
pub const RDMA_OFFSET_DESC_LEN: usize = 4 + 16 + 8 + RdmaDesc::ENCODED_LEN;
/// Serialized length of `OP_POOL_GET_SHARD_RDMA` request payloads:
/// `[pool_id: u32 LE][chunk_id: 16B LE][payload_offset: u64 LE][k: u8][m: u8][shard_idx: u8][flags: u8][RdmaDesc: 20B LE]`.
pub const RDMA_SHARD_DESC_LEN: usize = 4 + 16 + 8 + 4 + RdmaDesc::ENCODED_LEN;
/// Serialized length of `OP_POOL_GET_RDMA` / `OP_POOL_GET_RANGE_RDMA` reply payloads:
/// `[ver_epoch: u64 LE][ver_seq: u32 LE][len: u64 LE]`.
pub const RDMA_GET_REPLY_LEN: usize = 8 + 4 + 8;
/// Serialized length of `OP_POOL_GET_SHARD_RDMA` reply payloads:
/// `[ver_epoch: u64 LE][ver_seq: u32 LE][len: u64 LE][orig_len: u64 LE]`.
pub const RDMA_SHARD_GET_REPLY_LEN: usize = 8 + 4 + 8 + 8;

/// Wire error code for malformed RDMA control/data requests.
pub const CODE_RDMA_BAD_REQUEST: u16 = CODE_BAD_REQUEST;
/// Wire error code for RDMA backend/transfer failures.
pub const CODE_RDMA_FAILED: u16 = 0x0002;
/// Wire error code returned when a chunk exceeds the client's remote MR buffer length.
pub const CODE_BUFFER_TOO_SMALL: u16 = 0x0015;
/// Wire error code returned when an `MZEC` shard header does not match the expected geometry or index.
pub const CODE_SHARD_MISMATCH: u16 = 0x0016;

/// Default completion queue depth per lane.
pub const DEFAULT_CQ_DEPTH: u32 = 256;
/// Default fallback bounce MR slot size (1 MiB) for non-`FixedReadPool` GET reads.
pub const DEFAULT_STAGING_SLOT_SIZE: usize = 1024 * 1024;
/// Default number of fallback bounce MR slots per lane (4 MiB/lane).
pub const DEFAULT_STAGING_SLOT_COUNT: usize = 4;
/// Maximum number of active RC QPs allowed per lane.
pub const MAX_QPS_PER_LANE: usize = 512;

/// Encode a 20-byte RDMA GET / GET_RANGE reply:
/// `[ver_epoch: u64 LE][ver_seq: u32 LE][len: u64 LE]`.
#[inline]
pub fn encode_rdma_get_reply(version: (u64, u32), len: u64) -> [u8; RDMA_GET_REPLY_LEN] {
    let mut out = [0u8; RDMA_GET_REPLY_LEN];
    out[0..8].copy_from_slice(&version.0.to_le_bytes());
    out[8..12].copy_from_slice(&version.1.to_le_bytes());
    out[12..20].copy_from_slice(&len.to_le_bytes());
    out
}

pub(crate) fn decode_key_desc(payload: &[u8]) -> Result<(u32, [u8; 16], RdmaDesc), &'static str> {
    if payload.len() != RDMA_KEY_DESC_LEN {
        return Err("RDMA key+desc payload has invalid length");
    }
    let pool_id = u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]);
    let mut chunk_id = [0u8; 16];
    chunk_id.copy_from_slice(&payload[4..20]);
    let desc = RdmaDesc::decode(&payload[20..40]).map_err(|_| "invalid RdmaDesc")?;
    Ok((pool_id, chunk_id, desc))
}

/// Encode a 28-byte RDMA shard GET reply:
/// `[ver_epoch: u64 LE][ver_seq: u32 LE][len: u64 LE][orig_len: u64 LE]`.
#[inline]
pub fn encode_rdma_shard_get_reply(
    version: (u64, u32),
    len: u64,
    orig_len: u64,
) -> [u8; RDMA_SHARD_GET_REPLY_LEN] {
    let mut out = [0u8; RDMA_SHARD_GET_REPLY_LEN];
    out[0..8].copy_from_slice(&version.0.to_le_bytes());
    out[8..12].copy_from_slice(&version.1.to_le_bytes());
    out[12..20].copy_from_slice(&len.to_le_bytes());
    out[20..28].copy_from_slice(&orig_len.to_le_bytes());
    out
}

pub(crate) struct ShardGetRequest {
    pub(crate) pool_id: u32,
    pub(crate) chunk_id: [u8; 16],
    pub(crate) payload_offset: u64,
    pub(crate) k: u8,
    pub(crate) m: u8,
    pub(crate) shard_idx: u8,
    pub(crate) desc: RdmaDesc,
}

pub(crate) fn decode_shard_desc(payload: &[u8]) -> Result<ShardGetRequest, &'static str> {
    if payload.len() != RDMA_SHARD_DESC_LEN {
        return Err("RDMA shard desc payload has invalid length");
    }
    let pool_id = u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]);
    let mut chunk_id = [0u8; 16];
    chunk_id.copy_from_slice(&payload[4..20]);
    let payload_offset = crate::wire_decode::read_u64_le(payload, 20)
        .ok_or("RDMA shard desc payload has invalid length")?;
    let k = payload[28];
    let m = payload[29];
    let shard_idx = payload[30];
    let flags = payload[31];
    if flags != 0 {
        return Err("RDMA shard desc flags must be zero");
    }
    let total = k.checked_add(m).ok_or("RDMA shard geometry k + m overflow")?;
    if k == 0 || m == 0 || shard_idx >= total {
        return Err("RDMA shard desc has invalid geometry");
    }
    let desc = RdmaDesc::decode(&payload[32..52]).map_err(|_| "invalid RdmaDesc")?;
    Ok(ShardGetRequest {
        pool_id,
        chunk_id,
        payload_offset,
        k,
        m,
        shard_idx,
        desc,
    })
}

/// Fixed length of the `MZEC` shard header prefix.
pub const MZEC_HEADER_LEN: usize = 16;

/// Parse and validate a 16-byte `MZEC` shard header without taking a `morze-ec` dependency.
/// Returns `(shard_idx, k, m, orig_len)`.
pub fn parse_mzec_header(raw: &[u8]) -> Result<(u8, u8, u8, u64), &'static str> {
    if raw.len() < MZEC_HEADER_LEN {
        return Err("truncated MZEC header");
    }
    if &raw[0..4] != b"MZEC" {
        return Err("invalid MZEC magic");
    }
    if raw[4] != 1 {
        return Err("unsupported MZEC version");
    }
    let shard_idx = raw[5];
    let k = raw[6];
    let m = raw[7];
    let total = k.checked_add(m).ok_or("MZEC k + m overflow")?;
    if k == 0 || m == 0 || shard_idx >= total {
        return Err("invalid MZEC shard geometry");
    }
    let orig_len = crate::wire_decode::read_u64_le(raw, 8).ok_or("truncated MZEC header")?;
    Ok((shard_idx, k, m, orig_len))
}

/// Controls optional `MZEC` header verification on `PendingReply::RdmaGet`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShardReadMode {
    Raw,
    VerifyPrefix {
        expected_k: u8,
        expected_m: u8,
        expected_shard_idx: u8,
        payload_offset: u64,
    },
    VerifiedOrigLen(u64),
}

pub(crate) fn decode_offset_desc(
    payload: &[u8],
) -> Result<(u32, [u8; 16], u64, RdmaDesc), &'static str> {
    if payload.len() != RDMA_OFFSET_DESC_LEN {
        return Err("RDMA offset+desc payload has invalid length");
    }
    let pool_id = u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]);
    let mut chunk_id = [0u8; 16];
    chunk_id.copy_from_slice(&payload[4..20]);
    let offset = crate::wire_decode::read_u64_le(payload, 20)
        .ok_or("RDMA offset+desc payload has invalid length")?;
    let desc = RdmaDesc::decode(&payload[28..48]).map_err(|_| "invalid RdmaDesc")?;
    Ok((pool_id, chunk_id, offset, desc))
}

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
    /// Chunk version `(ver_epoch, ver_seq)` captured for `OP_POOL_GET_RDMA` and
    /// `OP_POOL_GET_RANGE_RDMA` replies.
    pub version: (u64, u32),
    /// Logical `orig_len` from the verified `MZEC` header for `OP_POOL_GET_SHARD_RDMA`.
    pub shard_orig_len: Option<u64>,
}

/// Lane-owned RDMA data plane state.
///
/// Accessed exclusively from the single owning lane reactor thread, mirroring
/// `ExtentFs` (`UnsafeCell` + `unsafe impl Sync`, zero locks/atomics on the
/// hot path).
pub struct RdmaLane<B: RdmaBackend> {
    pub(crate) state: UnsafeCell<qp::RdmaLaneState<B>>,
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
        let read_pool_mr =
            unsafe { backend.reg_mr(base_ptr as *mut u8, region_len, MR_ACCESS_LOCAL_ONLY)? };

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

        Ok(Self {
            state: UnsafeCell::new(qp::RdmaLaneState::new(
                backend,
                cfg,
                read_pool,
                read_pool_mr,
                staging_pool,
                cq,
                local_gid,
                local_lid,
            )),
        })
    }

    #[inline]
    #[allow(clippy::mut_from_ref)]
    pub(crate) fn state_mut(&self) -> &mut qp::RdmaLaneState<B> {
        // SAFETY: accessed solely by the owning lane thread.
        unsafe { &mut *self.state.get() }
    }

    #[inline]
    pub(crate) fn state_ref(&self) -> &qp::RdmaLaneState<B> {
        // SAFETY: accessed solely by the owning lane thread.
        unsafe { &*self.state.get() }
    }

    /// Return the CQ completion-channel fd when created with `use_comp_channel`.
    pub fn comp_channel_fd(&self) -> Option<std::os::unix::io::RawFd> {
        let s = self.state_ref();
        s.backend.comp_channel_fd(s.cq)
    }

    /// Arm the CQ completion channel for notification on the next CQE.
    pub fn arm_cq_notify(&self) -> Result<(), RdmaError> {
        let s = self.state_mut();
        s.backend.req_notify_cq(s.cq, false)
    }
}

impl RdmaLane<VerbsBackend> {
    /// Drain pending CQ completion-channel events and acknowledge them.
    pub fn drain_cq_events(&self) -> Result<u32, RdmaError> {
        let s = self.state_mut();
        s.backend.drain_cq_events(s.cq)
    }
}

/// Register the RDMA control and data-plane RPC handlers (`0x21..=0x26`) on a
/// lane's shinkansen `Session`.
pub fn register_rdma_handlers<B, F, T>(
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
    {
        let st = lane.state_mut();
        st.fence = Some(Arc::clone(&fence));
        st.table = Some(Arc::clone(&table));
        st.lane_count = lane_count;
    }
    qp::register_control_handlers(server, Arc::clone(&lane));
    ops::register_data_handlers(server, lane, fs, table, fence, lane_count);
}

/// Validate `--rdma-dev`, `--rdma-port`, `--rdma-gid-index`, and `--rdma-netdev`.
pub fn validate_rdma_args(
    dev: Option<&str>,
    port: Option<u8>,
    gid_index: Option<u8>,
    netdev: Option<&str>,
) -> Result<u8, String> {
    if dev == Some("") {
        return Err("--rdma-dev must not be empty".to_string());
    }
    if gid_index.is_some() && dev.is_none() {
        return Err("--rdma-gid-index requires --rdma-dev".to_string());
    }
    if port.is_some() && dev.is_none() {
        return Err("--rdma-port requires --rdma-dev".to_string());
    }
    if netdev.is_some() && dev.is_none() {
        return Err("--rdma-netdev requires --rdma-dev".to_string());
    }
    if netdev == Some("") {
        return Err("--rdma-netdev must not be empty".to_string());
    }
    let resolved_port = port.unwrap_or(1);
    if resolved_port == 0 {
        return Err("--rdma-port must be >= 1".to_string());
    }
    Ok(resolved_port)
}

/// Open a live `RdmaLane<VerbsBackend>` from a `FixedReadPool` and device name.
///
/// When `gid_index` is `None`, discovers the RoCEv2/IB GID index via sysfs for
/// `bind_ip` (optionally filtered by `netdev`).
pub fn open_verbs_lane(
    dev_name: &str,
    port: u8,
    bind_ip: IpAddr,
    gid_index: Option<u8>,
    netdev: Option<&str>,
    read_pool: Arc<FixedReadPool>,
    mut cfg: RdmaLaneConfig,
) -> Result<RdmaLane<VerbsBackend>, RdmaError> {
    let backend = VerbsBackend::open(dev_name, port)?;
    let resolved_gid_index = match gid_index {
        Some(idx) => idx,
        None => discover_gid_index_for_netdev_in(
            Path::new("/sys/class/infiniband"),
            dev_name,
            port,
            bind_ip,
            netdev,
        )?,
    };
    cfg.port = port;
    cfg.gid_index = resolved_gid_index;
    RdmaLane::new(backend, read_pool, cfg)
}

/// Read `SNODE_FIXED_READ_MIB` (clamped `1..=64`), matching `diskio::device`.
pub fn attached_read_pool_mib() -> usize {
    std::env::var("SNODE_FIXED_READ_MIB")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .map(|m| m.clamp(1, 64))
        .unwrap_or(diskio::device::DEFAULT_ATTACHED_READ_POOL_MIB)
}

/// Register (or reuse) a `FixedReadPool` matching `diskio::device`'s exact
/// tiered/64 KiB shape so `BlockDevice::attach_lane` shares the same `Arc`
/// and RDMA GETs hit the zero-copy `read_pool_mr` path.
pub fn ensure_shared_read_pool(ring: &laneio::Ring, pool_mib: usize) -> Option<Arc<FixedReadPool>> {
    ring.ensure_tiered_read_buf_pool(pool_mib).or_else(|| {
        ring.ensure_read_buf_pool(
            diskio::device::ATTACHED_FIXED_READ_SLOTS,
            diskio::device::DEFAULT_FIXED_READ_SLOT_SIZE,
        )
    })
}

/// Aggregate `RLIMIT_MEMLOCK` bytes required for one lane's read pool and
/// RDMA staging MR pool.
pub fn rdma_lane_memlock_bytes(pool_mib: usize, cfg: &RdmaLaneConfig) -> u64 {
    let read_pool_bytes = (pool_mib as u64).saturating_mul(1024 * 1024);
    let staging_bytes = (cfg.staging_slot_size as u64).saturating_mul(cfg.staging_slot_count as u64);
    read_pool_bytes.saturating_add(staging_bytes)
}

/// Open a live `RdmaLane<VerbsBackend>` attached to `bearer`'s shared
/// `io_uring` ring and return the lane together with its advertised `RdmaCaps`.
pub fn build_verbs_lane_for_bearer<T: Bearer>(
    dev_name: &str,
    port: u8,
    bind_ip: IpAddr,
    gid_index: Option<u8>,
    netdev: Option<&str>,
    bearer: &T,
) -> Result<(Arc<RdmaLane<VerbsBackend>>, morze_cnode_proto::RdmaCaps), String> {
    let ring = bearer
        .shared_ring()
        .ok_or_else(|| "--rdma-dev requires a bearer with a shared io_uring ring".to_string())?;
    let read_pool = ensure_shared_read_pool(&ring, attached_read_pool_mib())
        .ok_or_else(|| "--rdma-dev failed to register lane FixedReadPool".to_string())?;
    let cfg = RdmaLaneConfig::default();
    let (_, read_pool_bytes) = read_pool.backing_region();
    let staging_bytes = cfg.staging_slot_size.saturating_mul(cfg.staging_slot_count);
    let required_memlock = read_pool_bytes.saturating_add(staging_bytes) as u64;
    shinkansen::bearer::raise_memlock(required_memlock).map_err(|e| {
        format!("--rdma-dev requires RLIMIT_MEMLOCK >= {required_memlock} bytes for lane MRs: {e}")
    })?;
    let lane = open_verbs_lane(dev_name, port, bind_ip, gid_index, netdev, read_pool, cfg)
        .map_err(|e| format!("failed to open RDMA device {dev_name:?}: {e}"))?;
    let caps = lane.rdma_caps(dev_name);
    Ok((Arc::new(lane), caps))
}

/// Type-erased sink for async `OP_POOL_GET_RDMA` / `OP_POOL_GET_RANGE_RDMA`
/// completions stored inline in `PendingReply::RdmaGet`.
pub trait RdmaGetSink: Send + Sync {
    #[allow(clippy::too_many_arguments)]
    fn complete_get_rdma(
        &self,
        op: u8,
        peer_key: u64,
        request_id: u64,
        desc: RdmaDesc,
        version: (u64, u32),
        shard_mode: ShardReadMode,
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
        version: (u64, u32),
        shard_mode: ShardReadMode,
        outcome: TicketOutcome,
    ) -> HandlerOutcome {
        ops::complete_get_rdma_ticket(
            self,
            op,
            peer_key,
            request_id,
            desc,
            version,
            shard_mode,
            outcome,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use morze_rdma::mock::MockRdmaBackend;
    use morze_rdma::wire::{OP_POOL_GET_RANGE_RDMA, OP_POOL_GET_RDMA, OP_RDMA_DISCONNECT};
    use morze_rdma::{MrPool, DEFAULT_MR_ACCESS};
    use shinkansen::rpc::dispatch::{Reply, Request, RpcHandler};

    fn test_lane() -> RdmaLane<MockRdmaBackend> {
        let ring = io_uring::IoUring::new(8).unwrap();
        let pool = FixedReadPool::register(&ring, 4, 4096).unwrap();
        let cfg = RdmaLaneConfig {
            port: 1,
            gid_index: 1,
            cq_depth: 32,
            staging_slot_size: 4096,
            staging_slot_count: 8,
            transport: RdmaTransport::RoceV2,
            ..RdmaLaneConfig::default()
        };
        RdmaLane::new(MockRdmaBackend::new(), pool, cfg).unwrap()
    }

    fn test_peer(qpn: u32) -> morze_rdma::wire::RdmaEndpointInfo {
        morze_rdma::wire::RdmaEndpointInfo {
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
    fn qp_cap_evicts_and_rejects_when_all_active() {
        let lane = test_lane();
        let mut first = 0u32;
        for i in 0..MAX_QPS_PER_LANE {
            let (id, _) = lane
                .handle_connect(i as u64, &test_peer(0x1000 + i as u32))
                .unwrap();
            if i == 0 {
                first = id;
            }
        }
        let (new_id, _) = lane.handle_connect(9999, &test_peer(0x9999)).unwrap();
        assert_eq!(lane.active_qp_count(), MAX_QPS_PER_LANE);
        assert!(new_id > first && !lane.has_qp(first) && lane.has_qp(new_id));

        let s = lane.state_mut();
        for (idx, (&qp_id, peer)) in s.qps.iter_mut().enumerate() {
            peer.in_flight = 1;
            s.inflight.insert(
                (idx + 1) as u64,
                qp::InflightRdmaOp {
                    qp_id,
                    opcode: OP_POOL_GET_RDMA,
                    peer_key: 0,
                    request_id: (idx + 1) as u64,
                    requested_len: 0,
                    version: (0, 0),
                    shard_orig_len: None,
                    staging_slot: None,
                    _held_bytes: None,
                    staged_stream: None,
                },
            );
        }
        assert!(lane.handle_connect(12345, &test_peer(0x5555)).is_err());
    }

    #[test]
    fn decode_rejects_trailing_garbage_and_bad_payload_lengths() {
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
        let mut disc = qp::RdmaDisconnectHandler {
            lane: Arc::clone(&lane),
        };
        for payload in [&[1, 2, 3][..], &[1, 2, 3, 4, 5][..]] {
            let req = Request {
                peer_key: 1,
                request_id: 2,
                op: OP_RDMA_DISCONNECT,
                flags: 0,
                tenant: 0,
                epoch: 0,
                deadline_ms: 0,
                payload,
                segments: None,
            };
            assert!(matches!(
                disc.handle(&req),
                HandlerOutcome::Reply(Reply::Err {
                    code: CODE_RDMA_BAD_REQUEST,
                    ..
                })
            ));
        }

        let mut connect = qp::RdmaConnectHandler { lane };
        let mut connect_buf = vec![0u8; morze_rdma::wire::RdmaEndpointInfo::ENCODED_LEN + 1];
        connect_buf[..morze_rdma::wire::RdmaEndpointInfo::ENCODED_LEN]
            .copy_from_slice(&test_peer(0x4242).to_bytes());
        let trailing_connect = Request {
            peer_key: 1,
            request_id: 3,
            op: morze_rdma::wire::OP_RDMA_CONNECT,
            flags: 0,
            tenant: 0,
            epoch: 0,
            deadline_ms: 0,
            payload: &connect_buf,
            segments: None,
        };
        assert!(matches!(
            connect.handle(&trailing_connect),
            HandlerOutcome::Reply(Reply::Err {
                code: CODE_RDMA_BAD_REQUEST,
                ..
            })
        ));
    }

    #[test]
    fn oversize_get_returns_code_buffer_too_small_for_full_and_range() {
        let lane = Arc::new(test_lane());
        let (qp_id, _) = lane.handle_connect(9, &test_peer(0x9001)).unwrap();
        let table = Arc::new(PoolChunkTable::new());
        table
            .put_versioned(1, [7u8; 16], (4, 9), 2, &[0xAB; 128])
            .unwrap();
        let fs = Arc::new(crate::MemFs::new());
        let mut client_mr = lane
            .with_backend_mut(|b| MrPool::new(b, 4096, 1, DEFAULT_MR_ACCESS))
            .unwrap();
        let dst = client_mr.lease().unwrap();
        let desc = RdmaDesc {
            remote_addr: dst.info.addr,
            rkey: dst.info.rkey,
            len: 64,
            qp_id,
        };

        let mut get_handler = ops::RdmaGetHandler {
            lane: Arc::clone(&lane),
            fs,
            table,
            fence: Arc::new(LaneEpochFence::new(0)),
            lane_count: 1,
        };
        let mut req_payload = Vec::with_capacity(RDMA_KEY_DESC_LEN);
        req_payload.extend_from_slice(&1u32.to_le_bytes());
        req_payload.extend_from_slice(&[7u8; 16]);
        req_payload.extend_from_slice(&desc.to_bytes());
        let req = Request {
            peer_key: 9,
            request_id: 1,
            op: OP_POOL_GET_RDMA,
            flags: 0,
            tenant: 0,
            epoch: 0,
            deadline_ms: 0,
            payload: &req_payload,
            segments: None,
        };
        assert!(matches!(
            get_handler.handle(&req),
            HandlerOutcome::Reply(Reply::Err {
                code: CODE_BUFFER_TOO_SMALL,
                ..
            })
        ));

        for op in [OP_POOL_GET_RDMA, OP_POOL_GET_RANGE_RDMA] {
            let outcome = ops::complete_get_rdma_ticket(
                &lane,
                op,
                9,
                2,
                desc,
                (4, 9),
                ShardReadMode::Raw,
                TicketOutcome::Get(Ok(Some(bytes::Bytes::from_static(&[0xCD; 128])))),
            );
            assert!(matches!(
                outcome,
                HandlerOutcome::Reply(Reply::Err {
                    code: CODE_BUFFER_TOO_SMALL,
                    ..
                })
            ));
        }

        client_mr.release(dst).unwrap();
        lane.with_backend_mut(|b| client_mr.deregister(b)).unwrap();
    }

    #[test]
    fn ensure_shared_read_pool_matches_diskio_shape() {
        let cfg = RdmaLaneConfig::default();
        let expected_staging =
            (cfg.staging_slot_size as u64).saturating_mul(cfg.staging_slot_count as u64);
        assert_eq!(
            rdma_lane_memlock_bytes(4, &cfg),
            4 * 1024 * 1024 + expected_staging
        );

        let Ok(ring) = laneio::Ring::new(64, 64) else {
            return;
        };
        let Some(pool) = ensure_shared_read_pool(&ring, 4) else {
            return;
        };
        let reused = ring
            .ensure_tiered_read_buf_pool(4)
            .or_else(|| {
                ring.ensure_read_buf_pool(
                    diskio::device::ATTACHED_FIXED_READ_SLOTS,
                    diskio::device::DEFAULT_FIXED_READ_SLOT_SIZE,
                )
            })
            .expect("diskio shape must reuse RDMA FixedReadPool");
        assert!(Arc::ptr_eq(&pool, &reused));
    }

    #[test]
    fn rdma_get_rejects_stale_and_uninitialized_epoch() {
        let lane = Arc::new(test_lane());
        let (qp_id, _) = lane.handle_connect(9, &test_peer(0x9002)).unwrap();
        let table = Arc::new(PoolChunkTable::new());
        table
            .put_versioned(1, [8u8; 16], (4, 9), 2, &[0xAB; 64])
            .unwrap();
        let fs = Arc::new(crate::MemFs::new());
        let mut client_mr = lane
            .with_backend_mut(|b| MrPool::new(b, 4096, 1, DEFAULT_MR_ACCESS))
            .unwrap();
        let dst = client_mr.lease().unwrap();
        let desc = RdmaDesc {
            remote_addr: dst.info.addr,
            rkey: dst.info.rkey,
            len: 64,
            qp_id,
        };
        let mut req_payload = Vec::with_capacity(RDMA_KEY_DESC_LEN);
        req_payload.extend_from_slice(&1u32.to_le_bytes());
        req_payload.extend_from_slice(&[8u8; 16]);
        req_payload.extend_from_slice(&desc.to_bytes());
        let avail_before = lane.staging_available();

        let fence = Arc::new(LaneEpochFence::new(crate::cluster_caps::FENCE_UNINITIALIZED));
        let mut get_handler = ops::RdmaGetHandler {
            lane: Arc::clone(&lane),
            fs,
            table,
            fence: Arc::clone(&fence),
            lane_count: 1,
        };
        let req = Request {
            peer_key: 9,
            request_id: 1,
            op: OP_POOL_GET_RDMA,
            flags: 0,
            tenant: 0,
            epoch: 5,
            deadline_ms: 0,
            payload: &req_payload,
            segments: None,
        };
        assert!(matches!(
            get_handler.handle(&req),
            HandlerOutcome::Reply(Reply::Err {
                code: crate::cluster_caps::CODE_STALE_EPOCH,
                ..
            })
        ));
        assert_eq!(lane.inflight_count(), 0);
        assert_eq!(lane.staging_available(), avail_before);

        fence.install(10).unwrap();
        assert!(matches!(
            get_handler.handle(&req),
            HandlerOutcome::Reply(Reply::Err {
                code: crate::cluster_caps::CODE_STALE_EPOCH,
                ..
            })
        ));
        assert_eq!(lane.inflight_count(), 0);
        assert_eq!(lane.staging_available(), avail_before);

        client_mr.release(dst).unwrap();
        lane.with_backend_mut(|b| client_mr.deregister(b)).unwrap();
    }

    #[test]
    fn rdma_get_shard_verifies_mzec_header_and_offset() {
        let lane = Arc::new(test_lane());
        let (qp_id, _) = lane.handle_connect(12, &test_peer(0x9012)).unwrap();
        let table = Arc::new(PoolChunkTable::new());

        let orig_len = 32_768u64;
        let shard_payload: Vec<u8> = (0..12_288).map(|i| ((i * 7 + 3) & 0xff) as u8).collect();
        let mut shard_bytes = Vec::with_capacity(MZEC_HEADER_LEN + shard_payload.len());
        shard_bytes.extend_from_slice(b"MZEC");
        shard_bytes.push(1); // version
        shard_bytes.push(3); // shard_idx
        shard_bytes.push(4); // k
        shard_bytes.push(2); // m
        shard_bytes.extend_from_slice(&orig_len.to_le_bytes());
        shard_bytes.extend_from_slice(&shard_payload);
        table
            .put_versioned(2, [0x33u8; 16], (7, 11), 0, &shard_bytes)
            .unwrap();
        table
            .put_versioned(2, [0x44u8; 16], (7, 11), 0, b"short")
            .unwrap();
        table
            .put_versioned(2, [0x55u8; 16], (7, 11), 0, b"NOT_MZEC_HEADER!!")
            .unwrap();

        let fs = Arc::new(crate::MemFs::new());
        let mut client_mr = lane
            .with_backend_mut(|b| MrPool::new(b, 4096, 1, DEFAULT_MR_ACCESS))
            .unwrap();
        let dst = client_mr.lease().unwrap();
        let fence = Arc::new(LaneEpochFence::new(10));
        let mut handler = ops::RdmaGetShardHandler {
            lane: Arc::clone(&lane),
            fs,
            table,
            fence,
            lane_count: 1,
        };

        let build_req = |chunk: [u8; 16],
                         off: u64,
                         k: u8,
                         m: u8,
                         shard_idx: u8,
                         flags: u8,
                         len: u32,
                         epoch: u64| {
            let desc = RdmaDesc {
                remote_addr: dst.info.addr,
                rkey: dst.info.rkey,
                len,
                qp_id,
            };
            let mut p = Vec::with_capacity(RDMA_SHARD_DESC_LEN);
            p.extend_from_slice(&2u32.to_le_bytes());
            p.extend_from_slice(&chunk);
            p.extend_from_slice(&off.to_le_bytes());
            p.push(k);
            p.push(m);
            p.push(shard_idx);
            p.push(flags);
            p.extend_from_slice(&desc.to_bytes());
            (p, epoch)
        };

        // 1. Matching header at offset 0 and offset 8192 (> 4080).
        for off in [0u64, 8192u64] {
            client_mr.slot_slice_mut(&dst).fill(0);
            let (payload, epoch) = build_req([0x33u8; 16], off, 4, 2, 3, 0, 2048, 10);
            let req = Request {
                peer_key: 12,
                request_id: 1,
                op: morze_rdma::wire::OP_POOL_GET_SHARD_RDMA,
                flags: 0,
                tenant: 0,
                epoch,
                deadline_ms: 0,
                payload: &payload,
                segments: None,
            };
            assert!(matches!(handler.handle(&req), HandlerOutcome::Pending));
            let mut comps = Vec::with_capacity(4);
            assert_eq!(lane.poll_completions_into(&mut comps, 4).unwrap(), 1);
            assert_eq!(comps[0].status, WcStatus::Success);
            assert_eq!(comps[0].byte_len, 2048);
            assert_eq!(comps[0].shard_orig_len, Some(orig_len));
            assert_eq!(
                &client_mr.slot_slice(&dst)[..2048],
                &shard_payload[off as usize..off as usize + 2048]
            );
            match lane.complete_rdma_op(comps.remove(0), &crate::MemFs::new()) {
                HandlerOutcome::Reply(Reply::Ok { body }) => {
                    assert_eq!(body.len(), RDMA_SHARD_GET_REPLY_LEN);
                    assert_eq!(u64::from_le_bytes(body[0..8].try_into().unwrap()), 7);
                    assert_eq!(u32::from_le_bytes(body[8..12].try_into().unwrap()), 11);
                    assert_eq!(u64::from_le_bytes(body[12..20].try_into().unwrap()), 2048);
                    assert_eq!(
                        u64::from_le_bytes(body[20..28].try_into().unwrap()),
                        orig_len
                    );
                }
                other => panic!("expected 28-byte Reply::Ok, got {other:?}"),
            }
        }

        // 2. Wrong shard_idx (parity 4 queried as data 3), wrong k, wrong m, truncated, bad magic.
        for (chunk, k, m, idx) in [
            ([0x33u8; 16], 4, 2, 2),
            ([0x33u8; 16], 4, 2, 4),
            ([0x33u8; 16], 3, 2, 1),
            ([0x33u8; 16], 4, 3, 3),
            ([0x44u8; 16], 4, 2, 3),
            ([0x55u8; 16], 4, 2, 3),
        ] {
            client_mr.slot_slice_mut(&dst).fill(0xEE);
            let (payload, epoch) = build_req(chunk, 0, k, m, idx, 0, 1024, 10);
            let req = Request {
                peer_key: 12,
                request_id: 2,
                op: morze_rdma::wire::OP_POOL_GET_SHARD_RDMA,
                flags: 0,
                tenant: 0,
                epoch,
                deadline_ms: 0,
                payload: &payload,
                segments: None,
            };
            assert!(matches!(
                handler.handle(&req),
                HandlerOutcome::Reply(Reply::Err {
                    code: CODE_SHARD_MISMATCH,
                    ..
                })
            ));
            assert_eq!(lane.inflight_count(), 0);
            assert!(client_mr.slot_slice(&dst)[..1024].iter().all(|&b| b == 0xEE));
        }

        // 3. Stale epoch and non-zero flags.
        let (stale_payload, stale_epoch) = build_req([0x33u8; 16], 0, 4, 2, 3, 0, 1024, 9);
        assert!(matches!(
            handler.handle(&Request {
                peer_key: 12,
                request_id: 3,
                op: morze_rdma::wire::OP_POOL_GET_SHARD_RDMA,
                flags: 0,
                tenant: 0,
                epoch: stale_epoch,
                deadline_ms: 0,
                payload: &stale_payload,
                segments: None,
            }),
            HandlerOutcome::Reply(Reply::Err {
                code: crate::cluster_caps::CODE_STALE_EPOCH,
                ..
            })
        ));
        let (flag_payload, flag_epoch) = build_req([0x33u8; 16], 0, 4, 2, 3, 1, 1024, 10);
        assert!(matches!(
            handler.handle(&Request {
                peer_key: 12,
                request_id: 4,
                op: morze_rdma::wire::OP_POOL_GET_SHARD_RDMA,
                flags: 0,
                tenant: 0,
                epoch: flag_epoch,
                deadline_ms: 0,
                payload: &flag_payload,
                segments: None,
            }),
            HandlerOutcome::Reply(Reply::Err {
                code: CODE_RDMA_BAD_REQUEST,
                ..
            })
        ));

        client_mr.release(dst).unwrap();
        lane.with_backend_mut(|b| client_mr.deregister(b)).unwrap();
    }
}
