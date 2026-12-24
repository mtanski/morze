//! Opt-in RDMA abstraction layer for morze.
//!
//! Provides:
//! - Wire opcodes and binary descriptors (`wire`).
//! - The `RdmaBackend` trait for device query, MR registration, RC QP lifecycle,
//!   one-sided RDMA WRITE/READ, zero-alloc CQ polling, and completion channels.
//! - `MrPool`, a pre-registered host buffer slab with zero-alloc lease/release.
//! - `discover_gid_index` for RoCEv2/IB GID discovery without hardcoding index 0.
//! - `MockRdmaBackend` (`mock`) for deterministic loopback and fault injection.
//! - `VerbsBackend` (`verbs`) loading `libibverbs.so.1` dynamically at runtime.

pub mod mock;
mod mr_pool;
pub mod verbs;
pub mod wire;

pub use mr_pool::{mr_pool_leak_count, MrPool, MrSlot};

use std::fs;
use std::net::{IpAddr, Ipv6Addr};
use std::os::unix::io::RawFd;
use std::path::Path;

use thiserror::Error;
use wire::{RdmaDesc, RdmaEndpointInfo, WireError};

/// Access flag: allow local HCA writes to the memory region.
pub const IBV_ACCESS_LOCAL_WRITE: u32 = 1 << 0;
/// Access flag: allow remote RDMA writes to the memory region.
pub const IBV_ACCESS_REMOTE_WRITE: u32 = 1 << 1;
/// Access flag: allow remote RDMA reads from the memory region.
pub const IBV_ACCESS_REMOTE_READ: u32 = 1 << 2;
/// Access flag: allow remote atomic operations on the memory region.
pub const IBV_ACCESS_REMOTE_ATOMIC: u32 = 1 << 3;
/// Access flags for local-only MRs (no remote read or write exposure).
pub const MR_ACCESS_LOCAL_ONLY: u32 = IBV_ACCESS_LOCAL_WRITE;
/// Access flags for MRs that only allow remote RDMA writes (e.g. GET target buffers).
pub const MR_ACCESS_REMOTE_WRITE: u32 = IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE;
/// Access flags for MRs that only allow remote RDMA reads (e.g. PUT/APPEND source buffers).
pub const MR_ACCESS_REMOTE_READ: u32 = IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_READ;
/// Default access flags for bidirectional data-plane buffer pools.
///
/// Prefer [`MR_ACCESS_LOCAL_ONLY`], [`MR_ACCESS_REMOTE_WRITE`], or
/// [`MR_ACCESS_REMOTE_READ`] when the transfer direction is known.
pub const DEFAULT_MR_ACCESS: u32 =
    IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE | IBV_ACCESS_REMOTE_READ;

/// Errors returned by RDMA backends, MR pools, and discovery helpers.
#[derive(Debug, Error)]
pub enum RdmaError {
    #[error("RDMA not available: {0}")]
    NotAvailable(String),
    #[error("RDMA device not found: {0}")]
    DeviceNotFound(String),
    #[error("no matching GID on device {dev} for IP {ip}")]
    GidNotFound { dev: String, ip: IpAddr },
    #[error("invalid QP state: expected {expected:?}, actual {actual:?}")]
    InvalidState { expected: QpState, actual: QpState },
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
    #[error("completion queue is full")]
    CqFull,
    #[error("memory region {mr_id} is busy with {in_flight} in-flight work requests")]
    MrBusy { mr_id: u64, in_flight: usize },
    #[error("work completion error on qp {qp_id} wr_id {wr_id}: {status:?}")]
    WorkCompletion {
        status: WcStatus,
        wr_id: u64,
        qp_id: u32,
    },
    #[error("MR pool exhausted")]
    PoolExhausted,
    #[error("RDMA call `{op}` failed with errno {errno}")]
    Syscall { op: &'static str, errno: i32 },
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("wire error: {0}")]
    Wire(#[from] WireError),
    #[error("failed to load libibverbs: {0}")]
    LibLoad(String),
}

/// Hardware capabilities reported by an RDMA device and port.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RdmaCapabilities {
    pub max_qp_wr: u32,
    pub max_sge: u32,
    pub max_rd_atomic: u8,
    pub active_mtu: u32,
    pub max_mr_size: u64,
}

impl RdmaCapabilities {
    /// Clamp a requested QP configuration to the device limits.
    pub fn clamp_qp_config(&self, cfg: &QpInitConfig) -> QpInitConfig {
        let max_wr = self.max_qp_wr.max(1);
        let max_sge = self.max_sge.max(1);
        QpInitConfig {
            max_send_wr: cfg.max_send_wr.clamp(1, max_wr),
            max_recv_wr: cfg.max_recv_wr.clamp(1, max_wr),
            max_send_sge: cfg.max_send_sge.clamp(1, max_sge),
            max_recv_sge: cfg.max_recv_sge.clamp(1, max_sge),
            max_inline_data: cfg.max_inline_data,
        }
    }
}

/// Reliable Connection (RC) queue pair states.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QpState {
    Reset = 0,
    Init = 1,
    Rtr = 2,
    Rts = 3,
    Sqd = 4,
    Sqe = 5,
    Error = 6,
}

/// `ibv_wc_status` codes matching Linux `rdma-core` `<infiniband/verbs.h>`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WcStatus {
    Success,
    LocLenErr,
    LocQpOpErr,
    LocEecOpErr,
    LocProtErr,
    WrFlushErr,
    MwBindErr,
    BadRespErr,
    LocAccessErr,
    RemInvReqErr,
    RemAccessErr,
    RemOpErr,
    RetryExcErr,
    RnrRetryExcErr,
    LocRddViolErr,
    RemInvRdReqErr,
    RemAbortErr,
    InvEecnErr,
    InvEecStateErr,
    FatalErr,
    RespTimeoutErr,
    GeneralErr,
    TmErr,
    TmRndvIncomplete,
    Other(i32),
}

impl WcStatus {
    /// Convert a raw `ibv_wc_status` integer into `WcStatus`.
    pub fn from_raw(raw: i32) -> Self {
        match raw {
            0 => Self::Success,
            1 => Self::LocLenErr,
            2 => Self::LocQpOpErr,
            3 => Self::LocEecOpErr,
            4 => Self::LocProtErr,
            5 => Self::WrFlushErr,
            6 => Self::MwBindErr,
            7 => Self::BadRespErr,
            8 => Self::LocAccessErr,
            9 => Self::RemInvReqErr,
            10 => Self::RemAccessErr,
            11 => Self::RemOpErr,
            12 => Self::RetryExcErr,
            13 => Self::RnrRetryExcErr,
            14 => Self::LocRddViolErr,
            15 => Self::RemInvRdReqErr,
            16 => Self::RemAbortErr,
            17 => Self::InvEecnErr,
            18 => Self::InvEecStateErr,
            19 => Self::FatalErr,
            20 => Self::RespTimeoutErr,
            21 => Self::GeneralErr,
            22 => Self::TmErr,
            23 => Self::TmRndvIncomplete,
            other => Self::Other(other),
        }
    }
}

/// Completion entry returned by `poll_cq_into`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkCompletion {
    pub wr_id: u64,
    pub status: WcStatus,
    pub opcode: u32,
    pub byte_len: u32,
    pub qp_num: u32,
}

/// Registered memory region metadata.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MrInfo {
    pub addr: u64,
    pub len: usize,
    pub lkey: u32,
    pub rkey: u32,
}

impl MrInfo {
    /// Build a remote descriptor covering `[offset, offset + len)` of this MR.
    pub fn remote_desc(&self, offset: usize, len: u32, qp_id: u32) -> Result<RdmaDesc, RdmaError> {
        let end = offset
            .checked_add(len as usize)
            .ok_or_else(|| RdmaError::InvalidArgument("MR slice overflow".into()))?;
        if end > self.len {
            return Err(RdmaError::InvalidArgument(format!(
                "MR slice [{offset}, {end}) exceeds length {}",
                self.len
            )));
        }
        Ok(RdmaDesc {
            remote_addr: self.addr + offset as u64,
            rkey: self.rkey,
            len,
            qp_id,
        })
    }
}

/// Opaque handle to a registered memory region.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MrHandle {
    pub id: u64,
    pub info: MrInfo,
}

/// Opaque handle to a completion queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CqHandle {
    pub id: u32,
    pub depth: u32,
}

/// Opaque handle to a queue pair.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct QpHandle {
    pub id: u32,
    pub qpn: u32,
}

/// Requested RC queue pair sizing parameters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QpInitConfig {
    pub max_send_wr: u32,
    pub max_recv_wr: u32,
    pub max_send_sge: u32,
    pub max_recv_sge: u32,
    pub max_inline_data: u32,
}

impl Default for QpInitConfig {
    fn default() -> Self {
        Self {
            max_send_wr: 64,
            max_recv_wr: 64,
            max_send_sge: 1,
            max_recv_sge: 1,
            max_inline_data: 0,
        }
    }
}

/// Shared interface implemented by both `MockRdmaBackend` and `VerbsBackend`.
pub trait RdmaBackend {
    /// Device and active port capabilities.
    fn capabilities(&self) -> &RdmaCapabilities;

    /// Query the 16-byte GID at `(port, gid_index)`.
    fn query_gid(&self, port: u8, gid_index: u8) -> Result<[u8; 16], RdmaError>;

    /// Query the port LID (0 on RoCEv2, non-zero on InfiniBand).
    fn query_port_lid(&self, port: u8) -> Result<u16, RdmaError>;

    /// Register a host memory buffer `[addr, addr + len)`.
    ///
    /// # Safety
    /// The caller must keep the backing memory valid and unmoved until
    /// `dereg_mr` returns successfully.
    unsafe fn reg_mr(
        &mut self,
        addr: *mut u8,
        len: usize,
        access: u32,
    ) -> Result<MrHandle, RdmaError>;

    /// Register a dma-buf backed memory region for zero-copy P2P/GPU/NVMe transfers.
    fn reg_dmabuf_mr(
        &mut self,
        fd: RawFd,
        offset: u64,
        len: usize,
        iova: u64,
        access: u32,
    ) -> Result<MrHandle, RdmaError>;

    /// Deregister a previously registered memory region.
    ///
    /// Returns [`RdmaError::MrBusy`] if work requests referencing this MR are
    /// still in flight on any queue pair.
    fn dereg_mr(&mut self, mr: MrHandle) -> Result<(), RdmaError>;

    /// Create a completion queue with at least `depth` entries.
    fn create_cq(&mut self, depth: u32, use_comp_channel: bool) -> Result<CqHandle, RdmaError>;

    /// Destroy a completion queue.
    fn destroy_cq(&mut self, cq: CqHandle) -> Result<(), RdmaError>;

    /// Create an RC queue pair in the `RESET` state.
    fn create_qp(
        &mut self,
        send_cq: CqHandle,
        recv_cq: CqHandle,
        cfg: &QpInitConfig,
    ) -> Result<QpHandle, RdmaError>;

    /// Transition an RC queue pair from `RESET` to `INIT`.
    fn modify_qp_init(
        &mut self,
        qp: QpHandle,
        port: u8,
        pkey_index: u16,
        access: u32,
    ) -> Result<(), RdmaError>;

    /// Transition an RC queue pair from `INIT` to `RTR`.
    fn modify_qp_rtr(
        &mut self,
        qp: QpHandle,
        port: u8,
        remote: &RdmaEndpointInfo,
        local_gid_index: u8,
    ) -> Result<(), RdmaError>;

    /// Transition an RC queue pair from `RTR` to `RTS`.
    fn modify_qp_rts(
        &mut self,
        qp: QpHandle,
        sq_psn: u32,
        timeout: u8,
        retry_cnt: u8,
        rnr_retry: u8,
        max_rd_atomic: u8,
    ) -> Result<(), RdmaError>;

    /// Destroy a queue pair.
    fn destroy_qp(&mut self, qp: QpHandle) -> Result<(), RdmaError>;

    /// Post a one-sided RDMA WRITE work request from local MR slice to remote descriptor.
    #[allow(clippy::too_many_arguments)]
    fn post_rdma_write(
        &mut self,
        qp: QpHandle,
        wr_id: u64,
        local: &MrInfo,
        local_offset: usize,
        len: usize,
        remote: &RdmaDesc,
        signaled: bool,
    ) -> Result<(), RdmaError>;

    /// Post a one-sided RDMA READ work request from remote descriptor into local MR slice.
    #[allow(clippy::too_many_arguments)]
    fn post_rdma_read(
        &mut self,
        qp: QpHandle,
        wr_id: u64,
        local: &MrInfo,
        local_offset: usize,
        len: usize,
        remote: &RdmaDesc,
        signaled: bool,
    ) -> Result<(), RdmaError>;

    /// Poll up to `max_entries` completions into `out`, reusing its capacity.
    /// Does not allocate if `out` already has room for `max_entries`.
    fn poll_cq_into(
        &mut self,
        cq: CqHandle,
        out: &mut Vec<WorkCompletion>,
        max_entries: usize,
    ) -> Result<usize, RdmaError>;

    /// Arm the completion queue notification channel.
    fn req_notify_cq(&mut self, cq: CqHandle, solicited_only: bool) -> Result<(), RdmaError>;

    /// Return the underlying completion channel file descriptor, if created with one.
    fn comp_channel_fd(&self, cq: CqHandle) -> Option<RawFd>;
}

/// Discover the GID index for `target_ip` on port 1 of `dev_name`.
///
/// Inspects `/sys/class/infiniband/<dev>/ports/1/gid_attrs/types/*` and
/// `/sys/class/infiniband/<dev>/ports/1/gids/*`, preferring RoCE v2 entries
/// and never hardcoding `gid_index = 0`.
pub fn discover_gid_index(dev_name: &str, target_ip: IpAddr) -> Result<u8, RdmaError> {
    discover_gid_index_in(Path::new("/sys/class/infiniband"), dev_name, 1, target_ip)
}

/// Variant of `discover_gid_index` accepting an explicit sysfs root and port number.
pub fn discover_gid_index_in(
    sysfs_root: &Path,
    dev_name: &str,
    port: u8,
    target_ip: IpAddr,
) -> Result<u8, RdmaError> {
    discover_gid_index_for_netdev_in(sysfs_root, dev_name, port, target_ip, None)
}

/// Variant of `discover_gid_index_in` that optionally filters candidates by
/// `<port_dir>/gid_attrs/ndevs/<idx>` to disambiguate VLAN or multi-netdev interfaces.
pub fn discover_gid_index_for_netdev_in(
    sysfs_root: &Path,
    dev_name: &str,
    port: u8,
    target_ip: IpAddr,
    netdev: Option<&str>,
) -> Result<u8, RdmaError> {
    let port_dir = sysfs_root
        .join(dev_name)
        .join("ports")
        .join(port.to_string());
    let gids_dir = port_dir.join("gids");
    let types_dir = port_dir.join("gid_attrs").join("types");
    let ndevs_dir = port_dir.join("gid_attrs").join("ndevs");
    if !gids_dir.is_dir() {
        return Err(RdmaError::DeviceNotFound(dev_name.to_string()));
    }

    let target_v6 = match target_ip {
        IpAddr::V4(v4) => v4.to_ipv6_mapped(),
        IpAddr::V6(v6) => v6,
    };

    let mut fallback: Option<u8> = None;
    let mut entries: Vec<(u8, String)> = Vec::new();
    for entry in fs::read_dir(&gids_dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        let Ok(idx) = name_str.parse::<u8>() else {
            continue;
        };
        entries.push((idx, name_str.to_string()));
    }
    entries.sort_by_key(|(idx, _)| *idx);

    for (idx, name_str) in entries {
        let gid_text = match fs::read_to_string(gids_dir.join(&name_str)) {
            Ok(s) => s,
            Err(_) => continue,
        };
        let gid_ip: Ipv6Addr = match gid_text.trim().parse() {
            Ok(ip) => ip,
            Err(_) => continue,
        };
        if gid_ip != target_v6 {
            continue;
        }
        if let Some(want) = netdev {
            let ndev = match fs::read_to_string(ndevs_dir.join(&name_str)) {
                Ok(s) => s,
                Err(_) => continue,
            };
            if ndev.trim() != want {
                continue;
            }
        }
        let gid_type = fs::read_to_string(types_dir.join(&name_str)).unwrap_or_default();
        let gid_type = gid_type.trim();
        if gid_type.eq_ignore_ascii_case("RoCE v2") {
            return Ok(idx);
        }
        if fallback.is_none() {
            fallback = Some(idx);
        }
    }

    fallback.ok_or_else(|| RdmaError::GidNotFound {
        dev: dev_name.to_string(),
        ip: target_ip,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv4Addr;

    fn write_gid_entry(
        base: &Path,
        dev: &str,
        port: u8,
        idx: u8,
        gid: &str,
        gid_type: &str,
        ndev: Option<&str>,
    ) {
        let port_dir = base.join(dev).join("ports").join(port.to_string());
        let gids = port_dir.join("gids");
        let types = port_dir.join("gid_attrs").join("types");
        let ndevs = port_dir.join("gid_attrs").join("ndevs");
        fs::create_dir_all(&gids).unwrap();
        fs::create_dir_all(&types).unwrap();
        fs::write(gids.join(idx.to_string()), format!("{gid}\n")).unwrap();
        fs::write(types.join(idx.to_string()), format!("{gid_type}\n")).unwrap();
        if let Some(name) = ndev {
            fs::create_dir_all(&ndevs).unwrap();
            fs::write(ndevs.join(idx.to_string()), format!("{name}\n")).unwrap();
        }
    }

    #[test]
    fn discover_gid_index_for_netdev_multi_port() {
        let base = std::env::temp_dir().join(format!(
            "morze-rdma-gid-multiport-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&base);

        // Port 1 carries 10.0.0.5 on index 1; port 2 carries it on index 3.
        write_gid_entry(
            &base,
            "mlx5_0",
            1,
            1,
            "0000:0000:0000:0000:0000:ffff:0a00:0005",
            "RoCE v2",
            Some("eth0"),
        );
        write_gid_entry(
            &base,
            "mlx5_0",
            2,
            0,
            "fe80:0000:0000:0000:0000:0000:0000:0002",
            "IB/RoCE v1",
            Some("eth1"),
        );
        write_gid_entry(
            &base,
            "mlx5_0",
            2,
            2,
            "0000:0000:0000:0000:0000:ffff:0a00:0005",
            "IB/RoCE v1",
            Some("eth1"),
        );
        write_gid_entry(
            &base,
            "mlx5_0",
            2,
            3,
            "0000:0000:0000:0000:0000:ffff:0a00:0005",
            "RoCE v2",
            Some("eth1"),
        );

        let ip = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 5));
        assert_eq!(discover_gid_index_in(&base, "mlx5_0", 1, ip).unwrap(), 1);
        assert_eq!(discover_gid_index_in(&base, "mlx5_0", 2, ip).unwrap(), 3);
        assert_eq!(
            discover_gid_index_for_netdev_in(&base, "mlx5_0", 2, ip, Some("eth1")).unwrap(),
            3
        );
        assert!(matches!(
            discover_gid_index_for_netdev_in(&base, "mlx5_0", 2, ip, Some("eth0")),
            Err(RdmaError::GidNotFound { .. })
        ));
        assert!(matches!(
            discover_gid_index_in(&base, "mlx5_0", 3, ip),
            Err(RdmaError::DeviceNotFound(_))
        ));

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn discover_gid_index_for_netdev_vlan_disambiguation() {
        let base = std::env::temp_dir().join(format!(
            "morze-rdma-gid-vlan-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&base);

        let gid = "0000:0000:0000:0000:0000:ffff:0a0a:0102";
        // Same IP appears on parent netdev and two VLAN subinterfaces.
        write_gid_entry(&base, "mlx5_1", 2, 0, gid, "RoCE v2", Some("eth0"));
        write_gid_entry(&base, "mlx5_1", 2, 1, gid, "IB/RoCE v1", Some("eth0.100"));
        write_gid_entry(&base, "mlx5_1", 2, 2, gid, "RoCE v2", Some("eth0.100"));
        write_gid_entry(&base, "mlx5_1", 2, 3, gid, "IB/RoCE v1", Some("eth0.200"));
        // Missing ndevs file for index 4 must be skipped when filtering by netdev.
        write_gid_entry(&base, "mlx5_1", 2, 4, gid, "RoCE v2", None);

        let ip = IpAddr::V4(Ipv4Addr::new(10, 10, 1, 2));
        // Unfiltered returns the first RoCE v2 match.
        assert_eq!(
            discover_gid_index_for_netdev_in(&base, "mlx5_1", 2, ip, None).unwrap(),
            0
        );
        assert_eq!(
            discover_gid_index_for_netdev_in(&base, "mlx5_1", 2, ip, Some("eth0")).unwrap(),
            0
        );
        // Prefers RoCE v2 (idx 2) over IB/RoCE v1 (idx 1) for eth0.100.
        assert_eq!(
            discover_gid_index_for_netdev_in(&base, "mlx5_1", 2, ip, Some("eth0.100")).unwrap(),
            2
        );
        // Falls back to IB/RoCE v1 when it is the only entry for eth0.200.
        assert_eq!(
            discover_gid_index_for_netdev_in(&base, "mlx5_1", 2, ip, Some("eth0.200")).unwrap(),
            3
        );
        assert!(matches!(
            discover_gid_index_for_netdev_in(&base, "mlx5_1", 2, ip, Some("eth0.300")),
            Err(RdmaError::GidNotFound { .. })
        ));

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn wc_status_from_raw_matches_rdma_core_exhaustive() {
        let expected = [
            (0, WcStatus::Success),
            (1, WcStatus::LocLenErr),
            (2, WcStatus::LocQpOpErr),
            (3, WcStatus::LocEecOpErr),
            (4, WcStatus::LocProtErr),
            (5, WcStatus::WrFlushErr),
            (6, WcStatus::MwBindErr),
            (7, WcStatus::BadRespErr),
            (8, WcStatus::LocAccessErr),
            (9, WcStatus::RemInvReqErr),
            (10, WcStatus::RemAccessErr),
            (11, WcStatus::RemOpErr),
            (12, WcStatus::RetryExcErr),
            (13, WcStatus::RnrRetryExcErr),
            (14, WcStatus::LocRddViolErr),
            (15, WcStatus::RemInvRdReqErr),
            (16, WcStatus::RemAbortErr),
            (17, WcStatus::InvEecnErr),
            (18, WcStatus::InvEecStateErr),
            (19, WcStatus::FatalErr),
            (20, WcStatus::RespTimeoutErr),
            (21, WcStatus::GeneralErr),
            (22, WcStatus::TmErr),
            (23, WcStatus::TmRndvIncomplete),
        ];
        for (raw, status) in expected {
            assert_eq!(WcStatus::from_raw(raw), status, "raw code {raw}");
        }
        assert_eq!(WcStatus::from_raw(-1), WcStatus::Other(-1));
        assert_eq!(WcStatus::from_raw(24), WcStatus::Other(24));
        assert_eq!(WcStatus::from_raw(i32::MIN), WcStatus::Other(i32::MIN));
        assert_eq!(WcStatus::from_raw(i32::MAX), WcStatus::Other(i32::MAX));
    }
}
