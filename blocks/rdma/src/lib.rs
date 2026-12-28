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
pub mod verbs;
pub mod wire;

use std::alloc::{alloc_zeroed, dealloc, Layout};
use std::fs;
use std::net::{IpAddr, Ipv6Addr};
use std::os::unix::io::RawFd;
use std::path::Path;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_MR_POOL_ID: AtomicU64 = AtomicU64::new(1);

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

/// A leased fixed-size slot from `MrPool`.
#[derive(Debug, PartialEq, Eq)]
pub struct MrSlot {
    pool_id: u64,
    index: usize,
    offset: usize,
    pub len: usize,
    pub info: MrInfo,
}

impl MrSlot {
    /// Return the owning `MrPool` identifier.
    pub fn pool_id(&self) -> u64 {
        self.pool_id
    }

    /// Return the slot index inside its owning `MrPool`.
    pub fn index(&self) -> usize {
        self.index
    }

    /// Return the byte offset of this slot inside the slab.
    pub fn offset(&self) -> usize {
        self.offset
    }

    /// Return the length of this slot in bytes.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Return whether this slot has zero length.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Return the MR metadata for this slot.
    pub fn info(&self) -> &MrInfo {
        &self.info
    }

    /// Return a remote descriptor covering the first `len` bytes of this slot.
    pub fn remote_desc(&self, len: u32, qp_id: u32) -> Result<RdmaDesc, RdmaError> {
        if len as usize > self.len {
            return Err(RdmaError::InvalidArgument(format!(
                "requested len {len} exceeds slot size {}",
                self.len
            )));
        }
        Ok(RdmaDesc {
            remote_addr: self.info.addr,
            rkey: self.info.rkey,
            len,
            qp_id,
        })
    }
}

/// Pre-registered reusable host buffer slab with zero-alloc `lease` and `release`.
///
/// The backing memory is allocated once with 4096-byte page alignment and registered
/// as a single `MrHandle`. Callers must deregister `pool.mr()` via `pool.deregister(backend)`
/// before dropping the pool when using a real verbs backend.
pub struct MrPool {
    pool_id: u64,
    base: NonNull<u8>,
    layout: Layout,
    slot_size: usize,
    slot_count: usize,
    mr: MrHandle,
    free_list: Vec<usize>,
    leased: Vec<bool>,
    deregistered: bool,
}

// SAFETY: `MrPool` uniquely owns its page-aligned heap allocation and does not
// share interior pointers across threads.
unsafe impl Send for MrPool {}

impl MrPool {
    /// Allocate and register a slab of `slot_count` slots, each `slot_size` bytes.
    pub fn new<B: RdmaBackend>(
        backend: &mut B,
        slot_size: usize,
        slot_count: usize,
        access: u32,
    ) -> Result<Self, RdmaError> {
        if slot_size == 0 || slot_count == 0 {
            return Err(RdmaError::InvalidArgument(
                "slot_size and slot_count must be non-zero".into(),
            ));
        }
        let total = slot_size
            .checked_mul(slot_count)
            .ok_or_else(|| RdmaError::InvalidArgument("pool size overflow".into()))?;
        let layout = Layout::from_size_align(total, 4096)
            .map_err(|e| RdmaError::InvalidArgument(format!("invalid layout: {e}")))?;
        // SAFETY: `total > 0` and alignment is a power of two (4096).
        let ptr = unsafe { alloc_zeroed(layout) };
        let base = NonNull::new(ptr)
            .ok_or_else(|| RdmaError::NotAvailable("host slab allocation failed".into()))?;

        // SAFETY: `base` points to `total` valid bytes kept alive by `Self`.
        let mr = match unsafe { backend.reg_mr(base.as_ptr(), total, access) } {
            Ok(mr) => mr,
            Err(err) => {
                unsafe { dealloc(base.as_ptr(), layout) };
                return Err(err);
            }
        };

        let mut free_list = Vec::with_capacity(slot_count);
        for i in (0..slot_count).rev() {
            free_list.push(i);
        }

        Ok(Self {
            pool_id: NEXT_MR_POOL_ID.fetch_add(1, Ordering::Relaxed),
            base,
            layout,
            slot_size,
            slot_count,
            mr,
            free_list,
            leased: vec![false; slot_count],
            deregistered: false,
        })
    }

    /// Return the underlying registered MR handle.
    pub fn mr(&self) -> MrHandle {
        self.mr
    }

    /// Size of each slot in bytes.
    pub fn slot_size(&self) -> usize {
        self.slot_size
    }

    /// Total number of slots in the slab.
    pub fn slot_count(&self) -> usize {
        self.slot_count
    }

    /// Number of currently free slots.
    pub fn available(&self) -> usize {
        self.free_list.len()
    }

    /// Lease a free slot without allocating.
    pub fn lease(&mut self) -> Result<MrSlot, RdmaError> {
        let index = self.free_list.pop().ok_or(RdmaError::PoolExhausted)?;
        self.leased[index] = true;
        let offset = index * self.slot_size;
        let info = MrInfo {
            addr: self.mr.info.addr + offset as u64,
            len: self.slot_size,
            lkey: self.mr.info.lkey,
            rkey: self.mr.info.rkey,
        };
        Ok(MrSlot {
            pool_id: self.pool_id,
            index,
            offset,
            len: self.slot_size,
            info,
        })
    }

    /// Return a previously leased slot to the free list without allocating.
    pub fn release(&mut self, slot: MrSlot) -> Result<(), RdmaError> {
        if slot.pool_id != self.pool_id {
            return Err(RdmaError::InvalidArgument(format!(
                "MrSlot pool_id {} does not match MrPool pool_id {}",
                slot.pool_id, self.pool_id
            )));
        }
        if slot.index >= self.slot_count {
            return Err(RdmaError::InvalidArgument(format!(
                "slot index {} out of range {}",
                slot.index, self.slot_count
            )));
        }
        if !self.leased[slot.index] {
            return Err(RdmaError::InvalidArgument(
                "double release of MrPool slot".into(),
            ));
        }
        if self.free_list.len() >= self.slot_count {
            return Err(RdmaError::InvalidArgument("MR pool free list full".into()));
        }
        self.leased[slot.index] = false;
        self.free_list.push(slot.index);
        Ok(())
    }

    /// Lease `n` free slots into `out` atomically.
    ///
    /// If fewer than `n` slots are available, any partially leased slots are
    /// rolled back to the free list and `Err(RdmaError::PoolExhausted)` is returned
    /// without modifying `out` or leaking slots.
    pub fn lease_n(&mut self, n: usize, out: &mut Vec<MrSlot>) -> Result<(), RdmaError> {
        if n == 0 {
            return Ok(());
        }
        if self.free_list.len() < n {
            return Err(RdmaError::PoolExhausted);
        }
        let start_len = out.len();
        out.reserve(n);
        for _ in 0..n {
            match self.lease() {
                Ok(slot) => out.push(slot),
                Err(err) => {
                    for slot in out.drain(start_len..) {
                        let _ = self.release(slot);
                    }
                    return Err(err);
                }
            }
        }
        Ok(())
    }

    /// Return all slots in `slots` back to the free list.
    ///
    /// Validates every slot before mutating pool state so an invalid slot in
    /// the batch fails cleanly without partially releasing the batch.
    pub fn release_n(&mut self, slots: &mut Vec<MrSlot>) -> Result<(), RdmaError> {
        if slots.is_empty() {
            return Ok(());
        }
        let mut marked = 0usize;
        for slot in slots.iter() {
            let err = if slot.pool_id != self.pool_id {
                Some(RdmaError::InvalidArgument(format!(
                    "MrSlot pool_id {} does not match MrPool pool_id {}",
                    slot.pool_id, self.pool_id
                )))
            } else if slot.index >= self.slot_count {
                Some(RdmaError::InvalidArgument(format!(
                    "slot index {} out of range {}",
                    slot.index, self.slot_count
                )))
            } else if !self.leased[slot.index] {
                Some(RdmaError::InvalidArgument(
                    "double or duplicate release of MrPool slot".into(),
                ))
            } else {
                None
            };
            if let Some(err) = err {
                for prev in &slots[..marked] {
                    self.leased[prev.index] = true;
                }
                return Err(err);
            }
            self.leased[slot.index] = false;
            marked += 1;
        }
        if self.free_list.len() + slots.len() > self.slot_count {
            for prev in &slots[..marked] {
                self.leased[prev.index] = true;
            }
            return Err(RdmaError::InvalidArgument("MR pool free list full".into()));
        }
        for slot in slots.drain(..) {
            self.free_list.push(slot.index);
        }
        Ok(())
    }

    /// Borrow a slot's backing memory as a shared slice.
    pub fn slot_slice(&self, slot: &MrSlot) -> &[u8] {
        assert!(!self.deregistered, "MrPool is already deregistered");
        assert_eq!(slot.pool_id, self.pool_id, "MrSlot pool_id mismatch");
        assert!(
            slot.index < self.slot_count && self.leased[slot.index],
            "MrSlot index {} is not currently leased",
            slot.index
        );
        assert!(
            slot.offset
                .checked_add(slot.len)
                .is_some_and(|end| end <= self.layout.size()),
            "MrSlot range out of bounds"
        );
        // SAFETY: slot offset and len are bounded by the allocated slab.
        unsafe { std::slice::from_raw_parts(self.base.as_ptr().add(slot.offset), slot.len) }
    }

    /// Borrow a slot's backing memory as a mutable slice.
    pub fn slot_slice_mut(&mut self, slot: &MrSlot) -> &mut [u8] {
        assert!(!self.deregistered, "MrPool is already deregistered");
        assert_eq!(slot.pool_id, self.pool_id, "MrSlot pool_id mismatch");
        assert!(
            slot.index < self.slot_count && self.leased[slot.index],
            "MrSlot index {} is not currently leased",
            slot.index
        );
        assert!(
            slot.offset
                .checked_add(slot.len)
                .is_some_and(|end| end <= self.layout.size()),
            "MrSlot range out of bounds"
        );
        // SAFETY: slot offset and len are bounded by the allocated slab and `&mut self`
        // guarantees unique access.
        unsafe { std::slice::from_raw_parts_mut(self.base.as_ptr().add(slot.offset), slot.len) }
    }

    /// Explicitly deregister the backing MR before dropping the slab.
    pub fn deregister<B: RdmaBackend>(&mut self, backend: &mut B) -> Result<(), RdmaError> {
        if !self.deregistered {
            backend.dereg_mr(self.mr)?;
            self.deregistered = true;
        }
        Ok(())
    }
}

impl Drop for MrPool {
    fn drop(&mut self) {
        if !self.deregistered {
            debug_assert!(
                self.deregistered,
                "MrPool dropped without calling deregister()"
            );
            // Leak the pinned backing pages rather than freeing memory the HCA may still DMA into.
            return;
        }
        // SAFETY: allocated with `alloc_zeroed(self.layout)` and MR has been deregistered.
        unsafe { dealloc(self.base.as_ptr(), self.layout) };
    }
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
    let port_dir = sysfs_root.join(dev_name).join("ports").join(port.to_string());
    let gids_dir = port_dir.join("gids");
    let types_dir = port_dir.join("gid_attrs").join("types");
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
    use crate::mock::MockRdmaBackend;

    #[test]
    fn mr_pool_lease_n_and_release_n_exact_capacity() {
        let mut backend = MockRdmaBackend::new();
        let mut pool = MrPool::new(&mut backend, 4096, 4, DEFAULT_MR_ACCESS).unwrap();
        let mut slots = Vec::new();

        pool.lease_n(0, &mut slots).unwrap();
        assert!(slots.is_empty());
        assert_eq!(pool.available(), 4);

        pool.lease_n(4, &mut slots).unwrap();
        assert_eq!(slots.len(), 4);
        assert_eq!(pool.available(), 0);
        // Distinct indices and non-overlapping offsets.
        let mut seen = [false; 4];
        for s in &slots {
            assert!(!seen[s.index]);
            seen[s.index] = true;
            assert_eq!(s.offset, s.index * 4096);
        }

        pool.release_n(&mut slots).unwrap();
        assert!(slots.is_empty());
        assert_eq!(pool.available(), 4);

        pool.deregister(&mut backend).unwrap();
    }

    #[test]
    fn mr_pool_lease_n_rollback_on_exhaustion() {
        let mut backend = MockRdmaBackend::new();
        let mut pool = MrPool::new(&mut backend, 4096, 3, DEFAULT_MR_ACCESS).unwrap();
        let mut slots = Vec::new();

        pool.lease_n(2, &mut slots).unwrap();
        assert_eq!(slots.len(), 2);
        assert_eq!(pool.available(), 1);

        // Request 2 more when only 1 is free: must fail atomically and preserve existing slots.
        let err = pool.lease_n(2, &mut slots).unwrap_err();
        assert!(matches!(err, RdmaError::PoolExhausted));
        assert_eq!(slots.len(), 2);
        assert_eq!(pool.available(), 1);

        // The 1 remaining slot is still leasable.
        pool.lease_n(1, &mut slots).unwrap();
        assert_eq!(slots.len(), 3);
        assert_eq!(pool.available(), 0);

        pool.release_n(&mut slots).unwrap();
        assert_eq!(pool.available(), 3);

        // Exhaustion from empty pool leaves pool untouched.
        let err = pool.lease_n(4, &mut slots).unwrap_err();
        assert!(matches!(err, RdmaError::PoolExhausted));
        assert!(slots.is_empty());
        assert_eq!(pool.available(), 3);

        pool.deregister(&mut backend).unwrap();
    }

    #[test]
    fn mr_pool_release_n_rejects_foreign_pool_atomically() {
        let mut backend = MockRdmaBackend::new();
        let mut pool_a = MrPool::new(&mut backend, 4096, 2, DEFAULT_MR_ACCESS).unwrap();
        let mut pool_b = MrPool::new(&mut backend, 4096, 1, DEFAULT_MR_ACCESS).unwrap();
        let mut slots = Vec::new();
        pool_a.lease_n(1, &mut slots).unwrap();
        slots.push(pool_b.lease().unwrap());

        let err = pool_a.release_n(&mut slots).unwrap_err();
        assert!(matches!(err, RdmaError::InvalidArgument(_)));
        // Neither slot was mutated or dropped.
        assert_eq!(slots.len(), 2);
        assert_eq!(pool_a.available(), 1);
        assert_eq!(pool_b.available(), 0);

        let foreign = slots.pop().unwrap();
        pool_b.release(foreign).unwrap();
        pool_a.release_n(&mut slots).unwrap();
        assert_eq!(pool_a.available(), 2);
        assert_eq!(pool_b.available(), 1);

        pool_a.deregister(&mut backend).unwrap();
        pool_b.deregister(&mut backend).unwrap();
    }

    #[test]
    fn mr_pool_release_n_rejects_duplicate_index_atomically() {
        let mut backend = MockRdmaBackend::new();
        let mut pool = MrPool::new(&mut backend, 4096, 2, DEFAULT_MR_ACCESS).unwrap();
        let s0 = pool.lease().unwrap();
        let dup = MrSlot {
            pool_id: s0.pool_id,
            index: s0.index,
            offset: s0.offset,
            len: s0.len,
            info: s0.info,
        };
        let mut batch = vec![s0, dup];

        let err = pool.release_n(&mut batch).unwrap_err();
        assert!(matches!(err, RdmaError::InvalidArgument(_)));
        assert_eq!(batch.len(), 2);
        assert_eq!(pool.available(), 1);
        assert!(pool.leased[batch[0].index]);

        batch.pop();
        pool.release_n(&mut batch).unwrap();
        assert_eq!(pool.available(), 2);

        pool.deregister(&mut backend).unwrap();
    }

    #[test]
    fn mr_pool_slot_slice_panics_when_deregistered() {
        let mut backend = MockRdmaBackend::new();
        let mut pool = MrPool::new(&mut backend, 4096, 1, DEFAULT_MR_ACCESS).unwrap();
        let slot = pool.lease().unwrap();
        pool.deregister(&mut backend).unwrap();
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = pool.slot_slice(&slot);
        }));
        assert!(res.is_err(), "expected panic on deregistered pool");
    }

    #[test]
    fn mr_pool_slot_slice_mut_panics_when_unleased() {
        let mut backend = MockRdmaBackend::new();
        let mut pool = MrPool::new(&mut backend, 4096, 1, DEFAULT_MR_ACCESS).unwrap();
        let slot = pool.lease().unwrap();
        let forged = MrSlot {
            pool_id: slot.pool_id,
            index: slot.index,
            offset: slot.offset,
            len: slot.len,
            info: slot.info,
        };
        pool.release(slot).unwrap();
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = pool.slot_slice_mut(&forged);
        }));
        assert!(res.is_err(), "expected panic on unleased slot");
        pool.deregister(&mut backend).unwrap();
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
