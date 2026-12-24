//! Deterministic in-process mock RDMA backend for loopback and fault-injection tests.

use std::collections::{HashMap, VecDeque};
use std::os::unix::io::RawFd;

use crate::wire::{RdmaDesc, RdmaEndpointInfo};
use crate::{
    CqHandle, MrHandle, MrInfo, QpHandle, QpInitConfig, QpState, RdmaBackend, RdmaCapabilities,
    RdmaError, WcStatus, WorkCompletion,
};

/// Fault injection modes supported by `MockRdmaBackend`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum MockFault {
    #[default]
    None,
    /// Fail the next posted op with `WcStatus::WrFlushErr`.
    WrFlushErr,
    /// Fail the next posted op with `WcStatus::RemInvReqErr`.
    RemInvReqErr,
    /// Fail the next posted op with `WcStatus::RemAccessErr`.
    RemAccessErr,
    /// Fail the next posted op with `WcStatus::RetryExcErr`.
    RetryExcErr,
    /// Drop/reset the QP to `QpState::Reset` on the next posted op.
    QpReset,
    /// Reject the next post immediately with `RdmaError::CqFull`.
    CqFull,
}

struct MockMr {
    addr: u64,
    len: usize,
    lkey: u32,
    rkey: u32,
    access: u32,
    in_flight: usize,
}

struct MockCq {
    depth: u32,
    entries: VecDeque<WorkCompletion>,
    armed: bool,
    solicited_only: bool,
    comp_channel_fd: Option<RawFd>,
}

struct PendingWr {
    wr_id: u64,
    signaled: bool,
    local_mr_id: Option<u64>,
    remote_mr_id: Option<u64>,
}

struct MockQp {
    qpn: u32,
    state: QpState,
    send_cq: u32,
    _recv_cq: u32,
    next_fault: MockFault,
    remote: Option<RdmaEndpointInfo>,
    pending_wrs: VecDeque<PendingWr>,
}

/// In-process RDMA loopback backend with deterministic fault injection.
///
/// Models real `mlx5`/`irdma` behavior:
/// - `RDMA_WRITE` completions report `byte_len = 0` by default (hardware leaves
///   this field undefined), unless overridden with `inject_next_write_byte_len`.
/// - Tracks in-flight WR references per MR and rejects `dereg_mr` with
///   [`RdmaError::MrBusy`] until completions are polled or the QP is reset/destroyed.
pub struct MockRdmaBackend {
    caps: RdmaCapabilities,
    next_mr_id: u64,
    next_key: u32,
    next_cq_id: u32,
    next_qp_id: u32,
    mrs: HashMap<u64, MockMr>,
    lkey_to_mr: HashMap<u32, u64>,
    rkey_to_mr: HashMap<u32, u64>,
    cqs: HashMap<u32, MockCq>,
    qps: HashMap<u32, MockQp>,
    qpn_to_qp_id: HashMap<u32, u32>,
    gid: [u8; 16],
    lid: u16,
    force_cq_full: bool,
    next_wc_status: Option<WcStatus>,
    next_read_byte_len: Option<u32>,
    next_write_byte_len: Option<u32>,
    next_dereg_mr_errno: Option<i32>,
    next_destroy_qp_errno: Option<i32>,
}

impl Default for MockRdmaBackend {
    fn default() -> Self {
        Self::new()
    }
}

impl MockRdmaBackend {
    /// Create a mock RDMA backend with sensible RoCEv2-like defaults.
    pub fn new() -> Self {
        Self {
            caps: RdmaCapabilities {
                max_qp_wr: 1024,
                max_sge: 4,
                max_rd_atomic: 8,
                active_mtu: 4096,
                max_mr_size: 1u64 << 32,
            },
            next_mr_id: 1,
            next_key: 0x1001,
            next_cq_id: 1,
            next_qp_id: 1,
            mrs: HashMap::new(),
            lkey_to_mr: HashMap::new(),
            rkey_to_mr: HashMap::new(),
            cqs: HashMap::new(),
            qps: HashMap::new(),
            qpn_to_qp_id: HashMap::new(),
            gid: [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff, 127, 0, 0, 1],
            lid: 0,
            force_cq_full: false,
            next_wc_status: None,
            next_read_byte_len: None,
            next_write_byte_len: None,
            next_dereg_mr_errno: None,
            next_destroy_qp_errno: None,
        }
    }

    /// Inject a one-shot fault on `qp`.
    pub fn inject_fault(&mut self, qp: QpHandle, fault: MockFault) -> Result<(), RdmaError> {
        let entry = self
            .qps
            .get_mut(&qp.id)
            .ok_or_else(|| RdmaError::InvalidArgument(format!("unknown qp {}", qp.id)))?;
        entry.next_fault = fault;
        Ok(())
    }

    /// Force a QP directly into `QpState::Reset` (simulating remote drop/reset).
    ///
    /// Releases in-flight MR references held by pending WRs on this QP.
    pub fn reset_qp(&mut self, qp: QpHandle) -> Result<(), RdmaError> {
        let (qps, mrs) = (&mut self.qps, &mut self.mrs);
        let entry = qps
            .get_mut(&qp.id)
            .ok_or_else(|| RdmaError::InvalidArgument(format!("unknown qp {}", qp.id)))?;
        entry.state = QpState::Reset;
        entry.remote = None;
        while let Some(wr) = entry.pending_wrs.pop_front() {
            Self::release_mr_refs_in(mrs, wr.local_mr_id, wr.remote_mr_id);
        }
        Ok(())
    }

    /// Query the current state of `qp`.
    pub fn qp_state(&self, qp: QpHandle) -> Option<QpState> {
        self.qps.get(&qp.id).map(|q| q.state)
    }

    /// Query the current in-flight WR reference count of `mr`.
    pub fn mr_in_flight(&self, mr: MrHandle) -> Option<usize> {
        self.mrs.get(&mr.id).map(|m| m.in_flight)
    }

    /// Toggle a global CQ-full fault for the next `post_rdma_*` call.
    pub fn set_cq_full(&mut self, full: bool) {
        self.force_cq_full = full;
    }

    /// Inject a one-shot `WcStatus` for the next posted RDMA operation.
    pub fn inject_next_wc_status(&mut self, status: WcStatus) {
        self.next_wc_status = Some(status);
    }

    /// Inject a one-shot `byte_len` for the next signaled `RDMA_READ` completion.
    pub fn inject_next_read_byte_len(&mut self, byte_len: u32) {
        self.next_read_byte_len = Some(byte_len);
    }

    /// Inject a one-shot `byte_len` for the next signaled `RDMA_WRITE` completion.
    ///
    /// By default, `RDMA_WRITE` returns `0` to match `mlx5`/`irdma` behavior.
    pub fn inject_next_write_byte_len(&mut self, byte_len: u32) {
        self.next_write_byte_len = Some(byte_len);
    }

    /// Inject a one-shot `errno` failure for the next `dereg_mr` call.
    pub fn inject_next_dereg_mr_error(&mut self, errno: i32) {
        self.next_dereg_mr_errno = Some(errno);
    }

    /// Inject a one-shot `errno` failure for the next `destroy_qp` call.
    pub fn inject_next_destroy_qp_error(&mut self, errno: i32) {
        self.next_destroy_qp_errno = Some(errno);
    }

    /// Check whether `req_notify_cq` was called on `cq` since the last completion.
    pub fn is_cq_armed(&self, cq: CqHandle) -> bool {
        self.cqs.get(&cq.id).map(|c| c.armed).unwrap_or(false)
    }

    fn find_mr_by_lkey(&self, lkey: u32) -> Option<(u64, &MockMr)> {
        let id = *self.lkey_to_mr.get(&lkey)?;
        let mr = self.mrs.get(&id)?;
        Some((id, mr))
    }

    fn find_mr_by_rkey(&self, rkey: u32) -> Option<(u64, &MockMr)> {
        let id = *self.rkey_to_mr.get(&rkey)?;
        let mr = self.mrs.get(&id)?;
        Some((id, mr))
    }

    /// Match a loopback remote descriptor to a local MR only when its byte
    /// range `[remote_addr, remote_addr + len)` actually lies inside that MR.
    fn find_loopback_remote_mr_id(&self, remote: &RdmaDesc, len: usize) -> Option<u64> {
        let (id, mr) = self.find_mr_by_rkey(remote.rkey)?;
        Self::check_range(remote.remote_addr, len, mr)
            .ok()
            .map(|_| id)
    }

    fn check_range(addr: u64, len: usize, mr: &MockMr) -> Result<usize, RdmaError> {
        if addr < mr.addr {
            return Err(RdmaError::InvalidArgument("address below MR base".into()));
        }
        let off = (addr - mr.addr) as usize;
        let end = off
            .checked_add(len)
            .ok_or_else(|| RdmaError::InvalidArgument("MR range overflow".into()))?;
        if end > mr.len {
            return Err(RdmaError::InvalidArgument("MR range out of bounds".into()));
        }
        Ok(off)
    }

    fn push_wc(&mut self, cq_id: u32, wc: WorkCompletion) -> Result<(), RdmaError> {
        let cq = self
            .cqs
            .get_mut(&cq_id)
            .ok_or_else(|| RdmaError::InvalidArgument(format!("unknown cq {cq_id}")))?;
        if cq.entries.len() as u32 >= cq.depth {
            return Err(RdmaError::CqFull);
        }
        cq.entries.push_back(wc);
        cq.armed = false;
        Ok(())
    }

    fn retain_mr_refs(&mut self, local_mr_id: Option<u64>, remote_mr_id: Option<u64>) {
        if let Some(id) = local_mr_id {
            if let Some(mr) = self.mrs.get_mut(&id) {
                mr.in_flight = mr.in_flight.saturating_add(1);
            }
        }
        if let Some(id) = remote_mr_id {
            if Some(id) != local_mr_id {
                if let Some(mr) = self.mrs.get_mut(&id) {
                    mr.in_flight = mr.in_flight.saturating_add(1);
                }
            }
        }
    }

    fn release_mr_refs_in(
        mrs: &mut HashMap<u64, MockMr>,
        local_mr_id: Option<u64>,
        remote_mr_id: Option<u64>,
    ) {
        if let Some(id) = local_mr_id {
            if let Some(mr) = mrs.get_mut(&id) {
                mr.in_flight = mr.in_flight.saturating_sub(1);
            }
        }
        if let Some(id) = remote_mr_id {
            if Some(id) != local_mr_id {
                if let Some(mr) = mrs.get_mut(&id) {
                    mr.in_flight = mr.in_flight.saturating_sub(1);
                }
            }
        }
    }

    fn complete_wr(&mut self, qpn: u32, wr_id: u64, is_error: bool) {
        let Some(&qp_id) = self.qpn_to_qp_id.get(&qpn) else {
            return;
        };
        let (qps, mrs) = (&mut self.qps, &mut self.mrs);
        let Some(qp) = qps.get_mut(&qp_id) else {
            return;
        };
        let Some(pos) = qp
            .pending_wrs
            .iter()
            .position(|w| w.wr_id == wr_id && (is_error || w.signaled))
        else {
            return;
        };
        for _ in 0..=pos {
            if let Some(wr) = qp.pending_wrs.pop_front() {
                Self::release_mr_refs_in(mrs, wr.local_mr_id, wr.remote_mr_id);
            }
        }
    }

    fn push_pending_and_wc(
        &mut self,
        qp_id: u32,
        cq_id: u32,
        wr_id: u64,
        local_mr_id: Option<u64>,
        remote_mr_id: Option<u64>,
        wc: Option<WorkCompletion>,
    ) -> Result<(), RdmaError> {
        let signaled = wc.is_some();
        if let Some(w) = wc {
            self.push_wc(cq_id, w)?;
        }
        self.retain_mr_refs(local_mr_id, remote_mr_id);
        if let Some(qp) = self.qps.get_mut(&qp_id) {
            qp.pending_wrs.push_back(PendingWr {
                wr_id,
                signaled,
                local_mr_id,
                remote_mr_id,
            });
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_rdma(
        &mut self,
        qp: QpHandle,
        wr_id: u64,
        local: &MrInfo,
        local_offset: usize,
        len: usize,
        remote: &RdmaDesc,
        signaled: bool,
        is_write: bool,
    ) -> Result<(), RdmaError> {
        if self.force_cq_full {
            return Err(RdmaError::CqFull);
        }
        let (qpn, send_cq, state, fault) = {
            let entry = self
                .qps
                .get_mut(&qp.id)
                .ok_or_else(|| RdmaError::InvalidArgument(format!("unknown qp {}", qp.id)))?;
            let fault = std::mem::take(&mut entry.next_fault);
            (entry.qpn, entry.send_cq, entry.state, fault)
        };

        if state != QpState::Rts {
            return Err(RdmaError::InvalidState {
                expected: QpState::Rts,
                actual: state,
            });
        }

        let opcode = if is_write { 0 } else { 2 };
        let known_local_id = self.find_mr_by_lkey(local.lkey).map(|(id, _)| id);
        let known_remote_id = self.find_loopback_remote_mr_id(remote, len);

        if let Some(status) = self.next_wc_status.take() {
            return self.push_pending_and_wc(
                qp.id,
                send_cq,
                wr_id,
                known_local_id,
                known_remote_id,
                Some(WorkCompletion {
                    wr_id,
                    status,
                    opcode,
                    byte_len: 0,
                    qp_num: qpn,
                }),
            );
        }

        let fault_status = match fault {
            MockFault::CqFull => return Err(RdmaError::CqFull),
            MockFault::QpReset => {
                let (qps, mrs) = (&mut self.qps, &mut self.mrs);
                if let Some(entry) = qps.get_mut(&qp.id) {
                    entry.state = QpState::Reset;
                    entry.remote = None;
                    while let Some(wr) = entry.pending_wrs.pop_front() {
                        Self::release_mr_refs_in(mrs, wr.local_mr_id, wr.remote_mr_id);
                    }
                }
                return Err(RdmaError::InvalidState {
                    expected: QpState::Rts,
                    actual: QpState::Reset,
                });
            }
            MockFault::WrFlushErr => Some(WcStatus::WrFlushErr),
            MockFault::RemInvReqErr => Some(WcStatus::RemInvReqErr),
            MockFault::RemAccessErr => Some(WcStatus::RemAccessErr),
            MockFault::RetryExcErr => Some(WcStatus::RetryExcErr),
            MockFault::None => None,
        };
        if let Some(status) = fault_status {
            return self.push_pending_and_wc(
                qp.id,
                send_cq,
                wr_id,
                known_local_id,
                known_remote_id,
                Some(WorkCompletion {
                    wr_id,
                    status,
                    opcode,
                    byte_len: 0,
                    qp_num: qpn,
                }),
            );
        }

        if len > remote.len as usize {
            return Err(RdmaError::InvalidArgument(format!(
                "transfer len {len} exceeds remote descriptor len {}",
                remote.len
            )));
        }

        let (local_mr_id, local_mr) = self
            .find_mr_by_lkey(local.lkey)
            .ok_or_else(|| RdmaError::InvalidArgument("unknown local lkey".into()))?;
        let local_addr = local
            .addr
            .checked_add(local_offset as u64)
            .ok_or_else(|| RdmaError::InvalidArgument("local addr overflow".into()))?;
        let _ = Self::check_range(local_addr, len, local_mr)?;

        if !is_write && (local_mr.access & crate::IBV_ACCESS_LOCAL_WRITE) == 0 {
            return self.push_pending_and_wc(
                qp.id,
                send_cq,
                wr_id,
                Some(local_mr_id),
                known_remote_id,
                Some(WorkCompletion {
                    wr_id,
                    status: WcStatus::LocProtErr,
                    opcode: 2,
                    byte_len: 0,
                    qp_num: qpn,
                }),
            );
        }

        let Some((remote_mr_id, remote_mr)) = self.find_mr_by_rkey(remote.rkey) else {
            return self.push_pending_and_wc(
                qp.id,
                send_cq,
                wr_id,
                Some(local_mr_id),
                None,
                Some(WorkCompletion {
                    wr_id,
                    status: WcStatus::RemAccessErr,
                    opcode,
                    byte_len: 0,
                    qp_num: qpn,
                }),
            );
        };

        let required_access = if is_write {
            crate::IBV_ACCESS_REMOTE_WRITE
        } else {
            crate::IBV_ACCESS_REMOTE_READ
        };
        if (remote_mr.access & required_access) == 0
            || Self::check_range(remote.remote_addr, len, remote_mr).is_err()
        {
            return self.push_pending_and_wc(
                qp.id,
                send_cq,
                wr_id,
                Some(local_mr_id),
                known_remote_id,
                Some(WorkCompletion {
                    wr_id,
                    status: WcStatus::RemAccessErr,
                    opcode,
                    byte_len: 0,
                    qp_num: qpn,
                }),
            );
        }

        if len > 0 {
            let src = if is_write {
                local_addr as *const u8
            } else {
                remote.remote_addr as *const u8
            };
            let dst = if is_write {
                remote.remote_addr as *mut u8
            } else {
                local_addr as *mut u8
            };
            // SAFETY: Both ranges were validated against registered host MRs above.
            // `copy` handles overlapping loopback regions safely.
            unsafe {
                std::ptr::copy(src, dst, len);
            }
        }

        let wc = if signaled {
            let byte_len = if is_write {
                self.next_write_byte_len.take().unwrap_or(0)
            } else {
                self.next_read_byte_len.take().unwrap_or(len as u32)
            };
            Some(WorkCompletion {
                wr_id,
                status: WcStatus::Success,
                opcode,
                byte_len,
                qp_num: qpn,
            })
        } else {
            None
        };
        self.push_pending_and_wc(
            qp.id,
            send_cq,
            wr_id,
            Some(local_mr_id),
            Some(remote_mr_id),
            wc,
        )
    }
}

impl RdmaBackend for MockRdmaBackend {
    fn capabilities(&self) -> &RdmaCapabilities {
        &self.caps
    }

    fn query_gid(&self, _port: u8, _gid_index: u8) -> Result<[u8; 16], RdmaError> {
        Ok(self.gid)
    }

    fn query_port_lid(&self, _port: u8) -> Result<u16, RdmaError> {
        Ok(self.lid)
    }

    unsafe fn reg_mr(
        &mut self,
        addr: *mut u8,
        len: usize,
        access: u32,
    ) -> Result<MrHandle, RdmaError> {
        if addr.is_null() || len == 0 {
            return Err(RdmaError::InvalidArgument(
                "MR addr must be non-null and len > 0".into(),
            ));
        }
        let id = self.next_mr_id;
        self.next_mr_id += 1;
        let key = self.next_key;
        self.next_key += 1;
        let mr = MockMr {
            addr: addr as u64,
            len,
            lkey: key,
            rkey: key,
            access,
            in_flight: 0,
        };
        let info = MrInfo {
            addr: mr.addr,
            len: mr.len,
            lkey: mr.lkey,
            rkey: mr.rkey,
        };
        self.lkey_to_mr.insert(mr.lkey, id);
        self.rkey_to_mr.insert(mr.rkey, id);
        self.mrs.insert(id, mr);
        Ok(MrHandle { id, info })
    }

    fn reg_dmabuf_mr(
        &mut self,
        _fd: RawFd,
        _offset: u64,
        _len: usize,
        _iova: u64,
        _access: u32,
    ) -> Result<MrHandle, RdmaError> {
        Err(RdmaError::NotAvailable(
            "MockRdmaBackend does not support reg_dmabuf_mr".into(),
        ))
    }

    fn dereg_mr(&mut self, mr: MrHandle) -> Result<(), RdmaError> {
        if let Some(errno) = self.next_dereg_mr_errno.take() {
            return Err(RdmaError::Syscall {
                op: "ibv_dereg_mr",
                errno,
            });
        }
        let entry = self
            .mrs
            .get(&mr.id)
            .ok_or_else(|| RdmaError::InvalidArgument(format!("unknown mr {}", mr.id)))?;
        if entry.in_flight > 0 {
            return Err(RdmaError::MrBusy {
                mr_id: mr.id,
                in_flight: entry.in_flight,
            });
        }
        let (lkey, rkey) = (entry.lkey, entry.rkey);
        self.mrs.remove(&mr.id);
        self.lkey_to_mr.remove(&lkey);
        self.rkey_to_mr.remove(&rkey);
        Ok(())
    }

    fn create_cq(&mut self, depth: u32, use_comp_channel: bool) -> Result<CqHandle, RdmaError> {
        if depth == 0 {
            return Err(RdmaError::InvalidArgument("cq depth must be > 0".into()));
        }
        let id = self.next_cq_id;
        self.next_cq_id += 1;
        self.cqs.insert(
            id,
            MockCq {
                depth,
                entries: VecDeque::with_capacity(depth as usize),
                armed: false,
                solicited_only: false,
                comp_channel_fd: if use_comp_channel { Some(-1) } else { None },
            },
        );
        Ok(CqHandle { id, depth })
    }

    fn destroy_cq(&mut self, cq: CqHandle) -> Result<(), RdmaError> {
        self.cqs
            .remove(&cq.id)
            .ok_or_else(|| RdmaError::InvalidArgument(format!("unknown cq {}", cq.id)))?;
        Ok(())
    }

    fn create_qp(
        &mut self,
        send_cq: CqHandle,
        recv_cq: CqHandle,
        _cfg: &QpInitConfig,
    ) -> Result<QpHandle, RdmaError> {
        if !self.cqs.contains_key(&send_cq.id) || !self.cqs.contains_key(&recv_cq.id) {
            return Err(RdmaError::InvalidArgument("unknown CQ handle".into()));
        }
        let id = self.next_qp_id;
        self.next_qp_id += 1;
        let qpn = 0x100 + id;
        self.qps.insert(
            id,
            MockQp {
                qpn,
                state: QpState::Reset,
                send_cq: send_cq.id,
                _recv_cq: recv_cq.id,
                next_fault: MockFault::None,
                remote: None,
                pending_wrs: VecDeque::new(),
            },
        );
        self.qpn_to_qp_id.insert(qpn, id);
        Ok(QpHandle { id, qpn })
    }

    fn modify_qp_init(
        &mut self,
        qp: QpHandle,
        _port: u8,
        _pkey_index: u16,
        _access: u32,
    ) -> Result<(), RdmaError> {
        let entry = self
            .qps
            .get_mut(&qp.id)
            .ok_or_else(|| RdmaError::InvalidArgument(format!("unknown qp {}", qp.id)))?;
        if entry.state != QpState::Reset {
            return Err(RdmaError::InvalidState {
                expected: QpState::Reset,
                actual: entry.state,
            });
        }
        entry.state = QpState::Init;
        Ok(())
    }

    fn modify_qp_rtr(
        &mut self,
        qp: QpHandle,
        _port: u8,
        remote: &RdmaEndpointInfo,
        _local_gid_index: u8,
    ) -> Result<(), RdmaError> {
        let entry = self
            .qps
            .get_mut(&qp.id)
            .ok_or_else(|| RdmaError::InvalidArgument(format!("unknown qp {}", qp.id)))?;
        if entry.state != QpState::Init {
            return Err(RdmaError::InvalidState {
                expected: QpState::Init,
                actual: entry.state,
            });
        }
        entry.remote = Some(*remote);
        entry.state = QpState::Rtr;
        Ok(())
    }

    fn modify_qp_rts(
        &mut self,
        qp: QpHandle,
        _sq_psn: u32,
        _timeout: u8,
        _retry_cnt: u8,
        _rnr_retry: u8,
        _max_rd_atomic: u8,
    ) -> Result<(), RdmaError> {
        let entry = self
            .qps
            .get_mut(&qp.id)
            .ok_or_else(|| RdmaError::InvalidArgument(format!("unknown qp {}", qp.id)))?;
        if entry.state != QpState::Rtr {
            return Err(RdmaError::InvalidState {
                expected: QpState::Rtr,
                actual: entry.state,
            });
        }
        entry.state = QpState::Rts;
        Ok(())
    }

    fn destroy_qp(&mut self, qp: QpHandle) -> Result<(), RdmaError> {
        if let Some(errno) = self.next_destroy_qp_errno.take() {
            return Err(RdmaError::Syscall {
                op: "ibv_destroy_qp",
                errno,
            });
        }
        let mut entry = self
            .qps
            .remove(&qp.id)
            .ok_or_else(|| RdmaError::InvalidArgument(format!("unknown qp {}", qp.id)))?;
        self.qpn_to_qp_id.remove(&entry.qpn);
        while let Some(wr) = entry.pending_wrs.pop_front() {
            Self::release_mr_refs_in(&mut self.mrs, wr.local_mr_id, wr.remote_mr_id);
        }
        Ok(())
    }

    fn post_rdma_write(
        &mut self,
        qp: QpHandle,
        wr_id: u64,
        local: &MrInfo,
        local_offset: usize,
        len: usize,
        remote: &RdmaDesc,
        signaled: bool,
    ) -> Result<(), RdmaError> {
        self.execute_rdma(qp, wr_id, local, local_offset, len, remote, signaled, true)
    }

    fn post_rdma_read(
        &mut self,
        qp: QpHandle,
        wr_id: u64,
        local: &MrInfo,
        local_offset: usize,
        len: usize,
        remote: &RdmaDesc,
        signaled: bool,
    ) -> Result<(), RdmaError> {
        self.execute_rdma(qp, wr_id, local, local_offset, len, remote, signaled, false)
    }

    fn poll_cq_into(
        &mut self,
        cq: CqHandle,
        out: &mut Vec<WorkCompletion>,
        max_entries: usize,
    ) -> Result<usize, RdmaError> {
        out.clear();
        if !self.cqs.contains_key(&cq.id) {
            return Err(RdmaError::InvalidArgument(format!("unknown cq {}", cq.id)));
        }
        let mut count = 0;
        while count < max_entries {
            let next_wc = self.cqs.get_mut(&cq.id).and_then(|c| c.entries.pop_front());
            match next_wc {
                Some(wc) => {
                    self.complete_wr(wc.qp_num, wc.wr_id, wc.status != WcStatus::Success);
                    out.push(wc);
                    count += 1;
                }
                None => break,
            }
        }
        Ok(count)
    }

    fn req_notify_cq(&mut self, cq: CqHandle, solicited_only: bool) -> Result<(), RdmaError> {
        let entry = self
            .cqs
            .get_mut(&cq.id)
            .ok_or_else(|| RdmaError::InvalidArgument(format!("unknown cq {}", cq.id)))?;
        entry.armed = true;
        entry.solicited_only = solicited_only;
        Ok(())
    }

    fn comp_channel_fd(&self, cq: CqHandle) -> Option<RawFd> {
        self.cqs.get(&cq.id).and_then(|c| c.comp_channel_fd)
    }
}
