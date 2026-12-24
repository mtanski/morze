//! CQ/QP lifecycle, one-sided WR posting, MR refcount tracking, and CQ polling for `VerbsBackend`.

use std::collections::VecDeque;
use std::os::raw::{c_int, c_void};
use std::os::unix::io::RawFd;
use std::ptr;

use super::{
    last_errno, mtu_to_enum, verb_errno_direct, verb_errno_from_ret, CqEntry, IbvAhAttr, IbvCq,
    IbvGlobalRoute, IbvQpAttr, IbvQpCap, IbvQpInitAttr, IbvSendWr, IbvSendWrRdma, IbvSendWrUnion,
    IbvSge, IbvWc, PendingWr, QpEntry, VerbsBackend, ERRNO_EAGAIN, IBV_QPS_INIT, IBV_QPS_RTR,
    IBV_QPS_RTS, IBV_QPT_RC, IBV_QP_ACCESS_FLAGS, IBV_QP_AV, IBV_QP_DEST_QPN,
    IBV_QP_MAX_DEST_RD_ATOMIC, IBV_QP_MAX_QP_RD_ATOMIC, IBV_QP_MIN_RNR_TIMER, IBV_QP_PATH_MTU,
    IBV_QP_PKEY_INDEX, IBV_QP_PORT, IBV_QP_RETRY_CNT, IBV_QP_RNR_RETRY, IBV_QP_RQ_PSN,
    IBV_QP_SQ_PSN, IBV_QP_STATE, IBV_QP_TIMEOUT, IBV_SEND_SIGNALED,
};
use crate::wire::{RdmaDesc, RdmaEndpointInfo, RdmaTransport};
use crate::{
    CqHandle, MrInfo, QpHandle, QpInitConfig, RdmaError, WcStatus, WorkCompletion,
};

const MAX_WC_SCRATCH_LEN: usize = 4096;

const F_GETFL: c_int = 3;
const F_SETFL: c_int = 4;
const O_NONBLOCK: c_int = 0o4000;

extern "C" {
    fn fcntl(fd: c_int, cmd: c_int, ...) -> c_int;
}

fn set_nonblocking(fd: RawFd) -> Result<(), i32> {
    let flags = unsafe { fcntl(fd, F_GETFL) };
    if flags < 0 {
        return Err(last_errno());
    }
    if flags & O_NONBLOCK != 0 {
        return Ok(());
    }
    if unsafe { fcntl(fd, F_SETFL, flags | O_NONBLOCK) } < 0 {
        return Err(last_errno());
    }
    Ok(())
}

impl VerbsBackend {
    /// Release `pending_wrs` entries completed by a CQE on `qpn`.
    ///
    /// Per IB/RoCEv2 verbs semantics, unsignaled WRs queued *after* a failing
    /// WR remain owned by the HCA until their `IBV_WC_WR_FLUSH_ERR` CQE is
    /// polled (matched by `is_error || w.signaled`) or `destroy_qp` drains
    /// `pending_wrs`. Releasing them earlier would race HCA DMA.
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
                if let Some(id) = wr.local_mr_id {
                    if let Some(entry) = mrs.get_mut(&id) {
                        entry.in_flight = entry.in_flight.saturating_sub(1);
                    }
                }
            }
        }
    }

    /// Wait for and consume one completion channel event for `cq`.
    ///
    /// Tracks the unacknowledged event count so `destroy_cq` / `Drop` can call
    /// `ibv_ack_cq_events` before `ibv_destroy_cq` and avoid deadlocking.
    pub fn get_cq_event(&mut self, cq: CqHandle) -> Result<(), RdmaError> {
        let get_ev = self.syms.get_cq_event.ok_or_else(|| {
            RdmaError::NotAvailable("ibv_get_cq_event symbol not present".into())
        })?;
        let channel = {
            let entry = self
                .cqs
                .get(&cq.id)
                .ok_or_else(|| RdmaError::InvalidArgument(format!("unknown cq {}", cq.id)))?;
            if entry.channel.is_null() {
                return Err(RdmaError::InvalidArgument(
                    "CQ has no completion channel".into(),
                ));
            }
            entry.channel
        };
        let mut ev_cq: *mut IbvCq = ptr::null_mut();
        let mut ev_ctx: *mut c_void = ptr::null_mut();
        let rc = unsafe { get_ev(channel, &mut ev_cq, &mut ev_ctx) };
        if rc != 0 {
            return Err(RdmaError::Syscall {
                op: "ibv_get_cq_event",
                errno: last_errno(),
            });
        }
        if let Some(entry) = self.cqs.values_mut().find(|e| e.cq == ev_cq) {
            entry.unacked_events = entry.unacked_events.saturating_add(1);
        } else if let Some(ack_fn) = self.syms.ack_cq_events {
            if !ev_cq.is_null() {
                unsafe { ack_fn(ev_cq, 1) };
            }
        }
        Ok(())
    }

    /// Acknowledge up to `count` completion channel events for `cq`.
    pub fn ack_cq_events(&mut self, cq: CqHandle, count: u32) -> Result<(), RdmaError> {
        if count == 0 {
            return Ok(());
        }
        let ack_fn = self.syms.ack_cq_events.ok_or_else(|| {
            RdmaError::NotAvailable("ibv_ack_cq_events symbol not present".into())
        })?;
        let entry = self
            .cqs
            .get_mut(&cq.id)
            .ok_or_else(|| RdmaError::InvalidArgument(format!("unknown cq {}", cq.id)))?;
        let to_ack = count.min(entry.unacked_events);
        if to_ack > 0 {
            unsafe { ack_fn(entry.cq, to_ack) };
            entry.unacked_events -= to_ack;
        }
        Ok(())
    }

    /// Drain all currently queued completion channel events for `cq` until
    /// `EAGAIN`/`EWOULDBLOCK`, then acknowledge the drained count in batch.
    pub fn drain_cq_events(&mut self, cq: CqHandle) -> Result<u32, RdmaError> {
        let mut count = 0u32;
        loop {
            match self.get_cq_event(cq) {
                Ok(()) => count = count.saturating_add(1),
                Err(RdmaError::Syscall {
                    errno: ERRNO_EAGAIN,
                    ..
                }) => break,
                Err(err) => return Err(err),
            }
        }
        if count > 0 {
            self.ack_cq_events(cq, count)?;
        }
        Ok(count)
    }

    pub(crate) fn create_cq_impl(
        &mut self,
        depth: u32,
        use_comp_channel: bool,
    ) -> Result<CqHandle, RdmaError> {
        if depth == 0 || depth > c_int::MAX as u32 {
            return Err(RdmaError::InvalidArgument(format!(
                "cq depth {depth} out of range [1, {}]",
                c_int::MAX
            )));
        }
        let channel = if use_comp_channel {
            let ch = unsafe { (self.syms.create_comp_channel)(self.ctx) };
            if ch.is_null() {
                return Err(RdmaError::Syscall {
                    op: "ibv_create_comp_channel",
                    errno: last_errno(),
                });
            }
            let fd = unsafe { (*ch).fd };
            if let Err(errno) = set_nonblocking(fd) {
                unsafe { (self.syms.destroy_comp_channel)(ch) };
                return Err(RdmaError::Syscall {
                    op: "fcntl(O_NONBLOCK)",
                    errno,
                });
            }
            ch
        } else {
            ptr::null_mut()
        };

        let cq =
            unsafe { (self.syms.create_cq)(self.ctx, depth as c_int, ptr::null_mut(), channel, 0) };
        if cq.is_null() {
            let errno = last_errno();
            if !channel.is_null() {
                unsafe { (self.syms.destroy_comp_channel)(channel) };
            }
            return Err(RdmaError::Syscall {
                op: "ibv_create_cq",
                errno,
            });
        }

        let id = self.next_cq_id;
        self.next_cq_id += 1;
        let actual_depth = unsafe { (*cq).cqe.max(1) as u32 };
        self.cqs.insert(
            id,
            CqEntry {
                cq,
                channel,
                unacked_events: 0,
                sticky_poll_err: None,
            },
        );
        Ok(CqHandle {
            id,
            depth: actual_depth,
        })
    }

    pub(crate) fn destroy_cq_impl(&mut self, cq: CqHandle) -> Result<(), RdmaError> {
        let (cq_ptr, channel, unacked) = {
            let entry = self
                .cqs
                .get(&cq.id)
                .ok_or_else(|| RdmaError::InvalidArgument(format!("unknown cq {}", cq.id)))?;
            (entry.cq, entry.channel, entry.unacked_events)
        };
        if unacked > 0 {
            if let Some(ack_fn) = self.syms.ack_cq_events {
                unsafe { ack_fn(cq_ptr, unacked) };
            }
            if let Some(entry) = self.cqs.get_mut(&cq.id) {
                entry.unacked_events = 0;
            }
        }
        let rc = unsafe { (self.syms.destroy_cq)(cq_ptr) };
        if rc != 0 {
            return Err(RdmaError::Syscall {
                op: "ibv_destroy_cq",
                errno: verb_errno_direct(rc),
            });
        }
        self.cqs.remove(&cq.id);
        if !channel.is_null() {
            unsafe { (self.syms.destroy_comp_channel)(channel) };
        }
        Ok(())
    }

    pub(crate) fn create_qp_impl(
        &mut self,
        send_cq: CqHandle,
        recv_cq: CqHandle,
        cfg: &QpInitConfig,
    ) -> Result<QpHandle, RdmaError> {
        let scq = self
            .cqs
            .get(&send_cq.id)
            .ok_or_else(|| RdmaError::InvalidArgument("unknown send_cq".into()))?
            .cq;
        let rcq = self
            .cqs
            .get(&recv_cq.id)
            .ok_or_else(|| RdmaError::InvalidArgument("unknown recv_cq".into()))?
            .cq;

        let clamped = self.caps.clamp_qp_config(cfg);
        let mut init = IbvQpInitAttr {
            qp_context: ptr::null_mut(),
            send_cq: scq,
            recv_cq: rcq,
            srq: ptr::null_mut(),
            cap: IbvQpCap {
                max_send_wr: clamped.max_send_wr,
                max_recv_wr: clamped.max_recv_wr,
                max_send_sge: clamped.max_send_sge,
                max_recv_sge: clamped.max_recv_sge,
                max_inline_data: clamped.max_inline_data,
            },
            qp_type: IBV_QPT_RC,
            sq_sig_all: 0,
        };
        let qp = unsafe { (self.syms.create_qp)(self.pd, &mut init) };
        if qp.is_null() {
            return Err(RdmaError::Syscall {
                op: "ibv_create_qp",
                errno: last_errno(),
            });
        }

        let id = self.next_qp_id;
        self.next_qp_id += 1;
        let qpn = unsafe { (*qp).qp_num };
        self.qps.insert(
            id,
            QpEntry {
                qp,
                qpn,
                pending_wrs: VecDeque::with_capacity(clamped.max_send_wr as usize),
            },
        );
        self.qpn_to_qp_id.insert(qpn, id);
        Ok(QpHandle { id, qpn })
    }

    pub(crate) fn modify_qp_init_impl(
        &mut self,
        qp: QpHandle,
        port: u8,
        pkey_index: u16,
        access: u32,
    ) -> Result<(), RdmaError> {
        let qp_ptr = self
            .qps
            .get(&qp.id)
            .ok_or_else(|| RdmaError::InvalidArgument(format!("unknown qp {}", qp.id)))?
            .qp;
        let mut attr = IbvQpAttr {
            qp_state: IBV_QPS_INIT,
            pkey_index,
            port_num: port,
            qp_access_flags: access as c_int,
            ..Default::default()
        };
        let mask = IBV_QP_STATE | IBV_QP_PKEY_INDEX | IBV_QP_PORT | IBV_QP_ACCESS_FLAGS;
        let rc = unsafe { (self.syms.modify_qp)(qp_ptr, &mut attr, mask) };
        if rc != 0 {
            return Err(RdmaError::Syscall {
                op: "ibv_modify_qp(INIT)",
                errno: verb_errno_direct(rc),
            });
        }
        Ok(())
    }

    pub(crate) fn modify_qp_rtr_impl(
        &mut self,
        qp: QpHandle,
        port: u8,
        remote: &RdmaEndpointInfo,
        local_gid_index: u8,
    ) -> Result<(), RdmaError> {
        let qp_ptr = self
            .qps
            .get(&qp.id)
            .ok_or_else(|| RdmaError::InvalidArgument(format!("unknown qp {}", qp.id)))?
            .qp;
        let use_grh = remote.transport == RdmaTransport::RoceV2 || remote.lid == 0;
        let mut attr = IbvQpAttr {
            qp_state: IBV_QPS_RTR,
            path_mtu: mtu_to_enum(remote.mtu.min(self.caps.active_mtu)),
            dest_qp_num: remote.qpn,
            rq_psn: remote.psn,
            max_dest_rd_atomic: self.caps.max_rd_atomic.max(1),
            min_rnr_timer: 12,
            ah_attr: IbvAhAttr {
                grh: IbvGlobalRoute {
                    dgid: remote.gid,
                    sgid_index: local_gid_index,
                    hop_limit: 64,
                    ..Default::default()
                },
                dlid: remote.lid,
                is_global: if use_grh { 1 } else { 0 },
                port_num: port,
                ..Default::default()
            },
            ..Default::default()
        };
        let mask = IBV_QP_STATE
            | IBV_QP_AV
            | IBV_QP_PATH_MTU
            | IBV_QP_DEST_QPN
            | IBV_QP_RQ_PSN
            | IBV_QP_MAX_DEST_RD_ATOMIC
            | IBV_QP_MIN_RNR_TIMER;
        let rc = unsafe { (self.syms.modify_qp)(qp_ptr, &mut attr, mask) };
        if rc != 0 {
            return Err(RdmaError::Syscall {
                op: "ibv_modify_qp(RTR)",
                errno: verb_errno_direct(rc),
            });
        }
        Ok(())
    }

    pub(crate) fn modify_qp_rts_impl(
        &mut self,
        qp: QpHandle,
        sq_psn: u32,
        timeout: u8,
        retry_cnt: u8,
        rnr_retry: u8,
        max_rd_atomic: u8,
    ) -> Result<(), RdmaError> {
        let qp_ptr = self
            .qps
            .get(&qp.id)
            .ok_or_else(|| RdmaError::InvalidArgument(format!("unknown qp {}", qp.id)))?
            .qp;
        let mut attr = IbvQpAttr {
            qp_state: IBV_QPS_RTS,
            sq_psn,
            timeout,
            retry_cnt,
            rnr_retry,
            max_rd_atomic: max_rd_atomic.min(self.caps.max_rd_atomic).max(1),
            ..Default::default()
        };
        let mask = IBV_QP_STATE
            | IBV_QP_TIMEOUT
            | IBV_QP_RETRY_CNT
            | IBV_QP_RNR_RETRY
            | IBV_QP_SQ_PSN
            | IBV_QP_MAX_QP_RD_ATOMIC;
        let rc = unsafe { (self.syms.modify_qp)(qp_ptr, &mut attr, mask) };
        if rc != 0 {
            return Err(RdmaError::Syscall {
                op: "ibv_modify_qp(RTS)",
                errno: verb_errno_direct(rc),
            });
        }
        Ok(())
    }

    pub(crate) fn destroy_qp_impl(&mut self, qp: QpHandle) -> Result<(), RdmaError> {
        let qp_ptr = self
            .qps
            .get(&qp.id)
            .ok_or_else(|| RdmaError::InvalidArgument(format!("unknown qp {}", qp.id)))?
            .qp;
        let rc = unsafe { (self.syms.destroy_qp)(qp_ptr) };
        if rc != 0 {
            return Err(RdmaError::Syscall {
                op: "ibv_destroy_qp",
                errno: verb_errno_direct(rc),
            });
        }
        if let Some(entry) = self.qps.remove(&qp.id) {
            self.qpn_to_qp_id.remove(&entry.qpn);
            for wr in entry.pending_wrs {
                if let Some(id) = wr.local_mr_id {
                    if let Some(mr) = self.mrs.get_mut(&id) {
                        mr.in_flight = mr.in_flight.saturating_sub(1);
                    }
                }
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn post_one_sided(
        &mut self,
        qp: QpHandle,
        wr_id: u64,
        local: &MrInfo,
        local_offset: usize,
        len: usize,
        remote: &RdmaDesc,
        signaled: bool,
        opcode: c_int,
    ) -> Result<(), RdmaError> {
        let qp_ptr = self
            .qps
            .get(&qp.id)
            .ok_or_else(|| RdmaError::InvalidArgument(format!("unknown qp {}", qp.id)))?
            .qp;
        let post_send = unsafe { (*self.ctx).ops.post_send }
            .ok_or_else(|| RdmaError::NotAvailable("ctx.ops.post_send is null".into()))?;

        let sge_len = u32::try_from(len).map_err(|_| {
            RdmaError::InvalidArgument(format!("transfer len {len} exceeds u32::MAX"))
        })?;
        let end = local_offset
            .checked_add(len)
            .ok_or_else(|| RdmaError::InvalidArgument("local MR slice overflow".into()))?;
        if end > local.len {
            return Err(RdmaError::InvalidArgument(format!(
                "local MR slice [{local_offset}, {end}) exceeds length {}",
                local.len
            )));
        }
        if len > remote.len as usize {
            return Err(RdmaError::InvalidArgument(format!(
                "transfer len {len} exceeds remote descriptor len {}",
                remote.len
            )));
        }
        remote
            .remote_addr
            .checked_add(len as u64)
            .ok_or_else(|| RdmaError::InvalidArgument("remote RDMA range overflow".into()))?;

        let mut sge = IbvSge {
            addr: local.addr + local_offset as u64,
            length: sge_len,
            lkey: local.lkey,
        };
        let mut wr = IbvSendWr {
            wr_id,
            next: ptr::null_mut(),
            sg_list: &mut sge,
            num_sge: 1,
            opcode,
            send_flags: if signaled { IBV_SEND_SIGNALED } else { 0 },
            imm_data_or_invalidate: 0,
            wr: IbvSendWrUnion {
                rdma: IbvSendWrRdma {
                    remote_addr: remote.remote_addr,
                    rkey: remote.rkey,
                    _pad: 0,
                },
            },
            qp_type_and_extra: [0; 7],
        };
        let mut bad_wr: *mut IbvSendWr = ptr::null_mut();
        let rc = unsafe { post_send(qp_ptr, &mut wr, &mut bad_wr) };
        if rc != 0 {
            return Err(RdmaError::Syscall {
                op: "ibv_post_send",
                errno: verb_errno_direct(rc),
            });
        }

        // Only track the local MR referenced by `lkey`. Remote DMA targets a
        // peer's protection domain and must never alias our local MR table.
        let local_mr_id = self.lkey_to_mr.get(&local.lkey).copied();
        if let Some(id) = local_mr_id {
            if let Some(entry) = self.mrs.get_mut(&id) {
                entry.in_flight = entry.in_flight.saturating_add(1);
            }
        }
        if let Some(entry) = self.qps.get_mut(&qp.id) {
            entry.pending_wrs.push_back(PendingWr {
                wr_id,
                signaled,
                local_mr_id,
            });
        }
        Ok(())
    }

    pub(crate) fn poll_cq_into_impl(
        &mut self,
        cq: CqHandle,
        out: &mut Vec<WorkCompletion>,
        max_entries: usize,
    ) -> Result<usize, RdmaError> {
        let cq_ptr = {
            let entry = self
                .cqs
                .get_mut(&cq.id)
                .ok_or_else(|| RdmaError::InvalidArgument(format!("unknown cq {}", cq.id)))?;
            if let Some(errno) = entry.sticky_poll_err.take() {
                return Err(RdmaError::Syscall {
                    op: "ibv_poll_cq",
                    errno,
                });
            }
            entry.cq
        };
        let poll_cq = unsafe { (*self.ctx).ops.poll_cq }
            .ok_or_else(|| RdmaError::NotAvailable("ctx.ops.poll_cq is null".into()))?;

        out.clear();
        if max_entries == 0 {
            return Ok(0);
        }

        let needed = max_entries.min(MAX_WC_SCRATCH_LEN);
        if self.wc_scratch.len() < needed {
            self.wc_scratch.resize(needed, IbvWc::default());
        }

        let mut total = 0usize;
        while total < max_entries {
            let want = (max_entries - total).min(self.wc_scratch.len());
            let n = unsafe { poll_cq(cq_ptr, want as c_int, self.wc_scratch.as_mut_ptr()) };
            if n < 0 {
                let errno = verb_errno_from_ret(n);
                if total > 0 {
                    if let Some(entry) = self.cqs.get_mut(&cq.id) {
                        entry.sticky_poll_err = Some(errno);
                    }
                    return Ok(total);
                }
                return Err(RdmaError::Syscall {
                    op: "ibv_poll_cq",
                    errno,
                });
            }
            let n = n as usize;
            assert!(
                n <= want,
                "ibv_poll_cq returned {n} entries exceeding requested chunk {want}"
            );
            let start = out.len();
            for raw in &self.wc_scratch[..n] {
                out.push(WorkCompletion {
                    wr_id: raw.wr_id,
                    status: WcStatus::from_raw(raw.status),
                    opcode: raw.opcode as u32,
                    byte_len: raw.byte_len,
                    qp_num: raw.qp_num,
                });
            }
            for i in start..out.len() {
                let (qpn, wr_id, is_error) = (
                    out[i].qp_num,
                    out[i].wr_id,
                    out[i].status != WcStatus::Success,
                );
                self.complete_wr(qpn, wr_id, is_error);
            }
            total += n;
            if n < want {
                break;
            }
        }
        Ok(total)
    }

    pub(crate) fn req_notify_cq_impl(
        &mut self,
        cq: CqHandle,
        solicited_only: bool,
    ) -> Result<(), RdmaError> {
        let cq_ptr = self
            .cqs
            .get(&cq.id)
            .ok_or_else(|| RdmaError::InvalidArgument(format!("unknown cq {}", cq.id)))?
            .cq;
        let req_notify = unsafe { (*self.ctx).ops.req_notify_cq }
            .ok_or_else(|| RdmaError::NotAvailable("ctx.ops.req_notify_cq is null".into()))?;
        let rc = unsafe { req_notify(cq_ptr, if solicited_only { 1 } else { 0 }) };
        if rc != 0 {
            return Err(RdmaError::Syscall {
                op: "ibv_req_notify_cq",
                errno: verb_errno_direct(rc),
            });
        }
        Ok(())
    }

    pub(crate) fn comp_channel_fd_impl(&self, cq: CqHandle) -> Option<RawFd> {
        self.cqs.get(&cq.id).and_then(|entry| {
            if entry.channel.is_null() {
                None
            } else {
                Some(unsafe { (*entry.channel).fd })
            }
        })
    }
}
