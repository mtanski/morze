//! Unit tests for `VerbsBackend` using stubbed `libibverbs` function pointers.

use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::os::raw::{c_char, c_int, c_void};
use std::ptr;

use super::*;
use crate::{MrHandle, RdmaBackend, RdmaCapabilities, WcStatus, DEFAULT_MR_ACCESS};

thread_local! {
    static FAKE_WCS: RefCell<VecDeque<IbvWc>> = const { RefCell::new(VecDeque::new()) };
    static FAKE_POLL_CALLS: RefCell<Vec<(c_int, c_int)>> = const { RefCell::new(Vec::new()) };
    static FAKE_POLL_ERR_AFTER: RefCell<Option<(usize, c_int)>> = const { RefCell::new(None) };
    static FAKE_DEREG_RC: RefCell<c_int> = const { RefCell::new(0) };
    static FAKE_CQ_EVENTS_REMAINING: RefCell<u32> = const { RefCell::new(0) };
    static FAKE_CQ_EVENT_CQ: RefCell<usize> = const { RefCell::new(0) };
    static FAKE_CQ_EVENT_ERRNO: RefCell<c_int> = const { RefCell::new(ERRNO_EAGAIN) };
    static FAKE_ACK_CALLS: RefCell<Vec<(usize, u32)>> = const { RefCell::new(Vec::new()) };
    static FAKE_COMP_CHANNEL_PTR: RefCell<usize> = const { RefCell::new(0) };
    static FAKE_CREATED_CQ_PTR: RefCell<usize> = const { RefCell::new(0) };
}

extern "C" {
    fn __errno_location() -> *mut c_int;
    fn fcntl(fd: c_int, cmd: c_int, ...) -> c_int;
}

unsafe extern "C" fn fake_get_cq_event(
    _channel: *mut IbvCompChannel,
    cq: *mut *mut IbvCq,
    ev_ctx: *mut *mut c_void,
) -> c_int {
    let remaining = FAKE_CQ_EVENTS_REMAINING.with(|r| *r.borrow());
    if remaining > 0 {
        FAKE_CQ_EVENTS_REMAINING.with(|r| *r.borrow_mut() = remaining - 1);
        *cq = FAKE_CQ_EVENT_CQ.with(|p| *p.borrow() as *mut IbvCq);
        *ev_ctx = ptr::null_mut();
        0
    } else {
        *__errno_location() = FAKE_CQ_EVENT_ERRNO.with(|e| *e.borrow());
        -1
    }
}

unsafe extern "C" fn fake_ack_cq_events(cq: *mut IbvCq, nevents: u32) {
    FAKE_ACK_CALLS.with(|c| c.borrow_mut().push((cq as usize, nevents)));
}

unsafe extern "C" fn fake_create_comp_channel(_c: *mut IbvContext) -> *mut IbvCompChannel {
    FAKE_COMP_CHANNEL_PTR.with(|p| *p.borrow() as *mut IbvCompChannel)
}

unsafe extern "C" fn fake_create_cq(
    _c: *mut IbvContext,
    depth: c_int,
    _u: *mut c_void,
    ch: *mut IbvCompChannel,
    _v: c_int,
) -> *mut IbvCq {
    let ptr = FAKE_CREATED_CQ_PTR.with(|p| *p.borrow() as *mut IbvCq);
    if !ptr.is_null() {
        (*ptr).channel = ch;
        (*ptr).cqe = depth;
    }
    ptr
}

unsafe extern "C" fn stub_get_device_list(_n: *mut c_int) -> *mut *mut IbvDevice {
    ptr::null_mut()
}
unsafe extern "C" fn stub_free_device_list(_l: *mut *mut IbvDevice) {}
unsafe extern "C" fn stub_get_device_name(_d: *mut IbvDevice) -> *const c_char {
    ptr::null()
}
unsafe extern "C" fn stub_open_device(_d: *mut IbvDevice) -> *mut IbvContext {
    ptr::null_mut()
}
unsafe extern "C" fn stub_close_device(_c: *mut IbvContext) -> c_int {
    0
}
unsafe extern "C" fn stub_query_device(_c: *mut IbvContext, _a: *mut IbvDeviceAttr) -> c_int {
    0
}
unsafe extern "C" fn stub_query_port(
    _c: *mut IbvContext,
    _p: u8,
    _a: *mut IbvPortAttr,
) -> c_int {
    0
}
unsafe extern "C" fn stub_query_gid(
    _c: *mut IbvContext,
    _p: u8,
    _i: c_int,
    _g: *mut [u8; 16],
) -> c_int {
    0
}
unsafe extern "C" fn stub_alloc_pd(_c: *mut IbvContext) -> *mut IbvPd {
    ptr::null_mut()
}
unsafe extern "C" fn stub_dealloc_pd(_p: *mut IbvPd) -> c_int {
    0
}
unsafe extern "C" fn stub_reg_mr(
    _p: *mut IbvPd,
    _a: *mut c_void,
    _l: usize,
    _ac: c_int,
) -> *mut IbvMr {
    ptr::null_mut()
}
unsafe extern "C" fn stub_dereg_mr(_m: *mut IbvMr) -> c_int {
    FAKE_DEREG_RC.with(|c| *c.borrow())
}
unsafe extern "C" fn stub_create_comp_channel(_c: *mut IbvContext) -> *mut IbvCompChannel {
    ptr::null_mut()
}
unsafe extern "C" fn stub_destroy_comp_channel(_ch: *mut IbvCompChannel) -> c_int {
    0
}
unsafe extern "C" fn stub_create_cq(
    _c: *mut IbvContext,
    _d: c_int,
    _u: *mut c_void,
    _ch: *mut IbvCompChannel,
    _v: c_int,
) -> *mut IbvCq {
    ptr::null_mut()
}
unsafe extern "C" fn stub_destroy_cq(_cq: *mut IbvCq) -> c_int {
    0
}
unsafe extern "C" fn stub_create_qp(_p: *mut IbvPd, _i: *mut IbvQpInitAttr) -> *mut IbvQp {
    ptr::null_mut()
}
unsafe extern "C" fn stub_modify_qp(_q: *mut IbvQp, _a: *mut IbvQpAttr, _m: c_int) -> c_int {
    0
}
unsafe extern "C" fn stub_destroy_qp(_q: *mut IbvQp) -> c_int {
    0
}
unsafe extern "C" fn fake_poll_cq(_cq: *mut IbvCq, num: c_int, wc: *mut IbvWc) -> c_int {
    if let Some((calls_left, err_rc)) = FAKE_POLL_ERR_AFTER.with(|s| *s.borrow()) {
        if calls_left == 0 {
            FAKE_POLL_ERR_AFTER.with(|s| *s.borrow_mut() = None);
            return err_rc;
        }
        FAKE_POLL_ERR_AFTER.with(|s| *s.borrow_mut() = Some((calls_left - 1, err_rc)));
    }
    FAKE_WCS.with(|q| {
        let mut q = q.borrow_mut();
        let mut count = 0usize;
        while count < num as usize {
            match q.pop_front() {
                Some(entry) => {
                    *wc.add(count) = entry;
                    count += 1;
                }
                None => break,
            }
        }
        FAKE_POLL_CALLS.with(|c| c.borrow_mut().push((num, count as c_int)));
        count as c_int
    })
}
unsafe extern "C" fn fake_post_send(
    _qp: *mut IbvQp,
    _wr: *mut IbvSendWr,
    _bad: *mut *mut IbvSendWr,
) -> c_int {
    0
}

fn make_fake_backend(
    ctx: &mut IbvContext,
    cq: &mut IbvCq,
    qp: &mut IbvQp,
    mr: &mut IbvMr,
) -> (VerbsBackend, CqHandle, QpHandle, MrHandle) {
    let syms = VerbsSyms {
        _lib: None,
        get_device_list: stub_get_device_list,
        free_device_list: stub_free_device_list,
        get_device_name: stub_get_device_name,
        open_device: stub_open_device,
        close_device: stub_close_device,
        query_device: stub_query_device,
        query_port: stub_query_port,
        query_gid: stub_query_gid,
        alloc_pd: stub_alloc_pd,
        dealloc_pd: stub_dealloc_pd,
        reg_mr: stub_reg_mr,
        reg_dmabuf_mr: None,
        dereg_mr: stub_dereg_mr,
        create_comp_channel: stub_create_comp_channel,
        destroy_comp_channel: stub_destroy_comp_channel,
        create_cq: stub_create_cq,
        destroy_cq: stub_destroy_cq,
        get_cq_event: None,
        ack_cq_events: None,
        create_qp: stub_create_qp,
        modify_qp: stub_modify_qp,
        destroy_qp: stub_destroy_qp,
    };
    let mut backend = VerbsBackend {
        syms,
        ctx,
        pd: ptr::null_mut(),
        caps: RdmaCapabilities {
            max_qp_wr: 256,
            max_sge: 4,
            max_rd_atomic: 8,
            active_mtu: 4096,
            max_mr_size: 1u64 << 32,
        },
        next_mr_id: 2,
        next_cq_id: 2,
        next_qp_id: 2,
        mrs: HashMap::new(),
        lkey_to_mr: HashMap::new(),
        cqs: HashMap::new(),
        qps: HashMap::new(),
        qpn_to_qp_id: HashMap::new(),
        wc_scratch: vec![IbvWc::default(); 64],
    };
    let cq_h = CqHandle { id: 1, depth: 256 };
    let qp_h = QpHandle {
        id: 1,
        qpn: qp.qp_num,
    };
    let mr_h = MrHandle {
        id: 1,
        info: MrInfo {
            addr: mr.addr as u64,
            len: mr.length,
            lkey: mr.lkey,
            rkey: mr.rkey,
        },
    };
    backend.cqs.insert(
        1,
        CqEntry {
            cq,
            channel: ptr::null_mut(),
            unacked_events: 0,
            sticky_poll_err: None,
        },
    );
    backend.qps.insert(
        1,
        QpEntry {
            qp,
            qpn: qp.qp_num,
            pending_wrs: VecDeque::new(),
        },
    );
    backend.qpn_to_qp_id.insert(qp.qp_num, 1);
    backend.lkey_to_mr.insert(mr.lkey, 1);
    backend.mrs.insert(
        1,
        MrEntry {
            mr,
            lkey: mr.lkey,
            in_flight: 0,
        },
    );
    (backend, cq_h, qp_h, mr_h)
}

fn zeroed_ctx() -> IbvContext {
    let mut ctx: IbvContext = unsafe { std::mem::zeroed() };
    ctx.ops.poll_cq = Some(fake_poll_cq);
    ctx.ops.post_send = Some(fake_post_send);
    ctx
}

#[test]
fn verbs_poll_cq_into_loops_past_64_entries() {
    let mut ctx = zeroed_ctx();
    let mut cq: IbvCq = unsafe { std::mem::zeroed() };
    let mut qp: IbvQp = unsafe { std::mem::zeroed() };
    qp.qp_num = 0x42;
    let mut mr: IbvMr = unsafe { std::mem::zeroed() };
    mr.length = 4096;
    mr.lkey = 100;
    mr.rkey = 200;

    FAKE_WCS.with(|q| {
        let mut q = q.borrow_mut();
        q.clear();
        for i in 0..150u64 {
            q.push_back(IbvWc {
                wr_id: i,
                status: 0,
                qp_num: 0x42,
                ..Default::default()
            });
        }
    });
    FAKE_POLL_CALLS.with(|c| c.borrow_mut().clear());
    FAKE_DEREG_RC.with(|c| *c.borrow_mut() = 0);

    let (mut backend, cq_h, _qp_h, _mr_h) = make_fake_backend(&mut ctx, &mut cq, &mut qp, &mut mr);
    let mut out = Vec::with_capacity(200);
    let n = backend.poll_cq_into(cq_h, &mut out, 200).unwrap();
    assert_eq!(n, 150, "must drain past 64-entry scratch chunk");
    assert_eq!(out.len(), 150);
    for (i, wc) in out.iter().enumerate() {
        assert_eq!(wc.wr_id, i as u64);
        assert_eq!(wc.status, WcStatus::Success);
    }
    let calls = FAKE_POLL_CALLS.with(|c| c.borrow().clone());
    assert_eq!(calls, vec![(200, 150)]);

    backend.ctx = ptr::null_mut();
    backend.pd = ptr::null_mut();
}

#[test]
fn verbs_dereg_mr_busy_until_completion_and_ebusy_mapping() {
    let _ = DEFAULT_MR_ACCESS;
    let mut buf = [0u8; 4096];
    let mut ctx = zeroed_ctx();
    let mut cq: IbvCq = unsafe { std::mem::zeroed() };
    let mut qp: IbvQp = unsafe { std::mem::zeroed() };
    qp.qp_num = 0x77;
    let mut mr: IbvMr = unsafe { std::mem::zeroed() };
    mr.addr = buf.as_mut_ptr().cast();
    mr.length = buf.len();
    mr.lkey = 300;
    mr.rkey = 400;

    FAKE_WCS.with(|q| q.borrow_mut().clear());
    FAKE_DEREG_RC.with(|c| *c.borrow_mut() = 0);

    let (mut backend, cq_h, qp_h, mr_h) = make_fake_backend(&mut ctx, &mut cq, &mut qp, &mut mr);
    let remote = mr_h.info.remote_desc(0, 64, qp_h.id).unwrap();

    backend
        .post_rdma_write(qp_h, 901, &mr_h.info, 0, 64, &remote, true)
        .unwrap();
    assert_eq!(backend.mr_in_flight(mr_h), Some(1));
    assert!(matches!(
        backend.dereg_mr(mr_h),
        Err(RdmaError::MrBusy {
            mr_id: 1,
            in_flight: 1
        })
    ));

    FAKE_WCS.with(|q| {
        q.borrow_mut().push_back(IbvWc {
            wr_id: 901,
            status: 0,
            qp_num: 0x77,
            ..Default::default()
        });
    });
    let mut out = Vec::with_capacity(4);
    assert_eq!(backend.poll_cq_into(cq_h, &mut out, 4).unwrap(), 1);
    assert_eq!(backend.mr_in_flight(mr_h), Some(0));

    FAKE_DEREG_RC.with(|c| *c.borrow_mut() = ERRNO_EBUSY);
    assert!(matches!(
        backend.dereg_mr(mr_h),
        Err(RdmaError::MrBusy {
            mr_id: 1,
            in_flight: 0
        })
    ));

    FAKE_DEREG_RC.with(|c| *c.borrow_mut() = 0);
    backend.dereg_mr(mr_h).unwrap();

    backend.ctx = ptr::null_mut();
    backend.pd = ptr::null_mut();
}

#[test]
fn verbs_destroy_qp_releases_pending_mr_refs() {
    let mut buf = [0u8; 4096];
    let mut ctx = zeroed_ctx();
    let mut cq: IbvCq = unsafe { std::mem::zeroed() };
    let mut qp: IbvQp = unsafe { std::mem::zeroed() };
    qp.qp_num = 0x99;
    let mut mr: IbvMr = unsafe { std::mem::zeroed() };
    mr.addr = buf.as_mut_ptr().cast();
    mr.length = buf.len();
    mr.lkey = 500;
    mr.rkey = 600;

    FAKE_DEREG_RC.with(|c| *c.borrow_mut() = 0);

    let (mut backend, _cq_h, qp_h, mr_h) = make_fake_backend(&mut ctx, &mut cq, &mut qp, &mut mr);
    let remote = mr_h.info.remote_desc(0, 64, qp_h.id).unwrap();

    backend
        .post_rdma_read(qp_h, 55, &mr_h.info, 0, 64, &remote, true)
        .unwrap();
    assert_eq!(backend.mr_in_flight(mr_h), Some(1));
    assert!(matches!(
        backend.dereg_mr(mr_h),
        Err(RdmaError::MrBusy {
            mr_id: 1,
            in_flight: 1
        })
    ));

    backend.destroy_qp(qp_h).unwrap();
    assert_eq!(backend.mr_in_flight(mr_h), Some(0));
    backend.dereg_mr(mr_h).unwrap();

    backend.ctx = ptr::null_mut();
    backend.pd = ptr::null_mut();
}

#[test]
fn verbs_unsignaled_and_signaled_same_wr_id_both_drain() {
    let mut buf = [0u8; 4096];
    let mut ctx = zeroed_ctx();
    let mut cq: IbvCq = unsafe { std::mem::zeroed() };
    let mut qp: IbvQp = unsafe { std::mem::zeroed() };
    qp.qp_num = 0x55;
    let mut mr: IbvMr = unsafe { std::mem::zeroed() };
    mr.addr = buf.as_mut_ptr().cast();
    mr.length = buf.len();
    mr.lkey = 700;
    mr.rkey = 800;

    FAKE_WCS.with(|q| q.borrow_mut().clear());
    FAKE_POLL_ERR_AFTER.with(|s| *s.borrow_mut() = None);
    FAKE_DEREG_RC.with(|c| *c.borrow_mut() = 0);

    let (mut backend, cq_h, qp_h, mr_h) = make_fake_backend(&mut ctx, &mut cq, &mut qp, &mut mr);
    // Remote rkey collides with a hypothetical local MR rkey, but VerbsBackend
    // must only track local lkey.
    let remote = RdmaDesc {
        remote_addr: 0x1000_0000,
        rkey: mr.rkey,
        len: 64,
        qp_id: qp_h.id,
    };

    backend
        .post_rdma_write(qp_h, 0, &mr_h.info, 0, 64, &remote, false)
        .unwrap();
    backend
        .post_rdma_write(qp_h, 0, &mr_h.info, 0, 64, &remote, true)
        .unwrap();
    assert_eq!(backend.mr_in_flight(mr_h), Some(2));

    FAKE_WCS.with(|q| {
        q.borrow_mut().push_back(IbvWc {
            wr_id: 0,
            status: 0,
            qp_num: 0x55,
            ..Default::default()
        });
    });
    let mut out = Vec::with_capacity(4);
    assert_eq!(backend.poll_cq_into(cq_h, &mut out, 4).unwrap(), 1);
    assert_eq!(backend.mr_in_flight(mr_h), Some(0));
    backend.dereg_mr(mr_h).unwrap();

    backend.ctx = ptr::null_mut();
    backend.pd = ptr::null_mut();
}

#[test]
fn verbs_poll_cq_into_latches_error_after_partial_batch() {
    let mut ctx = zeroed_ctx();
    let mut cq: IbvCq = unsafe { std::mem::zeroed() };
    let mut qp: IbvQp = unsafe { std::mem::zeroed() };
    qp.qp_num = 0x66;
    let mut mr: IbvMr = unsafe { std::mem::zeroed() };
    mr.length = 4096;
    mr.lkey = 900;
    mr.rkey = 901;

    FAKE_WCS.with(|q| {
        let mut q = q.borrow_mut();
        q.clear();
        for i in 0..64u64 {
            q.push_back(IbvWc {
                wr_id: i,
                status: 0,
                qp_num: 0x66,
                ..Default::default()
            });
        }
    });
    FAKE_POLL_ERR_AFTER.with(|s| *s.borrow_mut() = Some((1, -5)));
    FAKE_DEREG_RC.with(|c| *c.borrow_mut() = 0);

    let (mut backend, cq_h, _qp_h, _mr_h) = make_fake_backend(&mut ctx, &mut cq, &mut qp, &mut mr);
    let mut out = Vec::with_capacity(128);
    assert_eq!(backend.poll_cq_into(cq_h, &mut out, 128).unwrap(), 64);
    let err = backend.poll_cq_into(cq_h, &mut out, 128).unwrap_err();
    assert!(
        matches!(err, RdmaError::Syscall { op: "ibv_poll_cq", errno } if errno != 0),
        "unexpected error: {err:?}"
    );

    backend.ctx = ptr::null_mut();
    backend.pd = ptr::null_mut();
}

#[test]
fn verbs_reg_mr_and_dmabuf_validate_inputs() {
    let mut ctx = zeroed_ctx();
    let mut cq: IbvCq = unsafe { std::mem::zeroed() };
    let mut qp: IbvQp = unsafe { std::mem::zeroed() };
    qp.qp_num = 0x88;
    let mut mr: IbvMr = unsafe { std::mem::zeroed() };
    mr.length = 4096;
    mr.lkey = 1000;
    mr.rkey = 1001;

    let (mut backend, _cq_h, _qp_h, _mr_h) = make_fake_backend(&mut ctx, &mut cq, &mut qp, &mut mr);
    assert!(matches!(
        unsafe { backend.reg_mr(ptr::null_mut(), 4096, DEFAULT_MR_ACCESS) },
        Err(RdmaError::InvalidArgument(_))
    ));
    assert!(matches!(
        unsafe { backend.reg_mr(16 as *mut u8, 0, DEFAULT_MR_ACCESS) },
        Err(RdmaError::InvalidArgument(_))
    ));
    assert!(matches!(
        backend.reg_dmabuf_mr(-1, 0, 4096, 0x1000, DEFAULT_MR_ACCESS),
        Err(RdmaError::InvalidArgument(_))
    ));
    assert!(matches!(
        backend.reg_dmabuf_mr(3, 0, 0, 0x1000, DEFAULT_MR_ACCESS),
        Err(RdmaError::InvalidArgument(_))
    ));

    backend.ctx = ptr::null_mut();
    backend.pd = ptr::null_mut();
}

#[test]
fn verbs_complete_wr_holds_unsignaled_after_error_until_flush_or_destroy() {
    let mut ctx = zeroed_ctx();
    let mut cq: IbvCq = unsafe { std::mem::zeroed() };
    let mut qp: IbvQp = unsafe { std::mem::zeroed() };
    qp.qp_num = 0x77;
    let mut mr: IbvMr = unsafe { std::mem::zeroed() };
    mr.length = 4096;
    mr.lkey = 1100;
    mr.rkey = 1101;

    FAKE_WCS.with(|q| q.borrow_mut().clear());
    FAKE_POLL_ERR_AFTER.with(|s| *s.borrow_mut() = None);
    FAKE_DEREG_RC.with(|c| *c.borrow_mut() = 0);

    let (mut backend, cq_h, qp_h, mr_h) = make_fake_backend(&mut ctx, &mut cq, &mut qp, &mut mr);
    let remote = RdmaDesc {
        remote_addr: 0x2000_0000,
        rkey: 0xBEEF,
        len: 64,
        qp_id: qp_h.id,
    };

    backend
        .post_rdma_write(qp_h, 1, &mr_h.info, 0, 64, &remote, true)
        .unwrap();
    backend
        .post_rdma_write(qp_h, 2, &mr_h.info, 0, 64, &remote, false)
        .unwrap();
    backend
        .post_rdma_write(qp_h, 3, &mr_h.info, 0, 64, &remote, false)
        .unwrap();
    assert_eq!(backend.mr_in_flight(mr_h), Some(3));

    FAKE_WCS.with(|q| {
        let mut q = q.borrow_mut();
        q.push_back(IbvWc {
            wr_id: 1,
            status: 10, // IBV_WC_REM_ACCESS_ERR
            qp_num: 0x77,
            ..Default::default()
        });
        q.push_back(IbvWc {
            wr_id: 2,
            status: 5, // IBV_WC_WR_FLUSH_ERR
            qp_num: 0x77,
            ..Default::default()
        });
    });

    let mut out = Vec::with_capacity(4);
    assert_eq!(backend.poll_cq_into(cq_h, &mut out, 4).unwrap(), 2);
    assert_eq!(backend.mr_in_flight(mr_h), Some(1));
    assert!(matches!(backend.dereg_mr(mr_h), Err(RdmaError::MrBusy { .. })));

    extern "C" fn fake_destroy_qp(_qp: *mut IbvQp) -> c_int {
        0
    }
    backend.syms.destroy_qp = fake_destroy_qp;
    backend.destroy_qp(qp_h).unwrap();
    assert_eq!(backend.mr_in_flight(mr_h), Some(0));
    backend.dereg_mr(mr_h).unwrap();

    backend.ctx = ptr::null_mut();
    backend.pd = ptr::null_mut();
}

#[test]
fn verbs_drain_cq_events_drains_until_eagain_and_acks_batch() {
    let mut ctx = zeroed_ctx();
    let mut cq: IbvCq = unsafe { std::mem::zeroed() };
    let mut ch: IbvCompChannel = unsafe { std::mem::zeroed() };
    ch.fd = -1;
    let mut qp: IbvQp = unsafe { std::mem::zeroed() };
    qp.qp_num = 0xAA;
    let mut mr: IbvMr = unsafe { std::mem::zeroed() };
    mr.length = 4096;
    mr.lkey = 1200;
    mr.rkey = 1201;

    let (mut backend, cq_h, _qp_h, _mr_h) = make_fake_backend(&mut ctx, &mut cq, &mut qp, &mut mr);
    backend.syms.get_cq_event = Some(fake_get_cq_event);
    backend.syms.ack_cq_events = Some(fake_ack_cq_events);
    let cq_addr = backend.cqs.get(&cq_h.id).unwrap().cq as usize;
    backend.cqs.get_mut(&cq_h.id).unwrap().channel = &mut ch;

    // Drain 5 queued events: single batched ack of 5.
    FAKE_CQ_EVENT_CQ.with(|p| *p.borrow_mut() = cq_addr);
    FAKE_CQ_EVENTS_REMAINING.with(|r| *r.borrow_mut() = 5);
    FAKE_CQ_EVENT_ERRNO.with(|e| *e.borrow_mut() = ERRNO_EAGAIN);
    FAKE_ACK_CALLS.with(|c| c.borrow_mut().clear());

    let drained = backend.drain_cq_events(cq_h).unwrap();
    assert_eq!(drained, 5);
    assert_eq!(backend.cqs.get(&cq_h.id).unwrap().unacked_events, 0);
    assert_eq!(
        FAKE_ACK_CALLS.with(|c| c.borrow().clone()),
        vec![(cq_addr, 5)]
    );

    // Drain when empty: returns 0 without issuing an ack call.
    FAKE_ACK_CALLS.with(|c| c.borrow_mut().clear());
    let drained = backend.drain_cq_events(cq_h).unwrap();
    assert_eq!(drained, 0);
    assert!(FAKE_ACK_CALLS.with(|c| c.borrow().is_empty()));

    // Non-EAGAIN errors propagate directly.
    FAKE_CQ_EVENTS_REMAINING.with(|r| *r.borrow_mut() = 0);
    FAKE_CQ_EVENT_ERRNO.with(|e| *e.borrow_mut() = 5); // EIO
    let err = backend.drain_cq_events(cq_h).unwrap_err();
    assert!(matches!(
        err,
        RdmaError::Syscall {
            op: "ibv_get_cq_event",
            errno: 5
        }
    ));

    backend.cqs.get_mut(&cq_h.id).unwrap().channel = ptr::null_mut();
    backend.ctx = ptr::null_mut();
    backend.pd = ptr::null_mut();
}

#[test]
fn verbs_create_cq_sets_nonblocking_on_comp_channel() {
    use std::os::unix::io::AsRawFd;
    use std::os::unix::net::UnixStream;

    const F_GETFL: c_int = 3;
    const O_NONBLOCK: c_int = 0o4000;

    let (sock, _peer) = UnixStream::pair().unwrap();
    let fd = sock.as_raw_fd();
    let initial_flags = unsafe { fcntl(fd, F_GETFL) };
    assert!(initial_flags >= 0);
    assert_eq!(initial_flags & O_NONBLOCK, 0, "expected blocking fd initially");

    let mut ctx = zeroed_ctx();
    let mut cq: IbvCq = unsafe { std::mem::zeroed() };
    let mut new_cq: IbvCq = unsafe { std::mem::zeroed() };
    let mut ch: IbvCompChannel = unsafe { std::mem::zeroed() };
    ch.fd = fd;
    let mut qp: IbvQp = unsafe { std::mem::zeroed() };
    qp.qp_num = 0xAB;
    let mut mr: IbvMr = unsafe { std::mem::zeroed() };
    mr.length = 4096;
    mr.lkey = 1300;
    mr.rkey = 1301;

    let (mut backend, _cq_h, _qp_h, _mr_h) = make_fake_backend(&mut ctx, &mut cq, &mut qp, &mut mr);
    backend.syms.create_comp_channel = fake_create_comp_channel;
    backend.syms.create_cq = fake_create_cq;
    FAKE_COMP_CHANNEL_PTR.with(|p| *p.borrow_mut() = (&mut ch as *mut IbvCompChannel) as usize);
    FAKE_CREATED_CQ_PTR.with(|p| *p.borrow_mut() = (&mut new_cq as *mut IbvCq) as usize);

    let created = backend.create_cq(32, true).unwrap();
    assert_eq!(created.depth, 32);
    assert_eq!(backend.comp_channel_fd(created), Some(fd));

    let after_flags = unsafe { fcntl(fd, F_GETFL) };
    assert!(after_flags >= 0);
    assert_ne!(after_flags & O_NONBLOCK, 0, "O_NONBLOCK must be set on comp channel fd");

    backend.destroy_cq(created).unwrap();
    backend.ctx = ptr::null_mut();
    backend.pd = ptr::null_mut();
}

#[test]
fn verbs_poll_cq_grows_scratch_dynamically_with_cap() {
    let mut ctx = zeroed_ctx();
    let mut cq: IbvCq = unsafe { std::mem::zeroed() };
    let mut qp: IbvQp = unsafe { std::mem::zeroed() };
    qp.qp_num = 0xCD;
    let mut mr: IbvMr = unsafe { std::mem::zeroed() };
    mr.length = 4096;
    mr.lkey = 1400;
    mr.rkey = 1401;

    FAKE_WCS.with(|q| q.borrow_mut().clear());
    let (mut backend, cq_h, _qp_h, _mr_h) = make_fake_backend(&mut ctx, &mut cq, &mut qp, &mut mr);
    assert_eq!(backend.wc_scratch.len(), 64);

    let mut out = Vec::new();
    assert_eq!(backend.poll_cq_into(cq_h, &mut out, 128).unwrap(), 0);
    assert_eq!(backend.wc_scratch.len(), 128);

    assert_eq!(backend.poll_cq_into(cq_h, &mut out, 10_000).unwrap(), 0);
    assert_eq!(backend.wc_scratch.len(), 4096);

    backend.ctx = ptr::null_mut();
    backend.pd = ptr::null_mut();
}
