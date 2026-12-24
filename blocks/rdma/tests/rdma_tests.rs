//! Unit, fault-injection, ABI-layout, and optional real `rdma_rxe` integration tests.

use std::fs;
use std::net::{IpAddr, Ipv4Addr};
use std::path::PathBuf;

use morze_rdma::mock::{MockFault, MockRdmaBackend};
use morze_rdma::verbs::{IbvDeviceAttr, IbvPortAttr, VerbsBackend};
use morze_rdma::wire::{
    RdmaDesc, RdmaEndpointInfo, RdmaTransport, WireError, OP_POOL_APPEND_RDMA, OP_POOL_GET_RDMA,
    OP_POOL_GET_RANGE_RDMA, OP_POOL_PUT_RDMA, OP_RDMA_CONNECT, OP_RDMA_DISCONNECT,
};
use morze_rdma::{
    discover_gid_index, discover_gid_index_in, MrPool, QpInitConfig, QpState, RdmaBackend,
    RdmaError, WcStatus, WorkCompletion, DEFAULT_MR_ACCESS, IBV_ACCESS_LOCAL_WRITE,
    IBV_ACCESS_REMOTE_READ, IBV_ACCESS_REMOTE_WRITE, MR_ACCESS_LOCAL_ONLY,
    MR_ACCESS_REMOTE_READ, MR_ACCESS_REMOTE_WRITE,
};

#[test]
fn wire_opcodes_and_roundtrips() {
    assert_eq!(OP_RDMA_CONNECT, 0x1C);
    assert_eq!(OP_RDMA_DISCONNECT, 0x1D);
    assert_eq!(OP_POOL_PUT_RDMA, 0x1E);
    assert_eq!(OP_POOL_GET_RDMA, 0x1F);
    assert_eq!(OP_POOL_GET_RANGE_RDMA, 0x20);
    assert_eq!(OP_POOL_APPEND_RDMA, 0x21);

    let ep = RdmaEndpointInfo {
        qpn: 0x0012_3456,
        psn: 0x00AB_CDEF,
        gid: [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15],
        lid: 0x0402,
        mtu: 4096,
        gid_index: 3,
        transport: RdmaTransport::RoceV2,
    };
    let bytes = ep.to_bytes();
    assert_eq!(RdmaEndpointInfo::decode(&bytes).unwrap(), ep);

    let mut short = [0u8; 8];
    assert_eq!(
        ep.encode(&mut short),
        Err(WireError::BufferTooShort {
            needed: RdmaEndpointInfo::ENCODED_LEN,
            actual: 8
        })
    );
    let mut bad = bytes;
    bad[31] = 99;
    assert_eq!(
        RdmaEndpointInfo::decode(&bad),
        Err(WireError::InvalidTransport(99))
    );

    let desc = RdmaDesc {
        remote_addr: 0x7FFF_1234_5678_9000,
        rkey: 0xDEAD_BEEF,
        len: 4096,
        qp_id: 7,
    };
    let dbytes = desc.to_bytes();
    assert_eq!(RdmaDesc::decode(&dbytes).unwrap(), desc);
}

#[test]
fn verbs_abi_sizes_match_rdma_core_61() {
    assert_eq!(std::mem::size_of::<IbvDeviceAttr>(), 0xe8);
    assert_eq!(std::mem::size_of::<IbvPortAttr>(), 0x30);
}

#[test]
fn mr_pool_lease_release_and_exhaustion() {
    let mut backend = MockRdmaBackend::new();
    let mut pool = MrPool::new(&mut backend, 4096, 4, DEFAULT_MR_ACCESS).unwrap();
    assert_eq!(pool.available(), 4);

    let s0 = pool.lease().unwrap();
    let s1 = pool.lease().unwrap();
    let s2 = pool.lease().unwrap();
    let s3 = pool.lease().unwrap();
    assert_eq!(pool.available(), 0);
    assert!(matches!(pool.lease(), Err(RdmaError::PoolExhausted)));

    pool.slot_slice_mut(&s0)[..5].copy_from_slice(b"morze");
    assert_eq!(&pool.slot_slice(&s0)[..5], b"morze");

    let s2_index = s2.index();
    pool.release(s1).unwrap();
    pool.release(s2).unwrap();
    assert_eq!(pool.available(), 2);
    let reused = pool.lease().unwrap();
    assert_eq!(reused.index(), s2_index);
    pool.release(reused).unwrap();
    pool.release(s0).unwrap();
    pool.release(s3).unwrap();
    assert_eq!(pool.available(), 4);

    pool.deregister(&mut backend).unwrap();
}

#[test]
fn mr_pool_double_release_rejected_no_aliasing() {
    assert_eq!(MR_ACCESS_LOCAL_ONLY, IBV_ACCESS_LOCAL_WRITE);
    assert_eq!(
        MR_ACCESS_REMOTE_WRITE,
        IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE
    );
    assert_eq!(
        MR_ACCESS_REMOTE_READ,
        IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_READ
    );

    let mut backend = MockRdmaBackend::new();
    let mut pool = MrPool::new(&mut backend, 4096, 2, MR_ACCESS_LOCAL_ONLY).unwrap();
    assert_eq!(pool.available(), 2);

    let s0 = pool.lease().unwrap();
    let s1 = pool.lease().unwrap();
    assert_ne!(s0.index(), s1.index());
    assert_eq!(pool.available(), 0);

    pool.release(s0).unwrap();
    assert_eq!(pool.available(), 1);

    pool.release(s1).unwrap();
    assert_eq!(pool.available(), 2);
    let a = pool.lease().unwrap();
    let b = pool.lease().unwrap();
    assert_ne!(
        a.index(),
        b.index(),
        "concurrent leases must not alias the same slot"
    );
    assert!(matches!(pool.lease(), Err(RdmaError::PoolExhausted)));

    pool.release(a).unwrap();
    pool.release(b).unwrap();
    assert_eq!(pool.available(), 2);

    let mut other_pool = MrPool::new(&mut backend, 4096, 2, MR_ACCESS_LOCAL_ONLY).unwrap();
    let foreign_slot = other_pool.lease().unwrap();
    let err = pool.release(foreign_slot).unwrap_err();
    assert!(
        matches!(err, RdmaError::InvalidArgument(ref msg) if msg.contains("pool_id")),
        "unexpected error: {err:?}"
    );
    assert_eq!(pool.available(), 2);
    other_pool.deregister(&mut backend).unwrap();
    pool.deregister(&mut backend).unwrap();
}

#[test]
fn mock_loopback_write_read_and_fault_injection() {
    let mut backend = MockRdmaBackend::new();
    let cq = backend.create_cq(16, true).unwrap();
    assert!(backend.comp_channel_fd(cq).is_some());
    backend.req_notify_cq(cq, false).unwrap();
    assert!(backend.is_cq_armed(cq));

    let qp = backend.create_qp(cq, cq, &QpInitConfig::default()).unwrap();
    assert_eq!(backend.qp_state(qp), Some(QpState::Reset));

    let remote_ep = RdmaEndpointInfo {
        qpn: qp.qpn,
        psn: 42,
        gid: backend.query_gid(1, 0).unwrap(),
        lid: backend.query_port_lid(1).unwrap(),
        mtu: 4096,
        gid_index: 0,
        transport: RdmaTransport::RoceV2,
    };

    assert!(matches!(
        backend.modify_qp_rtr(qp, 1, &remote_ep, 0),
        Err(RdmaError::InvalidState { .. })
    ));

    backend.modify_qp_init(qp, 1, 0, DEFAULT_MR_ACCESS).unwrap();
    backend.modify_qp_rtr(qp, 1, &remote_ep, 0).unwrap();
    backend.modify_qp_rts(qp, 42, 14, 7, 7, 4).unwrap();
    assert_eq!(backend.qp_state(qp), Some(QpState::Rts));

    let mut pool = MrPool::new(&mut backend, 4096, 2, DEFAULT_MR_ACCESS).unwrap();
    let src = pool.lease().unwrap();
    let dst = pool.lease().unwrap();
    let payload = b"hello rdma loopback";
    pool.slot_slice_mut(&src)[..payload.len()].copy_from_slice(payload);

    let dst_desc = dst.remote_desc(payload.len() as u32, qp.id).unwrap();
    backend
        .post_rdma_write(qp, 101, &src.info, 0, payload.len(), &dst_desc, true)
        .unwrap();

    let mut wcs: Vec<WorkCompletion> = Vec::with_capacity(8);
    let n = backend.poll_cq_into(cq, &mut wcs, 8).unwrap();
    assert_eq!(n, 1);
    assert_eq!(wcs[0].wr_id, 101);
    assert_eq!(wcs[0].status, WcStatus::Success);
    assert_eq!(wcs[0].byte_len, 0);
    assert_eq!(&pool.slot_slice(&dst)[..payload.len()], payload);

    pool.slot_slice_mut(&src)[..payload.len()].fill(0);
    backend
        .post_rdma_read(qp, 102, &src.info, 0, payload.len(), &dst_desc, true)
        .unwrap();
    let n = backend.poll_cq_into(cq, &mut wcs, 8).unwrap();
    assert_eq!(n, 1);
    assert_eq!(wcs[0].wr_id, 102);
    assert_eq!(wcs[0].status, WcStatus::Success);
    assert_eq!(wcs[0].byte_len, payload.len() as u32);
    assert_eq!(&pool.slot_slice(&src)[..payload.len()], payload);

    // Fault: WR_FLUSH_ERR
    backend.inject_fault(qp, MockFault::WrFlushErr).unwrap();
    backend
        .post_rdma_write(qp, 199, &src.info, 0, payload.len(), &dst_desc, true)
        .unwrap();
    let n = backend.poll_cq_into(cq, &mut wcs, 8).unwrap();
    assert_eq!(n, 1);
    assert_eq!(wcs[0].wr_id, 199);
    assert_eq!(wcs[0].status, WcStatus::WrFlushErr);

    // Fault: REM_INV_REQ_ERR
    backend.inject_fault(qp, MockFault::RemInvReqErr).unwrap();
    backend
        .post_rdma_read(qp, 200, &src.info, 0, payload.len(), &dst_desc, true)
        .unwrap();
    let n = backend.poll_cq_into(cq, &mut wcs, 8).unwrap();
    assert_eq!(n, 1);
    assert_eq!(wcs[0].wr_id, 200);
    assert_eq!(wcs[0].status, WcStatus::RemInvReqErr);

    // Fault: REM_ACCESS_ERR
    backend.inject_fault(qp, MockFault::RemAccessErr).unwrap();
    backend
        .post_rdma_write(qp, 201, &src.info, 0, payload.len(), &dst_desc, true)
        .unwrap();
    let n = backend.poll_cq_into(cq, &mut wcs, 8).unwrap();
    assert_eq!(n, 1);
    assert_eq!(wcs[0].status, WcStatus::RemAccessErr);

    // Fault: RETRY_EXC_ERR
    backend.inject_fault(qp, MockFault::RetryExcErr).unwrap();
    backend
        .post_rdma_read(qp, 202, &src.info, 0, payload.len(), &dst_desc, true)
        .unwrap();
    let n = backend.poll_cq_into(cq, &mut wcs, 8).unwrap();
    assert_eq!(n, 1);
    assert_eq!(wcs[0].status, WcStatus::RetryExcErr);

    // Fault: CQ full
    backend.set_cq_full(true);
    assert!(matches!(
        backend.post_rdma_write(qp, 203, &src.info, 0, payload.len(), &dst_desc, true),
        Err(RdmaError::CqFull)
    ));
    backend.set_cq_full(false);

    // Fault: QP reset
    backend.inject_fault(qp, MockFault::QpReset).unwrap();
    assert!(matches!(
        backend.post_rdma_write(qp, 204, &src.info, 0, payload.len(), &dst_desc, true),
        Err(RdmaError::InvalidState {
            expected: QpState::Rts,
            actual: QpState::Reset
        })
    ));

    pool.release(src).unwrap();
    pool.release(dst).unwrap();
    pool.deregister(&mut backend).unwrap();
    backend.destroy_qp(qp).unwrap();
    backend.destroy_cq(cq).unwrap();
}

#[test]
fn mock_dereg_mr_busy_while_wr_outstanding_and_flush_on_reset() {
    let mut backend = MockRdmaBackend::new();
    let cq = backend.create_cq(16, false).unwrap();
    let qp = backend.create_qp(cq, cq, &QpInitConfig::default()).unwrap();
    let ep = RdmaEndpointInfo {
        qpn: qp.qpn,
        psn: 7,
        gid: backend.query_gid(1, 0).unwrap(),
        lid: backend.query_port_lid(1).unwrap(),
        mtu: 4096,
        gid_index: 0,
        transport: RdmaTransport::RoceV2,
    };
    backend.modify_qp_init(qp, 1, 0, DEFAULT_MR_ACCESS).unwrap();
    backend.modify_qp_rtr(qp, 1, &ep, 0).unwrap();
    backend.modify_qp_rts(qp, 7, 14, 7, 7, 4).unwrap();

    let mut local_buf = vec![1u8; 4096];
    let mut remote_buf = vec![2u8; 4096];
    let local_mr =
        unsafe { backend.reg_mr(local_buf.as_mut_ptr(), local_buf.len(), DEFAULT_MR_ACCESS) }
            .unwrap();
    let remote_mr =
        unsafe { backend.reg_mr(remote_buf.as_mut_ptr(), remote_buf.len(), DEFAULT_MR_ACCESS) }
            .unwrap();
    let rdesc = remote_mr.info.remote_desc(0, 128, qp.id).unwrap();

    // Post WR without polling: both local and remote MRs must report MrBusy.
    backend
        .post_rdma_write(qp, 10, &local_mr.info, 0, 128, &rdesc, true)
        .unwrap();
    assert_eq!(backend.mr_in_flight(local_mr), Some(1));
    assert_eq!(backend.mr_in_flight(remote_mr), Some(1));
    assert!(matches!(
        backend.dereg_mr(local_mr),
        Err(RdmaError::MrBusy {
            mr_id,
            in_flight: 1
        }) if mr_id == local_mr.id
    ));
    assert!(matches!(
        backend.dereg_mr(remote_mr),
        Err(RdmaError::MrBusy {
            mr_id,
            in_flight: 1
        }) if mr_id == remote_mr.id
    ));

    // Poll completion: in-flight counts drop to 0.
    let mut wcs = Vec::with_capacity(4);
    assert_eq!(backend.poll_cq_into(cq, &mut wcs, 4).unwrap(), 1);
    assert_eq!(backend.mr_in_flight(local_mr), Some(0));
    assert_eq!(backend.mr_in_flight(remote_mr), Some(0));

    // Post unsignaled WR with wr_id 0 followed by signaled WR with wr_id 0:
    // signaled completion must retire both without matching the unsignaled WR early.
    backend
        .post_rdma_write(qp, 0, &local_mr.info, 0, 64, &rdesc, false)
        .unwrap();
    backend
        .post_rdma_write(qp, 0, &local_mr.info, 0, 64, &rdesc, true)
        .unwrap();
    assert_eq!(backend.mr_in_flight(local_mr), Some(2));
    assert!(matches!(
        backend.dereg_mr(local_mr),
        Err(RdmaError::MrBusy { in_flight: 2, .. })
    ));
    assert_eq!(backend.poll_cq_into(cq, &mut wcs, 4).unwrap(), 1);
    assert_eq!(wcs[0].wr_id, 0);
    assert_eq!(backend.mr_in_flight(local_mr), Some(0));

    // Remote descriptor with matching rkey but out-of-range address must not
    // retain the local MR once the error WC is polled.
    let bad_desc = RdmaDesc {
        remote_addr: 0xDEAD_BEEF_0000,
        rkey: remote_mr.info.rkey,
        len: 64,
        qp_id: qp.id,
    };
    backend
        .post_rdma_write(qp, 14, &local_mr.info, 0, 64, &bad_desc, true)
        .unwrap();
    assert_eq!(backend.mr_in_flight(remote_mr), Some(0));
    assert_eq!(backend.poll_cq_into(cq, &mut wcs, 4).unwrap(), 1);
    assert_eq!(wcs[0].status, WcStatus::RemAccessErr);
    assert_eq!(backend.mr_in_flight(local_mr), Some(0));

    // Post WR then reset QP: refs must be released even without polling.
    backend
        .post_rdma_read(qp, 13, &local_mr.info, 0, 64, &rdesc, true)
        .unwrap();
    assert_eq!(backend.mr_in_flight(local_mr), Some(1));
    backend.reset_qp(qp).unwrap();
    assert_eq!(backend.mr_in_flight(local_mr), Some(0));
    assert_eq!(backend.mr_in_flight(remote_mr), Some(0));

    // Injected dereg_mr error leaves MR registered for retry.
    backend.inject_next_dereg_mr_error(16);
    assert!(matches!(
        backend.dereg_mr(local_mr),
        Err(RdmaError::Syscall {
            op: "ibv_dereg_mr",
            errno: 16
        })
    ));
    backend.dereg_mr(local_mr).unwrap();
    backend.dereg_mr(remote_mr).unwrap();

    backend.destroy_qp(qp).unwrap();
    backend.destroy_cq(cq).unwrap();
}

#[test]
fn mock_poll_cq_into_over_64_entries() {
    let mut backend = MockRdmaBackend::new();
    let cq = backend.create_cq(256, false).unwrap();
    let qp = backend.create_qp(cq, cq, &QpInitConfig::default()).unwrap();
    let ep = RdmaEndpointInfo {
        qpn: qp.qpn,
        psn: 0,
        gid: [0; 16],
        lid: 0,
        mtu: 4096,
        gid_index: 0,
        transport: RdmaTransport::RoceV2,
    };
    backend.modify_qp_init(qp, 1, 0, DEFAULT_MR_ACCESS).unwrap();
    backend.modify_qp_rtr(qp, 1, &ep, 0).unwrap();
    backend.modify_qp_rts(qp, 0, 14, 7, 7, 4).unwrap();

    let mut pool = MrPool::new(&mut backend, 4096, 2, DEFAULT_MR_ACCESS).unwrap();
    let src = pool.lease().unwrap();
    let dst = pool.lease().unwrap();
    let desc = dst.remote_desc(64, qp.id).unwrap();

    for i in 0..150u64 {
        backend
            .post_rdma_write(qp, i, &src.info, 0, 64, &desc, true)
            .unwrap();
    }
    let mut wcs = Vec::with_capacity(200);
    let n = backend.poll_cq_into(cq, &mut wcs, 200).unwrap();
    assert_eq!(n, 150);
    assert_eq!(wcs.len(), 150);
    assert_eq!(wcs[0].wr_id, 0);
    assert_eq!(wcs[149].wr_id, 149);

    pool.release(src).unwrap();
    pool.release(dst).unwrap();
    pool.deregister(&mut backend).unwrap();
    backend.destroy_qp(qp).unwrap();
    backend.destroy_cq(cq).unwrap();
}

#[test]
fn discover_gid_index_prefers_rocev2_nonzero() {
    let base: PathBuf = std::env::temp_dir().join(format!("morze-rdma-gid-{}", std::process::id()));
    let _ = fs::remove_dir_all(&base);
    let gids = base.join("rxe0/ports/1/gids");
    let types = base.join("rxe0/ports/1/gid_attrs/types");
    fs::create_dir_all(&gids).unwrap();
    fs::create_dir_all(&types).unwrap();

    fs::write(gids.join("0"), "fe80:0000:0000:0000:0000:0000:0000:0001\n").unwrap();
    fs::write(types.join("0"), "IB/RoCE v1\n").unwrap();
    fs::write(gids.join("1"), "0000:0000:0000:0000:0000:ffff:0a00:0005\n").unwrap();
    fs::write(types.join("1"), "IB/RoCE v1\n").unwrap();
    fs::write(gids.join("2"), "0000:0000:0000:0000:0000:ffff:0a00:0005\n").unwrap();
    fs::write(types.join("2"), "RoCE v2\n").unwrap();

    let ip = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 5));
    let idx = discover_gid_index_in(&base, "rxe0", 1, ip).unwrap();
    assert_eq!(idx, 2);

    let missing = IpAddr::V4(Ipv4Addr::new(192, 168, 1, 99));
    assert!(matches!(
        discover_gid_index_in(&base, "rxe0", 1, missing),
        Err(RdmaError::GidNotFound { .. })
    ));

    let _ = fs::remove_dir_all(&base);
}

#[test]
fn mock_inject_wc_status_and_corrupt_byte_len() {
    let mut backend = MockRdmaBackend::new();
    let cq = backend.create_cq(8, false).unwrap();
    let qp = backend.create_qp(cq, cq, &QpInitConfig::default()).unwrap();
    let ep = RdmaEndpointInfo {
        qpn: qp.qpn,
        psn: 1,
        gid: backend.query_gid(1, 0).unwrap(),
        lid: backend.query_port_lid(1).unwrap(),
        mtu: 4096,
        gid_index: 0,
        transport: RdmaTransport::RoceV2,
    };
    backend.modify_qp_init(qp, 1, 0, DEFAULT_MR_ACCESS).unwrap();
    backend.modify_qp_rtr(qp, 1, &ep, 0).unwrap();
    backend.modify_qp_rts(qp, 1, 14, 7, 7, 4).unwrap();

    let mut pool = MrPool::new(&mut backend, 4096, 2, DEFAULT_MR_ACCESS).unwrap();
    let src = pool.lease().unwrap();
    let dst = pool.lease().unwrap();
    let desc = dst.remote_desc(64, qp.id).unwrap();
    let mut wcs = Vec::with_capacity(4);

    backend.inject_next_wc_status(WcStatus::WrFlushErr);
    backend
        .post_rdma_write(qp, 301, &src.info, 0, 64, &desc, true)
        .unwrap();
    assert_eq!(backend.poll_cq_into(cq, &mut wcs, 4).unwrap(), 1);
    assert_eq!(wcs[0].wr_id, 301);
    assert_eq!(wcs[0].status, WcStatus::WrFlushErr);
    assert_eq!(wcs[0].byte_len, 0);

    backend.inject_next_read_byte_len(8192);
    backend
        .post_rdma_read(qp, 302, &src.info, 0, 64, &desc, true)
        .unwrap();
    assert_eq!(backend.poll_cq_into(cq, &mut wcs, 4).unwrap(), 1);
    assert_eq!(wcs[0].wr_id, 302);
    assert_eq!(wcs[0].status, WcStatus::Success);
    assert_eq!(wcs[0].byte_len, 8192);

    // Corrupt RDMA_WRITE byte_len (mlx5/irdma leave it undefined).
    backend.inject_next_write_byte_len(0xDEAD);
    backend
        .post_rdma_write(qp, 303, &src.info, 0, 64, &desc, true)
        .unwrap();
    assert_eq!(backend.poll_cq_into(cq, &mut wcs, 4).unwrap(), 1);
    assert_eq!(wcs[0].wr_id, 303);
    assert_eq!(wcs[0].status, WcStatus::Success);
    assert_eq!(wcs[0].byte_len, 0xDEAD);

    pool.release(src).unwrap();
    pool.release(dst).unwrap();
    pool.deregister(&mut backend).unwrap();
    backend.destroy_qp(qp).unwrap();
    backend.destroy_cq(cq).unwrap();
}

#[test]
fn mr_pool_slot_slice_wrong_pool_panics() {
    let mut backend = MockRdmaBackend::new();
    let mut pool_a = MrPool::new(&mut backend, 4096, 1, DEFAULT_MR_ACCESS).unwrap();
    let mut pool_b = MrPool::new(&mut backend, 4096, 1, DEFAULT_MR_ACCESS).unwrap();
    let slot_b = pool_b.lease().unwrap();
    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = pool_a.slot_slice(&slot_b);
    }));
    let err = res.expect_err("expected MrSlot pool_id mismatch panic");
    let msg = err
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| err.downcast_ref::<String>().map(|s| s.as_str()))
        .unwrap_or("");
    assert!(
        msg.contains("MrSlot pool_id mismatch"),
        "unexpected panic: {msg}"
    );
    pool_b.release(slot_b).unwrap();
    pool_b.deregister(&mut backend).unwrap();
    pool_a.deregister(&mut backend).unwrap();
}

#[test]
fn mock_rejects_reg_dmabuf_mr() {
    let mut backend = MockRdmaBackend::new();
    let err = backend
        .reg_dmabuf_mr(3, 0, 4096, 0x1000_0000, DEFAULT_MR_ACCESS)
        .unwrap_err();
    assert!(matches!(err, RdmaError::NotAvailable(_)), "got {err:?}");
}

#[test]
fn mock_rejects_len_exceeding_remote_desc_len() {
    let mut backend = MockRdmaBackend::new();
    let cq = backend.create_cq(8, false).unwrap();
    let qp = backend.create_qp(cq, cq, &QpInitConfig::default()).unwrap();
    let ep = RdmaEndpointInfo {
        qpn: qp.qpn,
        psn: 0,
        gid: [0; 16],
        lid: 0,
        mtu: 4096,
        gid_index: 0,
        transport: RdmaTransport::RoceV2,
    };
    backend.modify_qp_init(qp, 1, 0, DEFAULT_MR_ACCESS).unwrap();
    backend.modify_qp_rtr(qp, 1, &ep, 0).unwrap();
    backend.modify_qp_rts(qp, 0, 14, 7, 7, 4).unwrap();

    let mut pool = MrPool::new(&mut backend, 4096, 2, DEFAULT_MR_ACCESS).unwrap();
    let src = pool.lease().unwrap();
    let dst = pool.lease().unwrap();
    let short_desc = dst.remote_desc(1024, qp.id).unwrap();

    let err = backend
        .post_rdma_write(qp, 1, &src.info, 0, 2048, &short_desc, true)
        .unwrap_err();
    assert!(matches!(err, RdmaError::InvalidArgument(_)), "got {err:?}");

    let err = backend
        .post_rdma_read(qp, 2, &src.info, 0, 2048, &short_desc, true)
        .unwrap_err();
    assert!(matches!(err, RdmaError::InvalidArgument(_)), "got {err:?}");

    pool.release(src).unwrap();
    pool.release(dst).unwrap();
    pool.deregister(&mut backend).unwrap();
    backend.destroy_qp(qp).unwrap();
    backend.destroy_cq(cq).unwrap();
}

#[test]
fn mock_rdma_read_checks_local_write_access() {
    let mut backend = MockRdmaBackend::new();
    let cq = backend.create_cq(8, false).unwrap();
    let qp = backend.create_qp(cq, cq, &QpInitConfig::default()).unwrap();
    let ep = RdmaEndpointInfo {
        qpn: qp.qpn,
        psn: 0,
        gid: [0; 16],
        lid: 0,
        mtu: 4096,
        gid_index: 0,
        transport: RdmaTransport::RoceV2,
    };
    backend.modify_qp_init(qp, 1, 0, DEFAULT_MR_ACCESS).unwrap();
    backend.modify_qp_rtr(qp, 1, &ep, 0).unwrap();
    backend.modify_qp_rts(qp, 0, 14, 7, 7, 4).unwrap();

    let mut ro_buf = vec![0u8; 4096];
    let mut remote_buf = vec![7u8; 4096];
    let local_ro = unsafe { backend.reg_mr(ro_buf.as_mut_ptr(), ro_buf.len(), 0) }.unwrap();
    let remote = unsafe {
        backend.reg_mr(
            remote_buf.as_mut_ptr(),
            remote_buf.len(),
            IBV_ACCESS_REMOTE_READ,
        )
    }
    .unwrap();
    let rdesc = remote.info.remote_desc(0, 4096, qp.id).unwrap();

    backend
        .post_rdma_read(qp, 42, &local_ro.info, 0, 4096, &rdesc, true)
        .unwrap();
    let mut wcs = Vec::with_capacity(4);
    assert_eq!(backend.poll_cq_into(cq, &mut wcs, 4).unwrap(), 1);
    assert_eq!(wcs[0].wr_id, 42);
    assert_eq!(wcs[0].status, WcStatus::LocProtErr);

    backend.dereg_mr(local_ro).unwrap();
    backend.dereg_mr(remote).unwrap();
    backend.destroy_qp(qp).unwrap();
    backend.destroy_cq(cq).unwrap();
}

#[test]
fn real_rdma_rxe_loopback_when_configured() {
    let Ok(dev) = std::env::var("MORZE_RDMA_TEST_DEV") else {
        eprintln!("skipping real rdma_rxe test: MORZE_RDMA_TEST_DEV not set");
        return;
    };
    let port: u8 = 1;
    let mut backend = VerbsBackend::open(&dev, port).expect("open VerbsBackend");
    let gid_index = std::env::var("MORZE_RDMA_TEST_IP")
        .ok()
        .and_then(|s| s.parse::<IpAddr>().ok())
        .and_then(|ip| discover_gid_index(&dev, ip).ok())
        .unwrap_or(0);

    let cq = backend
        .create_cq(16, true)
        .expect("create_cq with comp channel");
    assert!(backend.comp_channel_fd(cq).is_some());
    backend.req_notify_cq(cq, false).expect("req_notify_cq");

    let qp_a = backend
        .create_qp(cq, cq, &QpInitConfig::default())
        .expect("create qp_a");
    let qp_b = backend
        .create_qp(cq, cq, &QpInitConfig::default())
        .expect("create qp_b");

    let gid = backend.query_gid(port, gid_index).expect("query_gid");
    let lid = backend.query_port_lid(port).expect("query_port_lid");
    let mtu = backend.capabilities().active_mtu;

    let ep_a = RdmaEndpointInfo {
        qpn: qp_a.qpn,
        psn: 100,
        gid,
        lid,
        mtu,
        gid_index,
        transport: if lid == 0 {
            RdmaTransport::RoceV2
        } else {
            RdmaTransport::InfiniBand
        },
    };
    let ep_b = RdmaEndpointInfo {
        qpn: qp_b.qpn,
        psn: 200,
        gid,
        lid,
        mtu,
        gid_index,
        transport: ep_a.transport,
    };

    backend
        .modify_qp_init(qp_a, port, 0, DEFAULT_MR_ACCESS)
        .expect("qp_a INIT");
    backend
        .modify_qp_init(qp_b, port, 0, DEFAULT_MR_ACCESS)
        .expect("qp_b INIT");
    backend
        .modify_qp_rtr(qp_a, port, &ep_b, gid_index)
        .expect("qp_a RTR");
    backend
        .modify_qp_rtr(qp_b, port, &ep_a, gid_index)
        .expect("qp_b RTR");
    backend
        .modify_qp_rts(qp_a, 100, 14, 7, 7, 4)
        .expect("qp_a RTS");
    backend
        .modify_qp_rts(qp_b, 200, 14, 7, 7, 4)
        .expect("qp_b RTS");

    let mut pool = MrPool::new(&mut backend, 4096, 2, DEFAULT_MR_ACCESS).expect("MrPool::new");
    let src = pool.lease().unwrap();
    let dst = pool.lease().unwrap();
    let payload = b"morze real rdma_rxe payload";
    pool.slot_slice_mut(&src)[..payload.len()].copy_from_slice(payload);

    let dst_desc = dst.remote_desc(payload.len() as u32, qp_b.id).unwrap();
    backend
        .post_rdma_write(qp_a, 1, &src.info, 0, payload.len(), &dst_desc, true)
        .expect("post_rdma_write");

    let mut wcs = Vec::with_capacity(8);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
    loop {
        let n = backend.poll_cq_into(cq, &mut wcs, 8).expect("poll_cq");
        if n > 0 {
            assert_eq!(wcs[0].status, WcStatus::Success);
            assert_eq!(wcs[0].wr_id, 1);
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for RDMA_WRITE completion"
        );
        std::thread::yield_now();
    }
    assert_eq!(&pool.slot_slice(&dst)[..payload.len()], payload);

    pool.slot_slice_mut(&src)[..payload.len()].fill(0);
    backend
        .post_rdma_read(qp_a, 2, &src.info, 0, payload.len(), &dst_desc, true)
        .expect("post_rdma_read");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
    loop {
        let n = backend.poll_cq_into(cq, &mut wcs, 8).expect("poll_cq");
        if n > 0 {
            assert_eq!(wcs[0].status, WcStatus::Success);
            assert_eq!(wcs[0].wr_id, 2);
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for RDMA_READ completion"
        );
        std::thread::yield_now();
    }
    assert_eq!(&pool.slot_slice(&src)[..payload.len()], payload);

    pool.release(src).unwrap();
    pool.release(dst).unwrap();
    pool.deregister(&mut backend).expect("deregister");
    backend.destroy_qp(qp_a).expect("destroy qp_a");
    backend.destroy_qp(qp_b).expect("destroy qp_b");
    backend.destroy_cq(cq).expect("destroy cq");
}
