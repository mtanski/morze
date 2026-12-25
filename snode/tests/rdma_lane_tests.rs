#![cfg(feature = "rdma")]

use std::sync::Arc;

use laneio::FixedReadPool;
use morze_rdma::mock::{MockFault, MockRdmaBackend};
use morze_rdma::wire::{
    RdmaDesc, RdmaEndpointInfo, RdmaTransport, OP_POOL_APPEND_RDMA, OP_POOL_GET_RANGE_RDMA,
    OP_POOL_GET_RDMA, OP_POOL_PUT_RDMA,
};
use morze_rdma::{MrPool, WcStatus, DEFAULT_MR_ACCESS};
use snode::rdma_lane::{
    RdmaCompletion, RdmaLane, RdmaLaneConfig, DEFAULT_STAGING_SLOT_SIZE,
};

fn make_test_pool(slots: usize, slot_size: usize) -> Arc<FixedReadPool> {
    let ring = io_uring::IoUring::new(8).expect("create io_uring for FixedReadPool");
    FixedReadPool::register(&ring, slots, slot_size).expect("register FixedReadPool")
}

fn dummy_peer() -> RdmaEndpointInfo {
    RdmaEndpointInfo {
        qpn: 0x4242,
        psn: 7,
        gid: [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff, 127, 0, 0, 1],
        lid: 0,
        mtu: 4096,
        gid_index: 1,
        transport: RdmaTransport::RoceV2,
    }
}

fn test_cfg() -> RdmaLaneConfig {
    RdmaLaneConfig {
        port: 1,
        gid_index: 1,
        cq_depth: 32,
        use_comp_channel: true,
        staging_slot_size: 4096,
        staging_slot_count: 8,
        transport: RdmaTransport::RoceV2,
        ..RdmaLaneConfig::default()
    }
}

#[test]
fn connect_disconnect_lifecycle() {
    let pool = make_test_pool(4, 4096);
    let lane = RdmaLane::new(MockRdmaBackend::new(), pool, test_cfg()).expect("RdmaLane::new");
    assert_eq!(lane.active_qp_count(), 0);
    assert!(lane.comp_channel_fd().is_some());
    lane.arm_notify(false).expect("arm_notify");

    let (qp1, local1) = lane.handle_connect(1, &dummy_peer()).expect("connect 1");
    let (qp2, local2) = lane.handle_connect(2, &dummy_peer()).expect("connect 2");
    assert_ne!(qp1, qp2);
    assert_ne!(local1.qpn, local2.qpn);
    assert_eq!(local1.gid_index, 1);
    assert_eq!(local1.transport, RdmaTransport::RoceV2);
    assert_eq!(lane.active_qp_count(), 2);
    assert!(lane.has_qp(qp1));
    assert!(lane.has_qp(qp2));

    lane.handle_disconnect(1, qp1).expect("disconnect 1");
    assert_eq!(lane.active_qp_count(), 1);
    assert!(!lane.has_qp(qp1));
    assert!(lane.has_qp(qp2));

    lane.handle_disconnect(2, qp2).expect("disconnect 2");
    assert_eq!(lane.active_qp_count(), 0);
}

#[test]
fn rdma_write_get_and_get_range_completions() {
    let pool = make_test_pool(4, 4096);
    let (base, region_len) = pool.backing_region();
    let payload: Vec<u8> = (0..1024).map(|i| (i % 251) as u8).collect();
    assert!(region_len >= payload.len());
    // SAFETY: test writes into the freshly registered FixedReadPool backing region.
    unsafe {
        std::ptr::copy_nonoverlapping(payload.as_ptr(), base as *mut u8, payload.len());
    }

    let lane = RdmaLane::new(MockRdmaBackend::new(), pool, test_cfg()).expect("RdmaLane::new");
    let (qp_id, _) = lane.handle_connect(11, &dummy_peer()).expect("connect");

    let mut client_mr = lane
        .with_backend_mut(|b| MrPool::new(b, 4096, 2, DEFAULT_MR_ACCESS))
        .expect("client MrPool");
    let dst_full = client_mr.lease().expect("lease dst_full");
    let dst_range = client_mr.lease().expect("lease dst_range");

    let desc_full = RdmaDesc {
        remote_addr: dst_full.info.addr,
        rkey: dst_full.info.rkey,
        len: 1024,
        qp_id,
    };
    let desc_range = RdmaDesc {
        remote_addr: dst_range.info.addr,
        rkey: dst_range.info.rkey,
        len: 256,
        qp_id,
    };

    let wr1 = lane
        .submit_get_rdma(OP_POOL_GET_RDMA, qp_id, 11, 101, 0, 1024, &desc_full)
        .expect("submit get");
    let wr2 = lane
        .submit_get_rdma(OP_POOL_GET_RANGE_RDMA, qp_id, 11, 102, 128, 256, &desc_range)
        .expect("submit get_range");
    assert_eq!(lane.inflight_count(), 2);

    let mut completions: Vec<RdmaCompletion> = Vec::with_capacity(8);
    let ptr_before = completions.as_ptr();
    let cap_before = completions.capacity();

    let n = lane
        .poll_completions_into(&mut completions, 8)
        .expect("poll_completions_into");
    assert_eq!(n, 2);
    assert_eq!(completions.len(), 2);
    assert_eq!(completions.as_ptr(), ptr_before, "must reuse Vec allocation");
    assert_eq!(completions.capacity(), cap_before);
    assert_eq!(lane.inflight_count(), 0);

    assert_eq!(completions[0].wr_id, wr1);
    assert_eq!(completions[0].opcode, OP_POOL_GET_RDMA);
    assert_eq!(completions[0].peer_key, 11);
    assert_eq!(completions[0].request_id, 101);
    assert_eq!(completions[0].status, WcStatus::Success);
    assert_eq!(completions[0].byte_len, 1024);
    assert!(completions[0].staging_slot.is_none());

    assert_eq!(completions[1].wr_id, wr2);
    assert_eq!(completions[1].opcode, OP_POOL_GET_RANGE_RDMA);
    assert_eq!(completions[1].request_id, 102);
    assert_eq!(completions[1].status, WcStatus::Success);
    assert_eq!(completions[1].byte_len, 256);

    assert_eq!(&client_mr.slot_slice(&dst_full)[..1024], &payload[..]);
    assert_eq!(&client_mr.slot_slice(&dst_range)[..256], &payload[128..384]);

    // Second poll reuses the cleared buffer with zero allocations.
    completions.clear();
    let n2 = lane
        .poll_completions_into(&mut completions, 8)
        .expect("poll empty");
    assert_eq!(n2, 0);
    assert_eq!(completions.as_ptr(), ptr_before);
    assert_eq!(completions.capacity(), cap_before);

    lane.with_backend_mut(|b| client_mr.deregister(b))
        .expect("dereg client mr");
}

#[test]
fn rdma_read_put_and_append_completions() {
    let pool = make_test_pool(2, 4096);
    let lane = RdmaLane::new(MockRdmaBackend::new(), pool, test_cfg()).expect("RdmaLane::new");
    let (qp_id, _) = lane.handle_connect(22, &dummy_peer()).expect("connect");

    let mut client_mr = lane
        .with_backend_mut(|b| MrPool::new(b, 4096, 2, DEFAULT_MR_ACCESS))
        .expect("client MrPool");
    let src_put = client_mr.lease().expect("lease src_put");
    let src_append = client_mr.lease().expect("lease src_append");
    let put_bytes: Vec<u8> = (0..512).map(|i| (i * 3) as u8).collect();
    let append_bytes: Vec<u8> = (0..128).map(|i| (0xA0 ^ i) as u8).collect();
    client_mr.slot_slice_mut(&src_put)[..512].copy_from_slice(&put_bytes);
    client_mr.slot_slice_mut(&src_append)[..128].copy_from_slice(&append_bytes);

    let initial_avail = lane.staging_available();
    let wr_put = lane
        .submit_put_rdma(
            OP_POOL_PUT_RDMA,
            qp_id,
            22,
            201,
            &RdmaDesc {
                remote_addr: src_put.info.addr,
                rkey: src_put.info.rkey,
                len: 512,
                qp_id,
            },
        )
        .expect("submit put");
    let wr_append = lane
        .submit_put_rdma(
            OP_POOL_APPEND_RDMA,
            qp_id,
            22,
            202,
            &RdmaDesc {
                remote_addr: src_append.info.addr,
                rkey: src_append.info.rkey,
                len: 128,
                qp_id,
            },
        )
        .expect("submit append");
    assert_eq!(lane.staging_available(), initial_avail - 2);

    let mut completions = Vec::with_capacity(4);
    let n = lane
        .poll_completions_into(&mut completions, 4)
        .expect("poll");
    assert_eq!(n, 2);

    assert_eq!(completions[0].wr_id, wr_put);
    assert_eq!(completions[0].opcode, OP_POOL_PUT_RDMA);
    assert_eq!(completions[0].status, WcStatus::Success);
    let slot0 = completions[0].staging_slot.take().expect("put staging slot");
    assert_eq!(&lane.staging_slice(&slot0)[..512], &put_bytes[..]);
    lane.release_staging(slot0).expect("release slot0");

    assert_eq!(completions[1].wr_id, wr_append);
    assert_eq!(completions[1].opcode, OP_POOL_APPEND_RDMA);
    assert_eq!(completions[1].status, WcStatus::Success);
    let slot1 = completions[1].staging_slot.take().expect("append staging slot");
    assert_eq!(&lane.staging_slice(&slot1)[..128], &append_bytes[..]);
    lane.release_staging(slot1).expect("release slot1");

    assert_eq!(lane.staging_available(), initial_avail);

    lane.with_backend_mut(|b| client_mr.deregister(b))
        .expect("dereg client mr");
}

#[test]
fn fault_injection_rem_access_err_and_qp_reset_evict_qp() {
    let pool = make_test_pool(2, 4096);
    let lane = RdmaLane::new(MockRdmaBackend::new(), pool, test_cfg()).expect("RdmaLane::new");
    let (qp1, local1) = lane.handle_connect(33, &dummy_peer()).expect("connect qp1");
    let (qp2, local2) = lane.handle_connect(33, &dummy_peer()).expect("connect qp2");
    let initial_avail = lane.staging_available();

    let mut client_mr = lane
        .with_backend_mut(|b| MrPool::new(b, 4096, 1, DEFAULT_MR_ACCESS))
        .expect("client MrPool");
    let src = client_mr.lease().expect("lease src");
    let desc = RdmaDesc {
        remote_addr: src.info.addr,
        rkey: src.info.rkey,
        len: 64,
        qp_id: qp1,
    };

    // 1. RemAccessErr completion evicts qp1 and releases its staging slot.
    lane.with_backend_mut(|b| {
        let qp = morze_rdma::QpHandle {
            id: qp1,
            qpn: local1.qpn,
        };
        b.inject_fault(qp, MockFault::RemAccessErr).expect("inject");
    });
    let wr_err = lane
        .submit_put_rdma(OP_POOL_PUT_RDMA, qp1, 33, 301, &desc)
        .expect("submit faulted put");

    let mut completions = Vec::with_capacity(4);
    let n = lane
        .poll_completions_into(&mut completions, 4)
        .expect("poll");
    assert_eq!(n, 1);
    assert_eq!(completions[0].wr_id, wr_err);
    assert_eq!(completions[0].status, WcStatus::RemAccessErr);
    assert!(completions[0].staging_slot.is_none());
    assert!(!lane.has_qp(qp1));
    assert_eq!(lane.staging_available(), initial_avail);

    // 2. QpReset fault during post returns InvalidState and evicts qp2.
    lane.with_backend_mut(|b| {
        let qp = morze_rdma::QpHandle {
            id: qp2,
            qpn: local2.qpn,
        };
        b.inject_fault(qp, MockFault::QpReset).expect("inject");
    });
    let err = lane
        .submit_put_rdma(OP_POOL_PUT_RDMA, qp2, 33, 302, &desc)
        .expect_err("QpReset must fail submit");
    assert!(matches!(err, morze_rdma::RdmaError::InvalidState { .. }));
    assert!(!lane.has_qp(qp2));
    assert_eq!(lane.active_qp_count(), 0);
    assert_eq!(lane.staging_available(), initial_avail);

    lane.with_backend_mut(|b| client_mr.deregister(b))
        .expect("dereg client mr");
}

#[test]
fn rdma_caps_populates_device_metadata() {
    let pool = make_test_pool(2, 4096);
    let lane = RdmaLane::new(MockRdmaBackend::new(), pool, test_cfg()).expect("RdmaLane::new");
    let caps = lane.rdma_caps("mlx5_0");
    assert_eq!(caps.device_name, "mlx5_0");
    assert_eq!(caps.transport, cnode::RdmaTransport::RoceV2);
    assert_eq!(caps.mtu, 4096);
    assert_eq!(caps.lid, 0);
    assert_eq!(
        caps.gid,
        [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff, 127, 0, 0, 1]
    );
    assert_eq!(caps.max_mr_bytes, 1u64 << 32);
}

#[test]
fn concurrent_overlapping_get_rdma_staged_no_clobber() {
    assert_eq!(DEFAULT_STAGING_SLOT_SIZE, 256 * 1024);

    let pool = make_test_pool(2, 4096);
    let lane = RdmaLane::new(MockRdmaBackend::new(), pool, test_cfg()).expect("RdmaLane::new");
    let (qp_id, _) = lane.handle_connect(99, &dummy_peer()).expect("connect");
    let initial_avail = lane.staging_available();

    const N: usize = 4;
    let mut client_mr = lane
        .with_backend_mut(|b| MrPool::new(b, 4096, N, DEFAULT_MR_ACCESS))
        .expect("client MrPool");

    let mut dst_slots = Vec::with_capacity(N);
    let mut payloads = Vec::with_capacity(N);
    let mut wr_ids = Vec::with_capacity(N);

    for i in 0..N {
        let len = 512 + i * 256;
        let payload: Vec<u8> = (0..len)
            .map(|j| ((i as u8).wrapping_mul(37)).wrapping_add(j as u8))
            .collect();
        let slot = client_mr.lease().expect("lease remote dst slot");
        let desc = RdmaDesc {
            remote_addr: slot.info.addr,
            rkey: slot.info.rkey,
            len: len as u32,
            qp_id,
        };
        let opcode = if i % 2 == 0 {
            OP_POOL_GET_RDMA
        } else {
            OP_POOL_GET_RANGE_RDMA
        };
        let wr = lane
            .submit_get_rdma_staged(opcode, qp_id, 99, 1000 + i as u64, &payload, &desc)
            .expect("submit_get_rdma_staged");
        dst_slots.push(slot);
        payloads.push(payload);
        wr_ids.push((wr, opcode, len));
    }

    assert_eq!(lane.inflight_count(), N);
    assert_eq!(
        lane.staging_available(),
        initial_avail - N,
        "each inflight staged GET must hold its own staging slot"
    );

    // Oversized GET must fail cleanly without leaking a staging slot.
    let oversized = vec![0xAAu8; 4097];
    let oversized_desc = RdmaDesc {
        remote_addr: dst_slots[0].info.addr,
        rkey: dst_slots[0].info.rkey,
        len: oversized.len() as u32,
        qp_id,
    };
    let err = lane
        .submit_get_rdma_staged(OP_POOL_GET_RDMA, qp_id, 99, 9999, &oversized, &oversized_desc)
        .expect_err("oversized GET must fail");
    assert!(matches!(err, morze_rdma::RdmaError::InvalidArgument(_)));
    assert_eq!(lane.staging_available(), initial_avail - N);

    let mut completions = Vec::with_capacity(N);
    let polled = lane
        .poll_completions_into(&mut completions, N)
        .expect("poll_completions_into");
    assert_eq!(polled, N);
    assert_eq!(lane.inflight_count(), 0);
    assert_eq!(
        lane.staging_available(),
        initial_avail,
        "all staging slots must return automatically after GET completions"
    );

    for i in 0..N {
        let (wr, opcode, len) = wr_ids[i];
        assert_eq!(completions[i].wr_id, wr);
        assert_eq!(completions[i].opcode, opcode);
        assert_eq!(completions[i].request_id, 1000 + i as u64);
        assert_eq!(completions[i].status, WcStatus::Success);
        assert_eq!(completions[i].byte_len as usize, len);
        assert!(completions[i].staging_slot.is_none());
        assert_eq!(&client_mr.slot_slice(&dst_slots[i])[..len], &payloads[i][..]);
    }

    for slot in dst_slots {
        client_mr.release(slot).expect("release dst slot");
    }
    lane.with_backend_mut(|b| client_mr.deregister(b))
        .expect("dereg client mr");
}

#[test]
fn peer_ownership_enforced_on_get_put_and_disconnect() {
    let pool = make_test_pool(2, 4096);
    let lane = RdmaLane::new(MockRdmaBackend::new(), pool, test_cfg()).expect("RdmaLane::new");
    let peer_a = 1001u64;
    let peer_b = 2002u64;
    let (qp_a, _) = lane.handle_connect(peer_a, &dummy_peer()).expect("connect peer A");
    let (qp_b, _) = lane.handle_connect(peer_b, &dummy_peer()).expect("connect peer B");
    let initial_avail = lane.staging_available();

    let mut client_mr = lane
        .with_backend_mut(|b| MrPool::new(b, 4096, 1, DEFAULT_MR_ACCESS))
        .expect("client MrPool");
    let slot = client_mr.lease().expect("lease slot");
    let desc = RdmaDesc {
        remote_addr: slot.info.addr,
        rkey: slot.info.rkey,
        len: 64,
        qp_id: qp_a,
    };
    let payload = [0x42u8; 64];

    // Peer B must be rejected on GET, staged GET, PUT, APPEND, and DISCONNECT for peer A's QP.
    for (label, res) in [
        (
            "submit_get_rdma",
            lane.submit_get_rdma(OP_POOL_GET_RDMA, qp_a, peer_b, 1, 0, 64, &desc),
        ),
        (
            "submit_get_rdma_staged",
            lane.submit_get_rdma_staged(OP_POOL_GET_RDMA, qp_a, peer_b, 2, &payload, &desc),
        ),
        (
            "submit_put_rdma",
            lane.submit_put_rdma(OP_POOL_PUT_RDMA, qp_a, peer_b, 3, &desc),
        ),
        (
            "submit_append_rdma",
            lane.submit_put_rdma(OP_POOL_APPEND_RDMA, qp_a, peer_b, 4, &desc),
        ),
    ] {
        let err = res.expect_err(&format!("{label} must reject mismatched peer"));
        assert!(
            matches!(err, morze_rdma::RdmaError::InvalidArgument(ref msg) if msg.contains("does not belong to peer")),
            "{label}: unexpected error {err:?}"
        );
    }

    let disc_err = lane
        .handle_disconnect(peer_b, qp_a)
        .expect_err("disconnect must reject mismatched peer");
    assert!(
        matches!(disc_err, morze_rdma::RdmaError::InvalidArgument(ref msg) if msg.contains("does not belong to peer")),
        "disconnect: unexpected error {disc_err:?}"
    );

    assert!(lane.has_qp(qp_a));
    assert!(lane.has_qp(qp_b));
    assert_eq!(lane.inflight_count(), 0);
    assert_eq!(lane.staging_available(), initial_avail);

    lane.handle_disconnect(peer_a, qp_a).expect("owner disconnect A");
    lane.handle_disconnect(peer_b, qp_b).expect("owner disconnect B");
    assert_eq!(lane.active_qp_count(), 0);

    client_mr.release(slot).expect("release slot");
    lane.with_backend_mut(|b| client_mr.deregister(b))
        .expect("dereg client mr");
}

#[test]
fn unflushed_eviction_clears_pending_puts() {
    let pool = make_test_pool(2, 4096);
    let lane = RdmaLane::new(MockRdmaBackend::new(), pool, test_cfg()).expect("RdmaLane::new");
    let peer = 55u64;
    let (qp_id, _) = lane.handle_connect(peer, &dummy_peer()).expect("connect");
    let initial_avail = lane.staging_available();

    let mut client_mr = lane
        .with_backend_mut(|b| MrPool::new(b, 4096, 1, DEFAULT_MR_ACCESS))
        .expect("client MrPool");
    let slot = client_mr.lease().expect("lease slot");
    let desc = RdmaDesc {
        remote_addr: slot.info.addr,
        rkey: slot.info.rkey,
        len: 128,
        qp_id,
    };

    let wr_id = lane
        .submit_put_rdma(OP_POOL_PUT_RDMA, qp_id, peer, 501, &desc)
        .expect("submit put");
    lane.record_pending_put(wr_id, 1, [7u8; 16], 0, false);
    assert_eq!(lane.inflight_count(), 1);
    assert_eq!(lane.pending_puts_count(), 1);
    assert_eq!(lane.staging_available(), initial_avail - 1);

    // Unflushed eviction (handle_disconnect -> evict_qp -> evict_qp_inner(qp_id, None))
    // must drop pending_puts entries and release staging slots.
    lane.handle_disconnect(peer, qp_id).expect("disconnect");
    assert!(!lane.has_qp(qp_id));
    assert_eq!(lane.inflight_count(), 0);
    assert_eq!(lane.pending_puts_count(), 0);
    assert_eq!(lane.staging_available(), initial_avail);

    client_mr.release(slot).expect("release slot");
    lane.with_backend_mut(|b| client_mr.deregister(b))
        .expect("dereg client mr");
}

#[test]
fn submit_get_rdma_bytes_zero_copy_from_read_pool_and_releases_lease_on_cqe() {
    let pool = make_test_pool(4, 4096);
    let initial_free = pool.free_slots();
    let payload: Vec<u8> = (0..1024).map(|i| ((i * 7) ^ 0x5A) as u8).collect();

    struct LeaseOwner(laneio::FixedBufLease);
    impl AsRef<[u8]> for LeaseOwner {
        fn as_ref(&self) -> &[u8] {
            self.0.as_slice()
        }
    }
    let mut lease = pool.try_acquire(1024).expect("acquire FixedBufLease");
    lease.as_mut_slice()[..payload.len()].copy_from_slice(&payload);
    assert_eq!(pool.free_slots(), initial_free - 1);
    let owned_bytes = bytes::Bytes::from_owner(LeaseOwner(lease)).slice(..payload.len());

    let lane =
        RdmaLane::new(MockRdmaBackend::new(), Arc::clone(&pool), test_cfg()).expect("RdmaLane::new");
    let (qp_id, _) = lane.handle_connect(77, &dummy_peer()).expect("connect");
    let initial_staging = lane.staging_available();

    let mut client_mr = lane
        .with_backend_mut(|b| MrPool::new(b, 4096, 1, DEFAULT_MR_ACCESS))
        .expect("client MrPool");
    let dst = client_mr.lease().expect("lease dst");
    let desc = RdmaDesc {
        remote_addr: dst.info.addr,
        rkey: dst.info.rkey,
        len: payload.len() as u32,
        qp_id,
    };

    let wr = lane
        .submit_get_rdma_bytes(OP_POOL_GET_RDMA, qp_id, 77, 701, owned_bytes, &desc)
        .expect("submit_get_rdma_bytes zero-copy");
    assert_eq!(lane.inflight_count(), 1);
    assert_eq!(
        lane.staging_available(),
        initial_staging,
        "zero-copy GET from FixedReadPool must consume 0 staging slots"
    );
    assert_eq!(
        pool.free_slots(),
        initial_free - 1,
        "FixedBufLease must stay pinned while RDMA_WRITE is inflight"
    );

    let mut completions = Vec::with_capacity(4);
    let n = lane
        .poll_completions_into(&mut completions, 4)
        .expect("poll_completions_into");
    assert_eq!(n, 1);
    assert_eq!(completions[0].wr_id, wr);
    assert_eq!(completions[0].status, WcStatus::Success);
    assert_eq!(completions[0].byte_len as usize, payload.len());
    assert!(completions[0].staging_slot.is_none());
    assert_eq!(
        &client_mr.slot_slice(&dst)[..payload.len()],
        &payload[..],
        "remote buffer must receive exact zero-copy bytes"
    );
    assert_eq!(
        pool.free_slots(),
        initial_free,
        "FixedBufLease must be returned to FixedReadPool on CQE"
    );
    assert_eq!(lane.staging_available(), initial_staging);

    client_mr.release(dst).expect("release dst");
    lane.with_backend_mut(|b| client_mr.deregister(b))
        .expect("dereg client mr");
}

#[test]
fn submit_get_rdma_bytes_outside_read_pool_falls_back_to_staging() {
    let pool = make_test_pool(2, 4096);
    let lane = RdmaLane::new(MockRdmaBackend::new(), pool, test_cfg()).expect("RdmaLane::new");
    let (qp_id, _) = lane.handle_connect(88, &dummy_peer()).expect("connect");
    let initial_staging = lane.staging_available();

    let payload: Vec<u8> = (0..512).map(|i| (i * 11) as u8).collect();
    let heap_bytes = bytes::Bytes::from(payload.clone());

    let mut client_mr = lane
        .with_backend_mut(|b| MrPool::new(b, 4096, 1, DEFAULT_MR_ACCESS))
        .expect("client MrPool");
    let dst = client_mr.lease().expect("lease dst");
    let desc = RdmaDesc {
        remote_addr: dst.info.addr,
        rkey: dst.info.rkey,
        len: payload.len() as u32,
        qp_id,
    };

    let wr = lane
        .submit_get_rdma_bytes(OP_POOL_GET_RDMA, qp_id, 88, 801, heap_bytes, &desc)
        .expect("submit_get_rdma_bytes fallback");
    assert_eq!(lane.inflight_count(), 1);
    assert_eq!(
        lane.staging_available(),
        initial_staging - 1,
        "heap Bytes outside FixedReadPool must fall back to staging_pool"
    );

    let mut completions = Vec::with_capacity(4);
    let n = lane
        .poll_completions_into(&mut completions, 4)
        .expect("poll_completions_into");
    assert_eq!(n, 1);
    assert_eq!(completions[0].wr_id, wr);
    assert_eq!(completions[0].status, WcStatus::Success);
    assert_eq!(completions[0].byte_len as usize, payload.len());
    assert_eq!(&client_mr.slot_slice(&dst)[..payload.len()], &payload[..]);
    assert_eq!(lane.staging_available(), initial_staging);

    client_mr.release(dst).expect("release dst");
    lane.with_backend_mut(|b| client_mr.deregister(b))
        .expect("dereg client mr");
}

#[test]
fn configurable_max_qps_lru_evicts_idle_and_rejects_when_all_active() {
    let pool = make_test_pool(2, 4096);
    let cfg = RdmaLaneConfig {
        max_qps: 2,
        ..test_cfg()
    };
    let lane = RdmaLane::new(MockRdmaBackend::new(), pool, cfg).expect("RdmaLane::new");

    let (qp1, _) = lane.handle_connect(1, &dummy_peer()).expect("connect qp1");
    let (qp2, _) = lane.handle_connect(2, &dummy_peer()).expect("connect qp2");
    assert_eq!(lane.active_qp_count(), 2);

    // Issue and complete a PUT on qp1 so qp2 becomes the LRU idle QP.
    let mut client_mr = lane
        .with_backend_mut(|b| MrPool::new(b, 4096, 2, DEFAULT_MR_ACCESS))
        .expect("client MrPool");
    let src1 = client_mr.lease().expect("lease src1");
    let desc1 = RdmaDesc {
        remote_addr: src1.info.addr,
        rkey: src1.info.rkey,
        len: 64,
        qp_id: qp1,
    };
    lane.submit_put_rdma(OP_POOL_PUT_RDMA, qp1, 1, 1, &desc1)
        .expect("submit on qp1");
    let mut completions = Vec::with_capacity(4);
    assert_eq!(lane.poll_completions_into(&mut completions, 4).unwrap(), 1);
    if let Some(slot) = completions[0].staging_slot.take() {
        lane.release_staging(slot).unwrap();
    }

    // Connecting qp3 must evict qp2 (LRU idle), keeping qp1 intact.
    let (qp3, _) = lane.handle_connect(3, &dummy_peer()).expect("connect qp3");
    assert_eq!(lane.active_qp_count(), 2);
    assert!(lane.has_qp(qp1), "recently active qp1 must be kept");
    assert!(!lane.has_qp(qp2), "LRU idle qp2 must be evicted");
    assert!(lane.has_qp(qp3), "new qp3 must be admitted");

    // Put in-flight ops on both qp1 and qp3; connecting qp4 must fail cleanly.
    let src3 = client_mr.lease().expect("lease src3");
    let desc3 = RdmaDesc {
        remote_addr: src3.info.addr,
        rkey: src3.info.rkey,
        len: 64,
        qp_id: qp3,
    };
    lane.submit_put_rdma(OP_POOL_PUT_RDMA, qp1, 1, 2, &desc1)
        .expect("submit on qp1");
    lane.submit_put_rdma(OP_POOL_PUT_RDMA, qp3, 3, 3, &desc3)
        .expect("submit on qp3");
    let err = lane
        .handle_connect(4, &dummy_peer())
        .expect_err("must reject when all max_qps QPs have active ops");
    assert!(matches!(err, morze_rdma::RdmaError::InvalidArgument(_)));
    assert_eq!(lane.active_qp_count(), 2);
    assert!(lane.has_qp(qp1));
    assert!(lane.has_qp(qp3));

    completions.clear();
    assert_eq!(lane.poll_completions_into(&mut completions, 4).unwrap(), 2);
    for mut c in completions {
        if let Some(slot) = c.staging_slot.take() {
            lane.release_staging(slot).unwrap();
        }
    }
    client_mr.release(src1).unwrap();
    client_mr.release(src3).unwrap();
    lane.with_backend_mut(|b| client_mr.deregister(b))
        .expect("dereg client mr");
}

#[test]
fn larger_configurable_staging_slot_size_roundtrip() {
    const ONE_MIB: usize = 1024 * 1024;
    let pool = make_test_pool(2, 4096);
    let cfg = RdmaLaneConfig {
        staging_slot_size: ONE_MIB,
        staging_slot_count: 2,
        ..test_cfg()
    };
    let lane = RdmaLane::new(MockRdmaBackend::new(), pool, cfg).expect("RdmaLane::new");
    let (qp_id, _) = lane.handle_connect(42, &dummy_peer()).expect("connect");

    let mut client_mr = lane
        .with_backend_mut(|b| MrPool::new(b, ONE_MIB, 1, DEFAULT_MR_ACCESS))
        .expect("client MrPool");
    let src = client_mr.lease().expect("lease 1 MiB slot");
    let payload: Vec<u8> = (0..ONE_MIB).map(|i| ((i * 13) ^ 0x3C) as u8).collect();
    client_mr.slot_slice_mut(&src).copy_from_slice(&payload);

    let desc = RdmaDesc {
        remote_addr: src.info.addr,
        rkey: src.info.rkey,
        len: ONE_MIB as u32,
        qp_id,
    };
    lane.submit_put_rdma(OP_POOL_PUT_RDMA, qp_id, 42, 420, &desc)
        .expect("submit 1 MiB PUT");

    let mut completions = Vec::with_capacity(2);
    assert_eq!(lane.poll_completions_into(&mut completions, 2).unwrap(), 1);
    assert_eq!(completions[0].status, WcStatus::Success);
    assert_eq!(completions[0].byte_len as usize, ONE_MIB);
    let slot = completions[0].staging_slot.take().expect("staging slot");
    assert_eq!(lane.staging_slice(&slot), payload.as_slice());
    lane.release_staging(slot).unwrap();

    client_mr.release(src).unwrap();
    lane.with_backend_mut(|b| client_mr.deregister(b))
        .expect("dereg client mr");
}

#[test]
fn clock_eviction_protects_hot_referenced_idle_qp_over_cold_idle_qp() {
    let pool = make_test_pool(2, 4096);
    let cfg = RdmaLaneConfig {
        max_qps: 3,
        ..test_cfg()
    };
    let lane = RdmaLane::new(MockRdmaBackend::new(), pool, cfg).expect("RdmaLane::new");

    let (qp1, _) = lane.handle_connect(1, &dummy_peer()).expect("connect qp1");
    let (qp2, _) = lane.handle_connect(2, &dummy_peer()).expect("connect qp2");
    let (qp3, _) = lane.handle_connect(3, &dummy_peer()).expect("connect qp3");

    let mut client_mr = lane
        .with_backend_mut(|b| MrPool::new(b, 4096, 1, DEFAULT_MR_ACCESS))
        .expect("client MrPool");
    let src = client_mr.lease().expect("lease src");
    let mut completions = Vec::with_capacity(4);

    // Touch qp1 and qp3 so qp2 is the cold unreferenced idle QP.
    for (qp_id, peer_key, req_id) in [(qp1, 1u64, 1u64), (qp3, 3u64, 2u64)] {
        let desc = RdmaDesc {
            remote_addr: src.info.addr,
            rkey: src.info.rkey,
            len: 64,
            qp_id,
        };
        lane.submit_put_rdma(OP_POOL_PUT_RDMA, qp_id, peer_key, req_id, &desc)
            .expect("submit put");
        completions.clear();
        assert_eq!(lane.poll_completions_into(&mut completions, 4).unwrap(), 1);
        if let Some(slot) = completions[0].staging_slot.take() {
            lane.release_staging(slot).unwrap();
        }
    }

    // Admitting qp4 must give qp1 a second chance and evict cold idle qp2.
    let (qp4, _) = lane.handle_connect(4, &dummy_peer()).expect("connect qp4");
    assert_eq!(lane.active_qp_count(), 3);
    assert!(lane.has_qp(qp1), "hot referenced idle qp1 must survive");
    assert!(!lane.has_qp(qp2), "cold unreferenced idle qp2 must be evicted");
    assert!(lane.has_qp(qp3), "hot referenced idle qp3 must survive");
    assert!(lane.has_qp(qp4), "new qp4 must be admitted");

    client_mr.release(src).unwrap();
    lane.with_backend_mut(|b| client_mr.deregister(b))
        .expect("dereg client mr");
}

#[test]
fn oversized_rdma_read_byte_len_returns_code_rdma_failed() {
    let pool = make_test_pool(2, 4096);
    let lane = RdmaLane::new(MockRdmaBackend::new(), pool, test_cfg()).expect("RdmaLane::new");
    let (qp_id, _) = lane.handle_connect(77, &dummy_peer()).expect("connect");
    let initial_avail = lane.staging_available();

    let mut client_mr = lane
        .with_backend_mut(|b| MrPool::new(b, 4096, 1, DEFAULT_MR_ACCESS))
        .expect("client MrPool");
    let src = client_mr.lease().expect("lease src");
    let desc = RdmaDesc {
        remote_addr: src.info.addr,
        rkey: src.info.rkey,
        len: 128,
        qp_id,
    };

    lane.with_backend_mut(|b| b.inject_next_read_byte_len(8192));
    let wr_id = lane
        .submit_put_rdma(OP_POOL_PUT_RDMA, qp_id, 77, 901, &desc)
        .expect("submit put");
    lane.record_pending_put(wr_id, 1, [9u8; 16], 0, false);

    let mut completions = Vec::with_capacity(2);
    assert_eq!(lane.poll_completions_into(&mut completions, 2).unwrap(), 1);
    let c = completions.pop().expect("completion");
    assert_eq!(c.byte_len, 8192);

    let fs = snode::MemFs::default();
    match lane.complete_rdma_op(c, &fs) {
        shinkansen::rpc::dispatch::HandlerOutcome::Reply(reply) => {
            assert_eq!(reply.code(), 0x0002, "expected CODE_RDMA_FAILED");
        }
        other => panic!("expected error Reply, got {other:?}"),
    }
    assert_eq!(
        lane.staging_available(),
        initial_avail,
        "staging slot must be released on oversized RDMA_READ byte_len"
    );

    client_mr.release(src).unwrap();
    lane.with_backend_mut(|b| client_mr.deregister(b))
        .expect("dereg client mr");
}
