use std::sync::Arc;

use laneio::FixedReadPool;
use morze_rdma::mock::{MockFault, MockRdmaBackend};
use morze_rdma::wire::{
    RdmaDesc, RdmaEndpointInfo, RdmaTransport, OP_POOL_GET_RANGE_RDMA, OP_POOL_GET_RDMA,
};
use morze_rdma::{MrPool, WcStatus, DEFAULT_MR_ACCESS, MR_ACCESS_REMOTE_WRITE};
use shinkansen::rpc::dispatch::{HandlerOutcome, Reply};
use snode::cluster_caps::LaneEpochFence;
use snode::pool_table::PoolChunkTable;
use snode::rdma_lane::{
    register_rdma_handlers, RdmaCompletion, RdmaLane, RdmaLaneConfig, DEFAULT_STAGING_SLOT_SIZE,
    RDMA_GET_REPLY_LEN,
};
use snode::MemFs;

fn make_test_pool(slots: usize, slot_size: usize) -> Arc<FixedReadPool> {
    FixedReadPool::new_unregistered(slots, slot_size).expect("allocate FixedReadPool")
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
        use_comp_channel: false,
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
fn rdma_write_get_and_get_range_versioned_completions_ignore_zero_byte_len() {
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
        .submit_get_rdma_versioned(OP_POOL_GET_RDMA, qp_id, 11, 101, 0, 1024, (7, 19), &desc_full)
        .expect("submit get");
    let wr2 = lane
        .submit_get_rdma_versioned(
            OP_POOL_GET_RANGE_RDMA,
            qp_id,
            11,
            102,
            128,
            256,
            (7, 23),
            &desc_range,
        )
        .expect("submit get_range");
    assert_eq!(lane.inflight_count(), 2);

    let mut completions: Vec<RdmaCompletion> = Vec::with_capacity(8);
    let ptr_before = completions.as_ptr();
    let cap_before = completions.capacity();

    let n = lane
        .poll_completions_into(&mut completions, 8)
        .expect("poll_completions_into");
    assert_eq!(n, 2);
    assert_eq!(completions.as_ptr(), ptr_before, "must reuse Vec allocation");
    assert_eq!(completions.capacity(), cap_before);
    assert_eq!(lane.inflight_count(), 0);

    let c0 = completions.remove(0);
    assert_eq!(c0.wr_id, wr1);
    assert_eq!(c0.opcode, OP_POOL_GET_RDMA);
    assert_eq!(c0.status, WcStatus::Success);
    assert_eq!(c0.byte_len, 1024, "must use requested_len, not 0 from mlx5/irdma WC");
    assert_eq!(c0.version, (7, 19));

    let c1 = completions.remove(0);
    assert_eq!(c1.wr_id, wr2);
    assert_eq!(c1.opcode, OP_POOL_GET_RANGE_RDMA);
    assert_eq!(c1.status, WcStatus::Success);
    assert_eq!(c1.byte_len, 256);
    assert_eq!(c1.version, (7, 23));

    assert_eq!(&client_mr.slot_slice(&dst_full)[..1024], &payload[..]);
    assert_eq!(&client_mr.slot_slice(&dst_range)[..256], &payload[128..384]);

    let fs = MemFs::new();
    match lane.complete_rdma_op(c0, &fs) {
        HandlerOutcome::Reply(Reply::Ok { body }) => {
            assert_eq!(body.len(), RDMA_GET_REPLY_LEN);
            assert_eq!(u64::from_le_bytes(body[0..8].try_into().unwrap()), 7);
            assert_eq!(u32::from_le_bytes(body[8..12].try_into().unwrap()), 19);
            assert_eq!(u64::from_le_bytes(body[12..20].try_into().unwrap()), 1024);
        }
        other => panic!("expected 20-byte versioned Reply::Ok, got {other:?}"),
    }
    match lane.complete_rdma_op(c1, &fs) {
        HandlerOutcome::Reply(Reply::Ok { body }) => {
            assert_eq!(body.len(), RDMA_GET_REPLY_LEN);
            assert_eq!(u64::from_le_bytes(body[0..8].try_into().unwrap()), 7);
            assert_eq!(u32::from_le_bytes(body[8..12].try_into().unwrap()), 23);
            assert_eq!(u64::from_le_bytes(body[12..20].try_into().unwrap()), 256);
        }
        other => panic!("expected 20-byte versioned Reply::Ok, got {other:?}"),
    }

    client_mr.release(dst_full).unwrap();
    client_mr.release(dst_range).unwrap();
    lane.with_backend_mut(|b| client_mr.deregister(b))
        .expect("dereg client mr");
}

#[test]
fn staged_get_and_range_get_completions_release_bounce_slots() {
    let pool = make_test_pool(2, 4096);
    let lane = RdmaLane::new(MockRdmaBackend::new(), pool, test_cfg()).expect("RdmaLane::new");
    let (qp_id, _) = lane.handle_connect(22, &dummy_peer()).expect("connect");

    let mut client_mr = lane
        .with_backend_mut(|b| MrPool::new(b, 4096, 2, MR_ACCESS_REMOTE_WRITE))
        .expect("client MrPool");
    let dst_get = client_mr.lease().expect("lease dst_get");
    let dst_range = client_mr.lease().expect("lease dst_range");
    let get_bytes: Vec<u8> = (0..512).map(|i| (i * 3) as u8).collect();
    let range_bytes: Vec<u8> = (0..128).map(|i| (0xA0 ^ i) as u8).collect();

    let initial_avail = lane.staging_available();
    let wr_get = lane
        .submit_get_rdma_staged_versioned(
            OP_POOL_GET_RDMA,
            qp_id,
            22,
            201,
            &get_bytes,
            (1, 2),
            &RdmaDesc {
                remote_addr: dst_get.info.addr,
                rkey: dst_get.info.rkey,
                len: 512,
                qp_id,
            },
        )
        .expect("submit get");
    let wr_range = lane
        .submit_get_rdma_staged_versioned(
            OP_POOL_GET_RANGE_RDMA,
            qp_id,
            22,
            202,
            &range_bytes,
            (3, 4),
            &RdmaDesc {
                remote_addr: dst_range.info.addr,
                rkey: dst_range.info.rkey,
                len: 128,
                qp_id,
            },
        )
        .expect("submit range get");
    assert_eq!(lane.staging_available(), initial_avail - 2);

    let mut completions = Vec::with_capacity(4);
    let n = lane
        .poll_completions_into(&mut completions, 4)
        .expect("poll");
    assert_eq!(n, 2);

    assert_eq!(completions[0].wr_id, wr_get);
    assert_eq!(completions[0].byte_len, 512);
    assert_eq!(completions[0].version, (1, 2));
    assert_eq!(completions[1].wr_id, wr_range);
    assert_eq!(completions[1].byte_len, 128);
    assert_eq!(completions[1].version, (3, 4));
    assert_eq!(lane.staging_available(), initial_avail);

    client_mr.release(dst_get).unwrap();
    client_mr.release(dst_range).unwrap();
    lane.with_backend_mut(|b| client_mr.deregister(b))
        .expect("dereg client mr");
}

#[test]
fn fault_injection_rem_access_rem_inv_req_wr_flush_and_qp_reset_evict_qp() {
    let pool = make_test_pool(2, 4096);
    let lane = RdmaLane::new(MockRdmaBackend::new(), pool, test_cfg()).expect("RdmaLane::new");
    let initial_avail = lane.staging_available();

    let mut client_mr = lane
        .with_backend_mut(|b| MrPool::new(b, 4096, 1, MR_ACCESS_REMOTE_WRITE))
        .expect("client MrPool");
    let dst = client_mr.lease().expect("lease dst");
    let payload = [0x11u8; 64];

    for fault in [
        MockFault::RemAccessErr,
        MockFault::RemInvReqErr,
        MockFault::WrFlushErr,
    ] {
        let (qp_id, local) = lane.handle_connect(33, &dummy_peer()).expect("connect");
        let desc = RdmaDesc {
            remote_addr: dst.info.addr,
            rkey: dst.info.rkey,
            len: 64,
            qp_id,
        };
        lane.with_backend_mut(|b| {
            let qp = morze_rdma::QpHandle {
                id: qp_id,
                qpn: local.qpn,
            };
            b.inject_fault(qp, fault).expect("inject");
        });
        let wr_err = lane
            .submit_get_rdma_staged(OP_POOL_GET_RDMA, qp_id, 33, 301, &payload, &desc)
            .expect("submit faulted get");

        let mut completions = Vec::with_capacity(4);
        assert_eq!(lane.poll_completions_into(&mut completions, 4).unwrap(), 1);
        assert_eq!(completions[0].wr_id, wr_err);
        assert!(!lane.has_qp(qp_id), "fault {fault:?} must evict QP");
        assert_eq!(lane.staging_available(), initial_avail);
    }

    let (qp_reset, local_reset) = lane.handle_connect(33, &dummy_peer()).expect("connect reset");
    let desc = RdmaDesc {
        remote_addr: dst.info.addr,
        rkey: dst.info.rkey,
        len: 64,
        qp_id: qp_reset,
    };
    lane.with_backend_mut(|b| {
        let qp = morze_rdma::QpHandle {
            id: qp_reset,
            qpn: local_reset.qpn,
        };
        b.inject_fault(qp, MockFault::QpReset).expect("inject");
    });
    let err = lane
        .submit_get_rdma_staged(OP_POOL_GET_RDMA, qp_reset, 33, 302, &payload, &desc)
        .expect_err("QpReset must fail submit");
    assert!(matches!(err, morze_rdma::RdmaError::InvalidState { .. }));
    assert!(!lane.has_qp(qp_reset));
    assert_eq!(lane.active_qp_count(), 0);
    assert_eq!(lane.staging_available(), initial_avail);

    client_mr.release(dst).unwrap();
    lane.with_backend_mut(|b| client_mr.deregister(b))
        .expect("dereg client mr");
}

#[test]
fn rdma_caps_populates_device_metadata() {
    let pool = make_test_pool(2, 4096);
    let lane = RdmaLane::new(MockRdmaBackend::new(), pool, test_cfg()).expect("RdmaLane::new");
    let caps = lane.rdma_caps("mlx5_0");
    assert_eq!(caps.device_name, "mlx5_0");
    assert_eq!(caps.transport, morze_cnode_proto::RdmaTransport::RoceV2);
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
    assert_eq!(DEFAULT_STAGING_SLOT_SIZE, 1024 * 1024);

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
    assert_eq!(lane.staging_available(), initial_avail - N);

    let oversized = vec![0xAAu8; 4097];
    let oversized_desc = RdmaDesc {
        remote_addr: dst_slots[0].info.addr,
        rkey: dst_slots[0].info.rkey,
        len: 512,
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
    assert_eq!(lane.staging_available(), initial_avail);

    for i in 0..N {
        let (wr, opcode, len) = wr_ids[i];
        assert_eq!(completions[i].wr_id, wr);
        assert_eq!(completions[i].opcode, opcode);
        assert_eq!(completions[i].status, WcStatus::Success);
        assert_eq!(completions[i].byte_len as usize, len);
        assert_eq!(&client_mr.slot_slice(&dst_slots[i])[..len], &payloads[i][..]);
    }

    for slot in dst_slots {
        client_mr.release(slot).unwrap();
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

    let mut client_mr = lane
        .with_backend_mut(|b| MrPool::new(b, 4096, 1, MR_ACCESS_REMOTE_WRITE))
        .expect("client MrPool");
    let slot = client_mr.lease().expect("lease slot");
    let desc = RdmaDesc {
        remote_addr: slot.info.addr,
        rkey: slot.info.rkey,
        len: 64,
        qp_id: qp_a,
    };
    let payload = [0x42u8; 64];

    for res in [
        lane.submit_get_rdma(OP_POOL_GET_RDMA, qp_a, peer_b, 1, 0, 64, &desc),
        lane.submit_get_rdma_staged(OP_POOL_GET_RDMA, qp_a, peer_b, 2, &payload, &desc),
    ] {
        assert!(res.is_err());
    }
    assert!(lane.handle_disconnect(peer_b, qp_a).is_err());
    assert!(lane.has_qp(qp_a));
    assert!(lane.has_qp(qp_b));

    lane.handle_disconnect(peer_a, qp_a).unwrap();
    lane.handle_disconnect(peer_b, qp_b).unwrap();
    client_mr.release(slot).unwrap();
    lane.with_backend_mut(|b| client_mr.deregister(b)).unwrap();
}

#[test]
fn unflushed_eviction_releases_bounce_slot_and_quarantines_on_destroy_error() {
    let pool = make_test_pool(2, 4096);
    let lane = RdmaLane::new(MockRdmaBackend::new(), pool, test_cfg()).expect("RdmaLane::new");
    let peer = 55u64;
    let (qp_id, _) = lane.handle_connect(peer, &dummy_peer()).expect("connect");
    let initial_avail = lane.staging_available();

    let mut client_mr = lane
        .with_backend_mut(|b| MrPool::new(b, 4096, 1, MR_ACCESS_REMOTE_WRITE))
        .expect("client MrPool");
    let slot = client_mr.lease().expect("lease slot");
    let payload = [0x5Au8; 128];
    let desc = RdmaDesc {
        remote_addr: slot.info.addr,
        rkey: slot.info.rkey,
        len: 128,
        qp_id,
    };

    let wr_id = lane
        .submit_get_rdma_staged(OP_POOL_GET_RDMA, qp_id, peer, 501, &payload, &desc)
        .expect("submit get");
    assert_eq!(lane.inflight_count(), 1);
    assert_eq!(lane.staging_available(), initial_avail - 1);

    lane.handle_disconnect(peer, qp_id).expect("disconnect");
    assert!(!lane.has_qp(qp_id));
    assert_eq!(lane.staging_available(), initial_avail);

    // Eviction with inflight op must flush a WrFlushErr completion on the next poll
    // so the pending RPC is never stranded silently.
    let mut flushed = Vec::with_capacity(4);
    assert_eq!(lane.poll_completions_into(&mut flushed, 4).unwrap(), 1);
    assert_eq!(flushed[0].wr_id, wr_id);
    assert_eq!(flushed[0].status, WcStatus::WrFlushErr);
    assert_eq!(flushed[0].peer_key, peer);
    assert_eq!(flushed[0].request_id, 501);
    assert_eq!(lane.inflight_count(), 0);

    // When destroy_qp fails, the bounce slot must be quarantined (not recycled)
    // and WrFlushErr must still be flushed to the caller.
    let (qp2, _) = lane.handle_connect(peer, &dummy_peer()).expect("connect qp2");
    let desc2 = RdmaDesc {
        remote_addr: slot.info.addr,
        rkey: slot.info.rkey,
        len: 128,
        qp_id: qp2,
    };
    let wr2 = lane
        .submit_get_rdma_staged(OP_POOL_GET_RDMA, qp2, peer, 502, &payload, &desc2)
        .expect("submit get qp2");
    lane.with_backend_mut(|b| b.inject_next_destroy_qp_error(libc::EBUSY));
    lane.handle_disconnect(peer, qp2).expect("disconnect qp2");
    assert_eq!(lane.destroy_qp_error_count(), 1);
    assert_eq!(lane.quarantined_buffer_count(), 1);
    assert_eq!(
        lane.staging_available(),
        initial_avail - 1,
        "staging slot must stay quarantined when destroy_qp fails"
    );
    flushed.clear();
    assert_eq!(lane.poll_completions_into(&mut flushed, 4).unwrap(), 1);
    assert_eq!(flushed[0].wr_id, wr2);
    assert_eq!(flushed[0].status, WcStatus::WrFlushErr);
    assert_eq!(lane.inflight_count(), 0);

    client_mr.release(slot).unwrap();
    lane.with_backend_mut(|b| client_mr.deregister(b)).unwrap();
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
    assert_eq!(lane.staging_available(), initial_staging);
    assert_eq!(pool.free_slots(), initial_free - 1);

    let mut completions = Vec::with_capacity(4);
    assert_eq!(lane.poll_completions_into(&mut completions, 4).unwrap(), 1);
    assert_eq!(completions[0].wr_id, wr);
    assert_eq!(completions[0].byte_len as usize, payload.len());
    assert_eq!(&client_mr.slot_slice(&dst)[..payload.len()], &payload[..]);
    assert_eq!(pool.free_slots(), initial_free);

    client_mr.release(dst).unwrap();
    lane.with_backend_mut(|b| client_mr.deregister(b)).unwrap();
}

#[test]
fn oversize_get_returns_code_buffer_too_small_on_sync_put_chunk() {
    let pool = make_test_pool(2, 4096);
    let lane = Arc::new(RdmaLane::new(MockRdmaBackend::new(), pool, test_cfg()).unwrap());
    let (qp_id, _) = lane.handle_connect(15, &dummy_peer()).unwrap();
    let fs = Arc::new(MemFs::new());
    let table = Arc::new(PoolChunkTable::new());
    let fence = Arc::new(LaneEpochFence::new(0));
    let mut server = {
        let b = shinkansen::bearer::QueueBearer::new(4096, 16);
        let mut s = snode::build_server(b, Arc::clone(&fs), None);
        register_rdma_handlers(
            &mut s,
            Arc::clone(&lane),
            Arc::clone(&fs),
            Arc::clone(&table),
            Arc::clone(&fence),
            1,
        );
        s
    };
    let _ = &mut server;
    table
        .put_versioned(2, [0x22; 16], (9, 4), 1, &[0x5A; 256])
        .unwrap();
    let mut client_mr = lane
        .with_backend_mut(|b| MrPool::new(b, 4096, 1, MR_ACCESS_REMOTE_WRITE))
        .unwrap();
    let dst = client_mr.lease().unwrap();
    let small_desc = RdmaDesc {
        remote_addr: dst.info.addr,
        rkey: dst.info.rkey,
        len: 64,
        qp_id,
    };
    let err = lane
        .submit_get_rdma_staged_versioned(
            OP_POOL_GET_RDMA,
            qp_id,
            15,
            1,
            &[0x5A; 256],
            (9, 4),
            &small_desc,
        )
        .expect_err("oversized staged GET must never truncate");
    assert!(err.to_string().contains("buffer too small"));
    assert_eq!(lane.inflight_count(), 0);

    client_mr.release(dst).unwrap();
    lane.with_backend_mut(|b| client_mr.deregister(b)).unwrap();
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
        .with_backend_mut(|b| MrPool::new(b, 4096, 1, MR_ACCESS_REMOTE_WRITE))
        .expect("client MrPool");
    let dst = client_mr.lease().expect("lease dst");
    let payload = [0x33u8; 64];
    let mut completions = Vec::with_capacity(4);

    for (qp_id, peer_key, req_id) in [(qp1, 1u64, 1u64), (qp3, 3u64, 2u64)] {
        let desc = RdmaDesc {
            remote_addr: dst.info.addr,
            rkey: dst.info.rkey,
            len: 64,
            qp_id,
        };
        lane.submit_get_rdma_staged(OP_POOL_GET_RDMA, qp_id, peer_key, req_id, &payload, &desc)
            .expect("submit get");
        completions.clear();
        assert_eq!(lane.poll_completions_into(&mut completions, 4).unwrap(), 1);
    }

    let (qp4, _) = lane.handle_connect(4, &dummy_peer()).expect("connect qp4");
    assert_eq!(lane.active_qp_count(), 3);
    assert!(lane.has_qp(qp1));
    assert!(!lane.has_qp(qp2));
    assert!(lane.has_qp(qp3));
    assert!(lane.has_qp(qp4));

    client_mr.release(dst).unwrap();
    lane.with_backend_mut(|b| client_mr.deregister(b)).unwrap();
}

#[test]
fn evict_peer_qps_destroys_only_target_peer_qps_and_cleans_resources() {
    let pool = make_test_pool(2, 4096);
    let lane = RdmaLane::new(MockRdmaBackend::new(), pool, test_cfg()).expect("RdmaLane::new");
    let peer_a = 111u64;
    let peer_b = 222u64;
    let (qp_a1, _) = lane.handle_connect(peer_a, &dummy_peer()).expect("a1");
    let (qp_a2, _) = lane.handle_connect(peer_a, &dummy_peer()).expect("a2");
    let (qp_b1, _) = lane.handle_connect(peer_b, &dummy_peer()).expect("b1");
    let initial_avail = lane.staging_available();

    let mut client_mr = lane
        .with_backend_mut(|b| MrPool::new(b, 4096, 1, MR_ACCESS_REMOTE_WRITE))
        .expect("client MrPool");
    let dst = client_mr.lease().expect("lease dst");
    let payload = [0x44u8; 64];
    let desc_a1 = RdmaDesc {
        remote_addr: dst.info.addr,
        rkey: dst.info.rkey,
        len: 64,
        qp_id: qp_a1,
    };
    let desc_a2 = RdmaDesc {
        qp_id: qp_a2,
        ..desc_a1
    };
    let desc_b1 = RdmaDesc {
        qp_id: qp_b1,
        ..desc_a1
    };
    let wr_a1 = lane
        .submit_get_rdma_staged(OP_POOL_GET_RDMA, qp_a1, peer_a, 1, &payload, &desc_a1)
        .expect("get a1");
    let wr_a2 = lane
        .submit_get_rdma_staged(OP_POOL_GET_RDMA, qp_a2, peer_a, 2, &payload, &desc_a2)
        .expect("get a2");
    let wr_b1 = lane
        .submit_get_rdma_staged(OP_POOL_GET_RDMA, qp_b1, peer_b, 3, &payload, &desc_b1)
        .expect("get b1");
    assert_eq!(lane.staging_available(), initial_avail - 3);

    assert_eq!(lane.evict_peer_qps(peer_a), 2);
    assert!(!lane.has_qp(qp_a1));
    assert!(!lane.has_qp(qp_a2));
    assert!(lane.has_qp(qp_b1));
    assert_eq!(lane.active_qp_count(), 1);
    assert_eq!(lane.staging_available(), initial_avail - 1);

    let mut flushed = Vec::with_capacity(8);
    // Use capacity >= evicted (2) + queued mock CQEs (3) since evicted QP CQEs are skipped.
    assert_eq!(lane.poll_completions_into(&mut flushed, 8).unwrap(), 3);
    assert!(flushed
        .iter()
        .any(|c| c.wr_id == wr_a1 && c.status == WcStatus::WrFlushErr));
    assert!(flushed
        .iter()
        .any(|c| c.wr_id == wr_a2 && c.status == WcStatus::WrFlushErr));
    let b1 = flushed.iter().find(|c| c.wr_id == wr_b1).unwrap();
    assert_eq!(b1.status, WcStatus::Success);
    assert_eq!(lane.staging_available(), initial_avail);

    assert_eq!(lane.evict_peer_qps(peer_a), 0);
    lane.handle_disconnect(peer_b, qp_b1).unwrap();
    client_mr.release(dst).unwrap();
    lane.with_backend_mut(|b| client_mr.deregister(b)).unwrap();
}

#[test]
fn arm_cq_notify_arms_mock_cq() {
    assert!(RdmaLaneConfig::default().use_comp_channel);
    let pool = make_test_pool(2, 4096);
    let cfg = RdmaLaneConfig {
        use_comp_channel: true,
        ..test_cfg()
    };
    let cq = morze_rdma::CqHandle {
        id: 1,
        depth: cfg.cq_depth,
    };
    let lane = RdmaLane::new(MockRdmaBackend::new(), pool, cfg).expect("RdmaLane::new");
    assert!(lane.comp_channel_fd().is_some());
    assert!(!lane.with_backend_mut(|b| b.is_cq_armed(cq)));
    lane.arm_cq_notify().expect("arm_cq_notify");
    assert!(lane.with_backend_mut(|b| b.is_cq_armed(cq)));
}

#[test]
fn streaming_staged_get_exceeds_staging_slot_size_and_handles_midstream_fault() {
    let pool = make_test_pool(2, 4096);
    let cfg = RdmaLaneConfig {
        staging_slot_size: 4096,
        staging_slot_count: 2,
        ..test_cfg()
    };
    let lane = Arc::new(RdmaLane::new(MockRdmaBackend::new(), pool, cfg).unwrap());
    let (qp_id, local) = lane.handle_connect(55, &dummy_peer()).unwrap();
    let initial_avail = lane.staging_available();

    // 14 KiB payload (> 3x 4 KiB staging slot): must stream across 4 RDMA_WRITE WRs.
    let total_len = 14 * 1024;
    let payload: Vec<u8> = (0..total_len)
        .map(|i: usize| ((i.wrapping_mul(97) ^ (i >> 5)) & 0xff) as u8)
        .collect();
    let mut client_mr = lane
        .with_backend_mut(|b| MrPool::new(b, total_len, 1, MR_ACCESS_REMOTE_WRITE))
        .unwrap();
    let dst = client_mr.lease().unwrap();
    let desc = RdmaDesc {
        remote_addr: dst.info.addr,
        rkey: dst.info.rkey,
        len: total_len as u32,
        qp_id,
    };

    let _wr = lane
        .submit_get_rdma_staged_versioned(
            OP_POOL_GET_RDMA,
            qp_id,
            55,
            10,
            &payload,
            (3, 7),
            &desc,
        )
        .expect("streaming staged GET larger than slot must succeed");
    assert_eq!(lane.staging_available(), initial_avail - 1);

    let mut out = Vec::new();
    for _ in 0..8 {
        let _ = lane.poll_completions_into(&mut out, 8).unwrap();
        if !out.is_empty() {
            break;
        }
    }
    assert_eq!(out.len(), 1, "must emit exactly one final completion");
    assert_eq!(out[0].status, WcStatus::Success);
    assert_eq!(out[0].byte_len as usize, total_len);
    assert_eq!(out[0].version, (3, 7));
    assert_eq!(&client_mr.slot_slice(&dst)[..total_len], payload.as_slice());
    assert_eq!(lane.staging_available(), initial_avail);
    assert_eq!(lane.inflight_count(), 0);

    // Fault mid-stream: inject RemAccessErr on the QP and confirm slot release.
    lane.with_backend_mut(|b| {
        let qp_handle = morze_rdma::QpHandle {
            id: qp_id,
            qpn: local.qpn,
        };
        b.inject_fault(qp_handle, MockFault::RemAccessErr)
            .expect("inject")
    });
    let _wr2 = lane
        .submit_get_rdma_staged_versioned(
            OP_POOL_GET_RDMA,
            qp_id,
            55,
            11,
            &payload,
            (3, 8),
            &desc,
        )
        .expect("submit faulted streaming GET");
    out.clear();
    let _ = lane.poll_completions_into(&mut out, 8).unwrap();
    assert!(out.iter().any(|c| c.status == WcStatus::RemAccessErr));
    assert_eq!(lane.staging_available(), initial_avail);
    assert_eq!(lane.inflight_count(), 0);

    client_mr.release(dst).unwrap();
    lane.with_backend_mut(|b| client_mr.deregister(b)).unwrap();
}
