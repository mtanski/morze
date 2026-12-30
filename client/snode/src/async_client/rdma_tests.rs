use std::collections::BTreeMap;

use bytes::Bytes;
use cnode::map::{
    ClusterMap, DeviceRecord, DeviceState, DriveCaps, FailureDomain, NodeRecord, NodeState, Pool,
    PoolPolicy, ProtectionSpec,
};
use morze_rdma::wire::{RdmaEndpointInfo, RdmaTransport};
use shinkansen::rpc::dispatch::Reply;

use crate::async_client::{AsyncSnodeClient, AsyncSnodeCompletion, AsyncSnodeOutcome};
use crate::fiber_client::{
    snode_get_into_mr, snode_get_range_into_mr, FiberSnodeHandle, SnodeFiberOp, SnodeFiberReactor,
};
use crate::rdma::{
    RdmaClientConfig, RdmaClientState, RemoteMrSlice, CODE_BUFFER_TOO_SMALL, CODE_RDMA_FAILED,
    RDMA_CONNECT_REPLY_LEN, RDMA_GET_REPLY_LEN,
};
use crate::{SessionKey, SnodeClientError};

fn test_map(replicas: usize) -> ClusterMap {
    let mut map = ClusterMap::new(5);
    for i in 1..=replicas {
        let port = 9100 + i as u16;
        let mut node = NodeRecord {
            node_id: i as u64,
            addr: "127.0.0.1".to_string(),
            failure_domain: FailureDomain(vec![]),
            devices: BTreeMap::new(),
            state: NodeState::Up,
            lease_until_ms: u64::MAX,
            down_since_ms: None,
        };
        node.devices.insert(
            i as u64,
            DeviceRecord {
                device_id: i as u64,
                udp_port: port,
                caps: DriveCaps {
                    device_class: diskio::DeviceClass::Nvme,
                    alloc_unit_bytes: 1024 * 1024,
                    lanes: 1,
                },
                shard_count: 1,
                capacity_bytes: 1024 * 1024 * 1024,
                used_bytes: 0,
                state: DeviceState::In,
                rdma: Some(cnode::map::RdmaCaps {
                    transport: cnode::map::RdmaTransport::RoceV2,
                    gid: [0u8; 16],
                    lid: 0,
                    mtu: 4096,
                    max_mr_bytes: 1024 * 1024 * 1024,
                    device_name: "mock0".to_string(),
                }),
            },
        );
        map.nodes.insert(i as u64, node);
    }
    let repl = ProtectionSpec::Replicate {
        n: replicas as u8,
        w: (replicas / 2 + 1) as u8,
    };
    map.pools.insert(
        7,
        Pool {
            pool_id: 7,
            name: "test".to_string(),
            policy: PoolPolicy {
                device_class: None,
                failure_domain_level: "node".to_string(),
                flush_policy: diskio::FlushPolicy::Fsync,
                default_protection: repl,
                allowed_protections: vec![repl],
                max_bytes: None,
                domain_constraints: Vec::new(),
                is_meta: false,
            },
            pg_count: 8,
        },
    );
    map
}

fn dummy_mr(len: usize) -> RemoteMrSlice {
    RemoteMrSlice {
        addr: 0x1000_0000,
        len,
        rkey: 0xDEAD_BEEF,
    }
}

#[test]
fn rdma_accessors_and_ec_ulrc_fallback_errors() {
    let mut client = AsyncSnodeClient::from_map_sansio(test_map(1), 64);
    assert!(client.rdma_config().is_none());
    assert!(client.rdma_state().is_none());
    assert!(client.rdma_state_mut().is_none());

    let repl = ProtectionSpec::Replicate { n: 1, w: 1 };
    assert!(client
        .submit_get_into_mr(7, 1, dummy_mr(4096), &repl)
        .is_err());

    let cfg = RdmaClientConfig::new("nonexistent_rdma_dev_xyz");
    client.enable_rdma(cfg.clone());
    assert_eq!(client.rdma_config(), Some(&cfg));
    assert!(client.rdma_state().is_none());

    let ec = ProtectionSpec::Ec {
        k: 4,
        m: 2,
        stripe_unit: 4096,
    };
    let ulrc = ProtectionSpec::UniformLrc {
        k: 4,
        l: 2,
        g: 1,
        stripe_unit: 4096,
    };
    for prot in [ec, ulrc] {
        assert!(matches!(
            client.submit_get_into_mr(7, 1, dummy_mr(4096), &prot),
            Err(SnodeClientError::RdmaFallbackRequired(_))
        ));
        assert!(matches!(
            client.submit_get_range_into_mr(7, 1, 0, dummy_mr(4096), &prot),
            Err(SnodeClientError::RdmaFallbackRequired(_))
        ));
    }

    client.disconnect_rdma();
}

#[test]
fn rdma_get_range_buffer_too_small_and_failed_qp_eviction() {
    let mut client = AsyncSnodeClient::from_map_sansio(test_map(1), 64);
    let cfg = RdmaClientConfig::new("mock0");
    let mut state = RdmaClientState::new_unopened(cfg.clone());
    let addr: SessionKey = ("127.0.0.1:9101".parse().unwrap(), 0);
    let ep = RdmaEndpointInfo {
        qpn: 77,
        psn: 0,
        gid: [0u8; 16],
        lid: 0,
        mtu: 4096,
        gid_index: 0,
        transport: RdmaTransport::RoceV2,
    };
    state.insert_qp(addr, 19, ep);
    client.rdma_config = Some(cfg);
    client.rdma_state = Some(state);

    let prot = ProtectionSpec::Replicate { n: 1, w: 1 };
    let get_id = client
        .submit_get_into_mr_at(7, 12, dummy_mr(2048), &prot, 100)
        .unwrap();
    let get_range_id = client
        .submit_get_range_into_mr_at(7, 13, 64, dummy_mr(1024), &prot, 100)
        .unwrap();

    let mut out = Vec::new();
    let mut get_reply = [0u8; RDMA_GET_REPLY_LEN];
    get_reply[0..8].copy_from_slice(&5u64.to_le_bytes());
    get_reply[8..12].copy_from_slice(&1u32.to_le_bytes());
    get_reply[12..20].copy_from_slice(&1500u64.to_le_bytes());
    client.complete_slot(
        addr,
        get_id,
        0,
        Reply::Ok {
            body: Bytes::copy_from_slice(&get_reply),
        },
        101,
        &mut out,
    );
    assert!(matches!(
        out.pop(),
        Some(AsyncSnodeCompletion {
            op_id,
            outcome: AsyncSnodeOutcome::GetMrOk { bytes: 1500 }
        }) if op_id == get_id
    ));

    // CODE_BUFFER_TOO_SMALL must surface immediately without evicting the QP.
    client.complete_slot(
        addr,
        get_range_id,
        0,
        Reply::Err {
            code: CODE_BUFFER_TOO_SMALL,
            message: "too small".to_string(),
        },
        101,
        &mut out,
    );
    assert!(matches!(
        out.pop(),
        Some(AsyncSnodeCompletion {
            op_id,
            outcome: AsyncSnodeOutcome::Error(SnodeClientError::Rpc { code, .. })
        }) if op_id == get_range_id && code == CODE_BUFFER_TOO_SMALL
    ));
    assert_eq!(client.rdma_state().unwrap().get_qp(&addr), Some((19, ep)));

    // CODE_RDMA_FAILED must evict the poisoned QP.
    let get2 = client
        .submit_get_into_mr_at(7, 14, dummy_mr(64), &prot, 102)
        .unwrap();
    client.complete_slot(
        addr,
        get2,
        0,
        Reply::Err {
            code: CODE_RDMA_FAILED,
            message: "wc err".to_string(),
        },
        103,
        &mut out,
    );
    assert_eq!(client.rdma_state().unwrap().get_qp(&addr), None);
    assert!(client.rdma_ops.is_empty());

    assert_eq!(RDMA_CONNECT_REPLY_LEN, 36);
    client.disconnect_rdma();
}

#[test]
fn rdma_get_mr_rejects_oversized_reply_and_disconnect_evicts_qps() {
    let mut client = AsyncSnodeClient::from_map_sansio(test_map(1), 64);
    let cfg = RdmaClientConfig::new("mock0");
    let mut state = RdmaClientState::new_unopened(cfg.clone());
    let addr: SessionKey = ("127.0.0.1:9101".parse().unwrap(), 0);
    let ep = RdmaEndpointInfo {
        qpn: 12,
        psn: 0,
        gid: [0u8; 16],
        lid: 0,
        mtu: 4096,
        gid_index: 0,
        transport: RdmaTransport::RoceV2,
    };
    state.insert_qp(addr, 3, ep);
    client.rdma_config = Some(cfg);
    client.rdma_state = Some(state);

    let prot = ProtectionSpec::Replicate { n: 1, w: 1 };
    let get_id = client
        .submit_get_into_mr_at(7, 99, dummy_mr(100), &prot, 100)
        .unwrap();
    let mut bad_reply = [0u8; RDMA_GET_REPLY_LEN];
    bad_reply[12..20].copy_from_slice(&101u64.to_le_bytes());
    let mut out = Vec::new();
    client.complete_slot(
        addr,
        get_id,
        0,
        Reply::Ok {
            body: Bytes::copy_from_slice(&bad_reply),
        },
        101,
        &mut out,
    );
    assert!(matches!(
        out.pop(),
        Some(AsyncSnodeCompletion {
            op_id,
            outcome: AsyncSnodeOutcome::Error(SnodeClientError::AllReplicasFailed { .. })
        }) if op_id == get_id
    ));

    client.disconnect_rdma();
    assert_eq!(client.rdma_state().unwrap().qp_count(), 0);
}

#[test]
fn rdma_fiber_helpers_and_handle_methods_round_trip() {
    use reactor::fiber::{GenericFiber, GenericFiberStatus};

    let prot = ProtectionSpec::Replicate { n: 1, w: 1 };
    let mr = dummy_mr(256);

    let mut fiber = GenericFiber::spawn(move |api| {
        let got = snode_get_into_mr(api, 7, 1, mr, prot)?;
        let got_range = snode_get_range_into_mr(api, 7, 1, 16, mr, prot)?;
        let mut h = FiberSnodeHandle::direct(api);
        let got2 = h.get_into_mr(7, 2, mr, prot)?;
        Ok::<_, SnodeClientError>((got, got_range, got2))
    });

    let GenericFiberStatus::Waiting(SnodeFiberOp::GetIntoMr { .. }) = fiber.start() else {
        panic!("expected GetIntoMr");
    };
    let GenericFiberStatus::Waiting(SnodeFiberOp::GetRangeIntoMr { offset: 16, .. }) =
        fiber.resume(AsyncSnodeOutcome::GetMrOk { bytes: 256 })
    else {
        panic!("expected GetRangeIntoMr");
    };
    let GenericFiberStatus::Waiting(SnodeFiberOp::GetIntoMr { chunk_id: 2, .. }) =
        fiber.resume(AsyncSnodeOutcome::GetMrOk { bytes: 128 })
    else {
        panic!("expected second GetIntoMr");
    };
    let GenericFiberStatus::Done(Ok(res)) = fiber.resume(AsyncSnodeOutcome::GetMrOk { bytes: 64 })
    else {
        panic!("expected Done(Ok)");
    };
    assert_eq!(res, (256, 128, 64));

    let mut reactor: SnodeFiberReactor<()> =
        SnodeFiberReactor::new(AsyncSnodeClient::from_map(test_map(1)));
    let cfg = RdmaClientConfig::new("nonexistent_rdma_dev_xyz");
    reactor.enable_rdma(cfg.clone());
    assert_eq!(reactor.client().rdma_config(), Some(&cfg));
}

#[test]
fn rdma_get_with_cached_qp_on_cold_session_sansio() {
    use shinkansen::bearer::QueueBearer;
    use shinkansen::client::Session;
    use shinkansen::rpc::dispatch::{HandlerOutcome, Request, RpcHandler};
    use shinkansen::transport::Budget;

    struct DummyGetHandler;
    impl RpcHandler for DummyGetHandler {
        fn name(&self) -> &'static str {
            "pool_get_rdma"
        }
        fn tag(&self) -> u8 {
            morze_rdma::wire::OP_POOL_GET_RDMA
        }
        fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
            assert_eq!(req.payload.len(), crate::rdma::RDMA_KEY_DESC_PAYLOAD_LEN);
            let qp_id = u32::from_le_bytes(req.payload[36..40].try_into().unwrap());
            assert_eq!(qp_id, 42);
            let mut reply = [0u8; RDMA_GET_REPLY_LEN];
            reply[0..8].copy_from_slice(&5u64.to_le_bytes());
            reply[8..12].copy_from_slice(&2u32.to_le_bytes());
            reply[12..20].copy_from_slice(&512u64.to_le_bytes());
            Reply::ok(reply.to_vec()).into()
        }
    }

    let mut client = AsyncSnodeClient::from_map_sansio(test_map(1), 64).with_timeout_ms(5_000);
    let cfg = RdmaClientConfig::new("mock0");
    let mut state = RdmaClientState::new_unopened(cfg.clone());
    let addr: SessionKey = ("127.0.0.1:9101".parse().unwrap(), 0);
    let ep = RdmaEndpointInfo {
        qpn: 99,
        psn: 0,
        gid: [0u8; 16],
        lid: 0,
        mtu: 4096,
        gid_index: 0,
        transport: RdmaTransport::RoceV2,
    };
    state.insert_qp(addr, 42, ep);
    client.rdma_config = Some(cfg);
    client.rdma_state = Some(state);

    let mut server = Session::server(QueueBearer::new(65_507, 64), Budget::new(64, 65_507));
    server.add_handler(Box::new(DummyGetHandler));
    let client_addr: std::net::SocketAddr = "127.0.0.1:45001".parse().unwrap();

    let prot = ProtectionSpec::Replicate { n: 1, w: 1 };
    let op_id = client
        .submit_get_into_mr_at(7, 55, dummy_mr(4096), &prot, 1_000)
        .unwrap();

    let mut out = Vec::new();
    let mut srv_events = Vec::new();
    for tick in 0..20u64 {
        let now = 1_000 + tick * 5;
        while let Some((_dst, pkt)) = client.pop_tx() {
            assert!(server.bearer_ref_mut().push_rx(client_addr, pkt));
        }
        server.poll_into(now, &mut srv_events);
        srv_events.clear();
        while let Some((_dst, pkt)) = server.bearer_ref_mut().pop_tx() {
            assert!(client.push_rx(addr.0, pkt));
        }
        client.poll_into(now, &mut out);
        if !out.is_empty() {
            break;
        }
    }
    assert!(matches!(
        out.pop(),
        Some(AsyncSnodeCompletion {
            op_id: id,
            outcome: AsyncSnodeOutcome::GetMrOk { bytes: 512 }
        }) if id == op_id
    ));
}

#[test]
fn rdma_skips_connect_when_device_lacks_rdma_caps() {
    let mut map = test_map(1);
    for node in map.nodes.values_mut() {
        for dev in node.devices.values_mut() {
            dev.rdma = None;
        }
    }
    let mut client = AsyncSnodeClient::from_map_sansio(map, 64).with_timeout_ms(5_000);
    let cfg = RdmaClientConfig::new("mock0");
    let state = RdmaClientState::new_unopened(cfg.clone());
    client.rdma_config = Some(cfg);
    client.rdma_state = Some(state);

    let prot = ProtectionSpec::Replicate { n: 1, w: 1 };
    let op_id = client
        .submit_get_into_mr_at(7, 99, dummy_mr(4096), &prot, 1_000)
        .unwrap();
    let mut out = Vec::new();
    client.poll_into(1_000, &mut out);
    assert!(matches!(
        out.pop(),
        Some(AsyncSnodeCompletion {
            op_id: id,
            outcome: AsyncSnodeOutcome::Error(SnodeClientError::AllReplicasFailed { ref last_error, .. })
        }) if id == op_id && last_error.contains("RdmaCaps")
    ));
    assert!(
        client.pop_tx().is_none(),
        "must not emit OP_RDMA_CONNECT to a device without RdmaCaps"
    );
}

#[test]
fn rdma_stat_quorum_probe_succeeds_with_zero_host_mr_pool() {
    let mut client = AsyncSnodeClient::from_map_sansio(test_map(3), 64).with_timeout_ms(5_000);
    let cfg = RdmaClientConfig::new("mock0")
        .manual_only()
        .with_mr_pool(0, 0);
    let mut state = RdmaClientState::new_unopened(cfg.clone());
    assert!(!state.has_mr_pool());
    let ep = RdmaEndpointInfo {
        qpn: 11,
        psn: 0,
        gid: [0u8; 16],
        lid: 0,
        mtu: 4096,
        gid_index: 0,
        transport: RdmaTransport::RoceV2,
    };
    let a1: SessionKey = ("127.0.0.1:9101".parse().unwrap(), 0);
    let a2: SessionKey = ("127.0.0.1:9102".parse().unwrap(), 0);
    let a3: SessionKey = ("127.0.0.1:9103".parse().unwrap(), 0);
    state.insert_qp(a1, 1, ep);
    state.insert_qp(a2, 2, ep);
    state.insert_qp(a3, 3, ep);
    client.rdma_config = Some(cfg);
    client.rdma_state = Some(state);

    // rep:3:2 has r_quorum == 2. Phase 1 uses OP_POOL_STAT (no MrPool needed).
    let prot = ProtectionSpec::Replicate { n: 3, w: 2 };
    let op_id = client
        .submit_get_into_mr_at(7, 77, dummy_mr(4 * 1024 * 1024), &prot, 1_000)
        .expect("rep:3:2 must succeed with mr_pool_slots = 0");
    assert_eq!(client.ops.get(&op_id).unwrap().op_code, crate::OP_POOL_STAT);

    // Reply with two OP_POOL_STAT responses; replica 2 has newer version (9, 2).
    let mut out = Vec::new();
    let mut s1 = [0u8; RDMA_GET_REPLY_LEN];
    s1[0..8].copy_from_slice(&8u64.to_le_bytes());
    s1[8..12].copy_from_slice(&1u32.to_le_bytes());
    s1[12..20].copy_from_slice(&(2 * 1024 * 1024u64).to_le_bytes());
    client.complete_slot(
        a1,
        op_id,
        0,
        Reply::Ok {
            body: Bytes::copy_from_slice(&s1),
        },
        1_001,
        &mut out,
    );
    assert!(out.is_empty());

    let mut s2 = [0u8; RDMA_GET_REPLY_LEN];
    s2[0..8].copy_from_slice(&9u64.to_le_bytes());
    s2[8..12].copy_from_slice(&2u32.to_le_bytes());
    s2[12..20].copy_from_slice(&(2 * 1024 * 1024u64).to_le_bytes());
    client.complete_slot(
        a2,
        op_id,
        1,
        Reply::Ok {
            body: Bytes::copy_from_slice(&s2),
        },
        1_002,
        &mut out,
    );
    assert!(out.is_empty());
    assert_eq!(
        client.ops.get(&op_id).unwrap().op_code,
        morze_rdma::wire::OP_POOL_GET_RDMA
    );

    // Complete Phase 2 single zero-copy RDMA_WRITE fetch (2 MiB directly into dst).
    client.complete_slot(
        a2,
        op_id,
        0,
        Reply::Ok {
            body: Bytes::copy_from_slice(&s2),
        },
        1_003,
        &mut out,
    );
    assert!(matches!(
        out.pop(),
        Some(AsyncSnodeCompletion {
            op_id: id,
            outcome: AsyncSnodeOutcome::GetMrOk { bytes: 2_097_152 }
        }) if id == op_id
    ));
}

fn test_ec_map(k: u8, m: u8) -> ClusterMap {
    let total = k as usize + m as usize;
    let mut map = ClusterMap::new(7);
    for i in 1..=total {
        let port = 9200 + i as u16;
        let mut node = NodeRecord {
            node_id: i as u64,
            addr: "127.0.0.1".to_string(),
            failure_domain: FailureDomain(vec![]),
            devices: BTreeMap::new(),
            state: NodeState::Up,
            lease_until_ms: u64::MAX,
            down_since_ms: None,
        };
        node.devices.insert(
            i as u64,
            DeviceRecord {
                device_id: i as u64,
                udp_port: port,
                caps: DriveCaps {
                    device_class: diskio::DeviceClass::Nvme,
                    alloc_unit_bytes: 1024 * 1024,
                    lanes: 1,
                },
                shard_count: 1,
                capacity_bytes: 1024 * 1024 * 1024,
                used_bytes: 0,
                state: DeviceState::In,
                rdma: Some(cnode::map::RdmaCaps {
                    transport: cnode::map::RdmaTransport::RoceV2,
                    gid: [0u8; 16],
                    lid: 0,
                    mtu: 4096,
                    max_mr_bytes: 1024 * 1024 * 1024,
                    device_name: "mock0".to_string(),
                }),
            },
        );
        map.nodes.insert(i as u64, node);
    }
    let ec = ProtectionSpec::Ec {
        k,
        m,
        stripe_unit: 4096,
    };
    map.pools.insert(
        7,
        Pool {
            pool_id: 7,
            name: "ec".to_string(),
            policy: PoolPolicy {
                device_class: None,
                failure_domain_level: "node".to_string(),
                flush_policy: diskio::FlushPolicy::Fsync,
                default_protection: ec,
                allowed_protections: vec![ec],
                max_bytes: None,
                domain_constraints: Vec::new(),
                is_meta: false,
            },
            pg_count: 8,
        },
    );
    map
}

fn attach_mock_qps(client: &mut AsyncSnodeClient<shinkansen::bearer::QueueBearer>, cfg: RdmaClientConfig) {
    let mut state = RdmaClientState::new_unopened(cfg.clone());
    let ep = RdmaEndpointInfo {
        qpn: 31,
        psn: 0,
        gid: [0u8; 16],
        lid: 0,
        mtu: 4096,
        gid_index: 0,
        transport: RdmaTransport::RoceV2,
    };
    for node in client.map().nodes.values() {
        for dev in node.devices.values() {
            let addr: SessionKey = (format!("{}:{}", node.addr, dev.udp_port).parse().unwrap(), 0);
            state.insert_qp(addr, dev.device_id as u32, ep);
        }
    }
    client.rdma_config = Some(cfg);
    client.rdma_state = Some(state);
}

fn encode_shard_reply(ver_epoch: u64, ver_seq: u32, got: u64, orig_len: u64) -> Bytes {
    let mut buf = [0u8; crate::rdma::RDMA_SHARD_GET_REPLY_LEN];
    buf[0..8].copy_from_slice(&ver_epoch.to_le_bytes());
    buf[8..12].copy_from_slice(&ver_seq.to_le_bytes());
    buf[12..20].copy_from_slice(&got.to_le_bytes());
    buf[20..28].copy_from_slice(&orig_len.to_le_bytes());
    Bytes::copy_from_slice(&buf)
}

#[test]
fn should_use_rdma_guardrails_caps_and_disable_rdma() {
    let map = test_map(2);
    let a1: SessionKey = ("127.0.0.1:9101".parse().unwrap(), 0);
    let mut client = AsyncSnodeClient::from_map_sansio(map.clone(), 32);
    assert!(!client.should_use_rdma(1024 * 1024));

    let auto_cfg = RdmaClientConfig::new("mock0")
        .with_threshold_bytes(64 * 1024)
        .with_max_outstanding_ops(2)
        .with_max_outstanding_bytes(256 * 1024);
    attach_mock_qps(&mut client, auto_cfg.clone());
    assert!(!client.should_use_rdma(32 * 1024));
    assert!(client.should_use_rdma(64 * 1024));
    assert!(client.should_use_rdma_for_target(a1, 64 * 1024));
    assert!(!client.should_use_rdma(512 * 1024));

    // Exhaust ops guardrail.
    assert!(client
        .rdma_state_mut()
        .unwrap()
        .try_acquire_host_budget(2, 64 * 1024));
    assert!(!client.should_use_rdma(64 * 1024));
    client
        .rdma_state_mut()
        .unwrap()
        .release_host_budget(2, 64 * 1024);
    assert!(client.should_use_rdma(64 * 1024));

    // Exhaust bytes guardrail.
    assert!(client
        .rdma_state_mut()
        .unwrap()
        .try_acquire_host_budget(1, 200 * 1024));
    assert!(!client.should_use_rdma(64 * 1024));
    client
        .rdma_state_mut()
        .unwrap()
        .release_host_budget(1, 200 * 1024);

    // Manual mode disables implicit host-RAM RDMA.
    client.rdma_config = Some(auto_cfg.clone().manual_only());
    assert!(!client.should_use_rdma(64 * 1024));
    assert!(matches!(
        client.submit_get_replicated_rdma_vec(
            7,
            1,
            None,
            64 * 1024,
            &ProtectionSpec::Replicate { n: 2, w: 2 }
        ),
        Err(SnodeClientError::RdmaFallbackRequired(_))
    ));

    // Missing DeviceRecord.rdma disables should_use_rdma.
    client.rdma_config = Some(auto_cfg);
    let mut no_rdma_map = map;
    for node in no_rdma_map.nodes.values_mut() {
        for dev in node.devices.values_mut() {
            dev.rdma = None;
        }
    }
    client.update_map(no_rdma_map);
    assert!(!client.should_use_rdma(64 * 1024));
    assert!(!client.should_use_rdma_for_target(a1, 64 * 1024));

    // disable_rdma clears both config and live state.
    client.disable_rdma();
    assert!(client.rdma_config().is_none());
    assert!(client.rdma_state().is_none());
    assert!(!client.should_use_rdma(64 * 1024));
}

#[test]
fn striped_ec_rdma_probe_fetch_partial_and_stale_hint_retry() {
    use morze_ec::{encode_stripe, RsCodec};

    let (k, m) = (3u8, 1u8);
    let ec = ProtectionSpec::Ec {
        k,
        m,
        stripe_unit: 4096,
    };
    let codec = RsCodec::new(k, m).unwrap();
    let payload: Vec<u8> = (0..1024u32).map(|i| (i % 251) as u8).collect();
    let shards = encode_stripe(&codec, &payload).unwrap();
    let hdr_bytes = Bytes::copy_from_slice(&shards[0][..morze_ec::MZEC_HEADER_LEN]);
    let orig_len = payload.len() as u64;

    let mut client = AsyncSnodeClient::from_map_sansio(test_ec_map(k, m), 64);
    attach_mock_qps(&mut client, RdmaClientConfig::new("mock0"));
    let a1: SessionKey = ("127.0.0.1:9201".parse().unwrap(), 0);
    let a2: SessionKey = ("127.0.0.1:9202".parse().unwrap(), 0);
    let a3: SessionKey = ("127.0.0.1:9203".parse().unwrap(), 0);

    // 1. Cold submit_get_into_mr probes MZEC header, caches orig_len, then fetches spans.
    let op_id = client
        .submit_get_into_mr_at(7, 42, dummy_mr(2048), &ec, 1_000)
        .unwrap();
    assert_eq!(client.ops.get(&op_id).unwrap().op_code, crate::OP_POOL_GET_RANGE);
    let mut out = Vec::new();
    client.complete_slot(a1, op_id, 0, Reply::Ok { body: hdr_bytes.clone() }, 1_001, &mut out);
    assert!(out.is_empty());
    assert_eq!(
        client.stripe_orig_len_cache.get(&(7, 42, k, m)),
        Some(&orig_len)
    );
    assert_eq!(
        client.ops.get(&op_id).unwrap().op_code,
        morze_rdma::wire::OP_POOL_GET_SHARD_RDMA
    );
    let spans = crate::rdma::compute_striped_mr_spans(orig_len, k as usize, None, dummy_mr(2048))
        .unwrap();
    assert_eq!(spans.len(), 3);
    for (pos, &(_, _, sub)) in spans.iter().enumerate() {
        let addr = [a1, a2, a3][pos];
        client.complete_slot(
            addr,
            op_id,
            pos,
            Reply::Ok {
                body: encode_shard_reply(9, 1, sub.len as u64, orig_len),
            },
            1_002,
            &mut out,
        );
    }
    assert!(matches!(
        out.pop(),
        Some(AsyncSnodeCompletion {
            op_id: id,
            outcome: AsyncSnodeOutcome::GetMrOk { bytes: 1024 }
        }) if id == op_id
    ));

    // 2. Partial failure on non-detailed submit_get_range_into_mr returns RdmaFallbackRequired.
    let op_partial = client
        .submit_get_range_into_mr_at(7, 42, 0, dummy_mr(1024), &ec, 1_010)
        .unwrap();
    assert_eq!(
        client.ops.get(&op_partial).unwrap().op_code,
        morze_rdma::wire::OP_POOL_GET_SHARD_RDMA,
        "cached orig_len must skip Probe"
    );
    client.complete_slot(
        a1,
        op_partial,
        0,
        Reply::Ok {
            body: encode_shard_reply(9, 1, spans[0].2.len as u64, orig_len),
        },
        1_011,
        &mut out,
    );
    // Version mismatch on span 1 + RPC failure on span 2.
    client.complete_slot(
        a2,
        op_partial,
        1,
        Reply::Ok {
            body: encode_shard_reply(9, 2, spans[1].2.len as u64, orig_len),
        },
        1_011,
        &mut out,
    );
    client.complete_slot(
        a3,
        op_partial,
        2,
        Reply::Err {
            code: CODE_RDMA_FAILED,
            message: "wc".to_string(),
        },
        1_011,
        &mut out,
    );
    assert!(matches!(
        out.pop(),
        Some(AsyncSnodeCompletion {
            op_id: id,
            outcome: AsyncSnodeOutcome::Error(SnodeClientError::RdmaFallbackRequired(_))
        }) if id == op_partial
    ));

    // Re-insert QPs evicted by CODE_RDMA_FAILED on a3, then test detailed Partial outcome.
    attach_mock_qps(&mut client, RdmaClientConfig::new("mock0"));
    let op_det = client
        .submit_striped_get_into_mr_detailed_with_hint_at(
            7,
            42,
            Some(0),
            dummy_mr(1024),
            &ec,
            Some(512), // stale hint triggers Probe retry
            1_020,
        )
        .unwrap();
    assert_eq!(
        client.ops.get(&op_det).unwrap().op_code,
        morze_rdma::wire::OP_POOL_GET_SHARD_RDMA
    );
    let slot_count = client.ops.get(&op_det).unwrap().slots.len();
    for pos in 0..slot_count {
        client.complete_slot(
            a1,
            op_det,
            pos,
            Reply::Ok {
                body: encode_shard_reply(9, 1, 100, orig_len), // mismatch vs stale hint 512
            },
            1_021,
            &mut out,
        );
    }
    assert!(out.is_empty());
    assert_eq!(
        client.ops.get(&op_det).unwrap().op_code,
        crate::OP_POOL_GET_RANGE,
        "stale hint must invalidate cache and retry Probe"
    );
    assert!(client.stripe_orig_len_cache.get(&(7, 42, k, m)).is_none());
    client.complete_slot(a1, op_det, 0, Reply::Ok { body: hdr_bytes }, 1_022, &mut out);
    client.complete_slot(
        a1,
        op_det,
        0,
        Reply::Ok {
            body: encode_shard_reply(9, 1, spans[0].2.len as u64, orig_len),
        },
        1_023,
        &mut out,
    );
    client.complete_slot(
        a2,
        op_det,
        1,
        Reply::Err {
            code: crate::rdma::CODE_SHARD_MISMATCH,
            message: "mismatch".to_string(),
        },
        1_023,
        &mut out,
    );
    client.complete_slot(
        a3,
        op_det,
        2,
        Reply::Ok {
            body: encode_shard_reply(9, 1, spans[2].2.len as u64, orig_len),
        },
        1_023,
        &mut out,
    );
    assert!(matches!(
        out.pop(),
        Some(AsyncSnodeCompletion {
            op_id: id,
            outcome: AsyncSnodeOutcome::GetMrOk { bytes: 0 }
        }) if id == op_det
    ));
    match client.take_striped_rdma_outcome(op_det) {
        Some(crate::rdma::StripedRdmaOutcome::Partial {
            orig_len: got_orig,
            healthy_mask,
            ..
        }) => {
            assert_eq!(got_orig, orig_len);
            assert_eq!(healthy_mask, vec![true, false, true]);
        }
        other => panic!("expected Partial, got {other:?}"),
    }

    // 3. CODE_STALE_EPOCH during Probe must surface as Rpc(CODE_STALE_EPOCH), not fallback.
    let op_stale = client
        .submit_get_into_mr_at(7, 99, dummy_mr(1024), &ec, 1_030)
        .unwrap();
    let probe_slots = client.ops.get(&op_stale).unwrap().slots.len();
    for pos in 0..probe_slots {
        client.complete_slot(
            a1,
            op_stale,
            pos,
            Reply::Err {
                code: crate::CODE_STALE_EPOCH,
                message: "stale".to_string(),
            },
            1_031,
            &mut out,
        );
    }
    assert!(matches!(
        out.pop(),
        Some(AsyncSnodeCompletion {
            op_id: id,
            outcome: AsyncSnodeOutcome::Error(SnodeClientError::Rpc {
                code: crate::CODE_STALE_EPOCH,
                ..
            })
        }) if id == op_stale
    ));
}

#[test]
fn direct_raw_op_and_peer_session_helpers_work_sansio() {
    let mut client = AsyncSnodeClient::from_map_sansio(test_map(1), 64);
    let addr: SessionKey = ("127.0.0.1:9101".parse().unwrap(), 0);
    assert!(client.peer_session_mut(addr).is_ok());
    assert_eq!(client.peer_session_count(), 1);
    client.remove_peer_session(&addr);
    assert_eq!(client.peer_session_count(), 0);

    let op_id = client
        .submit_direct_op_at(addr, crate::OP_POOL_GET, 5, vec![1, 2, 3], 1_000)
        .unwrap();
    let mut out = Vec::new();
    client.complete_slot(
        addr,
        op_id,
        0,
        Reply::Ok {
            body: Bytes::from_static(b"raw-shard-bytes"),
        },
        1_001,
        &mut out,
    );
    assert!(matches!(
        out.pop(),
        Some(AsyncSnodeCompletion {
            op_id: id,
            outcome: AsyncSnodeOutcome::GetOk { data }
        }) if id == op_id && data == b"raw-shard-bytes"
    ));

    let op_err = client
        .submit_direct_op_at(addr, crate::OP_POOL_GET, 5, vec![1, 2, 3], 1_002)
        .unwrap();
    client.complete_slot(
        addr,
        op_err,
        0,
        Reply::Err {
            code: crate::CODE_STALE_EPOCH,
            message: "stale".to_string(),
        },
        1_003,
        &mut out,
    );
    assert!(matches!(
        out.pop(),
        Some(AsyncSnodeCompletion {
            op_id: id,
            outcome: AsyncSnodeOutcome::Error(SnodeClientError::Rpc {
                code: crate::CODE_STALE_EPOCH,
                ..
            })
        }) if id == op_err
    ));
}

#[test]
fn rdma_r_quorum_one_preserves_reply_version() {
    let mut client = AsyncSnodeClient::from_map_sansio(test_map(2), 64);
    attach_mock_qps(&mut client, RdmaClientConfig::new("mock0"));
    let a1: SessionKey = ("127.0.0.1:9101".parse().unwrap(), 0);
    let prot = ProtectionSpec::Replicate { n: 2, w: 2 };
    let dst = dummy_mr(4096);
    let op_id = client
        .submit_replicated_get_mr_inner(7, 42, None, dst, &prot, 1_000, None, true)
        .unwrap();

    // Reply carries a specific (ver_epoch, ver_seq, len).
    let mut body = vec![0u8; 20];
    body[0..8].copy_from_slice(&0x1234_5678_9abc_def0u64.to_le_bytes());
    body[8..12].copy_from_slice(&77u32.to_le_bytes());
    body[12..20].copy_from_slice(&128u64.to_le_bytes());

    let mut out = Vec::new();
    client.apply_rdma_get_reply(a1, op_id, 0, Bytes::from(body), 1_001, &mut out);
    assert!(matches!(
        out.pop(),
        Some(AsyncSnodeCompletion {
            op_id: id,
            outcome: AsyncSnodeOutcome::GetMrOk { bytes: 128 }
        }) if id == op_id
    ));
    assert_eq!(
        client.rdma_vec_versions.remove(&op_id),
        Some((0x1234_5678_9abc_def0u64, 77u32))
    );
}

#[test]
fn concurrent_async_clients_mint_distinct_write_epochs() {
    let map = test_map(2);
    let c1 = AsyncSnodeClient::from_map_sansio(map.clone(), 64);
    let c2 = AsyncSnodeClient::from_map_sansio(map, 64);
    assert_ne!(c1.write_epoch, 0);
    assert_ne!(c2.write_epoch, 0);
    assert_ne!(c1.write_epoch, c2.write_epoch);
}
