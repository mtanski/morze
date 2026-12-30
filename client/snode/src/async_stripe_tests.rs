//! Deterministic sans-IO (`QueueBearer`) unit tests for EC and Uniform LRC
//! state machines in [`AsyncSnodeClient`].

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use cnode::map::{
    ChunkId, ClusterMap, DeviceRecord, DeviceState, DriveCaps, FailureDomain, NodeRecord,
    NodeState, Pool, PoolPolicy, ProtectionSpec,
};
use diskio::{DeviceClass, FlushPolicy};
use morze_ec::{EcCodec, UniformCauchyLrcCodec};
use shinkansen::bearer::QueueBearer;
use shinkansen::client::Session;
use shinkansen::rpc::dispatch::{
    HandlerOutcome, Reply, Request, RpcHandler, CODE_NOT_FOUND, CODE_OVERLOADED,
};
use shinkansen::transport::Budget;

use crate::async_client::{AsyncSnodeClient, AsyncSnodeCompletion, AsyncSnodeOutcome};
use crate::{
    SnodeClientError, CODE_STALE_EPOCH, OP_POOL_DELETE, OP_POOL_GET, OP_POOL_GET_RANGE,
    OP_POOL_PUT,
};

struct ShardNodeState {
    store: HashMap<(u32, ChunkId), Vec<u8>>,
    down: bool,
    stale_epoch: bool,
    overload_put_once: bool,
    put_calls: usize,
    get_calls: usize,
    range_calls: usize,
    del_calls: usize,
}

impl Default for ShardNodeState {
    fn default() -> Self {
        Self {
            store: HashMap::new(),
            down: false,
            stale_epoch: false,
            overload_put_once: false,
            put_calls: 0,
            get_calls: 0,
            range_calls: 0,
            del_calls: 0,
        }
    }
}

type SharedNode = Arc<Mutex<ShardNodeState>>;

struct MockPut(SharedNode);
impl RpcHandler for MockPut {
    fn name(&self) -> &'static str {
        "mock_put"
    }
    fn tag(&self) -> u8 {
        OP_POOL_PUT
    }
    fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
        let mut st = self.0.lock().unwrap();
        st.put_calls += 1;
        if st.stale_epoch {
            return Reply::err(CODE_STALE_EPOCH, "stale").into();
        }
        if st.down {
            return Reply::err(0x00FF, "down").into();
        }
        if st.overload_put_once {
            st.overload_put_once = false;
            return Reply::err(CODE_OVERLOADED, "busy").into();
        }
        let pool = u32::from_le_bytes(req.payload[0..4].try_into().unwrap());
        let cid = ChunkId::from_le_bytes(req.payload[4..20].try_into().unwrap());
        st.store.insert((pool, cid), req.payload[21..].to_vec());
        Reply::ok(Vec::new()).into()
    }
}

struct MockGet(SharedNode);
impl RpcHandler for MockGet {
    fn name(&self) -> &'static str {
        "mock_get"
    }
    fn tag(&self) -> u8 {
        OP_POOL_GET
    }
    fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
        let mut st = self.0.lock().unwrap();
        st.get_calls += 1;
        if st.stale_epoch {
            return Reply::err(CODE_STALE_EPOCH, "stale").into();
        }
        if st.down {
            return Reply::err(0x00FF, "down").into();
        }
        let pool = u32::from_le_bytes(req.payload[0..4].try_into().unwrap());
        let cid = ChunkId::from_le_bytes(req.payload[4..20].try_into().unwrap());
        match st.store.get(&(pool, cid)) {
            Some(v) => Reply::ok(v.clone()).into(),
            None => Reply::err(CODE_NOT_FOUND, "missing").into(),
        }
    }
}

struct MockGetRange(SharedNode);
impl RpcHandler for MockGetRange {
    fn name(&self) -> &'static str {
        "mock_get_range"
    }
    fn tag(&self) -> u8 {
        OP_POOL_GET_RANGE
    }
    fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
        let mut st = self.0.lock().unwrap();
        st.range_calls += 1;
        if st.stale_epoch {
            return Reply::err(CODE_STALE_EPOCH, "stale").into();
        }
        if st.down {
            return Reply::err(0x00FF, "down").into();
        }
        let pool = u32::from_le_bytes(req.payload[0..4].try_into().unwrap());
        let cid = ChunkId::from_le_bytes(req.payload[4..20].try_into().unwrap());
        let off = u64::from_le_bytes(req.payload[20..28].try_into().unwrap()) as usize;
        let len = u32::from_le_bytes(req.payload[28..32].try_into().unwrap()) as usize;
        match st.store.get(&(pool, cid)) {
            Some(v) => {
                let s = off.min(v.len());
                let e = s.saturating_add(len).min(v.len());
                Reply::ok(v[s..e].to_vec()).into()
            }
            None => Reply::err(CODE_NOT_FOUND, "missing").into(),
        }
    }
}

struct MockDel(SharedNode);
impl RpcHandler for MockDel {
    fn name(&self) -> &'static str {
        "mock_del"
    }
    fn tag(&self) -> u8 {
        OP_POOL_DELETE
    }
    fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
        let mut st = self.0.lock().unwrap();
        st.del_calls += 1;
        if st.stale_epoch {
            return Reply::err(CODE_STALE_EPOCH, "stale").into();
        }
        if st.down {
            return Reply::err(0x00FF, "down").into();
        }
        let pool = u32::from_le_bytes(req.payload[0..4].try_into().unwrap());
        let cid = ChunkId::from_le_bytes(req.payload[4..20].try_into().unwrap());
        if st.store.remove(&(pool, cid)).is_some() {
            Reply::ok(Vec::new()).into()
        } else {
            Reply::err(CODE_NOT_FOUND, "missing").into()
        }
    }
}

struct SansioCluster {
    client: AsyncSnodeClient<QueueBearer>,
    client_addr: SocketAddr,
    servers: HashMap<SocketAddr, (Session<QueueBearer>, SharedNode)>,
    addrs_by_node: Vec<SocketAddr>,
    now: u64,
}

impl SansioCluster {
    fn new(base_port: u16, node_count: usize, prot: ProtectionSpec) -> Self {
        let mut map = ClusterMap::new(0x57A1_0000_0001);
        map.map_epoch = 7;
        map.pools.insert(
            1,
            Pool {
                pool_id: 1,
                name: "stripe".to_string(),
                pg_count: 16,
                policy: PoolPolicy {
                    device_class: None,
                    failure_domain_level: "rack".to_string(),
                    flush_policy: FlushPolicy::Fsync,
                    default_protection: prot,
                    allowed_protections: vec![prot],
                    max_bytes: None,
                    domain_constraints: Vec::new(),
                    is_meta: false,
                },
            },
        );

        let mut servers = HashMap::new();
        let mut addrs_by_node = Vec::new();
        for i in 0..node_count {
            let port = base_port + i as u16;
            let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
            let node_id = (i + 1) as u64;
            let mut devices = std::collections::BTreeMap::new();
            devices.insert(
                1,
                DeviceRecord {
                    device_id: 1,
                    udp_port: port,
                    caps: DriveCaps {
                        device_class: DeviceClass::Nvme,
                        alloc_unit_bytes: 64 * 1024,
                        lanes: 1,
                    },
                    shard_count: 1,
                    capacity_bytes: 16 * 1024 * 1024,
                    used_bytes: 0,
                    state: DeviceState::In,
                    rdma: None,
                },
            );
            map.nodes.insert(
                node_id,
                NodeRecord {
                    node_id,
                    addr: "127.0.0.1".to_string(),
                    failure_domain: FailureDomain(vec![("rack".to_string(), format!("r{node_id}"))]),
                    devices,
                    state: NodeState::Up,
                    lease_until_ms: u64::MAX,
                    down_since_ms: None,
                },
            );

            let shared = Arc::new(Mutex::new(ShardNodeState::default()));
            let mut sess = Session::server(QueueBearer::new(65_507, 128), Budget::new(64, 65_507));
            sess.add_handler(Box::new(MockPut(Arc::clone(&shared))));
            sess.add_handler(Box::new(MockGet(Arc::clone(&shared))));
            sess.add_handler(Box::new(MockGetRange(Arc::clone(&shared))));
            sess.add_handler(Box::new(MockDel(Arc::clone(&shared))));
            servers.insert(addr, (sess, shared));
            addrs_by_node.push(addr);
        }

        let client = AsyncSnodeClient::from_map_sansio(map, 256).with_timeout_ms(500);
        Self {
            client,
            client_addr: "127.0.0.1:29999".parse().unwrap(),
            servers,
            addrs_by_node,
            now: 1_000,
        }
    }

    fn target_addrs(&self, chunk_id: ChunkId, prot: &ProtectionSpec) -> Vec<SocketAddr> {
        cnode::placement::place_chunk(self.client.map(), 1, chunk_id, prot)
            .expect("place_chunk")
            .into_iter()
            .map(|t| format!("{}:{}", t.addr, t.udp_port).parse().unwrap())
            .collect()
    }

    fn reset_counts(&self) {
        for (_, shared) in self.servers.values() {
            let mut st = shared.lock().unwrap();
            st.put_calls = 0;
            st.get_calls = 0;
            st.range_calls = 0;
            st.del_calls = 0;
        }
    }

    fn set_down(&self, addr: SocketAddr, down: bool) {
        self.servers[&addr].1.lock().unwrap().down = down;
    }

    fn set_stale(&self, addr: SocketAddr, stale: bool) {
        self.servers[&addr].1.lock().unwrap().stale_epoch = stale;
    }

    fn drive_one(&mut self) -> AsyncSnodeCompletion {
        let mut out = Vec::new();
        let mut pkts = Vec::new();
        let start = self.now;
        for t in start..(start + 1_000) {
            self.now = t;
            for _ in 0..8 {
                self.client.poll_into(t, &mut out);
                if !out.is_empty() {
                    return out.remove(0);
                }
                pkts.clear();
                self.client.drain_tx(&mut pkts);
                let mut moved = !pkts.is_empty();
                for (dst, pkt) in pkts.drain(..) {
                    if let Some((sess, _)) = self.servers.get_mut(&dst) {
                        sess.bearer_ref_mut().push_rx(self.client_addr, pkt);
                    }
                }
                for (&addr, (sess, _)) in self.servers.iter_mut() {
                    let _ = sess.poll(t);
                    sess.bearer_ref_mut().drain_tx(&mut pkts);
                    moved |= !pkts.is_empty();
                    for (_, pkt) in pkts.drain(..) {
                        self.client.push_rx(addr, pkt);
                    }
                }
                self.client.poll_into(t, &mut out);
                if !out.is_empty() {
                    return out.remove(0);
                }
                if !moved {
                    break;
                }
            }
        }
        panic!("sans-IO stripe op did not complete within virtual window");
    }
}

fn pattern(len: usize, mul: u32, add: u32) -> Vec<u8> {
    (0..len as u32)
        .map(|i| (i.wrapping_mul(mul).wrapping_add(add) & 0xFF) as u8)
        .collect()
}

#[test]
fn ec_4_2_put_get_range_loss_overloaded_delete_and_stale() {
    let rs42 = ProtectionSpec::Ec {
        k: 4,
        m: 2,
        stripe_unit: 4096,
    };
    let mut cluster = SansioCluster::new(20_100, 6, rs42);
    let chunk: ChunkId = 0xEC42_0001;
    let payload = pattern(19_003, 17, 3);
    let targets = cluster.target_addrs(chunk, &rs42);

    // 1. Per-shard CODE_OVERLOADED retry: only target[4] is overloaded once;
    //    other 5 shards must see exactly 1 PUT, target[4] sees 2 PUTs.
    cluster.servers[&targets[4]].1.lock().unwrap().overload_put_once = true;
    let op = cluster
        .client
        .submit_put_protected(1, chunk, &payload, &rs42, cluster.now)
        .expect("submit put ec");
    let c = cluster.drive_one();
    assert_eq!(c.op_id, op);
    match c.outcome {
        AsyncSnodeOutcome::PutOk { acked, degraded } => {
            assert_eq!(acked, 6);
            assert!(!degraded);
        }
        other => panic!("expected PutOk(6, false), got {other:?}"),
    }
    for (i, addr) in targets.iter().enumerate() {
        let puts = cluster.servers[addr].1.lock().unwrap().put_calls;
        let expected = if i == 4 { 2 } else { 1 };
        assert_eq!(puts, expected, "shard {i} put_calls");
    }

    // 2. Healthy GET + GET_RANGE.
    let _op = cluster
        .client
        .submit_get_protected(1, chunk, &rs42, cluster.now)
        .expect("submit get ec");
    match cluster.drive_one().outcome {
        AsyncSnodeOutcome::GetOk { data } => assert_eq!(data, payload),
        other => panic!("expected GetOk, got {other:?}"),
    }
    let op_r = cluster
        .client
        .submit_get_range_protected(1, chunk, 2345, 7000, &rs42, cluster.now)
        .expect("submit get_range ec");
    assert_eq!(
        match cluster.drive_one() {
            c if c.op_id == op_r => match c.outcome {
                AsyncSnodeOutcome::GetOk { data } => data,
                other => panic!("expected GetOk range, got {other:?}"),
            },
            other => panic!("unexpected op_id: {other:?}"),
        },
        &payload[2345..9345]
    );

    // 3. 2-shard loss transparent recovery (data shards 0 & 1 down).
    cluster.set_down(targets[0], true);
    cluster.set_down(targets[1], true);
    cluster
        .client
        .submit_get_protected(1, chunk, &rs42, cluster.now)
        .expect("submit degraded get");
    match cluster.drive_one().outcome {
        AsyncSnodeOutcome::GetOk { data } => assert_eq!(data, payload),
        other => panic!("expected degraded GetOk, got {other:?}"),
    }
    cluster
        .client
        .submit_get_range_protected(1, chunk, 1000, 4096, &rs42, cluster.now)
        .expect("submit degraded get_range");
    match cluster.drive_one().outcome {
        AsyncSnodeOutcome::GetOk { data } => assert_eq!(data, &payload[1000..5096]),
        other => panic!("expected degraded range GetOk, got {other:?}"),
    }

    // 4. 3-shard loss fails cleanly with QuorumNotReached.
    cluster.set_down(targets[2], true);
    cluster
        .client
        .submit_get_protected(1, chunk, &rs42, cluster.now)
        .expect("submit unrecoverable get");
    assert!(matches!(
        cluster.drive_one().outcome,
        AsyncSnodeOutcome::Error(SnodeClientError::QuorumNotReached { acked: 3, need: 4, .. })
    ));
    cluster.set_down(targets[0], false);
    cluster.set_down(targets[1], false);
    cluster.set_down(targets[2], false);

    // 5. Delete succeeds, second delete preserves CODE_NOT_FOUND.
    cluster
        .client
        .submit_delete_protected(1, chunk, &rs42, cluster.now)
        .expect("submit delete");
    match cluster.drive_one().outcome {
        AsyncSnodeOutcome::DeleteOk { acked } => assert!(acked >= 4),
        other => panic!("expected DeleteOk, got {other:?}"),
    }
    cluster
        .client
        .submit_delete_protected(1, chunk, &rs42, cluster.now)
        .expect("submit second delete");
    assert!(matches!(
        cluster.drive_one().outcome,
        AsyncSnodeOutcome::Error(SnodeClientError::QuorumNotReached {
            acked: 0,
            need: 4,
            last_status_code: Some(CODE_NOT_FOUND),
            ..
        })
    ));

    // 6. Stale epoch propagation on EC PUT.
    for &addr in &cluster.addrs_by_node {
        cluster.set_stale(addr, true);
    }
    cluster
        .client
        .submit_put_protected(1, chunk, &payload, &rs42, cluster.now)
        .expect("submit stale put");
    assert!(matches!(
        cluster.drive_one().outcome,
        AsyncSnodeOutcome::Error(SnodeClientError::QuorumNotReached {
            acked: 0,
            last_status_code: Some(CODE_STALE_EPOCH),
            ..
        })
    ));
}

#[test]
fn ulrc_3_2_1_local_xor_avoids_unrelated_shards_and_falls_back_on_multi_loss() {
    let ulrc321 = ProtectionSpec::UniformLrc {
        k: 3,
        l: 2,
        g: 1,
        stripe_unit: 4096,
    };
    let codec = UniformCauchyLrcCodec::new(3, 2, 1).expect("ulrc codec");
    let mut cluster = SansioCluster::new(20_200, 6, ulrc321);
    let chunk: ChunkId = 0x3210_0001;
    let payload = pattern(14_005, 29, 11);
    let targets = cluster.target_addrs(chunk, &ulrc321);

    // PUT all 6 shards.
    cluster
        .client
        .submit_put_protected(1, chunk, &payload, &ulrc321, cluster.now)
        .expect("submit put ulrc");
    match cluster.drive_one().outcome {
        AsyncSnodeOutcome::PutOk { acked, degraded } => {
            assert_eq!(acked, 6);
            assert!(!degraded);
        }
        other => panic!("expected PutOk(6, false), got {other:?}"),
    }

    // Single-shard failure in data shard 0: must fetch ONLY its local-group helpers,
    // NEVER unrelated shards outside {0..k} union local_helpers_for(0).
    let expected_helpers: HashSet<usize> = codec.local_helpers_for(0).into_iter().collect();
    let allowed: HashSet<usize> = (0..3).chain(expected_helpers.iter().copied()).collect();
    let unrelated: Vec<usize> = (0..codec.total_shards())
        .filter(|i| !allowed.contains(i))
        .collect();
    assert!(
        !unrelated.is_empty(),
        "ULRC(3,2,1) must have at least one unrelated parity shard"
    );

    cluster.reset_counts();
    cluster.set_down(targets[0], true);
    cluster
        .client
        .submit_get_protected(1, chunk, &ulrc321, cluster.now)
        .expect("submit ulrc local-XOR get");
    match cluster.drive_one().outcome {
        AsyncSnodeOutcome::GetOk { data } => assert_eq!(data, payload),
        other => panic!("expected local-XOR GetOk, got {other:?}"),
    }
    for &idx in &unrelated {
        let gets = cluster.servers[&targets[idx]].1.lock().unwrap().get_calls;
        assert_eq!(
            gets, 0,
            "local-XOR repair must NOT fetch unrelated shard {idx}"
        );
    }

    // Single-shard ULRC get_range recovery (uses OP_POOL_GET_RANGE + local-XOR strip).
    cluster.reset_counts();
    cluster
        .client
        .submit_get_range_protected(1, chunk, 123, 8_000, &ulrc321, cluster.now)
        .expect("submit ulrc degraded range");
    match cluster.drive_one().outcome {
        AsyncSnodeOutcome::GetOk { data } => assert_eq!(data, &payload[123..8_123]),
        other => panic!("expected degraded ULRC range GetOk, got {other:?}"),
    }
    for &idx in &unrelated {
        let st = cluster.servers[&targets[idx]].1.lock().unwrap();
        assert_eq!(
            st.get_calls, 0,
            "ULRC range local-XOR must not fall back to full GET on unrelated shard {idx}"
        );
    }

    // Multi-shard failure in same local group: pick shard 0 and one of its helpers (or another shard
    // in the same group), forcing fallback to global RS decode.
    let helper = codec.local_helpers_for(0)[0];
    cluster.set_down(targets[helper], true);
    cluster
        .client
        .submit_get_protected(1, chunk, &ulrc321, cluster.now)
        .expect("submit ulrc multi-loss get");
    match cluster.drive_one().outcome {
        AsyncSnodeOutcome::GetOk { data } => assert_eq!(data, payload),
        other => panic!("expected global RS fallback GetOk, got {other:?}"),
    }

    cluster
        .client
        .submit_get_range_protected(1, chunk, 500, 5_000, &ulrc321, cluster.now)
        .expect("submit ulrc multi-loss get_range");
    match cluster.drive_one().outcome {
        AsyncSnodeOutcome::GetOk { data } => assert_eq!(data, &payload[500..5_500]),
        other => panic!("expected global RS fallback range GetOk, got {other:?}"),
    }
}

#[test]
fn replicate_only_methods_still_reject_ec_and_ulrc() {
    let rs42 = ProtectionSpec::Ec {
        k: 4,
        m: 2,
        stripe_unit: 4096,
    };
    let ulrc321 = ProtectionSpec::UniformLrc {
        k: 3,
        l: 2,
        g: 1,
        stripe_unit: 4096,
    };
    let mut cluster = SansioCluster::new(20_300, 6, rs42);
    for prot in [rs42, ulrc321] {
        assert!(matches!(
            cluster
                .client
                .submit_append_replicated(1, 1, 0, b"x", &prot, 100),
            Err(SnodeClientError::UnsupportedProtection(_))
        ));
        assert!(matches!(
            cluster.client.submit_seal_replicated(1, 1, &prot, 100),
            Err(SnodeClientError::UnsupportedProtection(_))
        ));
        assert!(matches!(
            cluster
                .client
                .submit_get_range_replicated(1, 1, 0, 4, &prot, 100),
            Err(SnodeClientError::UnsupportedProtection(_))
        ));
    }
}

#[test]
fn truncated_mzec_shard_triggers_parity_recovery() {
    let rs42 = ProtectionSpec::Ec {
        k: 4,
        m: 2,
        stripe_unit: 4096,
    };
    let mut cluster = SansioCluster::new(20_400, 6, rs42);
    let chunk: ChunkId = 0xEC42_0099;
    let payload = pattern(12_007, 13, 5);
    let targets = cluster.target_addrs(chunk, &rs42);

    cluster
        .client
        .submit_put_protected(1, chunk, &payload, &rs42, cluster.now)
        .expect("submit put");
    assert!(matches!(
        cluster.drive_one().outcome,
        AsyncSnodeOutcome::PutOk { acked: 6, degraded: false }
    ));

    // Corrupt shard 0 by truncating payload bytes while keeping its valid 16B MZEC header.
    {
        let mut st = cluster.servers[&targets[0]].1.lock().unwrap();
        let bytes = st.store.get_mut(&(1, chunk)).expect("shard 0 stored");
        assert!(bytes.len() > 32);
        bytes.truncate(24);
    }

    cluster
        .client
        .submit_get_protected(1, chunk, &rs42, cluster.now)
        .expect("submit get with truncated shard");
    match cluster.drive_one().outcome {
        AsyncSnodeOutcome::GetOk { data } => assert_eq!(data, payload),
        other => panic!("expected parity-recovered GetOk, got {other:?}"),
    }
}

#[test]
fn delete_stripe_waits_for_all_targets_after_k_acks() {
    let rs42 = ProtectionSpec::Ec {
        k: 4,
        m: 2,
        stripe_unit: 4096,
    };
    let mut cluster = SansioCluster::new(20_500, 6, rs42);
    let chunk: ChunkId = 0xEC42_00AA;
    let payload = pattern(8_192, 11, 2);
    let targets = cluster.target_addrs(chunk, &rs42);

    cluster
        .client
        .submit_put_protected(1, chunk, &payload, &rs42, cluster.now)
        .expect("submit put");
    assert!(matches!(
        cluster.drive_one().outcome,
        AsyncSnodeOutcome::PutOk { acked: 6, degraded: false }
    ));

    let op = cluster
        .client
        .submit_delete_protected(1, chunk, &rs42, cluster.now)
        .expect("submit delete");

    // Hold back parity target[5]'s packets while letting targets[0..5] complete.
    let delayed_addr = targets[5];
    let mut held_tx: Vec<(SocketAddr, Vec<u8>)> = Vec::new();
    let mut out = Vec::new();
    let mut pkts = Vec::new();
    for t in cluster.now..(cluster.now + 50) {
        cluster.now = t;
        for _ in 0..8 {
            cluster.client.poll_into(t, &mut out);
            pkts.clear();
            cluster.client.drain_tx(&mut pkts);
            let mut moved = !pkts.is_empty();
            for (dst, pkt) in pkts.drain(..) {
                if dst == delayed_addr {
                    held_tx.push((dst, pkt));
                    continue;
                }
                if let Some((sess, _)) = cluster.servers.get_mut(&dst) {
                    sess.bearer_ref_mut().push_rx(cluster.client_addr, pkt);
                }
            }
            for (&addr, (sess, _)) in cluster.servers.iter_mut() {
                let _ = sess.poll(t);
                sess.bearer_ref_mut().drain_tx(&mut pkts);
                moved |= !pkts.is_empty();
                for (_, pkt) in pkts.drain(..) {
                    cluster.client.push_rx(addr, pkt);
                }
            }
            cluster.client.poll_into(t, &mut out);
            if !moved {
                break;
            }
        }
    }

    // Even with 5 >= k=4 acks received, DeleteStripe must stay in flight waiting for shard 5.
    assert!(
        out.is_empty(),
        "DeleteStripe must not complete early before all targets respond"
    );
    assert_eq!(cluster.client.in_flight(), 1);
    assert!(!held_tx.is_empty(), "parity delete packet must be held");

    // Release delayed target[5] packets and verify all 6 acks complete with zero orphaned shards.
    if let Some((sess, _)) = cluster.servers.get_mut(&delayed_addr) {
        for (_, pkt) in held_tx.drain(..) {
            sess.bearer_ref_mut().push_rx(cluster.client_addr, pkt);
        }
    }
    let c = cluster.drive_one();
    assert_eq!(c.op_id, op);
    match c.outcome {
        AsyncSnodeOutcome::DeleteOk { acked } => assert_eq!(acked, 6),
        other => panic!("expected DeleteOk(6), got {other:?}"),
    }
    for (i, addr) in targets.iter().enumerate() {
        assert!(
            !cluster.servers[addr].1.lock().unwrap().store.contains_key(&(1, chunk)),
            "shard {i} must not be orphaned after DeleteStripe"
        );
    }
}

#[test]
fn fail_peer_slots_handles_ulrc_range_transition_without_panic() {
    use crate::async_client::stripe_range::{UlrcHelperState, UlrcRangePhase};
    use crate::async_client::{OpSlot, SlotState};

    let ulrc321 = ProtectionSpec::UniformLrc {
        k: 3,
        l: 2,
        g: 1,
        stripe_unit: 4096,
    };
    let mut cluster = SansioCluster::new(20_600, 6, ulrc321);
    let chunk: ChunkId = 0x3210_00BB;
    let payload = pattern(12_000, 17, 9);
    let targets = cluster.target_addrs(chunk, &ulrc321);

    cluster
        .client
        .submit_put_protected(1, chunk, &payload, &ulrc321, cluster.now)
        .expect("submit put ulrc");
    assert!(matches!(
        cluster.drive_one().outcome,
        AsyncSnodeOutcome::PutOk { acked: 6, degraded: false }
    ));

    let op_id = cluster
        .client
        .submit_get_range_protected(1, chunk, 0, 2048, &ulrc321, cluster.now)
        .expect("submit ulrc range");

    // Put the op into FetchSpan with two helper slots sharing one peer key,
    // then fail that peer at once so fail_peer_slots transitions to FullGet.
    let shared_key = (targets[0], 0u8);
    cluster.client.cancel_op_slots(op_id);
    {
        let op = cluster.client.ops.get_mut(&op_id).expect("op exists");
        op.slots.clear();
        op.slots.push(OpSlot {
            state: SlotState::Pending,
            stream_buf: Vec::new(),
            overloaded_retries: 0,
            retry_at_ms: 0,
            payload: None,
            shard_idx: 1,
        });
        op.slots.push(OpSlot {
            state: SlotState::Pending,
            stream_buf: Vec::new(),
            overloaded_retries: 0,
            retry_at_ms: 0,
            payload: None,
            shard_idx: 4,
        });
        op.remaining = 2;
        if let Some(crate::async_client::stripe::StripeOpState::UlrcRange(range)) =
            op.stripe.as_deref_mut()
        {
            range.spans = vec![(0, 0, 2048)];
            range.out = vec![0xAA; 16];
            range.phase = UlrcRangePhase::FetchSpan {
                span_idx: 0,
                helpers: Some(UlrcHelperState {
                    span_len: 2048,
                    helper_indices: vec![1, 4],
                    bufs: vec![None, None],
                }),
            };
        } else {
            panic!("expected UlrcRange state");
        }
    }
    let peer = cluster.client.peers.get_mut(&shared_key).expect("peer exists");
    peer.pending.push_back((op_id, 0));
    peer.pending.push_back((op_id, 1));

    let mut out = Vec::new();
    cluster
        .client
        .fail_peer_slots(shared_key, "simulated peer failure", cluster.now, &mut out);
    assert!(out.is_empty(), "transition to FullGet should stay in flight");

    let op = cluster.client.ops.get(&op_id).expect("op still active in FullGet");
    if let Some(crate::async_client::stripe::StripeOpState::UlrcRange(range)) =
        op.stripe.as_deref()
    {
        assert!(matches!(range.phase, UlrcRangePhase::FullGet(_)));
        assert!(range.out.is_empty(), "transition must clear stale range.out");
    } else {
        panic!("expected UlrcRange(FullGet)");
    }

    let c = cluster.drive_one();
    assert_eq!(c.op_id, op_id);
    match c.outcome {
        AsyncSnodeOutcome::GetOk { data } => assert_eq!(data, &payload[..2048]),
        other => panic!("expected FullGet GetOk after peer failure, got {other:?}"),
    }
}

#[test]
fn repair_protected_ulrc_local_fast_path_and_stale_epoch_propagation() {
    let ulrc321 = ProtectionSpec::UniformLrc {
        k: 3,
        l: 2,
        g: 1,
        stripe_unit: 4096,
    };
    let mut cluster = SansioCluster::new(41_000, 6, ulrc321);
    let payload: Vec<u8> = (0..12_288u32).map(|i| (i.wrapping_mul(29)) as u8).collect();
    let put_id = cluster
        .client
        .submit_put_protected(1, 0xCAFE, &payload, &ulrc321, cluster.now)
        .expect("submit put");
    assert!(matches!(
        cluster.drive_one(),
        AsyncSnodeCompletion {
            op_id,
            outcome: AsyncSnodeOutcome::PutOk { acked: 6, degraded: false }
        } if op_id == put_id
    ));

    // Delete shard 0 (single missing shard in its local group).
    let targets = cnode::placement::place_chunk(cluster.client.map(), 1, 0xCAFE, &ulrc321)
        .expect("place ulrc");
    let target_addrs: Vec<SocketAddr> = targets
        .iter()
        .map(|t| format!("{}:{}", t.addr, t.udp_port).parse().unwrap())
        .collect();
    cluster.servers.get(&target_addrs[0]).unwrap().1.lock().unwrap().store.remove(&(1, 0xCAFE));
    cluster.reset_counts();

    let rep_id = cluster
        .client
        .submit_repair_protected(1, 0xCAFE, &ulrc321, cluster.now)
        .expect("submit repair ulrc");
    assert!(matches!(
        cluster.drive_one(),
        AsyncSnodeCompletion {
            op_id,
            outcome: AsyncSnodeOutcome::RepairOk { repaired: 1 }
        } if op_id == rep_id
    ));

    // Local-group fast path must NOT issue full OP_POOL_GET on shards outside shard 0's helpers.
    let codec = UniformCauchyLrcCodec::new(3, 2, 1).expect("ulrc codec");
    let helpers = codec.local_helpers_for(0);
    for (idx, addr) in target_addrs.iter().enumerate() {
        let st = cluster.servers.get(addr).unwrap().1.lock().unwrap();
        if idx != 0 && !helpers.contains(&idx) {
            assert_eq!(
                st.get_calls, 0,
                "unrelated shard {idx} must not be fetched during ULRC local repair"
            );
        }
    }

    // CODE_STALE_EPOCH during repair must be surfaced, never swallowed.
    cluster.servers.get(&target_addrs[0]).unwrap().1.lock().unwrap().stale_epoch = true;
    let stale_id = cluster
        .client
        .submit_repair_protected(1, 0xCAFE, &ulrc321, cluster.now)
        .expect("submit stale repair");
    assert!(matches!(
        cluster.drive_one(),
        AsyncSnodeCompletion {
            op_id,
            outcome: AsyncSnodeOutcome::Error(SnodeClientError::Rpc { code, .. })
        } if op_id == stale_id && code == CODE_STALE_EPOCH
    ));

    // All healthy -> RepairOk { repaired: 0 }.
    cluster.servers.get(&target_addrs[0]).unwrap().1.lock().unwrap().stale_epoch = false;
    let noop_id = cluster
        .client
        .submit_repair_protected(1, 0xCAFE, &ulrc321, cluster.now)
        .expect("submit noop repair");
    assert!(matches!(
        cluster.drive_one(),
        AsyncSnodeCompletion {
            op_id,
            outcome: AsyncSnodeOutcome::RepairOk { repaired: 0 }
        } if op_id == noop_id
    ));
}
