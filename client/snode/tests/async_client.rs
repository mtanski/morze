//! Integration tests for the non-blocking, sans-sleep `AsyncSnodeClient`.
//!
//! Spawns real `CnodeServer` and `snode` processes on loopback and exercises:
//! - concurrent pipelined appends, puts, gets, single-RTT get_range, seal, and delete;
//! - raw payloads starting with `b"MZVR..."` round-tripping unmodified;
//! - overwriting a 16 KiB v1 chunk with a 2 KiB v2 chunk while 1 of 3 snodes is stopped;
//! - partial replica failure (1 of 3 snodes killed, `w=2` quorum survives);
//! - `CODE_SEALED`, `CODE_OFFSET_MISMATCH`, `CODE_NOT_FOUND`, and per-op timeout.

use std::collections::HashMap;
use std::net::{SocketAddr, UdpSocket};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use cnode::map::{PoolPolicy, ProtectionSpec};
use cnode::wire::{Anchor, AnchorPeer};
use cnode_server::node::{CnodeHandle, CnodeServer};
use diskio::{format_extent_store, DeviceClass, ExtentFormatConfig, FlushPolicy};
use morze_client_core::now_ms;
use morze_cnode_client::CnodeClient;
use morze_snode_client::{
    AsyncSnodeClient, AsyncSnodeCompletion, AsyncSnodeOpId, AsyncSnodeOutcome, SnodeClient,
    SnodeClientError, CODE_OFFSET_MISMATCH, CODE_SEALED,
};
use shinkansen::rpc::dispatch::CODE_NOT_FOUND;
use tempfile::TempDir;

struct ChildGuard(Vec<Child>);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        for mut child in self.0.drain(..) {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn free_udp_port() -> u16 {
    let sock = UdpSocket::bind("127.0.0.1:0").expect("bind ephemeral port");
    sock.local_addr().unwrap().port()
}

fn bin_path(name: &str) -> PathBuf {
    let key = format!("MORZE_{}_BIN", name.to_uppercase().replace('-', "_"));
    if let Ok(p) = std::env::var(&key) {
        if !p.is_empty() {
            return PathBuf::from(p);
        }
    }
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let repo_root = manifest_dir.parent().unwrap().parent().unwrap();
    let (primary, fallback) = if cfg!(debug_assertions) {
        (
            repo_root.join("target").join("debug").join(name),
            repo_root.join("target").join("release").join(name),
        )
    } else {
        (
            repo_root.join("target").join("release").join(name),
            repo_root.join("target").join("debug").join(name),
        )
    };
    if primary.exists() {
        return primary;
    }
    fallback
}

fn drain_all(
    client: &mut AsyncSnodeClient,
    expected: usize,
    timeout: Duration,
) -> HashMap<AsyncSnodeOpId, AsyncSnodeOutcome> {
    let deadline = Instant::now() + timeout;
    let mut done = HashMap::new();
    let mut buf: Vec<AsyncSnodeCompletion> = Vec::new();
    while done.len() < expected {
        buf.clear();
        client.poll_into(now_ms(), &mut buf);
        for c in buf.drain(..) {
            done.insert(c.op_id, c.outcome);
        }
        if done.len() < expected {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for async completions: got {}/{expected}, in_flight={}",
                done.len(),
                client.in_flight()
            );
            std::thread::yield_now();
        }
    }
    assert_eq!(client.in_flight(), 0);
    done
}

fn spawn_cluster_with_lanes(
    lanes: usize,
    use_extent_device: bool,
) -> (
    TempDir,
    CnodeHandle,
    Anchor,
    CnodeClient,
    ChildGuard,
    ProtectionSpec,
) {
    let snode_bin = bin_path("snode");
    assert!(
        snode_bin.exists(),
        "build snode binary first: {}",
        snode_bin.display()
    );

    let tmp_dir = TempDir::new().expect("create tempdir");
    let cnode_port = free_udp_port();
    let anchor = Anchor {
        cluster_uuid: 0xA57C_0001_CAFE_BABE,
        peers: vec![AnchorPeer {
            id: 1,
            addr: format!("127.0.0.1:{cnode_port}"),
            raft_secret: None,
        }],
        auth_token: None,
        raft_token: None,
    };
    let anchor_path = tmp_dir.path().join("anchor.json");
    anchor.save(&anchor_path).expect("save anchor.json");

    let bind_addr: SocketAddr = anchor.peers[0].addr.parse().unwrap();
    let db_path = tmp_dir.path().join("cnode-1.redb");
    let cnode = CnodeServer::spawn(cnode_server::node::CnodeConfig::new(
        1,
        anchor.clone(),
        db_path,
        bind_addr,
    ))
    .expect("spawn CnodeServer");

    let mut cnode_client = CnodeClient::from_anchor(&anchor).expect("cnode client");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(st) = cnode_client.status() {
            if st.leader_id != 0 {
                break;
            }
        }
        assert!(Instant::now() < deadline, "cnode failed to elect leader");
        std::thread::sleep(Duration::from_millis(25));
    }

    let mut snodes = ChildGuard(Vec::new());
    for i in 1..=3u64 {
        let port = free_udp_port();
        let mut cmd = Command::new(&snode_bin);
        cmd.args([
            "--bind-ip",
            "127.0.0.1",
            "--port",
            &port.to_string(),
            "--lanes",
            &lanes.to_string(),
        ]);
        if use_extent_device {
            let img_path = tmp_dir.path().join(format!("snode-{i}.mzex"));
            format_extent_store(
                &img_path,
                &ExtentFormatConfig {
                    device_class: DeviceClass::Nvme,
                    shard_count: Some(lanes as u16),
                    alloc_unit_bytes: 64 * 1024,
                    unit_count: 64,
                    shard_meta_len: 512 * 1024,
                },
            )
            .expect("format MZEX image");
            cmd.args(["--device", img_path.to_str().unwrap()]);
        } else {
            cmd.arg("--mem");
        }
        let child = cmd
            .args([
                "--cnode-anchor",
                anchor_path.to_str().unwrap(),
                "--node-id",
                &i.to_string(),
                "--rack",
                &format!("rack-{i}"),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn snode");
        snodes.0.push(child);
    }

    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Ok(map) = cnode_client.get_map(0) {
            if map.nodes.len() == 3 {
                break;
            }
        }
        assert!(Instant::now() < deadline, "not all 3 snodes registered");
        std::thread::sleep(Duration::from_millis(50));
    }

    let rep32 = ProtectionSpec::Replicate { n: 3, w: 2 };
    let policy = PoolPolicy {
        device_class: None,
        failure_domain_level: "rack".to_string(),
        flush_policy: FlushPolicy::Fsync,
        default_protection: rep32,
        allowed_protections: vec![rep32],
        max_bytes: None,
        domain_constraints: Vec::new(),
        is_meta: false,
    };
    cnode_client
        .create_pool(1, "default".to_string(), policy, 64)
        .expect("create pool 1");

    (tmp_dir, cnode, anchor, cnode_client, snodes, rep32)
}

fn spawn_cluster() -> (
    TempDir,
    CnodeHandle,
    Anchor,
    CnodeClient,
    ChildGuard,
    ProtectionSpec,
) {
    spawn_cluster_with_lanes(1, false)
}

#[test]
fn async_client_pipelined_ops_partial_failure_and_errors() {
    let (_tmp_dir, _cnode, anchor, mut cnode_client, mut snodes, rep32) = spawn_cluster();

    let map = cnode_client.get_map(0).expect("get_map");
    let mut client = AsyncSnodeClient::from_anchor(&anchor)
        .expect("from_anchor")
        .with_timeout_ms(1_500);
    client.update_map(map);

    // 1. Pipelined concurrent PUTs across multiple chunks.
    let t0 = now_ms();
    let mut put_ids = Vec::new();
    for i in 0u128..8 {
        let data = format!("put-payload-{i}").into_bytes();
        let id = client
            .submit_put_protected(1, 100 + i, &data, &rep32, t0)
            .expect("submit_put_protected");
        put_ids.push((i, id, data));
    }
    assert_eq!(client.in_flight(), 8);
    let done = drain_all(&mut client, 8, Duration::from_secs(5));
    for (i, id, _) in &put_ids {
        match done.get(id) {
            Some(AsyncSnodeOutcome::PutOk { acked, degraded }) => {
                assert!(*acked >= 2, "chunk {i} acked={acked}");
                assert!(!degraded, "chunk {i} unexpectedly degraded");
            }
            other => panic!("unexpected PUT outcome for chunk {i}: {other:?}"),
        }
    }

    // 2. Pipelined concurrent GETs verify exact payloads.
    let t0 = now_ms();
    let mut get_ids = Vec::new();
    for (i, _, expected) in &put_ids {
        let id = client
            .submit_get_protected(1, 100 + *i, &rep32, t0)
            .expect("submit_get_protected");
        get_ids.push((*i, id, expected.clone()));
    }
    let done = drain_all(&mut client, 8, Duration::from_secs(5));
    for (i, id, expected) in &get_ids {
        match done.get(id) {
            Some(AsyncSnodeOutcome::GetOk { data }) => assert_eq!(data, expected, "chunk {i}"),
            other => panic!("unexpected GET outcome for chunk {i}: {other:?}"),
        }
    }

    // 3. Pipelined concurrent APPENDs across 8 chunks, then GET_RANGE, SEAL, and error codes.
    let t0 = now_ms();
    let mut append_ids = Vec::new();
    for i in 0u128..8 {
        let data = format!("append-{i:02}").into_bytes();
        let id = client
            .submit_append_replicated(1, 200 + i, 0, &data, &rep32, t0)
            .expect("submit_append_replicated");
        append_ids.push((i, id, data));
    }
    let done = drain_all(&mut client, 8, Duration::from_secs(5));
    for (i, id, data) in &append_ids {
        match done.get(id) {
            Some(AsyncSnodeOutcome::AppendOk { new_len, degraded }) => {
                assert_eq!(*new_len, data.len() as u64, "chunk {i}");
                assert!(!degraded, "chunk {i} unexpectedly degraded");
            }
            other => panic!("unexpected APPEND outcome for chunk {i}: {other:?}"),
        }
    }

    let range_cases: &[(u128, u64, u32, &[u8])] = &[
        (200, 0, 9, b"append-00"),
        (200, 3, 4, b"end-"),
        (100, 0, 5, b"put-p"),
        (100, 4, 7, b"payload"),
        (100, 8, 100, b"oad-0"),
        (100, 0, 100, b"put-payload-0"),
        (100, 0, 0, b""),
        (100, 4, 0, b""),
        (100, 100, 4, b""),
    ];
    for &(chunk_id, offset, len, expected) in range_cases {
        let range_id = client
            .submit_get_range_replicated(1, chunk_id, offset, len, &rep32, now_ms())
            .expect("submit_get_range_replicated");
        let done = drain_all(&mut client, 1, Duration::from_secs(5));
        match done.get(&range_id) {
            Some(AsyncSnodeOutcome::GetOk { data }) => assert_eq!(
                data.as_slice(),
                expected,
                "async get_range chunk={chunk_id} offset={offset} len={len}"
            ),
            other => panic!(
                "unexpected GET_RANGE outcome for chunk={chunk_id} offset={offset} len={len}: {other:?}"
            ),
        }
    }

    // Verify sync SnodeClient::get_range_replicated matches for both versioned
    // put_replicated chunks and raw append_replicated chunks.
    let mut sync_client = SnodeClient::from_anchor(&anchor).expect("sync SnodeClient");
    for &(chunk_id, offset, len, expected) in range_cases {
        let got = sync_client
            .get_range_replicated(1, chunk_id, offset, len, &rep32)
            .expect("sync get_range_replicated");
        assert_eq!(
            got.as_slice(),
            expected,
            "sync get_range chunk={chunk_id} offset={offset} len={len}"
        );
    }

    // Offset mismatch error propagation.
    let mismatch_id = client
        .submit_append_replicated(1, 200, 1234, b"bad", &rep32, now_ms())
        .expect("submit mismatch append");
    let done = drain_all(&mut client, 1, Duration::from_secs(5));
    match done.get(&mismatch_id) {
        Some(AsyncSnodeOutcome::Error(SnodeClientError::Rpc { code, .. })) => {
            assert_eq!(*code, CODE_OFFSET_MISMATCH);
        }
        other => panic!("expected CODE_OFFSET_MISMATCH, got {other:?}"),
    }

    // SEAL chunk 200, then verify CODE_SEALED on subsequent append.
    let seal_id = client
        .submit_seal_replicated(1, 200, &rep32, now_ms())
        .expect("submit_seal_replicated");
    let done = drain_all(&mut client, 1, Duration::from_secs(5));
    match done.get(&seal_id) {
        Some(AsyncSnodeOutcome::SealOk { final_len }) => assert_eq!(*final_len, 9),
        other => panic!("unexpected SEAL outcome: {other:?}"),
    }

    let sealed_id = client
        .submit_append_replicated(1, 200, 9, b"after-seal", &rep32, now_ms())
        .expect("submit sealed append");
    let done = drain_all(&mut client, 1, Duration::from_secs(5));
    match done.get(&sealed_id) {
        Some(AsyncSnodeOutcome::Error(SnodeClientError::Rpc { code, .. })) => {
            assert_eq!(*code, CODE_SEALED);
        }
        other => panic!("expected CODE_SEALED, got {other:?}"),
    }

    // CODE_NOT_FOUND on missing chunk.
    let missing_id = client
        .submit_get_protected(1, 9999, &rep32, now_ms())
        .expect("submit missing get");
    let done = drain_all(&mut client, 1, Duration::from_secs(5));
    match done.get(&missing_id) {
        Some(AsyncSnodeOutcome::Error(SnodeClientError::Rpc { code, .. })) => {
            assert_eq!(*code, CODE_NOT_FOUND);
        }
        other => panic!("expected CODE_NOT_FOUND, got {other:?}"),
    }

    // 4. Partial replica failure: kill 1 of 3 snodes, `w=2` quorum still succeeds.
    if let Some(mut victim) = snodes.0.pop() {
        let _ = victim.kill();
        let _ = victim.wait();
    }
    let mut degraded_client = AsyncSnodeClient::from_map(client.map().clone())
        .with_timeout_ms(800);
    let append_id = degraded_client
        .submit_append_replicated(1, 300, 0, b"survives-1-down", &rep32, now_ms())
        .expect("submit append with 1 down");
    let done = drain_all(&mut degraded_client, 1, Duration::from_secs(5));
    match done.get(&append_id) {
        Some(AsyncSnodeOutcome::AppendOk { new_len, .. }) => {
            assert_eq!(*new_len, b"survives-1-down".len() as u64);
        }
        other => panic!("expected AppendOk with 1 replica down, got {other:?}"),
    }

    // 5. Per-op timeout via advancing now_ms (no sleep).
    let mut timeout_client = AsyncSnodeClient::from_map(client.map().clone())
        .with_timeout_ms(250);
    let t_start = 10_000u64;
    let op_id = timeout_client
        .submit_get_protected(1, 4242, &rep32, t_start)
        .expect("submit op for timeout test");
    let mut out = Vec::new();
    timeout_client.poll_into(t_start + 300, &mut out);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].op_id, op_id);
    assert!(
        matches!(out[0].outcome, AsyncSnodeOutcome::Error(_)),
        "expected timeout error, got {:?}",
        out[0].outcome
    );
    assert_eq!(timeout_client.in_flight(), 0);
}

#[test]
fn mzvr_prefixed_append_roundtrips_intact_sync_and_async() {
    let (_tmp_dir, _cnode, anchor, mut cnode_client, _snodes, rep32) = spawn_cluster();
    let map = cnode_client.get_map(0).expect("get_map");

    let payload = b"MZVR0123456789abcdef-user-bytes-stay-intact";
    let chunk_sync = 0x5001u128;
    let chunk_async = 0x5002u128;

    let mut sync = SnodeClient::from_anchor(&anchor).expect("sync client");
    let new_len = sync
        .append_replicated(1, chunk_sync, 0, payload, &rep32)
        .expect("sync append MZVR");
    assert_eq!(new_len, payload.len() as u64);
    assert_eq!(
        sync.get_replicated(1, chunk_sync, &rep32).expect("sync get"),
        payload
    );
    assert_eq!(
        sync.get_range_replicated(1, chunk_sync, 0, payload.len() as u32, &rep32)
            .expect("sync get_range 0.."),
        payload
    );
    assert_eq!(
        sync.get_range_replicated(1, chunk_sync, 4, (payload.len() - 4) as u32, &rep32)
            .expect("sync get_range 4.."),
        &payload[4..]
    );

    let mut async_c = AsyncSnodeClient::from_map(map).with_timeout_ms(1_500);
    let op = async_c
        .submit_append_replicated(1, chunk_async, 0, payload, &rep32, now_ms())
        .expect("async append MZVR");
    let done = drain_all(&mut async_c, 1, Duration::from_secs(5));
    match done.get(&op) {
        Some(AsyncSnodeOutcome::AppendOk { new_len, .. }) => {
            assert_eq!(*new_len, payload.len() as u64);
        }
        other => panic!("expected AppendOk, got {other:?}"),
    }

    let get_op = async_c
        .submit_get_protected(1, chunk_async, &rep32, now_ms())
        .expect("async get");
    let r0_op = async_c
        .submit_get_range_replicated(1, chunk_async, 0, payload.len() as u32, &rep32, now_ms())
        .expect("async get_range 0..");
    let r4_op = async_c
        .submit_get_range_replicated(
            1,
            chunk_async,
            4,
            (payload.len() - 4) as u32,
            &rep32,
            now_ms(),
        )
        .expect("async get_range 4..");
    let done = drain_all(&mut async_c, 3, Duration::from_secs(5));
    match done.get(&get_op) {
        Some(AsyncSnodeOutcome::GetOk { data }) => assert_eq!(data.as_slice(), payload),
        other => panic!("expected GetOk, got {other:?}"),
    }
    match done.get(&r0_op) {
        Some(AsyncSnodeOutcome::GetOk { data }) => assert_eq!(data.as_slice(), payload),
        other => panic!("expected GetOk r0, got {other:?}"),
    }
    match done.get(&r4_op) {
        Some(AsyncSnodeOutcome::GetOk { data }) => assert_eq!(data.as_slice(), &payload[4..]),
        other => panic!("expected GetOk r4, got {other:?}"),
    }
}

#[test]
fn overwrite_shrink_with_one_replica_down_never_returns_stale_bytes() {
    let (_tmp_dir, _cnode, anchor, mut cnode_client, mut snodes, rep32) = spawn_cluster();
    let map = cnode_client.get_map(0).expect("get_map");

    let chunk_id = 0x7001u128;
    let v1: Vec<u8> = (0..16 * 1024).map(|i| (i % 251) as u8).collect();
    let v2: Vec<u8> = (0..2 * 1024).map(|i| ((i * 7 + 3) % 251) as u8).collect();

    let mut sync = SnodeClient::from_anchor(&anchor)
        .expect("sync client")
        .with_timeout_ms(1_000);
    assert!(sync.put_replicated(1, chunk_id, &v1, &rep32).expect("put v1") >= 2);

    // Stop 1 of 3 snodes so it retains the stale 16 KiB v1 replica.
    if let Some(mut victim) = snodes.0.pop() {
        let _ = victim.kill();
        let _ = victim.wait();
    }

    // Overwrite with smaller 2 KiB v2 on the 2 surviving snodes.
    assert!(sync.put_replicated(1, chunk_id, &v2, &rep32).expect("put v2") >= 2);

    assert_eq!(sync.get_replicated(1, chunk_id, &rep32).expect("get v2"), v2);
    assert_eq!(
        sync.get_range_replicated(1, chunk_id, 100, 500, &rep32)
            .expect("get_range v2 slice"),
        &v2[100..600]
    );
    assert_eq!(
        sync.get_range_replicated(1, chunk_id, 8192, 512, &rep32)
            .expect("get_range past v2 EOF"),
        b""
    );

    // Also verify AsyncSnodeClient returns exact v2 data and empty past-EOF range.
    let mut async_c = AsyncSnodeClient::from_map(map).with_timeout_ms(1_000);
    let get_op = async_c
        .submit_get_protected(1, chunk_id, &rep32, now_ms())
        .expect("async get v2");
    let slice_op = async_c
        .submit_get_range_replicated(1, chunk_id, 100, 500, &rep32, now_ms())
        .expect("async get_range v2 slice");
    let eof_op = async_c
        .submit_get_range_replicated(1, chunk_id, 8192, 512, &rep32, now_ms())
        .expect("async get_range past v2 EOF");
    let done = drain_all(&mut async_c, 3, Duration::from_secs(5));
    match done.get(&get_op) {
        Some(AsyncSnodeOutcome::GetOk { data }) => assert_eq!(data, &v2),
        other => panic!("expected GetOk v2, got {other:?}"),
    }
    match done.get(&slice_op) {
        Some(AsyncSnodeOutcome::GetOk { data }) => assert_eq!(data.as_slice(), &v2[100..600]),
        other => panic!("expected GetOk v2 slice, got {other:?}"),
    }
    match done.get(&eof_op) {
        Some(AsyncSnodeOutcome::GetOk { data }) => assert!(data.is_empty()),
        other => panic!("expected empty GetOk past v2 EOF, got {other:?}"),
    }
}

#[test]
fn async_client_multi_lane_4() {
    let (_tmp_dir, _cnode, anchor, mut cnode_client, _snodes, rep32) =
        spawn_cluster_with_lanes(4, true);

    let map = cnode_client.get_map(0).expect("get_map");
    let mut client = AsyncSnodeClient::from_anchor(&anchor)
        .expect("from_anchor")
        .with_timeout_ms(1_500);
    client.update_map(map);

    let t0 = now_ms();
    let mut put_ids = Vec::new();
    for i in 0u128..16 {
        let data = format!("lanes4-put-{i}").into_bytes();
        let id = client
            .submit_put_protected(1, 500 + i, &data, &rep32, t0)
            .expect("submit_put_protected");
        put_ids.push((i, id, data));
    }
    let done = drain_all(&mut client, put_ids.len(), Duration::from_secs(5));
    for (i, id, _) in &put_ids {
        match done.get(id) {
            Some(AsyncSnodeOutcome::PutOk { acked, degraded }) => {
                assert!(*acked >= 2, "chunk {i} acked={acked}");
                assert!(!degraded, "chunk {i} unexpectedly degraded");
            }
            other => panic!("unexpected PUT outcome for chunk {i}: {other:?}"),
        }
    }

    let t0 = now_ms();
    let mut get_ids = Vec::new();
    for (i, _, expected) in &put_ids {
        let id = client
            .submit_get_protected(1, 500 + *i, &rep32, t0)
            .expect("submit_get_protected");
        get_ids.push((*i, id, expected.clone()));
    }
    let done = drain_all(&mut client, get_ids.len(), Duration::from_secs(5));
    for (i, id, expected) in &get_ids {
        match done.get(id) {
            Some(AsyncSnodeOutcome::GetOk { data }) => assert_eq!(data, expected, "chunk {i}"),
            other => panic!("unexpected GET outcome for chunk {i}: {other:?}"),
        }
    }

    let mut append_ids = Vec::new();
    for batch_start in (0u128..16).step_by(4) {
        let t0 = now_ms();
        let mut batch = Vec::new();
        for i in batch_start..(batch_start + 4) {
            let data = format!("lanes4-append-{i:02}").into_bytes();
            let id = client
                .submit_append_replicated(1, 600 + i, 0, &data, &rep32, t0)
                .expect("submit_append_replicated");
            batch.push((i, id, data));
        }
        let done = drain_all(&mut client, batch.len(), Duration::from_secs(5));
        for (i, id, data) in &batch {
            match done.get(id) {
                Some(AsyncSnodeOutcome::AppendOk { new_len, degraded }) => {
                    assert_eq!(*new_len, data.len() as u64, "chunk {i}");
                    assert!(!degraded, "chunk {i} unexpectedly degraded");
                }
                other => panic!("unexpected APPEND outcome for chunk {i}: {other:?}"),
            }
        }
        append_ids.extend(batch);
    }

    let t0 = now_ms();
    let mut range_ids = Vec::new();
    for (i, _, data) in &append_ids {
        let id = client
            .submit_get_range_replicated(1, 600 + *i, 0, data.len() as u32, &rep32, t0)
            .expect("submit_get_range_replicated");
        range_ids.push((*i, id, data.clone()));
    }
    let done = drain_all(&mut client, range_ids.len(), Duration::from_secs(5));
    for (i, id, expected) in &range_ids {
        match done.get(id) {
            Some(AsyncSnodeOutcome::GetOk { data }) => assert_eq!(data, expected, "chunk {i}"),
            other => panic!("unexpected GET_RANGE outcome for chunk {i}: {other:?}"),
        }
    }
}
