//! Release benchmark for `morze-log` Layer 1 (`CnodeManifestStore` + `SnodeLogStore`).

use std::net::{SocketAddr, UdpSocket};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cnode::map::{PoolPolicy, ProtectionSpec};
use cnode::wire::{Anchor, AnchorPeer};
use cnode_server::node::{CnodeConfig, CnodeServer};
use diskio::FlushPolicy;
use morze_cnode_client::CnodeClient;
use morze_log::{
    CnodeManifestStore, LogConfig, LogReader, LogWriter, SnodeLogStore, DEFAULT_MAX_RPC_BYTES,
    DEFAULT_MAX_SEGMENT_BYTES,
};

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
    let debug = repo_root.join("target").join("debug").join(name);
    let release = repo_root.join("target").join("release").join(name);
    match (
        std::fs::metadata(&debug).and_then(|m| m.modified()).ok(),
        std::fs::metadata(&release).and_then(|m| m.modified()).ok(),
    ) {
        (Some(d), Some(r)) if d >= r => debug,
        (Some(_), None) => debug,
        _ => release,
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn percentile_ms(samples_ms: &mut [f64], p: f64) -> f64 {
    if samples_ms.is_empty() {
        return 0.0;
    }
    samples_ms.sort_by(|a, b| a.total_cmp(b));
    let idx = ((samples_ms.len() - 1) as f64 * p).round() as usize;
    samples_ms[idx.min(samples_ms.len() - 1)]
}

fn main() {
    let snode_bin = bin_path("snode");
    assert!(
        snode_bin.exists(),
        "build snode release binary first: {}",
        snode_bin.display()
    );

    let tmp_dir = std::env::temp_dir().join(format!(
        "morze_log_bench_{}_{}",
        std::process::id(),
        now_ms()
    ));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).unwrap();

    let cnode_port = free_udp_port();
    let anchor = Anchor {
        cluster_uuid: 0xBEEF_1060_0001_0002,
        peers: vec![AnchorPeer {
            id: 1,
            addr: format!("127.0.0.1:{cnode_port}"),
            raft_secret: None,
        }],
        auth_token: Some("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".into()),
        raft_token: None,
    };
    let anchor_path = tmp_dir.join("anchor.json");
    anchor.save(&anchor_path).expect("save anchor.json");

    let cnode_addr: SocketAddr = anchor.peers[0].addr.parse().unwrap();
    let mut cnode = CnodeServer::spawn(CnodeConfig::new(
        1,
        anchor.clone(),
        tmp_dir.join("cnode-1.redb"),
        cnode_addr,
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
        std::thread::sleep(Duration::from_millis(50));
    }

    let mut snodes = ChildGuard(Vec::new());
    for i in 1..=3u64 {
        let port = free_udp_port();
        let child = Command::new(&snode_bin)
            .args([
                "--bind-ip",
                "127.0.0.1",
                "--port",
                &port.to_string(),
                "--lanes",
                "1",
                "--mem",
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
        std::thread::sleep(Duration::from_millis(100));
    }

    let rep32 = ProtectionSpec::Replicate { n: 3, w: 2 };
    let rep33 = ProtectionSpec::Replicate { n: 3, w: 3 };
    let policy = PoolPolicy {
        device_class: None,
        failure_domain_level: "rack".to_string(),
        flush_policy: FlushPolicy::Fsync,
        default_protection: rep32,
        allowed_protections: vec![rep32, rep33],
        max_bytes: None,
        domain_constraints: Vec::new(),
        is_meta: false,
    };
    cnode_client
        .create_pool(1, "bench-pool".to_string(), policy, 64)
        .expect("create pool 1");

    let payload = vec![0xABu8; 128];
    let batch_payloads: Vec<&[u8]> = vec![payload.as_slice(); 100];

    let mut manifest_store =
        CnodeManifestStore::from_anchor(&anchor).expect("cnode manifest store");
    let mut chunk_store =
        SnodeLogStore::from_anchor(&anchor, rep32).expect("snode chunk store");

    let cfg = LogConfig {
        pool_id: 1,
        protection: rep32,
        max_segment_bytes: DEFAULT_MAX_SEGMENT_BYTES,
        max_rpc_bytes: DEFAULT_MAX_RPC_BYTES,
    };

    println!(
        "{:<42} {:>12} {:>10} {:>10} {:>10}",
        "Workload", "ops/s", "MB/s", "p50 (ms)", "p99 (ms)"
    );
    println!("{}", "-".repeat(88));

    {
        let mut w = LogWriter::open(
            "bench-w2-single",
            1,
            cfg.clone(),
            60_000,
            now_ms(),
            &mut manifest_store,
            &mut chunk_store,
        )
        .expect("open w2 single");
        w.append(&payload, &mut manifest_store, &mut chunk_store)
            .expect("warmup");

        let ops = 200usize;
        let mut lats = Vec::with_capacity(ops);
        let t0 = Instant::now();
        for _ in 0..ops {
            let s = Instant::now();
            w.append(&payload, &mut manifest_store, &mut chunk_store)
                .expect("w2 append");
            lats.push(s.elapsed().as_secs_f64() * 1000.0);
        }
        let elapsed = t0.elapsed().as_secs_f64();
        let ops_s = ops as f64 / elapsed;
        let mb_s = (ops * payload.len()) as f64 / (1024.0 * 1024.0) / elapsed;
        let p50 = percentile_ms(&mut lats, 0.50);
        let p99 = percentile_ms(&mut lats, 0.99);
        println!(
            "{:<42} {:>12.1} {:>10.2} {:>10.3} {:>10.3}",
            "W=2 single-record (200 ops, 128B)", ops_s, mb_s, p50, p99
        );
        let _ = w.close(&mut manifest_store, &mut chunk_store);
    }

    let batch_log = "bench-w2-batch100";
    {
        let mut w = LogWriter::open(
            batch_log,
            1,
            cfg.clone(),
            60_000,
            now_ms(),
            &mut manifest_store,
            &mut chunk_store,
        )
        .expect("open w2 batch");
        let batches = 20usize;
        let total_records = batches * 100;
        let mut lats = Vec::with_capacity(batches);
        let t0 = Instant::now();
        for _ in 0..batches {
            let s = Instant::now();
            w.append_batch(&batch_payloads, &mut manifest_store, &mut chunk_store)
                .expect("w2 batch");
            lats.push(s.elapsed().as_secs_f64() * 1000.0);
        }
        let elapsed = t0.elapsed().as_secs_f64();
        let rec_s = total_records as f64 / elapsed;
        let mb_s = (total_records * payload.len()) as f64 / (1024.0 * 1024.0) / elapsed;
        let p50 = percentile_ms(&mut lats, 0.50);
        let p99 = percentile_ms(&mut lats, 0.99);
        println!(
            "{:<42} {:>12.1} {:>10.2} {:>10.3} {:>10.3}",
            "W=2 batch-100 (2,000 rec, 128B)", rec_s, mb_s, p50, p99
        );
        let _ = w.close(&mut manifest_store, &mut chunk_store);
    }

    {
        chunk_store.set_protection(rep33);
        let mut w3_cfg = cfg.clone();
        w3_cfg.protection = rep33;
        let mut w = LogWriter::open(
            "bench-w3-single",
            1,
            w3_cfg,
            60_000,
            now_ms(),
            &mut manifest_store,
            &mut chunk_store,
        )
        .expect("open w3 single");
        w.append(&payload, &mut manifest_store, &mut chunk_store)
            .expect("warmup");

        let ops = 200usize;
        let mut lats = Vec::with_capacity(ops);
        let t0 = Instant::now();
        for _ in 0..ops {
            let s = Instant::now();
            w.append(&payload, &mut manifest_store, &mut chunk_store)
                .expect("w3 append");
            lats.push(s.elapsed().as_secs_f64() * 1000.0);
        }
        let elapsed = t0.elapsed().as_secs_f64();
        let ops_s = ops as f64 / elapsed;
        let mb_s = (ops * payload.len()) as f64 / (1024.0 * 1024.0) / elapsed;
        let p50 = percentile_ms(&mut lats, 0.50);
        let p99 = percentile_ms(&mut lats, 0.99);
        println!(
            "{:<42} {:>12.1} {:>10.2} {:>10.3} {:>10.3}",
            "W=3 single-record (200 ops, 128B)", ops_s, mb_s, p50, p99
        );
        let _ = w.close(&mut manifest_store, &mut chunk_store);
    }

    {
        chunk_store.set_protection(rep32);
        let reader = LogReader::open(batch_log, DEFAULT_MAX_RPC_BYTES, &manifest_store)
            .expect("open reader");
        let t0 = Instant::now();
        let records = reader
            .read_from(0, 2_000, &chunk_store)
            .expect("sequential read");
        let elapsed = t0.elapsed().as_secs_f64();
        assert_eq!(records.len(), 2_000);
        let rec_s = records.len() as f64 / elapsed;
        let mb_s = (records.len() * payload.len()) as f64 / (1024.0 * 1024.0) / elapsed;
        let total_ms = elapsed * 1000.0;
        println!(
            "{:<42} {:>12.1} {:>10.2} {:>10.3} {:>10.3}",
            "LogReader catch-up (2,000 rec)", rec_s, mb_s, total_ms, total_ms
        );
    }

    let payload_4k = vec![0xCDu8; 4096];
    let batch_4k: Vec<&[u8]> = vec![payload_4k.as_slice(); 100];
    {
        let mut w = LogWriter::open(
            "bench-w2-batch100-4k",
            1,
            cfg.clone(),
            60_000,
            now_ms(),
            &mut manifest_store,
            &mut chunk_store,
        )
        .expect("open w2 batch 4k");
        let batches = 20usize;
        let total_records = batches * 100;
        let mut lats = Vec::with_capacity(batches);
        let t0 = Instant::now();
        for _ in 0..batches {
            let s = Instant::now();
            w.append_batch(&batch_4k, &mut manifest_store, &mut chunk_store)
                .expect("w2 batch 4k");
            lats.push(s.elapsed().as_secs_f64() * 1000.0);
        }
        let elapsed = t0.elapsed().as_secs_f64();
        let rec_s = total_records as f64 / elapsed;
        let mb_s = (total_records * payload_4k.len()) as f64 / (1024.0 * 1024.0) / elapsed;
        let p50 = percentile_ms(&mut lats, 0.50);
        let p99 = percentile_ms(&mut lats, 0.99);
        println!(
            "{:<42} {:>12.1} {:>10.2} {:>10.3} {:>10.3}",
            "W=2 batch-100 (2,000 rec, 4 KiB)", rec_s, mb_s, p50, p99
        );
        let _ = w.close(&mut manifest_store, &mut chunk_store);
    }

    {
        let rounds = 100usize;
        let width = 8usize;
        let total_ops = rounds * width;
        let chunk_ids: Vec<u128> = (1..=width as u128)
            .map(|i| 0x5000_0000_0000_0000u128 + i)
            .collect();
        let mut offsets = vec![0u64; width];
        let mut lats = Vec::with_capacity(rounds);

        let client = chunk_store.client_mut();
        let warmup_ops: Vec<(u32, u128, u64, &[u8])> = chunk_ids
            .iter()
            .zip(offsets.iter())
            .map(|(&cid, &off)| (1u32, cid, off, payload_4k.as_slice()))
            .collect();
        let lens = client
            .append_pipelined(&warmup_ops, &rep32)
            .expect("warmup pipelined");
        offsets = lens;

        let t0 = Instant::now();
        for _ in 0..rounds {
            let ops: Vec<(u32, u128, u64, &[u8])> = chunk_ids
                .iter()
                .zip(offsets.iter())
                .map(|(&cid, &off)| (1u32, cid, off, payload_4k.as_slice()))
                .collect();
            let s = Instant::now();
            let lens = client
                .append_pipelined(&ops, &rep32)
                .expect("pipelined append");
            lats.push(s.elapsed().as_secs_f64() * 1000.0);
            offsets = lens;
        }
        let elapsed = t0.elapsed().as_secs_f64();
        let ops_s = total_ops as f64 / elapsed;
        let mb_s = (total_ops * payload_4k.len()) as f64 / (1024.0 * 1024.0) / elapsed;
        let p50 = percentile_ms(&mut lats, 0.50);
        let p99 = percentile_ms(&mut lats, 0.99);
        println!(
            "{:<42} {:>12.1} {:>10.2} {:>10.3} {:>10.3}",
            "W=2 pipelined-8 (800 ops, 4 KiB)", ops_s, mb_s, p50, p99
        );
    }

    drop(snodes);
    cnode.stop();
    cnode.join();
    let _ = std::fs::remove_dir_all(&tmp_dir);
}
