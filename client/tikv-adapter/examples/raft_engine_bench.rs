//! Release benchmark for real `raft_engine::Engine` backed by `MorzeRaftFs`
//! against 1 `cnode` + 3 `snode` (`--mem`) + 1 `lfsnode`.

use std::any::Any;
use std::net::{SocketAddr, UdpSocket};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cnode::map::{PoolPolicy, ProtectionSpec};
use cnode_server::node::{CnodeConfig, CnodeServer};
use cnode::wire::{Anchor, AnchorPeer};
use diskio::FlushPolicy;
use lfsnode::server::{LfsConfig, LfsServer};
use morze_cnode_client::CnodeClient;
use morze_fs_client::FsClientPool;
use morze_tikv_adapter::MorzeRaftFs;
use protobuf::reflect::MessageDescriptor;
use protobuf::{
    Clear, CodedInputStream, CodedOutputStream, Message, ProtobufResult, UnknownFields,
};
use raft_engine::{Config, Engine, LogBatch, MessageExt, ReadableSize};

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
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let repo_root = manifest_dir.parent().unwrap().parent().unwrap();
    repo_root.join("target").join("release").join(name)
}

fn unique_tmp_dir(prefix: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("{prefix}_{}_{}", std::process::id(), nanos));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[derive(Clone, Default, PartialEq, Debug)]
struct BenchEntry {
    index: u64,
    term: u64,
    data: Vec<u8>,
    unknown_fields: UnknownFields,
    cached_size: protobuf::CachedSize,
}

impl Message for BenchEntry {
    fn is_initialized(&self) -> bool {
        true
    }

    fn merge_from(&mut self, is: &mut CodedInputStream<'_>) -> ProtobufResult<()> {
        while !is.eof()? {
            let (field_number, wire_type) = is.read_tag_unpack()?;
            match field_number {
                1 => self.index = is.read_uint64()?,
                2 => self.term = is.read_uint64()?,
                3 => self.data = is.read_bytes()?,
                _ => {
                    protobuf::rt::read_unknown_or_skip_group(
                        field_number,
                        wire_type,
                        is,
                        self.mut_unknown_fields(),
                    )?;
                }
            }
        }
        Ok(())
    }

    fn compute_size(&self) -> u32 {
        let mut my_size = 0u32;
        if self.index != 0 {
            my_size += protobuf::rt::value_size(
                1,
                self.index,
                protobuf::wire_format::WireTypeVarint,
            );
        }
        if self.term != 0 {
            my_size += protobuf::rt::value_size(
                2,
                self.term,
                protobuf::wire_format::WireTypeVarint,
            );
        }
        if !self.data.is_empty() {
            my_size += protobuf::rt::bytes_size(3, &self.data);
        }
        my_size += protobuf::rt::unknown_fields_size(self.get_unknown_fields());
        self.cached_size.set(my_size);
        my_size
    }

    fn write_to_with_cached_sizes(&self, os: &mut CodedOutputStream<'_>) -> ProtobufResult<()> {
        if self.index != 0 {
            os.write_uint64(1, self.index)?;
        }
        if self.term != 0 {
            os.write_uint64(2, self.term)?;
        }
        if !self.data.is_empty() {
            os.write_bytes(3, &self.data)?;
        }
        os.write_unknown_fields(self.get_unknown_fields())?;
        Ok(())
    }

    fn get_cached_size(&self) -> u32 {
        self.cached_size.get()
    }

    fn get_unknown_fields(&self) -> &UnknownFields {
        &self.unknown_fields
    }

    fn mut_unknown_fields(&mut self) -> &mut UnknownFields {
        &mut self.unknown_fields
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }

    fn descriptor(&self) -> &'static MessageDescriptor {
        unimplemented!("descriptor not used by raft-engine")
    }

    fn descriptor_static() -> &'static MessageDescriptor {
        unimplemented!("descriptor not used by raft-engine")
    }

    fn new() -> Self {
        Self::default()
    }

    fn default_instance() -> &'static Self {
        static INST: protobuf::rt::LazyV2<BenchEntry> = protobuf::rt::LazyV2::INIT;
        INST.get(Self::default)
    }
}

impl Clear for BenchEntry {
    fn clear(&mut self) {
        self.index = 0;
        self.term = 0;
        self.data.clear();
        self.unknown_fields.clear();
    }
}

struct BenchEntryExt;

impl MessageExt for BenchEntryExt {
    type Entry = BenchEntry;

    fn index(e: &Self::Entry) -> u64 {
        e.index
    }
}

fn percentile_us(sorted_us: &[f64], p: f64) -> f64 {
    if sorted_us.is_empty() {
        return 0.0;
    }
    let idx = ((sorted_us.len() as f64 - 1.0) * p).round() as usize;
    sorted_us[idx.min(sorted_us.len() - 1)]
}

fn main() {
    let snode_bin = bin_path("snode");
    assert!(
        snode_bin.exists(),
        "build snode release binary first: {}",
        snode_bin.display()
    );

    let tmp_dir = unique_tmp_dir("morze_raft_bench");
    let raft_dir = tmp_dir.join("raftlog");

    // 1. Spawn 1 CnodeServer.
    let cnode_port = free_udp_port();
    let anchor = Anchor {
        cluster_uuid: 0xB34C_0001_0002_0003,
        peers: vec![AnchorPeer {
            id: 1,
            addr: format!("127.0.0.1:{cnode_port}"),
        }],
        auth_token: None,
    };
    let anchor_path = tmp_dir.join("anchor.json");
    anchor.save(&anchor_path).expect("save anchor.json");

    let cnode_addr: SocketAddr = anchor.peers[0].addr.parse().unwrap();
    let mut cnode_handle = CnodeServer::spawn(CnodeConfig::new(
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

    // 2. Spawn 3 RAM-backed snode processes across 3 racks.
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

    // 3. Create pool 1 (Replicate 3/2, rack domain).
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
        .create_pool(1, "raft-bench-pool".to_string(), policy, 64)
        .expect("create pool 1");

    // 4. Spawn 1 LfsServer and initialize root.
    let lfs_addr: SocketAddr = format!("127.0.0.1:{}", free_udp_port()).parse().unwrap();
    let mut lfs = LfsServer::spawn(LfsConfig::new(1, anchor.clone(), lfs_addr))
        .expect("spawn lfsnode 1");

    let pool = Arc::new(FsClientPool::from_anchor(anchor.clone(), 4));
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(nodes) = pool.with_client(|c| c.discover_nodes()) {
            if !nodes.is_empty() {
                break;
            }
        }
        assert!(Instant::now() < deadline, "lfsnode failed to register");
        std::thread::sleep(Duration::from_millis(50));
    }
    pool.with_client(|c| c.init_root(1)).expect("init_root");

    // 5. Benchmark synced Multi-Raft LogBatch writes across 16 Regions.
    let num_regions = 16u64;
    let payload_size = 4096usize;
    let warmup_batches = 64u64;
    let measure_batches = 1000u64;
    let payload = vec![0xABu8; payload_size];

    let cfg = Config {
        dir: raft_dir.to_str().unwrap().to_string(),
        target_file_size: ReadableSize::mb(16),
        purge_threshold: ReadableSize::mb(128),
        batch_compression_threshold: ReadableSize::kb(0),
        ..Default::default()
    };

    let morze_fs = Arc::new(MorzeRaftFs::new(Arc::clone(&pool)));
    let engine = Arc::new(
        Engine::open_with_file_system(cfg, morze_fs)
            .expect("open raft-engine with MorzeRaftFs"),
    );

    let mut next_idx = vec![1u64; num_regions as usize];

    for b in 0..warmup_batches {
        let r = (b % num_regions) as usize;
        let idx = next_idx[r];
        next_idx[r] += 1;
        let entry = BenchEntry {
            index: idx,
            term: 1,
            data: payload.clone(),
            ..Default::default()
        };
        let mut batch = LogBatch::with_capacity(2);
        batch
            .add_entries::<BenchEntryExt>((r + 1) as u64, &[entry])
            .expect("add_entries");
        engine.write(&mut batch, true).expect("warmup write");
    }

    let mut latencies_us = Vec::with_capacity(measure_batches as usize);
    let mut total_bytes = 0usize;
    let start = Instant::now();

    for b in 0..measure_batches {
        let r = (b % num_regions) as usize;
        let idx = next_idx[r];
        next_idx[r] += 1;
        let entry = BenchEntry {
            index: idx,
            term: 1,
            data: payload.clone(),
            ..Default::default()
        };
        let mut batch = LogBatch::with_capacity(2);
        batch
            .add_entries::<BenchEntryExt>((r + 1) as u64, &[entry])
            .expect("add_entries");
        let t0 = Instant::now();
        let written = engine.write(&mut batch, true).expect("bench write");
        let dt = t0.elapsed();
        latencies_us.push(dt.as_secs_f64() * 1_000_000.0);
        total_bytes += written;
    }

    let elapsed = start.elapsed().as_secs_f64();
    latencies_us.sort_by(|a, b| a.partial_cmp(b).unwrap());

    let ops_per_sec = measure_batches as f64 / elapsed;
    let mb_per_sec = (total_bytes as f64 / (1024.0 * 1024.0)) / elapsed;
    let p50_us = percentile_us(&latencies_us, 0.50);
    let p99_us = percentile_us(&latencies_us, 0.99);

    println!("=== raft-engine + MorzeRaftFs benchmark (1 thread) ===");
    println!("regions:          {num_regions}");
    println!("payload_bytes:    {payload_size}");
    println!("batches:          {measure_batches}");
    println!("total_bytes:      {total_bytes}");
    println!("elapsed_s:        {elapsed:.3}");
    println!("ops/s:            {ops_per_sec:.1}");
    println!("MB/s:             {mb_per_sec:.2}");
    println!("p50_us:           {p50_us:.1}");
    println!("p99_us:           {p99_us:.1}");

    // 6. Benchmark 8-thread concurrent synced LogBatch writes (PipeLog group commit).
    let num_threads = 8usize;
    let batches_per_thread = 500u64;
    let total_mt_batches = batches_per_thread * num_threads as u64;
    let barrier = Arc::new(std::sync::Barrier::new(num_threads));
    let mut handles = Vec::with_capacity(num_threads);

    let mt_start = Instant::now();
    for t in 0..num_threads {
        let eng = Arc::clone(&engine);
        let bar = Arc::clone(&barrier);
        let p = payload.clone();
        let region_a = (t * 2 + 1) as u64;
        let region_b = (t * 2 + 2) as u64;
        let mut idx_a = next_idx[(region_a - 1) as usize];
        let mut idx_b = next_idx[(region_b - 1) as usize];
        handles.push(std::thread::spawn(move || {
            let mut lats = Vec::with_capacity(batches_per_thread as usize);
            let mut bytes = 0usize;
            bar.wait();
            for b in 0..batches_per_thread {
                let (region, idx) = if b % 2 == 0 {
                    let i = idx_a;
                    idx_a += 1;
                    (region_a, i)
                } else {
                    let i = idx_b;
                    idx_b += 1;
                    (region_b, i)
                };
                let entry = BenchEntry {
                    index: idx,
                    term: 1,
                    data: p.clone(),
                    ..Default::default()
                };
                let mut batch = LogBatch::with_capacity(2);
                batch
                    .add_entries::<BenchEntryExt>(region, &[entry])
                    .expect("add_entries");
                let t0 = Instant::now();
                let written = eng.write(&mut batch, true).expect("mt bench write");
                let dt = t0.elapsed();
                lats.push(dt.as_secs_f64() * 1_000_000.0);
                bytes += written;
            }
            (lats, bytes)
        }));
    }

    let mut mt_latencies_us = Vec::with_capacity(total_mt_batches as usize);
    let mut mt_total_bytes = 0usize;
    for h in handles {
        let (mut lats, bytes) = h.join().expect("bench worker thread panicked");
        mt_latencies_us.append(&mut lats);
        mt_total_bytes += bytes;
    }
    let mt_elapsed = mt_start.elapsed().as_secs_f64();
    mt_latencies_us.sort_by(|a, b| a.partial_cmp(b).unwrap());

    let mt_ops_per_sec = total_mt_batches as f64 / mt_elapsed;
    let mt_mb_per_sec = (mt_total_bytes as f64 / (1024.0 * 1024.0)) / mt_elapsed;
    let mt_p50_us = percentile_us(&mt_latencies_us, 0.50);
    let mt_p99_us = percentile_us(&mt_latencies_us, 0.99);

    println!("=== raft-engine + MorzeRaftFs benchmark (8 threads, group commit) ===");
    println!("threads:          {num_threads}");
    println!("regions:          {num_regions}");
    println!("payload_bytes:    {payload_size}");
    println!("batches:          {total_mt_batches}");
    println!("total_bytes:      {mt_total_bytes}");
    println!("elapsed_s:        {mt_elapsed:.3}");
    println!("ops/s:            {mt_ops_per_sec:.1}");
    println!("MB/s:             {mt_mb_per_sec:.2}");
    println!("p50_us:           {mt_p50_us:.1}");
    println!("p99_us:           {mt_p99_us:.1}");

    drop(engine);
    lfs.join();
    drop(snodes);
    cnode_handle.stop();
    cnode_handle.join();
    let _ = std::fs::remove_dir_all(&tmp_dir);
}
