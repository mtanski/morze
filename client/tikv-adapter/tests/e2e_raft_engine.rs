//! End-to-end test running real upstream `raft_engine::Engine` on top of
//! `MorzeRaftFs` against 1 `cnode` + 3 `snode` (`--mem`) + 1 `lfsnode`.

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
    let key = format!("MORZE_{}_BIN", name.to_uppercase().replace('-', "_"));
    if let Ok(p) = std::env::var(&key) {
        if !p.is_empty() {
            return PathBuf::from(p);
        }
    }
    if name == "morze-ctl" {
        if let Ok(p) = std::env::var("MORZE_CTL_BIN") {
            if !p.is_empty() {
                return PathBuf::from(p);
            }
        }
    }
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

/// Minimal protobuf message representing a Raft log entry for `raft-engine`.
#[derive(Clone, Default, PartialEq, Debug)]
struct TestEntry {
    index: u64,
    term: u64,
    data: Vec<u8>,
    unknown_fields: UnknownFields,
    cached_size: protobuf::CachedSize,
}

impl Message for TestEntry {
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
        static INST: protobuf::rt::LazyV2<TestEntry> = protobuf::rt::LazyV2::INIT;
        INST.get(Self::default)
    }
}

impl Clear for TestEntry {
    fn clear(&mut self) {
        self.index = 0;
        self.term = 0;
        self.data.clear();
        self.unknown_fields.clear();
    }
}

struct TestEntryExt;

impl MessageExt for TestEntryExt {
    type Entry = TestEntry;

    fn index(e: &Self::Entry) -> u64 {
        e.index
    }
}

fn entry_payload(region: u64, index: u64) -> Vec<u8> {
    let mut out = vec![0u8; 256];
    for (i, b) in out.iter_mut().enumerate() {
        *b = ((region.wrapping_mul(31) ^ index.wrapping_mul(17) ^ (i as u64).wrapping_mul(13))
            & 0xFF) as u8;
    }
    out
}

#[test]
fn e2e_raft_engine_cold_reopen_16_regions() {
    let snode_bin = bin_path("snode");
    assert!(
        snode_bin.exists(),
        "build snode release binary first: {}",
        snode_bin.display()
    );

    let tmp_dir = unique_tmp_dir("morze_raft_e2e");
    let raft_dir = tmp_dir.join("raftlog");

    // 1. Spawn 1 CnodeServer.
    let cnode_port = free_udp_port();
    let anchor = Anchor {
        cluster_uuid: 0x1234_5678_9ABC_DEF0,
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
        .create_pool(1, "raft-pool".to_string(), policy, 64)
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

    // 5. Open raft-engine backed by MorzeRaftFs and write 256 Multi-Raft LogBatches across 16 Regions.
    let num_regions = 16u64;
    let batches_per_region = 16u64; // 16 * 16 = 256 synced LogBatches
    let entries_per_batch = 2u64;
    let total_batches = num_regions * batches_per_region;

    let cfg = Config {
        dir: raft_dir.to_str().unwrap().to_string(),
        target_file_size: ReadableSize::kb(256),
        purge_threshold: ReadableSize::mb(64),
        batch_compression_threshold: ReadableSize::kb(0),
        ..Default::default()
    };

    {
        let morze_fs = Arc::new(MorzeRaftFs::new(Arc::clone(&pool)));
        let engine = Engine::open_with_file_system(cfg.clone(), morze_fs)
            .expect("open raft-engine with MorzeRaftFs");

        for b in 0..total_batches {
            let region = (b % num_regions) + 1;
            let base_idx = (b / num_regions) * entries_per_batch + 1;
            let mut entries = Vec::with_capacity(entries_per_batch as usize);
            for j in 0..entries_per_batch {
                let idx = base_idx + j;
                entries.push(TestEntry {
                    index: idx,
                    term: 1 + (b / num_regions),
                    data: entry_payload(region, idx),
                    ..Default::default()
                });
            }
            let mut batch = LogBatch::with_capacity(4);
            batch
                .add_entries::<TestEntryExt>(region, &entries)
                .expect("add_entries");
            let state_key = b"last_index".to_vec();
            let last_idx = base_idx + entries_per_batch - 1;
            batch
                .put(region, state_key, last_idx.to_le_bytes().to_vec())
                .expect("put state");
            engine.write(&mut batch, true).expect("synced write");
        }

        // Verify live reads before drop.
        for region in 1..=num_regions {
            let expected_last = batches_per_region * entries_per_batch;
            assert_eq!(engine.first_index(region), Some(1));
            assert_eq!(engine.last_index(region), Some(expected_last));
            let e = engine
                .get_entry::<TestEntryExt>(region, expected_last)
                .expect("get_entry")
                .expect("entry present");
            assert_eq!(e.data, entry_payload(region, expected_last));
        }

        drop(engine);
    }

    // Confirm local stub .raftlog files are 0 bytes (all Raft log data lives in Morze).
    let mut stub_count = 0usize;
    for entry in std::fs::read_dir(&raft_dir).expect("read_dir raft_dir") {
        let entry = entry.unwrap();
        let name = entry.file_name().to_string_lossy().to_string();
        if name.ends_with(".raftlog") {
            let meta = entry.metadata().unwrap();
            assert_eq!(
                meta.len(),
                0,
                "local stub {name} must stay 0 bytes, got {}",
                meta.len()
            );
            stub_count += 1;
        }
    }
    assert!(stub_count > 0, "expected at least one .raftlog stub file");

    // 6. Cold reopen with a brand-new FsClientPool and MorzeRaftFs.
    let fresh_pool = Arc::new(FsClientPool::from_anchor(anchor.clone(), 4));
    let fresh_fs = Arc::new(MorzeRaftFs::new(fresh_pool));
    let reopened = Engine::open_with_file_system(cfg, fresh_fs)
        .expect("cold reopen raft-engine with fresh MorzeRaftFs");

    let expected_last = batches_per_region * entries_per_batch;
    for region in 1..=num_regions {
        assert_eq!(reopened.first_index(region), Some(1), "region {region}");
        assert_eq!(
            reopened.last_index(region),
            Some(expected_last),
            "region {region}"
        );
        let state_bytes = reopened
            .get(region, b"last_index")
            .expect("recovered state key");
        assert_eq!(state_bytes, expected_last.to_le_bytes().to_vec());

        for idx in 1..=expected_last {
            let e = reopened
                .get_entry::<TestEntryExt>(region, idx)
                .expect("get_entry after reopen")
                .unwrap_or_else(|| panic!("missing region={region} idx={idx}"));
            assert_eq!(e.index, idx);
            assert_eq!(
                e.data,
                entry_payload(region, idx),
                "payload mismatch region={region} idx={idx}"
            );
        }
    }

    drop(reopened);
    lfs.join();
    drop(snodes);
    cnode_handle.stop();
    cnode_handle.join();
    let _ = std::fs::remove_dir_all(&tmp_dir);
}
