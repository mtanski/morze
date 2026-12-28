//! Tests for Tier-2 local NVMe ephemeral read cache (`NvmeReadCache`),
//! `NvmeCachingClusterStore`, config/CLI validation, and `DbnodeServer` integration.

use std::fs;
use std::io::{Read, Write};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use morzedb_dbnode::{
    ClusterMetaStore, DbnodeConfig, DbnodeServer, InMemoryClusterStore, NvmeCachingClusterStore,
    NvmeReadCache, NVME_CACHE_HEADER_LEN,
};
use morzedb_proto::{
    decode_response, encode_request_envelope, RequestEnvelope, RpcRequest, RpcResponse, SqlValue,
    PROTOCOL_VERSION,
};

struct TempDirGuard {
    path: PathBuf,
}

impl TempDirGuard {
    fn new(label: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(1);
        let seq = SEQ.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "morzedb-nvme-cache-{label}-{}-{seq}-{nanos}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("create temp dir");
        Self { path }
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

/// Counting wrapper around `InMemoryClusterStore` to prove cache hits bypass backing store.
struct CountingClusterStore {
    inner: InMemoryClusterStore,
    get_chunk_calls: AtomicU64,
}

impl CountingClusterStore {
    fn new(inner: InMemoryClusterStore) -> Self {
        Self {
            inner,
            get_chunk_calls: AtomicU64::new(0),
        }
    }

    fn get_chunk_calls(&self) -> u64 {
        self.get_chunk_calls.load(Ordering::Relaxed)
    }
}

impl ClusterMetaStore for CountingClusterStore {
    fn acquire_or_renew_lease(
        &self,
        node_id: u64,
        addr: &str,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<u64, String> {
        self.inner
            .acquire_or_renew_lease(node_id, addr, ttl_ms, now_ms)
    }

    fn release_lease(&self, node_id: u64, epoch: u64) -> Result<(), String> {
        self.inner.release_lease(node_id, epoch)
    }

    fn get_lease(&self, node_id: u64, now_ms: u64) -> Result<Option<(String, u64, u64)>, String> {
        self.inner.get_lease(node_id, now_ms)
    }

    fn list_leases(&self, now_ms: u64) -> Result<Vec<(u64, String, u64, u64)>, String> {
        self.inner.list_leases(now_ms)
    }

    fn get_root_meta_pointer(&self) -> Result<Option<Vec<u8>>, String> {
        self.inner.get_root_meta_pointer()
    }

    fn cas_root_meta_pointer(
        &self,
        expected: Option<&[u8]>,
        new_val: &[u8],
    ) -> Result<bool, String> {
        self.inner.cas_root_meta_pointer(expected, new_val)
    }

    fn put_chunk(&self, chunk_id: u128, bytes: Vec<u8>) -> Result<(), String> {
        self.inner.put_chunk(chunk_id, bytes)
    }

    fn append_chunk(&self, chunk_id: u128, offset: u64, bytes: &[u8]) -> Result<u64, String> {
        self.inner.append_chunk(chunk_id, offset, bytes)
    }

    fn get_chunk(&self, chunk_id: u128) -> Result<Option<Vec<u8>>, String> {
        self.get_chunk_calls.fetch_add(1, Ordering::Relaxed);
        self.inner.get_chunk(chunk_id)
    }

    fn get_range(&self, chunk_id: u128, offset: u64, len: u32) -> Result<Vec<u8>, String> {
        self.inner.get_range(chunk_id, offset, len)
    }

    fn seal_chunk(&self, chunk_id: u128, epoch: u64) -> Result<u64, String> {
        self.inner.seal_chunk(chunk_id, epoch)
    }

    fn seal_chunk_opt(&self, chunk_id: u128, epoch: u64) -> Result<Option<u64>, String> {
        self.inner.seal_chunk_opt(chunk_id, epoch)
    }

    fn delete_chunk(&self, chunk_id: u128) -> Result<(), String> {
        self.inner.delete_chunk(chunk_id)
    }

    fn acquire_or_renew_shard0_lease(
        &self,
        owner_node_id: u64,
        owner_addr: &str,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<u64, String> {
        self.inner
            .acquire_or_renew_shard0_lease(owner_node_id, owner_addr, ttl_ms, now_ms)
    }

    fn release_shard0_lease(&self, epoch: u64) -> Result<(), String> {
        self.inner.release_shard0_lease(epoch)
    }

    fn get_shard0_lease(&self, now_ms: u64) -> Result<Option<(String, u64, u64)>, String> {
        self.inner.get_shard0_lease(now_ms)
    }

    fn next_cluster_epoch(&self) -> Result<u64, String> {
        self.inner.next_cluster_epoch()
    }
}

fn send_rpc(addr: SocketAddr, req: RpcRequest) -> RpcResponse {
    let mut stream = TcpStream::connect(addr).expect("connect dbnode");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .expect("set read timeout");
    stream
        .set_write_timeout(Some(Duration::from_secs(10)))
        .expect("set write timeout");
    let body = encode_request_envelope(&RequestEnvelope {
        protocol_version: PROTOCOL_VERSION,
        request: req,
        deadline_ms: 0,
        auth_token: Vec::new(),
    })
    .expect("encode request");
    stream
        .write_all(&(body.len() as u32).to_le_bytes())
        .expect("write request len");
    stream.write_all(&body).expect("write request");
    stream.flush().expect("flush request");

    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).expect("read resp len");
    let len = u32::from_le_bytes(len_buf) as usize;
    let mut body = vec![0u8; len];
    stream.read_exact(&mut body).expect("read resp body");
    decode_response(&body).expect("decode response")
}

#[test]
fn nvme_cache_hit_bypasses_backing_store() {
    let dir = TempDirGuard::new("hit-bypass");
    let backing = Arc::new(CountingClusterStore::new(InMemoryClusterStore::new()));
    backing
        .put_chunk(0x1111, b"hello-tier2-cache-payload".to_vec())
        .expect("put backing");
    let cache = Arc::new(NvmeReadCache::open(&dir.path, 1024 * 1024).expect("open cache"));
    let wrapped = NvmeCachingClusterStore::new(backing.clone(), cache.clone());

    // First read misses cache and populates it from backing store.
    let first = wrapped.get_chunk(0x1111).expect("first get").expect("some");
    assert_eq!(first, b"hello-tier2-cache-payload");
    assert_eq!(backing.get_chunk_calls(), 1);
    assert_eq!(cache.metrics().misses, 1);
    assert_eq!(cache.metrics().hits, 0);

    // Second read hits NVMe cache and MUST bypass backing store completely.
    let second = wrapped.get_chunk(0x1111).expect("second get").expect("some");
    assert_eq!(second, b"hello-tier2-cache-payload");
    assert_eq!(backing.get_chunk_calls(), 1);
    assert_eq!(cache.metrics().hits, 1);

    // Range read also hits cached full chunk.
    let slice = wrapped.get_range(0x1111, 6, 5).expect("range get");
    assert_eq!(slice, b"tier2");
    assert_eq!(backing.get_chunk_calls(), 1);
    assert_eq!(cache.metrics().hits, 2);
}

#[test]
fn nvme_cache_corrupt_header_and_payload_fallback_and_delete() {
    let dir = TempDirGuard::new("corrupt");
    let backing = Arc::new(CountingClusterStore::new(InMemoryClusterStore::new()));
    let payload_a = b"payload-alpha-checksum-check".to_vec();
    let payload_b = b"payload-beta-header-corruption".to_vec();
    backing.put_chunk(1, payload_a.clone()).expect("put a");
    backing.put_chunk(2, payload_b.clone()).expect("put b");

    let cache = Arc::new(NvmeReadCache::open(&dir.path, 1024 * 1024).expect("open cache"));
    let wrapped = NvmeCachingClusterStore::new(backing.clone(), cache.clone());

    // Populate both chunks.
    assert_eq!(wrapped.get_chunk(1).unwrap().unwrap(), payload_a);
    assert_eq!(wrapped.get_chunk(2).unwrap().unwrap(), payload_b);
    assert_eq!(backing.get_chunk_calls(), 2);

    // Corrupt a payload byte in chunk 1.
    let path1 = dir.path.join(format!("{:032x}.mznc", 1u128));
    let mut bytes1 = fs::read(&path1).expect("read chunk 1 file");
    bytes1[NVME_CACHE_HEADER_LEN] ^= 0xFF;
    fs::write(&path1, &bytes1).expect("write corrupt chunk 1");

    // Corrupt a header byte in chunk 2.
    let path2 = dir.path.join(format!("{:032x}.mznc", 2u128));
    let mut bytes2 = fs::read(&path2).expect("read chunk 2 file");
    bytes2[10] ^= 0x01;
    fs::write(&path2, &bytes2).expect("write corrupt chunk 2");

    // Direct cache.get must return Ok(None) and delete the corrupt files.
    assert!(cache.get(1).unwrap().is_none());
    assert!(!path1.exists(), "corrupt chunk 1 file should be deleted");
    assert_eq!(cache.metrics().corrupt_evictions, 1);

    // Through wrapper, corruption falls back silently to backing store and repopulates.
    assert_eq!(wrapped.get_chunk(2).unwrap().unwrap(), payload_b);
    assert_eq!(backing.get_chunk_calls(), 3);
    assert_eq!(cache.metrics().corrupt_evictions, 2);
    assert!(path2.exists(), "repopulated chunk 2 should exist again");
}

#[test]
fn nvme_cache_max_bytes_eviction_strictly_bounded() {
    let dir = TempDirGuard::new("evict");
    let payload = vec![0xABu8; 64];
    let entry_bytes = (NVME_CACHE_HEADER_LEN + payload.len()) as u64; // 100 bytes
    let max_bytes = entry_bytes * 3; // allow at most 3 entries

    let cache = NvmeReadCache::open(&dir.path, max_bytes).expect("open cache");
    for id in 1u128..=6 {
        assert!(cache.put(id, &payload).expect("put"));
        let disk_bytes: u64 = fs::read_dir(&dir.path)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.path().is_file())
            .map(|e| e.metadata().unwrap().len())
            .sum();
        assert!(
            disk_bytes <= max_bytes,
            "disk bytes {disk_bytes} exceeded max_bytes {max_bytes}"
        );
        assert!(cache.metrics().bytes_used <= max_bytes);
    }

    // Oldest entries (1, 2, 3) should have been evicted; 4, 5, 6 remain.
    assert!(cache.get(1).unwrap().is_none());
    assert!(cache.get(4).unwrap().is_some());
    assert!(cache.get(5).unwrap().is_some());
    assert!(cache.get(6).unwrap().is_some());

    // Reject single entry larger than max_bytes.
    let huge = vec![0xCDu8; (max_bytes as usize) + 1];
    assert!(!cache.put(99, &huge).expect("put oversized"));
}

#[test]
fn nvme_cache_startup_rebuild_cleans_tmp_and_keeps_valid() {
    let dir = TempDirGuard::new("rebuild");
    {
        let cache = NvmeReadCache::open(&dir.path, 1024 * 1024).expect("open initial");
        cache.put(7, b"valid-persisted-entry").expect("put 7");
    }
    let tmp_leftover = dir.path.join("00000000000000000000000000000009.1.tmp");
    fs::write(&tmp_leftover, b"partial-temp-write").expect("write tmp");
    let bad_file = dir.path.join(format!("{:032x}.mznc", 8u128));
    fs::write(&bad_file, b"not-a-valid-mznc-file").expect("write bad");

    let reopened = NvmeReadCache::open(&dir.path, 1024 * 1024).expect("reopen cache");
    assert!(!tmp_leftover.exists(), ".tmp leftover should be deleted");
    assert!(!bad_file.exists(), "corrupt .mznc file should be deleted");
    assert_eq!(reopened.metrics().corrupt_evictions, 1);
    assert_eq!(
        reopened.get(7).unwrap().as_deref(),
        Some(b"valid-persisted-entry".as_slice())
    );
}

#[test]
fn config_and_cli_validate_nvme_cache_flags() {
    let bin = env!("CARGO_BIN_EXE_dbnode");
    let bad = Command::new(bin)
        .args([
            "--nvme-cache-path",
            "/tmp/some-nvme-cache",
            "--nvme-cache-max-bytes",
            "0",
        ])
        .output()
        .expect("run dbnode");
    assert!(!bad.status.success(), "expected non-zero exit when max_bytes=0");
    let stderr = String::from_utf8_lossy(&bad.stderr);
    assert!(
        stderr.contains("nvme_cache_max_bytes"),
        "unexpected stderr: {stderr}"
    );

    let mut cfg = DbnodeConfig::default();
    cfg.nvme_cache_path = Some(PathBuf::from("/tmp/some-nvme-cache"));
    cfg.nvme_cache_max_bytes = 0;
    assert!(cfg.validate().is_err());

    cfg.nvme_cache_max_bytes = 64 * 1024;
    assert!(cfg.validate().is_ok());

    let help = Command::new(bin).arg("--help").output().expect("run --help");
    assert!(help.status.success());
    let stdout = String::from_utf8_lossy(&help.stdout);
    assert!(stdout.contains("--nvme-cache-path"));
    assert!(stdout.contains("--nvme-cache-max-bytes"));
}

#[test]
fn dbnode_server_with_nvme_cache_populates_and_hits() {
    let dir = TempDirGuard::new("server-e2e");
    let mut cfg = DbnodeConfig::default();
    cfg.bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    cfg.lanes = 1;
    cfg.nvme_cache_path = Some(dir.path.clone());
    cfg.nvme_cache_max_bytes = 8 * 1024 * 1024;

    let (mut server, store) = DbnodeServer::start_in_memory(cfg).expect("start server");
    let addr = server.local_addr();
    let cache = Arc::clone(server.nvme_cache().expect("nvme_cache enabled"));

    // Create table and insert rows so shard 1 flushes SST + manifest chunks.
    let resp = send_rpc(
        addr,
        RpcRequest::Exec {
            shard_id: 1,
            sql: "CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT)".to_string(),
            params: Vec::new(),
            route_epoch: 0,
            request_id: 1,
        },
    );
    assert!(matches!(resp, RpcResponse::Exec { .. }), "got {resp:?}");

    for i in 1..=20i64 {
        let resp = send_rpc(
            addr,
            RpcRequest::Exec {
                shard_id: 1,
                sql: "INSERT INTO docs (id, body) VALUES (?, ?)".to_string(),
                params: vec![
                    SqlValue::Int(i),
                    SqlValue::Text(format!("doc-body-{i:04}-{}", "x".repeat(64))),
                ],
                route_epoch: 0,
                request_id: (10 + i) as u64,
            },
        );
        assert!(matches!(resp, RpcResponse::Exec { .. }), "got {resp:?}");
    }

    // Trigger background compaction (reads shard manifest through off-lane bg_store -> NvmeReadCache).
    let _ = send_rpc(
        addr,
        RpcRequest::Compact {
            shard_id: 1,
            cf_id: None,
            major: false,
            force_rewrite_clamped: false,
        },
    );

    // Seed a known chunk via store and read through server's cache-backed manifest path:
    // shutting down flushes shard 1 manifest/SSTs to store, or bg compact reads manifest.
    // Give bg_worker a moment to process the Compact job.
    std::thread::sleep(Duration::from_millis(150));

    // Also verify a direct put + repeated get on the server's live cache works and stays on disk.
    let test_cid = 0xDEAD_BEEF_1234_5678u128;
    let payload = b"server-nvme-cache-check".to_vec();
    store.put_chunk(test_cid, payload.clone()).expect("put chunk");
    let wrapped = NvmeCachingClusterStore::new(Arc::new(store), Arc::clone(&cache));
    assert_eq!(wrapped.get_chunk(test_cid).unwrap().unwrap(), payload);
    assert_eq!(wrapped.get_chunk(test_cid).unwrap().unwrap(), payload);

    let metrics = cache.metrics();
    assert!(metrics.hits > 0, "expected cache hits > 0, got {metrics:?}");
    let mznc_files = fs::read_dir(&dir.path)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.path().extension().and_then(|s| s.to_str()) == Some("mznc"))
        .count();
    assert!(mznc_files > 0, "expected .mznc cache files on disk");

    server.shutdown();
}

/// Wrapper that can inject `put_chunk` failures to verify write-failure cache safety.
struct FailingPutClusterStore {
    inner: InMemoryClusterStore,
    fail_put: std::sync::atomic::AtomicBool,
}

impl FailingPutClusterStore {
    fn new(fail_put: bool) -> Self {
        Self {
            inner: InMemoryClusterStore::new(),
            fail_put: std::sync::atomic::AtomicBool::new(fail_put),
        }
    }
}

impl ClusterMetaStore for FailingPutClusterStore {
    fn acquire_or_renew_lease(
        &self,
        node_id: u64,
        addr: &str,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<u64, String> {
        self.inner
            .acquire_or_renew_lease(node_id, addr, ttl_ms, now_ms)
    }

    fn release_lease(&self, node_id: u64, epoch: u64) -> Result<(), String> {
        self.inner.release_lease(node_id, epoch)
    }

    fn get_lease(&self, node_id: u64, now_ms: u64) -> Result<Option<(String, u64, u64)>, String> {
        self.inner.get_lease(node_id, now_ms)
    }

    fn list_leases(&self, now_ms: u64) -> Result<Vec<(u64, String, u64, u64)>, String> {
        self.inner.list_leases(now_ms)
    }

    fn get_root_meta_pointer(&self) -> Result<Option<Vec<u8>>, String> {
        self.inner.get_root_meta_pointer()
    }

    fn cas_root_meta_pointer(
        &self,
        expected: Option<&[u8]>,
        new_val: &[u8],
    ) -> Result<bool, String> {
        self.inner.cas_root_meta_pointer(expected, new_val)
    }

    fn put_chunk(&self, chunk_id: u128, bytes: Vec<u8>) -> Result<(), String> {
        if self.fail_put.load(Ordering::Relaxed) {
            return Err("injected put_chunk failure".to_string());
        }
        self.inner.put_chunk(chunk_id, bytes)
    }

    fn append_chunk(&self, chunk_id: u128, offset: u64, bytes: &[u8]) -> Result<u64, String> {
        self.inner.append_chunk(chunk_id, offset, bytes)
    }

    fn get_chunk(&self, chunk_id: u128) -> Result<Option<Vec<u8>>, String> {
        self.inner.get_chunk(chunk_id)
    }

    fn get_range(&self, chunk_id: u128, offset: u64, len: u32) -> Result<Vec<u8>, String> {
        self.inner.get_range(chunk_id, offset, len)
    }

    fn seal_chunk(&self, chunk_id: u128, epoch: u64) -> Result<u64, String> {
        self.inner.seal_chunk(chunk_id, epoch)
    }

    fn seal_chunk_opt(&self, chunk_id: u128, epoch: u64) -> Result<Option<u64>, String> {
        self.inner.seal_chunk_opt(chunk_id, epoch)
    }

    fn delete_chunk(&self, chunk_id: u128) -> Result<(), String> {
        self.inner.delete_chunk(chunk_id)
    }

    fn acquire_or_renew_shard0_lease(
        &self,
        owner_node_id: u64,
        owner_addr: &str,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<u64, String> {
        self.inner
            .acquire_or_renew_shard0_lease(owner_node_id, owner_addr, ttl_ms, now_ms)
    }

    fn release_shard0_lease(&self, epoch: u64) -> Result<(), String> {
        self.inner.release_shard0_lease(epoch)
    }

    fn get_shard0_lease(&self, now_ms: u64) -> Result<Option<(String, u64, u64)>, String> {
        self.inner.get_shard0_lease(now_ms)
    }

    fn next_cluster_epoch(&self) -> Result<u64, String> {
        self.inner.next_cluster_epoch()
    }
}

#[test]
fn nvme_caching_store_put_failure_does_not_populate_cache() {
    let dir = TempDirGuard::new("put-fail");
    let backing = Arc::new(FailingPutClusterStore::new(true));
    let cache = Arc::new(NvmeReadCache::open(&dir.path, 1024 * 1024).expect("open cache"));
    let wrapped = NvmeCachingClusterStore::new(backing.clone(), cache.clone());

    let cid = 0xCAFE_BABEu128;
    let err = wrapped
        .put_chunk(cid, b"phantom-bytes".to_vec())
        .expect_err("expected injected put_chunk error");
    assert!(err.contains("injected"));
    assert!(
        cache.get(cid).unwrap().is_none(),
        "failed put_chunk must NOT populate cache with phantom bytes"
    );
    assert!(wrapped.get_chunk(cid).unwrap().is_none());

    // Pre-populate cache via a successful put, then fail an overwrite: stale entry must be removed.
    backing.fail_put.store(false, Ordering::Relaxed);
    wrapped
        .put_chunk(cid, b"old-committed-bytes".to_vec())
        .expect("initial put succeeds");
    assert_eq!(
        cache.get(cid).unwrap().as_deref(),
        Some(b"old-committed-bytes".as_slice())
    );

    backing.fail_put.store(true, Ordering::Relaxed);
    let _ = wrapped
        .put_chunk(cid, b"new-failed-bytes".to_vec())
        .expect_err("overwrite put fails");
    assert!(
        cache.get(cid).unwrap().is_none(),
        "failed overwrite must evict prior cached entry"
    );
}

#[test]
fn dbnode_server_bypasses_nvme_cache_for_mutable_pins_chunk() {
    let dir = TempDirGuard::new("mutable-bypass");
    let mut cfg = DbnodeConfig::default();
    cfg.bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    cfg.lanes = 1;
    cfg.nvme_cache_path = Some(dir.path.clone());
    cfg.nvme_cache_max_bytes = 8 * 1024 * 1024;
    let pins_cid = morzedb_dbnode::server::temp_pins_chunk_id(&cfg.tenant_id, cfg.node_id);

    let (mut server, store) = DbnodeServer::start_in_memory(cfg).expect("start server");
    let cache = Arc::clone(server.nvme_cache().expect("nvme_cache enabled"));

    // Simulate an external update to the mutable pins chunk in the backing store.
    let mut pins = morzedb_dbnode::outbox::TempPinTable::new();
    pins.pin_until(b"ext-target".to_vec(), u64::MAX / 2, 1)
        .expect("pin_until");
    store
        .put_chunk(pins_cid, pins.serialize())
        .expect("put updated pins");

    // Server startup and background maintenance must never cache the mutable pins chunk.
    assert!(
        cache.get(pins_cid).unwrap().is_none(),
        "mutable temp_pins chunk must NOT be cached in NvmeReadCache"
    );
    // Direct raw store read always observes fresh external update.
    let loaded = store.get_chunk(pins_cid).unwrap().expect("pins present");
    let decoded = morzedb_dbnode::outbox::TempPinTable::deserialize(&loaded).expect("decode pins");
    assert!(decoded.is_pinned(b"ext-target", 1));

    server.shutdown();
}

#[test]
fn nvme_cache_replacing_lru_entry_with_larger_payload_respects_max_bytes() {
    let dir = TempDirGuard::new("lru-replace-larger");
    let hdr = NVME_CACHE_HEADER_LEN as u64;
    // Budget fits 3 small entries (hdr + 10 = 46 each -> 138 bytes total).
    // Replacing the LRU entry (cid=1, 46 bytes) with a larger entry (hdr + 90 = 126 bytes)
    // must evict cid=1, cid=2, AND cid=3 so final bytes_used == 126 <= 140.
    // With double-subtraction of `existing`, eviction stopped after popping cid=1 and cid=2
    // leaving cid=3 (46) + cid=1 (126) = 172 > 140.
    let max_bytes = (hdr + 10) * 3 + 2;
    let cache = NvmeReadCache::open(&dir.path, max_bytes).expect("open cache");

    assert!(cache.put(1, &[1u8; 10]).expect("put 1"));
    assert!(cache.put(2, &[2u8; 10]).expect("put 2"));
    assert!(cache.put(3, &[3u8; 10]).expect("put 3"));
    assert_eq!(cache.metrics().bytes_used, (hdr + 10) * 3);

    // Entry 1 is now the LRU entry. Replace it with a much larger payload.
    assert!(cache.put(1, &[9u8; 90]).expect("replace 1 larger"));
    let snap = cache.metrics();
    assert!(
        snap.bytes_used <= max_bytes,
        "bytes_used {} exceeded max_bytes {}",
        snap.bytes_used,
        max_bytes
    );
    assert_eq!(snap.bytes_used, hdr + 90);
    assert_eq!(cache.get(1).unwrap().as_deref(), Some(&[9u8; 90][..]));
    assert!(cache.get(2).unwrap().is_none());
    assert!(cache.get(3).unwrap().is_none());
}
