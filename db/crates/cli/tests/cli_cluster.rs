//! Live auth-enabled `DbnodeServer` CLI integration tests and metadata `fsck`
//! tests covering healthy state, missing SST, corrupt manifest, and
//! overlapping active shard key ranges.

use std::io::{BufReader, Cursor};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use morzedb_cli::{
    check_db_metadata, run_cluster_repl, ClusterSession, OutputFormat,
};
use morzedb_client::DbClientConfig;
use morzedb_dbnode::{
    now_ms, root_meta_key, shard_manifest_path, shard_manifest_ptr_key, shard_sst_path,
    DbFsBackend, DbnodeConfig, DbnodeServer, InMemoryFsBackend, RootMetaPointer,
    ShardManifestPtr, SstFileId,
};
use morze_lsm::LsmManifest;

const TENANT: &str = "cli-tenant";
const AUTH_TOKEN: &str = "cli-secret-token";

fn start_auth_server() -> (DbnodeServer, Arc<InMemoryFsBackend>) {
    let backend = Arc::new(InMemoryFsBackend::new());
    let mut cfg = DbnodeConfig::for_test();
    cfg.node_id = 1;
    cfg.tenant_id = TENANT.to_string();
    cfg.bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    cfg.lanes = 2;
    cfg.lease_ttl_ms = 10_000;
    cfg.auth_token = Some(AUTH_TOKEN.to_string());
    cfg.lsm.num_levels = 3;
    cfg.lsm.block_size = 512;
    cfg.lsm.target_sst_bytes = 4 * 1024;

    let server = DbnodeServer::start_with_backend(
        cfg,
        backend.clone() as Arc<dyn DbFsBackend>,
        Some(AUTH_TOKEN.as_bytes().to_vec()),
    )
    .expect("start auth dbnode");

    let grp = server
        .register_table_group("users", "range", "", now_ms())
        .expect("register group");
    server
        .create_shard(
            1,
            grp.group_id,
            Vec::new(),
            Vec::new(),
            1,
            server.bind_addr().to_string(),
            0,
            1,
        )
        .expect("create shard 1");
    server.save_shard0_durable().expect("save shard0");
    (server, backend)
}

fn client_cfg(addr: SocketAddr, token: &str) -> DbClientConfig {
    let bytes = token.as_bytes().to_vec();
    DbClientConfig::new(vec![addr])
        .with_tenant_id(TENANT)
        .with_auth_token(bytes.clone())
        .with_transport_auth_token(bytes)
        .with_request_timeout(Duration::from_secs(10))
}

#[test]
fn cluster_cli_repl_and_fsck_healthy_db() {
    let (mut srv, backend) = start_auth_server();
    let cfg = client_cfg(srv.bind_addr(), AUTH_TOKEN);
    let mut session =
        ClusterSession::connect(cfg, 1, "users", OutputFormat::Table).expect("connect session");

    session
        .execute_script(
            "CREATE TABLE acct (id INTEGER PRIMARY KEY, name TEXT); \
             INSERT INTO acct VALUES (1, 'alice'), (2, 'bob');",
        )
        .expect("ddl + insert");

    // Flush via drain so manifest + real MZST SST files are committed to backend.
    let drain = session
        .client()
        .drain(srv.bind_addr(), Duration::from_secs(10))
        .expect("drain");
    assert!(drain.ok);

    let repl_input = ".routes\n.format json\nSELECT id, name FROM acct ORDER BY id;\n.quit\n";
    let mut repl_out = Vec::new();
    run_cluster_repl(
        &mut session,
        BufReader::new(Cursor::new(repl_input)),
        &mut repl_out,
    )
    .expect("cluster repl");
    let text = String::from_utf8(repl_out).expect("utf8");
    assert!(text.contains("alice"), "output missing alice: {text}");
    assert!(text.contains("bob"), "output missing bob: {text}");
    assert!(text.contains("route_epoch"), "output missing routes: {text}");

    let report =
        check_db_metadata(backend.clone() as Arc<dyn DbFsBackend>, TENANT).expect("fsck ok");
    assert!(
        report.is_ok(),
        "expected healthy fsck report, got:\n{}",
        report.format_human()
    );
    assert_eq!(report.active_shards, 1);
    assert!(report.checked_manifests >= 1);
    assert!(report.checked_ssts >= 1);
    assert!(report.lfs_note.contains("morze-ctl fs fsck"));

    // Read-only vs mutating check over cluster session: INSERT ... RETURNING must route to Exec.
    let ret_out = session
        .execute_statement("INSERT INTO acct VALUES (3, 'carol') RETURNING id")
        .expect("insert returning");
    assert!(
        ret_out.contains("rows_affected") || ret_out.contains("OK"),
        "expected Exec response for INSERT ... RETURNING, got: {ret_out}"
    );

    srv.shutdown();
}

#[test]
fn fsck_detects_missing_sst_and_corrupt_manifest() {
    // 1. Missing SST referenced by manifest.
    let (mut srv, backend) = start_auth_server();
    {
        let mut session = ClusterSession::connect(
            client_cfg(srv.bind_addr(), AUTH_TOKEN),
            1,
            "users",
            OutputFormat::Json,
        )
        .expect("connect");
        session
            .execute_script(
                "CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT); \
                 INSERT INTO items VALUES (1, 'payload-one'), (2, 'payload-two');",
            )
            .expect("seed");
        session
            .client()
            .drain(srv.bind_addr(), Duration::from_secs(10))
            .expect("drain");
    }

    let ptr_key = shard_manifest_ptr_key(TENANT, 1);
    let ptr_raw = backend.kv_get(&ptr_key).unwrap().expect("manifest ptr");
    let ptr = ShardManifestPtr::decode(&ptr_raw).expect("decode ptr");
    let mpath = shard_manifest_path(TENANT, 1, ptr.manifest_gen);
    let mbytes = backend.read_file(&mpath).expect("read manifest");
    let mfile = morzedb_dbnode::ShardManifestFile::decode(&mbytes).expect("decode manifest");
    let lsm = LsmManifest::decode(&mfile.lsm_manifest_bytes).expect("decode lsm manifest");
    let first_sst = lsm.iter_all_ssts().next().expect("expected flushed SST");
    let sst_path = shard_sst_path(
        TENANT,
        1,
        SstFileId::from_lo_hi(first_sst.chunk_id, first_sst.chunk_id_hi),
    );
    backend.unlink_and_gc(&sst_path).expect("delete SST");

    let missing_rep =
        check_db_metadata(backend.clone() as Arc<dyn DbFsBackend>, TENANT).expect("fsck ran");
    assert!(
        !missing_rep.is_ok(),
        "expected fsck failure on missing SST, got:\n{}",
        missing_rep.format_human()
    );
    assert!(
        missing_rep
            .issues
            .iter()
            .any(|i| i.message.contains("missing referenced SST")),
        "unexpected issues: {:?}",
        missing_rep.issues
    );

    // 2. Corrupt manifest file (flipped byte inside payload).
    let mut bad_manifest = mbytes.clone();
    let flip_idx = bad_manifest.len() / 2;
    bad_manifest[flip_idx] ^= 0xAA;
    backend.put_file(&mpath, &bad_manifest).expect("write corrupt manifest");

    let corrupt_rep =
        check_db_metadata(backend.clone() as Arc<dyn DbFsBackend>, TENANT).expect("fsck ran");
    assert!(!corrupt_rep.is_ok(), "expected fsck failure on corrupt manifest");
    assert!(
        corrupt_rep
            .issues
            .iter()
            .any(|i| i.message.contains("corrupt manifest")),
        "unexpected issues: {:?}",
        corrupt_rep.issues
    );

    // 3. Corrupt root pointer MUST fail closed with Err.
    let root_key = root_meta_key(TENANT);
    let mut bad_ptr = RootMetaPointer {
        snapshot_gen: 1,
        leader_epoch: 1,
    }
    .encode();
    bad_ptr[0] = b'X';
    let _ = backend.kv_cas(&root_key, backend.kv_get(&root_key).unwrap().as_deref(), &bad_ptr, None);
    assert!(
        check_db_metadata(backend.clone() as Arc<dyn DbFsBackend>, TENANT).is_err(),
        "corrupt root pointer must fail closed"
    );

    srv.shutdown();
}

#[test]
fn fsck_detects_overlapping_active_shard_ranges() {
    let (mut srv, backend) = start_auth_server();
    // Add a second active shard in group 1 overlapping shard 1's unbounded range.
    srv.create_shard(
        2,
        1,
        vec![0x10],
        vec![0x20],
        1,
        srv.bind_addr().to_string(),
        1,
        1,
    )
    .expect("create overlapping shard 2");
    srv.save_shard0_durable().expect("persist shard0");

    let rep = check_db_metadata(backend.clone() as Arc<dyn DbFsBackend>, TENANT).expect("fsck");
    assert!(!rep.is_ok(), "expected fsck failure on overlapping shards");
    assert!(
        rep.issues
            .iter()
            .any(|i| i.message.contains("overlapping active shard key ranges")),
        "unexpected issues: {:?}",
        rep.issues
    );

    srv.shutdown();
}

#[test]
fn fsck_rejects_malformed_sys_meta_outbox_row_and_truncated_sst_footer() {
    use morze_lsm::{LsmManifest, SstBuilder, SstMeta, ValueEntryRef};
    use morzedb_dbnode::lane::OUTBOX_WM_KEY_PREFIX;
    use morzedb_dbnode::{
        shard_manifests_dir, shard_sst_dir, ShardManifestFile, SYS_META_CF_ID,
    };

    let (mut srv, backend) = start_auth_server();
    backend
        .mkdir_p(&shard_sst_dir(TENANT, 1, 0))
        .expect("mkdir sst");
    backend
        .mkdir_p(&shard_manifests_dir(TENANT, 1))
        .expect("mkdir manifests");
    let ptr_key = shard_manifest_ptr_key(TENANT, 1);

    // 1. Build a valid SST in SYS_META_CF_ID containing a malformed short outbox key.
    let mut builder = SstBuilder::with_bloom(512, 10);
    builder
        .add_borrowed(b"bad", ValueEntryRef::Put(b"short"))
        .expect("add bad outbox row");
    let mut wm_key = OUTBOX_WM_KEY_PREFIX.to_vec();
    wm_key.extend_from_slice(&42u64.to_be_bytes());
    let wm_val = 10u64.to_be_bytes();
    builder
        .add_borrowed(&wm_key, ValueEntryRef::Put(&wm_val))
        .expect("add valid wm");
    let built = builder.finish().expect("finish sst");

    let fid = SstFileId::new(0, 1, 1).expect("fid");
    let spath = shard_sst_path(TENANT, 1, fid);
    backend.put_file(&spath, &built.bytes).expect("put sst");

    let mut lsm = LsmManifest::new(3);
    lsm.cf_levels_mut(SYS_META_CF_ID, 3)[0].push(SstMeta {
        sst_id: 1,
        chunk_id: fid.chunk_lo(),
        level: 0,
        size_bytes: built.bytes.len() as u64,
        min_key: built.min_key,
        max_key: built.max_key,
        num_entries: built.num_entries,
        footer_off: built.footer_off,
        index_off: built.index_off,
        index_len: built.index_len,
        bloom_off: built.bloom_off,
        bloom_len: built.bloom_len,
        chunk_id_hi: fid.chunk_hi(),
        clamp_low: None,
        clamp_high: None,
        shared: false,
        tombstone_count: built.tombstone_count,
        pool_id: 0,
    });
    let mfile = ShardManifestFile {
        manifest_gen: 1,
        flushed_wal_seg: 1,
        flushed_tx_seq: 1,
        lsm_manifest_bytes: lsm.encode(),
        catalog_bytes: Vec::new(),
    };
    let mpath = shard_manifest_path(TENANT, 1, 1);
    backend
        .put_file(&mpath, &mfile.encode().expect("encode mfile"))
        .expect("put manifest");
    let ptr = ShardManifestPtr {
        manifest_gen: 1,
        flushed_wal_seg: 1,
        flushed_tx_seq: 1,
    }
    .encode();
    let _ = backend.kv_cas(&ptr_key, None, &ptr, None);

    let rep = check_db_metadata(backend.clone() as Arc<dyn DbFsBackend>, TENANT).expect("fsck");
    assert!(!rep.is_ok(), "expected fsck failure on malformed outbox row");
    assert!(
        rep.issues
            .iter()
            .any(|i| i.message.contains("malformed SYS_META_CF_ID outbox row")),
        "unexpected issues: {:?}",
        rep.issues
    );

    // 2. Truncated SST (`size_bytes < 64`) MUST be flagged as Error.
    let mut lsm2 = LsmManifest::new(3);
    lsm2.cf_levels_mut(0, 3)[0].push(SstMeta {
        sst_id: 2,
        chunk_id: fid.chunk_lo(),
        level: 0,
        size_bytes: 16,
        min_key: b"a".to_vec(),
        max_key: b"b".to_vec(),
        num_entries: 1,
        footer_off: 0,
        index_off: 0,
        index_len: 4,
        bloom_off: 4,
        bloom_len: 4,
        chunk_id_hi: fid.chunk_hi(),
        clamp_low: None,
        clamp_high: None,
        shared: false,
        tombstone_count: 0,
        pool_id: 0,
    });
    let mfile2 = ShardManifestFile {
        manifest_gen: 2,
        flushed_wal_seg: 2,
        flushed_tx_seq: 2,
        lsm_manifest_bytes: lsm2.encode(),
        catalog_bytes: Vec::new(),
    };
    let mpath2 = shard_manifest_path(TENANT, 1, 2);
    backend
        .put_file(&mpath2, &mfile2.encode().expect("encode mfile2"))
        .expect("put manifest2");
    let ptr2 = ShardManifestPtr {
        manifest_gen: 2,
        flushed_wal_seg: 2,
        flushed_tx_seq: 2,
    }
    .encode();
    let _ = backend.kv_cas(&ptr_key, Some(&ptr), &ptr2, None);

    let rep2 = check_db_metadata(backend.clone() as Arc<dyn DbFsBackend>, TENANT).expect("fsck2");
    assert!(!rep2.is_ok(), "expected fsck failure on <64B SST");
    assert!(
        rep2.issues
            .iter()
            .any(|i| i.message.contains("smaller than footer size")),
        "unexpected issues: {:?}",
        rep2.issues
    );

    srv.shutdown();
}

#[test]
fn fsck_streams_sys_meta_outbox_watermarks_across_multiple_pages() {
    use morze_lsm::{LsmManifest, SstBuilder, SstMeta, ValueEntryRef};
    use morzedb_dbnode::lane::OUTBOX_WM_KEY_PREFIX;
    use morzedb_dbnode::{
        shard_manifests_dir, shard_sst_dir, ShardManifestFile, SYS_META_CF_ID,
    };

    let (mut srv, backend) = start_auth_server();
    backend
        .mkdir_p(&shard_sst_dir(TENANT, 1, 0))
        .expect("mkdir sst");
    backend
        .mkdir_p(&shard_manifests_dir(TENANT, 1))
        .expect("mkdir manifests");
    let ptr_key = shard_manifest_ptr_key(TENANT, 1);

    let mut entries: Vec<(Vec<u8>, Vec<u8>)> = Vec::with_capacity(1101);
    for seq in 1u64..=1100 {
        let mut k = Vec::with_capacity(16);
        k.extend_from_slice(&7u64.to_be_bytes());
        k.extend_from_slice(&seq.to_be_bytes());
        let v = 1i64.to_le_bytes().to_vec();
        entries.push((k, v));
    }
    let mut wm_key = OUTBOX_WM_KEY_PREFIX.to_vec();
    wm_key.extend_from_slice(&7u64.to_be_bytes());
    let wm_val = 1050u64.to_be_bytes().to_vec();
    entries.push((wm_key, wm_val));
    entries.sort_by(|a, b| a.0.cmp(&b.0));

    let mut builder = SstBuilder::with_bloom(4096, 10);
    for (k, v) in &entries {
        builder
            .add_borrowed(k, ValueEntryRef::Put(v))
            .expect("add outbox entry");
    }
    let built = builder.finish().expect("finish sst");

    let fid = SstFileId::new(0, 1, 1).expect("fid");
    let spath = shard_sst_path(TENANT, 1, fid);
    backend.put_file(&spath, &built.bytes).expect("put sst");

    let mut lsm = LsmManifest::new(3);
    lsm.cf_levels_mut(SYS_META_CF_ID, 3)[0].push(SstMeta {
        sst_id: 1,
        chunk_id: fid.chunk_lo(),
        level: 0,
        size_bytes: built.bytes.len() as u64,
        min_key: built.min_key,
        max_key: built.max_key,
        num_entries: built.num_entries,
        footer_off: built.footer_off,
        index_off: built.index_off,
        index_len: built.index_len,
        bloom_off: built.bloom_off,
        bloom_len: built.bloom_len,
        chunk_id_hi: fid.chunk_hi(),
        clamp_low: None,
        clamp_high: None,
        shared: false,
        tombstone_count: built.tombstone_count,
        pool_id: 0,
    });
    let mfile = ShardManifestFile {
        manifest_gen: 1,
        flushed_wal_seg: 1,
        flushed_tx_seq: 1,
        lsm_manifest_bytes: lsm.encode(),
        catalog_bytes: Vec::new(),
    };
    let mpath = shard_manifest_path(TENANT, 1, 1);
    backend
        .put_file(&mpath, &mfile.encode().expect("encode mfile"))
        .expect("put manifest");
    let ptr = ShardManifestPtr {
        manifest_gen: 1,
        flushed_wal_seg: 1,
        flushed_tx_seq: 1,
    }
    .encode();
    let _ = backend.kv_cas(&ptr_key, None, &ptr, None);

    let rep = check_db_metadata(backend.clone() as Arc<dyn DbFsBackend>, TENANT).expect("fsck");
    assert_eq!(rep.checked_outbox_watermarks, 1);
    assert!(!rep.is_ok(), "expected watermark violation on page 2");
    assert!(
        rep.issues.iter().any(|i| i
            .message
            .contains("applied outbox row (source=7, seq=1100) exceeds watermark 1050")),
        "unexpected issues: {:?}",
        rep.issues
    );

    srv.shutdown();
}
