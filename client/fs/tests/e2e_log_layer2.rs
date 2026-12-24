//! End-to-end test for `morze-log` Layer 2 (`lfsnode` manifest via `LfsManifestStore`)
//! running on real `ExtentFs` (`snode --device`) processes.

mod common;

use cnode::map::ProtectionSpec;
use common::{now_ms, TestCluster};
use lfsnode_server::{check_cluster, CnodeCoordClient, SnodeShardStore};
use morze_fs_client::{FsClient, LfsManifestStore};
use morze_log::{LogConfig, LogReader, LogWriter, SnodeLogStore, DEFAULT_MAX_RPC_BYTES};

#[test]
fn e2e_layer2_lfs_manifest_log() {
    let rep32 = ProtectionSpec::Replicate { n: 3, w: 2 };
    let rep33 = ProtectionSpec::Replicate { n: 3, w: 3 };
    let mut c = TestCluster::spawn("layer2", 3, 1, 10_000, vec![rep32, rep33]);
    c.fs.init_root(1).expect("init_root");
    c.fs.mkdir("/s3", None).expect("mkdir /s3");

    let fs = FsClient::from_anchor(&c.anchor).expect("fs client");
    let mut manifest_store = LfsManifestStore::new(fs, "/s3", 701);
    let mut chunk_store =
        SnodeLogStore::from_anchor(&c.anchor, rep32).expect("snode chunk store");

    let cfg = LogConfig {
        pool_id: 1,
        protection: rep32,
        max_segment_bytes: 1024,
        max_rpc_bytes: DEFAULT_MAX_RPC_BYTES,
    };

    let mut writer = LogWriter::open(
        "bucket-wal",
        701,
        cfg.clone(),
        30_000,
        now_ms(),
        &mut manifest_store,
        &mut chunk_store,
    )
    .expect("open layer2 writer");

    let lsn0 = writer
        .append(b"single-0", &mut manifest_store, &mut chunk_store)
        .expect("single append");
    assert_eq!(lsn0, 0);

    let batch: Vec<&[u8]> = vec![b"batch-1", b"batch-2", b"batch-3", b"batch-4"];
    let (first, last) = writer
        .append_batch(&batch, &mut manifest_store, &mut chunk_store)
        .expect("append_batch");
    assert_eq!((first, last), (1, 4));

    let closed_manifest = writer
        .close(&mut manifest_store, &mut chunk_store)
        .expect("close layer2 writer");
    assert!(closed_manifest.segments.iter().all(|s| s.sealed));

    // Cold reopen with a brand-new FsClient + LfsManifestStore + SnodeLogStore.
    let fs2 = FsClient::from_anchor(&c.anchor).expect("fs2 client");
    let mut manifest_store2 = LfsManifestStore::new(fs2, "/s3", 701);
    let mut chunk_store2 =
        SnodeLogStore::from_anchor(&c.anchor, rep32).expect("snode chunk store 2");

    let mut writer2 = LogWriter::open(
        "bucket-wal",
        701,
        cfg,
        30_000,
        now_ms(),
        &mut manifest_store2,
        &mut chunk_store2,
    )
    .expect("cold reopen writer2");
    assert_eq!(writer2.next_lsn(), 5);

    let lsn5 = writer2
        .append(b"after-reopen-5", &mut manifest_store2, &mut chunk_store2)
        .expect("append after reopen");
    assert_eq!(lsn5, 5);
    let _ = writer2
        .close(&mut manifest_store2, &mut chunk_store2)
        .expect("close writer2");

    let reader =
        LogReader::open("bucket-wal", DEFAULT_MAX_RPC_BYTES, &manifest_store2).expect("open reader");
    let records = reader
        .read_from(0, 100, &chunk_store2)
        .expect("read_from 0");
    let expected: Vec<&[u8]> = vec![
        b"single-0",
        b"batch-1",
        b"batch-2",
        b"batch-3",
        b"batch-4",
        b"after-reopen-5",
    ];
    assert_eq!(records.len(), expected.len());
    for (i, rec) in records.iter().enumerate() {
        assert_eq!(rec.lsn, i as u64);
        assert_eq!(rec.payload, expected[i]);
    }

    let coord = CnodeCoordClient::from_anchor(&c.anchor).expect("coord client");
    let store = SnodeShardStore::from_anchor(&c.anchor).expect("shard store");
    let report = check_cluster(&coord, &store);
    assert!(
        report.is_clean(),
        "expected clean fsck report, got {report:?}"
    );
}
