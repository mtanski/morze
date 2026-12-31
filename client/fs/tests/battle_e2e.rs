//! Real-process chaos and end-to-end battle tests for the `morze` distributed filesystem
//! running on real `ExtentFs` (`snode --device`) processes.

mod common;

use std::time::Duration;

use cnode::map::ProtectionSpec;
use cnode::CnodeCommand;
use common::{now_ms, TestCluster};
use lfsnode_server::model::{AppendCommitMode, CompressionMode, DirSettings, FsProtectionSpec};
use lfsnode_server::{check_cluster, CnodeCoordClient, SnodeShardStore};
use morze_fs_client::AppendOpts;

fn rep_prots() -> Vec<ProtectionSpec> {
    vec![
        ProtectionSpec::Replicate { n: 3, w: 2 },
        ProtectionSpec::Replicate { n: 3, w: 3 },
    ]
}

#[test]
fn e2e_lfsnode_failover_and_wal_replay() {
    let lease_ttl_ms = 1200;
    let mut c = TestCluster::spawn("failover", 3, 2, lease_ttl_ms, rep_prots());

    c.fs.init_root(1).expect("init_root");
    c.fs.mkdir("/data", None).expect("mkdir /data");
    c.fs.set_dir_settings(
        "/data",
        DirSettings {
            pool_id: Some(1),
            default_protection: Some(FsProtectionSpec::default_r3()),
            compression: Some(CompressionMode::Lz4),
            ..Default::default()
        },
    )
    .expect("set_dir_settings /data");

    c.fs.create("/data/log.bin", None)
        .expect("create /data/log.bin");
    let part1 = vec![0xA1u8; 4096];
    let part2 = vec![0xB2u8; 4096];
    assert_eq!(c.fs.write_append("/data/log.bin", &part1).unwrap(), 4096);
    assert_eq!(c.fs.write_append("/data/log.bin", &part2).unwrap(), 8192);

    c.stop_lfs(0);
    std::thread::sleep(Duration::from_millis(lease_ttl_ms + 300));
    let _ = c.cnode_client.propose(&CnodeCommand::ExpireLeases {
        now_ms: now_ms() + lease_ttl_ms,
        down_out_grace_ms: 0,
    });

    let expected_before = [part1.as_slice(), part2.as_slice()].concat();
    assert_eq!(
        c.fs.read_file("/data/log.bin").expect("read_file after failover"),
        expected_before
    );
    let settings = c
        .fs
        .get_dir_settings("/data")
        .expect("get_dir_settings after failover");
    assert_eq!(settings.pool_id, Some(1));
    assert_eq!(settings.compression, CompressionMode::Lz4);

    let part3 = b"written after lfsnode-2 failover";
    assert_eq!(
        c.fs.write_append("/data/log.bin", part3).unwrap(),
        (expected_before.len() + part3.len()) as u64
    );
    let expected_after = [expected_before.as_slice(), part3.as_slice()].concat();
    assert_eq!(
        c.fs.read_file("/data/log.bin").expect("read_file after append"),
        expected_after
    );

    let coord = CnodeCoordClient::from_anchor(&c.anchor).expect("coord client");
    let store = SnodeShardStore::from_anchor(&c.anchor).expect("shard store");
    let report = check_cluster(&coord, &store);
    assert!(report.is_clean(), "fsck reported issues: {report:?}");
}

#[test]
fn e2e_snode_quorum_fault_tolerance() {
    let mut c = TestCluster::spawn("quorum", 3, 2, 10_000, rep_prots());
    c.fs.init_root(1).expect("init_root");
    c.fs.mkdir("/q", None).expect("mkdir /q");
    c.fs.create("/q/before.txt", None).expect("create before");
    let before = b"before losing one snode";
    c.fs.write_append("/q/before.txt", before).unwrap();

    c.snodes.kill_index(0);

    c.fs.mkdir("/q/sub", None).expect("mkdir /q/sub");
    c.fs.create("/q/sub/after.txt", None).expect("create after");
    let after = b"written while one snode is down";
    c.fs.write_append("/q/sub/after.txt", after).unwrap();

    assert_eq!(c.fs.read_file("/q/before.txt").unwrap(), before);
    assert_eq!(c.fs.read_file("/q/sub/after.txt").unwrap(), after);

    c.fs.split_dir("/q/sub", 2).expect("split_dir /q/sub");
    assert_eq!(c.fs.read_file("/q/sub/after.txt").unwrap(), after);

    c.fs.merge_shard("/q", "sub", 2)
        .expect("merge_shard /q/sub");
    assert_eq!(c.fs.read_file("/q/sub/after.txt").unwrap(), after);
}

#[test]
fn e2e_large_stream_files_and_multi_shard() {
    let mut c = TestCluster::spawn("stream-shards", 3, 2, 10_000, rep_prots());
    c.fs.init_root(1).expect("init_root");
    c.fs.mkdir("/s1", None).expect("mkdir /s1");
    c.fs.mkdir("/s2", None).expect("mkdir /s2");

    let big1: Vec<u8> = (0..(128 * 1024)).map(|i| (i % 251) as u8).collect();
    let big2: Vec<u8> = (0..(128 * 1024)).map(|i| ((i * 7 + 13) % 251) as u8).collect();

    c.fs.create("/s1/big.bin", None).unwrap();
    c.fs.write_append("/s1/big.bin", &big1).unwrap();
    assert_eq!(c.fs.read_file("/s1/big.bin").unwrap(), big1);

    c.fs.create("/s2/big.bin", None).unwrap();
    c.fs.write_append("/s2/big.bin", &big2).unwrap();
    assert_eq!(c.fs.read_file("/s2/big.bin").unwrap(), big2);

    c.fs.split_dir("/s1", 1).expect("split_dir /s1 -> 1");
    c.fs.split_dir("/s2", 2).expect("split_dir /s2 -> 2");

    let shards = c.fs.list_shards().expect("list_shards");
    assert!(shards.iter().any(|s| s.shard_id == 1));
    assert!(shards.iter().any(|s| s.shard_id == 2));

    assert_eq!(c.fs.read_file("/s1/big.bin").unwrap(), big1);
    assert_eq!(c.fs.read_file("/s2/big.bin").unwrap(), big2);

    c.fs.create("/s1/extra.txt", None).unwrap();
    c.fs.write_append("/s1/extra.txt", b"s1-extra").unwrap();
    c.fs.create("/s2/extra.txt", None).unwrap();
    c.fs.write_append("/s2/extra.txt", b"s2-extra").unwrap();

    c.fs.merge_shard("/", "s1", 1).expect("merge_shard s1");
    c.fs.merge_shard("/", "s2", 2).expect("merge_shard s2");

    assert_eq!(c.fs.read_file("/s1/big.bin").unwrap(), big1);
    assert_eq!(c.fs.read_file("/s2/big.bin").unwrap(), big2);
    assert_eq!(c.fs.read_file("/s1/extra.txt").unwrap(), b"s1-extra");
    assert_eq!(c.fs.read_file("/s2/extra.txt").unwrap(), b"s2-extra");

    let coord = CnodeCoordClient::from_anchor(&c.anchor).expect("coord client");
    let store = SnodeShardStore::from_anchor(&c.anchor).expect("shard store");
    let report = check_cluster(&coord, &store);
    assert!(report.is_clean(), "fsck reported issues: {report:?}");
}

#[test]
fn e2e_fast_append_handle_policies() {
    let mut c = TestCluster::spawn("fast-append", 3, 2, 10_000, rep_prots());
    c.fs.init_root(1).expect("init_root");
    c.fs.mkdir("/fast", None).expect("mkdir /fast");

    c.fs.create("/fast/batch.log", None).unwrap();
    let mut h_batch = c
        .fs
        .open_append(
            "/fast/batch.log",
            AppendOpts {
                protection: Some(ProtectionSpec::Replicate { n: 3, w: 2 }),
                commit_mode: Some(AppendCommitMode::OnSealOrRollover),
                max_chunk_bytes: Some(64 * 1024),
            },
        )
        .expect("open_append batch.log");

    let mut expected_batch = Vec::new();
    for i in 0..25u32 {
        let rec = format!("rec-{i:03};");
        let off = h_batch.append(&mut c.fs, rec.as_bytes()).unwrap();
        expected_batch.extend_from_slice(rec.as_bytes());
        assert_eq!(off, expected_batch.len() as u64);
    }
    assert_eq!(c.fs.stat("/fast/batch.log").unwrap().meta.size, 0);
    assert_eq!(
        h_batch.flush_meta(&mut c.fs).unwrap(),
        expected_batch.len() as u64
    );
    assert_eq!(c.fs.read_file("/fast/batch.log").unwrap(), expected_batch);
    assert_eq!(
        h_batch.close(&mut c.fs).unwrap(),
        expected_batch.len() as u64
    );

    c.fs.create("/fast/sync.log", None).unwrap();
    let mut h_sync = c
        .fs
        .open_append(
            "/fast/sync.log",
            AppendOpts {
                protection: Some(ProtectionSpec::Replicate { n: 3, w: 3 }),
                commit_mode: Some(AppendCommitMode::PerFlush),
                max_chunk_bytes: Some(64 * 1024),
            },
        )
        .expect("open_append sync.log");
    let mut expected_sync = Vec::new();
    for i in 0..5u32 {
        let rec = format!("sync-{i}|");
        let off = h_sync.append(&mut c.fs, rec.as_bytes()).unwrap();
        expected_sync.extend_from_slice(rec.as_bytes());
        assert_eq!(off, expected_sync.len() as u64);
        assert_eq!(c.fs.read_file("/fast/sync.log").unwrap(), expected_sync);
    }
    h_sync.close(&mut c.fs).unwrap();

    c.fs.create("/fast/roll.log", None).unwrap();
    let mut h_roll = c
        .fs
        .open_append(
            "/fast/roll.log",
            AppendOpts {
                protection: Some(ProtectionSpec::Replicate { n: 3, w: 2 }),
                commit_mode: Some(AppendCommitMode::OnSealOrRollover),
                max_chunk_bytes: Some(256),
            },
        )
        .expect("open_append roll.log");
    let mut expected_roll = Vec::new();
    for i in 0..10u8 {
        let block = vec![b'A' + i; 100];
        h_roll.append(&mut c.fs, &block).unwrap();
        expected_roll.extend_from_slice(&block);
    }
    h_roll.close(&mut c.fs).unwrap();
    let roll_stat = c.fs.stat("/fast/roll.log").unwrap();
    assert!(roll_stat.extents.len() >= 4);
    assert_eq!(c.fs.read_file("/fast/roll.log").unwrap(), expected_roll);

    c.fs.create("/fast/crash.log", None).unwrap();
    let mut h_crash = c
        .fs
        .open_append(
            "/fast/crash.log",
            AppendOpts {
                protection: Some(ProtectionSpec::Replicate { n: 3, w: 2 }),
                commit_mode: Some(AppendCommitMode::OnSealOrRollover),
                max_chunk_bytes: Some(64 * 1024),
            },
        )
        .expect("open_append crash.log");
    let first = b"committed-part|";
    h_crash.append(&mut c.fs, first).unwrap();
    h_crash.flush_meta(&mut c.fs).unwrap();
    let (pool_id, chunk_id, prot, offset) =
        (h_crash.pool_id, h_crash.chunk_id, h_crash.protection, h_crash.chunk_offset);
    drop(h_crash);

    let orphan = b"unflushed-tail-bytes";
    let new_len = c
        .fs
        .snode_mut()
        .append_replicated(pool_id, chunk_id, offset, orphan, &prot)
        .unwrap();
    assert_eq!(new_len, (first.len() + orphan.len()) as u64);
    assert_eq!(
        c.fs.stat("/fast/crash.log").unwrap().meta.size,
        first.len() as u64
    );
    let recovered = c.fs.reconcile_open_tail("/fast/crash.log").unwrap();
    let expected_crash = [first.as_slice(), orphan.as_slice()].concat();
    assert_eq!(recovered, expected_crash.len() as u64);
    assert_eq!(c.fs.read_file("/fast/crash.log").unwrap(), expected_crash);

    let coord = CnodeCoordClient::from_anchor(&c.anchor).expect("coord client");
    let store = SnodeShardStore::from_anchor(&c.anchor).expect("shard store");
    let report = check_cluster(&coord, &store);
    assert!(report.is_clean(), "fsck reported issues: {report:?}");
}

#[test]
fn e2e_multi_lfsnode_active_active_shards() {
    let lease_ttl_ms = 1200;
    let mut c = TestCluster::spawn("active-active", 3, 2, lease_ttl_ms, rep_prots());

    c.fs.init_root(1).expect("init_root");
    c.fs.mkdir("/cold", None).unwrap();
    c.fs.mkdir("/hot", None).unwrap();
    c.fs.create("/cold/base.txt", None).unwrap();
    c.fs.write_append("/cold/base.txt", b"cold-0").unwrap();
    c.fs.create("/hot/seed.txt", None).unwrap();
    c.fs.write_append("/hot/seed.txt", b"hot-seed").unwrap();

    let shards = c.fs.list_shards().expect("list_shards");
    let owner0 = shards
        .iter()
        .find(|s| s.shard_id == 0)
        .and_then(|s| s.leader_lfsnode)
        .expect("shard 0 owner");
    let owner1 = if owner0 == 1 { 2 } else { 1 };

    c.fs.split_dir("/hot", 1).expect("split_dir /hot -> 1");
    let now = now_ms();
    c.cnode_client
        .propose(&CnodeCommand::AcquireLease {
            key: lfsnode_server::lease_key(1),
            owner: owner1,
            lease_until_ms: now + lease_ttl_ms,
            now_ms: now,
            ttl_ms: lease_ttl_ms,
        })
        .expect("pin shard 1 lease");

    c.fs.create("/hot/a.txt", None).unwrap();
    c.fs.write_append("/hot/a.txt", b"hot-a").unwrap();

    let shards = c.fs.list_shards().unwrap();
    assert_eq!(
        shards.iter().find(|s| s.shard_id == 0).and_then(|s| s.leader_lfsnode),
        Some(owner0)
    );
    assert_eq!(
        shards.iter().find(|s| s.shard_id == 1).and_then(|s| s.leader_lfsnode),
        Some(owner1)
    );

    for i in 0..5u32 {
        let cold_path = format!("/cold/c{i}.txt");
        let cold_data = format!("cold-payload-{i}");
        c.fs.create(&cold_path, None).unwrap();
        c.fs.write_append(&cold_path, cold_data.as_bytes()).unwrap();

        let hot_path = format!("/hot/h{i}.txt");
        let hot_data = format!("hot-payload-{i}");
        c.fs.create(&hot_path, None).unwrap();
        c.fs.write_append(&hot_path, hot_data.as_bytes()).unwrap();

        assert_eq!(c.fs.read_file(&cold_path).unwrap(), cold_data.as_bytes());
        assert_eq!(c.fs.read_file(&hot_path).unwrap(), hot_data.as_bytes());
    }

    c.stop_lfs((owner1 - 1) as usize);
    std::thread::sleep(Duration::from_millis(lease_ttl_ms + 300));
    let _ = c.cnode_client.propose(&CnodeCommand::ExpireLeases {
        now_ms: now_ms() + lease_ttl_ms,
        down_out_grace_ms: 0,
    });

    assert_eq!(c.fs.read_file("/hot/seed.txt").unwrap(), b"hot-seed");
    assert_eq!(c.fs.read_file("/hot/a.txt").unwrap(), b"hot-a");
    for i in 0..5u32 {
        assert_eq!(
            c.fs.read_file(&format!("/hot/h{i}.txt")).unwrap(),
            format!("hot-payload-{i}").as_bytes()
        );
        assert_eq!(
            c.fs.read_file(&format!("/cold/c{i}.txt")).unwrap(),
            format!("cold-payload-{i}").as_bytes()
        );
    }

    c.fs.create("/hot/after_failover.txt", None).unwrap();
    c.fs.write_append("/hot/after_failover.txt", b"recovered-by-owner0")
        .unwrap();
    assert_eq!(
        c.fs.read_file("/hot/after_failover.txt").unwrap(),
        b"recovered-by-owner0"
    );

    let coord = CnodeCoordClient::from_anchor(&c.anchor).expect("coord client");
    let store = SnodeShardStore::from_anchor(&c.anchor).expect("shard store");
    let report = check_cluster(&coord, &store);
    assert!(report.is_clean(), "fsck reported issues: {report:?}");
}
