//! Unit tests for `DbnodeServer` background worker and failover logic.

use std::collections::{BTreeMap, VecDeque};
use std::net::SocketAddr;
use std::sync::mpsc;
use std::time::Instant;

use morze_logging::{LogFormat, LogLevel, LogOutput, LoggerConfig, LoggerSystem};
use morze_lsm::{LsmConfig, LsmEngine};
use morzedb_proto::RpcRequest;
use rtrb::RingBuffer;

use crate::cleanup::PendingManifestGc;
use crate::cluster::{now_ms, ClusterMetaStore, InMemoryClusterStore, LeaseStatus};
use crate::lane::{BgJob, BgOffloadResp, LaneControl};
use crate::meta::{ShardRecord, ShardZero};
use crate::outbox::TempPinTable;

use super::bg_worker::{
    deliver_outbox_batch, flush_pending_ctrl, flush_pending_offload_resps, process_bg_job,
    prune_sent_auto_splits, push_lane_ctrl, push_offload_resp, reconcile_dead_leases_with,
    scan_flushed_outbox_entries,
};

#[test]
fn reconcile_dead_leases_aborts_on_corrupt_log_manifest() {
    let store = InMemoryClusterStore::new();
    let sz = ShardZero::new().with_node_id(1);
    let dead_node_id = 10u64;
    let my_node_id = 20u64;
    let lm_cid = 0xDEAD_1001_u128;

    store
        .put_chunk(lm_cid, b"not-a-valid-log-manifest".to_vec())
        .unwrap();
    sz.ensure_shard(1, 1, dead_node_id, "127.0.0.1:9010", 1);
    sz.log_manifest_store().put(1, lm_cid, 1);
    sz.save_snapshot(&store).unwrap();

    let my_epoch = store
        .acquire_or_renew_lease(my_node_id, "127.0.0.1:9020", 30_000, now_ms())
        .unwrap();
    let lease_status = LeaseStatus::new(my_epoch, u64::MAX / 2, true);
    let local_sz = ShardZero::load_or_new(&store)
        .unwrap()
        .with_node_id(my_node_id);

    let err = reconcile_dead_leases_with(
        my_node_id,
        "127.0.0.1:9020",
        2,
        30_000,
        &store,
        &local_sz,
        &lease_status,
    )
    .unwrap_err();
    assert!(
        err.contains("failed to decode log manifest"),
        "unexpected err: {err}"
    );
    // Shard must NOT have been claimed after corrupt log manifest error.
    assert_eq!(local_sz.get_shard(1).unwrap().owner_node_id, dead_node_id);
}

#[test]
fn retry_queues_preserve_order_when_rings_full() {
    let (ctrl_tx, mut ctrl_rx) = RingBuffer::<LaneControl>::new(1);
    let mut txs = vec![ctrl_tx];
    let mut pending = vec![VecDeque::new()];

    assert!(push_lane_ctrl(
        0,
        LaneControl::ReloadManifest {
            shard_id: 1,
            manifest_chunk_id: 10,
            manifest_gen: 1,
        },
        &mut txs,
        &mut pending,
        &[],
    ));
    assert!(push_lane_ctrl(
        0,
        LaneControl::ReloadManifest {
            shard_id: 1,
            manifest_chunk_id: 11,
            manifest_gen: 2,
        },
        &mut txs,
        &mut pending,
        &[],
    ));
    assert_eq!(pending[0].len(), 1);

    match ctrl_rx.pop().unwrap() {
        LaneControl::ReloadManifest { manifest_gen, .. } => assert_eq!(manifest_gen, 1),
        other => panic!("unexpected ctrl: {other:?}"),
    }
    assert!(flush_pending_ctrl(&mut txs, &mut pending, &[]));
    assert!(pending[0].is_empty());
    match ctrl_rx.pop().unwrap() {
        LaneControl::ReloadManifest { manifest_gen, .. } => assert_eq!(manifest_gen, 2),
        other => panic!("unexpected ctrl: {other:?}"),
    }

    let (resp_tx, mut resp_rx) = RingBuffer::<BgOffloadResp>::new(1);
    let mut rtxs = vec![resp_tx];
    let mut rpending = vec![VecDeque::new()];
    push_offload_resp(
        0,
        BgOffloadResp {
            token: 1,
            result: Ok(100),
        },
        &mut rtxs,
        &mut rpending,
        &[],
    );
    push_offload_resp(
        0,
        BgOffloadResp {
            token: 2,
            result: Ok(200),
        },
        &mut rtxs,
        &mut rpending,
        &[],
    );
    assert_eq!(rpending[0].len(), 1);
    assert_eq!(resp_rx.pop().unwrap().token, 1);
    assert!(flush_pending_offload_resps(&mut rtxs, &mut rpending, &[]));
    assert_eq!(resp_rx.pop().unwrap().token, 2);
}

#[test]
fn prune_sent_auto_splits_removes_split_absent_and_unowned() {
    let sz = ShardZero::new().with_node_id(1);
    sz.ensure_shard(1, 1, 1, "127.0.0.1:1", 1);
    sz.ensure_shard(2, 1, 1, "127.0.0.1:1", 1);
    sz.ensure_shard(3, 1, 2, "127.0.0.1:2", 1); // unowned
    let left = ShardRecord {
        shard_id: 20,
        group_id: 1,
        owner_node_id: 1,
        owner_addr: "127.0.0.1:1".to_string(),
        owner_lane: 0,
        route_epoch: 0,
        host_lease_epoch: 1,
        low_key: Vec::new(),
        high_key: b"m".to_vec(),
        manifest_chunk_id: 0,
        manifest_gen: 0,
        log_manifest_chunk_id: 0,
        state: "active".to_string(),
        size_bytes: 0,
    };
    let mut right = left.clone();
    right.shard_id = 21;
    right.low_key = b"m".to_vec();
    right.high_key = Vec::new();
    sz.apply_split(2, b"m", left, right, &[]).unwrap();

    let now = Instant::now();
    let mut sent = BTreeMap::new();
    sent.insert(1, (1, now));
    sent.insert(2, (1, now)); // split
    sent.insert(3, (1, now)); // unowned
    sent.insert(99, (1, now)); // absent

    prune_sent_auto_splits(1, &sz, &mut sent);
    assert!(sent.contains_key(&1));
    assert!(!sent.contains_key(&2));
    assert!(!sent.contains_key(&3));
    assert!(!sent.contains_key(&99));
}

#[test]
fn drain_outbox_scans_and_delivers_local_and_remote() {
    let store = InMemoryClusterStore::new();
    let sz = ShardZero::new().with_node_id(1);
    sz.ensure_shard(1, 1, 1, "127.0.0.1:1", 1);
    sz.ensure_shard(2, 1, 1, "127.0.0.1:1", 1);
    sz.ensure_shard(3, 1, 2, "127.0.0.1:9999", 1);

    let lsm_cfg = LsmConfig::default();
    let mut lsm = LsmEngine::new(lsm_cfg.clone());
    let mut k = Vec::with_capacity(19);
    k.extend_from_slice(b"ob/");
    k.extend_from_slice(&2u64.to_be_bytes());
    k.extend_from_slice(&7u64.to_be_bytes());
    let mut v = Vec::new();
    v.push(0u8); // inc
    v.extend_from_slice(&5i64.to_le_bytes());
    v.extend_from_slice(b"hash-xyz");
    lsm.put_cf(0, k, v, 1);
    lsm.freeze_memtable_cf(0);
    let sst_cid: u128 = 0x8800_0000_0000_0001;
    let (meta, bytes) = lsm
        .build_l0_sst_cf(0, sst_cid as u64, (sst_cid >> 64) as u64)
        .expect("build sst");
    store.put_chunk(meta.chunk_id_128(), bytes).unwrap();
    lsm.commit_flush_cf(0, meta, 1);
    let m_cid: u128 = 0x8800_0000_0000_0010;
    store.put_chunk(m_cid, lsm.manifest().encode()).unwrap();
    sz.update_shard_manifest_fenced(1, 1, 1, 0, m_cid, 128)
        .unwrap();

    let entries = scan_flushed_outbox_entries(1, 2, &lsm_cfg, &sz, &store);
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].outbox_seq, 7);
    assert_eq!(entries[0].op_kind, "inc");
    assert_eq!(entries[0].delta, 5);
    assert_eq!(entries[0].target_hash, b"hash-xyz");

    // Local delivery lands in owning lane's LaneControl ring.
    let (tx0, mut rx0) = RingBuffer::<LaneControl>::new(4);
    let (tx1, _rx1) = RingBuffer::<LaneControl>::new(4);
    let mut txs = vec![tx0, tx1];
    let mut pending = vec![VecDeque::new(), VecDeque::new()];
    assert!(deliver_outbox_batch(
        1,
        2,
        &sz,
        1,
        2,
        entries.clone(),
        &mut txs,
        &mut pending,
        &[],
        None
    ));
    match rx0.pop().unwrap() {
        LaneControl::ApplyOutboxLocal {
            target_shard_id,
            source_shard_id,
            entries: got,
        } => {
            assert_eq!(target_shard_id, 2);
            assert_eq!(source_shard_id, 1);
            assert_eq!(got.len(), 1);
            assert_eq!(got[0].outbox_seq, 7);
        }
        other => panic!("unexpected ctrl: {other:?}"),
    }

    // Remote delivery enqueues an OutboxApply RPC onto outbox_tx.
    let (otx, orx) = mpsc::sync_channel::<(SocketAddr, RpcRequest)>(4);
    assert!(deliver_outbox_batch(
        1,
        2,
        &sz,
        1,
        3,
        entries,
        &mut txs,
        &mut pending,
        &[],
        Some(&otx)
    ));
    let (dst, req) = orx.try_recv().expect("remote outbox queued");
    assert_eq!(dst, "127.0.0.1:9999".parse::<SocketAddr>().unwrap());
    assert!(matches!(
        req,
        RpcRequest::OutboxApply {
            target_shard_id: 3,
            source_shard_id: 1,
            ..
        }
    ));
}

#[test]
fn gc_manifests_stages_into_pending_durable_gc_and_marks_shard_zero_dirty() {
    let store = InMemoryClusterStore::new();
    let sz = ShardZero::new().with_node_id(1);
    let lsm_cfg = LsmConfig::default();
    let mut bg_next_sst_chunk_id = 1u128;
    let mut bg_next_manifest_chunk_id = 1u128;
    let mut sent_auto_splits = BTreeMap::new();
    let mut shard_zero_dirty = false;
    let mut lane_ctrl_txs = Vec::new();
    let mut pending_ctrl = Vec::new();
    let mut pending_gc = PendingManifestGc::new(0);
    let mut pending_durable_gc = Vec::new();
    let mut temp_pins = TempPinTable::new();
    let mut pins_dirty = false;
    let (_logger_sys, mut lane_loggers) = LoggerSystem::start(LoggerConfig {
        num_lanes: 1,
        level: LogLevel::Info,
        format: LogFormat::Kv,
        output: LogOutput::None,
        ..LoggerConfig::default()
    })
    .expect("start logger");
    let mut logger = lane_loggers.remove(0);
    let obsolete_cid = 0xDEAD_BEEF_0001_u128;

    store
        .put_chunk(obsolete_cid, b"old-manifest".to_vec())
        .unwrap();

    process_bg_job(
        1,
        1,
        0,
        &lsm_cfg,
        &sz,
        &mut bg_next_sst_chunk_id,
        &mut bg_next_manifest_chunk_id,
        &mut sent_auto_splits,
        &mut shard_zero_dirty,
        &mut lane_ctrl_txs,
        &mut pending_ctrl,
        &[],
        None,
        BgJob::GcManifests {
            obsolete_chunk_id: Some(obsolete_cid),
            obsolete_at_ms: 1234,
        },
        &mut pending_gc,
        &mut pending_durable_gc,
        &store,
        &store,
        &mut temp_pins,
        &mut pins_dirty,
        &mut logger,
        0,
    );

    assert!(shard_zero_dirty);
    assert_eq!(pending_durable_gc, vec![obsolete_cid]);
    assert!(pending_gc.is_empty());
    assert!(store.get_chunk(obsolete_cid).unwrap().is_some());
}

#[test]
fn pending_manifest_gc_rotates_failing_entry_to_back_with_backoff() {
    use std::sync::atomic::{AtomicU64, Ordering};

    struct FailOneStore {
        fail_id: u128,
        fail_attempts: AtomicU64,
        inner: InMemoryClusterStore,
    }

    impl ClusterMetaStore for FailOneStore {
        fn acquire_or_renew_lease(
            &self,
            n: u64,
            a: &str,
            t: u64,
            now: u64,
        ) -> Result<u64, String> {
            self.inner.acquire_or_renew_lease(n, a, t, now)
        }
        fn release_lease(&self, n: u64, e: u64) -> Result<(), String> {
            self.inner.release_lease(n, e)
        }
        fn get_lease(&self, n: u64, now: u64) -> Result<Option<(String, u64, u64)>, String> {
            self.inner.get_lease(n, now)
        }
        fn list_leases(&self, now: u64) -> Result<Vec<(u64, String, u64, u64)>, String> {
            self.inner.list_leases(now)
        }
        fn get_root_meta_pointer(&self) -> Result<Option<Vec<u8>>, String> {
            self.inner.get_root_meta_pointer()
        }
        fn cas_root_meta_pointer(
            &self,
            e: Option<&[u8]>,
            v: &[u8],
        ) -> Result<bool, String> {
            self.inner.cas_root_meta_pointer(e, v)
        }
        fn put_chunk(&self, id: u128, b: Vec<u8>) -> Result<(), String> {
            self.inner.put_chunk(id, b)
        }
        fn append_chunk(&self, id: u128, o: u64, b: &[u8]) -> Result<u64, String> {
            self.inner.append_chunk(id, o, b)
        }
        fn get_chunk(&self, id: u128) -> Result<Option<Vec<u8>>, String> {
            self.inner.get_chunk(id)
        }
        fn get_range(&self, id: u128, o: u64, l: u32) -> Result<Vec<u8>, String> {
            self.inner.get_range(id, o, l)
        }
        fn seal_chunk(&self, id: u128, e: u64) -> Result<u64, String> {
            self.inner.seal_chunk(id, e)
        }
        fn delete_chunk(&self, id: u128) -> Result<(), String> {
            if id == self.fail_id {
                self.fail_attempts.fetch_add(1, Ordering::Relaxed);
                return Err("injected delete failure".to_string());
            }
            self.inner.delete_chunk(id)
        }
        fn acquire_or_renew_shard0_lease(
            &self,
            n: u64,
            a: &str,
            t: u64,
            now: u64,
        ) -> Result<u64, String> {
            self.inner.acquire_or_renew_shard0_lease(n, a, t, now)
        }
        fn release_shard0_lease(&self, e: u64) -> Result<(), String> {
            self.inner.release_shard0_lease(e)
        }
        fn get_shard0_lease(&self, now: u64) -> Result<Option<(String, u64, u64)>, String> {
            self.inner.get_shard0_lease(now)
        }
        fn next_cluster_epoch(&self) -> Result<u64, String> {
            self.inner.next_cluster_epoch()
        }
    }

    let store = FailOneStore {
        fail_id: 0xBAD,
        fail_attempts: AtomicU64::new(0),
        inner: InMemoryClusterStore::new(),
    };
    store.put_chunk(0xBAD, b"bad".to_vec()).unwrap();
    store.put_chunk(0x600D, b"good".to_vec()).unwrap();

    let mut gc = PendingManifestGc::new(100);
    gc.enqueue(0xBAD, 1_000);
    gc.enqueue(0x600D, 1_000);

    // At t=1_100 both are eligible: 0xBAD fails and rotates to back; 0x600D succeeds.
    let (deleted, err) = gc.drain_ready_checked_partial(1_100, &store, |_, _| false);
    assert!(err.is_some());
    assert_eq!(deleted, vec![0x600D]);
    assert_eq!(store.fail_attempts.load(Ordering::Relaxed), 1);
    assert!(store.get_chunk(0x600D).unwrap().is_none());

    // Immediately retrying at t=1_101 must NOT spin on 0xBAD (backoff >= 1_000ms).
    let (deleted2, err2) = gc.drain_ready_checked_partial(1_101, &store, |_, _| false);
    assert!(deleted2.is_empty());
    assert!(err2.is_none());
    assert_eq!(store.fail_attempts.load(Ordering::Relaxed), 1);

    // After backoff elapses (t=2_100), 0xBAD is retried.
    let (_deleted3, err3) = gc.drain_ready_checked_partial(2_100, &store, |_, _| false);
    assert!(err3.is_some());
    assert_eq!(store.fail_attempts.load(Ordering::Relaxed), 2);
}

#[test]
fn shard0_lease_renewal_thread_keeps_lease_alive_and_releases_on_shutdown() {
    use super::DbnodeServer;
    use crate::config::DbnodeConfig;

    let mut cfg = DbnodeConfig::for_test();
    cfg.bind_addr = "127.0.0.1:0".parse().unwrap();
    cfg.lease_ttl_ms = 120;
    let (mut server, store) = DbnodeServer::start_in_memory(cfg).unwrap();
    let initial_epoch = server
        .shard_zero()
        .leader_lease_epoch()
        .expect("initial shard0 leader lease");
    std::thread::sleep(std::time::Duration::from_millis(260));
    assert_eq!(
        server.shard_zero().leader_lease_epoch(),
        Some(initial_epoch),
        "dedicated renewal thread must keep shard0 lease alive"
    );
    server.shutdown();
    assert!(
        server.shard_zero().leader_lease_epoch().is_none(),
        "shutdown must clear shard0 leader lease"
    );
    assert!(
        store.get_shard0_lease(now_ms()).unwrap().is_none(),
        "shutdown must release shard0 leader lease in store"
    );
}
