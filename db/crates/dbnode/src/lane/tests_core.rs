//! Unit tests for lane WAL fault handling, split, outbox rollback, dedupe, and DDL.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use morze_lsm::{LsmManifest, SstMeta};
use morze_metrics::MetricsRegistry;
use morzedb_proto::{ErrorCode, OutboxEntry, RpcRequest, RpcResponse};
use morzedb_turso_lsm::store::WalSink;

use crate::cleanup::flush_memtable_to_store;
use crate::cluster::{now_ms, ClusterMetaStore, InMemoryClusterStore, LeaseStatus};
use crate::config::DbnodeConfig;
use crate::meta::ShardZero;

use super::shard::{encode_outbox_record, MAX_OB_FIELD_LEN};
use super::sql_helpers::has_top_level_tx_control;
use super::tx::DedupeRing;
use super::wal::ShardWalSink;
use super::{
    BgJob, LaneAuth, LaneState, BG_RING_CAP, MAX_OUTBOX_APPLIED, METRIC_COUNTERS, METRIC_GAUGES,
    METRIC_HISTOGRAMS, SYS_META_CF_ID,
};

struct FaultyStore {
    inner: InMemoryClusterStore,
    fail_seal: AtomicBool,
    fail_append: AtomicBool,
    last_append_offset: Mutex<Option<(u128, u64)>>,
    append_calls: AtomicU64,
}

impl FaultyStore {
    fn new() -> Self {
        Self {
            inner: InMemoryClusterStore::new(),
            fail_seal: AtomicBool::new(false),
            fail_append: AtomicBool::new(false),
            last_append_offset: Mutex::new(None),
            append_calls: AtomicU64::new(0),
        }
    }
}

impl ClusterMetaStore for FaultyStore {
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
        new_bytes: &[u8],
    ) -> Result<bool, String> {
        self.inner.cas_root_meta_pointer(expected, new_bytes)
    }
    fn put_chunk(&self, chunk_id: u128, bytes: Vec<u8>) -> Result<(), String> {
        self.inner.put_chunk(chunk_id, bytes)
    }
    fn append_chunk(&self, chunk_id: u128, offset: u64, bytes: &[u8]) -> Result<u64, String> {
        self.append_calls.fetch_add(1, Ordering::SeqCst);
        *self.last_append_offset.lock().unwrap() = Some((chunk_id, offset));
        if self.fail_append.load(Ordering::SeqCst) {
            return Err("injected append failure".to_string());
        }
        self.inner.append_chunk(chunk_id, offset, bytes)
    }
    fn get_chunk(&self, chunk_id: u128) -> Result<Option<Vec<u8>>, String> {
        self.inner.get_chunk(chunk_id)
    }
    fn get_range(&self, chunk_id: u128, offset: u64, len: u32) -> Result<Vec<u8>, String> {
        self.inner.get_range(chunk_id, offset, len)
    }
    fn seal_chunk(&self, chunk_id: u128, epoch: u64) -> Result<u64, String> {
        if self.fail_seal.load(Ordering::SeqCst) {
            return Err("injected seal failure".to_string());
        }
        self.inner.seal_chunk(chunk_id, epoch)
    }
    fn seal_chunk_opt(&self, chunk_id: u128, epoch: u64) -> Result<Option<u64>, String> {
        if self.fail_seal.load(Ordering::SeqCst) {
            return Err("injected seal failure".to_string());
        }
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

fn make_lane(store: Arc<dyn ClusterMetaStore>) -> (LaneState, ShardZero, rtrb::Consumer<BgJob>) {
    let mut cfg = DbnodeConfig::default();
    cfg.lanes = 1;
    cfg.node_id = 1;
    let epoch = store
        .acquire_or_renew_shard0_lease(1, &cfg.bind_addr.to_string(), 60_000, now_ms())
        .expect("acquire shard0 lease");
    let sz = ShardZero::new().with_node_id(1);
    sz.set_leader_lease(epoch);
    sz.ensure_shard(1, 1, 1, &cfg.bind_addr.to_string(), epoch);
    let lease = Arc::new(LeaseStatus::new(epoch, u64::MAX / 2, true));
    let (bg_tx, bg_rx) = rtrb::RingBuffer::new(BG_RING_CAP);
    let (_log_sys, mut loggers) = morze_logging::LoggerSystem::start(morze_logging::LoggerConfig {
        num_lanes: 1,
        output: morze_logging::LogOutput::None,
        ..morze_logging::LoggerConfig::default()
    })
    .expect("start logger");
    let registry = Arc::new(MetricsRegistry::new(
        "dbnode",
        METRIC_COUNTERS,
        METRIC_GAUGES,
        METRIC_HISTOGRAMS,
        1,
    ));
    let metrics = registry.lane_writer(0);
    let lane = LaneState::new(
        0,
        &cfg,
        store,
        sz.clone(),
        lease,
        bg_tx,
        LaneAuth::default(),
        loggers.remove(0),
        metrics,
    );
    (lane, sz, bg_rx)
}

#[test]
fn post_append_seal_error_does_not_fail_commit() {
    let store = Arc::new(FaultyStore::new());
    let epoch = store
        .acquire_or_renew_shard0_lease(1, "127.0.0.1:9400", 60_000, now_ms())
        .unwrap();
    let sz = ShardZero::new().with_node_id(1);
    sz.set_leader_lease(epoch);
    // max_segment_bytes = 1024 so a >1KiB frame triggers opportunistic seal.
    let sink = ShardWalSink::new(1, 0, 1, epoch, 1024, store.clone(), sz);
    store.fail_seal.store(true, Ordering::SeqCst);
    let big_frame = vec![0xABu8; 2048];
    sink.append(&big_frame)
        .expect("opportunistic post-append seal error must not fail commit");
    let needs_seal = sink.with_inner_mut(|st| st.needs_seal);
    assert!(
        needs_seal,
        "needs_seal should be set when post-append seal fails"
    );
}

#[test]
fn append_error_retires_segment_without_reusing_stale_offset() {
    let store = Arc::new(FaultyStore::new());
    let epoch = store
        .acquire_or_renew_shard0_lease(1, "127.0.0.1:9400", 60_000, now_ms())
        .unwrap();
    let sz = ShardZero::new().with_node_id(1);
    sz.set_leader_lease(epoch);
    let sink = ShardWalSink::new(2, 0, 1, epoch, 64 * 1024, store.clone(), sz);

    // First append succeeds on seg 1.
    sink.append(b"first-frame").unwrap();
    let (seg1_cid, seg1_off) = store.last_append_offset.lock().unwrap().unwrap();
    assert_eq!(seg1_off, 0);

    // Second append fails -> must retire seg 1.
    store.fail_append.store(true, Ordering::SeqCst);
    assert!(sink.append(b"second-frame").is_err());

    // Third append succeeds -> must use a NEW segment with offset 0.
    store.fail_append.store(false, Ordering::SeqCst);
    sink.append(b"third-frame").unwrap();
    let (seg2_cid, seg2_off) = store.last_append_offset.lock().unwrap().unwrap();
    assert_ne!(
        seg2_cid, seg1_cid,
        "must rotate to a new segment after append failure"
    );
    assert_eq!(seg2_off, 0, "new segment must start at offset 0");
}

#[test]
fn exec_rejects_embedded_tx_control_statements() {
    let store = Arc::new(FaultyStore::new());
    let (lane, _sz, _bg_rx) = make_lane(store);
    assert!(has_top_level_tx_control("COMMIT;"));
    assert!(has_top_level_tx_control("/* c */ -- l\n  ROLLBACK;"));
    assert!(has_top_level_tx_control("INSERT INTO t VALUES(1); COMMIT;"));
    assert!(has_top_level_tx_control("BEGIN IMMEDIATE;"));
    assert!(has_top_level_tx_control("END TRANSACTION;"));
    assert!(!has_top_level_tx_control(
        "INSERT INTO t VALUES('COMMIT; ROLLBACK;');"
    ));

    for bad in ["COMMIT;", "ROLLBACK;", "BEGIN;", "SELECT 1; COMMIT;"] {
        let resp = lane.handle_request(RpcRequest::Exec {
            shard_id: 1,
            route_epoch: 0,
            request_id: 1,
            sql: bad.to_string(),
            params: Vec::new(),
        });
        match resp {
            RpcResponse::Error(e) => assert_eq!(e.code, ErrorCode::SqlError, "sql={bad}"),
            other => panic!("expected SqlError for {bad}, got {other:?}"),
        }
    }
}

#[test]
fn ddl_while_tx_active_returns_overloaded_and_drop_table_cleans_catalog() {
    let store = Arc::new(FaultyStore::new());
    let (lane, _sz, _bg_rx) = make_lane(store);

    // Create a table group + table via DDL.
    let r = lane.handle_request(RpcRequest::Ddl {
        group_name: "g1".to_string(),
        ddl_sql: "CREATE TABLE items (id INTEGER PRIMARY KEY, v TEXT)".to_string(),
        request_id: 10,
    });
    assert!(matches!(r, RpcResponse::Ddl { .. }), "got {r:?}");

    // Retry same request_id -> cached Ddl response.
    let r_retry = lane.handle_request(RpcRequest::Ddl {
        group_name: "g1".to_string(),
        ddl_sql: "CREATE TABLE items (id INTEGER PRIMARY KEY, v TEXT)".to_string(),
        request_id: 10,
    });
    assert!(matches!(r_retry, RpcResponse::Ddl { .. }), "got {r_retry:?}");

    // Start an interactive TX on shard 1.
    let tx = lane.handle_request(RpcRequest::TxBegin {
        shard_id: 1,
        route_epoch: 0,
        ttl_ms: 5000,
    });
    let tx_id = match tx {
        RpcResponse::TxBegin { tx_id, .. } => tx_id,
        other => panic!("expected TxBegin, got {other:?}"),
    };

    // Concurrent DDL on the locked shard must return Overloaded.
    let blocked = lane.handle_request(RpcRequest::Ddl {
        group_name: "g1".to_string(),
        ddl_sql: "CREATE TABLE items2 (id INTEGER PRIMARY KEY)".to_string(),
        request_id: 11,
    });
    match blocked {
        RpcResponse::Error(e) => assert_eq!(e.code, ErrorCode::Overloaded),
        other => panic!("expected Overloaded, got {other:?}"),
    }

    // Rollback TX and verify DROP TABLE removes it from catalog cleanly.
    let _ = lane.handle_request(RpcRequest::TxRollback {
        shard_id: 1,
        tx_id,
    });
    let dropped = lane.handle_request(RpcRequest::Ddl {
        group_name: "g1".to_string(),
        ddl_sql: "DROP TABLE items".to_string(),
        request_id: 12,
    });
    assert!(matches!(dropped, RpcResponse::Ddl { .. }), "got {dropped:?}");
    let st = unsafe { lane.get_mut() };
    let shard = st.open_shards.get_mut(1).unwrap();
    assert!(shard.catalog.find_table("items").is_none());
}

#[test]
fn split_invalid_key_advances_next_sst_chunk_id() {
    let store = Arc::new(FaultyStore::new());
    let (lane, _sz, _bg_rx) = make_lane(store);
    let _ = lane.handle_request(RpcRequest::Exec {
        shard_id: 1,
        route_epoch: 0,
        request_id: 1,
        sql: "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)".to_string(),
        params: Vec::new(),
    });
    let _ = lane.handle_request(RpcRequest::Exec {
        shard_id: 1,
        route_epoch: 0,
        request_id: 2,
        sql: "INSERT INTO t VALUES (1, 'hello')".to_string(),
        params: Vec::new(),
    });
    let before = unsafe { lane.get_mut().next_sst_chunk_id };
    // Empty split_key triggers InvalidArgument after flush_all_memtables.
    let resp = lane.handle_request(RpcRequest::Split {
        shard_id: 1,
        split_key: Vec::new(),
        request_id: 3,
    });
    assert!(
        matches!(resp, RpcResponse::Error(_)),
        "expected split error, got {resp:?}"
    );
    let after = unsafe { lane.get_mut().next_sst_chunk_id };
    assert!(
        after > before,
        "next_sst_chunk_id must advance after flush even if split_manifest fails ({before} -> {after})"
    );
}

#[test]
fn split_copies_multiple_sys_meta_ssts_unclamped_with_refcount_two() {
    let store = Arc::new(FaultyStore::new());
    let (lane, sz, _bg_rx) = make_lane(store.clone());

    // Seed shard 1 with two distinct SYS_META_CF_ID SSTs and one user SST.
    {
        let st = unsafe { lane.get_mut() };
        st.shard_zero.ensure_shard(1, 1, 1, &st.owner_addr, 1);
        let mut next_cid = st.next_sst_chunk_id;
        let shard = st.ensure_shard_open(1, 1).unwrap();
        shard
            .db
            .engine
            .with_lsm_mut(|lsm| {
                lsm.put_cf(0, b"a".to_vec(), b"1".to_vec(), 1);
                lsm.put_cf(0, b"z".to_vec(), b"2".to_vec(), 1);
                lsm.put_cf(SYS_META_CF_ID, b"ddl/1".to_vec(), b"sql1".to_vec(), 1);
                let _ = flush_memtable_to_store(lsm, 0, 1, store.as_ref(), &mut next_cid).unwrap();
                let _ =
                    flush_memtable_to_store(lsm, SYS_META_CF_ID, 1, store.as_ref(), &mut next_cid)
                        .unwrap();
                lsm.put_cf(SYS_META_CF_ID, b"ddl/2".to_vec(), b"sql2".to_vec(), 2);
                let _ =
                    flush_memtable_to_store(lsm, SYS_META_CF_ID, 2, store.as_ref(), &mut next_cid)
                        .unwrap();
            })
            .unwrap();
        st.next_sst_chunk_id = next_cid;
    }

    let resp = lane.handle_request(RpcRequest::Split {
        shard_id: 1,
        split_key: b"m".to_vec(),
        request_id: 99,
    });
    let (left_id, right_id) = match resp {
        RpcResponse::Split {
            left_shard_id,
            right_shard_id,
            ..
        } => (left_shard_id, right_shard_id),
        other => panic!("expected Split, got {other:?}"),
    };

    let left_cid = sz.get_shard(left_id).unwrap().manifest_chunk_id;
    let right_cid = sz.get_shard(right_id).unwrap().manifest_chunk_id;
    let left_m = LsmManifest::decode(&store.get_chunk(left_cid).unwrap().unwrap()).unwrap();
    let right_m = LsmManifest::decode(&store.get_chunk(right_cid).unwrap().unwrap()).unwrap();
    let left_sys: Vec<&SstMeta> = left_m
        .cf_levels(SYS_META_CF_ID)
        .unwrap()
        .iter()
        .flatten()
        .collect();
    let right_sys: Vec<&SstMeta> = right_m
        .cf_levels(SYS_META_CF_ID)
        .unwrap()
        .iter()
        .flatten()
        .collect();
    assert_eq!(
        left_sys.len(),
        2,
        "left child must keep all SYS_META_CF_ID SSTs"
    );
    assert_eq!(
        right_sys.len(),
        2,
        "right child must keep all SYS_META_CF_ID SSTs"
    );
    for m in left_sys.iter().chain(right_sys.iter()) {
        assert!(m.clamp_low.is_none() && m.clamp_high.is_none());
        assert!(m.shared);
        assert_eq!(sz.shared_ref_count(m.chunk_id_128()), 2);
    }
}

#[test]
fn outbox_apply_rollback_leaves_in_memory_state_clean_and_bounds_ob() {
    let store = Arc::new(FaultyStore::new());
    let (lane, _sz, _bg_rx) = make_lane(store.clone());

    // Inject append failure so commit() fails on OutboxApply.
    store.fail_append.store(true, Ordering::SeqCst);
    let resp = lane.handle_request(RpcRequest::OutboxApply {
        target_shard_id: 1,
        source_shard_id: 2,
        entries: vec![OutboxEntry {
            outbox_seq: 1,
            op_kind: "inc".to_string(),
            target_hash: b"h1".to_vec(),
            delta: 1,
        }],
    });
    assert!(matches!(resp, RpcResponse::Error(_)));
    {
        let st = unsafe { lane.get_mut() };
        let shard = st.open_shards.get_mut(1).unwrap();
        assert!(shard.outbox_applied.is_empty());
        assert!(!shard.outbox_watermarks.contains_key(&2));
        assert!(!shard.dirty);
    }

    // Now allow appends and apply more than MAX_OUTBOX_APPLIED entries across sources.
    store.fail_append.store(false, Ordering::SeqCst);
    let batch: Vec<OutboxEntry> = (1..=(MAX_OUTBOX_APPLIED as u64 + 10))
        .map(|seq| OutboxEntry {
            outbox_seq: seq,
            op_kind: "inc".to_string(),
            target_hash: format!("k-{seq}").into_bytes(),
            delta: 1,
        })
        .collect();
    let resp = lane.handle_request(RpcRequest::OutboxApply {
        target_shard_id: 1,
        source_shard_id: 2,
        entries: batch,
    });
    assert!(matches!(resp, RpcResponse::OutboxApply { .. }));
    {
        let st = unsafe { lane.get_mut() };
        let shard = st.open_shards.get_mut(1).unwrap();
        assert_eq!(shard.outbox_applied.len(), MAX_OUTBOX_APPLIED);
    }
    assert!(encode_outbox_record(&"x".repeat(MAX_OB_FIELD_LEN + 1), b"h", 1).is_err());
}

#[test]
fn dedupe_ring_byte_cap_and_ddl_replay() {
    let mut ring = DedupeRing::with_max_bytes(100, 200);
    ring.insert(
        1,
        RpcResponse::Health {
            node_id: 1,
            shard_count: 1,
            uptime_ms: 1,
            status: "a".repeat(80),
        },
    );
    ring.insert(
        2,
        RpcResponse::Health {
            node_id: 1,
            shard_count: 1,
            uptime_ms: 1,
            status: "b".repeat(80),
        },
    );
    assert!(
        ring.get(1).is_none(),
        "oldest entry must be evicted under byte cap"
    );
    assert!(ring.get(2).is_some());

    // Verify RESP_DDL replays back as RpcResponse::Ddl with schema_version.
    let store = Arc::new(FaultyStore::new());
    let (lane, _sz, _bg_rx) = make_lane(store.clone());
    let r = lane.handle_request(RpcRequest::Ddl {
        group_name: "g_replay".to_string(),
        ddl_sql: "CREATE TABLE rt (id INTEGER PRIMARY KEY)".to_string(),
        request_id: 777,
    });
    let expected_ver = match r {
        RpcResponse::Ddl { schema_version } => schema_version,
        other => panic!("expected Ddl, got {other:?}"),
    };
    // Evict shard from memory and reopen from store/WAL.
    {
        let st = unsafe { lane.get_mut() };
        st.open_shards.remove(1);
    }
    let replayed = {
        let st = unsafe { lane.get_mut() };
        let shard = st.ensure_shard_open(1, 1).unwrap();
        shard.dedupe.get(777)
    };
    assert_eq!(
        replayed,
        Some(RpcResponse::Ddl {
            schema_version: expected_ver
        })
    );
}

#[test]
fn query_and_outbox_apply_reject_locked_shard_without_wiping_tx() {
    let store = Arc::new(FaultyStore::new());
    let (lane, _sz, _bg_rx) = make_lane(store);
    assert!(matches!(
        lane.handle_request(RpcRequest::Ddl {
            group_name: "g_lock".to_string(),
            ddl_sql: "CREATE TABLE t_lock (id INTEGER PRIMARY KEY, v TEXT)".to_string(),
            request_id: 1,
        }),
        RpcResponse::Ddl { .. }
    ));
    let tx_id = match lane.handle_request(RpcRequest::TxBegin {
        shard_id: 1,
        route_epoch: 0,
        ttl_ms: 5_000,
    }) {
        RpcResponse::TxBegin { tx_id, .. } => tx_id,
        other => panic!("expected TxBegin, got {other:?}"),
    };
    assert!(matches!(
        lane.handle_request(RpcRequest::TxStep {
            shard_id: 1,
            tx_id,
            sql: "INSERT INTO t_lock VALUES (1, 'uncommitted')".to_string(),
            params: Vec::new(),
            savepoint_op: morzedb_proto::SavepointOp::None,
        }),
        RpcResponse::TxStep { .. }
    ));

    // Concurrent Query must be rejected instead of reading uncommitted writes.
    match lane.handle_request(RpcRequest::Query {
        shard_id: 1,
        route_epoch: 0,
        sql: "SELECT * FROM t_lock".to_string(),
        params: Vec::new(),
        limit: 10,
        cursor: Vec::new(),
    }) {
        RpcResponse::Error(err) => assert_eq!(err.code, ErrorCode::Overloaded),
        other => panic!("expected Overloaded on locked Query, got {other:?}"),
    }

    // Concurrent OutboxApply must be rejected without wiping the active tx.
    match lane.handle_request(RpcRequest::OutboxApply {
        target_shard_id: 1,
        source_shard_id: 2,
        entries: vec![OutboxEntry {
            outbox_seq: 1,
            op_kind: "inc".to_string(),
            target_hash: b"k1".to_vec(),
            delta: 1,
        }],
    }) {
        RpcResponse::Error(err) => assert_eq!(err.code, ErrorCode::Overloaded),
        other => panic!("expected Overloaded on locked OutboxApply, got {other:?}"),
    }

    // Active tx must still commit cleanly with its staged write intact.
    assert!(matches!(
        lane.handle_request(RpcRequest::TxCommit {
            shard_id: 1,
            tx_id,
            request_id: 2,
        }),
        RpcResponse::TxCommit { .. }
    ));
    match lane.handle_request(RpcRequest::Query {
        shard_id: 1,
        route_epoch: 0,
        sql: "SELECT id, v FROM t_lock".to_string(),
        params: Vec::new(),
        limit: 10,
        cursor: Vec::new(),
    }) {
        RpcResponse::Query { rows, .. } => assert_eq!(rows.len(), 1),
        other => panic!("expected 1 row after commit, got {other:?}"),
    }
}

#[test]
fn exec_batch_and_tx_step_reject_tx_control_and_wrong_shard_preserves_tx() {
    let store = Arc::new(FaultyStore::new());
    let (lane, sz, _bg_rx) = make_lane(store);
    sz.ensure_shard(2, 1, 1, "127.0.0.1:9001", 1);
    assert!(matches!(
        lane.handle_request(RpcRequest::Ddl {
            group_name: "g_txctl".to_string(),
            ddl_sql: "CREATE TABLE t_ctl (id INTEGER PRIMARY KEY)".to_string(),
            request_id: 10,
        }),
        RpcResponse::Ddl { .. }
    ));

    // ExecBatch rejects explicit transaction control statements.
    match lane.handle_request(RpcRequest::ExecBatch {
        shard_id: 1,
        route_epoch: 0,
        request_id: 11,
        statements: vec![morzedb_proto::BatchStmt {
            sql: "COMMIT;".to_string(),
            params: Vec::new(),
        }],
    }) {
        RpcResponse::Error(err) => assert_eq!(err.code, ErrorCode::SqlError),
        other => panic!("expected SqlError in ExecBatch, got {other:?}"),
    }

    let tx_id = match lane.handle_request(RpcRequest::TxBegin {
        shard_id: 1,
        route_epoch: 0,
        ttl_ms: 5_000,
    }) {
        RpcResponse::TxBegin { tx_id, .. } => tx_id,
        other => panic!("expected TxBegin, got {other:?}"),
    };

    // TxStep rejects explicit transaction control statements.
    match lane.handle_request(RpcRequest::TxStep {
        shard_id: 1,
        tx_id,
        sql: "BEGIN IMMEDIATE;".to_string(),
        params: Vec::new(),
        savepoint_op: morzedb_proto::SavepointOp::None,
    }) {
        RpcResponse::Error(err) => assert_eq!(err.code, ErrorCode::SqlError),
        other => panic!("expected SqlError in TxStep, got {other:?}"),
    }

    // Wrong-shard TxStep and TxCommit return InvalidArgument without destroying tx.
    match lane.handle_request(RpcRequest::TxStep {
        shard_id: 2,
        tx_id,
        sql: "SELECT 1".to_string(),
        params: Vec::new(),
        savepoint_op: morzedb_proto::SavepointOp::None,
    }) {
        RpcResponse::Error(err) => assert_eq!(err.code, ErrorCode::InvalidArgument),
        other => panic!("expected InvalidArgument on wrong-shard TxStep, got {other:?}"),
    }
    match lane.handle_request(RpcRequest::TxCommit {
        shard_id: 2,
        tx_id,
        request_id: 12,
    }) {
        RpcResponse::Error(err) => assert_eq!(err.code, ErrorCode::InvalidArgument),
        other => panic!("expected InvalidArgument on wrong-shard TxCommit, got {other:?}"),
    }

    // Original tx on shard 1 is still alive and commits cleanly.
    assert!(matches!(
        lane.handle_request(RpcRequest::TxStep {
            shard_id: 1,
            tx_id,
            sql: "INSERT INTO t_ctl VALUES (42)".to_string(),
            params: Vec::new(),
            savepoint_op: morzedb_proto::SavepointOp::None,
        }),
        RpcResponse::TxStep { .. }
    ));
    assert!(matches!(
        lane.handle_request(RpcRequest::TxCommit {
            shard_id: 1,
            tx_id,
            request_id: 13,
        }),
        RpcResponse::TxCommit { .. }
    ));
}

#[test]
fn split_retry_remains_idempotent_after_parent_eviction() {
    let store = Arc::new(FaultyStore::new());
    let (lane, sz, _bg_rx) = make_lane(store.clone());
    {
        let st = unsafe { lane.get_mut() };
        st.shard_zero.ensure_shard(1, 1, 1, &st.owner_addr, 1);
        let mut next_cid = st.next_sst_chunk_id;
        let shard = st.ensure_shard_open(1, 1).unwrap();
        shard
            .db
            .engine
            .with_lsm_mut(|lsm| {
                lsm.put_cf(0, b"a".to_vec(), b"1".to_vec(), 1);
                lsm.put_cf(0, b"z".to_vec(), b"2".to_vec(), 1);
                let _ = flush_memtable_to_store(lsm, 0, 1, store.as_ref(), &mut next_cid).unwrap();
            })
            .unwrap();
        st.next_sst_chunk_id = next_cid;
    }

    let first = lane.handle_request(RpcRequest::Split {
        shard_id: 1,
        split_key: b"m".to_vec(),
        request_id: 555,
    });
    assert!(matches!(first, RpcResponse::Split { .. }), "got {first:?}");
    assert_eq!(sz.get_shard(1).unwrap().state, "split");
    assert!(
        !unsafe { lane.get_mut().open_shards.contains(1) },
        "split parent should be evicted from open_shards"
    );

    let retry = lane.handle_request(RpcRequest::Split {
        shard_id: 1,
        split_key: b"m".to_vec(),
        request_id: 555,
    });
    assert_eq!(retry, first, "split retry must return cached Split response");
}

#[test]
fn shard_open_fails_closed_on_missing_manifest_chunk() {
    let store = Arc::new(FaultyStore::new());
    let (lane, sz, _bg_rx) = make_lane(store);
    sz.ensure_shard(1, 1, 1, "127.0.0.1:9001", 1);
    sz.update_shard_manifest_fenced(1, 1, 1, 0, 0xDEAD_BEEF_u128, 100)
        .unwrap();

    let st = unsafe { lane.get_mut() };
    let err = st
        .ensure_shard_open(1, 1)
        .err()
        .expect("missing manifest chunk must fail closed");
    assert!(
        err.contains("DataCorruption"),
        "expected DataCorruption error, got: {err}"
    );
}

#[test]
fn shard_zero_reload_preserves_dirty_local_state() {
    let store = InMemoryClusterStore::new();
    let sz_remote = ShardZero::new();
    sz_remote.ensure_shard(1, 1, 1, "127.0.0.1:9001", 1);
    sz_remote.save_snapshot(&store).unwrap();

    let sz_local = ShardZero::load_or_new(&store).unwrap();
    // Mutate remote to a newer snapshot_gen.
    sz_remote.ensure_shard(2, 1, 1, "127.0.0.1:9001", 1);
    sz_remote.save_snapshot(&store).unwrap();

    // Mutate local without persisting (marks dirty = true).
    let (group, _seq) = sz_local.register_table_group_with_seq("local_grp", "Hash", "CREATE TABLE t (id INT)");
    assert_eq!(group.group_name, "local_grp");

    // reload_from_store must preserve dirty local state instead of overwriting it.
    let reloaded = sz_local.reload_from_store(&store).unwrap();
    assert!(!reloaded, "dirty local ShardZero must not be overwritten");
    assert!(
        sz_local
            .table_groups()
            .iter()
            .any(|g| g.group_name == "local_grp"),
        "local uncommitted table group must be preserved"
    );
}

#[test]
fn lane_session_cache_reuses_session_and_enforces_actions_expiry_and_token_switch() {
    use morze_auth::{
        Action, AuthError, Authenticator, PolicyAclAuthorizer, Principal, StaticTokenAuth,
    };

    struct CountingAuth {
        inner: StaticTokenAuth,
        calls: AtomicU64,
    }

    impl Authenticator for CountingAuth {
        fn authenticate(&self, credential: &[u8], now_ms: u64) -> Result<Principal, AuthError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.inner.authenticate(credential, now_ms)
        }
    }

    let mut inner = StaticTokenAuth::new();
    inner.add_token(
        b"reader-tok".to_vec(),
        Principal {
            tenant_id: "tenant-a".to_string(),
            subject_id: "u-reader".to_string(),
            roles: vec!["reader".to_string()],
            expires_at_ms: Some(1_000),
        },
    );
    inner.add_token(
        b"writer-tok".to_vec(),
        Principal {
            tenant_id: "tenant-a".to_string(),
            subject_id: "u-writer".to_string(),
            roles: vec!["writer".to_string()],
            expires_at_ms: None,
        },
    );
    inner.add_token(
        b"other-tenant-tok".to_vec(),
        Principal {
            tenant_id: "tenant-b".to_string(),
            subject_id: "u-other".to_string(),
            roles: vec!["writer".to_string()],
            expires_at_ms: None,
        },
    );

    let authn = Arc::new(CountingAuth {
        inner,
        calls: AtomicU64::new(0),
    });
    let auth = LaneAuth {
        authenticator: authn.clone(),
        authorizer: Arc::new(PolicyAclAuthorizer::new()),
    };

    let cfg = DbnodeConfig {
        tenant_id: "tenant-a".to_string(),
        ..DbnodeConfig::default()
    };
    let store = Arc::new(FaultyStore::new());
    let sz = ShardZero::new().with_node_id(1);
    let lease = Arc::new(LeaseStatus::new(1, u64::MAX / 2, true));
    let (bg_tx, _bg_rx) = rtrb::RingBuffer::<BgJob>::new(BG_RING_CAP);
    let (_log_sys, mut loggers) = morze_logging::LoggerSystem::start(morze_logging::LoggerConfig {
        num_lanes: 1,
        output: morze_logging::LogOutput::None,
        ..morze_logging::LoggerConfig::default()
    })
    .expect("start logger");
    let registry = Arc::new(MetricsRegistry::new(
        "dbnode",
        METRIC_COUNTERS,
        METRIC_GAUGES,
        METRIC_HISTOGRAMS,
        1,
    ));
    let metrics = registry.lane_writer(0);
    let lane = LaneState::new(
        0,
        &cfg,
        store,
        sz,
        lease,
        bg_tx,
        auth,
        loggers.remove(0),
        metrics,
    );

    let st = unsafe { lane.get_mut() };

    // First Read with reader-tok authenticates once and succeeds.
    assert!(st.check_auth(b"reader-tok", Action::Read, 1, 1, 100).is_ok());
    assert_eq!(authn.calls.load(Ordering::SeqCst), 1);

    // Repeated Read with same token hits cached session (zero extra auth calls).
    assert!(st.check_auth(b"reader-tok", Action::Read, 2, 1, 200).is_ok());
    assert_eq!(authn.calls.load(Ordering::SeqCst), 1);

    // Write with cached reader-tok is denied with PermissionDenied (zero extra auth calls).
    let denied = st
        .check_auth(b"reader-tok", Action::Write, 3, 1, 300)
        .expect_err("reader must not write");
    assert!(
        matches!(denied, RpcResponse::Error(ref e) if e.code == ErrorCode::PermissionDenied),
        "expected PermissionDenied, got {denied:?}"
    );
    assert_eq!(authn.calls.load(Ordering::SeqCst), 1);

    // Expired cached reader-tok returns Unauthenticated (zero extra auth calls).
    let expired = st
        .check_auth(b"reader-tok", Action::Read, 4, 1, 1_000)
        .expect_err("expired session must fail");
    assert!(
        matches!(expired, RpcResponse::Error(ref e) if e.code == ErrorCode::Unauthenticated),
        "expected Unauthenticated on expiry, got {expired:?}"
    );
    assert_eq!(authn.calls.load(Ordering::SeqCst), 1);

    // Switching to writer-tok re-authenticates once and permits Read + Write.
    assert!(st.check_auth(b"writer-tok", Action::Write, 5, 1, 1_000).is_ok());
    assert_eq!(authn.calls.load(Ordering::SeqCst), 2);
    assert!(st.check_auth(b"writer-tok", Action::Read, 6, 1, 1_500).is_ok());
    assert_eq!(authn.calls.load(Ordering::SeqCst), 2);

    // Switching to wrong-tenant token returns PermissionDenied.
    let tenant_err = st
        .check_auth(b"other-tenant-tok", Action::Read, 7, 1, 1_500)
        .expect_err("wrong tenant must fail");
    assert!(
        matches!(tenant_err, RpcResponse::Error(ref e) if e.code == ErrorCode::PermissionDenied),
        "expected PermissionDenied on tenant mismatch, got {tenant_err:?}"
    );
    assert_eq!(authn.calls.load(Ordering::SeqCst), 3);
}

#[test]
fn tx_commit_retry_after_eviction_hits_rehydrated_dedupe_ring() {
    let store = Arc::new(FaultyStore::new());
    let (lane, sz, _bg_rx) = make_lane(store);
    sz.ensure_shard(1, 1, 1, "127.0.0.1:9001", 1);

    let exec = lane.handle_request(RpcRequest::Exec {
        shard_id: 1,
        route_epoch: 0,
        request_id: 10,
        sql: "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)".to_string(),
        params: Vec::new(),
    });
    assert!(matches!(exec, RpcResponse::Exec { .. }), "got {exec:?}");

    let tx_id = match lane.handle_request(RpcRequest::TxBegin {
        shard_id: 1,
        route_epoch: 0,
        ttl_ms: 5_000,
    }) {
        RpcResponse::TxBegin { tx_id, .. } => tx_id,
        other => panic!("expected TxBegin, got {other:?}"),
    };

    let step = lane.handle_request(RpcRequest::TxStep {
        shard_id: 1,
        tx_id,
        sql: "INSERT INTO t (id, v) VALUES (1, 'ok')".to_string(),
        params: Vec::new(),
        savepoint_op: morzedb_proto::SavepointOp::None,
    });
    assert!(matches!(step, RpcResponse::TxStep { .. }), "got {step:?}");

    let first_commit = lane.handle_request(RpcRequest::TxCommit {
        shard_id: 1,
        tx_id,
        request_id: 9001,
    });
    assert!(
        matches!(first_commit, RpcResponse::TxCommit { .. }),
        "got {first_commit:?}"
    );

    // Flush and evict shard 1 to simulate post-restart/eviction retry.
    unsafe {
        let st = lane.get_mut();
        st.flush_shard(1).unwrap();
        let _ = st.open_shards.remove(1);
    }

    let retry = lane.handle_request(RpcRequest::TxCommit {
        shard_id: 1,
        tx_id,
        request_id: 9001,
    });
    assert_eq!(
        retry, first_commit,
        "post-eviction TxCommit retry must hit rehydrated dedupe ring"
    );
}

#[test]
fn unknown_shard_id_fails_closed_without_creating_shard_record() {
    let store = Arc::new(FaultyStore::new());
    let (lane, sz, _bg_rx) = make_lane(store);

    let r_exec = lane.handle_request(RpcRequest::Exec {
        shard_id: 999,
        route_epoch: 0,
        request_id: 1,
        sql: "CREATE TABLE x (id INT)".to_string(),
        params: Vec::new(),
    });
    assert!(
        matches!(r_exec, RpcResponse::Error(ref e) if e.code == ErrorCode::NotOwner),
        "expected NotOwner for unknown shard Exec, got {r_exec:?}"
    );

    let r_query = lane.handle_request(RpcRequest::Query {
        shard_id: 999,
        route_epoch: 0,
        sql: "SELECT 1".to_string(),
        params: Vec::new(),
        limit: 10,
        cursor: Vec::new(),
    });
    assert!(
        matches!(r_query, RpcResponse::Error(ref e) if e.code == ErrorCode::NotOwner),
        "expected NotOwner for unknown shard Query, got {r_query:?}"
    );

    let r_tx = lane.handle_request(RpcRequest::TxBegin {
        shard_id: 999,
        route_epoch: 0,
        ttl_ms: 5_000,
    });
    assert!(
        matches!(r_tx, RpcResponse::Error(ref e) if e.code == ErrorCode::NotOwner),
        "expected NotOwner for unknown shard TxBegin, got {r_tx:?}"
    );

    assert!(
        sz.get_shard(999).is_none(),
        "unknown shard RPC must not auto-create ShardZero record"
    );
}

#[test]
fn lane_wires_full_lsm_config_into_opened_shards() {
    let store = Arc::new(FaultyStore::new());
    let sz = ShardZero::new().with_node_id(1);
    sz.ensure_shard(1, 1, 1, "127.0.0.1:9001", 1);
    let lease = Arc::new(LeaseStatus::new(1, u64::MAX / 2, true));
    let (bg_tx, _bg_rx) = rtrb::RingBuffer::<BgJob>::new(BG_RING_CAP);
    let (_log_sys, mut loggers) = morze_logging::LoggerSystem::start(morze_logging::LoggerConfig {
        num_lanes: 1,
        output: morze_logging::LogOutput::None,
        ..morze_logging::LoggerConfig::default()
    })
    .expect("start logger");
    let registry = Arc::new(MetricsRegistry::new(
        "dbnode",
        METRIC_COUNTERS,
        METRIC_GAUGES,
        METRIC_HISTOGRAMS,
        1,
    ));
    let mut cfg = DbnodeConfig::default();
    cfg.lsm.num_levels = 7;
    cfg.lsm.l0_compaction_trigger = 9;
    cfg.lsm.l0_backpressure_threshold = 20;
    cfg.lsm.target_sst_bytes = 32 * 1024 * 1024;
    let lane = LaneState::new(
        0,
        &cfg,
        store,
        sz,
        lease,
        bg_tx,
        LaneAuth::default(),
        loggers.remove(0),
        registry.lane_writer(0),
    );
    let st = unsafe { lane.get_mut() };
    let shard = st.ensure_shard_open(1, 1).expect("open shard 1");
    let (levels, trigger, target) = shard
        .db
        .engine
        .with_lsm(|l| {
            let c = l.config();
            (c.num_levels, c.l0_compaction_trigger, c.target_sst_bytes)
        })
        .expect("read lsm config");
    assert_eq!(levels, 7);
    assert_eq!(trigger, 9);
    assert_eq!(target, 32 * 1024 * 1024);
}
