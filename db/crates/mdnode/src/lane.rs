//! Shared-nothing lane reactor executing `morzedb` RPCs on pooled `reactor::Fiber`s.
//!
//! Each lane thread owns its assigned shards (`shard_id % lanes == lane_idx`)
//! through [`LaneState`] (`UnsafeCell` + `unsafe impl Sync`) with zero
//! `Mutex`/`RwLock` on hot paths. Background compaction/split notifications
//! are sent to the worker thread over a lock-free `rtrb` SPSC ring.

use std::cell::{RefCell, UnsafeCell};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::mpsc::Sender;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use morze_lsm::{LsmConfig, LsmEngine};
use morzedb_proto::{
    ErrorCode, KvPair, OutboxEntry, RpcErrorPayload, RpcRequest, RpcResponse, SavepointOp,
    SqlRow, SqlValue, MAX_ROWS_PER_PAGE,
};
use morzedb_sql::ddl::{parse_statements, MorzeStmt};
use morzedb_sql::udf::morze_next_prefix;
use morzedb_sql::Catalog;
use morzedb_turso_lsm::store::{drive_cursor_op, SstChunkStore};
use morzedb_turso_lsm::MorzeDbLocal;
use reactor::{Fiber, FiberApi, FiberStatus};
use rtrb::Producer;
use serde::{Deserialize, Serialize};
use turso_core::Value;

use crate::cleanup::{flush_memtable_to_store, run_compaction_cf, should_auto_split};
use crate::cluster::{now_ms, ClusterMetaStore, LeaseStatus};
use crate::config::MdnodeConfig;
use crate::meta::{ShardRecord, ShardZero};
use crate::outbox::TempPinTable;

/// Maximum number of deduplicated `(shard_id, request_id)` entries retained per shard.
const DEDUPE_RING_CAP: usize = 256;
/// Maximum number of buffered `rtrb` background jobs per lane.
pub const BG_RING_CAP: usize = 256;
/// Default interactive transaction TTL if the client passes `0`.
const DEFAULT_TX_TTL_MS: u64 = 5_000;
/// Maximum interactive transaction TTL allowed.
const MAX_TX_TTL_MS: u64 = 60_000;
/// Default temp-pin TTL if the client passes `0`.
const DEFAULT_TEMP_PIN_TTL_MS: u64 = 10_000;
/// Maximum number of recently applied outbox records retained per shard.
const MAX_OUTBOX_APPLIED: usize = 1_024;

/// Adapter exposing [`ClusterMetaStore`] as an [`SstChunkStore`] for LSM cursor scans.
struct ClusterChunkStore {
    store: Arc<dyn ClusterMetaStore>,
}

impl SstChunkStore for ClusterChunkStore {
    fn get_range(&self, chunk_id: u128, offset: u64, len: u32) -> Result<Vec<u8>, String> {
        let bytes = self
            .store
            .get_chunk(chunk_id)?
            .ok_or_else(|| format!("missing SST chunk {chunk_id}"))?;
        let start = offset as usize;
        let end = start
            .checked_add(len as usize)
            .ok_or_else(|| "chunk range overflow".to_string())?;
        if end > bytes.len() {
            return Err(format!(
                "chunk {chunk_id} range {start}..{end} out of bounds (len {})",
                bytes.len()
            ));
        }
        Ok(bytes[start..end].to_vec())
    }

    fn put_chunk(&self, chunk_id: u128, data: Vec<u8>) -> Result<(), String> {
        self.store.put_chunk(chunk_id, data)
    }
}

/// One request dispatched from the TCP ingress loop to a lane thread.
pub struct LaneRequest {
    pub req: RpcRequest,
    pub reply: Sender<RpcResponse>,
}

/// Background job emitted by a lane to the background worker over `rtrb`.
#[derive(Debug, Clone)]
pub enum BgJob {
    Compact {
        shard_id: u64,
        cf_id: Option<u32>,
        force_rewrite_clamped: bool,
    },
    AutoSplit {
        shard_id: u64,
        size_bytes: u64,
    },
    DrainOutbox {
        source_shard_id: u64,
        target_shard_id: u64,
    },
    GcManifests {
        obsolete_chunk_id: Option<u128>,
        obsolete_at_ms: u64,
    },
    ShardFlushed {
        shard_id: u64,
        manifest_chunk_id: u128,
        size_bytes: u64,
    },
}

/// Single-threaded cooperative lock for a shard on a lane thread.
#[derive(Default)]
struct ShardLock {
    locked: bool,
    waiters: VecDeque<u64>,
}

impl ShardLock {
    fn try_acquire(&mut self) -> bool {
        if self.locked {
            false
        } else {
            self.locked = true;
            true
        }
    }

    fn release(&mut self) {
        self.locked = false;
        let _ = self.waiters.pop_front();
    }

    fn enqueue_waiter(&mut self, fiber_id: u64) {
        if !self.waiters.contains(&fiber_id) {
            self.waiters.push_back(fiber_id);
        }
    }
}

/// Bounded ring buffer caching recent `(request_id, RpcResponse)` results for idempotent retries.
struct DedupeRing {
    cap: usize,
    order: VecDeque<u64>,
    map: HashMap<u64, RpcResponse>,
}

impl DedupeRing {
    fn new(cap: usize) -> Self {
        Self {
            cap: cap.max(1),
            order: VecDeque::with_capacity(cap.min(256)),
            map: HashMap::new(),
        }
    }

    fn get(&self, request_id: u64) -> Option<RpcResponse> {
        if request_id == 0 {
            return None;
        }
        self.map.get(&request_id).cloned()
    }

    fn insert(&mut self, request_id: u64, resp: RpcResponse) {
        if request_id == 0 {
            return;
        }
        if let Some(existing) = self.map.get_mut(&request_id) {
            *existing = resp;
            return;
        }
        if self.order.len() >= self.cap {
            if let Some(old) = self.order.pop_front() {
                self.map.remove(&old);
            }
        }
        self.order.push_back(request_id);
        self.map.insert(request_id, resp);
    }
}

/// Lane-local S3-FIFO-inspired block cache budget tracker.
struct BlockCacheTracker {
    budget_bytes: usize,
    used_bytes: usize,
    small: VecDeque<(u128, usize)>,
    main: VecDeque<(u128, usize)>,
    ghost: BTreeSet<u128>,
}

impl BlockCacheTracker {
    fn new(budget_bytes: usize) -> Self {
        Self {
            budget_bytes,
            used_bytes: 0,
            small: VecDeque::new(),
            main: VecDeque::new(),
            ghost: BTreeSet::new(),
        }
    }

    fn record_access(&mut self, key: u128, bytes: usize) {
        if self.budget_bytes == 0 || bytes > self.budget_bytes {
            return;
        }
        if self.ghost.remove(&key) {
            self.main.push_back((key, bytes));
        } else {
            self.small.push_back((key, bytes));
        }
        self.used_bytes = self.used_bytes.saturating_add(bytes);
        while self.used_bytes > self.budget_bytes {
            if let Some((evicted_key, evicted_bytes)) = self.small.pop_front() {
                self.used_bytes = self.used_bytes.saturating_sub(evicted_bytes);
                self.ghost.insert(evicted_key);
                if self.ghost.len() > 1024 {
                    if let Some(&first) = self.ghost.iter().next() {
                        self.ghost.remove(&first);
                    }
                }
            } else if let Some((_, evicted_bytes)) = self.main.pop_front() {
                self.used_bytes = self.used_bytes.saturating_sub(evicted_bytes);
            } else {
                break;
            }
        }
    }
}

/// Active interactive transaction entry.
struct ActiveTx {
    shard_id: u64,
    _tx_id: u64,
    expires_at_ms: u64,
    /// Stack of `(savepoint_name, redo_sql_log_len)` entries for rollback truncation.
    savepoints: Vec<(String, usize)>,
    redo_sql_log: Vec<String>,
}

/// Short-TTL interactive transaction table local to a lane.
struct TxTable {
    next_tx_id: u64,
    entries: BTreeMap<u64, ActiveTx>,
}

impl TxTable {
    fn new(lane_idx: usize) -> Self {
        Self {
            next_tx_id: ((lane_idx as u64) << 40) | 1,
            entries: BTreeMap::new(),
        }
    }

    fn begin(&mut self, shard_id: u64, ttl_ms: u64, now_ms: u64) -> (u64, u64) {
        let clamped_ttl = if ttl_ms == 0 {
            DEFAULT_TX_TTL_MS
        } else {
            ttl_ms.min(MAX_TX_TTL_MS)
        };
        let tx_id = self.next_tx_id;
        self.next_tx_id = self.next_tx_id.saturating_add(1);
        let expires_at_ms = now_ms.saturating_add(clamped_ttl);
        self.entries.insert(
            tx_id,
            ActiveTx {
                shard_id,
                _tx_id: tx_id,
                expires_at_ms,
                savepoints: Vec::new(),
                redo_sql_log: Vec::new(),
            },
        );
        (tx_id, expires_at_ms)
    }

    fn take_expired(&mut self, now_ms: u64) -> Vec<ActiveTx> {
        let expired_ids: Vec<u64> = self
            .entries
            .iter()
            .filter(|(_, tx)| tx.expires_at_ms <= now_ms)
            .map(|(&id, _)| id)
            .collect();
        let mut out = Vec::with_capacity(expired_ids.len());
        for id in expired_ids {
            if let Some(tx) = self.entries.remove(&id) {
                out.push(tx);
            }
        }
        out
    }

    fn remove_all(&mut self) -> Vec<ActiveTx> {
        let keys: Vec<u64> = self.entries.keys().copied().collect();
        let mut out = Vec::with_capacity(keys.len());
        for k in keys {
            if let Some(tx) = self.entries.remove(&k) {
                out.push(tx);
            }
        }
        out
    }
}

/// Persisted snapshot for a single shard (used for CLOCK eviction and clean shutdown).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct PersistedShard {
    shard_id: u64,
    group_id: u64,
    ddl_log: Vec<String>,
    sql_replay: Vec<String>,
    kv_entries: Vec<(u32, Vec<u8>, Vec<u8>)>,
    outbox_watermarks: BTreeMap<u64, u64>,
    outbox_applied: Vec<OutboxEntrySer>,
    temp_pins: BTreeMap<Vec<u8>, u64>,
    approx_bytes: u64,
    next_lsn: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct OutboxEntrySer {
    source_shard_id: u64,
    outbox_seq: u64,
    op_kind: String,
    target_hash: Vec<u8>,
    delta: i64,
}

/// State of a single open shard owned exclusively by one lane thread.
struct ShardState {
    shard_id: u64,
    group_id: u64,
    lock: ShardLock,
    dedupe: DedupeRing,
    catalog: Catalog,
    lsm: LsmEngine,
    sql_db: MorzeDbLocal,
    ddl_log: Vec<String>,
    sql_replay: Vec<String>,
    kv_live: BTreeMap<(u32, Vec<u8>), Vec<u8>>,
    outbox_watermarks: BTreeMap<u64, u64>,
    outbox_applied: Vec<OutboxEntrySer>,
    temp_pins: BTreeMap<Vec<u8>, u64>,
    approx_bytes: u64,
    next_lsn: u64,
    dirty: bool,
    clock_ref: bool,
}

impl ShardState {
    fn open_new(shard_id: u64, group_id: u64, lsm_cfg: LsmConfig) -> Result<Self, String> {
        let sql_db = MorzeDbLocal::open_in_memory().map_err(|e| e.to_string())?;
        if shard_id == 0 {
            sql_db
                .execute(
                    "CREATE TABLE IF NOT EXISTS sys_table_groups (\
                        group_id INTEGER, \
                        group_name TEXT PRIMARY KEY, \
                        shard_strategy TEXT, \
                        ddl_sql TEXT, \
                        schema_version INTEGER, \
                        created_at_ms INTEGER\
                    )",
                )
                .map_err(|e| e.to_string())?;
        }
        Ok(Self {
            shard_id,
            group_id,
            lock: ShardLock::default(),
            dedupe: DedupeRing::new(DEDUPE_RING_CAP),
            catalog: Catalog::new(),
            lsm: LsmEngine::new(lsm_cfg),
            sql_db,
            ddl_log: Vec::new(),
            sql_replay: Vec::new(),
            kv_live: BTreeMap::new(),
            outbox_watermarks: BTreeMap::new(),
            outbox_applied: Vec::new(),
            temp_pins: BTreeMap::new(),
            approx_bytes: 0,
            next_lsn: 1,
            dirty: false,
            clock_ref: true,
        })
    }

    fn from_snapshot(snap: PersistedShard, lsm_cfg: LsmConfig) -> Result<Self, String> {
        let mut st = Self::open_new(snap.shard_id, snap.group_id, lsm_cfg)?;
        for ddl in &snap.ddl_log {
            let _ = st.sql_db.execute(ddl);
        }
        for sql in &snap.sql_replay {
            let _ = st.sql_db.execute(sql);
        }
        let mut lsn = 1u64;
        for (cf_id, k, v) in &snap.kv_entries {
            st.lsm.put_cf(*cf_id, k.clone(), v.clone(), lsn);
            st.kv_live.insert((*cf_id, k.clone()), v.clone());
            lsn = lsn.saturating_add(1);
        }
        st.ddl_log = snap.ddl_log;
        st.sql_replay = snap.sql_replay;
        st.outbox_watermarks = snap.outbox_watermarks;
        st.outbox_applied = snap.outbox_applied;
        if st.outbox_applied.len() > MAX_OUTBOX_APPLIED {
            let excess = st.outbox_applied.len() - MAX_OUTBOX_APPLIED;
            st.outbox_applied.drain(..excess);
        }
        st.temp_pins = snap.temp_pins;
        st.approx_bytes = snap.approx_bytes;
        st.next_lsn = snap.next_lsn.max(lsn);
        st.dirty = false;
        st.clock_ref = true;
        Ok(st)
    }

    fn to_snapshot(&self) -> PersistedShard {
        let kv_entries = self
            .kv_live
            .iter()
            .map(|((cf, k), v)| (*cf, k.clone(), v.clone()))
            .collect();
        PersistedShard {
            shard_id: self.shard_id,
            group_id: self.group_id,
            ddl_log: self.ddl_log.clone(),
            sql_replay: self.sql_replay.clone(),
            kv_entries,
            outbox_watermarks: self.outbox_watermarks.clone(),
            outbox_applied: self.outbox_applied.clone(),
            temp_pins: self.temp_pins.clone(),
            approx_bytes: self.approx_bytes,
            next_lsn: self.next_lsn,
        }
    }

    fn alloc_lsn(&mut self) -> u64 {
        let lsn = self.next_lsn;
        self.next_lsn = self.next_lsn.saturating_add(1);
        lsn
    }

    fn record_kv_put(&mut self, cf_id: u32, key: Vec<u8>, val: Vec<u8>) {
        let lsn = self.alloc_lsn();
        let new_len = (key.len() + val.len()) as u64;
        self.lsm.put_cf(cf_id, key.clone(), val.clone(), lsn);
        let old_len = self
            .kv_live
            .insert((cf_id, key.clone()), val)
            .map(|prev| (key.len() + prev.len()) as u64)
            .unwrap_or(0);
        self.approx_bytes = self.approx_bytes.saturating_sub(old_len).saturating_add(new_len);
        self.dirty = true;
    }

    fn recompute_approx_bytes(&mut self) {
        let kv_bytes: usize = self
            .kv_live
            .iter()
            .map(|((_, k), v)| k.len() + v.len())
            .sum();
        let sql_bytes: usize = self.sql_replay.iter().map(|s| s.len()).sum();
        self.approx_bytes = (kv_bytes + sql_bytes) as u64;
    }

    fn estimate_memtable_bytes(&self) -> usize {
        self.approx_bytes as usize
    }
}

/// CLOCK eviction cache of open shards on a single lane thread.
struct OpenShardCache {
    shards: BTreeMap<u64, ShardState>,
    clock_hand: usize,
    clock_order: Vec<u64>,
    max_open_shards: Option<usize>,
    evictions: u64,
}

impl OpenShardCache {
    fn new(max_open_shards: Option<usize>) -> Self {
        Self {
            shards: BTreeMap::new(),
            clock_hand: 0,
            clock_order: Vec::new(),
            max_open_shards,
            evictions: 0,
        }
    }

    fn get_mut(&mut self, shard_id: u64) -> Option<&mut ShardState> {
        let st = self.shards.get_mut(&shard_id)?;
        st.clock_ref = true;
        Some(st)
    }

    fn contains(&self, shard_id: u64) -> bool {
        self.shards.contains_key(&shard_id)
    }

    fn insert(&mut self, shard: ShardState) {
        let sid = shard.shard_id;
        if !self.shards.contains_key(&sid) {
            self.clock_order.push(sid);
        }
        self.shards.insert(sid, shard);
    }

    /// Pick a victim shard using CLOCK second-chance replacement.
    /// Skips `pin_shard_id` and any locked shard.
    fn pick_victim(&mut self, pin_shard_id: u64) -> Option<u64> {
        let max = self.max_open_shards?;
        if self.shards.len() < max || self.clock_order.is_empty() {
            return None;
        }
        let len = self.clock_order.len();
        for _ in 0..(len * 2) {
            if self.clock_hand >= self.clock_order.len() {
                self.clock_hand = 0;
            }
            let sid = self.clock_order[self.clock_hand];
            self.clock_hand = (self.clock_hand + 1) % self.clock_order.len();
            if sid == pin_shard_id {
                continue;
            }
            let Some(st) = self.shards.get_mut(&sid) else {
                continue;
            };
            if st.lock.locked {
                continue;
            }
            if st.clock_ref {
                st.clock_ref = false;
            } else {
                return Some(sid);
            }
        }
        None
    }

    fn remove(&mut self, shard_id: u64) -> Option<ShardState> {
        self.clock_order.retain(|&id| id != shard_id);
        if self.clock_hand >= self.clock_order.len() {
            self.clock_hand = 0;
        }
        let out = self.shards.remove(&shard_id);
        if out.is_some() {
            self.evictions = self.evictions.saturating_add(1);
        }
        out
    }

    fn total_memtable_bytes(&self) -> usize {
        self.shards
            .values()
            .map(|s| s.estimate_memtable_bytes())
            .sum()
    }
}

/// Shared-nothing lane state wrapped in `UnsafeCell` (zero `Mutex`/`RwLock` on hot paths).
///
/// Only the single owning lane thread ever dereferences `inner`.
pub struct LaneState {
    inner: UnsafeCell<LaneInner>,
}

// SAFETY: A `LaneState` instance is moved to exactly one lane thread and never
// shared concurrently across threads.
unsafe impl Sync for LaneState {}

struct LaneInner {
    _lane_idx: usize,
    node_id: u64,
    owner_addr: String,
    started_at: Instant,
    data_dir: PathBuf,
    split_threshold_bytes: u64,
    memtable_budget_bytes: usize,
    tombstone_compaction_ratio: f64,
    clamped_waste_threshold: f64,
    cluster_store: Arc<dyn ClusterMetaStore>,
    shard_zero: ShardZero,
    shard_route_cache: BTreeMap<u64, (u64, ShardRecord)>,
    lease_status: Arc<LeaseStatus>,
    open_shards: OpenShardCache,
    tx_table: TxTable,
    block_cache: BlockCacheTracker,
    bg_tx: Producer<BgJob>,
    committed_seq: u64,
    next_sst_chunk_id: u128,
    shared_temp_pins: Arc<Mutex<TempPinTable>>,
    next_fiber_id: u64,
}

impl LaneState {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        lane_idx: usize,
        cfg: &MdnodeConfig,
        cluster_store: Arc<dyn ClusterMetaStore>,
        shard_zero: ShardZero,
        lease_status: Arc<LeaseStatus>,
        bg_tx: Producer<BgJob>,
        shared_temp_pins: Arc<Mutex<TempPinTable>>,
    ) -> Self {
        let lane_mem_budget = (cfg.memtable_budget_bytes / cfg.lanes.max(1)).max(1024);
        let lane_bc_budget = (cfg.block_cache_bytes / cfg.lanes.max(1)).max(1024);
        Self {
            inner: UnsafeCell::new(LaneInner {
                _lane_idx: lane_idx,
                node_id: cfg.node_id,
                owner_addr: cfg.bind_addr.to_string(),
                started_at: Instant::now(),
                data_dir: cfg.data_dir.clone(),
                split_threshold_bytes: cfg.split_threshold_bytes,
                memtable_budget_bytes: lane_mem_budget,
                tombstone_compaction_ratio: cfg.tombstone_compaction_ratio,
                clamped_waste_threshold: cfg.clamped_waste_threshold,
                cluster_store,
                shard_zero,
                shard_route_cache: BTreeMap::new(),
                lease_status,
                open_shards: OpenShardCache::new(cfg.max_open_shards),
                tx_table: TxTable::new(lane_idx),
                block_cache: BlockCacheTracker::new(lane_bc_budget),
                bg_tx,
                committed_seq: 1,
                next_sst_chunk_id: 0x2000_0000_0000_0000_0000_0000_0000_0000u128
                    | ((cfg.node_id as u128) << 64)
                    | ((lane_idx as u128) << 48)
                    | 1,
                shared_temp_pins,
                next_fiber_id: 1,
            }),
        }
    }

    #[inline]
    #[allow(clippy::mut_from_ref)]
    unsafe fn get_mut(&self) -> &mut LaneInner {
        &mut *self.inner.get()
    }

    /// Execute a single RPC on a pooled `reactor::Fiber`.
    pub fn handle_request(&self, req: RpcRequest) -> RpcResponse {
        let fiber_id = unsafe {
            let st = self.get_mut();
            let id = st.next_fiber_id;
            st.next_fiber_id = st.next_fiber_id.saturating_add(1);
            id
        };
        let state_ptr = self as *const LaneState as usize;
        let out: Rc<RefCell<Option<RpcResponse>>> = Rc::new(RefCell::new(None));
        let out_slot = Rc::clone(&out);
        let mut fiber = Fiber::new(move |api: &FiberApi<'_>| {
            // SAFETY: Fiber runs exclusively on this lane thread and never yields
            // while holding a borrow into `LaneInner`.
            let lane = unsafe { &*(state_ptr as *const LaneState) };
            let resp = dispatch_on_fiber(lane, fiber_id, req, api);
            *out_slot.borrow_mut() = Some(resp);
            Ok(())
        });
        loop {
            match fiber.poll(now_ms()) {
                FiberStatus::Done => {
                    return out.borrow_mut().take().unwrap_or_else(|| {
                        rpc_err(
                            ErrorCode::IoError,
                            "fiber finished without response",
                            0,
                            0,
                            String::new(),
                        )
                    });
                }
                FiberStatus::Waiting(_) => {
                    // Cooperative single-thread yield point; re-poll.
                    continue;
                }
            }
        }
    }

    /// Reclaim expired interactive transactions on this lane.
    pub fn reap_expired_txs(&self) {
        let now = now_ms();
        let st = unsafe { self.get_mut() };
        let expired = st.tx_table.take_expired(now);
        for tx in expired {
            if let Some(shard) = st.open_shards.get_mut(tx.shard_id) {
                let _ = shard.sql_db.execute("ROLLBACK");
                shard.lock.release();
            }
        }
    }

    /// Clean shutdown: rollback idle open txs and flush all open shards to storage.
    pub fn flush_and_shutdown(&self) {
        let st = unsafe { self.get_mut() };
        for tx in st.tx_table.remove_all() {
            if let Some(shard) = st.open_shards.get_mut(tx.shard_id) {
                let _ = shard.sql_db.execute("ROLLBACK");
                shard.lock.release();
            }
        }
        let shard_ids: Vec<u64> = st.open_shards.shards.keys().copied().collect();
        for sid in shard_ids {
            if let Err(e) = st.flush_shard(sid) {
                eprintln!(
                    "mdnode {}: failed to flush shard {sid} during shutdown: {e}",
                    st.node_id
                );
            }
        }
    }
}

fn dispatch_on_fiber(
    lane: &LaneState,
    fiber_id: u64,
    req: RpcRequest,
    _api: &FiberApi<'_>,
) -> RpcResponse {
    // Reap any expired interactive transactions before handling the request.
    lane.reap_expired_txs();
    match req {
        RpcRequest::Exec {
            shard_id,
            route_epoch,
            request_id,
            sql,
            params,
        } => handle_exec(lane, fiber_id, shard_id, route_epoch, request_id, sql, params),
        RpcRequest::Query {
            shard_id,
            route_epoch,
            sql,
            params,
            limit,
            cursor,
        } => handle_query(lane, shard_id, route_epoch, sql, params, limit, cursor),
        RpcRequest::TxBegin {
            shard_id,
            route_epoch,
            ttl_ms,
        } => handle_tx_begin(lane, fiber_id, shard_id, route_epoch, ttl_ms),
        RpcRequest::TxStep {
            shard_id,
            tx_id,
            sql,
            params,
            savepoint_op,
        } => handle_tx_step(lane, shard_id, tx_id, sql, params, savepoint_op),
        RpcRequest::TxCommit {
            shard_id,
            tx_id,
            request_id,
        } => handle_tx_commit(lane, shard_id, tx_id, request_id),
        RpcRequest::TxRollback { shard_id, tx_id } => handle_tx_rollback(lane, shard_id, tx_id),
        RpcRequest::Ddl {
            group_name,
            ddl_sql,
            request_id,
        } => handle_ddl(lane, group_name, ddl_sql, request_id),
        RpcRequest::Split {
            shard_id,
            split_key,
            request_id,
        } => handle_split(lane, shard_id, split_key, request_id),
        RpcRequest::Compact {
            shard_id,
            cf_id,
            force_rewrite_clamped,
        } => handle_compact(lane, shard_id, cf_id, force_rewrite_clamped),
        RpcRequest::ScanRange {
            shard_id,
            route_epoch,
            cf_id,
            low_key,
            high_key,
            limit,
        } => handle_scan_range(lane, shard_id, route_epoch, cf_id, low_key, high_key, limit),
        RpcRequest::SkipScanPrefixes {
            shard_id,
            route_epoch,
            cf_id,
            prefix_len,
            start_key,
            limit,
        } => handle_skip_scan(
            lane,
            shard_id,
            route_epoch,
            cf_id,
            prefix_len,
            start_key,
            limit,
        ),
        RpcRequest::OutboxApply {
            target_shard_id,
            source_shard_id,
            entries,
        } => handle_outbox_apply(lane, target_shard_id, source_shard_id, entries),
        RpcRequest::TempPin {
            target_hash,
            ttl_ms,
            request_id,
        } => handle_temp_pin(lane, target_hash, ttl_ms, request_id),
        RpcRequest::SyncRoutes {
            since_route_epoch,
            limit,
        } => handle_sync_routes(lane, since_route_epoch, limit),
        RpcRequest::Health => handle_health(lane),
    }
}

fn rpc_err(
    code: ErrorCode,
    message: impl Into<String>,
    latest_route_epoch: u64,
    owner_node_id: u64,
    owner_addr: String,
) -> RpcResponse {
    RpcResponse::Error(RpcErrorPayload {
        code,
        message: message.into(),
        latest_route_epoch,
        owner_node_id,
        owner_addr,
    })
}

impl LaneInner {
    fn check_lease_valid(&self) -> Result<(), RpcResponse> {
        if !self.lease_status.is_valid() {
            return Err(rpc_err(
                ErrorCode::LeaseLost,
                "host lease expired or invalid",
                self.shard_zero.latest_route_epoch(),
                self.node_id,
                self.owner_addr.clone(),
            ));
        }
        Ok(())
    }

    fn lsm_config(&self) -> LsmConfig {
        LsmConfig {
            tombstone_compaction_ratio: self.tombstone_compaction_ratio,
            clamped_waste_threshold: self.clamped_waste_threshold,
            ..LsmConfig::default()
        }
    }

    fn check_shard_epoch(
        &mut self,
        shard_id: u64,
        route_epoch: u64,
        require_owner: bool,
    ) -> Result<ShardRecord, RpcResponse> {
        let cur_gen = self.shard_zero.route_gen();
        let rec = if let Some((seen_gen, cached)) = self.shard_route_cache.get(&shard_id) {
            if *seen_gen == cur_gen {
                cached.clone()
            } else {
                let fresh = match self.shard_zero.get_shard(shard_id) {
                    Some(r) => r,
                    None => self.shard_zero.ensure_shard(
                        shard_id,
                        1,
                        self.node_id,
                        &self.owner_addr,
                        self.lease_status.epoch(),
                    ),
                };
                self.shard_route_cache
                    .insert(shard_id, (cur_gen, fresh.clone()));
                fresh
            }
        } else {
            let fresh = match self.shard_zero.get_shard(shard_id) {
                Some(r) => r,
                None => self.shard_zero.ensure_shard(
                    shard_id,
                    1,
                    self.node_id,
                    &self.owner_addr,
                    self.lease_status.epoch(),
                ),
            };
            self.shard_route_cache
                .insert(shard_id, (cur_gen, fresh.clone()));
            fresh
        };
        if require_owner && rec.owner_node_id != self.node_id {
            return Err(rpc_err(
                ErrorCode::NotOwner,
                format!("shard {shard_id} owned by node {}", rec.owner_node_id),
                rec.route_epoch,
                rec.owner_node_id,
                rec.owner_addr,
            ));
        }
        if rec.state == "split" {
            return Err(rpc_err(
                ErrorCode::StaleEpoch,
                format!("shard {shard_id} has been split"),
                self.shard_zero.latest_route_epoch(),
                rec.owner_node_id,
                rec.owner_addr,
            ));
        }
        if rec.state == "splitting" {
            return Err(rpc_err(
                ErrorCode::ShardSplitting,
                format!("shard {shard_id} is currently splitting"),
                self.shard_zero.latest_route_epoch(),
                rec.owner_node_id,
                rec.owner_addr,
            ));
        }
        if route_epoch != 0 && route_epoch < rec.route_epoch {
            return Err(rpc_err(
                ErrorCode::StaleEpoch,
                format!(
                    "stale route_epoch {route_epoch} < current {}",
                    rec.route_epoch
                ),
                self.shard_zero.latest_route_epoch(),
                rec.owner_node_id,
                rec.owner_addr,
            ));
        }
        Ok(rec)
    }

    fn shard_file_path(&self, shard_id: u64) -> PathBuf {
        self.data_dir.join(format!("shard_{shard_id}.json"))
    }

    fn shard_chunk_id(shard_id: u64) -> u128 {
        0x1000_0000_0000_0000_0000_0000_0000_0000u128 | (shard_id as u128)
    }

    fn flush_shard(&mut self, shard_id: u64) -> Result<(), String> {
        let (bytes, size_bytes) = {
            let Some(shard) = self.open_shards.shards.get_mut(&shard_id) else {
                return Ok(());
            };
            shard.recompute_approx_bytes();
            let snap = shard.to_snapshot();
            let bytes =
                serde_json::to_vec(&snap).map_err(|e| format!("encode shard {shard_id}: {e}"))?;
            (bytes, snap.approx_bytes)
        };
        let chunk_id = Self::shard_chunk_id(shard_id);

        // Persist to local data_dir fallback as well as ClusterMetaStore chunk.
        if std::fs::create_dir_all(&self.data_dir).is_ok() {
            let _ = std::fs::write(self.shard_file_path(shard_id), &bytes);
        }
        self.cluster_store.put_chunk(chunk_id, bytes)?;
        self.shard_zero
            .update_shard_manifest(shard_id, chunk_id, size_bytes);
        self.block_cache.record_access(chunk_id, size_bytes as usize);
        if let Some(shard) = self.open_shards.shards.get_mut(&shard_id) {
            shard.dirty = false;
        }
        let _ = self.bg_tx.push(BgJob::ShardFlushed {
            shard_id,
            manifest_chunk_id: chunk_id,
            size_bytes,
        });
        Ok(())
    }

    fn ensure_shard_open(&mut self, shard_id: u64, group_id: u64) -> Result<&mut ShardState, String> {
        if self.open_shards.contains(shard_id) {
            return Ok(self.open_shards.get_mut(shard_id).expect("shard open"));
        }
        while let Some(victim_id) = self.open_shards.pick_victim(shard_id) {
            self.flush_shard(victim_id)?;
            let _ = self.open_shards.remove(victim_id);
        }
        let chunk_id = Self::shard_chunk_id(shard_id);
        let loaded_bytes = if let Ok(Some(b)) = self.cluster_store.get_chunk(chunk_id) {
            Some(b)
        } else {
            std::fs::read(self.shard_file_path(shard_id)).ok()
        };
        let shard = if let Some(bytes) = loaded_bytes {
            let snap: PersistedShard = serde_json::from_slice(&bytes)
                .map_err(|e| format!("decode shard {shard_id}: {e}"))?;
            self.block_cache.record_access(chunk_id, bytes.len());
            ShardState::from_snapshot(snap, self.lsm_config())?
        } else {
            ShardState::open_new(shard_id, group_id, self.lsm_config())?
        };
        self.open_shards.insert(shard);
        Ok(self.open_shards.get_mut(shard_id).expect("just inserted"))
    }

    fn maybe_hint_bg(&mut self, shard_id: u64) {
        let mem_bytes = self.open_shards.total_memtable_bytes();
        if mem_bytes > self.memtable_budget_bytes {
            let _ = self.bg_tx.push(BgJob::Compact {
                shard_id,
                cf_id: None,
                force_rewrite_clamped: false,
            });
        }
        if let Some(shard) = self.open_shards.shards.get(&shard_id) {
            if should_auto_split(shard.approx_bytes, self.split_threshold_bytes) {
                let _ = self.bg_tx.push(BgJob::AutoSplit {
                    shard_id,
                    size_bytes: shard.approx_bytes,
                });
            }
        }
    }

    fn sync_sys_table_groups_on_shard0(&mut self) -> Result<(), String> {
        let groups = self.shard_zero.table_groups();
        let shard0 = self.ensure_shard_open(0, 0)?;
        for g in groups {
            let mut sql = String::from(
                "INSERT INTO sys_table_groups \
                 (group_id, group_name, shard_strategy, ddl_sql, schema_version, created_at_ms) \
                 VALUES (",
            );
            sql.push_str(&g.group_id.to_string());
            sql.push_str(", ");
            append_sql_literal(&mut sql, &SqlValue::Text(g.group_name));
            sql.push_str(", ");
            append_sql_literal(&mut sql, &SqlValue::Text(g.shard_strategy));
            sql.push_str(", ");
            append_sql_literal(&mut sql, &SqlValue::Text(g.ddl_sql));
            sql.push_str(", ");
            sql.push_str(&g.schema_version.to_string());
            sql.push_str(", ");
            sql.push_str(&g.created_at_ms.to_string());
            sql.push_str(
                ") ON CONFLICT(group_name) DO UPDATE SET \
                 shard_strategy = excluded.shard_strategy, \
                 ddl_sql = excluded.ddl_sql, \
                 schema_version = excluded.schema_version",
            );
            shard0.sql_db.execute(&sql).map_err(|e| e.to_string())?;
        }
        Ok(())
    }
}

fn handle_exec(
    lane: &LaneState,
    fiber_id: u64,
    shard_id: u64,
    route_epoch: u64,
    request_id: u64,
    sql: String,
    params: Vec<SqlValue>,
) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    if let Err(resp) = st.check_lease_valid() {
        return resp;
    }
    let rec = match st.check_shard_epoch(shard_id, route_epoch, true) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    let shard = match st.ensure_shard_open(shard_id, rec.group_id) {
        Ok(s) => s,
        Err(e) => return rpc_err(ErrorCode::IoError, e, rec.route_epoch, st.node_id, st.owner_addr.clone()),
    };
    if let Some(cached) = shard.dedupe.get(request_id) {
        return cached;
    }
    if !shard.lock.try_acquire() {
        shard.lock.enqueue_waiter(fiber_id);
        return rpc_err(
            ErrorCode::Overloaded,
            format!("shard {shard_id} locked by active transaction"),
            rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        );
    }

    let rendered = render_sql_with_params(&sql, &params);
    let exec_res = exec_sql_on_shard(shard, &rendered, false);
    shard.lock.release();

    match exec_res {
        Ok((rows_affected, last_insert_rowid)) => {
            shard.dirty = true;
            let r = RpcResponse::Exec {
                rows_affected,
                last_insert_rowid,
            };
            shard.dedupe.insert(request_id, r.clone());
            st.maybe_hint_bg(shard_id);
            r
        }
        Err(e) => rpc_err(
            ErrorCode::SqlError,
            e,
            rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        ),
    }
}

fn handle_query(
    lane: &LaneState,
    shard_id: u64,
    route_epoch: u64,
    sql: String,
    params: Vec<SqlValue>,
    limit: u32,
    cursor: Vec<u8>,
) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    let rec = match st.check_shard_epoch(shard_id, route_epoch, false) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    if shard_id == 0 {
        if let Err(e) = st.sync_sys_table_groups_on_shard0() {
            return rpc_err(
                ErrorCode::IoError,
                e,
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            );
        }
    }
    let shard = match st.ensure_shard_open(shard_id, rec.group_id) {
        Ok(s) => s,
        Err(e) => return rpc_err(ErrorCode::IoError, e, rec.route_epoch, st.node_id, st.owner_addr.clone()),
    };
    let rendered = render_sql_with_params(&sql, &params);
    let offset = decode_cursor_offset(&cursor);
    let page_limit = if limit == 0 {
        MAX_ROWS_PER_PAGE
    } else {
        (limit as usize).min(MAX_ROWS_PER_PAGE)
    };
    match shard.sql_db.query_rows_with_columns(&rendered) {
        Ok((columns, all_rows)) => {
            let total = all_rows.len();
            let start = offset.min(total);
            let end = start.saturating_add(page_limit).min(total);
            let has_more = end < total;
            let rows: Vec<SqlRow> = all_rows[start..end]
                .iter()
                .map(|r| SqlRow {
                    values: r.iter().map(turso_value_to_proto).collect(),
                })
                .collect();
            let next_cursor = if has_more {
                (end as u64).to_le_bytes().to_vec()
            } else {
                Vec::new()
            };
            RpcResponse::Query {
                columns,
                rows,
                next_cursor,
                has_more,
            }
        }
        Err(e) => rpc_err(
            ErrorCode::SqlError,
            e.to_string(),
            rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        ),
    }
}

fn handle_tx_begin(
    lane: &LaneState,
    fiber_id: u64,
    shard_id: u64,
    route_epoch: u64,
    ttl_ms: u64,
) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    if let Err(resp) = st.check_lease_valid() {
        return resp;
    }
    let rec = match st.check_shard_epoch(shard_id, route_epoch, true) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    let shard = match st.ensure_shard_open(shard_id, rec.group_id) {
        Ok(s) => s,
        Err(e) => return rpc_err(ErrorCode::IoError, e, rec.route_epoch, st.node_id, st.owner_addr.clone()),
    };
    if !shard.lock.try_acquire() {
        shard.lock.enqueue_waiter(fiber_id);
        return rpc_err(
            ErrorCode::Overloaded,
            format!("shard {shard_id} busy with another transaction"),
            rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        );
    }
    if let Err(e) = shard.sql_db.execute("BEGIN") {
        shard.lock.release();
        return rpc_err(
            ErrorCode::SqlError,
            e.to_string(),
            rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        );
    }
    let (tx_id, expires_at_ms) = st.tx_table.begin(shard_id, ttl_ms, now_ms());
    RpcResponse::TxBegin {
        tx_id,
        expires_at_ms,
    }
}

fn handle_tx_step(
    lane: &LaneState,
    shard_id: u64,
    tx_id: u64,
    sql: String,
    params: Vec<SqlValue>,
    savepoint_op: SavepointOp,
) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    if let Err(resp) = st.check_lease_valid() {
        return resp;
    }
    let now = now_ms();
    let (sp_sql, undo_push) = {
        let Some(tx) = st.tx_table.entries.get_mut(&tx_id) else {
            return rpc_err(
                ErrorCode::TxExpired,
                format!("transaction {tx_id} not found or expired"),
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            );
        };
        if tx.shard_id != shard_id || tx.expires_at_ms <= now {
            let expired_sid = tx.shard_id;
            st.tx_table.entries.remove(&tx_id);
            if let Some(shard) = st.open_shards.get_mut(expired_sid) {
                let _ = shard.sql_db.execute("ROLLBACK");
                shard.lock.release();
            }
            return rpc_err(
                ErrorCode::TxExpired,
                format!("transaction {tx_id} expired"),
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            );
        }

        // Validate and apply optional savepoint operation before the statement.
        let sp_sql = match savepoint_op {
            SavepointOp::None => None,
            SavepointOp::Begin(name) => {
                if let Err(msg) = validate_savepoint_name(&name) {
                    return rpc_err(
                        ErrorCode::InvalidArgument,
                        msg,
                        st.shard_zero.latest_route_epoch(),
                        st.node_id,
                        st.owner_addr.clone(),
                    );
                }
                let log_len = tx.redo_sql_log.len();
                tx.savepoints.push((name.clone(), log_len));
                Some(format!("SAVEPOINT {name}"))
            }
            SavepointOp::Release(name) => {
                if let Err(msg) = validate_savepoint_name(&name) {
                    return rpc_err(
                        ErrorCode::InvalidArgument,
                        msg,
                        st.shard_zero.latest_route_epoch(),
                        st.node_id,
                        st.owner_addr.clone(),
                    );
                }
                if let Some(pos) = tx.savepoints.iter().rposition(|(n, _)| n == &name) {
                    tx.savepoints.truncate(pos);
                }
                Some(format!("RELEASE SAVEPOINT {name}"))
            }
            SavepointOp::RollbackTo(name) => {
                if let Err(msg) = validate_savepoint_name(&name) {
                    return rpc_err(
                        ErrorCode::InvalidArgument,
                        msg,
                        st.shard_zero.latest_route_epoch(),
                        st.node_id,
                        st.owner_addr.clone(),
                    );
                }
                if let Some(pos) = tx.savepoints.iter().rposition(|(n, _)| n == &name) {
                    let log_len = tx.savepoints[pos].1;
                    tx.redo_sql_log.truncate(log_len);
                    tx.savepoints.truncate(pos + 1);
                }
                Some(format!("ROLLBACK TO SAVEPOINT {name}"))
            }
        };
        (sp_sql, tx_id)
    };

    let group_id = st
        .shard_zero
        .get_shard(shard_id)
        .map(|r| r.group_id)
        .unwrap_or(1);
    let shard = match st.ensure_shard_open(shard_id, group_id) {
        Ok(s) => s,
        Err(e) => {
            return rpc_err(
                ErrorCode::IoError,
                e,
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            )
        }
    };
    if let Some(s) = sp_sql {
        if let Err(e) = shard.sql_db.execute(&s) {
            return rpc_err(
                ErrorCode::SqlError,
                e.to_string(),
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            );
        }
    }

    let trimmed = sql.trim();
    if trimmed.is_empty() {
        return RpcResponse::TxStep {
            rows_affected: 0,
            columns: Vec::new(),
            rows: Vec::new(),
        };
    }

    let rendered = render_sql_with_params(trimmed, &params);
    let first_kw = rendered.split_whitespace().next().unwrap_or("");
    if first_kw.eq_ignore_ascii_case("SELECT")
        || first_kw.eq_ignore_ascii_case("WITH")
        || first_kw.eq_ignore_ascii_case("PRAGMA")
    {
        match shard.sql_db.query_rows_with_columns(&rendered) {
            Ok((columns, raw_rows)) => {
                let rows = raw_rows
                    .iter()
                    .map(|r| SqlRow {
                        values: r.iter().map(turso_value_to_proto).collect(),
                    })
                    .collect();
                RpcResponse::TxStep {
                    rows_affected: 0,
                    columns,
                    rows,
                }
            }
            Err(e) => rpc_err(
                ErrorCode::SqlError,
                e.to_string(),
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            ),
        }
    } else {
        match shard.sql_db.execute(&rendered) {
            Ok(()) => {
                if let Some(tx) = st.tx_table.entries.get_mut(&undo_push) {
                    tx.redo_sql_log.push(rendered);
                }
                RpcResponse::TxStep {
                    rows_affected: 1,
                    columns: Vec::new(),
                    rows: Vec::new(),
                }
            }
            Err(e) => rpc_err(
                ErrorCode::SqlError,
                e.to_string(),
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            ),
        }
    }
}

fn handle_tx_commit(lane: &LaneState, shard_id: u64, tx_id: u64, request_id: u64) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    if let Err(resp) = st.check_lease_valid() {
        return resp;
    }
    if let Some(shard) = st.open_shards.get_mut(shard_id) {
        if let Some(cached) = shard.dedupe.get(request_id) {
            return cached;
        }
    }
    let Some(tx) = st.tx_table.entries.remove(&tx_id) else {
        return rpc_err(
            ErrorCode::TxExpired,
            format!("transaction {tx_id} not found or expired"),
            st.shard_zero.latest_route_epoch(),
            st.node_id,
            st.owner_addr.clone(),
        );
    };
    if tx.shard_id != shard_id || tx.expires_at_ms <= now_ms() {
        if let Some(shard) = st.open_shards.get_mut(tx.shard_id) {
            let _ = shard.sql_db.execute("ROLLBACK");
            shard.lock.release();
        }
        return rpc_err(
            ErrorCode::TxExpired,
            format!("transaction {tx_id} expired"),
            st.shard_zero.latest_route_epoch(),
            st.node_id,
            st.owner_addr.clone(),
        );
    }

    let seq = st.committed_seq;
    let group_id = st
        .shard_zero
        .get_shard(shard_id)
        .map(|r| r.group_id)
        .unwrap_or(1);
    let shard = match st.ensure_shard_open(shard_id, group_id) {
        Ok(s) => s,
        Err(e) => {
            return rpc_err(
                ErrorCode::IoError,
                e,
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            )
        }
    };
    let res = shard.sql_db.execute("COMMIT");
    shard.lock.release();
    match res {
        Ok(()) => {
            let added_sql_bytes: u64 = tx.redo_sql_log.iter().map(|s| s.len() as u64).sum();
            shard.sql_replay.extend(tx.redo_sql_log);
            shard.approx_bytes = shard.approx_bytes.saturating_add(added_sql_bytes);
            shard.dirty = true;
            let resp = RpcResponse::TxCommit { committed_seq: seq };
            shard.dedupe.insert(request_id, resp.clone());
            st.committed_seq = st.committed_seq.saturating_add(1);
            resp
        }
        Err(e) => rpc_err(
            ErrorCode::SqlError,
            e.to_string(),
            st.shard_zero.latest_route_epoch(),
            st.node_id,
            st.owner_addr.clone(),
        ),
    }
}

fn handle_tx_rollback(lane: &LaneState, shard_id: u64, tx_id: u64) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    if let Some(tx) = st.tx_table.entries.get(&tx_id) {
        if tx.shard_id != shard_id {
            return rpc_err(
                ErrorCode::InvalidArgument,
                format!(
                    "transaction {tx_id} belongs to shard {}, not {shard_id}",
                    tx.shard_id
                ),
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            );
        }
    }
    let Some(tx) = st.tx_table.entries.remove(&tx_id) else {
        return RpcResponse::TxRollback;
    };
    if let Some(shard) = st.open_shards.get_mut(tx.shard_id) {
        let _ = shard.sql_db.execute("ROLLBACK");
        shard.lock.release();
    }
    RpcResponse::TxRollback
}

fn handle_ddl(lane: &LaneState, group_name: String, ddl_sql: String, request_id: u64) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    if let Err(resp) = st.check_lease_valid() {
        return resp;
    }
    // Parse extended DDL (falling back to plain SQLite DDL when needed).
    let strategy = match parse_statements(&ddl_sql) {
        Ok(stmts) => stmts
            .iter()
            .find_map(|s| match s {
                MorzeStmt::CreateTableGroup(g) => Some(format!("{:?}", g.strategy)),
                _ => None,
            })
            .unwrap_or_else(|| "Hash".to_string()),
        Err(_) => "Hash".to_string(),
    };
    let group_rec = st
        .shard_zero
        .register_table_group(&group_name, &strategy, &ddl_sql);

    // Ensure a default shard 1 exists for this group on this node and apply DDL there.
    let target_shard_id = 1u64;
    let shard_rec = st.shard_zero.ensure_shard(
        target_shard_id,
        group_rec.group_id,
        st.node_id,
        &st.owner_addr,
        st.lease_status.epoch(),
    );
    let shard = match st.ensure_shard_open(shard_rec.shard_id, group_rec.group_id) {
        Ok(s) => s,
        Err(e) => {
            return rpc_err(
                ErrorCode::IoError,
                e,
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            )
        }
    };
    if let Some(cached) = shard.dedupe.get(request_id) {
        return cached;
    }
    if let Err(e) = exec_sql_on_shard(shard, &ddl_sql, true) {
        return rpc_err(
            ErrorCode::SqlError,
            e,
            st.shard_zero.latest_route_epoch(),
            st.node_id,
            st.owner_addr.clone(),
        );
    }
    shard.dirty = true;
    let resp = RpcResponse::Ddl {
        schema_version: group_rec.schema_version,
    };
    shard.dedupe.insert(request_id, resp.clone());
    if st.open_shards.contains(0) {
        let _ = st.sync_sys_table_groups_on_shard0();
    }
    resp
}

fn handle_split(
    lane: &LaneState,
    shard_id: u64,
    split_key: Vec<u8>,
    request_id: u64,
) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    if let Err(resp) = st.check_lease_valid() {
        return resp;
    }
    let parent_rec = match st.check_shard_epoch(shard_id, 0, true) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    let (left_kv, right_kv, ddl_log, sql_replay, shared_ssts) = {
        let parent = match st.ensure_shard_open(shard_id, parent_rec.group_id) {
            Ok(s) => s,
            Err(e) => {
                return rpc_err(
                    ErrorCode::IoError,
                    e,
                    parent_rec.route_epoch,
                    st.node_id,
                    st.owner_addr.clone(),
                )
            }
        };
        if let Some(cached) = parent.dedupe.get(request_id) {
            return cached;
        }
        if parent.lock.locked {
            return rpc_err(
                ErrorCode::ShardSplitting,
                format!("cannot split shard {shard_id}: locked by active transaction"),
                parent_rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            );
        }
        let mut left_kv = BTreeMap::new();
        let mut right_kv = BTreeMap::new();
        for ((cf, k), v) in &parent.kv_live {
            if k.as_slice() < split_key.as_slice() {
                left_kv.insert((*cf, k.clone()), v.clone());
            } else {
                right_kv.insert((*cf, k.clone()), v.clone());
            }
        }
        let mut shared_set = BTreeSet::new();
        if let Ok(split_res) = parent.lsm.manifest().split_manifest(&split_key) {
            for meta in split_res
                .left
                .iter_all_ssts()
                .chain(split_res.right.iter_all_ssts())
            {
                if meta.shared {
                    shared_set.insert(meta.chunk_id_128());
                }
            }
        } else {
            for meta in parent.lsm.manifest().iter_all_ssts() {
                if meta.shared {
                    shared_set.insert(meta.chunk_id_128());
                }
            }
        }
        let shared_ssts: Vec<u128> = shared_set.into_iter().collect();
        (
            left_kv,
            right_kv,
            parent.ddl_log.clone(),
            parent.sql_replay.clone(),
            shared_ssts,
        )
    };

    let left_id = st.shard_zero.alloc_shard_id();
    let right_id = st.shard_zero.alloc_shard_id();
    let child_lsm_cfg = st.lsm_config();

    // Materialize and persist BOTH child shards BEFORE mutating Shard 0 routing.
    let materialize_child = |child_id: u64,
                             kv: BTreeMap<(u32, Vec<u8>), Vec<u8>>,
                             ddl: &[String],
                             replay: &[String]|
     -> Result<(u128, u64), String> {
        let mut child = ShardState::open_new(child_id, parent_rec.group_id, child_lsm_cfg.clone())?;
        for s in ddl {
            child.sql_db.execute(s).map_err(|e| e.to_string())?;
        }
        for s in replay {
            child.sql_db.execute(s).map_err(|e| e.to_string())?;
        }
        child.ddl_log = ddl.to_vec();
        child.sql_replay = replay.to_vec();
        for ((cf, k), v) in kv {
            child.record_kv_put(cf, k, v);
        }
        child.recompute_approx_bytes();
        let bytes = serde_json::to_vec(&child.to_snapshot())
            .map_err(|e| format!("encode child shard {child_id}: {e}"))?;
        let cid = LaneInner::shard_chunk_id(child_id);
        std::fs::create_dir_all(&st.data_dir)
            .map_err(|e| format!("create data_dir for child shard {child_id}: {e}"))?;
        std::fs::write(st.shard_file_path(child_id), &bytes)
            .map_err(|e| format!("write child shard {child_id}: {e}"))?;
        st.cluster_store.put_chunk(cid, bytes)?;
        Ok((cid, child.approx_bytes))
    };

    let (left_cid, left_size) = match materialize_child(left_id, left_kv, &ddl_log, &sql_replay) {
        Ok(v) => v,
        Err(e) => {
            return rpc_err(
                ErrorCode::IoError,
                e,
                parent_rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            )
        }
    };
    let (right_cid, right_size) =
        match materialize_child(right_id, right_kv, &ddl_log, &sql_replay) {
            Ok(v) => v,
            Err(e) => {
                return rpc_err(
                    ErrorCode::IoError,
                    e,
                    parent_rec.route_epoch,
                    st.node_id,
                    st.owner_addr.clone(),
                )
            }
        };

    let left_rec = ShardRecord {
        shard_id: left_id,
        group_id: parent_rec.group_id,
        low_key: parent_rec.low_key.clone(),
        high_key: split_key.clone(),
        owner_node_id: st.node_id,
        owner_addr: st.owner_addr.clone(),
        host_lease_epoch: st.lease_status.epoch(),
        log_manifest_chunk_id: 0,
        manifest_chunk_id: left_cid,
        manifest_gen: 1,
        route_epoch: 0,
        size_bytes: left_size,
        state: "active".to_string(),
    };
    let right_rec = ShardRecord {
        shard_id: right_id,
        group_id: parent_rec.group_id,
        low_key: split_key.clone(),
        high_key: parent_rec.high_key.clone(),
        owner_node_id: st.node_id,
        owner_addr: st.owner_addr.clone(),
        host_lease_epoch: st.lease_status.epoch(),
        log_manifest_chunk_id: 0,
        manifest_chunk_id: right_cid,
        manifest_gen: 1,
        route_epoch: 0,
        size_bytes: right_size,
        state: "active".to_string(),
    };

    let new_route_epoch = match st.shard_zero.apply_split(
        shard_id,
        &split_key,
        left_rec,
        right_rec,
        &shared_ssts,
    ) {
        Ok(ep) => ep,
        Err(e) => {
            return rpc_err(
                ErrorCode::InvalidArgument,
                e,
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            )
        }
    };

    st.shard_zero
        .update_shard_manifest(left_id, left_cid, left_size);
    st.shard_zero
        .update_shard_manifest(right_id, right_cid, right_size);
    // Invalidate parent and refresh cached child route entries.
    let cache_gen = st.shard_zero.route_gen();
    st.shard_route_cache.remove(&shard_id);
    if let Some(lr) = st.shard_zero.get_shard(left_id) {
        st.shard_route_cache.insert(left_id, (cache_gen, lr));
    }
    if let Some(rr) = st.shard_zero.get_shard(right_id) {
        st.shard_route_cache.insert(right_id, (cache_gen, rr));
    }

    let resp = RpcResponse::Split {
        left_shard_id: left_id,
        right_shard_id: right_id,
        route_epoch: new_route_epoch,
    };
    if let Some(p) = st.open_shards.get_mut(shard_id) {
        p.dedupe.insert(request_id, resp.clone());
    }
    resp
}

fn handle_compact(
    lane: &LaneState,
    shard_id: u64,
    cf_id: Option<u32>,
    force_rewrite_clamped: bool,
) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    let rec = st.shard_zero.ensure_shard(
        shard_id,
        1,
        st.node_id,
        &st.owner_addr,
        st.lease_status.epoch(),
    );
    let mut next_chunk_id = st.next_sst_chunk_id;
    let store = Arc::clone(&st.cluster_store);
    let shard_zero = st.shard_zero.clone();
    let shard = match st.ensure_shard_open(shard_id, rec.group_id) {
        Ok(s) => s,
        Err(e) => {
            return rpc_err(
                ErrorCode::IoError,
                e,
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            )
        }
    };
    let cf = cf_id.unwrap_or(0);
    let mut files_compacted = 0u64;
    let mut bytes_rewritten = 0u64;
    let flushed_meta = match flush_memtable_to_store(
        &mut shard.lsm,
        cf,
        shard.next_lsn,
        store.as_ref(),
        &mut next_chunk_id,
    ) {
        Ok(m) => m,
        Err(e) => {
            return rpc_err(
                ErrorCode::IoError,
                e,
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            )
        }
    };
    if let Some(ref meta) = flushed_meta {
        files_compacted = files_compacted.saturating_add(1);
        bytes_rewritten = bytes_rewritten.saturating_add(meta.size_bytes);
    }
    let report = match run_compaction_cf(
        &mut shard.lsm,
        cf,
        store.as_ref(),
        &shard_zero,
        &mut next_chunk_id,
        force_rewrite_clamped,
    ) {
        Ok(r) => r,
        Err(e) => {
            return rpc_err(
                ErrorCode::IoError,
                e,
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            )
        }
    };
    files_compacted = files_compacted.saturating_add(report.files_compacted);
    bytes_rewritten = bytes_rewritten.saturating_add(report.bytes_rewritten);
    st.next_sst_chunk_id = next_chunk_id;
    let _ = st.bg_tx.push(BgJob::Compact {
        shard_id,
        cf_id,
        force_rewrite_clamped,
    });
    if !report.deleted_chunks.is_empty() {
        let _ = st.bg_tx.push(BgJob::GcManifests {
            obsolete_chunk_id: None,
            obsolete_at_ms: now_ms(),
        });
    }
    let _ = st.flush_shard(shard_id);
    RpcResponse::Compact {
        files_compacted,
        bytes_rewritten,
    }
}

fn handle_scan_range(
    lane: &LaneState,
    shard_id: u64,
    route_epoch: u64,
    cf_id: u32,
    low_key: Vec<u8>,
    high_key: Vec<u8>,
    limit: u32,
) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    let rec = match st.check_shard_epoch(shard_id, route_epoch, false) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    let chunk_store = ClusterChunkStore {
        store: Arc::clone(&st.cluster_store),
    };
    let shard = match st.ensure_shard_open(shard_id, rec.group_id) {
        Ok(s) => s,
        Err(e) => return rpc_err(ErrorCode::IoError, e, rec.route_epoch, st.node_id, st.owner_addr.clone()),
    };
    let cap = if limit == 0 {
        MAX_ROWS_PER_PAGE
    } else {
        (limit as usize).min(MAX_ROWS_PER_PAGE)
    };
    let mut pairs = Vec::new();
    let mut has_more = false;
    let mut probe = low_key;
    loop {
        let next = drive_cursor_op(&mut shard.lsm, cf_id, &chunk_store, |c| {
            c.seek_ge(&probe)
        });
        let (k, v) = match next {
            Ok(Some(kv)) => kv,
            Ok(None) => break,
            Err(e) => {
                return rpc_err(
                    ErrorCode::IoError,
                    e,
                    rec.route_epoch,
                    st.node_id,
                    st.owner_addr.clone(),
                );
            }
        };
        if !high_key.is_empty() && k.as_slice() >= high_key.as_slice() {
            break;
        }
        if pairs.len() >= cap {
            has_more = true;
            break;
        }
        probe = k.clone();
        probe.push(0);
        pairs.push(KvPair { key: k, val: v });
    }
    RpcResponse::ScanRange { pairs, has_more }
}

fn handle_skip_scan(
    lane: &LaneState,
    shard_id: u64,
    route_epoch: u64,
    cf_id: u32,
    prefix_len: u32,
    start_key: Vec<u8>,
    limit: u32,
) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    let rec = match st.check_shard_epoch(shard_id, route_epoch, false) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    if prefix_len == 0 {
        return rpc_err(
            ErrorCode::InvalidArgument,
            "prefix_len must be > 0",
            rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        );
    }
    let chunk_store = ClusterChunkStore {
        store: Arc::clone(&st.cluster_store),
    };
    let shard = match st.ensure_shard_open(shard_id, rec.group_id) {
        Ok(s) => s,
        Err(e) => return rpc_err(ErrorCode::IoError, e, rec.route_epoch, st.node_id, st.owner_addr.clone()),
    };
    let cap = if limit == 0 {
        morzedb_proto::MAX_PREFIXES_PER_SKIP_SCAN
    } else {
        (limit as usize).min(morzedb_proto::MAX_PREFIXES_PER_SKIP_SCAN)
    };
    let plen = prefix_len as usize;
    let mut prefixes = Vec::new();
    let mut has_more = false;
    let mut probe = start_key;
    loop {
        let next = drive_cursor_op(&mut shard.lsm, cf_id, &chunk_store, |c| {
            c.seek_ge(&probe)
        });
        let (k, _) = match next {
            Ok(Some(kv)) => kv,
            Ok(None) => break,
            Err(e) => {
                return rpc_err(
                    ErrorCode::IoError,
                    e,
                    rec.route_epoch,
                    st.node_id,
                    st.owner_addr.clone(),
                );
            }
        };
        if k.len() < plen {
            let mut next_probe = k;
            next_probe.push(0);
            probe = next_probe;
            continue;
        }
        let prefix = k[..plen].to_vec();
        if prefixes.len() >= cap {
            has_more = true;
            break;
        }
        prefixes.push(prefix.clone());
        match morze_next_prefix(&prefix) {
            Some(next_p) => probe = next_p,
            None => break,
        }
    }
    RpcResponse::SkipScanPrefixes { prefixes, has_more }
}

fn handle_outbox_apply(
    lane: &LaneState,
    target_shard_id: u64,
    source_shard_id: u64,
    entries: Vec<OutboxEntry>,
) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    if let Err(resp) = st.check_lease_valid() {
        return resp;
    }
    let rec = match st.check_shard_epoch(target_shard_id, 0, true) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    // Require entries in ascending `outbox_seq` order so watermark dedup is sound.
    for pair in entries.windows(2) {
        if pair[1].outbox_seq < pair[0].outbox_seq {
            return rpc_err(
                ErrorCode::InvalidArgument,
                format!(
                    "outbox entries out of order: {} before {}",
                    pair[0].outbox_seq, pair[1].outbox_seq
                ),
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            );
        }
    }
    let shard = match st.ensure_shard_open(target_shard_id, rec.group_id) {
        Ok(s) => s,
        Err(e) => return rpc_err(ErrorCode::IoError, e, rec.route_epoch, st.node_id, st.owner_addr.clone()),
    };
    let mut watermark = shard
        .outbox_watermarks
        .get(&source_shard_id)
        .copied()
        .unwrap_or(0);
    let mut applied_count = 0u64;
    for entry in entries {
        if entry.outbox_seq <= watermark {
            continue;
        }
        let key = entry.target_hash.clone();
        let existing = shard
            .kv_live
            .get(&(0, key.clone()))
            .filter(|v| v.len() >= 8)
            .map(|v| i64::from_le_bytes(v[..8].try_into().unwrap()))
            .unwrap_or(0);
        let updated = existing.saturating_add(entry.delta);
        let val = updated.to_le_bytes().to_vec();
        shard.record_kv_put(0, key, val);
        shard.outbox_applied.push(OutboxEntrySer {
            source_shard_id,
            outbox_seq: entry.outbox_seq,
            op_kind: entry.op_kind,
            target_hash: entry.target_hash,
            delta: entry.delta,
        });
        if shard.outbox_applied.len() > MAX_OUTBOX_APPLIED {
            let excess = shard.outbox_applied.len() - MAX_OUTBOX_APPLIED;
            shard.outbox_applied.drain(..excess);
        }
        watermark = entry.outbox_seq;
        applied_count = applied_count.saturating_add(1);
    }
    shard.outbox_watermarks.insert(source_shard_id, watermark);
    shard.dirty = true;
    let _ = st.bg_tx.push(BgJob::DrainOutbox {
        source_shard_id,
        target_shard_id,
    });
    RpcResponse::OutboxApply {
        applied_count,
        last_seq: watermark,
    }
}

fn handle_temp_pin(
    lane: &LaneState,
    target_hash: Vec<u8>,
    ttl_ms: u64,
    _request_id: u64,
) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    if let Err(resp) = st.check_lease_valid() {
        return resp;
    }
    let now = now_ms();
    let effective_ttl = if ttl_ms == 0 {
        DEFAULT_TEMP_PIN_TTL_MS
    } else {
        ttl_ms
    };
    let expires_at_ms = {
        let mut pins = st.shared_temp_pins.lock().expect("temp pins lock poisoned");
        pins.reap_expired(now);
        pins.pin(target_hash, effective_ttl, now)
    };
    RpcResponse::TempPin { expires_at_ms }
}

fn handle_sync_routes(lane: &LaneState, since_route_epoch: u64, limit: u32) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    let (routes, latest_route_epoch, has_more) = st.shard_zero.sync_routes(since_route_epoch, limit);
    RpcResponse::SyncRoutes {
        routes,
        latest_route_epoch,
        has_more,
    }
}

fn handle_health(lane: &LaneState) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    let shard_count = st.shard_zero.all_shard_ids().len() as u32;
    let uptime_ms = st.started_at.elapsed().as_millis() as u64;
    let status = if st.lease_status.is_valid() {
        "ok".to_string()
    } else {
        "lease_lost".to_string()
    };
    RpcResponse::Health {
        node_id: st.node_id,
        shard_count,
        uptime_ms,
        status,
    }
}

fn exec_sql_on_shard(
    shard: &mut ShardState,
    sql: &str,
    is_ddl: bool,
) -> Result<(u64, i64), String> {
    let parsed = parse_statements(sql);
    match parsed {
        Ok(stmts) => {
            let mut rows_affected = 0u64;
            for stmt in stmts {
                match stmt {
                    MorzeStmt::CreateTableGroup(g) => {
                        let _ = shard.catalog.create_table_group(&g.name, g.strategy);
                        shard.ddl_log.push(sql.to_string());
                    }
                    MorzeStmt::CreateTable(ct) => {
                        let _ = shard.catalog.create_table(&ct);
                        shard
                            .sql_db
                            .execute(&ct.normalized_sqlite_ddl)
                            .map_err(|e| e.to_string())?;
                        shard.ddl_log.push(ct.normalized_sqlite_ddl);
                    }
                    MorzeStmt::DropTable(dt) => {
                        let qname = quote_ident(&dt.name);
                        let drop_sql = if dt.if_exists {
                            format!("DROP TABLE IF EXISTS {qname}")
                        } else {
                            format!("DROP TABLE {qname}")
                        };
                        shard.sql_db.execute(&drop_sql).map_err(|e| e.to_string())?;
                        shard.ddl_log.push(drop_sql);
                    }
                    MorzeStmt::TruncateTable(tt) => {
                        let del = format!("DELETE FROM {}", quote_ident(&tt.name));
                        shard.sql_db.execute(&del).map_err(|e| e.to_string())?;
                        shard.approx_bytes = shard.approx_bytes.saturating_add(del.len() as u64);
                        shard.sql_replay.push(del);
                    }
                    MorzeStmt::SplitAt(_) | MorzeStmt::CompactShard(_) => {}
                    MorzeStmt::Sql(s) => {
                        shard.sql_db.execute(&s).map_err(|e| e.to_string())?;
                        shard.approx_bytes = shard.approx_bytes.saturating_add(s.len() as u64);
                        if is_ddl {
                            shard.ddl_log.push(s);
                        } else {
                            shard.sql_replay.push(s);
                            rows_affected = rows_affected.saturating_add(1);
                        }
                    }
                }
            }
            Ok((rows_affected, 0))
        }
        Err(_) => {
            shard.sql_db.execute(sql).map_err(|e| e.to_string())?;
            shard.approx_bytes = shard.approx_bytes.saturating_add(sql.len() as u64);
            if is_ddl {
                shard.ddl_log.push(sql.to_string());
                Ok((0, 0))
            } else {
                shard.sql_replay.push(sql.to_string());
                Ok((1, 0))
            }
        }
    }
}

fn decode_cursor_offset(cursor: &[u8]) -> usize {
    if cursor.len() >= 8 {
        u64::from_le_bytes(cursor[..8].try_into().unwrap()) as usize
    } else {
        0
    }
}

fn turso_value_to_proto(v: &Value) -> SqlValue {
    match v {
        Value::Null => SqlValue::Null,
        Value::Numeric(n) => match n {
            turso_core::Numeric::Integer(i) => SqlValue::Int(*i),
            turso_core::Numeric::Float(f) => SqlValue::Real(f64::from(*f)),
        },
        Value::Text(t) => SqlValue::Text(t.as_str().to_string()),
        Value::Blob(b) => SqlValue::Blob(b.to_vec()),
    }
}

/// Validate a SQLite savepoint identifier (`[A-Za-z_][A-Za-z0-9_]*`, max 64 chars).
pub fn validate_savepoint_name(name: &str) -> Result<&str, String> {
    if name.is_empty() || name.len() > 64 {
        return Err(format!("invalid savepoint name length: {}", name.len()));
    }
    let mut bytes = name.bytes();
    let first = bytes.next().unwrap();
    if !(first.is_ascii_alphabetic() || first == b'_') {
        return Err(format!("invalid savepoint name: '{name}'"));
    }
    if !bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_') {
        return Err(format!("invalid savepoint name: '{name}'"));
    }
    Ok(name)
}

/// Safely double-quote a SQL identifier, escaping embedded double quotes.
pub fn quote_ident(name: &str) -> String {
    let mut out = String::with_capacity(name.len() + 2);
    out.push('"');
    for ch in name.chars() {
        if ch == '"' {
            out.push('"');
        }
        out.push(ch);
    }
    out.push('"');
    out
}

/// Render bound SQL parameters into a SQLite statement string.
///
/// Supports both bare `?` and 1-indexed positional `?1`, `?2`, ... placeholders.
/// Skips single-quoted string literals (`''` escaped), double-quoted identifiers
/// (`""` escaped), `-- ...\n` line comments, and `/* ... */` block comments.
/// Non-finite floats (`NaN`, `+/-inf`) are rendered as `NULL`.
pub fn render_sql_with_params(sql: &str, params: &[SqlValue]) -> String {
    if params.is_empty() {
        return sql.to_string();
    }
    let mut out = String::with_capacity(sql.len() + params.len() * 8);
    let mut p_idx = 0usize;
    let mut chars = sql.chars().peekable();
    while let Some(ch) = chars.next() {
        // Single-quoted string literal (handles doubled '').
        if ch == '\'' {
            out.push(ch);
            while let Some(c) = chars.next() {
                out.push(c);
                if c == '\'' {
                    if chars.peek() == Some(&'\'') {
                        out.push(chars.next().unwrap());
                    } else {
                        break;
                    }
                }
            }
            continue;
        }
        // Double-quoted identifier (handles doubled "").
        if ch == '"' {
            out.push(ch);
            while let Some(c) = chars.next() {
                out.push(c);
                if c == '"' {
                    if chars.peek() == Some(&'"') {
                        out.push(chars.next().unwrap());
                    } else {
                        break;
                    }
                }
            }
            continue;
        }
        // Line comment: -- ... \n
        if ch == '-' && chars.peek() == Some(&'-') {
            out.push(ch);
            out.push(chars.next().unwrap());
            for c in chars.by_ref() {
                out.push(c);
                if c == '\n' {
                    break;
                }
            }
            continue;
        }
        // Block comment: /* ... */
        if ch == '/' && chars.peek() == Some(&'*') {
            out.push(ch);
            out.push(chars.next().unwrap());
            while let Some(c) = chars.next() {
                out.push(c);
                if c == '*' && chars.peek() == Some(&'/') {
                    out.push(chars.next().unwrap());
                    break;
                }
            }
            continue;
        }
        // Placeholder: ? or ?N (1-indexed).
        if ch == '?' {
            let mut digits = String::new();
            while let Some(&next) = chars.peek() {
                if next.is_ascii_digit() {
                    digits.push(chars.next().unwrap());
                } else {
                    break;
                }
            }
            if !digits.is_empty() {
                if let Ok(one_based) = digits.parse::<usize>() {
                    if one_based >= 1 && one_based - 1 < params.len() {
                        let idx = one_based - 1;
                        append_sql_literal(&mut out, &params[idx]);
                        if p_idx <= idx {
                            p_idx = idx + 1;
                        }
                        continue;
                    }
                }
                out.push('?');
                out.push_str(&digits);
            } else if p_idx < params.len() {
                append_sql_literal(&mut out, &params[p_idx]);
                p_idx += 1;
            } else {
                out.push('?');
            }
            continue;
        }
        out.push(ch);
    }
    out
}

fn append_sql_literal(out: &mut String, val: &SqlValue) {
    match val {
        SqlValue::Null => out.push_str("NULL"),
        SqlValue::Int(i) => out.push_str(&i.to_string()),
        SqlValue::Real(f) => {
            if f.is_finite() {
                out.push_str(&f.to_string());
            } else {
                out.push_str("NULL");
            }
        }
        SqlValue::Text(s) => {
            out.push('\'');
            for ch in s.chars() {
                if ch == '\'' {
                    out.push('\'');
                }
                out.push(ch);
            }
            out.push('\'');
        }
        SqlValue::Blob(b) => {
            out.push_str("X'");
            for byte in b {
                use std::fmt::Write;
                let _ = write!(out, "{byte:02X}");
            }
            out.push('\'');
        }
    }
}
