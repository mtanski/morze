//! Background worker thread (`dbnode-bg`) exclusively owning `ShardZero`,
//! `LfsShardStorage`, off-lane storage I/O, deferred unlink GC, outbox draining,
//! temporary pins, and failover watchdog.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, SyncSender};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use cnode::wire::Anchor;
use morze_lsm::{LsmEngine, LsmManifest};
use morzedb_turso_lsm::{decode_batch_ref, drive_cursor_batch_forward, WalOpRef};
use reactor::{
    lane_broadcast, BroadcastReceiver, BroadcastSender, WakeDoorbell, WakeReceiver, WakeSender,
};

use crate::backend::{now_ms, DbFsBackend, DbStorageError, LeaseFence};
use crate::backend_lfs::{CnodeLeaseBackend, LfsFsBackend};
use crate::config::DbnodeConfig;
use crate::lane::{
    BgJob, BgOffloadReq, BgOffloadResp, LaneControl, OpenedShardData, PendingReloadManifest,
    OUTBOX_WM_KEY_PREFIX, SYS_META_CF_ID,
};
use crate::leases::{LeaseStatus, Shard0LeaseManager};
use crate::meta::{RouteSnapshot, ShardZero};
use crate::meta_codec::{RootMetaPointer, ShardRecord, TableGroupRecord};
use crate::outbox::{OutboxBatchItem, OutboxDrainer, TempPinTable};
use crate::paths::{host_lease_key, shard0_dir, shard_manifest_path, temp_pins_path};
use crate::shard_storage::LfsShardStorage;
use crate::shard_storage_codec::ShardManifestPtr;
use crate::shard_storage_wal::DeferredUnlinkQueue;

use super::bg_maintenance::{CommittedFlushInfo, ServerBgResp};
use super::client::DbnodeRpcClient;

const BG_TICK_SLEEP: Duration = Duration::from_millis(5);
const UNLINK_DRAIN_BUDGET: usize = 32;
const OUTBOX_RETRY_BACKOFF_MS: u64 = 50;

/// Startup reply sent from `dbnode-bg` to `DbnodeServer::start_inner`.
pub type BgStartupReply =
    Result<(Arc<RouteSnapshot>, Vec<BroadcastReceiver<Arc<RouteSnapshot>>>), String>;

/// External control-plane commands enqueued into `dbnode-bg`.
pub enum BgExternalCmd {
    EnqueueOutbox {
        source_shard_id: u64,
        target_shard_id: u64,
        item: OutboxBatchItem,
    },
    TempPin {
        target_hash: Vec<u8>,
        ttl_ms: u64,
    },
    RegisterTableGroup {
        group_name: String,
        shard_strategy: String,
        shard_key_expr: String,
        created_at_ms: u64,
        reply: SyncSender<Result<TableGroupRecord, DbStorageError>>,
    },
    CreateShard {
        shard_id: u64,
        group_id: u64,
        low_key: Vec<u8>,
        high_key: Vec<u8>,
        owner_node_id: u64,
        owner_addr: String,
        owner_lane: u16,
        host_lease_epoch: u64,
        reply: SyncSender<Result<ShardRecord, DbStorageError>>,
    },
    ReassignShardOwner {
        shard_id: u64,
        owner_node_id: u64,
        owner_addr: String,
        owner_lane: u16,
        host_lease_epoch: u64,
        reply: SyncSender<Result<ShardRecord, DbStorageError>>,
    },
    SaveShard0Durable {
        reply: SyncSender<Result<(RootMetaPointer, Option<String>), DbStorageError>>,
    },
    RouteSnapshot {
        reply: SyncSender<Arc<RouteSnapshot>>,
    },
    ReaddirNames {
        path: String,
        reply: SyncSender<Result<Vec<String>, DbStorageError>>,
    },
}

/// Shared counters published by `dbnode-bg` for observability and tests.
#[derive(Default)]
pub struct BgStats {
    pub outbox_pending: AtomicUsize,
    pub outbox_acked_batches: AtomicU64,
    pub failover_reassignments: AtomicU64,
    pub shard0_reloads: AtomicU64,
    pub temp_pins_active: AtomicUsize,
    pub temp_pin_persist_errors: AtomicU64,
}

/// Wiring bundle passed to [`spawn_bg_worker`].
pub struct BgWorkerArgs {
    pub cfg: DbnodeConfig,
    pub transport_auth_token: Option<Vec<u8>>,
    pub lfs_anchor: Option<Anchor>,
    pub backend: Option<Arc<dyn DbFsBackend>>,
    pub host_lease_status: Arc<LeaseStatus>,
    pub shard0_lease: Option<Shard0LeaseManager>,
    pub bg_job_rxs: Vec<WakeReceiver<BgJob>>,
    pub offload_rxs: Vec<WakeReceiver<BgOffloadReq>>,
    pub offload_txs: Vec<WakeSender<ServerBgResp>>,
    pub ctrl_txs: Vec<WakeSender<LaneControl>>,
    pub lane_doorbells: Vec<Arc<WakeDoorbell>>,
    pub ext_rx: Receiver<BgExternalCmd>,
    pub startup_tx: SyncSender<BgStartupReply>,
    pub stats: Arc<BgStats>,
    pub stop: Arc<AtomicBool>,
}

pub(super) struct InflightLocalOutbox {
    pub(super) src: u64,
    pub(super) dst: u64,
    pub(super) sent_len: usize,
    pub(super) max_seq: u64,
}

pub(super) struct WorkerState {
    pub(super) cfg: DbnodeConfig,
    pub(super) transport_auth_token: Option<Vec<u8>>,
    pub(super) lfs_anchor: Option<Anchor>,
    pub(super) backend: Arc<dyn DbFsBackend>,
    pub(super) storage: LfsShardStorage,
    pub(super) shard0: ShardZero,
    pub(super) routes_tx: BroadcastSender<Arc<RouteSnapshot>>,
    pub(super) host_lease_status: Arc<LeaseStatus>,
    pub(super) shard0_lease: Option<Shard0LeaseManager>,
    pub(super) unlinks: DeferredUnlinkQueue,
    pub(super) outbox: OutboxDrainer,
    pub(super) temp_pins: TempPinTable,
    pub(super) ctrl_txs: Vec<WakeSender<LaneControl>>,
    pub(super) offload_txs: Vec<WakeSender<ServerBgResp>>,
    pub(super) inflight_local_outbox: HashMap<u64, InflightLocalOutbox>,
    pub(super) inflight_outbox_pairs: HashSet<(u64, u64)>,
    pub(super) outbox_pair_retry_at: HashMap<(u64, u64), u64>,
    pub(super) last_outbox_pending_by_src: HashMap<u64, u64>,
    pub(super) next_local_req_id: u64,
    pub(super) remote_clients: HashMap<SocketAddr, DbnodeRpcClient>,
    pub(super) last_seen_root_gen: u64,
    pub(super) stats: Arc<BgStats>,
}

impl WorkerState {
    pub(super) fn broadcast_routes(&mut self) {
        self.routes_tx.publish(self.shard0.route_snapshot());
    }

    pub(super) fn host_fence(&self) -> Result<LeaseFence, String> {
        let now = now_ms();
        if self.host_lease_status.is_valid(now) {
            Ok(LeaseFence {
                lease_key: host_lease_key(&self.cfg.tenant_id, self.cfg.node_id),
                expected_owner: self.cfg.node_id,
                expected_epoch: self.host_lease_status.epoch(),
            })
        } else {
            Err("host lease invalid or expired; failing closed".to_string())
        }
    }

    fn shard0_fence(&mut self) -> Option<LeaseFence> {
        let mgr = self.shard0_lease.as_mut()?;
        let now = now_ms();
        if mgr.status().is_valid(now) {
            Some(mgr.fence())
        } else {
            None
        }
    }

    pub(super) fn try_acquire_shard0_lease(&mut self) -> Option<LeaseFence> {
        if let Some(f) = self.shard0_fence() {
            return Some(f);
        }
        let mgr_res = if let Some(ref anchor) = self.lfs_anchor {
            match CnodeLeaseBackend::from_anchor(anchor) {
                Ok(lease_backend) => Shard0LeaseManager::start(
                    self.cfg.tenant_id.clone(),
                    self.cfg.node_id,
                    self.cfg.lease_ttl_ms,
                    lease_backend,
                ),
                Err(e) => Err(e),
            }
        } else {
            Shard0LeaseManager::start(
                self.cfg.tenant_id.clone(),
                self.cfg.node_id,
                self.cfg.lease_ttl_ms,
                Arc::clone(&self.backend),
            )
        };
        if let Ok(mgr) = mgr_res {
            let fence = mgr.fence();
            self.shard0_lease = Some(mgr);
            Some(fence)
        } else {
            None
        }
    }

    pub(super) fn push_ctrl(&mut self, lane: usize, msg: LaneControl) -> bool {
        let Some(tx) = self.ctrl_txs.get_mut(lane) else {
            return false;
        };
        tx.send(msg).is_ok()
    }

    pub(super) fn publish_outbox_pending_count(&mut self, source_shard_id: u64) {
        let count = self.outbox.pending_count_for_source(source_shard_id);
        let prev = self
            .last_outbox_pending_by_src
            .get(&source_shard_id)
            .copied()
            .unwrap_or(0);
        if count == prev {
            return;
        }
        let target_lane = if let Some(rec) = self.shard0.get_shard(source_shard_id) {
            (rec.owner_lane as usize) % self.ctrl_txs.len().max(1)
        } else {
            (source_shard_id as usize) % self.ctrl_txs.len().max(1)
        };
        if self.push_ctrl(
            target_lane,
            LaneControl::SetOutboxPending {
                shard_id: source_shard_id,
                count,
            },
        ) {
            if count == 0 {
                self.last_outbox_pending_by_src.remove(&source_shard_id);
            } else {
                self.last_outbox_pending_by_src
                    .insert(source_shard_id, count);
            }
        }
    }

    fn push_resp(&mut self, lane: usize, msg: ServerBgResp) -> bool {
        let Some(tx) = self.offload_txs.get_mut(lane) else {
            return false;
        };
        tx.send(msg).is_ok()
    }

    fn flush_outgoing(&mut self) {
        for tx in &mut self.ctrl_txs {
            tx.flush();
        }
        for tx in &mut self.offload_txs {
            tx.flush();
        }
        self.routes_tx.flush();
    }

    fn load_open_shard_data(&self, shard_id: u64) -> Result<OpenedShardData, String> {
        let loaded = self
            .storage
            .load_manifest(shard_id)
            .map_err(|e| format!("failed to load manifest for shard {shard_id}: {e}"))?;
        let (manifest_ptr, lsm_manifest, catalog_bytes) = match loaded {
            Some((ptr, file)) => {
                let lm = LsmManifest::decode(&file.lsm_manifest_bytes)
                    .map_err(|e| format!("corrupt LSM manifest for shard {shard_id}: {e}"))?;
                (Some(ptr), lm, file.catalog_bytes)
            }
            None => (
                None,
                LsmManifest::new(self.cfg.lsm.num_levels),
                Vec::new(),
            ),
        };
        let flushed_wal_seg = manifest_ptr.map(|p| p.flushed_wal_seg).unwrap_or(0);
        let flushed_tx_seq = manifest_ptr.map(|p| p.flushed_tx_seq).unwrap_or(0);
        let segs = self
            .storage
            .wal_list_segments(shard_id)
            .map_err(|e| format!("failed to list WAL segments for shard {shard_id}: {e}"))?;
        let mut wal_segments = Vec::new();
        for seg in segs.into_iter().filter(|s| s.seg_seq >= flushed_wal_seg) {
            let raw = self
                .backend
                .read_file(&seg.path)
                .map_err(|e| format!("failed to read WAL segment {}: {e}", seg.path))?;
            wal_segments.push((seg.seg_seq, raw));
        }

        // Load durable outbox watermarks off-lane from flushed SSTs + un-flushed WAL frames.
        let mut outbox_watermarks = BTreeMap::new();
        let mut outbox_max_seq = 0u64;
        let prefix_len = OUTBOX_WM_KEY_PREFIX.len();
        let record_wm = |wm_map: &mut BTreeMap<u64, u64>, max_s: &mut u64, k: &[u8], v: &[u8]| {
            if k.starts_with(OUTBOX_WM_KEY_PREFIX) && k.len() == prefix_len + 8 && v.len() == 8 {
                let src = u64::from_be_bytes([
                    k[prefix_len],
                    k[prefix_len + 1],
                    k[prefix_len + 2],
                    k[prefix_len + 3],
                    k[prefix_len + 4],
                    k[prefix_len + 5],
                    k[prefix_len + 6],
                    k[prefix_len + 7],
                ]);
                let wm = u64::from_be_bytes([v[0], v[1], v[2], v[3], v[4], v[5], v[6], v[7]]);
                wm_map.insert(src, wm);
                if wm > *max_s {
                    *max_s = wm;
                }
            }
        };
        let store = self.storage.sst_store(shard_id);
        let mut tmp_lsm = LsmEngine::open(self.cfg.lsm.clone(), lsm_manifest.clone());
        let mut start_key = OUTBOX_WM_KEY_PREFIX.to_vec();
        let mut raw_wms = Vec::new();
        loop {
            raw_wms.clear();
            let has_more = drive_cursor_batch_forward(
                &mut tmp_lsm,
                SYS_META_CF_ID,
                OUTBOX_WM_KEY_PREFIX,
                &start_key,
                1024,
                &store,
                &mut raw_wms,
            )
            .map_err(|e| format!("failed to load outbox watermarks for shard {shard_id}: {e}"))?;
            if raw_wms.is_empty() {
                break;
            }
            for (k, v) in &raw_wms {
                record_wm(&mut outbox_watermarks, &mut outbox_max_seq, k, v);
            }
            if !has_more {
                break;
            }
            let Some((last_k, _)) = raw_wms.last() else {
                break;
            };
            let mut next = last_k.clone();
            next.push(0);
            start_key = next;
        }
        let seg_count = wal_segments.len();
        for (idx, (_seg_seq, raw)) in wal_segments.iter().enumerate() {
            let is_highest = idx + 1 == seg_count;
            let mut off = 0usize;
            while off + 4 <= raw.len() {
                let len = u32::from_le_bytes([raw[off], raw[off + 1], raw[off + 2], raw[off + 3]])
                    as usize;
                let start = off + 4;
                let Some(end) = start.checked_add(len) else {
                    break;
                };
                if len == 0 || end > raw.len() {
                    if is_highest {
                        break;
                    }
                    break;
                }
                if let Ok(batch) = decode_batch_ref(&raw[start..end]) {
                    if batch.tx_seq > flushed_tx_seq {
                        for op in &batch.ops {
                            match op {
                                WalOpRef::Put { cf_id, key, val }
                                    if *cf_id == SYS_META_CF_ID =>
                                {
                                    record_wm(
                                        &mut outbox_watermarks,
                                        &mut outbox_max_seq,
                                        key,
                                        val,
                                    );
                                }
                                WalOpRef::Delete { cf_id, key }
                                    if *cf_id == SYS_META_CF_ID
                                        && key.starts_with(OUTBOX_WM_KEY_PREFIX)
                                        && key.len() == prefix_len + 8 =>
                                {
                                    let src = u64::from_be_bytes([
                                        key[prefix_len],
                                        key[prefix_len + 1],
                                        key[prefix_len + 2],
                                        key[prefix_len + 3],
                                        key[prefix_len + 4],
                                        key[prefix_len + 5],
                                        key[prefix_len + 6],
                                        key[prefix_len + 7],
                                    ]);
                                    outbox_watermarks.remove(&src);
                                }
                                WalOpRef::DropCf { cf_id } if *cf_id == SYS_META_CF_ID => {
                                    outbox_watermarks.clear();
                                    outbox_max_seq = 0;
                                }
                                WalOpRef::ClearPrefix { cf_id, prefix }
                                    if *cf_id == SYS_META_CF_ID =>
                                {
                                    if OUTBOX_WM_KEY_PREFIX.starts_with(prefix)
                                        || prefix.starts_with(OUTBOX_WM_KEY_PREFIX)
                                    {
                                        outbox_watermarks.retain(|&src, _| {
                                            let mut k = Vec::with_capacity(prefix_len + 8);
                                            k.extend_from_slice(OUTBOX_WM_KEY_PREFIX);
                                            k.extend_from_slice(&src.to_be_bytes());
                                            !k.starts_with(prefix)
                                        });
                                        outbox_max_seq =
                                            outbox_watermarks.values().copied().max().unwrap_or(0);
                                    }
                                }
                                _ => {}
                            }
                        }
                    }
                }
                off = end;
            }
        }

        let group_ddl_history = self
            .shard0
            .get_shard(shard_id)
            .map(|rec| self.shard0.ddl_history_for_group(rec.group_id))
            .unwrap_or_default();

        Ok(OpenedShardData {
            shard_id,
            manifest_ptr,
            lsm_manifest,
            catalog_bytes,
            wal_segments,
            outbox_watermarks,
            outbox_max_seq,
            group_ddl_history,
        })
    }

    fn persist_temp_pins(&self) {
        let bytes = match self.temp_pins.try_serialize() {
            Ok(b) => b,
            Err(_) => {
                self.stats
                    .temp_pin_persist_errors
                    .fetch_add(1, Ordering::Relaxed);
                return;
            }
        };
        if self
            .backend
            .mkdir_p(&shard0_dir(&self.cfg.tenant_id))
            .is_err()
        {
            self.stats
                .temp_pin_persist_errors
                .fetch_add(1, Ordering::Relaxed);
            return;
        }
        if self
            .backend
            .put_file(&temp_pins_path(&self.cfg.tenant_id), &bytes)
            .is_err()
        {
            self.stats
                .temp_pin_persist_errors
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    fn handle_bg_job(&mut self, job: BgJob, now: u64) {
        match job {
            BgJob::DeferredUnlink { paths } => {
                for path in paths {
                    self.unlinks.push(path, now, self.cfg.manifest_gc_grace_ms);
                }
            }
            BgJob::TempPin {
                target_hash,
                ttl_ms,
            } => {
                if self.temp_pins.pin(target_hash, ttl_ms, now).is_ok() {
                    self.persist_temp_pins();
                }
                self.stats
                    .temp_pins_active
                    .store(self.temp_pins.len(), Ordering::Relaxed);
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn run_compaction_offlane(
        &mut self,
        shard_id: u64,
        cf_id: Option<u32>,
        force_rewrite_clamped: bool,
        major: bool,
        mut prev_ptr: ShardManifestPtr,
        base_manifest: LsmManifest,
        catalog_bytes: Vec<u8>,
        now: u64,
    ) -> Result<(u64, u64, Option<PendingReloadManifest>), String> {
        let mut lsm = LsmEngine::open(self.cfg.lsm.clone(), base_manifest);
        if !catalog_bytes.is_empty() {
            let catalog = crate::lane::shard::serde_json_decode_catalog(&catalog_bytes)
                .map_err(|e| format!("decode shard catalog for off-lane compaction: {e}"))?;
            crate::lane::open::register_codecs_from_catalog(&mut lsm, &catalog);
        }
        let cfs = match cf_id {
            Some(c) => vec![c],
            None => {
                let mut v: Vec<u32> = lsm.manifest().extra_cfs.keys().copied().collect();
                v.push(0);
                v.sort_unstable();
                v.dedup();
                v
            }
        };
        let mut files_compacted = 0u64;
        let mut bytes_rewritten = 0u64;
        let mut last_ptr: Option<ShardManifestPtr> = None;
        let fence = self.host_fence()?;
        let effective_major = major || force_rewrite_clamped;
        for cf in cfs {
            match self.storage.run_compaction_cf(
                shard_id,
                &mut lsm,
                cf,
                effective_major,
                catalog_bytes.clone(),
                prev_ptr,
                Some(&fence),
            ) {
                Ok(Some((report, obsolete))) => {
                    let commit_now = now_ms().max(now);
                    prev_ptr = report.pointer;
                    last_ptr = Some(report.pointer);
                    files_compacted = files_compacted.saturating_add(report.files_compacted as u64);
                    bytes_rewritten = bytes_rewritten.saturating_add(report.bytes_rewritten);
                    for path in obsolete {
                        self.unlinks
                            .push(path, commit_now, self.cfg.manifest_gc_grace_ms);
                    }
                }
                Ok(None) => {}
                Err(e) => return Err(e.to_string()),
            }
        }
        let reload = last_ptr.map(|ptr| PendingReloadManifest {
            manifest_gen: ptr.manifest_gen,
            flushed_wal_seg: ptr.flushed_wal_seg,
            flushed_tx_seq: ptr.flushed_tx_seq,
            lsm_manifest: lsm.manifest().clone(),
            catalog_bytes,
            dropped_cfs_snapshot: BTreeSet::new(),
            uncommitted_ssts_snapshot: BTreeSet::new(),
        });
        Ok((files_compacted, bytes_rewritten, reload))
    }

    fn handle_ext_cmd(&mut self, cmd: BgExternalCmd, now: u64) {
        match cmd {
            BgExternalCmd::EnqueueOutbox {
                source_shard_id,
                target_shard_id,
                item,
            } => {
                self.outbox.enqueue(source_shard_id, target_shard_id, item);
                self.stats
                    .outbox_pending
                    .store(self.outbox.total_pending(), Ordering::Relaxed);
                self.publish_outbox_pending_count(source_shard_id);
            }
            BgExternalCmd::TempPin {
                target_hash,
                ttl_ms,
            } => {
                if self.temp_pins.pin(target_hash, ttl_ms, now).is_ok() {
                    self.persist_temp_pins();
                }
                self.stats
                    .temp_pins_active
                    .store(self.temp_pins.len(), Ordering::Relaxed);
            }
            BgExternalCmd::RegisterTableGroup {
                group_name,
                shard_strategy,
                shard_key_expr,
                created_at_ms,
                reply,
            } => {
                let res = self.shard0.register_table_group(
                    group_name,
                    shard_strategy,
                    shard_key_expr,
                    created_at_ms,
                );
                if res.is_ok() {
                    self.broadcast_routes();
                }
                let _ = reply.send(res);
            }
            BgExternalCmd::CreateShard {
                shard_id,
                group_id,
                low_key,
                high_key,
                owner_node_id,
                owner_addr,
                owner_lane,
                host_lease_epoch,
                reply,
            } => {
                let res = self.shard0.create_shard(
                    shard_id,
                    group_id,
                    low_key,
                    high_key,
                    owner_node_id,
                    owner_addr,
                    owner_lane,
                    host_lease_epoch,
                );
                if res.is_ok() {
                    self.broadcast_routes();
                }
                let _ = reply.send(res);
            }
            BgExternalCmd::ReassignShardOwner {
                shard_id,
                owner_node_id,
                owner_addr,
                owner_lane,
                host_lease_epoch,
                reply,
            } => {
                let res = self.shard0.reassign_shard_owner(
                    shard_id,
                    owner_node_id,
                    owner_addr,
                    owner_lane,
                    host_lease_epoch,
                );
                if res.is_ok() {
                    self.broadcast_routes();
                }
                let _ = reply.send(res);
            }
            BgExternalCmd::SaveShard0Durable { reply } => {
                let res = self
                    .shard0
                    .save_snapshot_durable(self.backend.as_ref(), None);
                if let Ok((ref ptr, ref superseded)) = res {
                    self.last_seen_root_gen = self.last_seen_root_gen.max(ptr.snapshot_gen);
                    if let Some(ref path) = superseded {
                        self.unlinks.push(
                            path.clone(),
                            now_ms().max(now),
                            self.cfg.manifest_gc_grace_ms,
                        );
                    }
                    self.broadcast_routes();
                }
                let _ = reply.send(res);
            }
            BgExternalCmd::RouteSnapshot { reply } => {
                let _ = reply.send(self.shard0.route_snapshot());
            }
            BgExternalCmd::ReaddirNames { path, reply } => {
                let _ = reply.send(self.backend.readdir_names(&path));
            }
        }
    }

    fn handle_offload(&mut self, lane: usize, req: BgOffloadReq, now: u64) {
        match req {
            BgOffloadReq::OpenShard { req_id, shard_id } => {
                let resp = match self.load_open_shard_data(shard_id) {
                    Ok(data) => BgOffloadResp::ShardOpened {
                        req_id,
                        data: Box::new(data),
                    },
                    Err(message) => BgOffloadResp::Err { req_id, message },
                };
                let _ = self.push_resp(lane, ServerBgResp::Offload(resp));
            }
            BgOffloadReq::FlushBuiltSsts {
                req_id,
                batch,
                trim_wal,
            } => {
                let shard_id = batch.shard_id;
                let catalog_bytes = batch.catalog_bytes.clone();
                let cleared_prefixes = batch.cleared_prefixes.clone();
                let resp = match self.commit_built_flush(*batch, trim_wal, now) {
                    Ok((pointer, bytes_written, flushed_ssts, tombstone_ssts, lsm_manifest)) => {
                        BgOffloadResp::Flushed {
                            req_id,
                            shard_id,
                            pointer,
                            bytes_written,
                            flushed_ssts,
                            tombstone_ssts,
                            lsm_manifest,
                            catalog_bytes,
                            cleared_prefixes,
                        }
                    }
                    Err(message) => BgOffloadResp::Err { req_id, message },
                };
                let _ = self.push_resp(lane, ServerBgResp::Offload(resp));
            }
            BgOffloadReq::CompactShard {
                req_id,
                shard_id,
                cf_id,
                force_rewrite_clamped,
                major,
                prev_ptr,
                base_manifest,
                catalog_bytes,
            } => {
                let resp = match self.run_compaction_offlane(
                    shard_id,
                    cf_id,
                    force_rewrite_clamped,
                    major,
                    prev_ptr,
                    base_manifest,
                    catalog_bytes,
                    now,
                ) {
                    Ok((files_compacted, bytes_rewritten, reload)) => BgOffloadResp::Compacted {
                        req_id,
                        shard_id,
                        files_compacted,
                        bytes_rewritten,
                        reload,
                    },
                    Err(message) => BgOffloadResp::Err { req_id, message },
                };
                let _ = self.push_resp(lane, ServerBgResp::Offload(resp));
            }
            BgOffloadReq::SplitShard {
                req_id,
                parent_shard_id,
                split_key,
                flush_batch,
                mut base_manifest,
                mut flushed_wal_seg,
                mut flushed_tx_seq,
                catalog_bytes,
                mut prev_ptr,
            } => {
                let mut committed_flush: Option<Box<CommittedFlushInfo>> = None;
                let res = (|| -> Result<(u64, u64, u64), String> {
                    if let Some(batch) = flush_batch {
                        let dropped_snap = batch.dropped_cfs_snapshot.clone();
                        let ssts_snap = batch.uncommitted_ssts_snapshot.clone();
                        let cleared_snap = batch.cleared_prefixes.clone();
                        let (
                            ptr,
                            bytes_written,
                            flushed_ssts,
                            tombstone_ssts,
                            committed_manifest,
                        ) = self.commit_built_flush(*batch, false, now)?;
                        committed_flush = Some(Box::new(CommittedFlushInfo {
                            shard_id: parent_shard_id,
                            pointer: ptr,
                            bytes_written,
                            flushed_ssts,
                            tombstone_ssts,
                            lsm_manifest: committed_manifest.clone(),
                            cleared_prefixes: cleared_snap,
                            dropped_cfs_snapshot: dropped_snap,
                            uncommitted_ssts_snapshot: ssts_snap,
                        }));
                        base_manifest = committed_manifest;
                        flushed_wal_seg = ptr.flushed_wal_seg;
                        flushed_tx_seq = ptr.flushed_tx_seq;
                        prev_ptr = Some(ptr);
                    }
                    let fence = self.host_fence()?;
                    let left_shard_id = self.shard0.alloc_shard_id().map_err(|e| e.to_string())?;
                    let right_shard_id = self.shard0.alloc_shard_id().map_err(|e| e.to_string())?;
                    let split_report = self
                        .storage
                        .split_shard_files(
                            parent_shard_id,
                            left_shard_id,
                            right_shard_id,
                            &base_manifest,
                            &split_key,
                            flushed_wal_seg,
                            flushed_tx_seq,
                            catalog_bytes.clone(),
                            catalog_bytes,
                            Some(&fence),
                        )
                        .map_err(|e| e.to_string())?;
                    let s0_fence = self
                        .try_acquire_shard0_lease()
                        .ok_or_else(|| "shard0 lease unavailable; failing closed".to_string())?;
                    let (_l, _r, new_epoch, root_ptr, superseded) = self
                        .shard0
                        .apply_split_durable(
                            parent_shard_id,
                            left_shard_id,
                            right_shard_id,
                            split_key,
                            split_report.left_pointer.manifest_gen,
                            split_report.right_pointer.manifest_gen,
                            self.backend.as_ref(),
                            Some(&s0_fence),
                        )
                        .map_err(|e| e.to_string())?;
                    self.last_seen_root_gen = self.last_seen_root_gen.max(root_ptr.snapshot_gen);
                    let commit_now = now_ms().max(now);
                    if let Some(path) = superseded {
                        self.unlinks
                            .push(path, commit_now, self.cfg.manifest_gc_grace_ms);
                    }
                    self.broadcast_routes();
                    if let Some(ptr) = prev_ptr {
                        let mpath = shard_manifest_path(
                            self.storage.tenant_id(),
                            parent_shard_id,
                            ptr.manifest_gen,
                        );
                        self.unlinks
                            .push(mpath, commit_now, self.cfg.manifest_gc_grace_ms);
                    }
                    if let Ok(segs) = self.storage.wal_list_segments(parent_shard_id) {
                        for seg in segs {
                            self.unlinks
                                .push(seg.path, commit_now, self.cfg.manifest_gc_grace_ms);
                        }
                    }
                    Ok((left_shard_id, right_shard_id, new_epoch))
                })();
                let resp = match res {
                    Ok((left_shard_id, right_shard_id, route_epoch)) => {
                        ServerBgResp::Offload(BgOffloadResp::ShardSplit {
                            req_id,
                            parent_shard_id,
                            left_shard_id,
                            right_shard_id,
                            route_epoch,
                        })
                    }
                    Err(message) => ServerBgResp::SplitFailed {
                        req_id,
                        message,
                        committed_flush,
                    },
                };
                let _ = self.push_resp(lane, resp);
            }
            BgOffloadReq::PersistDdlHistory {
                req_id,
                group_name,
                create_group,
                ddl_sql,
                created_at_ms,
            } => {
                let resp = match self.try_acquire_shard0_lease() {
                    Some(fence) => {
                        let mut created_group_name: Option<String> = None;
                        let mut setup_err: Option<String> = None;
                        if let Some((gname, shard_strategy, shard_key_expr)) = create_group {
                            if self.shard0.get_table_group_by_name(&gname).is_none() {
                                match self.shard0.register_table_group(
                                    gname.clone(),
                                    shard_strategy,
                                    shard_key_expr,
                                    created_at_ms,
                                ) {
                                    Ok(_) => created_group_name = Some(gname),
                                    Err(e) => setup_err = Some(e.to_string()),
                                }
                            }
                        }
                        if let Some(message) = setup_err {
                            BgOffloadResp::Err { req_id, message }
                        } else if self.shard0.get_table_group_by_name(&group_name).is_none() {
                            BgOffloadResp::Err {
                                req_id,
                                message: format!("unknown table group '{group_name}'"),
                            }
                        } else {
                            match self.shard0.append_ddl_history(
                                &group_name,
                                ddl_sql,
                                created_at_ms,
                            ) {
                                Ok(rec) => match self
                                    .shard0
                                    .save_snapshot_durable(self.backend.as_ref(), Some(&fence))
                                {
                                    Ok((ptr, superseded)) => {
                                        self.last_seen_root_gen =
                                            self.last_seen_root_gen.max(ptr.snapshot_gen);
                                        if let Some(path) = superseded {
                                            self.unlinks.push(
                                                path,
                                                now_ms().max(now),
                                                self.cfg.manifest_gc_grace_ms,
                                            );
                                        }
                                        self.broadcast_routes();
                                        for l in 0..self.ctrl_txs.len() {
                                            self.push_ctrl(
                                                l,
                                                LaneControl::AdvanceDdlSeq {
                                                    group_id: rec.group_id,
                                                    ddl_seq: rec.seq,
                                                },
                                            );
                                        }
                                        BgOffloadResp::DdlPersisted {
                                            req_id,
                                            ddl_seq: rec.seq,
                                        }
                                    }
                                    Err(e) => {
                                        self.shard0.pop_last_ddl_history(rec.seq);
                                        if let Some(ref gname) = created_group_name {
                                            let _ = self.shard0.remove_table_group_if_empty(gname);
                                        }
                                        BgOffloadResp::Err {
                                            req_id,
                                            message: e.to_string(),
                                        }
                                    }
                                },
                                Err(e) => {
                                    if let Some(ref gname) = created_group_name {
                                        let _ = self.shard0.remove_table_group_if_empty(gname);
                                    }
                                    BgOffloadResp::Err {
                                        req_id,
                                        message: e.to_string(),
                                    }
                                }
                            }
                        }
                    }
                    None => BgOffloadResp::Err {
                        req_id,
                        message: "shard0 lease unavailable; failing closed".to_string(),
                    },
                };
                let _ = self.push_resp(lane, ServerBgResp::Offload(resp));
            }
            BgOffloadReq::OutboxApplyAck { req_id, result } => {
                if let Some(info) = self.inflight_local_outbox.remove(&req_id) {
                    let pair = (info.src, info.dst);
                    self.inflight_outbox_pairs.remove(&pair);
                    match result {
                        Ok((_applied, last_seq)) => {
                            let ack_seq = last_seq.min(info.max_seq);
                            let _ = self.outbox.drain_pair(
                                info.src,
                                info.dst,
                                info.sent_len.max(1),
                                |_, _, _| Ok(ack_seq),
                            );
                            self.stats
                                .outbox_acked_batches
                                .fetch_add(1, Ordering::Relaxed);
                            self.outbox_pair_retry_at.remove(&pair);
                        }
                        Err(_) => {
                            self.outbox_pair_retry_at
                                .insert(pair, now_ms().saturating_add(OUTBOX_RETRY_BACKOFF_MS));
                        }
                    }
                    self.stats
                        .outbox_pending
                        .store(self.outbox.total_pending(), Ordering::Relaxed);
                    self.publish_outbox_pending_count(info.src);
                }
            }
        }
    }
}

/// Spawn the `dbnode-bg` background worker thread.
pub fn spawn_bg_worker(args: BgWorkerArgs) -> io::Result<JoinHandle<()>> {
    let BgWorkerArgs {
        cfg,
        transport_auth_token,
        lfs_anchor,
        backend,
        host_lease_status,
        shard0_lease,
        mut bg_job_rxs,
        mut offload_rxs,
        offload_txs,
        ctrl_txs,
        lane_doorbells,
        ext_rx,
        startup_tx,
        stats,
        stop,
    } = args;

    let num_lanes = ctrl_txs.len();
    let failover_interval =
        (cfg.failover_poll_ms > 0).then(|| Duration::from_millis(cfg.failover_poll_ms));
    let node_id = cfg.node_id;

    thread::Builder::new()
        .name(format!("dbnode-bg-{node_id}"))
        .spawn(move || {
            let owned_backend: Arc<dyn DbFsBackend> = if let Some(ref anchor) = lfs_anchor {
                match LfsFsBackend::from_anchor(anchor.clone()) {
                    Ok(b) => Arc::new(b),
                    Err(e) => {
                        let _ = startup_tx.send(Err(format!("LfsFsBackend init failed: {e}")));
                        if let Some(mut mgr) = shard0_lease {
                            mgr.shutdown();
                        }
                        return;
                    }
                }
            } else if let Some(b) = backend {
                b
            } else {
                let _ = startup_tx.send(Err("missing backend and anchor".to_string()));
                if let Some(mut mgr) = shard0_lease {
                    mgr.shutdown();
                }
                return;
            };

            let mut shard0 = match ShardZero::load_or_new(cfg.tenant_id.clone(), owned_backend.as_ref())
            {
                Ok(s) => s,
                Err(e) => {
                    let _ = startup_tx.send(Err(format!("ShardZero load failed: {e}")));
                    if let Some(mut mgr) = shard0_lease {
                        mgr.shutdown();
                    }
                    return;
                }
            };
            if cfg.bootstrap_default_shard
                && shard0.all_shard_ids().is_empty()
                && shard0.table_groups_info().is_empty()
            {
                let fence = shard0_lease
                    .as_ref()
                    .filter(|m| m.status().is_valid(now_ms()))
                    .map(|m| m.fence());
                if let Some(fence) = fence {
                    let now = now_ms();
                    let reg_res = shard0
                        .register_table_group("default", "range", "", now)
                        .and_then(|grp| {
                            shard0.create_shard(
                                1,
                                grp.group_id,
                                Vec::new(),
                                Vec::new(),
                                cfg.node_id,
                                cfg.bind_addr.to_string(),
                                (1usize % num_lanes.max(1)) as u16,
                                host_lease_status.epoch(),
                            )
                        });
                    if reg_res.is_ok() {
                        if shard0
                            .save_snapshot_durable(owned_backend.as_ref(), Some(&fence))
                            .is_err()
                        {
                            let _ = shard0.reload_from_backend(owned_backend.as_ref());
                        }
                    } else {
                        let _ = shard0.reload_from_backend(owned_backend.as_ref());
                    }
                } else {
                    let _ = shard0.reload_from_backend(owned_backend.as_ref());
                }
            }
            let storage = LfsShardStorage::new(
                cfg.tenant_id.clone(),
                Arc::clone(&owned_backend),
                cfg.lsm.clone(),
                cfg.max_wal_seg_bytes,
                cfg.max_wal_seg_extents,
            );
            let initial_gen = shard0.persisted_gen();
            let initial_routes = shard0.route_snapshot();
            let (routes_tx, routes_rxs) = lane_broadcast::<Arc<RouteSnapshot>>(
                num_lanes,
                Arc::clone(&initial_routes),
                Some(&lane_doorbells),
            );
            let _ = startup_tx.send(Ok((initial_routes, routes_rxs)));

            let temp_pins = match owned_backend.read_file(&temp_pins_path(&cfg.tenant_id)) {
                Ok(bytes) => match TempPinTable::deserialize(&bytes) {
                    Ok(mut t) => {
                        t.reap_expired(now_ms());
                        t
                    }
                    Err(_) => TempPinTable::new(),
                },
                Err(DbStorageError::NotFound(_)) => TempPinTable::new(),
                Err(_) => TempPinTable::new(),
            };
            stats
                .temp_pins_active
                .store(temp_pins.len(), Ordering::Relaxed);

            let mut st = WorkerState {
                cfg,
                transport_auth_token,
                lfs_anchor,
                backend: owned_backend,
                storage,
                shard0,
                routes_tx,
                host_lease_status,
                shard0_lease,
                unlinks: DeferredUnlinkQueue::new(),
                outbox: OutboxDrainer::new(),
                temp_pins,
                ctrl_txs,
                offload_txs,
                inflight_local_outbox: HashMap::new(),
                inflight_outbox_pairs: HashSet::new(),
                outbox_pair_retry_at: HashMap::new(),
                last_outbox_pending_by_src: HashMap::new(),
                next_local_req_id: 1,
                remote_clients: HashMap::new(),
                last_seen_root_gen: initial_gen,
                stats,
            };

            if let Some(fence) = st.shard0_fence() {
                let _ = st.shard0.sweep_orphan_snapshots(st.backend.as_ref(), &fence);
            }

            let mut last_failover = Instant::now();
            while !stop.load(Ordering::Acquire) {
                let now = now_ms();
                let mut did_work = false;

                while let Ok(cmd) = ext_rx.try_recv() {
                    did_work = true;
                    st.handle_ext_cmd(cmd, now);
                }

                for lane_idx in 0..offload_rxs.len() {
                    while let Some(req) = offload_rxs[lane_idx].try_recv() {
                        did_work = true;
                        st.handle_offload(lane_idx, req, now);
                    }
                }

                for rx in &mut bg_job_rxs {
                    while let Some(job) = rx.try_recv() {
                        did_work = true;
                        st.handle_bg_job(job, now);
                    }
                }

                st.flush_outgoing();
                if st.outbox.total_pending() > 0 {
                    st.tick_outbox(now);
                    st.flush_outgoing();
                }

                let temp_pins = &st.temp_pins;
                let _ = st.unlinks.drain_with_pin_check(
                    st.backend.as_ref(),
                    now,
                    UNLINK_DRAIN_BUDGET,
                    |path| temp_pins.is_pinned(path.as_bytes(), now),
                );
                if st.temp_pins.reap_expired(now) > 0 {
                    st.persist_temp_pins();
                    st.stats
                        .temp_pins_active
                        .store(st.temp_pins.len(), Ordering::Relaxed);
                }

                if let Some(interval) = failover_interval {
                    if last_failover.elapsed() >= interval {
                        st.tick_failover_watchdog(now);
                        last_failover = Instant::now();
                    }
                }

                if !did_work {
                    thread::park_timeout(BG_TICK_SLEEP);
                }
            }

            if let Some(mut mgr) = st.shard0_lease.take() {
                mgr.shutdown();
            }
        })
}
