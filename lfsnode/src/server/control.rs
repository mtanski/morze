//! Background control thread and `eventfd` wakeup doorbells for `lfsnode`.
//!
//! Responsibilities:
//! - Register `lfsnode` node metadata (`lane_addrs`) with `cnode`.
//! - Renew shard leases ahead of standby polling, retrying transient errors
//!   (`Timeout`/`NotLeader`) across election windows and only emitting
//!   `ControlEvent::LeaseLost` when another owner is confirmed or monotonic
//!   time reaches `lease_expires_at - safety_margin`.
//! - Poll remote active shards as warm standbys when `follow_shards` is enabled.
//! - Run background LSM compaction when requested by a lane.
//! - Signal lanes via `WakeDoorbell` (`eventfd` + Dekker `sleeping` flag) on
//!   every event push.

use std::collections::{HashMap, VecDeque};
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use cnode::map::ClusterMap;
use cnode::{CnodeCommand, KvOp, PoolId};
pub use laneio::{ArmedDoorbell, WakeDoorbell};
use morze_logging::{LaneLogger, TAG_LEASE, TAG_LIFECYCLE};
use morze_lsm::LsmManifest;
use rtrb::{Consumer, Producer};

use crate::cnode_coord::CnodeCoordClient;
use crate::lsm_store::{LsmMetadataStore, LsmStoreConfig};
use crate::shard::ShardEngine;
use crate::shard_table::{self, FsShardId};
use crate::snode_store::SnodeShardStore;
use crate::traits::CoordClient;
use crate::wire::LfsNodeInfo;

const FOLLOW_INTERVAL: Duration = Duration::from_millis(500);
const CTRL_POLL_SLEEP: Duration = Duration::from_millis(10);

/// Commands pushed from lane threads to the background control thread.
pub enum ControlCmd {
    TrackShard {
        lane_id: usize,
        shard_id: FsShardId,
        lease_epoch: u64,
    },
    UntrackShard {
        shard_id: FsShardId,
    },
    ReleaseAll(usize),
    LaneLoad {
        lane_id: usize,
        ops_total: u64,
    },
    CompactLsm {
        lane_id: usize,
        shard_id: FsShardId,
        meta_pool_id: PoolId,
        lease_epoch: u64,
    },
    Shutdown,
}

/// Events pushed from the background control thread to lane threads.
pub enum ControlEvent {
    LeaseLost(FsShardId),
    LeaseRenewed {
        shard_id: FsShardId,
        lease_epoch: u64,
    },
    MergeAutoAborted {
        shard_id: FsShardId,
        aborted_deadline_ms: u64,
    },
    StandbyUpdate {
        shard_id: FsShardId,
        engine: Box<ShardEngine>,
    },
    StandbyRemove(FsShardId),
    ClusterMap(ClusterMap),
    LaneLoads(Vec<u64>),
    LsmCompacted {
        shard_id: FsShardId,
        manifest: Option<(LsmManifest, u64)>,
    },
}

/// Compute lease renewal cadence from `lease_ttl_ms` (~TTL/3 with small
/// deterministic per-node jitter so nodes do not renew in lockstep).
pub fn lease_renew_interval_ms(lease_ttl_ms: u64, node_id: u64) -> u64 {
    let base = (lease_ttl_ms / 3).clamp(500, 15_000);
    let max_jitter = (base / 10).min(1_000);
    let jitter = if max_jitter > 0 {
        node_id.wrapping_mul(0x9e37_79b9_7f4a_7c15) % max_jitter
    } else {
        0
    };
    base.saturating_add(jitter)
        .min(lease_ttl_ms.saturating_div(2).max(500))
}

/// Compute the safety margin before lease expiration at which an unrenewed
/// lease must be treated as lost.
pub fn lease_safety_margin(lease_ttl_ms: u64) -> Duration {
    Duration::from_millis((lease_ttl_ms / 5).clamp(250, 2_000))
}

#[derive(Clone, Debug)]
struct TrackedLease {
    lane_id: usize,
    shard_id: FsShardId,
    lease_epoch: u64,
    /// Monotonic local instant at which this lease is known to expire.
    expires_at: Instant,
}

use reactor::unix_now_ms as now_ms;

fn push_event_buffered(
    tx: &mut Producer<ControlEvent>,
    pending: &mut VecDeque<ControlEvent>,
    doorbell: &WakeDoorbell,
    evt: ControlEvent,
) {
    if pending.is_empty() {
        match tx.push(evt) {
            Ok(()) => {
                doorbell.wake_if_sleeping();
                return;
            }
            Err(rtrb::PushError::Full(returned)) => {
                pending.push_back(returned);
                return;
            }
        }
    }
    pending.push_back(evt);
}

fn flush_pending_events(
    tx: &mut Producer<ControlEvent>,
    pending: &mut VecDeque<ControlEvent>,
    doorbell: &WakeDoorbell,
) {
    let mut pushed = false;
    while let Some(evt) = pending.pop_front() {
        match tx.push(evt) {
            Ok(()) => pushed = true,
            Err(rtrb::PushError::Full(returned)) => {
                pending.push_front(returned);
                break;
            }
        }
    }
    if pushed {
        doorbell.wake_if_sleeping();
    }
}

pub struct ControlSpawnArgs {
    pub node_id: u64,
    pub num_lanes: usize,
    pub lane_addrs: Vec<SocketAddr>,
    pub lease_ttl_ms: u64,
    pub follow_shards: bool,
    pub registered: bool,
    pub last_epoch_init: u64,
    pub ctrl_coord: CnodeCoordClient,
    pub ctrl_store: Option<SnodeShardStore>,
    pub ctrl_cmd_rxs: Vec<Consumer<ControlCmd>>,
    pub ctrl_evt_txs: Vec<Producer<ControlEvent>>,
    pub lane_doorbells: Vec<Arc<WakeDoorbell>>,
    pub logger: LaneLogger,
    pub stop: Arc<AtomicBool>,
}

pub fn try_register(coord: &CnodeCoordClient, id: u64, lane_addrs: &[SocketAddr]) -> bool {
    let addrs: Vec<String> = lane_addrs.iter().map(|a| a.to_string()).collect();
    let info = LfsNodeInfo {
        node_id: id,
        addr: addrs[0].clone(),
        lane_addrs: addrs,
    };
    let Ok(value) = morze_lfs_proto::disk_codec::encode_node_info_packed(&info) else {
        return false;
    };
    coord
        .propose(CnodeCommand::KvTxn {
            compares: Vec::new(),
            ops: vec![KvOp::Put {
                key: shard_table::node_key(id),
                value,
                lease_key: None,
            }],
        })
        .is_ok()
}

pub(crate) type StandbyVersion = (Option<u128>, u64, u64, Option<(u64, Option<u64>, u64, bool)>);

pub(crate) struct StandbyEntry {
    pub(crate) ver: StandbyVersion,
    pub(crate) engine: ShardEngine,
}

/// Update a cached warm standby engine incrementally via delta-replay when
/// `checkpoint_chunk` is unchanged and `applied_lsn >= manifest.trimmed_lsn`.
/// Falls back to a full checkpoint+WAL reload otherwise.
/// Returns `Ok(Some((engine, used_delta)))` if updated, `Ok(None)` if unchanged.
pub(crate) fn refresh_standby_engine(
    cached: Option<&StandbyEntry>,
    rec: &shard_table::FsShardRecord,
    manifest: Option<&morze_log::LogManifest>,
    ver: StandbyVersion,
    store: &dyn crate::traits::ShardStore,
) -> Result<Option<(ShardEngine, bool)>, crate::model::FsError> {
    if let Some(entry) = cached {
        if entry.ver == ver {
            return Ok(None);
        }
        let can_delta = entry.ver.0 == rec.checkpoint_chunk
            && manifest
                .is_none_or(|m| entry.engine.applied_lsn >= m.trimmed_lsn && m.epoch >= entry.ver.2);
        if can_delta {
            let mut candidate = entry.engine.clone_readonly();
            if matches!(candidate.delta_replay_standby(manifest, store), Ok(true)) {
                return Ok(Some((candidate, true)));
            }
        }
    }
    let engine = ShardEngine::replay_readonly_manifest(
        rec.shard_id,
        rec.root_inode,
        rec.meta_pool_id,
        rec.checkpoint_chunk,
        manifest,
        rec.next_inode_lo,
        rec.next_inode_hi,
        store,
    )?;
    Ok(Some((engine, false)))
}

pub fn spawn_control_thread(args: ControlSpawnArgs) -> io::Result<JoinHandle<()>> {
    let ControlSpawnArgs {
        node_id,
        num_lanes,
        lane_addrs,
        lease_ttl_ms,
        follow_shards,
        mut registered,
        last_epoch_init,
        ctrl_coord,
        ctrl_store,
        mut ctrl_cmd_rxs,
        mut ctrl_evt_txs,
        lane_doorbells,
        mut logger,
        stop,
    } = args;
    let mut last_epoch = last_epoch_init;

    let lease_renew_interval =
        Duration::from_millis(lease_renew_interval_ms(lease_ttl_ms, node_id));
    let safety_margin = lease_safety_margin(lease_ttl_ms);

    thread::Builder::new()
        .name(format!("lfsnode-{node_id}-ctrl"))
        .spawn(move || {
            let mut tracked: Vec<TrackedLease> = Vec::new();
            let mut pending_evts: Vec<VecDeque<ControlEvent>> =
                (0..num_lanes).map(|_| VecDeque::new()).collect();
            let mut standby_cache: HashMap<FsShardId, StandbyEntry> = HashMap::new();
            let mut lane_loads = vec![0u64; num_lanes];
            let mut last_load_broadcast = Instant::now();
            let mut last_renew = Instant::now();
            let mut last_follow = Instant::now();
            let mut last_reg_retry = Instant::now();
            let mut shutdown_lanes = vec![false; num_lanes];
            let mut lanes_shutting_down = 0usize;

            while !stop.load(Ordering::Relaxed) || lanes_shutting_down < num_lanes {
                // 1. Flush any buffered events to lanes.
                for lane_idx in 0..num_lanes {
                    flush_pending_events(
                        &mut ctrl_evt_txs[lane_idx],
                        &mut pending_evts[lane_idx],
                        &lane_doorbells[lane_idx],
                    );
                }

                // 2. Drain commands from all lanes.
                for (lane_idx, rx) in ctrl_cmd_rxs.iter_mut().enumerate() {
                    while let Ok(cmd) = rx.pop() {
                        match cmd {
                            ControlCmd::TrackShard {
                                lane_id,
                                shard_id,
                                lease_epoch,
                            } => {
                                let expires_at =
                                    Instant::now() + Duration::from_millis(lease_ttl_ms);
                                if let Some(entry) =
                                    tracked.iter_mut().find(|e| e.shard_id == shard_id)
                                {
                                    entry.lane_id = lane_id;
                                    entry.lease_epoch = lease_epoch;
                                    entry.expires_at = expires_at;
                                } else {
                                    tracked.push(TrackedLease {
                                        lane_id,
                                        shard_id,
                                        lease_epoch,
                                        expires_at,
                                    });
                                }
                            }
                            ControlCmd::UntrackShard { shard_id } => {
                                tracked.retain(|e| e.shard_id != shard_id);
                            }
                            ControlCmd::ReleaseAll(target_lane) => {
                                let mut i = 0;
                                while i < tracked.len() {
                                    if tracked[i].lane_id == target_lane {
                                        let entry = tracked.swap_remove(i);
                                        let _ = ctrl_coord.propose(CnodeCommand::ReleaseLease {
                                            key: shard_table::lease_key(entry.shard_id),
                                            owner: node_id,
                                            lease_epoch: entry.lease_epoch,
                                        });
                                    } else {
                                        i += 1;
                                    }
                                }
                            }
                            ControlCmd::LaneLoad { lane_id, ops_total } => {
                                if lane_id < lane_loads.len() {
                                    lane_loads[lane_id] = ops_total;
                                }
                            }
                            ControlCmd::CompactLsm {
                                lane_id,
                                shard_id,
                                meta_pool_id,
                                lease_epoch,
                            } => {
                                let manifest = ctrl_store.as_ref().and_then(|store| {
                                    let cfg = LsmStoreConfig::new(shard_id, meta_pool_id);
                                    let mut lsm =
                                        LsmMetadataStore::open_with_wal(cfg, &ctrl_coord, store)
                                            .ok()?;
                                    let _ = lsm.compact(store, &ctrl_coord, lease_epoch).ok()?;
                                    let manifest_version = lsm.manifest_version();
                                    Some((lsm.manifest().clone(), manifest_version))
                                });
                                push_event_buffered(
                                    &mut ctrl_evt_txs[lane_id],
                                    &mut pending_evts[lane_id],
                                    &lane_doorbells[lane_id],
                                    ControlEvent::LsmCompacted { shard_id, manifest },
                                );
                            }
                            ControlCmd::Shutdown => {
                                if lane_idx < shutdown_lanes.len() && !shutdown_lanes[lane_idx] {
                                    shutdown_lanes[lane_idx] = true;
                                    lanes_shutting_down += 1;
                                }
                            }
                        }
                    }
                }

                if stop.load(Ordering::Relaxed) && lanes_shutting_down >= num_lanes {
                    break;
                }

                // 3. Retry node registration if initial attempt failed.
                if !registered && last_reg_retry.elapsed() >= Duration::from_millis(500) {
                    registered = try_register(&ctrl_coord, node_id, &lane_addrs);
                    last_reg_retry = Instant::now();
                }

                // 4. Broadcast periodic lane loads for auto-split placement.
                if num_lanes > 1 && last_load_broadcast.elapsed() >= Duration::from_millis(500) {
                    for lane_idx in 0..num_lanes {
                        push_event_buffered(
                            &mut ctrl_evt_txs[lane_idx],
                            &mut pending_evts[lane_idx],
                            &lane_doorbells[lane_idx],
                            ControlEvent::LaneLoads(lane_loads.clone()),
                        );
                    }
                    last_load_broadcast = Instant::now();
                }

                // 5. PRIORITY: Resilient TTL-aware lease renewals run ahead of
                //    standby polling. Transient errors are retried across
                //    election windows; LeaseLost is emitted ONLY when cnode
                //    confirms another owner or monotonic time hits
                //    `expires_at - safety_margin`.
                let any_due = tracked.iter().any(|e| {
                    Instant::now() + safety_margin >= e.expires_at
                        || last_renew.elapsed() >= lease_renew_interval
                });
                if any_due {
                    if let Ok(map) = ctrl_coord.get_map() {
                        if map.map_epoch != last_epoch {
                            last_epoch = map.map_epoch;
                            for lane_idx in 0..num_lanes {
                                push_event_buffered(
                                    &mut ctrl_evt_txs[lane_idx],
                                    &mut pending_evts[lane_idx],
                                    &lane_doorbells[lane_idx],
                                    ControlEvent::ClusterMap(map.clone()),
                                );
                            }
                        }
                    }

                    let now = now_ms();
                    let lease_until = now.saturating_add(lease_ttl_ms);
                    let mut i = 0;
                    while i < tracked.len() {
                        let lane_id = tracked[i].lane_id;
                        let sid = tracked[i].shard_id;
                        let expires_at = tracked[i].expires_at;
                        match shard_table::acquire_shard_lease(
                            &ctrl_coord,
                            sid,
                            node_id,
                            lease_until,
                            now,
                        ) {
                            Ok(rec) => {
                                tracked[i].lease_epoch = rec.lease_epoch;
                                tracked[i].expires_at =
                                    Instant::now() + Duration::from_millis(lease_ttl_ms);
                                if rec.state == shard_table::ShardState::Merging
                                    && rec.merge_deadline_ms > 0
                                    && now >= rec.merge_deadline_ms
                                {
                                    if matches!(
                                        shard_table::abort_expired_merge(
                                            &ctrl_coord,
                                            sid,
                                            rec.lease_epoch,
                                            now,
                                        ),
                                        Ok(
                                            shard_table::MergeAbortOutcome::Aborted
                                                | shard_table::MergeAbortOutcome::AlreadyActive
                                        )
                                    ) {
                                        push_event_buffered(
                                            &mut ctrl_evt_txs[lane_id],
                                            &mut pending_evts[lane_id],
                                            &lane_doorbells[lane_id],
                                            ControlEvent::MergeAutoAborted {
                                                shard_id: sid,
                                                aborted_deadline_ms: rec.merge_deadline_ms,
                                            },
                                        );
                                    }
                                }
                                push_event_buffered(
                                    &mut ctrl_evt_txs[lane_id],
                                    &mut pending_evts[lane_id],
                                    &lane_doorbells[lane_id],
                                    ControlEvent::LeaseRenewed {
                                        shard_id: sid,
                                        lease_epoch: rec.lease_epoch,
                                    },
                                );
                                i += 1;
                            }
                            Err(err) => {
                                if err.to_string().contains("is dissolved") {
                                    logger.warn(
                                        now_ms().saturating_mul(1000),
                                        TAG_LEASE,
                                        sid,
                                        0,
                                        node_id as i64,
                                        0,
                                        "lease lost: shard dissolved",
                                    );
                                    push_event_buffered(
                                        &mut ctrl_evt_txs[lane_id],
                                        &mut pending_evts[lane_id],
                                        &lane_doorbells[lane_id],
                                        ControlEvent::LeaseLost(sid),
                                    );
                                    tracked.swap_remove(i);
                                    continue;
                                }
                                // Check whether cnode confirms another owner.
                                let confirmed_other_owner = ctrl_coord
                                    .lease_get(&shard_table::lease_key(sid))
                                    .ok()
                                    .flatten()
                                    .is_some_and(|l| l.owner != Some(node_id));
                                let past_safety_deadline =
                                    Instant::now() + safety_margin >= expires_at;
                                if confirmed_other_owner || past_safety_deadline {
                                    logger.warn(
                                        now_ms().saturating_mul(1000),
                                        TAG_LEASE,
                                        sid,
                                        0,
                                        node_id as i64,
                                        0,
                                        if confirmed_other_owner {
                                            "lease lost: confirmed other owner"
                                        } else {
                                            "lease lost: TTL safety margin reached"
                                        },
                                    );
                                    push_event_buffered(
                                        &mut ctrl_evt_txs[lane_id],
                                        &mut pending_evts[lane_id],
                                        &lane_doorbells[lane_id],
                                        ControlEvent::LeaseLost(sid),
                                    );
                                    tracked.swap_remove(i);
                                } else {
                                    // Transient error during election window; keep
                                    // tracking and retry on next control tick.
                                    i += 1;
                                }
                            }
                        }
                    }
                    last_renew = Instant::now();
                }

                // 6. Standby follower polling (lower priority than lease renewal).
                if follow_shards && last_follow.elapsed() >= FOLLOW_INTERVAL {
                    if let Some(store) = ctrl_store.as_ref() {
                        let table = shard_table::load_shard_table(&ctrl_coord);
                        let stale_ids: Vec<FsShardId> = standby_cache
                            .keys()
                            .copied()
                            .filter(|sid| {
                                !table
                                    .get(sid)
                                    .is_some_and(|r| r.state != shard_table::ShardState::Dissolved)
                            })
                            .collect();
                        for sid in stale_ids {
                            standby_cache.remove(&sid);
                            let owner_lane = (sid as usize) % num_lanes;
                            push_event_buffered(
                                &mut ctrl_evt_txs[owner_lane],
                                &mut pending_evts[owner_lane],
                                &lane_doorbells[owner_lane],
                                ControlEvent::StandbyRemove(sid),
                            );
                        }
                        for (&sid, rec) in &table {
                            if rec.state == shard_table::ShardState::Dissolved {
                                continue;
                            }
                            if tracked.iter().any(|e| e.shard_id == sid) {
                                standby_cache.remove(&sid);
                                continue;
                            }
                            let manifest =
                                crate::log_bridge::load_manifest_from_coord(&ctrl_coord, sid)
                                    .ok()
                                    .flatten();
                            let manifest_epoch = manifest.as_ref().map(|m| m.epoch).unwrap_or(0);
                            let tail_seg = manifest.as_ref().and_then(|m| {
                                m.segments
                                    .last()
                                    .map(|s| (s.seg_id, s.end_lsn, s.byte_len, s.sealed))
                            });
                            let ver = (
                                rec.checkpoint_chunk,
                                rec.applied_lsn,
                                manifest_epoch,
                                tail_seg,
                            );
                            if let Ok(Some((engine, _used_delta))) = refresh_standby_engine(
                                standby_cache.get(&sid),
                                rec,
                                manifest.as_ref(),
                                ver,
                                store,
                            ) {
                                let owner_lane = (sid as usize) % num_lanes;
                                if pending_evts[owner_lane].is_empty()
                                    && ctrl_evt_txs[owner_lane]
                                        .push(ControlEvent::StandbyUpdate {
                                            shard_id: sid,
                                            engine: Box::new(engine.clone_readonly()),
                                        })
                                        .is_ok()
                                {
                                    lane_doorbells[owner_lane].wake_if_sleeping();
                                    standby_cache.insert(sid, StandbyEntry { ver, engine });
                                }
                            }
                        }
                    }
                    last_follow = Instant::now();
                }

                thread::sleep(CTRL_POLL_SLEEP);
            }

            logger.info(
                now_ms().saturating_mul(1000),
                TAG_LIFECYCLE,
                0,
                0,
                node_id as i64,
                0,
                "control thread exiting",
            );
        })
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::collections::BTreeMap;

    use super::{refresh_standby_engine, StandbyEntry};
    use crate::log_bridge::load_manifest_from_coord;
    use crate::shard::tests::{MemStore, RealCoord};
    use crate::shard::ShardEngine;
    use crate::shard_table;
    use crate::traits::{ShardStore, StoreError};
    use cnode::{ChunkId, PoolId};

    const META_POOL: PoolId = 1;

    #[derive(Default)]
    struct CountingMemStore {
        inner: MemStore,
        get_chunk_counts: RefCell<BTreeMap<ChunkId, usize>>,
    }

    impl CountingMemStore {
        fn reads_for(&self, chunk_id: ChunkId) -> usize {
            *self.get_chunk_counts.borrow().get(&chunk_id).unwrap_or(&0)
        }
    }

    impl ShardStore for CountingMemStore {
        fn put_chunk(
            &self,
            pool_id: PoolId,
            chunk_id: ChunkId,
            data: &[u8],
        ) -> Result<(), StoreError> {
            self.inner.put_chunk(pool_id, chunk_id, data)
        }

        fn append_chunk(
            &self,
            pool_id: PoolId,
            chunk_id: ChunkId,
            offset: u64,
            data: &[u8],
        ) -> Result<u64, StoreError> {
            self.inner.append_chunk(pool_id, chunk_id, offset, data)
        }

        fn get_chunk(&self, pool_id: PoolId, chunk_id: ChunkId) -> Result<Vec<u8>, StoreError> {
            *self
                .get_chunk_counts
                .borrow_mut()
                .entry(chunk_id)
                .or_insert(0) += 1;
            self.inner.get_chunk(pool_id, chunk_id)
        }

        fn get_range(
            &self,
            pool_id: PoolId,
            chunk_id: ChunkId,
            offset: u64,
            len: usize,
        ) -> Result<Vec<u8>, StoreError> {
            self.inner.get_range(pool_id, chunk_id, offset, len)
        }

        fn delete_chunk(&self, pool_id: PoolId, chunk_id: ChunkId) -> Result<(), StoreError> {
            self.inner.delete_chunk(pool_id, chunk_id)
        }

        fn seal_chunk(&self, pool_id: PoolId, chunk_id: ChunkId) -> Result<u64, StoreError> {
            self.inner.seal_chunk(pool_id, chunk_id)
        }

        fn chunk_len(&self, pool_id: PoolId, chunk_id: ChunkId) -> Result<u64, StoreError> {
            self.inner.chunk_len(pool_id, chunk_id)
        }

        fn list_chunks(&self, pool_id: PoolId) -> Result<Vec<ChunkId>, StoreError> {
            self.inner.list_chunks(pool_id)
        }
    }

    #[test]
    fn standby_refresh_uses_delta_replay_until_checkpoint_or_trim_changes() {
        let coord = RealCoord::new();
        shard_table::init_fs_root(&coord, META_POOL, 1).unwrap();
        let store = CountingMemStore::default();
        let mut leader =
            ShardEngine::open_from_store(0, 1, 60_000, 1_000, &coord, &store).unwrap();

        for i in 0..3 {
            leader
                .create(1, &format!("early_{i}"), 0, 0, 0o644, None, 10 + i, &store)
                .unwrap();
        }
        leader.checkpoint_and_gc(9001, &coord, &store).unwrap();

        // Initial standby load reads checkpoint 9001 once.
        let rec = shard_table::load_shard_table(&coord)[&0].clone();
        let manifest = load_manifest_from_coord(&coord, 0).unwrap();
        let tail = manifest.as_ref().and_then(|m| {
            m.segments
                .last()
                .map(|s| (s.seg_id, s.end_lsn, s.byte_len, s.sealed))
        });
        let ver1 = (
            rec.checkpoint_chunk,
            rec.applied_lsn,
            manifest.as_ref().map(|m| m.epoch).unwrap_or(0),
            tail,
        );
        let (engine1, used_delta1) =
            refresh_standby_engine(None, &rec, manifest.as_ref(), ver1, &store)
                .unwrap()
                .unwrap();
        assert!(!used_delta1);
        assert_eq!(store.reads_for(9001), 1);
        let cached = StandbyEntry {
            ver: ver1,
            engine: engine1,
        };

        // Append more WAL records without a new checkpoint; refresh MUST delta-replay
        // without re-reading checkpoint chunk 9001.
        for i in 0..3 {
            leader
                .create(1, &format!("late_{i}"), 0, 0, 0o644, None, 20 + i, &store)
                .unwrap();
        }
        let rec2 = shard_table::load_shard_table(&coord)[&0].clone();
        let manifest2 = leader.log_writer.as_ref().map(|w| w.manifest().clone());
        let tail2 = manifest2.as_ref().and_then(|m| {
            m.segments
                .last()
                .map(|s| (s.seg_id, s.end_lsn, s.byte_len, s.sealed))
        });
        let ver2 = (
            rec2.checkpoint_chunk,
            rec2.applied_lsn,
            manifest2.as_ref().map(|m| m.epoch).unwrap_or(0),
            tail2,
        );
        let (engine2, used_delta2) =
            refresh_standby_engine(Some(&cached), &rec2, manifest2.as_ref(), ver2, &store)
                .unwrap()
                .unwrap();
        assert!(used_delta2, "expected incremental delta-replay");
        assert_eq!(store.reads_for(9001), 1, "checkpoint must not be re-read");
        for i in 0..3 {
            assert!(engine2.lookup(1, &format!("early_{i}")).is_ok());
            assert!(engine2.lookup(1, &format!("late_{i}")).is_ok());
        }
        let cached2 = StandbyEntry {
            ver: ver2,
            engine: engine2,
        };

        // Unchanged version returns None (no-op).
        assert!(
            refresh_standby_engine(Some(&cached2), &rec2, manifest2.as_ref(), ver2, &store)
                .unwrap()
                .is_none()
        );

        // Truncated manifest (trimmed_lsn > cached applied_lsn) forces full reload.
        let mut trimmed_manifest = manifest2.clone().unwrap();
        trimmed_manifest.trimmed_lsn = cached2.engine.applied_lsn + 1;
        let ver3 = (
            rec2.checkpoint_chunk,
            rec2.applied_lsn,
            trimmed_manifest.epoch,
            Some((99, None, 0, false)),
        );
        let (_engine3, used_delta3) =
            refresh_standby_engine(Some(&cached2), &rec2, Some(&trimmed_manifest), ver3, &store)
                .unwrap()
                .unwrap();
        assert!(!used_delta3, "trimmed log must force full reload");
        assert_eq!(store.reads_for(9001), 2);

        // New checkpoint chunk forces full reload.
        leader.checkpoint_and_gc(9002, &coord, &store).unwrap();
        let rec4 = shard_table::load_shard_table(&coord)[&0].clone();
        let manifest4 = load_manifest_from_coord(&coord, 0).unwrap();
        let ver4 = (
            rec4.checkpoint_chunk,
            rec4.applied_lsn,
            manifest4.as_ref().map(|m| m.epoch).unwrap_or(0),
            manifest4.as_ref().and_then(|m| {
                m.segments
                    .last()
                    .map(|s| (s.seg_id, s.end_lsn, s.byte_len, s.sealed))
            }),
        );
        let (_engine4, used_delta4) =
            refresh_standby_engine(Some(&cached2), &rec4, manifest4.as_ref(), ver4, &store)
                .unwrap()
                .unwrap();
        assert!(!used_delta4, "new checkpoint must force full reload");
        assert_eq!(store.reads_for(9002), 1);
    }
}
