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
use std::os::fd::RawFd;
use std::sync::atomic::{fence, AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cnode::map::ClusterMap;
use cnode::{CnodeCommand, KvOp, PoolId};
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

/// `eventfd` wakeup doorbell paired with a Dekker `sleeping` flag.
///
/// Senders push into an `rtrb` ring, issue `fence(Ordering::SeqCst)`, and call
/// [`WakeDoorbell::wake_if_sleeping`] to trigger an `eventfd` write only when
/// the target lane is parked inside `io_uring_enter`.
pub struct WakeDoorbell {
    fd: RawFd,
    sleeping: AtomicBool,
}

impl WakeDoorbell {
    pub fn new() -> io::Result<Self> {
        // SAFETY: `eventfd` with valid flags has no memory-safety preconditions.
        let fd = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self {
            fd,
            sleeping: AtomicBool::new(false),
        })
    }

    #[inline]
    pub fn fd(&self) -> RawFd {
        self.fd
    }

    #[inline]
    pub fn set_sleeping(&self, sleeping: bool) {
        self.sleeping.store(sleeping, Ordering::SeqCst);
        if sleeping {
            fence(Ordering::SeqCst);
        }
    }

    /// Wake the lane if it has published `sleeping == true`.
    #[inline]
    pub fn wake_if_sleeping(&self) {
        fence(Ordering::SeqCst);
        if self.sleeping.load(Ordering::Acquire) {
            self.write_one();
        }
    }

    /// Drain any pending wakeup counter from the non-blocking `eventfd`.
    #[inline]
    pub fn drain(&self) {
        let mut val: u64 = 0;
        // SAFETY: `self.fd` is an open non-blocking eventfd owned by `self`.
        unsafe {
            let _ = libc::read(
                self.fd,
                (&mut val as *mut u64).cast::<libc::c_void>(),
                std::mem::size_of::<u64>(),
            );
        }
    }

    #[inline]
    fn write_one(&self) {
        let val: u64 = 1;
        // SAFETY: `self.fd` is an open valid eventfd owned by `self`.
        unsafe {
            let _ = libc::write(
                self.fd,
                (&val as *const u64).cast::<libc::c_void>(),
                std::mem::size_of::<u64>(),
            );
        }
    }
}

impl Drop for WakeDoorbell {
    fn drop(&mut self) {
        // SAFETY: `self.fd` is uniquely owned by `self` and closed once on drop.
        unsafe {
            let _ = libc::close(self.fd);
        }
    }
}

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

#[inline]
fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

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

type StandbyVersion = (Option<u128>, u64, u64, Option<(u64, Option<u64>, u64, bool)>);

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
            let mut last_standby_ver: HashMap<FsShardId, StandbyVersion> = HashMap::new();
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
                        let stale_ids: Vec<FsShardId> = last_standby_ver
                            .keys()
                            .copied()
                            .filter(|sid| {
                                !table
                                    .get(sid)
                                    .is_some_and(|r| r.state != shard_table::ShardState::Dissolved)
                            })
                            .collect();
                        for sid in stale_ids {
                            last_standby_ver.remove(&sid);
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
                                last_standby_ver.remove(&sid);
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
                            if last_standby_ver.get(&sid) == Some(&ver) {
                                continue;
                            }
                            if let Ok(engine) =
                                ShardEngine::open_standby_readonly(sid, &ctrl_coord, store)
                            {
                                let owner_lane = (sid as usize) % num_lanes;
                                if pending_evts[owner_lane].is_empty()
                                    && ctrl_evt_txs[owner_lane]
                                        .push(ControlEvent::StandbyUpdate {
                                            shard_id: sid,
                                            engine: Box::new(engine),
                                        })
                                        .is_ok()
                                {
                                    lane_doorbells[owner_lane].wake_if_sleeping();
                                    last_standby_ver.insert(sid, ver);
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
    use super::*;
    use io_uring::{opcode, types};
    use laneio::Ring;

    #[test]
    fn wake_doorbell_poll_add_drain_and_cancel() {
        const WAKE_UD: u64 = 0xFFFF_0000_0000_0001;
        const CANCEL_UD: u64 = 0xFFFF_0000_0000_0011;

        let db = WakeDoorbell::new().expect("eventfd");
        let ring = Ring::new(16, 32).expect("ring");

        // Arm PollAdd, wake via Dekker flag, observe completion, and drain.
        let poll = opcode::PollAdd::new(types::Fd(db.fd()), libc::POLLIN as u32)
            .build()
            .user_data(WAKE_UD);
        assert!(ring.push(poll));
        assert!(ring.submit_at(laneio::enters::SHUTDOWN_SUBMIT).is_ok());

        db.set_sleeping(true);
        db.wake_if_sleeping();
        let _ = ring.wait(1, 50_000);
        ring.reap_and_park();
        let mut out = Vec::new();
        ring.take_unrouted(&mut out);
        assert!(out.iter().any(|&(ud, res)| ud == WAKE_UD && res >= 0));
        db.drain();
        db.set_sleeping(false);

        // Arm again and cancel while no wakeup is pending.
        let poll2 = opcode::PollAdd::new(types::Fd(db.fd()), libc::POLLIN as u32)
            .build()
            .user_data(WAKE_UD);
        assert!(ring.push(poll2));
        assert!(ring.submit_at(laneio::enters::SHUTDOWN_SUBMIT).is_ok());
        let cancel = opcode::AsyncCancel2::new(types::CancelBuilder::user_data(WAKE_UD))
            .build()
            .user_data(CANCEL_UD);
        assert!(ring.push(cancel));
        assert!(ring.submit_at(laneio::enters::SHUTDOWN_SUBMIT).is_ok());

        let deadline = Instant::now() + Duration::from_millis(200);
        let mut wake_done = false;
        let mut cancel_done = false;
        while !(wake_done && cancel_done) && Instant::now() < deadline {
            ring.reap_and_park();
            out.clear();
            ring.take_unrouted(&mut out);
            for &(ud, _res) in &out {
                if ud == WAKE_UD {
                    wake_done = true;
                } else if ud == CANCEL_UD {
                    cancel_done = true;
                }
            }
            if !(wake_done && cancel_done) {
                let _ = ring.wait(1, 5_000);
            }
        }
        assert!(wake_done && cancel_done);
    }
}
