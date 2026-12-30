//! Asynchronous fixed-unit pool manager (`UnitManager`) and per-lane
//! lock-free standby cache (`LaneUnitCache`) backed by
//! `reactor::WakeDoorbell`.
//!
//! Each lane owns a private `LaneUnitCache` backed by an `rtrb` SPSC ring
//! (`LaneToMgr`) and a doorbell-paired `reactor::wake_channel` (`MgrToLane`)
//! connected to a single background `UnitManager` thread:
//! - Unit rollover on the lane hot path is `local_standby.pop_front()` (~2 ns),
//!   zero locks and zero atomics.
//! - When `local_standby` is empty, `try_alloc()` returns `None` immediately
//!   so the lane can fast-fail writes with `ENOSPC` without blocking reads or
//!   deletes.
//! - Returned `UnitId`s are discarded off-lane (`fallocate`, `BLKDISCARD`,
//!   `BLKRESETZONE`, or no-op on CMR) before re-entering the free pool.
//! - A per-lane `reactor::WakeDoorbell` pairs an `eventfd` with a Dekker
//!   `sleeping` flag so a parked lane wakes immediately when `UnitManager`
//!   sends `MgrToLane::Grant` or `MgrToLane::Reclaim`.

use std::collections::VecDeque;
use std::io;
use std::os::unix::io::RawFd;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use reactor::{wake_channel, WakeDoorbell, WakeReceiver, WakeSender};

/// Fixed-size storage unit identifier.
pub type UnitId = u32;

pub use morze_placement::DeviceClass;

/// Messages sent from a lane reactor to `UnitManager` over `rtrb` SPSC.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LaneToMgr {
    Refill { lane: usize, want: usize },
    Release { lane: usize, units: Vec<UnitId> },
    /// Unused (still-discarded) standby units returned in response to
    /// `MgrToLane::Reclaim`. Safe to re-enter the free pool without discard.
    Surrender { lane: usize, units: Vec<UnitId> },
}

/// Messages sent from `UnitManager` to a lane reactor over `reactor::wake_channel`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MgrToLane {
    Grant { units: Vec<UnitId> },
    /// Request that an idle lane surrender up to `want` unused standby units.
    Reclaim { want: usize },
}

/// Off-lane unit discard strategy executed by the `UnitManager` thread before
/// returning freed `UnitId`s to the free pool.
pub trait Discarder: Send + 'static {
    fn discard_range(&mut self, unit: UnitId, offset: u64, len: u64) -> io::Result<()>;
}

/// Production discarder backed by OS syscalls/ioctls.
pub struct OsDiscarder {
    fd: RawFd,
    device_class: DeviceClass,
    is_block_device: bool,
}

// SAFETY: `OsDiscarder` is moved exclusively to the single `UnitManager` thread.
unsafe impl Send for OsDiscarder {}

impl OsDiscarder {
    pub fn new(fd: RawFd, device_class: DeviceClass, is_block_device: bool) -> Self {
        Self {
            fd,
            device_class,
            is_block_device,
        }
    }
}

// Linux block ioctl numbers:
// - `BLKDISCARD`: `_IO(0x12, 119)` (range in bytes)
// - `BLKRESETZONE`: `_IOW(0x12, 131, struct blk_zone_range)` (range in 512-byte sectors)
const BLKDISCARD: libc::c_ulong = 0x1277;
const BLKRESETZONE: libc::c_ulong = 0x4010_1283;

/// Convert a byte range to 512-byte sectors for `BLKRESETZONE`.
/// Rejects ranges whose offset or length is not a multiple of 512 bytes.
pub(crate) fn prepare_blk_zone_range(offset: u64, len: u64) -> io::Result<[u64; 2]> {
    if !offset.is_multiple_of(512) || !len.is_multiple_of(512) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("BLKRESETZONE range must be 512-byte aligned: offset={offset} len={len}"),
        ));
    }
    Ok([offset / 512, len / 512])
}

impl Discarder for OsDiscarder {
    fn discard_range(&mut self, _unit: UnitId, offset: u64, len: u64) -> io::Result<()> {
        if !self.is_block_device {
            let mode = libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE;
            loop {
                let rc = unsafe { libc::fallocate(self.fd, mode, offset as i64, len as i64) };
                if rc == 0 {
                    return Ok(());
                }
                let err = io::Error::last_os_error();
                if err.raw_os_error() == Some(libc::EINTR) {
                    continue;
                }
                return Err(err);
            }
        }

        let (req, range) = match self.device_class {
            DeviceClass::CmrHdd => return Ok(()),
            DeviceClass::Nvme => (BLKDISCARD, [offset, len]),
            DeviceClass::Zns | DeviceClass::HmSmr => {
                (BLKRESETZONE, prepare_blk_zone_range(offset, len)?)
            }
        };
        loop {
            let rc = unsafe { libc::ioctl(self.fd, req, range.as_ptr()) };
            if rc == 0 {
                return Ok(());
            }
            let err = io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::EINTR) {
                continue;
            }
            return Err(err);
        }
    }
}

/// Configuration for spawning a `UnitManager`.
#[derive(Clone, Debug)]
pub struct UnitManagerConfig {
    pub lane_count: usize,
    pub unit_count: u32,
    pub alloc_unit_bytes: u64,
    pub data_offset: u64,
    pub standby_target: usize,
    pub ring_capacity: usize,
}

impl Default for UnitManagerConfig {
    fn default() -> Self {
        Self {
            lane_count: 1,
            unit_count: 0,
            alloc_unit_bytes: 4 * 1024 * 1024,
            data_offset: 0,
            standby_target: 128,
            ring_capacity: 512,
        }
    }
}

/// Per-lane lock-free standby unit cache fed by `UnitManager`.
pub struct LaneUnitCache {
    lane: usize,
    local_standby: VecDeque<UnitId>,
    standby_target: usize,
    pending_releases: Vec<UnitId>,
    spilled_releases: u64,
    in_flight_refill: usize,
    last_refill_at: Option<Instant>,
    doorbell: Arc<WakeDoorbell>,
    tx: WakeSender<LaneToMgr>,
    rx: WakeReceiver<MgrToLane>,
}

impl LaneUnitCache {
    pub fn lane(&self) -> usize {
        self.lane
    }

    pub fn standby_len(&self) -> usize {
        self.local_standby.len()
    }

    pub fn pending_release_len(&self) -> usize {
        self.pending_releases.len()
    }

    pub fn spilled_releases(&self) -> u64 {
        self.spilled_releases
    }

    /// Raw `eventfd` descriptor for this lane's `reactor::WakeDoorbell`.
    #[inline]
    pub fn doorbell_fd(&self) -> libc::c_int {
        self.doorbell.fd()
    }

    /// Arm the Dekker `sleeping` flag before blocking on the lane ring.
    ///
    /// Returns `true` if the lane may safely sleep; returns `false` (and
    /// drains pending messages with `sleeping` cleared) if messages arrived
    /// before or across the barrier.
    pub fn prepare_sleep(&mut self) -> bool {
        self.drain_grants();
        self.doorbell.set_sleeping(true);
        if !self.rx.is_empty() {
            self.doorbell.set_sleeping(false);
            self.drain_grants();
            false
        } else {
            true
        }
    }

    /// Clear the Dekker `sleeping` flag on wakeup.
    #[inline]
    pub fn clear_sleep(&self) {
        self.doorbell.set_sleeping(false);
    }

    /// Clear `sleeping`, drain the 8-byte `eventfd` counter, and drain grants/reclaims.
    pub fn clear_sleep_and_drain_fd(&mut self) {
        self.doorbell.set_sleeping(false);
        self.doorbell.drain();
        self.drain_grants();
    }

    /// Flush any spilled ring-full releases to `UnitManager` without blocking.
    pub fn drain_releases(&mut self) {
        if self.pending_releases.is_empty() {
            return;
        }
        let units = std::mem::take(&mut self.pending_releases);
        match self.tx.try_send(LaneToMgr::Release {
            lane: self.lane,
            units,
        }) {
            Ok(()) => {}
            Err(LaneToMgr::Release { units, .. }) => {
                self.pending_releases = units;
            }
            Err(_) => unreachable!(),
        }
    }

    /// Drain all currently available grants/reclaims from `UnitManager` without blocking.
    pub fn drain_grants(&mut self) {
        self.drain_releases();
        let mut reclaim_want = 0usize;
        while let Some(msg) = self.rx.try_recv() {
            match msg {
                MgrToLane::Grant { units } => {
                    self.in_flight_refill = 0;
                    self.last_refill_at = None;
                    self.local_standby.extend(units);
                }
                MgrToLane::Reclaim { want } => {
                    reclaim_want = reclaim_want.saturating_add(want);
                }
            }
        }
        if reclaim_want > 0 && !self.local_standby.is_empty() {
            let take = reclaim_want.min(self.local_standby.len());
            let mut surrendered = Vec::with_capacity(take);
            for _ in 0..take {
                if let Some(u) = self.local_standby.pop_back() {
                    surrendered.push(u);
                }
            }
            if let Err(LaneToMgr::Surrender { units, .. }) =
                self.tx.try_send(LaneToMgr::Surrender {
                    lane: self.lane,
                    units: surrendered,
                })
            {
                self.local_standby.extend(units);
            }
        }
    }

    /// Non-blocking refill request to `UnitManager`.
    /// Returns `true` if the message was enqueued.
    pub fn request_refill(&mut self, want: usize) -> bool {
        if want == 0 {
            return true;
        }
        let ok = self
            .tx
            .try_send(LaneToMgr::Refill {
                lane: self.lane,
                want,
            })
            .is_ok();
        if ok {
            self.in_flight_refill = self.in_flight_refill.saturating_add(want);
            self.last_refill_at = Some(Instant::now());
        }
        ok
    }

    /// Number of refill units currently requested from `UnitManager` and not yet granted.
    #[inline]
    pub fn in_flight_refill(&self) -> usize {
        self.in_flight_refill
    }

    /// Pop one free `UnitId` from the local standby cache without blocking.
    /// Returns `None` immediately when no standby units are available.
    pub fn try_alloc(&mut self) -> Option<UnitId> {
        self.drain_grants();
        let unit = self.local_standby.pop_front();
        if self.local_standby.len() < self.standby_target {
            let have = self.local_standby.len().saturating_add(self.in_flight_refill);
            if have < self.standby_target {
                let want = self.standby_target - have;
                let _ = self.request_refill(want);
            } else if self.in_flight_refill > 0
                && self
                    .last_refill_at
                    .is_some_and(|t| t.elapsed() >= Duration::from_millis(1))
            {
                self.in_flight_refill = 0;
                self.last_refill_at = None;
                let want = self.standby_target - self.local_standby.len();
                let _ = self.request_refill(want);
            }
        }
        unit
    }

    /// Return freed `UnitId`s to `UnitManager` for off-lane discard and reuse.
    /// Never blocks or silently drops: if the SPSC ring is full, units are
    /// spilled to the lane-local `pending_releases` buffer and drained on
    /// subsequent calls.
    pub fn release(&mut self, units: Vec<UnitId>) -> Result<(), Vec<UnitId>> {
        self.drain_releases();
        if units.is_empty() {
            return Ok(());
        }
        match self.tx.try_send(LaneToMgr::Release {
            lane: self.lane,
            units,
        }) {
            Ok(()) => Ok(()),
            Err(LaneToMgr::Release { units, .. }) => {
                self.spilled_releases += units.len() as u64;
                self.pending_releases.extend(units);
                Ok(())
            }
            Err(_) => unreachable!(),
        }
    }
}

struct LaneChannel {
    rx: WakeReceiver<LaneToMgr>,
    tx: WakeSender<MgrToLane>,
}

/// Flat bitmap + FIFO free queue owned exclusively by the `UnitManager` thread.
struct FreeUnitPool {
    bitmap: Vec<u64>,
    free_queue: VecDeque<UnitId>,
    unit_count: u32,
}

impl FreeUnitPool {
    fn new(unit_count: u32, pre_used: &[UnitId]) -> Self {
        let words = (unit_count as usize).div_ceil(64);
        let mut bitmap = vec![0u64; words];
        for &u in pre_used {
            if u < unit_count {
                bitmap[(u / 64) as usize] |= 1u64 << (u % 64);
            }
        }
        let mut free_queue = VecDeque::with_capacity(unit_count as usize);
        for u in 0..unit_count {
            if (bitmap[(u / 64) as usize] & (1u64 << (u % 64))) == 0 {
                free_queue.push_back(u);
            }
        }
        Self {
            bitmap,
            free_queue,
            unit_count,
        }
    }

    fn alloc_batch(&mut self, want: usize) -> Vec<UnitId> {
        let n = want.min(self.free_queue.len());
        let mut out = Vec::with_capacity(n);
        for _ in 0..n {
            if let Some(u) = self.free_queue.pop_front() {
                self.bitmap[(u / 64) as usize] |= 1u64 << (u % 64);
                out.push(u);
            }
        }
        out
    }

    fn mark_free(&mut self, u: UnitId) {
        if u >= self.unit_count {
            return;
        }
        let word = &mut self.bitmap[(u / 64) as usize];
        let mask = 1u64 << (u % 64);
        if (*word & mask) != 0 {
            *word &= !mask;
            self.free_queue.push_back(u);
        }
    }
}

/// Handle to the running background `UnitManager` thread.
pub struct UnitManagerHandle {
    stop: Arc<AtomicBool>,
    discard_disabled: Arc<AtomicBool>,
    discard_errors: Arc<AtomicU64>,
    join: Option<JoinHandle<()>>,
}

impl UnitManagerHandle {
    /// True once discard has been disabled after a permanent OS error
    /// (`Unsupported`, `EOPNOTSUPP`, or `EINVAL`).
    #[inline]
    pub fn discard_disabled(&self) -> bool {
        self.discard_disabled.load(Ordering::Relaxed)
    }

    /// Number of failed discard calls observed by the background thread.
    #[inline]
    pub fn discard_errors(&self) -> u64 {
        self.discard_errors.load(Ordering::Relaxed)
    }

    /// Spawn the background `UnitManager` thread and return one
    /// `LaneUnitCache` (each wired with its own `Arc<WakeDoorbell>`) per lane.
    pub fn spawn(
        cfg: UnitManagerConfig,
        mut discarder: Box<dyn Discarder>,
        pre_used: &[UnitId],
    ) -> (Self, Vec<LaneUnitCache>) {
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let discard_disabled_flag = Arc::new(AtomicBool::new(false));
        let discard_disabled_bg = Arc::clone(&discard_disabled_flag);
        let discard_errors = Arc::new(AtomicU64::new(0));
        let discard_errors_bg = Arc::clone(&discard_errors);
        let mut pool = FreeUnitPool::new(cfg.unit_count, pre_used);

        let mut lane_caches = Vec::with_capacity(cfg.lane_count);
        let mut mgr_channels = Vec::with_capacity(cfg.lane_count);

        let mgr_doorbell = Arc::new(WakeDoorbell::new().expect("create UnitManager WakeDoorbell"));
        for lane in 0..cfg.lane_count {
            let cap = cfg.ring_capacity.max(16);
            let (to_mgr_tx, to_mgr_rx) =
                wake_channel::<LaneToMgr>(cap, 0, Arc::clone(&mgr_doorbell));
            let doorbell = Arc::new(WakeDoorbell::new().expect("create WakeDoorbell eventfd"));
            let (to_lane_tx, to_lane_rx) =
                wake_channel::<MgrToLane>(cap, 0, Arc::clone(&doorbell));

            let initial = pool.alloc_batch(cfg.standby_target);
            let mut local_standby = VecDeque::with_capacity(cfg.standby_target);
            local_standby.extend(initial);

            lane_caches.push(LaneUnitCache {
                lane,
                local_standby,
                standby_target: cfg.standby_target,
                pending_releases: Vec::new(),
                spilled_releases: 0,
                in_flight_refill: 0,
                last_refill_at: None,
                doorbell,
                tx: to_mgr_tx,
                rx: to_lane_rx,
            });
            mgr_channels.push(LaneChannel {
                rx: to_mgr_rx,
                tx: to_lane_tx,
            });
        }

        let alloc_unit_bytes = cfg.alloc_unit_bytes;
        let data_offset = cfg.data_offset;

        let join = thread::Builder::new()
            .name("unit-manager".to_string())
            .spawn(move || {
                let mut pending_releases: Vec<UnitId> = Vec::new();
                let mut retry_discards: VecDeque<(UnitId, u32, Instant)> = VecDeque::new();
                let mut discard_disabled = false;
                let lane_count = mgr_channels.len();
                let mut reclaim_sent = vec![false; lane_count];
                while !stop_bg.load(Ordering::Relaxed) {
                    let mut did_work = false;
                    let mut starved_lanes: Vec<(usize, usize)> = Vec::new();
                    for (lane_idx, ch) in mgr_channels.iter_mut().enumerate() {
                        while let Some(msg) = ch.rx.try_recv() {
                            did_work = true;
                            match msg {
                                LaneToMgr::Release { lane: _, units } => {
                                    pending_releases.extend(units);
                                }
                                LaneToMgr::Surrender { lane: _, units } => {
                                    reclaim_sent[lane_idx] = false;
                                    for unit in units {
                                        pool.mark_free(unit);
                                    }
                                }
                                LaneToMgr::Refill { lane: _, want } => {
                                    reclaim_sent[lane_idx] = false;
                                    let granted = pool.alloc_batch(want);
                                    if !granted.is_empty() {
                                        if let Err(MgrToLane::Grant { units }) =
                                            ch.tx.try_send(MgrToLane::Grant { units: granted })
                                        {
                                            for unit in units {
                                                pool.mark_free(unit);
                                            }
                                        }
                                    } else if lane_count > 1 && pending_releases.is_empty() {
                                        starved_lanes.push((lane_idx, want));
                                    }
                                }
                            }
                        }
                    }

                    // If a lane hit an empty global pool before a higher-indexed
                    // lane's Surrender was drained in this same pass, grant it
                    // immediately now that all channels have been drained.
                    let mut still_starved: Vec<(usize, usize)> = Vec::new();
                    for (lane_idx, want) in starved_lanes {
                        let granted = pool.alloc_batch(want);
                        if !granted.is_empty() {
                            let ch = &mut mgr_channels[lane_idx];
                            if let Err(MgrToLane::Grant { units }) =
                                ch.tx.try_send(MgrToLane::Grant { units: granted })
                            {
                                for unit in units {
                                    pool.mark_free(unit);
                                }
                            }
                        } else if lane_count > 1 && pending_releases.is_empty() {
                            still_starved.push((lane_idx, want));
                        }
                    }

                    // If a lane is still starved with an empty global pool and no
                    // pending discards, ask other lanes to surrender standby units.
                    if !still_starved.is_empty() && pool.free_queue.is_empty() {
                        for (lane_idx, ch) in mgr_channels.iter_mut().enumerate() {
                            if !still_starved.iter().any(|&(l, _)| l == lane_idx)
                                && !reclaim_sent[lane_idx]
                                && ch.tx.try_send(MgrToLane::Reclaim { want: 1 }).is_ok()
                            {
                                reclaim_sent[lane_idx] = true;
                            }
                        }
                    }

                    // Move due retry discards back into the pending queue.
                    if !retry_discards.is_empty() {
                        let now = Instant::now();
                        let len = retry_discards.len();
                        for _ in 0..len {
                            if let Some((unit, attempts, due)) = retry_discards.pop_front() {
                                if now >= due {
                                    pending_releases.push(unit);
                                } else {
                                    retry_discards.push_back((unit, attempts, due));
                                }
                            }
                        }
                    }

                    // Run a small batch of discards off-lane before returning
                    // units to the free list so Refill requests are never starved.
                    if !pending_releases.is_empty() {
                        did_work = true;
                        if discard_disabled {
                            for unit in pending_releases.drain(..) {
                                pool.mark_free(unit);
                            }
                        } else {
                            let batch = pending_releases.len().min(8);
                            let mut disabled_now = false;
                            for unit in pending_releases.drain(..batch) {
                                if disabled_now {
                                    pool.mark_free(unit);
                                    continue;
                                }
                                let offset = data_offset + unit as u64 * alloc_unit_bytes;
                                if let Err(err) =
                                    discarder.discard_range(unit, offset, alloc_unit_bytes)
                                {
                                    let permanent = err.kind() == io::ErrorKind::Unsupported
                                        || matches!(
                                            err.raw_os_error(),
                                            Some(libc::EOPNOTSUPP) | Some(libc::EINVAL)
                                        );
                                    if permanent {
                                        discard_disabled = true;
                                        disabled_now = true;
                                        discard_disabled_bg.store(true, Ordering::Relaxed);
                                        discard_errors_bg.fetch_add(1, Ordering::Relaxed);
                                        pool.mark_free(unit);
                                    } else {
                                        discard_errors_bg.fetch_add(1, Ordering::Relaxed);
                                        retry_discards.push_back((
                                            unit,
                                            1,
                                            Instant::now() + Duration::from_millis(500),
                                        ));
                                    }
                                } else {
                                    pool.mark_free(unit);
                                }
                            }
                            if discard_disabled {
                                for (retry_unit, _, _) in retry_discards.drain(..) {
                                    pool.mark_free(retry_unit);
                                }
                                for rem_unit in pending_releases.drain(..) {
                                    pool.mark_free(rem_unit);
                                }
                            }
                        }
                    }

                    if !did_work {
                        thread::sleep(Duration::from_micros(20));
                    }
                }
            })
            .expect("spawn unit-manager thread");

        (
            Self {
                stop,
                discard_disabled: discard_disabled_flag,
                discard_errors,
                join: Some(join),
            },
            lane_caches,
        )
    }

    pub fn shutdown(mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(join) = self.join.take() {
            let _ = join.join();
        }
    }
}

impl Drop for UnitManagerHandle {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(join) = self.join.take() {
            let _ = join.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    struct MockDiscarder {
        discarded: Arc<Mutex<Vec<UnitId>>>,
    }

    impl Discarder for MockDiscarder {
        fn discard_range(&mut self, unit: UnitId, _offset: u64, _len: u64) -> io::Result<()> {
            self.discarded.lock().unwrap().push(unit);
            Ok(())
        }
    }

    #[test]
    fn prepare_blk_zone_range_converts_to_512b_sectors() {
        assert_eq!(prepare_blk_zone_range(0, 4096).unwrap(), [0, 8]);
        assert_eq!(
            prepare_blk_zone_range(1024 * 1024, 4 * 1024 * 1024).unwrap(),
            [2048, 8192]
        );
    }

    #[test]
    fn prepare_blk_zone_range_rejects_unaligned() {
        let err = prepare_blk_zone_range(1, 4096).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        let err = prepare_blk_zone_range(4096, 513).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn unit_doorbell_wakes_parked_reader_on_grant_and_reclaim() {
        let cfg = UnitManagerConfig {
            lane_count: 2,
            unit_count: 2,
            alloc_unit_bytes: 4096,
            data_offset: 8192,
            standby_target: 1,
            ring_capacity: 16,
        };
        let (mgr, mut caches) = UnitManagerHandle::spawn(
            cfg,
            Box::new(MockDiscarder {
                discarded: Arc::new(Mutex::new(Vec::new())),
            }),
            &[],
        );

        let mut c0 = caches.remove(0);
        let mut c1 = caches.remove(0);

        // Both lanes start with 1 standby unit each; free pool is now empty.
        assert_eq!(c0.standby_len(), 1);
        assert_eq!(c1.standby_len(), 1);

        // Park lane 1 via prepare_sleep() and trigger Reclaim by having lane 0
        // request a refill while the global pool is empty.
        assert!(c1.prepare_sleep());
        let fd1 = c1.doorbell_fd();
        let _u0 = c0.try_alloc().expect("lane 0 alloc u0");

        let mut pfd = libc::pollfd {
            fd: fd1,
            events: libc::POLLIN,
            revents: 0,
        };
        let rc = unsafe { libc::poll(&mut pfd, 1, 200) };
        assert_eq!(rc, 1, "WakeDoorbell must wake parked lane 1 on Reclaim");
        assert_ne!(pfd.revents & libc::POLLIN, 0);

        // Draining lane 1 surrenders its unused standby unit back to the pool.
        c1.clear_sleep_and_drain_fd();
        assert_eq!(c1.standby_len(), 0);

        // Park lane 0 via prepare_sleep() and request the surrendered unit; Grant wakes lane 0.
        assert!(c0.prepare_sleep());
        let fd0 = c0.doorbell_fd();
        assert!(c0.request_refill(1));

        let mut pfd0 = libc::pollfd {
            fd: fd0,
            events: libc::POLLIN,
            revents: 0,
        };
        let rc0 = unsafe { libc::poll(&mut pfd0, 1, 200) };
        assert_eq!(rc0, 1, "WakeDoorbell must wake parked lane 0 on Grant");
        assert_ne!(pfd0.revents & libc::POLLIN, 0);

        c0.clear_sleep_and_drain_fd();
        assert_eq!(c0.standby_len(), 1);
        mgr.shutdown();
    }

    struct FailingDiscarder {
        errno: i32,
        calls: Arc<Mutex<usize>>,
    }

    impl Discarder for FailingDiscarder {
        fn discard_range(&mut self, _unit: UnitId, _offset: u64, _len: u64) -> io::Result<()> {
            *self.calls.lock().unwrap() += 1;
            Err(io::Error::from_raw_os_error(self.errno))
        }
    }

    #[test]
    fn permanent_discard_error_disables_retry_and_recycles_units() {
        for errno in [libc::EINVAL, libc::EOPNOTSUPP] {
            let calls = Arc::new(Mutex::new(0usize));
            let cfg = UnitManagerConfig {
                lane_count: 1,
                unit_count: 2,
                alloc_unit_bytes: 4096,
                data_offset: 8192,
                standby_target: 2,
                ring_capacity: 16,
            };
            let (mgr, mut caches) = UnitManagerHandle::spawn(
                cfg,
                Box::new(FailingDiscarder {
                    errno,
                    calls: Arc::clone(&calls),
                }),
                &[],
            );
            let cache = &mut caches[0];
            let u0 = cache.try_alloc().expect("alloc u0");
            let u1 = cache.try_alloc().expect("alloc u1");
            assert!(cache.try_alloc().is_none(), "pool exhausted");

            cache.release(vec![u0, u1]).expect("release units");

            let mut recycled = Vec::new();
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            let mut iters = 0u32;
            while std::time::Instant::now() < deadline {
                cache.drain_grants();
                while let Some(u) = cache.try_alloc() {
                    recycled.push(u);
                }
                if recycled.len() == 2 {
                    break;
                }
                if iters < 100 {
                    thread::yield_now();
                } else {
                    thread::sleep(Duration::from_millis(1));
                }
                iters = iters.saturating_add(1);
            }
            assert_eq!(
                recycled.len(),
                2,
                "both units must be recycled on errno {errno}"
            );
            assert_eq!(
                *calls.lock().unwrap(),
                1,
                "discard must be disabled after first permanent error (errno {errno})"
            );

            cache.release(recycled).expect("release recycled");
            let mut reallocated = 0usize;
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            let mut iters = 0u32;
            while std::time::Instant::now() < deadline {
                cache.drain_grants();
                while cache.try_alloc().is_some() {
                    reallocated += 1;
                }
                if reallocated == 2 {
                    break;
                }
                if iters < 100 {
                    thread::yield_now();
                } else {
                    thread::sleep(Duration::from_millis(1));
                }
                iters = iters.saturating_add(1);
            }
            assert_eq!(reallocated, 2);
            assert_eq!(
                *calls.lock().unwrap(),
                1,
                "discard must remain disabled on subsequent releases (errno {errno})"
            );

            mgr.shutdown();
        }
    }
}
