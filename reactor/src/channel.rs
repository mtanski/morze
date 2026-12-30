//! Lock-free SPSC lane messaging primitives paired with [`WakeDoorbell`].

use std::collections::VecDeque;
use std::sync::Arc;

use rtrb::{Consumer, Producer, PushError, RingBuffer};

use crate::doorbell::WakeDoorbell;

/// Producer half of a doorbell-paired SPSC channel with bounded overflow.
pub struct WakeSender<T> {
    tx: Producer<T>,
    overflow: VecDeque<T>,
    overflow_cap: usize,
    doorbell: Arc<WakeDoorbell>,
}

/// Consumer half of a doorbell-paired SPSC channel.
pub struct WakeReceiver<T> {
    rx: Consumer<T>,
    doorbell: Arc<WakeDoorbell>,
}

/// Create a doorbell-paired SPSC channel with `ring_cap.max(1)` ring slots and
/// a bounded producer-side overflow queue of capacity `overflow_cap`.
pub fn wake_channel<T>(
    ring_cap: usize,
    overflow_cap: usize,
    doorbell: Arc<WakeDoorbell>,
) -> (WakeSender<T>, WakeReceiver<T>) {
    let (tx, rx) = RingBuffer::new(ring_cap.max(1));
    let sender = WakeSender {
        tx,
        overflow: VecDeque::new(),
        overflow_cap,
        doorbell: Arc::clone(&doorbell),
    };
    let receiver = WakeReceiver { rx, doorbell };
    (sender, receiver)
}

impl<T> WakeSender<T> {
    /// Zero-allocation push directly into the SPSC ring.
    ///
    /// Calls `doorbell.wake_if_sleeping()` on success; returns `Err(msg)` if
    /// the ring is full without touching the overflow queue.
    #[inline]
    pub fn try_send(&mut self, msg: T) -> Result<(), T> {
        match self.tx.push(msg) {
            Ok(()) => {
                self.doorbell.wake_if_sleeping();
                Ok(())
            }
            Err(PushError::Full(m)) => Err(m),
        }
    }

    /// Push into the SPSC ring when overflow is empty, otherwise append to the
    /// bounded overflow queue up to `overflow_cap`. Returns `Err(msg)` if full.
    #[inline]
    pub fn send(&mut self, msg: T) -> Result<(), T> {
        if self.overflow.is_empty() {
            match self.tx.push(msg) {
                Ok(()) => {
                    self.doorbell.wake_if_sleeping();
                    return Ok(());
                }
                Err(PushError::Full(m)) => {
                    if self.overflow_cap == 0 {
                        return Err(m);
                    }
                    self.overflow.push_back(m);
                    return Ok(());
                }
            }
        }
        if self.overflow.len() >= self.overflow_cap {
            return Err(msg);
        }
        self.overflow.push_back(msg);
        Ok(())
    }

    /// Drain pending overflow messages into the SPSC ring.
    ///
    /// Calls `doorbell.wake_if_sleeping()` once if at least one message was
    /// pushed. Returns the number of messages flushed.
    pub fn flush(&mut self) -> usize {
        let mut pushed = 0usize;
        while let Some(msg) = self.overflow.pop_front() {
            match self.tx.push(msg) {
                Ok(()) => pushed += 1,
                Err(PushError::Full(m)) => {
                    self.overflow.push_front(m);
                    break;
                }
            }
        }
        if pushed > 0 {
            self.doorbell.wake_if_sleeping();
        }
        pushed
    }

    #[inline]
    pub fn pending_overflow(&self) -> usize {
        self.overflow.len()
    }

    #[inline]
    pub fn doorbell(&self) -> &Arc<WakeDoorbell> {
        &self.doorbell
    }
}

impl<T> WakeReceiver<T> {
    #[inline]
    pub fn try_recv(&mut self) -> Option<T> {
        self.rx.pop().ok()
    }

    pub fn drain_into(&mut self, out: &mut Vec<T>) -> usize {
        let mut count = 0usize;
        while let Ok(msg) = self.rx.pop() {
            out.push(msg);
            count += 1;
        }
        count
    }

    pub fn drain_with<F: FnMut(T)>(&mut self, mut f: F) -> usize {
        let mut count = 0usize;
        while let Ok(msg) = self.rx.pop() {
            f(msg);
            count += 1;
        }
        count
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.rx.is_empty()
    }

    #[inline]
    pub fn doorbell(&self) -> &Arc<WakeDoorbell> {
        &self.doorbell
    }
}

/// Per-lane endpoint of an N x N lock-free peer mesh.
pub struct LaneMeshHandle<T> {
    lane_id: usize,
    txs: Vec<Option<WakeSender<T>>>,
    rxs: Vec<Option<WakeReceiver<T>>>,
}

/// Build an N x N peer mesh of doorbell-paired SPSC channels.
///
/// The self slot `(i, i)` is `None`. Panics if `doorbells.len() != lanes`.
pub fn lane_mesh<T>(
    lanes: usize,
    ring_cap: usize,
    overflow_cap: usize,
    doorbells: &[Arc<WakeDoorbell>],
) -> Vec<LaneMeshHandle<T>> {
    assert_eq!(
        doorbells.len(),
        lanes,
        "lane_mesh requires doorbells.len() ({}) == lanes ({lanes})",
        doorbells.len()
    );
    let mut handles: Vec<LaneMeshHandle<T>> = (0..lanes)
        .map(|lane_id| LaneMeshHandle {
            lane_id,
            txs: (0..lanes).map(|_| None).collect(),
            rxs: (0..lanes).map(|_| None).collect(),
        })
        .collect();
    for src in 0..lanes {
        for (dst, dst_db) in doorbells.iter().enumerate() {
            if src == dst {
                continue;
            }
            let (tx, rx) = wake_channel(ring_cap, overflow_cap, Arc::clone(dst_db));
            handles[src].txs[dst] = Some(tx);
            handles[dst].rxs[src] = Some(rx);
        }
    }
    handles
}

impl<T> LaneMeshHandle<T> {
    #[inline]
    pub fn lane_id(&self) -> usize {
        self.lane_id
    }

    #[inline]
    pub fn lanes(&self) -> usize {
        self.txs.len()
    }

    #[inline]
    pub fn send(&mut self, dst: usize, msg: T) -> Result<(), T> {
        let Some(Some(tx)) = self.txs.get_mut(dst) else {
            return Err(msg);
        };
        tx.send(msg)
    }

    #[inline]
    pub fn try_send(&mut self, dst: usize, msg: T) -> Result<(), T> {
        let Some(Some(tx)) = self.txs.get_mut(dst) else {
            return Err(msg);
        };
        tx.try_send(msg)
    }

    pub fn flush_pending(&mut self) -> usize {
        let mut flushed = 0usize;
        for tx in self.txs.iter_mut().flatten() {
            flushed += tx.flush();
        }
        flushed
    }

    pub fn drain_into(&mut self, out: &mut Vec<T>) -> usize {
        let mut count = 0usize;
        for rx in self.rxs.iter_mut().flatten() {
            count += rx.drain_into(out);
        }
        count
    }

    pub fn drain_with<F: FnMut(usize, T)>(&mut self, mut f: F) -> usize {
        let mut count = 0usize;
        for (src, rx_slot) in self.rxs.iter_mut().enumerate() {
            if let Some(rx) = rx_slot {
                count += rx.drain_with(|msg| f(src, msg));
            }
        }
        count
    }

    pub fn has_pending_rx(&self) -> bool {
        self.rxs.iter().flatten().any(|rx| !rx.is_empty())
    }

    pub fn pending_overflow(&self) -> usize {
        self.txs
            .iter()
            .flatten()
            .map(WakeSender::pending_overflow)
            .sum()
    }
}

struct BroadcastLane<T> {
    tx: Producer<T>,
    pending_latest: Option<T>,
    doorbell: Option<Arc<WakeDoorbell>>,
}

/// 1-writer -> N-lane coalescing latest-wins snapshot publisher.
///
/// Backed by a per-lane 2-slot `rtrb` ring plus a single `pending_latest` slot
/// so publishing never blocks and never grows unboundedly.
pub struct BroadcastSender<T> {
    lanes: Vec<BroadcastLane<T>>,
}

/// Per-lane receiver for a [`BroadcastSender`].
pub struct BroadcastReceiver<T> {
    rx: Consumer<T>,
    current: T,
}

/// Create a 1-writer -> N-lane coalescing latest-wins broadcast channel.
///
/// If `doorbells` is `Some`, its length must equal `lanes`.
pub fn lane_broadcast<T: Clone>(
    lanes: usize,
    initial: T,
    doorbells: Option<&[Arc<WakeDoorbell>]>,
) -> (BroadcastSender<T>, Vec<BroadcastReceiver<T>>) {
    if let Some(dbs) = doorbells {
        assert_eq!(
            dbs.len(),
            lanes,
            "lane_broadcast requires doorbells.len() ({}) == lanes ({lanes})",
            dbs.len()
        );
    }
    let mut tx_lanes = Vec::with_capacity(lanes);
    let mut rxs = Vec::with_capacity(lanes);
    for i in 0..lanes {
        let (tx, rx) = RingBuffer::new(2);
        let doorbell = doorbells.map(|dbs| Arc::clone(&dbs[i]));
        tx_lanes.push(BroadcastLane {
            tx,
            pending_latest: None,
            doorbell,
        });
        rxs.push(BroadcastReceiver {
            rx,
            current: initial.clone(),
        });
    }
    (BroadcastSender { lanes: tx_lanes }, rxs)
}

impl<T: Clone> BroadcastSender<T> {
    /// Publish a new latest-wins snapshot to every lane.
    pub fn publish(&mut self, value: T) {
        for lane in &mut self.lanes {
            let v = value.clone();
            if lane.pending_latest.is_some() {
                lane.pending_latest = Some(v);
                Self::flush_lane(lane);
            } else {
                match lane.tx.push(v) {
                    Ok(()) => {
                        if let Some(db) = &lane.doorbell {
                            db.wake_if_sleeping();
                        }
                    }
                    Err(PushError::Full(m)) => {
                        lane.pending_latest = Some(m);
                    }
                }
            }
        }
    }

    /// Retry pushing any coalesced `pending_latest` snapshots into their rings.
    ///
    /// Returns the number of lanes that accepted a flushed snapshot.
    pub fn flush(&mut self) -> usize {
        let mut flushed = 0usize;
        for lane in &mut self.lanes {
            if Self::flush_lane(lane) {
                flushed += 1;
            }
        }
        flushed
    }

    #[inline]
    fn flush_lane(lane: &mut BroadcastLane<T>) -> bool {
        let Some(msg) = lane.pending_latest.take() else {
            return false;
        };
        match lane.tx.push(msg) {
            Ok(()) => {
                if let Some(db) = &lane.doorbell {
                    db.wake_if_sleeping();
                }
                true
            }
            Err(PushError::Full(m)) => {
                lane.pending_latest = Some(m);
                false
            }
        }
    }
}

impl<T> BroadcastReceiver<T> {
    /// Drain the lane's ring and retain only the newest snapshot.
    ///
    /// Returns `true` if `current` was updated from at least one message.
    pub fn refresh(&mut self) -> bool {
        let mut updated = false;
        while let Ok(msg) = self.rx.pop() {
            self.current = msg;
            updated = true;
        }
        updated
    }

    /// Borrow the lane-local snapshot (zero locks, zero atomics, zero clones).
    #[inline]
    pub fn get(&self) -> &T {
        &self.current
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wake_channel_try_send_overflow_flush_and_drain() {
        let db = Arc::new(WakeDoorbell::new().expect("eventfd"));
        let (mut tx, mut rx) = wake_channel::<u32>(2, 2, Arc::clone(&db));

        assert!(rx.is_empty());
        assert_eq!(tx.try_send(1), Ok(()));
        assert_eq!(tx.try_send(2), Ok(()));
        // Ring is full: try_send must reject without spilling into overflow.
        assert_eq!(tx.try_send(3), Err(3));
        assert_eq!(tx.pending_overflow(), 0);

        // send spills into bounded overflow up to overflow_cap (2).
        assert_eq!(tx.send(3), Ok(()));
        assert_eq!(tx.send(4), Ok(()));
        assert_eq!(tx.pending_overflow(), 2);
        assert_eq!(tx.send(5), Err(5));

        // Drain via drain_into.
        let mut out = Vec::new();
        assert_eq!(rx.drain_into(&mut out), 2);
        assert_eq!(out, vec![1, 2]);
        assert!(rx.is_empty());

        // Flush overflow into the ring and wake once.
        db.set_sleeping(true);
        assert_eq!(tx.flush(), 2);
        assert_eq!(tx.pending_overflow(), 0);
        let mut val: u64 = 0;
        let rc = unsafe {
            libc::read(
                db.fd(),
                (&mut val as *mut u64).cast::<libc::c_void>(),
                std::mem::size_of::<u64>(),
            )
        };
        assert_eq!(rc as usize, std::mem::size_of::<u64>());
        assert_eq!(val, 1);
        db.set_sleeping(false);

        // Drain via drain_with.
        let mut seen = Vec::new();
        assert_eq!(rx.drain_with(|m| seen.push(m)), 2);
        assert_eq!(seen, vec![3, 4]);
        assert_eq!(rx.try_recv(), None);
    }

    #[test]
    fn wake_channel_zero_overflow_cap_rejects_when_full() {
        let db = Arc::new(WakeDoorbell::new().expect("eventfd"));
        let (mut tx, mut rx) = wake_channel::<u32>(1, 0, db);

        assert_eq!(tx.send(10), Ok(()));
        assert_eq!(tx.send(20), Err(20));
        assert_eq!(tx.pending_overflow(), 0);
        assert_eq!(rx.try_recv(), Some(10));
        assert_eq!(rx.try_recv(), None);
    }

    #[test]
    fn lane_mesh_delivers_nxn_rejects_self_and_flushes_overflow() {
        let dbs: Vec<_> = (0..3)
            .map(|_| Arc::new(WakeDoorbell::new().expect("eventfd")))
            .collect();
        let mut handles = lane_mesh::<(usize, u32)>(3, 2, 2, &dbs);
        assert_eq!(handles.len(), 3);
        for (i, h) in handles.iter().enumerate() {
            assert_eq!(h.lane_id(), i);
            assert_eq!(h.lanes(), 3);
        }

        // Self-send and out-of-range destination are rejected.
        assert_eq!(handles[0].send(0, (0, 99)), Err((0, 99)));
        assert_eq!(handles[0].try_send(0, (0, 99)), Err((0, 99)));
        assert_eq!(handles[0].send(3, (0, 99)), Err((0, 99)));

        // Send from lane 0 to lane 1 past ring_cap (2) into overflow (2).
        assert_eq!(handles[0].send(1, (0, 1)), Ok(()));
        assert_eq!(handles[0].send(1, (0, 2)), Ok(()));
        assert_eq!(handles[0].send(1, (0, 3)), Ok(()));
        assert_eq!(handles[0].send(1, (0, 4)), Ok(()));
        assert_eq!(handles[0].send(1, (0, 5)), Err((0, 5)));
        assert_eq!(handles[0].pending_overflow(), 2);
        assert!(handles[1].has_pending_rx());

        // Also send from lane 2 to lane 1.
        assert_eq!(handles[2].send(1, (2, 10)), Ok(()));

        let mut received = Vec::new();
        assert_eq!(handles[1].drain_with(|src, msg| received.push((src, msg))), 3);
        assert_eq!(received, vec![(0, (0, 1)), (0, (0, 2)), (2, (2, 10))]);
        assert!(!handles[1].has_pending_rx());

        // Flush lane 0's overflow and drain via drain_into.
        assert_eq!(handles[0].flush_pending(), 2);
        assert_eq!(handles[0].pending_overflow(), 0);
        let mut flushed = Vec::new();
        assert_eq!(handles[1].drain_into(&mut flushed), 2);
        assert_eq!(flushed, vec![(0, 3), (0, 4)]);
    }

    #[test]
    fn lane_broadcast_coalesces_latest_wins_under_full_ring() {
        let dbs: Vec<_> = (0..2)
            .map(|_| Arc::new(WakeDoorbell::new().expect("eventfd")))
            .collect();
        let (mut tx, mut rxs) = lane_broadcast::<u64>(2, 0, Some(&dbs));

        assert_eq!(*rxs[0].get(), 0);
        assert!(!rxs[0].refresh());

        // Ring has 2 slots; publishing 1, 2 fills the ring, 3..=5 coalesce in
        // pending_latest (latest-wins).
        for v in 1..=5 {
            tx.publish(v);
        }

        // First refresh drains slots 1 and 2; latest observed is 2.
        assert!(rxs[0].refresh());
        assert_eq!(*rxs[0].get(), 2);
        assert!(!rxs[0].refresh());

        // Flushing pushes the coalesced value (5) to lane 0 (and lane 1 is still full).
        assert_eq!(tx.flush(), 1);
        assert!(rxs[0].refresh());
        assert_eq!(*rxs[0].get(), 5);
        assert!(!rxs[0].refresh());

        // Lane 1 drains 1, 2, then receives 5 on next flush.
        assert!(rxs[1].refresh());
        assert_eq!(*rxs[1].get(), 2);
        assert_eq!(tx.flush(), 1);
        assert!(rxs[1].refresh());
        assert_eq!(*rxs[1].get(), 5);
        assert_eq!(tx.flush(), 0);
    }
}
