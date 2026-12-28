//! Reusable multi-lane runtime harness with lock-free `rtrb` SPSC
//! cross-lane steering mesh.
//!
//! Each lane owns one `io_uring` [`Ring`] (created on the lane thread
//! itself to preserve single-writer ownership) and optionally a
//! [`LaneMeshHandle`] backed by an `N x N` matrix of `rtrb` SPSC
//! rings for zero-mutex message forwarding between lanes.

use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use std::thread::JoinHandle;

use rtrb::{Consumer, Producer, RingBuffer};

use crate::{LaneWaker, Ring};

/// Per-lane handle to an `N x N` lock-free SPSC forwarding mesh.
pub struct LaneMeshHandle<T> {
    lane_id: usize,
    num_lanes: usize,
    /// Outgoing SPSC producers indexed by destination lane ID.
    /// `producers[lane_id]` is always `None` (no self-loop ring).
    producers: Vec<Option<Producer<T>>>,
    /// Optional wakeup doorbells indexed by destination lane ID.
    peer_wakers: Vec<Option<Arc<LaneWaker>>>,
    /// Incoming SPSC consumers indexed by source lane ID.
    /// `consumers[lane_id]` is always `None`.
    consumers: Vec<Option<Consumer<T>>>,
}

impl<T> LaneMeshHandle<T> {
    /// This handle's owning lane ID.
    #[inline]
    pub fn lane_id(&self) -> usize {
        self.lane_id
    }

    /// Total number of lanes in the mesh.
    #[inline]
    pub fn num_lanes(&self) -> usize {
        self.num_lanes
    }

    /// Non-blocking send from this lane to `dst`.
    ///
    /// Wakes `dst`'s [`LaneWaker`] when one is wired and the destination
    /// lane is marked sleeping (Dekker barrier).
    ///
    /// Returns `Err(msg)` if `dst` is out of range, equals
    /// `self.lane_id`, or the `src -> dst` SPSC ring is full.
    pub fn try_send(&mut self, dst: usize, msg: T) -> Result<(), T> {
        let Some(Some(producer)) = self.producers.get_mut(dst) else {
            return Err(msg);
        };
        producer.push(msg).map_err(|e| match e {
            rtrb::PushError::Full(m) => m,
        })?;
        if let Some(Some(waker)) = self.peer_wakers.get(dst) {
            waker.wake();
        }
        Ok(())
    }

    /// Drain all currently available messages from every peer lane
    /// into `out`. Returns the total number of messages drained.
    pub fn drain_inbox(&mut self, out: &mut Vec<T>) -> usize {
        let mut total = 0usize;
        for consumer in self.consumers.iter_mut().flatten() {
            while let Ok(msg) = consumer.pop() {
                out.push(msg);
                total += 1;
            }
        }
        total
    }

    /// Whether any peer lane has queued at least one message for this
    /// lane.
    pub fn has_pending(&self) -> bool {
        self.consumers
            .iter()
            .flatten()
            .any(|consumer| !consumer.is_empty())
    }
}

/// Constructor for an `N x N` lock-free `rtrb` SPSC cross-lane
/// forwarding mesh.
pub struct CrossLaneMesh<T> {
    _marker: std::marker::PhantomData<T>,
}

impl<T> CrossLaneMesh<T> {
    /// Build `num_lanes` [`LaneMeshHandle`]s connected by directed
    /// SPSC rings of capacity `ring_cap` for every pair `(src, dst)`
    /// with `src != dst`.
    pub fn new(num_lanes: usize, ring_cap: usize) -> Vec<LaneMeshHandle<T>> {
        let wakers: Vec<Option<Arc<LaneWaker>>> = vec![None; num_lanes];
        Self::new_with_wakers(num_lanes, ring_cap, &wakers)
    }

    /// Build `num_lanes` [`LaneMeshHandle`]s wired to per-lane
    /// [`LaneWaker`] doorbells so `try_send` wakes sleeping destination lanes.
    pub fn new_with_wakers(
        num_lanes: usize,
        ring_cap: usize,
        wakers: &[Option<Arc<LaneWaker>>],
    ) -> Vec<LaneMeshHandle<T>> {
        let cap = ring_cap.max(1);
        let mut producers: Vec<Vec<Option<Producer<T>>>> = (0..num_lanes)
            .map(|_| (0..num_lanes).map(|_| None).collect())
            .collect();
        let mut consumers: Vec<Vec<Option<Consumer<T>>>> = (0..num_lanes)
            .map(|_| (0..num_lanes).map(|_| None).collect())
            .collect();

        for src in 0..num_lanes {
            for dst in 0..num_lanes {
                if src == dst {
                    continue;
                }
                let (p, c) = RingBuffer::new(cap);
                producers[src][dst] = Some(p);
                consumers[dst][src] = Some(c);
            }
        }

        producers
            .into_iter()
            .zip(consumers)
            .enumerate()
            .map(|(lane_id, (prods, cons))| {
                let peer_wakers = (0..num_lanes)
                    .map(|dst| {
                        if dst == lane_id {
                            None
                        } else {
                            wakers.get(dst).and_then(|w| w.as_ref().map(Arc::clone))
                        }
                    })
                    .collect();
                LaneMeshHandle {
                    lane_id,
                    num_lanes,
                    producers: prods,
                    peer_wakers,
                    consumers: cons,
                }
            })
            .collect()
    }
}

/// Configuration for [`LaneRuntime`].
#[derive(Debug, Clone)]
pub struct LaneRuntimeConfig {
    pub num_lanes: usize,
    pub ring_sq: u32,
    pub ring_cq: u32,
    pub pin_cores: bool,
    pub mesh_ring_cap: usize,
}

impl Default for LaneRuntimeConfig {
    fn default() -> Self {
        Self {
            num_lanes: 1,
            ring_sq: 256,
            ring_cq: 512,
            pin_cores: false,
            mesh_ring_cap: 1024,
        }
    }
}

/// Per-lane context passed into each spawned lane closure.
pub struct LaneHandle {
    pub lane_id: usize,
    pub ring: Arc<Ring>,
    pub waker: Arc<LaneWaker>,
    pub stopped: Arc<AtomicBool>,
    /// True if `pin_cores` was requested and `reactor::pin_current_thread`
    /// returned an error on this lane thread.
    pub pin_failed: bool,
}

impl LaneHandle {
    /// Whether shutdown has been requested.
    #[inline]
    pub fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }

    /// Monotonic microsecond timestamp shared across lanes.
    #[inline]
    pub fn now_us(&self) -> u64 {
        reactor::now_us()
    }
}

/// Multi-lane thread-per-core runtime owning spawned lane threads,
/// their wakeup doorbells, and their shared shutdown flag.
pub struct LaneRuntime {
    stopped: Arc<AtomicBool>,
    wakers: Vec<Arc<LaneWaker>>,
    threads: Vec<JoinHandle<()>>,
}

impl LaneRuntime {
    fn spawn_inner<A, F>(
        cfg: LaneRuntimeConfig,
        wakers: Vec<Arc<LaneWaker>>,
        args: Vec<A>,
        f: F,
    ) -> io::Result<Self>
    where
        A: Send + 'static,
        F: Fn(LaneHandle, A) + Send + Sync + 'static,
    {
        if cfg.num_lanes == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "LaneRuntimeConfig::num_lanes must be >= 1",
            ));
        }
        assert_eq!(args.len(), cfg.num_lanes);
        assert_eq!(wakers.len(), cfg.num_lanes);

        let stopped = Arc::new(AtomicBool::new(false));
        let f = Arc::new(f);
        let (init_tx, init_rx) = mpsc::channel::<io::Result<()>>();
        let mut threads: Vec<JoinHandle<()>> = Vec::with_capacity(cfg.num_lanes);

        for (lane_id, (arg, lane_waker)) in args.into_iter().zip(wakers.iter().cloned()).enumerate()
        {
            let lane_stopped = Arc::clone(&stopped);
            let lane_f = Arc::clone(&f);
            let lane_init = init_tx.clone();
            let ring_sq = cfg.ring_sq;
            let ring_cq = cfg.ring_cq;
            let pin_cores = cfg.pin_cores;

            let handle = match std::thread::Builder::new()
                .name(format!("lane-{lane_id}"))
                .spawn(move || {
                    let pin_failed = if pin_cores {
                        !reactor::pin_current_thread(lane_id)
                    } else {
                        false
                    };
                    let ring = match Ring::new(ring_sq, ring_cq) {
                        Ok(r) => Arc::new(r),
                        Err(e) => {
                            let _ = lane_init.send(Err(e));
                            return;
                        }
                    };
                    let _ = lane_init.send(Ok(()));
                    drop(lane_init);
                    lane_f(
                        LaneHandle {
                            lane_id,
                            ring,
                            waker: lane_waker,
                            stopped: lane_stopped,
                            pin_failed,
                        },
                        arg,
                    );
                }) {
                Ok(h) => h,
                Err(e) => {
                    stopped.store(true, Ordering::Release);
                    for w in &wakers {
                        w.wake_unconditional();
                    }
                    for t in threads.drain(..) {
                        let _ = t.join();
                    }
                    return Err(e);
                }
            };
            threads.push(handle);
        }
        drop(init_tx);

        let mut ready = 0usize;
        for _ in 0..cfg.num_lanes {
            match init_rx.recv() {
                Ok(Ok(())) => ready += 1,
                Ok(Err(e)) => {
                    stopped.store(true, Ordering::Release);
                    for w in &wakers {
                        w.wake_unconditional();
                    }
                    for t in threads.drain(..) {
                        let _ = t.join();
                    }
                    return Err(e);
                }
                Err(_) => break,
            }
        }
        if ready != cfg.num_lanes {
            stopped.store(true, Ordering::Release);
            for w in &wakers {
                w.wake_unconditional();
            }
            for t in threads.drain(..) {
                let _ = t.join();
            }
            return Err(io::Error::other(
                "lane thread exited before initialization completed",
            ));
        }

        Ok(Self {
            stopped,
            wakers,
            threads,
        })
    }

    fn alloc_wakers(num_lanes: usize) -> io::Result<Vec<Arc<LaneWaker>>> {
        (0..num_lanes)
            .map(|_| LaneWaker::new().map(Arc::new))
            .collect()
    }

    /// Spawn `cfg.num_lanes` lane threads, each with its own
    /// `io_uring` [`Ring`] and optional core pinning.
    pub fn spawn<F>(cfg: LaneRuntimeConfig, f: F) -> io::Result<Self>
    where
        F: Fn(LaneHandle) + Send + Sync + 'static,
    {
        if cfg.num_lanes == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "LaneRuntimeConfig::num_lanes must be >= 1",
            ));
        }
        let wakers = Self::alloc_wakers(cfg.num_lanes)?;
        let args = vec![(); cfg.num_lanes];
        Self::spawn_inner(cfg, wakers, args, move |lane, ()| f(lane))
    }

    /// Spawn `cfg.num_lanes` lane threads wired with an `N x N`
    /// [`CrossLaneMesh`] of capacity `cfg.mesh_ring_cap`.
    pub fn spawn_with_mesh<T, F>(cfg: LaneRuntimeConfig, f: F) -> io::Result<Self>
    where
        T: Send + 'static,
        F: Fn(LaneHandle, LaneMeshHandle<T>) + Send + Sync + 'static,
    {
        if cfg.num_lanes == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "LaneRuntimeConfig::num_lanes must be >= 1",
            ));
        }
        let wakers = Self::alloc_wakers(cfg.num_lanes)?;
        let opt_wakers: Vec<Option<Arc<LaneWaker>>> =
            wakers.iter().cloned().map(Some).collect();
        let mesh_handles =
            CrossLaneMesh::new_with_wakers(cfg.num_lanes, cfg.mesh_ring_cap, &opt_wakers);
        Self::spawn_inner(cfg, wakers, mesh_handles, f)
    }

    /// Signal all lanes to stop and wake their doorbells.
    pub fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
        for w in &self.wakers {
            w.wake_unconditional();
        }
    }

    /// Shared shutdown flag.
    pub fn stopped(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.stopped)
    }

    /// Number of spawned lanes.
    pub fn num_lanes(&self) -> usize {
        self.threads.len()
    }

    /// Per-lane wakeup doorbells.
    pub fn wakers(&self) -> &[Arc<LaneWaker>] {
        &self.wakers
    }

    /// Signal shutdown, wake all doorbells, and join all lane threads.
    pub fn shutdown(mut self) {
        self.stop();
        for handle in self.threads.drain(..) {
            let _ = handle.join();
        }
    }
}

impl Drop for LaneRuntime {
    fn drop(&mut self) {
        self.stop();
        for handle in self.threads.drain(..) {
            let _ = handle.join();
        }
    }
}
