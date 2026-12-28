//! Isolated host lease renewal manager with separate `host_lease_epoch` and
//! `fencing_epoch`, sticky atomic `lease_lost` latch, and clean release on `Drop`.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::CoordError;

/// Grant returned by a [`LeaseTransport`] on acquire or renew.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeaseGrant {
    pub owner: u64,
    /// Epoch tracking host-level lease ownership.
    pub host_lease_epoch: u64,
    /// Independent epoch used to fence data/metadata mutations.
    pub fencing_epoch: u64,
    pub lease_until_ms: u64,
}

/// Transport abstraction allowing deterministic unit testing without a live `cnode`.
pub trait LeaseTransport: Send + 'static {
    fn acquire(&mut self, key: &str, owner: u64, ttl_ms: u64) -> Result<LeaseGrant, String>;

    fn renew(
        &mut self,
        key: &str,
        owner: u64,
        host_lease_epoch: u64,
        ttl_ms: u64,
    ) -> Result<LeaseGrant, String>;

    fn release(
        &mut self,
        key: &str,
        owner: u64,
        host_lease_epoch: u64,
    ) -> Result<(), String>;
}

/// Configuration for [`HostLeaseManager`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostLeaseConfig {
    pub key: String,
    pub owner: u64,
    pub ttl: Duration,
    pub renew_interval: Duration,
}

impl HostLeaseConfig {
    pub fn new(key: impl Into<String>, owner: u64, ttl: Duration, renew_interval: Duration) -> Self {
        Self {
            key: key.into(),
            owner,
            ttl,
            renew_interval,
        }
    }
}

struct SharedState {
    host_lease_epoch: AtomicU64,
    fencing_epoch: AtomicU64,
    lease_lost: Arc<AtomicBool>,
    released: AtomicBool,
    start_instant: Instant,
    lease_until_ns: AtomicU64,
    last_error: Mutex<Option<String>>,
    stop_lock: Mutex<bool>,
    stop_cv: Condvar,
}

impl SharedState {
    #[inline]
    fn deadline_expired(&self) -> bool {
        let now_ns = self
            .start_instant
            .elapsed()
            .as_nanos()
            .min(u64::MAX as u128) as u64;
        now_ns >= self.lease_until_ns.load(Ordering::Acquire)
    }

    #[inline]
    fn extend_deadline(&self, renew_started: Instant, ttl: Duration) {
        let new_deadline = renew_started
            .saturating_duration_since(self.start_instant)
            .saturating_add(ttl)
            .as_nanos()
            .min(u64::MAX as u128) as u64;
        self.lease_until_ns.fetch_max(new_deadline, Ordering::AcqRel);
    }

    fn mark_lost(&self, reason: String) {
        if let Ok(mut err) = self.last_error.lock() {
            if err.is_none() {
                *err = Some(reason);
            }
        }
        self.lease_lost.store(true, Ordering::Release);
    }
}

/// Manages a single host lease on an isolated background renewal thread.
///
/// Any renewal failure, unexpected epoch change, or explicit release latches
/// `lease_lost` permanently to `true`. Dropping the manager signals the renewal
/// thread to stop immediately, releases the lease via the transport, and joins
/// the thread.
pub struct HostLeaseManager {
    key: String,
    shared: Arc<SharedState>,
    worker: Option<JoinHandle<()>>,
}

impl HostLeaseManager {
    /// Acquire the initial lease and spawn the isolated renewal thread.
    pub fn start<T: LeaseTransport>(
        config: HostLeaseConfig,
        mut transport: T,
    ) -> Result<Self, CoordError> {
        let ttl_ms = duration_to_ms(config.ttl);
        if ttl_ms == 0 {
            return Err(CoordError::LeaseTransport("lease ttl must be > 0".into()));
        }
        if config.renew_interval.is_zero() {
            return Err(CoordError::LeaseTransport(
                "lease renew_interval must be > 0".into(),
            ));
        }
        if config.renew_interval >= config.ttl {
            return Err(CoordError::LeaseTransport(
                "lease renew_interval must be < ttl".into(),
            ));
        }

        let start_instant = Instant::now();
        let grant = transport
            .acquire(&config.key, config.owner, ttl_ms)
            .map_err(CoordError::LeaseTransport)?;
        let initial_deadline_ns = config.ttl.as_nanos().min(u64::MAX as u128) as u64;

        let shared = Arc::new(SharedState {
            host_lease_epoch: AtomicU64::new(grant.host_lease_epoch),
            fencing_epoch: AtomicU64::new(grant.fencing_epoch),
            lease_lost: Arc::new(AtomicBool::new(false)),
            released: AtomicBool::new(false),
            start_instant,
            lease_until_ns: AtomicU64::new(initial_deadline_ns),
            last_error: Mutex::new(None),
            stop_lock: Mutex::new(false),
            stop_cv: Condvar::new(),
        });

        let worker_shared = Arc::clone(&shared);
        let key = config.key.clone();
        let owner = config.owner;
        let ttl = config.ttl;
        let renew_interval = config.renew_interval;
        let initial_host_epoch = grant.host_lease_epoch;
        let initial_fencing_epoch = grant.fencing_epoch;

        let worker = thread::Builder::new()
            .name(format!("host-lease-{owner}"))
            .spawn(move || {
                renewal_loop(
                    transport,
                    key,
                    owner,
                    ttl,
                    ttl_ms,
                    renew_interval,
                    initial_host_epoch,
                    initial_fencing_epoch,
                    worker_shared,
                );
            })
            .map_err(|e| CoordError::LeaseTransport(format!("spawn renewal thread: {e}")))?;

        Ok(Self {
            key: config.key,
            shared,
            worker: Some(worker),
        })
    }

    #[inline]
    pub fn key(&self) -> &str {
        &self.key
    }

    #[inline]
    pub fn host_lease_epoch(&self) -> u64 {
        self.shared.host_lease_epoch.load(Ordering::Acquire)
    }

    #[inline]
    pub fn fencing_epoch(&self) -> u64 {
        self.shared.fencing_epoch.load(Ordering::Acquire)
    }

    #[inline]
    pub fn is_lease_lost(&self) -> bool {
        if self.shared.lease_lost.load(Ordering::Acquire) {
            return true;
        }
        if self.shared.deadline_expired() {
            self.shared
                .mark_lost("local monotonic lease ttl expired".into());
            return true;
        }
        false
    }

    /// Cloneable handle to the sticky `lease_lost` latch for fast hot-path checks.
    pub fn lease_lost_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.shared.lease_lost)
    }

    /// First error that caused `lease_lost` to latch, if any.
    pub fn last_error(&self) -> Option<String> {
        self.shared.last_error.lock().ok().and_then(|g| g.clone())
    }

    /// Verify the lease is still held and return `(host_lease_epoch, fencing_epoch)`.
    pub fn check_valid(&self) -> Result<(u64, u64), CoordError> {
        if self.is_lease_lost() {
            return Err(CoordError::HostLeaseLost {
                key: self.key.clone(),
                reason: self.last_error().unwrap_or_else(|| "lease lost".into()),
            });
        }
        Ok((self.host_lease_epoch(), self.fencing_epoch()))
    }

    /// Stop renewal, release the lease, and join the background thread.
    /// Safe to call multiple times (subsequent calls are no-ops).
    pub fn release(&mut self) {
        {
            let mut stop = self
                .shared
                .stop_lock
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            *stop = true;
            self.shared.stop_cv.notify_all();
        }
        if let Some(handle) = self.worker.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for HostLeaseManager {
    fn drop(&mut self) {
        self.release();
    }
}

#[allow(clippy::too_many_arguments)]
fn renewal_loop<T: LeaseTransport>(
    mut transport: T,
    key: String,
    owner: u64,
    ttl: Duration,
    ttl_ms: u64,
    renew_interval: Duration,
    host_lease_epoch: u64,
    fencing_epoch: u64,
    shared: Arc<SharedState>,
) {
    loop {
        let should_stop = {
            let mut guard = shared.stop_lock.lock().unwrap_or_else(|p| p.into_inner());
            if *guard {
                true
            } else if shared.lease_lost.load(Ordering::Acquire) {
                while !*guard {
                    guard = shared.stop_cv.wait(guard).unwrap_or_else(|p| p.into_inner());
                }
                true
            } else {
                let (guard, _) = shared
                    .stop_cv
                    .wait_timeout(guard, renew_interval)
                    .unwrap_or_else(|p| p.into_inner());
                *guard
            }
        };

        if should_stop {
            break;
        }

        if shared.lease_lost.load(Ordering::Acquire) {
            continue;
        }

        let renew_started = Instant::now();
        match transport.renew(&key, owner, host_lease_epoch, ttl_ms) {
            Ok(grant) => {
                if grant.host_lease_epoch != host_lease_epoch
                    || grant.fencing_epoch != fencing_epoch
                {
                    shared.mark_lost(format!(
                        "lease epoch changed during renew: host {host_lease_epoch}->{} fencing {fencing_epoch}->{}",
                        grant.host_lease_epoch, grant.fencing_epoch
                    ));
                } else if shared.deadline_expired() {
                    shared.mark_lost("local monotonic lease ttl expired during renew".into());
                } else {
                    shared.extend_deadline(renew_started, ttl);
                }
            }
            Err(err) => {
                shared.mark_lost(err);
            }
        }
    }

    if !shared.released.swap(true, Ordering::AcqRel) {
        if let Err(err) = transport.release(&key, owner, host_lease_epoch) {
            shared.mark_lost(format!("release failed: {err}"));
        } else {
            shared.lease_lost.store(true, Ordering::Release);
        }
    }
}

fn duration_to_ms(d: Duration) -> u64 {
    d.as_millis().min(u128::from(u64::MAX)) as u64
}
