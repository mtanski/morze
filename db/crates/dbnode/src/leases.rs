//! Independent background heartbeat lease managers for `dbnode` host leases
//! and `ShardZero` leadership leases.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::backend::{now_ms, DbStorageError, LeaseBackend, LeaseFence};
use crate::paths::{host_lease_key, shard0_lease_key};

/// Shared read-only lease state published by a lease manager.
///
/// Fencing invariant: once `lease_lost` latches `true`, it never reverts to
/// `false` and `is_lease_valid` never reverts to `true` on this instance.
pub struct LeaseStatus {
    pub lease_epoch: AtomicU64,
    pub lease_expires_at_ms: AtomicU64,
    pub is_lease_valid: AtomicBool,
    pub lease_lost: AtomicBool,
}

impl LeaseStatus {
    pub fn new(epoch: u64, expires_at_ms: u64, valid: bool) -> Self {
        Self {
            lease_epoch: AtomicU64::new(epoch),
            lease_expires_at_ms: AtomicU64::new(expires_at_ms),
            is_lease_valid: AtomicBool::new(valid),
            lease_lost: AtomicBool::new(!valid),
        }
    }

    pub fn epoch(&self) -> u64 {
        self.lease_epoch.load(Ordering::Acquire)
    }

    pub fn expires_at_ms(&self) -> u64 {
        self.lease_expires_at_ms.load(Ordering::Acquire)
    }

    pub fn is_valid(&self, now: u64) -> bool {
        if !self.is_lease_valid.load(Ordering::Acquire) || self.lease_lost.load(Ordering::Acquire) {
            return false;
        }
        if now < self.lease_expires_at_ms.load(Ordering::Acquire) {
            true
        } else {
            self.mark_lost();
            false
        }
    }

    pub fn was_lost(&self) -> bool {
        self.lease_lost.load(Ordering::Acquire)
    }

    pub fn mark_lost(&self) {
        self.is_lease_valid.store(false, Ordering::Release);
        self.lease_lost.store(true, Ordering::Release);
    }
}

fn release_if_active(
    backend: &mut dyn LeaseBackend,
    lease_key: &str,
    owner: u64,
    epoch: u64,
    status: &LeaseStatus,
) {
    if !status.was_lost() {
        let _ = backend.release_lease(lease_key, owner, epoch);
        status.mark_lost();
    }
}

#[allow(clippy::too_many_arguments)]
fn spawn_renewal_loop(
    thread_name: String,
    lease_key: String,
    owner: u64,
    initial_epoch: u64,
    ttl_ms: u64,
    mut backend: Box<dyn LeaseBackend>,
    status: Arc<LeaseStatus>,
    stop: Arc<AtomicBool>,
) -> Result<JoinHandle<()>, DbStorageError> {
    let renew_every = Duration::from_millis((ttl_ms / 3).max(10));
    let margin_ms = (ttl_ms / 10).max(5);
    let sleep_step = Duration::from_millis(10).min(renew_every);

    thread::Builder::new()
        .name(thread_name)
        .spawn(move || {
            while !stop.load(Ordering::Acquire) {
                let wake_at = Instant::now() + renew_every;
                while let Some(rem) = wake_at.checked_duration_since(Instant::now()) {
                    if stop.load(Ordering::Acquire) {
                        release_if_active(
                            backend.as_mut(),
                            &lease_key,
                            owner,
                            initial_epoch,
                            &status,
                        );
                        return;
                    }
                    if status.was_lost() {
                        return;
                    }
                    thread::park_timeout(rem.min(sleep_step));
                }
                if stop.load(Ordering::Acquire) {
                    release_if_active(
                        backend.as_mut(),
                        &lease_key,
                        owner,
                        initial_epoch,
                        &status,
                    );
                    return;
                }
                if status.was_lost() {
                    return;
                }
                let t = now_ms();
                let prev_exp = status.expires_at_ms();
                if t.saturating_add(margin_ms) >= prev_exp {
                    status.mark_lost();
                    return;
                }
                match backend.renew_lease(&lease_key, owner, initial_epoch, ttl_ms, t) {
                    Ok(info)
                        if info.lease_epoch == initial_epoch
                            && info.lease_until_ms > t
                            && info.lease_until_ms > now_ms() =>
                    {
                        status
                            .lease_expires_at_ms
                            .store(info.lease_until_ms, Ordering::Release);
                    }
                    Ok(_) | Err(_) => {
                        status.mark_lost();
                        return;
                    }
                }
            }
            release_if_active(
                backend.as_mut(),
                &lease_key,
                owner,
                initial_epoch,
                &status,
            );
        })
        .map_err(|e| DbStorageError::Io(format!("failed to spawn lease heartbeat thread: {e}")))
}

/// Manages the per-node host lease `morzedb/<tenant>/lease/dbnode/<node_id>`
/// on a dedicated background renewal thread that exclusively owns the lease backend.
pub struct HostLeaseManager {
    tenant_id: String,
    node_id: u64,
    lease_key: String,
    status: Arc<LeaseStatus>,
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl HostLeaseManager {
    /// Acquire the host lease synchronously and move `backend` exclusively into
    /// the background heartbeat thread.
    pub fn start(
        tenant_id: impl Into<String>,
        node_id: u64,
        ttl_ms: u64,
        mut backend: impl LeaseBackend,
    ) -> Result<Self, DbStorageError> {
        let tenant_id = tenant_id.into();
        if ttl_ms < 100 {
            return Err(DbStorageError::InvalidArgument(format!(
                "lease ttl_ms={ttl_ms} is too small: must be >= 100"
            )));
        }
        let lease_key = host_lease_key(&tenant_id, node_id);
        let t0 = now_ms();
        let info = backend.acquire_lease(&lease_key, node_id, ttl_ms, t0)?;
        let status = Arc::new(LeaseStatus::new(info.lease_epoch, info.lease_until_ms, true));
        let stop = Arc::new(AtomicBool::new(false));
        let handle = spawn_renewal_loop(
            format!("dbnode-host-lease-{node_id}"),
            lease_key.clone(),
            node_id,
            info.lease_epoch,
            ttl_ms,
            Box::new(backend),
            Arc::clone(&status),
            Arc::clone(&stop),
        )?;
        Ok(Self {
            tenant_id,
            node_id,
            lease_key,
            status,
            stop,
            handle: Some(handle),
        })
    }

    pub fn tenant_id(&self) -> &str {
        &self.tenant_id
    }

    pub fn node_id(&self) -> u64 {
        self.node_id
    }

    pub fn lease_key(&self) -> &str {
        &self.lease_key
    }

    pub fn epoch(&self) -> u64 {
        self.status.epoch()
    }

    pub fn status(&self) -> &Arc<LeaseStatus> {
        &self.status
    }

    pub fn fence(&self) -> LeaseFence {
        LeaseFence {
            lease_key: self.lease_key.clone(),
            expected_owner: self.node_id,
            expected_epoch: self.status.epoch(),
        }
    }

    /// Stop the heartbeat thread and wait for it to release the lease and exit.
    pub fn shutdown(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(handle) = self.handle.take() {
            handle.thread().unpark();
            let _ = handle.join();
        }
        self.status.mark_lost();
    }
}

impl Drop for HostLeaseManager {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// Manages the tenant-scoped `ShardZero` leader lease `morzedb/<tenant>/lease/shard0`
/// independently from the host lease on a dedicated background renewal thread
/// that exclusively owns the lease backend.
pub struct Shard0LeaseManager {
    tenant_id: String,
    node_id: u64,
    lease_key: String,
    status: Arc<LeaseStatus>,
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl Shard0LeaseManager {
    /// Acquire the `ShardZero` leader lease synchronously and move `backend`
    /// exclusively into the background heartbeat thread.
    pub fn start(
        tenant_id: impl Into<String>,
        node_id: u64,
        ttl_ms: u64,
        mut backend: impl LeaseBackend,
    ) -> Result<Self, DbStorageError> {
        let tenant_id = tenant_id.into();
        if ttl_ms < 100 {
            return Err(DbStorageError::InvalidArgument(format!(
                "lease ttl_ms={ttl_ms} is too small: must be >= 100"
            )));
        }
        let lease_key = shard0_lease_key(&tenant_id);
        let t0 = now_ms();
        let info = backend.acquire_lease(&lease_key, node_id, ttl_ms, t0)?;
        let status = Arc::new(LeaseStatus::new(info.lease_epoch, info.lease_until_ms, true));
        let stop = Arc::new(AtomicBool::new(false));
        let handle = spawn_renewal_loop(
            format!("dbnode-shard0-lease-{node_id}"),
            lease_key.clone(),
            node_id,
            info.lease_epoch,
            ttl_ms,
            Box::new(backend),
            Arc::clone(&status),
            Arc::clone(&stop),
        )?;
        Ok(Self {
            tenant_id,
            node_id,
            lease_key,
            status,
            stop,
            handle: Some(handle),
        })
    }

    pub fn tenant_id(&self) -> &str {
        &self.tenant_id
    }

    pub fn node_id(&self) -> u64 {
        self.node_id
    }

    pub fn lease_key(&self) -> &str {
        &self.lease_key
    }

    pub fn epoch(&self) -> u64 {
        self.status.epoch()
    }

    pub fn status(&self) -> &Arc<LeaseStatus> {
        &self.status
    }

    pub fn fence(&self) -> LeaseFence {
        LeaseFence {
            lease_key: self.lease_key.clone(),
            expected_owner: self.node_id,
            expected_epoch: self.status.epoch(),
        }
    }

    /// Stop the heartbeat thread and wait for it to release the lease and exit.
    pub fn shutdown(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(handle) = self.handle.take() {
            handle.thread().unpark();
            let _ = handle.join();
        }
        self.status.mark_lost();
    }
}

impl Drop for Shard0LeaseManager {
    fn drop(&mut self) {
        self.shutdown();
    }
}
