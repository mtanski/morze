//! GPU memory registration pool supporting `dmabuf` (default),
//! opt-in `nvidia-peermem` fallback (`with_peermem_fallback(true)`), and
//! explicit host-staging mode.
//!
//! Cached registrations are keyed by `(dev_ptr, len, generation)` to prevent
//! stale registrations from aliasing a reused CUDA device address after a
//! free/reallocate cycle. The pool tracks per-entry active reference counts,
//! enforces both entry-count (`cap`) and byte-count (`max_bytes`) limits with
//! LRU eviction of idle entries, and always calls `dereg_mr` before removing a
//! slot so deregistration failures never leak MR handles.

use std::collections::HashMap;
use std::fs::File;
use std::os::unix::io::FromRawFd;
use std::sync::atomic::{AtomicU64, Ordering};

use morze_rdma::{MrHandle, RdmaBackend, MR_ACCESS_REMOTE_WRITE};

use crate::cuda::CudaDriver;
use crate::GpuRdmaError;

static GPU_MR_POOL_LEAKS: AtomicU64 = AtomicU64::new(0);

/// Total number of [`GpuMrPool`] instances dropped with cached MR entries
/// still registered (without calling [`GpuMrPool::deregister_all`]).
pub fn gpu_mr_pool_leak_count() -> u64 {
    GPU_MR_POOL_LEAKS.load(Ordering::Relaxed)
}

/// Default maximum number of cached GPU MR registrations before evicting the
/// least-recently-used idle entry.
pub const DEFAULT_POOL_CAP: usize = 256;

/// Default maximum total bytes of cached GPU MR registrations (1 GiB).
pub const DEFAULT_POOL_MAX_BYTES: u64 = 1024 * 1024 * 1024;

/// Cache key uniquely identifying a GPU allocation range and lifetime epoch:
/// `(dev_ptr, len, generation)`.
pub type GpuMrKey = (u64, usize, u64);

/// Failure vs host-staging fallback policy for GPU memory registration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GpuRdmaMode {
    /// Fail immediately if neither `dmabuf` nor `nvidia-peermem` succeeds.
    /// Never silently copies through host RAM.
    Strict,
    /// Permit explicit staging through host RAM when true GPUDirect RDMA is
    /// unavailable (e.g., SoftRoCE, CI, or dev workstations).
    AllowHostStaging,
}

/// Mechanism used to register or stage a GPU memory slice.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GpuRegistrationKind {
    /// Linux `dmabuf` fd exported via `cuMemGetHandleForAddressRange`.
    Dmabuf,
    /// Direct `ibv_reg_mr` on GPU device pointer via `nvidia-peermem`.
    Peermem,
    /// Explicit host RAM bounce staging under `GpuRdmaMode::AllowHostStaging`.
    HostStaged,
}

/// Registered or host-staged GPU memory slice descriptor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GpuMrSlice {
    pub dev_ptr: u64,
    pub len: usize,
    pub rkey: u32,
    pub kind: GpuRegistrationKind,
}

struct GpuMrSlot {
    handle: Option<MrHandle>,
    rkey: u32,
    kind: GpuRegistrationKind,
    active_refs: usize,
    last_used: u64,
}

/// Bounded cache of direct GPU memory region registrations keyed by
/// `(dev_ptr, len, generation)` with `max_bytes` byte cap, active refcounting,
/// and LRU eviction of idle entries.
pub struct GpuMrPool {
    mode: GpuRdmaMode,
    allow_peermem: bool,
    cap: usize,
    max_bytes: u64,
    current_bytes: u64,
    tick: u64,
    entries: HashMap<GpuMrKey, GpuMrSlot>,
}

impl GpuMrPool {
    /// Create a new GPU MR pool with the given fallback mode,
    /// [`DEFAULT_POOL_CAP`], and [`DEFAULT_POOL_MAX_BYTES`].
    pub fn new(mode: GpuRdmaMode) -> Self {
        Self::with_limits(mode, DEFAULT_POOL_CAP, DEFAULT_POOL_MAX_BYTES)
    }

    /// Create a new GPU MR pool with the given fallback mode and maximum entry
    /// count (using [`DEFAULT_POOL_MAX_BYTES`]).
    pub fn with_capacity(mode: GpuRdmaMode, cap: usize) -> Self {
        Self::with_limits(mode, cap, DEFAULT_POOL_MAX_BYTES)
    }

    /// Create a new GPU MR pool with the given fallback mode and byte cap
    /// (using [`DEFAULT_POOL_CAP`]).
    pub fn with_max_bytes(mode: GpuRdmaMode, max_bytes: u64) -> Self {
        Self::with_limits(mode, DEFAULT_POOL_CAP, max_bytes)
    }

    /// Create a new GPU MR pool with explicit entry-count and byte caps.
    ///
    /// Uses `dmabuf` only by default; call [`Self::with_peermem_fallback`] to
    /// opt into legacy `nvidia-peermem` registration.
    pub fn with_limits(mode: GpuRdmaMode, cap: usize, max_bytes: u64) -> Self {
        Self {
            mode,
            allow_peermem: false,
            cap,
            max_bytes,
            current_bytes: 0,
            tick: 0,
            entries: HashMap::with_capacity(cap.min(DEFAULT_POOL_CAP)),
        }
    }

    /// Opt in or out of legacy `nvidia-peermem` (`ibv_reg_mr`) fallback when
    /// `dmabuf` is unavailable. Defaults to `false`.
    pub fn with_peermem_fallback(mut self, allow: bool) -> Self {
        self.allow_peermem = allow;
        self
    }

    /// Return whether legacy `nvidia-peermem` fallback is enabled.
    pub fn allow_peermem(&self) -> bool {
        self.allow_peermem
    }

    /// Return the configured [`GpuRdmaMode`].
    pub fn mode(&self) -> GpuRdmaMode {
        self.mode
    }

    /// Return the maximum number of cached registrations.
    pub fn capacity(&self) -> usize {
        self.cap
    }

    /// Return the maximum total bytes of cached registrations.
    pub fn max_bytes(&self) -> u64 {
        self.max_bytes
    }

    /// Return the total bytes currently held by cached registrations.
    pub fn current_bytes(&self) -> u64 {
        self.current_bytes
    }

    /// Number of cached registrations currently held by the pool.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Return whether the pool has no cached registrations.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Return `true` if `(dev_ptr, len, generation)` is currently cached.
    pub fn contains_key(&self, dev_ptr: u64, len: usize, generation: u64) -> bool {
        self.entries.contains_key(&(dev_ptr, len, generation))
    }

    /// Return the active in-flight reference count for `(dev_ptr, len, generation)`.
    pub fn active_refs(&self, dev_ptr: u64, len: usize, generation: u64) -> Option<usize> {
        self.entries
            .get(&(dev_ptr, len, generation))
            .map(|s| s.active_refs)
    }

    fn next_tick(&mut self) -> u64 {
        self.tick = self.tick.wrapping_add(1);
        self.tick
    }

    /// Pin a cached entry for an in-flight RPC, preventing eviction until
    /// [`Self::release`] is called.
    pub fn acquire(&mut self, dev_ptr: u64, len: usize, generation: u64) -> Option<GpuMrSlice> {
        let tick = self.next_tick();
        let slot = self.entries.get_mut(&(dev_ptr, len, generation))?;
        slot.active_refs = slot
            .active_refs
            .checked_add(1)
            .expect("GpuMrPool active_refs overflow");
        slot.last_used = tick;
        Some(GpuMrSlice {
            dev_ptr,
            len,
            rkey: slot.rkey,
            kind: slot.kind,
        })
    }

    /// Release one active in-flight reference on `(dev_ptr, len, generation)`.
    pub fn release(
        &mut self,
        dev_ptr: u64,
        len: usize,
        generation: u64,
    ) -> Result<(), GpuRdmaError> {
        let key = (dev_ptr, len, generation);
        let Some(slot) = self.entries.get_mut(&key) else {
            return Err(GpuRdmaError::InvalidArgument(format!(
                "cannot release missing MR key ({dev_ptr:#x}, {len}, {generation})"
            )));
        };
        if slot.active_refs == 0 {
            return Err(GpuRdmaError::InvalidArgument(format!(
                "cannot release MR key ({dev_ptr:#x}, {len}, {generation}) with zero active refs"
            )));
        }
        slot.active_refs -= 1;
        Ok(())
    }

    fn select_lru_idle_victim(&self) -> Option<GpuMrKey> {
        self.entries
            .iter()
            .filter(|(_, slot)| slot.active_refs == 0)
            .min_by_key(|(key, slot)| (slot.last_used, **key))
            .map(|(key, _)| *key)
    }

    fn evict_for_insert<B: RdmaBackend>(
        &mut self,
        backend: &mut B,
        incoming_len: u64,
    ) -> Result<(), GpuRdmaError> {
        if self.cap == 0 || incoming_len > self.max_bytes {
            return Err(GpuRdmaError::PoolCapacityExceeded {
                requested: incoming_len,
                current_bytes: self.current_bytes,
                max_bytes: self.max_bytes,
            });
        }
        while self.entries.len() >= self.cap
            || self
                .current_bytes
                .checked_add(incoming_len)
                .map_or(true, |sum| sum > self.max_bytes)
        {
            let Some(victim) = self.select_lru_idle_victim() else {
                return Err(GpuRdmaError::PoolCapacityExceeded {
                    requested: incoming_len,
                    current_bytes: self.current_bytes,
                    max_bytes: self.max_bytes,
                });
            };
            // Propagate any dereg_mr failure without dropping the victim handle.
            let _ = self.evict_key(backend, victim.0, victim.1, victim.2)?;
        }
        Ok(())
    }

    /// Deregister and remove the cached entry for `(dev_ptr, len, generation)`,
    /// if present.
    ///
    /// Calls `backend.dereg_mr` **before** removing the slot from the pool so
    /// that if deregistration fails (for example `RdmaError::MrBusy`), the MR
    /// handle remains tracked and is never leaked.
    ///
    /// Returns `Ok(true)` if an entry was removed, `Ok(false)` if absent, or
    /// `Err(GpuRdmaError::MrInUse { .. })` if active references remain.
    pub fn evict_key<B: RdmaBackend>(
        &mut self,
        backend: &mut B,
        dev_ptr: u64,
        len: usize,
        generation: u64,
    ) -> Result<bool, GpuRdmaError> {
        let key = (dev_ptr, len, generation);
        let handle = match self.entries.get(&key) {
            None => return Ok(false),
            Some(slot) if slot.active_refs > 0 => {
                return Err(GpuRdmaError::MrInUse {
                    dev_ptr,
                    len,
                    generation,
                    active_refs: slot.active_refs,
                });
            }
            Some(slot) => slot.handle,
        };
        if let Some(h) = handle {
            backend.dereg_mr(h)?;
        }
        self.entries.remove(&key);
        self.current_bytes = self.current_bytes.saturating_sub(len as u64);
        Ok(true)
    }

    /// Deregister and remove all cached entries matching `dev_ptr` (across all
    /// lengths and generations).
    ///
    /// Fails atomically with [`GpuRdmaError::MrInUse`] before deregistering any
    /// entry if any matching registration holds active references. On a
    /// `dereg_mr` error, the failing entry and all remaining entries stay
    /// tracked in the pool.
    ///
    /// Returns the number of entries removed.
    pub fn evict<B: RdmaBackend>(
        &mut self,
        backend: &mut B,
        dev_ptr: u64,
    ) -> Result<usize, GpuRdmaError> {
        let mut keys: Vec<GpuMrKey> = self
            .entries
            .keys()
            .copied()
            .filter(|k| k.0 == dev_ptr)
            .collect();
        if keys.is_empty() {
            return Ok(0);
        }
        keys.sort_unstable();
        for &key in &keys {
            if let Some(slot) = self.entries.get(&key) {
                if slot.active_refs > 0 {
                    return Err(GpuRdmaError::MrInUse {
                        dev_ptr: key.0,
                        len: key.1,
                        generation: key.2,
                        active_refs: slot.active_refs,
                    });
                }
            }
        }
        let mut removed = 0usize;
        for key in keys {
            if self.evict_key(backend, key.0, key.1, key.2)? {
                removed += 1;
            }
        }
        Ok(removed)
    }

    /// Register `[dev_ptr, dev_ptr + len)` at generation `0` (convenience
    /// wrapper around [`Self::register_gen`]).
    ///
    /// # Safety
    /// Same contract as [`Self::register_gen`].
    pub unsafe fn register<B: RdmaBackend>(
        &mut self,
        backend: &mut B,
        cuda: Option<&CudaDriver>,
        dev_ptr: u64,
        len: usize,
    ) -> Result<GpuMrSlice, GpuRdmaError> {
        self.register_gen(backend, cuda, dev_ptr, len, 0)
    }

    /// Register `[dev_ptr, dev_ptr + len)` for lifetime `generation` (or return
    /// a cached entry matching `(dev_ptr, len, generation)`).
    ///
    /// Order:
    /// 1. Primary: `dmabuf` via `cuMemGetHandleForAddressRange` -> `backend.reg_dmabuf_mr`.
    /// 2. Fallback: `nvidia-peermem` via `backend.reg_mr`.
    /// 3. If both fail:
    ///    - `GpuRdmaMode::Strict` returns `Err(GpuRdmaError::UnsupportedDirectRdma(_))`.
    ///    - `GpuRdmaMode::AllowHostStaging` returns `GpuMrSlice` with
    ///      `kind: GpuRegistrationKind::HostStaged` (never cached).
    ///
    /// # Safety
    /// `dev_ptr` must reference at least `len` valid, mapped bytes that remain
    /// alive for as long as the entry is cached in the pool (or until `evict` /
    /// `evict_key` / `deregister_all` is called).
    pub unsafe fn register_gen<B: RdmaBackend>(
        &mut self,
        backend: &mut B,
        cuda: Option<&CudaDriver>,
        dev_ptr: u64,
        len: usize,
        generation: u64,
    ) -> Result<GpuMrSlice, GpuRdmaError> {
        if dev_ptr == 0 || len == 0 {
            return Err(GpuRdmaError::InvalidArgument(
                "dev_ptr must be non-null and len > 0".into(),
            ));
        }
        dev_ptr.checked_add(len as u64).ok_or_else(|| {
            GpuRdmaError::InvalidArgument("device pointer range overflows u64".into())
        })?;
        if let Some(c) = cuda {
            c.ensure_device_pointer(dev_ptr)?;
        }

        let key = (dev_ptr, len, generation);
        if self.entries.contains_key(&key) {
            let tick = self.next_tick();
            let cached = self.entries.get_mut(&key).unwrap();
            cached.last_used = tick;
            return Ok(GpuMrSlice {
                dev_ptr,
                len,
                rkey: cached.rkey,
                kind: cached.kind,
            });
        }

        // Enforce cap and max_bytes (evicting LRU idle entries) before registering
        // so we never leak or immediately tear down a freshly registered MR.
        let len_u64 = len as u64;
        self.evict_for_insert(backend, len_u64)?;

        let dmabuf_err = if let Some(driver) = cuda {
            match driver.export_dmabuf_fd(dev_ptr, len) {
                Ok(fd) => {
                    // Close the exported dmabuf fd after registration completes so
                    // we do not leak descriptors on either success or failure.
                    let _fd_guard = unsafe { File::from_raw_fd(fd) };
                    match backend.reg_dmabuf_mr(fd, 0, len, dev_ptr, MR_ACCESS_REMOTE_WRITE) {
                        Ok(mr) => {
                            let rkey = mr.info.rkey;
                            let tick = self.next_tick();
                            self.entries.insert(
                                key,
                                GpuMrSlot {
                                    handle: Some(mr),
                                    rkey,
                                    kind: GpuRegistrationKind::Dmabuf,
                                    active_refs: 0,
                                    last_used: tick,
                                },
                            );
                            self.current_bytes = self.current_bytes.saturating_add(len_u64);
                            return Ok(GpuMrSlice {
                                dev_ptr,
                                len,
                                rkey,
                                kind: GpuRegistrationKind::Dmabuf,
                            });
                        }
                        Err(e) => e.to_string(),
                    }
                }
                Err(e) => e.to_string(),
            }
        } else {
            "CUDA driver unavailable".into()
        };

        // Optional fallback: nvidia-peermem via direct `ibv_reg_mr` on device pointer.
        if !self.allow_peermem {
            return match self.mode {
                GpuRdmaMode::Strict => Err(GpuRdmaError::UnsupportedDirectRdma(format!(
                    "dmabuf failed ({dmabuf_err}); nvidia-peermem fallback disabled (enable allow_peermem to opt in)"
                ))),
                // Never cache HostStaged entries (rkey == 0).
                GpuRdmaMode::AllowHostStaging => Ok(GpuMrSlice {
                    dev_ptr,
                    len,
                    rkey: 0,
                    kind: GpuRegistrationKind::HostStaged,
                }),
            };
        }
        let peermem_res =
            unsafe { backend.reg_mr(dev_ptr as *mut u8, len, MR_ACCESS_REMOTE_WRITE) };
        match peermem_res {
            Ok(mr) => {
                let rkey = mr.info.rkey;
                let tick = self.next_tick();
                self.entries.insert(
                    key,
                    GpuMrSlot {
                        handle: Some(mr),
                        rkey,
                        kind: GpuRegistrationKind::Peermem,
                        active_refs: 0,
                        last_used: tick,
                    },
                );
                self.current_bytes = self.current_bytes.saturating_add(len_u64);
                Ok(GpuMrSlice {
                    dev_ptr,
                    len,
                    rkey,
                    kind: GpuRegistrationKind::Peermem,
                })
            }
            Err(peermem_err) => match self.mode {
                GpuRdmaMode::Strict => Err(GpuRdmaError::UnsupportedDirectRdma(format!(
                    "dmabuf failed ({dmabuf_err}); peermem failed ({peermem_err})"
                ))),
                // Never cache HostStaged entries (rkey == 0).
                GpuRdmaMode::AllowHostStaging => Ok(GpuMrSlice {
                    dev_ptr,
                    len,
                    rkey: 0,
                    kind: GpuRegistrationKind::HostStaged,
                }),
            },
        }
    }

    /// Register `[dev_ptr, dev_ptr + len)` for a single operation at generation
    /// `0`, invoke `f`, and evict/deregister any direct MR before returning
    /// (including on error).
    ///
    /// # Safety
    /// Same contract as [`Self::with_transient_gen`].
    pub unsafe fn with_transient<B, R, F>(
        &mut self,
        backend: &mut B,
        cuda: Option<&CudaDriver>,
        dev_ptr: u64,
        len: usize,
        f: F,
    ) -> Result<R, GpuRdmaError>
    where
        B: RdmaBackend,
        F: FnOnce(GpuMrSlice) -> Result<R, GpuRdmaError>,
    {
        self.with_transient_gen(backend, cuda, dev_ptr, len, 0, f)
    }

    /// Register `[dev_ptr, dev_ptr + len)` at `generation` for a single
    /// operation, pin it during `f`, and evict/deregister any direct MR before
    /// returning (including on error).
    ///
    /// # Safety
    /// `dev_ptr` must reference at least `len` valid, mapped bytes for the
    /// duration of `f`.
    pub unsafe fn with_transient_gen<B, R, F>(
        &mut self,
        backend: &mut B,
        cuda: Option<&CudaDriver>,
        dev_ptr: u64,
        len: usize,
        generation: u64,
        f: F,
    ) -> Result<R, GpuRdmaError>
    where
        B: RdmaBackend,
        F: FnOnce(GpuMrSlice) -> Result<R, GpuRdmaError>,
    {
        let was_cached = self.entries.contains_key(&(dev_ptr, len, generation));
        let slice = self.register_gen(backend, cuda, dev_ptr, len, generation)?;
        let is_direct = slice.kind != GpuRegistrationKind::HostStaged;
        if is_direct {
            self.acquire(dev_ptr, len, generation).ok_or_else(|| {
                GpuRdmaError::InvalidArgument("newly registered MR missing from pool".into())
            })?;
        }
        let call_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| f(slice)));
        let mut cleanup_err: Option<GpuRdmaError> = None;
        if is_direct {
            if let Err(e) = self.release(dev_ptr, len, generation) {
                cleanup_err = Some(e);
            }
            if !was_cached && cleanup_err.is_none() {
                if let Err(e) = self.evict_key(backend, dev_ptr, len, generation) {
                    cleanup_err = Some(e);
                }
            }
        }
        match call_res {
            Ok(res) => match cleanup_err {
                // Propagate cleanup errors even if `f` returned `Err` so callers
                // never free a device buffer whose MR is still registered.
                Some(e) => Err(e),
                None => res,
            },
            Err(payload) => std::panic::resume_unwind(payload),
        }
    }

    /// Deregister all cached RDMA memory regions from `backend`.
    ///
    /// Entries whose `dereg_mr` call fails remain tracked in the pool so no MR
    /// handle is leaked; retrying `deregister_all` will attempt them again.
    pub fn deregister_all<B: RdmaBackend>(&mut self, backend: &mut B) -> Result<(), GpuRdmaError> {
        let mut keys: Vec<GpuMrKey> = self.entries.keys().copied().collect();
        keys.sort_unstable();
        let mut first_err: Option<GpuRdmaError> = None;
        for key in keys {
            if let Err(e) = self.evict_key(backend, key.0, key.1, key.2) {
                if first_err.is_none() {
                    first_err = Some(e);
                }
            }
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }
    /// Abandon all remaining cached MR entries without calling `dereg_mr`,
    /// incrementing the global leak counter so [`Drop`] does not panic when a
    /// destructor encounters a transient `dereg_mr` failure (e.g. `MrBusy`).
    pub(crate) fn abandon_remaining(&mut self) -> usize {
        let count = self.entries.len();
        if count > 0 {
            GPU_MR_POOL_LEAKS.fetch_add(count as u64, Ordering::Relaxed);
            self.entries.clear();
            self.current_bytes = 0;
        }
        count
    }
}

impl Drop for GpuMrPool {
    fn drop(&mut self) {
        if !self.entries.is_empty() {
            GPU_MR_POOL_LEAKS.fetch_add(1, Ordering::Relaxed);
            // Fail loudly in both debug and release builds unless already
            // unwinding so cached GPU MRs are never silently dropped/leaked.
            if !std::thread::panicking() {
                assert!(
                    self.entries.is_empty(),
                    "GpuMrPool dropped with {} registered MR(s) still cached ({} bytes); call deregister_all() before drop",
                    self.entries.len(),
                    self.current_bytes
                );
            }
        }
    }
}
