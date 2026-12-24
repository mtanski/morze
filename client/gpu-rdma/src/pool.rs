//! GPU memory registration pool supporting `dmabuf` (primary),
//! `nvidia-peermem` (fallback), and explicit host-staging mode.

use std::collections::{HashMap, VecDeque};
use std::fs::File;
use std::os::unix::io::FromRawFd;

use morze_rdma::{MrHandle, RdmaBackend, DEFAULT_MR_ACCESS};

use crate::cuda::CudaDriver;
use crate::GpuRdmaError;

/// Default maximum number of cached GPU MR registrations before evicting the
/// oldest entry.
pub const DEFAULT_POOL_CAP: usize = 256;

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

struct CachedGpuMr {
    handle: Option<MrHandle>,
    rkey: u32,
    kind: GpuRegistrationKind,
}

/// Bounded cache of direct GPU memory region registrations keyed by
/// `(dev_ptr, len)`.
pub struct GpuMrPool {
    mode: GpuRdmaMode,
    cap: usize,
    entries: HashMap<(u64, usize), CachedGpuMr>,
    order: VecDeque<(u64, usize)>,
}

impl GpuMrPool {
    /// Create a new GPU MR pool with the given fallback mode and
    /// [`DEFAULT_POOL_CAP`].
    pub fn new(mode: GpuRdmaMode) -> Self {
        Self::with_capacity(mode, DEFAULT_POOL_CAP)
    }

    /// Create a new GPU MR pool with the given fallback mode and maximum entry
    /// count.
    pub fn with_capacity(mode: GpuRdmaMode, cap: usize) -> Self {
        Self {
            mode,
            cap,
            entries: HashMap::new(),
            order: VecDeque::new(),
        }
    }

    /// Return the configured [`GpuRdmaMode`].
    pub fn mode(&self) -> GpuRdmaMode {
        self.mode
    }

    /// Return the maximum number of cached registrations.
    pub fn capacity(&self) -> usize {
        self.cap
    }

    /// Number of cached registrations currently held by the pool.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Return whether the pool has no cached registrations.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    fn insert_entry<B: RdmaBackend>(
        &mut self,
        backend: &mut B,
        key: (u64, usize),
        entry: CachedGpuMr,
    ) {
        if self.cap == 0 {
            if let Some(handle) = entry.handle {
                let _ = backend.dereg_mr(handle);
            }
            return;
        }
        if !self.entries.contains_key(&key) {
            while self.entries.len() >= self.cap {
                let Some(oldest) = self.order.pop_front() else {
                    break;
                };
                if let Some(evicted) = self.entries.remove(&oldest) {
                    if let Some(handle) = evicted.handle {
                        let _ = backend.dereg_mr(handle);
                    }
                }
            }
            self.order.push_back(key);
        }
        if let Some(prev) = self.entries.insert(key, entry) {
            if let Some(handle) = prev.handle {
                let _ = backend.dereg_mr(handle);
            }
        }
    }

    /// Deregister and remove the cached entry for `(dev_ptr, len)`, if present.
    ///
    /// Returns `Ok(true)` if an entry was removed, or `Ok(false)` if absent.
    pub fn evict<B: RdmaBackend>(
        &mut self,
        backend: &mut B,
        dev_ptr: u64,
        len: usize,
    ) -> Result<bool, GpuRdmaError> {
        let key = (dev_ptr, len);
        let Some(entry) = self.entries.remove(&key) else {
            return Ok(false);
        };
        self.order.retain(|k| *k != key);
        if let Some(handle) = entry.handle {
            backend.dereg_mr(handle)?;
        }
        Ok(true)
    }

    /// Register `[dev_ptr, dev_ptr + len)` (or return a cached entry).
    ///
    /// Order:
    /// 1. Primary: `dmabuf` via `cuMemGetHandleForAddressRange` -> `backend.reg_dmabuf_mr`.
    /// 2. Fallback: `nvidia-peermem` via `backend.reg_mr`.
    /// 3. If both fail:
    ///    - `GpuRdmaMode::Strict` returns `Err(GpuRdmaError::UnsupportedDirectRdma(_))`.
    ///    - `GpuRdmaMode::AllowHostStaging` returns `GpuMrSlice` with
    ///      `kind: GpuRegistrationKind::HostStaged`.
    ///
    /// # Caller keep-alive contract
    /// Direct registrations (`Dmabuf` and `Peermem`) remain cached under
    /// `(dev_ptr, len)` until [`Self::evict`], [`Self::deregister_all`], or
    /// capacity eviction removes them. The caller must keep the backing GPU
    /// allocation alive and mapped for as long as the entry remains cached, and
    /// must call [`Self::evict`] before freeing or reallocating that address so
    /// a reused pointer never hits a stale `rkey` and the NIC never DMAs into
    /// unowned VRAM. For transient raw pointers (such as PyTorch
    /// `tensor.data_ptr()`), use [`Self::with_transient`] or call
    /// [`Self::evict`] immediately after the operation completes (including on
    /// error).
    pub fn register<B: RdmaBackend>(
        &mut self,
        backend: &mut B,
        cuda: Option<&CudaDriver>,
        dev_ptr: u64,
        len: usize,
    ) -> Result<GpuMrSlice, GpuRdmaError> {
        if dev_ptr == 0 || len == 0 {
            return Err(GpuRdmaError::InvalidArgument(
                "dev_ptr must be non-null and len > 0".into(),
            ));
        }

        let key = (dev_ptr, len);
        if let Some(cached) = self.entries.get(&key) {
            return Ok(GpuMrSlice {
                dev_ptr,
                len,
                rkey: cached.rkey,
                kind: cached.kind,
            });
        }

        let dmabuf_err = if let Some(driver) = cuda {
            match driver.export_dmabuf_fd(dev_ptr, len) {
                Ok(fd) => {
                    // Close the exported dmabuf fd after registration completes so
                    // we do not leak descriptors on either success or failure.
                    let _fd_guard = unsafe { File::from_raw_fd(fd) };
                    match backend.reg_dmabuf_mr(fd, 0, len, dev_ptr, DEFAULT_MR_ACCESS) {
                        Ok(mr) => {
                            let slice = GpuMrSlice {
                                dev_ptr,
                                len,
                                rkey: mr.info.rkey,
                                kind: GpuRegistrationKind::Dmabuf,
                            };
                            self.insert_entry(
                                backend,
                                key,
                                CachedGpuMr {
                                    handle: Some(mr),
                                    rkey: mr.info.rkey,
                                    kind: GpuRegistrationKind::Dmabuf,
                                },
                            );
                            return Ok(slice);
                        }
                        Err(e) => e.to_string(),
                    }
                }
                Err(e) => e.to_string(),
            }
        } else {
            "CUDA driver unavailable".into()
        };

        // Fallback: nvidia-peermem via direct `ibv_reg_mr` on device pointer.
        let peermem_res = unsafe { backend.reg_mr(dev_ptr as *mut u8, len, DEFAULT_MR_ACCESS) };
        match peermem_res {
            Ok(mr) => {
                let slice = GpuMrSlice {
                    dev_ptr,
                    len,
                    rkey: mr.info.rkey,
                    kind: GpuRegistrationKind::Peermem,
                };
                self.insert_entry(
                    backend,
                    key,
                    CachedGpuMr {
                        handle: Some(mr),
                        rkey: mr.info.rkey,
                        kind: GpuRegistrationKind::Peermem,
                    },
                );
                Ok(slice)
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

    /// Register `[dev_ptr, dev_ptr + len)` for a single operation, invoke `f`,
    /// and evict/deregister any direct MR before returning (including on error).
    pub fn with_transient<B, R, F>(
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
        let slice = self.register(backend, cuda, dev_ptr, len)?;
        let res = f(slice);
        if slice.kind != GpuRegistrationKind::HostStaged {
            let _ = self.evict(backend, dev_ptr, len);
        }
        res
    }

    /// Deregister all cached RDMA memory regions from `backend`.
    pub fn deregister_all<B: RdmaBackend>(&mut self, backend: &mut B) -> Result<(), GpuRdmaError> {
        let entries = std::mem::take(&mut self.entries);
        self.order.clear();
        let mut first_err: Option<GpuRdmaError> = None;
        for (_, entry) in entries {
            if let Some(handle) = entry.handle {
                if let Err(e) = backend.dereg_mr(handle) {
                    if first_err.is_none() {
                        first_err = Some(GpuRdmaError::Rdma(e));
                    }
                }
            }
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }
}
