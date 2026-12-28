//! Opt-in GPUDirect RDMA client library for `morze`.
//!
//! Loads `libcuda.so.1` at runtime (no compile-time CUDA Toolkit dependency)
//! and wraps `morze-snode-client` and `morze-fs-client` with GPU MR
//! registration, `dmabuf`/`nvidia-peermem` fallback, and host-staging support.

pub mod affinity;
pub mod cuda;
pub mod pool;

pub use affinity::{normalize_pci_bdf, select_closest_rdma_device, select_closest_rdma_device_in};
pub use cuda::{CudaDriver, CudaError, GpuDeviceBuffer, PinnedHostBuffer};
pub use pool::{GpuMrPool, GpuMrSlice, GpuRdmaMode, GpuRegistrationKind, DEFAULT_POOL_CAP};

use cnode::map::{ChunkId, PoolId, ProtectionSpec};
use morze_fs_client::{AppendOpts, FsClient, FsClientError};
use morze_rdma::RdmaError;
use morze_snode_client::{RdmaClientConfig, RemoteMrSlice, SnodeClient, SnodeClientError};
use thiserror::Error;

/// Configuration for GPUDirect RDMA clients.
#[derive(Debug, Clone)]
pub struct GpuRdmaConfig {
    pub mode: GpuRdmaMode,
    pub rdma_device: Option<String>,
    pub gid_index: Option<u8>,
}

impl Default for GpuRdmaConfig {
    fn default() -> Self {
        Self {
            mode: GpuRdmaMode::Strict,
            rdma_device: None,
            gid_index: None,
        }
    }
}

/// Errors returned by `morze-gpu-rdma` operations.
#[derive(Debug, Error)]
pub enum GpuRdmaError {
    #[error("CUDA error: {0}")]
    Cuda(#[from] CudaError),
    #[error("RDMA error: {0}")]
    Rdma(#[from] RdmaError),
    #[error("snode client error: {0}")]
    Snode(#[from] SnodeClientError),
    #[error("fs client error: {0}")]
    Fs(#[from] FsClientError),
    #[error("direct GPU RDMA is unavailable: {0}")]
    UnsupportedDirectRdma(String),
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
    #[error("buffer too small: need {needed} bytes, got {actual}")]
    BufferTooSmall { needed: usize, actual: usize },
}

/// Return `true` if `libcuda.so.1` can be loaded at runtime without panicking.
pub fn gpu_rdma_available() -> bool {
    CudaDriver::load().is_ok()
}

fn configure_rdma(snode: &mut SnodeClient, cuda: &CudaDriver, cfg: &GpuRdmaConfig) {
    let device = cfg.rdma_device.clone().or_else(|| {
        let dev = cuda.device_get(0).ok()?;
        let bdf = cuda.device_pci_bus_id(dev).ok()?;
        select_closest_rdma_device(&bdf)
    });
    if let Some(device) = device {
        let mut rdma_cfg = RdmaClientConfig::new(device);
        rdma_cfg.gid_index = cfg.gid_index;
        snode.enable_rdma(rdma_cfg);
    }
}

fn to_remote_mr_slice(slice: GpuMrSlice) -> RemoteMrSlice {
    RemoteMrSlice {
        addr: slice.dev_ptr,
        len: slice.len,
        rkey: slice.rkey,
    }
}

fn is_gpu_fallback_eligible(err: &SnodeClientError) -> bool {
    match err {
        SnodeClientError::RdmaFallbackRequired(_)
        | SnodeClientError::QuorumNotReached { .. }
        | SnodeClientError::Submit(_)
        | SnodeClientError::Timeout(_)
        | SnodeClientError::Handshake(_)
        | SnodeClientError::MalformedResponse(_)
        | SnodeClientError::UnexpectedReply(_) => true,
        SnodeClientError::Rpc { code, .. } => !matches!(
            *code,
            morze_snode_client::CODE_NOT_FOUND
                | morze_snode_client::CODE_SEALED
                | morze_snode_client::CODE_OFFSET_MISMATCH
        ),
        SnodeClientError::Cnode(_)
        | SnodeClientError::Bind { .. }
        | SnodeClientError::InvalidAddr { .. }
        | SnodeClientError::Placement(_)
        | SnodeClientError::AllReplicasFailed { .. }
        | SnodeClientError::Ec(_) => false,
    }
}

fn try_register_direct_mr(
    pool: &mut GpuMrPool,
    cuda: &CudaDriver,
    mode: GpuRdmaMode,
    snode: &mut SnodeClient,
    op: &'static str,
    dev_ptr: u64,
    len: usize,
) -> Result<Option<GpuMrSlice>, GpuRdmaError> {
    let Some(backend) = snode.rdma_state_mut().and_then(|s| s.backend_mut()) else {
        return match mode {
            GpuRdmaMode::Strict => Err(GpuRdmaError::UnsupportedDirectRdma(format!(
                "{op}: no active GPUDirect RDMA backend (dmabuf/nvidia-peermem)"
            ))),
            GpuRdmaMode::AllowHostStaging => Ok(None),
        };
    };
    // SAFETY: callers of `GpuSnodeClient`/`GpuFsClient` unsafe GPU methods
    // guarantee `dev_ptr` references at least `len` valid device bytes.
    let slice = unsafe { pool.register(backend, Some(cuda), dev_ptr, len) }?;
    match slice.kind {
        GpuRegistrationKind::Dmabuf | GpuRegistrationKind::Peermem => Ok(Some(slice)),
        GpuRegistrationKind::HostStaged => Ok(None),
    }
}

/// GPU-aware wrapper around [`SnodeClient`].
pub struct GpuSnodeClient {
    inner: SnodeClient,
    cuda: CudaDriver,
    cfg: GpuRdmaConfig,
    pool: GpuMrPool,
    staging: PinnedHostBuffer,
}

impl GpuSnodeClient {
    /// Wrap an existing [`SnodeClient`] with runtime-loaded CUDA support.
    pub fn new(mut inner: SnodeClient, cfg: GpuRdmaConfig) -> Result<Self, GpuRdmaError> {
        let cuda = CudaDriver::load()?;
        cuda.init()?;
        configure_rdma(&mut inner, &cuda, &cfg);
        let mode = cfg.mode;
        Ok(Self {
            inner,
            cuda,
            cfg,
            pool: GpuMrPool::new(mode),
            staging: PinnedHostBuffer::new(),
        })
    }

    /// Return the active [`GpuRdmaConfig`].
    pub fn config(&self) -> &GpuRdmaConfig {
        &self.cfg
    }

    /// Mutable access to the underlying [`SnodeClient`].
    pub fn inner_mut(&mut self) -> &mut SnodeClient {
        &mut self.inner
    }

    /// Shared access to the underlying [`CudaDriver`].
    pub fn cuda(&self) -> &CudaDriver {
        &self.cuda
    }

    /// Mutable access to the [`GpuMrPool`].
    pub fn mr_pool_mut(&mut self) -> &mut GpuMrPool {
        &mut self.pool
    }

    /// Evict and deregister the cached GPU MR for `[dev_ptr, dev_ptr + length)`,
    /// if present. Returns `true` if an entry was removed.
    pub fn evict_ptr(&mut self, dev_ptr: u64, length: usize) -> bool {
        if let Some(backend) = self
            .inner
            .rdma_state_mut()
            .and_then(|s| s.backend_mut())
        {
            self.pool.evict(backend, dev_ptr, length).unwrap_or(false)
        } else {
            false
        }
    }

    /// Read a full replicated chunk into GPU VRAM `[dev_ptr, dev_ptr + len)`.
    ///
    /// # Safety
    /// `dev_ptr` must reference at least `len` writable CUDA device bytes.
    pub unsafe fn get_into_gpu(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
        dev_ptr: u64,
        len: usize,
        cuda_stream: u64,
    ) -> Result<(usize, GpuRegistrationKind), GpuRdmaError> {
        if dev_ptr == 0 || len == 0 {
            return Err(GpuRdmaError::InvalidArgument(
                "dev_ptr must be non-null and len > 0".into(),
            ));
        }
        if let Some(slice) = try_register_direct_mr(
            &mut self.pool,
            &self.cuda,
            self.cfg.mode,
            &mut self.inner,
            "get_into_gpu",
            dev_ptr,
            len,
        )? {
            self.cuda.stream_synchronize(cuda_stream)?;
            match self.inner.get_into_mr(
                pool_id,
                chunk_id,
                to_remote_mr_slice(slice),
                protection,
            ) {
                Ok(got) => return Ok((got, slice.kind)),
                Err(err)
                    if self.cfg.mode == GpuRdmaMode::AllowHostStaging
                        && is_gpu_fallback_eligible(&err) => {}
                Err(err) => return Err(err.into()),
            }
        }
        let data = self.inner.get_protected(pool_id, chunk_id, protection)?;
        if data.len() > len {
            return Err(GpuRdmaError::BufferTooSmall {
                needed: data.len(),
                actual: len,
            });
        }
        self.staging.ensure_len(&self.cuda, data.len())?;
        self.staging.as_mut_slice()[..data.len()].copy_from_slice(&data);
        self.cuda.memcpy_htod_async(
            dev_ptr,
            &self.staging.as_slice()[..data.len()],
            cuda_stream,
        )?;
        self.cuda.stream_synchronize(cuda_stream)?;
        Ok((data.len(), GpuRegistrationKind::HostStaged))
    }

    /// Read a byte range of a replicated chunk into GPU VRAM `[dev_ptr, dev_ptr + len)`.
    ///
    /// # Safety
    /// `dev_ptr` must reference at least `len` writable CUDA device bytes.
    #[allow(clippy::too_many_arguments)]
    pub unsafe fn get_range_into_gpu(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        req_len: u32,
        protection: &ProtectionSpec,
        dev_ptr: u64,
        len: usize,
        cuda_stream: u64,
    ) -> Result<(usize, GpuRegistrationKind), GpuRdmaError> {
        if dev_ptr == 0 || len == 0 {
            return Err(GpuRdmaError::InvalidArgument(
                "dev_ptr must be non-null and len > 0".into(),
            ));
        }
        if req_len as usize > len {
            return Err(GpuRdmaError::BufferTooSmall {
                needed: req_len as usize,
                actual: len,
            });
        }
        if let Some(slice) = try_register_direct_mr(
            &mut self.pool,
            &self.cuda,
            self.cfg.mode,
            &mut self.inner,
            "get_range_into_gpu",
            dev_ptr,
            len,
        )? {
            let dst = RemoteMrSlice {
                addr: slice.dev_ptr,
                len: req_len as usize,
                rkey: slice.rkey,
            };
            self.cuda.stream_synchronize(cuda_stream)?;
            match self
                .inner
                .get_range_into_mr(pool_id, chunk_id, offset, dst, protection)
            {
                Ok(got) => return Ok((got, slice.kind)),
                Err(err)
                    if self.cfg.mode == GpuRdmaMode::AllowHostStaging
                        && is_gpu_fallback_eligible(&err) => {}
                Err(err) => return Err(err.into()),
            }
        }
        let data = self
            .inner
            .get_range_protected(pool_id, chunk_id, offset, req_len, protection)?;
        if data.len() > len {
            return Err(GpuRdmaError::BufferTooSmall {
                needed: data.len(),
                actual: len,
            });
        }
        self.staging.ensure_len(&self.cuda, data.len())?;
        self.staging.as_mut_slice()[..data.len()].copy_from_slice(&data);
        self.cuda.memcpy_htod_async(
            dev_ptr,
            &self.staging.as_slice()[..data.len()],
            cuda_stream,
        )?;
        self.cuda.stream_synchronize(cuda_stream)?;
        Ok((data.len(), GpuRegistrationKind::HostStaged))
    }

    /// Write a replicated chunk from GPU VRAM `[dev_ptr, dev_ptr + len)`.
    ///
    /// Synchronizes `cuda_stream` before issuing the storage write so producer
    /// kernels have completed.
    ///
    /// # Safety
    /// `dev_ptr` must reference at least `len` readable CUDA device bytes.
    pub unsafe fn put_from_gpu(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
        dev_ptr: u64,
        len: usize,
        cuda_stream: u64,
    ) -> Result<(usize, GpuRegistrationKind), GpuRdmaError> {
        if dev_ptr == 0 || len == 0 {
            return Err(GpuRdmaError::InvalidArgument(
                "dev_ptr must be non-null and len > 0".into(),
            ));
        }
        if !matches!(protection, ProtectionSpec::Replicate { .. }) {
            if self.cfg.mode == GpuRdmaMode::Strict {
                return Err(GpuRdmaError::UnsupportedDirectRdma(
                    "put_from_gpu: EC/ULRC requires host-side parity encoding (use GpuRdmaMode::AllowHostStaging)".into(),
                ));
            }
        } else if let Some(slice) = try_register_direct_mr(
            &mut self.pool,
            &self.cuda,
            self.cfg.mode,
            &mut self.inner,
            "put_from_gpu",
            dev_ptr,
            len,
        )? {
            self.cuda.stream_synchronize(cuda_stream)?;
            match self.inner.put_from_mr(
                pool_id,
                chunk_id,
                to_remote_mr_slice(slice),
                protection,
            ) {
                Ok(acked) => return Ok((acked, slice.kind)),
                Err(err)
                    if self.cfg.mode == GpuRdmaMode::AllowHostStaging
                        && is_gpu_fallback_eligible(&err) => {}
                Err(err) => return Err(err.into()),
            }
        }
        self.staging.ensure_len(&self.cuda, len)?;
        self.cuda.memcpy_dtoh_async(
            &mut self.staging.as_mut_slice()[..len],
            dev_ptr,
            cuda_stream,
        )?;
        self.cuda.stream_synchronize(cuda_stream)?;
        let acked = self.inner.put_protected(
            pool_id,
            chunk_id,
            &self.staging.as_slice()[..len],
            protection,
        )?;
        Ok((acked, GpuRegistrationKind::HostStaged))
    }

    /// Append bytes from GPU VRAM `[dev_ptr, dev_ptr + len)` to a replicated chunk.
    ///
    /// Synchronizes `cuda_stream` before issuing the append so producer kernels
    /// have completed.
    ///
    /// # Safety
    /// `dev_ptr` must reference at least `len` readable CUDA device bytes.
    #[allow(clippy::too_many_arguments)]
    pub unsafe fn append_from_gpu(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        protection: &ProtectionSpec,
        dev_ptr: u64,
        len: usize,
        cuda_stream: u64,
    ) -> Result<(u64, GpuRegistrationKind), GpuRdmaError> {
        if dev_ptr == 0 || len == 0 {
            return Err(GpuRdmaError::InvalidArgument(
                "dev_ptr must be non-null and len > 0".into(),
            ));
        }
        if let Some(slice) = try_register_direct_mr(
            &mut self.pool,
            &self.cuda,
            self.cfg.mode,
            &mut self.inner,
            "append_from_gpu",
            dev_ptr,
            len,
        )? {
            self.cuda.stream_synchronize(cuda_stream)?;
            let new_len = self.inner.append_from_mr(
                pool_id,
                chunk_id,
                offset,
                to_remote_mr_slice(slice),
                protection,
            )?;
            return Ok((new_len, slice.kind));
        }
        self.staging.ensure_len(&self.cuda, len)?;
        self.cuda.memcpy_dtoh_async(
            &mut self.staging.as_mut_slice()[..len],
            dev_ptr,
            cuda_stream,
        )?;
        self.cuda.stream_synchronize(cuda_stream)?;
        let new_len = self.inner.append_replicated(
            pool_id,
            chunk_id,
            offset,
            &self.staging.as_slice()[..len],
            protection,
        )?;
        Ok((new_len, GpuRegistrationKind::HostStaged))
    }
}

impl Drop for GpuSnodeClient {
    fn drop(&mut self) {
        if let Some(backend) = self.inner.rdma_state_mut().and_then(|s| s.backend_mut()) {
            let _ = self.pool.deregister_all(backend);
        }
    }
}

/// GPU-aware wrapper around [`FsClient`].
pub struct GpuFsClient {
    inner: FsClient,
    cuda: CudaDriver,
    cfg: GpuRdmaConfig,
    pool: GpuMrPool,
    staging: PinnedHostBuffer,
}

impl GpuFsClient {
    /// Wrap an existing [`FsClient`] with runtime-loaded CUDA support.
    pub fn new(mut inner: FsClient, cfg: GpuRdmaConfig) -> Result<Self, GpuRdmaError> {
        let cuda = CudaDriver::load()?;
        cuda.init()?;
        configure_rdma(inner.snode_mut(), &cuda, &cfg);
        let mode = cfg.mode;
        Ok(Self {
            inner,
            cuda,
            cfg,
            pool: GpuMrPool::new(mode),
            staging: PinnedHostBuffer::new(),
        })
    }

    /// Return the active [`GpuRdmaConfig`].
    pub fn config(&self) -> &GpuRdmaConfig {
        &self.cfg
    }

    /// Mutable access to the underlying [`FsClient`].
    pub fn inner_mut(&mut self) -> &mut FsClient {
        &mut self.inner
    }

    /// Shared access to the underlying [`CudaDriver`].
    pub fn cuda(&self) -> &CudaDriver {
        &self.cuda
    }

    /// Mutable access to the [`GpuMrPool`].
    pub fn mr_pool_mut(&mut self) -> &mut GpuMrPool {
        &mut self.pool
    }

    /// Evict and deregister the cached GPU MR for `[dev_ptr, dev_ptr + length)`,
    /// if present. Returns `true` if an entry was removed.
    pub fn evict_ptr(&mut self, dev_ptr: u64, length: usize) -> bool {
        if let Some(backend) = self
            .inner
            .snode_mut()
            .rdma_state_mut()
            .and_then(|s| s.backend_mut())
        {
            self.pool.evict(backend, dev_ptr, length).unwrap_or(false)
        } else {
            false
        }
    }

    /// Read an entire file into GPU VRAM `[dev_ptr, dev_ptr + len)`.
    ///
    /// # Safety
    /// `dev_ptr` must reference at least `len` writable CUDA device bytes.
    pub unsafe fn read_file_into_gpu(
        &mut self,
        path: &str,
        dev_ptr: u64,
        len: usize,
        cuda_stream: u64,
    ) -> Result<(usize, GpuRegistrationKind), GpuRdmaError> {
        if dev_ptr == 0 || len == 0 {
            return Err(GpuRdmaError::InvalidArgument(
                "dev_ptr must be non-null and len > 0".into(),
            ));
        }
        if let Some(slice) = try_register_direct_mr(
            &mut self.pool,
            &self.cuda,
            self.cfg.mode,
            self.inner.snode_mut(),
            "read_file_into_gpu",
            dev_ptr,
            len,
        )? {
            self.cuda.stream_synchronize(cuda_stream)?;
            let handle = self.inner.open_read(path)?;
            match handle.read_at_into_mr(&mut self.inner, 0, to_remote_mr_slice(slice)) {
                Ok(got) => return Ok((got, slice.kind)),
                Err(FsClientError::Snode(ref err))
                    if self.cfg.mode == GpuRdmaMode::AllowHostStaging
                        && is_gpu_fallback_eligible(err) => {}
                Err(err) => return Err(err.into()),
            }
        }
        let data = self.inner.read_file(path)?;
        if data.len() > len {
            return Err(GpuRdmaError::BufferTooSmall {
                needed: data.len(),
                actual: len,
            });
        }
        self.staging.ensure_len(&self.cuda, data.len())?;
        self.staging.as_mut_slice()[..data.len()].copy_from_slice(&data);
        self.cuda.memcpy_htod_async(
            dev_ptr,
            &self.staging.as_slice()[..data.len()],
            cuda_stream,
        )?;
        self.cuda.stream_synchronize(cuda_stream)?;
        Ok((data.len(), GpuRegistrationKind::HostStaged))
    }

    /// Read a byte range from `path` starting at `offset` into GPU VRAM `[dev_ptr, dev_ptr + len)`.
    ///
    /// # Safety
    /// `dev_ptr` must reference at least `len` writable CUDA device bytes.
    pub unsafe fn read_at_into_gpu(
        &mut self,
        path: &str,
        offset: u64,
        dev_ptr: u64,
        len: usize,
        cuda_stream: u64,
    ) -> Result<(usize, GpuRegistrationKind), GpuRdmaError> {
        if dev_ptr == 0 || len == 0 {
            return Err(GpuRdmaError::InvalidArgument(
                "dev_ptr must be non-null and len > 0".into(),
            ));
        }
        if let Some(slice) = try_register_direct_mr(
            &mut self.pool,
            &self.cuda,
            self.cfg.mode,
            self.inner.snode_mut(),
            "read_at_into_gpu",
            dev_ptr,
            len,
        )? {
            self.cuda.stream_synchronize(cuda_stream)?;
            let handle = self.inner.open_read(path)?;
            match handle.read_at_into_mr(&mut self.inner, offset, to_remote_mr_slice(slice)) {
                Ok(got) => return Ok((got, slice.kind)),
                Err(FsClientError::Snode(ref err))
                    if self.cfg.mode == GpuRdmaMode::AllowHostStaging
                        && is_gpu_fallback_eligible(err) => {}
                Err(err) => return Err(err.into()),
            }
        }
        let handle = self.inner.open_read(path)?;
        let data = handle.read_at(&mut self.inner, offset, len)?;
        if data.len() > len {
            return Err(GpuRdmaError::BufferTooSmall {
                needed: data.len(),
                actual: len,
            });
        }
        self.staging.ensure_len(&self.cuda, data.len())?;
        self.staging.as_mut_slice()[..data.len()].copy_from_slice(&data);
        self.cuda.memcpy_htod_async(
            dev_ptr,
            &self.staging.as_slice()[..data.len()],
            cuda_stream,
        )?;
        self.cuda.stream_synchronize(cuda_stream)?;
        Ok((data.len(), GpuRegistrationKind::HostStaged))
    }

    /// Write bytes from GPU VRAM `[dev_ptr, dev_ptr + len)` to `path`.
    ///
    /// Synchronizes `cuda_stream` before issuing the write so producer kernels
    /// have completed.
    ///
    /// # Safety
    /// `dev_ptr` must reference at least `len` readable CUDA device bytes.
    pub unsafe fn write_from_gpu(
        &mut self,
        path: &str,
        dev_ptr: u64,
        len: usize,
        cuda_stream: u64,
    ) -> Result<(u64, GpuRegistrationKind), GpuRdmaError> {
        if dev_ptr == 0 || len == 0 {
            return Err(GpuRdmaError::InvalidArgument(
                "dev_ptr must be non-null and len > 0".into(),
            ));
        }
        if let Some(slice) = try_register_direct_mr(
            &mut self.pool,
            &self.cuda,
            self.cfg.mode,
            self.inner.snode_mut(),
            "write_from_gpu",
            dev_ptr,
            len,
        )? {
            self.cuda.stream_synchronize(cuda_stream)?;
            let mut handle = self.inner.open_append(path, AppendOpts::default())?;
            handle.append_from_mr(&mut self.inner, to_remote_mr_slice(slice))?;
            let written = handle.close(&mut self.inner)?;
            return Ok((written, slice.kind));
        }
        self.staging.ensure_len(&self.cuda, len)?;
        self.cuda.memcpy_dtoh_async(
            &mut self.staging.as_mut_slice()[..len],
            dev_ptr,
            cuda_stream,
        )?;
        self.cuda.stream_synchronize(cuda_stream)?;
        let written = self
            .inner
            .write_append(path, &self.staging.as_slice()[..len])?;
        Ok((written, GpuRegistrationKind::HostStaged))
    }

    /// Append bytes from GPU VRAM `[dev_ptr, dev_ptr + len)` to `path`.
    ///
    /// Synchronizes `cuda_stream` before issuing the append so producer kernels
    /// have completed.
    ///
    /// # Safety
    /// `dev_ptr` must reference at least `len` readable CUDA device bytes.
    pub unsafe fn append_from_gpu(
        &mut self,
        path: &str,
        dev_ptr: u64,
        len: usize,
        cuda_stream: u64,
    ) -> Result<(u64, GpuRegistrationKind), GpuRdmaError> {
        self.write_from_gpu(path, dev_ptr, len, cuda_stream)
    }
}

impl Drop for GpuFsClient {
    fn drop(&mut self) {
        if let Some(backend) = self
            .inner
            .snode_mut()
            .rdma_state_mut()
            .and_then(|s| s.backend_mut())
        {
            let _ = self.pool.deregister_all(backend);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gpu_fallback_eligibility_classification() {
        assert!(is_gpu_fallback_eligible(
            &SnodeClientError::RdmaFallbackRequired("degraded".into())
        ));
        assert!(is_gpu_fallback_eligible(&SnodeClientError::Submit(
            "no device".into()
        )));
        assert!(is_gpu_fallback_eligible(
            &SnodeClientError::QuorumNotReached {
                acked: 0,
                need: 1,
                last_error: "down".into(),
                last_status_code: None,
            }
        ));
        assert!(is_gpu_fallback_eligible(&SnodeClientError::Timeout(100)));
        assert!(is_gpu_fallback_eligible(&SnodeClientError::Handshake(
            "reset".into()
        )));
        assert!(is_gpu_fallback_eligible(&SnodeClientError::Rpc {
            code: 0x0002,
            message: "rdma failed".into(),
        }));

        assert!(!is_gpu_fallback_eligible(&SnodeClientError::Rpc {
            code: morze_snode_client::CODE_NOT_FOUND,
            message: "missing".into(),
        }));
        assert!(!is_gpu_fallback_eligible(&SnodeClientError::Rpc {
            code: morze_snode_client::CODE_SEALED,
            message: "sealed".into(),
        }));
        assert!(!is_gpu_fallback_eligible(&SnodeClientError::Rpc {
            code: morze_snode_client::CODE_OFFSET_MISMATCH,
            message: "offset".into(),
        }));
        assert!(!is_gpu_fallback_eligible(&SnodeClientError::Placement(
            cnode::placement::PlacementError::InsufficientDrives { need: 5, got: 2 }
        )));
    }
}
