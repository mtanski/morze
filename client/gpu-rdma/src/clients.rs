//! GPU-aware wrappers around [`SnodeClient`] and [`FsClient`].

use std::collections::HashMap;

use cnode::map::{ChunkId, PoolId, ProtectionSpec};
use morze_fs_client::{AppendOpts, FsClient};
use morze_lfs_proto::model::{FsProtectionSpec, Inode};
use morze_snode_client::{RemoteMrSlice, SnodeClient, SnodeClientError, StripedRdmaOutcome};

use crate::cuda::{
    CudaDriver, PinnedHostBuffer, MAX_GPU_STAGE_BYTES, MAX_RDMA_WRITE_CHUNK_BYTES,
};
use crate::pool::{GpuMrPool, GpuRdmaMode, GpuRegistrationKind};
use crate::read_handle::{
    is_sealed_inode, read_extents_into_gpu_mr, read_inode_range_host_staged, ExtentMrReadResult,
    GpuReadHandle,
};
use crate::recover::{recover_missing_spans_on_cpu, RecoveredSpan, ShardSpan};
use crate::{
    configure_rdma, is_gpu_fallback_eligible, to_remote_mr_slice, try_register_direct_mr,
    GpuRdmaConfig, GpuRdmaError,
};

const GPU_INODE_CACHE_CAP: usize = 1024;

pub(crate) fn validate_gpu_transfer_args(dev_ptr: u64, len: usize) -> Result<(), GpuRdmaError> {
    if dev_ptr == 0 || len == 0 {
        return Err(GpuRdmaError::InvalidArgument(
            "dev_ptr must be non-null and len > 0".into(),
        ));
    }
    dev_ptr.checked_add(len as u64).ok_or_else(|| {
        GpuRdmaError::InvalidArgument("GPU device pointer range overflows u64".into())
    })?;
    Ok(())
}

pub(crate) fn fs_prot_to_snode(p: &FsProtectionSpec) -> ProtectionSpec {
    match p {
        FsProtectionSpec::Replicate { n, w } => ProtectionSpec::Replicate { n: *n, w: *w },
        FsProtectionSpec::Ec { k, m, stripe_unit } => ProtectionSpec::Ec {
            k: *k,
            m: *m,
            stripe_unit: *stripe_unit,
        },
        FsProtectionSpec::UniformLrc {
            k,
            l,
            g,
            stripe_unit,
        } => ProtectionSpec::UniformLrc {
            k: *k,
            l: *l,
            g: *g,
            stripe_unit: *stripe_unit,
        },
        FsProtectionSpec::Compose { tail, .. } => fs_prot_to_snode(tail),
    }
}

/// Stream `src` into GPU VRAM starting at `dev_ptr` in `<= MAX_GPU_STAGE_BYTES`
/// slices using the reusable pinned host staging buffer.
///
/// # Safety
/// `[dev_ptr, dev_ptr + src.len())` must reference writable CUDA device memory.
pub(crate) unsafe fn copy_host_to_gpu_chunked(
    cuda: &CudaDriver,
    staging: &mut PinnedHostBuffer,
    dev_ptr: u64,
    src: &[u8],
    cuda_stream: u64,
) -> Result<(), GpuRdmaError> {
    if src.is_empty() {
        return Ok(());
    }
    dev_ptr.checked_add(src.len() as u64).ok_or_else(|| {
        GpuRdmaError::InvalidArgument("GPU HtoD destination range overflows u64".into())
    })?;
    let mut offset = 0usize;
    while offset < src.len() {
        let chunk_len = (src.len() - offset).min(MAX_GPU_STAGE_BYTES);
        staging.ensure_len(cuda, chunk_len)?;
        staging.as_mut_slice()[..chunk_len].copy_from_slice(&src[offset..offset + chunk_len]);
        cuda.memcpy_htod_async(
            dev_ptr + offset as u64,
            &staging.as_slice()[..chunk_len],
            cuda_stream,
        )?;
        // Wait for the async HtoD copy to complete before reusing `staging`.
        cuda.stream_synchronize(cuda_stream)?;
        offset += chunk_len;
    }
    Ok(())
}

/// Stream bytes from GPU VRAM starting at `dev_ptr` into `dst` in
/// `<= MAX_GPU_STAGE_BYTES` slices using the reusable pinned host staging buffer.
///
/// # Safety
/// `[dev_ptr, dev_ptr + dst.len())` must reference readable CUDA device memory.
pub(crate) unsafe fn copy_gpu_to_host_chunked(
    cuda: &CudaDriver,
    staging: &mut PinnedHostBuffer,
    dev_ptr: u64,
    dst: &mut [u8],
    cuda_stream: u64,
) -> Result<(), GpuRdmaError> {
    if dst.is_empty() {
        return Ok(());
    }
    dev_ptr.checked_add(dst.len() as u64).ok_or_else(|| {
        GpuRdmaError::InvalidArgument("GPU DtoH source range overflows u64".into())
    })?;
    let mut offset = 0usize;
    while offset < dst.len() {
        let chunk_len = (dst.len() - offset).min(MAX_GPU_STAGE_BYTES);
        staging.ensure_len(cuda, chunk_len)?;
        cuda.memcpy_dtoh_async(
            &mut staging.as_mut_slice()[..chunk_len],
            dev_ptr + offset as u64,
            cuda_stream,
        )?;
        cuda.stream_synchronize(cuda_stream)?;
        dst[offset..offset + chunk_len].copy_from_slice(&staging.as_slice()[..chunk_len]);
        offset += chunk_len;
    }
    Ok(())
}

unsafe fn copy_recovered_spans_inner(
    cuda: &CudaDriver,
    staging: &mut PinnedHostBuffer,
    dev_ptr: u64,
    recovered: &[RecoveredSpan],
    cuda_stream: u64,
) -> Result<usize, GpuRdmaError> {
    if dev_ptr == 0 {
        return Err(GpuRdmaError::InvalidArgument(
            "dev_ptr must be non-null".into(),
        ));
    }
    let mut total_bytes = 0usize;
    for span in recovered {
        if span.data.is_empty() {
            continue;
        }
        let dst = dev_ptr.checked_add(span.dst_offset as u64).ok_or_else(|| {
            GpuRdmaError::InvalidArgument("GPU recovered span offset overflow".into())
        })?;
        dst.checked_add(span.data.len() as u64).ok_or_else(|| {
            GpuRdmaError::InvalidArgument("GPU recovered span end overflow".into())
        })?;
        copy_host_to_gpu_chunked(cuda, staging, dst, &span.data, cuda_stream)?;
        total_bytes = total_bytes.checked_add(span.data.len()).ok_or_else(|| {
            GpuRdmaError::InvalidArgument("GPU recovered total byte count overflow".into())
        })?;
    }
    Ok(total_bytes)
}

/// Complete a [`StripedRdmaOutcome`] by reconstructing only missing spans on
/// the CPU and patching them into `dev_ptr + span.dst_offset`, leaving healthy
/// shards already DMA'd into GPU VRAM untouched.
///
/// # Safety
/// `[dev_ptr, dev_ptr + expected_max_len)` must reference writable CUDA device memory.
#[allow(clippy::too_many_arguments)]
pub(crate) unsafe fn recover_partial_striped_to_gpu(
    inner: &mut SnodeClient,
    cuda: &CudaDriver,
    staging: &mut PinnedHostBuffer,
    protection: &ProtectionSpec,
    pool_id: PoolId,
    chunk_id: ChunkId,
    dev_ptr: u64,
    expected_max_len: usize,
    outcome: StripedRdmaOutcome,
    cuda_stream: u64,
) -> Result<usize, GpuRdmaError> {
    match outcome {
        StripedRdmaOutcome::Complete(got) => Ok(got),
        StripedRdmaOutcome::Partial {
            orig_len,
            spans,
            healthy_mask,
            addrs,
            epoch,
        } => {
            let mut shard_spans = Vec::with_capacity(spans.len());
            let mut total_span_bytes = 0usize;
            for (shard_idx, remote_offset, dst_offset, span_len) in spans {
                let end = dst_offset.checked_add(span_len).ok_or_else(|| {
                    GpuRdmaError::InvalidArgument("partial striped span offset overflow".into())
                })?;
                if end > expected_max_len {
                    return Err(GpuRdmaError::BufferTooSmall {
                        needed: end,
                        actual: expected_max_len,
                    });
                }
                total_span_bytes = total_span_bytes.checked_add(span_len).ok_or_else(|| {
                    GpuRdmaError::InvalidArgument("partial striped total length overflow".into())
                })?;
                shard_spans.push(ShardSpan {
                    shard_idx,
                    remote_offset,
                    dst_offset,
                    len: span_len,
                });
            }
            let recovered = recover_missing_spans_on_cpu(
                protection,
                orig_len,
                &shard_spans,
                &healthy_mask,
                |idx| {
                    let &addr = addrs.get(idx).ok_or_else(|| {
                        SnodeClientError::RdmaFallbackRequired(format!(
                            "missing shard address for index {idx}"
                        ))
                    })?;
                    inner.fetch_shard_raw(addr, pool_id, chunk_id, epoch)
                },
            )?;
            copy_recovered_spans_inner(cuda, staging, dev_ptr, &recovered, cuda_stream)?;
            Ok(total_span_bytes)
        }
    }
}

fn close_with_backend<B: morze_rdma::RdmaBackend>(
    pool: &mut GpuMrPool,
    backend: Option<&mut B>,
    closed: &mut bool,
    disconnect: impl FnOnce(),
) -> Result<(), GpuRdmaError> {
    if *closed {
        return Ok(());
    }
    if let Some(b) = backend {
        pool.deregister_all(b)?;
    }
    disconnect();
    *closed = true;
    Ok(())
}

fn drop_with_backend<B: morze_rdma::RdmaBackend>(
    label: &str,
    pool: &mut GpuMrPool,
    backend: Option<&mut B>,
    closed: &mut bool,
    disconnect: impl FnOnce(),
) {
    if *closed {
        return;
    }
    if let Some(b) = backend {
        if let Err(err) = pool.deregister_all(b) {
            let leaked = pool.abandon_remaining();
            eprintln!(
                "{label}::drop: deregister_all failed ({err}); leaked {leaked} pinned MR(s)"
            );
        }
    } else if !pool.is_empty() {
        let leaked = pool.abandon_remaining();
        eprintln!("{label}::drop: RDMA backend unavailable; leaked {leaked} pinned MR(s)");
    }
    disconnect();
    *closed = true;
}

fn close_client_inner(
    pool: &mut GpuMrPool,
    snode: &mut SnodeClient,
    closed: &mut bool,
) -> Result<(), GpuRdmaError> {
    if *closed {
        return Ok(());
    }
    let backend = snode.rdma_state_mut().and_then(|s| s.backend_mut());
    close_with_backend(pool, backend, closed, || {})?;
    snode.disconnect_rdma();
    Ok(())
}

fn drop_client_inner(
    label: &str,
    pool: &mut GpuMrPool,
    snode: &mut SnodeClient,
    closed: &mut bool,
) {
    if *closed {
        return;
    }
    let backend = snode.rdma_state_mut().and_then(|s| s.backend_mut());
    drop_with_backend(label, pool, backend, closed, || {});
    snode.disconnect_rdma();
}

/// GPU-aware wrapper around [`SnodeClient`].
pub struct GpuSnodeClient {
    inner: SnodeClient,
    cuda: CudaDriver,
    cfg: GpuRdmaConfig,
    pool: GpuMrPool,
    staging: PinnedHostBuffer,
    closed: bool,
}

impl GpuSnodeClient {
    /// Wrap an existing [`SnodeClient`] with runtime-loaded CUDA support.
    pub fn new(mut inner: SnodeClient, cfg: GpuRdmaConfig) -> Result<Self, GpuRdmaError> {
        let cuda = CudaDriver::load()?;
        cuda.init()?;
        configure_rdma(&mut inner, &cuda, &cfg);
        let mode = cfg.mode;
        let allow_peermem = cfg.allow_peermem;
        Ok(Self {
            inner,
            cuda,
            cfg,
            pool: GpuMrPool::new(mode).with_peermem_fallback(allow_peermem),
            staging: PinnedHostBuffer::new(),
            closed: false,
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

    /// Evict and deregister all idle cached GPU MRs matching `dev_ptr`.
    pub fn evict_ptr(&mut self, dev_ptr: u64) -> Result<usize, GpuRdmaError> {
        if let Some(backend) = self.inner.rdma_state_mut().and_then(|s| s.backend_mut()) {
            self.pool.evict(backend, dev_ptr)
        } else {
            Ok(0)
        }
    }

    /// Evict and deregister the cached GPU MR for `(dev_ptr, length, generation)`.
    pub fn evict_key(
        &mut self,
        dev_ptr: u64,
        length: usize,
        generation: u64,
    ) -> Result<bool, GpuRdmaError> {
        if let Some(backend) = self.inner.rdma_state_mut().and_then(|s| s.backend_mut()) {
            self.pool.evict_key(backend, dev_ptr, length, generation)
        } else {
            Ok(false)
        }
    }

    /// Explicitly deregister all cached GPU MRs and disconnect RDMA queue pairs.
    ///
    /// Propagates any `dereg_mr` failure without marking the client closed so
    /// callers can retry after a transient error such as `MrBusy`. Returns
    /// `Ok(())` immediately if the client is already closed.
    pub fn close(&mut self) -> Result<(), GpuRdmaError> {
        close_client_inner(&mut self.pool, &mut self.inner, &mut self.closed)
    }

    /// Copy ONLY CPU-recovered shard spans into `dev_ptr + span.dst_offset`
    /// without overwriting healthy shards already residing in GPU VRAM.
    ///
    /// # Safety
    /// Every `[dev_ptr + span.dst_offset, dev_ptr + span.dst_offset + span.data.len())`
    /// must reference writable CUDA device memory.
    pub unsafe fn copy_recovered_spans_to_gpu(
        &mut self,
        dev_ptr: u64,
        recovered: &[RecoveredSpan],
        cuda_stream: u64,
    ) -> Result<usize, GpuRdmaError> {
        copy_recovered_spans_inner(&self.cuda, &mut self.staging, dev_ptr, recovered, cuda_stream)
    }

    /// Read a full chunk into GPU VRAM `[dev_ptr, dev_ptr + len)`.
    ///
    /// For EC/ULRC chunks on the direct RDMA path, automatically performs
    /// partial-span CPU recovery for unhealthy shards without overwriting
    /// healthy shards already DMA'd into GPU VRAM.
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
        validate_gpu_transfer_args(dev_ptr, len)?;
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
            if !matches!(protection, ProtectionSpec::Replicate { .. }) {
                match self.inner.get_striped_into_mr_detailed(
                    pool_id,
                    chunk_id,
                    None,
                    to_remote_mr_slice(slice),
                    protection,
                ) {
                    Ok(outcome) => {
                        let got = recover_partial_striped_to_gpu(
                            &mut self.inner,
                            &self.cuda,
                            &mut self.staging,
                            protection,
                            pool_id,
                            chunk_id,
                            dev_ptr,
                            len,
                            outcome,
                            cuda_stream,
                        )?;
                        return Ok((got, slice.kind));
                    }
                    Err(err)
                        if self.cfg.mode == GpuRdmaMode::AllowHostStaging
                            && is_gpu_fallback_eligible(&err) => {}
                    Err(err) => return Err(err.into()),
                }
            } else {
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
        }
        let data = self.inner.get_protected(pool_id, chunk_id, protection)?;
        if data.len() > len {
            return Err(GpuRdmaError::BufferTooSmall {
                needed: data.len(),
                actual: len,
            });
        }
        copy_host_to_gpu_chunked(&self.cuda, &mut self.staging, dev_ptr, &data, cuda_stream)?;
        Ok((data.len(), GpuRegistrationKind::HostStaged))
    }

    /// Read a byte range of a chunk into GPU VRAM `[dev_ptr, dev_ptr + len)`.
    ///
    /// For EC/ULRC chunks on the direct RDMA path, automatically performs
    /// partial-span CPU recovery for unhealthy shards without overwriting
    /// healthy shards already DMA'd into GPU VRAM.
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
        validate_gpu_transfer_args(dev_ptr, len)?;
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
            if !matches!(protection, ProtectionSpec::Replicate { .. }) {
                match self.inner.get_striped_into_mr_detailed(
                    pool_id,
                    chunk_id,
                    Some(offset),
                    dst,
                    protection,
                ) {
                    Ok(outcome) => {
                        let got = recover_partial_striped_to_gpu(
                            &mut self.inner,
                            &self.cuda,
                            &mut self.staging,
                            protection,
                            pool_id,
                            chunk_id,
                            dev_ptr,
                            req_len as usize,
                            outcome,
                            cuda_stream,
                        )?;
                        return Ok((got, slice.kind));
                    }
                    Err(err)
                        if self.cfg.mode == GpuRdmaMode::AllowHostStaging
                            && is_gpu_fallback_eligible(&err) => {}
                    Err(err) => return Err(err.into()),
                }
            } else {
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
        copy_host_to_gpu_chunked(&self.cuda, &mut self.staging, dev_ptr, &data, cuda_stream)?;
        Ok((data.len(), GpuRegistrationKind::HostStaged))
    }

    /// Write a chunk from GPU VRAM `[dev_ptr, dev_ptr + len)`.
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
        validate_gpu_transfer_args(dev_ptr, len)?;
        if self.cfg.mode == GpuRdmaMode::Strict {
            return Err(GpuRdmaError::UnsupportedDirectRdma(
                "direct RDMA writes are disabled; RDMA is read-only (use AllowHostStaging for GPU writes)".into(),
            ));
        }
        let acked = if len <= MAX_GPU_STAGE_BYTES {
            self.staging.ensure_len(&self.cuda, len)?;
            self.cuda.memcpy_dtoh_async(
                &mut self.staging.as_mut_slice()[..len],
                dev_ptr,
                cuda_stream,
            )?;
            self.cuda.stream_synchronize(cuda_stream)?;
            self.inner.put_protected(
                pool_id,
                chunk_id,
                &self.staging.as_slice()[..len],
                protection,
            )?
        } else {
            let mut host_buf = vec![0u8; len];
            copy_gpu_to_host_chunked(
                &self.cuda,
                &mut self.staging,
                dev_ptr,
                &mut host_buf,
                cuda_stream,
            )?;
            self.inner
                .put_protected(pool_id, chunk_id, &host_buf, protection)?
        };
        Ok((acked, GpuRegistrationKind::HostStaged))
    }

    /// Append bytes from GPU VRAM `[dev_ptr, dev_ptr + len)` to a replicated chunk.
    ///
    /// RDMA is read-only: `GpuRdmaMode::Strict` returns `UnsupportedDirectRdma`.
    /// In `GpuRdmaMode::AllowHostStaging`, synchronizes `cuda_stream` so producer
    /// kernels have completed, then streams through the reusable pinned buffer
    /// in `<= MAX_GPU_STAGE_BYTES` chunks and issues Shinkansen appends in
    /// `<= MAX_RDMA_WRITE_CHUNK_BYTES` sub-chunks.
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
        validate_gpu_transfer_args(dev_ptr, len)?;
        if self.cfg.mode == GpuRdmaMode::Strict {
            return Err(GpuRdmaError::UnsupportedDirectRdma(
                "direct RDMA writes are disabled; RDMA is read-only (use AllowHostStaging for GPU writes)".into(),
            ));
        }
        let mut chunk_off = 0usize;
        let mut cur_file_off = offset;
        while chunk_off < len {
            let stage_len = (len - chunk_off).min(MAX_GPU_STAGE_BYTES);
            self.staging.ensure_len(&self.cuda, stage_len)?;
            self.cuda.memcpy_dtoh_async(
                &mut self.staging.as_mut_slice()[..stage_len],
                dev_ptr + chunk_off as u64,
                cuda_stream,
            )?;
            self.cuda.stream_synchronize(cuda_stream)?;
            let stage = &self.staging.as_slice()[..stage_len];
            let mut sub_off = 0usize;
            while sub_off < stage_len {
                let sub_len = (stage_len - sub_off).min(MAX_RDMA_WRITE_CHUNK_BYTES);
                cur_file_off = self.inner.append_replicated(
                    pool_id,
                    chunk_id,
                    cur_file_off,
                    &stage[sub_off..sub_off + sub_len],
                    protection,
                )?;
                sub_off += sub_len;
            }
            chunk_off += stage_len;
        }
        Ok((cur_file_off, GpuRegistrationKind::HostStaged))
    }
}

impl Drop for GpuSnodeClient {
    fn drop(&mut self) {
        drop_client_inner(
            "GpuSnodeClient",
            &mut self.pool,
            &mut self.inner,
            &mut self.closed,
        );
    }
}

/// GPU-aware wrapper around [`FsClient`].
pub struct GpuFsClient {
    inner: FsClient,
    cuda: CudaDriver,
    cfg: GpuRdmaConfig,
    pool: GpuMrPool,
    staging: PinnedHostBuffer,
    sealed_inode_cache: HashMap<String, Inode>,
    closed: bool,
}

impl GpuFsClient {
    /// Wrap an existing [`FsClient`] with runtime-loaded CUDA support.
    pub fn new(mut inner: FsClient, cfg: GpuRdmaConfig) -> Result<Self, GpuRdmaError> {
        let cuda = CudaDriver::load()?;
        cuda.init()?;
        configure_rdma(inner.snode_mut(), &cuda, &cfg);
        let mode = cfg.mode;
        let allow_peermem = cfg.allow_peermem;
        Ok(Self {
            inner,
            cuda,
            cfg,
            pool: GpuMrPool::new(mode).with_peermem_fallback(allow_peermem),
            staging: PinnedHostBuffer::new(),
            sealed_inode_cache: HashMap::new(),
            closed: false,
        })
    }

    /// Open a cached [`GpuReadHandle`] for `path` so subsequent GPU reads
    /// issue zero `lfsnode` metadata RPCs.
    pub fn open_read(&mut self, path: &str) -> Result<GpuReadHandle, GpuRdmaError> {
        Ok(GpuReadHandle::new(self.stat_cached(path)?))
    }

    /// Remove `path` from the sealed-inode metadata cache.
    pub fn invalidate_cache(&mut self, path: &str) {
        self.sealed_inode_cache.remove(path);
    }

    /// Clear all cached sealed-inode metadata entries.
    pub fn clear_cache(&mut self) {
        self.sealed_inode_cache.clear();
    }

    fn stat_cached(&mut self, path: &str) -> Result<Inode, GpuRdmaError> {
        if let Some(ino) = self.sealed_inode_cache.get(path) {
            return Ok(ino.clone());
        }
        let ino = self.inner.stat(path)?;
        if is_sealed_inode(&ino) {
            if self.sealed_inode_cache.len() >= GPU_INODE_CACHE_CAP {
                self.sealed_inode_cache.clear();
            }
            self.sealed_inode_cache.insert(path.to_string(), ino.clone());
        }
        Ok(ino)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) unsafe fn read_inode_into_gpu(
        &mut self,
        inode: &Inode,
        offset: u64,
        max_read: Option<usize>,
        dev_ptr: u64,
        len: usize,
        cuda_stream: u64,
        op: &'static str,
    ) -> Result<(usize, GpuRegistrationKind), GpuRdmaError> {
        validate_gpu_transfer_args(dev_ptr, len)?;
        if let Some(slice) = try_register_direct_mr(
            &mut self.pool,
            &self.cuda,
            self.cfg.mode,
            self.inner.snode_mut(),
            op,
            dev_ptr,
            len,
        )? {
            self.cuda.stream_synchronize(cuda_stream)?;
            match read_extents_into_gpu_mr(
                &mut self.inner,
                &self.cuda,
                &mut self.staging,
                inode,
                offset,
                len,
                slice.dev_ptr,
                slice.rkey,
                cuda_stream,
            ) {
                ExtentMrReadResult::Complete(got) => return Ok((got, slice.kind)),
                ExtentMrReadResult::Fallback(_)
                    if self.cfg.mode == GpuRdmaMode::AllowHostStaging => {}
                ExtentMrReadResult::Fallback(err) | ExtentMrReadResult::Fatal(err) => {
                    return Err(err);
                }
            }
        }
        let got = read_inode_range_host_staged(
            &mut self.inner,
            &self.cuda,
            &mut self.staging,
            inode,
            offset,
            max_read,
            dev_ptr,
            len,
            cuda_stream,
        )?;
        Ok((got, GpuRegistrationKind::HostStaged))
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

    /// Evict and deregister all idle cached GPU MRs matching `dev_ptr`.
    pub fn evict_ptr(&mut self, dev_ptr: u64) -> Result<usize, GpuRdmaError> {
        if let Some(backend) = self
            .inner
            .snode_mut()
            .rdma_state_mut()
            .and_then(|s| s.backend_mut())
        {
            self.pool.evict(backend, dev_ptr)
        } else {
            Ok(0)
        }
    }

    /// Evict and deregister the cached GPU MR for `(dev_ptr, length, generation)`.
    pub fn evict_key(
        &mut self,
        dev_ptr: u64,
        length: usize,
        generation: u64,
    ) -> Result<bool, GpuRdmaError> {
        if let Some(backend) = self
            .inner
            .snode_mut()
            .rdma_state_mut()
            .and_then(|s| s.backend_mut())
        {
            self.pool.evict_key(backend, dev_ptr, length, generation)
        } else {
            Ok(false)
        }
    }

    /// Explicitly deregister all cached GPU MRs and disconnect RDMA queue pairs.
    ///
    /// Propagates any `dereg_mr` failure without marking the client closed so
    /// callers can retry after a transient error such as `MrBusy`. Returns
    /// `Ok(())` immediately if the client is already closed.
    pub fn close(&mut self) -> Result<(), GpuRdmaError> {
        close_client_inner(&mut self.pool, self.inner.snode_mut(), &mut self.closed)
    }

    /// Read an entire file into GPU VRAM `[dev_ptr, dev_ptr + len)`.
    ///
    /// On the direct RDMA path, EC/ULRC extents automatically perform
    /// partial-span CPU recovery without overwriting healthy shards in VRAM.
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
        validate_gpu_transfer_args(dev_ptr, len)?;
        if self.cfg.mode == GpuRdmaMode::Strict
            && self
                .inner
                .snode_mut()
                .rdma_state_mut()
                .and_then(|s| s.backend_mut())
                .is_none()
        {
            return Err(GpuRdmaError::UnsupportedDirectRdma(
                "read_file_into_gpu: direct GPUDirect RDMA is unavailable in Strict mode".into(),
            ));
        }
        let inode = self.stat_cached(path)?;
        self.read_inode_into_gpu(&inode, 0, None, dev_ptr, len, cuda_stream, "read_file_into_gpu")
    }

    /// Read a byte range from `path` starting at `offset` into GPU VRAM `[dev_ptr, dev_ptr + len)`.
    ///
    /// On the direct RDMA path, EC/ULRC extents automatically perform
    /// partial-span CPU recovery without overwriting healthy shards in VRAM.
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
        validate_gpu_transfer_args(dev_ptr, len)?;
        if self.cfg.mode == GpuRdmaMode::Strict
            && self
                .inner
                .snode_mut()
                .rdma_state_mut()
                .and_then(|s| s.backend_mut())
                .is_none()
        {
            return Err(GpuRdmaError::UnsupportedDirectRdma(
                "read_at_into_gpu: direct GPUDirect RDMA is unavailable in Strict mode".into(),
            ));
        }
        let inode = self.stat_cached(path)?;
        self.read_inode_into_gpu(
            &inode,
            offset,
            Some(len),
            dev_ptr,
            len,
            cuda_stream,
            "read_at_into_gpu",
        )
    }

    /// Write bytes from GPU VRAM `[dev_ptr, dev_ptr + len)` to `path`.
    ///
    /// RDMA is read-only: `GpuRdmaMode::Strict` returns `UnsupportedDirectRdma`.
    /// In `GpuRdmaMode::AllowHostStaging`, synchronizes `cuda_stream` so producer
    /// kernels have completed, then streams through the reusable pinned buffer
    /// in `<= MAX_GPU_STAGE_BYTES` chunks and issues Shinkansen writes in
    /// `<= MAX_RDMA_WRITE_CHUNK_BYTES` sub-chunks.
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
        validate_gpu_transfer_args(dev_ptr, len)?;
        self.sealed_inode_cache.remove(path);
        if self.cfg.mode == GpuRdmaMode::Strict {
            return Err(GpuRdmaError::UnsupportedDirectRdma(
                "direct RDMA writes are disabled; RDMA is read-only (use AllowHostStaging for GPU writes)".into(),
            ));
        }
        let is_non_rep = matches!(self.inner.is_replicated_path(path), Ok(false));
        if is_non_rep {
            let mut chunk_off = 0usize;
            let mut written = 0u64;
            while chunk_off < len {
                let stage_len = (len - chunk_off).min(MAX_GPU_STAGE_BYTES);
                self.staging.ensure_len(&self.cuda, stage_len)?;
                self.cuda.memcpy_dtoh_async(
                    &mut self.staging.as_mut_slice()[..stage_len],
                    dev_ptr + chunk_off as u64,
                    cuda_stream,
                )?;
                self.cuda.stream_synchronize(cuda_stream)?;
                let stage = &self.staging.as_slice()[..stage_len];
                let mut sub_off = 0usize;
                while sub_off < stage_len {
                    let sub_len = (stage_len - sub_off).min(MAX_RDMA_WRITE_CHUNK_BYTES);
                    written = self
                        .inner
                        .write_append(path, &stage[sub_off..sub_off + sub_len])?;
                    sub_off += sub_len;
                }
                chunk_off += stage_len;
            }
            return Ok((written, GpuRegistrationKind::HostStaged));
        }
        let mut handle = self.inner.open_append(path, AppendOpts::default())?;
        let mut chunk_off = 0usize;
        while chunk_off < len {
            let stage_len = (len - chunk_off).min(MAX_GPU_STAGE_BYTES);
            self.staging.ensure_len(&self.cuda, stage_len)?;
            self.cuda.memcpy_dtoh_async(
                &mut self.staging.as_mut_slice()[..stage_len],
                dev_ptr + chunk_off as u64,
                cuda_stream,
            )?;
            self.cuda.stream_synchronize(cuda_stream)?;
            let stage = &self.staging.as_slice()[..stage_len];
            let mut sub_off = 0usize;
            while sub_off < stage_len {
                let sub_len = (stage_len - sub_off).min(MAX_RDMA_WRITE_CHUNK_BYTES);
                handle.append(&mut self.inner, &stage[sub_off..sub_off + sub_len])?;
                sub_off += sub_len;
            }
            chunk_off += stage_len;
        }
        let written = handle.close(&mut self.inner)?;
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
        drop_client_inner(
            "GpuFsClient",
            &mut self.pool,
            self.inner.snode_mut(),
            &mut self.closed,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pool::gpu_mr_pool_leak_count;
    use morze_rdma::mock::MockRdmaBackend;

    #[test]
    fn close_is_retryable_after_mr_busy_and_idempotent() {
        let mut backend = MockRdmaBackend::new();
        let mut pool = GpuMrPool::new(GpuRdmaMode::Strict).with_peermem_fallback(true);
        let mut buf = vec![0u8; 4096];
        let dev_ptr = buf.as_mut_ptr() as u64;
        unsafe {
            pool.register(&mut backend, None, dev_ptr, buf.len()).unwrap();
        }
        assert_eq!(pool.len(), 1);

        backend.inject_next_dereg_mr_error(16);

        let mut closed = false;
        let mut disconnects = 0usize;
        let err = close_with_backend(&mut pool, Some(&mut backend), &mut closed, || {
            disconnects += 1;
        })
        .unwrap_err();
        assert!(matches!(err, GpuRdmaError::Rdma(_)));
        assert!(!closed);
        assert_eq!(pool.len(), 1);
        assert_eq!(disconnects, 0);

        // Retry succeeds once the WR completes.
        close_with_backend(&mut pool, Some(&mut backend), &mut closed, || {
            disconnects += 1;
        })
        .unwrap();
        assert!(closed);
        assert_eq!(pool.len(), 0);
        assert_eq!(disconnects, 1);

        // Second close() is a no-op returning Ok(()).
        close_with_backend(&mut pool, Some(&mut backend), &mut closed, || {
            disconnects += 1;
        })
        .unwrap();
        assert_eq!(disconnects, 1);
    }

    #[test]
    fn drop_does_not_panic_on_mr_busy_and_increments_leak_counter() {
        let mut backend = MockRdmaBackend::new();
        let mut pool = GpuMrPool::new(GpuRdmaMode::Strict).with_peermem_fallback(true);
        let mut buf = vec![0u8; 4096];
        let dev_ptr = buf.as_mut_ptr() as u64;
        unsafe {
            pool.register(&mut backend, None, dev_ptr, buf.len()).unwrap();
        }
        backend.inject_next_dereg_mr_error(16);

        let before = gpu_mr_pool_leak_count();
        let mut closed = false;
        let mut disconnects = 0usize;
        drop_with_backend(
            "GpuSnodeClient",
            &mut pool,
            Some(&mut backend),
            &mut closed,
            || {
                disconnects += 1;
            },
        );
        assert!(closed);
        assert_eq!(pool.len(), 0);
        assert_eq!(disconnects, 1);
        assert!(gpu_mr_pool_leak_count() >= before + 1);
    }
}
