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
use morze_ec::{
    decode_stripe, reconstruct_ulrc_local_shard, EcCodec, RsCodec, UniformCauchyLrcCodec,
    MZEC_HEADER_LEN,
};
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

/// Describes a single data-shard span mapped into a caller-owned destination buffer
/// (typically a GPU VRAM allocation registered for direct RDMA).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShardSpan {
    pub shard_idx: usize,
    pub remote_offset: u64,
    pub dst_offset: usize,
    pub len: usize,
}

/// CPU-reconstructed byte slice for a single failed shard span, ready to be
/// copied into `dev_ptr + dst_offset` via `cudaMemcpyHtoDAsync`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveredSpan {
    pub shard_idx: usize,
    pub dst_offset: usize,
    pub data: Vec<u8>,
}

/// Reconstruct ONLY the failed shard spans on the CPU while leaving healthy
/// shards untouched in GPU VRAM.
///
/// - When every span in `spans` has `healthy_mask[i] == true`, returns an empty
///   `Vec` with zero shard fetches and zero CPU decoding.
/// - For `ProtectionSpec::UniformLrc`, attempts pure-XOR local-group recovery
///   (`reconstruct_ulrc_local_shard`) per failed span before falling back to
///   full global decode.
/// - For `ProtectionSpec::Ec`, fetches available shards up to quorum and decodes
///   with `RsCodec`, returning only the byte ranges corresponding to failed spans.
pub fn recover_missing_spans_on_cpu<F>(
    protection: &ProtectionSpec,
    orig_len: u64,
    spans: &[ShardSpan],
    healthy_mask: &[bool],
    mut fetch_shard: F,
) -> Result<Vec<RecoveredSpan>, GpuRdmaError>
where
    F: FnMut(usize) -> Result<Vec<u8>, SnodeClientError>,
{
    if spans.len() != healthy_mask.len() {
        return Err(GpuRdmaError::InvalidArgument(format!(
            "spans len {} != healthy_mask len {}",
            spans.len(),
            healthy_mask.len()
        )));
    }
    for span in spans {
        if span.remote_offset < MZEC_HEADER_LEN as u64 {
            return Err(GpuRdmaError::InvalidArgument(format!(
                "span for shard {} remote_offset {} < MZEC_HEADER_LEN {}",
                span.shard_idx, span.remote_offset, MZEC_HEADER_LEN
            )));
        }
    }
    let missing_positions: Vec<usize> = healthy_mask
        .iter()
        .enumerate()
        .filter_map(|(pos, &ok)| if ok { None } else { Some(pos) })
        .collect();
    if missing_positions.is_empty() {
        return Ok(Vec::new());
    }

    match *protection {
        ProtectionSpec::UniformLrc { k, l, g, .. } => {
            let codec = UniformCauchyLrcCodec::new(k, l, g)
                .map_err(SnodeClientError::Ec)?;
            let total = codec.total_shards();
            let mut shard_cache: Vec<Option<Vec<u8>>> = vec![None; total];
            let mut recovered = Vec::with_capacity(missing_positions.len());
            let mut need_global: Vec<usize> = Vec::new();

            for &pos in &missing_positions {
                let span = spans[pos];
                let helper_indices = codec.local_helpers_for(span.shard_idx);
                let mut all_ok = true;
                for &h in &helper_indices {
                    if shard_cache[h].is_none() {
                        match fetch_shard(h) {
                            Ok(bytes) => shard_cache[h] = Some(bytes),
                            Err(_) => {
                                all_ok = false;
                                break;
                            }
                        }
                    }
                }
                if all_ok {
                    let helpers: Vec<(usize, &[u8])> = helper_indices
                        .iter()
                        .map(|&h| (h, shard_cache[h].as_deref().unwrap()))
                        .collect();
                    if let Ok(full_shard) =
                        reconstruct_ulrc_local_shard(&codec, span.shard_idx, &helpers)
                    {
                        let start = span.remote_offset as usize;
                        let end = start.checked_add(span.len).ok_or_else(|| {
                            GpuRdmaError::InvalidArgument("recovered span range overflow".into())
                        })?;
                        if end > full_shard.len() {
                            return Err(GpuRdmaError::InvalidArgument(format!(
                                "recovered shard {} len {} < span end {}",
                                span.shard_idx,
                                full_shard.len(),
                                end
                            )));
                        }
                        recovered.push(RecoveredSpan {
                            shard_idx: span.shard_idx,
                            dst_offset: span.dst_offset,
                            data: full_shard[start..end].to_vec(),
                        });
                        continue;
                    }
                }
                need_global.push(pos);
            }

            if !need_global.is_empty() {
                for idx in 0..total {
                    if shard_cache[idx].is_none() {
                        if let Ok(bytes) = fetch_shard(idx) {
                            shard_cache[idx] = Some(bytes);
                        }
                    }
                }
                let decoded = decode_stripe(&codec, &shard_cache).map_err(SnodeClientError::Ec)?;
                let shard_len = (orig_len as usize).div_ceil(k as usize);
                for pos in need_global {
                    let span = spans[pos];
                    let payload_off = (span.remote_offset as usize).saturating_sub(MZEC_HEADER_LEN);
                    let start = span.shard_idx * shard_len + payload_off;
                    let end = start.checked_add(span.len).ok_or_else(|| {
                        GpuRdmaError::InvalidArgument("global recovered span overflow".into())
                    })?;
                    if end > decoded.len() {
                        return Err(GpuRdmaError::InvalidArgument(format!(
                            "decoded stripe len {} < span end {}",
                            decoded.len(),
                            end
                        )));
                    }
                    recovered.push(RecoveredSpan {
                        shard_idx: span.shard_idx,
                        dst_offset: span.dst_offset,
                        data: decoded[start..end].to_vec(),
                    });
                }
            }
            Ok(recovered)
        }
        ProtectionSpec::Ec { k, m, .. } => {
            let codec = RsCodec::new(k, m).map_err(SnodeClientError::Ec)?;
            let total = k as usize + m as usize;
            let mut shard_cache: Vec<Option<Vec<u8>>> = vec![None; total];
            let mut have = 0usize;
            for idx in 0..total {
                if have >= k as usize {
                    break;
                }
                if let Ok(bytes) = fetch_shard(idx) {
                    shard_cache[idx] = Some(bytes);
                    have += 1;
                }
            }
            let decoded = decode_stripe(&codec, &shard_cache).map_err(SnodeClientError::Ec)?;
            let shard_len = (orig_len as usize).div_ceil(k as usize);
            let mut recovered = Vec::with_capacity(missing_positions.len());
            for pos in missing_positions {
                let span = spans[pos];
                let payload_off = (span.remote_offset as usize).saturating_sub(MZEC_HEADER_LEN);
                let start = span.shard_idx * shard_len + payload_off;
                let end = start.checked_add(span.len).ok_or_else(|| {
                    GpuRdmaError::InvalidArgument("RS recovered span overflow".into())
                })?;
                if end > decoded.len() {
                    return Err(GpuRdmaError::InvalidArgument(format!(
                        "decoded RS stripe len {} < span end {}",
                        decoded.len(),
                        end
                    )));
                }
                recovered.push(RecoveredSpan {
                    shard_idx: span.shard_idx,
                    dst_offset: span.dst_offset,
                    data: decoded[start..end].to_vec(),
                });
            }
            Ok(recovered)
        }
        ProtectionSpec::Replicate { .. } => Err(GpuRdmaError::InvalidArgument(
            "recover_missing_spans_on_cpu is only valid for EC/ULRC protection".into(),
        )),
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
            // Ensure the previous async HtoD copy from `self.staging` has
            // completed before reusing or reallocating the staging buffer.
            if total_bytes > 0 {
                self.cuda.stream_synchronize(cuda_stream)?;
            }
            self.staging.ensure_len(&self.cuda, span.data.len())?;
            self.staging.as_mut_slice()[..span.data.len()].copy_from_slice(&span.data);
            self.cuda.memcpy_htod_async(
                dst,
                &self.staging.as_slice()[..span.data.len()],
                cuda_stream,
            )?;
            total_bytes += span.data.len();
        }
        if total_bytes > 0 {
            self.cuda.stream_synchronize(cuda_stream)?;
        }
        Ok(total_bytes)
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
            match self.inner.append_from_mr(
                pool_id,
                chunk_id,
                offset,
                to_remote_mr_slice(slice),
                protection,
            ) {
                Ok(new_len) => return Ok((new_len, slice.kind)),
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
            match handle
                .append_from_mr(&mut self.inner, to_remote_mr_slice(slice))
                .and_then(|_| handle.close(&mut self.inner))
            {
                Ok(written) => return Ok((written, slice.kind)),
                Err(FsClientError::Snode(ref err))
                    if self.cfg.mode == GpuRdmaMode::AllowHostStaging
                        && is_gpu_fallback_eligible(err) => {}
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

    #[test]
    fn partial_cpu_recovery_ulrc_local_xor_copies_only_missing_span() {
        let prot = ProtectionSpec::UniformLrc {
            k: 4,
            l: 2,
            g: 1,
            stripe_unit: 4096,
        };
        let codec = UniformCauchyLrcCodec::new(4, 2, 1).unwrap();
        let payload: Vec<u8> = (0..100u8).collect();
        let encoded = morze_ec::encode_stripe(&codec, &payload).unwrap();

        let spans = [
            ShardSpan {
                shard_idx: 0,
                remote_offset: MZEC_HEADER_LEN as u64,
                dst_offset: 0,
                len: 25,
            },
            ShardSpan {
                shard_idx: 1,
                remote_offset: MZEC_HEADER_LEN as u64,
                dst_offset: 25,
                len: 25,
            },
            ShardSpan {
                shard_idx: 2,
                remote_offset: MZEC_HEADER_LEN as u64,
                dst_offset: 50,
                len: 25,
            },
            ShardSpan {
                shard_idx: 3,
                remote_offset: MZEC_HEADER_LEN as u64,
                dst_offset: 75,
                len: 25,
            },
        ];

        // All healthy: zero fetches, zero copies.
        let mut fetches = 0usize;
        let none = recover_missing_spans_on_cpu(&prot, 100, &spans, &[true; 4], |_| {
            fetches += 1;
            unreachable!("healthy spans must not fetch shards");
        })
        .unwrap();
        assert!(none.is_empty());
        assert_eq!(fetches, 0);

        // Simulate GPU buffer where healthy spans [0, 2, 3] are already in VRAM and
        // ONLY span 1 failed during direct RDMA.
        let mut gpu_buf = vec![0u8; 100];
        gpu_buf[0..25].copy_from_slice(&payload[0..25]);
        gpu_buf[50..75].copy_from_slice(&payload[50..75]);
        gpu_buf[75..100].copy_from_slice(&payload[75..100]);

        let mut fetched_indices = Vec::new();
        let recovered =
            recover_missing_spans_on_cpu(&prot, 100, &spans, &[true, false, true, true], |idx| {
                fetched_indices.push(idx);
                Ok(encoded[idx].clone())
            })
            .unwrap();
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].shard_idx, 1);
        assert_eq!(recovered[0].dst_offset, 25);
        // Local XOR for group 0 ([0, 1, 4, 5]) must NOT touch group 1 ([2, 3]) or global parity.
        assert!(!fetched_indices.contains(&2));
        assert!(!fetched_indices.contains(&3));

        for r in &recovered {
            gpu_buf[r.dst_offset..r.dst_offset + r.data.len()].copy_from_slice(&r.data);
        }
        assert_eq!(gpu_buf, payload);
    }

    #[test]
    fn partial_cpu_recovery_ec_rs_recovers_only_failed_spans() {
        let prot = ProtectionSpec::Ec {
            k: 3,
            m: 2,
            stripe_unit: 4096,
        };
        let codec = RsCodec::new(3, 2).unwrap();
        let payload: Vec<u8> = (0..60u8).map(|i| i.wrapping_mul(3)).collect();
        let encoded = morze_ec::encode_stripe(&codec, &payload).unwrap();

        let spans = [
            ShardSpan {
                shard_idx: 0,
                remote_offset: MZEC_HEADER_LEN as u64,
                dst_offset: 0,
                len: 20,
            },
            ShardSpan {
                shard_idx: 1,
                remote_offset: MZEC_HEADER_LEN as u64,
                dst_offset: 20,
                len: 20,
            },
            ShardSpan {
                shard_idx: 2,
                remote_offset: MZEC_HEADER_LEN as u64,
                dst_offset: 40,
                len: 20,
            },
        ];

        // Simulate shard 0 and shard 2 failing; shard 1 already resides in VRAM.
        let mut gpu_buf = vec![0xAAu8; 60];
        gpu_buf[20..40].copy_from_slice(&payload[20..40]);

        let recovered =
            recover_missing_spans_on_cpu(&prot, 60, &spans, &[false, true, false], |idx| {
                if idx == 0 || idx == 2 {
                    Err(SnodeClientError::Timeout(50))
                } else {
                    Ok(encoded[idx].clone())
                }
            })
            .unwrap();
        assert_eq!(recovered.len(), 2);
        for r in &recovered {
            gpu_buf[r.dst_offset..r.dst_offset + r.data.len()].copy_from_slice(&r.data);
        }
        assert_eq!(gpu_buf, payload);
    }
}
