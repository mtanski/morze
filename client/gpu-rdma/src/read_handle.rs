//! Cached GPU read handle and pipelined multi-extent GPU read helpers.

use cnode::map::ProtectionSpec;
use morze_fs_client::{FsClient, FsClientError};
use morze_lfs_proto::model::{FileExtent, Inode};
use morze_snode_client::{RdmaExtentReadOutcome, RdmaExtentReadReq, RemoteMrSlice};

use crate::clients::{
    copy_host_to_gpu_chunked, fs_prot_to_snode, recover_partial_striped_to_gpu, GpuFsClient,
};
use crate::cuda::{CudaDriver, PinnedHostBuffer, MAX_GPU_STAGE_BYTES};
use crate::pool::GpuRegistrationKind;
use crate::{is_gpu_fallback_eligible, GpuRdmaError};

pub(crate) enum ExtentMrReadResult {
    Complete(usize),
    Fallback(GpuRdmaError),
    Fatal(GpuRdmaError),
}

pub(crate) fn is_sealed_inode(inode: &Inode) -> bool {
    !inode.extents.is_empty() && inode.extents.iter().all(|e| e.sealed)
}

pub(crate) fn extent_orig_len_hint(ext: &FileExtent) -> Option<u64> {
    (ext.sealed
        && !ext.shared
        && ext.chunk_offset == 0
        && cnode::chunk_kind(ext.chunk_id) == cnode::ChunkKind::DataExtent)
        .then_some(ext.len)
}

/// Read overlapping extents of `inode` into GPU VRAM `[dev_ptr, dev_ptr + len)`
/// using a single pipelined `get_extents_into_mr_pipelined` call, running
/// partial-span CPU recovery on any degraded EC/ULRC extent without
/// overwriting healthy shards already DMA'd into VRAM.
#[allow(clippy::too_many_arguments)]
pub(crate) unsafe fn read_extents_into_gpu_mr(
    fs: &mut FsClient,
    cuda: &CudaDriver,
    staging: &mut PinnedHostBuffer,
    inode: &Inode,
    offset: u64,
    len: usize,
    dev_ptr: u64,
    rkey: u32,
    cuda_stream: u64,
) -> ExtentMrReadResult {
    let file_size = inode.meta.size;
    if offset >= file_size || len == 0 {
        return ExtentMrReadResult::Complete(0);
    }
    let end = offset.saturating_add(len as u64).min(file_size);
    let mut reqs = Vec::new();
    let mut meta: Vec<(cnode::ChunkId, u64, u64, usize, ProtectionSpec)> = Vec::new();

    for ext in &inode.extents {
        if ext.len == 0 {
            continue;
        }
        let ext_start = ext.file_offset;
        let ext_end = match ext.file_offset.checked_add(ext.len) {
            Some(v) => v,
            None => {
                return ExtentMrReadResult::Fatal(
                    FsClientError::Fs(format!(
                        "extent file range overflow for chunk {}",
                        ext.chunk_id
                    ))
                    .into(),
                );
            }
        };
        if ext_end <= offset || ext_start >= end {
            continue;
        }
        let req_start = offset.max(ext_start);
        let req_end = end.min(ext_end);
        let rel_off = req_start - ext_start;
        let chunk_off = match ext.chunk_offset.checked_add(rel_off) {
            Some(v) => v,
            None => {
                return ExtentMrReadResult::Fatal(
                    FsClientError::Fs(format!(
                        "extent chunk offset overflow for chunk {}",
                        ext.chunk_id
                    ))
                    .into(),
                );
            }
        };
        let req_len = (req_end - req_start) as usize;
        let dst_off = req_start - offset;
        let slice_addr = match dev_ptr.checked_add(dst_off) {
            Some(v) => v,
            None => {
                return ExtentMrReadResult::Fatal(
                    FsClientError::Fs(format!(
                        "destination MR address overflow for chunk {}",
                        ext.chunk_id
                    ))
                    .into(),
                );
            }
        };
        let prot = fs_prot_to_snode(&ext.protection);
        reqs.push(RdmaExtentReadReq {
            pool_id: ext.pool_id,
            chunk_id: ext.chunk_id,
            chunk_offset: chunk_off,
            dst: RemoteMrSlice {
                addr: slice_addr,
                len: req_len,
                rkey,
            },
            protection: prot,
            orig_len_hint: extent_orig_len_hint(ext),
        });
        meta.push((ext.chunk_id, ext.pool_id as u64, chunk_off, req_len, prot));
    }

    if reqs.is_empty() {
        return ExtentMrReadResult::Complete(0);
    }

    let outcomes = match fs.snode_mut().get_extents_into_mr_pipelined(&reqs) {
        Ok(o) => o,
        Err(err) if is_gpu_fallback_eligible(&err) => {
            return ExtentMrReadResult::Fallback(err.into());
        }
        Err(err) => return ExtentMrReadResult::Fatal(err.into()),
    };

    let mut total_read = 0usize;
    for ((outcome, req), (chunk_id, pool_id_u64, chunk_off, req_len, prot)) in
        outcomes.into_iter().zip(reqs.iter()).zip(meta.into_iter())
    {
        let got = match outcome {
            RdmaExtentReadOutcome::Complete(n) => n,
            RdmaExtentReadOutcome::PartialStriped(partial) => {
                match recover_partial_striped_to_gpu(
                    fs.snode_mut(),
                    cuda,
                    staging,
                    &prot,
                    pool_id_u64 as cnode::map::PoolId,
                    chunk_id,
                    req.dst.addr,
                    req_len,
                    partial,
                    cuda_stream,
                ) {
                    Ok(n) => n,
                    Err(err) => return ExtentMrReadResult::Fatal(err),
                }
            }
        };
        if got < req_len {
            return ExtentMrReadResult::Fatal(
                FsClientError::Fs(format!(
                    "chunk {chunk_id} too short at offset {chunk_off}: need {req_len}, got {got}"
                ))
                .into(),
            );
        }
        total_read = match total_read.checked_add(req_len) {
            Some(v) => v,
            None => {
                return ExtentMrReadResult::Fatal(
                    FsClientError::Fs("RDMA read total byte count overflow".into()).into(),
                );
            }
        };
    }
    ExtentMrReadResult::Complete(total_read)
}

#[allow(clippy::too_many_arguments)]
pub(crate) unsafe fn read_inode_range_host_staged(
    fs: &mut FsClient,
    cuda: &CudaDriver,
    staging: &mut PinnedHostBuffer,
    inode: &Inode,
    offset: u64,
    max_read: Option<usize>,
    dev_ptr: u64,
    len: usize,
    cuda_stream: u64,
) -> Result<usize, GpuRdmaError> {
    let file_size = inode.meta.size;
    let end = match max_read {
        Some(limit) => offset.saturating_add(limit as u64).min(file_size),
        None => file_size,
    };
    if offset >= end {
        return Ok(0);
    }
    let total = usize::try_from(end - offset)
        .map_err(|_| GpuRdmaError::InvalidArgument("read length overflows usize".into()))?;
    if total > len {
        return Err(GpuRdmaError::BufferTooSmall {
            needed: total,
            actual: len,
        });
    }
    let mut read_off = 0usize;
    while read_off < total {
        let chunk_len = (total - read_off).min(MAX_GPU_STAGE_BYTES);
        let req_start = offset + read_off as u64;
        let req_end = req_start + chunk_len as u64;
        let mut buf = vec![0u8; chunk_len];
        for ext in &inode.extents {
            if ext.len == 0 {
                continue;
            }
            let ext_start = ext.file_offset;
            let ext_end = ext.file_offset.checked_add(ext.len).ok_or_else(|| {
                FsClientError::Fs(format!(
                    "extent file range overflow for chunk {}",
                    ext.chunk_id
                ))
            })?;
            if ext_end <= req_start || ext_start >= req_end {
                continue;
            }
            let s_start = req_start.max(ext_start);
            let s_end = req_end.min(ext_end);
            let rel_off = s_start - ext_start;
            let chunk_off = ext.chunk_offset.checked_add(rel_off).ok_or_else(|| {
                FsClientError::Fs(format!(
                    "extent chunk offset overflow for chunk {}",
                    ext.chunk_id
                ))
            })?;
            let s_len = (s_end - s_start) as usize;
            let s_len_u32 = u32::try_from(s_len).map_err(|_| {
                FsClientError::Fs(format!("range read length {s_len} exceeds u32::MAX"))
            })?;
            let prot = fs_prot_to_snode(&ext.protection);
            let slice = fs.snode_mut().get_range_protected(
                ext.pool_id,
                ext.chunk_id,
                chunk_off,
                s_len_u32,
                &prot,
            )?;
            if slice.len() < s_len {
                return Err(FsClientError::Fs(format!(
                    "chunk {} too short at offset {chunk_off}: need {s_len}, got {}",
                    ext.chunk_id,
                    slice.len()
                ))
                .into());
            }
            let dst_start = (s_start - req_start) as usize;
            buf[dst_start..dst_start + s_len].copy_from_slice(&slice[..s_len]);
        }
        let end_off = read_off
            .checked_add(buf.len())
            .ok_or_else(|| GpuRdmaError::InvalidArgument("staged read offset overflow".into()))?;
        if end_off > len {
            return Err(GpuRdmaError::BufferTooSmall {
                needed: end_off,
                actual: len,
            });
        }
        copy_host_to_gpu_chunked(cuda, staging, dev_ptr + read_off as u64, &buf, cuda_stream)?;
        read_off = end_off;
    }
    Ok(read_off)
}

/// Cached read handle for a file that issues zero `lfsnode` metadata RPCs on
/// repeated GPU reads.
pub struct GpuReadHandle {
    inode: Inode,
}

impl GpuReadHandle {
    pub(crate) fn new(inode: Inode) -> Self {
        Self { inode }
    }

    /// Cached file size in bytes at the time the handle was opened.
    pub fn size(&self) -> u64 {
        self.inode.meta.size
    }

    /// Cached extent list for the file.
    pub fn extents(&self) -> &[FileExtent] {
        &self.inode.extents
    }

    /// Read up to `len` bytes starting at `offset` into GPU VRAM
    /// `[dev_ptr, dev_ptr + len)` with zero `lfsnode` RPCs.
    ///
    /// # Safety
    /// `dev_ptr` must reference at least `len` writable CUDA device bytes.
    pub unsafe fn read_at_into_gpu(
        &self,
        client: &mut GpuFsClient,
        offset: u64,
        dev_ptr: u64,
        len: usize,
        cuda_stream: u64,
    ) -> Result<(usize, GpuRegistrationKind), GpuRdmaError> {
        client.read_inode_into_gpu(
            &self.inode,
            offset,
            Some(len),
            dev_ptr,
            len,
            cuda_stream,
            "GpuReadHandle::read_at_into_gpu",
        )
    }
}
