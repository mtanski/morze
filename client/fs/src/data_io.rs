//! Direct `snode` data I/O handles (`AppendHandle`, `ReadHandle`), file read/write,
//! tail reconciliation, and mixed-encoding re-encoding.

use cnode::map::{PoolId, ProtectionSpec};
use cnode::ChunkId;
use morze_lfs_proto::model::{AppendCommitMode, FileExtent, FsProtectionSpec, Inode, WriteMode};
use morze_lfs_proto::model::{FsShardId, InodeId};
use morze_lfs_proto::wire::{FsRequest, FsResponse};

use crate::{
    fs_prot_to_snode, is_not_found_snode_err, is_rollover_on_degraded_err, now_ms,
    snode_prot_to_fs, FsClient, FsClientError, DEFAULT_MAX_CHUNK_BYTES,
};

/// Options for opening a fast [`AppendHandle`].
#[derive(Clone, Debug, Default)]
pub struct AppendOpts {
    pub protection: Option<ProtectionSpec>,
    pub commit_mode: Option<AppendCommitMode>,
    pub max_chunk_bytes: Option<u64>,
}

/// Fast append handle that writes directly to `snode` via `OP_POOL_APPEND`.
///
/// In [`AppendCommitMode::OnSealOrRollover`], individual `append` calls perform
/// zero `lfsnode` or `cnode` RPCs; metadata length is committed on `flush_meta`,
/// rollover, or `close`.
pub struct AppendHandle {
    pub path: String,
    pub shard_id: FsShardId,
    pub inode: InodeId,
    pub pool_id: PoolId,
    pub chunk_id: ChunkId,
    pub protection: ProtectionSpec,
    pub fs_protection: FsProtectionSpec,
    pub commit_mode: AppendCommitMode,
    pub max_chunk_bytes: u64,
    pub file_offset: u64,
    pub chunk_offset: u64,
    pub committed_len: u64,
    pub sealed: bool,
}

impl AppendHandle {
    /// Append bytes directly to the active tail chunk on `snode`.
    pub fn append(&mut self, fs: &mut FsClient, data: &[u8]) -> Result<u64, FsClientError> {
        if self.sealed {
            return Err(FsClientError::Fs("append handle is sealed".to_string()));
        }
        if data.is_empty() {
            return Ok(self.file_offset + self.chunk_offset);
        }
        if self.chunk_offset > 0 && self.chunk_offset + data.len() as u64 > self.max_chunk_bytes {
            self.rollover(fs)?;
        }
        let new_len = match fs.snode.append_replicated(
            self.pool_id,
            self.chunk_id,
            self.chunk_offset,
            data,
            &self.protection,
        ) {
            Ok(len) => len,
            Err(err) if is_rollover_on_degraded_err(&err) => {
                let _ = fs.snode.refresh_map();
                self.rollover_on_degraded(fs)?;
                fs.snode.append_replicated(
                    self.pool_id,
                    self.chunk_id,
                    self.chunk_offset,
                    data,
                    &self.protection,
                )?
            }
            Err(err) => return Err(err.into()),
        };
        self.chunk_offset = new_len;
        if self.commit_mode == AppendCommitMode::PerFlush {
            self.flush_meta(fs)?;
        }
        self.file_offset
            .checked_add(self.chunk_offset)
            .ok_or_else(|| FsClientError::Fs("append handle offset overflow".to_string()))
    }

    /// Commit any unpersisted tail length growth to `lfsnode`.
    pub fn flush_meta(&mut self, fs: &mut FsClient) -> Result<u64, FsClientError> {
        if self.chunk_offset > self.committed_len {
            let new_size = self.file_offset + self.chunk_offset;
            match fs.call_shard(
                self.shard_id,
                FsRequest::CommitTailAppend {
                    shard_id: self.shard_id,
                    inode: self.inode,
                    new_size,
                    mtime_ms: now_ms(),
                    client_id: 0,
                    request_id: 0,
                },
            )? {
                FsResponse::CommitTailAppend => {
                    self.committed_len = self.chunk_offset;
                }
                _ => {
                    return Err(FsClientError::UnexpectedReply(
                        "expected CommitTailAppend",
                    ));
                }
            }
        }
        Ok(self.file_offset + self.committed_len)
    }

    /// Flush metadata, seal the active chunk on `snode`, and seal the file on `lfsnode`.
    pub fn close(mut self, fs: &mut FsClient) -> Result<u64, FsClientError> {
        if !self.sealed {
            self.flush_meta(fs)?;
            if self.chunk_offset > 0 {
                fs.snode
                    .seal_replicated(self.pool_id, self.chunk_id, &self.protection)?;
            }
            match fs.call_shard(
                self.shard_id,
                FsRequest::SealFile {
                    shard_id: self.shard_id,
                    inode: self.inode,
                    mtime_ms: now_ms(),
                    client_id: 0,
                    request_id: 0,
                },
            )? {
                FsResponse::SealFile => {
                    self.sealed = true;
                }
                _ => return Err(FsClientError::UnexpectedReply("expected SealFile")),
            }
        }
        Ok(self.file_offset + self.committed_len)
    }

    fn rollover(&mut self, fs: &mut FsClient) -> Result<(), FsClientError> {
        self.flush_meta(fs)?;
        fs.snode
            .seal_replicated(self.pool_id, self.chunk_id, &self.protection)?;
        self.seal_and_open_next_chunk(fs)
    }

    fn rollover_on_degraded(&mut self, fs: &mut FsClient) -> Result<(), FsClientError> {
        if self.chunk_offset > self.committed_len {
            self.flush_meta(fs)?;
        }
        let _ = fs
            .snode
            .seal_replicated(self.pool_id, self.chunk_id, &self.protection);
        self.seal_and_open_next_chunk(fs)
    }

    fn seal_and_open_next_chunk(&mut self, fs: &mut FsClient) -> Result<(), FsClientError> {
        match fs.call_shard(
            self.shard_id,
            FsRequest::SealFile {
                shard_id: self.shard_id,
                inode: self.inode,
                mtime_ms: now_ms(),
                client_id: 0,
                request_id: 0,
            },
        )? {
            FsResponse::SealFile => {}
            _ => return Err(FsClientError::UnexpectedReply("expected SealFile")),
        }

        let new_file_offset = self.file_offset + self.chunk_offset;
        let new_chunk_id = fs.next_chunk_id();
        let extent = FileExtent {
            file_offset: new_file_offset,
            len: 0,
            pool_id: self.pool_id,
            chunk_id: new_chunk_id,
            chunk_offset: 0,
            protection: self.fs_protection.clone(),
            sealed: false,
            shared: false,
        };
        match fs.call_shard(
            self.shard_id,
            FsRequest::CommitRollingAppend {
                shard_id: self.shard_id,
                inode: self.inode,
                extent,
                mtime_ms: now_ms(),
                client_id: 0,
                request_id: 0,
            },
        )? {
            FsResponse::CommitRollingAppend => {
                self.chunk_id = new_chunk_id;
                self.file_offset = new_file_offset;
                self.chunk_offset = 0;
                self.committed_len = 0;
                Ok(())
            }
            _ => Err(FsClientError::UnexpectedReply(
                "expected CommitRollingAppend",
            )),
        }
    }
}

/// Read handle that caches a file's inode metadata and extent list so range
/// reads go directly to `snode` with zero `lfsnode` RPCs per call.
pub struct ReadHandle {
    inode: Inode,
}

impl ReadHandle {
    /// Cached file size in bytes at the time the handle was opened.
    pub fn size(&self) -> u64 {
        self.inode.meta.size
    }

    /// Read up to `len` bytes starting at `offset` directly from `snode` extents.
    pub fn read_at(
        &self,
        fs: &mut FsClient,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>, FsClientError> {
        read_extents_range(fs, &self.inode.extents, self.inode.meta.size, offset, len)
    }

    /// Read up to `dst.len` bytes starting at `offset` directly into caller-owned
    /// registered memory `dst` via pipelined RDMA.
    ///
    /// Performs zero `lfsnode` RPCs per call. Returns `0` if `offset >= self.size()`
    /// or `dst.len == 0`. For automatic host-RAM RDMA with transparent UDP/EC
    /// recovery fallback, use [`Self::read_at`] with [`FsClient::with_rdma`].
    pub fn read_at_into_mr(
        &self,
        fs: &mut FsClient,
        offset: u64,
        dst: morze_snode_client::RemoteMrSlice,
    ) -> Result<usize, FsClientError> {
        if offset >= self.inode.meta.size || dst.len == 0 {
            return Ok(0);
        }
        let end = offset
            .saturating_add(dst.len as u64)
            .min(self.inode.meta.size);
        let mut reqs = Vec::new();
        let mut meta = Vec::new();

        for ext in &self.inode.extents {
            if ext.len == 0 {
                continue;
            }
            let ext_start = ext.file_offset;
            let ext_end = ext.file_offset.checked_add(ext.len).ok_or_else(|| {
                FsClientError::Fs(format!("extent file range overflow for chunk {}", ext.chunk_id))
            })?;
            if ext_end <= offset || ext_start >= end {
                continue;
            }
            let req_start = offset.max(ext_start);
            let req_end = end.min(ext_end);
            let rel_off = req_start - ext_start;
            let chunk_off = ext.chunk_offset.checked_add(rel_off).ok_or_else(|| {
                FsClientError::Fs(format!(
                    "extent chunk offset overflow for chunk {}",
                    ext.chunk_id
                ))
            })?;
            let req_len = (req_end - req_start) as usize;
            let dst_off = req_start - offset;
            let slice_addr = dst.addr.checked_add(dst_off).ok_or_else(|| {
                FsClientError::Fs(format!(
                    "destination MR address overflow for chunk {}",
                    ext.chunk_id
                ))
            })?;
            reqs.push(morze_snode_client::RdmaExtentReadReq {
                pool_id: ext.pool_id,
                chunk_id: ext.chunk_id,
                chunk_offset: chunk_off,
                dst: morze_snode_client::RemoteMrSlice {
                    addr: slice_addr,
                    len: req_len,
                    rkey: dst.rkey,
                },
                protection: fs_prot_to_snode(&ext.protection),
                orig_len_hint: extent_orig_len_hint(ext),
            });
            meta.push((ext.chunk_id, chunk_off, req_len));
        }

        if reqs.is_empty() {
            return Ok(0);
        }
        let outcomes = fs.snode.get_extents_into_mr_pipelined(&reqs)?;
        let mut total_read = 0usize;
        for (outcome, (chunk_id, chunk_off, req_len)) in outcomes.into_iter().zip(meta) {
            let got = match outcome {
                morze_snode_client::RdmaExtentReadOutcome::Complete(n) => n,
                morze_snode_client::RdmaExtentReadOutcome::PartialStriped(_) => {
                    return Err(FsClientError::Snode(
                        morze_snode_client::SnodeClientError::RdmaFallbackRequired(format!(
                            "striped RDMA read partial for chunk {chunk_id}"
                        )),
                    ));
                }
            };
            if got < req_len {
                return Err(FsClientError::Fs(format!(
                    "chunk {chunk_id} too short at offset {chunk_off}: need {req_len}, got {got}",
                )));
            }
            total_read = total_read.checked_add(req_len).ok_or_else(|| {
                FsClientError::Fs("RDMA read total byte count overflow".to_string())
            })?;
        }
        Ok(total_read)
    }
}

/// Return a safe logical chunk length hint for unshared sealed `DataExtent`s
/// starting at `chunk_offset == 0` (skips the `MZEC` header probe RTT).
pub(crate) fn extent_orig_len_hint(ext: &FileExtent) -> Option<u64> {
    (ext.sealed
        && !ext.shared
        && ext.chunk_offset == 0
        && cnode::chunk_kind(ext.chunk_id) == cnode::ChunkKind::DataExtent)
        .then_some(ext.len)
}

pub(crate) fn ensure_replicate_for_append(protection: &ProtectionSpec) -> Result<(), FsClientError> {
    if !matches!(protection, ProtectionSpec::Replicate { .. }) {
        return Err(FsClientError::Fs(format!(
            "open_append only supports replicated protection, got {protection:?}"
        )));
    }
    Ok(())
}

pub(crate) fn validate_tail_protection(
    path: &str,
    requested: Option<&ProtectionSpec>,
    stored: &ProtectionSpec,
) -> Result<(), FsClientError> {
    if let Some(req) = requested {
        if req != stored {
            return Err(FsClientError::Fs(format!(
                "open_append protection mismatch on unsealed tail extent of '{path}': requested {req:?}, stored {stored:?}"
            )));
        }
    }
    ensure_replicate_for_append(stored)
}

pub(crate) fn read_extents_range(
    fs: &mut FsClient,
    extents: &[FileExtent],
    file_size: u64,
    offset: u64,
    len: usize,
) -> Result<Vec<u8>, FsClientError> {
    if offset >= file_size || len == 0 {
        return Ok(Vec::new());
    }
    let end = offset.saturating_add(len as u64).min(file_size);
    let total = crate::async_helpers::checked_file_alloc_len(end - offset)?;
    let mut out = vec![0u8; total];

    for ext in extents {
        if ext.len == 0 {
            continue;
        }
        let ext_start = ext.file_offset;
        let ext_end = ext.file_offset.checked_add(ext.len).ok_or_else(|| {
            FsClientError::Fs(format!("extent file range overflow for chunk {}", ext.chunk_id))
        })?;
        if ext_end <= offset || ext_start >= end {
            continue;
        }
        let req_start = offset.max(ext_start);
        let req_end = end.min(ext_end);
        let rel_off = req_start - ext_start;
        let chunk_off = ext.chunk_offset.checked_add(rel_off).ok_or_else(|| {
            FsClientError::Fs(format!(
                "extent chunk offset overflow for chunk {}",
                ext.chunk_id
            ))
        })?;
        let req_len = (req_end - req_start) as usize;
        let req_len_u32 = u32::try_from(req_len).map_err(|_| {
            FsClientError::Fs(format!("range read length {req_len} exceeds u32::MAX"))
        })?;
        let prot = fs_prot_to_snode(&ext.protection);
        let slice = fs.snode.get_range_protected(
            ext.pool_id,
            ext.chunk_id,
            chunk_off,
            req_len_u32,
            &prot,
        )?;
        if slice.len() < req_len {
            return Err(FsClientError::Fs(format!(
                "chunk {} too short at offset {chunk_off}: need {req_len}, got {}",
                ext.chunk_id,
                slice.len()
            )));
        }
        let dst_start = (req_start - offset) as usize;
        out[dst_start..dst_start + req_len].copy_from_slice(&slice[..req_len]);
    }
    Ok(out)
}

impl FsClient {
    /// Append data to a file as a new immutable rolling chunk written directly
    /// to `snode` using the directory's resolved `default_protection`,
    /// then commit the extent to `lfsnode`.
    pub fn write_append(&mut self, path: &str, data: &[u8]) -> Result<u64, FsClientError> {
        let (shard_id, inode) = self.resolve_path(path)?;
        let cur = match self.call_shard(shard_id, FsRequest::Stat { shard_id, inode })? {
            FsResponse::Stat(ino) => ino,
            _ => return Err(FsClientError::UnexpectedReply("expected Stat")),
        };
        let resolved = match self.call_shard(
            shard_id,
            FsRequest::GetDirSettings {
                shard_id,
                dir: inode,
            },
        )? {
            FsResponse::GetDirSettings(s) => s,
            _ => return Err(FsClientError::UnexpectedReply("expected GetDirSettings")),
        };
        let pool_id = match resolved.pool_id {
            Some(p) => p,
            None => self.root_meta_pool_id()?,
        };
        let prot = fs_prot_to_snode(&resolved.default_protection);
        let fs_prot = snode_prot_to_fs(&prot);
        let chunk_id = self.next_chunk_id();
        if !data.is_empty() {
            match prot {
                ProtectionSpec::Replicate { .. } => {
                    self.snode
                        .append_replicated(pool_id, chunk_id, 0, data, &prot)?;
                    self.snode.seal_replicated(pool_id, chunk_id, &prot)?;
                }
                ProtectionSpec::Ec { .. } | ProtectionSpec::UniformLrc { .. } => {
                    self.snode.put_protected(pool_id, chunk_id, data, &prot)?;
                }
            }
        }

        let extent = FileExtent {
            file_offset: cur.meta.size,
            len: data.len() as u64,
            pool_id,
            chunk_id,
            chunk_offset: 0,
            protection: fs_prot,
            sealed: true,
            shared: false,
        };
        match self.call_shard(
            shard_id,
            FsRequest::CommitRollingAppend {
                shard_id,
                inode,
                extent,
                mtime_ms: now_ms(),
                client_id: 0,
                request_id: 0,
            },
        )? {
            FsResponse::CommitRollingAppend => Ok(cur.meta.size + data.len() as u64),
            _ => Err(FsClientError::UnexpectedReply(
                "expected CommitRollingAppend",
            )),
        }
    }

    /// Open a fast [`AppendHandle`] for direct `OP_POOL_APPEND` writes to `snode`.
    pub fn open_append(
        &mut self,
        path: &str,
        opts: AppendOpts,
    ) -> Result<AppendHandle, FsClientError> {
        let (shard_id, inode) = self.resolve_path(path)?;
        let cur = match self.call_shard(shard_id, FsRequest::Stat { shard_id, inode })? {
            FsResponse::Stat(ino) => ino,
            _ => return Err(FsClientError::UnexpectedReply("expected Stat")),
        };
        let resolved = match self.call_shard(
            shard_id,
            FsRequest::GetDirSettings {
                shard_id,
                dir: inode,
            },
        )? {
            FsResponse::GetDirSettings(s) => s,
            _ => return Err(FsClientError::UnexpectedReply("expected GetDirSettings")),
        };
        let pool_id = match resolved.pool_id {
            Some(p) => p,
            None => self.root_meta_pool_id()?,
        };
        let protection = opts
            .protection
            .unwrap_or_else(|| fs_prot_to_snode(&resolved.default_protection));
        ensure_replicate_for_append(&protection)?;
        let fs_protection = snode_prot_to_fs(&protection);
        let commit_mode = opts.commit_mode.unwrap_or(resolved.commit_mode);
        let max_chunk_bytes = opts
            .max_chunk_bytes
            .or(match resolved.default_write_mode {
                Some(WriteMode::TailAppend { max_chunk_bytes }) => Some(max_chunk_bytes),
                _ => None,
            })
            .unwrap_or(DEFAULT_MAX_CHUNK_BYTES);

        if let Some(tail) = cur.extents.last() {
            if !tail.sealed {
                let stored_prot = fs_prot_to_snode(&tail.protection);
                validate_tail_protection(path, opts.protection.as_ref(), &stored_prot)?;
                let tail_fs_prot = tail.protection.clone();
                let actual_len =
                    match self
                        .snode
                        .get_replicated(tail.pool_id, tail.chunk_id, &stored_prot)
                    {
                        Ok(bytes) => bytes.len() as u64,
                        Err(ref e) if is_not_found_snode_err(e) => 0,
                        Err(e) => return Err(e.into()),
                    };
                let chunk_offset = actual_len.max(tail.len);
                return Ok(AppendHandle {
                    path: path.to_string(),
                    shard_id,
                    inode,
                    pool_id: tail.pool_id,
                    chunk_id: tail.chunk_id,
                    protection: stored_prot,
                    fs_protection: tail_fs_prot,
                    commit_mode,
                    max_chunk_bytes,
                    file_offset: tail.file_offset,
                    chunk_offset,
                    committed_len: tail.len,
                    sealed: false,
                });
            }
        }

        let chunk_id = self.next_chunk_id();
        let extent = FileExtent {
            file_offset: cur.meta.size,
            len: 0,
            pool_id,
            chunk_id,
            chunk_offset: 0,
            protection: fs_protection.clone(),
            sealed: false,
            shared: false,
        };
        match self.call_shard(
            shard_id,
            FsRequest::CommitRollingAppend {
                shard_id,
                inode,
                extent,
                mtime_ms: now_ms(),
                client_id: 0,
                request_id: 0,
            },
        )? {
            FsResponse::CommitRollingAppend => Ok(AppendHandle {
                path: path.to_string(),
                shard_id,
                inode,
                pool_id,
                chunk_id,
                protection,
                fs_protection,
                commit_mode,
                max_chunk_bytes,
                file_offset: cur.meta.size,
                chunk_offset: 0,
                committed_len: 0,
                sealed: false,
            }),
            _ => Err(FsClientError::UnexpectedReply(
                "expected CommitRollingAppend",
            )),
        }
    }

    /// Reconcile an unsealed tail extent whose `snode` chunk grew beyond the
    /// committed `lfsnode` length, then seal the chunk and file.
    pub fn reconcile_open_tail(&mut self, path: &str) -> Result<u64, FsClientError> {
        let (shard_id, inode) = self.resolve_path(path)?;
        let cur = match self.call_shard(shard_id, FsRequest::Stat { shard_id, inode })? {
            FsResponse::Stat(ino) => ino,
            _ => return Err(FsClientError::UnexpectedReply("expected Stat")),
        };
        let Some(tail) = cur.extents.last() else {
            return Ok(cur.meta.size);
        };
        if tail.sealed {
            return Ok(cur.meta.size);
        }
        let prot = fs_prot_to_snode(&tail.protection);
        let actual_len = match self.snode.get_replicated(tail.pool_id, tail.chunk_id, &prot) {
            Ok(bytes) => bytes.len() as u64,
            Err(ref e) if is_not_found_snode_err(e) => 0,
            Err(e) => return Err(e.into()),
        };
        let mut final_size = cur.meta.size;
        if actual_len > tail.len {
            let added = actual_len - tail.len;
            final_size = cur.meta.size + added;
            match self.call_shard(
                shard_id,
                FsRequest::CommitTailAppend {
                    shard_id,
                    inode,
                    new_size: final_size,
                    mtime_ms: now_ms(),
                    client_id: 0,
                    request_id: 0,
                },
            )? {
                FsResponse::CommitTailAppend => {}
                _ => {
                    return Err(FsClientError::UnexpectedReply(
                        "expected CommitTailAppend",
                    ));
                }
            }
        }
        if actual_len > 0 {
            self.snode
                .seal_replicated(tail.pool_id, tail.chunk_id, &prot)?;
        }
        match self.call_shard(
            shard_id,
            FsRequest::SealFile {
                shard_id,
                inode,
                mtime_ms: now_ms(),
                client_id: 0,
                request_id: 0,
            },
        )? {
            FsResponse::SealFile => Ok(final_size),
            _ => Err(FsClientError::UnexpectedReply("expected SealFile")),
        }
    }

    /// Probe the current durable byte length of `ext` on `snode` without
    /// modifying or sealing the chunk. Returns `0` when absent.
    pub fn probe_extent_len(&mut self, ext: &FileExtent) -> Result<u64, FsClientError> {
        let prot = fs_prot_to_snode(&ext.protection);
        match self.snode.get_protected(ext.pool_id, ext.chunk_id, &prot) {
            Ok(bytes) => Ok(bytes.len() as u64),
            Err(ref e) if is_not_found_snode_err(e) => Ok(0),
            Err(e) => Err(e.into()),
        }
    }

    /// Recover an unsealed tail extent by sealing it on `snode`, committing any
    /// length growth, and sealing the file on `lfsnode`.
    pub fn recover_unsealed_tail(&mut self, path: &str) -> Result<u64, FsClientError> {
        let (shard_id, inode_id) = self.resolve_path(path)?;
        let inode = match self.call_shard(
            shard_id,
            FsRequest::Stat {
                shard_id,
                inode: inode_id,
            },
        )? {
            FsResponse::Stat(ino) => ino,
            _ => return Err(FsClientError::UnexpectedReply("expected Stat")),
        };
        let Some(ext) = inode.extents.last() else {
            return Ok(inode.meta.size);
        };
        if ext.sealed {
            return Ok(inode.meta.size);
        }
        let prot = fs_prot_to_snode(&ext.protection);
        let durable_len = match self.snode.seal_replicated(ext.pool_id, ext.chunk_id, &prot) {
            Ok(len) => len,
            Err(ref e) if is_not_found_snode_err(e) => 0,
            Err(e) => return Err(e.into()),
        };
        let recovered_size = ext.file_offset.saturating_add(durable_len);
        if recovered_size > inode.meta.size {
            match self.call_shard(
                shard_id,
                FsRequest::CommitTailAppend {
                    shard_id,
                    inode: inode.id,
                    new_size: recovered_size,
                    mtime_ms: now_ms(),
                    client_id: 0,
                    request_id: 0,
                },
            )? {
                FsResponse::CommitTailAppend => {}
                _ => {
                    return Err(FsClientError::UnexpectedReply(
                        "expected CommitTailAppend",
                    ));
                }
            }
        }
        match self.call_shard(
            shard_id,
            FsRequest::SealFile {
                shard_id,
                inode: inode.id,
                mtime_ms: now_ms(),
                client_id: 0,
                request_id: 0,
            },
        )? {
            FsResponse::SealFile => {}
            _ => return Err(FsClientError::UnexpectedReply("expected SealFile")),
        }
        Ok(recovered_size.max(inode.meta.size))
    }

    /// Open a [`ReadHandle`] caching the file's inode and extent list.
    pub fn open_read(&mut self, path: &str) -> Result<ReadHandle, FsClientError> {
        let inode = self.stat(path)?;
        Ok(ReadHandle { inode })
    }

    /// Convenience wrapper to read a byte range `[offset, offset + len)` from `path`.
    pub fn read_range(
        &mut self,
        path: &str,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>, FsClientError> {
        let handle = self.open_read(path)?;
        handle.read_at(self, offset, len)
    }

    /// Read all extents of a file directly from `snode`.
    pub fn read_file(&mut self, path: &str) -> Result<Vec<u8>, FsClientError> {
        let ino = self.stat(path)?;
        self.read_inode_bytes(path, &ino)
    }

    fn read_inode_bytes(&mut self, path: &str, ino: &Inode) -> Result<Vec<u8>, FsClientError> {
        let mut out = vec![0u8; crate::async_helpers::checked_file_alloc_len(ino.meta.size)?];
        for ext in &ino.extents {
            if ext.len == 0 {
                continue;
            }
            let prot = fs_prot_to_snode(&ext.protection);
            let chunk = self.snode.get_protected(ext.pool_id, ext.chunk_id, &prot)?;
            let start = ext.chunk_offset as usize;
            let end = start.checked_add(ext.len as usize).ok_or_else(|| {
                FsClientError::Fs(format!(
                    "extent range overflow for chunk {} (offset={}, len={})",
                    ext.chunk_id, ext.chunk_offset, ext.len
                ))
            })?;
            if end > chunk.len() {
                return Err(FsClientError::Fs(format!(
                    "chunk {} too short: need {end}, got {}",
                    ext.chunk_id,
                    chunk.len()
                )));
            }
            let dst_start = ext.file_offset as usize;
            let dst_end = dst_start.checked_add(ext.len as usize).ok_or_else(|| {
                FsClientError::Fs(format!(
                    "extent file range overflow for chunk {} (file_offset={}, len={})",
                    ext.chunk_id, ext.file_offset, ext.len
                ))
            })?;
            if dst_end > out.len() {
                return Err(FsClientError::Fs(format!(
                    "extent out of bounds for '{path}': [{dst_start}..{dst_end}) exceeds file size {}",
                    out.len()
                )));
            }
            out[dst_start..dst_end].copy_from_slice(&chunk[start..end]);
        }
        Ok(out)
    }

    /// Read the full file at `path` directly into caller-owned registered memory
    /// `dst` via RDMA.
    ///
    /// Opens a short-lived [`ReadHandle`] and delegates to
    /// [`ReadHandle::read_at_into_mr`]. For automatic host-RAM RDMA with
    /// transparent UDP/EC recovery fallback, use [`Self::read_file`] with
    /// [`Self::with_rdma`].
    pub fn read_file_into_mr(
        &mut self,
        path: &str,
        dst: morze_snode_client::RemoteMrSlice,
    ) -> Result<usize, FsClientError> {
        let handle = self.open_read(path)?;
        handle.read_at_into_mr(self, 0, dst)
    }

    /// Read up to `dst.len` bytes of `path` starting at `offset` directly into
    /// caller-owned registered memory `dst` via RDMA.
    ///
    /// Opens a short-lived [`ReadHandle`] and delegates to
    /// [`ReadHandle::read_at_into_mr`]. For automatic host-RAM RDMA with
    /// transparent UDP/EC recovery fallback, use [`ReadHandle::read_at`] with
    /// [`Self::with_rdma`].
    pub fn read_at_into_mr(
        &mut self,
        path: &str,
        offset: u64,
        dst: morze_snode_client::RemoteMrSlice,
    ) -> Result<usize, FsClientError> {
        let handle = self.open_read(path)?;
        handle.read_at_into_mr(self, offset, dst)
    }

    /// Re-encode a sealed file in-place to `target_protection`:
    /// 1. Stat the file and verify all existing extents are sealed.
    /// 2. Read the file's logical bytes from `snode`.
    /// 3. Write a new chunk under `target_protection` via `put_protected`
    ///    (resolving mixed-pool `encoding_id` via `Pool::encoding_id_for`).
    /// 4. Atomically swap extents via `FsRequest::ReplaceExtents` on `lfsnode`.
    /// 5. Record and delete replaced old extents via `gc_replaced_extents` only
    ///    after the swap commits (rolling back the new chunk on swap failure).
    pub fn reencode_file(
        &mut self,
        path: &str,
        target_protection: ProtectionSpec,
    ) -> Result<(), FsClientError> {
        let (shard_id, inode) = self.resolve_path(path)?;
        let cur = match self.call_shard(shard_id, FsRequest::Stat { shard_id, inode })? {
            FsResponse::Stat(ino) => ino,
            _ => return Err(FsClientError::UnexpectedReply("expected Stat")),
        };
        if cur.extents.iter().any(|e| !e.sealed) {
            return Err(FsClientError::Fs(format!(
                "cannot reencode {path}: file has unsealed extent(s)"
            )));
        }

        let pool_id = if let Some(ext) = cur.extents.first() {
            ext.pool_id
        } else {
            let resolved = match self.call_shard(
                shard_id,
                FsRequest::GetDirSettings {
                    shard_id,
                    dir: inode,
                },
            )? {
                FsResponse::GetDirSettings(s) => s,
                _ => return Err(FsClientError::UnexpectedReply("expected GetDirSettings")),
            };
            match resolved.pool_id {
                Some(p) => p,
                None => self.root_meta_pool_id()?,
            }
        };

        let data = self.read_inode_bytes(path, &cur)?;

        // Ensure snode client has the latest pool encoding table before writing.
        if let Some(pool) = self.snode.map().pools.get(&pool_id) {
            if pool.encoding_id_for(&target_protection).is_none() {
                let _ = self.snode.refresh_map();
            }
        } else {
            let _ = self.snode.refresh_map();
        }

        let new_chunk_id = match target_protection {
            ProtectionSpec::Ec { .. } | ProtectionSpec::UniformLrc { .. } => {
                self.next_cold_pack_chunk_id()
            }
            ProtectionSpec::Replicate { .. } => self.next_chunk_id(),
        };
        let new_extents = if !data.is_empty() {
            self.snode
                .put_protected(pool_id, new_chunk_id, &data, &target_protection)?;
            vec![FileExtent {
                file_offset: 0,
                len: data.len() as u64,
                pool_id,
                chunk_id: new_chunk_id,
                chunk_offset: 0,
                protection: snode_prot_to_fs(&target_protection),
                sealed: true,
                shared: false,
            }]
        } else {
            Vec::new()
        };

        let old_extents = match self.call_shard(
            shard_id,
            FsRequest::ReplaceExtents {
                shard_id,
                inode,
                expected_extents_len: cur.extents.len(),
                new_extents,
                now_ms: now_ms(),
                client_id: 0,
                request_id: 0,
            },
        ) {
            Ok(FsResponse::ReplaceExtents(old)) => old,
            Ok(_) => {
                if !data.is_empty() {
                    let _ = self
                        .snode
                        .delete_protected(pool_id, new_chunk_id, &target_protection);
                }
                return Err(FsClientError::UnexpectedReply("expected ReplaceExtents"));
            }
            Err(e) => {
                if !data.is_empty() && crate::async_helpers::is_definitive_reject(&e) {
                    let _ = self
                        .snode
                        .delete_protected(pool_id, new_chunk_id, &target_protection);
                }
                return Err(e);
            }
        };

        self.gc_replaced_extents(&old_extents)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn open_append_tail_protection_rejects_mismatch_and_ec() {
        let rep32 = ProtectionSpec::Replicate { n: 3, w: 2 };
        let rep33 = ProtectionSpec::Replicate { n: 3, w: 3 };
        let ec42 = ProtectionSpec::Ec {
            k: 4,
            m: 2,
            stripe_unit: 4096,
        };

        assert!(validate_tail_protection("/f", None, &rep32).is_ok());
        assert!(validate_tail_protection("/f", Some(&rep32), &rep32).is_ok());
        let mismatch = validate_tail_protection("/f", Some(&rep33), &rep32).unwrap_err();
        assert!(
            matches!(mismatch, FsClientError::Fs(ref msg) if msg.contains("protection mismatch")),
            "unexpected error: {mismatch:?}"
        );
        assert!(validate_tail_protection("/f", Some(&ec42), &rep32).is_err());
        assert!(validate_tail_protection("/f", None, &ec42).is_err());
    }
}
