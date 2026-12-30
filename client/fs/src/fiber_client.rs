//! Straight-line filesystem client handle executed inside a
//! [`crate::fiber::FiberFsReactor`] fiber, driving the shared sans-IO
//! [`crate::fs_machine`] state machines.

use std::cell::RefCell;
use std::rc::Rc;

use cnode::map::{PoolId, ProtectionSpec};
use cnode::ChunkId;
use morze_cnode_client::{CnodeOp, CnodeOutcome};
use morze_lfs_proto::model::{
    DirEntry, DirSettings, FileExtent, FsShardId, Inode, InodeId, InodeMeta, ResolvedDirSettings,
};
use morze_lfs_proto::wire::{FsRequest, FsResponse, LfsNodeInfo};
use morze_snode_client::{AsyncSnodeOutcome, FiberSnodeHandle, SnodeClientError};
use reactor::fiber::GenericFiberApi;

use crate::async_helpers::{is_stale_epoch_snode, FsSharedRouting};
use crate::fiber::{FsFiberOp, FsFiberOutcome};
use crate::fs_machine::{
    CallShardMachine, DiscoverNodesMachine, FsMachine, FsNeed, FsResume, FsSnodeOp, FsSnodeResult,
    FsStep, GcReplacedExtentsMachine, ReadFileMachine, ReadRangeMachine, ReaddirMachine,
    ResolveParentMachine, ResolvePathMachine, WriteFileMachine,
};
use crate::shard_ops::shard_key;
use crate::{
    fs_prot_to_snode, now_ms, snode_prot_to_fs, split_path, FsClientError, ROOT_INODE_ID,
    ROOT_SHARD_ID,
};

fn unwrap_snode_outcome(r: FsFiberOutcome) -> Option<AsyncSnodeOutcome> {
    match r {
        FsFiberOutcome::Snode(o) => Some(o),
        _ => None,
    }
}

/// Non-blocking straight-line filesystem client handle usable inside a
/// [`crate::fiber::FiberFsReactor`] fiber.
pub struct FiberFsClient<'a, 'b> {
    api: &'a mut GenericFiberApi<'b, FsFiberOp, FsFiberOutcome>,
    routing: Rc<RefCell<FsSharedRouting>>,
}

impl<'a, 'b> FiberFsClient<'a, 'b> {
    pub(crate) fn new(
        api: &'a mut GenericFiberApi<'b, FsFiberOp, FsFiberOutcome>,
        routing: Rc<RefCell<FsSharedRouting>>,
    ) -> Self {
        Self { api, routing }
    }

    fn run_machine<T, M: FsMachine<T>>(&mut self, mut machine: M) -> Result<T, FsClientError> {
        let mut step = {
            let mut r = self.routing.borrow_mut();
            machine.start(&mut r)
        };
        loop {
            match step {
                FsStep::Done(res) => return res,
                FsStep::Need(need) => {
                    let resume = match need {
                        FsNeed::Cnode(op) => match self.api.yield_op(FsFiberOp::Cnode(op)) {
                            FsFiberOutcome::Cnode(o) => FsResume::Cnode(o),
                            _ => return Err(FsClientError::UnexpectedReply("expected Cnode outcome")),
                        },
                        FsNeed::Snode(op) => FsResume::Snode(self.exec_snode_op(op)),
                        FsNeed::Lfs { addr, op, payload } => {
                            match self.api.yield_op(FsFiberOp::Lfs { addr, op, payload }) {
                                FsFiberOutcome::Lfs(res) => FsResume::Lfs(res),
                                _ => return Err(FsClientError::UnexpectedReply("expected Lfs outcome")),
                            }
                        }
                        FsNeed::RefreshSnodeMap => {
                            let _ = self.refresh_snode_map();
                            FsResume::MapRefreshed
                        }
                        FsNeed::EnsurePoolEncoding { pool_id, prot } => {
                            self.ensure_pool_encoding(pool_id, prot);
                            FsResume::PoolEncodingChecked
                        }
                    };
                    let mut r = self.routing.borrow_mut();
                    step = machine.resume(resume, &mut r);
                }
            }
        }
    }

    fn exec_snode_op(&mut self, op: FsSnodeOp) -> FsSnodeResult {
        let mut h = self.snode_handle();
        let res = match op {
            FsSnodeOp::GetProtected {
                pool_id,
                chunk_id,
                prot,
            } => h.get_protected(pool_id, chunk_id, prot).map(FsSnodeResult::Bytes),
            FsSnodeOp::GetRangeProtected {
                pool_id,
                chunk_id,
                offset,
                len,
                prot,
            } => h
                .get_range_protected(pool_id, chunk_id, offset, len, prot)
                .map(FsSnodeResult::Bytes),
            FsSnodeOp::PutProtected {
                pool_id,
                chunk_id,
                data,
                prot,
            } => h
                .put_protected(pool_id, chunk_id, data, prot)
                .map(|_| FsSnodeResult::PutOk),
            FsSnodeOp::DeleteProtected {
                pool_id,
                chunk_id,
                prot,
            } => h
                .delete_protected(pool_id, chunk_id, prot)
                .map(|_| FsSnodeResult::DeleteOk),
        };
        res.unwrap_or_else(FsSnodeResult::Error)
    }

    fn cnode_call(&mut self, op: CnodeOp) -> Result<CnodeOutcome, FsClientError> {
        match self.api.yield_op(FsFiberOp::Cnode(op)) {
            FsFiberOutcome::Cnode(CnodeOutcome::Error(e)) => Err(e.into()),
            FsFiberOutcome::Cnode(o) => Ok(o),
            _ => Err(FsClientError::UnexpectedReply("expected Cnode outcome")),
        }
    }

    fn snode_handle(&mut self) -> FiberSnodeHandle<'_, 'b, FsFiberOp, FsFiberOutcome> {
        FiberSnodeHandle::new(self.api, FsFiberOp::Snode, unwrap_snode_outcome)
    }

    /// Refresh the shared `snode` [`cnode::map::ClusterMap`] from `cnode`.
    pub fn refresh_snode_map(&mut self) -> Result<u64, FsClientError> {
        let map = match self.cnode_call(CnodeOp::GetMap { since_epoch: 0 })? {
            CnodeOutcome::Map(m) => m,
            _ => return Err(FsClientError::UnexpectedReply("expected Map")),
        };
        let epoch = map.map_epoch;
        let _ = self.api.yield_op(FsFiberOp::RefreshSnodeMap { map });
        Ok(epoch)
    }

    /// Discover registered `lfsnode` servers from `cnode` KV prefix `fs/nodes/`.
    pub fn discover_nodes(&mut self) -> Result<Vec<LfsNodeInfo>, FsClientError> {
        self.run_machine(DiscoverNodesMachine::new())
    }

    fn call_shard(
        &mut self,
        shard_id: FsShardId,
        req: FsRequest,
    ) -> Result<FsResponse, FsClientError> {
        self.run_machine(CallShardMachine::new(shard_id, req))
    }

    fn root_meta_pool_id(&mut self) -> Result<PoolId, FsClientError> {
        let entry = match self.cnode_call(CnodeOp::KvGet {
            key: shard_key(ROOT_SHARD_ID),
        })? {
            CnodeOutcome::KvGet(v) => v,
            _ => return Err(FsClientError::UnexpectedReply("expected KvGet")),
        };
        let (_, entry) =
            entry.ok_or_else(|| FsClientError::Fs("root shard not initialized".to_string()))?;
        let rec = morze_lfs_proto::disk_codec::decode_shard_record_packed(&entry.value)
            .map_err(FsClientError::Fs)?;
        Ok(rec.meta_pool_id)
    }

    /// Resolve `path` to `(parent_shard, parent_inode, leaf_name)`.
    pub fn resolve_parent(
        &mut self,
        path: &str,
    ) -> Result<(FsShardId, InodeId, String), FsClientError> {
        self.run_machine(ResolveParentMachine::new(path))
    }

    /// Resolve `path` to `(shard_id, inode_id)`.
    pub fn resolve_path(&mut self, path: &str) -> Result<(FsShardId, InodeId), FsClientError> {
        self.run_machine(ResolvePathMachine::new(path))
    }

    /// Look up a single child entry under `(shard_id, parent)`.
    pub fn lookup_entry(
        &mut self,
        shard_id: FsShardId,
        parent: InodeId,
        name: &str,
    ) -> Result<Option<DirEntry>, FsClientError> {
        let req = FsRequest::Lookup {
            shard_id,
            parent,
            name: name.to_string(),
        };
        match self.call_shard(shard_id, req)? {
            FsResponse::Lookup(entry) => Ok(entry),
            _ => Err(FsClientError::UnexpectedReply("expected Lookup")),
        }
    }

    /// Look up `path` and return its [`DirEntry`] if present.
    pub fn lookup(&mut self, path: &str) -> Result<Option<DirEntry>, FsClientError> {
        if split_path(path)?.is_empty() {
            return Ok(Some(DirEntry::Inode(ROOT_INODE_ID)));
        }
        let (shard_id, parent, name) = self.resolve_parent(path)?;
        self.lookup_entry(shard_id, parent, &name)
    }

    /// Return the full [`Inode`] metadata for `path`.
    pub fn stat(&mut self, path: &str) -> Result<Inode, FsClientError> {
        let (shard_id, inode) = self.resolve_path(path)?;
        match self.call_shard(shard_id, FsRequest::Stat { shard_id, inode })? {
            FsResponse::Stat(ino) => Ok(ino),
            _ => Err(FsClientError::UnexpectedReply("expected Stat")),
        }
    }

    /// Create a directory with optional inheritable [`DirSettings`].
    pub fn mkdir(
        &mut self,
        path: &str,
        settings: Option<DirSettings>,
    ) -> Result<InodeId, FsClientError> {
        let (shard_id, parent, name) = self.resolve_parent(path)?;
        let req = FsRequest::Mkdir {
            shard_id,
            parent,
            name,
            meta: InodeMeta::new(0, 0, 0o755, now_ms()),
            settings,
            client_id: 0,
            request_id: 0,
        };
        match self.call_shard(shard_id, req)? {
            FsResponse::Mkdir(id) => Ok(id),
            _ => Err(FsClientError::UnexpectedReply("expected Mkdir")),
        }
    }

    /// Create a file with optional initial [`DirSettings`].
    pub fn create(
        &mut self,
        path: &str,
        settings: Option<DirSettings>,
    ) -> Result<InodeId, FsClientError> {
        let (shard_id, parent, name) = self.resolve_parent(path)?;
        let ts = now_ms();
        let req = FsRequest::Create {
            shard_id,
            parent,
            name,
            meta: InodeMeta::new(0, 0, 0o644, ts),
            now_ms: ts,
            client_id: 0,
            request_id: 0,
        };
        let id = match self.call_shard(shard_id, req)? {
            FsResponse::Create(id) => id,
            _ => return Err(FsClientError::UnexpectedReply("expected Create")),
        };
        if let Some(s) = settings {
            let sreq = FsRequest::SetDirSettings {
                shard_id,
                dir: id,
                settings: s,
                client_id: 0,
                request_id: 0,
            };
            match self.call_shard(shard_id, sreq)? {
                FsResponse::SetDirSettings => {}
                _ => return Err(FsClientError::UnexpectedReply("expected SetDirSettings")),
            }
        }
        Ok(id)
    }

    /// List all entries in `path`, enforcing strictly monotonic pagination cursors.
    pub fn readdir(&mut self, path: &str) -> Result<Vec<(String, DirEntry)>, FsClientError> {
        self.run_machine(ReaddirMachine::new(path))
    }

    /// Unlink a directory entry and return any orphaned chunk IDs ready for GC.
    pub fn unlink(&mut self, path: &str) -> Result<Vec<ChunkId>, FsClientError> {
        let (shard_id, parent, name) = self.resolve_parent(path)?;
        let req = FsRequest::Unlink {
            shard_id,
            parent,
            name,
            client_id: 0,
            request_id: 0,
        };
        match self.call_shard(shard_id, req)? {
            FsResponse::Unlink(chunks) => Ok(chunks),
            _ => Err(FsClientError::UnexpectedReply("expected Unlink")),
        }
    }

    /// Remove an empty directory.
    pub fn rmdir(&mut self, path: &str) -> Result<(), FsClientError> {
        let (shard_id, parent, name) = self.resolve_parent(path)?;
        let req = FsRequest::Rmdir {
            shard_id,
            parent,
            name,
            client_id: 0,
            request_id: 0,
        };
        match self.call_shard(shard_id, req)? {
            FsResponse::Rmdir => Ok(()),
            _ => Err(FsClientError::UnexpectedReply("expected Rmdir")),
        }
    }

    /// Atomically rename `src` to `dst` within a single shard, GC-ing replaced extents.
    pub fn rename(&mut self, src: &str, dst: &str) -> Result<(), FsClientError> {
        let (src_shard, old_parent, old_name) = self.resolve_parent(src)?;
        let (dst_shard, new_parent, new_name) = self.resolve_parent(dst)?;
        if src_shard != dst_shard {
            return Err(FsClientError::CrossShardRename);
        }
        let req = FsRequest::Rename {
            shard_id: src_shard,
            old_parent,
            old_name,
            new_parent,
            new_name,
            client_id: 0,
            request_id: 0,
        };
        match self.call_shard(src_shard, req)? {
            FsResponse::Rename(replaced) => {
                let _ = self.run_machine(GcReplacedExtentsMachine::from_extents(&replaced)?)?;
                Ok(())
            }
            _ => Err(FsClientError::UnexpectedReply("expected Rename")),
        }
    }

    /// Create a copy-on-write reflink at `dst` sharing extents with `src`.
    pub fn reflink(
        &mut self,
        src: &str,
        dst: &str,
        src_offset: u64,
        len: Option<u64>,
    ) -> Result<InodeId, FsClientError> {
        let (src_shard, src_inode) = self.resolve_path(src)?;
        let (dst_shard, dst_parent, dst_name) = self.resolve_parent(dst)?;
        let ts = now_ms();
        if src_shard == dst_shard {
            let req = FsRequest::Reflink {
                shard_id: src_shard,
                src_inode,
                dst_parent,
                dst_name,
                src_offset,
                len,
                now_ms: ts,
                client_id: 0,
                request_id: 0,
            };
            match self.call_shard(src_shard, req)? {
                FsResponse::Reflink(id) => Ok(id),
                _ => Err(FsClientError::UnexpectedReply("expected Reflink")),
            }
        } else {
            let mreq = FsRequest::MarkExtentsShared {
                shard_id: src_shard,
                inode: src_inode,
                now_ms: ts,
                client_id: 0,
                request_id: 0,
            };
            let src_ino = match self.call_shard(src_shard, mreq)? {
                FsResponse::MarkExtentsShared(ino) => ino,
                _ => return Err(FsClientError::UnexpectedReply("expected MarkExtentsShared")),
            };
            let (extents, slice_len, _) = morze_lfs_proto::slice_extents_for_reflink(
                &src_ino.extents,
                src_ino.meta.size,
                src_offset,
                len,
            )
            .map_err(FsClientError::Fs)?;
            let mut meta = InodeMeta::new(src_ino.meta.uid, src_ino.meta.gid, src_ino.meta.mode, ts);
            meta.size = slice_len;
            let creq = FsRequest::CreateReflink {
                shard_id: dst_shard,
                parent: dst_parent,
                name: dst_name,
                meta,
                extents,
                now_ms: ts,
                client_id: 0,
                request_id: 0,
            };
            match self.call_shard(dst_shard, creq)? {
                FsResponse::CreateReflink(id) => Ok(id),
                _ => Err(FsClientError::UnexpectedReply("expected CreateReflink")),
            }
        }
    }

    /// Seal `path` so no further tail appends are accepted.
    pub fn seal_file(&mut self, path: &str) -> Result<(), FsClientError> {
        let (shard_id, inode) = self.resolve_path(path)?;
        let req = FsRequest::SealFile {
            shard_id,
            inode,
            mtime_ms: now_ms(),
            client_id: 0,
            request_id: 0,
        };
        match self.call_shard(shard_id, req)? {
            FsResponse::SealFile => Ok(()),
            _ => Err(FsClientError::UnexpectedReply("expected SealFile")),
        }
    }

    /// Fetch effective inherited [`ResolvedDirSettings`] for `path`.
    pub fn get_dir_settings(&mut self, path: &str) -> Result<ResolvedDirSettings, FsClientError> {
        let (shard_id, dir) = self.resolve_path(path)?;
        match self.call_shard(shard_id, FsRequest::GetDirSettings { shard_id, dir })? {
            FsResponse::GetDirSettings(s) => Ok(s),
            _ => Err(FsClientError::UnexpectedReply("expected GetDirSettings")),
        }
    }

    /// Update sparse [`DirSettings`] on a directory or file inode.
    pub fn set_dir_settings(
        &mut self,
        path: &str,
        settings: DirSettings,
    ) -> Result<(), FsClientError> {
        let (shard_id, dir) = self.resolve_path(path)?;
        let req = FsRequest::SetDirSettings {
            shard_id,
            dir,
            settings,
            client_id: 0,
            request_id: 0,
        };
        match self.call_shard(shard_id, req)? {
            FsResponse::SetDirSettings => Ok(()),
            _ => Err(FsClientError::UnexpectedReply("expected SetDirSettings")),
        }
    }

    fn with_snode_retry<T>(
        &mut self,
        mut f: impl FnMut(&mut FiberSnodeHandle<'_, 'b, FsFiberOp, FsFiberOutcome>) -> Result<T, SnodeClientError>,
    ) -> Result<T, SnodeClientError> {
        let mut h = self.snode_handle();
        let res = f(&mut h);
        drop(h);
        match res {
            Err(ref err) if is_stale_epoch_snode(err) => {
                let _ = self.refresh_snode_map();
                let mut h = self.snode_handle();
                f(&mut h)
            }
            other => other,
        }
    }

    fn ensure_pool_encoding(&mut self, pool_id: PoolId, prot: ProtectionSpec) {
        if !matches!(
            self.api.yield_op(FsFiberOp::HasPoolEncoding { pool_id, prot }),
            FsFiberOutcome::PoolEncoding(true)
        ) {
            let _ = self.refresh_snode_map();
        }
    }

    /// Read all extents of `path` directly from `snode` (`Replicate`, `Ec`, or `UniformLrc`).
    pub fn read_file(&mut self, path: &str) -> Result<Vec<u8>, FsClientError> {
        self.run_machine(ReadFileMachine::new(path))
    }

    /// Read byte range `[offset, offset + len)` from `path` directly from `snode`
    /// (`Replicate`, `Ec`, or `UniformLrc`).
    pub fn read_range(
        &mut self,
        path: &str,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>, FsClientError> {
        self.run_machine(ReadRangeMachine::new(path, offset, len))
    }

    /// Write `data` to `path` as a sealed chunk under the directory's resolved
    /// protection (`Replicate`, `Ec`, or `UniformLrc`), replacing existing extents.
    pub fn write_file(&mut self, path: &str, data: &[u8]) -> Result<u64, FsClientError> {
        self.run_machine(WriteFileMachine::new(path, data.to_vec()))
    }

    /// Append `data` to `path` as a new sealed extent (`Replicate`, `Ec`, or `UniformLrc`).
    pub fn append_extent(&mut self, path: &str, data: &[u8]) -> Result<u64, FsClientError> {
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
        let chunk_id = self.routing.borrow_mut().next_chunk_id(&prot);
        if !data.is_empty() {
            match prot {
                ProtectionSpec::Replicate { .. } => {
                    self.snode_handle()
                        .append(pool_id, chunk_id, 0, data.to_vec(), prot)?;
                    self.seal_extent(pool_id, chunk_id, prot)?;
                }
                ProtectionSpec::Ec { .. } | ProtectionSpec::UniformLrc { .. } => {
                    self.ensure_pool_encoding(pool_id, prot);
                    self.with_snode_retry(|h| {
                        h.put_protected(pool_id, chunk_id, data.to_vec(), prot)
                    })?;
                }
            }
        }
        let extent = FileExtent {
            file_offset: cur.meta.size,
            len: data.len() as u64,
            pool_id,
            chunk_id,
            chunk_offset: 0,
            protection: snode_prot_to_fs(&prot),
            sealed: true,
            shared: false,
        };
        let req = FsRequest::CommitRollingAppend {
            shard_id,
            inode,
            extent,
            mtime_ms: now_ms(),
            client_id: 0,
            request_id: 0,
        };
        match self.call_shard(shard_id, req)? {
            FsResponse::CommitRollingAppend => Ok(cur.meta.size + data.len() as u64),
            _ => Err(FsClientError::UnexpectedReply("expected CommitRollingAppend")),
        }
    }

    /// Seal a replicated chunk extent directly on `snode`, returning its final length.
    pub fn seal_extent(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        prot: ProtectionSpec,
    ) -> Result<u64, FsClientError> {
        Ok(self.snode_handle().seal(pool_id, chunk_id, prot)?)
    }
}
