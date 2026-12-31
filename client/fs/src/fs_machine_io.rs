//! Data-I/O and durable-GC sans-IO state machines for `morze-fs-client`.
//!
//! Companion to [`crate::fs_machine`], holding [`ReadFileMachine`],
//! [`ReadRangeMachine`], [`GcReplacedExtentsMachine`], and [`WriteFileMachine`].

use cnode::map::{CnodeCommand, PoolId, ProtectionSpec};
use cnode::{ChunkId, KvOp};
use morze_cnode_client::{CnodeOp, CnodeOutcome};
use morze_lfs_proto::model::{FileExtent, FsShardId, Inode, InodeId};
use morze_lfs_proto::wire::{FsRequest, FsResponse};

use crate::async_helpers::{
    checked_file_alloc_len, copy_extent_into, is_definitive_reject, plan_range_reads_owned,
    FsSharedRouting, OwnedRangeRead,
};
use crate::fs_machine::{
    unexpected, CallShardMachine, FsMachine, FsNeed, FsResume, FsSnodeOp, FsSnodeResult, FsStep,
    ResolvePathMachine, SnodeRetry, StatMachine,
};
use crate::locks_gc::PendingGcRecord;
use crate::shard_ops::shard_key;
use crate::{
    fs_prot_to_snode, is_not_found_snode_err, now_ms, snode_prot_to_fs, FsClientError,
    ROOT_INODE_ID, ROOT_SHARD_ID,
};

enum ReadFileState {
    Stat(StatMachine),
    Read { ext: FileExtent, retry: SnodeRetry },
}

/// Reads all extents of a file directly from `snode` with stale-epoch retry.
pub(crate) struct ReadFileMachine {
    path: String,
    extents: Vec<FileExtent>,
    ext_idx: usize,
    out: Vec<u8>,
    state: Option<ReadFileState>,
}

impl ReadFileMachine {
    pub(crate) fn new(path: impl Into<String>) -> Self {
        let path = path.into();
        Self {
            state: Some(ReadFileState::Stat(StatMachine::new(path.clone()))),
            path,
            extents: Vec::new(),
            ext_idx: 0,
            out: Vec::new(),
        }
    }

    fn begin_reads(&mut self, ino: Inode) -> FsStep<Vec<u8>> {
        let alloc_len = match checked_file_alloc_len(ino.meta.size) {
            Ok(n) => n,
            Err(e) => return FsStep::Done(Err(e)),
        };
        self.out = vec![0u8; alloc_len];
        self.extents = ino.extents;
        self.ext_idx = 0;
        self.next_extent()
    }

    fn next_extent(&mut self) -> FsStep<Vec<u8>> {
        while self.ext_idx < self.extents.len() {
            let ext = self.extents[self.ext_idx].clone();
            self.ext_idx += 1;
            if ext.len == 0 {
                continue;
            }
            let prot = fs_prot_to_snode(&ext.protection);
            let (retry, need) = SnodeRetry::new(FsSnodeOp::GetProtected {
                pool_id: ext.pool_id,
                chunk_id: ext.chunk_id,
                prot,
            });
            self.state = Some(ReadFileState::Read { ext, retry });
            return FsStep::Need(need);
        }
        FsStep::Done(Ok(std::mem::take(&mut self.out)))
    }
}

impl FsMachine<Vec<u8>> for ReadFileMachine {
    fn start(&mut self, routing: &mut FsSharedRouting) -> FsStep<Vec<u8>> {
        let Some(ReadFileState::Stat(mut stat)) = self.state.take() else {
            return FsStep::Done(Err(unexpected("read_file started twice")));
        };
        match stat.start(routing) {
            FsStep::Need(need) => {
                self.state = Some(ReadFileState::Stat(stat));
                FsStep::Need(need)
            }
            FsStep::Done(Ok(ino)) => self.begin_reads(ino),
            FsStep::Done(Err(e)) => FsStep::Done(Err(e)),
        }
    }

    fn resume(&mut self, input: FsResume, routing: &mut FsSharedRouting) -> FsStep<Vec<u8>> {
        let Some(state) = self.state.take() else {
            return FsStep::Done(Err(unexpected("read_file resumed with no active state")));
        };
        match state {
            ReadFileState::Stat(mut stat) => match stat.resume(input, routing) {
                FsStep::Need(need) => {
                    self.state = Some(ReadFileState::Stat(stat));
                    FsStep::Need(need)
                }
                FsStep::Done(Ok(ino)) => self.begin_reads(ino),
                FsStep::Done(Err(e)) => FsStep::Done(Err(e)),
            },
            ReadFileState::Read { ext, mut retry } => match retry.resume(input) {
                Err(need) => {
                    self.state = Some(ReadFileState::Read { ext, retry });
                    FsStep::Need(need)
                }
                Ok(FsSnodeResult::Bytes(chunk)) => {
                    if let Err(e) = copy_extent_into(&mut self.out, &ext, &chunk, &self.path) {
                        return FsStep::Done(Err(e));
                    }
                    self.next_extent()
                }
                Ok(FsSnodeResult::Error(e)) => FsStep::Done(Err(e.into())),
                Ok(_) => FsStep::Done(Err(unexpected("expected snode bytes"))),
            },
        }
    }
}

enum ReadRangeState {
    Stat(StatMachine),
    Read { item: OwnedRangeRead, retry: SnodeRetry },
}

/// Reads byte range `[offset, offset + len)` from `path` directly from `snode`.
pub(crate) struct ReadRangeMachine {
    offset: u64,
    len: usize,
    plan: Vec<OwnedRangeRead>,
    plan_idx: usize,
    out: Vec<u8>,
    state: Option<ReadRangeState>,
}

impl ReadRangeMachine {
    pub(crate) fn new(path: impl Into<String>, offset: u64, len: usize) -> Self {
        Self {
            offset,
            len,
            plan: Vec::new(),
            plan_idx: 0,
            out: Vec::new(),
            state: Some(ReadRangeState::Stat(StatMachine::new(path.into()))),
        }
    }

    fn begin_reads(&mut self, ino: &Inode) -> FsStep<Vec<u8>> {
        let (out, plan) = match plan_range_reads_owned(ino, self.offset, self.len) {
            Ok(v) => v,
            Err(e) => return FsStep::Done(Err(e)),
        };
        self.out = out;
        self.plan = plan;
        self.plan_idx = 0;
        self.next_item()
    }

    fn next_item(&mut self) -> FsStep<Vec<u8>> {
        if self.plan_idx >= self.plan.len() {
            return FsStep::Done(Ok(std::mem::take(&mut self.out)));
        }
        let item = self.plan[self.plan_idx].clone();
        self.plan_idx += 1;
        let prot = fs_prot_to_snode(&item.protection);
        let (retry, need) = SnodeRetry::new(FsSnodeOp::GetRangeProtected {
            pool_id: item.pool_id,
            chunk_id: item.chunk_id,
            offset: item.chunk_off,
            len: item.req_len_u32,
            prot,
        });
        self.state = Some(ReadRangeState::Read { item, retry });
        FsStep::Need(need)
    }
}

impl FsMachine<Vec<u8>> for ReadRangeMachine {
    fn start(&mut self, routing: &mut FsSharedRouting) -> FsStep<Vec<u8>> {
        let Some(ReadRangeState::Stat(mut stat)) = self.state.take() else {
            return FsStep::Done(Err(unexpected("read_range started twice")));
        };
        match stat.start(routing) {
            FsStep::Need(need) => {
                self.state = Some(ReadRangeState::Stat(stat));
                FsStep::Need(need)
            }
            FsStep::Done(Ok(ino)) => self.begin_reads(&ino),
            FsStep::Done(Err(e)) => FsStep::Done(Err(e)),
        }
    }

    fn resume(&mut self, input: FsResume, routing: &mut FsSharedRouting) -> FsStep<Vec<u8>> {
        let Some(state) = self.state.take() else {
            return FsStep::Done(Err(unexpected("read_range resumed with no active state")));
        };
        match state {
            ReadRangeState::Stat(mut stat) => match stat.resume(input, routing) {
                FsStep::Need(need) => {
                    self.state = Some(ReadRangeState::Stat(stat));
                    FsStep::Need(need)
                }
                FsStep::Done(Ok(ino)) => self.begin_reads(&ino),
                FsStep::Done(Err(e)) => FsStep::Done(Err(e)),
            },
            ReadRangeState::Read { item, mut retry } => match retry.resume(input) {
                Err(need) => {
                    self.state = Some(ReadRangeState::Read { item, retry });
                    FsStep::Need(need)
                }
                Ok(FsSnodeResult::Bytes(slice)) => {
                    let req_len = item.req_len_u32 as usize;
                    if slice.len() < req_len {
                        return FsStep::Done(Err(FsClientError::Fs(format!(
                            "chunk {} too short at offset {}: need {req_len}, got {}",
                            item.chunk_id,
                            item.chunk_off,
                            slice.len()
                        ))));
                    }
                    self.out[item.dst_start..item.dst_start + req_len]
                        .copy_from_slice(&slice[..req_len]);
                    self.next_item()
                }
                Ok(FsSnodeResult::Error(e)) => FsStep::Done(Err(e.into())),
                Ok(_) => FsStep::Done(Err(unexpected("expected snode bytes"))),
            },
        }
    }
}

enum GcState {
    Persist,
    DeleteChunk { key: String, retry: SnodeRetry },
    DeleteTombstone,
}

/// Durable GC state machine:
/// 1. Persist every `PendingGcRecord` tombstone to `cnode` KV.
/// 2. Delete each chunk from `snode`, treating `CODE_NOT_FOUND` as success.
/// 3. Delete the tombstone from `cnode` KV only after the chunk deletion succeeds.
pub(crate) struct GcReplacedExtentsMachine {
    persist_first: bool,
    records: Vec<(String, PendingGcRecord)>,
    idx: usize,
    deleted: usize,
    first_err: Option<FsClientError>,
    state: Option<GcState>,
}

impl GcReplacedExtentsMachine {
    pub(crate) fn from_extents(extents: &[FileExtent]) -> Result<Self, FsClientError> {
        let mut records = Vec::new();
        for ext in extents {
            if ext.len > 0 {
                let record = PendingGcRecord::new(ext.pool_id, ext.chunk_id, ext.protection.clone());
                let key = record.kv_key();
                records.push((key, record));
            }
        }
        Ok(Self::from_records(records, true))
    }

    pub(crate) fn from_records(records: Vec<(String, PendingGcRecord)>, persist_first: bool) -> Self {
        Self {
            persist_first,
            records,
            idx: 0,
            deleted: 0,
            first_err: None,
            state: None,
        }
    }

    fn next_persist(&mut self) -> FsStep<usize> {
        if self.idx >= self.records.len() {
            self.idx = 0;
            return self.next_delete();
        }
        let (key, record) = &self.records[self.idx];
        self.idx += 1;
        let bytes = match record.to_json_bytes() {
            Ok(b) => b,
            Err(e) => return FsStep::Done(Err(e)),
        };
        self.state = Some(GcState::Persist);
        FsStep::Need(FsNeed::Cnode(CnodeOp::Propose(CnodeCommand::KvTxn {
            compares: Vec::new(),
            ops: vec![KvOp::Put {
                key: key.clone(),
                value: bytes,
                lease_key: None,
            }],
            now_ms: 0,
        })))
    }

    fn next_delete(&mut self) -> FsStep<usize> {
        if self.idx >= self.records.len() {
            return match self.first_err.take() {
                Some(e) => FsStep::Done(Err(e)),
                None => FsStep::Done(Ok(self.deleted)),
            };
        }
        let (key, record) = self.records[self.idx].clone();
        self.idx += 1;
        let prot = fs_prot_to_snode(&record.protection);
        let (retry, need) = SnodeRetry::new(FsSnodeOp::DeleteProtected {
            pool_id: record.entry.pool_id,
            chunk_id: record.entry.chunk_id,
            prot,
        });
        self.state = Some(GcState::DeleteChunk { key, retry });
        FsStep::Need(need)
    }

    fn delete_tombstone(&mut self, key: String) -> FsStep<usize> {
        self.state = Some(GcState::DeleteTombstone);
        FsStep::Need(FsNeed::Cnode(CnodeOp::Propose(CnodeCommand::KvTxn {
            compares: Vec::new(),
            ops: vec![KvOp::Delete { key }],
            now_ms: 0,
        })))
    }
}

impl FsMachine<usize> for GcReplacedExtentsMachine {
    fn start(&mut self, _routing: &mut FsSharedRouting) -> FsStep<usize> {
        if self.records.is_empty() {
            return FsStep::Done(Ok(0));
        }
        self.idx = 0;
        if self.persist_first {
            self.next_persist()
        } else {
            self.next_delete()
        }
    }

    fn resume(&mut self, input: FsResume, _routing: &mut FsSharedRouting) -> FsStep<usize> {
        let Some(state) = self.state.take() else {
            return FsStep::Done(Err(unexpected("gc machine resumed with no active state")));
        };
        match state {
            GcState::Persist => match input {
                FsResume::Cnode(CnodeOutcome::Proposed(_)) => self.next_persist(),
                FsResume::Cnode(CnodeOutcome::Error(e)) => FsStep::Done(Err(e.into())),
                _ => FsStep::Done(Err(unexpected("expected Proposed"))),
            },
            GcState::DeleteChunk { key, mut retry } => match retry.resume(input) {
                Err(need) => {
                    self.state = Some(GcState::DeleteChunk { key, retry });
                    FsStep::Need(need)
                }
                Ok(FsSnodeResult::DeleteOk) => self.delete_tombstone(key),
                Ok(FsSnodeResult::Error(ref err)) if is_not_found_snode_err(err) => {
                    self.delete_tombstone(key)
                }
                Ok(FsSnodeResult::Error(err)) => {
                    if self.first_err.is_none() {
                        self.first_err = Some(err.into());
                    }
                    self.next_delete()
                }
                Ok(_) => FsStep::Done(Err(unexpected("expected DeleteOk"))),
            },
            GcState::DeleteTombstone => match input {
                FsResume::Cnode(CnodeOutcome::Proposed(_)) => {
                    self.deleted += 1;
                    self.next_delete()
                }
                FsResume::Cnode(CnodeOutcome::Error(e)) => {
                    if self.first_err.is_none() {
                        self.first_err = Some(e.into());
                    }
                    self.next_delete()
                }
                _ => FsStep::Done(Err(unexpected("expected Proposed"))),
            },
        }
    }
}

enum WriteState {
    Resolve(ResolvePathMachine),
    Stat(CallShardMachine),
    GetSettings(CallShardMachine),
    RootPool,
    EnsureEncoding,
    PutChunk(SnodeRetry),
    CommitAppend(CallShardMachine),
    CommitReplace(CallShardMachine),
    RollbackChunk {
        retry: SnodeRetry,
        original_err: FsClientError,
    },
    GcOld(GcReplacedExtentsMachine),
}

/// Writes `data` to an existing file as a sealed chunk under its resolved
/// protection (`Replicate`, `Ec`, or `UniformLrc`), committing via
/// `CommitRollingAppend` (empty file) or `ReplaceExtents` + durable GC.
pub(crate) struct WriteFileMachine {
    data: Vec<u8>,
    shard_id: FsShardId,
    inode: InodeId,
    existing_extents_len: usize,
    pool_id: PoolId,
    prot: ProtectionSpec,
    chunk_id: ChunkId,
    state: Option<WriteState>,
}

impl WriteFileMachine {
    pub(crate) fn new(path: impl Into<String>, data: Vec<u8>) -> Self {
        Self {
            data,
            shard_id: ROOT_SHARD_ID,
            inode: ROOT_INODE_ID,
            existing_extents_len: 0,
            pool_id: 0,
            prot: ProtectionSpec::Replicate { n: 1, w: 1 },
            chunk_id: 0,
            state: Some(WriteState::Resolve(ResolvePathMachine::new(path))),
        }
    }

    fn begin_put(&mut self, routing: &mut FsSharedRouting) -> FsStep<u64> {
        if self.data.is_empty() {
            return self.begin_commit(routing);
        }
        self.chunk_id = routing.next_chunk_id(&self.prot);
        self.state = Some(WriteState::EnsureEncoding);
        FsStep::Need(FsNeed::EnsurePoolEncoding {
            pool_id: self.pool_id,
            prot: self.prot,
        })
    }

    fn begin_commit(&mut self, routing: &mut FsSharedRouting) -> FsStep<u64> {
        let new_extents = if !self.data.is_empty() {
            vec![FileExtent {
                file_offset: 0,
                len: self.data.len() as u64,
                pool_id: self.pool_id,
                chunk_id: self.chunk_id,
                chunk_offset: 0,
                protection: snode_prot_to_fs(&self.prot),
                sealed: true,
                shared: false,
            }]
        } else {
            Vec::new()
        };

        if self.existing_extents_len == 0 {
            let Some(ext) = new_extents.into_iter().next() else {
                return FsStep::Done(Ok(0));
            };
            let call = CallShardMachine::new(
                self.shard_id,
                FsRequest::CommitRollingAppend {
                    shard_id: self.shard_id,
                    inode: self.inode,
                    extent: ext,
                    mtime_ms: now_ms(),
                    client_id: 0,
                    request_id: 0,
                },
            );
            self.drive_commit_append(call, None, routing)
        } else {
            let call = CallShardMachine::new(
                self.shard_id,
                FsRequest::ReplaceExtents {
                    shard_id: self.shard_id,
                    inode: self.inode,
                    expected_extents_len: self.existing_extents_len,
                    new_extents,
                    now_ms: now_ms(),
                    client_id: 0,
                    request_id: 0,
                },
            );
            self.drive_commit_replace(call, None, routing)
        }
    }

    fn drive_commit_append(
        &mut self,
        mut call: CallShardMachine,
        input: Option<FsResume>,
        routing: &mut FsSharedRouting,
    ) -> FsStep<u64> {
        let step = match input {
            Some(inp) => call.resume(inp, routing),
            None => call.start(routing),
        };
        match step {
            FsStep::Need(need) => {
                self.state = Some(WriteState::CommitAppend(call));
                FsStep::Need(need)
            }
            FsStep::Done(Ok(FsResponse::CommitRollingAppend)) => {
                FsStep::Done(Ok(self.data.len() as u64))
            }
            FsStep::Done(Ok(_)) => self.rollback_or_err(unexpected("expected CommitRollingAppend")),
            FsStep::Done(Err(e)) if is_definitive_reject(&e) => self.rollback_or_err(e),
            FsStep::Done(Err(e)) => FsStep::Done(Err(e)),
        }
    }

    fn drive_commit_replace(
        &mut self,
        mut call: CallShardMachine,
        input: Option<FsResume>,
        routing: &mut FsSharedRouting,
    ) -> FsStep<u64> {
        let step = match input {
            Some(inp) => call.resume(inp, routing),
            None => call.start(routing),
        };
        match step {
            FsStep::Need(need) => {
                self.state = Some(WriteState::CommitReplace(call));
                FsStep::Need(need)
            }
            FsStep::Done(Ok(FsResponse::ReplaceExtents(old))) => self.begin_gc(&old, routing),
            FsStep::Done(Ok(_)) => self.rollback_or_err(unexpected("expected ReplaceExtents")),
            FsStep::Done(Err(e)) if !self.data.is_empty() && is_definitive_reject(&e) => {
                self.rollback_or_err(e)
            }
            FsStep::Done(Err(e)) => FsStep::Done(Err(e)),
        }
    }

    fn rollback_or_err(&mut self, err: FsClientError) -> FsStep<u64> {
        if self.data.is_empty() {
            return FsStep::Done(Err(err));
        }
        let (retry, need) = SnodeRetry::new(FsSnodeOp::DeleteProtected {
            pool_id: self.pool_id,
            chunk_id: self.chunk_id,
            prot: self.prot,
        });
        self.state = Some(WriteState::RollbackChunk {
            retry,
            original_err: err,
        });
        FsStep::Need(need)
    }

    fn begin_gc(&mut self, old: &[FileExtent], routing: &mut FsSharedRouting) -> FsStep<u64> {
        let mut gc = match GcReplacedExtentsMachine::from_extents(old) {
            Ok(g) => g,
            Err(e) => return FsStep::Done(Err(e)),
        };
        match gc.start(routing) {
            FsStep::Need(need) => {
                self.state = Some(WriteState::GcOld(gc));
                FsStep::Need(need)
            }
            FsStep::Done(Ok(_)) => FsStep::Done(Ok(self.data.len() as u64)),
            FsStep::Done(Err(e)) => FsStep::Done(Err(e)),
        }
    }

    fn drive_stat(
        &mut self,
        mut call: CallShardMachine,
        input: Option<FsResume>,
        routing: &mut FsSharedRouting,
    ) -> FsStep<u64> {
        let step = match input {
            Some(inp) => call.resume(inp, routing),
            None => call.start(routing),
        };
        match step {
            FsStep::Need(need) => {
                self.state = Some(WriteState::Stat(call));
                FsStep::Need(need)
            }
            FsStep::Done(Ok(FsResponse::Stat(ino))) => {
                self.existing_extents_len = ino.extents.len();
                let next = CallShardMachine::new(
                    self.shard_id,
                    FsRequest::GetDirSettings {
                        shard_id: self.shard_id,
                        dir: self.inode,
                    },
                );
                self.drive_settings(next, None, routing)
            }
            FsStep::Done(Ok(_)) => FsStep::Done(Err(unexpected("expected Stat"))),
            FsStep::Done(Err(e)) => FsStep::Done(Err(e)),
        }
    }

    fn drive_settings(
        &mut self,
        mut call: CallShardMachine,
        input: Option<FsResume>,
        routing: &mut FsSharedRouting,
    ) -> FsStep<u64> {
        let step = match input {
            Some(inp) => call.resume(inp, routing),
            None => call.start(routing),
        };
        match step {
            FsStep::Need(need) => {
                self.state = Some(WriteState::GetSettings(call));
                FsStep::Need(need)
            }
            FsStep::Done(Ok(FsResponse::GetDirSettings(s))) => {
                self.prot = fs_prot_to_snode(&s.default_protection);
                if let Some(pool_id) = s.pool_id {
                    self.pool_id = pool_id;
                    self.begin_put(routing)
                } else {
                    self.state = Some(WriteState::RootPool);
                    FsStep::Need(FsNeed::Cnode(CnodeOp::KvGet {
                        key: shard_key(ROOT_SHARD_ID),
                    }))
                }
            }
            FsStep::Done(Ok(_)) => FsStep::Done(Err(unexpected("expected GetDirSettings"))),
            FsStep::Done(Err(e)) => FsStep::Done(Err(e)),
        }
    }
}

impl FsMachine<u64> for WriteFileMachine {
    fn start(&mut self, routing: &mut FsSharedRouting) -> FsStep<u64> {
        let Some(WriteState::Resolve(mut resolve)) = self.state.take() else {
            return FsStep::Done(Err(unexpected("write_file started twice")));
        };
        match resolve.start(routing) {
            FsStep::Need(need) => {
                self.state = Some(WriteState::Resolve(resolve));
                FsStep::Need(need)
            }
            FsStep::Done(Ok((shard_id, inode))) => {
                self.shard_id = shard_id;
                self.inode = inode;
                let call = CallShardMachine::new(shard_id, FsRequest::Stat { shard_id, inode });
                self.drive_stat(call, None, routing)
            }
            FsStep::Done(Err(e)) => FsStep::Done(Err(e)),
        }
    }

    fn resume(&mut self, input: FsResume, routing: &mut FsSharedRouting) -> FsStep<u64> {
        let Some(state) = self.state.take() else {
            return FsStep::Done(Err(unexpected("write_file resumed with no active state")));
        };
        match state {
            WriteState::Resolve(mut resolve) => match resolve.resume(input, routing) {
                FsStep::Need(need) => {
                    self.state = Some(WriteState::Resolve(resolve));
                    FsStep::Need(need)
                }
                FsStep::Done(Ok((shard_id, inode))) => {
                    self.shard_id = shard_id;
                    self.inode = inode;
                    let call = CallShardMachine::new(shard_id, FsRequest::Stat { shard_id, inode });
                    self.drive_stat(call, None, routing)
                }
                FsStep::Done(Err(e)) => FsStep::Done(Err(e)),
            },
            WriteState::Stat(call) => self.drive_stat(call, Some(input), routing),
            WriteState::GetSettings(call) => self.drive_settings(call, Some(input), routing),
            WriteState::RootPool => match input {
                FsResume::Cnode(CnodeOutcome::KvGet(Some((_, entry)))) => {
                    match morze_lfs_proto::disk_codec::decode_shard_record_packed(&entry.value) {
                        Ok(rec) => {
                            self.pool_id = rec.meta_pool_id;
                            self.begin_put(routing)
                        }
                        Err(e) => FsStep::Done(Err(FsClientError::Fs(e))),
                    }
                }
                FsResume::Cnode(CnodeOutcome::KvGet(None)) => FsStep::Done(Err(FsClientError::Fs(
                    "root shard not initialized".to_string(),
                ))),
                FsResume::Cnode(CnodeOutcome::Error(e)) => FsStep::Done(Err(e.into())),
                _ => FsStep::Done(Err(unexpected("expected KvGet"))),
            },
            WriteState::EnsureEncoding => {
                let (retry, need) = SnodeRetry::new(FsSnodeOp::PutProtected {
                    pool_id: self.pool_id,
                    chunk_id: self.chunk_id,
                    data: self.data.clone(),
                    prot: self.prot,
                });
                self.state = Some(WriteState::PutChunk(retry));
                FsStep::Need(need)
            }
            WriteState::PutChunk(mut retry) => match retry.resume(input) {
                Err(need) => {
                    self.state = Some(WriteState::PutChunk(retry));
                    FsStep::Need(need)
                }
                Ok(FsSnodeResult::PutOk) => self.begin_commit(routing),
                Ok(FsSnodeResult::Error(e)) => FsStep::Done(Err(e.into())),
                Ok(_) => FsStep::Done(Err(unexpected("expected PutOk"))),
            },
            WriteState::CommitAppend(call) => self.drive_commit_append(call, Some(input), routing),
            WriteState::CommitReplace(call) => {
                self.drive_commit_replace(call, Some(input), routing)
            }
            WriteState::RollbackChunk {
                mut retry,
                original_err,
            } => match retry.resume(input) {
                Err(need) => {
                    self.state = Some(WriteState::RollbackChunk {
                        retry,
                        original_err,
                    });
                    FsStep::Need(need)
                }
                Ok(_) => FsStep::Done(Err(original_err)),
            },
            WriteState::GcOld(mut gc) => match gc.resume(input, routing) {
                FsStep::Need(need) => {
                    self.state = Some(WriteState::GcOld(gc));
                    FsStep::Need(need)
                }
                FsStep::Done(Ok(_)) => FsStep::Done(Ok(self.data.len() as u64)),
                FsStep::Done(Err(e)) => FsStep::Done(Err(e)),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use morze_lfs_proto::model::{FsProtectionSpec, InodeKind, InodeMeta, ResolvedDirSettings};
    use morze_snode_client::{SnodeClientError, CODE_STALE_EPOCH};

    use super::*;

    fn addr(port: u16) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], port))
    }

    #[test]
    fn gc_machine_persists_all_tombstones_before_deleting_and_keeps_failed_entry() {
        let mut routing = FsSharedRouting::new();
        let ext1 = FileExtent {
            file_offset: 0,
            len: 10,
            pool_id: 1,
            chunk_id: 101,
            chunk_offset: 0,
            protection: FsProtectionSpec::Replicate { n: 3, w: 2 },
            sealed: true,
            shared: false,
        };
        let ext2 = FileExtent {
            file_offset: 10,
            len: 20,
            pool_id: 1,
            chunk_id: 102,
            chunk_offset: 0,
            protection: FsProtectionSpec::Replicate { n: 3, w: 2 },
            sealed: true,
            shared: false,
        };
        let mut m = GcReplacedExtentsMachine::from_extents(&[ext1, ext2]).expect("gc machine");

        assert!(matches!(
            m.start(&mut routing),
            FsStep::Need(FsNeed::Cnode(CnodeOp::Propose(CnodeCommand::KvTxn { .. })))
        ));
        assert!(matches!(
            m.resume(FsResume::Cnode(CnodeOutcome::Proposed(1)), &mut routing),
            FsStep::Need(FsNeed::Cnode(CnodeOp::Propose(CnodeCommand::KvTxn { .. })))
        ));

        assert!(matches!(
            m.resume(FsResume::Cnode(CnodeOutcome::Proposed(2)), &mut routing),
            FsStep::Need(FsNeed::Snode(FsSnodeOp::DeleteProtected {
                chunk_id: 101,
                ..
            }))
        ));
        let after_fail = m.resume(
            FsResume::Snode(FsSnodeResult::Error(SnodeClientError::Rpc {
                code: 0x02,
                message: "io error".to_string(),
            })),
            &mut routing,
        );
        assert!(matches!(
            after_fail,
            FsStep::Need(FsNeed::Snode(FsSnodeOp::DeleteProtected {
                chunk_id: 102,
                ..
            }))
        ));

        let after_nf = m.resume(
            FsResume::Snode(FsSnodeResult::Error(SnodeClientError::Rpc {
                code: shinkansen::rpc::dispatch::CODE_NOT_FOUND,
                message: "gone".to_string(),
            })),
            &mut routing,
        );
        assert!(matches!(
            after_nf,
            FsStep::Need(FsNeed::Cnode(CnodeOp::Propose(CnodeCommand::KvTxn { ops, .. })))
                if matches!(ops.first(), Some(KvOp::Delete { key }) if key.ends_with("0066"))
        ));

        assert!(matches!(
            m.resume(FsResume::Cnode(CnodeOutcome::Proposed(3)), &mut routing),
            FsStep::Done(Err(FsClientError::Snode(_)))
        ));
    }

    #[test]
    fn read_range_retries_on_stale_epoch_after_map_refresh() {
        let mut routing = FsSharedRouting::new();
        routing.nodes.insert(1, addr(7001));
        routing.shard_owners.insert(0, addr(7001));

        let mut m = ReadRangeMachine::new("/", 2, 4);
        assert!(matches!(
            m.start(&mut routing),
            FsStep::Need(FsNeed::Lfs { .. })
        ));
        let ino = Inode {
            id: 1,
            parent: Some(1),
            kind: InodeKind::File,
            meta: InodeMeta {
                size: 8,
                ..InodeMeta::new(0, 0, 0o644, 1)
            },
            extents: vec![FileExtent {
                file_offset: 0,
                len: 8,
                pool_id: 1,
                chunk_id: 99,
                chunk_offset: 0,
                protection: FsProtectionSpec::Replicate { n: 3, w: 2 },
                sealed: true,
                shared: false,
            }],
            nlink: 1,
            settings: None,
        };
        assert!(matches!(
            m.resume(
                FsResume::Lfs(Ok(FsResponse::Stat(ino).to_capnp())),
                &mut routing,
            ),
            FsStep::Need(FsNeed::Snode(FsSnodeOp::GetRangeProtected {
                offset: 2,
                len: 4,
                ..
            }))
        ));
        assert!(matches!(
            m.resume(
                FsResume::Snode(FsSnodeResult::Error(SnodeClientError::Rpc {
                    code: CODE_STALE_EPOCH,
                    message: "stale".to_string(),
                })),
                &mut routing,
            ),
            FsStep::Need(FsNeed::RefreshSnodeMap)
        ));
        assert!(matches!(
            m.resume(FsResume::MapRefreshed, &mut routing),
            FsStep::Need(FsNeed::Snode(FsSnodeOp::GetRangeProtected {
                offset: 2,
                len: 4,
                ..
            }))
        ));
        match m.resume(
            FsResume::Snode(FsSnodeResult::Bytes(b"cdef".to_vec())),
            &mut routing,
        ) {
            FsStep::Done(Ok(bytes)) => assert_eq!(bytes, b"cdef"),
            other => panic!("expected Ok(cdef), got {other:?}"),
        }
    }

    #[test]
    fn write_file_rolls_back_chunk_on_definitive_commit_reject() {
        let mut routing = FsSharedRouting::new();
        routing.nodes.insert(1, addr(7001));
        routing.shard_owners.insert(0, addr(7001));

        let mut m = WriteFileMachine::new("/", b"hello".to_vec());
        assert!(matches!(
            m.start(&mut routing),
            FsStep::Need(FsNeed::Lfs { .. })
        ));

        let empty_ino = Inode {
            id: 1,
            parent: Some(1),
            kind: InodeKind::File,
            meta: InodeMeta::new(0, 0, 0o644, 1),
            extents: Vec::new(),
            nlink: 1,
            settings: None,
        };
        assert!(matches!(
            m.resume(
                FsResume::Lfs(Ok(FsResponse::Stat(empty_ino).to_capnp())),
                &mut routing,
            ),
            FsStep::Need(FsNeed::Lfs { .. })
        ));
        let settings = ResolvedDirSettings {
            pool_id: Some(1),
            default_protection: FsProtectionSpec::Replicate { n: 3, w: 2 },
            ..Default::default()
        };
        assert!(matches!(
            m.resume(
                FsResume::Lfs(Ok(FsResponse::GetDirSettings(settings).to_capnp())),
                &mut routing,
            ),
            FsStep::Need(FsNeed::EnsurePoolEncoding { pool_id: 1, .. })
        ));
        assert!(matches!(
            m.resume(FsResume::PoolEncodingChecked, &mut routing),
            FsStep::Need(FsNeed::Snode(FsSnodeOp::PutProtected { .. }))
        ));
        assert!(matches!(
            m.resume(FsResume::Snode(FsSnodeResult::PutOk), &mut routing),
            FsStep::Need(FsNeed::Lfs { .. })
        ));
        assert!(matches!(
            m.resume(
                FsResume::Lfs(Err(FsClientError::Rpc {
                    code: morze_lfs_proto::wire::CODE_CONFLICT,
                    message: "conflict".to_string(),
                })),
                &mut routing,
            ),
            FsStep::Need(FsNeed::Snode(FsSnodeOp::DeleteProtected { .. }))
        ));
        assert!(matches!(
            m.resume(FsResume::Snode(FsSnodeResult::DeleteOk), &mut routing),
            FsStep::Done(Err(FsClientError::Rpc { .. }))
        ));
    }
}
