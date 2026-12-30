//! Runtime-agnostic multi-step state machines for `morze-fs-client`.
//!
//! Blocking ([`crate::FsClient`]), cooperative fiber
//! ([`crate::FiberFsClient`]), and native Tokio ([`crate::TokioFsClient`])
//! adapters each drive these machines via a small effect loop.

use std::net::SocketAddr;

use cnode::kv::KvEntry;
use cnode::map::{PoolId, ProtectionSpec};
use cnode::ChunkId;
use morze_cnode_client::{CnodeOp, CnodeOutcome};
use morze_lfs_proto::model::{DirEntry, FsShardId, Inode, InodeId};
use morze_lfs_proto::wire::{FsRequest, FsResponse, LfsNodeInfo, READDIR_DEFAULT_LIMIT};
use morze_snode_client::SnodeClientError;

use crate::async_helpers::{is_stale_epoch_snode, FsSharedRouting, KV_LIST_LIMIT};
use crate::dir_ops::check_readdir_progress;
pub(crate) use crate::fs_machine_io::{
    GcReplacedExtentsMachine, ReadFileMachine, ReadRangeMachine,
};
#[cfg(any(feature = "fiber", feature = "tokio"))]
pub(crate) use crate::fs_machine_io::WriteFileMachine;
use crate::rpc::is_failover_rpc_code;
use crate::shard_ops::{lease_key, shard_key};
use crate::{split_path, FsClientError, FS_NODES_PREFIX, ROOT_INODE_ID, ROOT_SHARD_ID};

/// Single `snode` operation requested by a sans-IO FS state machine.
#[derive(Debug, Clone)]
pub(crate) enum FsSnodeOp {
    GetProtected {
        pool_id: PoolId,
        chunk_id: ChunkId,
        prot: ProtectionSpec,
    },
    GetRangeProtected {
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
        prot: ProtectionSpec,
    },
    PutProtected {
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: Vec<u8>,
        prot: ProtectionSpec,
    },
    DeleteProtected {
        pool_id: PoolId,
        chunk_id: ChunkId,
        prot: ProtectionSpec,
    },
}

/// Effect requested by a sans-IO FS state machine.
#[derive(Debug, Clone)]
pub(crate) enum FsNeed {
    Cnode(CnodeOp),
    Snode(FsSnodeOp),
    Lfs {
        addr: SocketAddr,
        op: u8,
        payload: Vec<u8>,
    },
    RefreshSnodeMap,
    EnsurePoolEncoding {
        pool_id: PoolId,
        prot: ProtectionSpec,
    },
}

/// Outcome of executing an [`FsSnodeOp`].
#[derive(Debug)]
pub(crate) enum FsSnodeResult {
    Bytes(Vec<u8>),
    PutOk,
    DeleteOk,
    Error(SnodeClientError),
}

/// Completion event fed back into an [`FsMachine`] after executing an [`FsNeed`].
#[derive(Debug)]
pub(crate) enum FsResume {
    Cnode(CnodeOutcome),
    Snode(FsSnodeResult),
    Lfs(Result<Vec<u8>, FsClientError>),
    MapRefreshed,
    PoolEncodingChecked,
}

/// Outcome of advancing a sans-IO FS state machine by one step.
#[derive(Debug)]
pub(crate) enum FsStep<T> {
    Done(Result<T, FsClientError>),
    Need(FsNeed),
}

/// Common interface implemented by multi-step FS state machines.
pub(crate) trait FsMachine<T> {
    fn start(&mut self, routing: &mut FsSharedRouting) -> FsStep<T>;
    fn resume(&mut self, input: FsResume, routing: &mut FsSharedRouting) -> FsStep<T>;
}

pub(super) fn unexpected(msg: &'static str) -> FsClientError {
    FsClientError::UnexpectedReply(msg)
}

/// Runs one [`FsSnodeOp`] with a single `RefreshSnodeMap` retry on stale epoch.
pub(super) struct SnodeRetry {
    op: FsSnodeOp,
    retried: bool,
    awaiting_refresh: bool,
}

impl SnodeRetry {
    pub(super) fn new(op: FsSnodeOp) -> (Self, FsNeed) {
        let need = FsNeed::Snode(op.clone());
        (
            Self {
                op,
                retried: false,
                awaiting_refresh: false,
            },
            need,
        )
    }

    pub(super) fn resume(&mut self, input: FsResume) -> Result<FsSnodeResult, FsNeed> {
        match (self.awaiting_refresh, input) {
            (false, FsResume::Snode(FsSnodeResult::Error(ref err)))
                if is_stale_epoch_snode(err) && !self.retried =>
            {
                self.retried = true;
                self.awaiting_refresh = true;
                Err(FsNeed::RefreshSnodeMap)
            }
            (false, FsResume::Snode(res)) => Ok(res),
            (true, FsResume::MapRefreshed) => {
                self.awaiting_refresh = false;
                Err(FsNeed::Snode(self.op.clone()))
            }
            _ => Ok(FsSnodeResult::Error(SnodeClientError::UnexpectedReply(
                "invalid snode retry transition",
            ))),
        }
    }
}

/// Paginated `kv_list` over `fs/nodes/` with strict cursor monotonicity.
pub(crate) struct DiscoverNodesMachine {
    cursor: String,
    entries: Vec<(String, KvEntry)>,
}

impl DiscoverNodesMachine {
    pub(crate) fn new() -> Self {
        Self {
            cursor: String::new(),
            entries: Vec::new(),
        }
    }

    fn next_page(&self) -> FsStep<Vec<LfsNodeInfo>> {
        FsStep::Need(FsNeed::Cnode(CnodeOp::KvList {
            prefix: FS_NODES_PREFIX.to_string(),
            cursor: self.cursor.clone(),
            limit: KV_LIST_LIMIT,
        }))
    }
}

impl FsMachine<Vec<LfsNodeInfo>> for DiscoverNodesMachine {
    fn start(&mut self, _routing: &mut FsSharedRouting) -> FsStep<Vec<LfsNodeInfo>> {
        self.next_page()
    }

    fn resume(
        &mut self,
        input: FsResume,
        routing: &mut FsSharedRouting,
    ) -> FsStep<Vec<LfsNodeInfo>> {
        match input {
            FsResume::Cnode(CnodeOutcome::KvList {
                entries,
                next_cursor,
            }) => {
                self.entries.extend(entries);
                if next_cursor.is_empty() {
                    let all = std::mem::take(&mut self.entries);
                    FsStep::Done(Ok(routing.apply_discovered(all)))
                } else if next_cursor <= self.cursor {
                    FsStep::Done(Err(FsClientError::Protocol(format!(
                        "non-monotonic kv_list cursor: prev={:?}, next={next_cursor:?}",
                        self.cursor
                    ))))
                } else {
                    self.cursor = next_cursor;
                    self.next_page()
                }
            }
            FsResume::Cnode(CnodeOutcome::Error(e)) => FsStep::Done(Err(e.into())),
            _ => FsStep::Done(Err(unexpected("expected KvList"))),
        }
    }
}

enum LookupOwnerState {
    Lease,
    ShardKv,
}

struct LookupOwnerMachine {
    shard_id: FsShardId,
    state: LookupOwnerState,
}

impl LookupOwnerMachine {
    fn new(shard_id: FsShardId) -> (Self, FsNeed) {
        (
            Self {
                shard_id,
                state: LookupOwnerState::Lease,
            },
            FsNeed::Cnode(CnodeOp::LeaseGet {
                key: lease_key(shard_id),
            }),
        )
    }

    fn resume(&mut self, input: FsResume) -> Result<Option<u64>, FsNeed> {
        match (&self.state, input) {
            (LookupOwnerState::Lease, FsResume::Cnode(CnodeOutcome::LeaseGet(Some(l))))
                if l.owner.is_some() =>
            {
                Ok(l.owner)
            }
            (LookupOwnerState::Lease, _) => {
                self.state = LookupOwnerState::ShardKv;
                Err(FsNeed::Cnode(CnodeOp::KvGet {
                    key: shard_key(self.shard_id),
                }))
            }
            (LookupOwnerState::ShardKv, FsResume::Cnode(CnodeOutcome::KvGet(Some((_, e))))) => Ok(
                morze_lfs_proto::disk_codec::decode_shard_record_packed(&e.value)
                    .ok()
                    .and_then(|rec| rec.leader_lfsnode),
            ),
            (LookupOwnerState::ShardKv, _) => Ok(None),
        }
    }
}

enum CallShardState {
    InitialDiscover(DiscoverNodesMachine),
    CachedCall,
    CachedRediscover(DiscoverNodesMachine),
    OwnerLookup(LookupOwnerMachine),
    OwnerCall { addr: SocketAddr },
    OwnerRediscover(DiscoverNodesMachine),
    ScanCall { addr: SocketAddr },
    ScanRediscover {
        tried_addr: SocketAddr,
        discover: DiscoverNodesMachine,
    },
    ScanOwnerLookup {
        tried_addr: SocketAddr,
        lookup: LookupOwnerMachine,
    },
    ScanOwnerCall,
}

/// Calls an `lfsnode` shard with cached-owner fast path, `cnode` lease/KV
/// owner lookup, typed failover handling, and full node scan fallback.
pub(crate) struct CallShardMachine {
    shard_id: FsShardId,
    req: Option<FsRequest>,
    op: u8,
    payload: Vec<u8>,
    scan_addrs: Vec<SocketAddr>,
    scan_idx: usize,
    last_err: Option<FsClientError>,
    state: Option<CallShardState>,
}

impl CallShardMachine {
    pub(crate) fn new(shard_id: FsShardId, req: FsRequest) -> Self {
        Self {
            shard_id,
            op: req.op(),
            req: Some(req),
            payload: Vec::new(),
            scan_addrs: Vec::new(),
            scan_idx: 0,
            last_err: None,
            state: None,
        }
    }

    fn prepare_and_send(&mut self, routing: &mut FsSharedRouting) -> FsStep<FsResponse> {
        if routing.nodes.is_empty() {
            return FsStep::Done(Err(FsClientError::NoNodes));
        }
        if let Some(mut req) = self.req.take() {
            if req.request_id() == 0 {
                let cid = routing.client_id;
                let rid = routing.next_req_id();
                req.set_idempotency_key(cid, rid);
            }
            self.op = req.op();
            self.payload = req.to_capnp();
        }
        if let Some(&owner_addr) = routing.shard_owners.get(&self.shard_id) {
            self.state = Some(CallShardState::CachedCall);
            return self.lfs_need(owner_addr);
        }
        self.begin_owner_lookup()
    }

    fn lfs_need(&self, addr: SocketAddr) -> FsStep<FsResponse> {
        FsStep::Need(FsNeed::Lfs {
            addr,
            op: self.op,
            payload: self.payload.clone(),
        })
    }

    fn decode_reply(&self, body: &[u8]) -> FsStep<FsResponse> {
        FsStep::Done(FsResponse::from_capnp(self.op, body).map_err(FsClientError::Fs))
    }

    fn begin_owner_lookup(&mut self) -> FsStep<FsResponse> {
        let (lookup, need) = LookupOwnerMachine::new(self.shard_id);
        self.state = Some(CallShardState::OwnerLookup(lookup));
        FsStep::Need(need)
    }

    fn begin_scan(&mut self, routing: &FsSharedRouting) -> FsStep<FsResponse> {
        self.scan_addrs = routing.nodes.values().copied().collect();
        self.scan_idx = 0;
        self.last_err = None;
        self.next_scan()
    }

    fn next_scan(&mut self) -> FsStep<FsResponse> {
        if self.scan_idx >= self.scan_addrs.len() {
            let err = self.last_err.take().unwrap_or(FsClientError::NoNodes);
            return FsStep::Done(Err(err));
        }
        let addr = self.scan_addrs[self.scan_idx];
        self.scan_idx += 1;
        self.state = Some(CallShardState::ScanCall { addr });
        self.lfs_need(addr)
    }

    fn start_rediscover(
        &mut self,
        routing: &mut FsSharedRouting,
        wrap: impl FnOnce(DiscoverNodesMachine) -> CallShardState,
    ) -> Option<FsStep<FsResponse>> {
        let mut discover = DiscoverNodesMachine::new();
        match discover.start(routing) {
            FsStep::Need(need) => {
                self.state = Some(wrap(discover));
                Some(FsStep::Need(need))
            }
            FsStep::Done(_) => None,
        }
    }
}

impl FsMachine<FsResponse> for CallShardMachine {
    fn start(&mut self, routing: &mut FsSharedRouting) -> FsStep<FsResponse> {
        if routing.nodes.is_empty() {
            let mut discover = DiscoverNodesMachine::new();
            match discover.start(routing) {
                FsStep::Need(need) => {
                    self.state = Some(CallShardState::InitialDiscover(discover));
                    FsStep::Need(need)
                }
                FsStep::Done(Ok(_)) => self.prepare_and_send(routing),
                FsStep::Done(Err(e)) => FsStep::Done(Err(e)),
            }
        } else {
            self.prepare_and_send(routing)
        }
    }

    fn resume(&mut self, input: FsResume, routing: &mut FsSharedRouting) -> FsStep<FsResponse> {
        let Some(state) = self.state.take() else {
            return FsStep::Done(Err(unexpected("call_shard resumed with no active state")));
        };
        match state {
            CallShardState::InitialDiscover(mut discover) => match discover.resume(input, routing) {
                FsStep::Need(need) => {
                    self.state = Some(CallShardState::InitialDiscover(discover));
                    FsStep::Need(need)
                }
                FsStep::Done(Ok(_)) => self.prepare_and_send(routing),
                FsStep::Done(Err(e)) => FsStep::Done(Err(e)),
            },
            CallShardState::CachedCall => match input {
                FsResume::Lfs(Ok(body)) => self.decode_reply(&body),
                FsResume::Lfs(Err(FsClientError::Rpc { code, .. }))
                    if is_failover_rpc_code(code) =>
                {
                    routing.shard_owners.remove(&self.shard_id);
                    self.begin_owner_lookup()
                }
                FsResume::Lfs(Err(FsClientError::Timeout(_)))
                | FsResume::Lfs(Err(FsClientError::Handshake(_))) => {
                    routing.shard_owners.remove(&self.shard_id);
                    self.start_rediscover(routing, CallShardState::CachedRediscover)
                        .unwrap_or_else(|| self.begin_owner_lookup())
                }
                FsResume::Lfs(Err(e)) => FsStep::Done(Err(e)),
                _ => FsStep::Done(Err(unexpected("expected Lfs"))),
            },
            CallShardState::CachedRediscover(mut discover) => {
                match discover.resume(input, routing) {
                    FsStep::Need(need) => {
                        self.state = Some(CallShardState::CachedRediscover(discover));
                        FsStep::Need(need)
                    }
                    FsStep::Done(_) => self.begin_owner_lookup(),
                }
            }
            CallShardState::OwnerLookup(mut lookup) => match lookup.resume(input) {
                Err(need) => {
                    self.state = Some(CallShardState::OwnerLookup(lookup));
                    FsStep::Need(need)
                }
                Ok(Some(owner_id)) => {
                    if let Some(addr) = routing.owner_addr(owner_id, self.shard_id) {
                        self.state = Some(CallShardState::OwnerCall { addr });
                        self.lfs_need(addr)
                    } else {
                        self.begin_scan(routing)
                    }
                }
                Ok(None) => self.begin_scan(routing),
            },
            CallShardState::OwnerCall { addr } => match input {
                FsResume::Lfs(Ok(body)) => {
                    routing.shard_owners.insert(self.shard_id, addr);
                    self.decode_reply(&body)
                }
                FsResume::Lfs(Err(FsClientError::Rpc { code, .. }))
                    if is_failover_rpc_code(code) =>
                {
                    self.begin_scan(routing)
                }
                FsResume::Lfs(Err(FsClientError::Timeout(_)))
                | FsResume::Lfs(Err(FsClientError::Handshake(_))) => {
                    routing.shard_owners.remove(&self.shard_id);
                    self.start_rediscover(routing, CallShardState::OwnerRediscover)
                        .unwrap_or_else(|| self.begin_scan(routing))
                }
                FsResume::Lfs(Err(e)) => FsStep::Done(Err(e)),
                _ => FsStep::Done(Err(unexpected("expected Lfs"))),
            },
            CallShardState::OwnerRediscover(mut discover) => {
                match discover.resume(input, routing) {
                    FsStep::Need(need) => {
                        self.state = Some(CallShardState::OwnerRediscover(discover));
                        FsStep::Need(need)
                    }
                    FsStep::Done(_) => self.begin_scan(routing),
                }
            }
            CallShardState::ScanCall { addr } => match input {
                FsResume::Lfs(Ok(body)) => {
                    routing.shard_owners.insert(self.shard_id, addr);
                    self.decode_reply(&body)
                }
                FsResume::Lfs(Err(FsClientError::Rpc { code, message }))
                    if is_failover_rpc_code(code) =>
                {
                    if self.last_err.is_none() {
                        self.last_err = Some(FsClientError::Rpc { code, message });
                    }
                    self.start_rediscover(routing, |discover| CallShardState::ScanRediscover {
                        tried_addr: addr,
                        discover,
                    })
                    .unwrap_or_else(|| {
                        let (lookup, need) = LookupOwnerMachine::new(self.shard_id);
                        self.state = Some(CallShardState::ScanOwnerLookup {
                            tried_addr: addr,
                            lookup,
                        });
                        FsStep::Need(need)
                    })
                }
                FsResume::Lfs(Err(e)) => {
                    self.last_err = Some(e);
                    self.next_scan()
                }
                _ => FsStep::Done(Err(unexpected("expected Lfs"))),
            },
            CallShardState::ScanRediscover {
                tried_addr,
                mut discover,
            } => match discover.resume(input, routing) {
                FsStep::Need(need) => {
                    self.state = Some(CallShardState::ScanRediscover {
                        tried_addr,
                        discover,
                    });
                    FsStep::Need(need)
                }
                FsStep::Done(_) => {
                    let (lookup, need) = LookupOwnerMachine::new(self.shard_id);
                    self.state = Some(CallShardState::ScanOwnerLookup { tried_addr, lookup });
                    FsStep::Need(need)
                }
            },
            CallShardState::ScanOwnerLookup {
                tried_addr,
                mut lookup,
            } => match lookup.resume(input) {
                Err(need) => {
                    self.state = Some(CallShardState::ScanOwnerLookup { tried_addr, lookup });
                    FsStep::Need(need)
                }
                Ok(Some(owner_id)) => match routing.owner_addr(owner_id, self.shard_id) {
                    Some(owner_addr) if owner_addr != tried_addr => {
                        self.state = Some(CallShardState::ScanOwnerCall);
                        self.lfs_need(owner_addr)
                    }
                    _ => self.next_scan(),
                },
                Ok(None) => self.next_scan(),
            },
            CallShardState::ScanOwnerCall => match input {
                FsResume::Lfs(Ok(body)) => self.decode_reply(&body),
                FsResume::Lfs(Err(FsClientError::Rpc { code, .. }))
                    if is_failover_rpc_code(code) =>
                {
                    self.next_scan()
                }
                FsResume::Lfs(Err(e)) => FsStep::Done(Err(e)),
                _ => FsStep::Done(Err(unexpected("expected Lfs"))),
            },
        }
    }
}

/// Walks a list of path components starting at `(ROOT_SHARD_ID, ROOT_INODE_ID)`.
struct WalkParts {
    path: String,
    parts: Vec<String>,
    idx: usize,
    cur_shard: FsShardId,
    cur_inode: InodeId,
    in_flight: Option<CallShardMachine>,
}

impl WalkParts {
    fn new(path: String, parts: Vec<String>) -> Self {
        Self {
            path,
            parts,
            idx: 0,
            cur_shard: ROOT_SHARD_ID,
            cur_inode: ROOT_INODE_ID,
            in_flight: None,
        }
    }

    fn step_next(&mut self, routing: &mut FsSharedRouting) -> FsStep<(FsShardId, InodeId)> {
        if self.idx >= self.parts.len() {
            return FsStep::Done(Ok((self.cur_shard, self.cur_inode)));
        }
        let name = self.parts[self.idx].clone();
        self.idx += 1;
        let mut call = CallShardMachine::new(
            self.cur_shard,
            FsRequest::Lookup {
                shard_id: self.cur_shard,
                parent: self.cur_inode,
                name,
            },
        );
        let step = call.start(routing);
        self.handle_step(step, call, routing)
    }

    fn handle_step(
        &mut self,
        step: FsStep<FsResponse>,
        call: CallShardMachine,
        routing: &mut FsSharedRouting,
    ) -> FsStep<(FsShardId, InodeId)> {
        match step {
            FsStep::Need(need) => {
                self.in_flight = Some(call);
                FsStep::Need(need)
            }
            FsStep::Done(Ok(FsResponse::Lookup(Some(DirEntry::Inode(id))))) => {
                self.cur_inode = id;
                self.step_next(routing)
            }
            FsStep::Done(Ok(FsResponse::Lookup(Some(DirEntry::Delegation {
                child_shard,
                child_root_inode,
            })))) => {
                self.cur_shard = child_shard;
                self.cur_inode = child_root_inode;
                self.step_next(routing)
            }
            FsStep::Done(Ok(FsResponse::Lookup(None))) => {
                FsStep::Done(Err(FsClientError::NotFound(self.path.clone())))
            }
            FsStep::Done(Ok(_)) => FsStep::Done(Err(unexpected("expected Lookup"))),
            FsStep::Done(Err(e)) => FsStep::Done(Err(e)),
        }
    }

    fn resume(
        &mut self,
        input: FsResume,
        routing: &mut FsSharedRouting,
    ) -> FsStep<(FsShardId, InodeId)> {
        let Some(mut call) = self.in_flight.take() else {
            return FsStep::Done(Err(unexpected("walk_parts resumed with no active call")));
        };
        let step = call.resume(input, routing);
        self.handle_step(step, call, routing)
    }
}

/// Resolves `path` to `(shard_id, inode_id)`, following shard delegations.
pub(crate) struct ResolvePathMachine {
    path: String,
    walk: Option<WalkParts>,
}

impl ResolvePathMachine {
    pub(crate) fn new(path: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            walk: None,
        }
    }
}

impl FsMachine<(FsShardId, InodeId)> for ResolvePathMachine {
    fn start(&mut self, routing: &mut FsSharedRouting) -> FsStep<(FsShardId, InodeId)> {
        let parts = match split_path(&self.path) {
            Ok(p) => p.into_iter().map(str::to_owned).collect(),
            Err(e) => return FsStep::Done(Err(e)),
        };
        let mut walk = WalkParts::new(self.path.clone(), parts);
        let step = walk.step_next(routing);
        if matches!(step, FsStep::Need(_)) {
            self.walk = Some(walk);
        }
        step
    }

    fn resume(
        &mut self,
        input: FsResume,
        routing: &mut FsSharedRouting,
    ) -> FsStep<(FsShardId, InodeId)> {
        let Some(mut walk) = self.walk.take() else {
            return FsStep::Done(Err(unexpected("resolve_path resumed with no active walk")));
        };
        let step = walk.resume(input, routing);
        if matches!(step, FsStep::Need(_)) {
            self.walk = Some(walk);
        }
        step
    }
}

/// Resolves `path` to `(parent_shard, parent_inode, leaf_name)`.
pub(crate) struct ResolveParentMachine {
    path: String,
    leaf: String,
    walk: Option<WalkParts>,
}

impl ResolveParentMachine {
    pub(crate) fn new(path: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            leaf: String::new(),
            walk: None,
        }
    }
}

impl FsMachine<(FsShardId, InodeId, String)> for ResolveParentMachine {
    fn start(&mut self, routing: &mut FsSharedRouting) -> FsStep<(FsShardId, InodeId, String)> {
        let parts: Vec<String> = match split_path(&self.path) {
            Ok(p) => p.into_iter().map(str::to_owned).collect(),
            Err(e) => return FsStep::Done(Err(e)),
        };
        let Some((leaf, parents)) = parts.split_last() else {
            return FsStep::Done(Err(FsClientError::InvalidPath(
                "root path has no parent".to_string(),
            )));
        };
        self.leaf = leaf.clone();
        let mut walk = WalkParts::new(self.path.clone(), parents.to_vec());
        match walk.step_next(routing) {
            FsStep::Need(need) => {
                self.walk = Some(walk);
                FsStep::Need(need)
            }
            FsStep::Done(Ok((shard, inode))) => FsStep::Done(Ok((shard, inode, self.leaf.clone()))),
            FsStep::Done(Err(e)) => FsStep::Done(Err(e)),
        }
    }

    fn resume(
        &mut self,
        input: FsResume,
        routing: &mut FsSharedRouting,
    ) -> FsStep<(FsShardId, InodeId, String)> {
        let Some(mut walk) = self.walk.take() else {
            return FsStep::Done(Err(unexpected("resolve_parent resumed with no active walk")));
        };
        match walk.resume(input, routing) {
            FsStep::Need(need) => {
                self.walk = Some(walk);
                FsStep::Need(need)
            }
            FsStep::Done(Ok((shard, inode))) => FsStep::Done(Ok((shard, inode, self.leaf.clone()))),
            FsStep::Done(Err(e)) => FsStep::Done(Err(e)),
        }
    }
}

enum ReaddirState {
    Resolve(ResolvePathMachine),
    Page {
        shard_id: FsShardId,
        dir: InodeId,
        call: CallShardMachine,
    },
}

/// Paginated `readdir` enforcing strictly monotonic cursors.
pub(crate) struct ReaddirMachine {
    cursor: String,
    entries: Vec<(String, DirEntry)>,
    state: Option<ReaddirState>,
}

impl ReaddirMachine {
    pub(crate) fn new(path: impl Into<String>) -> Self {
        Self {
            cursor: String::new(),
            entries: Vec::new(),
            state: Some(ReaddirState::Resolve(ResolvePathMachine::new(path))),
        }
    }

    fn start_page(
        &mut self,
        shard_id: FsShardId,
        dir: InodeId,
        routing: &mut FsSharedRouting,
    ) -> FsStep<Vec<(String, DirEntry)>> {
        let mut call = CallShardMachine::new(
            shard_id,
            FsRequest::Readdir {
                shard_id,
                dir,
                cursor: self.cursor.clone(),
                limit: READDIR_DEFAULT_LIMIT,
            },
        );
        let step = call.start(routing);
        self.handle_page(shard_id, dir, step, call, routing)
    }

    fn handle_page(
        &mut self,
        shard_id: FsShardId,
        dir: InodeId,
        step: FsStep<FsResponse>,
        call: CallShardMachine,
        routing: &mut FsSharedRouting,
    ) -> FsStep<Vec<(String, DirEntry)>> {
        match step {
            FsStep::Need(need) => {
                self.state = Some(ReaddirState::Page {
                    shard_id,
                    dir,
                    call,
                });
                FsStep::Need(need)
            }
            FsStep::Done(Ok(FsResponse::Readdir {
                entries,
                has_more,
                next_cursor,
            })) => match check_readdir_progress(&self.cursor, has_more, &next_cursor) {
                Ok(keep_going) => {
                    self.entries.extend(entries);
                    if keep_going {
                        self.cursor = next_cursor;
                        self.start_page(shard_id, dir, routing)
                    } else {
                        FsStep::Done(Ok(std::mem::take(&mut self.entries)))
                    }
                }
                Err(e) => FsStep::Done(Err(e)),
            },
            FsStep::Done(Ok(_)) => FsStep::Done(Err(unexpected("expected Readdir"))),
            FsStep::Done(Err(e)) => FsStep::Done(Err(e)),
        }
    }
}

impl FsMachine<Vec<(String, DirEntry)>> for ReaddirMachine {
    fn start(&mut self, routing: &mut FsSharedRouting) -> FsStep<Vec<(String, DirEntry)>> {
        let Some(ReaddirState::Resolve(mut resolve)) = self.state.take() else {
            return FsStep::Done(Err(unexpected("readdir started twice")));
        };
        match resolve.start(routing) {
            FsStep::Need(need) => {
                self.state = Some(ReaddirState::Resolve(resolve));
                FsStep::Need(need)
            }
            FsStep::Done(Ok((shard_id, dir))) => self.start_page(shard_id, dir, routing),
            FsStep::Done(Err(e)) => FsStep::Done(Err(e)),
        }
    }

    fn resume(
        &mut self,
        input: FsResume,
        routing: &mut FsSharedRouting,
    ) -> FsStep<Vec<(String, DirEntry)>> {
        let Some(state) = self.state.take() else {
            return FsStep::Done(Err(unexpected("readdir resumed with no active state")));
        };
        match state {
            ReaddirState::Resolve(mut resolve) => match resolve.resume(input, routing) {
                FsStep::Need(need) => {
                    self.state = Some(ReaddirState::Resolve(resolve));
                    FsStep::Need(need)
                }
                FsStep::Done(Ok((shard_id, dir))) => self.start_page(shard_id, dir, routing),
                FsStep::Done(Err(e)) => FsStep::Done(Err(e)),
            },
            ReaddirState::Page {
                shard_id,
                dir,
                mut call,
            } => {
                let step = call.resume(input, routing);
                self.handle_page(shard_id, dir, step, call, routing)
            }
        }
    }
}

enum StatState {
    Resolve(ResolvePathMachine),
    Stat(CallShardMachine),
}

pub(super) struct StatMachine {
    state: Option<StatState>,
}

impl StatMachine {
    pub(super) fn new(path: String) -> Self {
        Self {
            state: Some(StatState::Resolve(ResolvePathMachine::new(path))),
        }
    }

    pub(super) fn start(&mut self, routing: &mut FsSharedRouting) -> FsStep<Inode> {
        let Some(StatState::Resolve(mut resolve)) = self.state.take() else {
            return FsStep::Done(Err(unexpected("stat started twice")));
        };
        match resolve.start(routing) {
            FsStep::Need(need) => {
                self.state = Some(StatState::Resolve(resolve));
                FsStep::Need(need)
            }
            FsStep::Done(Ok((shard_id, inode))) => self.drive_stat(shard_id, inode, None, routing),
            FsStep::Done(Err(e)) => FsStep::Done(Err(e)),
        }
    }

    fn drive_stat(
        &mut self,
        shard_id: FsShardId,
        inode: InodeId,
        call_and_input: Option<(CallShardMachine, FsResume)>,
        routing: &mut FsSharedRouting,
    ) -> FsStep<Inode> {
        let (mut call, step) = match call_and_input {
            Some((mut c, inp)) => {
                let s = c.resume(inp, routing);
                (c, s)
            }
            None => {
                let mut c = CallShardMachine::new(shard_id, FsRequest::Stat { shard_id, inode });
                let s = c.start(routing);
                (c, s)
            }
        };
        let _ = &mut call;
        match step {
            FsStep::Need(need) => {
                self.state = Some(StatState::Stat(call));
                FsStep::Need(need)
            }
            FsStep::Done(Ok(FsResponse::Stat(ino))) => FsStep::Done(Ok(ino)),
            FsStep::Done(Ok(_)) => FsStep::Done(Err(unexpected("expected Stat"))),
            FsStep::Done(Err(e)) => FsStep::Done(Err(e)),
        }
    }

    pub(super) fn resume(&mut self, input: FsResume, routing: &mut FsSharedRouting) -> FsStep<Inode> {
        let Some(state) = self.state.take() else {
            return FsStep::Done(Err(unexpected("stat resumed with no active state")));
        };
        match state {
            StatState::Resolve(mut resolve) => match resolve.resume(input, routing) {
                FsStep::Need(need) => {
                    self.state = Some(StatState::Resolve(resolve));
                    FsStep::Need(need)
                }
                FsStep::Done(Ok((shard_id, inode))) => {
                    self.drive_stat(shard_id, inode, None, routing)
                }
                FsStep::Done(Err(e)) => FsStep::Done(Err(e)),
            },
            StatState::Stat(call) => self.drive_stat(0, 0, Some((call, input)), routing),
        }
    }
}

#[cfg(test)]
mod tests {
    use cnode::kv::LeaseRecord;
    use morze_lfs_proto::wire::CODE_NOT_OWNER;

    use super::*;

    fn addr(port: u16) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], port))
    }

    fn node_entry(node_id: u64, port: u16) -> (String, KvEntry) {
        let info = LfsNodeInfo {
            node_id,
            addr: addr(port).to_string(),
            lane_addrs: Vec::new(),
        };
        let bytes = morze_lfs_proto::disk_codec::encode_node_info_packed(&info).expect("encode");
        (
            format!("{FS_NODES_PREFIX}{node_id}"),
            KvEntry {
                value: bytes,
                version: 1,
                lease_key: None,
            },
        )
    }

    #[test]
    fn discover_nodes_paginates_and_rejects_non_monotonic_cursor() {
        let mut routing = FsSharedRouting::new();
        let mut m = DiscoverNodesMachine::new();
        assert!(matches!(
            m.start(&mut routing),
            FsStep::Need(FsNeed::Cnode(CnodeOp::KvList { cursor, .. })) if cursor.is_empty()
        ));

        let step2 = m.resume(
            FsResume::Cnode(CnodeOutcome::KvList {
                entries: vec![node_entry(1, 7001)],
                next_cursor: "fs/nodes/1".to_string(),
            }),
            &mut routing,
        );
        assert!(matches!(
            step2,
            FsStep::Need(FsNeed::Cnode(CnodeOp::KvList { cursor, .. })) if cursor == "fs/nodes/1"
        ));

        let done = m.resume(
            FsResume::Cnode(CnodeOutcome::KvList {
                entries: vec![node_entry(2, 7002)],
                next_cursor: String::new(),
            }),
            &mut routing,
        );
        assert!(matches!(done, FsStep::Done(Ok(ref list)) if list.len() == 2));
        assert_eq!(routing.nodes.get(&1), Some(&addr(7001)));
        assert_eq!(routing.nodes.get(&2), Some(&addr(7002)));

        let mut bad = DiscoverNodesMachine::new();
        let _ = bad.start(&mut routing);
        let _ = bad.resume(
            FsResume::Cnode(CnodeOutcome::KvList {
                entries: Vec::new(),
                next_cursor: "fs/nodes/5".to_string(),
            }),
            &mut routing,
        );
        let err = bad.resume(
            FsResume::Cnode(CnodeOutcome::KvList {
                entries: Vec::new(),
                next_cursor: "fs/nodes/5".to_string(),
            }),
            &mut routing,
        );
        assert!(matches!(err, FsStep::Done(Err(FsClientError::Protocol(_)))));
    }

    #[test]
    fn call_shard_fails_over_from_stale_cache_to_lease_owner() {
        let mut routing = FsSharedRouting::new();
        routing.nodes.insert(1, addr(7001));
        routing.nodes.insert(2, addr(7002));
        routing.shard_owners.insert(0, addr(7001));

        let mut m = CallShardMachine::new(
            0,
            FsRequest::Lookup {
                shard_id: 0,
                parent: 1,
                name: "a".to_string(),
            },
        );
        assert!(matches!(
            m.start(&mut routing),
            FsStep::Need(FsNeed::Lfs { addr: a, .. }) if a == addr(7001)
        ));

        let s2 = m.resume(
            FsResume::Lfs(Err(FsClientError::Rpc {
                code: CODE_NOT_OWNER,
                message: "moved".to_string(),
            })),
            &mut routing,
        );
        assert!(!routing.shard_owners.contains_key(&0));
        assert!(matches!(
            s2,
            FsStep::Need(FsNeed::Cnode(CnodeOp::LeaseGet { .. }))
        ));

        let s3 = m.resume(
            FsResume::Cnode(CnodeOutcome::LeaseGet(Some(LeaseRecord {
                key: lease_key(0),
                owner: Some(2),
                lease_epoch: 9,
                lease_until_ms: 999_999,
            }))),
            &mut routing,
        );
        assert!(matches!(
            s3,
            FsStep::Need(FsNeed::Lfs { addr: a, .. }) if a == addr(7002)
        ));

        let body = FsResponse::Lookup(Some(DirEntry::Inode(42))).to_capnp();
        let done = m.resume(FsResume::Lfs(Ok(body)), &mut routing);
        assert!(matches!(
            done,
            FsStep::Done(Ok(FsResponse::Lookup(Some(DirEntry::Inode(42)))))
        ));
        assert_eq!(routing.shard_owners.get(&0), Some(&addr(7002)));
    }

    #[test]
    fn readdir_paginates_and_rejects_backwards_cursor() {
        let mut routing = FsSharedRouting::new();
        routing.nodes.insert(1, addr(7001));
        routing.shard_owners.insert(0, addr(7001));

        let mut m = ReaddirMachine::new("/");
        assert!(matches!(
            m.start(&mut routing),
            FsStep::Need(FsNeed::Lfs { .. })
        ));

        let page1 = FsResponse::Readdir {
            entries: vec![("a".to_string(), DirEntry::Inode(2))],
            has_more: true,
            next_cursor: "a".to_string(),
        }
        .to_capnp();
        assert!(matches!(
            m.resume(FsResume::Lfs(Ok(page1)), &mut routing),
            FsStep::Need(FsNeed::Lfs { .. })
        ));

        let page2 = FsResponse::Readdir {
            entries: vec![("b".to_string(), DirEntry::Inode(3))],
            has_more: false,
            next_cursor: String::new(),
        }
        .to_capnp();
        match m.resume(FsResume::Lfs(Ok(page2)), &mut routing) {
            FsStep::Done(Ok(entries)) => {
                assert_eq!(entries.len(), 2);
                assert_eq!(entries[0].0, "a");
                assert_eq!(entries[1].0, "b");
            }
            other => panic!("expected Ok(2 entries), got {other:?}"),
        }

        let mut bad = ReaddirMachine::new("/");
        assert!(matches!(
            bad.start(&mut routing),
            FsStep::Need(FsNeed::Lfs { .. })
        ));
        let p1 = FsResponse::Readdir {
            entries: vec![("b".to_string(), DirEntry::Inode(2))],
            has_more: true,
            next_cursor: "b".to_string(),
        }
        .to_capnp();
        assert!(matches!(
            bad.resume(FsResume::Lfs(Ok(p1)), &mut routing),
            FsStep::Need(FsNeed::Lfs { .. })
        ));
        let p2 = FsResponse::Readdir {
            entries: vec![("a".to_string(), DirEntry::Inode(3))],
            has_more: true,
            next_cursor: "a".to_string(),
        }
        .to_capnp();
        assert!(matches!(
            bad.resume(FsResume::Lfs(Ok(p2)), &mut routing),
            FsStep::Done(Err(FsClientError::Protocol(_)))
        ));
    }
}
