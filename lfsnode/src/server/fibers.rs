//! Non-blocking fiber adapters for `lfsnode` lane reactors.
//!
//! Moves blocking shard open/promote, cold LSM reads, WAL rollover,
//! LSM flush/checkpoint, and admin operations into `reactor::GenericFiber`
//! tasks driven by `AsyncCnodeClient` and `AsyncSnodeClient` on the lane's
//! single shared `laneio::Ring`.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::sync::Arc;

use cnode::kv::{KvEntry, LeaseRecord};
use cnode::map::{ChunkId, ClusterMap, CnodeCommand, MapEpoch, PoolId, ProtectionSpec};
use morze_cnode_client::sansio::{CnodeOp, CnodeOutcome};
use morze_snode_client::fiber_client::SnodeFiberOp;
use morze_snode_client::{AsyncSnodeOutcome, SnodeClientError, CODE_NOT_FOUND, CODE_SEALED};
use reactor::fiber::{GenericFiber, GenericFiberApi};
use shinkansen::rpc::dispatch::Reply;

use crate::lsm_shard::{LsmShard, ReplyTarget, ShardReply};
use crate::lsm_store::{LsmMetadataStore, LsmStoreConfig};
use crate::model::FsError;
use crate::shard::ShardEngine;
use crate::shard_table::{self, FsShardId, InodeId, MergeAbortOutcome, ShardState};
use crate::traits::{CoordClient, CoordError, ShardStore, StoreError};
use crate::wire::{FsRequest, FsResponse, CODE_FS_ERR, CODE_NOT_OWNER};

const DEFAULT_PROTECTION: ProtectionSpec = ProtectionSpec::Replicate { n: 3, w: 2 };
const LIST_PAGE_LIMIT: u32 = 256;

/// Operation yielded by a lane shard fiber.
#[derive(Debug)]
pub enum LfsFiberOp {
    Cnode(CnodeOp),
    Snode(SnodeFiberOp),
}

/// Completion delivered back into a lane shard fiber.
#[derive(Debug)]
pub enum LfsFiberOutcome {
    Cnode(CnodeOutcome),
    Snode(AsyncSnodeOutcome),
}

/// Outcome of opening or promoting a shard inside a fiber.
pub type OpenShardResult =
    Result<(Box<LsmShard>, u64, ClusterMap), (FsError, Option<ShardEngine>)>;

/// Terminal result returned when a shard fiber completes.
pub enum FiberResult {
    Opened {
        shard_id: FsShardId,
        result: Box<OpenShardResult>,
    },
    ColdRead {
        shard_id: FsShardId,
        shard: Box<LsmShard>,
        target: ReplyTarget,
        reply: Reply,
        hit: bool,
    },
    MutationWithStore {
        shard_id: FsShardId,
        shard: Box<LsmShard>,
        target: ReplyTarget,
        result: Result<(), FsError>,
        auto_split_dir: Option<InodeId>,
    },
    RolledWal {
        shard_id: FsShardId,
        shard: Box<LsmShard>,
        result: Result<(), FsError>,
        retry_pending: bool,
    },
    FlushedAndCheckpointed {
        shard_id: FsShardId,
        shard: Box<LsmShard>,
        stale_lease: bool,
        checkpoint_error: bool,
        lsm_mirror_error: bool,
        needs_compaction: bool,
    },
    AdminDone {
        shard_id: FsShardId,
        shard: Box<LsmShard>,
        target: ReplyTarget,
        reply: Reply,
        stale_lease: bool,
        checkpoint_error: bool,
        split_completed: bool,
        was_split: bool,
    },
    MergeAutoAborted {
        shard_id: FsShardId,
        shard: Box<LsmShard>,
        stale_lease: bool,
        error: Option<String>,
    },
}

/// Convert a [`ShardReply`] into a `shinkansen` RPC [`Reply`].
#[inline]
pub fn shard_reply_to_rpc(r: ShardReply) -> Reply {
    if r.is_ok() {
        Reply::ok(r.payload)
    } else {
        Reply::err_owned(r.status, String::from_utf8_lossy(&r.payload).into_owned())
    }
}

/// Map an [`FsError`] to a wire [`Reply`].
pub fn err_to_reply(err: FsError) -> Reply {
    let code = err.wire_code();
    let msg = err.to_string();
    if code == CODE_FS_ERR && msg.contains("held by node") {
        Reply::err_owned(CODE_NOT_OWNER, msg)
    } else {
        Reply::err_owned(code, msg)
    }
}

/// Safe single-threaded `CoordClient` backed by fiber yields to `AsyncCnodeClient`.
pub struct FiberCoordClient<'a, 'b, 'c> {
    api: &'a RefCell<&'b mut GenericFiberApi<'c, LfsFiberOp, LfsFiberOutcome>>,
    cached_map: RefCell<Option<ClusterMap>>,
}

impl<'a, 'b, 'c> FiberCoordClient<'a, 'b, 'c> {
    pub fn new(
        api: &'a RefCell<&'b mut GenericFiberApi<'c, LfsFiberOp, LfsFiberOutcome>>,
    ) -> Self {
        Self {
            api,
            cached_map: RefCell::new(None),
        }
    }

    pub fn with_cached_map(
        api: &'a RefCell<&'b mut GenericFiberApi<'c, LfsFiberOp, LfsFiberOutcome>>,
        cached_map: Option<ClusterMap>,
    ) -> Self {
        Self {
            api,
            cached_map: RefCell::new(cached_map),
        }
    }

    fn call(&self, op: CnodeOp) -> Result<CnodeOutcome, CoordError> {
        let mut api = self.api.borrow_mut();
        match api.yield_op(LfsFiberOp::Cnode(op)) {
            LfsFiberOutcome::Cnode(v) => Ok(v),
            LfsFiberOutcome::Snode(_) => {
                Err(CoordError::Unavailable("unexpected snode outcome".into()))
            }
        }
    }
}

impl CoordClient for FiberCoordClient<'_, '_, '_> {
    fn get_map(&self) -> Result<ClusterMap, CoordError> {
        let mut cached = self.cached_map.borrow_mut();
        let Some(cur) = cached.as_mut() else {
            return match self.call(CnodeOp::GetMap { since_epoch: 0 })? {
                CnodeOutcome::Map(m) => {
                    *cached = Some(m.clone());
                    Ok(m)
                }
                CnodeOutcome::Error(e) => Err(crate::cnode_coord::map_cnode_err(e)),
                _ => Err(CoordError::Unavailable("expected Map".into())),
            };
        };
        match self.call(CnodeOp::SyncMap {
            since_epoch: cur.map_epoch,
        })? {
            CnodeOutcome::MapOpt(None) => Ok(cur.clone()),
            CnodeOutcome::MapOpt(Some(full)) => {
                *cur = full.clone();
                Ok(full)
            }
            CnodeOutcome::MapDeltas { map_epoch, deltas } => {
                let mut patched = cur.clone();
                let mut ok = true;
                for d in &deltas {
                    if patched.apply_delta(d).is_err() {
                        ok = false;
                        break;
                    }
                }
                if ok && patched.map_epoch == map_epoch {
                    *cur = patched.clone();
                    Ok(patched)
                } else {
                    match self.call(CnodeOp::GetMap { since_epoch: 0 })? {
                        CnodeOutcome::Map(m) => {
                            *cur = m.clone();
                            Ok(m)
                        }
                        CnodeOutcome::Error(e) => Err(crate::cnode_coord::map_cnode_err(e)),
                        _ => Err(CoordError::Unavailable("expected Map".into())),
                    }
                }
            }
            CnodeOutcome::Error(e) => Err(crate::cnode_coord::map_cnode_err(e)),
            _ => Err(CoordError::Unavailable("expected SyncMap".into())),
        }
    }

    fn propose(&self, cmd: CnodeCommand) -> Result<MapEpoch, CoordError> {
        match self.call(CnodeOp::Propose(cmd))? {
            CnodeOutcome::Proposed(ep) => Ok(ep),
            CnodeOutcome::Error(e) => Err(crate::cnode_coord::map_cnode_err(e)),
            _ => Err(CoordError::Unavailable("expected Proposed".into())),
        }
    }

    fn kv_get(&self, key: &str) -> Result<Option<KvEntry>, CoordError> {
        match self.call(CnodeOp::KvGet {
            key: key.to_string(),
        })? {
            CnodeOutcome::KvGet(v) => Ok(v.map(|(_, entry)| entry)),
            CnodeOutcome::Error(e) => Err(crate::cnode_coord::map_cnode_err(e)),
            _ => Err(CoordError::Unavailable("expected KvGet".into())),
        }
    }

    fn kv_list(&self, prefix: &str) -> Result<BTreeMap<String, KvEntry>, CoordError> {
        let mut out = BTreeMap::new();
        let mut cursor = String::new();
        loop {
            match self.call(CnodeOp::KvList {
                prefix: prefix.to_string(),
                cursor: cursor.clone(),
                limit: LIST_PAGE_LIMIT,
            })? {
                CnodeOutcome::KvList {
                    entries,
                    next_cursor,
                } => {
                    let empty = entries.is_empty();
                    for (k, v) in entries {
                        out.insert(k, v);
                    }
                    if next_cursor.is_empty() || next_cursor == cursor || empty {
                        break;
                    }
                    cursor = next_cursor;
                }
                CnodeOutcome::Error(e) => return Err(crate::cnode_coord::map_cnode_err(e)),
                _ => return Err(CoordError::Unavailable("expected KvList".into())),
            }
        }
        Ok(out)
    }

    fn lease_get(&self, key: &str) -> Result<Option<LeaseRecord>, CoordError> {
        match self.call(CnodeOp::LeaseGet {
            key: key.to_string(),
        })? {
            CnodeOutcome::LeaseGet(v) => Ok(v),
            CnodeOutcome::Error(e) => Err(crate::cnode_coord::map_cnode_err(e)),
            _ => Err(CoordError::Unavailable("expected LeaseGet".into())),
        }
    }

    fn lease_list(&self, prefix: &str) -> Result<BTreeMap<String, LeaseRecord>, CoordError> {
        let mut out = BTreeMap::new();
        let mut cursor = String::new();
        loop {
            match self.call(CnodeOp::LeaseList {
                prefix: prefix.to_string(),
                cursor: cursor.clone(),
                limit: LIST_PAGE_LIMIT,
            })? {
                CnodeOutcome::LeaseList {
                    leases,
                    next_cursor,
                } => {
                    let empty = leases.is_empty();
                    for rec in leases {
                        out.insert(rec.key.clone(), rec);
                    }
                    if next_cursor.is_empty() || next_cursor == cursor || empty {
                        break;
                    }
                    cursor = next_cursor;
                }
                CnodeOutcome::Error(e) => return Err(crate::cnode_coord::map_cnode_err(e)),
                _ => return Err(CoordError::Unavailable("expected LeaseList".into())),
            }
        }
        Ok(out)
    }
}

/// Safe single-threaded `ShardStore` backed by fiber yields to `AsyncSnodeClient`.
pub struct FiberShardStore<'a, 'b, 'c> {
    api: &'a RefCell<&'b mut GenericFiberApi<'c, LfsFiberOp, LfsFiberOutcome>>,
    map: RefCell<Option<Arc<ClusterMap>>>,
}

impl<'a, 'b, 'c> FiberShardStore<'a, 'b, 'c> {
    pub fn new(
        api: &'a RefCell<&'b mut GenericFiberApi<'c, LfsFiberOp, LfsFiberOutcome>>,
        map: Option<Arc<ClusterMap>>,
    ) -> Self {
        Self {
            api,
            map: RefCell::new(map),
        }
    }

    fn call(&self, op: SnodeFiberOp) -> Result<AsyncSnodeOutcome, StoreError> {
        const MAX_OVERLOADED_RETRIES: usize = 8;
        for attempt in 0..MAX_OVERLOADED_RETRIES {
            let outcome = {
                let mut api = self.api.borrow_mut();
                match api.yield_op(LfsFiberOp::Snode(op.clone())) {
                    LfsFiberOutcome::Snode(v) => v,
                    LfsFiberOutcome::Cnode(_) => {
                        return Err(StoreError::Io("unexpected cnode outcome".into()))
                    }
                }
            };
            let is_overloaded = matches!(
                &outcome,
                AsyncSnodeOutcome::Error(err)
                    if Self::is_overloaded(err)
            );
            if is_overloaded && attempt + 1 < MAX_OVERLOADED_RETRIES {
                let cached = self.map.borrow().as_deref().cloned();
                let coord = FiberCoordClient::with_cached_map(self.api, cached);
                if let Ok(m) = coord.get_map() {
                    *self.map.borrow_mut() = Some(Arc::new(m));
                }
                continue;
            }
            return Ok(outcome);
        }
        unreachable!()
    }

    fn is_overloaded(err: &SnodeClientError) -> bool {
        let code = shinkansen::rpc::dispatch::CODE_OVERLOADED;
        matches!(
            err,
            SnodeClientError::Rpc { code: c, .. } if *c == code
        ) || matches!(
            err,
            SnodeClientError::QuorumNotReached {
                last_status_code: Some(c),
                ..
            } | SnodeClientError::AllReplicasFailed {
                last_status_code: Some(c),
                ..
            } if *c == code
        )
    }

    fn protection_for(&self, pool_id: PoolId) -> ProtectionSpec {
        if let Some(m) = self.map.borrow().as_ref() {
            if let Some(p) = m.pools.get(&pool_id) {
                return p.policy.default_protection;
            }
        }
        // Fallback: refresh map once over the fiber if pool isn't cached.
        let cached = self.map.borrow().as_deref().cloned();
        let coord = FiberCoordClient::with_cached_map(self.api, cached);
        if let Ok(m) = coord.get_map() {
            let prot = m
                .pools
                .get(&pool_id)
                .map(|p| p.policy.default_protection)
                .unwrap_or(DEFAULT_PROTECTION);
            *self.map.borrow_mut() = Some(Arc::new(m));
            return prot;
        }
        DEFAULT_PROTECTION
    }

    fn map_err(err: SnodeClientError) -> StoreError {
        match err {
            SnodeClientError::Rpc {
                code: CODE_SEALED,
                message,
            } => StoreError::Sealed(message),
            other => StoreError::Io(other.to_string()),
        }
    }

    fn is_not_found(err: &SnodeClientError) -> bool {
        matches!(
            err,
            SnodeClientError::Rpc {
                code: CODE_NOT_FOUND,
                ..
            } | SnodeClientError::AllReplicasFailed {
                last_status_code: Some(CODE_NOT_FOUND),
                ..
            } | SnodeClientError::QuorumNotReached {
                acked: 0,
                last_status_code: Some(CODE_NOT_FOUND),
                ..
            }
        )
    }
}

impl ShardStore for FiberShardStore<'_, '_, '_> {
    fn put_chunk(&self, pool_id: PoolId, chunk_id: ChunkId, data: &[u8]) -> Result<(), StoreError> {
        let prot = self.protection_for(pool_id);
        self.put_chunk_protected(pool_id, chunk_id, data, &prot)
    }

    fn put_chunk_protected(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
        protection: &ProtectionSpec,
    ) -> Result<(), StoreError> {
        match self.call(SnodeFiberOp::Put {
            pool_id,
            chunk_id,
            data: data.to_vec(),
            prot: *protection,
        })? {
            AsyncSnodeOutcome::PutOk { .. } => Ok(()),
            AsyncSnodeOutcome::Error(e) => Err(Self::map_err(e)),
            _ => Err(StoreError::Io("expected PutOk".into())),
        }
    }

    fn append_chunk(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        data: &[u8],
    ) -> Result<u64, StoreError> {
        let prot = self.protection_for(pool_id);
        match self.call(SnodeFiberOp::Append {
            pool_id,
            chunk_id,
            offset,
            data: data.to_vec(),
            prot,
        })? {
            AsyncSnodeOutcome::AppendOk { new_len, .. } => Ok(new_len),
            AsyncSnodeOutcome::Error(e) => Err(Self::map_err(e)),
            _ => Err(StoreError::Io("expected AppendOk".into())),
        }
    }

    fn get_chunk(&self, pool_id: PoolId, chunk_id: ChunkId) -> Result<Vec<u8>, StoreError> {
        let prot = self.protection_for(pool_id);
        self.get_chunk_protected(pool_id, chunk_id, &prot)
    }

    fn get_chunk_protected(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
    ) -> Result<Vec<u8>, StoreError> {
        match self.call(SnodeFiberOp::Get {
            pool_id,
            chunk_id,
            prot: *protection,
        })? {
            AsyncSnodeOutcome::GetOk { data } => Ok(data),
            AsyncSnodeOutcome::Error(e) if Self::is_not_found(&e) => {
                Err(StoreError::NotFound { pool_id, chunk_id })
            }
            AsyncSnodeOutcome::Error(e) => Err(Self::map_err(e)),
            _ => Err(StoreError::Io("expected GetOk".into())),
        }
    }

    fn get_range(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>, StoreError> {
        let prot = self.protection_for(pool_id);
        self.get_range_protected(pool_id, chunk_id, offset, len, &prot)
    }

    fn get_range_protected(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: usize,
        protection: &ProtectionSpec,
    ) -> Result<Vec<u8>, StoreError> {
        let len_u32 = u32::try_from(len)
            .map_err(|_| StoreError::Io(format!("get_range len {len} exceeds u32::MAX")))?;
        match self.call(SnodeFiberOp::GetRange {
            pool_id,
            chunk_id,
            offset,
            len: len_u32,
            prot: *protection,
        })? {
            AsyncSnodeOutcome::GetOk { data } => Ok(data),
            AsyncSnodeOutcome::Error(e) if Self::is_not_found(&e) => {
                Err(StoreError::NotFound { pool_id, chunk_id })
            }
            AsyncSnodeOutcome::Error(e) => Err(Self::map_err(e)),
            _ => Err(StoreError::Io("expected GetOk".into())),
        }
    }

    fn delete_chunk(&self, pool_id: PoolId, chunk_id: ChunkId) -> Result<(), StoreError> {
        let prot = self.protection_for(pool_id);
        self.delete_chunk_protected(pool_id, chunk_id, &prot)
    }

    fn delete_chunk_protected(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
    ) -> Result<(), StoreError> {
        match self.call(SnodeFiberOp::Delete {
            pool_id,
            chunk_id,
            prot: *protection,
        })? {
            AsyncSnodeOutcome::DeleteOk { .. } => Ok(()),
            AsyncSnodeOutcome::Error(e) => Err(Self::map_err(e)),
            _ => Err(StoreError::Io("expected DeleteOk".into())),
        }
    }

    fn seal_chunk(&self, pool_id: PoolId, chunk_id: ChunkId) -> Result<u64, StoreError> {
        let prot = self.protection_for(pool_id);
        match self.call(SnodeFiberOp::Seal {
            pool_id,
            chunk_id,
            prot,
        })? {
            AsyncSnodeOutcome::SealOk { final_len } => Ok(final_len),
            AsyncSnodeOutcome::Error(e) if Self::is_not_found(&e) => {
                Err(StoreError::NotFound { pool_id, chunk_id })
            }
            AsyncSnodeOutcome::Error(e) => Err(Self::map_err(e)),
            _ => Err(StoreError::Io("expected SealOk".into())),
        }
    }

    fn chunk_len(&self, _pool_id: PoolId, _chunk_id: ChunkId) -> Result<u64, StoreError> {
        Err(StoreError::Io(
            "chunk_len not supported on lane fiber store".into(),
        ))
    }

    fn list_chunks(&self, _pool_id: PoolId) -> Result<Vec<ChunkId>, StoreError> {
        Err(StoreError::Io(
            "list_chunks not supported on lane fiber store".into(),
        ))
    }
}

fn best_effort_release_lease(
    shard_id: FsShardId,
    node_id: u64,
    known_epoch: Option<u64>,
    coord: &dyn CoordClient,
) {
    let key = shard_table::lease_key(shard_id);
    if let Ok(Some(rec)) = coord.lease_get(&key) {
        if rec.owner == Some(node_id) {
            if let Some(ep) = known_epoch {
                if rec.lease_epoch != ep {
                    return;
                }
            }
            let _ = coord.propose(CnodeCommand::ReleaseLease {
                key,
                owner: node_id,
                lease_epoch: rec.lease_epoch,
            });
        }
    }
}

/// Spawn a fiber that acquires the shard lease, opens/promotes the shard, and
/// optionally opens its `LsmMetadataStore`.
#[allow(clippy::too_many_arguments)]
pub fn spawn_open_shard_fiber(
    shard_id: FsShardId,
    node_id: u64,
    lease_ttl_ms: u64,
    now: u64,
    use_lsm: bool,
    max_cached_inodes: Option<usize>,
    standby: Option<ShardEngine>,
) -> GenericFiber<LfsFiberOp, LfsFiberOutcome, FiberResult> {
    GenericFiber::spawn(move |api| {
        let api_cell = RefCell::new(api);
        let coord = FiberCoordClient::new(&api_cell);
        let map = match coord.get_map() {
            Ok(m) => m,
            Err(e) => {
                return FiberResult::Opened {
                    shard_id,
                    result: Box::new(Err((FsError::Coord(e), standby))),
                };
            }
        };
        let store = FiberShardStore::new(&api_cell, Some(Arc::new(map.clone())));
        let shards = shard_table::load_shard_table(&coord);
        let Some(rec) = shards.get(&shard_id) else {
            return FiberResult::Opened {
                shard_id,
                result: Box::new(Err((
                    FsError::InvalidState(format!("shard {shard_id} missing")),
                    standby,
                ))),
            };
        };
        if rec.state == ShardState::Dissolved {
            return FiberResult::Opened {
                shard_id,
                result: Box::new(Err((
                    FsError::InvalidState(format!("shard {shard_id} is dissolved")),
                    standby,
                ))),
            };
        }
        let lease_until = now.saturating_add(lease_ttl_ms);
        let engine = if let Some(sb) = standby {
            match ShardEngine::promote_standby(sb, node_id, lease_until, now, &coord, &store) {
                Ok(promoted) => promoted,
                Err(e) => {
                    best_effort_release_lease(shard_id, node_id, None, &coord);
                    let refreshed =
                        ShardEngine::open_standby_readonly(shard_id, &coord, &store).ok();
                    return FiberResult::Opened {
                        shard_id,
                        result: Box::new(Err((e, refreshed))),
                    };
                }
            }
        } else {
            match ShardEngine::open_from_store(shard_id, node_id, lease_until, now, &coord, &store)
            {
                Ok(eng) => eng,
                Err(e) => {
                    best_effort_release_lease(shard_id, node_id, None, &coord);
                    return FiberResult::Opened {
                        shard_id,
                        result: Box::new(Err((e, None))),
                    };
                }
            }
        };
        let lease_epoch = engine.lease_epoch;
        let meta_pool_id = engine.meta_pool_id;
        let mut lsm_shard = LsmShard::new(engine);
        if rec.state == ShardState::Merging {
            if rec.merge_deadline_ms > 0 && now >= rec.merge_deadline_ms {
                match shard_table::abort_expired_merge(&coord, shard_id, lease_epoch, now) {
                    Ok(MergeAbortOutcome::Aborted | MergeAbortOutcome::AlreadyActive) => {
                        lsm_shard.frozen = false;
                        lsm_shard.merge_deadline_ms = 0;
                    }
                    Ok(MergeAbortOutcome::StillMerging { deadline_ms }) => {
                        lsm_shard.frozen = true;
                        lsm_shard.merge_deadline_ms = deadline_ms;
                    }
                    Ok(MergeAbortOutcome::Dissolved) => {
                        best_effort_release_lease(shard_id, node_id, Some(lease_epoch), &coord);
                        return FiberResult::Opened {
                            shard_id,
                            result: Box::new(Err((
                                FsError::InvalidState(format!("shard {shard_id} is dissolved")),
                                None,
                            ))),
                        };
                    }
                    Err(e) => {
                        best_effort_release_lease(shard_id, node_id, Some(lease_epoch), &coord);
                        return FiberResult::Opened {
                            shard_id,
                            result: Box::new(Err((e, None))),
                        };
                    }
                }
            } else {
                lsm_shard.frozen = true;
                lsm_shard.merge_deadline_ms = rec.merge_deadline_ms;
            }
        }
        if use_lsm {
            let lsm_cfg = LsmStoreConfig::new(shard_id, meta_pool_id);
            let lsm = match LsmMetadataStore::open_with_wal(lsm_cfg, &coord, &store) {
                Ok(lsm) => lsm,
                Err(e) => {
                    best_effort_release_lease(shard_id, node_id, Some(lease_epoch), &coord);
                    return FiberResult::Opened {
                        shard_id,
                        result: Box::new(Err((e, None))),
                    };
                }
            };
            lsm_shard = lsm_shard.with_lsm(lsm);
            if let Err(e) = lsm_shard.sync_lsm_from_engine(&store) {
                best_effort_release_lease(shard_id, node_id, Some(lease_epoch), &coord);
                return FiberResult::Opened {
                    shard_id,
                    result: Box::new(Err((e, None))),
                };
            }
            if let Some(cap) = max_cached_inodes {
                lsm_shard = lsm_shard.with_max_cached_inodes(Some(cap));
            }
        }
        FiberResult::Opened {
            shard_id,
            result: Box::new(Ok((Box::new(lsm_shard), lease_epoch, map))),
        }
    })
}

/// Spawn a fiber for a cold LSM read (`Lookup`, `Stat`, `Readdir`).
pub fn spawn_cold_read_fiber(
    shard_id: FsShardId,
    mut shard: Box<LsmShard>,
    req: FsRequest,
    target: ReplyTarget,
    now: u64,
    map: Option<Arc<ClusterMap>>,
) -> GenericFiber<LfsFiberOp, LfsFiberOutcome, FiberResult> {
    GenericFiber::spawn(move |api| {
        let api_cell = RefCell::new(api);
        let store = FiberShardStore::new(&api_cell, map);
        let (reply, hit) = match req {
            FsRequest::Lookup { parent, name, .. } => {
                match shard.lookup_with_store(parent, &name, now, &store) {
                    Ok(entry) => (Reply::ok(FsResponse::Lookup(entry).to_capnp()), false),
                    Err(e) => (err_to_reply(e), false),
                }
            }
            FsRequest::Stat { inode, .. } => match shard.stat_with_store(inode, now, &store) {
                Ok(ino) => (Reply::ok(FsResponse::Stat(ino).to_capnp()), false),
                Err(e) => (err_to_reply(e), false),
            },
            FsRequest::Readdir {
                dir, cursor, limit, ..
            } => match shard.readdir_page_with_store(dir, &cursor, limit, now, &store) {
                Ok((entries, has_more, next_cursor)) => (
                    Reply::ok(
                        FsResponse::Readdir {
                            entries,
                            has_more,
                            next_cursor,
                        }
                        .to_capnp(),
                    ),
                    false,
                ),
                Err(e) => (err_to_reply(e), false),
            },
            FsRequest::GetDirSettings { dir, .. } => {
                match shard.get_dir_settings_with_store(dir, now, &store) {
                    Ok(s) => (Reply::ok(FsResponse::GetDirSettings(s).to_capnp()), false),
                    Err(e) => (err_to_reply(e), false),
                }
            }
            _ => (Reply::err(CODE_FS_ERR, "unsupported cold read op"), false),
        };
        FiberResult::ColdRead {
            shard_id,
            shard,
            target,
            reply,
            hit,
        }
    })
}

/// Spawn a fiber that enqueues a mutation whose validation may fault cold LSM state.
pub fn spawn_mutation_with_store_fiber(
    shard_id: FsShardId,
    mut shard: Box<LsmShard>,
    req: FsRequest,
    target: ReplyTarget,
    now: u64,
    auto_split_dir: Option<InodeId>,
    map: Option<Arc<ClusterMap>>,
) -> GenericFiber<LfsFiberOp, LfsFiberOutcome, FiberResult> {
    GenericFiber::spawn(move |api| {
        let api_cell = RefCell::new(api);
        let store = FiberShardStore::new(&api_cell, map);
        let result = shard.enqueue_mutation_with_store(req, target, now, Some(&store));
        FiberResult::MutationWithStore {
            shard_id,
            shard,
            target,
            result,
            auto_split_dir,
        }
    })
}

/// Spawn a fiber that seals and rolls the active WAL segment.
pub fn spawn_roll_wal_fiber(
    shard_id: FsShardId,
    mut shard: Box<LsmShard>,
    retry_pending: bool,
    map: Option<Arc<ClusterMap>>,
) -> GenericFiber<LfsFiberOp, LfsFiberOutcome, FiberResult> {
    GenericFiber::spawn(move |api| {
        let api_cell = RefCell::new(api);
        let coord = FiberCoordClient::with_cached_map(&api_cell, map.as_deref().cloned());
        let store = FiberShardStore::new(&api_cell, map);
        let result = shard.engine.seal_and_roll_wal(&coord, &store);
        FiberResult::RolledWal {
            shard_id,
            shard,
            result,
            retry_pending,
        }
    })
}

/// Spawn a fiber that flushes LSM memtable and/or checkpoints the shard WAL.
pub fn spawn_flush_and_checkpoint_fiber(
    shard_id: FsShardId,
    mut shard: Box<LsmShard>,
    ckpt_chunk: Option<ChunkId>,
    flush_lsm: bool,
    map: Option<Arc<ClusterMap>>,
) -> GenericFiber<LfsFiberOp, LfsFiberOutcome, FiberResult> {
    GenericFiber::spawn(move |api| {
        let api_cell = RefCell::new(api);
        let coord = FiberCoordClient::with_cached_map(&api_cell, map.as_deref().cloned());
        let store = FiberShardStore::new(&api_cell, map);
        let mut stale_lease = false;
        let mut checkpoint_error = false;
        let mut lsm_mirror_error = false;

        if flush_lsm && !shard.compact_inflight && shard.lsm_should_flush() {
            match shard.flush_lsm_memtable_only(&store, &coord) {
                Ok(_) => {}
                Err(FsError::StaleLease(_)) => stale_lease = true,
                Err(_) => lsm_mirror_error = true,
            }
        }
        if !stale_lease {
            if let Some(chunk) = ckpt_chunk {
                match shard.hydrate_engine_from_lsm(&store) {
                    Ok(()) => match shard.engine.checkpoint_and_gc(chunk, &coord, &store) {
                        Ok(()) => {
                            if !shard.compact_inflight {
                                match shard.flush_lsm_memtable_only(&store, &coord) {
                                    Ok(_) => {}
                                    Err(FsError::StaleLease(_)) => stale_lease = true,
                                    Err(_) => lsm_mirror_error = true,
                                }
                            }
                        }
                        Err(FsError::StaleLease(_)) => stale_lease = true,
                        Err(_) => checkpoint_error = true,
                    },
                    Err(FsError::StaleLease(_)) => stale_lease = true,
                    Err(_) => checkpoint_error = true,
                }
            }
        }
        let needs_compaction = !stale_lease && shard.lsm_needs_compaction() && !shard.compact_inflight;
        FiberResult::FlushedAndCheckpointed {
            shard_id,
            shard,
            stale_lease,
            checkpoint_error,
            lsm_mirror_error,
            needs_compaction,
        }
    })
}

/// Spawn a fiber that auto-aborts an abandoned merge whose deadline has elapsed.
pub fn spawn_auto_abort_merge_fiber(
    shard_id: FsShardId,
    mut shard: Box<LsmShard>,
    now: u64,
    map: Option<Arc<ClusterMap>>,
) -> GenericFiber<LfsFiberOp, LfsFiberOutcome, FiberResult> {
    GenericFiber::spawn(move |api| {
        let api_cell = RefCell::new(api);
        let coord = FiberCoordClient::with_cached_map(&api_cell, map.as_deref().cloned());
        let (stale_lease, error) = match shard_table::abort_expired_merge(
            &coord,
            shard_id,
            shard.engine.lease_epoch,
            now,
        ) {
            Ok(MergeAbortOutcome::Aborted | MergeAbortOutcome::AlreadyActive) => {
                shard.frozen = false;
                shard.merge_deadline_ms = 0;
                (false, None)
            }
            Ok(MergeAbortOutcome::StillMerging { deadline_ms }) => {
                shard.frozen = true;
                shard.merge_deadline_ms = deadline_ms;
                (false, None)
            }
            Ok(MergeAbortOutcome::Dissolved) => {
                (true, Some("shard dissolved during merge".into()))
            }
            Err(FsError::StaleLease(msg)) => (true, Some(msg)),
            Err(e) => (false, Some(e.to_string())),
        };
        FiberResult::MergeAutoAborted {
            shard_id,
            shard,
            stale_lease,
            error,
        }
    })
}

/// Spawn a fiber for an administrative shard operation (`Checkpoint`,
/// `SplitSubtree`, `PrepareMerge`, `CompleteMerge`, `AbortMerge`).
#[allow(clippy::too_many_arguments)]
pub fn spawn_admin_fiber(
    shard_id: FsShardId,
    mut shard: Box<LsmShard>,
    req: FsRequest,
    target: ReplyTarget,
    chunk_id: ChunkId,
    num_lanes: usize,
    merge_timeout_ms: u64,
    map: Option<Arc<ClusterMap>>,
) -> GenericFiber<LfsFiberOp, LfsFiberOutcome, FiberResult> {
    GenericFiber::spawn(move |api| {
        let api_cell = RefCell::new(api);
        let coord = FiberCoordClient::with_cached_map(&api_cell, map.as_deref().cloned());
        let store = FiberShardStore::new(&api_cell, map);
        let mut stale_lease = false;
        let mut checkpoint_error = false;
        let mut split_completed = false;
        let was_split = matches!(req, FsRequest::SplitSubtree { .. });

        let needs_hydrate = matches!(
            req,
            FsRequest::Checkpoint { .. }
                | FsRequest::SplitSubtree { .. }
                | FsRequest::PrepareMerge { .. }
                | FsRequest::CompleteMerge { .. }
        );
        if needs_hydrate {
            if let Err(e) = shard.hydrate_engine_from_lsm(&store) {
                if matches!(e, FsError::StaleLease(_)) {
                    stale_lease = true;
                }
                return FiberResult::AdminDone {
                    shard_id,
                    shard,
                    target,
                    reply: err_to_reply(e),
                    stale_lease,
                    checkpoint_error: matches!(req, FsRequest::Checkpoint { .. }),
                    split_completed: false,
                    was_split,
                };
            }
        }

        let reply = match req {
            FsRequest::Checkpoint { .. } => {
                match shard.engine.checkpoint_and_gc(chunk_id, &coord, &store) {
                    Ok(()) => match shard.flush_lsm_memtable_only(&store, &coord) {
                        Ok(_) => Reply::ok(FsResponse::Checkpoint(chunk_id).to_capnp()),
                        Err(FsError::StaleLease(e)) => {
                            stale_lease = true;
                            err_to_reply(FsError::StaleLease(e))
                        }
                        Err(e) => err_to_reply(e),
                    },
                    Err(FsError::StaleLease(e)) => {
                        stale_lease = true;
                        err_to_reply(FsError::StaleLease(e))
                    }
                    Err(e) => {
                        checkpoint_error = true;
                        err_to_reply(e)
                    }
                }
            }
            FsRequest::SplitSubtree {
                parent,
                name,
                child_shard_id,
                ..
            } => {
                let actual_child_shard_id = if target.peer_key == 0 && target.request_id == 0 {
                    let lanes = num_lanes.max(1);
                    let max_id = shard_table::load_shard_table(&coord)
                        .keys()
                        .max()
                        .copied()
                        .unwrap_or(0);
                    let min_id = max_id.saturating_add(1);
                    let desired_lane = (child_shard_id as usize) % lanes;
                    let cur_lane = (min_id as usize) % lanes;
                    let delta = (desired_lane + lanes - cur_lane) % lanes;
                    min_id.saturating_add(delta as FsShardId)
                } else {
                    child_shard_id
                };
                let pre_split = shard.engine.lookup(parent, &name).ok().map(|root| {
                    let (sub_inodes, sub_entries) = shard.engine.collect_subtree(root);
                    let removed_dirents: Vec<(InodeId, String)> =
                        sub_entries.into_iter().map(|(k, _)| k).collect();
                    (root, sub_inodes, removed_dirents)
                });
                match shard.engine.split_subtree(
                    parent,
                    &name,
                    actual_child_shard_id,
                    chunk_id,
                    &coord,
                    &store,
                ) {
                    Ok(child_root) => {
                        if let Some((root, sub_inodes, removed_dirents)) = pre_split {
                            if root == child_root {
                                if shard
                                    .mirror_split_to_lsm(
                                        parent,
                                        &name,
                                        actual_child_shard_id,
                                        child_root,
                                        &sub_inodes,
                                        &removed_dirents,
                                    )
                                    .is_err()
                                {
                                    shard.invalidate_lsm();
                                }
                            } else {
                                shard.invalidate_lsm();
                            }
                        } else {
                            shard.invalidate_lsm();
                        }
                        split_completed = true;
                        Reply::ok(FsResponse::SplitSubtree.to_capnp())
                    }
                    Err(e) => {
                        if matches!(e, FsError::StaleLease(_)) {
                            stale_lease = true;
                        }
                        err_to_reply(e)
                    }
                }
            }
            FsRequest::PrepareMerge {
                parent_shard_id, ..
            } => {
                let now = crate::server::lane::now_ms();
                match shard
                    .engine
                    .prepare_merge(parent_shard_id, now, merge_timeout_ms, &coord)
                {
                    Ok(snap) => {
                        shard.frozen = true;
                        shard.merge_deadline_ms = now.saturating_add(merge_timeout_ms);
                        Reply::ok(FsResponse::PrepareMerge(snap.into()).to_capnp())
                    }
                    Err(e) => {
                        if matches!(e, FsError::StaleLease(_)) {
                            stale_lease = true;
                        }
                        err_to_reply(e)
                    }
                }
            }
            FsRequest::CompleteMerge {
                parent,
                name,
                snapshot,
                ..
            } => {
                let snap_model: crate::shard::SubtreeSnapshot = snapshot.into();
                let imported_inodes = snap_model.inodes.clone();
                let imported_dirents = snap_model.dir_entries.clone();
                match shard
                    .engine
                    .complete_merge(parent, &name, snap_model, &coord, &store)
                {
                    Ok(()) => {
                        if shard
                            .mirror_merge_to_lsm(
                                parent,
                                &name,
                                &imported_inodes,
                                &imported_dirents,
                            )
                            .is_err()
                        {
                            shard.invalidate_lsm();
                        }
                        Reply::ok(FsResponse::CompleteMerge.to_capnp())
                    }
                    Err(e) => {
                        if matches!(e, FsError::StaleLease(_)) {
                            stale_lease = true;
                        }
                        err_to_reply(e)
                    }
                }
            }
            FsRequest::AbortMerge {
                parent_shard_id, ..
            } => match shard.engine.abort_merge(parent_shard_id, &coord) {
                Ok(()) => {
                    shard.frozen = false;
                    shard.merge_deadline_ms = 0;
                    Reply::ok(FsResponse::AbortMerge.to_capnp())
                }
                Err(e) => {
                    if matches!(e, FsError::StaleLease(_)) {
                        stale_lease = true;
                    }
                    err_to_reply(e)
                }
            },
            _ => Reply::err(CODE_FS_ERR, "unsupported admin op"),
        };

        FiberResult::AdminDone {
            shard_id,
            shard,
            target,
            reply,
            stale_lease,
            checkpoint_error,
            split_completed,
            was_split,
        }
    })
}
