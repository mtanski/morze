//! Single-threaded `lfsnode` metadata server running `ShardEngine` instances
//! + `shinkansen::Session<BatchIoUring>` with no Tokio runtime.

use std::collections::BTreeMap;
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cnode::wire::Anchor;
use cnode::{ChunkId, CnodeCommand, KvOp};
use shinkansen::bearer::BatchIoUring;
use shinkansen::client::Session;
use shinkansen::rpc::dispatch::{Event, HandlerOutcome, Reply, Request, RpcHandler};
use shinkansen::transport::Budget;

use crate::cnode_coord::CnodeCoordClient;
use crate::model::{DirEntry, FsError};
use crate::shard::ShardEngine;
use crate::shard_table::{self, FsShardId};
use crate::snode_store::SnodeShardStore;
use crate::traits::CoordClient;
use crate::wire::{
    FsRequest, FsResponse, LfsNodeInfo, LfsStatus, CODE_FS_ERR, CODE_NOT_OWNER, OP_LFS_REQ,
    OP_LFS_STATUS,
};

const SERVER_FRAME_SIZE: usize = 65_507;
const DEFAULT_MAX_INFLIGHT: usize = 64;
const DEFAULT_MTU: usize = 4096;
const LEASE_RENEW_INTERVAL: Duration = Duration::from_secs(2);

/// Configuration for spawning an [`LfsServer`].
#[derive(Debug, Clone)]
pub struct LfsConfig {
    pub id: u64,
    pub anchor: Anchor,
    pub bind: SocketAddr,
    pub lease_ttl_ms: u64,
    #[cfg(feature = "rdma")]
    pub rdma_dev: Option<String>,
}

impl LfsConfig {
    pub fn new(id: u64, anchor: Anchor, bind: SocketAddr) -> Self {
        Self {
            id,
            anchor,
            bind,
            lease_ttl_ms: 10_000,
            #[cfg(feature = "rdma")]
            rdma_dev: None,
        }
    }
}

/// Handle to a running background [`LfsServer`] thread.
pub struct LfsHandle {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    join: Option<JoinHandle<()>>,
}

impl LfsHandle {
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn stop(&self) {
        self.stop.store(true, Ordering::SeqCst);
    }

    pub fn join(&mut self) {
        self.stop();
        if let Some(handle) = self.join.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for LfsHandle {
    fn drop(&mut self) {
        self.join();
    }
}

enum IncomingReq {
    Fs {
        peer_key: u64,
        request_id: u64,
        payload: Vec<u8>,
    },
    Status {
        peer_key: u64,
        request_id: u64,
    },
}

struct QueueHandler {
    op: u8,
    name: &'static str,
    tx: mpsc::Sender<IncomingReq>,
}

impl RpcHandler for QueueHandler {
    fn tag(&self) -> u8 {
        self.op
    }

    fn name(&self) -> &'static str {
        self.name
    }

    fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
        match self.op {
            OP_LFS_REQ => {
                let _ = self.tx.send(IncomingReq::Fs {
                    peer_key: req.peer_key,
                    request_id: req.request_id,
                    payload: req.payload.to_vec(),
                });
                HandlerOutcome::Pending
            }
            OP_LFS_STATUS => {
                let _ = self.tx.send(IncomingReq::Status {
                    peer_key: req.peer_key,
                    request_id: req.request_id,
                });
                HandlerOutcome::Pending
            }
            _ => HandlerOutcome::Reply(Reply::err(CODE_FS_ERR, "unknown op")),
        }
    }
}

/// Single-threaded `lfsnode` metadata server.
pub struct LfsServer {
    id: u64,
    lease_ttl_ms: u64,
    local_addr: SocketAddr,
    session: Session<BatchIoUring>,
    incoming_rx: mpsc::Receiver<IncomingReq>,
    coord: CnodeCoordClient,
    store: SnodeShardStore,
    shards: BTreeMap<FsShardId, ShardEngine>,
    chunk_seq: u64,
    seed_ms: u64,
    last_lease_renew: Instant,
    registered: bool,
    last_register_attempt: Instant,
    events: Vec<Event>,
}

impl LfsServer {
    /// Construct a new `LfsServer`, binding its `shinkansen` UDP bearer and
    /// registering `fs/nodes/{id}` in `cnode` KV.
    pub fn new(config: LfsConfig) -> io::Result<Self> {
        let bearer = BatchIoUring::bind(config.bind, SERVER_FRAME_SIZE)?;
        let local_addr = bearer.local_addr();

        let (tx, rx) = mpsc::channel();
        let mut session = Session::server(bearer, Budget::new(DEFAULT_MAX_INFLIGHT, DEFAULT_MTU));
        session.add_handler(Box::new(QueueHandler {
            op: OP_LFS_REQ,
            name: "lfs_req",
            tx: tx.clone(),
        }));
        session.add_handler(Box::new(QueueHandler {
            op: OP_LFS_STATUS,
            name: "lfs_status",
            tx,
        }));

        let coord = CnodeCoordClient::from_anchor(&config.anchor)
            .map_err(|e| io::Error::other(e.to_string()))?;
        let store = SnodeShardStore::from_anchor(&config.anchor)
            .map_err(|e| io::Error::other(e.to_string()))?;
        #[cfg(feature = "rdma")]
        if let Some(dev) = config.rdma_dev {
            store.enable_rdma(morze_snode_client::RdmaClientConfig::new(dev));
        }

        let registered = Self::try_register(&coord, config.id, local_addr);

        Ok(Self {
            id: config.id,
            lease_ttl_ms: config.lease_ttl_ms,
            local_addr,
            session,
            incoming_rx: rx,
            coord,
            store,
            shards: BTreeMap::new(),
            chunk_seq: 1,
            seed_ms: now_ms(),
            last_lease_renew: Instant::now(),
            registered,
            last_register_attempt: Instant::now(),
            events: Vec::new(),
        })
    }

    fn try_register(coord: &CnodeCoordClient, id: u64, local_addr: SocketAddr) -> bool {
        let info = LfsNodeInfo {
            node_id: id,
            addr: local_addr.to_string(),
        };
        let Ok(value) = serde_json::to_vec(&info) else {
            return false;
        };
        coord
            .propose(CnodeCommand::KvTxn {
                compares: Vec::new(),
                ops: vec![KvOp::Put {
                    key: shard_table::node_key(id),
                    value,
                    lease_key: None,
                }],
            })
            .is_ok()
    }

    /// Spawn the server on a dedicated background thread.
    pub fn spawn(config: LfsConfig) -> io::Result<LfsHandle> {
        let mut server = Self::new(config)?;
        let addr = server.local_addr;
        let stop = Arc::new(AtomicBool::new(false));
        let stop_clone = stop.clone();

        let join = thread::Builder::new()
            .name(format!("lfsnode-{}", server.id))
            .spawn(move || server.run(&stop_clone))?;

        Ok(LfsHandle {
            addr,
            stop,
            join: Some(join),
        })
    }

    fn next_chunk_id(&mut self) -> ChunkId {
        let seq = self.chunk_seq;
        self.chunk_seq = self.chunk_seq.wrapping_add(1);
        ((self.id as ChunkId) << 96) | ((self.seed_ms as ChunkId) << 32) | (seq as ChunkId)
    }

    fn run(&mut self, stop: &AtomicBool) {
        while !stop.load(Ordering::Relaxed) {
            let now = now_ms();
            self.events.clear();
            let polled = self.session.poll(now);
            self.events.extend(polled);

            while let Ok(req) = self.incoming_rx.try_recv() {
                self.handle_incoming(req, now);
            }

            if !self.registered && self.last_register_attempt.elapsed() >= Duration::from_millis(250)
            {
                self.registered = Self::try_register(&self.coord, self.id, self.local_addr);
                self.last_register_attempt = Instant::now();
            }

            if self.last_lease_renew.elapsed() >= LEASE_RENEW_INTERVAL {
                self.renew_leases(now);
                self.last_lease_renew = Instant::now();
            }

            std::thread::sleep(Duration::from_micros(50));
        }
    }

    fn renew_leases(&mut self, now: u64) {
        let shard_ids: Vec<FsShardId> = self.shards.keys().copied().collect();
        for shard_id in shard_ids {
            let lease_until = now.saturating_add(self.lease_ttl_ms);
            match shard_table::acquire_shard_lease(
                &self.coord,
                shard_id,
                self.id,
                lease_until,
                now,
            ) {
                Ok(rec) => {
                    if let Some(engine) = self.shards.get_mut(&shard_id) {
                        engine.lease_epoch = rec.lease_epoch;
                    }
                }
                Err(_) => {
                    self.shards.remove(&shard_id);
                }
            }
        }
    }

    fn ensure_shard(&mut self, shard_id: FsShardId, now: u64) -> Result<(), FsError> {
        if !self.shards.contains_key(&shard_id) {
            let map = self.coord.get_map()?;
            let shards = shard_table::load_shard_table(&map);
            let Some(rec) = shards.get(&shard_id) else {
                return Err(FsError::InvalidState(format!("shard {shard_id} missing")));
            };
            if rec.state == shard_table::ShardState::Dissolved {
                return Err(FsError::InvalidState(format!(
                    "shard {shard_id} is dissolved"
                )));
            }
            let lease_until = now.saturating_add(self.lease_ttl_ms);
            let engine = ShardEngine::open_from_store(
                shard_id,
                self.id,
                lease_until,
                now,
                &self.coord,
                &self.store,
            )?;
            self.shards.insert(shard_id, engine);
        }
        Ok(())
    }

    fn complete(&mut self, peer_key: u64, request_id: u64, reply: Reply, now: u64) {
        self.events.clear();
        let _ = self.session.complete_by_key(
            peer_key,
            request_id,
            HandlerOutcome::Reply(reply),
            now,
            &mut self.events,
        );
    }

    fn handle_incoming(&mut self, req: IncomingReq, now: u64) {
        match req {
            IncomingReq::Status {
                peer_key,
                request_id,
            } => {
                let status = LfsStatus {
                    node_id: self.id,
                    addr: self.local_addr.to_string(),
                    owned_shards: self.shards.keys().copied().collect(),
                };
                match serde_json::to_vec(&status) {
                    Ok(body) => self.complete(peer_key, request_id, Reply::ok(body), now),
                    Err(e) => self.complete(
                        peer_key,
                        request_id,
                        Reply::err_owned(CODE_FS_ERR, e.to_string()),
                        now,
                    ),
                }
            }
            IncomingReq::Fs {
                peer_key,
                request_id,
                payload,
            } => {
                let parsed: FsRequest = match serde_json::from_slice(&payload) {
                    Ok(r) => r,
                    Err(e) => {
                        self.complete(
                            peer_key,
                            request_id,
                            Reply::err_owned(CODE_FS_ERR, format!("bad request json: {e}")),
                            now,
                        );
                        return;
                    }
                };
                let reply = match self.dispatch_fs(parsed, now) {
                    Ok(resp) => match serde_json::to_vec(&resp) {
                        Ok(body) => Reply::ok(body),
                        Err(e) => Reply::err_owned(CODE_FS_ERR, e.to_string()),
                    },
                    Err(e @ FsError::Map(cnode::MapError::LeaseHeld { .. }))
                    | Err(
                        e @ FsError::Coord(crate::traits::CoordError::Map(
                            cnode::MapError::LeaseHeld { .. },
                        )),
                    ) => Reply::err_owned(CODE_NOT_OWNER, e.to_string()),
                    Err(e @ FsError::StaleLease(_)) => {
                        Reply::err_owned(CODE_NOT_OWNER, e.to_string())
                    }
                    Err(FsError::InvalidState(msg)) if msg.contains("lease") => {
                        Reply::err_owned(CODE_NOT_OWNER, msg)
                    }
                    Err(e) => {
                        let msg = e.to_string();
                        if msg.contains("held by node") || msg.contains("code=0x12") {
                            Reply::err_owned(CODE_NOT_OWNER, msg)
                        } else {
                            Reply::err_owned(CODE_FS_ERR, msg)
                        }
                    }
                };
                self.complete(peer_key, request_id, reply, now);
            }
        }
    }

    fn dispatch_fs(&mut self, req: FsRequest, now: u64) -> Result<FsResponse, FsError> {
        match req {
            FsRequest::Lookup {
                shard_id,
                parent,
                name,
            } => {
                self.ensure_shard(shard_id, now)?;
                let engine = self.shards.get(&shard_id).expect("shard present");
                let entry: Option<DirEntry> = engine.dir_entries.get(&(parent, name)).cloned();
                Ok(FsResponse::Lookup(entry))
            }
            FsRequest::Stat { shard_id, inode } => {
                self.ensure_shard(shard_id, now)?;
                let engine = self.shards.get(&shard_id).expect("shard present");
                Ok(FsResponse::Stat(engine.stat(inode)?.clone()))
            }
            FsRequest::Readdir { shard_id, dir } => {
                self.ensure_shard(shard_id, now)?;
                let engine = self.shards.get(&shard_id).expect("shard present");
                Ok(FsResponse::Readdir(engine.readdir(dir)?))
            }
            FsRequest::Mkdir {
                shard_id,
                parent,
                name,
                meta,
                settings,
            } => {
                self.ensure_shard(shard_id, now)?;
                let engine = self.shards.get_mut(&shard_id).expect("shard present");
                let id = engine.mkdir(
                    parent,
                    &name,
                    meta.uid,
                    meta.gid,
                    meta.mode,
                    settings,
                    now,
                    &self.store,
                )?;
                Ok(FsResponse::Mkdir(id))
            }
            FsRequest::Create {
                shard_id,
                parent,
                name,
                meta,
                now_ms: req_now,
            } => {
                self.ensure_shard(shard_id, now)?;
                let engine = self.shards.get_mut(&shard_id).expect("shard present");
                let id = engine.create(
                    parent,
                    &name,
                    meta.uid,
                    meta.gid,
                    meta.mode,
                    None,
                    req_now,
                    &self.store,
                )?;
                Ok(FsResponse::Create(id))
            }
            FsRequest::Unlink {
                shard_id,
                parent,
                name,
            } => {
                self.ensure_shard(shard_id, now)?;
                let engine = self.shards.get_mut(&shard_id).expect("shard present");
                let inode = engine.lookup(parent, &name)?;
                let chunks = engine
                    .stat(inode)?
                    .extents
                    .iter()
                    .map(|e| e.chunk_id)
                    .collect();
                let _ = engine.unlink(parent, &name, &self.store)?;
                Ok(FsResponse::Unlink(chunks))
            }
            FsRequest::Rmdir {
                shard_id,
                parent,
                name,
            } => {
                self.ensure_shard(shard_id, now)?;
                let engine = self.shards.get_mut(&shard_id).expect("shard present");
                let _ = engine.rmdir(parent, &name, &self.store)?;
                Ok(FsResponse::Rmdir)
            }
            FsRequest::Rename {
                shard_id,
                old_parent,
                old_name,
                new_parent,
                new_name,
            } => {
                self.ensure_shard(shard_id, now)?;
                let engine = self.shards.get_mut(&shard_id).expect("shard present");
                let replaced_extents = engine.rename(
                    old_parent,
                    &old_name,
                    new_parent,
                    &new_name,
                    now,
                    &self.store,
                )?;
                Ok(FsResponse::Rename(replaced_extents))
            }
            FsRequest::SetPerms {
                shard_id,
                inode,
                uid,
                gid,
                mode,
                mtime_ms,
            } => {
                self.ensure_shard(shard_id, now)?;
                let engine = self.shards.get_mut(&shard_id).expect("shard present");
                engine.set_perms(inode, uid, gid, mode as u16, mtime_ms, &self.store)?;
                Ok(FsResponse::SetPerms)
            }
            FsRequest::SetDirSettings {
                shard_id,
                dir,
                settings,
            } => {
                self.ensure_shard(shard_id, now)?;
                let engine = self.shards.get_mut(&shard_id).expect("shard present");
                engine.set_dir_settings(dir, settings, now, &self.store)?;
                Ok(FsResponse::SetDirSettings)
            }
            FsRequest::GetDirSettings { shard_id, dir } => {
                self.ensure_shard(shard_id, now)?;
                let engine = self.shards.get(&shard_id).expect("shard present");
                Ok(FsResponse::GetDirSettings(engine.get_dir_settings(dir)?))
            }
            FsRequest::CommitRollingAppend {
                shard_id,
                inode,
                extent,
                mtime_ms,
            } => {
                self.ensure_shard(shard_id, now)?;
                let engine = self.shards.get_mut(&shard_id).expect("shard present");
                let _ = engine.commit_rolling_append(inode, extent, mtime_ms, &self.store)?;
                Ok(FsResponse::CommitRollingAppend)
            }
            FsRequest::CommitTailAppend {
                shard_id,
                inode,
                new_size,
                mtime_ms,
            } => {
                self.ensure_shard(shard_id, now)?;
                let engine = self.shards.get_mut(&shard_id).expect("shard present");
                let cur = engine.stat(inode)?.meta.size;
                let added = new_size.saturating_sub(cur);
                let _ = engine.commit_tail_append(inode, cur, added, mtime_ms, &self.store)?;
                Ok(FsResponse::CommitTailAppend)
            }
            FsRequest::SealFile {
                shard_id,
                inode,
                mtime_ms,
            } => {
                self.ensure_shard(shard_id, now)?;
                let engine = self.shards.get_mut(&shard_id).expect("shard present");
                engine.seal_file(inode, mtime_ms, &self.store)?;
                Ok(FsResponse::SealFile)
            }
            FsRequest::ReplaceExtents {
                shard_id,
                inode,
                expected_extents_len,
                new_extents,
                now_ms: req_now,
            } => {
                self.ensure_shard(shard_id, now)?;
                let engine = self.shards.get_mut(&shard_id).expect("shard present");
                let old_extents = engine.replace_extents(
                    inode,
                    expected_extents_len,
                    new_extents,
                    req_now,
                    &self.store,
                )?;
                Ok(FsResponse::ReplaceExtents(old_extents))
            }
            FsRequest::Checkpoint { shard_id } => {
                let ckpt_chunk = self.next_chunk_id();
                self.ensure_shard(shard_id, now)?;
                let engine = self.shards.get_mut(&shard_id).expect("shard present");
                engine.checkpoint_and_gc(ckpt_chunk, &self.coord, &self.store)?;
                Ok(FsResponse::Checkpoint(ckpt_chunk))
            }
            FsRequest::SplitSubtree {
                shard_id,
                parent,
                name,
                child_shard_id,
            } => {
                let child_ckpt = self.next_chunk_id();
                self.ensure_shard(shard_id, now)?;
                let engine = self.shards.get_mut(&shard_id).expect("shard present");
                let _ = engine.split_subtree(
                    parent,
                    &name,
                    child_shard_id,
                    child_ckpt,
                    &self.coord,
                    &self.store,
                )?;
                Ok(FsResponse::SplitSubtree)
            }
            FsRequest::PrepareMerge {
                shard_id,
                parent_shard_id,
            } => {
                self.ensure_shard(shard_id, now)?;
                let engine = self.shards.get_mut(&shard_id).expect("shard present");
                let snap = engine.prepare_merge(parent_shard_id, &self.coord)?;
                Ok(FsResponse::PrepareMerge(snap.into()))
            }
            FsRequest::CompleteMerge {
                shard_id,
                parent,
                name,
                snapshot,
            } => {
                self.ensure_shard(shard_id, now)?;
                let engine = self.shards.get_mut(&shard_id).expect("shard present");
                engine.complete_merge(
                    parent,
                    &name,
                    snapshot.into(),
                    &self.coord,
                    &self.store,
                )?;
                Ok(FsResponse::CompleteMerge)
            }
        }
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
