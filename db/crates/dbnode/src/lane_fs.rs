//! Single-threaded, lock-free lane bridge driving SSTable range reads and WAL
//! appends cooperatively over [`morze_fs_client::FiberFsReactor`].
//!
//! Uses zero `Mutex`/`RwLock` on the hot path: lane-owned queues live behind
//! single-thread [`UnsafeCell`] guarded by runtime `ThreadId` assertions.

use std::cell::UnsafeCell;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::thread::ThreadId;

use cnode::map::ClusterMap;
use cnode::wire::Anchor;
use laneio::Ring;
use morze_fs_client::{FiberFsClient, FiberFsReactor, FsClientError};
use morzedb_turso_lsm::{AsyncSstIo, PendingSstRead, SstReadHandle, SstReadKind};

use crate::backend::DbStorageError;
use crate::paths::{shard_sst_path, shard_wal_dir, shard_wal_path, SstFileId};

const WAL_RECORD_HEADER_LEN: usize = 4;
const MAX_QUEUED_WAL_APPENDS_PER_SHARD: usize = 1024;

struct QueuedSstRead {
    shard_id: u64,
    chunk_id: u128,
    offset: u64,
    len: u32,
    handle: SstReadHandle,
}

/// Completion outcome for one non-blocking WAL append submitted via [`LaneLfsBridge`].
#[derive(Debug, Clone)]
pub struct WalAppendCompletion {
    pub op_id: u64,
    pub shard_id: u64,
    pub seg_seq: u64,
    pub result: Result<u64, DbStorageError>,
}

enum BridgeFiberResult {
    SstRead,
    WalAppend {
        completion: WalAppendCompletion,
        wal_dir: String,
        created_ok: bool,
        mkdir_ok: bool,
    },
}

struct ShardWalState {
    seg_seq: u64,
    extents: u32,
    bytes: u64,
    created: bool,
    poisoned: Option<String>,
}

/// Single-threaded [`AsyncSstIo`] handle owned by one lane thread.
///
/// Enforces single-thread affinity via runtime `ThreadId` assertions with zero
/// mutexes or cross-thread atomics.
pub struct LaneAsyncSstIo {
    owner_thread: ThreadId,
    shard_id: u64,
    queue: Arc<LaneReadQueue>,
}

struct LaneReadQueue {
    owner_thread: ThreadId,
    items: UnsafeCell<Vec<QueuedSstRead>>,
}

// SAFETY: Enforced single-thread lane ownership via runtime `assert_eq!` on `owner_thread`.
unsafe impl Send for LaneReadQueue {}
// SAFETY: Enforced single-thread lane ownership via runtime `assert_eq!` on `owner_thread`.
unsafe impl Sync for LaneReadQueue {}

impl LaneReadQueue {
    fn new(owner_thread: ThreadId) -> Self {
        Self {
            owner_thread,
            items: UnsafeCell::new(Vec::new()),
        }
    }

    fn push(&self, item: QueuedSstRead) {
        assert_eq!(
            std::thread::current().id(),
            self.owner_thread,
            "LaneAsyncSstIo accessed from wrong thread"
        );
        // SAFETY: Checked single-thread affinity above; no re-entrant borrows exist.
        unsafe {
            (*self.items.get()).push(item);
        }
    }

    fn drain_into(&self, out: &mut Vec<QueuedSstRead>) {
        assert_eq!(
            std::thread::current().id(),
            self.owner_thread,
            "LaneAsyncSstIo drained from wrong thread"
        );
        // SAFETY: Checked single-thread affinity above; no re-entrant borrows exist.
        unsafe {
            out.append(&mut *self.items.get());
        }
    }
}

impl LaneAsyncSstIo {
    /// Target shard ID bound to this SST reader handle.
    pub fn shard_id(&self) -> u64 {
        self.shard_id
    }
}

impl AsyncSstIo for LaneAsyncSstIo {
    fn submit_read(
        &self,
        kind: SstReadKind,
        sst_id: u64,
        chunk_id: u128,
        offset: u64,
        len: u32,
    ) -> PendingSstRead {
        assert_eq!(
            std::thread::current().id(),
            self.owner_thread,
            "LaneAsyncSstIo::submit_read called from wrong thread"
        );
        let (pending, handle) = PendingSstRead::new(kind, sst_id, chunk_id, offset, len);
        self.queue.push(QueuedSstRead {
            shard_id: self.shard_id,
            chunk_id,
            offset,
            len,
            handle,
        });
        pending
    }
}

fn ensure_parent_dirs(fs: &mut FiberFsClient<'_, '_>, path: &str) -> Result<(), FsClientError> {
    let parts: Vec<&str> = path.split('/').filter(|p| !p.is_empty()).collect();
    if parts.len() <= 1 {
        return Ok(());
    }
    let mut cur = String::new();
    for part in &parts[..parts.len() - 1] {
        cur.push('/');
        cur.push_str(part);
        match fs.lookup(&cur) {
            Ok(Some(_)) => {}
            Ok(None) | Err(FsClientError::NotFound(_)) => {
                if let Err(err) = fs.mkdir(&cur, None) {
                    match fs.lookup(&cur) {
                        Ok(Some(_)) => {}
                        _ => return Err(err),
                    }
                }
            }
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

struct QueuedWalAppend {
    op_id: u64,
    shard_id: u64,
    seg_seq: u64,
    wal_dir: String,
    wal_path: String,
    record: Vec<u8>,
}

/// Non-blocking single-threaded bridge connecting a lane's `MorzeRowEngine` SST
/// reads and WAL appends to a shared [`laneio::Ring`] via [`FiberFsReactor`].
pub struct LaneLfsBridge {
    tenant_id: String,
    owner_thread: ThreadId,
    reactor: FiberFsReactor<BridgeFiberResult>,
    queue: Arc<LaneReadQueue>,
    max_wal_seg_bytes: u64,
    max_wal_seg_extents: u32,
    next_op_id: u64,
    wal_state: HashMap<u64, ShardWalState>,
    wal_in_flight: HashSet<u64>,
    wal_queued: HashMap<u64, VecDeque<QueuedWalAppend>>,
    known_dirs: HashSet<String>,
    read_scratch: Vec<QueuedSstRead>,
    finished_scratch: Vec<BridgeFiberResult>,
    wal_done: Vec<WalAppendCompletion>,
}

impl LaneLfsBridge {
    /// Construct a lane bridge sharing `ring` with the owning lane reactor.
    pub fn on_ring(
        tenant_id: impl Into<String>,
        anchor: &Anchor,
        map: ClusterMap,
        ring: Arc<Ring>,
        max_wal_seg_bytes: u64,
        max_wal_seg_extents: u32,
    ) -> Result<Self, DbStorageError> {
        let reactor = FiberFsReactor::on_ring(anchor, map, ring)
            .map_err(|e| DbStorageError::Io(e.to_string()))?;
        let owner_thread = std::thread::current().id();
        Ok(Self {
            tenant_id: tenant_id.into(),
            owner_thread,
            reactor,
            queue: Arc::new(LaneReadQueue::new(owner_thread)),
            max_wal_seg_bytes: max_wal_seg_bytes.max(1),
            max_wal_seg_extents: max_wal_seg_extents.max(1),
            next_op_id: 1,
            wal_state: HashMap::new(),
            wal_in_flight: HashSet::new(),
            wal_queued: HashMap::new(),
            known_dirs: HashSet::new(),
            read_scratch: Vec::new(),
            finished_scratch: Vec::new(),
            wal_done: Vec::new(),
        })
    }

    /// Override the per-RPC timeout on the underlying [`FiberFsReactor`].
    pub fn with_timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.reactor = self.reactor.with_timeout_ms(timeout_ms);
        self
    }

    /// Create a non-blocking [`LaneAsyncSstIo`] handle bound to `shard_id`.
    pub fn async_sst_io(&self, shard_id: u64) -> Arc<dyn AsyncSstIo> {
        Arc::new(LaneAsyncSstIo {
            owner_thread: self.owner_thread,
            shard_id,
            queue: Arc::clone(&self.queue),
        })
    }

    /// Return the number of fibers currently in flight on this lane bridge.
    pub fn pending_count(&self) -> usize {
        self.reactor.pending_count()
    }

    /// Enqueue a non-blocking WAL append for `shard_id`, rolling to a new
    /// segment at `max_wal_seg_extents` or `max_wal_seg_bytes`.
    ///
    /// Returns the monotonic `op_id` matched in [`Self::poll_wal_completions_into`].
    pub fn submit_wal_append(
        &mut self,
        shard_id: u64,
        frame: &[u8],
        now_ms: u64,
    ) -> Result<u64, DbStorageError> {
        assert_eq!(
            std::thread::current().id(),
            self.owner_thread,
            "LaneLfsBridge::submit_wal_append called from wrong thread"
        );
        if frame.len() > morzedb_turso_lsm::MAX_BATCH_BYTES {
            return Err(DbStorageError::InvalidArgument(format!(
                "WAL frame length {} exceeds maximum {}",
                frame.len(),
                morzedb_turso_lsm::MAX_BATCH_BYTES
            )));
        }
        let len_u32 = u32::try_from(frame.len()).map_err(|_| {
            DbStorageError::InvalidArgument("WAL frame length exceeds u32::MAX".to_string())
        })?;
        let mut record = Vec::with_capacity(WAL_RECORD_HEADER_LEN + frame.len());
        record.extend_from_slice(&len_u32.to_le_bytes());
        record.extend_from_slice(frame);
        let rec_len = record.len() as u64;

        let st = self.wal_state.entry(shard_id).or_insert(ShardWalState {
            seg_seq: 1,
            extents: 0,
            bytes: 0,
            created: false,
            poisoned: None,
        });
        if let Some(ref reason) = st.poisoned {
            return Err(DbStorageError::Io(format!(
                "shard {shard_id} WAL is poisoned after prior append failure: {reason}"
            )));
        }
        let queued_len = self.wal_queued.get(&shard_id).map(|q| q.len()).unwrap_or(0);
        if queued_len >= MAX_QUEUED_WAL_APPENDS_PER_SHARD {
            return Err(DbStorageError::Io(format!(
                "shard {shard_id} WAL append queue full ({MAX_QUEUED_WAL_APPENDS_PER_SHARD})"
            )));
        }
        let need_roll = st.extents > 0
            && (st.extents >= self.max_wal_seg_extents
                || st.bytes.saturating_add(rec_len) > self.max_wal_seg_bytes);
        if need_roll {
            st.seg_seq = st.seg_seq.saturating_add(1);
            st.extents = 0;
            st.bytes = 0;
            st.created = false;
        }
        let seg_seq = st.seg_seq;
        st.extents = st.extents.saturating_add(1);
        st.bytes = st.bytes.saturating_add(rec_len);

        let wal_dir = shard_wal_dir(&self.tenant_id, shard_id);
        let wal_path = shard_wal_path(&self.tenant_id, shard_id, seg_seq);

        let op_id = self.next_op_id;
        self.next_op_id = self.next_op_id.wrapping_add(1).max(1);

        let item = QueuedWalAppend {
            op_id,
            shard_id,
            seg_seq,
            wal_dir,
            wal_path,
            record,
        };
        if self.wal_in_flight.contains(&shard_id) {
            self.wal_queued.entry(shard_id).or_default().push_back(item);
        } else {
            self.spawn_wal_append(item, now_ms);
        }

        Ok(op_id)
    }

    fn spawn_wal_append(&mut self, item: QueuedWalAppend, now_ms: u64) {
        self.wal_in_flight.insert(item.shard_id);
        let need_create = self
            .wal_state
            .get(&item.shard_id)
            .is_none_or(|st| st.seg_seq != item.seg_seq || !st.created);
        let need_mkdir = !self.known_dirs.contains(&item.wal_dir);
        let QueuedWalAppend {
            op_id,
            shard_id,
            seg_seq,
            wal_dir,
            wal_path,
            record,
        } = item;
        self.reactor.spawn(
            move |fs| {
                let mut mkdir_ok = !need_mkdir;
                let mut created_ok = !need_create;
                let res = (|| -> Result<u64, DbStorageError> {
                    if need_create {
                        if need_mkdir {
                            ensure_parent_dirs(fs, &wal_path)
                                .map_err(|e| DbStorageError::Io(e.to_string()))?;
                            mkdir_ok = true;
                        }
                        if let Err(err) = fs.create(&wal_path, None) {
                            match fs.lookup(&wal_path) {
                                Ok(Some(_)) => {}
                                _ => return Err(DbStorageError::Io(err.to_string())),
                            }
                        }
                        created_ok = true;
                    }
                    fs.append_extent(&wal_path, &record)
                        .map_err(|e| DbStorageError::Io(e.to_string()))
                })();
                BridgeFiberResult::WalAppend {
                    completion: WalAppendCompletion {
                        op_id,
                        shard_id,
                        seg_seq,
                        result: res,
                    },
                    wal_dir,
                    created_ok,
                    mkdir_ok,
                }
            },
            now_ms,
        );
    }

    /// Seed the active WAL segment sequence for `shard_id` (for example after
    /// recovery replay) so new appends continue strictly above existing segments.
    /// Rejects calls while WAL appends are in flight or queued for `shard_id`.
    pub fn set_wal_seg_seq(
        &mut self,
        shard_id: u64,
        next_seg_seq: u64,
    ) -> Result<(), DbStorageError> {
        assert_eq!(
            std::thread::current().id(),
            self.owner_thread,
            "LaneLfsBridge::set_wal_seg_seq called from wrong thread"
        );
        let has_queued = self
            .wal_queued
            .get(&shard_id)
            .is_some_and(|q| !q.is_empty());
        if self.wal_in_flight.contains(&shard_id) || has_queued {
            return Err(DbStorageError::InvalidArgument(format!(
                "cannot reset WAL seg_seq for shard {shard_id} while appends are active"
            )));
        }
        let target = next_seg_seq.max(1);
        match self.wal_state.get_mut(&shard_id) {
            Some(st) => {
                let next = st.seg_seq.max(target);
                st.seg_seq = next;
                st.extents = 0;
                st.bytes = 0;
                st.created = false;
                st.poisoned = None;
            }
            None => {
                self.wal_state.insert(
                    shard_id,
                    ShardWalState {
                        seg_seq: target,
                        extents: 0,
                        bytes: 0,
                        created: false,
                        poisoned: None,
                    },
                );
            }
        }
        Ok(())
    }

    /// Drain newly queued SST reads into fibers, poll the underlying
    /// [`FiberFsReactor`] once without blocking, and collect finished WAL appends.
    pub fn drive_once(&mut self, now_ms: u64) -> usize {
        assert_eq!(
            std::thread::current().id(),
            self.owner_thread,
            "LaneLfsBridge::drive_once called from wrong thread"
        );
        self.read_scratch.clear();
        self.queue.drain_into(&mut self.read_scratch);
        for req in self.read_scratch.drain(..) {
            let fid = SstFileId::from_u128(req.chunk_id);
            let path = shard_sst_path(&self.tenant_id, req.shard_id, fid);
            let offset = req.offset;
            let len = req.len as usize;
            let handle = req.handle;
            self.reactor.spawn(
                move |fs| {
                    match fs.read_range(&path, offset, len) {
                        Ok(bytes) => handle.complete_ok(bytes),
                        Err(err) => handle.complete_err(err.to_string()),
                    }
                    BridgeFiberResult::SstRead
                },
                now_ms,
            );
        }

        let completed = self.reactor.drive_once(now_ms);
        let mut finished = std::mem::take(&mut self.finished_scratch);
        finished.clear();
        self.reactor.drain_finished(&mut finished);
        for item in finished.drain(..) {
            if let BridgeFiberResult::WalAppend {
                completion,
                wal_dir,
                created_ok,
                mkdir_ok,
            } = item
            {
                let sid = completion.shard_id;
                self.wal_in_flight.remove(&sid);
                if mkdir_ok {
                    self.known_dirs.insert(wal_dir);
                }
                if let Some(st) = self.wal_state.get_mut(&sid) {
                    if created_ok && st.seg_seq == completion.seg_seq {
                        st.created = true;
                    }
                    if let Err(ref err) = completion.result {
                        let reason = err.to_string();
                        st.poisoned = Some(reason.clone());
                        if let Some(mut queue) = self.wal_queued.remove(&sid) {
                            while let Some(queued) = queue.pop_front() {
                                self.wal_done.push(WalAppendCompletion {
                                    op_id: queued.op_id,
                                    shard_id: queued.shard_id,
                                    seg_seq: queued.seg_seq,
                                    result: Err(DbStorageError::Io(format!(
                                        "aborted after prior WAL append failure on shard {sid}: {reason}"
                                    ))),
                                });
                            }
                        }
                    }
                }
                let ok = completion.result.is_ok();
                self.wal_done.push(completion);
                if ok {
                    if let Some(next_item) =
                        self.wal_queued.get_mut(&sid).and_then(VecDeque::pop_front)
                    {
                        self.spawn_wal_append(next_item, now_ms);
                    }
                }
            }
        }
        self.finished_scratch = finished;
        completed
    }

    /// Drain completed WAL append notifications into caller-owned `out`.
    pub fn poll_wal_completions_into(&mut self, out: &mut Vec<WalAppendCompletion>) {
        assert_eq!(
            std::thread::current().id(),
            self.owner_thread,
            "LaneLfsBridge::poll_wal_completions_into called from wrong thread"
        );
        out.append(&mut self.wal_done);
    }
}
