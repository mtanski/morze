//! `ExtentFs`: async `laneio`-pipelined `snode::FsBackend` adapter over a
//! lane-owned `diskio::LaneExtentStore`.
//!
//! Each lane reactor thread owns one `ExtentFs` backed by a disjoint subset of
//! `RedbMetaStore` shards (`shard % K == lane_id`) and a lock-free
//! `LaneUnitCache`. Attached to the lane's shared `laneio::Ring`, hot-path
//! `submit_get_range()` resolves the `UnitId` from the lane-private RAM index
//! (zero `redb` transactions, zero locks) and submits an async `io_uring`
//! `ReadFixed` (or `Read`) directly on the shared lane ring.

use std::cell::UnsafeCell;
use std::collections::{HashMap, VecDeque};
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use diskio::{ChunkId, LaneExtentStore};
use shinkansen::rpc::dispatch::HandlerOutcome;

use crate::cluster_caps::{chunk_pg, chunk_shard, DEFAULT_PG_COUNT};
use crate::{FsBackend, Submit, TicketOutcome};

type CompletionFn = Box<dyn FnOnce(TicketOutcome) -> HandlerOutcome + Send>;

struct ExtentState {
    store: LaneExtentStore,
    registry: HashMap<u64, (u64, u64, CompletionFn)>,
    ready: VecDeque<(u64, u64, HandlerOutcome)>,
    poll_scratch: Vec<(u64, io::Result<bytes::Bytes>)>,
}

/// Async pipelined `FsBackend` wrapper for one lane's `LaneExtentStore`.
///
/// Lane-owned: handlers, completion drain, and flush all execute on the
/// single owning lane thread, so `state` uses `UnsafeCell` with zero locks
/// (mirroring `DiskFs`).
pub struct ExtentFs {
    state: UnsafeCell<ExtentState>,
    attached: AtomicBool,
    shard_count: usize,
    pg_count: u64,
}

// SAFETY: one ExtentFs per lane, accessed only from that lane's thread
// (handlers, completion drain, flush); `attached` is atomic for cross-thread
// reads during shutdown. `Sync` satisfies the `Arc` ownership shape.
unsafe impl Sync for ExtentFs {}

impl ExtentFs {
    pub fn new(store: LaneExtentStore, shard_count: usize) -> Self {
        Self {
            state: UnsafeCell::new(ExtentState {
                store,
                registry: HashMap::new(),
                ready: VecDeque::new(),
                poll_scratch: Vec::new(),
            }),
            attached: AtomicBool::new(false),
            shard_count,
            pg_count: DEFAULT_PG_COUNT,
        }
    }

    #[inline]
    #[allow(clippy::mut_from_ref)]
    fn state_mut(&self) -> &mut ExtentState {
        // SAFETY: accessed solely by the owning lane thread.
        unsafe { &mut *self.state.get() }
    }

    #[inline]
    fn shard_for(&self, id: &[u8; 16]) -> (u16, ChunkId) {
        let cid = u128::from_le_bytes(*id);
        let shard = chunk_shard(cid, self.pg_count, self.shard_count) as u16;
        (shard, cid)
    }

    fn harvest_inner(st: &mut ExtentState) {
        st.poll_scratch.clear();
        st.store.poll_read_completions_into(&mut st.poll_scratch);
        for (token, res) in st.poll_scratch.drain(..) {
            if let Some((pk, rid, build)) = st.registry.remove(&token) {
                let outcome = match res {
                    Ok(b) => TicketOutcome::Get(Ok(Some(b))),
                    Err(e) => TicketOutcome::Get(Err(e)),
                };
                st.ready.push_back((pk, rid, build(outcome)));
            }
        }
    }
}

impl FsBackend for ExtentFs {
    fn pipelined(&self) -> bool {
        true
    }

    fn attach_lane(&self, ring: Arc<laneio::Ring>) -> io::Result<()> {
        let (sq_capacity, _) = ring.budget();
        let cap = match ring.network_sq_demand() {
            Some(net) => sq_capacity.saturating_sub(net),
            None => sq_capacity,
        };
        let source = Arc::new(laneio::RingSource::with_cap(
            ring,
            laneio::DOMAIN_DEVICE,
            cap,
        ));
        self.state_mut().store.attach_lane(source)?;
        self.attached.store(true, Ordering::Release);
        Ok(())
    }

    fn detach_lane(&self) -> io::Result<()> {
        self.state_mut().store.detach_lane()?;
        self.attached.store(false, Ordering::Release);
        Ok(())
    }

    fn lane_attached(&self) -> bool {
        self.attached.load(Ordering::Acquire)
    }

    fn quiesce(&self) -> io::Result<()> {
        let st = self.state_mut();
        Self::harvest_inner(st);
        st.store.submit_pending_now();
        if st.store.has_inflight_io() {
            return Err(io::Error::from(io::ErrorKind::WouldBlock));
        }
        Ok(())
    }

    fn has_completions(&self) -> bool {
        let st = self.state_mut();
        Self::harvest_inner(st);
        !st.ready.is_empty()
    }

    fn tickets_in_flight(&self) -> u64 {
        let st = self.state_mut();
        (st.registry.len() + st.ready.len()) as u64
    }

    fn put(&self, id: &[u8; 16], body: &[u8]) -> io::Result<()> {
        let (shard, cid) = self.shard_for(id);
        let st = self.state_mut();
        st.store.drain_standby();
        st.store.put_whole(shard, cid, body)
    }

    fn get(&self, id: &[u8; 16]) -> io::Result<Option<Vec<u8>>> {
        let (shard, cid) = self.shard_for(id);
        self.state_mut().store.get_whole(shard, cid)
    }

    fn submit_get_range(
        &self,
        id: [u8; 16],
        offset: u64,
        len: usize,
    ) -> io::Result<Submit<Option<bytes::Bytes>>> {
        let (shard, cid) = self.shard_for(&id);
        match self.state_mut().store.submit_read_range(shard, cid, offset, len)? {
            Some(token) => Ok(Submit::Ticket(token)),
            None => Ok(Submit::Done(Ok(None))),
        }
    }

    fn register_completion(
        &self,
        ticket: u64,
        peer_key: u64,
        request_id: u64,
        build: CompletionFn,
    ) {
        self.state_mut()
            .registry
            .insert(ticket, (peer_key, request_id, build));
    }

    fn drain_completions_into(&self, out: &mut Vec<(u64, u64, HandlerOutcome)>) {
        let st = self.state_mut();
        Self::harvest_inner(st);
        out.extend(st.ready.drain(..));
    }

    fn list(&self) -> io::Result<Vec<[u8; 16]>> {
        Ok(self
            .state_mut()
            .store
            .list_all()
            .into_iter()
            .map(u128::to_le_bytes)
            .collect())
    }

    fn supports_durable_pools(&self) -> bool {
        true
    }

    fn pool_put(&self, pool_id: u32, id: &[u8; 16], body: &[u8]) -> io::Result<()> {
        let (shard, cid) = self.shard_for(id);
        let st = self.state_mut();
        st.store.drain_standby();
        st.store.put_whole_in_pool(shard, pool_id, cid, body)
    }

    fn pool_get(&self, pool_id: u32, id: &[u8; 16]) -> io::Result<Option<Vec<u8>>> {
        let (shard, cid) = self.shard_for(id);
        let st = self.state_mut();
        let len = match st.store.chunk_len_in_pool(shard, pool_id, cid) {
            Some(l) => l as usize,
            None => return Ok(None),
        };
        match st.store.read_range_in_pool(shard, pool_id, cid, 0, len) {
            Ok(data) => Ok(Some(data)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    fn pool_get_range(
        &self,
        pool_id: u32,
        id: &[u8; 16],
        offset: u64,
        len: usize,
    ) -> io::Result<Option<Vec<u8>>> {
        let (shard, cid) = self.shard_for(id);
        let st = self.state_mut();
        let total = match st.store.chunk_len_in_pool(shard, pool_id, cid) {
            Some(l) => l,
            None => return Ok(None),
        };
        if offset >= total {
            return Ok(Some(Vec::new()));
        }
        let read_len = len.min((total - offset) as usize);
        match st.store.read_range_in_pool(shard, pool_id, cid, offset, read_len) {
            Ok(data) => Ok(Some(data)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    fn pool_delete(&self, pool_id: u32, id: &[u8; 16]) -> io::Result<bool> {
        let (shard, cid) = self.shard_for(id);
        match self.state_mut().store.delete_in_pool(shard, pool_id, cid) {
            Ok(()) => Ok(true),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e),
        }
    }

    fn pool_append(&self, pool_id: u32, id: &[u8; 16], offset: u64, body: &[u8]) -> io::Result<u64> {
        let (shard, cid) = self.shard_for(id);
        let st = self.state_mut();
        st.store.drain_standby();
        if offset == 0 && st.store.chunk_len_in_pool(shard, pool_id, cid).is_none() {
            st.store.create_in_pool(shard, pool_id, cid)?;
        }
        st.store.append_in_pool(shard, pool_id, cid, offset, body)
    }

    fn pool_seal(&self, pool_id: u32, id: &[u8; 16]) -> io::Result<u64> {
        let (shard, cid) = self.shard_for(id);
        let st = self.state_mut();
        st.store.seal_in_pool(shard, pool_id, cid)?;
        st.store
            .chunk_len_in_pool(shard, pool_id, cid)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "chunk not found"))
    }

    fn pool_list(&self, pool_id: u32, cursor: u128, limit: usize) -> io::Result<Vec<u128>> {
        Ok(self
            .state_mut()
            .store
            .list_pool_chunks(pool_id, cursor, limit))
    }

    fn flush(&self) -> io::Result<()> {
        if self.attached.load(Ordering::Relaxed) {
            let st = self.state_mut();
            st.store.submit_pending_now();
            Self::harvest_inner(st);
            if matches!(
                st.store.flush_policy(),
                diskio::FlushPolicy::Durable { .. } | diskio::FlushPolicy::Delayed
            ) {
                st.store.maybe_group_commit()?;
            }
            return Ok(());
        }
        self.state_mut().store.sync()
    }
}

/// Single-lane `FsBackend` multiplexing `N` independent `M = 1` HDD
/// `LaneExtentStore`s (each with its own `UnitManagerHandle` and
/// `BlockDevice` fd) onto one `shinkansen` lane thread.
pub struct SharedHddFs {
    drives: UnsafeCell<Vec<(diskio::UnitManagerHandle, LaneExtentStore)>>,
    pg_count: u64,
}

// SAFETY: one SharedHddFs per lane, accessed only from that lane's thread.
unsafe impl Sync for SharedHddFs {}

impl SharedHddFs {
    pub fn new(drives: Vec<(diskio::UnitManagerHandle, LaneExtentStore)>) -> Self {
        Self {
            drives: UnsafeCell::new(drives),
            pg_count: DEFAULT_PG_COUNT,
        }
    }

    #[inline]
    #[allow(clippy::mut_from_ref)]
    fn drives_mut(&self) -> &mut Vec<(diskio::UnitManagerHandle, LaneExtentStore)> {
        // SAFETY: accessed solely by the owning lane thread.
        unsafe { &mut *self.drives.get() }
    }

    #[inline]
    fn drive_idx(&self, id: &[u8; 16], len: usize) -> (usize, ChunkId) {
        let cid = u128::from_le_bytes(*id);
        ((chunk_pg(cid, self.pg_count) as usize) % len, cid)
    }
}

impl FsBackend for SharedHddFs {
    fn put(&self, id: &[u8; 16], body: &[u8]) -> io::Result<()> {
        let drives = self.drives_mut();
        let (idx, cid) = self.drive_idx(id, drives.len());
        let (_mgr, st) = &mut drives[idx];
        st.drain_standby();
        st.put_whole(0, cid, body)
    }

    fn get(&self, id: &[u8; 16]) -> io::Result<Option<Vec<u8>>> {
        let drives = self.drives_mut();
        let (idx, cid) = self.drive_idx(id, drives.len());
        let (_mgr, st) = &drives[idx];
        st.get_whole(0, cid)
    }

    fn list(&self) -> io::Result<Vec<[u8; 16]>> {
        let drives = self.drives_mut();
        let mut out = Vec::new();
        for (_mgr, st) in drives.iter() {
            out.extend(st.list_all().into_iter().map(u128::to_le_bytes));
        }
        out.sort_unstable();
        Ok(out)
    }

    fn flush(&self) -> io::Result<()> {
        let drives = self.drives_mut();
        for (_mgr, st) in drives.iter_mut() {
            st.sync()?;
        }
        Ok(())
    }
}
