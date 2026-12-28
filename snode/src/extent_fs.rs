//! `ExtentFs`: async `laneio`-pipelined `snode::FsBackend` adapter over a
//! lane-owned `diskio::LaneExtentStore`.
//!
//! Each lane reactor thread owns one `ExtentFs` backed by a disjoint subset of
//! `morze-mdb` shards (`shard % K == lane_id`) and a lock-free
//! `LaneUnitCache`. Attached to the lane's shared `laneio::Ring`, hot-path
//! `submit_get_range()` resolves the extent from the lane-private RAM index
//! (zero metadata DB transactions, zero locks) and submits an async `io_uring`
//! `ReadFixed` (or `Read`) directly on the shared lane ring.

use std::cell::UnsafeCell;
use std::collections::VecDeque;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use diskio::{ChunkId, ExtentCompletion, ExtentSubmit, FxHashMap, LaneExtentStore};
use shinkansen::rpc::dispatch::HandlerOutcome;

use crate::cluster_caps::{chunk_pg, PoolPgTable, SharedPoolPgTable};
use crate::{FsBackend, PendingReply, Submit, TicketOutcome};

/// Cap for the in-lane admission queue absorbing bursts while waiting for
/// `UnitManager` zone refills or SQ headroom.
const ADMISSION_QUEUE_CAP: usize = 1024;
/// Byte cap for the in-lane admission queue (64 MiB per lane).
const ADMISSION_QUEUE_BYTES_CAP: usize = 64 * 1024 * 1024;
/// Distinct high bit for synthetic admission-queue tickets so they never
/// collide with `BlockDevice` tokens or `LaneExtentStore`'s `SYNTHETIC_TOKEN_BIT`.
const ADMISSION_TOKEN_BIT: u64 = 1u64 << 62;

enum QueuedPutBody {
    Flat(Vec<u8>),
    Segments(Vec<bytes::Bytes>),
}

impl QueuedPutBody {
    #[inline]
    fn byte_len(&self) -> usize {
        match self {
            Self::Flat(v) => v.len(),
            Self::Segments(segs) => segs.iter().map(|s| s.len()).sum(),
        }
    }
}

struct QueuedPut {
    admission_token: u64,
    shard: u16,
    pool_id: u32,
    cid: ChunkId,
    body: QueuedPutBody,
}

#[inline]
fn is_retryable_submit_err(e: &io::Error) -> bool {
    e.kind() == io::ErrorKind::WouldBlock
}

struct ExtentState {
    store: LaneExtentStore,
    registry: FxHashMap<u64, (u64, u64, PendingReply)>,
    /// Maps a backend `store_token` back to the caller's `admission_token`
    /// for ops that passed through `pending_puts`.
    token_alias: FxHashMap<u64, u64>,
    pending_puts: VecDeque<QueuedPut>,
    /// Refcount of `(pool_id, cid)` keys currently queued in `pending_puts`.
    pending_put_keys: FxHashMap<(u32, ChunkId), usize>,
    pending_put_bytes: usize,
    next_admission: u64,
    ready: VecDeque<(u64, u64, HandlerOutcome)>,
    op_scratch: Vec<ExtentCompletion>,
    pool_pgs: PoolPgTable,
    pool_pg_version: u64,
    puts: u64,
    put_bytes: u64,
    gets: u64,
    get_bytes: u64,
}

/// Async pipelined `FsBackend` wrapper for one lane's `LaneExtentStore`.
///
/// Lane-owned: handlers, completion drain, and flush all execute on the
/// single owning lane thread, so `state` uses `UnsafeCell` with zero locks
/// (`unsafe impl Sync`).
pub struct ExtentFs {
    state: UnsafeCell<ExtentState>,
    attached: AtomicBool,
    shard_count: usize,
    shared_pool_pgs: Option<Arc<SharedPoolPgTable>>,
}

// SAFETY: one ExtentFs per lane, accessed only from that lane's thread
// (handlers, completion drain, flush); `attached` is atomic for cross-thread
// reads during shutdown. `Sync` satisfies the `Arc` ownership shape.
unsafe impl Sync for ExtentFs {}

impl ExtentFs {
    pub fn new(store: LaneExtentStore, shard_count: usize) -> Self {
        Self::with_shared_pool_pgs(store, shard_count, None)
    }

    pub fn with_shared_pool_pgs(
        store: LaneExtentStore,
        shard_count: usize,
        shared_pool_pgs: Option<Arc<SharedPoolPgTable>>,
    ) -> Self {
        Self {
            state: UnsafeCell::new(ExtentState {
                store,
                registry: FxHashMap::default(),
                token_alias: FxHashMap::default(),
                pending_puts: VecDeque::new(),
                pending_put_keys: FxHashMap::default(),
                pending_put_bytes: 0,
                next_admission: 1,
                ready: VecDeque::new(),
                op_scratch: Vec::new(),
                pool_pgs: PoolPgTable::new(),
                pool_pg_version: 0,
                puts: 0,
                put_bytes: 0,
                gets: 0,
                get_bytes: 0,
            }),
            attached: AtomicBool::new(false),
            shard_count,
            shared_pool_pgs,
        }
    }

    /// Install per-pool `pg_count` values from a `cnode` `ClusterMap` on this lane.
    pub fn install_map(&self, map: &cnode::map::ClusterMap) {
        self.state_mut().pool_pgs.update_from_cluster_map(map);
    }

    /// Override `pg_count` for a single pool on this lane.
    pub fn set_pool_pg_count(&self, pool_id: u32, pg_count: u64) {
        self.state_mut().pool_pgs.set_pool(pool_id, pg_count);
    }

    /// Return the active `pg_count` used to route chunks for `pool_id`.
    pub fn pg_count_for_pool(&self, pool_id: u32) -> u64 {
        self.state_mut().pool_pgs.pg_count(pool_id)
    }

    #[inline]
    fn sync_pool_pgs(&self) {
        if let Some(shared) = &self.shared_pool_pgs {
            let st = self.state_mut();
            shared.sync_into(&mut st.pool_pg_version, &mut st.pool_pgs);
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
        self.shard_for_pool(0, id)
    }

    #[inline]
    fn shard_for_pool(&self, pool_id: u32, id: &[u8; 16]) -> (u16, ChunkId) {
        let cid = u128::from_le_bytes(*id);
        let shard = self
            .state_mut()
            .pool_pgs
            .chunk_shard_for_pool(pool_id, cid, self.shard_count) as u16;
        (shard, cid)
    }

    #[inline]
    fn alloc_admission_token(st: &mut ExtentState) -> u64 {
        let tok = ADMISSION_TOKEN_BIT | st.next_admission;
        st.next_admission = st.next_admission.wrapping_add(1);
        tok
    }

    fn enqueue_put(
        st: &mut ExtentState,
        shard: u16,
        pool_id: u32,
        cid: ChunkId,
        body: QueuedPutBody,
    ) -> Submit<()> {
        let body_len = body.byte_len();
        if st.pending_puts.len() >= ADMISSION_QUEUE_CAP
            || st.pending_put_bytes.saturating_add(body_len) > ADMISSION_QUEUE_BYTES_CAP
        {
            return Submit::Refused(shinkansen::rpc::dispatch::CODE_OVERLOADED);
        }
        let tok = Self::alloc_admission_token(st);
        st.pending_put_bytes = st.pending_put_bytes.saturating_add(body_len);
        *st.pending_put_keys.entry((pool_id, cid)).or_insert(0) += 1;
        st.pending_puts.push_back(QueuedPut {
            admission_token: tok,
            shard,
            pool_id,
            cid,
            body,
        });
        Submit::Ticket(tok)
    }

    #[inline]
    fn dec_pending_put_key(st: &mut ExtentState, pool_id: u32, cid: ChunkId) {
        let key = (pool_id, cid);
        if let Some(cnt) = st.pending_put_keys.get_mut(&key) {
            if *cnt <= 1 {
                st.pending_put_keys.remove(&key);
            } else {
                *cnt -= 1;
            }
        }
    }

    fn drain_admission_queue(st: &mut ExtentState) {
        if st.pending_puts.is_empty() {
            return;
        }
        st.store.drain_standby();
        while let Some(front) = st.pending_puts.front() {
            let res = match &front.body {
                QueuedPutBody::Flat(bytes) => st
                    .store
                    .submit_put_whole_in_pool(front.shard, front.pool_id, front.cid, bytes),
                QueuedPutBody::Segments(segs) => st
                    .store
                    .submit_put_gather_in_pool(front.shard, front.pool_id, front.cid, segs),
            };
            match res {
                Ok(ExtentSubmit::Pending(store_tok)) => {
                    let qp = st.pending_puts.pop_front().unwrap();
                    Self::dec_pending_put_key(st, qp.pool_id, qp.cid);
                    st.pending_put_bytes = st.pending_put_bytes.saturating_sub(qp.body.byte_len());
                    st.token_alias.insert(store_tok, qp.admission_token);
                }
                Ok(ExtentSubmit::Done(outcome)) => {
                    let qp = st.pending_puts.pop_front().unwrap();
                    Self::dec_pending_put_key(st, qp.pool_id, qp.cid);
                    st.pending_put_bytes = st.pending_put_bytes.saturating_sub(qp.body.byte_len());
                    if let Ok(n) = outcome {
                        st.puts = st.puts.wrapping_add(1);
                        st.put_bytes = st.put_bytes.wrapping_add(n);
                    }
                    if let Some((pk, rid, reply)) = st.registry.remove(&qp.admission_token) {
                        st.ready
                            .push_back((pk, rid, reply.into_outcome(TicketOutcome::WriteLen(outcome))));
                    }
                }
                Err(e) if is_retryable_submit_err(&e) => {
                    break;
                }
                Err(e) => {
                    let qp = st.pending_puts.pop_front().unwrap();
                    Self::dec_pending_put_key(st, qp.pool_id, qp.cid);
                    st.pending_put_bytes = st.pending_put_bytes.saturating_sub(qp.body.byte_len());
                    if let Some((pk, rid, reply)) = st.registry.remove(&qp.admission_token) {
                        st.ready
                            .push_back((pk, rid, reply.into_outcome(TicketOutcome::WriteLen(Err(e)))));
                    }
                }
            }
        }
    }

    fn harvest_inner(st: &mut ExtentState) {
        Self::drain_admission_queue(st);
        st.op_scratch.clear();
        st.store.poll_op_completions_into(&mut st.op_scratch);
        for c in st.op_scratch.drain(..) {
            let (token, outcome) = match c {
                ExtentCompletion::Read { token, result } => {
                    let o = match result {
                        Ok(b) => {
                            st.gets = st.gets.wrapping_add(1);
                            st.get_bytes = st.get_bytes.wrapping_add(b.len() as u64);
                            TicketOutcome::Get(Ok(Some(b)))
                        }
                        Err(e) => TicketOutcome::Get(Err(e)),
                    };
                    (token, o)
                }
                ExtentCompletion::Write { token, result } => {
                    if let Ok(n) = result {
                        st.puts = st.puts.wrapping_add(1);
                        st.put_bytes = st.put_bytes.wrapping_add(n);
                    }
                    (token, TicketOutcome::WriteLen(result))
                }
            };
            let reg_tok = st.token_alias.remove(&token).unwrap_or(token);
            if let Some((pk, rid, reply)) = st.registry.remove(&reg_tok) {
                st.ready.push_back((pk, rid, reply.into_outcome(outcome)));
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
        Self::drain_admission_queue(st);
        match st.store.flush_staging() {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
            Err(e) => return Err(e),
        }
        st.store.submit_pending_now();
        st.store.flush_async()?;
        Self::harvest_inner(st);
        if st.store.has_inflight_io()
            || !st.registry.is_empty()
            || !st.pending_puts.is_empty()
            || !st.ready.is_empty()
        {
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

    fn storage_pressure_pct(&self) -> u8 {
        // SAFETY: accessed solely by the owning lane thread.
        let st = unsafe { &*self.state.get() };
        let count_pct = st.pending_puts.len().saturating_mul(100) / ADMISSION_QUEUE_CAP;
        let bytes_pct = st.pending_put_bytes.saturating_mul(100) / ADMISSION_QUEUE_BYTES_CAP;
        count_pct.max(bytes_pct).min(100) as u8
    }

    fn payload_counters(&self) -> (u64, u64, u64, u64) {
        // SAFETY: accessed solely by the owning lane thread.
        let st = unsafe { &*self.state.get() };
        (st.puts, st.put_bytes, st.gets, st.get_bytes)
    }

    fn put(&self, id: &[u8; 16], body: &[u8]) -> io::Result<()> {
        let (shard, cid) = self.shard_for(id);
        let st = self.state_mut();
        st.store.drain_standby();
        st.store.put_whole(shard, cid, body)?;
        // Synchronous ExtentFs::put replies immediately, so under
        // FlushPolicy::Durable we must not ACK before metadata and
        // data are durable (until async submit_put batching exists).
        if matches!(st.store.flush_policy(), diskio::FlushPolicy::Durable { .. }) {
            st.store.sync()?;
        }
        st.puts = st.puts.wrapping_add(1);
        st.put_bytes = st.put_bytes.wrapping_add(body.len() as u64);
        Ok(())
    }

    fn get(&self, id: &[u8; 16]) -> io::Result<Option<Vec<u8>>> {
        let (shard, cid) = self.shard_for(id);
        let st = self.state_mut();
        let res = st.store.get_whole(shard, cid)?;
        st.gets = st.gets.wrapping_add(1);
        if let Some(ref v) = res {
            st.get_bytes = st.get_bytes.wrapping_add(v.len() as u64);
        }
        Ok(res)
    }

    fn submit_get(&self, id: [u8; 16]) -> io::Result<Submit<Option<bytes::Bytes>>> {
        self.submit_pool_get_range(0, id, 0, usize::MAX)
    }

    fn submit_put(&self, id: [u8; 16], body: &[u8]) -> io::Result<Submit<()>> {
        self.submit_pool_put(0, id, body)
    }

    fn submit_put_segments(
        &self,
        id: [u8; 16],
        segments: &[bytes::Bytes],
    ) -> io::Result<Submit<()>> {
        self.submit_pool_put_segments(0, id, segments)
    }

    fn submit_get_range(
        &self,
        id: [u8; 16],
        offset: u64,
        len: usize,
    ) -> io::Result<Submit<Option<bytes::Bytes>>> {
        self.submit_pool_get_range(0, id, offset, len)
    }

    fn submit_pool_put(
        &self,
        pool_id: u32,
        id: [u8; 16],
        body: &[u8],
    ) -> io::Result<Submit<()>> {
        if !self.attached.load(Ordering::Acquire) {
            return Ok(Submit::Done(self.pool_put(pool_id, &id, body)));
        }
        let (shard, cid) = self.shard_for_pool(pool_id, &id);
        let st = self.state_mut();
        if !st.pending_puts.is_empty() {
            Self::drain_admission_queue(st);
        }
        if !st.pending_puts.is_empty() {
            return Ok(Self::enqueue_put(
                st,
                shard,
                pool_id,
                cid,
                QueuedPutBody::Flat(body.to_vec()),
            ));
        }
        st.store.drain_standby();
        match st.store.submit_put_whole_in_pool(shard, pool_id, cid, body) {
            Ok(ExtentSubmit::Pending(token)) => Ok(Submit::Ticket(token)),
            Ok(ExtentSubmit::Done(Ok(n))) => {
                st.puts = st.puts.wrapping_add(1);
                st.put_bytes = st.put_bytes.wrapping_add(n);
                Ok(Submit::Done(Ok(())))
            }
            Ok(ExtentSubmit::Done(Err(e))) => Ok(Submit::Done(Err(e))),
            Err(e) if is_retryable_submit_err(&e) => Ok(Self::enqueue_put(
                st,
                shard,
                pool_id,
                cid,
                QueuedPutBody::Flat(body.to_vec()),
            )),
            Err(e) => Err(e),
        }
    }

    fn submit_pool_put_segments(
        &self,
        pool_id: u32,
        id: [u8; 16],
        segments: &[bytes::Bytes],
    ) -> io::Result<Submit<()>> {
        if !self.attached.load(Ordering::Acquire) {
            let mut body = Vec::with_capacity(segments.iter().map(|s| s.len()).sum());
            for s in segments {
                body.extend_from_slice(s);
            }
            return Ok(Submit::Done(self.pool_put(pool_id, &id, &body)));
        }
        let (shard, cid) = self.shard_for_pool(pool_id, &id);
        let st = self.state_mut();
        if !st.pending_puts.is_empty() {
            Self::drain_admission_queue(st);
        }
        if !st.pending_puts.is_empty() {
            return Ok(Self::enqueue_put(
                st,
                shard,
                pool_id,
                cid,
                QueuedPutBody::Segments(segments.to_vec()),
            ));
        }
        st.store.drain_standby();
        match st
            .store
            .submit_put_gather_in_pool(shard, pool_id, cid, segments)
        {
            Ok(ExtentSubmit::Pending(token)) => Ok(Submit::Ticket(token)),
            Ok(ExtentSubmit::Done(Ok(n))) => {
                st.puts = st.puts.wrapping_add(1);
                st.put_bytes = st.put_bytes.wrapping_add(n);
                Ok(Submit::Done(Ok(())))
            }
            Ok(ExtentSubmit::Done(Err(e))) => Ok(Submit::Done(Err(e))),
            Err(e) if is_retryable_submit_err(&e) => Ok(Self::enqueue_put(
                st,
                shard,
                pool_id,
                cid,
                QueuedPutBody::Segments(segments.to_vec()),
            )),
            Err(e) => Err(e),
        }
    }

    fn submit_pool_get_range(
        &self,
        pool_id: u32,
        id: [u8; 16],
        offset: u64,
        len: usize,
    ) -> io::Result<Submit<Option<bytes::Bytes>>> {
        if !self.attached.load(Ordering::Acquire) {
            return Ok(Submit::Done(
                self.pool_get_range(pool_id, &id, offset, len)
                    .map(|o| o.map(bytes::Bytes::from)),
            ));
        }
        let (shard, cid) = self.shard_for_pool(pool_id, &id);
        let st = self.state_mut();
        if st.pending_put_keys.contains_key(&(pool_id, cid)) {
            return Ok(Submit::Refused(shinkansen::rpc::dispatch::CODE_OVERLOADED));
        }
        let total = match st.store.chunk_len_in_pool(shard, pool_id, cid) {
            Some(l) => l,
            None => {
                st.gets = st.gets.wrapping_add(1);
                return Ok(Submit::Done(Ok(None)));
            }
        };
        if offset >= total {
            st.gets = st.gets.wrapping_add(1);
            return Ok(Submit::Done(Ok(Some(bytes::Bytes::new()))));
        }
        let read_len = len.min((total - offset) as usize);
        if read_len == 0 {
            st.gets = st.gets.wrapping_add(1);
            return Ok(Submit::Done(Ok(Some(bytes::Bytes::new()))));
        }
        match st
            .store
            .submit_read_range_in_pool(shard, pool_id, cid, offset, read_len)
        {
            Ok(Some(token)) => Ok(Submit::Ticket(token)),
            Ok(None) => {
                st.gets = st.gets.wrapping_add(1);
                Ok(Submit::Done(Ok(None)))
            }
            Err(e) if e.kind() == io::ErrorKind::Unsupported => {
                match st.store.read_range_in_pool(shard, pool_id, cid, offset, read_len) {
                    Ok(data) => {
                        st.gets = st.gets.wrapping_add(1);
                        st.get_bytes = st.get_bytes.wrapping_add(data.len() as u64);
                        Ok(Submit::Done(Ok(Some(bytes::Bytes::from(data)))))
                    }
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {
                        st.gets = st.gets.wrapping_add(1);
                        Ok(Submit::Done(Ok(None)))
                    }
                    Err(e) => Ok(Submit::Done(Err(e))),
                }
            }
            Err(e) => Err(e),
        }
    }

    fn submit_pool_append(
        &self,
        pool_id: u32,
        id: [u8; 16],
        offset: u64,
        body: &[u8],
    ) -> io::Result<Submit<u64>> {
        if !self.attached.load(Ordering::Acquire) {
            return Ok(Submit::Done(self.pool_append(pool_id, &id, offset, body)));
        }
        let (shard, cid) = self.shard_for_pool(pool_id, &id);
        let st = self.state_mut();
        if st.pending_put_keys.contains_key(&(pool_id, cid)) {
            return Ok(Submit::Refused(shinkansen::rpc::dispatch::CODE_OVERLOADED));
        }
        st.store.drain_standby();
        if offset == 0 && st.store.chunk_len_in_pool(shard, pool_id, cid).is_none() {
            st.store.create_in_pool(shard, pool_id, cid)?;
        }
        let body_len = body.len() as u64;
        match st
            .store
            .submit_append_in_pool(shard, pool_id, cid, offset, body)
        {
            Ok(ExtentSubmit::Pending(token)) => Ok(Submit::Ticket(token)),
            Ok(ExtentSubmit::Done(Ok(res))) => {
                st.puts = st.puts.wrapping_add(1);
                st.put_bytes = st.put_bytes.wrapping_add(body_len);
                Ok(Submit::Done(Ok(res)))
            }
            Ok(ExtentSubmit::Done(Err(e))) => Ok(Submit::Done(Err(e))),
            Err(e) => Err(e),
        }
    }

    fn submit_pool_seal(&self, pool_id: u32, id: [u8; 16]) -> io::Result<Submit<u64>> {
        if !self.attached.load(Ordering::Acquire) {
            return Ok(Submit::Done(self.pool_seal(pool_id, &id)));
        }
        let (shard, cid) = self.shard_for_pool(pool_id, &id);
        let st = self.state_mut();
        if st.pending_put_keys.contains_key(&(pool_id, cid)) {
            return Ok(Submit::Refused(shinkansen::rpc::dispatch::CODE_OVERLOADED));
        }
        match st.store.submit_seal_in_pool(shard, pool_id, cid)? {
            ExtentSubmit::Pending(token) => Ok(Submit::Ticket(token)),
            ExtentSubmit::Done(Ok(res)) => {
                st.puts = st.puts.wrapping_add(1);
                Ok(Submit::Done(Ok(res)))
            }
            ExtentSubmit::Done(Err(e)) => Ok(Submit::Done(Err(e))),
        }
    }

    fn submit_pool_delete(&self, pool_id: u32, id: [u8; 16]) -> io::Result<Submit<bool>> {
        if !self.attached.load(Ordering::Acquire) {
            return Ok(Submit::Done(self.pool_delete(pool_id, &id)));
        }
        let (shard, cid) = self.shard_for_pool(pool_id, &id);
        let st = self.state_mut();
        if st.pending_put_keys.contains_key(&(pool_id, cid)) {
            return Ok(Submit::Refused(shinkansen::rpc::dispatch::CODE_OVERLOADED));
        }
        match st.store.submit_delete_in_pool(shard, pool_id, cid) {
            Ok(ExtentSubmit::Pending(token)) => Ok(Submit::Ticket(token)),
            Ok(ExtentSubmit::Done(_)) => Ok(Submit::Done(Ok(true))),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(Submit::Done(Ok(false))),
            Err(e) => Err(e),
        }
    }

    fn register_completion(
        &self,
        ticket: u64,
        peer_key: u64,
        request_id: u64,
        reply: PendingReply,
    ) {
        self.state_mut()
            .registry
            .insert(ticket, (peer_key, request_id, reply));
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
        let (shard, cid) = self.shard_for_pool(pool_id, id);
        let st = self.state_mut();
        st.store.drain_standby();
        st.store.put_whole_in_pool(shard, pool_id, cid, body)?;
        // Synchronous ExtentFs::pool_put replies immediately, so under
        // FlushPolicy::Durable we must not ACK before metadata and
        // data are durable (until async submit_put batching exists).
        if matches!(st.store.flush_policy(), diskio::FlushPolicy::Durable { .. }) {
            st.store.sync()?;
        }
        st.puts = st.puts.wrapping_add(1);
        st.put_bytes = st.put_bytes.wrapping_add(body.len() as u64);
        Ok(())
    }

    fn pool_get(&self, pool_id: u32, id: &[u8; 16]) -> io::Result<Option<Vec<u8>>> {
        let (shard, cid) = self.shard_for_pool(pool_id, id);
        let st = self.state_mut();
        let len = match st.store.chunk_len_in_pool(shard, pool_id, cid) {
            Some(l) => l as usize,
            None => {
                st.gets = st.gets.wrapping_add(1);
                return Ok(None);
            }
        };
        match st.store.read_range_in_pool(shard, pool_id, cid, 0, len) {
            Ok(data) => {
                st.gets = st.gets.wrapping_add(1);
                st.get_bytes = st.get_bytes.wrapping_add(data.len() as u64);
                Ok(Some(data))
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                st.gets = st.gets.wrapping_add(1);
                Ok(None)
            }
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
        let (shard, cid) = self.shard_for_pool(pool_id, id);
        let st = self.state_mut();
        let total = match st.store.chunk_len_in_pool(shard, pool_id, cid) {
            Some(l) => l,
            None => {
                st.gets = st.gets.wrapping_add(1);
                return Ok(None);
            }
        };
        if offset >= total {
            st.gets = st.gets.wrapping_add(1);
            return Ok(Some(Vec::new()));
        }
        let read_len = len.min((total - offset) as usize);
        match st.store.read_range_in_pool(shard, pool_id, cid, offset, read_len) {
            Ok(data) => {
                st.gets = st.gets.wrapping_add(1);
                st.get_bytes = st.get_bytes.wrapping_add(data.len() as u64);
                Ok(Some(data))
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                st.gets = st.gets.wrapping_add(1);
                Ok(None)
            }
            Err(e) => Err(e),
        }
    }

    fn pool_delete(&self, pool_id: u32, id: &[u8; 16]) -> io::Result<bool> {
        let (shard, cid) = self.shard_for_pool(pool_id, id);
        let st = self.state_mut();
        if st.pending_put_keys.contains_key(&(pool_id, cid)) {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "cannot delete chunk with pending queued put",
            ));
        }
        match st.store.delete_in_pool(shard, pool_id, cid) {
            Ok(()) => {
                if !self.attached.load(Ordering::Acquire)
                    && matches!(
                        st.store.flush_policy(),
                        diskio::FlushPolicy::Durable { .. } | diskio::FlushPolicy::Fsync
                    )
                {
                    st.store.sync()?;
                }
                Ok(true)
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e),
        }
    }

    fn pool_append(&self, pool_id: u32, id: &[u8; 16], offset: u64, body: &[u8]) -> io::Result<u64> {
        let (shard, cid) = self.shard_for_pool(pool_id, id);
        let st = self.state_mut();
        st.store.drain_standby();
        if offset == 0 && st.store.chunk_len_in_pool(shard, pool_id, cid).is_none() {
            st.store.create_in_pool(shard, pool_id, cid)?;
        }
        st.store.append_in_pool(shard, pool_id, cid, offset, body)
    }

    fn pool_seal(&self, pool_id: u32, id: &[u8; 16]) -> io::Result<u64> {
        let (shard, cid) = self.shard_for_pool(pool_id, id);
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
        self.sync_pool_pgs();
        if self.attached.load(Ordering::Acquire) {
            let st = self.state_mut();
            Self::drain_admission_queue(st);
            match st.store.flush_staging() {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(e) => return Err(e),
            }
            st.store.submit_pending_now();
            st.store.flush_async()?;
            Self::harvest_inner(st);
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
        assert!(!drives.is_empty(), "SharedHddFs requires at least one drive");
        Self {
            drives: UnsafeCell::new(drives),
            pg_count: crate::cluster_caps::DEFAULT_PG_COUNT,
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
        out.sort_unstable_by_key(|id| u128::from_le_bytes(*id));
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

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_store_path(tag: &str) -> std::path::PathBuf {
        use std::sync::atomic::{AtomicU64, Ordering};
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let id = SEQ.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!("extent_fs_{tag}_{}_{id}.img", std::process::id()))
    }

    #[test]
    fn enospc_and_storage_full_are_non_retryable() {
        assert!(is_retryable_submit_err(&io::Error::from(
            io::ErrorKind::WouldBlock
        )));
        assert!(!is_retryable_submit_err(&io::Error::from_raw_os_error(
            libc::ENOSPC
        )));
        assert!(!is_retryable_submit_err(&io::Error::new(
            io::ErrorKind::StorageFull,
            "disk full"
        )));
    }

    #[test]
    fn pool_delete_respects_flush_policy_durability() {
        let path = temp_store_path("pool_delete_durability");
        let cfg = diskio::ExtentFormatConfig {
            device_class: diskio::DeviceClass::Nvme,
            shard_count: Some(1),
            alloc_unit_bytes: 8192,
            unit_count: 16,
            shard_meta_len: 1024 * 1024,
        };
        diskio::format_extent_store(&path, &cfg).expect("format");

        let cid_bytes = 42u128.to_le_bytes();
        // 1) Non-attached Durable pool_delete persists deletion before returning.
        {
            let (mgr, mut lanes) = diskio::open_lanes(&path, 1).expect("open");
            let mut store = lanes.pop().unwrap();
            store.set_flush_policy(diskio::FlushPolicy::Durable { commit_ms: 0 });
            let fs = ExtentFs::new(store, 1);
            fs.pool_put(7, &cid_bytes, b"hello world").expect("put");
            assert!(fs.pool_delete(7, &cid_bytes).expect("delete"));
            assert!(!fs.pool_delete(7, &cid_bytes).expect("second delete"));
            drop(fs);
            mgr.shutdown();
        }
        // Reopen and confirm the chunk is durably gone.
        {
            let (mgr, mut lanes) = diskio::open_lanes(&path, 1).expect("reopen");
            let fs = ExtentFs::new(lanes.pop().unwrap(), 1);
            assert!(fs.pool_get(7, &cid_bytes).expect("get").is_none());
            drop(fs);
            mgr.shutdown();
        }

        // 2) Attached Durable submit_pool_delete returns a sync Ticket (never Done),
        //    whereas attached Delayed submit_pool_delete returns Done immediately.
        {
            let (mgr, mut lanes) = diskio::open_lanes(&path, 1).expect("reopen 2");
            let mut store = lanes.pop().unwrap();
            store.set_flush_policy(diskio::FlushPolicy::Durable { commit_ms: 0 });
            let fs = ExtentFs::new(store, 1);
            fs.pool_put(7, &cid_bytes, b"durable").expect("put");
            fs.attached.store(true, Ordering::Release);
            match fs.submit_pool_delete(7, cid_bytes).expect("submit durable delete") {
                Submit::Ticket(_) => {}
                Submit::Done(_) => panic!("expected Submit::Ticket under Durable, got Done"),
                Submit::Refused(code) => {
                    panic!("expected Submit::Ticket under Durable, got Refused({code})")
                }
            }
            drop(fs);
            mgr.shutdown();
        }
        {
            let (mgr, mut lanes) = diskio::open_lanes(&path, 1).expect("reopen 3");
            let mut store = lanes.pop().unwrap();
            store.set_flush_policy(diskio::FlushPolicy::Delayed { max_ms: 100 });
            let fs = ExtentFs::new(store, 1);
            fs.pool_put(7, &cid_bytes, b"delayed").expect("put");
            fs.state_mut().store.sync().expect("sync put");
            fs.attached.store(true, Ordering::Release);
            match fs.submit_pool_delete(7, cid_bytes).expect("submit delayed delete") {
                Submit::Done(Ok(true)) => {}
                Submit::Done(other) => {
                    panic!("expected Submit::Done(Ok(true)) under Delayed, got Done({other:?})")
                }
                Submit::Ticket(_) => panic!("expected Submit::Done under Delayed, got Ticket"),
                Submit::Refused(code) => {
                    panic!("expected Submit::Done under Delayed, got Refused({code})")
                }
            }
            drop(fs);
            mgr.shutdown();
        }

        let _ = std::fs::remove_file(path);
    }
}
