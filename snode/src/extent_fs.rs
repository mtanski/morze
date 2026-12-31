//! `ExtentFs`: async `laneio`-pipelined `snode::FsBackend` adapter over a
//! lane-owned `diskio::LaneExtentStore`.
//!
//! Each lane reactor thread owns one `ExtentFs` backed by a disjoint subset of
//! metadata shards (`shard % K == lane_id`) and a lock-free `LaneUnitCache`.
//! Attached to the lane's shared `laneio::Ring`, reads and writes are purely
//! async with no synchronous disk fallbacks on the lane thread.

use std::cell::UnsafeCell;
use std::collections::VecDeque;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use diskio::{ChunkId, ExtentCompletion, ExtentSubmit, FxHashMap, LaneExtentStore};
use shinkansen::rpc::dispatch::{HandlerOutcome, Reply};

use crate::{FsBackend, PendingReply, Submit, TicketOutcome, CODE_FS_ERR};

/// Cap for the in-lane admission queue absorbing bursts while waiting for
/// `UnitManager` zone refills or SQ headroom.
const ADMISSION_QUEUE_CAP: usize = 1024;
/// Byte cap for the in-lane admission queue (64 MiB per lane).
const ADMISSION_QUEUE_BYTES_CAP: usize = 64 * 1024 * 1024;
/// Distinct high bit for synthetic admission-queue tickets so they never
/// collide with `BlockDevice` tokens or `LaneExtentStore`'s synthetic bit.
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
    version: (u64, u32),
    encoding_id: u8,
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
    puts: u64,
    put_bytes: u64,
    gets: u64,
    get_bytes: u64,
}

/// Async pipelined `FsBackend` wrapper for one lane's `LaneExtentStore`.
///
/// Lane-owned: handlers, completion drain, and flush all execute on the
/// single owning lane thread, so `state` uses `UnsafeCell` with zero locks.
pub struct ExtentFs {
    state: UnsafeCell<ExtentState>,
    attached: AtomicBool,
    shard_count: usize,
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
                registry: FxHashMap::default(),
                token_alias: FxHashMap::default(),
                pending_puts: VecDeque::new(),
                pending_put_keys: FxHashMap::default(),
                pending_put_bytes: 0,
                next_admission: 1,
                ready: VecDeque::new(),
                op_scratch: Vec::new(),
                puts: 0,
                put_bytes: 0,
                gets: 0,
                get_bytes: 0,
            }),
            attached: AtomicBool::new(false),
            shard_count,
        }
    }

    /// Enable or disable payload CRC verification on reads.
    pub fn set_verify_read_crc(&self, enable: bool) {
        self.state_mut().store.set_verify_read_crc(enable);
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
    fn shard_for_pool(&self, _pool_id: u32, id: &[u8; 16]) -> (u16, ChunkId) {
        let cid = u128::from_le_bytes(*id);
        let shard = crate::cluster_caps::chunk_shard(cid, self.shard_count) as u16;
        (shard, cid)
    }

    #[inline]
    fn alloc_admission_token(st: &mut ExtentState) -> u64 {
        let tok = ADMISSION_TOKEN_BIT | st.next_admission;
        st.next_admission = st.next_admission.wrapping_add(1);
        tok
    }

    #[allow(clippy::too_many_arguments)]
    fn enqueue_put(
        st: &mut ExtentState,
        shard: u16,
        pool_id: u32,
        cid: ChunkId,
        version: (u64, u32),
        encoding_id: u8,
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
            version,
            encoding_id,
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
                QueuedPutBody::Flat(bytes) => st.store.submit_put_whole_versioned_in_pool(
                    front.shard,
                    front.pool_id,
                    front.cid,
                    front.version,
                    front.encoding_id,
                    bytes,
                ),
                QueuedPutBody::Segments(segs) => st.store.submit_put_gather_versioned_in_pool(
                    front.shard,
                    front.pool_id,
                    front.cid,
                    front.version,
                    front.encoding_id,
                    segs,
                ),
            };
            match res {
                Ok(ExtentSubmit::Pending(store_tok)) => {
                    let Some(qp) = st.pending_puts.pop_front() else {
                        break;
                    };
                    Self::dec_pending_put_key(st, qp.pool_id, qp.cid);
                    st.pending_put_bytes = st.pending_put_bytes.saturating_sub(qp.body.byte_len());
                    st.token_alias.insert(store_tok, qp.admission_token);
                }
                Ok(ExtentSubmit::Done(outcome)) => {
                    let Some(qp) = st.pending_puts.pop_front() else {
                        break;
                    };
                    Self::dec_pending_put_key(st, qp.pool_id, qp.cid);
                    st.pending_put_bytes = st.pending_put_bytes.saturating_sub(qp.body.byte_len());
                    if let Ok(n) = outcome {
                        st.puts = st.puts.wrapping_add(1);
                        st.put_bytes = st.put_bytes.wrapping_add(n);
                    }
                    if let Some((pk, rid, reply)) = st.registry.remove(&qp.admission_token) {
                        st.ready.push_back((
                            pk,
                            rid,
                            reply.into_outcome(TicketOutcome::WriteLen(outcome)),
                        ));
                    }
                }
                Err(e) if is_retryable_submit_err(&e) => {
                    break;
                }
                Err(e) => {
                    let Some(qp) = st.pending_puts.pop_front() else {
                        break;
                    };
                    Self::dec_pending_put_key(st, qp.pool_id, qp.cid);
                    st.pending_put_bytes = st.pending_put_bytes.saturating_sub(qp.body.byte_len());
                    if let Some((pk, rid, reply)) = st.registry.remove(&qp.admission_token) {
                        st.ready.push_back((
                            pk,
                            rid,
                            reply.into_outcome(TicketOutcome::WriteLen(Err(e))),
                        ));
                    }
                }
            }
        }
    }

    fn harvest_inner(&self, st: &mut ExtentState) {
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
                match reply {
                    PendingReply::RdmaShardHeaderCheck {
                        lane,
                        pool_id,
                        chunk_id,
                        payload_offset,
                        expected_k,
                        expected_m,
                        expected_shard_idx,
                        peer_key,
                        request_id,
                        desc,
                        version,
                    } => {
                        let hdr = match outcome {
                            TicketOutcome::Get(Ok(Some(bytes))) => bytes,
                            TicketOutcome::Get(Ok(None)) => {
                                st.ready.push_back((
                                    pk,
                                    rid,
                                    HandlerOutcome::Reply(shinkansen::rpc::dispatch::Reply::err(
                                        shinkansen::rpc::dispatch::CODE_NOT_FOUND,
                                        "not found",
                                    )),
                                ));
                                continue;
                            }
                            TicketOutcome::Get(Err(e)) => {
                                st.ready.push_back((
                                    pk,
                                    rid,
                                    HandlerOutcome::Reply(
                                        shinkansen::rpc::dispatch::Reply::err_owned(
                                            crate::rdma_lane::CODE_RDMA_FAILED,
                                            format!("shard header read failed: {e}"),
                                        ),
                                    ),
                                ));
                                continue;
                            }
                            _ => {
                                st.ready.push_back((
                                    pk,
                                    rid,
                                    HandlerOutcome::Reply(
                                        shinkansen::rpc::dispatch::Reply::err_owned(
                                            crate::rdma_lane::CODE_RDMA_FAILED,
                                            "shard header read failed: outcome kind mismatch"
                                                .to_string(),
                                        ),
                                    ),
                                ));
                                continue;
                            }
                        };
                        let orig_len = match crate::rdma_lane::verify_shard_header(
                            &hdr,
                            expected_k,
                            expected_m,
                            expected_shard_idx,
                        ) {
                            Ok(v) => v,
                            Err(err_outcome) => {
                                st.ready.push_back((pk, rid, err_outcome));
                                continue;
                            }
                        };
                        let (shard, cid) = self.shard_for_pool(pool_id, &chunk_id);
                        let Some(abs_offset) = (crate::rdma_lane::MZEC_HEADER_LEN as u64)
                            .checked_add(payload_offset)
                        else {
                            st.ready.push_back((
                                pk,
                                rid,
                                HandlerOutcome::Reply(shinkansen::rpc::dispatch::Reply::err(
                                    crate::rdma_lane::CODE_RDMA_BAD_REQUEST,
                                    "shard offset overflow",
                                )),
                            ));
                            continue;
                        };
                        let Some(total) = st.store.chunk_len_in_pool(shard, pool_id, cid) else {
                            st.ready.push_back((
                                pk,
                                rid,
                                HandlerOutcome::Reply(shinkansen::rpc::dispatch::Reply::err(
                                    shinkansen::rpc::dispatch::CODE_NOT_FOUND,
                                    "not found",
                                )),
                            ));
                            continue;
                        };
                        if abs_offset >= total {
                            let rep =
                                crate::rdma_lane::encode_rdma_shard_get_reply(version, 0, orig_len);
                            st.ready.push_back((
                                pk,
                                rid,
                                HandlerOutcome::Reply(shinkansen::rpc::dispatch::Reply::ok(
                                    rep.to_vec(),
                                )),
                            ));
                            continue;
                        }
                        let read_len = (desc.len as usize).min((total - abs_offset) as usize);
                        if read_len == 0 {
                            let rep =
                                crate::rdma_lane::encode_rdma_shard_get_reply(version, 0, orig_len);
                            st.ready.push_back((
                                pk,
                                rid,
                                HandlerOutcome::Reply(shinkansen::rpc::dispatch::Reply::ok(
                                    rep.to_vec(),
                                )),
                            ));
                            continue;
                        }
                        match st.store.submit_read_any_in_pool(
                            shard, pool_id, cid, abs_offset, read_len,
                        ) {
                            Ok(next_tok) => {
                                st.registry.insert(
                                    next_tok,
                                    (
                                        pk,
                                        rid,
                                        PendingReply::RdmaGet {
                                            lane,
                                            op: morze_rdma::wire::OP_POOL_GET_SHARD_RDMA,
                                            peer_key,
                                            request_id,
                                            desc,
                                            version,
                                            shard_mode:
                                                crate::rdma_lane::ShardReadMode::VerifiedOrigLen(
                                                    orig_len,
                                                ),
                                        },
                                    ),
                                );
                            }
                            Err(e) => {
                                st.ready.push_back((
                                    pk,
                                    rid,
                                    HandlerOutcome::Reply(
                                        shinkansen::rpc::dispatch::Reply::err_owned(
                                            crate::rdma_lane::CODE_RDMA_FAILED,
                                            format!("shard read submit failed: {e}"),
                                        ),
                                    ),
                                ));
                            }
                        }
                    }
                    other => {
                        st.ready.push_back((pk, rid, other.into_outcome(outcome)));
                    }
                }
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

    fn prepare_park(&self) -> io::Result<bool> {
        if self.attached.load(Ordering::Acquire) {
            self.state_mut().store.prepare_park()
        } else {
            Ok(true)
        }
    }

    fn finish_park(&self) {
        if self.attached.load(Ordering::Acquire) {
            self.state_mut().store.finish_park();
        }
    }

    fn fail_parked_on_flush_error(&self, err: &io::Error) {
        let st = self.state_mut();
        let msg = format!("flush failed: {err}");
        st.pending_puts.clear();
        st.pending_put_keys.clear();
        st.pending_put_bytes = 0;
        st.token_alias.clear();
        for (_tok, (pk, rid, _reply)) in st.registry.drain() {
            st.ready
                .push_back((pk, rid, HandlerOutcome::from(Reply::err_owned(CODE_FS_ERR, msg.clone()))));
        }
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
        self.harvest_inner(st);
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
        self.harvest_inner(st);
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

    fn io_counters(&self) -> diskio::device::IoCounters {
        // SAFETY: `BlockDevice` counters are atomic; called on owning lane or
        // before spawn / after join.
        unsafe { (&*self.state.get()).store.io_counters() }
    }

    fn io_enters_json(&self) -> String {
        // SAFETY: called while attached on owning lane or during shutdown census.
        unsafe { (&*self.state.get()).store.io_enters_json() }
    }

    fn put(&self, id: &[u8; 16], body: &[u8]) -> io::Result<()> {
        let (shard, cid) = self.shard_for(id);
        let st = self.state_mut();
        st.store.drain_standby();
        st.store.put_whole(shard, cid, body)?;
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
        self.submit_pool_put(0, id, 0, body)
    }

    fn submit_put_segments(
        &self,
        id: [u8; 16],
        segments: &[bytes::Bytes],
    ) -> io::Result<Submit<()>> {
        self.submit_pool_put_segments(0, id, 0, segments)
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
        encoding_id: u8,
        body: &[u8],
    ) -> io::Result<Submit<()>> {
        self.submit_pool_put_versioned(pool_id, id, (0, 0), encoding_id, body)
    }

    fn submit_pool_put_versioned(
        &self,
        pool_id: u32,
        id: [u8; 16],
        version: (u64, u32),
        encoding_id: u8,
        body: &[u8],
    ) -> io::Result<Submit<()>> {
        if !self.attached.load(Ordering::Acquire) {
            return Ok(Submit::Done(
                self.pool_put_versioned(pool_id, &id, version, encoding_id, body),
            ));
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
                version,
                encoding_id,
                QueuedPutBody::Flat(body.to_vec()),
            ));
        }
        st.store.drain_standby();
        match st
            .store
            .submit_put_whole_versioned_in_pool(shard, pool_id, cid, version, encoding_id, body)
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
                version,
                encoding_id,
                QueuedPutBody::Flat(body.to_vec()),
            )),
            Err(e) => Err(e),
        }
    }

    fn submit_pool_put_segments(
        &self,
        pool_id: u32,
        id: [u8; 16],
        encoding_id: u8,
        segments: &[bytes::Bytes],
    ) -> io::Result<Submit<()>> {
        self.submit_pool_put_segments_versioned(pool_id, id, (0, 0), encoding_id, segments)
    }

    fn submit_pool_put_segments_versioned(
        &self,
        pool_id: u32,
        id: [u8; 16],
        version: (u64, u32),
        encoding_id: u8,
        segments: &[bytes::Bytes],
    ) -> io::Result<Submit<()>> {
        if !self.attached.load(Ordering::Acquire) {
            let mut body = Vec::with_capacity(segments.iter().map(|s| s.len()).sum());
            for s in segments {
                body.extend_from_slice(s);
            }
            return Ok(Submit::Done(
                self.pool_put_versioned(pool_id, &id, version, encoding_id, &body),
            ));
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
                version,
                encoding_id,
                QueuedPutBody::Segments(segments.to_vec()),
            ));
        }
        st.store.drain_standby();
        match st
            .store
            .submit_put_gather_versioned_in_pool(shard, pool_id, cid, version, encoding_id, segments)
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
                version,
                encoding_id,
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
            .submit_read_any_in_pool(shard, pool_id, cid, offset, read_len)
        {
            Ok(token) => Ok(Submit::Ticket(token)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                st.gets = st.gets.wrapping_add(1);
                Ok(Submit::Done(Ok(None)))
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
            let body_len = body.len() as u64;
            return match st
                .store
                .submit_create_and_append_in_pool(shard, pool_id, cid, body)
            {
                Ok(ExtentSubmit::Pending(token)) => Ok(Submit::Ticket(token)),
                Ok(ExtentSubmit::Done(Ok(res))) => {
                    st.puts = st.puts.wrapping_add(1);
                    st.put_bytes = st.put_bytes.wrapping_add(body_len);
                    Ok(Submit::Done(Ok(res)))
                }
                Ok(ExtentSubmit::Done(Err(e))) => Ok(Submit::Done(Err(e))),
                Err(e) if is_retryable_submit_err(&e) => {
                    Ok(Submit::Refused(shinkansen::rpc::dispatch::CODE_OVERLOADED))
                }
                Err(e) => Err(e),
            };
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
            Err(e) if is_retryable_submit_err(&e) => {
                Ok(Submit::Refused(shinkansen::rpc::dispatch::CODE_OVERLOADED))
            }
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
        self.harvest_inner(st);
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

    fn list_page(&self, cursor: u128, limit: usize) -> io::Result<Vec<[u8; 16]>> {
        Ok(self
            .state_mut()
            .store
            .list_pool_chunks(0, cursor, limit)
            .into_iter()
            .map(u128::to_le_bytes)
            .collect())
    }

    fn supports_durable_pools(&self) -> bool {
        true
    }

    fn pool_put(
        &self,
        pool_id: u32,
        id: &[u8; 16],
        encoding_id: u8,
        body: &[u8],
    ) -> io::Result<()> {
        self.pool_put_versioned(pool_id, id, (0, 0), encoding_id, body)
    }

    fn pool_put_versioned(
        &self,
        pool_id: u32,
        id: &[u8; 16],
        version: (u64, u32),
        encoding_id: u8,
        body: &[u8],
    ) -> io::Result<()> {
        let (shard, cid) = self.shard_for_pool(pool_id, id);
        let st = self.state_mut();
        st.store.drain_standby();
        st.store
            .put_whole_versioned_in_pool(shard, pool_id, cid, version, encoding_id, body)?;
        if matches!(st.store.flush_policy(), diskio::FlushPolicy::Durable { .. }) {
            st.store.sync()?;
        }
        st.puts = st.puts.wrapping_add(1);
        st.put_bytes = st.put_bytes.wrapping_add(body.len() as u64);
        Ok(())
    }

    fn pool_chunk_version(&self, pool_id: u32, id: &[u8; 16]) -> (u64, u32) {
        let (shard, cid) = self.shard_for_pool(pool_id, id);
        let st = self.state_mut();
        st.store
            .chunk_version_in_pool(shard, pool_id, cid)
            .unwrap_or((0, 0))
    }

    fn pool_chunk_len(&self, pool_id: u32, id: &[u8; 16]) -> Option<u64> {
        let (shard, cid) = self.shard_for_pool(pool_id, id);
        let st = self.state_mut();
        st.store.chunk_len_in_pool(shard, pool_id, cid)
    }

    fn pool_stat(&self, pool_id: u32, id: &[u8; 16]) -> Result<Option<((u64, u32), u64)>, u16> {
        let (shard, cid) = self.shard_for_pool(pool_id, id);
        let st = self.state_mut();
        if st.pending_put_keys.contains_key(&(pool_id, cid)) {
            return Err(shinkansen::rpc::dispatch::CODE_OVERLOADED);
        }
        Ok(st.store.chunk_len_in_pool(shard, pool_id, cid).map(|len| {
            let ver = st
                .store
                .chunk_version_in_pool(shard, pool_id, cid)
                .unwrap_or((0, 0));
            (ver, len)
        }))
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
        match st
            .store
            .read_range_in_pool(shard, pool_id, cid, offset, read_len)
        {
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
        let created = offset == 0 && st.store.chunk_len_in_pool(shard, pool_id, cid).is_none();
        if created {
            st.store.create_in_pool(shard, pool_id, cid)?;
        }
        match st.store.append_in_pool(shard, pool_id, cid, offset, body) {
            Ok(n) => Ok(n),
            Err(e) => {
                if created {
                    let _ = st.store.delete_in_pool(shard, pool_id, cid);
                }
                Err(e)
            }
        }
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

    fn pool_list_pg(
        &self,
        pool_id: u32,
        pg_id: u64,
        pg_count: u64,
        encoding_filter: Option<u8>,
        cursor: u128,
        limit: usize,
    ) -> io::Result<Vec<(u128, u8)>> {
        self.state_mut()
            .store
            .pool_list_pg(pool_id, pg_id, pg_count, encoding_filter, cursor, limit)
    }

    fn pool_retag(&self, pool_id: u32, id: &[u8; 16], encoding_id: u8) -> io::Result<bool> {
        let (_shard, cid) = self.shard_for_pool(pool_id, id);
        let st = self.state_mut();
        if st.pending_put_keys.contains_key(&(pool_id, cid)) {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "cannot retag chunk with pending queued put",
            ));
        }
        let updated = st.store.set_encoding_id(pool_id, cid, encoding_id)?;
        if updated
            && !self.attached.load(Ordering::Acquire)
            && matches!(
                st.store.flush_policy(),
                diskio::FlushPolicy::Durable { .. } | diskio::FlushPolicy::Fsync
            )
        {
            st.store.sync()?;
        }
        Ok(updated)
    }

    fn submit_pool_retag(
        &self,
        pool_id: u32,
        id: [u8; 16],
        encoding_id: u8,
    ) -> io::Result<Submit<bool>> {
        if !self.attached.load(Ordering::Acquire) {
            return Ok(Submit::Done(self.pool_retag(pool_id, &id, encoding_id)));
        }
        let (shard, cid) = self.shard_for_pool(pool_id, &id);
        let st = self.state_mut();
        if st.pending_put_keys.contains_key(&(pool_id, cid)) {
            return Ok(Submit::Refused(shinkansen::rpc::dispatch::CODE_OVERLOADED));
        }
        match st
            .store
            .submit_set_encoding_id_in_pool(shard, pool_id, cid, encoding_id)
        {
            Ok(ExtentSubmit::Pending(token)) => Ok(Submit::Ticket(token)),
            Ok(ExtentSubmit::Done(Ok(_))) => Ok(Submit::Done(Ok(true))),
            Ok(ExtentSubmit::Done(Err(e))) => Ok(Submit::Done(Err(e))),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(Submit::Done(Ok(false))),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                Ok(Submit::Refused(shinkansen::rpc::dispatch::CODE_OVERLOADED))
            }
            Err(e) => Err(e),
        }
    }

    fn flush(&self) -> io::Result<()> {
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
            self.harvest_inner(st);
            return Ok(());
        }
        self.state_mut().store.sync()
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
    fn fail_parked_on_flush_error_drains_registry() {
        let path = temp_store_path("fail_parked_flush");
        let cfg = diskio::ExtentFormatConfig {
            device_class: diskio::DeviceClass::Nvme,
            shard_count: Some(1),
            alloc_unit_bytes: 8192,
            unit_count: 16,
            shard_meta_len: 1024 * 1024,
        };
        diskio::format_extent_store(&path, &cfg).expect("format");
        let (mgr, mut lanes) = diskio::open_lanes(&path, 1).expect("open");
        let fs = ExtentFs::new(lanes.pop().unwrap(), 1);
        fs.register_completion(77, 1, 9, PendingReply::PoolPut);
        fs.fail_parked_on_flush_error(&io::Error::other("io failure"));
        let mut out = Vec::new();
        fs.drain_completions_into(&mut out);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].0, 1);
        assert_eq!(out[0].1, 9);
        assert!(matches!(
            &out[0].2,
            HandlerOutcome::Reply(Reply::Err { code, .. }) if *code == CODE_FS_ERR
        ));
        drop(fs);
        mgr.shutdown();
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn submit_pool_append_would_block_leaves_no_phantom_chunk() {
        let path = temp_store_path("append_would_block_atomic");
        let cfg = diskio::ExtentFormatConfig {
            device_class: diskio::DeviceClass::Nvme,
            shard_count: Some(1),
            alloc_unit_bytes: 64 * 1024,
            unit_count: 16,
            shard_meta_len: 1024 * 1024,
        };
        diskio::format_extent_store(&path, &cfg).expect("format");
        let (mgr, mut lanes) = diskio::open_lanes(&path, 1).expect("open");
        let mut store = lanes.pop().unwrap();
        store.set_flush_policy(diskio::FlushPolicy::Fsync);
        let fs = ExtentFs::new(store, 1);
        let ring = Arc::new(laneio::Ring::new(4, 4).expect("ring"));
        // Cap device SQ budget to 0 so every device write fails with WouldBlock.
        let source = Arc::new(laneio::RingSource::with_cap(
            Arc::clone(&ring),
            laneio::DOMAIN_DEVICE,
            0,
        ));
        fs.state_mut().store.attach_lane(source).expect("attach");
        fs.attached.store(true, Ordering::Release);
        fs.state_mut().store.drain_standby();

        let id = 2u128.to_le_bytes();
        let body = vec![0x11u8; 4096];
        let res = fs
            .submit_pool_append(0, id, 0, &body)
            .expect("submit_pool_append");
        assert!(
            matches!(res, Submit::Refused(shinkansen::rpc::dispatch::CODE_OVERLOADED)),
            "expected CODE_OVERLOADED on WouldBlock append"
        );
        assert!(
            fs.pool_chunk_len(0, &id).is_none(),
            "refused append must not leave a phantom 0-byte chunk"
        );
        assert!(
            !fs.list().expect("list").contains(&id),
            "phantom chunk must not appear in list"
        );
        assert!(
            !fs.state_mut().store.has_inflight_io(),
            "refused append must not leak a pending create token"
        );

        fs.detach_lane().expect("detach");
        drop(fs);
        mgr.shutdown();
        let _ = std::fs::remove_file(path);
    }
}
