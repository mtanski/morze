//! snode library: the chunk backend and the server wiring, shared by
//! the binary and the in-process tests.
//!
//! Three backends:
//!
//! - `TestFs`: disk-backed (`<dir>/<hex>` per chunk), the integration
//!   path. One file per 16-byte id, named by the lowercase hex of the id.
//! - `MemFs`: in-memory, the unit-test path. A `diskio::FxHashMap<[u8; 16], Bytes>`
//!   behind the same trait.
//! - `ExtentFs` (`extent_fs` module): the sharded fixed-unit MZEX
//!   extent store (`diskio::LaneExtentStore`).
//!
//! Ops:
//!
//! - `put_chunk` 0x10: body `[id: 16 bytes][payload]`, stored.
//!   Reply body is `b"ok"`.
//! - `get_chunk` 0x11: body `[id: 16 bytes]`. Reply body is the
//!   payload itself; a miss is an Err reply (`CODE_NOT_FOUND`).
//! - `list_chunks` 0x12: optional `[cursor: u32 LE]` body (empty
//!   = 0). Each page body is `[count: u32 LE][id: 16 bytes]...`
//!   in directory (or insertion) order, at most 1024 ids per
//!   page; a single Reply when the whole list fits from cursor
//!   0, else streamed pages. Walk cursors until a short page.

use std::cell::UnsafeCell;
use std::fs;
use std::io;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use diskio::device::IoCounters;
use morze_metrics::{GaugeAgg, GaugeDef, MetricDef};
use shinkansen::bearer::Bearer;
use shinkansen::client::Session;
use shinkansen::reactor::trace;
use shinkansen::reactor::trace::{Ev, TraceRing};

/// Shared counter definitions for `snode` lane metrics.
///
/// Kept in `snode` lib so `snode` binary and `LaneTask` share exact indices.
pub const SNODE_COUNTER_DEFS: &[MetricDef] = &[
    MetricDef::new("ops_total", "Total operations handled by snode lanes."),
    MetricDef::new("puts_total", "Total put operations completed."),
    MetricDef::new("gets_total", "Total get operations completed."),
    MetricDef::new("bytes_in_total", "Total payload bytes written."),
    MetricDef::new("bytes_out_total", "Total payload bytes read."),
    MetricDef::new("errors_total", "Total session or flush errors."),
    MetricDef::new("stalls_total", "Total lane stall episodes."),
];
pub const SNODE_CTR_OPS: usize = 0;
pub const SNODE_CTR_PUTS: usize = 1;
pub const SNODE_CTR_GETS: usize = 2;
pub const SNODE_CTR_BYTES_IN: usize = 3;
pub const SNODE_CTR_BYTES_OUT: usize = 4;
pub const SNODE_CTR_ERRORS: usize = 5;
pub const SNODE_CTR_STALLS: usize = 6;

/// Shared gauge definitions for `snode` lane and process metrics.
pub const SNODE_GAUGE_DEFS: &[GaugeDef] = &[
    GaugeDef::new("ready", "Whether the snode server is ready (1 or 0).", GaugeAgg::Max),
    GaugeDef::new("uptime_s", "Server uptime in seconds.", GaugeAgg::Max),
    GaugeDef::new("lanes", "Number of active lane threads.", GaugeAgg::Max),
    GaugeDef::new(
        "in_flight",
        "Current in-flight RPCs and backend tickets.",
        GaugeAgg::Sum,
    ),
    GaugeDef::new(
        "storage_pressure_pct",
        "Current lane storage write pressure percent (0-100).",
        GaugeAgg::Max,
    ),
];
pub const SNODE_GAUGE_READY: usize = 0;
pub const SNODE_GAUGE_UPTIME_S: usize = 1;
pub const SNODE_GAUGE_LANES: usize = 2;
pub const SNODE_GAUGE_IN_FLIGHT: usize = 3;
pub const SNODE_GAUGE_STORAGE_PRESSURE_PCT: usize = 4;

/// Hard byte cap for a `/debug/trace` response body (1 MiB).
pub const MAX_TRACE_DUMP_BYTES: usize = 1024 * 1024;

/// Format up to `limit` newest trace records across `rings` fairly into a
/// single pre-allocated `String`, bounded by `MAX_TRACE_DUMP_BYTES`.
pub fn format_trace_rings(rings: &[Arc<TraceRing>], limit: usize) -> String {
    use std::fmt::Write;
    let mut out = String::new();
    if rings.is_empty() || limit == 0 {
        return out;
    }
    let num_lanes = rings.len();
    let base = limit / num_lanes;
    let rem = limit % num_lanes;
    let total_avail: usize = rings.iter().map(|r| r.len()).sum();
    let mut entries: Vec<(usize, u64, shinkansen::reactor::trace::Rec)> =
        Vec::with_capacity(limit.min(total_avail));
    for (idx, ring) in rings.iter().enumerate() {
        let lane_budget = base + usize::from(idx < rem);
        if lane_budget == 0 {
            continue;
        }
        let len = ring.len();
        let skip = len.saturating_sub(lane_budget);
        for (seq, rec) in ring.iter().skip(skip) {
            entries.push((idx, seq, rec));
        }
    }
    if entries.is_empty() {
        return out;
    }
    out.reserve((entries.len().saturating_mul(64)).min(MAX_TRACE_DUMP_BYTES));
    let mut line_buf = String::with_capacity(128);
    for (idx, seq, rec) in entries {
        line_buf.clear();
        let _ = writeln!(line_buf, "trace: {}", rings[idx].format(seq, rec));
        if out.len().saturating_add(line_buf.len()) > MAX_TRACE_DUMP_BYTES {
            break;
        }
        out.push_str(&line_buf);
    }
    out
}

pub mod cluster_caps;
pub mod extent_fs;
mod pool_table;
#[cfg(feature = "rdma")]
pub mod rdma_lane;

/// Unified wire error code for malformed client requests.
pub const CODE_BAD_REQUEST: u16 = 0x0004;

pub use pool_table::{
    CODE_OFFSET_MISMATCH, CODE_RESOURCE_EXHAUSTED, CODE_SEALED, OP_POOL_APPEND, OP_POOL_DELETE,
    OP_POOL_GET, OP_POOL_GET_RANGE, OP_POOL_LIST, OP_POOL_PUT, OP_POOL_SEAL, RAM_POOL_CAP_BYTES,
    RAM_POOL_MAX_ENTRIES,
};
use pool_table::{
    PoolAppend, PoolChunkTable, PoolDelete, PoolGet, PoolGetRange, PoolList, PoolPut, PoolSeal,
};

// -- Operation trace vocabulary (event class `Ev::Op`) ----------------
//
// Operation diagnostics live in the lane event ring
// (`shinkansen::reactor::trace::TraceRing`), never on stderr: a
// record is plain integer stores past one branch, and the dump is
// on demand (SIGUSR1 / graceful shutdown / lane panic in the
// binary).
//
// For a put/get record the trace request id (`rid`) is the chunk
// id's FIRST 8 BYTES READ AS A LITTLE-ENDIAN U64 (`rid_of` below) --
// that is what the scope filter zooms on (SNODE_TRACE_RID names
// those bytes as hex). `a` carries the op code from the vocabulary
// here; `b` carries the payload byte count (0 when N/A), or the
// wire status code of the error reply on a failed op (0x0002
// put/get failed, 0x0003 list failed). The list handler names no
// chunk, so its `rid` is the RPC request id of the call. The codes
// here and the dump formatter's name table (`reactor`'s `op_name`)
// are pinned together by a test below.

/// put: parsed and accepted by the backend (staged or executed).
pub const OP_PUT_ADMIT: u64 = 1;
/// put completed ok (`b` = payload bytes).
pub const OP_PUT_DONE: u64 = 2;
/// put failed (`b` = reply status code).
pub const OP_PUT_ERR: u64 = 3;
/// get: parsed and accepted by the backend.
pub const OP_GET_ADMIT: u64 = 4;
/// get hit (`b` = payload bytes).
pub const OP_GET_FOUND: u64 = 5;
/// get miss (`b` = 0).
pub const OP_GET_MISSING: u64 = 6;
/// get failed (`b` = reply status code).
pub const OP_GET_ERR: u64 = 7;
/// list_chunks call (`b` = id count, or the reply status code when
/// the call failed). One record per call.
pub const OP_LIST: u64 = 8;

/// The trace request id for a chunk id: its first 8 bytes as a
/// little-endian u64. Put/get records use this as `rid`, so a scope
/// filter set to those bytes records exactly one chunk's ops
/// across every request that touches it.
pub fn rid_of(id: &[u8; 16]) -> u64 {
    u64::from_le_bytes(id[..8].try_into().unwrap())
}

/// The chunk backend: what the server stores. Implementations are
/// interchangeable behind this trait; the test harness picks one
/// per kind of test.
/// Backend storage for one lane. Implementations are accessed
/// from the single owning lane thread only (handlers, completion
/// drain, and flush all run there); `Sync` is required by the
/// `Arc` ownership shape, with the single-thread discipline
/// upheld by construction (one backend instance per lane).
pub trait FsBackend: Send + Sync + 'static {
    fn put(&self, id: &[u8; 16], body: &[u8]) -> io::Result<()>;
    fn get(&self, id: &[u8; 16]) -> io::Result<Option<Vec<u8>>>;
    fn list(&self) -> io::Result<Vec<[u8; 16]>>;
    /// Whether this backend supports durable pool-scoped chunk RPCs (`0x15..=0x1A`).
    fn supports_durable_pools(&self) -> bool {
        false
    }
    fn pool_put(&self, _pool_id: u32, _id: &[u8; 16], _body: &[u8]) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "durable pools unsupported",
        ))
    }
    fn pool_get(&self, _pool_id: u32, _id: &[u8; 16]) -> io::Result<Option<Vec<u8>>> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "durable pools unsupported",
        ))
    }
    fn pool_get_range(
        &self,
        _pool_id: u32,
        _id: &[u8; 16],
        _offset: u64,
        _len: usize,
    ) -> io::Result<Option<Vec<u8>>> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "durable pools unsupported",
        ))
    }
    fn pool_delete(&self, _pool_id: u32, _id: &[u8; 16]) -> io::Result<bool> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "durable pools unsupported",
        ))
    }
    fn pool_list(&self, _pool_id: u32, _cursor: u128, _limit: usize) -> io::Result<Vec<u128>> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "durable pools unsupported",
        ))
    }
    fn pool_append(
        &self,
        _pool_id: u32,
        _id: &[u8; 16],
        _offset: u64,
        _body: &[u8],
    ) -> io::Result<u64> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "durable pools unsupported",
        ))
    }
    fn pool_seal(&self, _pool_id: u32, _id: &[u8; 16]) -> io::Result<u64> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "durable pools unsupported",
        ))
    }
    /// Make buffered writes durable (the group-commit flush point,
    /// called once per lane round). Default no-op: stores whose
    /// writes are already durable on return inherit it.
    fn flush(&self) -> io::Result<()> {
        Ok(())
    }

    /// Strongest durability barrier the backend offers (the
    /// shutdown point): when this returns `Ok`, every put that
    /// answered `ok` must survive the process going away. Default:
    /// `flush()` -- stores whose flush is already the strongest
    /// sync inherit it; MemFs keeps the no-op it inherits.
    fn sync_all(&self) -> io::Result<()> {
        self.flush()
    }
    /// One-line backend counters for the SNODE_PROFILE lane print
    /// (empty = nothing to add). Stores with counters override.
    fn stats_line(&self) -> String {
        String::new()
    }

    /// The lane ring's io_uring-enter counters as a JSON object
    /// (see `laneio::enters`), read WHILE STILL ATTACHED (main
    /// captures it before detach; detach drops the source). Empty
    /// when there is no attached lane ring (MemFs, TestFs, or a
    /// detached store): the stats line omits the field then.
    fn io_enters_json(&self) -> String {
        String::new()
    }

    /// Lane-local storage write pressure (`0..=100`) used once per
    /// reactor round to drive lock-free `shinkansen` credit/limit
    /// backpressure. Default: `0` (no throttling).
    fn storage_pressure_pct(&self) -> u8 {
        0
    }

    /// Device-level I/O counters (see `diskio::device::IoCounters`):
    /// bytes/ops as submitted to the raw device since its open --
    /// segment padding, commit blocks, metadata writes, and read
    /// alignment rounding included. Default zeros: backends without
    /// a raw device (MemFs, TestFs) inherit it; DiskFs reads the
    /// store's device counters.
    fn io_counters(&self) -> IoCounters {
        IoCounters::default()
    }

    /// Payload counters for the shutdown stats line, as
    /// (puts, put_bytes, gets, get_bytes): whatever the backend
    /// already tracks (DiskFs: its existing `DiskMetrics`), not a
    /// new metric. Default zeros -- backends without counters
    /// report zeros and the stats line keeps its full shape.
    fn payload_counters(&self) -> (u64, u64, u64, u64) {
        (0, 0, 0, 0)
    }

    // -- Deferred (pipelined) execution ---------------------------------
    //
    // A pipelined backend stages ops and completes them later:
    // handlers submit, register a reply builder, and return
    // `HandlerOutcome::Pending`; the lane loop drains finished
    // tickets into `Session::complete_by_key` each round.
    // Synchronous backends answer `Submit::Done` inline (the
    // defaults below) and every pipelined hook stays inert.

    /// Whether this backend stages ops for deferred completion
    /// (handlers defer; the lane drains `drain_completions`).
    fn pipelined(&self) -> bool {
        false
    }

    /// Stage a put. `Submit::Ticket` = accepted, completes via
    /// `drain_completions`; `Submit::Done` = already executed.
    /// Err = not staged/executed (immediate reply error). The body
    /// is borrowed: backends copy it into their staging exactly
    /// once (the handler's assembled payload stays the only other
    /// copy on the wire path).
    fn submit_put(&self, id: [u8; 16], body: &[u8]) -> io::Result<Submit<()>> {
        Ok(Submit::Done(self.put(&id, body)))
    }

    /// Stage a put from gather segments (streamed reassembly):
    /// backends copy segment bytes into staging exactly once (no
    /// join copy first). Default: join then `submit_put`.
    fn submit_put_segments(
        &self,
        id: [u8; 16],
        segments: &[bytes::Bytes],
    ) -> io::Result<Submit<()>> {
        let mut body = Vec::with_capacity(segments.iter().map(|s| s.len()).sum());
        for s in segments {
            body.extend_from_slice(s);
        }
        self.submit_put(id, &body)
    }

    /// Stage a get (see `submit_put`).
    fn submit_get(&self, id: [u8; 16]) -> io::Result<Submit<Option<bytes::Bytes>>> {
        Ok(Submit::Done(self.get(&id).map(|o| o.map(bytes::Bytes::from))))
    }

    /// Stage a range read `[offset .. offset + len)` of chunk `id`.
    fn submit_get_range(
        &self,
        id: [u8; 16],
        offset: u64,
        len: usize,
    ) -> io::Result<Submit<Option<bytes::Bytes>>> {
        Ok(Submit::Done(Ok(self.get(&id)?.map(|buf| {
            let start = (offset as usize).min(buf.len());
            let end = start.saturating_add(len).min(buf.len());
            bytes::Bytes::copy_from_slice(&buf[start..end])
        }))))
    }

    /// Stage a pool-scoped put.
    fn submit_pool_put(
        &self,
        pool_id: u32,
        id: [u8; 16],
        body: &[u8],
    ) -> io::Result<Submit<()>> {
        Ok(Submit::Done(self.pool_put(pool_id, &id, body)))
    }

    /// Stage a pool-scoped put from gather segments (streamed reassembly):
    /// backends copy segment bytes into staging exactly once (no join copy
    /// first). Default: join then `submit_pool_put`.
    fn submit_pool_put_segments(
        &self,
        pool_id: u32,
        id: [u8; 16],
        segments: &[bytes::Bytes],
    ) -> io::Result<Submit<()>> {
        let mut body = Vec::with_capacity(segments.iter().map(|s| s.len()).sum());
        for s in segments {
            body.extend_from_slice(s);
        }
        self.submit_pool_put(pool_id, id, &body)
    }

    /// Stage a pool-scoped range read `[offset .. offset + len)`.
    fn submit_pool_get_range(
        &self,
        pool_id: u32,
        id: [u8; 16],
        offset: u64,
        len: usize,
    ) -> io::Result<Submit<Option<bytes::Bytes>>> {
        Ok(Submit::Done(
            self.pool_get_range(pool_id, &id, offset, len)
                .map(|o| o.map(bytes::Bytes::from)),
        ))
    }

    /// Stage a pool-scoped append.
    fn submit_pool_append(
        &self,
        pool_id: u32,
        id: [u8; 16],
        offset: u64,
        body: &[u8],
    ) -> io::Result<Submit<u64>> {
        Ok(Submit::Done(self.pool_append(pool_id, &id, offset, body)))
    }

    /// Stage a pool-scoped seal.
    fn submit_pool_seal(&self, pool_id: u32, id: [u8; 16]) -> io::Result<Submit<u64>> {
        Ok(Submit::Done(self.pool_seal(pool_id, &id)))
    }

    fn submit_pool_delete(&self, pool_id: u32, id: [u8; 16]) -> io::Result<Submit<bool>> {
        Ok(Submit::Done(self.pool_delete(pool_id, &id)))
    }

    /// Register the reply builder for a pipelined ticket: when
    /// the ticket finishes, `reply` maps its outcome to the RPC
    /// handler outcome (Reply, or Stream for large bodies --
    /// exactly the synchronous handlers' contract) and the lane
    /// completes (peer-key, request id). No-op unless pipelined.
    fn register_completion(
        &self,
        _ticket: u64,
        _peer_key: u64,
        _request_id: u64,
        _reply: PendingReply,
    ) {
    }

    /// Finished pipelined tickets as (peer-key, request id,
    /// outcome) triples for `Session::complete_by_key`. Default
    /// empty.
    fn drain_completions(
        &self,
    ) -> Vec<(u64, u64, shinkansen::rpc::dispatch::HandlerOutcome)> {
        Vec::new()
    }

    /// Append drained completions into the caller's reused buffer
    /// (the lane task's per-round scratch: no allocation per
    /// round on the hot drain path). Default: collect via
    /// `drain_completions`.
    fn drain_completions_into(
        &self,
        out: &mut Vec<(u64, u64, shinkansen::rpc::dispatch::HandlerOutcome)>,
    ) {
        out.extend(self.drain_completions());
    }

    /// Whether a completion is ready without draining: the lane's
    /// post-flush check (a read that landed during the flush point
    /// is completed in the same round, not the next). Default
    /// false: synchronous backends and stores with nothing
    /// finished.
    fn has_completions(&self) -> bool {
        false
    }

    /// Live ticket count -- queued + writing + reading: ops the
    /// backend has taken and not yet completed. The lane stall
    /// watchdog's "tickets in flight" bit (see `STALL_ROUNDS`):
    /// with tickets outstanding, rounds that complete none of them
    /// are stalling, not idle. Default 0: backends without a
    /// pipeline have no tickets.
    fn tickets_in_flight(&self) -> u64 {
        0
    }

    // -- One-ring attachment (laneio) -----------------------------------
    //
    // A lane whose bearer runs on a shared ring (see
    // `Bearer::shared_ring`) attaches its backend's device to that
    // ONE ring at lane start: device submissions leave through it,
    // its completions park in the device's domain inbox and wake
    // the lane's idle wait (that is the fix -- two rings meant the
    // lane slept while its writes completed unseen). All five hooks
    // default to inert no-ops: backends without a device (MemFs,
    // TestFs) and bearers without a shared ring keep today's
    // behavior byte-identically. Every method takes `&self`: the
    // backend lives behind an `Arc` shared with the session, so
    // `&mut` is unreachable -- attachment state rides interior
    // mutability under the same lane-thread discipline as the
    // rest of the backend.

    /// Attach the backend's device (if any) to the lane's ONE ring.
    /// Called once on the lane thread, before the reactor runs;
    /// the backend must be quiesced (freshly opened/recovered).
    /// An `Err` is a startup failure (main reports it, exit 1).
    fn attach_lane(&self, _ring: Arc<laneio::Ring>) -> io::Result<()> {
        Ok(())
    }

    /// Give the device its own ring back (post-lane shutdown, the
    /// main thread, after the lane joined and quiesced): the
    /// blocking flush/sync of the shutdown sequence run standalone
    /// again. An `Err` on a never-attached backend is harmless.
    fn detach_lane(&self) -> io::Result<()> {
        Ok(())
    }

    /// Whether the backend currently drives its device through the
    /// lane's ring (the stats line's `"ring":"lane"` vs
    /// `"owned"` -- observable mode).
    fn lane_attached(&self) -> bool {
        false
    }

    /// Store calls that came back with THE attached-mode error
    /// (see `diskio::device::is_attached_error`). Must stay 0 in
    /// every attached-mode run: a nonzero count means a blocking
    /// store path ran (or was refused) while the lane drives the
    /// ring -- a bug, not a handled condition.
    fn attached_refusals(&self) -> u64 {
        0
    }

    /// Lane-shutdown quiescence check (the lane's quiesce loop
    /// drives this to `Ok`): `Ok` when nothing is queued, in
    /// flight, or syncing on the device; `Err` names what is
    /// pending. Default `Ok`: backends with no pipeline have
    /// nothing to quiesce.
    fn quiesce(&self) -> io::Result<()> {
        Ok(())
    }
}

/// Outcome of a synchronous `submit_*` (already executed) or a
/// ticket to await (pipelined backends).
pub enum Submit<T> {
    Ticket(u64),
    Done(io::Result<T>),
    /// Refused before staging -- no ticket, no store touch: the
    /// u16 is the WIRE STATUS the error reply carries. Produced in
    /// attached (lane-ring) mode when the adapter's pending-put cap
    /// is hit and the store's blocking admission is unavailable:
    /// `CODE_OVERLOADED` (0x0FF2), the refusal the bench counts as
    /// `refusals` and retries. Memory stays bounded by the cap.
    Refused(u16),
}

/// A finished pipelined ticket's result, handed to the reply
/// builder registered for it (see `FsBackend::register_completion`).
pub enum TicketOutcome {
    Put(io::Result<()>),
    Get(io::Result<Option<bytes::Bytes>>),
    WriteLen(io::Result<u64>),
}

/// Inline completion reply builder replacing per-op `Box<dyn FnOnce>`
/// allocations on the `ExtentFs` hot path.
pub enum PendingReply {
    Put {
        id: [u8; 16],
        payload_len: usize,
        trace: Option<Arc<TraceRing>>,
    },
    Get {
        id: [u8; 16],
        trace: Option<Arc<TraceRing>>,
    },
    PoolPut,
    PoolAppend,
    PoolSeal,
    PoolDelete,
    #[cfg(feature = "rdma")]
    RdmaCommit {
        put_len: u64,
    },
    #[cfg(feature = "rdma")]
    RdmaGet {
        lane: Arc<dyn rdma_lane::RdmaGetSink>,
        op: u8,
        peer_key: u64,
        request_id: u64,
        desc: morze_rdma::wire::RdmaDesc,
    },
}

impl PendingReply {
    pub fn into_outcome(
        self,
        outcome: TicketOutcome,
    ) -> shinkansen::rpc::dispatch::HandlerOutcome {
        use shinkansen::rpc::dispatch::{HandlerOutcome, Reply};
        match self {
            Self::Put {
                id,
                payload_len,
                trace,
            } => match outcome {
                TicketOutcome::Put(Ok(())) | TicketOutcome::WriteLen(Ok(_)) => {
                    if let Some(t) = &trace {
                        trace!(t, Ev::Op, rid_of(&id), OP_PUT_DONE, payload_len as u64);
                    }
                    HandlerOutcome::Reply(Reply::ok_bytes(bytes::Bytes::from_static(b"ok")))
                }
                TicketOutcome::Put(Err(e)) | TicketOutcome::WriteLen(Err(e)) => {
                    if let Some(t) = &trace {
                        trace!(t, Ev::Op, rid_of(&id), OP_PUT_ERR, 0x0002);
                    }
                    HandlerOutcome::Reply(Reply::err_owned(0x0002, format!("put failed: {e}")))
                }
                _ => HandlerOutcome::Reply(Reply::err_owned(
                    0x0002,
                    "put failed: outcome kind mismatch".to_string(),
                )),
            },
            Self::Get { id, trace } => get_outcome(&trace, &id, outcome),
            Self::PoolPut => match outcome {
                TicketOutcome::Put(Ok(())) | TicketOutcome::WriteLen(Ok(_)) => {
                    HandlerOutcome::Reply(Reply::ok_bytes(bytes::Bytes::from_static(b"ok")))
                }
                TicketOutcome::Put(Err(e)) | TicketOutcome::WriteLen(Err(e)) => {
                    HandlerOutcome::Reply(Reply::err_owned(
                        0x0002,
                        format!("pool_put failed: {e}"),
                    ))
                }
                _ => HandlerOutcome::Reply(Reply::err_owned(
                    0x0002,
                    "pool_put failed: outcome kind mismatch".to_string(),
                )),
            },
            Self::PoolAppend => match outcome {
                TicketOutcome::WriteLen(Ok(new_len)) => {
                    HandlerOutcome::Reply(Reply::ok(new_len.to_le_bytes().to_vec()))
                }
                TicketOutcome::WriteLen(Err(e)) => {
                    HandlerOutcome::Reply(pool_table::pool_append_err_reply(e))
                }
                _ => HandlerOutcome::Reply(Reply::err_owned(
                    0x0002,
                    "pool_append failed: outcome kind mismatch".to_string(),
                )),
            },
            Self::PoolSeal => match outcome {
                TicketOutcome::WriteLen(Ok(final_len)) => {
                    HandlerOutcome::Reply(Reply::ok(final_len.to_le_bytes().to_vec()))
                }
                TicketOutcome::WriteLen(Err(e)) if e.kind() == io::ErrorKind::NotFound => {
                    HandlerOutcome::Reply(Reply::err(
                        shinkansen::rpc::dispatch::CODE_NOT_FOUND,
                        "not found",
                    ))
                }
                TicketOutcome::WriteLen(Err(e)) => HandlerOutcome::Reply(Reply::err_owned(
                    0x0002,
                    format!("pool_seal failed: {e}"),
                )),
                _ => HandlerOutcome::Reply(Reply::err_owned(
                    0x0002,
                    "pool_seal failed: outcome kind mismatch".to_string(),
                )),
            },
            Self::PoolDelete => match outcome {
                TicketOutcome::WriteLen(Ok(_)) => {
                    HandlerOutcome::Reply(Reply::ok_bytes(bytes::Bytes::from_static(b"ok")))
                }
                TicketOutcome::WriteLen(Err(e)) if e.kind() == io::ErrorKind::NotFound => {
                    HandlerOutcome::Reply(Reply::err(
                        shinkansen::rpc::dispatch::CODE_NOT_FOUND,
                        "not found",
                    ))
                }
                TicketOutcome::WriteLen(Err(e)) => HandlerOutcome::Reply(Reply::err_owned(
                    0x0002,
                    format!("pool_delete failed: {e}"),
                )),
                _ => HandlerOutcome::Reply(Reply::err_owned(
                    0x0002,
                    "pool_delete failed: outcome kind mismatch".to_string(),
                )),
            },
            #[cfg(feature = "rdma")]
            Self::RdmaCommit { put_len } => match outcome {
                TicketOutcome::Put(Ok(())) => {
                    HandlerOutcome::Reply(Reply::ok(put_len.to_le_bytes().to_vec()))
                }
                TicketOutcome::WriteLen(Ok(new_len)) => {
                    HandlerOutcome::Reply(Reply::ok(new_len.to_le_bytes().to_vec()))
                }
                TicketOutcome::Put(Err(e)) | TicketOutcome::WriteLen(Err(e)) => {
                    HandlerOutcome::Reply(Reply::err_owned(
                        0x0002,
                        format!("rdma commit failed: {e}"),
                    ))
                }
                _ => HandlerOutcome::Reply(Reply::err_owned(
                    0x0002,
                    "rdma commit failed: outcome kind mismatch".to_string(),
                )),
            },
            #[cfg(feature = "rdma")]
            Self::RdmaGet {
                lane,
                op,
                peer_key,
                request_id,
                desc,
            } => lane.complete_get_rdma(op, peer_key, request_id, desc, outcome),
        }
    }
}

/// Runtime configuration for one snode process (main.rs parses
/// flags into this): networking (bind address, peer, QD ceiling)
/// and the chunk backend (mem, directory, or device).
pub struct NodeConfig {
    pub bind_ip: String,
    pub port: u16,
    pub peer: Option<SocketAddr>,
    pub qd: usize,
    pub segment_size: u64,
    /// Read-path payload CRC gate on the segment backend
    /// (REVIEW.md R13): `--no-verify-read-crc` turns it off; on by
    /// default. Ignored for the mem/dir backends (no records).
    pub verify_on_read: bool,
    /// Deferred disk tickets on the segment backend (lanes never
    /// block on device IO). Ignored for the directory backend.
    pub pipelined: bool,
    /// Record operation diagnostics in the lane event ring
    /// (`--trace`): one ring per lane, dumped on demand. Off by
    /// default (one branch per site, nothing else on any path).
    pub trace: bool,
    pub backend: BackendConfig,
}

/// Where chunk bytes live.
pub enum BackendConfig {
    /// The process-local in-memory store (`MemFs`): nothing is
    /// persisted, nothing to sync at shutdown.
    Mem,
    /// File-per-chunk directory behind `TestFs`.
    Dir(PathBuf),
    /// Segment store on a file or block device (diskio).
    Device(diskio::DeviceConfig),
}

/// A disk-backed test filesystem: one file per 16-byte id, named by the
/// lowercase hex of the id (32 chars). Nothing is hashed, nothing is
/// indexed: `list` reads the directory and returns the parsed ids in
/// directory-read order.
#[derive(Default)]
struct PayloadCounters {
    puts: u64,
    put_bytes: u64,
    gets: u64,
    get_bytes: u64,
}

pub struct TestFs {
    dir: PathBuf,
    counters: LaneCell<PayloadCounters>,
}

impl TestFs {
    pub fn new(dir: PathBuf) -> io::Result<Self> {
        fs::create_dir_all(&dir)?;
        Ok(Self {
            dir,
            counters: LaneCell::new(PayloadCounters::default()),
        })
    }

    pub fn dir(&self) -> &PathBuf {
        &self.dir
    }
}

impl FsBackend for TestFs {
    fn put(&self, id: &[u8; 16], body: &[u8]) -> io::Result<()> {
        fs::write(self.dir.join(hex_of(id)), body)?;
        // SAFETY: `TestFs` is owned by a single lane thread.
        let c = unsafe { self.counters.get() };
        c.puts = c.puts.wrapping_add(1);
        c.put_bytes = c.put_bytes.wrapping_add(body.len() as u64);
        Ok(())
    }

    fn get(&self, id: &[u8; 16]) -> io::Result<Option<Vec<u8>>> {
        let res = match fs::read(self.dir.join(hex_of(id))) {
            Ok(data) => Some(data),
            Err(e) if e.kind() == io::ErrorKind::NotFound => None,
            Err(e) => return Err(e),
        };
        // SAFETY: `TestFs` is owned by a single lane thread.
        let c = unsafe { self.counters.get() };
        c.gets = c.gets.wrapping_add(1);
        if let Some(ref v) = res {
            c.get_bytes = c.get_bytes.wrapping_add(v.len() as u64);
        }
        Ok(res)
    }

    fn payload_counters(&self) -> (u64, u64, u64, u64) {
        // SAFETY: `TestFs` is owned by a single lane thread.
        let c = unsafe { self.counters.get() };
        (c.puts, c.put_bytes, c.gets, c.get_bytes)
    }

    fn list(&self) -> io::Result<Vec<[u8; 16]>> {
        let mut ids = Vec::new();
        for entry in fs::read_dir(&self.dir)? {
            let entry = entry?;
            if !entry.file_type()?.is_file() {
                continue;
            }
            let name = entry.file_name().to_string_lossy().into_owned();
            if let Some(id) = parse_hex_name(&name) {
                ids.push(id);
            }
        }
        Ok(ids)
    }

    /// Shutdown barrier for the directory backend: fsync every
    /// chunk file, then the directory itself (the file's entry is
    /// directory metadata). Puts write through `fs::write`, which
    /// only reaches the page cache -- without this a killed
    /// process can leave returned `ok` bytes unrecoverable.
    fn sync_all(&self) -> io::Result<()> {
        for entry in fs::read_dir(&self.dir)? {
            let entry = entry?;
            if entry.file_type()?.is_file() {
                fs::File::open(entry.path())?.sync_all()?;
            }
        }
        fs::File::open(&self.dir)?.sync_all()
    }
}

/// Interior mutability for a value owned by exactly one thread: the
/// thread-per-core discipline the bearers already follow. A `LaneCell`
/// is created per lane, moves into that lane's thread with the session,
/// and only that thread's session poll ever reaches it -- so the lock a
/// `Mutex` would pay per operation buys nothing. Public so the fiber
/// ops (`fiber_ops`) can take a lane's store as an argument.
///
/// SAFETY: the `Sync` impl asserts the single-owner contract. A
/// `LaneCell` must never be touched from a second thread: handing one
/// to another lane's session is a data race by construction, the same
/// contract the bearers' `unsafe impl Send` carries.
pub(crate) struct LaneCell<T>(UnsafeCell<T>);

unsafe impl<T: Send> Sync for LaneCell<T> {}

impl<T> LaneCell<T> {
    pub(crate) fn new(value: T) -> Self {
        Self(UnsafeCell::new(value))
    }

    /// Exclusive access to the value.
    ///
    /// # Safety
    /// Caller must uphold the single-owner contract: no other thread or
    /// aliasing reference may access this `LaneCell` concurrently.
    #[allow(clippy::mut_from_ref)]
    pub(crate) unsafe fn get(&self) -> &mut T {
        unsafe { &mut *self.0.get() }
    }
}

/// An in-memory backend for unit tests: a `diskio::FxHashMap<[u8; 16], Bytes>`.
/// Same call shape as `TestFs`, no I/O, no filesystem, no locks: one
/// lane thread owns the map (see `LaneCell`).
struct MemFsInner {
    map: diskio::FxHashMap<[u8; 16], bytes::Bytes>,
    puts: u64,
    put_bytes: u64,
    gets: u64,
    get_bytes: u64,
}

pub struct MemFs {
    cells: LaneCell<MemFsInner>,
}

impl MemFs {
    pub fn new() -> Self {
        Self {
            cells: LaneCell::new(MemFsInner {
                map: diskio::FxHashMap::default(),
                puts: 0,
                put_bytes: 0,
                gets: 0,
                get_bytes: 0,
            }),
        }
    }
}

impl Default for MemFs {
    fn default() -> Self {
        Self::new()
    }
}

impl FsBackend for MemFs {
    fn put(&self, id: &[u8; 16], body: &[u8]) -> io::Result<()> {
        // SAFETY: `MemFs` is owned by a single lane thread.
        let inner = unsafe { self.cells.get() };
        inner.map.insert(*id, bytes::Bytes::copy_from_slice(body));
        inner.puts = inner.puts.wrapping_add(1);
        inner.put_bytes = inner.put_bytes.wrapping_add(body.len() as u64);
        Ok(())
    }

    fn get(&self, id: &[u8; 16]) -> io::Result<Option<Vec<u8>>> {
        // SAFETY: `MemFs` is owned by a single lane thread.
        let inner = unsafe { self.cells.get() };
        let res = inner.map.get(id).map(|b| b.to_vec());
        inner.gets = inner.gets.wrapping_add(1);
        if let Some(ref v) = res {
            inner.get_bytes = inner.get_bytes.wrapping_add(v.len() as u64);
        }
        Ok(res)
    }

    fn list(&self) -> io::Result<Vec<[u8; 16]>> {
        // SAFETY: `MemFs` is owned by a single lane thread.
        let mut ids: Vec<[u8; 16]> = unsafe { self.cells.get() }.map.keys().copied().collect();
        ids.sort_unstable_by_key(|id| u128::from_le_bytes(*id));
        Ok(ids)
    }

    fn payload_counters(&self) -> (u64, u64, u64, u64) {
        // SAFETY: `MemFs` is owned by a single lane thread.
        let inner = unsafe { self.cells.get() };
        (inner.puts, inner.put_bytes, inner.gets, inner.get_bytes)
    }
}

pub fn hex_of(id: &[u8; 16]) -> String {
    let mut s = String::with_capacity(32);
    for b in id {
        s.push_str(&format!("{:02x}", b));
    }
    s
}

fn parse_hex_name(name: &str) -> Option<[u8; 16]> {
    if name.len() != 32 {
        return None;
    }
    let mut id = [0u8; 16];
    for (i, pair) in name.as_bytes().chunks(2).enumerate() {
        let hi = hex_val(pair[0])?;
        let lo = hex_val(pair[1])?;
        id[i] = hi * 16 + lo;
    }
    Some(id)
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        _ => None,
    }
}

/// Map a get outcome to its handler outcome (payload body, or a
/// `CODE_NOT_FOUND` error) -- shared by the synchronous and
/// deferred get handlers so both paths speak identical wire
/// bytes. Replies larger than `UNIT_BYTES` (1 MiB) are split
/// into stream units; smaller replies (including 64 KiB) go as
/// a single `Reply` (auto-streamed as one unit). The payload
/// `Bytes` chunks by zero-copy slicing: no prefix copy.
pub(crate) fn get_outcome(
    trace: &Option<Arc<TraceRing>>,
    id: &[u8; 16],
    outcome: TicketOutcome,
) -> shinkansen::rpc::dispatch::HandlerOutcome {
    use shinkansen::rpc::dispatch::{HandlerOutcome, Reply};
    match outcome {
        TicketOutcome::Get(Ok(Some(payload))) => {
            if let Some(t) = trace {
                trace!(t, Ev::Op, rid_of(id), OP_GET_FOUND, payload.len() as u64);
            }
            // Chunk by zero-copy slicing of the payload Bytes:
            // every chunk shares the one allocation. Using
            // UNIT_BYTES keeps replies <= 1 MiB in a single unit.
            let fb = shinkansen::config::UNIT_BYTES;
            let mut rest = payload;
            if rest.len() <= fb {
                HandlerOutcome::Reply(Reply::ok_bytes(rest))
            } else {
                let mut chunks = Vec::new();
                while rest.len() > fb {
                    let tail = rest.split_off(fb);
                    chunks.push(Reply::ok_bytes(std::mem::take(&mut rest)));
                    rest = tail;
                }
                chunks.push(Reply::ok_bytes(rest));
                HandlerOutcome::Stream(chunks)
            }
        }
        TicketOutcome::Get(Ok(None)) => {
            if let Some(t) = trace {
                trace!(t, Ev::Op, rid_of(id), OP_GET_MISSING, 0);
            }
            HandlerOutcome::Reply(Reply::err_owned(
                shinkansen::rpc::dispatch::CODE_NOT_FOUND,
                "not found".to_string(),
            ))
        }
        TicketOutcome::Get(Err(e)) => {
            if let Some(t) = trace {
                trace!(t, Ev::Op, rid_of(id), OP_GET_ERR, 0x0002);
            }
            HandlerOutcome::Reply(Reply::err_owned(0x0002, format!("get failed: {e}")))
        }
        _ => HandlerOutcome::Reply(Reply::err_owned(
            0x0002,
            "get failed: outcome kind mismatch".to_string(),
        )),
    }
}

/// Deferred put handler (pipelined backends): submits the put as
/// a ticket and returns `Pending`; the lane completes the RPC
/// when the ticket lands (`Session::complete_by_key`).
struct DeferredPut<B: FsBackend + ?Sized> {
    fs: Arc<B>,
    trace: Option<Arc<TraceRing>>,
    fence: Arc<cluster_caps::LaneEpochFence>,
    seg_scratch: Vec<bytes::Bytes>,
}

impl<B: FsBackend + ?Sized> shinkansen::rpc::dispatch::RpcHandler for DeferredPut<B> {
    fn name(&self) -> &'static str {
        "put_chunk"
    }
    fn tag(&self) -> u8 {
        0x10
    }
    fn wants_segments(&self) -> bool {
        true
    }

    fn handle(
        &mut self,
        req: &shinkansen::rpc::dispatch::Request<'_>,
    ) -> shinkansen::rpc::dispatch::HandlerOutcome {
        use shinkansen::rpc::dispatch::{HandlerOutcome, Reply};
        if let Err(err) = self.fence.check_write(req.epoch) {
            return Reply::err_owned(cluster_caps::CODE_STALE_EPOCH, err.to_string()).into();
        }
        // Segmented delivery (multi-fragment reassembly): stage
        // from the segment Bytes directly -- the backend copies
        // segment bytes into staging exactly once, no join copy.
        // Contiguous path: borrowed slice, copied into staging
        // exactly once (no handler-side clone of the payload).
        let (id, payload_len, res) = if let Some(segs) = req.segments {
            if segs.is_empty() || segs[0].len() < 16 {
                return Reply::err(CODE_BAD_REQUEST, "payload shorter than 16 bytes").into();
            }
            let mut id = [0u8; 16];
            id.copy_from_slice(&segs[0][..16]);
            let payload_len = segs.iter().map(|s| s.len()).sum::<usize>() - 16;
            self.seg_scratch.clear();
            self.seg_scratch.push(segs[0].slice(16..));
            self.seg_scratch.extend_from_slice(&segs[1..]);
            let r = self.fs.submit_put_segments(id, &self.seg_scratch);
            self.seg_scratch.clear();
            (id, payload_len, r)
        } else {
            let body = req.payload;
            if body.len() < 16 {
                return Reply::err(CODE_BAD_REQUEST, "payload shorter than 16 bytes").into();
            }
            let mut id = [0u8; 16];
            id.copy_from_slice(&body[..16]);
            (id, body.len() - 16, self.fs.submit_put(id, &body[16..]))
        };
        match res {
            Ok(Submit::Ticket(ticket)) => {
                if let Some(t) = &self.trace {
                    trace!(t, Ev::Op, rid_of(&id), OP_PUT_ADMIT, payload_len as u64);
                }
                let (pk, rid) = (req.peer_key, req.request_id);
                let trace = self.trace.clone();
                self.fs.register_completion(
                    ticket,
                    pk,
                    rid,
                    PendingReply::Put {
                        id,
                        payload_len,
                        trace,
                    },
                );
                HandlerOutcome::Pending
            }
            Ok(Submit::Refused(code)) => {
                // Refused before staging, by the backend itself
                // (attached mode's pending-cap overload): no admit
                // record, one OP_PUT_ERR carrying THE WIRE STATUS
                // (CODE_OVERLOADED -- the bench counts it as a
                // `refusals` and retries; the reply body names the
                // condition).
                if let Some(t) = &self.trace {
                    trace!(t, Ev::Op, rid_of(&id), OP_PUT_ERR, code as u64);
                }
                Reply::err_owned(code, "put refused: overloaded".to_string()).into()
            }
            Ok(Submit::Done(Ok(()))) => {
                if let Some(t) = &self.trace {
                    trace!(t, Ev::Op, rid_of(&id), OP_PUT_ADMIT, payload_len as u64);
                    trace!(t, Ev::Op, rid_of(&id), OP_PUT_DONE, payload_len as u64);
                }
                Reply::ok_bytes(bytes::Bytes::from_static(b"ok")).into()
            }
            Ok(Submit::Done(Err(e))) => {
                if let Some(t) = &self.trace {
                    trace!(t, Ev::Op, rid_of(&id), OP_PUT_ADMIT, payload_len as u64);
                    trace!(t, Ev::Op, rid_of(&id), OP_PUT_ERR, 0x0002);
                }
                Reply::err_owned(0x0002, format!("put failed: {e}")).into()
            }
            Err(e) => {
                // Refused before staging (submit itself failed): no
                // admit, only the failure.
                if let Some(t) = &self.trace {
                    trace!(t, Ev::Op, rid_of(&id), OP_PUT_ERR, 0x0002);
                }
                Reply::err_owned(0x0002, format!("put failed: {e}")).into()
            }
        }
    }
}

/// Deferred get handler (pipelined backends); see `DeferredPut`.
/// `list_chunks` (0x12) with cursor pagination: the request
/// payload is an optional `[u32 LE]` start index into the sorted
/// id list (empty body = 0 = legacy whole-list start). Each page
/// carries at most 1024 ids as `[count u32][ids...]`; when the
/// whole list fits in one page from cursor 0 the reply is a
/// single `Reply` (legacy shape), otherwise the pages stream as
/// successive messages. The client walks cursors until a page
/// returns fewer than 1024 ids.
struct ListChunks<B: FsBackend + ?Sized> {
    fs: Arc<B>,
    trace: Option<Arc<TraceRing>>,
}

impl<B: FsBackend + ?Sized> shinkansen::rpc::dispatch::RpcHandler for ListChunks<B> {
    fn name(&self) -> &'static str {
        "list_chunks"
    }
    fn tag(&self) -> u8 {
        0x12
    }
    fn handle(
        &mut self,
        req: &shinkansen::rpc::dispatch::Request<'_>,
    ) -> shinkansen::rpc::dispatch::HandlerOutcome {
        use shinkansen::rpc::dispatch::{HandlerOutcome, Reply};
        const LIST_PAGE_IDS: usize = 1024;
        let cursor = if req.payload.len() >= 4 {
            u32::from_le_bytes(req.payload[..4].try_into().unwrap()) as usize
        } else {
            0
        };
        match self.fs.list() {
            Ok(ids) => {
                if let Some(t) = &self.trace {
                    // One record per call; rid is the RPC request id
                    // (a list names no chunk), b the id count.
                    trace!(t, Ev::Op, req.request_id, OP_LIST, ids.len() as u64);
                }
                let page = |slice: &[[u8; 16]]| -> Vec<u8> {
                    let mut out = Vec::with_capacity(4 + slice.len() * 16);
                    out.extend_from_slice(&(slice.len() as u32).to_le_bytes());
                    for id in slice {
                        out.extend_from_slice(id);
                    }
                    out
                };
                if cursor == 0 && ids.len() <= LIST_PAGE_IDS {
                    HandlerOutcome::Reply(Reply::ok(page(&ids)))
                } else {
                    let mut messages = Vec::new();
                    let mut i = cursor.min(ids.len());
                    while i < ids.len() {
                        let end = (i + LIST_PAGE_IDS).min(ids.len());
                        messages.push(Reply::ok(page(&ids[i..end])));
                        i = end;
                    }
                    if messages.is_empty() {
                        messages.push(Reply::ok(page(&ids[0..0])));
                    }
                    HandlerOutcome::Stream(messages)
                }
            }
            Err(e) => {
                if let Some(t) = &self.trace {
                    trace!(t, Ev::Op, req.request_id, OP_LIST, 0x0003);
                }
                HandlerOutcome::Reply(Reply::err_owned(
                    0x0003,
                    format!("list failed: {}", e),
                ))
            }
        }
    }
}

struct DeferredGet<B: FsBackend + ?Sized> {
    fs: Arc<B>,
    trace: Option<Arc<TraceRing>>,
}

impl<B: FsBackend + ?Sized> shinkansen::rpc::dispatch::RpcHandler for DeferredGet<B> {
    fn name(&self) -> &'static str {
        "get_chunk"
    }
    fn tag(&self) -> u8 {
        0x11
    }
    fn handle(
        &mut self,
        req: &shinkansen::rpc::dispatch::Request<'_>,
    ) -> shinkansen::rpc::dispatch::HandlerOutcome {
        use shinkansen::rpc::dispatch::Reply;
        let (id, range) = if req.payload.len() == 16 {
            let mut id = [0u8; 16];
            id.copy_from_slice(req.payload);
            (id, None)
        } else if req.payload.len() == 28 {
            let mut id = [0u8; 16];
            id.copy_from_slice(&req.payload[0..16]);
            let offset = u64::from_le_bytes(req.payload[16..24].try_into().unwrap());
            let len = u32::from_le_bytes(req.payload[24..28].try_into().unwrap()) as usize;
            (id, Some((offset, len)))
        } else {
            return Reply::err(CODE_BAD_REQUEST, "payload must be 16 or 28 bytes").into();
        };
        if let Some(t) = &self.trace {
            trace!(t, Ev::Op, rid_of(&id), OP_GET_ADMIT, 0);
        }
        let trace = self.trace.clone();
        let res = match range {
            Some((offset, len)) => self.fs.submit_get_range(id, offset, len),
            None => self.fs.submit_get(id),
        };
        match res {
            Ok(Submit::Ticket(ticket)) => {
                let (pk, rid) = (req.peer_key, req.request_id);
                self.fs.register_completion(
                    ticket,
                    pk,
                    rid,
                    PendingReply::Get { id, trace },
                );
                shinkansen::rpc::dispatch::HandlerOutcome::Pending
            }
            Ok(Submit::Done(r)) => get_outcome(&self.trace, &id, TicketOutcome::Get(r)),
            // Gets are never refused today (no pending-put cap on
            // the read path); the arm exists for exhaustiveness and
            // carries the same wire status as a put refusal would.
            Ok(Submit::Refused(code)) => {
                shinkansen::rpc::dispatch::HandlerOutcome::Reply(Reply::err_owned(
                    code,
                    "get refused: overloaded".to_string(),
                ))
            }
            Err(e) => get_outcome(&self.trace, &id, TicketOutcome::Get(Err(e))),
        }
    }
}

/// Build the server session with the three ops wired to `fs`.
/// `trace` is the lane event ring the handlers record their Op
/// events into (None = off); when present it is attached to the
/// session too (`Session::set_trace`), so one dump reads one
/// timeline. The bearer is generic (BatchIoUring in production;
/// tests may use others): the same ops serve over the same session.
/// Runtime `map_epoch` fencing handler (tag `0x13`).
/// Payload: `[epoch: u64 LE]`.
/// Returns installed epoch `[u64 LE]` or `CODE_STALE_EPOCH`.
#[cfg(test)]
struct InstallEpoch {
    fence: Arc<cluster_caps::LaneEpochFence>,
}

#[cfg(test)]
impl shinkansen::rpc::dispatch::RpcHandler for InstallEpoch {
    fn name(&self) -> &'static str {
        "install_epoch"
    }
    fn tag(&self) -> u8 {
        0x13
    }

    fn handle(
        &mut self,
        req: &shinkansen::rpc::dispatch::Request<'_>,
    ) -> shinkansen::rpc::dispatch::HandlerOutcome {
        use shinkansen::rpc::dispatch::Reply;
        let bytes: [u8; 8] = match req.payload.try_into() {
            Ok(b) => b,
            Err(_) => {
                return Reply::err(CODE_BAD_REQUEST, "install_epoch expects 8-byte u64 LE").into()
            }
        };
        let new_epoch = u64::from_le_bytes(bytes);
        match self.fence.install(new_epoch) {
            Ok(installed) => Reply::ok(installed.to_le_bytes().to_vec()).into(),
            Err(err) => Reply::err_owned(cluster_caps::CODE_STALE_EPOCH, err.to_string()).into(),
        }
    }
}

pub fn build_server<B: FsBackend + ?Sized, T: Bearer>(
    bearer: T,
    fs: Arc<B>,
    trace: Option<Arc<TraceRing>>,
) -> Session<T> {
    build_server_with_limits(
        bearer,
        fs,
        trace,
        shinkansen::config::Limits::default(),
        0,
    )
}

/// `build_server` with explicit limits: the flow budget's frame
/// count derives from the outstanding ceiling (requests + replies +
/// control traffic in flight ~4x the ceiling, floor 64) so the
/// frame window never binds before the advertised cap does at
/// device queue depths.
pub fn build_server_with_limits<B: FsBackend + ?Sized, T: Bearer>(
    bearer: T,
    fs: Arc<B>,
    trace: Option<Arc<TraceRing>>,
    limits: shinkansen::config::Limits,
    initial_map_epoch: u64,
) -> Session<T> {
    build_server_with_fence(bearer, fs, trace, limits, initial_map_epoch, 1).0
}

fn build_server_with_fence<B: FsBackend + ?Sized, T: Bearer>(
    bearer: T,
    fs: Arc<B>,
    trace: Option<Arc<TraceRing>>,
    limits: shinkansen::config::Limits,
    initial_map_epoch: u64,
    lane_count: usize,
) -> (Session<T>, Arc<cluster_caps::LaneEpochFence>) {
    let frames = (limits.max_outstanding_smalls * 4).max(64);
    let mut limits = limits;
    if fs.pipelined() {
        // Deferred handlers park one pending entry per in-flight
        // op; the default per-peer pending cap would refuse
        // legitimate bursts at device queue depths.
        limits.peer_max_pending =
            limits.peer_max_pending.max(limits.max_outstanding_smalls);
    }
    let mut server = Session::server(
        bearer,
        shinkansen::transport::Budget::new(frames, 65536),
    );
    server.set_limits(limits);
    if let Some(t) = &trace {
        // The session's window/grant events land on the same ring
        // the handlers record ops on: one dump, one timeline.
        server.set_trace(t.clone());
    }

    // One handler shape for every backend: DeferredPut/Get submit
    // through FsBackend::submit_* -- pipelined backends answer
    // Ticket (Pending + registry completion), synchronous ones
    // answer Done inline with identical wire bytes.
    let fence = Arc::new(cluster_caps::LaneEpochFence::new(initial_map_epoch));
    server.add_handler(Box::new(DeferredPut {
        fs: fs.clone(),
        trace: trace.clone(),
        fence: Arc::clone(&fence),
        seg_scratch: Vec::new(),
    }));
    server.add_handler(Box::new(DeferredGet {
        fs: fs.clone(),
        trace: trace.clone(),
    }));

    server.add_handler(Box::new(ListChunks { fs: fs.clone(), trace }));
    #[cfg(test)]
    server.add_handler(Box::new(InstallEpoch { fence: Arc::clone(&fence) }));

    let pool_table = Arc::new(PoolChunkTable::new());
    server.add_handler(Box::new(PoolPut {
        fs: fs.clone(),
        table: Arc::clone(&pool_table),
        fence: Arc::clone(&fence),
        lane_count,
        seg_scratch: Vec::new(),
    }));
    server.add_handler(Box::new(PoolGet {
        fs: fs.clone(),
        table: Arc::clone(&pool_table),
        lane_count,
    }));
    server.add_handler(Box::new(PoolList {
        fs: fs.clone(),
        table: Arc::clone(&pool_table),
        lane_count,
    }));
    server.add_handler(Box::new(PoolDelete {
        fs: fs.clone(),
        table: Arc::clone(&pool_table),
        fence: Arc::clone(&fence),
        lane_count,
    }));
    server.add_handler(Box::new(PoolAppend {
        fs: fs.clone(),
        table: Arc::clone(&pool_table),
        fence: Arc::clone(&fence),
        lane_count,
        scratch: Vec::new(),
    }));
    server.add_handler(Box::new(PoolSeal {
        fs: fs.clone(),
        table: Arc::clone(&pool_table),
        fence: Arc::clone(&fence),
        lane_count,
    }));
    server.add_handler(Box::new(PoolGetRange {
        fs,
        table: pool_table,
        lane_count,
    }));

    (server, fence)
}

pub fn fnv1a(id: &[u8; 16]) -> u64 {
    let mut hash: u64 = 1469598103934665603;
    for &b in id {
        hash ^= b as u64;
        hash = hash.wrapping_mul(1099511628211);
    }
    hash
}

pub fn lane_for(id: &[u8; 16], lanes: u32) -> u32 {
    (fnv1a(id) as u32) % lanes
}

pub struct Lane {
    pub id: u32,
    pub port: u16,
    pub handle: std::thread::JoinHandle<()>,
    /// Shared stop flag wired into the lane's reactor: set it (or
    /// call [`Lane::request_stop`]) from any thread to end the lane
    /// loop; the thread then exits and `handle` can be joined.
    pub stop: Arc<AtomicBool>,
    /// The lane thread's recorded outcome, read by the owner after
    /// `join()`: `Some(Ok(()))` = served and quiesced clean;
    /// `Some(Err(e))` = the startup attach failed OR the shutdown
    /// quiesce failed (the owner reports `e`, exit 1); `None` = the
    /// lane panicked before recording anything.
    pub outcome: Arc<std::sync::Mutex<Option<io::Result<()>>>>,
    /// Stall EPISODES the watchdog counted (see `STALL_ROUNDS`):
    /// consecutive-unproductive-rounds runs that crossed the
    /// threshold with work outstanding. A lane property (like
    /// `attached_refusals` is a backend property), so it lives here
    /// and on the shutdown stats line (`"stalls":N`, expected 0).
    pub stalls: Arc<AtomicU64>,
    /// The lane loop's busy/idle accounting (REVIEW.md R8), written
    /// by the lane at quiesce and read by the owner for the shutdown
    /// stats line: `busy_ns` = the span of poll rounds that did any
    /// work (reaped a datagram or completion, submitted, sent,
    /// served); `idle_ns` = the rest (spin + blocked); `rounds_*`
    /// count the rounds behind each number. Per the round boundary
    /// clock reads, `busy_ns + idle_ns` is the time spent inside
    /// poll -- CPU per op on an idle-driven lane is spin, which this
    /// splits.
    pub busy_ns: Arc<AtomicU64>,
    pub idle_ns: Arc<AtomicU64>,
    pub rounds_with_work: Arc<AtomicU64>,
    pub rounds_idle: Arc<AtomicU64>,
    pub rx_errors: Arc<AtomicU64>,
    pub tx_failed: Arc<AtomicU64>,
    /// The lane ring's io_uring enter census (`laneio::enters`), read
    /// off the ring by the lane thread at quiesce -- the last moment
    /// the ring is still attached -- for the owner's stats line.
    /// Empty for a ring-less lane.
    pub census: Arc<std::sync::Mutex<String>>,
}

impl Lane {
    /// Signal the lane thread to stop its reactor loop. Idempotent;
    /// join `handle` afterwards to wait for the thread to exit.
    pub fn request_stop(&self) {
        self.stop.store(true, Ordering::Relaxed);
    }
}

/// Spawn `lanes` server lanes: each gets its own bearer (bound by
/// `make_bearer` on the caller thread, returned with its local address)
/// and its own store (built by `make_fs`), and runs one `Reactor`
/// driving one session on its own thread. The bearer and session move
/// into the lane thread and are never touched again from outside.
pub fn spawn_lanes_with<B: FsBackend + ?Sized, T: Bearer + Send + 'static>(
    lanes: u32,
    make_bearer: impl Fn(usize) -> io::Result<(T, SocketAddr)>,
    make_fs: impl Fn(usize) -> io::Result<Arc<B>>,
    trace: Option<Arc<TraceRing>>,
) -> io::Result<Vec<Lane>> {
    spawn_lanes_impl(
        lanes,
        make_bearer,
        make_fs,
        trace,
        shinkansen::config::Limits::default(),
    )
}

/// `spawn_lanes_with` with explicit limits (the outstanding ceiling
/// the lanes' advertised limit autoscales toward; see
/// `build_server_with_limits`).
pub fn spawn_lanes_with_limits<B: FsBackend + ?Sized, T: Bearer + Send + 'static>(
    lanes: u32,
    make_bearer: impl Fn(usize) -> io::Result<(T, SocketAddr)>,
    make_fs: impl Fn(usize) -> io::Result<Arc<B>>,
    trace: Option<Arc<TraceRing>>,
    limits: shinkansen::config::Limits,
) -> io::Result<Vec<Lane>> {
    spawn_lanes_impl(lanes, make_bearer, make_fs, trace, limits)
}

/// Configuration for spawning one server lane thread via [`spawn_lane`].
pub struct LaneConfig {
    pub local: SocketAddr,
    pub lane: usize,
    pub lane_count: usize,
    pub trace: Option<Arc<TraceRing>>,
    pub dump: Arc<AtomicBool>,
    pub limits: shinkansen::config::Limits,
    pub profile: bool,
    pub stop: Arc<AtomicBool>,
    pub initial_map_epoch: u64,
    pub shared_epoch: Option<Arc<AtomicU64>>,
    pub metrics: Option<morze_metrics::LaneMetricsWriter>,
    pub logger: Option<morze_logging::LaneLogger>,
    #[cfg(feature = "rdma")]
    pub rdma_lane: Option<Arc<rdma_lane::RdmaLane<morze_rdma::verbs::VerbsBackend>>>,
}

/// One production lane, on its own thread: pin the thread, wire the
/// server session over `bearer` + `fs`, and run a reactor whose
/// single task is [`LaneTask`] -- the lane loop every server shares
/// (drain deferred disk completions, group-commit flush point,
/// spin-then-block idle).
pub fn spawn_lane<T: Bearer + Send + 'static, B: FsBackend + ?Sized>(
    bearer: T,
    fs: Arc<B>,
    cfg: LaneConfig,
) -> io::Result<Lane> {
    let LaneConfig {
        local,
        lane,
        lane_count,
        trace,
        dump,
        limits,
        profile,
        stop,
        initial_map_epoch,
        shared_epoch,
        metrics,
        logger,
        #[cfg(feature = "rdma")]
        rdma_lane,
    } = cfg;
    let port = local.port();
    let fs_flush = Arc::clone(&fs);
    // The lane's ONE ring, if the bearer runs on one (a plain
    // `Arc::clone` now: after the bearer moves into the session the
    // trait default would hand the same ring back -- the local
    // binding keeps the attach below and the loop's ring steps
    // explicit about sharing it).
    let lane_ring = bearer.shared_ring();
    let stalls = Arc::new(AtomicU64::new(0));
    // The lane thread's share; `stalls` itself goes back on the Lane.
    let stalls_in = Arc::clone(&stalls);
    // The busy/idle accounting (REVIEW.md R8): same pattern -- the
    // task accumulates, publishes at quiesce; the Arcs go on the
    // Lane for the stats line.
    let busy_ns = Arc::new(AtomicU64::new(0));
    let idle_ns = Arc::new(AtomicU64::new(0));
    let rounds_with_work = Arc::new(AtomicU64::new(0));
    let rounds_idle = Arc::new(AtomicU64::new(0));
    let rx_errors = Arc::new(AtomicU64::new(0));
    let tx_failed = Arc::new(AtomicU64::new(0));
    let busy_ns_in = Arc::clone(&busy_ns);
    let idle_ns_in = Arc::clone(&idle_ns);
    let rounds_work_in = Arc::clone(&rounds_with_work);
    let rounds_idle_in = Arc::clone(&rounds_idle);
    let rx_errors_in = Arc::clone(&rx_errors);
    let tx_failed_in = Arc::clone(&tx_failed);
    let (mut server, fence) = build_server_with_fence(
        bearer,
        fs,
        trace.clone(),
        limits,
        initial_map_epoch,
        lane_count,
    );
    #[cfg(feature = "rdma")]
    if let Some(ref rdma) = rdma_lane {
        rdma_lane::register_rdma_handlers(
            &mut server,
            Arc::clone(rdma),
            Arc::clone(&fs_flush),
            Arc::clone(&fence),
        );
    }
    if lane_count > 1 {
        server.set_lane_steering(lane, lane_count);
    }
    server.set_stage_timing(profile);
    // us stamps for RTT sampling / resend timing (sub-ms links
    // are indistinguishable at millisecond resolution).
    server.set_clock_us(shinkansen::reactor::now_us);
    let stop_in = Arc::clone(&stop);
    let outcome = Arc::new(std::sync::Mutex::new(None));
    let outcome_in = Arc::clone(&outcome);
    let census = Arc::new(std::sync::Mutex::new(String::new()));
    let census_in = Arc::clone(&census);
    let handle = std::thread::spawn(move || {
        // One core per lane (best-effort; SNODE_PIN=0 disables,
        // SNODE_PIN_CPUS selects the set): no migration, warm
        // caches, and -- paired with isolcpus for true
        // exclusivity -- a quiet core to serve the device from.
        #[cfg(target_os = "linux")]
        if lane_count > 1 {
            // Deterministically pin each lane to a distinct allowed CPU
            // (e.g. `taskset -c 0-3 snode --lanes 4` -> lanes 0..3 on CPUs 0..3).
            unsafe {
                let mut set: libc::cpu_set_t = std::mem::zeroed();
                if libc::sched_getaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &mut set) == 0
                {
                    let mut allowed = Vec::new();
                    for cpu in 0..libc::CPU_SETSIZE as usize {
                        if libc::CPU_ISSET(cpu, &set) {
                            allowed.push(cpu);
                        }
                    }
                    if !allowed.is_empty() {
                        let target = allowed[lane % allowed.len()];
                        libc::CPU_ZERO(&mut set);
                        libc::CPU_SET(target, &mut set);
                        let _ = libc::sched_setaffinity(
                            0,
                            std::mem::size_of::<libc::cpu_set_t>(),
                            &set,
                        );
                    }
                }
            }
        } else {
            let _ = shinkansen::reactor::pin_next_thread();
        }
        #[cfg(not(target_os = "linux"))]
        let _ = shinkansen::reactor::pin_next_thread();
        // Attach the store's device to the lane's ONE ring, on the
        // lane thread, BEFORE the reactor runs: from here on the
        // bearer, the device and the idle wait share one ring, and
        // device completions wake the lane. Preconditions hold: the
        // store was opened + recovered standalone (quiesced), the
        // bearer has not served anything yet. A failure is a
        // startup failure: record it for the owner and end the
        // thread without serving.
        if let Some(ring) = &lane_ring {
            if let Err(e) = fs_flush.attach_lane(Arc::clone(ring)) {
                eprintln!("lane {lane}: attach_lane failed: {e}");
                *outcome_in.lock().expect("lane outcome lock") = Some(Err(e));
                return;
            }
        }
        // Arm the bearer's RX multishot HERE, on the lane thread, at
        // ownership: bind stays enter-free (it runs on the spawner),
        // and a receive request's io_uring task work pins to the
        // thread that submits it -- arming anywhere else would wake
        // that thread for every datagram (measured: the spawner's
        // main thread burned 15% of server cycles on the receive's
        // task work, REVIEW.md R5). ONE enter, once, before the
        // reactor's first round: an idle round can block on the
        // ring, so the arm must not wait for the first poll. A
        // failure is a startup failure: record it for the owner and
        // end the thread without serving.
        if let Err(e) = server.arm_receive_on_owner() {
            eprintln!("lane {lane}: arm_receive_on_owner failed: {e}");
            *outcome_in.lock().expect("lane outcome lock") = Some(Err(e));
            return;
        }
        // The reactor's stop flag is LANE-OWNED (`finished`), set by
        // the task itself only after the shutdown quiesce completes:
        // the run loop then cannot exit before the quiesce ran (a
        // stop signal arriving between the loop's stop check and its
        // poll still lands in a task round -- the task owns the
        // external `stop` and quiesces inside that round).
        let finished = Arc::new(AtomicBool::new(false));
        let mut reactor = shinkansen::reactor::Reactor::new_with_stop(Arc::clone(&finished));
        reactor.spawn(LaneTask {
            server,
            fs: fs_flush,
            fence: Some(fence),
            shared_epoch,
            metrics,
            logger,
            #[cfg(feature = "rdma")]
            rdma_lane,
            #[cfg(feature = "rdma")]
            rdma_completions_buf: Vec::with_capacity(64),
            profile,
            lane,
            trace,
            dump,
            stop: stop_in,
            finished,
            outcome: outcome_in,
            census: census_in,
            events_buf: Vec::new(),
            completions_buf: Vec::new(),
            spin_rounds: 0,
            lane_rounds: 0,
            stalls: stalls_in,
            stall_rounds: 0,
            stall_reported: false,
            busy_ns: busy_ns_in,
            idle_ns: idle_ns_in,
            rounds_with_work: rounds_work_in,
            rounds_idle: rounds_idle_in,
            rx_errors: rx_errors_in,
            tx_failed: tx_failed_in,
            busy_acc_ns: 0,
            idle_acc_ns: 0,
            rounds_work_acc: 0,
            rounds_idle_acc: 0,
            prev_served: 0,
            prev_empty: 0,
            prev_claim: 0,
            prev_claimed: 0,
            prev_cqes: 0,
            prev_reaps: 0,
            prev_events: 0,
            prev_handled: 0,
            prev_metrics_handled: 0,
            prev_metrics_puts: 0,
            prev_metrics_put_bytes: 0,
            prev_metrics_gets: 0,
            prev_metrics_get_bytes: 0,
            prev_metrics_errors: 0,
            idle_flush_rounds: 0,
        });
        reactor.run();
    });
    Ok(Lane {
        id: lane as u32,
        port,
        handle,
        stop,
        outcome,
        stalls,
        busy_ns,
        idle_ns,
        rounds_with_work,
        rounds_idle,
        rx_errors,
        tx_failed,
        census,
    })
}

/// One lane as an executor task: poll the session, feed pipelined
/// disk completions back through the dedup window, hit the
/// group-commit flush point, and run the spin-then-block idle rule.
/// The task owns the wakeup policy (it blocks on the bearer inside
/// its poll and always reports Ready), so the reactor never naps
/// on its account.
///
/// STALL WATCHDOG: a stall must never be silent. See
/// `STALL_ROUNDS` and the watchdog block in `poll`.
pub const STALL_ROUNDS: u32 = 1000;

/// ADAPTIVE SPIN (REVIEW.md R8, "An idle lane busy-polls"): how
/// many non-blocking rounds a round that did work arms for the
/// idle rule. The lane spins only while it is busy: follow-up
/// completions usually land right behind a working round, and a
/// non-blocking round sees them without paying the block's
/// enter-wake. An idle round spends one armed round at most and
/// NEVER re-arms -- past it the lane blocks at once, so idle time
/// costs one poll per wake instead of a fixed spin budget of CPU.
pub const SPIN_ROUNDS_AFTER_WORK: u32 = 4;

struct LaneTask<B: FsBackend + ?Sized, T: Bearer> {
    server: Session<T>,
    fs: Arc<B>,
    fence: Option<Arc<cluster_caps::LaneEpochFence>>,
    shared_epoch: Option<Arc<AtomicU64>>,
    metrics: Option<morze_metrics::LaneMetricsWriter>,
    logger: Option<morze_logging::LaneLogger>,
    #[cfg(feature = "rdma")]
    rdma_lane: Option<Arc<rdma_lane::RdmaLane<morze_rdma::verbs::VerbsBackend>>>,
    #[cfg(feature = "rdma")]
    rdma_completions_buf: Vec<rdma_lane::RdmaCompletion>,
    profile: bool,
    lane: usize,
    /// The lane event ring (None = off): the same Arc the session,
    /// the bearer and the handlers hold. Read here only for the
    /// SIGUSR1 dump -- never on the per-operation path.
    trace: Option<Arc<TraceRing>>,
    /// SIGUSR1's dump request: the handler's whole job is one
    /// atomic store; this poll swaps it off once per round and
    /// writes the ring out when it was set.
    dump: Arc<AtomicBool>,
    /// The owner's stop signal (SIGTERM / `Lane::request_stop`):
    /// checked at the top of every round; set ends serving and
    /// runs the in-lane quiesce (see `quiesce_and_drain`).
    stop: Arc<AtomicBool>,
    /// The reactor's stop flag, LANE-OWNED: set after the quiesce
    /// recorded its outcome, so the run loop cannot exit first.
    finished: Arc<AtomicBool>,
    /// The outcome slot shared with the owner (`Lane::outcome`):
    /// the attach failure or the quiesce result lands here before
    /// the thread returns.
    outcome: Arc<std::sync::Mutex<Option<io::Result<()>>>>,
    /// The census slot shared with the owner (`Lane::census`): the
    /// ring's enter counters, written at quiesce before the source
    /// that names the ring is dropped.
    census: Arc<std::sync::Mutex<String>>,
    /// The lane's stall-episode counter, shared with the owner
    /// (`Lane::stalls`, the stats line's `"stalls":N`). The
    /// watchdog bumps it once per episode (see `STALL_ROUNDS`).
    stalls: Arc<AtomicU64>,
    /// The owner's busy/idle slots (REVIEW.md R8): the task
    /// accumulates locally each round and publishes the totals here
    /// at quiesce -- the owner reads them after join, so per-round
    /// atomics would only cost the hot path.
    busy_ns: Arc<AtomicU64>,
    idle_ns: Arc<AtomicU64>,
    rounds_with_work: Arc<AtomicU64>,
    rounds_idle: Arc<AtomicU64>,
    rx_errors: Arc<AtomicU64>,
    tx_failed: Arc<AtomicU64>,
    /// The local accumulators (see `Lane::busy_ns` for the
    /// semantics): busy = the span of rounds that did any work;
    /// idle = spin + blocked time in rounds that did none.
    busy_acc_ns: u64,
    idle_acc_ns: u64,
    rounds_work_acc: u64,
    rounds_idle_acc: u64,
    /// Consecutive unproductive-with-outstanding-work rounds (the
    /// watchdog's counter; reset by a productive round or by the
    /// outstanding work draining to nothing).
    stall_rounds: u32,
    /// Whether this stall episode already fired its ONE Ev::Stall
    /// + stderr line (reset when the episode breaks).
    stall_reported: bool,
    events_buf: Vec<shinkansen::rpc::dispatch::Event>,
    completions_buf: Vec<(u64, u64, shinkansen::rpc::dispatch::HandlerOutcome)>,
    /// Armed non-blocking rounds left for the idle rule (see
    /// `SPIN_ROUNDS_AFTER_WORK`): a round that did work arms it; an
    /// idle round spends one and never re-arms -- past it the lane
    /// blocks at once.
    spin_rounds: u32,
    lane_rounds: u64,
    prev_served: u64,
    prev_empty: u64,
    prev_claim: u64,
    prev_claimed: u64,
    prev_cqes: u64,
    prev_reaps: u64,
    prev_events: u64,
    prev_handled: u64,
    prev_metrics_handled: u64,
    prev_metrics_puts: u64,
    prev_metrics_put_bytes: u64,
    prev_metrics_gets: u64,
    prev_metrics_get_bytes: u64,
    prev_metrics_errors: u64,
    idle_flush_rounds: u32,
}

impl<B: FsBackend + ?Sized, T: Bearer> shinkansen::reactor::PollTask for LaneTask<B, T> {
    fn poll(&mut self, now: u64) -> shinkansen::reactor::TaskStatus {
        // Stop ends serving in the SAME round it is noticed: the
        // quiesce runs here, inside the lane, before the thread may
        // return (only the lane drives the ring -- a device write
        // completing after the thread died would be lost). The
        // outcome is recorded, the lane-owned reactor flag set, and
        // the task is done (the executor drops it; the run loop
        // sees `finished` and exits).
        if self.stop.load(Ordering::Relaxed) {
            // Publish the busy/idle accounting (REVIEW.md R8) BEFORE
            // the quiesce: the shutdown rounds below are not serving
            // rounds; the owner reads the slots after join.
            self.busy_ns.store(self.busy_acc_ns, Ordering::Relaxed);
            self.idle_ns.store(self.idle_acc_ns, Ordering::Relaxed);
            self.rounds_with_work.store(self.rounds_work_acc, Ordering::Relaxed);
            self.rounds_idle.store(self.rounds_idle_acc, Ordering::Relaxed);
            let result = self.quiesce_and_drain(now);
            self.update_lane_metrics(true);
            if let Some(log) = self.logger.as_mut() {
                log.flush_dropped();
            }
            self.rx_errors
                .store(self.server.bearer_ref().rx_errors().0, Ordering::Relaxed);
            self.tx_failed
                .store(self.server.bearer_ref().tx_failed().0, Ordering::Relaxed);
            *self.outcome.lock().expect("lane outcome lock") = Some(result);
            self.finished.store(true, Ordering::Relaxed);
            return shinkansen::reactor::TaskStatus::Done;
        }
        // One clock read per round boundary (vDSO, < 30 ns): the
        // round's span splits into busy (work, below) and idle
        // (spin + blocked, the idle rule) at the end of the round
        // (REVIEW.md R8).
        let round_start = std::time::Instant::now();
        // SIGUSR1 dump, noticed once per round (one relaxed swap;
        // the signal handler does one atomic store). Cold: the
        // write-out runs only on a dump request -- the lane is the
        // ring's only writer, so no torn reads here while it polls.
        if self.dump.swap(false, Ordering::Relaxed) {
            if let (Some(t), Some(log)) = (&self.trace, self.logger.as_mut()) {
                for (seq, r) in t.iter() {
                    let line = t.format(seq, r);
                    log.info(
                        shinkansen::reactor::now_us(),
                        morze_logging::TAG_SYSTEM,
                        seq,
                        self.lane as u64,
                        0,
                        0,
                        &line,
                    );
                }
            }
        }
        // Sync the per-lane epoch fence once per round (never per op)
        // when multi-lane `snode` shares a control-loop epoch atomic.
        if let (Some(shared), Some(fence)) = (&self.shared_epoch, &self.fence) {
            let ep = shared.load(Ordering::Acquire);
            if ep > fence.installed() {
                let _ = fence.install(ep);
            }
        }
        // A round that produced events did work: keep the lane
        // spinning; an idle round may nap. The events buffer is
        // reused across rounds (poll_into): the lane only reads
        // its emptiness.
        // Propagate lane-local storage write pressure into
        // shinkansen's advertised limit / grant backpressure (zero locks).
        self.server
            .set_storage_pressure_pct(self.fs.storage_pressure_pct());
        self.events_buf.clear();
        self.server.poll_into(now, &mut self.events_buf);
        // The round's pump (REVIEW.md R8): datagrams the bearer
        // accepted from the poll's two boundary flushes. A round
        // that only pumps replies -- the completion round queued
        // them, this round's flush sends them -- did send work.
        let pumped = self.server.tx_flushed();
        // Pipelined disk completions feed the dedup window now
        // (before the flush point + idle accounting, so a round
        // that only landed disk work still counts as productive).
        // No pacing here: flight bytes are bounded at the source
        // by the client's Swift byte window (~one receiver
        // buffer), so a batch landing at once cannot overrun the
        // peer the way unbounded bursts once did.
        // Batched sends, chunked: replies queue SQEs under a
        // deferred window and leave in groups of 32 under one
        // ring submit. Chunking bounds how long the first reply
        // of a long drain waits for the last -- an unbounded
        // window holds early replies for the whole drain (ms at
        // backlog scale), past the client's millisecond PTO,
        // which then retransmits into the dedup prune line and
        // collects CODE_ID_EXPIRED for work that succeeded.
        self.fs.drain_completions_into(&mut self.completions_buf);
        let mut disk_tickets_done = self.completions_buf.len() as u64;
        if !self.completions_buf.is_empty() {
            self.server.begin_batched_sends();
            let mut batched = 0u32;
            for (pk, rid, reply) in self.completions_buf.drain(..) {
                if matches!(reply, shinkansen::rpc::dispatch::HandlerOutcome::Pending) {
                    continue;
                }
                self.server
                    .complete_by_key(pk, rid, reply, now, &mut self.events_buf);
                batched += 1;
                if batched >= 32 {
                    self.server.end_batched_sends();
                    self.server.begin_batched_sends();
                    batched = 0;
                }
            }
            self.server.end_batched_sends();
        }
        // Group-commit flush point: one sync per lane round
        // batches every put the round produced.
        if let Err(err) = self.fs.flush() {
            self.stalls.fetch_add(1, Ordering::Relaxed);
            if let Some(m) = self.metrics.as_mut() {
                m.inc_counter(SNODE_CTR_STALLS);
                m.inc_counter(SNODE_CTR_ERRORS);
            }
            if let Some(log) = self.logger.as_mut() {
                let errno = err.raw_os_error().unwrap_or(-1) as i64;
                let msg = format!("lane fs.flush failed: {err}");
                log.error(
                    shinkansen::reactor::now_us(),
                    morze_logging::TAG_SYSTEM,
                    0,
                    self.lane as u64,
                    errno,
                    0,
                    &msg,
                );
            }
        }
        // The flush point is a harvest too: a device read that
        // landed during this round's flush sits finished in the
        // store, past the drain above. Complete it now instead of
        // on the next round -- an idle lane sleeps on the network
        // ring between rounds, so deferring it would cost a full
        // wait cap (1 ms) per get reply (the segment pair collapse).
        if self.fs.has_completions() {
            self.fs.drain_completions_into(&mut self.completions_buf);
            disk_tickets_done += self.completions_buf.len() as u64;
            if !self.completions_buf.is_empty() {
                self.server.begin_batched_sends();
                for (pk, rid, reply) in self.completions_buf.drain(..) {
                    if !matches!(reply, shinkansen::rpc::dispatch::HandlerOutcome::Pending) {
                        self.server
                            .complete_by_key(pk, rid, reply, now, &mut self.events_buf);
                    }
                }
                self.server.end_batched_sends();
            }
        }
        #[cfg(feature = "rdma")]
        if let Some(ref rdma) = self.rdma_lane {
            self.rdma_completions_buf.clear();
            if let Ok(n) = rdma.poll_completions_into(&mut self.rdma_completions_buf, 64) {
                if n > 0 {
                    disk_tickets_done += n as u64;
                    self.server.begin_batched_sends();
                    for c in self.rdma_completions_buf.drain(..) {
                        let peer_key = c.peer_key;
                        let request_id = c.request_id;
                        let reply = rdma.complete_rdma_op(c, &*self.fs);
                        if !matches!(reply, shinkansen::rpc::dispatch::HandlerOutcome::Pending) {
                            self.server.complete_by_key(
                                peer_key,
                                request_id,
                                reply,
                                now,
                                &mut self.events_buf,
                            );
                        }
                    }
                    self.server.end_batched_sends();
                }
            }
        }
        let productive = !self.events_buf.is_empty();
        // -- Stall watchdog --------------------------------------------
        //
        // Unproductive = this round completed no disk tickets and
        // served no events. A STALL is unproductivity WHILE work is
        // outstanding: completions parked on the ring (`parked`, any
        // inbox or catch-all), SQEs still queued unsent (`queued`),
        // backend tickets in flight (`tickets_in_flight`), or inflight
        // RDMA ops -- the lane owes progress it is not making. Count
        // consecutive such rounds; once they exceed the threshold
        // (`STALL_ROUNDS`, far past a healthy lane whose rounds are
        // microseconds), make the stall OBSERVABLE once per
        // episode: one Ev::Stall on the lane event ring (`a` = the
        // consecutive rounds, `b` = the bit summary 1 parked / 2
        // queued / 4 tickets / 8 rdma), one stderr line, one bump
        // of the lane's `stalls` counter. A productive round resets
        // the count and the episode; so does the outstanding work
        // draining to nothing. The idle rule below is unchanged.
        if productive || disk_tickets_done > 0 {
            self.stall_rounds = 0;
            self.stall_reported = false;
        } else {
            let (parked, queued) = match self.server.bearer_ref().shared_ring() {
                Some(ring) => (ring.parked(), ring.queued()),
                None => (false, false),
            };
            let tickets = self.fs.tickets_in_flight();
            #[cfg(feature = "rdma")]
            let rdma_inflight = self
                .rdma_lane
                .as_ref()
                .map_or(0, |r| r.inflight_count());
            #[cfg(not(feature = "rdma"))]
            let rdma_inflight = 0usize;
            if parked || queued || tickets > 0 || rdma_inflight > 0 {
                self.stall_rounds += 1;
                if self.stall_rounds >= STALL_ROUNDS && !self.stall_reported {
                    self.stall_reported = true;
                    let bits = (parked as u64)
                        | ((queued as u64) << 1)
                        | (((tickets > 0) as u64) << 2)
                        | (((rdma_inflight > 0) as u64) << 3);
                    self.stalls.fetch_add(1, Ordering::Relaxed);
                    if let Some(m) = self.metrics.as_mut() {
                        m.inc_counter(SNODE_CTR_STALLS);
                    }
                    if let Some(log) = self.logger.as_mut() {
                        log.warn(
                            shinkansen::reactor::now_us(),
                            morze_logging::TAG_SYSTEM,
                            self.stall_rounds as u64,
                            self.lane as u64,
                            bits as i64,
                            0,
                            "lane stall episode detected",
                        );
                    }
                    if let Some(t) = &self.trace {
                        // Record directly on the cold stall path even when
                        // TraceRing.level == 0 (never raise level to Ev::Stall
                        // when --trace is off, or every packet would be traced).
                        t.rec(Ev::Stall, 0, self.stall_rounds as u64, bits);
                    }
                }
            } else {
                self.stall_rounds = 0;
                self.stall_reported = false;
            }
        }
        if self.profile {
            self.lane_rounds += 1;
            if self.lane_rounds.is_multiple_of(1000) {
                let ns = self.server.stage_ns_drain();
                let (_, _, _, _) = self.server.bearer_ref().gso_stats();
                let m = self.server.bearer_ref().metrics();
                let served = m[0];
                let empty = m[1];
                // Readable rates over the LAST window (the counters
                // are cumulative; the print shows the deltas since
                // the previous snapshot).
                let (ds, de, dc, dcl, dcs, dr) = (
                    served.saturating_sub(self.prev_served),
                    empty.saturating_sub(self.prev_empty),
                    m[2].saturating_sub(self.prev_claim),
                    m[3].saturating_sub(self.prev_claimed),
                    m[4].saturating_sub(self.prev_cqes),
                    m[5].saturating_sub(self.prev_reaps),
                );
                let poll_calls = ds + de;
                let disk_stats = self.fs.stats_line();
                let extra = if disk_stats.is_empty() {
                    String::new()
                } else {
                    format!(" | {disk_stats}")
                };
                let (tx_failed, tx_failed_errno, tx_failed_total, tx_failed_run) =
                    self.server.bearer_ref().tx_failed();
                let (rb_ready, rb_recycle, rb_dropq, rb_free, rb_kernel) =
                    self.server.bearer_ref().ring_buffers();
                let (rx_enobufs, rx_errno) = self.server.bearer_ref().rx_errors();
                let (rearm_failed, rearm_errno) = self.server.bearer_ref().rearm_failures();
                let stream_stats = format!(
                    " | streams: outboxes={} ungranted={} assemblies={} grants_rx={} reports_rx={} repairs_tx={} repair_err={} | tx: refused={} kernel_failed={} errno={} rejected_bytes={} rejected_segments={} pool_in_use={} watermark={} | bulk: outstanding={} window={} | rxbuf: ready={} recycle={} dropq={} arena_free={} kernel_usable={} | rx: enobufs={} errno={} session_errors={} | rearm: failed={} errno={}",
                    self.server.stream_outboxes(),
                    self.server.stream_outboxes_ungranted(),
                    self.server.request_assemblies(),
                    self.server.grants_received(),
                    self.server.reports_received(),
                    self.server.repairs_sent(),
                    self.server.repair_errors(),
                    self.server.tx_refused,
                    tx_failed,
                    tx_failed_errno,
                    tx_failed_total,
                    tx_failed_run,
                    self.server.pool_in_use_bytes(),
                    self.server.watermark_level(),
                    self.server.bulk_outstanding_bytes(),
                    self.server.limits().window_bytes_blk,
                    rb_ready,
                    rb_recycle,
                    rb_dropq,
                    rb_free,
                    rb_kernel,
                    rx_enobufs,
                    rx_errno,
                    self.server.errors(),
                    rearm_failed,
                    rearm_errno,
                );
                // The busy/idle accounting (REVIEW.md R8): busy per
                // completed op (datagrams handled) and the idle
                // share, over the lane's whole life so far.
                let lane_ops = self.server.handled();
                let busy_us_op = if lane_ops > 0 {
                    self.busy_acc_ns as f64 / 1000.0 / lane_ops as f64
                } else {
                    0.0
                };
                let acc_total = self.busy_acc_ns + self.idle_acc_ns;
                let idle_pct = if acc_total > 0 {
                    100.0 * self.idle_acc_ns as f64 / acc_total as f64
                } else {
                    0.0
                };
                if let Some(log) = self.logger.as_mut() {
                    let msg = format!(
                        "lane {lane} rounds={rounds} | LAST 1000 rounds: served={} polls={} (hit {:.0}%) depth@start={} claimed@start={} cqes={} reaps={} | per-round: {:.2} dgs {:.2} polls {:.2} events {:.2} handled | in_flight={} dedup={} resends={} adv={} | stage: handler={}ns dedup={}ns reply={}ns{}{} | lane busy: {:.2} us/op, idle {:.1}%, rounds work={} idle={}",
                        ds, poll_calls,
                        if poll_calls > 0 { 100.0 * ds as f64 / poll_calls as f64 } else { 0.0 },
                        dc, dcl, dcs, dr,
                        ds as f64 / 1000.0,
                        poll_calls as f64 / 1000.0,
                        (self.server.events_emitted() - self.prev_events) as f64 / 1000.0,
                        (self.server.handled() - self.prev_handled) as f64 / 1000.0,
                        self.server.small_in_flight(), self.server.dedup_len(), self.server.resends_sent(), self.server.advertised_smalls_min(),
                        ns[3], ns[4], ns[5], extra, stream_stats,
                        busy_us_op, idle_pct, self.rounds_work_acc, self.rounds_idle_acc,
                        lane = self.lane,
                        rounds = self.lane_rounds,
                    );
                    log.info(
                        shinkansen::reactor::now_us(),
                        morze_logging::TAG_SYSTEM,
                        self.lane_rounds,
                        self.lane as u64,
                        0,
                        0,
                        &msg,
                    );
                }
                self.prev_served = served;
                self.prev_empty = empty;
                self.prev_claim = m[2];
                self.prev_claimed = m[3];
                self.prev_cqes = m[4];
                self.prev_reaps = m[5];
                self.prev_events = self.server.events_emitted();
                self.prev_handled = self.server.handled();
            }
        }
        // ONE submit for the whole round (the loop contract, step
        // 2): every source queued its SQEs via pushes during the
        // round; the ring's owner -- this loop -- sends them in one
        // enter. Bearer sends already submit themselves (batched
        // windows end in `submit_tx`), and the store's harvests
        // submit their own tail, so this is usually a no-op -- it
        // exists so no SQE can sit unsent into the idle wait.
        #[cfg(feature = "rdma")]
        let rdma_inflight = self
            .rdma_lane
            .as_ref()
            .map_or(0, |r| r.inflight_count());
        #[cfg(not(feature = "rdma"))]
        let rdma_inflight = 0usize;
        let mut did_submit = false;
        let mut coalesce_wait = false;
        if let Some(ring) = self.server.bearer_ref().shared_ring() {
            if ring.queued() {
                if (pumped > 0 || disk_tickets_done > 0)
                    && self.fs.tickets_in_flight() == 0
                    && rdma_inflight == 0
                    && ring.queued_of(laneio::DOMAIN_DEVICE) == 0
                    && !ring.parked()
                    && !self.server.has_tx_backlog()
                {
                    // Coalesce queued bearer TX SQEs directly into
                    // `wait_for_completion`: one submit_and_wait
                    // enter sends the reply immediately (no spin
                    // delay) and blocks for the next event.
                    coalesce_wait = true;
                } else {
                    let _ = ring.submit_at(laneio::enters::LANE_ROUND_SUBMIT);
                    did_submit = true;
                }
            }
        }
        // The round's busy/idle split (REVIEW.md R8): a round that
        // did ANY work -- reaped a datagram (an event), landed a
        // disk completion, submitted, or PUMPED reply bytes out of
        // the session outbox (the boundary flush's count; a round
        // that only sends queued replies books busy, not idle) --
        // contributes its whole work span to busy; a round that
        // did none contributes nothing to busy. The idle rule
        // below runs, then one more read closes the round into
        // idle (spin + blocked). Two reads per round in the common
        // case; the clock is vDSO.
        let did_work =
            productive || disk_tickets_done > 0 || did_submit || pumped > 0;
        self.update_lane_metrics(did_work);
        if let Some(log) = self.logger.as_mut() {
            if did_work || self.idle_flush_rounds == 0 {
                log.flush_dropped();
            }
        }
        let work_end = std::time::Instant::now();
        if did_work {
            self.busy_acc_ns += (work_end - round_start).as_nanos() as u64;
            self.rounds_work_acc += 1;
        } else {
            self.rounds_idle_acc += 1;
        }
        let idle_start = if did_work { work_end } else { round_start };
        // The adaptive spin (the lane spins only while it is busy,
        // REVIEW.md R8): a round that did work arms the spin for
        // the next `SPIN_ROUNDS_AFTER_WORK` rounds -- follow-up
        // completions usually land within microseconds of a
        // working round, and a non-blocking poll sees them at once
        // (no enter-wake on the request path). An idle round
        // spends one armed round at most and never re-arms: after
        // an idle round the lane blocks immediately, so idle time
        // costs one poll per wake, not a fixed spin budget of CPU.
        // Never return Quiet: the reactor nap measured ~125 us
        // actual for a 50 us request on WSL2, putting sleep
        // granularity on the request path; pure blocking pays the
        // enter-wake latency on every arrival. A wake-up with work
        // re-arms here, every round.
        //
        // With a shared ring the block is skipped whenever the
        // round left anything pending on it (parked completions in
        // any domain inbox, catch-all included, or SQEs still
        // unsent after the one submit above): the next round runs
        // immediately (this task always reports Ready) and drains
        // it -- blocking first would add a full wait cap of latency
        // to work already on the ring, and nothing is left queued
        // when the lane blocks. Otherwise the wait now
        // returns for ANY domain's completion: a device write
        // waking the lane is THE point of the one-ring lane (two
        // rings meant the lane slept through its own writes).
        if coalesce_wait {
            self.spin_rounds = 0;
            let _ = self.server.bearer_ref_mut().wait_for_completion(1_000);
        } else if did_work {
            self.spin_rounds = SPIN_ROUNDS_AFTER_WORK;
        } else if self.spin_rounds > 0 {
            // Idle but armed (a round right after work): spin --
            // one non-blocking round, no wait.
            self.spin_rounds -= 1;
        } else {
            let ring = self.server.bearer_ref().shared_ring();
            let rdma_owed = rdma_inflight > 0;
            let owed = self.server.has_tx_backlog()
                || rdma_owed
                || match &ring {
                    Some(ring) => ring.has_pending() || ring.queued(),
                    None => false,
                };
            if !owed {
                // The model's `wait_only_when_idle` (DEBUG
                // builds): the blocking wait must never run
                // while SQEs sit unsent on the ring -- the
                // owed check above already skips those; this
                // pins it.
                debug_assert!(
                    !self
                        .server
                        .bearer_ref()
                        .shared_ring()
                        .is_some_and(|r| r.queued()),
                    "wait_only_when_idle violated: blocking wait with SQEs queued on the lane ring"
                );
                let _ = self.server.bearer_ref_mut().wait_for_completion(1_000);
            }
        }
        // Close the round (REVIEW.md R8): everything from the last
        // boundary to here that was not busy is idle -- the spin
        // above, the blocked wait, and the whole round for a round
        // that did no work.
        self.idle_acc_ns += (std::time::Instant::now() - idle_start).as_nanos() as u64;
        shinkansen::reactor::TaskStatus::Ready
    }
}

impl<B: FsBackend + ?Sized, T: Bearer> LaneTask<B, T> {
    #[inline]
    fn update_lane_metrics(&mut self, did_work: bool) {
        let should_flush = if did_work {
            self.idle_flush_rounds = 0;
            true
        } else {
            self.idle_flush_rounds = self.idle_flush_rounds.wrapping_add(1);
            if self.idle_flush_rounds >= 64 {
                self.idle_flush_rounds = 0;
                true
            } else {
                false
            }
        };
        let Some(m) = self.metrics.as_mut() else {
            return;
        };
        let handled = self.server.handled();
        let d_handled = handled.saturating_sub(self.prev_metrics_handled);
        if d_handled > 0 {
            m.add_counter(SNODE_CTR_OPS, d_handled);
            self.prev_metrics_handled = handled;
        }
        let (puts, put_bytes, gets, get_bytes) = self.fs.payload_counters();
        let d_puts = puts.saturating_sub(self.prev_metrics_puts);
        let d_put_bytes = put_bytes.saturating_sub(self.prev_metrics_put_bytes);
        let d_gets = gets.saturating_sub(self.prev_metrics_gets);
        let d_get_bytes = get_bytes.saturating_sub(self.prev_metrics_get_bytes);
        if d_puts > 0 {
            m.add_counter(SNODE_CTR_PUTS, d_puts);
            self.prev_metrics_puts = puts;
        }
        if d_put_bytes > 0 {
            m.add_counter(SNODE_CTR_BYTES_IN, d_put_bytes);
            self.prev_metrics_put_bytes = put_bytes;
        }
        if d_gets > 0 {
            m.add_counter(SNODE_CTR_GETS, d_gets);
            self.prev_metrics_gets = gets;
        }
        if d_get_bytes > 0 {
            m.add_counter(SNODE_CTR_BYTES_OUT, d_get_bytes);
            self.prev_metrics_get_bytes = get_bytes;
        }
        let errors = self.server.errors() as u64;
        let d_errors = errors.saturating_sub(self.prev_metrics_errors);
        if d_errors > 0 {
            m.add_counter(SNODE_CTR_ERRORS, d_errors);
            self.prev_metrics_errors = errors;
        }
        m.set_gauge(
            SNODE_GAUGE_IN_FLIGHT,
            (self.server.small_in_flight() as u64).saturating_add(self.fs.tickets_in_flight()),
        );
        m.set_gauge(
            SNODE_GAUGE_STORAGE_PRESSURE_PCT,
            self.fs.storage_pressure_pct() as u64,
        );
        if should_flush {
            m.flush_to_shared();
        }
    }

    /// Shutdown inside the lane (the stop flag ended serving; only
    /// the lane drives the ring, so in-flight device work is
    /// completed HERE, before the thread may return). Per round:
    /// drain completions (their replies go out -- the client sees
    /// acks for work it already sent), flush (non-blocking while
    /// attached), reap the CQ once without serving receives
    /// (device completions leave the CQ for their inbox), one
    /// submit for anything queued, then the quiescence check --
    /// and, not yet quiesced, a bounded block on the ring that
    /// device completions wake. Bounded at 10 s; the outcome (Ok
    /// or the error string) is recorded by the caller.
    fn quiesce_and_drain(&mut self, now: u64) -> io::Result<()> {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            // 1. Completions: finished tickets become replies (no
            //    new requests are served -- the session is not
            //    polled).
            self.fs.drain_completions_into(&mut self.completions_buf);
            if !self.completions_buf.is_empty() {
                self.server.begin_batched_sends();
                for (pk, rid, reply) in self.completions_buf.drain(..) {
                    if !matches!(reply, shinkansen::rpc::dispatch::HandlerOutcome::Pending) {
                        self.server
                            .complete_by_key(pk, rid, reply, now, &mut self.events_buf);
                    }
                }
                self.server.end_batched_sends();
            }
            #[cfg(feature = "rdma")]
            if let Some(ref rdma) = self.rdma_lane {
                if let Ok(n) = rdma.poll_completions_into(&mut self.rdma_completions_buf, 64) {
                    if n > 0 {
                        self.server.begin_batched_sends();
                        for c in self.rdma_completions_buf.drain(..) {
                            let peer_key = c.peer_key;
                            let request_id = c.request_id;
                            let reply = rdma.complete_rdma_op(c, &*self.fs);
                            if !matches!(
                                reply,
                                shinkansen::rpc::dispatch::HandlerOutcome::Pending
                            ) {
                                self.server.complete_by_key(
                                    peer_key,
                                    request_id,
                                    reply,
                                    now,
                                    &mut self.events_buf,
                                );
                            }
                        }
                        self.server.end_batched_sends();
                    }
                }
            }
            // 2. Flush: attached = the non-blocking path (admit
            //    queued puts, close + submit the staged batch,
            //    harvest, push deferred SQEs).
            self.fs.flush()?;
            // 2b. Flush queued TX replies without polling RX so shutdown
            //     never drains or discards new incoming requests.
            if self.server.has_tx_backlog() {
                let _ = self.server.flush_tx();
            }
            // 3. Reap without serving: foreign completions park on
            //    the ring for their owners (no-op bearers).
            let _ = self.server.bearer_ref_mut().reap_foreign();
            // 4. One submit for the whole round.
            if let Some(ring) = self.server.bearer_ref().shared_ring() {
                if ring.queued() {
                    let _ = ring.submit_at(laneio::enters::LANE_ROUND_SUBMIT);
                }
            }
            // 5. Quiesced?
            #[cfg(feature = "rdma")]
            let rdma_inflight = self
                .rdma_lane
                .as_ref()
                .map_or(0, |r| r.inflight_count());
            #[cfg(not(feature = "rdma"))]
            let rdma_inflight = 0usize;
            let tx_backlog = self.server.has_tx_backlog();
            let quiesced = match self.fs.quiesce() {
                Ok(()) if rdma_inflight == 0 && !tx_backlog => Ok(()),
                Ok(()) if rdma_inflight > 0 => Err(format!("{rdma_inflight} rdma op(s) in flight")),
                Ok(()) => Err("tx backlog not drained".into()),
                Err(what) => Err(what.to_string()),
            };
            match quiesced {
                Ok(()) => {
                    // Enter census at shutdown, next to the device's
                    // counters: what the lane ring paid, per site
                    // (see `laneio::enters`). One line, once.
                    let ring_line = self
                        .server
                        .bearer_ref()
                        .shared_ring()
                        .map(|ring| laneio::enters::json(&ring.enters_snapshot()))
                        .unwrap_or_default();
                    *self.census.lock().expect("lane census lock") = ring_line.clone();
                    eprintln!(
                        "lane {} io_enters: {} | {}",
                        self.lane,
                        ring_line,
                        self.fs.stats_line()
                    );
                    return Ok(());
                }
                Err(what) => {
                    if std::time::Instant::now() >= deadline {
                        return Err(io::Error::other(format!(
                            "lane did not quiesce within 10 s: {what}"
                        )));
                    }
                }
            }
            // 6. Not quiesced: block for the next completion
            //    (device writes wake the lane -- the one-ring
            //    contract at work to the last round).
            let _ = self.server.bearer_ref_mut().wait_for_completion(1_000);
        }
    }
}

fn spawn_lanes_impl<B: FsBackend + ?Sized, T: Bearer + Send + 'static>(
    lanes: u32,
    make_bearer: impl Fn(usize) -> io::Result<(T, SocketAddr)>,
    make_fs: impl Fn(usize) -> io::Result<Arc<B>>,
    trace: Option<Arc<TraceRing>>,
    limits: shinkansen::config::Limits,
) -> io::Result<Vec<Lane>> {
    let mut out = Vec::with_capacity(lanes as usize);
    // Diagnostics are read ONCE, here, not per poll round: an env
    // lookup inside the loop is a PATH search on the hot path.
    let profile = std::env::var_os("SNODE_PROFILE").is_some();
    for lane in 0..lanes as usize {
        let (bearer, local) = make_bearer(lane)?;
        let fs = make_fs(lane)?;
        let stop = Arc::new(AtomicBool::new(false));
        // No signal machinery in-process: a flag nobody sets keeps
        // LaneTask's shape uniform (the SIGUSR1 path is the
        // binary's).
        let dump = Arc::new(AtomicBool::new(false));
        let lane = spawn_lane(
            bearer,
            fs,
            LaneConfig {
                local,
                lane,
                lane_count: 1,
                trace: trace.clone(),
                dump,
                limits: limits.clone(),
                profile,
                stop,
                initial_map_epoch: 0,
                shared_epoch: None,
                metrics: None,
                logger: None,
                #[cfg(feature = "rdma")]
                rdma_lane: None,
            },
        )?;
        println!("lane {} listening on port 0x{:x}", lane.id, lane.port);
        out.push(lane);
    }
    Ok(out)
}

#[cfg(test)]
mod tests;
