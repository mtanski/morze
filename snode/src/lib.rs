//! snode library: chunk storage backends and reactor lane wiring shared by
//! the daemon, benchmark driver, offline checker, and integration tests.
//!
//! Three backends:
//!
//! - `TestFs`: disk-backed (`<dir>/<hex>` per chunk), used by tests.
//! - `MemFs`: in-memory `diskio::FxHashMap<[u8; 16], Bytes>`, used by unit tests.
//! - `ExtentFs` (`extent_fs` module): async sharded extent store (`diskio::LaneExtentStore`).
//!
//! Core ops:
//!
//! - `put_chunk` `0x10`: body `[id: 16 bytes][payload]`. Reply body is `b"ok"`.
//! - `get_chunk` `0x11`: body `[id: 16 bytes]` or `[id: 16 bytes][offset: u64 LE][len: u32 LE]`.
//!   Reply body is the payload bytes; a miss returns `CODE_NOT_FOUND`.
//! - `list_chunks` `0x12`: empty payload or `[cursor: u128 LE][limit: u32 LE]`.
//!   Returns `[count: u32 LE][id: 16 bytes]...` up to 1024 ids per page.

use std::fs;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use diskio::device::IoCounters;
use morze_metrics::{GaugeAgg, GaugeDef, MetricDef};
use shinkansen::reactor::trace;
use shinkansen::reactor::trace::{Ev, TraceRing};

pub mod cluster_caps;
pub mod cnode_ctrl;
pub mod device_guard;
pub mod extent_fs;
pub mod lane;
mod pool_pg_ops;
pub mod pool_table;
pub mod rdma_lane;
pub(crate) mod wire_decode;

#[cfg(test)]
mod pool_tests;
#[cfg(test)]
mod tests;

pub use lane::{
    build_server, build_server_with_limits, fnv1a, lane_for, spawn_lane, spawn_lanes_with,
    spawn_lanes_with_limits, Lane, LaneConfig, SPIN_ROUNDS_AFTER_WORK, STALL_ROUNDS,
};
pub use pool_table::{
    CODE_OFFSET_MISMATCH, CODE_RESOURCE_EXHAUSTED, CODE_SEALED, ENCODING_ID_ANY, OP_POOL_APPEND,
    OP_POOL_DELETE, OP_POOL_GET, OP_POOL_GET_RANGE, OP_POOL_GET_RANGE_VER, OP_POOL_GET_VER,
    OP_POOL_LIST, OP_POOL_LIST_PG, OP_POOL_PUT, OP_POOL_PUT_VER, OP_POOL_RETAG, OP_POOL_SEAL,
    OP_POOL_STAT, RAM_POOL_CAP_BYTES, RAM_POOL_MAX_ENTRIES,
};

/// Shared counter definitions for `snode` lane metrics.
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
    GaugeDef::new(
        "ready",
        "Whether the snode server is ready (1 or 0).",
        GaugeAgg::Max,
    ),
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

/// Wire error code for storage backend I/O failures.
pub const CODE_FS_ERR: u16 = 0x0002;
/// Wire error code for list failures.
pub const CODE_LIST_ERR: u16 = 0x0003;
/// Wire error code for malformed client requests.
pub const CODE_BAD_REQUEST: u16 = 0x0004;

// Operation trace vocabulary (`Ev::Op`).
pub const OP_PUT_ADMIT: u64 = 1;
pub const OP_PUT_DONE: u64 = 2;
pub const OP_PUT_ERR: u64 = 3;
pub const OP_GET_ADMIT: u64 = 4;
pub const OP_GET_FOUND: u64 = 5;
pub const OP_GET_MISSING: u64 = 6;
pub const OP_GET_ERR: u64 = 7;
pub const OP_LIST: u64 = 8;

/// Trace request id for a chunk id: its first 8 bytes as a little-endian `u64`.
pub fn rid_of(id: &[u8; 16]) -> u64 {
    u64::from_le_bytes([
        id[0], id[1], id[2], id[3], id[4], id[5], id[6], id[7],
    ])
}

/// Backend storage for one lane. Accessed exclusively from the single owning
/// lane thread (handlers, completion drain, and flush all execute there).
pub trait FsBackend: Send + Sync + 'static {
    fn put(&self, id: &[u8; 16], body: &[u8]) -> io::Result<()>;
    fn get(&self, id: &[u8; 16]) -> io::Result<Option<Vec<u8>>>;
    fn list(&self) -> io::Result<Vec<[u8; 16]>>;

    /// List up to `limit` pool-0 chunk IDs numerically `>= cursor` in ascending
    /// `u128` order without materializing the full chunk set.
    fn list_page(&self, cursor: u128, limit: usize) -> io::Result<Vec<[u8; 16]>> {
        let mut ids = self.list()?;
        ids.sort_unstable_by_key(|id| u128::from_le_bytes(*id));
        Ok(ids
            .into_iter()
            .filter(|id| u128::from_le_bytes(*id) >= cursor)
            .take(limit)
            .collect())
    }

    /// Whether this backend supports durable pool-scoped chunk RPCs (`0x15..=0x1B`).
    fn supports_durable_pools(&self) -> bool {
        false
    }
    fn pool_put(
        &self,
        _pool_id: u32,
        _id: &[u8; 16],
        _encoding_id: u8,
        _body: &[u8],
    ) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "durable pools unsupported",
        ))
    }
    fn pool_put_versioned(
        &self,
        _pool_id: u32,
        _id: &[u8; 16],
        _version: (u64, u32),
        _encoding_id: u8,
        _body: &[u8],
    ) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "durable pools unsupported",
        ))
    }
    fn pool_chunk_version(&self, _pool_id: u32, _id: &[u8; 16]) -> (u64, u32) {
        (0, 0)
    }
    /// Return the in-memory known byte length of a chunk, if available without
    /// blocking disk I/O.
    fn pool_chunk_len(&self, _pool_id: u32, _id: &[u8; 16]) -> Option<u64> {
        None
    }
    /// O(1) in-memory metadata-only stat returning `Some(((ver_epoch, ver_seq), len))`
    /// without disk I/O, or `Err(code)` when refused/overloaded.
    fn pool_stat(&self, _pool_id: u32, _id: &[u8; 16]) -> Result<Option<((u64, u32), u64)>, u16> {
        Ok(None)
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
    fn pool_list_pg(
        &self,
        _pool_id: u32,
        _pg_id: u64,
        _pg_count: u64,
        _encoding_filter: Option<u8>,
        _cursor: u128,
        _limit: usize,
    ) -> io::Result<Vec<(u128, u8)>> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "durable pools unsupported",
        ))
    }
    fn pool_retag(&self, _pool_id: u32, _id: &[u8; 16], _encoding_id: u8) -> io::Result<bool> {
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

    /// Group-commit flush point called once per lane round.
    fn flush(&self) -> io::Result<()> {
        Ok(())
    }

    /// Strongest durability barrier offered by the backend (used at shutdown).
    fn sync_all(&self) -> io::Result<()> {
        self.flush()
    }

    /// One-line backend counters for profiling diagnostics.
    fn stats_line(&self) -> String {
        String::new()
    }

    /// The lane ring's `io_uring`-enter counters as a JSON object while attached.
    fn io_enters_json(&self) -> String {
        String::new()
    }

    /// Lane-local storage write pressure (`0..=100`).
    fn storage_pressure_pct(&self) -> u8 {
        0
    }

    /// Device-level I/O counters.
    fn io_counters(&self) -> IoCounters {
        IoCounters::default()
    }

    /// Payload counters as `(puts, put_bytes, gets, get_bytes)`.
    fn payload_counters(&self) -> (u64, u64, u64, u64) {
        (0, 0, 0, 0)
    }

    /// Whether this backend stages ops for deferred completion.
    fn pipelined(&self) -> bool {
        false
    }

    fn submit_put(&self, id: [u8; 16], body: &[u8]) -> io::Result<Submit<()>> {
        Ok(Submit::Done(self.put(&id, body)))
    }

    fn submit_put_segments(
        &self,
        id: [u8; 16],
        segments: &[bytes::Bytes],
    ) -> io::Result<Submit<()>> {
        if segments.len() == 1 {
            return self.submit_put(id, &segments[0]);
        }
        let total: usize = segments.iter().map(|s| s.len()).sum();
        let mut buf = Vec::with_capacity(total);
        for s in segments {
            buf.extend_from_slice(s);
        }
        self.submit_put(id, &buf)
    }

    fn submit_get(&self, id: [u8; 16]) -> io::Result<Submit<Option<bytes::Bytes>>> {
        Ok(Submit::Done(self.get(&id).map(|o| o.map(bytes::Bytes::from))))
    }

    fn submit_get_range(
        &self,
        id: [u8; 16],
        offset: u64,
        len: usize,
    ) -> io::Result<Submit<Option<bytes::Bytes>>> {
        Ok(Submit::Done(self.get(&id).map(|opt| {
            opt.map(|data| {
                let start = (offset as usize).min(data.len());
                let end = start.saturating_add(len).min(data.len());
                bytes::Bytes::copy_from_slice(&data[start..end])
            })
        })))
    }

    fn submit_pool_put(
        &self,
        pool_id: u32,
        id: [u8; 16],
        encoding_id: u8,
        body: &[u8],
    ) -> io::Result<Submit<()>> {
        Ok(Submit::Done(self.pool_put(pool_id, &id, encoding_id, body)))
    }

    fn submit_pool_put_segments(
        &self,
        pool_id: u32,
        id: [u8; 16],
        encoding_id: u8,
        segments: &[bytes::Bytes],
    ) -> io::Result<Submit<()>> {
        if segments.len() == 1 {
            return self.submit_pool_put(pool_id, id, encoding_id, &segments[0]);
        }
        let total: usize = segments.iter().map(|s| s.len()).sum();
        let mut buf = Vec::with_capacity(total);
        for s in segments {
            buf.extend_from_slice(s);
        }
        self.submit_pool_put(pool_id, id, encoding_id, &buf)
    }

    fn submit_pool_put_versioned(
        &self,
        pool_id: u32,
        id: [u8; 16],
        version: (u64, u32),
        encoding_id: u8,
        body: &[u8],
    ) -> io::Result<Submit<()>> {
        Ok(Submit::Done(
            self.pool_put_versioned(pool_id, &id, version, encoding_id, body),
        ))
    }

    fn submit_pool_put_segments_versioned(
        &self,
        pool_id: u32,
        id: [u8; 16],
        version: (u64, u32),
        encoding_id: u8,
        segments: &[bytes::Bytes],
    ) -> io::Result<Submit<()>> {
        if segments.len() == 1 {
            return self.submit_pool_put_versioned(
                pool_id,
                id,
                version,
                encoding_id,
                &segments[0],
            );
        }
        let total: usize = segments.iter().map(|s| s.len()).sum();
        let mut buf = Vec::with_capacity(total);
        for s in segments {
            buf.extend_from_slice(s);
        }
        self.submit_pool_put_versioned(pool_id, id, version, encoding_id, &buf)
    }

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

    fn submit_pool_append(
        &self,
        pool_id: u32,
        id: [u8; 16],
        offset: u64,
        body: &[u8],
    ) -> io::Result<Submit<u64>> {
        Ok(Submit::Done(self.pool_append(pool_id, &id, offset, body)))
    }

    fn submit_pool_seal(&self, pool_id: u32, id: [u8; 16]) -> io::Result<Submit<u64>> {
        Ok(Submit::Done(self.pool_seal(pool_id, &id)))
    }

    fn submit_pool_delete(&self, pool_id: u32, id: [u8; 16]) -> io::Result<Submit<bool>> {
        Ok(Submit::Done(self.pool_delete(pool_id, &id)))
    }

    fn submit_pool_retag(
        &self,
        pool_id: u32,
        id: [u8; 16],
        encoding_id: u8,
    ) -> io::Result<Submit<bool>> {
        Ok(Submit::Done(self.pool_retag(pool_id, &id, encoding_id)))
    }

    fn register_completion(
        &self,
        _ticket: u64,
        _peer_key: u64,
        _request_id: u64,
        _reply: PendingReply,
    ) {
    }

    fn drain_completions(
        &self,
    ) -> Vec<(u64, u64, shinkansen::rpc::dispatch::HandlerOutcome)> {
        Vec::new()
    }

    fn drain_completions_into(
        &self,
        out: &mut Vec<(u64, u64, shinkansen::rpc::dispatch::HandlerOutcome)>,
    ) {
        out.extend(self.drain_completions());
    }

    fn has_completions(&self) -> bool {
        false
    }

    fn tickets_in_flight(&self) -> u64 {
        0
    }

    fn attach_lane(&self, _ring: Arc<laneio::Ring>) -> io::Result<()> {
        Ok(())
    }

    fn detach_lane(&self) -> io::Result<()> {
        Ok(())
    }

    fn lane_attached(&self) -> bool {
        false
    }

    fn attached_refusals(&self) -> u64 {
        0
    }

    fn quiesce(&self) -> io::Result<()> {
        Ok(())
    }

    /// Arm any backend wakeup doorbell before the lane blocks in `io_uring_enter`.
    /// Returns `Ok(false)` if work is already available and the caller must not park.
    fn prepare_park(&self) -> io::Result<bool> {
        Ok(true)
    }

    /// Disarm sleep state and drain wakeup grants after returning from park.
    fn finish_park(&self) {}

    /// Fail all parked requests immediately after a non-retryable flush error.
    fn fail_parked_on_flush_error(&self, _err: &io::Error) {}
}

/// Outcome of a `submit_*` call.
pub enum Submit<T> {
    Ticket(u64),
    Done(io::Result<T>),
    Refused(u16),
}

/// Finished pipelined ticket result passed to [`PendingReply::into_outcome`].
pub enum TicketOutcome {
    Put(io::Result<()>),
    Get(io::Result<Option<bytes::Bytes>>),
    WriteLen(io::Result<u64>),
}

/// Inline completion reply builder avoiding per-op heap closures.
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
    GetVersioned {
        id: [u8; 16],
        version: (u64, u32),
        trace: Option<Arc<TraceRing>>,
    },
    PoolPut,
    PoolAppend,
    PoolSeal,
    PoolDelete,
    PoolRetag,
    RdmaGet {
        lane: Arc<dyn rdma_lane::RdmaGetSink>,
        op: u8,
        peer_key: u64,
        request_id: u64,
        desc: morze_rdma::wire::RdmaDesc,
        version: (u64, u32),
        shard_mode: rdma_lane::ShardReadMode,
    },
    RdmaShardHeaderCheck {
        lane: Arc<dyn rdma_lane::RdmaGetSink>,
        pool_id: u32,
        chunk_id: [u8; 16],
        payload_offset: u64,
        expected_k: u8,
        expected_m: u8,
        expected_shard_idx: u8,
        peer_key: u64,
        request_id: u64,
        desc: morze_rdma::wire::RdmaDesc,
        version: (u64, u32),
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
                        trace!(t, Ev::Op, rid_of(&id), OP_PUT_ERR, CODE_FS_ERR as u64);
                    }
                    HandlerOutcome::Reply(Reply::err_owned(CODE_FS_ERR, format!("put failed: {e}")))
                }
                _ => HandlerOutcome::Reply(Reply::err_owned(
                    CODE_FS_ERR,
                    "put failed: outcome kind mismatch".to_string(),
                )),
            },
            Self::Get { id, trace } => get_outcome(&trace, &id, outcome),
            Self::GetVersioned { id, version, trace } => {
                get_versioned_outcome(&trace, &id, version, outcome)
            }
            Self::PoolPut => match outcome {
                TicketOutcome::Put(Ok(())) | TicketOutcome::WriteLen(Ok(_)) => {
                    HandlerOutcome::Reply(Reply::ok_bytes(bytes::Bytes::from_static(b"ok")))
                }
                TicketOutcome::Put(Err(e)) | TicketOutcome::WriteLen(Err(e)) => {
                    HandlerOutcome::Reply(Reply::err_owned(
                        CODE_FS_ERR,
                        format!("pool_put failed: {e}"),
                    ))
                }
                _ => HandlerOutcome::Reply(Reply::err_owned(
                    CODE_FS_ERR,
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
                    CODE_FS_ERR,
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
                    CODE_FS_ERR,
                    format!("pool_seal failed: {e}"),
                )),
                _ => HandlerOutcome::Reply(Reply::err_owned(
                    CODE_FS_ERR,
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
                    CODE_FS_ERR,
                    format!("pool_delete failed: {e}"),
                )),
                _ => HandlerOutcome::Reply(Reply::err_owned(
                    CODE_FS_ERR,
                    "pool_delete failed: outcome kind mismatch".to_string(),
                )),
            },
            Self::PoolRetag => match outcome {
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
                    CODE_FS_ERR,
                    format!("pool_retag failed: {e}"),
                )),
                _ => HandlerOutcome::Reply(Reply::err_owned(
                    CODE_FS_ERR,
                    "pool_retag failed: outcome kind mismatch".to_string(),
                )),
            },
            Self::RdmaGet {
                lane,
                op,
                peer_key,
                request_id,
                desc,
                version,
                shard_mode,
            } => lane.complete_get_rdma(
                op,
                peer_key,
                request_id,
                desc,
                version,
                shard_mode,
                outcome,
            ),
            Self::RdmaShardHeaderCheck { .. } => HandlerOutcome::Reply(Reply::err_owned(
                CODE_FS_ERR,
                "RdmaShardHeaderCheck must be resolved by ExtentFs::pump_completions".to_string(),
            )),
        }
    }
}

#[derive(Default)]
struct PayloadCounters {
    puts: u64,
    put_bytes: u64,
    gets: u64,
    get_bytes: u64,
}

/// Disk-backed test filesystem: one file per 16-byte lowercase hex chunk id.
pub struct TestFs {
    dir: PathBuf,
    counters: reactor::LaneCell<PayloadCounters>,
}

impl TestFs {
    pub fn new(dir: PathBuf) -> io::Result<Self> {
        fs::create_dir_all(&dir)?;
        Ok(Self {
            dir,
            counters: reactor::LaneCell::new(PayloadCounters::default()),
        })
    }

    pub fn dir(&self) -> &PathBuf {
        &self.dir
    }
}

impl FsBackend for TestFs {
    fn put(&self, id: &[u8; 16], body: &[u8]) -> io::Result<()> {
        fs::write(self.dir.join(hex_of(id)), body)?;
        self.counters.with_mut(|c| {
            c.puts = c.puts.wrapping_add(1);
            c.put_bytes = c.put_bytes.wrapping_add(body.len() as u64);
        });
        Ok(())
    }

    fn get(&self, id: &[u8; 16]) -> io::Result<Option<Vec<u8>>> {
        let res = match fs::read(self.dir.join(hex_of(id))) {
            Ok(data) => Some(data),
            Err(e) if e.kind() == io::ErrorKind::NotFound => None,
            Err(e) => return Err(e),
        };
        self.counters.with_mut(|c| {
            c.gets = c.gets.wrapping_add(1);
            if let Some(ref v) = res {
                c.get_bytes = c.get_bytes.wrapping_add(v.len() as u64);
            }
        });
        Ok(res)
    }

    fn payload_counters(&self) -> (u64, u64, u64, u64) {
        self.counters
            .with(|c| (c.puts, c.put_bytes, c.gets, c.get_bytes))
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

struct MemFsInner {
    map: diskio::FxHashMap<[u8; 16], bytes::Bytes>,
    ordered: std::collections::BTreeSet<u128>,
}

/// In-memory backend for unit tests.
pub struct MemFs {
    cells: reactor::LaneCell<MemFsInner>,
    puts: AtomicU64,
    put_bytes: AtomicU64,
    gets: AtomicU64,
    get_bytes: AtomicU64,
}

impl MemFs {
    pub fn new() -> Self {
        Self {
            cells: reactor::LaneCell::new(MemFsInner {
                map: diskio::FxHashMap::default(),
                ordered: std::collections::BTreeSet::new(),
            }),
            puts: AtomicU64::new(0),
            put_bytes: AtomicU64::new(0),
            gets: AtomicU64::new(0),
            get_bytes: AtomicU64::new(0),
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
        self.cells.with_mut(|inner| {
            inner.map.insert(*id, bytes::Bytes::copy_from_slice(body));
            inner.ordered.insert(u128::from_le_bytes(*id));
        });
        self.puts.fetch_add(1, Ordering::Relaxed);
        self.put_bytes
            .fetch_add(body.len() as u64, Ordering::Relaxed);
        Ok(())
    }

    fn get(&self, id: &[u8; 16]) -> io::Result<Option<Vec<u8>>> {
        let res = self.cells.with(|inner| inner.map.get(id).map(|b| b.to_vec()));
        self.gets.fetch_add(1, Ordering::Relaxed);
        if let Some(ref v) = res {
            self.get_bytes.fetch_add(v.len() as u64, Ordering::Relaxed);
        }
        Ok(res)
    }

    fn submit_get(&self, id: [u8; 16]) -> io::Result<Submit<Option<bytes::Bytes>>> {
        let res = self.cells.with(|inner| inner.map.get(&id).cloned());
        self.gets.fetch_add(1, Ordering::Relaxed);
        if let Some(ref b) = res {
            self.get_bytes.fetch_add(b.len() as u64, Ordering::Relaxed);
        }
        Ok(Submit::Done(Ok(res)))
    }

    fn submit_get_range(
        &self,
        id: [u8; 16],
        offset: u64,
        len: usize,
    ) -> io::Result<Submit<Option<bytes::Bytes>>> {
        let res = self.cells.with(|inner| {
            inner.map.get(&id).map(|b| {
                let start = (offset as usize).min(b.len());
                let end = start.saturating_add(len).min(b.len());
                b.slice(start..end)
            })
        });
        self.gets.fetch_add(1, Ordering::Relaxed);
        if let Some(ref b) = res {
            self.get_bytes.fetch_add(b.len() as u64, Ordering::Relaxed);
        }
        Ok(Submit::Done(Ok(res)))
    }

    fn list(&self) -> io::Result<Vec<[u8; 16]>> {
        Ok(self.cells.with(|inner| {
            inner
                .ordered
                .iter()
                .copied()
                .map(u128::to_le_bytes)
                .collect()
        }))
    }

    fn list_page(&self, cursor: u128, limit: usize) -> io::Result<Vec<[u8; 16]>> {
        Ok(self.cells.with(|inner| {
            inner
                .ordered
                .range(cursor..=u128::MAX)
                .take(limit)
                .copied()
                .map(u128::to_le_bytes)
                .collect()
        }))
    }

    fn payload_counters(&self) -> (u64, u64, u64, u64) {
        (
            self.puts.load(Ordering::Relaxed),
            self.put_bytes.load(Ordering::Relaxed),
            self.gets.load(Ordering::Relaxed),
            self.get_bytes.load(Ordering::Relaxed),
        )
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

/// Map a get outcome to its handler outcome, splitting bodies larger than
/// `UNIT_BYTES` into streamed zero-copy slices.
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
                trace!(t, Ev::Op, rid_of(id), OP_GET_ERR, CODE_FS_ERR as u64);
            }
            HandlerOutcome::Reply(Reply::err_owned(CODE_FS_ERR, format!("get failed: {e}")))
        }
        _ => HandlerOutcome::Reply(Reply::err_owned(
            CODE_FS_ERR,
            "get failed: outcome kind mismatch".to_string(),
        )),
    }
}

/// Map a versioned get outcome to its handler outcome, prepending the 12-byte
/// `[ver_epoch: u64 LE][ver_seq: u32 LE]` header on the wire reply only.
pub(crate) fn get_versioned_outcome(
    trace: &Option<Arc<TraceRing>>,
    id: &[u8; 16],
    version: (u64, u32),
    outcome: TicketOutcome,
) -> shinkansen::rpc::dispatch::HandlerOutcome {
    use shinkansen::rpc::dispatch::{HandlerOutcome, Reply};
    match outcome {
        TicketOutcome::Get(Ok(Some(payload))) => {
            if let Some(t) = trace {
                trace!(t, Ev::Op, rid_of(id), OP_GET_FOUND, payload.len() as u64);
            }
            let fb = shinkansen::config::UNIT_BYTES;
            let mut framed = Vec::with_capacity(12 + payload.len());
            framed.extend_from_slice(&version.0.to_le_bytes());
            framed.extend_from_slice(&version.1.to_le_bytes());
            framed.extend_from_slice(&payload);
            let mut rest = bytes::Bytes::from(framed);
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
        other => get_outcome(trace, id, other),
    }
}
