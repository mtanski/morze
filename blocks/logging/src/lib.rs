//! Shared-nothing, non-blocking structured debug logger for morze lanes.
//!
//! Each lane owns a [`LaneLogger`] backed by a lock-free `rtrb` SPSC ring.
//! The hot path performs a single relaxed atomic level check, builds a
//! fixed-size [`LogEvent`] on the stack with zero heap allocations, and
//! pushes it non-blockingly into the lane's ring. A dedicated background
//! thread (`morze-log-writer`) drains all lane rings, appends events to a
//! bounded in-memory flight recorder for cold `/debug/logs` inspection, and
//! writes single-line ASCII KV or JSON output.

use std::collections::VecDeque;
use std::fs::OpenOptions;
use std::io::{self, BufWriter, Write};
use std::path::PathBuf;
use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicU64, AtomicU8, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, OnceLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use rtrb::{Consumer, Producer, RingBuffer};
use serde::Serialize;

/// Maximum message payload size in bytes stored inline inside a [`LogEvent`].
pub const LOG_MSG_CAP: usize = 96;

/// Default per-lane ring buffer capacity in events.
pub const DEFAULT_RING_CAP_PER_LANE: usize = 4096;

/// Default in-memory flight recorder capacity in events.
pub const DEFAULT_FLIGHT_RECORDER_CAP: usize = 1024;

/// Default background writer flush interval.
pub const DEFAULT_FLUSH_INTERVAL: Duration = Duration::from_millis(50);

// Subsystem / event tags.
pub const TAG_RPC: u16 = 1;
pub const TAG_SLOW_QUERY: u16 = 2;
pub const TAG_SPLIT: u16 = 3;
pub const TAG_FAILOVER: u16 = 4;
pub const TAG_SEAL: u16 = 5;
pub const TAG_COMPACT: u16 = 6;
pub const TAG_OUTBOX: u16 = 7;
pub const TAG_GC: u16 = 8;
pub const TAG_AUTH: u16 = 9;
pub const TAG_LEASE: u16 = 10;
pub const TAG_LIFECYCLE: u16 = 11;
pub const TAG_SYSTEM: u16 = 12;

/// Return the canonical ASCII name for a subsystem/event tag.
#[inline]
pub const fn tag_name(tag: u16) -> &'static str {
    match tag {
        TAG_RPC => "rpc",
        TAG_SLOW_QUERY => "slow_query",
        TAG_SPLIT => "split",
        TAG_FAILOVER => "failover",
        TAG_SEAL => "seal",
        TAG_COMPACT => "compact",
        TAG_OUTBOX => "outbox",
        TAG_GC => "gc",
        TAG_AUTH => "auth",
        TAG_LEASE => "lease",
        TAG_LIFECYCLE => "lifecycle",
        TAG_SYSTEM => "system",
        _ => "unknown",
    }
}

/// Severity filter level.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum LogLevel {
    Off = 0,
    Error = 1,
    Warn = 2,
    Info = 3,
    Debug = 4,
    Trace = 5,
}

impl LogLevel {
    /// Parse a log level string case-insensitively (trims surrounding ASCII whitespace).
    pub fn parse_level(s: &str) -> Option<Self> {
        let trimmed = s.trim();
        if trimmed.eq_ignore_ascii_case("off") {
            Some(Self::Off)
        } else if trimmed.eq_ignore_ascii_case("error") {
            Some(Self::Error)
        } else if trimmed.eq_ignore_ascii_case("warn") || trimmed.eq_ignore_ascii_case("warning") {
            Some(Self::Warn)
        } else if trimmed.eq_ignore_ascii_case("info") {
            Some(Self::Info)
        } else if trimmed.eq_ignore_ascii_case("debug") {
            Some(Self::Debug)
        } else if trimmed.eq_ignore_ascii_case("trace") {
            Some(Self::Trace)
        } else {
            None
        }
    }

    /// Convert a raw `u8` back into a [`LogLevel`], mapping unknown values to [`LogLevel::Off`].
    #[inline]
    pub const fn from_u8(v: u8) -> Self {
        match v {
            0 => Self::Off,
            1 => Self::Error,
            2 => Self::Warn,
            3 => Self::Info,
            4 => Self::Debug,
            5 => Self::Trace,
            _ => Self::Off,
        }
    }

    /// Return the lowercase ASCII label for this level.
    #[inline]
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Error => "error",
            Self::Warn => "warn",
            Self::Info => "info",
            Self::Debug => "debug",
            Self::Trace => "trace",
        }
    }
}

/// Output wire format for formatted log lines.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogFormat {
    Kv,
    Json,
}

/// Fluent, zero-allocation builder for the structured fields of a [`LogEvent`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LogFields<'a> {
    pub req_id: u64,
    pub shard_id: u64,
    pub code: i64,
    pub latency_us: u64,
    pub msg: &'a [u8],
}

impl<'a> LogFields<'a> {
    #[inline]
    pub const fn new() -> Self {
        Self {
            req_id: 0,
            shard_id: 0,
            code: 0,
            latency_us: 0,
            msg: b"",
        }
    }

    #[inline]
    pub const fn req_id(mut self, req_id: u64) -> Self {
        self.req_id = req_id;
        self
    }

    #[inline]
    pub const fn shard_id(mut self, shard_id: u64) -> Self {
        self.shard_id = shard_id;
        self
    }

    #[inline]
    pub const fn code(mut self, code: i64) -> Self {
        self.code = code;
        self
    }

    #[inline]
    pub const fn latency_us(mut self, latency_us: u64) -> Self {
        self.latency_us = latency_us;
        self
    }

    #[inline]
    pub const fn msg(mut self, msg: &'a str) -> Self {
        self.msg = msg.as_bytes();
        self
    }

    #[inline]
    pub const fn msg_bytes(mut self, msg: &'a [u8]) -> Self {
        self.msg = msg;
        self
    }
}

/// Fixed-size, zero-allocation log event passed across lane SPSC rings.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogEvent {
    pub ts_us: u64,
    pub req_id: u64,
    pub shard_id: u64,
    pub code: i64,
    pub latency_us: u64,
    pub lane_id: u16,
    pub tag: u16,
    pub level: LogLevel,
    pub msg_len: u8,
    pub msg: [u8; LOG_MSG_CAP],
}

impl LogEvent {
    /// Construct a new fixed-size event, truncating `msg` to [`LOG_MSG_CAP`] bytes.
    #[allow(clippy::too_many_arguments)]
    #[inline]
    pub fn new(
        ts_us: u64,
        level: LogLevel,
        lane_id: u16,
        tag: u16,
        req_id: u64,
        shard_id: u64,
        code: i64,
        latency_us: u64,
        msg: impl AsRef<[u8]>,
    ) -> Self {
        let src = msg.as_ref();
        let len = src.len().min(LOG_MSG_CAP);
        let mut buf = [0u8; LOG_MSG_CAP];
        buf[..len].copy_from_slice(&src[..len]);
        Self {
            ts_us,
            req_id,
            shard_id,
            code,
            latency_us,
            lane_id,
            tag,
            level,
            msg_len: len as u8,
            msg: buf,
        }
    }

    /// Construct a new fixed-size event from a fluent [`LogFields`] builder.
    #[inline]
    pub fn from_fields(
        ts_us: u64,
        level: LogLevel,
        lane_id: u16,
        tag: u16,
        fields: LogFields<'_>,
    ) -> Self {
        Self::new(
            ts_us,
            level,
            lane_id,
            tag,
            fields.req_id,
            fields.shard_id,
            fields.code,
            fields.latency_us,
            fields.msg,
        )
    }

    /// Return the populated message slice.
    #[inline]
    pub fn msg_bytes(&self) -> &[u8] {
        let len = (self.msg_len as usize).min(LOG_MSG_CAP);
        &self.msg[..len]
    }

    /// Format this event as a single-line ASCII line into `out`.
    pub fn format_into(&self, format: LogFormat, out: &mut Vec<u8>) {
        match format {
            LogFormat::Kv => self.format_kv_into(out),
            LogFormat::Json => self.format_json_into(out),
        }
    }

    /// Format this event as a single-line ASCII key-value record ending with `\n`.
    pub fn format_kv_into(&self, out: &mut Vec<u8>) {
        let mut int_buf = itoa::Buffer::new();
        out.extend_from_slice(b"ts_us=");
        out.extend_from_slice(int_buf.format(self.ts_us).as_bytes());
        out.extend_from_slice(b" level=");
        out.extend_from_slice(self.level.as_str().as_bytes());
        out.extend_from_slice(b" lane=");
        out.extend_from_slice(int_buf.format(self.lane_id).as_bytes());
        out.extend_from_slice(b" tag=");
        out.extend_from_slice(tag_name(self.tag).as_bytes());
        out.extend_from_slice(b" req_id=");
        out.extend_from_slice(int_buf.format(self.req_id).as_bytes());
        out.extend_from_slice(b" shard_id=");
        out.extend_from_slice(int_buf.format(self.shard_id).as_bytes());
        out.extend_from_slice(b" code=");
        out.extend_from_slice(int_buf.format(self.code).as_bytes());
        out.extend_from_slice(b" latency_us=");
        out.extend_from_slice(int_buf.format(self.latency_us).as_bytes());
        out.extend_from_slice(b" msg=\"");
        push_escaped_ascii(out, self.msg_bytes());
        out.extend_from_slice(b"\"\n");
    }

    /// Format this event as a single-line ASCII JSON object ending with `\n`.
    pub fn format_json_into(&self, out: &mut Vec<u8>) {
        #[derive(Serialize)]
        struct JsonLogRecord<'a> {
            ts_us: u64,
            level: &'static str,
            lane: u16,
            tag: &'static str,
            req_id: u64,
            shard_id: u64,
            code: i64,
            latency_us: u64,
            msg: &'a str,
        }

        let mut msg_buf = [0u8; LOG_MSG_CAP];
        let msg_len = sanitize_ascii_for_json(self.msg_bytes(), &mut msg_buf);
        // Every byte in `msg_buf[..msg_len]` is strictly ASCII (<= 0x7e).
        let msg = std::str::from_utf8(&msg_buf[..msg_len]).expect("sanitized ASCII is valid UTF-8");
        let rec = JsonLogRecord {
            ts_us: self.ts_us,
            level: self.level.as_str(),
            lane: self.lane_id,
            tag: tag_name(self.tag),
            req_id: self.req_id,
            shard_id: self.shard_id,
            code: self.code,
            latency_us: self.latency_us,
            msg,
        };
        serde_json::to_writer(&mut *out, &rec).expect("writing JSON log record into Vec");
        out.push(b'\n');
    }
}

#[repr(align(64))]
struct PaddedAtomicU8(AtomicU8);

impl PaddedAtomicU8 {
    fn new(v: u8) -> Self {
        Self(AtomicU8::new(v))
    }
}

#[repr(align(64))]
struct PaddedAtomicU64(AtomicU64);

impl PaddedAtomicU64 {
    fn new(v: u64) -> Self {
        Self(AtomicU64::new(v))
    }
}

/// Shared runtime logger control state.
///
/// Lane threads read `level` with `Ordering::Relaxed` and write only their own
/// cache-line-aligned dropped counter slot on ring-full drops or `flush_dropped()`.
/// `level` lives on its own 64-byte cache line so background writer updates to
/// `written_total` / `write_errors` never false-share with `lane.enabled()`.
pub struct LogControl {
    level: PaddedAtomicU8,
    dropped_per_lane: Box<[PaddedAtomicU64]>,
    drained_total: AtomicU64,
    written_total: AtomicU64,
    write_errors: AtomicU64,
}

impl LogControl {
    /// Create a new control block with the given initial level and lane count.
    pub fn new(level: LogLevel, num_lanes: usize) -> Self {
        let slots = (0..num_lanes)
            .map(|_| PaddedAtomicU64::new(0))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            level: PaddedAtomicU8::new(level as u8),
            dropped_per_lane: slots,
            drained_total: AtomicU64::new(0),
            written_total: AtomicU64::new(0),
            write_errors: AtomicU64::new(0),
        }
    }

    /// Read the active runtime log level.
    #[inline]
    pub fn get_level(&self) -> LogLevel {
        LogLevel::from_u8(self.level.0.load(Ordering::Relaxed))
    }

    /// Update the active runtime log level immediately.
    #[inline]
    pub fn set_level(&self, level: LogLevel) {
        self.level.0.store(level as u8, Ordering::Relaxed);
    }

    /// Return whether `level` passes the current runtime gate.
    #[inline]
    pub fn enabled(&self, level: LogLevel) -> bool {
        let cur = self.level.0.load(Ordering::Relaxed);
        let lvl = level as u8;
        lvl != LogLevel::Off as u8 && lvl <= cur
    }

    /// Return the sum of dropped events published by all lanes.
    pub fn dropped_count(&self) -> u64 {
        self.dropped_per_lane
            .iter()
            .map(|s| s.0.load(Ordering::Relaxed))
            .fold(0u64, u64::saturating_add)
    }

    /// Return the total number of events drained by the background writer.
    #[inline]
    pub fn drained_count(&self) -> u64 {
        self.drained_total.load(Ordering::Relaxed)
    }

    /// Return the total number of events written by the background writer.
    #[inline]
    pub fn written_count(&self) -> u64 {
        self.written_total.load(Ordering::Relaxed)
    }

    /// Return the number of failed background output write or flush operations.
    #[inline]
    pub fn write_error_count(&self) -> u64 {
        self.write_errors.load(Ordering::Relaxed)
    }

    #[inline]
    fn store_lane_dropped(&self, lane_idx: usize, count: u64) {
        if let Some(slot) = self.dropped_per_lane.get(lane_idx) {
            slot.0.store(count, Ordering::Relaxed);
        }
    }

    #[inline]
    fn add_drained(&self, n: u64) {
        self.drained_total.fetch_add(n, Ordering::Relaxed);
    }

    #[inline]
    fn add_written(&self, n: u64) {
        self.written_total.fetch_add(n, Ordering::Relaxed);
    }

    #[inline]
    fn add_write_error(&self) {
        self.write_errors.fetch_add(1, Ordering::Relaxed);
    }
}

/// Per-lane, single-producer, non-blocking logger handle.
///
/// Owned exclusively by one lane thread. Never allocates, never blocks, never
/// calls `eprintln!`, and never performs syscalls.
pub struct LaneLogger {
    lane_id: u16,
    lane_idx: usize,
    producer: Producer<LogEvent>,
    control: Arc<LogControl>,
    dropped_local: u64,
    dropped_published: u64,
}

impl LaneLogger {
    /// Return this logger's lane identifier.
    #[inline]
    pub fn lane_id(&self) -> u16 {
        self.lane_id
    }

    /// Return whether `level` is currently enabled (single relaxed atomic load).
    #[inline]
    pub fn enabled(&self, level: LogLevel) -> bool {
        self.control.enabled(level)
    }

    /// Emit a structured log event if `level` is enabled.
    ///
    /// If the lane's SPSC ring is full, increments the lane-local drop counter
    /// and returns immediately without blocking or allocating.
    #[allow(clippy::too_many_arguments)]
    #[inline]
    pub fn log(
        &mut self,
        ts_us: u64,
        level: LogLevel,
        tag: u16,
        req_id: u64,
        shard_id: u64,
        code: i64,
        latency_us: u64,
        msg: &str,
    ) {
        if !self.enabled(level) {
            return;
        }
        let ev = LogEvent::new(
            ts_us,
            level,
            self.lane_id,
            tag,
            req_id,
            shard_id,
            code,
            latency_us,
            msg,
        );
        if self.producer.push(ev).is_err() {
            self.record_drop();
        }
    }

    /// Emit a structured log event built with [`LogFields`] if `level` is enabled.
    #[inline]
    pub fn log_fields(&mut self, ts_us: u64, level: LogLevel, tag: u16, fields: LogFields<'_>) {
        if !self.enabled(level) {
            return;
        }
        let ev = LogEvent::from_fields(ts_us, level, self.lane_id, tag, fields);
        if self.producer.push(ev).is_err() {
            self.record_drop();
        }
    }

    #[inline]
    pub fn error_fields(&mut self, ts_us: u64, tag: u16, fields: LogFields<'_>) {
        self.log_fields(ts_us, LogLevel::Error, tag, fields);
    }

    #[inline]
    pub fn warn_fields(&mut self, ts_us: u64, tag: u16, fields: LogFields<'_>) {
        self.log_fields(ts_us, LogLevel::Warn, tag, fields);
    }

    #[inline]
    pub fn info_fields(&mut self, ts_us: u64, tag: u16, fields: LogFields<'_>) {
        self.log_fields(ts_us, LogLevel::Info, tag, fields);
    }

    #[inline]
    pub fn debug_fields(&mut self, ts_us: u64, tag: u16, fields: LogFields<'_>) {
        self.log_fields(ts_us, LogLevel::Debug, tag, fields);
    }

    #[inline]
    pub fn trace_fields(&mut self, ts_us: u64, tag: u16, fields: LogFields<'_>) {
        self.log_fields(ts_us, LogLevel::Trace, tag, fields);
    }

    /// Emit a pre-built [`LogEvent`] if its level is enabled.
    #[inline]
    pub fn log_event(&mut self, ev: LogEvent) {
        if !self.enabled(ev.level) {
            return;
        }
        if self.producer.push(ev).is_err() {
            self.record_drop();
        }
    }

    #[cold]
    #[inline(never)]
    fn record_drop(&mut self) {
        self.dropped_local = self.dropped_local.saturating_add(1);
        self.control
            .store_lane_dropped(self.lane_idx, self.dropped_local);
        self.dropped_published = self.dropped_local;
    }

    /// Return the lane-local dropped event count (including unpublished drops).
    #[inline]
    pub fn dropped_local(&self) -> u64 {
        self.dropped_local
    }

    /// Publish this lane's dropped event counter to its dedicated cache-line slot.
    /// Intended to be called once per reactor round.
    #[inline]
    pub fn flush_dropped(&mut self) {
        if self.dropped_local != self.dropped_published {
            self.control
                .store_lane_dropped(self.lane_idx, self.dropped_local);
            self.dropped_published = self.dropped_local;
        }
    }

    #[allow(clippy::too_many_arguments)]
    #[inline]
    pub fn error(
        &mut self,
        ts_us: u64,
        tag: u16,
        req_id: u64,
        shard_id: u64,
        code: i64,
        latency_us: u64,
        msg: &str,
    ) {
        self.log(
            ts_us,
            LogLevel::Error,
            tag,
            req_id,
            shard_id,
            code,
            latency_us,
            msg,
        );
    }

    #[allow(clippy::too_many_arguments)]
    #[inline]
    pub fn warn(
        &mut self,
        ts_us: u64,
        tag: u16,
        req_id: u64,
        shard_id: u64,
        code: i64,
        latency_us: u64,
        msg: &str,
    ) {
        self.log(
            ts_us,
            LogLevel::Warn,
            tag,
            req_id,
            shard_id,
            code,
            latency_us,
            msg,
        );
    }

    #[allow(clippy::too_many_arguments)]
    #[inline]
    pub fn info(
        &mut self,
        ts_us: u64,
        tag: u16,
        req_id: u64,
        shard_id: u64,
        code: i64,
        latency_us: u64,
        msg: &str,
    ) {
        self.log(
            ts_us,
            LogLevel::Info,
            tag,
            req_id,
            shard_id,
            code,
            latency_us,
            msg,
        );
    }

    #[allow(clippy::too_many_arguments)]
    #[inline]
    pub fn debug(
        &mut self,
        ts_us: u64,
        tag: u16,
        req_id: u64,
        shard_id: u64,
        code: i64,
        latency_us: u64,
        msg: &str,
    ) {
        self.log(
            ts_us,
            LogLevel::Debug,
            tag,
            req_id,
            shard_id,
            code,
            latency_us,
            msg,
        );
    }

    #[allow(clippy::too_many_arguments)]
    #[inline]
    pub fn trace(
        &mut self,
        ts_us: u64,
        tag: u16,
        req_id: u64,
        shard_id: u64,
        code: i64,
        latency_us: u64,
        msg: &str,
    ) {
        self.log(
            ts_us,
            LogLevel::Trace,
            tag,
            req_id,
            shard_id,
            code,
            latency_us,
            msg,
        );
    }
}

impl Drop for LaneLogger {
    fn drop(&mut self) {
        self.flush_dropped();
    }
}

/// Destination for formatted background writer output.
pub enum LogOutput {
    Stderr,
    File(PathBuf),
    Custom(Box<dyn Write + Send>),
    None,
}

/// Configuration for [`LoggerSystem::start`].
pub struct LoggerConfig {
    pub num_lanes: usize,
    pub ring_cap_per_lane: usize,
    pub level: LogLevel,
    pub format: LogFormat,
    pub output: LogOutput,
    pub flush_interval: Duration,
    pub flight_recorder_cap: usize,
}

impl Default for LoggerConfig {
    fn default() -> Self {
        Self {
            num_lanes: 1,
            ring_cap_per_lane: DEFAULT_RING_CAP_PER_LANE,
            level: LogLevel::Info,
            format: LogFormat::Kv,
            output: LogOutput::Stderr,
            flush_interval: DEFAULT_FLUSH_INTERVAL,
            flight_recorder_cap: DEFAULT_FLIGHT_RECORDER_CAP,
        }
    }
}

struct FlightRecorder {
    cap: usize,
    events: VecDeque<LogEvent>,
}

impl FlightRecorder {
    fn new(cap: usize) -> Self {
        Self {
            cap,
            events: VecDeque::with_capacity(cap.min(4096)),
        }
    }

    fn push_batch(&mut self, batch: &[LogEvent]) {
        if self.cap == 0 || batch.is_empty() {
            return;
        }
        if batch.len() >= self.cap {
            self.events.clear();
            let start = batch.len() - self.cap;
            for ev in &batch[start..] {
                self.events.push_back(*ev);
            }
            return;
        }
        let overflow = (self.events.len() + batch.len()).saturating_sub(self.cap);
        for _ in 0..overflow {
            self.events.pop_front();
        }
        for ev in batch {
            self.events.push_back(*ev);
        }
    }

    fn dump(&self, max_events: usize, format: LogFormat) -> String {
        if max_events == 0 || self.events.is_empty() {
            return String::new();
        }
        let count = max_events.min(self.events.len());
        let skip = self.events.len() - count;
        let mut out = Vec::with_capacity(count.saturating_mul(160));
        for ev in self.events.iter().skip(skip) {
            ev.format_into(format, &mut out);
        }
        // Formatting guarantees strictly valid single-line ASCII.
        String::from_utf8(out).expect("formatted log output must be valid ASCII")
    }
}

const MAX_INFLIGHT_DUMPS: usize = 32;
const DUMP_CLOSED: *mut DumpNode = ptr::without_provenance_mut(1);

struct DumpNode {
    max_events: usize,
    format: LogFormat,
    reply_tx: mpsc::SyncSender<String>,
    next: *mut DumpNode,
}

const _: () = assert!(std::mem::align_of::<DumpNode>() >= 2);

struct InFlightGuard<'a>(&'a AtomicUsize);

impl Drop for InFlightGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

enum DumpPush {
    Pushed,
    Closed,
}

struct DumpQueue {
    head: AtomicPtr<DumpNode>,
    in_flight: AtomicUsize,
    final_fr: OnceLock<FlightRecorder>,
}

// SAFETY: Each `DumpNode` is heap-allocated uniquely by one caller and
// transferred atomically through `head` to the single background writer
// thread. All `DumpNode` fields (`usize`, `LogFormat`, `SyncSender<String>`)
// are `Send`, and `next` is written only before publication and read only
// after an exclusive `head.swap`. `FlightRecorder` is `Send + Sync`.
unsafe impl Send for DumpQueue {}
unsafe impl Sync for DumpQueue {}

impl DumpQueue {
    fn new() -> Self {
        Self {
            head: AtomicPtr::new(ptr::null_mut()),
            in_flight: AtomicUsize::new(0),
            final_fr: OnceLock::new(),
        }
    }

    fn try_acquire(&self) -> Option<InFlightGuard<'_>> {
        let mut cur = self.in_flight.load(Ordering::Relaxed);
        loop {
            if cur >= MAX_INFLIGHT_DUMPS {
                return None;
            }
            match self.in_flight.compare_exchange_weak(
                cur,
                cur + 1,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Some(InFlightGuard(&self.in_flight)),
                Err(actual) => cur = actual,
            }
        }
    }

    fn push(&self, node: *mut DumpNode) -> DumpPush {
        let mut cur = self.head.load(Ordering::Acquire);
        loop {
            if cur == DUMP_CLOSED {
                // SAFETY: `node` was never published; reclaim unique allocation.
                unsafe {
                    drop(Box::from_raw(node));
                }
                return DumpPush::Closed;
            }
            // SAFETY: `node` is exclusively owned until the CAS succeeds.
            unsafe {
                (*node).next = cur;
            }
            match self.head.compare_exchange_weak(
                cur,
                node,
                Ordering::Release,
                Ordering::Acquire,
            ) {
                Ok(_) => return DumpPush::Pushed,
                Err(actual) => cur = actual,
            }
        }
    }

    fn drain_dumps(&self, fr: &FlightRecorder) {
        if self.head.load(Ordering::Acquire).is_null() {
            return;
        }
        let head = self.head.swap(ptr::null_mut(), Ordering::AcqRel);
        if head.is_null() || head == DUMP_CLOSED {
            return;
        }
        Self::serve_list(head, Some(fr));
    }

    fn close_and_drain(&self, fr: Option<&FlightRecorder>) {
        let head = self.head.swap(DUMP_CLOSED, Ordering::AcqRel);
        if head.is_null() || head == DUMP_CLOSED {
            return;
        }
        Self::serve_list(head, fr);
    }

    fn serve_list(mut cur: *mut DumpNode, fr: Option<&FlightRecorder>) {
        while !cur.is_null() && cur != DUMP_CLOSED {
            // SAFETY: `cur` was allocated via `Box::into_raw` and exclusively
            // claimed by swapping `head`.
            let node = unsafe { Box::from_raw(cur) };
            cur = node.next;
            if let Some(fr) = fr {
                let _ = node.reply_tx.try_send(fr.dump(node.max_events, node.format));
            }
        }
    }
}

struct CloseOnDrop<'a>(&'a DumpQueue);

impl Drop for CloseOnDrop<'_> {
    fn drop(&mut self) {
        self.0.close_and_drain(self.0.final_fr.get());
    }
}

/// Handle to the background log writer thread and flight recorder.
pub struct LoggerSystem {
    control: Arc<LogControl>,
    dump_queue: Arc<DumpQueue>,
    stop: Arc<AtomicBool>,
    worker_thread: thread::Thread,
    worker: Option<JoinHandle<()>>,
}

const _: () = {
    fn assert_send_sync<T: Send + Sync>() {}
    fn check() {
        assert_send_sync::<LoggerSystem>();
    }
    let _ = check;
};

/// Alias matching design docs that refer to the handle as `LogWriterHandle`.
pub type LogWriterHandle = LoggerSystem;

impl LoggerSystem {
    /// Start the background writer thread and allocate one [`LaneLogger`] per lane.
    pub fn start(cfg: LoggerConfig) -> io::Result<(Self, Vec<LaneLogger>)> {
        reactor::assert_not_in_reactor_lane("LoggerSystem::start");
        if cfg.ring_cap_per_lane == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "ring_cap_per_lane must be at least 1",
            ));
        }

        let writer: Option<Box<dyn Write + Send>> = match cfg.output {
            LogOutput::Stderr => Some(Box::new(BufWriter::new(io::stderr()))),
            LogOutput::File(path) => {
                let file = OpenOptions::new().create(true).append(true).open(path)?;
                Some(Box::new(BufWriter::new(file)))
            }
            LogOutput::Custom(w) => Some(w),
            LogOutput::None => None,
        };

        let control = Arc::new(LogControl::new(cfg.level, cfg.num_lanes));
        let dump_queue = Arc::new(DumpQueue::new());
        let flight_recorder = FlightRecorder::new(cfg.flight_recorder_cap);
        let stop = Arc::new(AtomicBool::new(false));

        let mut lane_loggers = Vec::with_capacity(cfg.num_lanes);
        let mut consumers = Vec::with_capacity(cfg.num_lanes);

        for lane_idx in 0..cfg.num_lanes {
            let (producer, consumer) = RingBuffer::new(cfg.ring_cap_per_lane);
            lane_loggers.push(LaneLogger {
                lane_id: lane_idx as u16,
                lane_idx,
                producer,
                control: Arc::clone(&control),
                dropped_local: 0,
                dropped_published: 0,
            });
            consumers.push(consumer);
        }

        let worker_control = Arc::clone(&control);
        let worker_dumps = Arc::clone(&dump_queue);
        let worker_stop = Arc::clone(&stop);
        let format = cfg.format;
        let flush_interval = cfg.flush_interval;
        let has_fr = cfg.flight_recorder_cap > 0;

        let worker = thread::Builder::new()
            .name("morze-log-writer".into())
            .spawn(move || {
                writer_loop(
                    consumers,
                    writer,
                    worker_control,
                    flight_recorder,
                    worker_dumps,
                    worker_stop,
                    format,
                    flush_interval,
                    has_fr,
                );
            })?;

        let worker_thread = worker.thread().clone();
        let system = Self {
            control,
            dump_queue,
            stop,
            worker_thread,
            worker: Some(worker),
        };
        Ok((system, lane_loggers))
    }

    /// Return a handle to the shared runtime control block.
    #[inline]
    pub fn control(&self) -> Arc<LogControl> {
        Arc::clone(&self.control)
    }

    /// Format up to the most recent `max_events` from the in-memory flight recorder.
    ///
    /// Intended for cold diagnostic paths such as `/debug/logs`; never called by lanes.
    pub fn dump_flight_recorder(&self, max_events: usize, format: LogFormat) -> String {
        reactor::assert_not_in_reactor_lane("LoggerSystem::dump_flight_recorder");
        if max_events == 0 {
            return String::new();
        }
        if let Some(fr) = self.dump_queue.final_fr.get() {
            return fr.dump(max_events, format);
        }
        let Some(_in_flight) = self.dump_queue.try_acquire() else {
            return String::new();
        };
        let (reply_tx, reply_rx) = mpsc::sync_channel::<String>(1);
        let node = Box::into_raw(Box::new(DumpNode {
            max_events,
            format,
            reply_tx,
            next: ptr::null_mut(),
        }));
        match self.dump_queue.push(node) {
            DumpPush::Closed => self
                .dump_queue
                .final_fr
                .get()
                .map(|fr| fr.dump(max_events, format))
                .unwrap_or_default(),
            DumpPush::Pushed => {
                self.worker_thread.unpark();
                reply_rx.recv().unwrap_or_default()
            }
        }
    }

    /// Return total published dropped events across all lanes.
    #[inline]
    pub fn dropped_count(&self) -> u64 {
        self.control.dropped_count()
    }

    /// Return total events drained by the background writer.
    #[inline]
    pub fn drained_count(&self) -> u64 {
        self.control.drained_count()
    }

    /// Return total events successfully written by the background writer.
    #[inline]
    pub fn written_count(&self) -> u64 {
        self.control.written_count()
    }

    /// Return total failed output write or flush operations.
    #[inline]
    pub fn write_error_count(&self) -> u64 {
        self.control.write_error_count()
    }

    /// Stop the background writer, draining all remaining buffered events and flushing output.
    /// Safe to call more than once.
    pub fn shutdown(&mut self) {
        if !std::thread::panicking() {
            reactor::assert_not_in_reactor_lane("LoggerSystem::shutdown");
        }
        self.stop.store(true, Ordering::Release);
        self.worker_thread.unpark();
        if let Some(handle) = self.worker.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for LoggerSystem {
    fn drop(&mut self) {
        self.shutdown();
    }
}

#[allow(clippy::too_many_arguments)]
fn writer_loop(
    mut consumers: Vec<Consumer<LogEvent>>,
    mut writer: Option<Box<dyn Write + Send>>,
    control: Arc<LogControl>,
    mut flight_recorder: FlightRecorder,
    dump_queue: Arc<DumpQueue>,
    stop: Arc<AtomicBool>,
    format: LogFormat,
    flush_interval: Duration,
    has_fr: bool,
) {
    let close_guard = CloseOnDrop(&dump_queue);
    const MAX_PER_LANE_BATCH: usize = 256;
    let mut batch: Vec<LogEvent> = Vec::with_capacity(MAX_PER_LANE_BATCH);
    let mut scratch: Vec<u8> = Vec::with_capacity(64 * 1024);
    let mut last_flush = Instant::now();
    let mut dirty = false;
    let idle_sleep = flush_interval
        .min(Duration::from_millis(1))
        .max(Duration::from_micros(100));

    loop {
        let drained = drain_pass(&mut consumers, MAX_PER_LANE_BATCH, &mut batch);
        if drained > 0 {
            process_batch(
                &batch,
                &mut scratch,
                &mut writer,
                &control,
                &mut flight_recorder,
                format,
                has_fr,
            );
            batch.clear();
            dirty = true;
            dump_queue.drain_dumps(&flight_recorder);
            if last_flush.elapsed() >= flush_interval {
                flush_output(&mut writer, &control);
                last_flush = Instant::now();
                dirty = false;
            }
            continue;
        }

        dump_queue.drain_dumps(&flight_recorder);

        if dirty && last_flush.elapsed() >= flush_interval {
            flush_output(&mut writer, &control);
            last_flush = Instant::now();
            dirty = false;
        }

        if stop.load(Ordering::Acquire) {
            // Drain every remaining buffered event from every lane ring.
            while drain_pass(&mut consumers, MAX_PER_LANE_BATCH, &mut batch) > 0 {
                process_batch(
                    &batch,
                    &mut scratch,
                    &mut writer,
                    &control,
                    &mut flight_recorder,
                    format,
                    has_fr,
                );
                batch.clear();
            }
            flush_output(&mut writer, &control);
            let _ = dump_queue.final_fr.set(flight_recorder);
            dump_queue.close_and_drain(dump_queue.final_fr.get());
            drop(close_guard);
            break;
        }

        thread::park_timeout(idle_sleep);
    }
}

fn drain_pass(
    consumers: &mut [Consumer<LogEvent>],
    max_per_lane: usize,
    batch: &mut Vec<LogEvent>,
) -> usize {
    let before = batch.len();
    for consumer in consumers.iter_mut() {
        for _ in 0..max_per_lane {
            match consumer.pop() {
                Ok(ev) => batch.push(ev),
                Err(_) => break,
            }
        }
    }
    batch.len() - before
}

fn process_batch(
    batch: &[LogEvent],
    scratch: &mut Vec<u8>,
    writer: &mut Option<Box<dyn Write + Send>>,
    control: &LogControl,
    flight_recorder: &mut FlightRecorder,
    format: LogFormat,
    has_fr: bool,
) {
    if has_fr {
        flight_recorder.push_batch(batch);
    }

    let write_ok = if let Some(w) = writer.as_mut() {
        scratch.clear();
        for ev in batch {
            ev.format_into(format, scratch);
        }
        if scratch.is_empty() {
            true
        } else if w.write_all(scratch).is_err() {
            control.add_write_error();
            false
        } else {
            true
        }
    } else {
        false
    };

    let n = batch.len() as u64;
    control.add_drained(n);
    if write_ok {
        control.add_written(n);
    }
}

fn flush_output(writer: &mut Option<Box<dyn Write + Send>>, control: &LogControl) {
    if let Some(w) = writer.as_mut() {
        if w.flush().is_err() {
            control.add_write_error();
        }
    }
}

/// Escape/sanitize message bytes so output is always valid single-line printable ASCII.
#[inline]
fn push_escaped_ascii(out: &mut Vec<u8>, bytes: &[u8]) {
    for &b in bytes {
        match b {
            b'"' => out.extend_from_slice(b"\\\""),
            b'\\' => out.extend_from_slice(b"\\\\"),
            b'\n' => out.extend_from_slice(b"\\n"),
            b'\r' => out.extend_from_slice(b"\\r"),
            b'\t' => out.extend_from_slice(b"\\t"),
            0x20..=0x7e => out.push(b),
            // Remaining control bytes and non-ASCII bytes are replaced with '?'.
            _ => out.push(b'?'),
        }
    }
}

/// Sanitize raw bytes into printable ASCII while preserving `\n`, `\r`, and `\t`
/// so `serde_json` emits single-line escaped ASCII JSON.
#[inline]
fn sanitize_ascii_for_json(bytes: &[u8], out: &mut [u8; LOG_MSG_CAP]) -> usize {
    let len = bytes.len().min(LOG_MSG_CAP);
    for (dst, &b) in out[..len].iter_mut().zip(&bytes[..len]) {
        *dst = match b {
            b'\n' | b'\r' | b'\t' | 0x20..=0x7e => b,
            _ => b'?',
        };
    }
    len
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn log_fields_builder_matches_positional_event() {
        let fields = LogFields::new()
            .req_id(42)
            .shard_id(7)
            .code(-3)
            .latency_us(125)
            .msg("hello");
        let built = LogEvent::from_fields(999, LogLevel::Warn, 2, TAG_RPC, fields);
        let positional = LogEvent::new(999, LogLevel::Warn, 2, TAG_RPC, 42, 7, -3, 125, "hello");
        assert_eq!(built, positional);
    }

    #[test]
    fn log_fields_truncates_oversized_msg() {
        let long = "x".repeat(LOG_MSG_CAP + 32);
        let ev = LogEvent::from_fields(
            1,
            LogLevel::Info,
            0,
            TAG_SYSTEM,
            LogFields::new().msg(&long),
        );
        assert_eq!(ev.msg_bytes().len(), LOG_MSG_CAP);
    }

    #[test]
    fn ring_full_drops_publish_automatically_without_flush() {
        let (mut sys, mut lanes) = LoggerSystem::start(LoggerConfig {
            num_lanes: 2,
            ring_cap_per_lane: 2,
            level: LogLevel::Info,
            format: LogFormat::Kv,
            output: LogOutput::None,
            // Long flush interval so we deterministically overflow the tiny ring.
            flush_interval: Duration::from_secs(60),
            flight_recorder_cap: 0,
        })
        .unwrap();

        let control = sys.control();
        let lane = &mut lanes[0];
        for i in 0..200u64 {
            lane.info(i, TAG_SYSTEM, i, 0, 0, 0, "overflow");
        }
        assert!(lane.dropped_local() > 0, "expected local drops");
        assert_eq!(
            control.dropped_count(),
            lane.dropped_local(),
            "drops must be published automatically without calling flush_dropped()"
        );

        // Second lane emitting via log_fields also publishes automatically.
        let lane1 = &mut lanes[1];
        for i in 0..200u64 {
            lane1.info_fields(i, TAG_RPC, LogFields::new().req_id(i).msg("overflow"));
        }
        assert!(lane1.dropped_local() > 0);
        assert_eq!(
            control.dropped_count(),
            lanes[0].dropped_local() + lanes[1].dropped_local()
        );

        sys.shutdown();
    }
}
