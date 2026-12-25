//! snode library: the chunk backend and the server wiring, shared by
//! the binary and the in-process tests.
//!
//! Three backends:
//!
//! - `TestFs`: disk-backed (`<dir>/<hex>` per chunk), the integration
//!   path. One file per 16-byte id, named by the lowercase hex of the id.
//! - `MemFs`: in-memory, the unit-test path. A `HashMap<[u8; 16], Vec<u8>>`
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
use std::collections::HashMap;
use std::fs;
use std::io;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use diskio::device::IoCounters;
use shinkansen::bearer::Bearer;
use shinkansen::client::Session;
use shinkansen::reactor::trace;
use shinkansen::reactor::trace::{Ev, TraceRing};

pub mod cluster_caps;
pub mod extent_fs;
#[cfg(feature = "rdma")]
pub mod rdma_lane;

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

    /// Register the reply builder for a pipelined ticket: when
    /// the ticket finishes, `build` maps its outcome to the RPC
    /// handler outcome (Reply, or Stream for large bodies --
    /// exactly the synchronous handlers' contract) and the lane
    /// completes (peer-key, request id). No-op unless pipelined.
    fn register_completion(
        &self,
        _ticket: u64,
        _peer_key: u64,
        _request_id: u64,
        _build: Box<
            dyn FnOnce(TicketOutcome) -> shinkansen::rpc::dispatch::HandlerOutcome + Send,
        >,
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
pub struct TestFs {
    dir: PathBuf,
}

impl TestFs {
    pub fn new(dir: PathBuf) -> io::Result<Self> {
        fs::create_dir_all(&dir)?;
        Ok(Self { dir })
    }

    pub fn dir(&self) -> &PathBuf {
        &self.dir
    }
}

impl FsBackend for TestFs {
    fn put(&self, id: &[u8; 16], body: &[u8]) -> io::Result<()> {
        fs::write(self.dir.join(hex_of(id)), body)
    }

    fn get(&self, id: &[u8; 16]) -> io::Result<Option<Vec<u8>>> {
        match fs::read(self.dir.join(hex_of(id))) {
            Ok(data) => Ok(Some(data)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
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
pub struct LaneCell<T>(UnsafeCell<T>);

unsafe impl<T> Sync for LaneCell<T> {}

impl<T> LaneCell<T> {
    pub fn new(value: T) -> Self {
        Self(UnsafeCell::new(value))
    }

    /// Exclusive access to the value: safe because the single-owner
    /// contract above makes this the only accessor on any thread.
    #[allow(clippy::mut_from_ref)]
    pub fn get(&self) -> &mut T {
        unsafe { &mut *self.0.get() }
    }
}

/// An in-memory backend for unit tests: a `HashMap<[u8; 16], Bytes>`.
/// Same call shape as `TestFs`, no I/O, no filesystem, no locks: one
/// lane thread owns the map (see `LaneCell`).
pub struct MemFs {
    cells: LaneCell<HashMap<[u8; 16], bytes::Bytes>>,
}

impl MemFs {
    pub fn new() -> Self {
        Self {
            cells: LaneCell::new(HashMap::new()),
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
        self.cells
            .get()
            .insert(*id, bytes::Bytes::copy_from_slice(body));
        Ok(())
    }

    fn get(&self, id: &[u8; 16]) -> io::Result<Option<Vec<u8>>> {
        Ok(self.cells.get().get(id).map(|b| b.to_vec()))
    }

    fn list(&self) -> io::Result<Vec<[u8; 16]>> {
        let mut ids: Vec<[u8; 16]> = self.cells.get().keys().copied().collect();
        ids.sort();
        Ok(ids)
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
fn get_outcome(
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
                return Reply::err(0x0004, "payload shorter than 16 bytes").into();
            }
            let mut id = [0u8; 16];
            id.copy_from_slice(&segs[0][..16]);
            let payload_len = segs.iter().map(|s| s.len()).sum::<usize>() - 16;
            let mut body_segs: Vec<bytes::Bytes> = segs.to_vec();
            body_segs[0] = segs[0].slice(16..);
            (id, payload_len, self.fs.submit_put_segments(id, &body_segs))
        } else {
            let body = req.payload;
            if body.len() < 16 {
                return Reply::err(0x0004, "payload shorter than 16 bytes").into();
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
                    Box::new(move |outcome| match outcome {
                        TicketOutcome::Put(Ok(())) | TicketOutcome::WriteLen(Ok(_)) => {
                            if let Some(t) = &trace {
                                trace!(t, Ev::Op, rid_of(&id), OP_PUT_DONE, payload_len as u64);
                            }
                            HandlerOutcome::Reply(Reply::ok(b"ok".to_vec()))
                        }
                        TicketOutcome::Put(Err(e)) | TicketOutcome::WriteLen(Err(e)) => {
                            if let Some(t) = &trace {
                                trace!(t, Ev::Op, rid_of(&id), OP_PUT_ERR, 0x0002);
                            }
                            HandlerOutcome::Reply(
                                Reply::err_owned(0x0002, format!("put failed: {e}")),
                            )
                        }
                        _ => HandlerOutcome::Reply(Reply::err_owned(
                            0x0002,
                            "put failed: outcome kind mismatch".to_string(),
                        )),
                    }),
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
                Reply::ok(b"ok".to_vec()).into()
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
            return Reply::err(0x0004, "payload must be 16 or 28 bytes").into();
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
                    Box::new(move |outcome| get_outcome(&trace, &id, outcome)),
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
struct InstallEpoch {
    fence: Arc<cluster_caps::LaneEpochFence>,
}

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
            Err(_) => return Reply::err(0x0004, "install_epoch expects 8-byte u64 LE").into(),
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
/// control traffic in flight ≈ 4× the ceiling, floor 64) so the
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
    }));
    server.add_handler(Box::new(DeferredGet {
        fs: fs.clone(),
        trace: trace.clone(),
    }));

    server.add_handler(Box::new(ListChunks { fs: fs.clone(), trace }));
    server.add_handler(Box::new(InstallEpoch { fence: Arc::clone(&fence) }));

    let pool_table = Arc::new(PoolChunkTable::new());
    server.add_handler(Box::new(PoolPut {
        fs: fs.clone(),
        table: Arc::clone(&pool_table),
        fence: Arc::clone(&fence),
        lane_count,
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
        lane_count,
    }));
    server.add_handler(Box::new(PoolAppend {
        fs: fs.clone(),
        table: Arc::clone(&pool_table),
        fence: Arc::clone(&fence),
        lane_count,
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

/// Pool-scoped chunk RPC opcodes (Stage 3).
pub const OP_POOL_PUT: u8 = 0x15;
pub const OP_POOL_GET: u8 = 0x16;
pub const OP_POOL_LIST: u8 = 0x17;
pub const OP_POOL_DELETE: u8 = 0x18;
pub const OP_POOL_APPEND: u8 = 0x19;
pub const OP_POOL_SEAL: u8 = 0x1A;
pub const OP_POOL_GET_RANGE: u8 = 0x1B;

/// Error code returned when appending to a sealed chunk.
pub const CODE_SEALED: u16 = 0x0013;
/// Error code returned when append offset does not match the chunk length.
pub const CODE_OFFSET_MISMATCH: u16 = 0x0014;

/// Error code returned when the per-lane RAM fallback pool exceeds its byte cap.
pub const CODE_RESOURCE_EXHAUSTED: u16 = shinkansen::rpc::dispatch::CODE_RESOURCE_EXHAUSTED;

/// Per-lane byte cap for the RAM fallback `PoolChunkTable` (256 MiB).
pub const RAM_POOL_CAP_BYTES: usize = 256 * 1024 * 1024;

enum PoolAppendErr {
    Sealed,
    OffsetMismatch { expected: u64, got: u64 },
    NotFound,
    ResourceExhausted,
}

type PoolChunkMap = HashMap<(u32, [u8; 16]), Vec<u8>>;

/// Per-lane pool-scoped chunk store (`UnsafeCell`, zero mutexes/atomics).
/// One instance is created per lane inside `build_server_with_limits`.
struct PoolChunkTable {
    map: UnsafeCell<PoolChunkMap>,
    sealed: UnsafeCell<std::collections::HashSet<(u32, [u8; 16])>>,
    total_bytes: UnsafeCell<usize>,
    cap_bytes: usize,
}

// SAFETY: accessed exclusively from the single owning lane thread.
unsafe impl Sync for PoolChunkTable {}

impl PoolChunkTable {
    fn new() -> Self {
        Self::with_cap(RAM_POOL_CAP_BYTES)
    }

    fn with_cap(cap_bytes: usize) -> Self {
        Self {
            map: UnsafeCell::new(HashMap::new()),
            sealed: UnsafeCell::new(std::collections::HashSet::new()),
            total_bytes: UnsafeCell::new(0),
            cap_bytes,
        }
    }

    fn put(&self, pool_id: u32, chunk_id: [u8; 16], body: &[u8]) -> Result<(), ()> {
        // SAFETY: lane-local single-threaded access.
        unsafe {
            let map = &mut *self.map.get();
            let sealed = &mut *self.sealed.get();
            let total = &mut *self.total_bytes.get();
            let prev_len = map.get(&(pool_id, chunk_id)).map_or(0, Vec::len);
            let new_total = total.saturating_sub(prev_len).saturating_add(body.len());
            if new_total > self.cap_bytes {
                return Err(());
            }
            map.insert((pool_id, chunk_id), body.to_vec());
            sealed.remove(&(pool_id, chunk_id));
            *total = new_total;
        }
        Ok(())
    }

    fn append(
        &self,
        pool_id: u32,
        chunk_id: [u8; 16],
        offset: u64,
        body: &[u8],
    ) -> Result<u64, PoolAppendErr> {
        // SAFETY: lane-local single-threaded access.
        unsafe {
            let map = &mut *self.map.get();
            let sealed = &*self.sealed.get();
            let total = &mut *self.total_bytes.get();
            let key = (pool_id, chunk_id);
            if sealed.contains(&key) {
                return Err(PoolAppendErr::Sealed);
            }
            match map.get_mut(&key) {
                None => {
                    if offset != 0 {
                        return Err(PoolAppendErr::NotFound);
                    }
                    let new_total = total.saturating_add(body.len());
                    if new_total > self.cap_bytes {
                        return Err(PoolAppendErr::ResourceExhausted);
                    }
                    map.insert(key, body.to_vec());
                    *total = new_total;
                    Ok(body.len() as u64)
                }
                Some(existing) => {
                    let cur_len = existing.len() as u64;
                    if offset != cur_len {
                        if !body.is_empty()
                            && offset.checked_add(body.len() as u64) == Some(cur_len)
                            && &existing[offset as usize..] == body
                        {
                            return Ok(cur_len);
                        }
                        return Err(PoolAppendErr::OffsetMismatch {
                            expected: cur_len,
                            got: offset,
                        });
                    }
                    let new_total = total.saturating_add(body.len());
                    if new_total > self.cap_bytes {
                        return Err(PoolAppendErr::ResourceExhausted);
                    }
                    existing.extend_from_slice(body);
                    *total = new_total;
                    Ok(existing.len() as u64)
                }
            }
        }
    }

    fn seal(&self, pool_id: u32, chunk_id: &[u8; 16]) -> Option<u64> {
        // SAFETY: lane-local single-threaded access.
        unsafe {
            let map = &*self.map.get();
            let key = (pool_id, *chunk_id);
            let existing = map.get(&key)?;
            (*self.sealed.get()).insert(key);
            Some(existing.len() as u64)
        }
    }

    fn get(&self, pool_id: u32, chunk_id: &[u8; 16]) -> Option<Vec<u8>> {
        // SAFETY: lane-local single-threaded access.
        unsafe { (*self.map.get()).get(&(pool_id, *chunk_id)).cloned() }
    }

    fn get_range(
        &self,
        pool_id: u32,
        chunk_id: &[u8; 16],
        offset: u64,
        len: usize,
    ) -> Option<Vec<u8>> {
        // SAFETY: lane-local single-threaded access.
        unsafe {
            let data = (*self.map.get()).get(&(pool_id, *chunk_id))?;
            let total = data.len() as u64;
            if offset >= total {
                return Some(Vec::new());
            }
            let start = offset as usize;
            let end = start.saturating_add(len).min(data.len());
            Some(data[start..end].to_vec())
        }
    }

    fn delete(&self, pool_id: u32, chunk_id: &[u8; 16]) -> bool {
        // SAFETY: lane-local single-threaded access.
        unsafe {
            let map = &mut *self.map.get();
            let sealed = &mut *self.sealed.get();
            let total = &mut *self.total_bytes.get();
            let key = (pool_id, *chunk_id);
            sealed.remove(&key);
            if let Some(removed) = map.remove(&key) {
                *total = total.saturating_sub(removed.len());
                true
            } else {
                false
            }
        }
    }

    fn list(&self, pool_id: u32, cursor: &[u8; 16], limit: usize) -> Vec<[u8; 16]> {
        // SAFETY: lane-local single-threaded access.
        let map = unsafe { &*self.map.get() };
        let mut ids: Vec<[u8; 16]> = map
            .keys()
            .filter_map(|(p, id)| if *p == pool_id && id > cursor { Some(*id) } else { None })
            .collect();
        ids.sort();
        ids.truncate(limit);
        ids
    }
}

/// Pool-scoped PUT handler (tag `0x15`).
/// Payload: `[pool_id: u32 LE][chunk_id: 16 bytes][body...]`.
struct PoolPut<B: FsBackend + ?Sized> {
    fs: Arc<B>,
    table: Arc<PoolChunkTable>,
    fence: Arc<cluster_caps::LaneEpochFence>,
    lane_count: usize,
}

impl<B: FsBackend + ?Sized> shinkansen::rpc::dispatch::RpcHandler for PoolPut<B> {
    fn name(&self) -> &'static str {
        "pool_put"
    }
    fn tag(&self) -> u8 {
        OP_POOL_PUT
    }
    fn handle(
        &mut self,
        req: &shinkansen::rpc::dispatch::Request<'_>,
    ) -> shinkansen::rpc::dispatch::HandlerOutcome {
        use shinkansen::rpc::dispatch::Reply;
        if let Err(err) = self.fence.check_write(req.epoch) {
            return Reply::err_owned(cluster_caps::CODE_STALE_EPOCH, err.to_string()).into();
        }
        if req.payload.len() < 20 {
            return Reply::err(0x0001, "pool_put expects [pool_id:4][chunk_id:16][body]").into();
        }
        let pool_id = u32::from_le_bytes(req.payload[..4].try_into().unwrap());
        let chunk_id: [u8; 16] = req.payload[4..20].try_into().unwrap();
        let body = &req.payload[20..];
        if self.fs.supports_durable_pools() {
            match self.fs.submit_pool_put(pool_id, chunk_id, body) {
                Ok(Submit::Ticket(ticket)) => {
                    self.fs.register_completion(
                        ticket,
                        req.peer_key,
                        req.request_id,
                        Box::new(|outcome| match outcome {
                            TicketOutcome::Put(Ok(())) | TicketOutcome::WriteLen(Ok(_)) => {
                                shinkansen::rpc::dispatch::HandlerOutcome::Reply(Reply::ok(
                                    b"ok".to_vec(),
                                ))
                            }
                            TicketOutcome::Put(Err(e)) | TicketOutcome::WriteLen(Err(e)) => {
                                shinkansen::rpc::dispatch::HandlerOutcome::Reply(Reply::err_owned(
                                    0x0002,
                                    format!("pool_put failed: {e}"),
                                ))
                            }
                            _ => shinkansen::rpc::dispatch::HandlerOutcome::Reply(
                                Reply::err_owned(
                                    0x0002,
                                    "pool_put failed: outcome kind mismatch".to_string(),
                                ),
                            ),
                        }),
                    );
                    shinkansen::rpc::dispatch::HandlerOutcome::Pending
                }
                Ok(Submit::Done(Ok(()))) => Reply::ok(b"ok".to_vec()).into(),
                Ok(Submit::Done(Err(e))) => {
                    Reply::err_owned(0x0002, format!("pool_put failed: {e}")).into()
                }
                Ok(Submit::Refused(code)) => {
                    Reply::err_owned(code, "pool_put refused: overloaded".to_string()).into()
                }
                Err(e) => Reply::err_owned(0x0002, format!("pool_put failed: {e}")).into(),
            }
        } else if self.lane_count > 1 {
            Reply::err(0x0002, "pool ops on in-memory backend require --lanes 1").into()
        } else {
            match self.table.put(pool_id, chunk_id, body) {
                Ok(()) => Reply::ok(b"ok".to_vec()).into(),
                Err(()) => Reply::err(CODE_RESOURCE_EXHAUSTED, "ram pool byte cap exceeded").into(),
            }
        }
    }
}

/// Pool-scoped GET handler (tag `0x16`).
/// Payload: `[pool_id: u32 LE][chunk_id: 16 bytes]`.
struct PoolGet<B: FsBackend + ?Sized> {
    fs: Arc<B>,
    table: Arc<PoolChunkTable>,
    lane_count: usize,
}

impl<B: FsBackend + ?Sized> shinkansen::rpc::dispatch::RpcHandler for PoolGet<B> {
    fn name(&self) -> &'static str {
        "pool_get"
    }
    fn tag(&self) -> u8 {
        OP_POOL_GET
    }
    fn handle(
        &mut self,
        req: &shinkansen::rpc::dispatch::Request<'_>,
    ) -> shinkansen::rpc::dispatch::HandlerOutcome {
        use shinkansen::rpc::dispatch::Reply;
        if req.payload.len() != 20 {
            return Reply::err(0x0001, "pool_get expects [pool_id:4][chunk_id:16]").into();
        }
        let pool_id = u32::from_le_bytes(req.payload[..4].try_into().unwrap());
        let chunk_id: [u8; 16] = req.payload[4..20].try_into().unwrap();
        if self.fs.supports_durable_pools() {
            match self
                .fs
                .submit_pool_get_range(pool_id, chunk_id, 0, usize::MAX)
            {
                Ok(Submit::Ticket(ticket)) => {
                    self.fs.register_completion(
                        ticket,
                        req.peer_key,
                        req.request_id,
                        Box::new(move |outcome| get_outcome(&None, &chunk_id, outcome)),
                    );
                    shinkansen::rpc::dispatch::HandlerOutcome::Pending
                }
                Ok(Submit::Done(Ok(Some(data)))) => Reply::ok_bytes(data).into(),
                Ok(Submit::Done(Ok(None))) => {
                    Reply::err(shinkansen::rpc::dispatch::CODE_NOT_FOUND, "not found").into()
                }
                Ok(Submit::Done(Err(e))) => {
                    Reply::err_owned(0x0002, format!("pool_get failed: {e}")).into()
                }
                Ok(Submit::Refused(code)) => {
                    Reply::err_owned(code, "pool_get refused: overloaded".to_string()).into()
                }
                Err(e) => Reply::err_owned(0x0002, format!("pool_get failed: {e}")).into(),
            }
        } else if self.lane_count > 1 {
            Reply::err(0x0002, "pool ops on in-memory backend require --lanes 1").into()
        } else {
            match self.table.get(pool_id, &chunk_id) {
                Some(data) => Reply::ok(data).into(),
                None => Reply::err(shinkansen::rpc::dispatch::CODE_NOT_FOUND, "not found").into(),
            }
        }
    }
}

/// Pool-scoped GET_RANGE handler (tag `0x1B`).
/// Payload: `[pool_id: u32 LE][chunk_id: 16 bytes][offset: u64 LE][len: u32 LE]` (32 bytes).
struct PoolGetRange<B: FsBackend + ?Sized> {
    fs: Arc<B>,
    table: Arc<PoolChunkTable>,
    lane_count: usize,
}

impl<B: FsBackend + ?Sized> shinkansen::rpc::dispatch::RpcHandler for PoolGetRange<B> {
    fn name(&self) -> &'static str {
        "pool_get_range"
    }
    fn tag(&self) -> u8 {
        OP_POOL_GET_RANGE
    }
    fn handle(
        &mut self,
        req: &shinkansen::rpc::dispatch::Request<'_>,
    ) -> shinkansen::rpc::dispatch::HandlerOutcome {
        use shinkansen::rpc::dispatch::Reply;
        if req.payload.len() != 32 {
            return Reply::err(
                0x0001,
                "pool_get_range expects [pool_id:4][chunk_id:16][offset:8][len:4]",
            )
            .into();
        }
        let pool_id = u32::from_le_bytes(req.payload[..4].try_into().unwrap());
        let chunk_id: [u8; 16] = req.payload[4..20].try_into().unwrap();
        let offset = u64::from_le_bytes(req.payload[20..28].try_into().unwrap());
        let len = u32::from_le_bytes(req.payload[28..32].try_into().unwrap()) as usize;
        if self.fs.supports_durable_pools() {
            match self
                .fs
                .submit_pool_get_range(pool_id, chunk_id, offset, len)
            {
                Ok(Submit::Ticket(ticket)) => {
                    self.fs.register_completion(
                        ticket,
                        req.peer_key,
                        req.request_id,
                        Box::new(move |outcome| get_outcome(&None, &chunk_id, outcome)),
                    );
                    shinkansen::rpc::dispatch::HandlerOutcome::Pending
                }
                Ok(Submit::Done(Ok(Some(data)))) => Reply::ok_bytes(data).into(),
                Ok(Submit::Done(Ok(None))) => {
                    Reply::err(shinkansen::rpc::dispatch::CODE_NOT_FOUND, "not found").into()
                }
                Ok(Submit::Done(Err(e))) => {
                    Reply::err_owned(0x0002, format!("pool_get_range failed: {e}")).into()
                }
                Ok(Submit::Refused(code)) => {
                    Reply::err_owned(code, "pool_get_range refused: overloaded".to_string()).into()
                }
                Err(e) => Reply::err_owned(0x0002, format!("pool_get_range failed: {e}")).into(),
            }
        } else if self.lane_count > 1 {
            Reply::err(0x0002, "pool ops on in-memory backend require --lanes 1").into()
        } else {
            match self.table.get_range(pool_id, &chunk_id, offset, len) {
                Some(data) => Reply::ok(data).into(),
                None => Reply::err(shinkansen::rpc::dispatch::CODE_NOT_FOUND, "not found").into(),
            }
        }
    }
}

/// Pool-scoped LIST handler (tag `0x17`).
/// Payload: `[pool_id: u32 LE][cursor: 16 bytes][limit: u32 LE]`.
/// Response: `[count: u32 LE][id: 16 bytes]...`.
struct PoolList<B: FsBackend + ?Sized> {
    fs: Arc<B>,
    table: Arc<PoolChunkTable>,
    lane_count: usize,
}

impl<B: FsBackend + ?Sized> shinkansen::rpc::dispatch::RpcHandler for PoolList<B> {
    fn name(&self) -> &'static str {
        "pool_list"
    }
    fn tag(&self) -> u8 {
        OP_POOL_LIST
    }
    fn handle(
        &mut self,
        req: &shinkansen::rpc::dispatch::Request<'_>,
    ) -> shinkansen::rpc::dispatch::HandlerOutcome {
        use shinkansen::rpc::dispatch::Reply;
        if req.payload.len() != 24 {
            return Reply::err(0x0001, "pool_list expects [pool_id:4][cursor:16][limit:4]").into();
        }
        let pool_id = u32::from_le_bytes(req.payload[..4].try_into().unwrap());
        let cursor: [u8; 16] = req.payload[4..20].try_into().unwrap();
        let limit = u32::from_le_bytes(req.payload[20..24].try_into().unwrap()) as usize;
        let ids: Vec<[u8; 16]> = if self.fs.supports_durable_pools() {
            match self
                .fs
                .pool_list(pool_id, u128::from_le_bytes(cursor), limit.min(1024))
            {
                Ok(v) => v.into_iter().map(u128::to_le_bytes).collect(),
                Err(e) => return Reply::err_owned(0x0003, format!("pool_list failed: {e}")).into(),
            }
        } else if self.lane_count > 1 {
            return Reply::err(0x0002, "pool ops on in-memory backend require --lanes 1").into();
        } else {
            self.table.list(pool_id, &cursor, limit.min(1024))
        };
        let mut out = Vec::with_capacity(4 + ids.len() * 16);
        out.extend_from_slice(&(ids.len() as u32).to_le_bytes());
        for id in ids {
            out.extend_from_slice(&id);
        }
        Reply::ok(out).into()
    }
}

/// Pool-scoped DELETE handler (tag `0x18`).
/// Payload: `[pool_id: u32 LE][chunk_id: 16 bytes]`.
struct PoolDelete<B: FsBackend + ?Sized> {
    fs: Arc<B>,
    table: Arc<PoolChunkTable>,
    lane_count: usize,
}

impl<B: FsBackend + ?Sized> shinkansen::rpc::dispatch::RpcHandler for PoolDelete<B> {
    fn name(&self) -> &'static str {
        "pool_delete"
    }
    fn tag(&self) -> u8 {
        OP_POOL_DELETE
    }
    fn handle(
        &mut self,
        req: &shinkansen::rpc::dispatch::Request<'_>,
    ) -> shinkansen::rpc::dispatch::HandlerOutcome {
        use shinkansen::rpc::dispatch::Reply;
        if req.payload.len() != 20 {
            return Reply::err(0x0001, "pool_delete expects [pool_id:4][chunk_id:16]").into();
        }
        let pool_id = u32::from_le_bytes(req.payload[..4].try_into().unwrap());
        let chunk_id: [u8; 16] = req.payload[4..20].try_into().unwrap();
        let res = if self.fs.supports_durable_pools() {
            self.fs.pool_delete(pool_id, &chunk_id)
        } else if self.lane_count > 1 {
            return Reply::err(0x0002, "pool ops on in-memory backend require --lanes 1").into();
        } else {
            Ok(self.table.delete(pool_id, &chunk_id))
        };
        match res {
            Ok(true) => Reply::ok(b"ok".to_vec()).into(),
            Ok(false) => Reply::err(shinkansen::rpc::dispatch::CODE_NOT_FOUND, "not found").into(),
            Err(e) => Reply::err_owned(0x0002, format!("pool_delete failed: {e}")).into(),
        }
    }
}

/// Pool-scoped APPEND handler (tag `0x19`).
/// Payload: `[pool_id: u32 LE][chunk_id: 16 bytes][offset: u64 LE][data...]`.
/// Reply: `[new_len: u64 LE]` (8 bytes).
struct PoolAppend<B: FsBackend + ?Sized> {
    fs: Arc<B>,
    table: Arc<PoolChunkTable>,
    fence: Arc<cluster_caps::LaneEpochFence>,
    lane_count: usize,
}

impl<B: FsBackend + ?Sized> shinkansen::rpc::dispatch::RpcHandler for PoolAppend<B> {
    fn name(&self) -> &'static str {
        "pool_append"
    }
    fn tag(&self) -> u8 {
        OP_POOL_APPEND
    }
    fn handle(
        &mut self,
        req: &shinkansen::rpc::dispatch::Request<'_>,
    ) -> shinkansen::rpc::dispatch::HandlerOutcome {
        use shinkansen::rpc::dispatch::Reply;
        if let Err(err) = self.fence.check_write(req.epoch) {
            return Reply::err_owned(cluster_caps::CODE_STALE_EPOCH, err.to_string()).into();
        }
        if req.payload.len() < 28 {
            return Reply::err(
                0x0001,
                "pool_append expects [pool_id:4][chunk_id:16][offset:8][data]",
            )
            .into();
        }
        let pool_id = u32::from_le_bytes(req.payload[..4].try_into().unwrap());
        let chunk_id: [u8; 16] = req.payload[4..20].try_into().unwrap();
        let offset = u64::from_le_bytes(req.payload[20..28].try_into().unwrap());
        let body = &req.payload[28..];
        if self.fs.supports_durable_pools() {
            fn map_err(e: io::Error) -> Reply {
                match e.kind() {
                    io::ErrorKind::PermissionDenied => {
                        Reply::err_owned(CODE_SEALED, format!("chunk is sealed: {e}"))
                    }
                    io::ErrorKind::InvalidInput => {
                        Reply::err_owned(CODE_OFFSET_MISMATCH, format!("offset mismatch: {e}"))
                    }
                    io::ErrorKind::NotFound => Reply::err_owned(
                        shinkansen::rpc::dispatch::CODE_NOT_FOUND,
                        format!("not found: {e}"),
                    ),
                    _ => Reply::err_owned(0x0002, format!("pool_append failed: {e}")),
                }
            }
            match self
                .fs
                .submit_pool_append(pool_id, chunk_id, offset, body)
            {
                Ok(Submit::Ticket(ticket)) => {
                    self.fs.register_completion(
                        ticket,
                        req.peer_key,
                        req.request_id,
                        Box::new(|outcome| match outcome {
                            TicketOutcome::WriteLen(Ok(new_len)) => {
                                shinkansen::rpc::dispatch::HandlerOutcome::Reply(Reply::ok(
                                    new_len.to_le_bytes().to_vec(),
                                ))
                            }
                            TicketOutcome::WriteLen(Err(e)) => {
                                shinkansen::rpc::dispatch::HandlerOutcome::Reply(map_err(e))
                            }
                            _ => shinkansen::rpc::dispatch::HandlerOutcome::Reply(
                                Reply::err_owned(
                                    0x0002,
                                    "pool_append failed: outcome kind mismatch".to_string(),
                                ),
                            ),
                        }),
                    );
                    shinkansen::rpc::dispatch::HandlerOutcome::Pending
                }
                Ok(Submit::Done(Ok(new_len))) => Reply::ok(new_len.to_le_bytes().to_vec()).into(),
                Ok(Submit::Done(Err(e))) => map_err(e).into(),
                Ok(Submit::Refused(code)) => {
                    Reply::err_owned(code, "pool_append refused: overloaded".to_string()).into()
                }
                Err(e) => map_err(e).into(),
            }
        } else if self.lane_count > 1 {
            Reply::err(0x0002, "pool ops on in-memory backend require --lanes 1").into()
        } else {
            match self.table.append(pool_id, chunk_id, offset, body) {
                Ok(new_len) => Reply::ok(new_len.to_le_bytes().to_vec()).into(),
                Err(PoolAppendErr::Sealed) => Reply::err(CODE_SEALED, "chunk is sealed").into(),
                Err(PoolAppendErr::OffsetMismatch { expected, got }) => Reply::err_owned(
                    CODE_OFFSET_MISMATCH,
                    format!("offset mismatch: expected {expected}, got {got}"),
                )
                .into(),
                Err(PoolAppendErr::NotFound) => {
                    Reply::err(shinkansen::rpc::dispatch::CODE_NOT_FOUND, "not found").into()
                }
                Err(PoolAppendErr::ResourceExhausted) => {
                    Reply::err(CODE_RESOURCE_EXHAUSTED, "ram pool byte cap exceeded").into()
                }
            }
        }
    }
}

/// Pool-scoped SEAL handler (tag `0x1A`).
/// Payload: `[pool_id: u32 LE][chunk_id: 16 bytes]`.
/// Reply: `[final_len: u64 LE]` (8 bytes).
struct PoolSeal<B: FsBackend + ?Sized> {
    fs: Arc<B>,
    table: Arc<PoolChunkTable>,
    fence: Arc<cluster_caps::LaneEpochFence>,
    lane_count: usize,
}

impl<B: FsBackend + ?Sized> shinkansen::rpc::dispatch::RpcHandler for PoolSeal<B> {
    fn name(&self) -> &'static str {
        "pool_seal"
    }
    fn tag(&self) -> u8 {
        OP_POOL_SEAL
    }
    fn handle(
        &mut self,
        req: &shinkansen::rpc::dispatch::Request<'_>,
    ) -> shinkansen::rpc::dispatch::HandlerOutcome {
        use shinkansen::rpc::dispatch::Reply;
        if let Err(err) = self.fence.check_write(req.epoch) {
            return Reply::err_owned(cluster_caps::CODE_STALE_EPOCH, err.to_string()).into();
        }
        if req.payload.len() != 20 {
            return Reply::err(0x0001, "pool_seal expects [pool_id:4][chunk_id:16]").into();
        }
        let pool_id = u32::from_le_bytes(req.payload[..4].try_into().unwrap());
        let chunk_id: [u8; 16] = req.payload[4..20].try_into().unwrap();
        if self.fs.supports_durable_pools() {
            match self.fs.submit_pool_seal(pool_id, chunk_id) {
                Ok(Submit::Ticket(ticket)) => {
                    self.fs.register_completion(
                        ticket,
                        req.peer_key,
                        req.request_id,
                        Box::new(|outcome| match outcome {
                            TicketOutcome::WriteLen(Ok(final_len)) => {
                                shinkansen::rpc::dispatch::HandlerOutcome::Reply(Reply::ok(
                                    final_len.to_le_bytes().to_vec(),
                                ))
                            }
                            TicketOutcome::WriteLen(Err(e))
                                if e.kind() == io::ErrorKind::NotFound =>
                            {
                                shinkansen::rpc::dispatch::HandlerOutcome::Reply(Reply::err(
                                    shinkansen::rpc::dispatch::CODE_NOT_FOUND,
                                    "not found",
                                ))
                            }
                            TicketOutcome::WriteLen(Err(e)) => {
                                shinkansen::rpc::dispatch::HandlerOutcome::Reply(Reply::err_owned(
                                    0x0002,
                                    format!("pool_seal failed: {e}"),
                                ))
                            }
                            _ => shinkansen::rpc::dispatch::HandlerOutcome::Reply(
                                Reply::err_owned(
                                    0x0002,
                                    "pool_seal failed: outcome kind mismatch".to_string(),
                                ),
                            ),
                        }),
                    );
                    shinkansen::rpc::dispatch::HandlerOutcome::Pending
                }
                Ok(Submit::Done(Ok(final_len))) => {
                    Reply::ok(final_len.to_le_bytes().to_vec()).into()
                }
                Ok(Submit::Done(Err(e))) if e.kind() == io::ErrorKind::NotFound => {
                    Reply::err(shinkansen::rpc::dispatch::CODE_NOT_FOUND, "not found").into()
                }
                Ok(Submit::Done(Err(e))) => {
                    Reply::err_owned(0x0002, format!("pool_seal failed: {e}")).into()
                }
                Ok(Submit::Refused(code)) => {
                    Reply::err_owned(code, "pool_seal refused: overloaded".to_string()).into()
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    Reply::err(shinkansen::rpc::dispatch::CODE_NOT_FOUND, "not found").into()
                }
                Err(e) => Reply::err_owned(0x0002, format!("pool_seal failed: {e}")).into(),
            }
        } else if self.lane_count > 1 {
            Reply::err(0x0002, "pool ops on in-memory backend require --lanes 1").into()
        } else {
            match self.table.seal(pool_id, &chunk_id) {
                Some(final_len) => Reply::ok(final_len.to_le_bytes().to_vec()).into(),
                None => Reply::err(shinkansen::rpc::dispatch::CODE_NOT_FOUND, "not found").into(),
            }
        }
    }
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

/// One production lane, on its own thread: pin the thread, wire the
/// server session over `bearer` + `fs`, and run a reactor whose
/// single task is [`LaneTask`] -- the lane loop every server shares
/// (drain deferred disk completions, group-commit flush point,
/// spin-then-block idle). The bearer must be bound by the caller on
/// the calling thread; `local` is its bound address (the port ends
/// up on the returned [`Lane`]) -- passed separately because the
/// `Bearer` trait itself carries no address. `stop` ends the lane
/// (the reactor polls it at the top of every round); `profile`
/// gates the SNODE_PROFILE stats print. `trace` is the lane event
/// ring (None = off): handlers, session and bearer all record on
/// it. `dump` is the SIGUSR1 dump request the lane polls once per
/// round (one relaxed swap) and clears after the write-out.
#[allow(clippy::too_many_arguments)] // one flat shape shared by binary and multi-lane spawns
pub fn spawn_lane<T: Bearer + Send + 'static, B: FsBackend + ?Sized>(
    bearer: T,
    fs: Arc<B>,
    local: SocketAddr,
    lane: usize,
    trace: Option<Arc<TraceRing>>,
    dump: Arc<AtomicBool>,
    limits: shinkansen::config::Limits,
    profile: bool,
    stop: Arc<AtomicBool>,
    initial_map_epoch: u64,
) -> io::Result<Lane> {
    spawn_lane_steered(
        bearer,
        fs,
        local,
        lane,
        1,
        trace,
        dump,
        limits,
        profile,
        stop,
        initial_map_epoch,
    )
}

/// Like `spawn_lane`, but configures `Session::set_lane_steering(lane, lane_count)`
/// so all `HELLO`-assigned `session_id`s satisfy `(id & (lane_count - 1)) == lane`.
#[allow(clippy::too_many_arguments)]
pub fn spawn_lane_steered<T: Bearer + Send + 'static, B: FsBackend + ?Sized>(
    bearer: T,
    fs: Arc<B>,
    local: SocketAddr,
    lane: usize,
    lane_count: usize,
    trace: Option<Arc<TraceRing>>,
    dump: Arc<AtomicBool>,
    limits: shinkansen::config::Limits,
    profile: bool,
    stop: Arc<AtomicBool>,
    initial_map_epoch: u64,
) -> io::Result<Lane> {
    spawn_lane_steered_with_epoch(
        bearer,
        fs,
        local,
        lane,
        lane_count,
        trace,
        dump,
        limits,
        profile,
        stop,
        initial_map_epoch,
        None,
    )
}

/// Like `spawn_lane_steered`, with an optional shared `map_epoch` atomic
/// polled once per `LaneTask::poll` round so all `K` lanes advance their
/// per-lane `LaneEpochFence` without touching atomics on the per-op path.
#[allow(clippy::too_many_arguments)]
pub fn spawn_lane_steered_with_epoch<T: Bearer + Send + 'static, B: FsBackend + ?Sized>(
    bearer: T,
    fs: Arc<B>,
    local: SocketAddr,
    lane: usize,
    lane_count: usize,
    trace: Option<Arc<TraceRing>>,
    dump: Arc<AtomicBool>,
    limits: shinkansen::config::Limits,
    profile: bool,
    stop: Arc<AtomicBool>,
    initial_map_epoch: u64,
    shared_epoch: Option<Arc<AtomicU64>>,
) -> io::Result<Lane> {
    spawn_lane_steered_with_epoch_impl(
        bearer,
        fs,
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
        #[cfg(feature = "rdma")]
        None,
    )
}

/// Like `spawn_lane_steered_with_epoch`, with an opt-in lane-owned RDMA data plane.
#[cfg(feature = "rdma")]
#[allow(clippy::too_many_arguments)]
pub fn spawn_lane_steered_with_rdma<T: Bearer + Send + 'static, B: FsBackend + ?Sized>(
    bearer: T,
    fs: Arc<B>,
    local: SocketAddr,
    lane: usize,
    lane_count: usize,
    trace: Option<Arc<TraceRing>>,
    dump: Arc<AtomicBool>,
    limits: shinkansen::config::Limits,
    profile: bool,
    stop: Arc<AtomicBool>,
    initial_map_epoch: u64,
    shared_epoch: Option<Arc<AtomicU64>>,
    rdma_lane: Option<Arc<rdma_lane::RdmaLane<morze_rdma::verbs::VerbsBackend>>>,
) -> io::Result<Lane> {
    spawn_lane_steered_with_epoch_impl(
        bearer,
        fs,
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
        rdma_lane,
    )
}

#[allow(clippy::too_many_arguments)]
fn spawn_lane_steered_with_epoch_impl<T: Bearer + Send + 'static, B: FsBackend + ?Sized>(
    bearer: T,
    fs: Arc<B>,
    local: SocketAddr,
    lane: usize,
    lane_count: usize,
    trace: Option<Arc<TraceRing>>,
    dump: Arc<AtomicBool>,
    limits: shinkansen::config::Limits,
    profile: bool,
    stop: Arc<AtomicBool>,
    initial_map_epoch: u64,
    shared_epoch: Option<Arc<AtomicU64>>,
    #[cfg(feature = "rdma")] rdma_lane: Option<
        Arc<rdma_lane::RdmaLane<morze_rdma::verbs::VerbsBackend>>,
    >,
) -> io::Result<Lane> {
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
        rdma_lane::register_rdma_handlers(&mut server, Arc::clone(rdma), Arc::clone(&fs_flush));
    }
    if lane_count > 1 {
        server.set_lane_steering(lane, lane_count);
    }
    server.set_stage_timing(profile);
    // µs stamps for RTT sampling / resend timing (sub-ms links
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
            if let Some(t) = &self.trace {
                for (seq, r) in t.iter() {
                    eprintln!("trace: {}", t.format(seq, r));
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
        if let Err(e) = self.fs.flush() {
            eprintln!("lane flush failed: {e}");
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
                        let reply = rdma.complete_rdma_op(c, &*self.fs);
                        if !matches!(reply, shinkansen::rpc::dispatch::HandlerOutcome::Pending) {
                            self.server.complete_by_key(
                                c.peer_key,
                                c.request_id,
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
        // or backend tickets in flight (`tickets_in_flight`) -- the
        // lane owes progress it is not making. Count consecutive
        // such rounds; once they exceed the threshold
        // (`STALL_ROUNDS`, far past a healthy lane whose rounds are
        // microseconds), make the stall OBSERVABLE once per
        // episode: one Ev::Stall on the lane event ring (`a` = the
        // consecutive rounds, `b` = the bit summary 1 parked / 2
        // queued / 4 tickets), one stderr line, one bump of the
        // lane's `stalls` counter. A productive round resets the
        // count and the episode; so does the outstanding work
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
            if parked || queued || tickets > 0 {
                self.stall_rounds += 1;
                if self.stall_rounds >= STALL_ROUNDS && !self.stall_reported {
                    self.stall_reported = true;
                    let bits = (parked as u64)
                        | ((queued as u64) << 1)
                        | (((tickets > 0) as u64) << 2);
                    self.stalls.fetch_add(1, Ordering::Relaxed);
                    if let Some(t) = &self.trace {
                        trace!(t, Ev::Stall, 0, self.stall_rounds as u64, bits);
                    }
                    eprintln!(
                        "lane stall: {} rounds without progress (lane {}, completions_parked={}, sqes_queued={}, tickets_in_flight={})",
                        self.stall_rounds, self.lane, parked, queued, tickets
                    );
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
                eprintln!(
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
        let mut did_submit = false;
        let mut coalesce_wait = false;
        if let Some(ring) = self.server.bearer_ref().shared_ring() {
            if ring.queued() {
                if (pumped > 0 || disk_tickets_done > 0)
                    && self.fs.tickets_in_flight() == 0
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
            let owed = self.server.has_tx_backlog()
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
            // 2. Flush: attached = the non-blocking path (admit
            //    queued puts, close + submit the staged batch,
            //    harvest, push deferred SQEs).
            self.fs.flush()?;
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
            match self.fs.quiesce() {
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
            local,
            lane,
            trace.clone(),
            dump,
            limits.clone(),
            profile,
            stop,
            0,
        )?;
        println!("lane {} listening on port 0x{:x}", lane.id, lane.port);
        out.push(lane);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn chunk_id() -> [u8; 16] {
        let mut id = [0u8; 16];
        id[0] = b't';
        id[1] = b'o';
        id[2] = b'y';
        id
    }

    #[test]
    fn mem_fs_put_get_list() {
        let fs = MemFs::new();
        let id = chunk_id();
        fs.put(&id, b"payload").unwrap();
        assert_eq!(fs.get(&id).unwrap(), Some(b"payload".to_vec()));
        assert_eq!(fs.list().unwrap(), vec![id]);
    }

    #[test]
    fn list_chunks_paginates_beyond_one_page() {
        use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, RpcHandler};
        use std::collections::HashSet;

        fn id_for(i: u32) -> [u8; 16] {
            let mut id = [0u8; 16];
            id[..4].copy_from_slice(&i.to_le_bytes());
            id
        }
        fn page_ids(body: &[u8]) -> Vec<[u8; 16]> {
            let count = u32::from_le_bytes(body[..4].try_into().unwrap()) as usize;
            assert_eq!(body.len(), 4 + count * 16);
            (0..count)
                .map(|i| <[u8; 16]>::try_from(&body[4 + i * 16..4 + (i + 1) * 16]).unwrap())
                .collect()
        }
        fn mk_req(payload: &[u8]) -> shinkansen::rpc::dispatch::Request<'_> {
            shinkansen::rpc::dispatch::Request {
                op: 0x12,
                flags: 0,
                tenant: 0,
                epoch: 0,
                request_id: 1,
                peer_key: 0,
                deadline_ms: 0,
                payload,
                segments: None,
            }
        }

        let fs = Arc::new(MemFs::new());
        for i in 0..1025u32 {
            fs.put(&id_for(i), b"x").unwrap();
        }
        let mut h = ListChunks {
            fs: fs.clone(),
            trace: None,
        };

        // Cursor 0 over 1025 ids: Stream of pages 1024 + 1,
        // together covering every id exactly once.
        let c0 = 0u32.to_le_bytes();
        match h.handle(&mk_req(&c0)) {
            HandlerOutcome::Stream(msgs) => {
                assert_eq!(msgs.len(), 2);
                let mut got = HashSet::new();
                for m in &msgs {
                    match m {
                        Reply::Ok { body } => {
                            for id in page_ids(body) {
                                assert!(got.insert(id), "duplicate id in pages");
                            }
                        }
                        other => panic!("expected Ok page, got {other:?}"),
                    }
                }
                assert_eq!(got.len(), 1025);
                for i in 0..1025u32 {
                    assert!(got.contains(&id_for(i)));
                }
            }
            other => panic!("expected Stream, got {other:?}"),
        }

        // Cursor at the last id: one short page.
        let c_last = 1024u32.to_le_bytes();
        match h.handle(&mk_req(&c_last)) {
            HandlerOutcome::Stream(msgs) => {
                assert_eq!(msgs.len(), 1);
                match &msgs[0] {
                    Reply::Ok { body } => assert_eq!(page_ids(body).len(), 1),
                    other => panic!("expected Ok page, got {other:?}"),
                }
            }
            other => panic!("expected Stream, got {other:?}"),
        }

        // Cursor past the end: one empty page, still a Stream.
        let c_end = 5000u32.to_le_bytes();
        match h.handle(&mk_req(&c_end)) {
            HandlerOutcome::Stream(msgs) => {
                assert_eq!(msgs.len(), 1);
                match &msgs[0] {
                    Reply::Ok { body } => assert!(page_ids(body).is_empty()),
                    other => panic!("expected Ok page, got {other:?}"),
                }
            }
            other => panic!("expected Stream, got {other:?}"),
        }

        // Small store, empty-body request: legacy single Reply.
        let small = Arc::new(MemFs::new());
        for i in 0..3u32 {
            small.put(&id_for(i), b"x").unwrap();
        }
        let mut h_small = ListChunks {
            fs: small,
            trace: None,
        };
        match h_small.handle(&mk_req(&[])) {
            HandlerOutcome::Reply(Reply::Ok { body }) => {
                assert_eq!(page_ids(&body).len(), 3);
            }
            other => panic!("expected legacy Reply, got {other:?}"),
        }
    }

    #[test]
    fn mem_fs_overwrites_the_same_id() {
        let fs = MemFs::new();
        let id = chunk_id();
        fs.put(&id, b"version-1").unwrap();
        fs.put(&id, b"version-2").unwrap();
        assert_eq!(fs.get(&id).unwrap(), Some(b"version-2".to_vec()));
        assert_eq!(fs.list().unwrap().len(), 1);
    }

    #[test]
    fn mem_fs_never_stored_is_absent() {
        let fs = MemFs::new();
        let missing = [0xAA; 16];
        assert_eq!(fs.get(&missing).unwrap(), None);
        assert!(fs.list().unwrap().is_empty());
    }

    #[test]
    fn test_fs_sync_all_succeeds_on_live_and_empty_dirs() {
        let dir = std::env::temp_dir().join(format!(
            "snode-test-fsync-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        let f = TestFs::new(dir.clone()).unwrap();
        f.sync_all().unwrap();
        let id = [7u8; 16];
        f.put(&id, b"durable").unwrap();
        f.sync_all().unwrap();
        assert_eq!(f.get(&id).unwrap(), Some(b"durable".to_vec()));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn rid_of_is_the_first_eight_bytes_little_endian() {
        let mut id = [0u8; 16];
        id[..8].copy_from_slice(&0x8877665544332211u64.to_le_bytes());
        id[8] = 0xAA; // past the rid: never read
        assert_eq!(rid_of(&id), 0x8877665544332211);
        assert_eq!(rid_of(&[0u8; 16]), 0);
    }

    #[test]
    fn op_vocabulary_matches_the_dump_formatter() {
        // Recording uses these constants; the reactor formatter's
        // name table prints them. One drifts, dumps lie -- pinned
        // here.
        let ring = TraceRing::new(0, 8);
        ring.set_level(Ev::Op as u8);
        for (code, name, b) in [
            (OP_PUT_ADMIT, "put_admit", 16u64),
            (OP_PUT_DONE, "put_done", 16),
            (OP_PUT_ERR, "put_err", 0x0002),
            (OP_GET_ADMIT, "get_admit", 0),
            (OP_GET_FOUND, "get_found", 4096),
            (OP_GET_MISSING, "get_missing", 0),
            (OP_GET_ERR, "get_err", 0x0002),
            (OP_LIST, "list", 1024),
        ] {
            let rid = 0x1234 + code;
            trace!(ring, Ev::Op, rid, code, b);
            let (seq, rec) = ring.iter().last().unwrap();
            assert_eq!(rec.a, code);
            assert_eq!(rec.b, b);
            let line = ring.format(seq, rec);
            assert!(
                line.contains(&format!("op={name} ")),
                "{code} must print as {name}: {line}"
            );
            assert!(line.contains(&format!("rid={rid} ")), "{line}");
        }
    }

    #[test]
    fn deferred_put_records_admit_and_done_on_the_ring() {
        // MemFs is synchronous (Submit::Done): one handled put
        // leaves exactly ADMIT + DONE, same rid (the chunk id's
        // first 8 bytes LE), b = payload bytes.
        use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, RpcHandler};
        let fs = Arc::new(MemFs::new());
        let ring = Arc::new(TraceRing::new(0, 8));
        ring.set_level(Ev::Op as u8);
        let mut h = DeferredPut {
            fs,
            trace: Some(ring.clone()),
            fence: Arc::new(cluster_caps::LaneEpochFence::new(0)),
        };
        let mut id = [0u8; 16];
        id[..8].copy_from_slice(&0x0102030405060708u64.to_le_bytes());
        let body: Vec<u8> = id.iter().copied().chain(b"abc".iter().copied()).collect();
        let req = shinkansen::rpc::dispatch::Request {
            op: 0x10,
            flags: 0,
            tenant: 0,
            epoch: 0,
            request_id: 7,
            peer_key: 0,
            deadline_ms: 0,
            payload: &body,
            segments: None,
        };
        match h.handle(&req) {
            HandlerOutcome::Reply(Reply::Ok { body }) => assert_eq!(&body[..], b"ok"),
            other => panic!("expected ok reply, got {other:?}"),
        }
        let got: Vec<(u64, u64, u64)> = ring.iter().map(|(_, r)| (r.rid, r.a, r.b)).collect();
        assert_eq!(
            got,
            vec![
                (rid_of(&id), OP_PUT_ADMIT, 3),
                (rid_of(&id), OP_PUT_DONE, 3),
            ]
        );
    }

    #[test]
    fn deferred_get_records_found_and_missing_on_the_ring() {
        use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, RpcHandler};
        let fs = Arc::new(MemFs::new());
        let ring = Arc::new(TraceRing::new(0, 8));
        ring.set_level(Ev::Op as u8);
        let mut id = [0u8; 16];
        id[..8].copy_from_slice(&0x42u64.to_le_bytes());
        fs.put(&id, b"xy").unwrap();
        let mut h = DeferredGet {
            fs,
            trace: Some(ring.clone()),
        };
        fn mk(payload: &[u8]) -> shinkansen::rpc::dispatch::Request<'_> {
            shinkansen::rpc::dispatch::Request {
                op: 0x11,
                flags: 0,
                tenant: 0,
                epoch: 0,
                request_id: 1,
                peer_key: 0,
                deadline_ms: 0,
                payload,
                segments: None,
            }
        }
        // Hit: ADMIT + FOUND(b = payload bytes).
        match h.handle(&mk(&id)) {
            HandlerOutcome::Reply(Reply::Ok { body }) => assert_eq!(&body[..], b"xy"),
            other => panic!("expected payload reply, got {other:?}"),
        }
        // Miss: ADMIT + MISSING, a CODE_NOT_FOUND reply.
        let miss = [0xEE; 16];
        match h.handle(&mk(&miss)) {
            HandlerOutcome::Reply(Reply::Err { code, .. }) => {
                assert_eq!(code, shinkansen::rpc::dispatch::CODE_NOT_FOUND)
            }
            other => panic!("expected not-found, got {other:?}"),
        }
        let got: Vec<(u64, u64, u64)> = ring.iter().map(|(_, r)| (r.rid, r.a, r.b)).collect();
        assert_eq!(
            got,
            vec![
                (rid_of(&id), OP_GET_ADMIT, 0),
                (rid_of(&id), OP_GET_FOUND, 2),
                (rid_of(&miss), OP_GET_ADMIT, 0),
                (rid_of(&miss), OP_GET_MISSING, 0),
            ]
        );
    }

    /// Compile-time tie between the two mirror constants (they are
    /// the same number by design: the lane ring reserves exactly
    /// the device's declared SQ demand). shinkansen must NOT depend
    /// on diskio -- this test in snode is what pins them together,
    /// and it is the code-side form of the model's `sized` premise
    /// (lanering.qnt: the device demand the ring budgets for IS the
    /// demand the device declares).
    #[test]
    fn device_ring_reserve_mirrors_the_store_ring_depth() {
        assert_eq!(
            shinkansen::bearer::iouring_batch::DEVICE_RING_RESERVE,
            diskio::device::lane_demand().sq,
            "mirror constants drifted: size the lane ring for the device"
        );
        assert_eq!(diskio::device::lane_demand().sq, diskio::device::RING_DEPTH);
    }

    // -- LaneTask idle-rule unit test ------------------------------------

    use std::net::SocketAddr;

    /// A minimal bearer with a REAL shared ring and a counted
    /// `wait_for_completion`: the idle rule's observable behavior
    /// -- wait invoked only when nothing is pending on the ring --
    /// is pinned through it.
    struct CountBearer {
        ring: Option<Arc<laneio::Ring>>,
        waits: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl Bearer for CountBearer {
        type Peer = SocketAddr;

        fn send(&mut self, _bytes: &[u8], _peer: &SocketAddr) -> std::io::Result<usize> {
            // Accept every datagram: the pump-round test needs a
            // flush whose bytes the bearer took (a refused send
            // books no pump).
            Ok(1)
        }

        fn poll_recv(
            &mut self,
            _buf: &mut [u8],
        ) -> std::io::Result<Option<(usize, SocketAddr)>> {
            Ok(None)
        }

        fn capabilities(&self) -> shinkansen::bearer::Capabilities {
            shinkansen::bearer::Capabilities {
                max_packet: 1500,
                ..shinkansen::bearer::Capabilities::default()
            }
        }

        fn sent_packets(&self) -> usize {
            0
        }

        fn received_packets(&self) -> usize {
            0
        }

        fn shared_ring(&self) -> Option<Arc<laneio::Ring>> {
            self.ring.clone()
        }

        fn wait_for_completion(&mut self, _cap_us: u64) -> std::io::Result<usize> {
            self.waits
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(0)
        }
    }

    #[allow(clippy::type_complexity)] // the task plus its three handles, as the lane hands them out
    fn lane_task_for(
        server: Session<CountBearer>,
    ) -> (
        LaneTask<MemFs, CountBearer>,
        Arc<AtomicBool>,
        Arc<AtomicBool>,
        Arc<std::sync::Mutex<Option<io::Result<()>>>>,
    ) {
        let stop = Arc::new(AtomicBool::new(false));
        let finished = Arc::new(AtomicBool::new(false));
        let outcome = Arc::new(std::sync::Mutex::new(None));
        let task = LaneTask {
            server,
            fs: Arc::new(MemFs::new()),
            fence: None,
            shared_epoch: None,
            #[cfg(feature = "rdma")]
            rdma_lane: None,
            #[cfg(feature = "rdma")]
            rdma_completions_buf: Vec::new(),
            profile: false,
            lane: 0,
            trace: None,
            dump: Arc::new(AtomicBool::new(false)),
            stop: Arc::clone(&stop),
            finished: Arc::clone(&finished),
            outcome: Arc::clone(&outcome),
            census: Arc::new(std::sync::Mutex::new(String::new())),
            stalls: Arc::new(AtomicU64::new(0)),
            stall_rounds: 0,
            stall_reported: false,
            busy_ns: Arc::new(AtomicU64::new(0)),
            idle_ns: Arc::new(AtomicU64::new(0)),
            rounds_with_work: Arc::new(AtomicU64::new(0)),
            rounds_idle: Arc::new(AtomicU64::new(0)),
            rx_errors: Arc::new(AtomicU64::new(0)),
            tx_failed: Arc::new(AtomicU64::new(0)),
            busy_acc_ns: 0,
            idle_acc_ns: 0,
            rounds_work_acc: 0,
            rounds_idle_acc: 0,
            events_buf: Vec::new(),
            completions_buf: Vec::new(),
            spin_rounds: 0,
            lane_rounds: 0,
            prev_served: 0,
            prev_empty: 0,
            prev_claim: 0,
            prev_claimed: 0,
            prev_cqes: 0,
            prev_reaps: 0,
            prev_events: 0,
            prev_handled: 0,
        };
        (task, stop, finished, outcome)
    }

    /// The idle-rule helper's task: a SERVER session over the
    /// counted fake bearer (the established shape).
    #[allow(clippy::type_complexity)] // the task and its three shared slots
    fn idle_task(
        ring: Option<Arc<laneio::Ring>>,
        waits: Arc<std::sync::atomic::AtomicUsize>,
    ) -> (
        LaneTask<MemFs, CountBearer>,
        Arc<AtomicBool>,
        Arc<AtomicBool>,
        Arc<std::sync::Mutex<Option<io::Result<()>>>>,
    ) {
        let bearer = CountBearer {
            ring: ring.clone(),
            waits: waits.clone(),
        };
        lane_task_for(build_server(bearer, Arc::new(MemFs::new()), None))
    }

    fn now_ms() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
    }

    fn waits_of(waits: &std::sync::atomic::AtomicUsize) -> usize {
        waits.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// The idle rule against a real shared ring, with the
    /// adaptive spin: (1) an idle round blocks at once -- the wait
    /// fires when nothing is pending, with no spin rounds before
    /// it; (2) it is SKIPPED while a completion sits parked in a
    /// domain inbox (`has_pending`); (3) it is SKIPPED while SQEs
    /// sit unsent (`queued`) -- and the round's single submit
    /// sends them; (4) the round after a WORK round spins (no
    /// wait), the one after that blocks; (5) the stop path
    /// records `Ok(())` for a backend with nothing to quiesce and
    /// ends the task.
    #[test]
    fn lane_idle_rule_waits_only_when_nothing_is_pending() {
        use shinkansen::reactor::PollTask as _;
        let ring = Arc::new(laneio::Ring::new(64, 64).unwrap());
        let waits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (mut task, stop, finished, outcome) = idle_task(Some(Arc::clone(&ring)), waits.clone());

        // Round 1: idle, nothing armed -- the lane blocks at once
        // (the fake wait fires immediately; no spin rounds first).
        task.poll(now_ms());
        assert_eq!(waits_of(&waits), 1, "an idle round blocks at once");

        // Parked completion in the device inbox: pending work on
        // the ring -- the wait must be skipped.
        ring.park(laneio::tag(laneio::DOMAIN_DEVICE) | 7, 0);
        task.poll(now_ms());
        assert_eq!(waits_of(&waits), 1, "no wait while completions are parked");
        ring.take(laneio::DOMAIN_DEVICE, &mut Vec::new());

        // Unsent SQEs: the round submits them and ARMS the spin --
        // prove the submit happened by the ring's emptiness, with
        // no wait in the round.
        let entry = io_uring::opcode::Nop::new()
            .build()
            .user_data(laneio::tag(laneio::DOMAIN_DEVICE) | 9);
        assert!(ring.push(entry), "SQ has room");
        assert!(ring.queued());
        task.poll(now_ms());
        assert!(!ring.queued(), "the round's one submit sent the SQE");
        assert_eq!(waits_of(&waits), 1, "a work round runs no wait");

        // The armed window: the round right after work spins --
        // `SPIN_ROUNDS_AFTER_WORK` non-blocking polls, no wait.
        for _ in 0..SPIN_ROUNDS_AFTER_WORK {
            task.poll(now_ms());
            assert_eq!(waits_of(&waits), 1, "the spin rounds do not wait");
        }

        // The spin is spent and the idle rounds did no work (they
        // never re-arms): nothing is pending (the SQE went out,
        // the inbox is drained) -- the wait fires exactly once
        // more.
        task.poll(now_ms());
        assert_eq!(
            waits_of(&waits),
            2,
            "past the armed round the lane blocks again"
        );

        // A stop now ends the task with a clean outcome.
        stop.store(true, Ordering::Relaxed);
        let status = task.poll(now_ms());
        assert_eq!(status, shinkansen::reactor::TaskStatus::Done);
        assert!(finished.load(Ordering::Relaxed), "lane-owned flag set");
        let recorded = outcome.lock().unwrap().take();
        assert!(
            matches!(recorded, Some(Ok(()))),
            "quiesce of a nothing-to-do backend is Ok: {recorded:?}"
        );
    }

    /// The adaptive spin's contract, counted through the fake
    /// bearer's `wait_for_completion`: (1) after an idle round the
    /// lane does NOT spin before it blocks -- every idle round
    /// with nothing armed fires the wait; (2) after a round with
    /// work the next round spins first (no wait), and only the
    /// round after that blocks.
    #[test]
    fn lane_spins_only_after_a_round_with_work() {
        use shinkansen::reactor::PollTask as _;
        let ring = Arc::new(laneio::Ring::new(64, 64).unwrap());
        let waits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (mut task, _stop, _finished, _outcome) = idle_task(Some(Arc::clone(&ring)), waits.clone());

        // (1) Idle from the start, nothing armed: three rounds,
        // three waits -- no spin rounds before any block.
        for _ in 0..3 {
            task.poll(now_ms());
        }
        assert_eq!(
            waits_of(&waits),
            3,
            "an idle round blocks immediately: one wait per round, no spin"
        );

        // (2) A round with work (a SQE to submit) arms the spin:
        // the next round polls without waiting; the one after
        // blocks again.
        let entry = io_uring::opcode::Nop::new()
            .build()
            .user_data(laneio::tag(laneio::DOMAIN_DEVICE) | 9);
        assert!(ring.push(entry), "SQ has room");
        task.poll(now_ms()); // the work round: submits, arms
        assert!(!ring.queued(), "the work round submitted the SQE");
        assert_eq!(task.rounds_work_acc, 1, "the submit was work");
        // The armed window: the rounds right after work spin.
        for _ in 0..SPIN_ROUNDS_AFTER_WORK {
            task.poll(now_ms());
        }
        assert_eq!(
            waits_of(&waits),
            3,
            "the rounds after work spin, they do not wait"
        );
        task.poll(now_ms()); // the arm is spent: block
        assert_eq!(waits_of(&waits), 4, "past the armed round the lane blocks");
        // And idle stays idle: no re-arm without work.
        task.poll(now_ms());
        assert_eq!(waits_of(&waits), 5, "an idle round never re-arms the spin");
    }

    /// A bearer with NO shared ring: there is no owed check to
    /// skip the block, so the adaptive rule blocks on every idle
    /// round -- one wait per round, and the round after a work
    /// round still spins first. (Ring steps are no-ops; the attach
    /// is a no-op default too.)
    #[test]
    fn lane_without_shared_ring_keeps_the_plain_idle_wait() {
        use shinkansen::reactor::PollTask as _;
        let waits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (mut task, _stop, _finished, _outcome) = idle_task(None, waits.clone());
        task.poll(now_ms());
        assert_eq!(waits_of(&waits), 1, "the first idle round blocks at once");
        task.poll(now_ms());
        assert_eq!(waits_of(&waits), 2, "every idle round blocks: the plain bearer wait still fires");
        task.poll(now_ms());
        assert_eq!(waits_of(&waits), 3, "one wait per idle round, no spin in between");
    }

    /// A round whose only output was send work (REVIEW.md R8): the
    /// client session's HELLO leaves through the poll's boundary
    /// flush -- no RX event, no disk ticket, no ring submit -- and
    /// the round books busy, not idle. A truly empty round still
    /// books idle, and busy + idle still covers the time inside
    /// poll.
    #[test]
    fn lane_counts_a_pump_round_as_work() {
        use shinkansen::reactor::PollTask as _;
        let waits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let bearer = CountBearer {
            ring: None,
            waits: waits.clone(),
        };
        let peer: SocketAddr = "127.0.0.1:40001".parse().unwrap();
        let server = Session::client(
            bearer,
            shinkansen::transport::Budget::new(64, 65536),
            peer,
        );
        let (mut task, _stop, _finished, _outcome) = lane_task_for(server);

        // One `now` for both rounds: the HELLO re-offer stays past
        // HELLO_RETRY_MS, so round 2 truly has nothing to send.
        let now = now_ms();

        // Round 1: the pump round -- the boundary flush moved the
        // HELLO to the bearer; nothing else happened. Work.
        let t = std::time::Instant::now();
        task.poll(now);
        let inside_us = t.elapsed().as_nanos() as u64 / 1000;
        assert_eq!(
            task.rounds_work_acc, 1,
            "a round that only pumped reply bytes is work"
        );
        assert_eq!(task.rounds_idle_acc, 0, "a work round books no idle");
        assert!(task.busy_acc_ns > 0, "the pump round's span is busy");

        // Round 2: HELLO sent, nothing due, nothing arriving, no
        // tickets: a truly empty round. Idle.
        let t = std::time::Instant::now();
        task.poll(now);
        let inside_us = inside_us + t.elapsed().as_nanos() as u64 / 1000;
        assert_eq!(task.rounds_work_acc, 1, "an empty round is not work");
        assert_eq!(task.rounds_idle_acc, 1);

        // The accounted split covers (only) the time inside poll.
        let acc = task.busy_acc_ns / 1000 + task.idle_acc_ns / 1000;
        assert!(
            acc + 2 >= inside_us && acc <= inside_us + 2,
            "busy + idle must track time inside poll: acc {acc} us vs inside {inside_us} us"
        );
    }

    /// The busy/idle accounting (REVIEW.md R8): a round with work
    /// (here: a SQE the round submits) adds its span to busy; a
    /// round without adds to idle; and the two sum to the time
    /// actually spent inside poll, within a tolerance that only
    /// absorbs the clock-read overhead. The sleeps BETWEEN rounds
    /// are deliberately outside the measured spans -- no assertion
    /// on elapsed wall time, only on the accounted split.
    #[test]
    fn lane_busy_idle_accounting_splits_work_from_spin() {
        let ring = Arc::new(laneio::Ring::new(64, 64).unwrap());
        let waits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (mut task, _stop, _finished, _outcome) =
            idle_task(Some(Arc::clone(&ring)), waits.clone());

        let mut inside_us = 0u64;
        // Stopwatch around one poll: only the time inside poll is
        // comparable to busy + idle.
        fn timed_round(task: &mut LaneTask<MemFs, CountBearer>, inside_us: &mut u64) {
            use shinkansen::reactor::PollTask as _;
            let t = std::time::Instant::now();
            task.poll(now_ms());
            *inside_us += t.elapsed().as_nanos() as u64 / 1000;
        }

        // Round 1: idle, nothing armed -- blocks at once (the fake
        // wait fires), contributes idle.
        timed_round(&mut task, &mut inside_us);
        assert_eq!(task.rounds_idle_acc, 1);
        assert_eq!(task.rounds_work_acc, 0);
        assert_eq!(task.busy_acc_ns, 0);
        assert!(task.idle_acc_ns > 0);

        // Round 2: idle again -- the fake wait fires; still an
        // idle round.
        timed_round(&mut task, &mut inside_us);
        assert_eq!(task.rounds_idle_acc, 2);
        assert_eq!(waits_of(&waits), 2);

        // Round 3: a SQE to submit -- a work round: busy grows, idle
        // does not (a work round runs no idle rule), and it arms
        // the spin.
        let entry = io_uring::opcode::Nop::new()
            .build()
            .user_data(laneio::tag(laneio::DOMAIN_DEVICE) | 9);
        assert!(ring.push(entry), "SQ has room");
        timed_round(&mut task, &mut inside_us);
        assert!(!ring.queued(), "the work round submitted the SQE");
        assert_eq!(task.rounds_work_acc, 1);
        assert_eq!(task.rounds_idle_acc, 2);
        assert!(task.busy_acc_ns > 0);
        let busy_after_work = task.busy_acc_ns;

        // Rounds 4..: the armed window round 3 opened --
        // `SPIN_ROUNDS_AFTER_WORK` spin rounds: no wait, busy stays
        // put, idle grows by one round each.
        for i in 0..SPIN_ROUNDS_AFTER_WORK {
            timed_round(&mut task, &mut inside_us);
            assert_eq!(task.rounds_work_acc, 1);
            assert_eq!(task.rounds_idle_acc, 2 + i as u64 + 1);
            assert_eq!(task.busy_acc_ns, busy_after_work);
            assert_eq!(waits_of(&waits), 2, "armed spin rounds do not wait");
        }

        // Last round: the arm is spent and no spin round re-armed
        // it -- the fake wait fires; idle grows.
        timed_round(&mut task, &mut inside_us);
        assert_eq!(task.rounds_idle_acc, 2 + SPIN_ROUNDS_AFTER_WORK as u64 + 1);
        assert_eq!(waits_of(&waits), 3);

        // The accounted split covers (only) the time inside poll:
        // busy + idle tracks the stopwatch around the five rounds,
        // within a tolerance for the clock reads themselves.
        let acc = task.busy_acc_ns / 1000 + task.idle_acc_ns / 1000;
        assert!(
            acc <= inside_us + 50,
            "accounted {acc}us must not exceed the {inside_us}us spent in poll"
        );
        assert!(
            acc + 50 >= inside_us,
            "accounted {acc}us must cover the {inside_us}us spent in poll"
        );
    }

    // -- LaneTask stall watchdog unit test -------------------------------

    /// A backend whose tickets-in-flight count is a switch: the
    /// watchdog's third "work is outstanding" signal, without a
    /// device. Every other FsBackend method keeps its default.
    struct StuckFs {
        tickets: AtomicU64,
        inner: MemFs,
    }

    impl FsBackend for StuckFs {
        fn put(&self, id: &[u8; 16], body: &[u8]) -> io::Result<()> {
            self.inner.put(id, body)
        }

        fn get(&self, id: &[u8; 16]) -> io::Result<Option<Vec<u8>>> {
            self.inner.get(id)
        }

        fn list(&self) -> io::Result<Vec<[u8; 16]>> {
            self.inner.list()
        }

        fn tickets_in_flight(&self) -> u64 {
            self.tickets.load(Ordering::Relaxed)
        }

        fn pipelined(&self) -> bool {
            true
        }
    }

    /// A lane task over `fs`, on a ring that already holds one parked
    /// (undispatched) completion, tracing every event class.
    fn stall_task(
        ring: &Arc<laneio::Ring>,
        fs: Arc<StuckFs>,
    ) -> (LaneTask<StuckFs, CountBearer>, Arc<AtomicU64>, Arc<TraceRing>) {
        let bearer = CountBearer {
            ring: Some(Arc::clone(ring)),
            waits: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        };
        let server = build_server(bearer, Arc::new(MemFs::new()), None);
        let trace = Arc::new(TraceRing::new(0, 10));
        trace.set_level(Ev::Stall as u8);
        let stalls = Arc::new(AtomicU64::new(0));
        let task = LaneTask {
            server,
            fs,
            fence: None,
            shared_epoch: None,
            #[cfg(feature = "rdma")]
            rdma_lane: None,
            #[cfg(feature = "rdma")]
            rdma_completions_buf: Vec::new(),
            profile: false,
            lane: 0,
            trace: Some(Arc::clone(&trace)),
            dump: Arc::new(AtomicBool::new(false)),
            stop: Arc::new(AtomicBool::new(false)),
            finished: Arc::new(AtomicBool::new(false)),
            outcome: Arc::new(std::sync::Mutex::new(None)),
            census: Arc::new(std::sync::Mutex::new(String::new())),
            stalls: Arc::clone(&stalls),
            stall_rounds: 0,
            stall_reported: false,
            busy_ns: Arc::new(AtomicU64::new(0)),
            idle_ns: Arc::new(AtomicU64::new(0)),
            rounds_with_work: Arc::new(AtomicU64::new(0)),
            rounds_idle: Arc::new(AtomicU64::new(0)),
            rx_errors: Arc::new(AtomicU64::new(0)),
            tx_failed: Arc::new(AtomicU64::new(0)),
            busy_acc_ns: 0,
            idle_acc_ns: 0,
            rounds_work_acc: 0,
            rounds_idle_acc: 0,
            events_buf: Vec::new(),
            completions_buf: Vec::new(),
            spin_rounds: 0,
            lane_rounds: 0,
            prev_served: 0,
            prev_empty: 0,
            prev_claim: 0,
            prev_claimed: 0,
            prev_cqes: 0,
            prev_reaps: 0,
            prev_events: 0,
            prev_handled: 0,
        };
        (task, stalls, trace)
    }

    fn stall_records(ring: &TraceRing) -> Vec<(u64, u64)> {
        ring.iter()
            .filter(|(_, r)| r.ev == Ev::Stall as u8)
            .map(|(_, r)| (r.a, r.b))
            .collect()
    }

    /// The watchdog: unproductive rounds with work outstanding are
    /// counted; crossing STALL_ROUNDS fires exactly ONE Ev::Stall and
    /// ONE counter bump per episode (more rounds do not repeat it);
    /// the episode ends when the work drains or a round is
    /// productive, and a later episode fires again.
    #[test]
    fn stall_watchdog_fires_once_per_episode_and_resets() {
        use shinkansen::reactor::PollTask as _;
        let ring = Arc::new(laneio::Ring::new(64, 64).unwrap());
        let fs = Arc::new(StuckFs {
            tickets: AtomicU64::new(1),
            inner: MemFs::new(),
        });
        let (mut task, stalls, trace) = stall_task(&ring, Arc::clone(&fs));

        // No parked completion yet: tickets in flight alone are
        // outstanding work. Below the threshold: counted, silent.
        for _ in 0..STALL_ROUNDS - 1 {
            task.poll(now_ms());
        }
        assert_eq!(stalls.load(Ordering::Relaxed), 0, "below the threshold");
        assert!(stall_records(&trace).is_empty());

        // The threshold: one record, one bump.
        task.poll(now_ms());
        assert_eq!(stalls.load(Ordering::Relaxed), 1);
        let recs = stall_records(&trace);
        assert_eq!(recs.len(), 1, "one Ev::Stall per episode: {recs:?}");
        assert_eq!(recs[0].0, STALL_ROUNDS as u64, "a = the round count");
        // b: bit 2 (4) = tickets in flight; no parked, no queued.
        assert_eq!(recs[0].1, 4);

        // Many more unproductive rounds: still one per episode.
        for _ in 0..500 {
            task.poll(now_ms());
        }
        assert_eq!(stalls.load(Ordering::Relaxed), 1, "no repeat within an episode");
        assert_eq!(stall_records(&trace).len(), 1);

        // The work drains: the episode ends (the next stall is a new
        // one, counted from zero rounds).
        fs.tickets.store(0, Ordering::Relaxed);
        task.poll(now_ms());
        // A second episode, this time with a parked completion too
        // (bit 1) and tickets (bit 2): a and b reflect the new state.
        ring.park(laneio::tag(laneio::DOMAIN_DEVICE) | 1, 0);
        fs.tickets.store(3, Ordering::Relaxed);
        for _ in 0..STALL_ROUNDS {
            task.poll(now_ms());
        }
        assert_eq!(stalls.load(Ordering::Relaxed), 2, "a new episode fires again");
        let recs = stall_records(&trace);
        assert_eq!(recs.len(), 2);
        assert_eq!(recs[1].0, STALL_ROUNDS as u64, "count restarts after a reset");
        assert_eq!(recs[1].1, 5, "parked (1) + tickets (4)");
    }

    /// With nothing outstanding, unproductive rounds are just idle:
    /// the watchdog stays silent however long the lane idles.
    #[test]
    fn stall_watchdog_is_silent_when_idle() {
        use shinkansen::reactor::PollTask as _;
        let ring = Arc::new(laneio::Ring::new(64, 64).unwrap());
        let (mut task, stalls, trace) = stall_task(
            &ring,
            Arc::new(StuckFs {
                tickets: AtomicU64::new(0),
                inner: MemFs::new(),
            }),
        );
        for _ in 0..STALL_ROUNDS * 3 {
            task.poll(now_ms());
        }
        assert_eq!(stalls.load(Ordering::Relaxed), 0);
        assert!(stall_records(&trace).is_empty());
    }

    #[test]
    fn runtime_map_epoch_fencing_handlers() {
        use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler};
        let fence = Arc::new(cluster_caps::LaneEpochFence::new(0));
        let mut put = DeferredPut {
            fs: Arc::new(MemFs::new()),
            trace: None,
            fence: Arc::clone(&fence),
        };
        let mut install = InstallEpoch { fence };
        let put_body = [0x11u8; 20];
        let make_req = |op, epoch, payload| Request {
            op,
            flags: 0,
            tenant: 0,
            epoch,
            deadline_ms: 0,
            request_id: 1,
            peer_key: 1,
            payload,
            segments: None,
        };

        // Initially epoch=0 succeeds.
        match put.handle(&make_req(0x10, 0, &put_body)) {
            HandlerOutcome::Reply(Reply::Ok { .. }) => {}
            other => panic!("expected Ok for initial epoch=0 PUT, got {other:?}"),
        }

        // Install epoch=5.
        let e5 = 5u64.to_le_bytes();
        match install.handle(&make_req(0x13, 0, &e5)) {
            HandlerOutcome::Reply(Reply::Ok { body }) => {
                assert_eq!(body.as_ref(), &e5);
            }
            other => panic!("expected Ok installing epoch=5, got {other:?}"),
        }

        // PUT with epoch=4 is rejected with CODE_STALE_EPOCH.
        match put.handle(&make_req(0x10, 4, &put_body)) {
            HandlerOutcome::Reply(Reply::Err { code, .. }) => {
                assert_eq!(code, cluster_caps::CODE_STALE_EPOCH);
            }
            other => panic!("expected CODE_STALE_EPOCH for epoch=4 PUT, got {other:?}"),
        }

        // PUT with epoch=5 succeeds.
        match put.handle(&make_req(0x10, 5, &put_body)) {
            HandlerOutcome::Reply(Reply::Ok { .. }) => {}
            other => panic!("expected Ok for epoch=5 PUT, got {other:?}"),
        }

        // Installing epoch=3 fails with CODE_STALE_EPOCH.
        let e3 = 3u64.to_le_bytes();
        match install.handle(&make_req(0x13, 0, &e3)) {
            HandlerOutcome::Reply(Reply::Err { code, .. }) => {
                assert_eq!(code, cluster_caps::CODE_STALE_EPOCH);
            }
            other => panic!("expected CODE_STALE_EPOCH installing epoch=3, got {other:?}"),
        }
    }

    #[test]
    fn pool_scoped_handlers_and_epoch_fencing() {
        use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler};
        let fs = Arc::new(MemFs::new());
        let table = Arc::new(PoolChunkTable::new());
        let fence = Arc::new(cluster_caps::LaneEpochFence::new(2));
        let mut put = PoolPut {
            fs: Arc::clone(&fs),
            table: Arc::clone(&table),
            fence: Arc::clone(&fence),
            lane_count: 1,
        };
        let mut get = PoolGet {
            fs: Arc::clone(&fs),
            table: Arc::clone(&table),
            lane_count: 1,
        };
        let mut list = PoolList {
            fs: Arc::clone(&fs),
            table: Arc::clone(&table),
            lane_count: 1,
        };
        let mut del = PoolDelete {
            fs,
            table,
            lane_count: 1,
        };
        let make_req = |op, epoch, payload| Request {
            op,
            flags: 0,
            tenant: 0,
            epoch,
            deadline_ms: 0,
            request_id: 1,
            peer_key: 1,
            payload,
            segments: None,
        };
        let id = [0xAAu8; 16];

        // Stale epoch rejected on 0x15.
        let mut put1 = Vec::new();
        put1.extend_from_slice(&1u32.to_le_bytes());
        put1.extend_from_slice(&id);
        put1.extend_from_slice(b"pool-one");
        match put.handle(&make_req(OP_POOL_PUT, 1, &put1)) {
            HandlerOutcome::Reply(Reply::Err { code, .. }) => {
                assert_eq!(code, cluster_caps::CODE_STALE_EPOCH);
            }
            other => panic!("expected CODE_STALE_EPOCH, got {other:?}"),
        }

        // Write same chunk_id into pool 1 and pool 2.
        match put.handle(&make_req(OP_POOL_PUT, 2, &put1)) {
            HandlerOutcome::Reply(Reply::Ok { .. }) => {}
            other => panic!("expected Ok for pool 1 put, got {other:?}"),
        }
        let mut put2 = Vec::new();
        put2.extend_from_slice(&2u32.to_le_bytes());
        put2.extend_from_slice(&id);
        put2.extend_from_slice(b"pool-two");
        match put.handle(&make_req(OP_POOL_PUT, 2, &put2)) {
            HandlerOutcome::Reply(Reply::Ok { .. }) => {}
            other => panic!("expected Ok for pool 2 put, got {other:?}"),
        }

        // Pool isolation on GET.
        let mut key1 = Vec::new();
        key1.extend_from_slice(&1u32.to_le_bytes());
        key1.extend_from_slice(&id);
        match get.handle(&make_req(OP_POOL_GET, 0, &key1)) {
            HandlerOutcome::Reply(Reply::Ok { body }) => assert_eq!(body.as_ref(), b"pool-one"),
            other => panic!("expected pool-one, got {other:?}"),
        }
        let mut key2 = Vec::new();
        key2.extend_from_slice(&2u32.to_le_bytes());
        key2.extend_from_slice(&id);
        match get.handle(&make_req(OP_POOL_GET, 0, &key2)) {
            HandlerOutcome::Reply(Reply::Ok { body }) => assert_eq!(body.as_ref(), b"pool-two"),
            other => panic!("expected pool-two, got {other:?}"),
        }

        // LIST pool 1 returns only 1 chunk.
        let mut list1 = Vec::new();
        list1.extend_from_slice(&1u32.to_le_bytes());
        list1.extend_from_slice(&[0u8; 16]);
        list1.extend_from_slice(&10u32.to_le_bytes());
        match list.handle(&make_req(OP_POOL_LIST, 0, &list1)) {
            HandlerOutcome::Reply(Reply::Ok { body }) => {
                assert_eq!(u32::from_le_bytes(body[..4].try_into().unwrap()), 1);
                assert_eq!(&body[4..20], &id);
            }
            other => panic!("expected list result, got {other:?}"),
        }

        // DELETE pool 1 leaves pool 2 intact.
        match del.handle(&make_req(OP_POOL_DELETE, 0, &key1)) {
            HandlerOutcome::Reply(Reply::Ok { .. }) => {}
            other => panic!("expected Ok on delete, got {other:?}"),
        }
        match get.handle(&make_req(OP_POOL_GET, 0, &key2)) {
            HandlerOutcome::Reply(Reply::Ok { body }) => assert_eq!(body.as_ref(), b"pool-two"),
            other => panic!("expected pool-two after pool-1 delete, got {other:?}"),
        }
    }

    #[test]
    fn ram_pool_byte_cap_enforced() {
        let table = PoolChunkTable::with_cap(16);
        let id1 = [1u8; 16];
        let id2 = [2u8; 16];
        // Fits within 16-byte cap.
        assert!(table.put(1, id1, b"0123456789").is_ok());
        // Adding 7 bytes would exceed 16 -> rejected.
        assert!(table.put(1, id2, b"abcdefg").is_err());
        // Overwriting id1 with 16 bytes fits (replaces 10 bytes).
        assert!(table.put(1, id1, b"0123456789abcdef").is_ok());
        // Deleting id1 frees its bytes.
        assert!(table.delete(1, &id1));
        assert!(table.put(1, id2, b"abcdefg").is_ok());
    }

    #[test]
    fn pool_append_and_seal_ram_handlers() {
        use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler};
        let fs = Arc::new(MemFs::new());
        let table = Arc::new(PoolChunkTable::with_cap(20));
        let fence = Arc::new(cluster_caps::LaneEpochFence::new(3));
        let mut put = PoolPut {
            fs: Arc::clone(&fs),
            table: Arc::clone(&table),
            fence: Arc::clone(&fence),
            lane_count: 1,
        };
        let mut get = PoolGet {
            fs: Arc::clone(&fs),
            table: Arc::clone(&table),
            lane_count: 1,
        };
        let mut del = PoolDelete {
            fs: Arc::clone(&fs),
            table: Arc::clone(&table),
            lane_count: 1,
        };
        let mut append = PoolAppend {
            fs: Arc::clone(&fs),
            table: Arc::clone(&table),
            fence: Arc::clone(&fence),
            lane_count: 1,
        };
        let mut seal = PoolSeal {
            fs: Arc::clone(&fs),
            table: Arc::clone(&table),
            fence: Arc::clone(&fence),
            lane_count: 1,
        };
        fn make_req(op: u8, epoch: u64, payload: &[u8]) -> Request<'_> {
            Request {
                op,
                flags: 0,
                tenant: 0,
                epoch,
                deadline_ms: 0,
                request_id: 1,
                peer_key: 1,
                payload,
                segments: None,
            }
        }
        let append_body = |pool: u32, id: &[u8; 16], off: u64, data: &[u8]| {
            let mut v = Vec::with_capacity(28 + data.len());
            v.extend_from_slice(&pool.to_le_bytes());
            v.extend_from_slice(id);
            v.extend_from_slice(&off.to_le_bytes());
            v.extend_from_slice(data);
            v
        };
        let key_body = |pool: u32, id: &[u8; 16]| {
            let mut v = Vec::with_capacity(20);
            v.extend_from_slice(&pool.to_le_bytes());
            v.extend_from_slice(id);
            v
        };

        let id = [0x11u8; 16];
        let missing = [0x22u8; 16];

        // Stale epoch rejected on both append and seal.
        let req_stale = append_body(1, &id, 0, b"hello");
        match append.handle(&make_req(OP_POOL_APPEND, 2, &req_stale)) {
            HandlerOutcome::Reply(Reply::Err { code, .. }) => {
                assert_eq!(code, cluster_caps::CODE_STALE_EPOCH);
            }
            other => panic!("expected CODE_STALE_EPOCH on append, got {other:?}"),
        }
        let seal_req = key_body(1, &id);
        match seal.handle(&make_req(OP_POOL_SEAL, 2, &seal_req)) {
            HandlerOutcome::Reply(Reply::Err { code, .. }) => {
                assert_eq!(code, cluster_caps::CODE_STALE_EPOCH);
            }
            other => panic!("expected CODE_STALE_EPOCH on seal, got {other:?}"),
        }

        // Non-zero offset on missing chunk and seal on missing chunk return CODE_NOT_FOUND.
        let miss_off = append_body(1, &missing, 5, b"x");
        match append.handle(&make_req(OP_POOL_APPEND, 3, &miss_off)) {
            HandlerOutcome::Reply(Reply::Err { code, .. }) => {
                assert_eq!(code, shinkansen::rpc::dispatch::CODE_NOT_FOUND);
            }
            other => panic!("expected CODE_NOT_FOUND on missing non-zero append, got {other:?}"),
        }
        let miss_seal = key_body(1, &missing);
        match seal.handle(&make_req(OP_POOL_SEAL, 3, &miss_seal)) {
            HandlerOutcome::Reply(Reply::Err { code, .. }) => {
                assert_eq!(code, shinkansen::rpc::dispatch::CODE_NOT_FOUND);
            }
            other => panic!("expected CODE_NOT_FOUND on missing seal, got {other:?}"),
        }

        // Auto-create at offset 0 and multi-block sequential append.
        let a1 = append_body(1, &id, 0, b"hello ");
        match append.handle(&make_req(OP_POOL_APPEND, 3, &a1)) {
            HandlerOutcome::Reply(Reply::Ok { body }) => {
                assert_eq!(u64::from_le_bytes(body.as_ref().try_into().unwrap()), 6);
            }
            other => panic!("expected Ok(6), got {other:?}"),
        }
        let a2 = append_body(1, &id, 6, b"world!");
        match append.handle(&make_req(OP_POOL_APPEND, 3, &a2)) {
            HandlerOutcome::Reply(Reply::Ok { body }) => {
                assert_eq!(u64::from_le_bytes(body.as_ref().try_into().unwrap()), 12);
            }
            other => panic!("expected Ok(12), got {other:?}"),
        }

        // Offset mismatch rejected (too low and too high).
        for bad_off in [0u64, 5, 13] {
            let bad = append_body(1, &id, bad_off, b"x");
            match append.handle(&make_req(OP_POOL_APPEND, 3, &bad)) {
                HandlerOutcome::Reply(Reply::Err { code, .. }) => {
                    assert_eq!(code, CODE_OFFSET_MISMATCH);
                }
                other => panic!("expected CODE_OFFSET_MISMATCH for off={bad_off}, got {other:?}"),
            }
        }

        // Byte cap enforced (12 + 9 > 20) without mutating existing chunk.
        let over = append_body(1, &id, 12, b"123456789");
        match append.handle(&make_req(OP_POOL_APPEND, 3, &over)) {
            HandlerOutcome::Reply(Reply::Err { code, .. }) => {
                assert_eq!(code, CODE_RESOURCE_EXHAUSTED);
            }
            other => panic!("expected CODE_RESOURCE_EXHAUSTED, got {other:?}"),
        }
        match get.handle(&make_req(OP_POOL_GET, 0, &seal_req)) {
            HandlerOutcome::Reply(Reply::Ok { body }) => assert_eq!(body.as_ref(), b"hello world!"),
            other => panic!("expected unchanged bytes after cap error, got {other:?}"),
        }

        // Seal and idempotent double-seal return final_len = 12.
        for _ in 0..2 {
            match seal.handle(&make_req(OP_POOL_SEAL, 3, &seal_req)) {
                HandlerOutcome::Reply(Reply::Ok { body }) => {
                    assert_eq!(u64::from_le_bytes(body.as_ref().try_into().unwrap()), 12);
                }
                other => panic!("expected Ok(12) on seal, got {other:?}"),
            }
        }

        // Post-seal append rejected with CODE_SEALED.
        let post_seal = append_body(1, &id, 12, b"!");
        match append.handle(&make_req(OP_POOL_APPEND, 3, &post_seal)) {
            HandlerOutcome::Reply(Reply::Err { code, .. }) => assert_eq!(code, CODE_SEALED),
            other => panic!("expected CODE_SEALED, got {other:?}"),
        }

        // PoolPut overwrites and clears sealed flag; append works again.
        let mut overwrite = key_body(1, &id);
        overwrite.extend_from_slice(b"new");
        match put.handle(&make_req(OP_POOL_PUT, 3, &overwrite)) {
            HandlerOutcome::Reply(Reply::Ok { .. }) => {}
            other => panic!("expected Ok on overwrite put, got {other:?}"),
        }
        let after_put = append_body(1, &id, 3, b"!");
        match append.handle(&make_req(OP_POOL_APPEND, 3, &after_put)) {
            HandlerOutcome::Reply(Reply::Ok { body }) => {
                assert_eq!(u64::from_le_bytes(body.as_ref().try_into().unwrap()), 4);
            }
            other => panic!("expected Ok(4) after overwrite put, got {other:?}"),
        }

        // Seal then delete clears sealed flag; re-create at offset 0 works.
        assert!(matches!(
            seal.handle(&make_req(OP_POOL_SEAL, 3, &seal_req)),
            HandlerOutcome::Reply(Reply::Ok { .. })
        ));
        assert!(matches!(
            del.handle(&make_req(OP_POOL_DELETE, 0, &seal_req)),
            HandlerOutcome::Reply(Reply::Ok { .. })
        ));
        let recreate = append_body(1, &id, 0, b"again");
        match append.handle(&make_req(OP_POOL_APPEND, 3, &recreate)) {
            HandlerOutcome::Reply(Reply::Ok { body }) => {
                assert_eq!(u64::from_le_bytes(body.as_ref().try_into().unwrap()), 5);
            }
            other => panic!("expected Ok(5) after delete + recreate, got {other:?}"),
        }
    }

    #[test]
    fn pool_append_and_seal_extent_fs_durable_reopen() {
        use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler};
        let path = std::env::temp_dir().join(format!(
            "snode_extent_pool_append_{}.img",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        let cfg = diskio::ExtentFormatConfig {
            device_class: diskio::DeviceClass::Nvme,
            shard_count: Some(1),
            alloc_unit_bytes: 8192,
            unit_count: 8,
            shard_meta_len: 1024 * 1024,
        };
        diskio::format_extent_store(&path, &cfg).expect("format extent store");

        fn make_req(op: u8, epoch: u64, payload: &[u8]) -> Request<'_> {
            Request {
                op,
                flags: 0,
                tenant: 0,
                epoch,
                deadline_ms: 0,
                request_id: 1,
                peer_key: 1,
                payload,
                segments: None,
            }
        }
        let append_body = |pool: u32, id: &[u8; 16], off: u64, data: &[u8]| {
            let mut v = Vec::with_capacity(28 + data.len());
            v.extend_from_slice(&pool.to_le_bytes());
            v.extend_from_slice(id);
            v.extend_from_slice(&off.to_le_bytes());
            v.extend_from_slice(data);
            v
        };
        let key_body = |pool: u32, id: &[u8; 16]| {
            let mut v = Vec::with_capacity(20);
            v.extend_from_slice(&pool.to_le_bytes());
            v.extend_from_slice(id);
            v
        };

        let pool_id = 7u32;
        let id = [0x5Au8; 16];
        let b1 = vec![0x11u8; 3000];
        let b2 = vec![0x22u8; 4000];
        let b3 = vec![0x33u8; 3000]; // spans across 8192-byte unit boundary
        let mut expected = Vec::with_capacity(10_000);
        expected.extend_from_slice(&b1);
        expected.extend_from_slice(&b2);
        expected.extend_from_slice(&b3);

        // Open, multi-block append, check offset mismatch, seal, double-seal, reject post-seal.
        {
            let (mgr, mut lanes) = diskio::open_lanes(&path, 1).expect("open extent store");
            let fs = Arc::new(extent_fs::ExtentFs::new(lanes.pop().unwrap(), 1));
            let table = Arc::new(PoolChunkTable::new());
            let fence = Arc::new(cluster_caps::LaneEpochFence::new(1));
            let mut append = PoolAppend {
                fs: Arc::clone(&fs),
                table: Arc::clone(&table),
                fence: Arc::clone(&fence),
                lane_count: 1,
            };
            let mut seal = PoolSeal {
                fs: Arc::clone(&fs),
                table: Arc::clone(&table),
                fence: Arc::clone(&fence),
                lane_count: 1,
            };

            let r1 = append_body(pool_id, &id, 0, &b1);
            match append.handle(&make_req(OP_POOL_APPEND, 1, &r1)) {
                HandlerOutcome::Reply(Reply::Ok { body }) => {
                    assert_eq!(u64::from_le_bytes(body.as_ref().try_into().unwrap()), 3000);
                }
                other => panic!("expected Ok(3000), got {other:?}"),
            }
            let r_bad = append_body(pool_id, &id, 2999, &b2);
            match append.handle(&make_req(OP_POOL_APPEND, 1, &r_bad)) {
                HandlerOutcome::Reply(Reply::Err { code, .. }) => {
                    assert_eq!(code, CODE_OFFSET_MISMATCH);
                }
                other => panic!("expected CODE_OFFSET_MISMATCH, got {other:?}"),
            }
            let r2 = append_body(pool_id, &id, 3000, &b2);
            match append.handle(&make_req(OP_POOL_APPEND, 1, &r2)) {
                HandlerOutcome::Reply(Reply::Ok { body }) => {
                    assert_eq!(u64::from_le_bytes(body.as_ref().try_into().unwrap()), 7000);
                }
                other => panic!("expected Ok(7000), got {other:?}"),
            }
            let r3 = append_body(pool_id, &id, 7000, &b3);
            match append.handle(&make_req(OP_POOL_APPEND, 1, &r3)) {
                HandlerOutcome::Reply(Reply::Ok { body }) => {
                    assert_eq!(u64::from_le_bytes(body.as_ref().try_into().unwrap()), 10_000);
                }
                other => panic!("expected Ok(10000), got {other:?}"),
            }
            let seal_req = key_body(pool_id, &id);
            for _ in 0..2 {
                match seal.handle(&make_req(OP_POOL_SEAL, 1, &seal_req)) {
                    HandlerOutcome::Reply(Reply::Ok { body }) => {
                        assert_eq!(u64::from_le_bytes(body.as_ref().try_into().unwrap()), 10_000);
                    }
                    other => panic!("expected Ok(10000) on seal, got {other:?}"),
                }
            }
            let r_post = append_body(pool_id, &id, 10_000, b"nope");
            match append.handle(&make_req(OP_POOL_APPEND, 1, &r_post)) {
                HandlerOutcome::Reply(Reply::Err { code, .. }) => assert_eq!(code, CODE_SEALED),
                other => panic!("expected CODE_SEALED, got {other:?}"),
            }
            drop(append);
            drop(seal);
            drop(fs);
            mgr.shutdown();
        }

        // Reopen and verify exact bytes and durable sealed flag.
        {
            let (mgr, mut lanes) = diskio::open_lanes(&path, 1).expect("reopen extent store");
            let fs = Arc::new(extent_fs::ExtentFs::new(lanes.pop().unwrap(), 1));
            let table = Arc::new(PoolChunkTable::new());
            let fence = Arc::new(cluster_caps::LaneEpochFence::new(1));
            let mut get = PoolGet {
                fs: Arc::clone(&fs),
                table: Arc::clone(&table),
                lane_count: 1,
            };
            let mut append = PoolAppend {
                fs: Arc::clone(&fs),
                table: Arc::clone(&table),
                fence: Arc::clone(&fence),
                lane_count: 1,
            };
            let key = key_body(pool_id, &id);
            match get.handle(&make_req(OP_POOL_GET, 0, &key)) {
                HandlerOutcome::Reply(Reply::Ok { body }) => assert_eq!(body.as_ref(), &expected[..]),
                other => panic!("expected durable appended bytes after reopen, got {other:?}"),
            }
            let r_post = append_body(pool_id, &id, 10_000, b"nope");
            match append.handle(&make_req(OP_POOL_APPEND, 1, &r_post)) {
                HandlerOutcome::Reply(Reply::Err { code, .. }) => assert_eq!(code, CODE_SEALED),
                other => panic!("expected CODE_SEALED after reopen, got {other:?}"),
            }
            drop(get);
            drop(append);
            drop(fs);
            mgr.shutdown();
        }

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn pool_get_range_ram_and_durable() {
        use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler};
        use std::sync::atomic::{AtomicU64, Ordering};

        fn range_body(pool_id: u32, id: &[u8; 16], offset: u64, len: u32) -> Vec<u8> {
            let mut v = Vec::with_capacity(32);
            v.extend_from_slice(&pool_id.to_le_bytes());
            v.extend_from_slice(id);
            v.extend_from_slice(&offset.to_le_bytes());
            v.extend_from_slice(&len.to_le_bytes());
            v
        }

        fn put_body(pool_id: u32, id: &[u8; 16], body: &[u8]) -> Vec<u8> {
            let mut v = Vec::with_capacity(20 + body.len());
            v.extend_from_slice(&pool_id.to_le_bytes());
            v.extend_from_slice(id);
            v.extend_from_slice(body);
            v
        }

        fn make_req(op: u8, epoch: u64, payload: &[u8]) -> Request<'_> {
            Request {
                op,
                flags: 0,
                tenant: 0,
                epoch,
                request_id: 0,
                peer_key: 0,
                deadline_ms: 0,
                payload,
                segments: None,
            }
        }

        fn assert_range_cases<B: FsBackend + ?Sized>(
            put: &mut PoolPut<B>,
            get_range: &mut PoolGetRange<B>,
        ) {
            let pool_id = 7u32;
            let id = [0x42u8; 16];
            let missing_id = [0x99u8; 16];
            let data: Vec<u8> = (0..10_000u32).map(|i| (i % 251) as u8).collect();

            match put.handle(&make_req(OP_POOL_PUT, 1, &put_body(pool_id, &id, &data))) {
                HandlerOutcome::Reply(Reply::Ok { .. }) => {}
                other => panic!("expected Ok on pool_put, got {other:?}"),
            }

            // Head
            match get_range.handle(&make_req(OP_POOL_GET_RANGE, 0, &range_body(pool_id, &id, 0, 128))) {
                HandlerOutcome::Reply(Reply::Ok { body }) => assert_eq!(body.as_ref(), &data[0..128]),
                other => panic!("expected head range, got {other:?}"),
            }
            // Middle
            match get_range.handle(&make_req(OP_POOL_GET_RANGE, 0, &range_body(pool_id, &id, 4000, 512))) {
                HandlerOutcome::Reply(Reply::Ok { body }) => assert_eq!(body.as_ref(), &data[4000..4512]),
                other => panic!("expected middle range, got {other:?}"),
            }
            // Tail
            match get_range.handle(&make_req(OP_POOL_GET_RANGE, 0, &range_body(pool_id, &id, 9900, 100))) {
                HandlerOutcome::Reply(Reply::Ok { body }) => assert_eq!(body.as_ref(), &data[9900..10000]),
                other => panic!("expected tail range, got {other:?}"),
            }
            // Clamped past EOF
            match get_range.handle(&make_req(OP_POOL_GET_RANGE, 0, &range_body(pool_id, &id, 9950, 500))) {
                HandlerOutcome::Reply(Reply::Ok { body }) => assert_eq!(body.as_ref(), &data[9950..10000]),
                other => panic!("expected clamped range, got {other:?}"),
            }
            // offset == len -> empty
            match get_range.handle(&make_req(OP_POOL_GET_RANGE, 0, &range_body(pool_id, &id, 10_000, 64))) {
                HandlerOutcome::Reply(Reply::Ok { body }) => assert!(body.is_empty()),
                other => panic!("expected empty at EOF, got {other:?}"),
            }
            // offset > len -> empty
            match get_range.handle(&make_req(OP_POOL_GET_RANGE, 0, &range_body(pool_id, &id, 20_000, 64))) {
                HandlerOutcome::Reply(Reply::Ok { body }) => assert!(body.is_empty()),
                other => panic!("expected empty past EOF, got {other:?}"),
            }
            // Missing chunk -> CODE_NOT_FOUND
            match get_range.handle(&make_req(OP_POOL_GET_RANGE, 0, &range_body(pool_id, &missing_id, 0, 16))) {
                HandlerOutcome::Reply(Reply::Err { code, .. }) => {
                    assert_eq!(code, shinkansen::rpc::dispatch::CODE_NOT_FOUND)
                }
                other => panic!("expected CODE_NOT_FOUND, got {other:?}"),
            }
        }

        // RAM PoolChunkTable backend
        {
            let fs = Arc::new(MemFs::new());
            let table = Arc::new(PoolChunkTable::new());
            let fence = Arc::new(cluster_caps::LaneEpochFence::new(1));
            let mut put = PoolPut {
                fs: Arc::clone(&fs),
                table: Arc::clone(&table),
                fence,
                lane_count: 1,
            };
            let mut get_range = PoolGetRange {
                fs,
                table,
                lane_count: 1,
            };
            assert_range_cases(&mut put, &mut get_range);
        }

        // Durable ExtentFs backend
        {
            static NEXT_ID: AtomicU64 = AtomicU64::new(1);
            let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir()
                .join(format!("snode-pool-get-range-{}-{id}.img", std::process::id()));
            let _ = std::fs::remove_file(&path);
            let cfg = diskio::ExtentFormatConfig {
                device_class: diskio::DeviceClass::Nvme,
                shard_count: Some(1),
                alloc_unit_bytes: 8192,
                unit_count: 8,
                shard_meta_len: 1024 * 1024,
            };
            diskio::format_extent_store(&path, &cfg).expect("format extent store");

            let (mgr, mut lanes) = diskio::open_lanes(&path, 1).expect("open extent store");
            let fs = Arc::new(extent_fs::ExtentFs::new(lanes.pop().unwrap(), 1));
            let table = Arc::new(PoolChunkTable::new());
            let fence = Arc::new(cluster_caps::LaneEpochFence::new(1));
            let mut put = PoolPut {
                fs: Arc::clone(&fs),
                table: Arc::clone(&table),
                fence,
                lane_count: 1,
            };
            let mut get_range = PoolGetRange {
                fs,
                table,
                lane_count: 1,
            };
            assert_range_cases(&mut put, &mut get_range);
            drop(put);
            drop(get_range);
            mgr.shutdown();
            let _ = std::fs::remove_file(&path);
        }
    }
}
