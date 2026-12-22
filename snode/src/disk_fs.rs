//! DiskFs adapter: `SegmentStore` (diskio crate) as an `FsBackend`.
//!
//! The segment store itself lives in diskio (`SegmentStore`:
//! superblocks, metadata log, append-only segments with commit
//! blocks, scan recovery, fsck -- all IO through `BlockDevice`,
//! direct only, no buffered writes). This module is the snode-side
//! surface the bench and handlers already use: `DiskFs::open`
//! with `DiskOpts` geometry knobs, plus the `FsBackend` trait
//! (put/get/list/flush/stats) delegating to the store.

use std::collections::{HashMap, VecDeque};
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;

pub use diskio::store::FsckReport;
use diskio::{DeviceConfig, IoMode, SegmentStore, StoreConfig};
pub use diskio::FlushPolicy;
use diskio::device::{IoCounters, is_attached_error};
use shinkansen::rpc::dispatch::HandlerOutcome;

use crate::{FsBackend, Submit, TicketOutcome};

/// Reply builder registered for one pipelined ticket.
type CompletionBuilder =
    Box<dyn FnOnce(TicketOutcome) -> HandlerOutcome + Send>;

/// Geometry knobs for the segment store (bench/tool surface):
/// image size for regular files (block devices derive their own),
/// segment size, metadata-log size.
#[derive(Clone, Copy, Debug)]
pub struct DiskOpts {
    pub total_bytes: u64,
    pub segment_size: u64,
    pub log_len: u64,
    /// Read-path payload CRC gate (REVIEW.md R13, default on);
    /// threads to `StoreConfig::verify_on_read`. The write-path
    /// checksum is always computed regardless.
    pub verify_on_read: bool,
    pub flush_policy: FlushPolicy,
    /// Stage ops as split-phase tickets (deferred handler
    /// completions; the lane never blocks on disk IO). Default
    /// false: operations execute synchronously on the caller.
    pub pipelined: bool,
    /// Cap on the adapter's pending-put bytes (tests: shrink it to
    /// exercise the overload refusal). `None` = the default
    /// (`PENDING_CAP_BYTES`).
    pub pending_cap_bytes: Option<u64>,
}

impl Default for DiskOpts {
    /// Prototype defaults: a 25 GiB image, 256 MiB segments, 32 MiB log.
    fn default() -> Self {
        Self {
            total_bytes: 25 * 1024 * 1024 * 1024,
            segment_size: 256 * 1024 * 1024,
            log_len: 32 * 1024 * 1024,
            verify_on_read: true,
            flush_policy: FlushPolicy::Delayed,
            pipelined: true,
            pending_cap_bytes: None,
        }
    }
}

fn dev_cfg(path: &Path, opts: DiskOpts, read_only: bool) -> DeviceConfig {
    DeviceConfig {
        path: path.to_path_buf(),
        mode: IoMode::Direct,
        read_only,
        create_bytes: if read_only { None } else { Some(opts.total_bytes) },
        nsid: 1,
        flush_policy: opts.flush_policy,
    }
}

fn store_cfg(opts: DiskOpts) -> StoreConfig {
    StoreConfig {
        total_bytes: opts.total_bytes,
        segment_size: opts.segment_size,
        log_len: opts.log_len,
        verify_on_read: opts.verify_on_read,
    }
}

/// Segment store behind the `FsBackend` trait (bench lanes, snode main).
/// Synchronous by default; with `DiskOpts::pipelined` the handlers
/// defer (tickets + completion registry below) and the lane never
/// blocks on disk IO. The store itself is ticket-capable either
/// way; `pipelined` only selects the handler shape.
pub struct DiskFs {
    store: SegmentStore,
    pipelined: bool,
    /// The store's device borrows the lane's ONE ring (see
    /// `attach_lane`): set on a successful attach, cleared by
    /// `detach_lane`. Atomic because the attach runs on the lane
    /// thread and the main thread reads it after `join` (stats
    /// line, detach); every other touch is lane-thread only.
    attached: AtomicBool,
    /// Store calls that came back with THE attached-mode error
    /// (`diskio::device::is_attached_error`). Must stay 0: a
    /// nonzero count means a blocking store path ran (or was
    /// refused) while attached -- the lane loop is supposed to
    /// route every call through non-blocking entry points.
    attached_refusals: AtomicU64,
    /// The fair-share cap the device was attached under: the most
    /// SQEs it may leave unsent on the lane ring at once, i.e. the
    /// SQ capacity minus the network's SQ demand, so the network
    /// can always queue its receive re-arm and replies. Read by the
    /// main thread for the stats line; written once, at attach.
    device_queue_cap: AtomicU32,
    /// Pending-put byte cap (see `DiskOpts::pending_cap_bytes`).
    pending_cap: u64,
    /// Pipelined lane state: lane-owned, touched only by the
    /// owning lane thread (submit, register, and drain all run
    /// there), so no lock is taken.
    state: std::cell::UnsafeCell<PipeState>,
}

// SAFETY: one DiskFs per lane, accessed only from that lane's
// thread (handlers, completion drain, flush); `Sync` satisfies
// the `Arc` ownership shape, discipline upheld by construction
// (mirrors `LaneCell`).
unsafe impl Sync for DiskFs {}

/// One put the store would not take yet (`try_submit_put` said the
/// write queue is full): held by the adapter, retried FIFO on each
/// lane round. The handler holds a *virtual* ticket (allocated
/// downward from `u64::MAX`, disjoint from store tickets) until the
/// put submits and the registration remaps to the real ticket.
struct PendingPut {
    virtual_ticket: u64,
    id: [u8; 16],
    segments: Vec<bytes::Bytes>,
    bytes: u64,
}

/// Pipelined adapter state (see `DiskFs::state`).
#[derive(Default)]
struct PipeState {
    /// Ticket -> (peer-key, request id, reply builder).
    registry: HashMap<u64, (u64, u64, CompletionBuilder)>,
    /// FIFO of puts awaiting store admission.
    queue: VecDeque<PendingPut>,
    /// id -> newest queued virtual ticket (per-id ordering +
    /// read-your-writes over the queue).
    queued_ids: HashMap<[u8; 16], u64>,
    /// id -> newest queued put's segments (read-your-writes reads
    /// here O(1) instead of reverse-scanning the whole queue).
    queued_bodies: HashMap<[u8; 16], Vec<bytes::Bytes>>,
    /// Virtual -> real ticket for puts submitted before their
    /// builder registered (defensive; lane-thread order registers
    /// first). Consumed by `register_completion`.
    submitted: HashMap<u64, u64>,
    /// Virtual ticket -> finished outcome whose builder had not
    /// registered when the outcome landed (retry-time failures).
    ready: HashMap<u64, TicketOutcome>,
    /// Drain scratches (taken and returned per drain; capacities
    /// retained so the per-round completion drain allocates
    /// nothing in steady state).
    ready_scratch: Vec<(u64, TicketOutcome)>,
    store_scratch: Vec<(u64, diskio::store::TicketOutcome)>,
    pending_bytes: u64,
    next_virtual: u64,
}

/// Cap on adapter-queued put bodies; beyond it `submit_put` falls
/// back to the store's blocking admission (pressure valve: bounded
/// memory, device-paced) -- but only for ids with nothing queued,
/// so per-id FIFO order is never violated. Attached (lane-ring)
/// mode never takes the valve: the blocking admission refuses, so
/// the put is answered with the protocol's OVERLOADED refusal
/// instead (see `enqueue_put`).
const PENDING_CAP_BYTES: u64 = 64 * 1024 * 1024;

impl DiskFs {
    /// Shared pipelined state (lane-thread only; see `state`).
    fn state_ref(&self) -> &PipeState {
        // SAFETY: the owning lane thread is the only caller of
        // submit/register/drain entry points.
        unsafe { &*self.state.get() }
    }

    /// Mutable pipelined state (same discipline as `state_ref`).
    #[allow(clippy::mut_from_ref)] // interior mutability by design (see Sync impl)
    fn state_mut(&self) -> &mut PipeState {
        // SAFETY: see `state_ref`.
        unsafe { &mut *self.state.get() }
    }

    fn from_store(store: SegmentStore, pipelined: bool, pending_cap: u64) -> Self {
        Self {
            store,
            pipelined,
            attached: AtomicBool::new(false),
            attached_refusals: AtomicU64::new(0),
            device_queue_cap: AtomicU32::new(0),
            pending_cap,
            state: std::cell::UnsafeCell::new(PipeState {
                next_virtual: u64::MAX,
                ..Default::default()
            }),
        }
    }

    /// Submit queued puts FIFO while the store admits them,
    /// remapping virtual tickets to real ones in the registry.
    /// Immediate store errors become `ready` outcomes for the
    /// virtual ticket. Caller holds the state lock.
    fn submit_queued(&self, st: &mut PipeState) {
        loop {
            enum Step {
                Submitted(u64),
                Full,
                Failed(io::Error),
            }
            let step = match st.queue.front() {
                None => return,
                Some(front) => match self.store.try_submit_put_gather(&front.id, &front.segments) {
                    Ok(Some(t)) => Step::Submitted(t),
                    // Seal-blocked front record: submit blocking so
                    // the FIFO queue can seal and move on (rare:
                    // once per segment). Without write-queue room in
                    // attached mode, queue for a later round like any
                    // Full. Note (R59): under `FlushPolicy::Delayed`
                    // and `Plp` this does not synchronously fsync
                    // metadata; under `Fsync` and `Durable`, diskio's
                    // `seal_and_pick_inner` currently commits the
                    // segment-state update with
                    // `CommitDurability::Immediate` on the caller
                    // (lane) thread.
                    Ok(None) if self.store.would_seal(front.bytes as usize) => {
                        if !self.attached.load(Ordering::Relaxed)
                            || !self.store.write_queue_full()
                        {
                            match self.store.submit_put_gather(&front.id, &front.segments) {
                                Ok(t) => Step::Submitted(t),
                                Err(e) => {
                                    self.count_attached_error(&e);
                                    Step::Failed(e)
                                }
                            }
                        } else {
                            Step::Full
                        }
                    }
                    Ok(None) => Step::Full,
                    Err(e) => {
                        self.count_attached_error(&e);
                        Step::Failed(e)
                    }
                },
            };
            match step {
                Step::Full => return,
                Step::Submitted(real) => {
                    let p = st.queue.pop_front().expect("front checked");
                    st.pending_bytes -= p.bytes;
                    if st.queued_ids.get(&p.id) == Some(&p.virtual_ticket) {
                        st.queued_ids.remove(&p.id);
                        st.queued_bodies.remove(&p.id);
                    }
                    match st.registry.remove(&p.virtual_ticket) {
                        Some(entry) => {
                            st.registry.insert(real, entry);
                        }
                        None => {
                            st.submitted.insert(p.virtual_ticket, real);
                        }
                    }
                }
                Step::Failed(e) => {
                    let p = st.queue.pop_front().expect("front checked");
                    st.pending_bytes -= p.bytes;
                    if st.queued_ids.get(&p.id) == Some(&p.virtual_ticket) {
                        st.queued_ids.remove(&p.id);
                        st.queued_bodies.remove(&p.id);
                    }
                    st.ready
                        .insert(p.virtual_ticket, TicketOutcome::Put(Err(e)));
                }
            }
        }
    }

    /// Queue a put the store would not take yet (see `submit_put`):
    /// byte-capped with a blocking-admission pressure valve (ids
    /// with a queued predecessor never take the valve -- order
    /// first). ATTACHED (lane-ring) mode never takes the valve:
    /// the store's blocking admission refuses (the lane drives its
    /// ring), so the put is refused with the protocol's OVERLOADED
    /// status (`Submit::Refused`) -- the bench counts that as a
    /// `refusals` and retries; memory stays bounded by the cap.
    fn enqueue_put(
        &self,
        id: [u8; 16],
        segments: Vec<bytes::Bytes>,
        total_len: u64,
    ) -> io::Result<Submit<()>> {
        let st = self.state_mut();
        if st.pending_bytes.saturating_add(total_len) > self.pending_cap {
            if self.attached.load(Ordering::Relaxed) || st.queued_ids.contains_key(&id) {
                return Ok(Submit::Refused(
                    shinkansen::rpc::dispatch::CODE_OVERLOADED,
                ));
            }
            let ticket = self.store.submit_put_gather(&id, &segments)?;
            return Ok(Submit::Ticket(ticket));
        }
        let v = st.next_virtual;
        st.next_virtual = st.next_virtual.wrapping_sub(1);
        debug_assert!(v != 0, "virtual ticket space exhausted");
        st.pending_bytes += total_len;
        st.queue.push_back(PendingPut {
            virtual_ticket: v,
            id,
            segments,
            bytes: total_len,
        });
        st.queued_ids.insert(id, v);
        st.queued_bodies
            .insert(id, st.queue.back().expect("just pushed").segments.clone());
        Ok(Submit::Ticket(v))
    }

    /// Open (or format, if empty/zeroed and writable) the store.
    pub fn open(path: &Path, opts: DiskOpts) -> io::Result<Self> {
        Ok(Self::from_store(
            SegmentStore::open(&dev_cfg(path, opts, false), store_cfg(opts))?,
            opts.pipelined,
            opts.pending_cap_bytes.unwrap_or(PENDING_CAP_BYTES),
        ))
    }

    /// Format a fresh store at `path`, overwriting superblocks.
    pub fn format_new(path: &Path, opts: DiskOpts) -> io::Result<Self> {
        Ok(Self::from_store(
            SegmentStore::format_new(&dev_cfg(path, opts, false), store_cfg(opts))?,
            opts.pipelined,
            opts.pending_cap_bytes.unwrap_or(PENDING_CAP_BYTES),
        ))
    }

    /// Read-only open (recovery/fsck tooling). Always synchronous.
    pub fn open_readonly(path: &Path, opts: DiskOpts) -> io::Result<Self> {
        Ok(Self::from_store(
            SegmentStore::open(&dev_cfg(path, opts, true), store_cfg(opts))?,
            false,
            opts.pending_cap_bytes.unwrap_or(PENDING_CAP_BYTES),
        ))
    }

    /// Verify (and optionally repair) the image at `path`.
    pub fn fsck(path: &Path, repair: bool) -> io::Result<FsckReport> {
        SegmentStore::fsck(path, IoMode::Direct, repair)
    }

    /// Run offline segment compaction/GC until `GcStepResult::Idle`.
    /// Must only be called when the device is detached (not attached to a lane ring).
    pub fn compact_offline(&self) -> io::Result<diskio::store::GcState> {
        if self.attached.load(Ordering::Relaxed) {
            return Err(io::Error::other(
                "compact_offline requires a detached device",
            ));
        }
        let mut gc = diskio::store::GcState::new(0);
        loop {
            match self.store.gc_step(&mut gc)? {
                diskio::store::GcStepResult::Idle => break,
                diskio::store::GcStepResult::Recycled { .. }
                | diskio::store::GcStepResult::Compacted { .. } => {}
            }
        }
        Ok(gc)
    }

    /// The fair-share cap the device was attached under (0 when
    /// never attached).
    pub fn device_queue_cap(&self) -> u32 {
        self.device_queue_cap.load(Ordering::Relaxed)
    }

    pub fn metrics(&self) -> diskio::store::DiskMetrics {
        self.store.metrics()
    }

    /// Device-level I/O counters from the segment store's device
    /// (see `diskio::device::IoCounters` for what is counted).
    pub fn io_counters(&self) -> diskio::device::IoCounters {
        self.store.io_counters()
    }

    /// Count one store error that is THE attached-mode refusal
    /// (`attached_refusals`): must stay 0 -- the lane loop routes
    /// every attached-mode call through non-blocking entry points,
    /// so such an error means a bug, not a handled condition.
    fn count_attached_error(&self, e: &io::Error) {
        if is_attached_error(e) {
            self.attached_refusals.fetch_add(1, Ordering::Relaxed);
        }
    }
}

impl FsBackend for DiskFs {
    fn put(&self, id: &[u8; 16], body: &[u8]) -> io::Result<()> {
        self.store.put(id, body)
    }

    fn get(&self, id: &[u8; 16]) -> io::Result<Option<Vec<u8>>> {
        self.store.get(id)
    }

    fn list(&self) -> io::Result<Vec<[u8; 16]>> {
        self.store.list()
    }

    fn flush(&self) -> io::Result<()> {
        // ATTACHED (lane-ring) mode: the lane drives the store's
        // ring, so the flush point is strictly non-blocking --
        // admit queued puts, close + submit the staged batch when
        // due (`flush_async`), harvest what is ready (completions
        // the lane's reap parked for the device's inbox land here),
        // and push any deferred SQEs out. `flush()` (blocking) is
        // refused by the store while attached; never call it.
        if self.attached.load(Ordering::Relaxed) {
            {
                let st = self.state_mut();
                self.submit_queued(st);
            }
            if let Err(e) = self.store.flush_async() {
                self.count_attached_error(&e);
                return Err(e);
            }
            return Ok(());
        }
        // Pipelined: the lane-round flush point only stages and
        // submits (never waits); completions land via tickets.
        // Queued puts retry first so the flush sees them.
        if self.pipelined {
            {
                let st = self.state_mut();
                self.submit_queued(st);
            }
            if let Err(e) = self.store.flush_async() {
                self.count_attached_error(&e);
                return Err(e);
            }
            Ok(())
        } else {
            match self.store.flush() {
                Ok(()) => Ok(()),
                Err(e) => {
                    self.count_attached_error(&e);
                    Err(e)
                }
            }
        }
    }

    fn sync_all(&self) -> io::Result<()> {
        // Shutdown barrier: admit any adapter-queued puts first
        // (the same FIFO the lane-round flush runs), then force
        // every staged byte durable -- `sync_all` waits out the
        // writes and the sync itself (unlike the pipelined
        // `flush`, which only stages and submits). Only ever
        // called OFF the lane (main, after the lane joined and
        // detached): while attached the store refuses.
        if self.pipelined {
            let st = self.state_mut();
            self.submit_queued(st);
        }
        match self.store.sync_all() {
            Ok(()) => {}
            Err(e) => {
                self.count_attached_error(&e);
                return Err(e);
            }
        }
        match self.store.checkpoint_if_dirty() {
            Ok(_) => Ok(()),
            Err(e) => {
                self.count_attached_error(&e);
                Err(e)
            }
        }
    }

    fn stats_line(&self) -> String {
        format!(
            "{} attached_refusals={}",
            self.store.stats_line(),
            self.attached_refusals.load(Ordering::Relaxed),
        )
    }

    fn io_enters_json(&self) -> String {
        // The lane ring's enter counters (attached mode only; main
        // captures this BEFORE detach). Empty for a detached store.
        self.store.io_enters_json()
    }

    fn attached_refusals(&self) -> u64 {
        self.attached_refusals.load(Ordering::Relaxed)
    }

    fn tickets_in_flight(&self) -> u64 {
        self.store.tickets_in_flight()
    }

    fn attach_lane(&self, ring: Arc<laneio::Ring>) -> io::Result<()> {
        // Synchronous (non-pipelined) handlers block inside the
        // store (`put`'s wait_ticket, `flush`'s drive loop) -- that
        // is the two-ring world by design, and attaching it to the
        // lane ring would turn every op into an attached-mode
        // refusal. Leave it standalone; the stats line stays
        // "ring":"owned".
        if !self.pipelined {
            return Ok(());
        }
        // Fair share: the device may never take the network's SQ
        // reserve. With a budget-built ring the cap is SQ capacity
        // minus the network's SQ demand; a ring without a budget
        // (plain `Ring::new`) leaves the device the whole SQ.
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
        self.store.attach_lane(source)?;
        self.device_queue_cap.store(cap, Ordering::Release);
        self.attached.store(true, Ordering::Release);
        Ok(())
    }

    fn detach_lane(&self) -> io::Result<()> {
        self.store.detach_lane()?;
        self.attached.store(false, Ordering::Release);
        Ok(())
    }

    fn lane_attached(&self) -> bool {
        self.attached.load(Ordering::Acquire)
    }

    fn quiesce(&self) -> io::Result<()> {
        // The lane's quiesce loop drives this to `Ok` (nothing
        // queued, in flight, or syncing -- staged-but-unclosed
        // records are NOT a blocker: main's post-detach flush +
        // sync_all makes them durable). Adapter-queued puts were
        // admitted by the loop's flush before this runs; a put the
        // adapter still holds would mean the store has no write
        // room, which `quiesced` itself reports as pending batches.
        self.store.quiesced().map_err(io::Error::other)
    }

    fn io_counters(&self) -> IoCounters {
        self.store.io_counters()
    }

    fn payload_counters(&self) -> (u64, u64, u64, u64) {
        let m = self.store.metrics();
        (m.puts, m.put_bytes, m.gets, m.get_bytes)
    }

    fn pipelined(&self) -> bool {
        self.pipelined
    }

    fn submit_put(&self, id: [u8; 16], body: &[u8]) -> io::Result<Submit<()>> {
        if !self.pipelined {
            return Ok(Submit::Done(self.store.put(&id, body)));
        }
        // Per-id ordering: a put for an id with a queued predecessor
        // queues behind it (never overtakes into the store).
        let id_queued = self.state_ref().queued_ids.contains_key(&id);
        if !id_queued {
            if let Some(t) = self.store.try_submit_put(&id, body)? {
                return Ok(Submit::Ticket(t));
            }
        }
        self.enqueue_put(
            id,
            vec![bytes::Bytes::copy_from_slice(body)],
            body.len() as u64,
        )
    }

    fn submit_put_segments(
        &self,
        id: [u8; 16],
        segments: &[bytes::Bytes],
    ) -> io::Result<Submit<()>> {
        if !self.pipelined {
            return Ok(Submit::Done(self.store.put_gather(&id, segments)));
        }
        let id_queued = self.state_ref().queued_ids.contains_key(&id);
        if !id_queued {
            if let Some(t) = self.store.try_submit_put_gather(&id, segments)? {
                return Ok(Submit::Ticket(t));
            }
        }
        let total_len: u64 = segments.iter().map(|s| s.len() as u64).sum();
        self.enqueue_put(id, segments.to_vec(), total_len)
    }

    fn submit_get(&self, id: [u8; 16]) -> io::Result<Submit<Option<bytes::Bytes>>> {
        if !self.pipelined {
            return Ok(Submit::Done(
                self.store.get(&id).map(|o| o.map(bytes::Bytes::from)),
            ));
        }
        // Read-your-writes over the pending queue: the newest queued
        // put for this id is the current value (it submits FIFO
        // ahead of any later store write for the id).
        let queued_body = {
            let st = self.state_ref();
            st.queued_bodies.get(&id).map(|segs| {
                if segs.len() == 1 {
                    segs[0].clone()
                } else {
                    let mut buf = bytes::BytesMut::with_capacity(
                        segs.iter().map(|s| s.len()).sum(),
                    );
                    for s in segs {
                        buf.extend_from_slice(s);
                    }
                    buf.freeze()
                }
            })
        };
        if let Some(body) = queued_body {
            return Ok(Submit::Done(Ok(Some(body))));
        }
        Ok(Submit::Ticket(self.store.submit_get(&id)))
    }

    fn register_completion(
        &self,
        ticket: u64,
        peer_key: u64,
        request_id: u64,
        build: CompletionBuilder,
    ) {
        let st = self.state_mut();
        // A queued put may already have submitted (remap recorded);
        // register under its real ticket then.
        let key = st.submitted.remove(&ticket).unwrap_or(ticket);
        st.registry.insert(key, (peer_key, request_id, build));
    }

    fn drain_completions(&self) -> Vec<(u64, u64, HandlerOutcome)> {
        let mut out = Vec::new();
        self.drain_completions_into(&mut out);
        out
    }

    fn drain_completions_into(&self, out: &mut Vec<(u64, u64, HandlerOutcome)>) {
        if !self.pipelined {
            return;
        }
        let st = self.state_mut();
        // Admit queued puts first (their completions may already be
        // harvestable below), then deliver any ready outcomes.
        self.submit_queued(st);
        // Scratch buffers cycle through the pipe state: taken per
        // drain, returned drained, capacities retained.
        let mut ready = std::mem::take(&mut st.ready_scratch);
        ready.extend(st.ready.drain());
        for (ticket, outcome) in ready.drain(..) {
            match st.registry.remove(&ticket) {
                Some((pk, rid, build)) => out.push((pk, rid, build(outcome))),
                None => {
                    st.ready.insert(ticket, outcome);
                }
            }
        }
        st.ready_scratch = ready;
        let mut store_out = std::mem::take(&mut st.store_scratch);
        self.store.poll_completions_into(&mut store_out);
        for (ticket, outcome) in store_out.drain(..) {
            let outcome = match outcome {
                diskio::store::TicketOutcome::Put(r) => TicketOutcome::Put(r),
                diskio::store::TicketOutcome::Get(r) => TicketOutcome::Get(r),
            };
            match st.registry.remove(&ticket) {
                Some((pk, rid, build)) => out.push((pk, rid, build(outcome))),
                None => {
                    debug_assert!(false, "completion for unregistered ticket {ticket}");
                }
            }
        }
        st.store_scratch = store_out;
    }

    /// Ready without draining: a staged-get ticket fires into the
    /// store's `finished` queue at submit time, and a device read
    /// lands there at the flush point's harvest -- both past the
    /// lane's main drain. The store exposes the queue's emptiness.
    fn has_completions(&self) -> bool {
        self.pipelined && self.store.has_finished()
    }
}
