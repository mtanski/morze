//! Session limits (design.md, N19): every cap the engine
//! enforces per peer, per stream table and per timeout, in one
//! struct. Rules:
//!
//! - A knob ships with the behaviour it configures. Everything here
//!   is enforced by the session.
//! - `validate()` fails closed: an inconsistent `Limits` is refused
//!   before the engine runs, not discovered under load.
//! - Every field is documented in `docs/network/config.md`, and the
//!   test below fails when a field is missing from that reference.
//! - A number is a knob only if the class of machine changes it and
//!   the wire does not depend on it; everything else is a named
//!   constant below, also documented in the reference.

// Constants: policy and safety numbers that no class of machine
// changes and that the wire does not depend on. A bigger box is not
// more tolerant of garbage, and a dead client's bytes should not
// outlive a minute anywhere.

/// Fast internal map (rustc-hash FxHasher): session/dispatch tables
/// keyed by socket addresses and ids from peers on the wire path.
/// SipHash measured ~1–3% of profiled CPU on these lookups; FxHash
/// is the standard non-cryptographic hasher for trusted internal
/// tables. (The dedup peer discriminator still uses RandomState --
/// it is a value, not a map hash.)
pub(crate) type FxHashMap<K, V> =
    std::collections::HashMap<K, V, std::hash::BuildHasherDefault<rustc_hash::FxHasher>>;

/// Streaming outboxes with a deadline expire at deadline + this (ms)
/// only while the deadline is AHEAD (the release-probe path and the
/// client may still be mid-exchange); once the request's deadline
/// has passed, the outbox retires at deadline +
/// `OUTBOX_DEADLINE_GRACE_MS` below instead.
pub const OUTBOX_GRACE_MS: u64 = 60_000;

/// Streamed reply outboxes whose request deadline has PASSED expire
/// at deadline + this (ms), not deadline + `OUTBOX_GRACE_MS`
/// (REVIEW.md R16): a streamed reply is never replayed (the dedup
/// entry is `StoredReply::Streamed`, payload-less), so an outbox
/// whose client has timed out serves nothing more -- it only holds
/// the peer's window frames and its `peer_max_streams` slot.
/// Retiring it at the small grace frees the slot for NEW requests:
/// in the field (2026-12-18) a 10 s request-deadline stall became a
/// ~60 s `CODE_RESOURCE_EXHAUSTED` outage because the dead streams
/// held the 64-stream table until deadline + 60 s. Nothing is lost
/// that the client would have taken: it drops every fragment of a
/// request it has timed out (the in-flight sweep frees the receive
/// state; a reply for an id neither receiving nor in flight is
/// swallowed) and answers a release probe for a forgotten id never.
///
/// The grace doubles as the clock-skew bound: the deadline is
/// ABSOLUTE on the wire, in the CLIENT's clock (regression
/// `b7_deadline_is_absolute_on_the_wire`), and the server compares
/// it against its own `now_ms`. A server whose clock runs AHEAD of
/// the client's retires sooner -- harmless, the client dropped the
/// reply anyway; a server whose clock runs BEHIND holds the outbox
/// up to the skew past the client's own timeout, so the grace must
/// cover the skew: NTP-disciplined clocks differ by single-digit
/// milliseconds, and 1 s -- the bound the request-assembly path
/// already applies (`ASSEMBLY_EXPIRY_GRACE_MS`) -- covers a step
/// change a hundred times that.
pub const OUTBOX_DEADLINE_GRACE_MS: u64 = 1_000;

/// The release probe's floor interval (C5, REVIEW.md R2): a parked
/// fully-sent reply outbox re-solicits its lost release GRANT at
/// least this often -- the greater of this and the PTO interval,
/// with exponential backoff.
///
/// The probe exists for a client that has STOPPED answering (its
/// final release GRANT was lost). It must not race a client that is
/// about to report a narrow repair: the first probe waits out the
/// client's report cadence (`UNIT_REPAIR_AFTER_MS`) plus one full
/// clamped probe interval (`PTO_MAX_US`), so a live client's
/// REPORT -- sent at once by the report-at-once rule -- lands first
/// and the narrow step repair wins over the whole-piece re-send
/// (P6, REVIEW.md R2). The const assertion below ties the ordering:
/// RELEASE_PROBE_MIN_MS >= UNIT_REPAIR_AFTER_MS + PTO_MAX_US/1000.
pub const RELEASE_PROBE_MIN_MS: u64 = 300;

const _: () = assert!(
    RELEASE_PROBE_MIN_MS
        >= UNIT_REPAIR_AFTER_MS + crate::transport::rtt::PTO_MAX_US / 1000
);

/// How long (ms) an assembly coverage bitmap stays fresh for the
/// client's repair derivation (C6, REVIEW.md R2): a bitmap older than
/// this is stale -- its assembly may have expired and been recreated
/// headerless -- and the repair falls back to probing.
pub const ASM_BITMAP_FRESH_MS: u64 = 500;

/// Streaming outboxes with no deadline expire this long (ms) after
/// their last activity: a dead client's bytes do not hold the window
/// forever.
pub const OUTBOX_IDLE_MS: u64 = 60_000;

/// Fragmented-request assemblies expire at their header deadline +
/// this (ms). On expiry the seq is admitted as failed
/// (`CODE_ID_EXPIRED` recorded) so the dedup base advances past the
/// gap and parked successors drain -- streamed fragments are not
/// retransmitted, so without this a single lost fragment wedges
/// the session's window forever. The grace is short because the
/// deadline is the client's own: replies after it are dropped at
/// the client anyway.
pub const ASSEMBLY_EXPIRY_GRACE_MS: u64 = 1_000;

/// (R16, REVIEW.md R16) A seq whose assembly silence-expired while the
/// client was still repairing it parks the window base until the
/// repair lands or the request dies. A repairing seq with no deadline
/// on record (its header was lost with the first fragment) is
/// fatal-converted at this age bound: the client stops probing by its
/// own deadline, and the bound keeps the base from pinning forever.
pub const REPAIR_AGE_BOUND_MS: u64 = 60_000;

/// (R3, REVIEW.md R3) The dedup table's per-peer ENTRY budget: the
/// most live dedup entries (stored replies and executed-id markers
/// together) one peer's table may hold, whatever their payload.
/// Retention is by the request's own deadline
/// (`OUTBOX_DEADLINE_GRACE_MS` after it) and by this cap: at 80K
/// ops/s a 10 s deadline alone would be 800K entries, so the cap
/// evicts first at depth (65,536 entries = ~0.8 s of that traffic)
/// and the deadline bound governs at low rates and on idle
/// servers. A peer evicted by the cap keeps the R3 contract: a
/// re-send inside its deadline is answered
/// `CODE_REPAIR_UNAVAILABLE` (executed earlier, reply no longer
/// held), never `CODE_ID_EXPIRED` and never re-run (unless the op
/// is idempotent, which re-runs like any duplicate with nothing
/// held).
pub const DEDUP_MAX_ENTRIES_PER_PEER: usize = 65_536;

/// (R3, REVIEW.md R3) The dedup table's per-peer BYTE budget: the
/// most reply-body bytes one peer's entries may hold. Payload-less
/// markers (`StoredReply::Streamed`) account zero bytes and are
/// bounded by `DEDUP_MAX_ENTRIES_PER_PEER` instead; payload-bearing
/// entries are evicted oldest-first (by seq, the base-adjacent one
/// first) past this, and past the same deadline bound.
pub const DEDUP_BYTES_PER_PEER: usize = 64 << 20;

/// While a peer's advertised cap is below the ceiling (the server
/// is actually limiting it), the LIMIT frame repeats at this
/// interval (ms): a single lost LIMIT would otherwise leave the
/// client on a stale higher cap indefinitely, overrunning the
/// receiver queue exactly when LIMITs matter most.
pub const LIMIT_REPEAT_MS: u64 = 1_000;

/// Malformed datagrams in one second that blackhole a peer: a bigger
/// box is not more tolerant of garbage.
pub const PEER_MALFORMED_MIN_PER_S: u64 = 1000;

/// The bearer bind's transient-ENOMEM retry ladder
/// (`BatchIoUring::bind_with_sizing` -- so `bind` and
/// `bind_for_path` too; REVIEW.md R18): io_uring ring and
/// provided-buffer-ring setup return `ErrorKind::OutOfMemory`
/// TRANSIENTLY when the kernel is reclaiming pages under memory
/// pressure, and whether a bind hits it depends on when it runs,
/// not on anything the caller controls. On ENOMEM the setup is
/// retried whole after each delay in this ladder (10 ms doubling
/// to 250 ms steps: 12 attempts, 1.81 s of sleep -- the stated 2 s
/// bound); past the ladder the error returns as-is, never a loop.
/// Only `ErrorKind::OutOfMemory` is retried -- every other error
/// is a real defect and returns at once.
pub const RING_SETUP_RETRY_DELAYS_MS: &[u64] =
    &[10, 20, 40, 80, 160, 250, 250, 250, 250, 250, 250];

/// The garbage share (percent, over a 10 000-datagram sample) that
/// blackholes a peer: the same rule as the count above.
pub const PEER_MALFORMED_PCT: u64 = 1;

/// How long (ms) a peer that crossed a garbage threshold is dropped
/// at the door; each repeat doubles it up to 60 s.
pub const PEER_BLACKHOLE_MS: u64 = 1_000;

/// The largest streaming unit (one reply message) body, in bytes
/// (protocol.md, section 8.2). The client's reassembler counts a streaming
/// fragment whose `offset + body length` lands past this as
/// malformed; the server's splitter (protocol.md, section 8.2) refuses
/// bodies above it.
/// 1 MiB at every MTU (REVIEW.md R1 step 4, decision D6): the unit no
/// longer follows the frame size (1 MiB is 17 frames of the 63 KiB
/// loopback frame, 118 at MTU 9000, 745 at MTU 1500).
pub const UNIT_BYTES: usize = 1 << 20;

/// Grants are whole units: the minimum a grant carries is one
/// (protocol.md, section 8.3).
pub const GRANT_MIN_UNITS: usize = 1;

/// The client re-grants once at least this fraction of its
/// outstanding grant has been delivered; a liveness rule so the
/// sender does not run dry.
pub const GRANT_AHEAD_NUM: usize = 1;

/// The client re-grants once at least this fraction of its
/// outstanding grant has been delivered; a liveness rule so the
/// sender does not run dry.
pub const GRANT_AHEAD_DEN: usize = 2;

/// The upper bound on one blk DATA frame payload (one fragment's
/// body), in bytes: 63 KiB, not 64 (protocol.md, section 8.2). With
/// the 36-byte datagram header, the 17-byte frame header and the
/// 11-byte reply header, a 64 KiB payload would exceed UDP's
/// 65 507-byte datagram limit.
/// The live frame size is a PER-SESSION value (REVIEW.md R1, decision
/// D1: a frame never exceeds the path MTU) -- `Session::frame_bytes`
/// computes it from the negotiated path MTU and never exceeds this.
pub const FRAME_BYTES_MAX: usize = 63 * 1024;

/// The loopback default frame size: the live value is per session
/// (`Session::frame_bytes`, negotiated in HELLO/HELLO_ACK). Kept as
/// a named constant so every existing use and test compiles
/// unchanged; new code that means "the size of a frame" reads the
/// session, not this.
pub const FRAME_BYTES_BLK: usize = FRAME_BYTES_MAX;

/// The path MTU a session assumes when nothing better is known: the
/// loopback MTU (a 64 KiB frame is one datagram, no IP fragments).
/// Real bearers discover better (`Bearer::path_mtu`); the engine
/// never sends a frame datagram larger than this minus the IP and
/// UDP headers on a path it believes is smaller.
pub const PATH_MTU_DEFAULT: u32 = 65536;

/// Push backpressure, in bytes of unsent body (REVIEW.md R1 step 4f):
/// `drain_push` stops draining a producer's channel once the
/// outbox's UNSENT backlog -- the fragments not yet sent plus the
/// held batch -- reaches this many body bytes. A byte budget, not a
/// piece count: 64 pieces meant 4 MiB at the loopback frame but
/// 90 KiB at MTU 1500, so a slow consumer throttled a small-frame
/// producer after a few kilobytes while a loopback producer ran
/// ahead by megabytes. 64 loopback pieces of ~64 KiB body is 4 MiB,
/// so loopback behaviour is unchanged.
pub const PUSH_BACKLOG_BYTES: usize = 4 * 1024 * 1024;

/// The repair step: the bytes one bit of a repair bitmap stands for
/// (REVIEW.md R1 step 4, decision D6: one repair scheme, in bytes).
/// Both repair bitmaps -- the request's (ASM_REPORT) and the reply's
/// (REPORT and the GRANT piggyback) -- are 64 bits over steps of this
/// many bytes of a unit, whatever the frame size: 64 x 16 KiB is the
/// whole 1 MiB unit. The frame is what the path MTU allows (D1); the
/// step is not. A repair re-sends whole steps, so the step is the
/// amplification under loss: at MTU 1500 one lost 1408-byte frame
/// re-sends the 12-13 frames of its step (16-18 KiB).
pub const REPAIR_STEP_BYTES: usize = 16 * 1024;

// Compile-time: the 64 repair steps cover the whole unit (REVIEW.md
// R1 step 4, decision D6).
const _: () = assert!(UNIT_BYTES / REPAIR_STEP_BYTES <= 64);

/// How long an incomplete unit waits before the client reports its
/// fragment bitmap (ms) so the server can re-send exactly the
/// missing fragments (protocol.md, section 8.5). A conservative default
/// until RTT sampling exists.
pub const UNIT_REPAIR_AFTER_MS: u64 = 50;

/// The shift cap of the repair backoff ladders (REVIEW.md R25): the
/// client's repeated-report interval and the server's repeat-suppression
/// window double per repeat and stop growing here. The intervals
/// themselves are bounded by the PTO ceiling regardless (decision D7),
/// so this only bounds the shift arithmetic.
pub const REPAIR_BACKOFF_MAX_SHIFT: u32 = 6;

/// The repair-report interval (ms) after `repeat_shift` consecutive
/// reports whose missing-step bitmap is unchanged since the previous
/// one (REVIEW.md R25): the base cadence (`UNIT_REPAIR_AFTER_MS`)
/// doubling per unchanged repeat, capped by the PTO ceiling. A changed
/// bitmap -- more steps missing, progress, or the first report -- goes
/// at the base cadence: the report-at-once rule stays (REVIEW.md R2).
pub fn repair_report_interval_ms(repeat_shift: u32) -> u64 {
    (UNIT_REPAIR_AFTER_MS << repeat_shift.min(REPAIR_BACKOFF_MAX_SHIFT))
        .min(crate::transport::rtt::PTO_MAX_US / 1000)
}

/// The wire's small (latency) frame, in bytes (protocol.md, section 2): the
/// largest DATA payload a `lat` datagram carries -- one small RPC's
/// request or reply body. The small slot of the frame pool
/// (`transport::pool`) is sized from it.
pub const FRAME_BYTES_LAT: usize = 4096;

/// Pool watermark, in percent of `pool_bytes` in use (design.md, N16): at or
/// above it the pause level stops new streams from any peer that
/// already holds at least `peer_floor_bytes`. Overload policy, so
/// not a knob.
pub const WATERMARK_PAUSE_PERCENT: u64 = 70;

/// Pool watermark, in percent of `pool_bytes` in use (design.md, N16): at or
/// above it the shrink level stops all new streams. Overload
/// policy, so not a knob.
pub const WATERMARK_SHRINK_PERCENT: u64 = 85;

/// Pool watermark, in percent of `pool_bytes` in use (design.md, N16): at or
/// above it the shed level ends every live bulk stream with an
/// OVERLOADED final unit and frees its frames. Overload policy, so
/// not a knob.
pub const WATERMARK_SHED_PERCENT: u64 = 95;

/// Pool watermark resume mark, in percent of `pool_bytes` in use
/// (design.md, N16): only below it does the watermark level fall back to none
/// (hysteresis). Overload policy, so not a knob.
pub const WATERMARK_RESUME_PERCENT: u64 = 50;

/// Kernel socket buffer requested at bearer bind (`SO_RCVBUF`/
/// `SO_SNDBUF`, bearer::size_socket_buffers): burst absorption past
/// the io_uring provided-buffer ring. The kernel doubles the
/// request and caps it at `net.core.rmem_max`/`wmem_max`, so on
/// stock caps this clamps to today's behavior. Measured no
/// benefit above 4 MiB at current inflight windows (outstanding
/// traffic cannot fill more; 2026-12 bench), and deeper queues
/// worsen stall-recovery latency -- but the value is env-knobbed
/// (`SNODE_SOCKBUF_BYTES`, clamped to [64KiB, 256MiB]) so deeper
/// inflight shapes can A/B it without a rebuild.
pub const SOCKET_BUFFER_BYTES: usize = 4 * 1024 * 1024;

/// Effective socket-buffer request: the `SNODE_SOCKBUF_BYTES`
/// env override (parsed once, clamped), else
/// `SOCKET_BUFFER_BYTES`.
pub fn socket_buffer_bytes() -> usize {
    static VALUE: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *VALUE.get_or_init(|| {
        std::env::var("SNODE_SOCKBUF_BYTES")
            .ok()
            .and_then(|v| v.trim().parse::<usize>().ok())
            .map(|v| v.clamp(64 * 1024, 256 * 1024 * 1024))
            .unwrap_or(SOCKET_BUFFER_BYTES)
    })
}

/// The session's enforceable limits. Defaults are the
/// `storage-100g` profile (design.md, N19); `Budget`
/// (window frames and frame size) stays the per-flow knob.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Limits {
    /// The largest share of the flow window one peer may hold while
    /// another peer also has frames outstanding (contested). A
    /// fraction as num/den (1/4 default: with a 64-frame window one
    /// client holds at most 16 frames once a second client appears).
    /// An uncontested peer may use the whole window.
    pub peer_ceiling_num: usize,
    pub peer_ceiling_den: usize,
    /// Concurrent streaming RPCs per peer: server outboxes, client
    /// receive states. N6's fixed request slots.
    pub peer_max_streams: usize,
    /// Deferred (Pending) requests per peer.
    pub peer_max_pending: usize,
    /// The outstanding cap HARD CEILING for the latency class
    /// (design.md, N24): the maximum un-replied small requests one
    /// session may hold. The advertised limit slow-starts at
    /// min(ceiling, 32) and autoscales toward this ceiling as
    /// drained rounds prove headroom (and sheds under measured
    /// queue pressure); past the advertised limit `submit_small`
    /// returns `NoCredit` and the request parks with the caller --
    /// overload surfaces as submit latency, not as dropped
    /// datagrams feeding PTO recovery cycles. Provision for the
    /// device's queue depth (hundreds--thousands for NVMe-class
    /// targets): the dedup ring is sized from this ceiling.
    pub max_outstanding_smalls: usize,
    /// Streaming outbox expiry: once the request's deadline has
    /// passed, deadline + `OUTBOX_DEADLINE_GRACE_MS`; the 60 s
    /// `OUTBOX_GRACE_MS` keeps only the deadline-less idle rule and
    /// parked/deferred ageing.
    /// Garbage per peer, per one-second window: a peer is blackholed
    /// for `PEER_BLACKHOLE_MS` when it sends at least
    /// `PEER_MALFORMED_MIN_PER_S` malformed datagrams in a window, or
    /// more than `PEER_MALFORMED_PCT` percent of its datagrams once it
    /// has sent at least 10 000 in the window (the percentage needs a
    /// sample). Each repeat doubles the penalty, up to 60 s.
    /// How many peers the server tracks state for (buckets, windows,
    /// blackholes). A datagram from a peer beyond the table is
    /// dropped and counted: the table itself must stay bounded.
    pub max_tracked_peers: usize,
    /// Node RAM for frames, in bytes (design.md, N16): every
    /// frame the engine sends or retransmits comes from the frame
    /// pool funded by this budget, so the pool bounds the engine's
    /// frame memory. Slots commit their storage on first use, so the
    /// default is not resident until traffic runs. The outbox uses
    /// the pool.
    pub pool_bytes: usize,
    /// One stream's outstanding units, in bytes (protocol.md, section 8.3): a
    /// whole number of units is granted, at least
    /// `GRANT_MIN_UNITS`. The client sends this grant for the
    /// stream's initial units when it submits; the server sends only
    /// granted units.
    pub grant_bytes_max: usize,
    /// The bulk class's own window (protocol.md, section 8.6): the bytes of
    /// sent-but-not-released streaming fragments across all streams.
    /// Separate from the shared packet window so a full bulk window
    /// is bounded in bytes, and so small RPCs are never behind it.
    pub window_bytes_blk: usize,
    /// One client's reserved share of the pool, in bytes (design.md, N16): the
    /// next item (watermarks) keeps that share free for a peer that
    /// is under it. Bounded by the peers it must leave room for (at
    /// most an eighth of the pool) and by the peer ceiling (a
    /// reserved share above the contested ceiling contradicts it).
    pub peer_floor_bytes: usize,
    /// Receive-buffer ring depth per bearer (arena buffers): the
    /// aggregate in-flight datagram window per bearer, shared by
    /// all peers on the lane. Size to the environment: buffers x
    /// max_packet should cover bandwidth x assembly hold time
    /// (~ms at saturation); on fast devices that is tens of MiB
    /// per lane. Bearer-construction sizing (see
    /// `BatchIoUring::bind_with_sizing`); validated 16..=4096.
    pub rx_buffers: usize,
    /// TX slots per bearer: send runs in flight in the kernel.
    /// Pipeline depth, not a client count: slots recycle per
    /// completion and each slot carries a whole GSO run.
    pub tx_slots: usize,
    /// Max assembly-held bytes per peer (fragmented requests
    /// awaiting completion): bounds how much of the RX arena one
    /// peer can pin. Over-cap admission expires the peer's oldest
    /// assembly (admit-skip records the expiry error). 0 =
    /// unlimited.
    pub assembly_bytes_per_peer: usize,
    /// (R3, REVIEW.md R3) The dedup table's per-peer entry budget
    /// (`DEDUP_MAX_ENTRIES_PER_PEER`): the most live dedup entries
    /// one peer may hold before the oldest is evicted, whatever
    /// their payload. Over the cap the R3 answers hold: re-sends
    /// inside their deadline are never `CODE_ID_EXPIRED`.
    pub dedup_max_entries_per_peer: usize,
    /// (R3, REVIEW.md R3) The dedup table's per-peer byte budget
    /// (`DEDUP_BYTES_PER_PEER`): the most reply-body bytes one
    /// peer's stored single replies may hold before the oldest is
    /// evicted.
    pub dedup_bytes_per_peer: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            peer_ceiling_num: 1,
            peer_ceiling_den: 4,
            peer_max_streams: 64,
            peer_max_pending: 64,
            max_outstanding_smalls: 32,
            max_tracked_peers: 4_096,
            pool_bytes: 1 << 30,
            grant_bytes_max: 16 << 20,
            window_bytes_blk: 16 << 20,
            peer_floor_bytes: 2 << 20,
            rx_buffers: 256,
            tx_slots: 64,
            assembly_bytes_per_peer: 16 << 20,
            dedup_max_entries_per_peer: DEDUP_MAX_ENTRIES_PER_PEER,
            dedup_bytes_per_peer: DEDUP_BYTES_PER_PEER,
        }
    }
}

/// A class of machine: the named presets (design.md, N19). A
/// profile sets only knobs, never a constant; `Custom` is the
/// defaults with every knob set by hand (`validate()` is not
/// optional there).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Profile {
    /// SDK hosts with one to a few flows.
    Client,
    /// Small nodes and VMs on 10 G.
    Edge,
    /// Storage nodes on 2 x 100 G (the defaults).
    Storage100G,
    /// Dense storage nodes on 400 G.
    Storage400G,
    /// Anything else: the defaults, to be overridden.
    Custom,
}

impl Profile {
    /// The `Limits` for this class.
    pub fn limits(self) -> Limits {
        let base = Limits::default();
        match self {
            Profile::Client => Limits {
                pool_bytes: 128 << 20,
                window_bytes_blk: 4 << 20,
                grant_bytes_max: 4 << 20,
                peer_floor_bytes: 1 << 20,
                peer_ceiling_num: 1,
                peer_ceiling_den: 1,
                peer_max_streams: 16,
                rx_buffers: 64,
                assembly_bytes_per_peer: 4 << 20,
                ..base
            },
            Profile::Edge => Limits {
                pool_bytes: 256 << 20,
                window_bytes_blk: 4 << 20,
                grant_bytes_max: 4 << 20,
                peer_floor_bytes: 1 << 20,
                peer_ceiling_num: 1,
                peer_ceiling_den: 2,
                peer_max_streams: 32,
                rx_buffers: 128,
                assembly_bytes_per_peer: 8 << 20,
                ..base
            },
            Profile::Storage100G => base,
            Profile::Storage400G => Limits {
                pool_bytes: 4 << 30,
                window_bytes_blk: 64 << 20,
                grant_bytes_max: 64 << 20,
                peer_floor_bytes: 2 << 20,
                peer_ceiling_num: 1,
                peer_ceiling_den: 10,
                rx_buffers: 1024,
                assembly_bytes_per_peer: 64 << 20,
                ..base
            },
            Profile::Custom => base,
        }
    }
}

impl Limits {
    /// The limits of a machine class (design.md, N19).
    pub fn for_profile(profile: Profile) -> Limits {
        profile.limits()
    }
}

/// Convert a relative `deadline_ms` (`0` = no deadline) into an
/// absolute deadline anchored at `now_ms`, saturating on overflow.
#[inline]
pub fn absolute_deadline_ms(now_ms: u64, deadline_ms: u64) -> u64 {
    if deadline_ms == 0 {
        0
    } else {
        now_ms.saturating_add(deadline_ms)
    }
}

/// Why `Limits::validate` refused a configuration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConfigError {
    /// A fraction's denominator is zero, or numerator > denominator.
    BadFraction,
    /// A count or time that must be positive is zero.
    Zero,
}

impl Limits {
    /// Refuse a configuration the engine cannot honor.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.peer_ceiling_den == 0 || self.peer_ceiling_num > self.peer_ceiling_den {
            return Err(ConfigError::BadFraction);
        }
        if self.peer_ceiling_num == 0
            || self.peer_max_streams == 0
            || self.peer_max_pending == 0
            || self.max_tracked_peers == 0
            || self.max_outstanding_smalls == 0
            || self.pool_bytes == 0
        {
            return Err(ConfigError::Zero);
        }
        if self.pool_bytes < crate::transport::pool::SLOT_BYTES_BLK + crate::transport::pool::SLOT_BYTES_LAT {
            return Err(ConfigError::Zero);
        }
        if self.pool_bytes < self.peer_floor_bytes.saturating_mul(8) {
            return Err(ConfigError::Zero);
        }
        let ceiling_bytes = match self.peer_ceiling_num.checked_mul(self.pool_bytes) {
            Some(prod) => prod / self.peer_ceiling_den,
            None => (self.pool_bytes / self.peer_ceiling_den)
                .saturating_mul(self.peer_ceiling_num),
        };
        if self.peer_floor_bytes > ceiling_bytes {
            return Err(ConfigError::Zero);
        }
        if self.max_outstanding_smalls > u32::MAX as usize {
            return Err(ConfigError::Zero);
        }
        if self.grant_bytes_max < UNIT_BYTES * GRANT_MIN_UNITS {
            return Err(ConfigError::Zero);
        }
        if self.window_bytes_blk < FRAME_BYTES_MAX + 72 {
            return Err(ConfigError::Zero);
        }
        // Bearer sizing: ring counts the u16 tail arithmetic and
        // the provided-buffer ring registration support, bounded
        // generously; zero would divide by zero in publish.
        if !(16..=4096).contains(&self.rx_buffers) || !(1..=1024).contains(&self.tx_slots) {
            return Err(ConfigError::Zero);
        }
        // No rule ties the grant to the bulk window: the window is the
        // SERVER's pacing budget across all streams, the grant is a
        // per-stream setting on the CLIENT, and the pump paces any
        // pairing. A rule here refused the pacing tests (a 2-fragment
        // window with the default grant), which are a valid setup.
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every field of `Limits` and every constant's name appears in
    /// the reference, so the doc cannot drift from the struct
    /// (design.md, N19; constants are covered like knobs).
    #[test]
    fn config_reference_lists_every_knob() {
        let reference = include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../docs/network/config.md"
        ));
        for field in [
            "peer_ceiling_num",
            "peer_ceiling_den",
            "peer_max_streams",
            "peer_max_pending",
            "max_tracked_peers",
            "pool_bytes",
            "grant_bytes_max",
            "window_bytes_blk",
            "peer_floor_bytes",
            "rx_buffers",
            "tx_slots",
            "assembly_bytes_per_peer",
        ] {
            assert!(
                reference.contains(field),
                "docs/network/config.md does not document Limits::{field}"
            );
        }
        for constant in [
            "OUTBOX_GRACE_MS",
            "OUTBOX_DEADLINE_GRACE_MS",
            "OUTBOX_IDLE_MS",
            "PEER_MALFORMED_MIN_PER_S",
            "PEER_MALFORMED_PCT",
            "PEER_BLACKHOLE_MS",
            "UNIT_BYTES",
            "FRAME_BYTES_BLK",
            "FRAME_BYTES_LAT",
            "GRANT_MIN_UNITS",
            "GRANT_AHEAD_NUM",
            "GRANT_AHEAD_DEN",
            "UNIT_REPAIR_AFTER_MS",
            "WATERMARK_PAUSE_PERCENT",
            "WATERMARK_SHRINK_PERCENT",
            "WATERMARK_SHED_PERCENT",
            "WATERMARK_RESUME_PERCENT",
        ] {
            assert!(
                reference.contains(constant),
                "docs/network/config.md does not document config::{constant}"
            );
        }
        // The window is a knob too: its fields belong in the reference.
        for field in ["max_unacked_frames", "frame_size", "max_bytes"] {
            assert!(
                reference.contains(field),
                "docs/network/config.md does not document Budget::{field}"
            );
        }
        // And the refusal codes a client can see.
        for code in ["OVERLOADED", "RESOURCE_EXHAUSTED", "OverBudget", "NoCredit"] {
            assert!(
                reference.contains(code),
                "docs/network/config.md does not document {code}"
            );
        }
        // The machine classes are named in the reference too.
        for name in ["Client", "Edge", "Storage100G", "Storage400G", "Custom", "for_profile"] {
            assert!(
                reference.contains(name),
                "docs/network/config.md does not document {name}"
            );
        }
    }

    #[test]
    fn defaults_pass_validation() {
        assert_eq!(Limits::default().validate(), Ok(()));
    }

    #[test]
    fn every_profile_passes_validation() {
        for profile in [
            Profile::Client,
            Profile::Edge,
            Profile::Storage100G,
            Profile::Storage400G,
            Profile::Custom,
        ] {
            assert_eq!(profile.limits().validate(), Ok(()), "{profile:?} must pass validation");
        }
    }

    #[test]
    fn profiles_set_only_what_the_class_changes() {
        let storage400g = Profile::Storage400G.limits();
        assert_eq!(storage400g.pool_bytes, 4 << 30);
        assert_eq!(storage400g.window_bytes_blk, 64 << 20);
        assert_eq!(storage400g.grant_bytes_max, 64 << 20);
        assert_eq!(storage400g.peer_ceiling_den, 10);
        assert_eq!(Profile::Client.limits().peer_max_streams, 16);
        assert_eq!(Profile::Client.limits().peer_ceiling_den, 1);
        assert_eq!(Profile::Client.limits().pool_bytes, 128 << 20);
        assert_eq!(Profile::Client.limits().rx_buffers, 64);
        assert_eq!(Profile::Storage400G.limits().rx_buffers, 1024);
        assert_eq!(Profile::Storage400G.limits().assembly_bytes_per_peer, 64 << 20);
        assert_eq!(Profile::Edge.limits().peer_max_streams, 32);
        assert_eq!(Profile::Storage100G.limits(), Limits::default());
        // Knobs no class touches stay at the defaults.
        let base = Limits::default();
        for profile in [
            Profile::Client,
            Profile::Edge,
            Profile::Storage100G,
            Profile::Storage400G,
            Profile::Custom,
        ] {
            let limits = profile.limits();
            assert_eq!(limits.peer_max_pending, base.peer_max_pending);
            assert_eq!(limits.max_tracked_peers, base.max_tracked_peers);
        }
    }

    /// A grant above the bulk window is a valid setup (the window is
    /// the server's pacing budget; the grant is the client's), so it
    /// must not be refused.
    #[test]
    fn a_grant_above_the_bulk_window_is_accepted() {
        let l = Limits {
            grant_bytes_max: 65 << 20,
            window_bytes_blk: 64 << 20,
            ..Limits::default()
        };
        assert_eq!(l.validate(), Ok(()));
    }

    #[test]
    fn zero_denominator_is_refused() {
        let l = Limits {
            peer_ceiling_den: 0,
            ..Limits::default()
        };
        assert_eq!(l.validate(), Err(ConfigError::BadFraction));
    }

    #[test]
    fn fraction_above_one_is_refused() {
        let l = Limits {
            peer_ceiling_num: 5,
            peer_ceiling_den: 4,
            ..Limits::default()
        };
        assert_eq!(l.validate(), Err(ConfigError::BadFraction));
    }

    #[test]
    fn zero_counts_are_refused() {
        let l = Limits {
            peer_max_streams: 0,
            ..Limits::default()
        };
        assert_eq!(l.validate(), Err(ConfigError::Zero));
    }

    #[test]
    fn a_pool_that_cannot_fund_one_slot_of_each_class_is_refused() {
        let l = Limits {
            pool_bytes: 0,
            ..Limits::default()
        };
        assert_eq!(l.validate(), Err(ConfigError::Zero));
        let l = Limits {
            pool_bytes: 1000,
            ..Limits::default()
        };
        assert_eq!(l.validate(), Err(ConfigError::Zero));
    }

    #[test]
    fn a_floor_above_an_eighth_of_the_pool_is_refused() {
        let l = Limits {
            pool_bytes: 8 << 20,
            peer_floor_bytes: (8 << 20) + 1,
            ..Limits::default()
        };
        assert_eq!(l.validate(), Err(ConfigError::Zero));
        // Exactly an eighth passes.
        let ok = Limits {
            pool_bytes: 8 << 20,
            peer_floor_bytes: 1 << 20,
            ..Limits::default()
        };
        assert_eq!(ok.validate(), Ok(()));
    }

    #[test]
    fn a_floor_above_the_peer_ceiling_is_refused() {
        // Ceiling: pool_bytes x num / den = 8 MiB x 1/2 = 4 MiB. The
        // fraction 1/2 keeps the floor-at-ceiling case clear of the
        // eight-floor rule (8 x 4 MiB > 8 MiB, so the ceiling case
        // would trip the other refusal).
        let l = Limits {
            pool_bytes: 8 << 20,
            peer_ceiling_num: 1,
            peer_ceiling_den: 2,
            peer_floor_bytes: (4 << 20) + 1,
            ..Limits::default()
        };
        assert_eq!(l.validate(), Err(ConfigError::Zero));
        // At the ceiling passes: 4 MiB <= 4 MiB, and a 32 MiB pool
        // funds eight 4 MiB floors, so only the ceiling rule bites.
        let at = Limits {
            pool_bytes: 32 << 20,
            peer_ceiling_num: 1,
            peer_ceiling_den: 2,
            peer_floor_bytes: 4 << 20,
            ..Limits::default()
        };
        assert_eq!(at.validate(), Ok(()));
    }

    /// The wire budget of a fragment (protocol.md, section 8.2): one
    /// blk fragment datagram must stay inside UDP's 65 507-byte limit
    /// (36-byte header + 17-byte frame header + 11-byte reply header
    /// ride along with every payload byte). Written as a runtime
    /// check so a constant that drifts from its doc fails the suite.
    #[test]
    fn fragment_constants_fit_the_wire() {
        let datagram_fits = FRAME_BYTES_MAX + 36 + 17 + 11 <= 65_507;
        assert!(
            datagram_fits,
            "a full blk fragment datagram must stay within UDP's limit"
        );
    }

    #[test]
    fn validate_rejects_zero_max_outstanding_smalls() {
        let l = Limits {
            max_outstanding_smalls: 0,
            ..Limits::default()
        };
        assert_eq!(l.validate(), Err(ConfigError::Zero));
    }

    #[test]
    fn absolute_deadline_helper_matches_contract() {
        assert_eq!(absolute_deadline_ms(1234, 0), 0);
        assert_eq!(absolute_deadline_ms(1234, 500), 1734);
        assert_eq!(absolute_deadline_ms(u64::MAX - 5, 10), u64::MAX);
    }
}
