# Configuration reference

The engine's enforceable limits: one struct (`shinkansen::config::
Limits`), applied to a session with `Session::set_limits`, plus the
flow window (`shinkansen::transport::Budget`), passed at session
construction. Numbers that are not knobs are named constants in
`shinkansen::config` (the table at the bottom). This file is the
reference for the knobs and constants that exist; the reference
test
(`config_reference_lists_every_knob`, src/config.rs) reads this file
and fails when a field or a constant name is missing, so it cannot
drift from the code. The rule: a number is a knob
only if the class of machine changes it and the wire does not depend
on it; everything else is a constant.

## Knob or constant

Two questions decide where a number lives:

- Does the class of machine change it? If no two machine classes
  would set it differently, it is a constant.
- Does the wire depend on it? If the wire depends on it, it is a
  constant too: the unit size and the repair step fix the wire
  layout -- 64 repair bits over 16 KiB steps cover the 1 MiB unit --
  so a knob there would make the wire shape machine-dependent. The
  frame size is no longer in this list: it is negotiated per session
  from the path MTU (REVIEW.md R1, decision D1) under the wire cap below.

Everything else is a knob: memory sizes (pool, windows, grants,
floors, dedup), per-peer caps and rates, and the peer-table bound.
Constants are named values in `shinkansen::config`, documented below,
and covered by the drift test like knobs, so a constant is never a
hidden limit either.

design.md, N19

Rules:

- A knob ships with the behaviour it configures. The frame pool,
  grants, grant-ahead and watermarks are part of the bulk data path;
  batch rings belong to the batched bearer.
- `Limits::validate()` is called by `set_limits` and panics on an
  inconsistent configuration: fail closed at startup, not under
  load. It refuses `pool_bytes` below `SLOT_BYTES_BLK` +
  `SLOT_BYTES_LAT` (one bulk slot plus one small slot: 65 536 +
  4224 bytes), `pool_bytes` of zero, a `pool_bytes` below 8 x
  `peer_floor_bytes` (the pool must fund eight peers' reserved
  shares), a `peer_floor_bytes` above the peer ceiling
  (`peer_ceiling_num` x `pool_bytes` / `peer_ceiling_den`: a
  reserved share above the contested ceiling contradicts it), and
  `grant_bytes_max` below
  `UNIT_BYTES` x `GRANT_MIN_UNITS` (a grant must carry at least one
  whole unit), `window_bytes_blk` below `FRAME_BYTES_MAX` + 72
  (smaller than one bulk datagram at the wire cap: the window could
  not carry even a single fragment). No rule ties the grant to the bulk window: the
  window is the server's pacing budget across all streams, the grant
  a per-stream setting on the client, and the pump paces any pairing.
- The engine reports its effective limits (`Session::limits`) and
  its counters (`flow_outstanding`, `flow_bytes_outstanding`,
  `refused`, `dropped`, `unknown_stream_acks`, `tracked_peers`,
  `is_blackholed`).
- Loading from file is the node daemon's job (design/platform.md,
  section 4.10); the crate's contract is the struct and `validate()`. A
  loader must reject unknown keys: a typo must not silently keep a
  default.
- Precedence: built-in default, then the machine-class profile, then
  the node's file, then per-node overrides.

## The flow window: `Budget`

| Field | Unit | `Budget::new(frames, size)` sets it to | What it bounds |
| --- | --- | --- | --- |
| `max_unacked_frames` | frames | the first argument | frames (datagrams) in flight on the flow |
| `frame_size` | bytes | the second argument | the nominal frame size (the accounting unit of record) |
| `max_bytes` | bytes | `max_unacked_frames` x `frame_size` | the sum of the datagram lengths in flight, headers included. Set it explicitly with `Budget::with_max_bytes` |

Why bytes as well as frames: one message is one
frame and a frame may be as large as the bearer's `max_packet`, not
the nominal `frame_size`, so a frame count alone under-counts the
window by up to `max_packet / frame_size`. Every credit-charged send
(requests, streaming messages, their retransmits) charges its real
datagram length and returns it with the credit; small replies and
ACKs are numbering-only and charge nothing.

A datagram that alone exceeds `max_bytes` can never be sent:
`SubmitError::OverBudget` (a misconfigured window; nothing is
charged). A full window is `SubmitError::NoCredit` (transient).

`Budget::new` therefore bounds bytes at frames x frame_size. If your
datagrams are larger than `frame_size` (a stream message may be as
large as the bearer's `max_packet`), set `max_bytes` explicitly with
`Budget::with_max_bytes`; otherwise the window is smaller in bytes
than the frame count suggests, and a datagram larger than the whole
byte window is refused with `OverBudget`.

## Session limits: `Limits`

Defaults below; the "Protects" column says what happens when the
limit is hit.

### Per peer

| Field | Unit | Default | Range | Protects |
| --- | --- | --- | --- | --- |
| `peer_ceiling_num` | numerator | 1 | 1..=`peer_ceiling_den` | one client's share of the POOL, in bytes of held frames: with another peer holding frames, a client may hold at most `num/den` of `pool_bytes` in held frames (bulk holds no shared-window frames any more, so the ceiling is a byte budget, not a frame count) |
| `peer_ceiling_den` | denominator | 4 | >= 1 | the same fraction's scale |
| `peer_max_streams` | count | 64 | >= 1 | server memory: concurrent streaming RPCs per peer. A stream past the cap is refused with `RESOURCE_EXHAUSTED` (0x0FF3), not queued |
| `peer_max_pending` | count | 64 | >= 1 | the deferred-request table a client can pin; past the cap a request is refused with `RESOURCE_EXHAUSTED` |
| `max_tracked_peers` | peers | 4096 | >= 1 | the per-peer table itself (windows, blackholes). Past it, the least recently active peer that holds nothing is evicted; if every peer holds something, a new peer's datagrams are dropped and counted |
| `pool_bytes` | bytes | 1 GiB (1073741824) | >= `SLOT_BYTES_BLK` + `SLOT_BYTES_LAT` | node RAM: every frame comes from here. The frame pool (`transport::pool`) funds its slots from this budget; slots commit storage on first use, so the default is not resident until traffic runs. A pool that cannot fund one bulk slot plus one small slot is refused. The streaming outbox caches each sent fragment in a pooled bulk slot, so the budget must cover a stream's window; a pool too small for the window stalls the pump until acks release frames (a window of one frame needs one bulk slot). Retention is charged in bytes: a sent piece's bytes return to its peer's account when its frame is released, charged at the piece's REAL datagram length (was a flat 64 KiB slot quantum, which over-charged small frames 40x at MTU 1500) |
| `grant_bytes_max` | bytes | 16 MiB (16777216) | >= `UNIT_BYTES` x `GRANT_MIN_UNITS` | client memory: one stream's outstanding units, in bytes. A whole number of units is granted; the client sends the grant (a GRANT frame) when it submits a streaming RPC, drops a fragment of an ungranted unit, and tops the grant up once half of it has been delivered, so a stream is unbounded in length while its outstanding units stay within the grant |
| `window_bytes_blk` | bytes | 16 MiB (16777216) | >= `FRAME_BYTES_MAX` + 72 | server memory: the bulk class's own window -- the bytes of sent-but-not-released streaming fragments across all streams. Separate from the shared packet window, so a full bulk window is bounded in bytes and small RPCs are never behind it; the pump holds a fragment back while its datagram would not fit. A fragment's bytes return when its pooled frame is released (a bitmap, the GRANT-carried frontier, or expiry) |
| `peer_floor_bytes` | bytes | 2 MiB (2097152) | pool >= 8 x this, and this <= the peer ceiling (`peer_ceiling_num` x `pool_bytes` / `peer_ceiling_den`) | one client's reserved share of the pool: at the pause watermark level a peer that holds less than this keeps being served while other peers' new streams are refused. A pool that cannot fund eight floors, or a floor above the contested ceiling, is refused |
| `rx_buffers` | count | 256 | 16..=4096 | bearer receive arena depth (provided-buffer ring entries = arena buffers): the aggregate in-flight datagram window per bearer, shared by all peers on the lane. Size to the environment: buffers x max_packet should cover bandwidth x assembly hold time (~1 ms at saturation); on fast devices that is tens of MiB per lane. Too small starves the ring (kernel drops, ENOBUFS re-arm churn); validated at bind. On a path-aware bind (`BatchIoUring::bind_for_path`) this is the FLOOR, not the count: the ring is sized from the discovered path MTU -- slot = `round_up(frame + 64, 4096)`, count = `max(rx_buffers, ceil(max(UNIT_BYTES, window_bytes) / frame))` rounded up to the power of two, capped 4096 (a receiver holds each fragment as a zero-copy ring view until its unit completes, so the WINDOW's frames must fit the ring, not one unit's -- REVIEW.md R16: at depth 64 the bench held 512 reply fragments against a one-unit 256-slot ring and overflowed it). `window_bytes` is each caller's own legal in-flight byte ceiling: the bench passes `clients x inflight x size` (its reply depth), the snode server passes `min(peer_max_streams x UNIT_BYTES, assembly_bytes_per_peer)` (its request-assembly bound); windows at or under one unit keep the one-unit numbers: 256 x 64 KiB on loopback, 256 x 12 KiB at MTU 9000, 1024 x 4 KiB at MTU 1500 -- the bench's 4 MiB window asks 512 x 12 KiB at MTU 9000 and the server's 16 MiB bound 2048 x 12 KiB there, 512 x 64 KiB on loopback |
| `tx_slots` | count | 64 | 1..=1024 | bearer TX pipeline depth: send runs in flight in the kernel. Pipeline depth, not a client count (slots recycle per completion; a slot carries a whole GSO run) |
| `assembly_bytes_per_peer` | bytes | 16 MiB (16777216) | >= 0 (0 = unlimited) | per-peer cap on assembly-held bytes (fragmented requests awaiting completion): bounds how much of the RX arena one peer can pin. Over-cap admission expires the peer's oldest assembly (admit-skip records the expiry error); the client retransmits and repair resumes |
| `dedup_max_entries_per_peer` | count | 65,536 | >= 0 (0 = unlimited) | dedup-table memory per peer: the most live entries (stored replies and executed-id markers together) one peer may hold. Over the cap the oldest entry is evicted (REVIEW.md R3); a re-send of an evicted id inside its deadline is never `CODE_ID_EXPIRED` -- a held reply replays, an idempotent op re-runs once, a non-idempotent one is refused `CODE_REPAIR_UNAVAILABLE` |
| `dedup_bytes_per_peer` | bytes | 64 MiB (67108864) | >= 0 (0 = unlimited) | dedup-table memory per peer: the most reply-body bytes one peer's stored single replies may hold, evicted oldest first. Payload-less streamed markers count zero bytes and are bounded by the entry cap instead |

Notes on the admission rules:

- The peer ceiling is *contested*: a peer that is the only one with
  frames outstanding may use the whole pool. The cap bites only
  when a second peer also holds frames, which is exactly when
  fairness matters. The ceiling is in BYTES of held frames:
  `peer_ceiling_num x pool_bytes / peer_ceiling_den`. The gate is
  checked per fragment, so a unit that crosses the ceiling mid-unit
  still drains: a contested peer holds at most the ceiling plus one
  unit's fragments. Retransmits bypass it: repair traffic must
  never be blocked by it.
- Admission is receiver-paced by dynamic-threshold caps
  (design.md N24): the server advertises occupancy + shared
  free window per peer. There is no static rate bucket and no
  per-client balance: idle window capacity is burstable by
  whoever is active, and contention converges everyone to
  their occupancy + allowance floor. Replays of recorded
  replies spend nothing (their slot is already held).
- Refusals ARE recorded in the dedup window (the base must advance
  over a refused seq, or every successor parks); a refused
  request's handler does not run, and a re-send of the same id
  replays the recorded refusal -- callers retry under a fresh id
  (sequential-ids.md).
- `peer_max_streams` is applied when dispatch learns the reply is a
  stream (from the handler's outcome), so the handler has run for a
  refused stream; what the cap bounds is the outbox memory, and no
  message is sent for it.
- Clients track nothing per peer: a client has one peer, its server.
  The counters and blackhole state are server-side.
- An ACK for a streaming RPC the server does not hold is ignored and
  counted in `unknown_stream_acks`, never in `errors`: a correct
  client sends those too (the ACK for a refused stream, a late
  duplicate). It releases nothing and is not part of the garbage
  window.
- The garbage thresholds that blackhole a peer are constants, not
  knobs -- see the table below.

### Dedup and expiry

Dedup retention is not a knob (REVIEW.md R3): an entry lives until
its request's own deadline plus `OUTBOX_DEADLINE_GRACE_MS` (the
skew grace), and within that by two per-peer budgets evicted
oldest first -- `dedup_max_entries_per_peer` entries whatever
their payload, `dedup_bytes_per_peer` of stored reply bodies
(payload-less streamed markers count zero bytes and are bounded
by the entry cap instead). The gate's order of decisions: the
request's own deadline decides first -- past it the request is
refused `CODE_ID_EXPIRED` whatever the table holds; inside it a
held entry replays for both idempotency classes, below the base
with nothing held an idempotent request re-runs once and a
non-idempotent one is answered `CODE_REPAIR_UNAVAILABLE`, never
run twice (protocol.md section 6, sequential-ids.md).

### Too small / too large

For each memory knob: too small is what the operator sees, too large
is RAM the node does not have.

- `pool_bytes`: too small -- `validate()` refuses at startup (a pool
  that cannot fund one bulk slot plus one small slot, a pool below 8 x
  `peer_floor_bytes`), and a pool too small for the window stalls the
  pump until acks release frames; at the pause watermark level
  (70%) peers over their floor see new streams refused with OVERLOADED,
  at 85 the pump admits nothing new, at 95 every live bulk stream is
  ended with an OVERLOADED final unit. Too large: RAM the node does not
  have -- pages commit on first use, so a big number is not resident
  until traffic runs, but the OS can still be asked to page it in.
- `window_bytes_blk`: too small: the pump holds a fragment back while
  its datagram would not fit -- the stream stalls, and the repair
  timer paces it (the 50 ms report fires every time the window is
  freed early), which raises the control-frame ratio on the bulk
  class. Too large: sent-but-not-released fragments are bounded by
  it -- bytes the node does not have.
- `grant_bytes_max`: too small -- validation refuses a grant below
  one whole unit, and a small grant re-grants constantly (once half
  of it is delivered, the client sends a new GRANT); the stream
  stalls between re-grants and the client holds fewer outstanding
  units. Too large: RAM the client does not have -- every unit it
  granted and has not acked is up to 1 MiB of client state.
- `peer_floor_bytes`: too small: a near-empty floor means the
  pause level admits new streams for nearly every peer, so the pool
  is pushed past its watermarks and refused streams arrive as
  OVERLOADED replies; the reserved share is what eight peers can
  each claim, so a pool that cannot fund eight floors is refused at
  startup. Too large: a floor above the contested ceiling is
  refused at startup (and a big reserved share shrinks the pool's
  free bytes while many peers hold it).
- The peer ceiling (`peer_ceiling_num` x `pool_bytes` / `peer_ceiling_den`):
  too small is not a refusal -- it is the fairness cap biting: with
  another peer holding frames, a peer is held to the ceiling no
  matter what it needs, so it stalls at the ceiling mid-unit; the
  repair timer paces the stream. Too large means a peer can hold
  nearly the whole pool and other clients lose frames.
## Constants

Named `pub const` values in `shinkansen::config`. They are not knobs
and no profile sets them: either the class of machine would not
change the number, or the wire or a policy depends on it.

| Constant | Value | What it fixes | Why it is a constant |
| --- | --- | --- | --- |
| `OUTBOX_GRACE_MS` | 60 000 | the long outbox/queue clock for state with no deadline of its own: deadline-less (0) streaming outboxes idle out on `OUTBOX_IDLE_MS`, and parked-request and deferred-pending queue entries age out this long after they were parked or submitted (their unacked credits and bytes release with them). A streamed outbox whose request deadline has PASSED no longer waits on this: it retires at `OUTBOX_DEADLINE_GRACE_MS` | a dead client's bytes should not outlive a minute anywhere |
| `OUTBOX_DEADLINE_GRACE_MS` | 1 000 | a streamed reply outbox whose request deadline has passed retires at deadline + this, not deadline + `OUTBOX_GRACE_MS` (REVIEW.md R16): a streamed reply is never replayed (the dedup entry is `StoredReply::Streamed`, payload-less), so a timed-out client's outbox serves nothing -- it only holds the peer's window frames and its `peer_max_streams` slot, and holding those 60 s turned a 10 s deadline stall into a ~60 s `CODE_RESOURCE_EXHAUSTED` outage (field, 2026-12-18). The client drops every fragment of a request it has timed out, so nothing it would have taken is lost. The grace is the clock-skew bound: the deadline is absolute on the wire, in the client's clock; a server whose clock runs behind its client's holds the outbox up to the skew past the client's own timeout, and 1 s covers NTP-disciplined skew (single-digit ms) a hundred times over | short: the deadline is the client's own, and replies after it are dropped at the client anyway; the same bound the request-assembly path already applies |
| `OUTBOX_IDLE_MS` | 60 000 | streaming outboxes with no deadline (0): expiry this long after the last send, retransmit, or ACK that newly acked something, so a dead client cannot hold the window forever. Not activity: a poll, or an ACK that acks nothing new. An outbox that has not sent yet is never expired by idleness (it holds no credits; a stream queued behind a full window still goes out when the window frees) | the same policy |
| `ASSEMBLY_EXPIRY_GRACE_MS` | 1 000 | fragmented-request assemblies expire at header deadline + this; on expiry the seq is admitted as failed (`CODE_ID_EXPIRED` recorded) and parked successors drain, so one lost fragment cannot wedge the session window forever (retransmit usually fills the gap first; expiry is the backstop) | short: the deadline is the client's own, and replies after it are dropped at the client anyway |
| `REPAIR_AGE_BOUND_MS` | 60 000 | a seq whose assembly silence-expired while the client was still repairing it parks the window base until the repair lands or the client gives up: with a header deadline on record the give-up is that deadline + `ASSEMBLY_EXPIRY_GRACE_MS`, without one (the header was lost with the first fragment) it is the assembly's expiry + this; at the give-up the session's expiry sweep records the fatal and the window drains past | a minute of lost repairs in a row is not a repairable path, and a client without a header deadline on record cannot be timed out by its own deadline |
| `LIMIT_REPEAT_MS` | 1 000 | while a peer's advertised cap is below the ceiling, its LIMIT frame repeats at this interval (a single lost LIMIT would otherwise leave the client on a stale higher cap, overrunning the receiver) | 1 Hz per limited peer is negligible traffic; faster repeats buy little |
| `PEER_MALFORMED_MIN_PER_S` | 1000 | malformed datagrams in one second that blackhole a peer | a bigger box is not more tolerant of garbage |
| `PEER_MALFORMED_PCT` | 1 | the garbage share (percent) that blackholes a peer, once it has sent at least 10 000 datagrams in the second (a percentage needs a sample) | the same |
| `PEER_BLACKHOLE_MS` | 1000 | how long a blackholed peer's datagrams are dropped at the door. Each repeat doubles the penalty up to 60 s; a clean second restores the base | the same |
| `UNIT_BYTES` | 1 MiB | the largest streaming unit (one reply message) body, at every MTU; a fragment claiming `offset + body` past it is malformed, and the server's splitter refuses larger bodies | the wire depends on it: 64 repair steps of 16 KiB (`REPAIR_STEP_BYTES`) cover it, so no class of machine changes it |
| `FRAME_BYTES_MAX` | 63 KiB | the wire cap on one blk DATA frame payload (one fragment); 63, not 64 KiB: with the 36-byte datagram header, the 17-byte frame header and the 11-byte reply header, 64 KiB would exceed UDP's 65 507-byte datagram limit. The LIVE frame size is a per-session value, negotiated in HELLO/HELLO_ACK as the smaller offer (D1): `min(63 KiB, mtu - 92)`, bounds 1024..=64512 -- 64512 on loopback, 8908 at MTU 9000, 1408 at MTU 1500. `FRAME_BYTES_BLK` survives as a deprecated alias equal to this; new code that means "the size of a frame" reads the session | the cap is a wire bound; the live size follows the path |
| `PATH_MTU_DEFAULT` | 65536 | the path MTU a session assumes when nothing better is known (the loopback MTU: a 64 KiB frame is one datagram, no IP fragments). A path-aware bearer reports better (`BatchIoUring::bind_for_path`: loopback 65536; a bound interface's MTU; an unspecified bind reads the `SNODE_MTU` environment variable (1280..=65536) or defaults to 1500). `Session::set_path_mtu` may set it before the handshake; the binaries' `--mtu` flag overrides discovery | the frame derives from it (D1); the loopback default is what a test bench means |
| `FRAME_BYTES_LAT` | 4 KiB (4096) | the wire's small (latency) frame: the largest DATA payload a `lat` datagram carries. The pool's small slot (`transport::pool::SLOT_BYTES_LAT`) is sized from it | the wire depends on it: every `lat` frame is one slot |
| `GRANT_MIN_UNITS` | 1 | grants are whole units: the minimum a grant carries is one unit | the wire's unit granularity, not hardware |
| `REPAIR_STEP_BYTES` | 16 KiB | the bytes one bit of a repair bitmap stands for (D6): both repair bitmaps -- the request's (ASM_REPORT) and the reply's (REPORT and the GRANT piggyback) -- are 64 bits over steps of this many bytes of a unit, whatever the frame size; bit k SET = every byte of step k is held. A repair re-sends whole steps, so the step is the amplification under loss: at MTU 1500 one lost 1.4 KiB frame re-sends the 12-13 frames of its step (16-18 KiB) | the wire depends on it: 64 x 16 KiB is the whole 1 MiB unit, and the bitmap is 64 bits on the wire |
| `PUSH_BACKLOG_BYTES` | 4 MiB | push backpressure in bytes of UNSENT body: `drain_push` stops draining a producer's channel once the outbox's unsent backlog (held batch included) reaches this. Was 64 pieces, which meant 4 MiB at the loopback frame but 90 KiB at MTU 1500 | the bound that must reach a producer before its memory grows; loopback behaviour unchanged (64 x ~64 KiB = 4 MiB) |
| `GRANT_AHEAD_NUM` / `GRANT_AHEAD_DEN` | 1 / 2 | the re-grant trigger: the client re-grants once at least this fraction of its outstanding grant has been delivered | a liveness rule so the sender does not run dry; not hardware |
| `RING_SETUP_RETRY_DELAYS_MS` | 10, 20, 40, 80, 160, then 250 x6 (1.81 s total) | the bearer bind's transient-ENOMEM retry ladder (REVIEW.md R18): on `ErrorKind::OutOfMemory` the ring / provided-buffer-ring setup shared by `BatchIoUring::bind`, `bind_with_sizing` and `bind_for_path` retries whole after each delay -- 12 attempts, ~2 s -- and returns the error as-is past the ladder; every other error returns at once. io_uring setup returns ENOMEM transiently under kernel memory pressure (captured killing 15 of 15 guard binds and 3 of 8 negotiation runs under load 5-10), so a bounded retry turns a startup kill into a short wait | the bound must be stated and small: the constructors run at startup on the caller's thread, a blocked start is visible, and pressure outlasting 2 s is not this engine's problem to wait out |

`FRAGMENTS_MAX` (32, the old cap on fragments per unit and the width
of the 32-bit repair bitmap) is deleted: a unit has as many fragments
as its frame size implies (17 / 118 / 745 at the three MTUs above),
and repair is denominated in 16 KiB steps (`REPAIR_STEP_BYTES`), not
frames (REVIEW.md R1 step 4, decision D6).
| `UNIT_REPAIR_AFTER_MS` | 50 | the repair timer: how long an incomplete unit waits before the client reports its fragment bitmap so the server can re-send exactly the missing fragments | a conservative default until RTT sampling exists |
| `REPAIR_BACKOFF_MAX_SHIFT` | 6 | the shift cap of the two repair backoff ladders (REVIEW.md R25): the client's repeated-report interval and the server's repeat-suppression window double per unchanged repeat and stop growing here; the intervals themselves are bounded by the PTO ceiling (250 ms) regardless, so this only bounds the shift arithmetic | a liveness rule: a repair that never lands must still be retried, so the ladder saturates instead of growing forever |
| `WATERMARK_PAUSE_PERCENT` / `WATERMARK_SHRINK_PERCENT` / `WATERMARK_SHED_PERCENT` / `WATERMARK_RESUME_PERCENT` | 70 / 85 / 95 / 50 | the pool watermarks, in percent of `pool_bytes` in use: at 70 the pause level admits new streams only from peers under their floor, at 85 the shrink level admits no new streams, at 95 the shed level ends every live bulk stream with an OVERLOADED final unit; the level falls back to none only below the 50 percent resume mark (hysteresis) | overload policy, not hardware |
| `SOCKET_BUFFER_BYTES` | 4 MiB | kernel socket buffer requested at bearer bind (`SO_RCVBUF`/`SO_SNDBUF`): burst absorption past the io_uring provided-buffer ring. The kernel doubles the request and caps it at `net.core.rmem_max`/`wmem_max` | measured no benefit above 4 MiB at current inflight windows (outstanding traffic cannot fill more, and zero receive drops occur at 4 MiB in clean runs); deeper queues worsen stall recovery; `SNODE_SOCKBUF_BYTES` env override (clamped [64KiB, 256MiB]) for deeper-inflight A/B |
| `DEDUP_MAX_ENTRIES_PER_PEER` | 65 536 | the dedup table's per-peer ENTRY budget (REVIEW.md R3): the most live entries one peer holds, stored replies and executed-id markers together, whatever their payload. Over the cap the oldest entry is evicted; a re-send of an evicted id inside its deadline is never `CODE_ID_EXPIRED` -- a held reply replays, an idempotent op re-runs once, a non-idempotent one is refused `CODE_REPAIR_UNAVAILABLE` | retention must be bounded: at 80K ops/s a 10 s deadline alone would be 800K entries per peer |
| `DEDUP_BYTES_PER_PEER` | 64 MiB (67108864) | the dedup table's per-peer BYTE budget (REVIEW.md R3): the most reply-body bytes one peer's stored single replies hold, evicted oldest first. Payload-less markers (`StoredReply::Streamed`) account zero bytes and are bounded by `DEDUP_MAX_ENTRIES_PER_PEER` instead | the same: reply bodies are the bytes the table actually holds |

## Server flags: the read-side CRC gate

The store checksums every record's payload on WRITE, always; the
server binary exposes one flag for the READ side, where the same
checksum is re-verified as each record comes back off the device
(`diskio::store::StoreConfig::verify_on_read`). The effective value
is on the ready line as `"verify_read_crc":true|false`.

| Flag | Default | Disables | Does not touch | Measured cost | Direction |
| --- | --- | --- | --- | --- | --- |
| `--no-verify-read-crc` (off form; `--verify-read-crc` forces it on; `SNODE_VERIFY_READ_CRC` = 1/true/on or 0/false/off as the environment fallback, a flag on the command line wins) | on | the payload CRC re-verification on the READ path only -- with it off, a payload corrupted after the write reads back Ok and no CRC error is counted (REVIEW.md R13) | the write-path checksum, which is still computed for every record; the read-side header/id/length checks, which stay | the verify is 1.66 us per 64 KiB read, 8% of the single lane thread (REVIEW.md R5) | the CLIENT will verify the checksum of what it receives, taking the verify off the lane thread without losing integrity; until then the read-side check is the only one that catches corruption after the write -- there is no scrub, and with the gate off the fallback is the offline `snode-fsck` |

## Error codes and submit errors

| Where | Value | Meaning |
| --- | --- | --- |
| reply code `OVERLOADED` | 0x0FF2 | the peer's new-RPC bucket is empty: retry later |
| reply code `RESOURCE_EXHAUSTED` | 0x0FF3 | the peer is over `peer_max_streams` or `peer_max_pending`: retry elsewhere or later |
| `SubmitError::NoCredit` | local | the flow window is full, in frames or bytes: transient |
| `SubmitError::OverBudget` | local | the datagram alone exceeds the window's `max_bytes`: fix the configuration |
| `SubmitError::TooLarge` | local | the datagram exceeds the bearer's `max_packet` |

## What happens at each cap

One line per limit: what trips it and what the client sees. Error
replies travel in the code field of a small reply; a local submit
error is returned to the caller.

| Limit | What trips it | What the client sees |
| --- | --- | --- |
| `peer_max_streams` | a new streaming RPC from a peer already at the cap | `RESOURCE_EXHAUSTED` (0x0FF3) as an error reply, not queued; an already-running stream is untouched |
| `peer_max_pending` | the deferred-request table is full for the peer | `RESOURCE_EXHAUSTED` (0x0FF3) as an error reply, not queued |
| `pool_bytes` (watermarks) | the pool fill crosses 70% / 85% / 95% | at pause (70%) new streams for peers over their floor are refused (`OVERLOADED`); at shrink (85%) nothing new is admitted; at shed (95%) every live bulk stream is ended with an `OVERLOADED` final unit |
| `window_bytes_blk` | a fragment's datagram would push the outstanding bulk window past the cap | the pump holds the fragment back; no sends, no stream progress (the repair timer paces it) |
| `grant_bytes_max` | a fragment of a unit past the client's grant | the client drops the fragment; the stream stalls until the grant is topped up at half-delivery |
| `max_tracked_peers` | the table is full of peers that all hold something | the least active peer that holds nothing is evicted; if every peer holds something, the new peer's datagrams are dropped at the door and counted |
| malformed datagrams (`PEER_MALFORMED_MIN_PER_S`, `PEER_MALFORMED_PCT`) | the malformed rate over the threshold | the peer is blackholed (datagrams dropped at the door for one second, doubling per repeat) |
| a report past the retention frontier | a REPORT naming a unit the server has already released, with any clear bit | the stream ends with `CODE_REPAIR_UNAVAILABLE` (0x0FF5) as that unit's single fragment; the outbox is freed |
| a replay of a completed streaming RPC | no retained frames left to resume from | `CODE_REPAIR_UNAVAILABLE` (0x0FF5), the "stream no longer retained" message |
| a streaming body past `UNIT_BYTES` | a fragment's `offset + size` past the unit size | the server refuses the stream with `TOO_LARGE` (0x0FF4); the client sees the error reply |
| the flow window (`Budget`) | a credit-charged send finds no frame or no byte credit | the submit returns `SubmitError::NoCredit` (transient; the caller retries) |
| the flow window (`Budget`) | a single datagram alone exceeds `max_bytes` | the submit returns `SubmitError::OverBudget` (misconfigured; nothing is charged) |
| the bearer (`max_packet`) | a datagram alone exceeds the bearer's `max_packet` | the submit returns `SubmitError::TooLarge` (local) |

## Semantics kept by the model

The Quint model (models/shinkansen) carries two properties
these knobs rely on, checked by `quint run` and `quint verify`:

- The byte budget: `bytes_within_budget` (the window is bounded in
  bytes) and `bytes_match_frames` (the byte account always equals the
  frames it counts). The implementation charges every credit-charged
  send its real datagram length and returns it with the credit; a
  unit test pins the charged length to the encoder.
- Admission: `refuse_request` is guarded on the overload level and
  on "no recorded reply"; `refused_not_answered` checks that a
  refusal is never a recorded answer, and the exactly-once invariants
  (`answers_match_replies`, `answered_requests_known`) hold with
  refusals in the system.

The model is the stricter one in a single place: it charges a packet
credit for every small reply (the answer action), while the
implementation keeps small replies numbering-only; the invariants
above hold a fortiori for the implementation. The retransmit paths
replace a lost frame's number in place (the frame and its bytes stay
charged; no second copy is taken), which is also stricter than the
model's retransmit action (that one adds a frame). StreamCompleted's
shape, the pump order and socket routing are not modelled (events,
scheduling, bearer).

## Machine classes

Profiles are the named presets, one per
class of machine. They set only the knobs that grow with the
hardware -- nothing else; a profile never sets a constant. The
defaults are the `storage-100g` profile (`Limits::default()`). Use a
class with `Limits::for_profile(Profile::...)`; `Custom` is the
defaults with every knob set by hand and is not exempt from
`validate()`.

| Profile | For | `pool_bytes` | `window_bytes_blk` | `grant_bytes_max` | `peer_floor_bytes` | peer ceiling (contested) | `peer_max_streams` |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `Client` | SDK hosts, one to a few flows (10-25 G) | 128 MiB | 4 MiB | 4 MiB | 1 MiB | 1/1 | 16 |
| `Edge` | small nodes, VMs (10 G) | 256 MiB | 4 MiB | 4 MiB | 1 MiB | 1/2 | 32 |
| `Storage100G` | storage nodes (2 x 100 G) | 1 GiB | 16 MiB | 16 MiB | 2 MiB | 1/4 | 64 |
| `Storage400G` | dense storage nodes (400 G) | 4 GiB | 64 MiB | 64 MiB | 2 MiB | 1/10 | 64 |
| `Custom` | anything else | every row set by hand | | | | | | |

### How the columns are sized

The recipe, with the profile defaults worked through as the example:

1. `window_bytes_blk`: the next power of two at or above 2 x (one
   flow's share of the line rate) x (the round trip). On the
   storage-100g profile: four bulk flows at one ms round trip on
   100 G, so 2 x 25 Gbit/s x 1 ms = 6 MiB, rounded up to 8 MiB; the
   profile's 16 MiB leaves room for a slower round trip (and the
   storage-400g profile's 64 MiB covers the same arithmetic with more
   flows).
2. `pool_bytes`: 64 x `window_bytes_blk` -- sixty-four full bulk
   flows per node -- capped at 10% of RAM. Storage-100g: 64 x 16
   MiB = 1 GiB. Storage-400g: 64 x 64 MiB = 4 GiB.
3. The latency class's window: the shared packet window
   (`Budget::new(frames, size)`) is kept comfortably above one
   round trip of the whole flow count; small RPCs always fit, and
   the bulk class never waits on it (it has its own byte window).
4. `peer_floor_bytes`: about 2 x the small-RPC window, so small
   RPCs always fit plus a few bulk frames; `peer_ceiling_num` /
   `peer_ceiling_den`: 1 / the expected number of busy peers.
   Storage-100g: a 2 MiB floor (small RPCs plus bulk) and 1/4,
   which assumes four peers busy at once.
5. `peer_max_streams`: what the node's cores can serve, not what
   the NIC can carry. Storage-100g serves 64 streams; raising the
   count past the cores' throughput just queues garbage. Admission
   rate is not configured: grant-clocked credits pace at the
   measured completion rate on any tier (design.md N24).

Knobs the classes do not change keep the defaults (`peer_max_pending`,
`max_tracked_peers`). `Storage100G` is the defaults; raising
`peer_max_streams` beyond it is only right when a client
legitimately holds more streams than the default allows. Admission
rate follows the measured completion rate (grant-clocked credits,
design.md N24), so no profile sets a rate. The profile names, not
the table above, are the contract -- see `Profile::limits`.

## Worked example

A storage node on the `Storage400G` profile, with a larger
outstanding ceiling than the profile sets:

```
use shinkansen::config::{Limits, Profile};
use shinkansen::client::Session;
use shinkansen::transport::Budget;

let mut session = Session::server(bearer, Budget::new(64, 65536).with_max_bytes(4 << 20));
session.set_limits(Limits {
    max_outstanding_smalls: 4096,
    ..Limits::for_profile(Profile::Storage400G)
});
```

## The gates the benchmark asserts

`shinkansen/examples/bench_stream.rs` asserts after the sweep (a
violation panics the run):

- the server's `datagram_clones()` delta over the measured streams is
  0 (no retransmit copy);
- the client's `acks_sent()` delta is 0 (bulk sends no per-frame
  ACK);
- for the 1 MiB shape (`64x1MiB`) only, and only when the server's
  bulk window is at least 8 MiB (half a grant with the default 16
  MiB grant), `control/data` is below 0.02 -- below 8 MiB the number
  is printed and reported, not gated (a smaller window lets the
  50 ms repair timer free the window, so the ratio is a property of
  the box, not the protocol).

The allocation pin: `tests/alloc.rs` pins 68 allocations for the
first measured stream of a 4-message stream (5 warm-up streams, then
the measured sixth, which carries one retransmit); the counter is
per process, so the tests must run with `-- --test-threads=1`. The
zero-allocation gate is open: a 4-message stream is 68 allocations,
not 0; the rework that would close the gate is deferred to a
pooled-receive transport (io_uring, DPDK).

Measured on this box, release build (`tests/probes.rs`,
`p5_faults_udp_vs_inmem`: UDP loopback vs an in-memory bearer, minor
page faults counted from `/proc/self/stat`, p50 over 3000 rounds
after a 200-round warm-up):

| Payload | UDP p50 | Faults / round | In-memory p50 |
| --- | --- | --- | --- |
| 5 B | 9.9 us | 0 | 2.1 us |
| 4 KiB | 10.7 us | 0 | 2.8 us |
| 8 KiB | 12.0 us | 0 | 3.0 us |
| 16 KiB | 12.1 us | 0 | 3.9 us |
| 32 KiB | 15.2 us | 0 | 5.5 us |
| 60 KiB | 20.5 us | 0 | 9.4 us |

60 KiB before the fix: 60.2 us, 26 faults (UDP); 64.2 us, 41 faults
(in-memory). With the heap pre-warmed via
`MALLOC_TRIM_THRESHOLD_=1073741824` the UDP round trip was 18.9 us --
the same steady state the buffer reuse reaches without touching the
allocator. Sizes up to 32 KiB were never affected. The 1 MiB-unit
payloads the stream path moves sit above glibc's 128 KiB mmap
threshold, where every allocation is a fresh mapping and no trim
setting helps; the send path's scratch grows to the largest payload
sent and is reused, so a long server that streams 1 MiB units pays
the mapping cost once per buffer, not per message. Engines that want
an explicit guarantee can still set `MALLOC_TRIM_THRESHOLD_` at
start; it is a glibc-only belt-and-braces, not a dependency.

At small windows the `control/data` shape reports rather than gates
(its window sits far under half a grant; the 50 ms repair timer
frees it).

design.md, N20
