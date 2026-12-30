# Configuration Reference

Every enforceable limit lives in `shinkansen::config::Limits` (applied with
`Session::set_limits`) or `shinkansen::transport::Budget` (passed at session
construction). Policy and wire values that do not vary by machine class are
named `pub const` values in `shinkansen::config`.

The unit test `config_reference_lists_every_knob` in `src/config.rs` reads
this file and fails if any field or constant name is missing, preventing the
reference from drifting from the implementation.

## Knob or constant

Wire-coupled and universal policy values are kept as constants rather than
run-time knobs so operators cannot misconfigure nodes into incompatible wire
shapes or unsafe behavior:

- **Knob:** varies with machine class and does not change wire layout (pool
  size, windows, grants, per-peer caps, ring depths).
- **Constant:** identical on every machine class or fixed by the wire (unit
  size, repair step, watermark percentages, blackhole limits).

Rules:

- `Limits::validate()` runs inside `set_limits` and panics on inconsistent
  values so misconfigurations fail closed at startup.
- Loading from disk is the host application's responsibility. Loaders must
  reject unknown keys.
- Precedence is built-in default, machine-class profile, config file, then
  per-node overrides.
- Effective values and counters are exposed via `Session::limits`,
  `flow_outstanding`, `flow_bytes_outstanding`, `refused`, `dropped`,
  `unknown_stream_acks`, `tracked_peers`, and `is_blackholed`.

### Validation rules

`validate()` rejects:

- `pool_bytes == 0` or `pool_bytes < SLOT_BYTES_BLK + SLOT_BYTES_LAT` (must
  hold at least one bulk slot and one small slot).
- `pool_bytes < 8 * peer_floor_bytes` (must fund eight peer floors).
- `peer_floor_bytes > peer_ceiling_num * pool_bytes / peer_ceiling_den` (a
  reserved floor cannot exceed the contested ceiling).
- `grant_bytes_max < UNIT_BYTES * GRANT_MIN_UNITS` (a grant must cover at
  least one whole unit).
- `window_bytes_blk < FRAME_BYTES_MAX + 72` (must carry at least one bulk
  fragment at the wire cap).
- `rx_buffers` outside `16..=4096` or `tx_slots` outside `1..=1024`.

No rule ties `grant_bytes_max` to `window_bytes_blk`: the window is the
server's pacing budget across all streams, while the grant is a per-stream
client setting.

## The flow window: `Budget`

The flow window bounds both frame count and byte count because a single frame
can be as large as the bearer's `max_packet` rather than the nominal
`frame_size`. Counting frames alone undercounts the window by up to
`max_packet / frame_size`.

| Field | Unit | `Budget::new(frames, size)` | What it bounds |
| --- | --- | --- | --- |
| `max_unacked_frames` | frames | first argument | Frames (datagrams) in flight on the flow. |
| `frame_size` | bytes | second argument | Nominal frame size (accounting unit). |
| `max_bytes` | bytes | `max_unacked_frames * frame_size` | Sum of in-flight datagram lengths, headers included. Override with `Budget::with_max_bytes`. |

Every credit-charged send charges its real datagram length and returns it when
released. Small replies and ACKs are numbering-only. A datagram exceeding
`max_bytes` returns `SubmitError::OverBudget`; a full window returns
`SubmitError::NoCredit`.

## Session limits: `Limits`

### Per peer

| Field | Unit | Default | Range | Protects |
| --- | --- | --- | --- | --- |
| `peer_ceiling_num` | numerator | 1 | `1..=peer_ceiling_den` | Contested share of `pool_bytes` held by one peer when another peer also holds frames. |
| `peer_ceiling_den` | denominator | 4 | `>= 1` | Scale of the contested ceiling fraction. |
| `peer_max_streams` | count | 64 | `>= 1` | Concurrent streaming RPCs per peer. Excess streams return `RESOURCE_EXHAUSTED` (0x0FF3). |
| `peer_max_pending` | count | 64 | `>= 1` | Deferred requests one peer may pin. Excess requests return `RESOURCE_EXHAUSTED`. |
| `max_outstanding_smalls` | count | 32 | `>= 1` | Hard ceiling on un-replied small requests per session. Sizes the dedup ring. |
| `max_tracked_peers` | peers | 16384 | `>= 1` | Per-peer state table bound. Evicts the least-active idle peer; drops new peers if all hold state. |
| `pool_bytes` | bytes | 1 GiB | `>= SLOT_BYTES_BLK + SLOT_BYTES_LAT` | Total frame-pool RAM. Slots commit on first use and account real datagram length. |
| `grant_bytes_max` | bytes | 16 MiB | `>= UNIT_BYTES * GRANT_MIN_UNITS` | Client memory for one stream's outstanding units. Re-granted once half is delivered. |
| `window_bytes_blk` | bytes | 16 MiB | `>= FRAME_BYTES_MAX + 72` | Server bulk window: sent-but-unreleased streaming fragment bytes across all streams. Separate from the latency window. |
| `peer_floor_bytes` | bytes | 2 MiB | `pool >= 8 * floor`, `floor <= ceiling` | Reserved pool share per peer. Peers under their floor keep admitting at the pause watermark. |
| `rx_buffers` | count | 256 | `16..=4096` | Bearer RX provided-buffer ring depth. On `BatchIoUring::bind_for_path`, acts as a floor scaled up to fit the path MTU and legal in-flight window. |
| `tx_slots` | count | 64 | `1..=1024` | Bearer TX pipeline depth (in-flight kernel send runs, each carrying a GSO run). |
| `assembly_bytes_per_peer` | bytes | 16 MiB | `>= 0` (0 = unlimited) | Per-peer cap on fragmented-request assembly bytes. Over-cap expires the oldest assembly. |
| `dedup_max_entries_per_peer` | count | 65,536 | `>= 0` (0 = unlimited) | Max live dedup entries per peer (stored replies plus payload-less markers), evicted oldest first. |
| `dedup_bytes_per_peer` | bytes | 64 MiB | `>= 0` (0 = unlimited) | Max reply-body bytes held in a peer's dedup table, evicted oldest first. |

Admission rules:

- **Contested ceiling:** an uncontested peer may use the whole pool. The
  ceiling applies only when a second peer also holds frames. Retransmits
  bypass it so repair does not stall.
- **Dynamic-threshold admission:** the server advertises occupancy plus shared
  free window per peer (design.md, N24). There is no static rate bucket.
  Replays spend nothing.
- **Refusals are recorded:** a refusal must advance the dedup base so later
  sequence numbers do not park indefinitely (sequential-ids.md). Re-sends
  replay the refusal; callers retry under a fresh id.
- **Stream cap timing:** `peer_max_streams` is checked when dispatch observes
  a streaming outcome, bounding outbox memory and preventing data
  transmission.
- **Unknown stream ACKs:** ignored and counted in `unknown_stream_acks`, never
  as errors.

### Dedup and expiry

An entry lives until its request deadline plus `OUTBOX_DEADLINE_GRACE_MS`,
bounded earlier by `dedup_max_entries_per_peer` and `dedup_bytes_per_peer`.
Gate order:

1. Past the request deadline: return `CODE_ID_EXPIRED`.
2. Inside the deadline with a held entry: replay the stored reply.
3. Below the base with nothing held: re-run idempotent operations once;
   refuse non-idempotent operations with `CODE_REPAIR_UNAVAILABLE`.

### Sizing guidance (too small vs too large)

| Knob | Too small | Too large |
| --- | --- | --- |
| `pool_bytes` | Refused by `validate()`, or stalls pump until ACKs arrive; watermarks trip early (`OVERLOADED`). | Reserves more virtual capacity than node RAM (pages commit lazily). |
| `window_bytes_blk` | Pump holds fragments back; 50 ms repair timer drives progress and raises control/data ratio. | More RAM pinned by sent-but-unreleased fragments. |
| `grant_bytes_max` | Constant re-grants stall the stream between round trips. | More client memory per granted unit (up to 1 MiB each). |
| `peer_floor_bytes` | Pause level admits almost everyone, pushing the pool into shrink/shed. | Refused above ceiling; shrinks free pool under multi-peer load. |
| Peer ceiling | Contested peer stalls mid-unit; repair timer paces it. | One peer can starve other clients of pool frames. |

## Constants

Named `pub const` values in `shinkansen::config`. Profiles never override
these.

| Constant | Value | Purpose | Basis |
| --- | --- | --- | --- |
| `OUTBOX_GRACE_MS` | 60 000 | Lifetime for deadline-less queues, parked requests, and deferred entries. | A dead client's bytes should not outlive a minute. |
| `OUTBOX_DEADLINE_GRACE_MS` | 1 000 | Grace past a streamed reply's expired deadline before retiring its outbox. | Streamed replies are never replayed; 1 s covers NTP clock skew while freeing the slot promptly. |
| `OUTBOX_IDLE_MS` | 60 000 | Idle expiry for deadline-less streaming outboxes (since last send, retransmit, or advancing ACK). | Same dead-client bound. |
| `ASSEMBLY_EXPIRY_GRACE_MS` | 1 000 | Grace past header deadline before expiring an incomplete request assembly. | Client drops replies past its deadline anyway. |
| `REPAIR_AGE_BOUND_MS` | 60 000 | Max age for a headerless repairing assembly before fatal conversion. | Prevents a wedged base when no deadline is on record. |
| `LIMIT_REPEAT_MS` | 1 000 | Repeat interval for `LIMIT` frames while a peer is capped below ceiling. | Recovers from a lost `LIMIT` at negligible 1 Hz cost. |
| `PEER_MALFORMED_MIN_PER_S` | 1 000 | Malformed datagrams per second that trigger a peer blackhole. | Hardware size does not change garbage tolerance. |
| `PEER_MALFORMED_PCT` | 1 | Malformed percentage (over >= 10 000 datagrams/s) that triggers a blackhole. | Same policy. |
| `PEER_BLACKHOLE_MS` | 1 000 | Base drop duration for a blackholed peer (doubles per repeat up to 60 s). | Same policy. |
| `UNIT_BYTES` | 1 MiB | Maximum streaming unit body size at every MTU. | Fixed by wire: 64 repair bits x 16 KiB steps = 1 MiB. |
| `FRAME_BYTES_MAX` | 63 KiB | Wire cap on one bulk `DATA` fragment payload (fits UDP 65 507-byte limit with headers). | Wire bound; live frame size derives from path MTU. |
| `FRAME_BYTES_BLK` | `FRAME_BYTES_MAX` | Deprecated alias for `FRAME_BYTES_MAX`; read live size from the session. | Compatibility alias. |
| `PATH_MTU_DEFAULT` | 65 536 | Assumed path MTU when none is discovered (loopback). Override via `SNODE_MTU` or `--mtu`. | Safe default for local tests. |
| `FRAME_BYTES_LAT` | 4 KiB | Max `DATA` payload for a latency-class datagram; sizes `SLOT_BYTES_LAT`. | Every `lat` frame is one slot. |
| `GRANT_MIN_UNITS` | 1 | Minimum grant size in whole units. | Wire unit granularity. |
| `REPAIR_STEP_BYTES` | 16 KiB | Bytes represented by one bit in a 64-bit repair bitmap (`REPORT` / `ASM_REPORT`). | Fixed by wire: 64 x 16 KiB covers 1 MiB. |
| `PUSH_BACKLOG_BYTES` | 4 MiB | Unsent-body backpressure threshold for `drain_push` channels. | Keeps producer memory bounded independently of MTU. |
| `GRANT_AHEAD_NUM` / `GRANT_AHEAD_DEN` | 1 / 2 | Fraction of outstanding grant delivered before the client re-grants. | Liveness rule so the sender does not run dry. |
| `RING_SETUP_RETRY_DELAYS_MS` | 10..250 (1.81 s total) | Retry ladder for transient `ENOMEM` during `io_uring` ring setup. | Bounded startup retry under kernel memory pressure. |
| `UNIT_REPAIR_AFTER_MS` | 50 | Delay before reporting an incomplete unit's repair bitmap. | Conservative default until RTT sampling lands. |
| `REPAIR_BACKOFF_MAX_SHIFT` | 6 | Shift cap for repeated-report and repeat-suppression backoff ladders. | Prevents unbounded shift arithmetic; capped by PTO ceiling. |
| `WATERMARK_PAUSE_PERCENT` / `WATERMARK_SHRINK_PERCENT` / `WATERMARK_SHED_PERCENT` / `WATERMARK_RESUME_PERCENT` | 70 / 85 / 95 / 50 | Pool watermark thresholds with hysteresis: pause (70%), shrink (85%), shed (95%), resume (< 50%). | Overload policy, not hardware. |
| `SOCKET_BUFFER_BYTES` | 4 MiB | Requested `SO_RCVBUF`/`SO_SNDBUF` at bind (override with `SNODE_SOCKBUF_BYTES`, 64 KiB..=256 MiB). | Deeper queues worsen stall recovery without clean-run gain. |
| `DEDUP_MAX_ENTRIES_PER_PEER` | 65 536 | Default per-peer dedup entry budget. | Bounds retention at high op rates. |
| `DEDUP_BYTES_PER_PEER` | 64 MiB | Default per-peer dedup reply-body byte budget. | Bounds stored reply bytes. |

## Server flags: the read-side CRC gate

Writes always checksum every record. One flag controls whether reads
re-verify that payload checksum off disk (`verify_on_read`), printed on the
ready line as `verify_read_crc`.

| Flag | Default | Effect | Cost |
| --- | --- | --- | --- |
| `--no-verify-read-crc` / `--verify-read-crc` (env: `SNODE_VERIFY_READ_CRC`) | on | Disables payload CRC verification on read only; write checksums and header checks stay on. | ~1.66 us per 64 KiB read (~8% of one lane thread). |

Without read-side verification, corruption after write is only detected by
offline `snode-fsck`.

## Error codes and submit errors

| Where | Value | Meaning |
| --- | --- | --- |
| Reply code `OVERLOADED` | 0x0FF2 | Peer or pool overload; retry later. |
| Reply code `RESOURCE_EXHAUSTED` | 0x0FF3 | Peer exceeded `peer_max_streams` or `peer_max_pending`. |
| Reply code `TOO_LARGE` | 0x0FF4 | Streaming body exceeded `UNIT_BYTES`. |
| Reply code `CODE_REPAIR_UNAVAILABLE` | 0x0FF5 | Requested unit or completed stream is no longer retained. |
| `SubmitError::NoCredit` | local | Flow window full in frames or bytes (transient). |
| `SubmitError::OverBudget` | local | Single datagram exceeds `Budget::max_bytes` (misconfigured). |
| `SubmitError::TooLarge` | local | Single datagram exceeds bearer `max_packet`. |

## What happens at each cap

| Limit | Trigger | What the client sees |
| --- | --- | --- |
| `peer_max_streams` | New stream from peer at cap | `RESOURCE_EXHAUSTED` (0x0FF3); existing streams untouched. |
| `peer_max_pending` | Deferred table full for peer | `RESOURCE_EXHAUSTED` (0x0FF3). |
| `pool_bytes` watermarks | Fill crosses 70% / 85% / 95% | Pause: `OVERLOADED` for peers over floor. Shrink: no new streams. Shed: active bulk streams end with `OVERLOADED`. |
| `window_bytes_blk` | Fragment would exceed bulk window | Pump holds fragment back; repair timer paces it. |
| `grant_bytes_max` | Fragment past client's grant | Client drops fragment until half-delivery re-grant. |
| `max_tracked_peers` | Table full of active peers | Drops new peer's datagrams at the door and counts them. |
| Malformed thresholds | Bad rate over threshold | Peer blackholed at the door (1 s base, doubling to 60 s). |
| Report past retention | `REPORT` names released unit | Stream ends with `CODE_REPAIR_UNAVAILABLE` (0x0FF5). |
| Replay of finished stream | No retained frames remain | `CODE_REPAIR_UNAVAILABLE` (0x0FF5). |
| Streaming body > `UNIT_BYTES` | `offset + size > UNIT_BYTES` | `TOO_LARGE` (0x0FF4). |
| Flow window (`Budget`) | No frame or byte credit | `SubmitError::NoCredit`. |
| Flow window (`Budget`) | Datagram > `max_bytes` | `SubmitError::OverBudget`. |
| Bearer `max_packet` | Datagram > `max_packet` | `SubmitError::TooLarge`. |

## Semantics kept by the model

The Quint specifications (`models/shinkansen`) verify two properties these
knobs depend on:

- **Byte budget:** `bytes_within_budget` and `bytes_match_frames`.
- **Admission:** `refuse_request` guards against overload and existing
  replies; `refused_not_answered`, `answers_match_replies`, and
  `answered_requests_known` hold with refusals enabled.

Where the implementation is stricter: small replies are numbering-only (no
credit charged), and retransmits replace frame numbers in place without
allocating a second copy.

## Machine classes

Profiles set only hardware-scaled knobs, never constants.
`Limits::default()` equals `Limits::for_profile(Profile::Storage100G)`.
`Profile::Custom` starts from defaults and is still checked by `validate()`.

| Profile | For | `pool_bytes` | `window_bytes_blk` | `grant_bytes_max` | `peer_floor_bytes` | Contested ceiling | `peer_max_streams` |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `Client` | SDK hosts (10-25 G) | 128 MiB | 4 MiB | 4 MiB | 1 MiB | 1/1 | 16 |
| `Edge` | Small nodes, VMs (10 G) | 256 MiB | 4 MiB | 4 MiB | 1 MiB | 1/2 | 32 |
| `Storage100G` | Storage nodes (2 x 100 G) | 1 GiB | 16 MiB | 16 MiB | 2 MiB | 1/4 | 64 |
| `Storage400G` | Dense storage (400 G) | 4 GiB | 64 MiB | 64 MiB | 2 MiB | 1/10 | 64 |
| `Custom` | Override by hand | defaults | defaults | defaults | defaults | defaults | defaults |

### Sizing recipe

1. `window_bytes_blk`: next power of two >= `2 * flow_share_rate * rtt`.
2. `pool_bytes`: `64 * window_bytes_blk`, capped at 10% of RAM.
3. Latency window (`Budget`): comfortably above one RTT of expected small-RPC
   concurrency.
4. `peer_floor_bytes`: approximately `2 *` small-RPC window. Contested ceiling:
   `1 / expected_busy_peers`.
5. `peer_max_streams`: sized to what node cores can serve, not NIC line rate.

## Worked example

```rust
use shinkansen::config::{Limits, Profile};
use shinkansen::client::Session;
use shinkansen::transport::Budget;

let mut session = Session::server(
    bearer,
    Budget::new(64, 65536).with_max_bytes(4 << 20),
);
session.set_limits(Limits {
    max_outstanding_smalls: 4096,
    ..Limits::for_profile(Profile::Storage400G)
});
```

## Benchmark gates

`shinkansen/examples/bench_stream.rs` asserts after each sweep:

- Server `datagram_clones()` delta is 0 (no retransmit copy).
- Client `acks_sent()` delta is 0 (bulk sends no per-frame ACK).
- For `64x1MiB` with `window_bytes_blk >= 8 MiB`, `control/data < 0.02`.

`tests/alloc.rs` pins 68 allocations for the measured 4-message stream (run
with `-- --test-threads=1` because the counter is per process).
Allocation-free streaming is deferred until pooled-receive transports
(`io_uring`, `AF_XDP`) justify the rework.

## See Also

- [design.md](design.md) (section N20)
- [protocol.md](protocol.md)
- [sequential-ids.md](sequential-ids.md)
- [models.md](models.md)
