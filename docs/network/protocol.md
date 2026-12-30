# The Shinkansen wire protocol

This document is the normative specification for the Shinkansen wire
format: datagram headers, frame layouts, RPC headers, sessions,
deduplication and replay, small and streaming RPC exchanges, flow
control, and failure behavior.

The Rust implementation is authoritative for every byte layout, length,
and bound. If this document and the source code disagree, the source
code governs.

Related manuals:
- [design.md](design.md), N3 through N24, for architecture and sizing.
- [config.md](config.md) for knob defaults, ranges, and constants.
- [client.md](client.md) for the layered client design.
- [sequential-ids.md](sequential-ids.md) for request identifier
  allocation and the per-session deduplication window.
- [models.md](models.md) for the Quint models checking these rules.
- [simulator.md](simulator.md) for deterministic loss and stall
  testing.
- [af-xdp.md](af-xdp.md) for the AF_XDP bearer.
- [../reactor/reactor.md](../reactor/reactor.md) and
  [../reactor/coroutines.md](../reactor/coroutines.md) for the reactor
  and two-tier task model.

The protocol enforces the following properties:
- Ordered delivery within each stream.
- No cross-stream head-of-line blocking.
- Credit conservation in frames and bytes.
- Single-owner slots (the slot rule).
- At-most-once execution per request identifier.
- Exactly-once delivery of every message.
- Session isolation across peer restarts.

## 1. Scope and vocabulary

All integers on the wire are **little-endian**.

| Term | Definition |
| --- | --- |
| **datagram** | Transport unit over UDP: a fixed 36-byte header followed by one frame body. |
| **frame** | Typed body inside a datagram, identified by the header `type` byte. |
| **fragment** | One piece of a streaming unit carried in a single bulk `DATA` frame. Sized to the session's negotiated frame size so it never exceeds the path MTU. |
| **unit** | One reply message, up to 1 MiB (`UNIT_BYTES`). "Unit" is the streaming layer's term; "message" is the delivery layer's term. |
| **stream** | One RPC. Every stream uses wire stream ID `1`; concurrent streams from a client are distinguished by `request_id`. |

**Traffic classes.** The header `class` byte separates
latency-sensitive traffic from bulk data so that a large streaming
reply never queues ahead of a small RPC or control frame. Over a dual
bearer, each class uses its own socket and the latency socket is
drained first.

| Class | Value | Purpose | Frame size limit |
| --- | --- | --- | --- |
| `lat` | 0 | Requests, small replies, and control frames (`ACK`, `GRANT`, `REPORT`, `LIMIT`, `HELLO`, `PING`, `PONG`). | 4 KiB (`FRAME_BYTES_LAT`) |
| `blk` | 1 | Streaming reply fragments and fragmented streaming request payloads. | Negotiated per session, up to 63 KiB (`FRAME_BYTES_MAX`) |

**Bulk-flow control frames:**
- **GRANT** (client to server): authorizes a range of streaming units,
  reports the released frontier (highest unit passed to the
  application), and optionally piggybacks step bitmaps. A `GRANT` with
  `n_units == 0` is a pure release carrying only the frontier.
- **REPORT** (client to server): carries per-unit 64-bit step bitmaps
  (section 8.5). `REPORT` and piggybacked `GRANT` bitmaps are the only
  acknowledgements and repair requests for the bulk class.

## 2. Datagram shape

Every datagram starts with a fixed 36-byte header. Receivers validate
magic, version, length, and header CRC in O(1) time before parsing any
frame body. Fixed offsets avoid branching on the receive path:
`packet_number` occupies bytes `24..32`, and `header_crc32c` occupies
bytes `32..36`.

```mermaid
packet-beta
0-31: "magic (SK\\0\\0)"
32-39: "ver (2)"
40-47: "type"
48-63: "flags (0)"
64-95: "length (total bytes)"
96-103: "class"
104-111: "hlen (0)"
112-127: "reserved (0)"
128-191: "session_id (u64)"
192-255: "packet_number (u64)"
256-287: "header_crc32c (u32)"
```

| Field | Size | Meaning |
| --- | --- | --- |
| `magic` | 4 | Literal `"SK\0\0"`. Any other value is dropped in O(1). |
| `ver` | 1 | Wire version. Only version `2` is accepted. Any other version fails header validation before parsing the frame. On the client handshake path, this emits `Event::HandshakeFailed { VersionMismatch }` once and stops retrying (section 5). |
| `type` | 1 | Frame type (section 3). |
| `flags` | 2 | Always `0` in v2. No header flags are defined. |
| `length` | 4 | Total datagram length in bytes, including the 36-byte header. Datagrams shorter than 36 bytes or mismatching the received buffer length are rejected. |
| `class` | 1 | `0` = `lat`, `1` = `blk`. Lets a receiver detect misrouted packets and lets dual bearers route by class. |
| `hlen` | 1 | Always `0` (header is fixed). |
| `reserved` | 2 | Always `0`. |
| `session_id` | 8 | Server-assigned at `HELLO_ACK` (section 5); `0` means unassigned. Routing hint only, not an admission gate: servers scope requests by `(peer, session, seq)` and clients match replies by `request_id`. |
| `packet_number` | 8 | Strictly monotonic per flow, never reused within a session. Compared serially (RFC 1982 style): `a < b` when wrapping distance `b - a` is in `(0, 2^63)`. |
| `header_crc32c` | 4 | CRC-32C over the 36-byte header with this field zeroed. Always computed and always checked. |

**Frame-size negotiation.** Bulk frame size is negotiated per session
so that datagrams do not exceed the path MTU or trigger IP
fragmentation, which multiplies loss and breaks single-frame accounting:

- During the handshake, `HELLO` advertises the client's preferred
  payload size: `min(63 KiB, mtu - 92)`, bounded to `1024..=64512`.
- `HELLO_ACK` responds with the smaller of the two offers within the
  same bounds.
- Both endpoints fragment every bulk frame at the negotiated size.
- The 92-byte headroom accounts for IP, UDP, and Shinkansen headers.
- Typical values are `64512` on loopback (MTU 65536), `8908` at MTU
  9000, and `1408` at MTU 1500.
- `63 KiB` (`FRAME_BYTES_MAX`) is the wire cap. The live value comes
  from `Session::set_path_mtu` or bearer path-MTU discovery.
- The latency class always uses `FRAME_BYTES_LAT` (4 KiB).

**Units stay constant at 1 MiB (`UNIT_BYTES`).** A full unit spans as
many fragments as the negotiated frame size implies: 17 on loopback,
118 at MTU 9000, and 745 at MTU 1500.

**Malformed datagrams are dropped before frame parsing.** Drop triggers
are:
- Length != 36-byte header + valid declared length.
- Wrong `magic`.
- Wrong `ver` (not `2`).
- Header CRC-32C mismatch.
- Unknown frame types (dropped silently).

## 3. Frame types

Each datagram carries exactly one frame, identified by the header
`type` byte. Types `0..=15` are assigned (type `5` is reserved).

| Type | Name | Body length (bytes) | Default path usage |
| --- | --- | --- | --- |
| 0 | HELLO | 34 | Handshake (client to server) |
| 1 | HELLO_ACK | 53 | Handshake (server to client) |
| 2 | DATA | `17 + payload` | Requests, small replies, streaming fragments |
| 3 | ACK | `21 + 2 x count` | Codec only; server validates and ignores |
| 4 | GRANT | `24 + 8 x rpt_count` | Client to server: window, frontier, bitmaps |
| 5 | (reserved) | none | Dropped silently |
| 6 | PING | 8 | Codec only; no caller |
| 7 | PONG | 8 | Codec only; no caller |
| 8 | FIN | 4 | Codec only; no caller |
| 9 | RESET_STREAM | 4 | Codec only; no caller |
| 10 | GOODBYE | no codec | Reserved |
| 11 | STATELESS_RESET | no codec | Reserved |
| 12 | REPORT | `9 + 12 x count` | Client to server: step bitmaps for repair/ack |
| 13 | RESEND | 32 | Client to server: replay stored single replies |
| 14 | LIMIT | 8 | Server to client: advertised latency outstanding cap |
| 15 | ASM_REPORT | 16 | Server to client: fragmented request assembly bitmap |

Every arriving frame is validated before modifying any state. A
malformed frame is counted and dropped.

### DATA (type 2)

```mermaid
packet-beta
0-31: "stream_id (u32)"
32-63: "message_seq (u32)"
64-95: "offset (u32)"
96-127: "size (u32)"
128-135: "flags (u8)"
```

Followed by `size` payload bytes.

| Field | Meaning |
| --- | --- |
| `stream_id` | Odd IDs are client-opened; even IDs are server-opened. Default path is answer-only: replies echo the request's stream ID (`1`). |
| `message_seq` | 1-based message index within the stream. Every fragment of a single streaming unit carries the same `message_seq`. |
| `offset` | Byte offset of this fragment's body inside the unit's body (after the 11-byte reply header). Always `0` for single-frame messages. |
| `size` | Payload bytes in this frame, including the RPC or reply header. |
| `flags` | Bit `1` = `FIRST`, bit `2` = `LAST`, bit `4` = `UNIT_END`. |

Every reply fragment carries the 11-byte reply header containing
`request_id`. This allows the receiver to route any fragment directly
to its stream without per-packet state. The `status` and `code` fields
are read from the `FIRST` fragment only.

Flag combinations:
- Requests (small or streaming): `FIRST | LAST`.
- Small replies (one-fragment unit): `FIRST | UNIT_END | LAST`.
- Streaming reply units: `FIRST` on the first fragment, `UNIT_END` on
  the last fragment of every unit, and `LAST` only on the final
  fragment of the stream's final unit (always paired with `UNIT_END`).

Malformed cases (counted and dropped before any state change):
- `offset` + body length exceeds `UNIT_BYTES` (1 MiB).
- `FIRST` is set with `offset != 0`.
- `LAST` is set without `UNIT_END`.

### ACK (type 3)

```
  request id (8)   credits (4)   largest (8)   count (1)
  (gap, run) x count            gap >= 0, run >= 1, each a single byte
```

`ACK` encodes packet numbers as `(gap, run)` byte pairs walking
downward from `largest`. The first pair has `gap = 0`. Each pair
acknowledges `run` consecutive packets below a hole of `gap`
unacknowledged packets. `credits` equals the total acknowledged run
length.

On the default path, no session sends `ACK` frames. For small RPCs, the
reply itself acknowledges the request packet. For bulk streams,
`REPORT` and `GRANT` step bitmaps are the only acknowledgements. On a
server, an arriving `ACK` is validated; if valid, it is counted as
ignored and releases no state.

Malformed cases:
- Body length != `21 + 2 x count`.
- Any `run == 0`.

### GRANT (type 4)

`GRANT` combines the unit window, the released frontier, and optional
step bitmaps in one frame. This reduces reverse-path traffic by
allowing a single message to authorize new units, release delivered
units, and acknowledge received steps.

```mermaid
packet-beta
0-63: "request_id (u64)"
64-95: "first_unit (u32)"
96-111: "n_units (u16)"
112-119: "kind (u8)"
120-151: "rpt_first_unit (u32)"
152-159: "rpt_count (u8)"
160-191: "released_to (u32)"
```

Followed by `rpt_count` x 8-byte `u64` step bitmaps, contiguous from
`rpt_first_unit`.

| Field | Meaning |
| --- | --- |
| `request_id` | Scopes the grant to one streaming RPC. |
| `first_unit`, `n_units` | Authorizes the server to send units `first_unit .. first_unit + n_units`. `n_units == 0` is a valid pure release carrying only `released_to` (senders set `first_unit = released_to + 1`). |
| `kind` | `0` = UDP (unit count; engine places frames). `1` is reserved for RDMA explicit slots. |
| `rpt_first_unit`, `rpt_count` | Contiguous run of `0..=64` piggybacked step bitmaps. Bitmap `i` describes unit `rpt_first_unit + i`. Bit `k` set means all bytes of 16 KiB step `k` (`REPAIR_STEP_BYTES`) have arrived. |
| `released_to` | Highest unit delivered to the application (`0` = none yet). The server frees every unit at or below this frontier. It never retreats. |

Malformed cases:
- Body length != `24 + 8 x rpt_count`.
- `kind > 1`.
- `rpt_count > 64`.
- `rpt_first_unit + rpt_count` overflows `u32`.

### Type 5 (reserved)

Type 5 is permanently reserved and never reused. A datagram of type 5
is dropped silently as an unknown frame type.

### REPORT (type 12)

```mermaid
packet-beta
0-63: "request_id (u64)"
64-71: "count (u8)"
```

Followed by `count` entries (`1..=32`), each `(unit_seq: u32, bitmap: u64)`
(12 bytes per entry).

Each step bitmap serves as both an acknowledgement and a repair request:

- A **SET** bit frees the server's pooled frames lying wholly inside
  that 16 KiB step because the client holds all bytes of the step.
- A **CLEAR** bit requests retransmission of the already-sent pieces
  for that step.

Clients transmit `REPORT` on the latency class when the repair timer
fires:
- Head unit incomplete after `UNIT_REPAIR_AFTER_MS` (50 ms) since its
  first fragment arrived.
- Head unit silent for `UNIT_REPAIR_AFTER_MS` (sent with an empty
  bitmap).
- Up to 32 additional entries covering units heard since the previous
  report.

If a client reports a clear bit for a unit at or below the server's
`released_to` frontier, the server refuses repair and terminates the
stream with `CODE_REPAIR_UNAVAILABLE` (`0x0FF5`) as that unit's single
fragment.

Malformed cases:
- `count == 0` or `count > 32`.
- Body length != `9 + 12 x count`.

### PING / PONG (types 6 and 7)

```
  nonce (8)
```

Reserved for RTT measurement and keepalives. Codecs exist; no caller
sends them.

### HELLO (type 0)

```mermaid
packet-beta
0-63: "nonce (u64)"
64-79: "versions (u16)"
80-143: "features (u64)"
144-175: "max_message (u32)"
176-207: "frame_size (u32)"
208-271: "time (u64)"
```

| Field | Meaning |
| --- | --- |
| `nonce` | Fresh 64-bit random value identifying this handshake attempt. |
| `versions` | Supported wire version bitmask. Must be nonzero and contain the bit for version `2`; otherwise rejected with no fallback. |
| `features` | Feature bitmask offered by the client. |
| `max_message` | Sender's maximum message size in bytes. |
| `frame_size` | Client's preferred bulk payload size, `min(63 KiB, mtu - 92)`, in `1024..=64512`. |
| `time` | Sender's clock timestamp. |

The exact body length is 34 bytes. Any other length or out-of-range
`frame_size` is malformed.

### HELLO_ACK (type 1)

```mermaid
packet-beta
0-63: "session_id (u64)"
64-71: "version (2)"
72-135: "features (u64)"
136-199: "initial_packet_number (u64)"
200-263: "time (u64)"
264-391: "reset_token (u128)"
392-423: "frame_size (u32)"
```

| Field | Meaning |
| --- | --- |
| `session_id` | Server-assigned 64-bit session ID (starts at `1`; `0` is unassigned). |
| `version` | Chosen wire version. Must be `2`. |
| `features` | Intersection of client and server feature bitmasks. |
| `initial_packet_number` | Server's starting packet number. |
| `time` | Server's clock timestamp. |
| `reset_token` | 128-bit token reserved for stateless resets. |
| `frame_size` | Negotiated bulk frame size: `min(client_offer, server_offer)`. |

The exact body length is 53 bytes. Any other length or `version != 2`
is malformed.

### RESEND (type 13)

```mermaid
packet-beta
0-63: "request_id (u64)"
64-127: "have_packet (u64)"
128-191: "first_packet (u64)"
192-255: "last_packet (u64)"
```

Client-to-server resend request for the latency class (32 bytes fixed).
It replays stored single replies only; streamed replies use `REPORT`
and resume (section 8.5). `have_packet` is the largest reply packet
already seen (`0` = none). `[first_packet, last_packet]` is the
inclusive resend window.

### ASM_REPORT (type 15)

```mermaid
packet-beta
0-63: "request_id (u64)"
64-127: "bitmap (u64)"
```

Server-to-client assembly coverage report for fragmented streaming
requests (16 bytes fixed). Bit `k` set means the server holds all bytes
of 16 KiB step `k` (`REPAIR_STEP_BYTES`).

### FIN / RESET_STREAM

```
  stream id (4)
```

`FIN` (type 8) marks the end of a stream. `RESET_STREAM` (type 9)
aborts a stream so the receiver frees its frames and returns credits.
Both carry a 4-byte body and have codecs, but neither is sent on the
default wire path. RPC cancellation uses `RESET_STREAM` semantics at
the caller level.

### GOODBYE / STATELESS_RESET

Types `10` and `11` are reserved type numbers with no codec and no
caller. They decode to nothing and encode an empty body.

### DEADLINE and CANCEL

The caller supplies a single monotonic clock: `deadline_ms` is written
as `now + relative_deadline`, and expiry checks compare against the
`now_ms` passed into each poll. The session never reads a wall clock.

When a deadline expires:
- The engine emits `TimedOut` locally without sending any packet.
- The in-flight entry and its packet credit are released.
- Any late reply is dropped silently.

Explicit caller cancellation follows the same path. Because the server
deduplicates by `(peer, request_id)`, reissuing a cancelled request
with the same identifier replays the original reply instead of
re-executing the handler.

## 4. The RPC surface

Each RPC is one stream. Messages are passed to the application once, in
order, and only when complete.

**Request header (64 bytes):**

```mermaid
packet-beta
0-7: "op (u8)"
8-15: "flags (u8)"
16-31: "reserved (0)"
32-95: "tenant (u64)"
96-159: "epoch (u64)"
160-223: "request_id (u64)"
224-287: "request_id_reserved (0)"
288-351: "deadline_ms (u64)"
352-383: "length (u32)"
384-511: "digest / resume_point (16B)"
```

| Field | Meaning |
| --- | --- |
| `op` | `Small = 1`, `Streaming = 2`, `Staged = 3` (reserved, not built), application tags `>= 0x80`. |
| `flags` | Bit `0`: echo. Bit `1`: reply expected. Bit `2`: `FLAG_IDEMPOTENT` (`0x04`). Bit `3`: `FLAG_IMPLICIT_GRANT` (`0x08`). |
| `request_id` | Sequential ID: high 32 bits = session, low 32 bits = per-session seq (sequential-ids.md). Bytes `28..36` are reserved zero. |
| `deadline_ms` | Absolute deadline in ms (`0` = none). |
| `length` | Payload byte length. |
| `digest / resume_point` | First 8 bytes = `u64` LE count of delivered units on a retransmitted streaming request. Zero on initial requests and small requests. |

**Reply header (11 bytes, carried on every DATA fragment):**

```mermaid
packet-beta
0-7: "status (u8)"
8-23: "code (u16)"
24-87: "request_id (u64)"
```

| Field | Meaning |
| --- | --- |
| `status` | `0` = Ok, `1` = Error, `2` = UnknownOp. |
| `code` | Numeric error code (`0xFFFF` = unknown op or empty stream). |
| `request_id` | Echoed from the request. Reply body starts at byte 11. |

**RPC operations:**
- **Small:** one request, one reply.
- **Streaming:** one request, a credited stream of reply units. A
  request larger than one datagram is fragmented client-side on `blk`
  and reassembled server-side before dispatch.
- **Staged:** reserved operation tag for independent idempotent
  messages on separate streams (not built).

**Status and error codes:**

| Status | Code | Meaning |
| --- | --- | --- |
| `0` Ok | -- | Normal reply. |
| `1` Error | `0x0FF0` | `DECODE`: payload failed to parse in the typed layer. |
| `1` Error | `0x0FF1` | `HANDLER`: handler returned an error. |
| `1` Error | `0x0FF2` | `OVERLOADED`: pool under pressure. Recorded; re-sends replay it (retry with a fresh ID). |
| `1` Error | `0x0FF3` | `RESOURCE_EXHAUSTED`: peer stream or pending cap reached. Recorded like every other answer. |
| `1` Error | `0x0FF4` | `TOO_LARGE`: reply unit exceeds 1 MiB, or fragmented request exceeds 1 MiB + header. Refused whole. |
| `1` Error | `0x0FF5` | `REPAIR_UNAVAILABLE`: client reported a clear step at or below `released_to`, or a non-idempotent request inside its deadline is no longer retained. Never re-runs; re-submit with a fresh ID. |
| `1` Error | `0x0FF6` | `ID_EXPIRED`: request is past `deadline_ms` + skew grace. Never re-runs; re-submit with a fresh ID. |
| `1` Error | `0x0FF7` | `ID_AHEAD`: request ID is at or past `base + window`. Refused immediately, not parked. |
| `2` UnknownOp | `0xFFFF` | No handler registered for this op. `request_id` echoes back. |
| `1` Error | `0xFFFF` | Empty stream: handler produced no messages. Refused as the stream's single unit. |

## 5. Sessions

Clients initiate a session with a random nonce so that a retransmitted
`HELLO` is answered idempotently with the same `session_id`. A
restarted peer generates a fresh nonce and receives a distinct session
whose deduplication window is isolated from the previous session.

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Server
    Note over C: First poll (unassigned)
    C->>S: HELLO (nonce, versions=2, frame_size_c)
    alt Wire version != 2
        S-->>C: drop (or different ver header)
        Note over C: Event::HandshakeFailed { VersionMismatch }
    else Valid HELLO
        Note over S: Allocate session_id by (peer, nonce)<br/>frame_size = min(frame_size_c, frame_size_s)
        S-->>C: HELLO_ACK (session_id, ver=2, frame_size, reset_token)
        Note over C,S: Both sides cut frames at negotiated frame_size
    end
```

Handshake behavior:
- On its first poll, an unassigned client sends `HELLO` and retries
  with the same nonce every 100 ms until `HELLO_ACK` arrives.
- Submits attempted before assignment fail locally with
  `SubmitError::Handshake` without minting a request identifier.
- The server allocates session identifiers starting at `1` (`0` is
  unassigned), keyed by `(peer, nonce)`.
- A `HELLO` whose version mask lacks version `2` is dropped as
  malformed with no fallback.
- A header with `ver != 2` fails header validation on the client and
  terminates the handshake with a single
  `Event::HandshakeFailed { VersionMismatch }`.
- The header `session_id` is routing metadata, not admission control.
  A single server session serves all peers' sub-sessions, keyed by
  `(peer, session)`.
- Exhausting a session's sequence space (`2^32 - 1`) resets the client
  to unassigned. The next submit triggers a new `HELLO` while in-flight
  requests on the old session finish normally.

**Bounded peer table.** Per-peer state (windows, blackholes, and
limits) resides in a table bounded by `max_tracked_peers` (default
4096). When full, the server evicts the least-recently-active peer
holding no resources. If all tracked peers hold state, datagrams from
new peers are dropped and counted.

**Per-peer limits** (defaults below; full tables appear in
[config.md](config.md)):
- `peer_max_streams` (64): concurrent streaming RPCs per peer. Excess
  requests are refused with `RESOURCE_EXHAUSTED` (`0x0FF3`).
- `peer_max_pending` (64): deferred requests per peer. Excess requests
  are refused with `RESOURCE_EXHAUSTED`.
- **Dynamic-threshold admission** ([design.md](design.md), N24): the
  server advertises `occupied + shared free` per peer via `LIMIT`
  frames. Clients past their advertised cap park locally (`NoCredit`)
  without placing traffic on the wire.
- `peer_ceiling_num` / `peer_ceiling_den` (1/4): contested ceiling in
  bytes of held frames as a fraction of `pool_bytes`. An uncontested
  peer may use the whole pool. Retransmissions bypass this gate.
- `pool_bytes` (1 GiB): total frame pool budget.
- `dedup_max_entries` (4096): deduplication table entry cap; oldest
  entries are evicted first.
- `grant_bytes_max` (16 MiB): maximum outstanding units per stream, in
  bytes (always at least one unit).
- `window_bytes_blk` (16 MiB): bulk class window across all streams for
  sent-but-unreleased fragments.
- `peer_floor_bytes` (2 MiB): reserved per-peer share respected at the
  pause watermark.
- `max_tracked_peers` (4096): maximum tracked peers.

**Garbage-threshold blackhole (constant).** A peer sending `>= 1000`
malformed datagrams in one second, or `> 1%` malformed after sending
`>= 10000` datagrams in that second, is blackholed for 1000 ms. Each
repeat doubles the penalty up to 60 s. One second without malformed
datagrams resets the penalty to the base value.

## 6. Dedup and replay

Keying the deduplication table by `(peer, session)` prevents two
clients from colliding on the same request identifier. Sequential
identifiers (session in the high 32 bits, sequence number in the low
32 bits) allow the window base to advance over the contiguous admitted
prefix and bound state by deadline and memory budgets
([sequential-ids.md](sequential-ids.md)).

**Decision order at the server gate:**
1. **Deadline check (first):** if past `deadline_ms` + skew grace,
   refuse with `CODE_ID_EXPIRED` (`0x0FF6`) regardless of table state.
2. **Held entry:** replay the stored reply for both idempotent and
   non-idempotent requests without re-running the handler. A
   payload-less streamed marker re-runs only if the operation is
   idempotent.
3. **Below window base, no entry held, inside deadline:**
   - Idempotent operation: re-run.
   - Non-idempotent operation: refuse with `CODE_REPAIR_UNAVAILABLE`
     (`0x0FF5`). Never execute twice.
4. **At or past `base + WINDOW`:** refuse immediately with `ID_AHEAD`
   (`0x0FF7`).
5. **Ahead of head inside window:** park behind the gap. Never re-run
   silently.

**Table contents:**
- Small RPCs store the full reply payload.
- Streaming RPCs store only the executed identifier (no payload). Live
  stream frames remain in the outbox and are not duplicated in the
  deduplication table.

**Retention bounds.** An entry is removed at `deadline_ms` +
`OUTBOX_DEADLINE_GRACE_MS`, or earlier when per-peer budgets fill
(oldest first):
- `DEDUP_MAX_ENTRIES_PER_PEER`: 65,536 entries for payload-less
  streamed records.
- `DEDUP_BYTES_PER_PEER`: 64 MiB for payload-bearing small replies.

**Admission runs between lookup and handler.** A new request must pass
per-peer limits. Refusals are recorded in the deduplication table so
the window base can advance past the refused sequence number instead of
parking every successor indefinitely. Resending a refused identifier
replays the refusal; the caller must retry under a fresh identifier.
Requests that hit an existing deduplication entry bypass admission.

**Resuming an in-progress stream.** A retransmitted streaming request
carries the client's delivered unit count in the header `digest` field.
The server frees frames for units at or below that resume point and
re-sends retained units above it from the outbox. Duplicates making no
progress are dropped. Replaying a finished stream returns
`CODE_REPAIR_UNAVAILABLE` (`0x0FF5`).

Outboxes and pending-completion tables are keyed by `(peer,
request_id)` in the same way, isolating peers from each other.

## 7. The small RPC (lat)

```mermaid
sequenceDiagram
    participant CL as Client Lane
    participant CE as Client Engine
    participant SE as Server Engine
    participant SL as Server Lane
    CL->>CE: submit(req)
    CE->>SE: DATA(req), pkt n (class lat)
    SE->>SL: dispatch handler
    SL-->>SE: reply
    SE-->>CE: DATA(reply), pkt m (class lat)
    Note over CE: reply arrival acks pkt n, frees credit
    CE-->>CL: completion
    Note over CL,CE: On deadline: TimedOut, late reply dropped
```

**Request path:**
1. The client charges the flow window before minting `request_id`. If
   the window is full, the submit fails locally without consuming a
   sequence number or leaving a gap in the server's deduplication
   window.
2. It packs the 64-byte RPC header and body into a `DATA` frame, sends
   it with the next packet number, and stores the entry in its
   in-flight table.
3. For streaming requests exceeding one datagram, the client fragments
   the payload on `blk` at the negotiated frame size. The server
   reassembles it before running the gate. On retransmission, the
   client probes with the initial unit; the server responds to
   duplicate fragments with `ASM_REPORT` (type 15), and the client
   re-sends only uncovered 16 KiB steps.
4. The server validates the header, runs the deduplication gate,
   executes the handler once, records the reply, and sends it back on
   the same stream ID and message sequence.

**Completion path.** The client matches replies by `request_id`. A
match completes the RPC and frees the request's packet credit (the
reply acknowledges the request). Deadline expiry emits `TimedOut` and
frees the credit identically.

**Pipelining.** Clients pipeline multiple in-flight requests keyed by
`request_id`. Concurrency is capped by the flow `Budget`, not by the
in-flight table. `on_ack_packet` frees packets individually by number.

**Byte-bounded flow window.** The latency flow enforces both:
- `max_unacked_frames` unacknowledged frames in flight.
- `max_bytes` total datagram bytes in flight (default:
  `max_unacked_frames x frame_size`; configurable via
  `Budget::with_max_bytes`).

A full window fails submit locally with `NoCredit`. A datagram larger
than `max_bytes` fails with `OverBudget`.

**Packet-threshold retransmit.** When an acknowledgement names packet
`n + 3` or later (packet threshold = 3), every unacknowledged packet
below `max_acked - 3` is declared lost. The client re-sends from its
stored payload under a fresh packet number with a recomputed header
CRC. Retransmissions do not reset the deadline. There is no exponential
backoff.

**Time-based resend (PTO).** The packet threshold cannot detect a
stalled acknowledgement frontier (for example, a burst drop filling a
receive buffer). An RFC 9002 PTO timer backs it up using a microsecond
RTT estimator: `srtt + 4 * rttvar + 1 ms ack delay`. The timer doubles
on consecutive fires and uses a 50 ms floor before the first sample
(seeded by the `HELLO` handshake). Sessions without a microsecond clock
derive samples from millisecond poll times scaled by 1000. Duplicates
are safe because of server deduplication.

## 8. The streaming RPC (blk)

A streaming RPC passes each reply message to the application as soon as
it is complete, in stream order. It buffers out-of-order messages until
predecessors arrive, never exposing a gap. The RPC remains open until
the message carrying `LAST` is delivered.

### 8.1 The exchange

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Server
    C->>S: DATA(req, msg 1, FIRST|LAST) [class lat]
    C->>S: GRANT(first=1, n_units, released_to=0) [class lat]
    S-->>C: DATA(reply m1, msg 1, UNIT_END) [class blk]
    S-->>C: DATA(reply m2, msg 2, UNIT_END) [class blk]
    Note over C: StreamChunk(R, m1), StreamChunk(R, m2)
    opt Missing step detected after repair timer
        C->>S: REPORT(unit, step bitmap) [class lat]
        S-->>C: re-sent fragments for clear steps [class blk]
    end
    C->>S: GRANT(re-grant + bitmaps + released_to) [class lat]
    S-->>C: DATA(reply mn, msg n, UNIT_END|LAST) [class blk]
    Note over C: StreamChunk(R, mn), StreamCompleted(R)
    C->>S: GRANT(n_units=0, released_to=n) [class lat]
```

- The request uses the standard 64-byte header (`Op::Streaming`) and
  `FIRST | LAST` flags.
- Each reply message is one unit with sequential `message_seq`
  (`1, 2, 3, ...`).
- Successful units carry status `Ok`. An error mid-stream carries
  status `Error` and is always `LAST`; earlier delivered chunks stand.

### 8.2 Units and fragments

- A unit is at most 1 MiB (`UNIT_BYTES`) at every MTU.
- Fragments are cut to the session's negotiated frame size (section 2),
  up to `FRAME_BYTES_MAX` (63 KiB).
- Full unit fragment counts: 17 on loopback, 118 at MTU 9000, and 745
  at MTU 1500.
- Fragment identity is `(stream, unit, fragment_index)`, where
  `fragment_index = offset / frame_size`.
- Repair bitmaps are always 64 bits over fixed 16 KiB steps
  (`REPAIR_STEP_BYTES`), independent of MTU (section 8.5).
- `UNIT_END` declares the unit's total body size implicitly via
  `offset + body_len`. A total of `0` is a valid empty unit that
  completes on arrival.
- Reply bodies exceeding 1 MiB are refused whole with `TOO_LARGE`
  (`0x0FF4`).

Malformed cases (counted and dropped before any state change):
- `offset + body_len > UNIT_BYTES`.
- `FIRST` set with `offset != 0`.
- `LAST` set without `UNIT_END`.

### 8.3 Grants and the released frontier

Receiver-driven grants bound client receive memory by construction
rather than relying on sender congestion windows:

- On submit, the client sends an initial `GRANT` for whole units sized
  from `grant_bytes_max` (default: 16 units of 1 MiB = 16 MiB).
- The server sends **only** granted units. If a request arrives before
  its grant, the outbox waits. Early grants are held in a bounded
  table (1024 entries).
- The client drops and counts as malformed any fragment for an
  ungranted unit.
- **Grant-ahead:** once at least half of the outstanding grant has been
  delivered, the client re-grants to refill the window. Each re-grant
  carries `released_to`, allowing the server to free every unit at or
  below that frontier.
- Streams have no length limit; client memory per stream stays bounded
  by the grant.
- At stream completion, the client sends one final pure-release `GRANT`
  (`n_units == 0`) with the final `released_to` so the tail does not
  wait for expiry.
- On completion, timeout, or reset, all remaining credits return and
  reassembler state is freed.

### 8.4 The client receive half

For each arriving reply fragment:
1. The client records the fragment bit in a 1024-bit per-unit arrival
   mask before feeding the reassembler.
2. The `FIRST` fragment registers the unit with an unknown size and
   captures `(status, code)`.
3. The `UNIT_END` fragment sets the unit's total body size.
4. Once fragments cover every byte, the unit is assembled in offset
   order and emitted as `StreamChunk`. Empty units (`total == 0`) emit
   immediately so `message_seq` stays contiguous.
5. On every poll, completed units emit in sequence order before any end
   event. When the `LAST` unit emits, the session emits
   `StreamCompleted` (containing only the delivered count) and frees
   in-flight state, credits, and message grants.
6. Late frames for closed streams are dropped silently.

**Report watermark.** The client tracks the highest unit whose current
bitmap has been reported. Every unit at or below the watermark is
complete or delivered and has been named in a `REPORT` or `GRANT`, so
each completed unit is acknowledged once.

**Repair timer.** Every poll checks two triggers using
`UNIT_REPAIR_AFTER_MS` (50 ms):
- **Incomplete head unit:** reports the head unit's bitmap even without
  `UNIT_END`, preventing a lost tail fragment from stalling the stream.
  Also includes up to 32 known-incomplete later units.
- **Head-unit silence:** if nothing has been heard for the head unit
  for 50 ms, reports it with an empty bitmap. Reports repeat no faster
  than the repair interval.

### 8.5 Reports and repair

Both reply (`REPORT` and `GRANT` piggyback) and request (`ASM_REPORT`)
bitmaps cover the 1 MiB unit in 64 fixed 16 KiB steps
(`REPAIR_STEP_BYTES`), independent of MTU. Nothing on the wire is
denominated in fragment counts:

- A **SET** bit indicates that every byte of that 16 KiB step has
  arrived. The server frees pooled frames lying wholly inside the
  step.
- A **CLEAR** bit requests retransmission of already-sent pieces
  overlapping that step.
- Trade-off: at MTU 1500, one lost 1.4 KiB frame retransmits its entire
  16 KiB step (12-13 frames).

Repair mechanics:
- A piece is re-sent only when every piece of its unit overlapping that
  clear step has already been sent. In-flight window-limited units are
  not duplicated.
- Retransmissions re-stamp the cached pooled frame in place with a
  fresh packet number and recomputed header CRC. No re-encoding or
  copying occurs, and repair consumes no packet credit.
- `GRANT` frames piggyback the same step bitmaps, so re-grants double
  as acknowledgements.
- Reporting a clear bit for a unit at or below `released_to` ends the
  stream with `CODE_REPAIR_UNAVAILABLE` (`0x0FF5`).

No per-frame `ACK` exists in `blk`. Any `ACK` arriving for a bulk
stream is validated, counted, and ignored.

### 8.6 The server send half

Bulk fragments take a packet number but no packet credit. They are
bounded by `window_bytes_blk` (sent-but-unreleased fragments across
all streams), the frame pool, and the client's grant.

**Fair pump.** Each pass gives every outbox one turn to send at most
one fragment. Passes repeat until nothing can send, and the starting
outbox rotates each poll. Sending one fragment per turn prevents a full
1 MiB burst from overrunning socket buffers and stalling the tail.

**Retention.** Sent fragments remain in pooled frame slots until freed
by a step bitmap, the `GRANT` frontier, or expiry. The deduplication
table holds no payload for streaming RPCs.

**Expiry.** An outbox is freed when either:
- **Done:** every sent fragment is released and every unit is covered
  by `released_to`.
- **Dead:** `deadline_ms` + 60 s grace passes, or (with no deadline)
  60 s passes with no send, retransmit, or progress-making report. A
  poll alone is not activity, and an outbox that has never sent is
  never idle-expired.

**Contested per-peer ceiling.** When multiple peers hold frames, each
peer is capped in bytes of held frames at
`peer_ceiling_num * pool_bytes / peer_ceiling_den` (checked per
fragment). An uncontested peer can use the entire pool. Retransmissions
bypass this cap.

### 8.7 Incremental server push

Handlers may return `HandlerOutcome::StreamPush(rx)` wrapping a bounded
`sync_channel`. As the pump runs, the session drains batches into the
outbox:
- It holds back the **newest** batch until either another batch arrives
  (so the held one is not `LAST`) or the channel closes (so the held
  one carries `LAST`).
- Draining pauses once unsent body bytes reach `PUSH_BACKLOG_BYTES`
  (4 MiB), applying backpressure directly to the producer thread.
- Closing without sending produces an empty-stream error unit.
- On expiry, shed, or cancellation, the receiver is dropped so blocked
  producers wake and exit.

### 8.8 Defences on the streaming path

- **Stream cap:** new streams are refused with `RESOURCE_EXHAUSTED`
  (`0x0FF3`) once a peer holds `peer_max_streams` (default 64) live
  outboxes.
- **TOO_LARGE:** reply bodies over 1 MiB (`UNIT_BYTES`) are refused
  whole with `TOO_LARGE` (`0x0FF4`).
- **Pool watermarks** (percent of `pool_bytes` in use, checked every
  poll and on stream admission; constants in [config.md](config.md)):

| Watermark | Threshold | Action |
| --- | --- | --- |
| Pause | 70% | Admit new streams only from peers holding less than `peer_floor_bytes`. |
| Shrink | 85% | Refuse all new streams with `OVERLOADED` (`0x0FF2`, not recorded in dedup). |
| Shed | 95% | Terminate every live bulk stream with an `OVERLOADED` final unit and free its pooled frames. |
| Resume | 50% | Clear the watermark level only once pool fill drops below 50% (hysteresis). |

## 9. Flow control

| Class | Sender bound | Default | What releases it |
| --- | --- | --- | --- |
| `lat` | `Budget`: `max_unacked_frames` and `max_bytes` (default `max_unacked_frames x frame_size`). | Set at session construction | Reply acks its request packet by name; deadline releases it. |
| `blk` | `window_bytes_blk` (all sent-but-unreleased fragments) plus client `GRANT` (`grant_bytes_max`). | 16 MiB window | SET step bitmaps free pooled frames inside the step; `GRANT` frontier frees units `<= released_to`; expiry frees all. |

- `lat` fails locally with `NoCredit` on a full window and `OverBudget`
  if a single datagram exceeds `max_bytes`.
- Small replies and `ACK` frames are numbering-only and charge nothing.
- `blk` is numbering-only on the wire; bytes return when pooled frames
  are released.

## 10. Failure table

| Failure | Client does | Server does | Caller sees |
| --- | --- | --- | --- |
| Malformed datagram (magic, version, CRC, length, header size) | - | Drop, count malformed; never parse frame | Nothing |
| Declared length != buffer length | - | Drop, count malformed | Nothing |
| DATA length != payload | - | Drop, count malformed | Nothing |
| Unknown frame type (or reserved type 5) | - | Drop silently | Nothing |
| Fragment past 1 MiB, `FIRST` off zero, or `LAST` without `UNIT_END` | - | Drop, count malformed before state change | Nothing |
| Invalid `GRANT` (`kind > 1`, `rpt_count > 64`, overflow, bad length) | - | Drop, count malformed | Nothing |
| Invalid `REPORT` (`count == 0`, `count > 32`, bad length) | - | Drop, count malformed | Nothing |
| Invalid `ACK` (bad length or `run == 0`) | - | Drop, count malformed | Nothing |
| Invalid `HELLO` (len != 34 or `versions == 0`) | - | Drop, count malformed | Nothing |
| Invalid `HELLO_ACK` (len != 53 or `version != 2`) | - | Drop, count malformed | Nothing |
| Header `ver != 2` on live session | Emit one `HandshakeFailed { VersionMismatch }`, stop HELLOing | Drop at header, count malformed | Handshake failure |
| No handler for op | - | Reply `UnknownOp`, record entry | Error with echoed `request_id` |
| Duplicate `request_id` | - | Replay stored reply; never re-run | Original reply |
| Pool pressure (pause/shrink) | - | Reply `OVERLOADED` (`0x0FF2`) | Error; retry with fresh ID |
| Past per-peer stream/pending cap | - | Refuse `RESOURCE_EXHAUSTED` (`0x0FF3`), record | Error; retry with fresh ID |
| Reply message > 1 MiB | - | Refuse stream whole with `TOO_LARGE` (`0x0FF4`) | Error |
| Deadline passes before reply | Emit `TimedOut`, free credit, drop late reply | Dedup entry stays until pruned | `TimedOut` |
| Deadline passes mid-stream | Emit `TimedOut`, free state, drop late chunks | Outbox lives until deadline + `OUTBOX_GRACE_MS` | `TimedOut` |
| Fragment past credit grant | Drop, count malformed; stream continues | - | Nothing |
| Duplicate frame (retransmit) | Reassembler ignores contained duplicate | - | Nothing |
| Chunk `k` arrives before `k - 1` | Buffer until gap fills | Keep sending while credits hold | Nothing yet |
| Chunk `k` arrives after `k - 1` | Emit `StreamChunk` for all newly complete units in order | - | Chunks |
| `LAST` unit delivered | Emit `StreamChunk`, then `StreamCompleted` | Final pure-release `GRANT` frees tail | Completion |
| Error status on a unit | Emit `StreamChunk` (error), then `StreamCompleted` | End stream | Error |
| Request replay (streaming) | Resume point sent in header digest | Free frames `<= resume_point`, re-send retained units above it; finished stream returns `REPAIR_UNAVAILABLE` | Resume or error |
| Unknown stream in `REPORT` or `ACK` | - | Ignore and count (not in garbage window) | Nothing |
| Report for unretained unit (`<= released_to`) | - | End stream with `REPAIR_UNAVAILABLE` (`0x0FF5`) | Error |
| Outbox expires | - | Drop outbox, free held frames; dedup stays | - |
| Malformed-datagram blackhole | - | Drop at door; doubling penalty up to 60 s | Nothing |

## 11. What is deliberately not here

- **Unused frames:** `FIN`, `RESET_STREAM`, `GOODBYE`,
  `STATELESS_RESET`, `PING`, and `PONG` are not sent on the default
  path. Cancellation uses caller-level semantics.
- **No per-frame `ACK`:** replies acknowledge small requests; step
  bitmaps acknowledge bulk streams.
- **Staged RPCs:** reserved op tag only; not built.
- **RDMA explicit slots:** `GRANT` kind `1` is reserved; the RDMA
  bearer is currently a stub.
- **Latency RTT time threshold:** loss detection uses packet threshold
  `3` plus a fixed/PTO-backed timer; the bulk repair timer is a fixed
  50 ms (`UNIT_REPAIR_AFTER_MS`).
- **`stream_push!` macro:** producers construct `sync_channel` directly.
- **Dynamic congestion control:** fixed byte windows and
  dynamic-threshold `LIMIT` caps bound load.
- **Migration and path validation:** single-path trusted fabric. Path
  MTU is discovered at bearer bind (`BatchIoUring::bind_for_path`) with
  `EMSGSIZE` fallback, never IP-fragmented.

## 12. Test anchors

| Test file | What it pins |
| --- | --- |
| `tests/alloc.rs` | Allocation harness and session counters on a steady-state stream drive. |
| `tests/grants.rs` | Initial grants, server grant enforcement, dropping ungranted fragments, half-grant re-granting. |
| `tests/isolation.rs` | Class isolation over separate sockets with latency-first draining. |
| `tests/limits.rs` | Per-peer stream/pending caps, dedup bounds, contested ceiling, expiry knobs. |
| `tests/multi_frame.rs` | Unit fragmentation, 11-byte reply header per fragment, offset reassembly, malformed drops. |
| `tests/negotiation.rs` | `HELLO`/`HELLO_ACK` frame-size negotiation and `HandshakeFailed { VersionMismatch }`. |
| `tests/probes.rs` | Allocation and copy-cost probes for small-RPC round trips (measurement tools). |
| `tests/recovery_exchange.rs` | Retransmission, exactly-once, and in-order delivery over a lossy bearer. |
| `tests/regression.rs` | Regression tests pinning review findings. |
| `tests/session_exchange.rs` | Two-peer small RPC round trip. |
| `tests/stream_exchange.rs` | Streaming RPC round trip (`StreamChunk` ordering and `StreamCompleted`). |
| `tests/io_exchange.rs` | Basic two-peer UDP send/receive/ack loop. |
| `tests/units.rs` | Server unit splitter (17 fragments on loopback; `TOO_LARGE` above 1 MiB). |
| `examples/bench_stream.rs` | Bulk-streaming benchmark and `control/data` / clone-free gates. |
