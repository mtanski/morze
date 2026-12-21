# The Shinkansen wire protocol

This is the normative spec for what the engine puts on the wire: the
datagram shape, the frames, the request/reply exchange, the sessions,
dedup and replay, the latency-class small RPC and the bulk-class
streaming RPC, flow control, and the failure behaviour of each. It is
moved text from the design docs, reorganized; the code is the
authority on every byte layout, every length, every bound and every
behaviour. When a doc and the code disagree, the code wins.

Pointers: design.md, N3 through N23, for the why; config.md (by
table and heading name) for the knobs and constants; rpc-layer.md
for the typed authoring layer on top of this wire; client.md for the
client library's own decisions. The checked properties live in the
service design: ordered delivery, no cross-stream head-of-line
blocking, credit conservation, the slot rule, the exactly-once
property (a request id executes at most once), every delivered
message delivered exactly once, and a restarted peer never accepting
a packet of an old session.

## 1. Scope and vocabulary

A **datagram** is the unit of transport: a fixed 36-byte header, then
a frame body, one frame per datagram, carried over UDP. Integers
are little-endian throughout.

A **frame** is the typed body a datagram carries; the header's `type`
byte identifies it.

A **fragment** is one piece of a streaming unit's body: at most one
frame's payload on the bulk class, carried in one DATA frame,
reassembled by the receiver. The frame size is negotiated per
session (section 2) so a frame never exceeds the path MTU.

A **unit** is one reply message: the smallest whole message a
stream carries, at most 1 MiB of body. ("Message" and "unit" name the
same thing at different layers: the streaming layer counts units; the
delivery layer delivers messages.)

A **stream** is one RPC. Every stream is stream id 1; streams of one
client are distinguished by request id. A stream is one message
round trip for small RPCs, and a credited stream of messages for
streaming RPCs.

The two **classes** the header's `class` byte names:

- `lat` (0): requests, small replies, and control traffic (ACK,
  GRANT, REPORT, HELLO, PING, PONG). Headroom is the 4 KiB
  small frame (FRAME_BYTES_LAT).
- `blk` (1): streaming reply fragments. A frame is up to the
  session's negotiated frame size, at most 63 KiB
  (`FRAME_BYTES_MAX`). A bulk stream never queues ahead of a latency
  reply in a socket buffer when the server is built over a dual
  bearer: the classes leave on separate sockets and the latency
  socket is drained first.

The two bulk-flow frames are:

- **grant**: a client to server frame authorising units of one
  streaming RPC and carrying the released frontier (the highest
  unit the application has delivered). A grant with `n_units == 0`
  is a pure release: frontier only, no new units.
- **report**: a client to server frame carrying per-unit step
  bitmaps (section 8.5); bulk's only acknowledgement and its repair
  request.

## 2. Datagram shape

Every datagram is a 36-byte header followed by the frame body.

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

The offsets are pinned by the header codec: the packet number sits at
bytes 24..32 and the CRC at bytes 32..36.

| Field | Size | Meaning |
| --- | --- | --- |
| `magic` | 4 | `"SK\0\0"`. A receiver drops anything else in O(1). |
| `ver` | 1 | The wire version. The only version is 2; a datagram with a different version is refused at the header, before any frame is parsed. On the handshake path this ends the exchange: the client reports `Event::HandshakeFailed { VersionMismatch }` once and stops HELLOing -- an older peer is refused, not retried forever (section 5). |
| `type` | 1 | The frame type (see section 3). |
| `flags` | 2 | Header flags. Always 0: nothing sets the reserved bits (no ECN-echo, no "ack only" bit is defined). |
| `length` | 4 | Total datagram length in bytes, including the 36 bytes of header. A datagram shorter than 36 bytes, or whose declared length does not match the buffer it arrived in, is rejected before the frame is parsed. |
| `class` | 1 | 0 `lat`, 1 `blk`. Carried so a packet read from the wrong queue is detectable, and so a dual bearer can route by it. |
| `hlen` | 1 | Unused: the header is fixed. A new frame type needs no version change. |
| `reserved` | 2 | Always zero. |
| `session id` | 8 | 64 bits. Server-assigned at HELLO_ACK (section 5); 0 means unassigned. Routing information, not admission: receivers scope requests by the request id's (session, seq) under the sender's peer key and replies by full request id, and do not gate on this header field. |
| `packet number` | 8 | 64 bits, monotonically increasing, never reused inside a session. Compared serially (RFC 1982 style): `a` is strictly before `b` when the wrapping distance from `a` to `b` is in (0, 2^63), so the ambiguous zone is 2^63 packets apart, which never arises inside a session's life. |
| `header CRC32C` | 4 | CRC-32C of the header with the CRC field zeroed. Always computed and always checked. |

The header is 36 bytes: the 64-bit packet number sits at bytes
24..32 and the CRC-32C sits at bytes 32..36. The packet number never
wraps inside a session's life.

**The frame size is negotiated per session.** A bulk frame never
exceeds the path MTU, so nothing is IP-fragmented (decision D1,
REVIEW.md). HELLO carries `frame_size`, the client's preferred frame
payload size, derived from its path MTU: `min(63 KiB, mtu - 92)`, in
bounds 1024..=64512; HELLO_ACK carries `frame_size`, the negotiated
answer -- the smaller of the two offers, in the same bounds -- and
both sides cut every frame at it. The derivation from the MTU:
64512 on loopback (MTU 65536), 8908 at MTU 9000, 1408 at MTU 1500
(92 bytes of IP, UDP and header headroom). 63 KiB remains the wire's
cap (`FRAME_BYTES_MAX`); the live value is the session's
(`Session::set_path_mtu` before the handshake, or the bearer's
discovered path MTU). The latency class carries at most 4 KiB of
payload (`FRAME_BYTES_LAT`), unchanged.

**The unit is 1 MiB at every MTU** (`UNIT_BYTES`). A unit has as many
fragments as its frame size implies: 17 on loopback, 118 at MTU
9000, 745 at MTU 1500. A datagram is exactly one frame (or a GSO run
of equal-size frames).

**A malformed datagram is dropped.** A header that is not
exactly 36 bytes, whose magic is not `"SK\0\0"`, whose version is not
2, whose CRC does not match, or whose declared length does not match
the buffer, is dropped as malformed. The frame is never parsed.
Unknown frame types are dropped silently.

## 3. Frame types

One frame per datagram, identified by the header `type` byte. The
wire carries frame types 0 to 15 (type 5 is reserved); a body
decodes to nothing
for the two frames without a codec. The client sends GRANT,
REPORT and LIMIT (on submit, on re-grant, on the repair timer, and
when the server's advertised outstanding limit changes); the server
sends DATA (small DATA replies and streaming fragments) and RESEND
replies to a client's RESEND request; a RESEND replays stored single
replies only -- it does not repair streamed replies (a stream's
recovery is the REPORT/resume machinery, section 8.5).
HELLO and HELLO_ACK are sent by the handshake (section 5); PING,
PONG, FIN, RESET_STREAM and ACK have codecs (or both type numbers)
but no caller on the default path.

| Type | Name | Body length |
| --- | --- | --- |
| 0 | HELLO | 34 |
| 1 | HELLO_ACK | 53 |
| 2 | DATA | 17 + payload bytes |
| 3 | ACK | 21 + 2 x count |
| 4 | GRANT | 24 + 8 x rpt_count |
| 5 | (reserved) | none |
| 6 | PING | 8 |
| 7 | PONG | 8 |
| 8 | FIN | 4 |
| 9 | RESET_STREAM | 4 |
| 10 | GOODBYE | no codec |
| 11 | STATELESS_RESET | no codec |
| 12 | REPORT | 9 + 12 x count |
| 13 | RESEND | 32 |
| 14 | LIMIT | 8 |
| 15 | ASM_REPORT | 16 |

Every frame type is decoded only to validate it; a malformed one is
counted as malformed and released nothing.

### DATA (type 2)

```mermaid
packet-beta
0-31: "stream_id (u32)"
32-63: "message_seq (u32)"
64-95: "offset (u32)"
96-127: "size (u32)"
128-135: "flags (u8)"
```

Followed by `size` payload bytes (`flags`: `1` = FIRST, `2` = LAST,
`4` = UNIT_END).

- `stream id`: 4 bytes. Odd ids are opened by the client; even ids
  are opened by the server (pushes). The default path is
  answer-only: the server always replies on the request's stream.
- `message seq`: 4 bytes. The message's index within the stream,
  counting 1, 2, 3, ... Message 1 is always the request or the first
  reply frame. For a fragmented streaming unit, it is the unit's
  number: every fragment of one unit carries the same seq.
- `offset`: byte offset of the fragment's body inside the UNIT's
  body, i.e. counted after the 11-byte reply header. Always 0 for
  one-frame messages.
- `size`: payload bytes in this frame. For a reply fragment, the
  payload is the 11-byte reply header plus the body fragment.
- `flags`: `1` = FIRST, `2` = LAST, `4` = UNIT_END. A request
  (small or streaming) carries FIRST | LAST. A small reply (a
  one-fragment unit) carries FIRST | UNIT_END | LAST. For
  streaming RPCs: FIRST marks a unit's first fragment, UNIT_END
  marks the last fragment of EVERY unit, and LAST marks the last
  fragment of the stream's final unit (so it always travels with
  UNIT_END).
- `payload`: what the application metadata rides in. For a request
  it is a 64-byte RPC header followed by the body. For a reply it
  is a 11-byte reply header followed by the body -- on EVERY fragment
  of a unit, because the request id in the header is how a datagram is
  routed to its stream; status and code are read from the FIRST
  fragment only.

Three malformed cases, each counted and dropped before any state
changes (no ack, no reassembler feed):

- a fragment whose `offset` + body length lands past 1 MiB
  (`UNIT_BYTES`);
- a FIRST fragment whose `offset` is not 0;
- a LAST fragment without UNIT_END.

### ACK (type 3)

```
  request id (8)   credits (4)   largest (8)   count (1)
  (gap, run) x count            gap >= 0, run >= 1, each a single byte
```

Used by the latency class only; a server ignores it for a stream.
The ACK names the packet numbers it acknowledges: `largest` is the
highest acknowledged packet number (64 bits), `count` is the number
of (gap, run) pairs after the fixed part, and each pair acknowledges
`run` consecutive numbers below a hole of `gap` unacknowledged
numbers, walking down from `largest` (the first pair's gap is 0).
`credits` is the count of packet credits the receiver returns (equal
to the total run length). `request_id` scopes the ACK to one RPC of
one client. Malformed (rejected): body length not exactly
`21 + 2 x count`; a run of 0.

On a server, an ACK frame arriving is decoded only to validate it: a
body that does not decode is counted as malformed and releases
nothing; a well-formed ACK is counted as ignored and releases
nothing. For small RPCs the reply itself is the acknowledgement: the
client acks the request packet by name when the reply arrives, and
no separate ACK frame is exchanged on the request path.

### GRANT (type 4)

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

Followed by `rpt_count` x 8-byte step bitmaps (`u64` little-endian,
contiguous from `rpt_first_unit`).

A grant authorises a sender to write units of one streaming RPC. It
travels client to server on the latency class and is scoped by
request id (every stream uses stream id 1). The client sends the
initial grant right after the request; each re-grant carries the
piggybacked bitmaps of every unit heard of since the last report, so
a re-grant doubles as bulk's acknowledgement. The server sends only
granted units. The same frame also carries the released frontier
(`released_to`): the highest unit the application has delivered, so
the sender may drop every unit at or below it from its ring. One
client-to-server control frame per stream carries window, frontier
and bitmaps.

- `first_unit`, `n_units`: the server may send units
  `first_unit .. first_unit + n_units`. `n_units` may be 0: a pure
  release carrying only the frontier (the final release at stream
  completion); `first_unit` then carries no window (senders put
  `released_to + 1` there). The type's comment documents the range
  1..=1024 for a window grant, but the decoder does not check the
  upper bound.
- `released_to`: the highest unit delivered to the application
  (0 = none yet). The server records it as the released frontier of
  the stream's outbox and frees every unit at or below it. The
  frontier never retreats and never passes what the client
  delivered (section 8.3).
- `kind`: 0 = UDP (a count; the receiver's engine places frames).
  Kind 1 is reserved for RDMA explicit slots.
- `rpt_first_unit`, `rpt_count` (0..=64): piggybacked step reports,
  a contiguous run -- the entries carry no unit of their own;
  bitmap `i` covers unit `rpt_first_unit + i`. Bit k of a bitmap is
  SET when step k of the unit -- every byte of the 16 KiB step
  (`REPAIR_STEP_BYTES`, section 8.5) -- has arrived; a held step
  frees the pieces that lie fully inside it. Only the bitmaps travel
  on the wire, in order.

Malformed (rejected): body length not exactly `24 + 8 x rpt_count`;
`kind > 1`; `rpt_count > 64`; `rpt_first_unit +
rpt_count` overflowing u32. (`n_units == 0` is a valid pure
release, not malformed.)

### Type 5 (reserved)

Type 5 is reserved and never reused; a datagram of type 5 is dropped
silently as an unknown frame type (section 2).

### REPORT (type 12)

```mermaid
packet-beta
0-63: "request_id (u64)"
64-71: "count (u8)"
```

Followed by `count` entries (1..=32), each `(unit_seq: u32,
bitmap: u64)` (12 bytes).

The receiver's step reports for one streaming RPC: `bitmap` of unit
`unit_seq` has bit k set when step k of the unit -- every byte of
the 16 KiB step (`REPAIR_STEP_BYTES`, section 8.5) -- has arrived.
A bitmap that is not full IS the repair request; a set step frees
the sender's pooled pieces lying fully inside it (the client holds
every byte of the step, so it will never need them re-sent), making
the report bulk's only acknowledgement. It travels client to server
on the latency class, scoped by request id, on the client's repair
timer: the timer reports the head unit once it has not completed
that long after its first fragment (or, heard of not at all, after
the stream has been silent that long, with an empty bitmap), plus up
to 32 entries of every unit heard of since the last report. Body
length is exactly `9 + 12 x count`. A report naming a step of a unit
at or below the stream's released frontier gets no repair: the
server ends the stream with CODE_REPAIR_UNAVAILABLE (0x0FF5) as that
unit's single fragment (the client released the unit, so by its own
account it already has it).

Malformed (rejected): `count == 0`; `count > 32` (a report names at
most 32 units); body length not exactly `9 + 12 x count`.

### PING / PONG (types 6 and 7)

```
  nonce (8)
```

Built for round-trip measurement and to keep idle flows alive. The
codec exists; no caller sends them.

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

The client's opening frame of the handshake: `nonce` is a fresh
64-bit random value, `versions` is a bitmask of supported wire
versions (a body with `versions == 0` is malformed and rejected; the
mask must contain the wire version, 2, or the HELLO is dropped as
malformed with no negotiation fallback), `features` is the feature
bitmask, `max_message` is the sender's message bound, `frame_size`
is the client's preferred frame payload size -- derived from its
path MTU, `min(63 KiB, mtu - 92)`, in bounds 1024..=64512 (an offer
outside the bounds is malformed) -- and `time` is the sender's clock.
The exact body length is 34 bytes; anything else is malformed.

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

The responder's answer: `session_id` is the 64-bit id it assigns,
`version` is the wire version chosen (2; a body with a version byte
other than 2 is malformed and rejected), `features` is
the intersection of the two feature bitmasks,
`initial_packet_number` is the responder's first packet number
(64 bits), `time` is the responder's clock, `reset_token` is 128
bits for stateless reset, and `frame_size` is the negotiated frame
size in bytes -- the smaller of the client's HELLO offer and the
server's own (both sides cut every frame at it; section 2). The
exact body length is 53 bytes; anything else is malformed.

### RESEND (type 13)

```mermaid
packet-beta
0-63: "request_id (u64)"
64-127: "have_packet (u64)"
128-191: "first_packet (u64)"
192-255: "last_packet (u64)"
```

Client-to-server resend request for the latency class (32 bytes
fixed). `have_packet` names the largest reply packet already seen
(0 = none); `[first_packet, last_packet]` is the inclusive re-send
window.

### ASM_REPORT (type 15)

```mermaid
packet-beta
0-63: "request_id (u64)"
64-127: "bitmap (u64)"
```

Server-to-client assembly coverage report for fragmented streamed
requests (16 bytes fixed). Bit `k` set means the server assembly
holds the full 16 KiB step `k` (`REPAIR_STEP_BYTES`).

### FIN / RESET_STREAM

```
  stream id (4)
```

FIN (type 8) marks the end of a stream's messages. RESET_STREAM
(type 9) aborts one stream; the receiver frees its frames and
credits return. Both carry a 4-byte body, both decode, and neither
is sent by the default path; cancellation of an RPC uses
RESET_STREAM at the caller level, not on the wire.

### GOODBYE / STATELESS_RESET

GOODBYE (type 10) and STATELESS_RESET (type 11) are type numbers
only: they have no codec and no caller. A body for either decodes to
nothing, and an empty body is written for either. They are reserved
for a session teardown and a stateless reset token path; a body
decodes to nothing either way.

### DEADLINE and CANCEL

On a small RPC the caller sets a deadline; the engine fires a
timeout event at the deadline without touching the wire. The caller
may cancel with a RESET_STREAM to abort the stream server-side.
One clock: the deadline is absolute in the same clock the caller
drives: the client writes `now + relative deadline` where `now` is
the caller's value, and the session expiry runs on the `now_ms` each
poll passes -- the session has no clock of its own and never reads
the wall. A caller whose own loop gives up before the session's
clock reaches the deadline cancels the request explicitly: the
in-flight entry and its packet credit are released, and a reply that
arrives later is dropped like any late reply. A timeout therefore
never wedges the window. A cancelled stream is idempotent: the
server's dedup table means a re-issued request with the same id gets
the original reply.

## 4. The RPC surface

One RPC is one stream; the stream's messages are delivered in order,
once, and only when complete.

The request header is a 64-byte struct (op, flags, tenant, epoch,
request id, deadline, length, digest):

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

- `op`: `Small=1`, `Streaming=2`, `Staged=3`, app tags `>= 0x80`.
- `flags`: bit 0 echo; bit 1 reply expected; bit 2 `FLAG_IDEMPOTENT`
  (0x04); bit 3 `FLAG_IMPLICIT_GRANT` (0x08).
- `request_id`: sequential id -- session (4) + per-session seq (4),
  bytes 28..36 reserved zero (sequential-ids.md).
- `deadline_ms`: absolute deadline in ms (0 = none).
- `length`: payload length in bytes.
- `digest`: replay resume point -- first 8 bytes = `u64` LE count of
  units delivered on a retransmitted streaming request; zero on a
  first request and on small requests.

`deadline_ms` is absolute milliseconds; the client writes
`now + relative deadline` before it sends. A request is valid only if
its length and digest parse and the header CRC parses (the CRC-32C
covers the full 36-byte header with the CRC field zeroed).

The reply header is 11 bytes (carried on every DATA fragment):

```mermaid
packet-beta
0-7: "status (u8)"
8-23: "code (u16)"
24-87: "request_id (u64)"
```

- `status`: `0` = Ok, `1` = Error, `2` = UnknownOp.
- `code`: numeric code (`0xFFFF` = unknown op / empty stream).
- `request_id`: echoed from the request; reply body follows byte 11.

A reply's stream id, message seq and offset are echoed from the
request; the reply carries the same stream and message sequence
number.

**Ops.** Staged is defined by the wire but is not built; the wire
reserves the tag. Small RPC: one request, one reply. Streaming RPC:
one request, a credited stream of reply messages; a request larger
than one datagram is fragmented client-side and reassembled
server-side before dispatch (bulk fragments cut at the session's
frame size, request-id prefixed continuations, offset-ordered
assembly under the unit bound). Staged RPC: independent idempotent
messages on separate
streams (not built; the wire reserves its op tag).

**Status and error codes** (the codes a client can see):

| Status | Code | Meaning |
| --- | --- | --- |
| 0 Ok | -- | normal reply |
| 1 Error | 0x0FF0 | DECODE: the payload does not parse in the typed layer |
| 1 Error | 0x0FF1 | HANDLER: the handler failed |
| 1 Error | 0x0FF2 | OVERLOADED: the pool is under pressure; the refusal is recorded (a re-send replays it -- retry under a fresh id) |
| 1 Error | 0x0FF3 | RESOURCE_EXHAUSTED: the peer's stream or pending cap is reached; recorded like every other answer |
| 1 Error | 0x0FF4 | TOO_LARGE: a reply message's body exceeds the 1 MiB unit bound, or a fragmented request declares a total over the unit bound + header; refused whole |
| 1 Error | 0x0FF5 | REPAIR_UNAVAILABLE: the client reported a fragment of a unit the server has not retained; also a non-idempotent request re-sent inside its deadline whose stored reply is no longer retained ("executed earlier; its reply is no longer held") -- it never runs twice; re-submit under a fresh id |
| 1 Error | 0x0FF6 | ID_EXPIRED: the request is past its own deadline (plus the skew grace) and is dead whatever the dedup table still holds; never a silent re-run -- re-submit under a fresh id |
| 1 Error | 0x0FF7 | ID_AHEAD: the request id is at or past base + window, outside the ring; refused now, not parked |
| 2 UnknownOp | 0xFFFF | unknown op; the request has no handler entry, and the request id echoes back so the client can match |
| 1 Error | 0xFFFF | empty stream; a handler that produced no messages, refused as the stream's single unit |

**Deadlines.** On a small RPC the caller sets a deadline; the engine
fires a `TimedOut` event at the deadline without touching the wire.
The caller's loop may also cancel explicitly; the in-flight entry and
its credit are released and a reply that arrives later is dropped
like any late reply. A timeout therefore never wedges the window.
One clock: a relative deadline is written as `now + deadline` by
the caller; the caller and the session agree on the clock, and the
deadline is never read by the engine from a different clock.

## 5. Sessions

**Handshake.**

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

The client's opening frame of the handshake is HELLO:
a fresh 64-bit random nonce, a bitmask of supported wire versions
(a body with `versions == 0` is malformed and rejected; the mask
must contain the wire version, 2), a bitmask of features, the
sender's `max_message` and the client's `frame_size` offer (the
path-MTU-derived frame payload size, section 2), and the sender's
clock. The responder's answer is HELLO_ACK: the 64-bit `session_id`
it assigns, the wire version chosen (2), the intersection of the two
feature bitmasks, the responder's initial packet number (64 bits),
the responder's clock, a 128-bit stateless reset token, and the
negotiated `frame_size` -- the smaller of the two offers, which both
sides cut every frame at from then on. The exact bodies are 34 bytes
(HELLO) and 53 bytes (HELLO_ACK).

The handshake is live. The client opens with HELLO on its first
poll and re-offers the same nonce every 100 ms (poll clock) until
HELLO_ACK lands; submits before assignment refuse locally
(`SubmitError::Handshake`, nothing minted). The server allocates
the next session id (from 1; 0 is the unassigned sentinel) keyed
by (peer, nonce), so a retransmitted HELLO re-ACKs the same id; a
HELLO whose version mask lacks wire version 2 is hard-rejected
(dropped as malformed, nothing allocated, no negotiation
fallback). A datagram whose header version is not 2 is refused at
the header before any frame is parsed; on the client this ends the
handshake with one `Event::HandshakeFailed { VersionMismatch }` --
an older-version peer is refused, not retried forever. The header session id is routing information, not
admission: a server session serves every peer's sub-sessions from
one object, keyed by (peer, session) in the dedup window.
Minting the last seq of a session (2^32 - 1) drops the client
back to unassigned: the next submit re-HELLOs for a fresh session
at seq 0, while in-flight requests under the old id complete
normally. A restarted peer HELLOs with a fresh nonce and
receives a fresh session; the old session's window drains
independently under its own key.

**The bounded peer table.** The server keeps per-peer state
(token buckets, windows, blackholes) in a bounded table
(`max_tracked_peers`, 4096 default). A datagram from a peer past
the table is dropped and counted; if the table is full but some
peer holds nothing, the least-recently-active hold-nothing peer is
evicted first.

**Per-peer limits** (one sentence each, with a pointer to the
reference table in config.md for the exact defaults):

- `peer_max_streams` (64): concurrent streaming RPCs per peer; a
  stream past the cap is refused with RESOURCE_EXHAUSTED (0x0FF3),
  not queued.
- `peer_max_pending` (64): deferred (Pending) requests per peer;
  past the cap the request is refused with RESOURCE_EXHAUSTED.
- Admission is receiver-paced by dynamic-threshold caps
  (design.md, N24): the server advertises occupancy + shared
  free window per peer in LIMIT frames; a client past its
  advertised cap parks locally (NoCredit) and nothing reaches
  the wire. Overload refusals are exceptional (pool pressure,
  recorded like every other answer).
- `peer_ceiling_num` / `peer_ceiling_den` (1/4): the contested
  ceiling in bytes of held frames, a fraction of `pool_bytes`; a
  peer that is the only one with frames outstanding uses the whole
  pool; retransmits bypass the gate.
- `pool_bytes` (1 GiB default): the frame pool's budget; every
  frame the engine sends or retransmits comes from it.
- `dedup_max_entries` (4096): the dedup table bound; oldest
  entries evicted first.
- `grant_bytes_max` (16 MiB): one stream's outstanding units, in
  bytes; whole units, at least one.
- `window_bytes_blk` (16 MiB): the bulk class's own window; the
  bytes of sent-but-not-released streaming fragments across all
  streams.
- `peer_floor_bytes` (2 MiB): one client's reserved share of the
  pool; respected at the pause watermark.
- `max_tracked_peers` (4096): the per-peer table bound.

The garbage-threshold blackhole (constant, not a knob): a peer that
sends at least 1 000 malformed datagrams in one second, or more than
1 percent of its datagrams once it has sent at least 10 000 in the
window, is blackholed for 1 000 ms; each repeat doubles the penalty
up to 60 s; a clean second restores the base.

## 6. Dedup and replay

The server keeps a dedup table keyed by (peer, session): request
ids are sequential (session in the high 32 bits, per-session seq in
the low 32), the window base advances only over the contiguous
admitted prefix, and retention is bounded by the request's own
deadline and two per-peer budgets -- not a fixed span of sequence
numbers (sequential-ids.md is canonical). The peer is part of the
key, so two clients of one server cannot share entries even on an
id collision. The handler runs once; the reply is recorded; a
replayed request is answered from the table without the handler
re-running. A request with no handler entry is answered with an
explicit error (UnknownOp, status 2), never silently dropped.

The gate decides in order (REVIEW.md R3). The request's own
deadline decides first: past it (plus the skew grace) the request
is dead and is refused `CODE_ID_EXPIRED` (0x0FF6) whatever the
table still holds; inside it a re-send is never expired. A held
entry replays its stored reply for both idempotency classes, above
or below the base -- the handler does not re-run; a streamed
marker, which holds no payload, re-runs only for an idempotent op.
Below the base, inside the deadline, with no entry held: an
idempotent request re-runs (as an in-window duplicate with nothing
held does); a non-idempotent one is answered `CODE_REPAIR_UNAVAILABLE`
(0x0FF5, "executed earlier; its reply is no longer held") and
never runs twice. At or past base + WINDOW the id is refused
`ID_AHEAD` (0x0FF7); ahead of the head inside the window it parks
behind the gap -- never a silent re-run anywhere.

What is stored: whole replies for small RPCs; for streaming RPCs only
the fact that the id was executed -- no payload (REVIEW.md R5). A
live stream's frames live in the outbox, never in the dedup table; no
copy of the bodies is kept.

Retention is bounded by the deadline and two per-peer budgets: an
entry leaves at its request's deadline plus the skew grace
(`OUTBOX_DEADLINE_GRACE_MS`), and within that at
`DEDUP_MAX_ENTRIES_PER_PEER` (65,536) entries for payload-less
ones (streamed replies) or `DEDUP_BYTES_PER_PEER` (64 MiB) of
stored reply bodies for payload-bearing ones, oldest first; at
80K ops/s a 10 s deadline alone would be 800K entries, which is
why the budgets and the deadline both apply. An entry gone inside
its deadline is not an expiry: the re-send is answered by the
unretained contract above, and a non-idempotent op never runs
twice. Admission happens between the replay lookup and the
handler: a new request passes the per-peer limits, and a refusal
is RECORDED like any other answer (the base must advance over a
refused seq or every successor parks forever); a re-send of the
refused id replays the refusal, and the caller retries under a
fresh id. A request that already has a recorded reply never
reaches admission.

**Resume of an in-progress stream.** A replayed streaming request
carrying a resume point (the client's delivered count, in the request
header) resumes the in-progress stream: the frames of the units the
client has are freed and the units above the point that are retained
are re-sent (the resume is served from the outbox's retained frames,
not from the dedup table). A duplicate with no progress is dropped. A
replay of a finished stream gets CODE_REPAIR_UNAVAILABLE (0x0FF5).

The streaming outbox and the pending-completion tables key by (peer,
request id) the same way; a release or a replay from one client never
touches another client's stream.

## 7. The small RPC (lat)

The exchange:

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
    Note over CL,CE: On deadline: TimedOut; late reply dropped
```

The client builds the request: it assigns a `request_id` (the next
sequential id for its session -- minted only after the flow charge
succeeds, so a refused submit burns no sequence number and strands
nothing behind a gap), packs the 64-byte RPC header and the body
into one DATA frame, sends it under its flow's next packet number,
and records the request in its in-flight table (deadline, request
id, op, packet number). A streaming request whose payload exceeds
one datagram is fragmented client-side into bulk-class DATA
datagrams (pieces cut at the session's frame size, body offsets,
request-id-prefixed continuations) and reassembled server-side
before the gate -- the handler sees the whole payload either way
(section 8). Repair of a fragmented request is in steps: a
retransmit first re-sends the initial unit as a probe; the server
answers any duplicate fragment with an ASM_REPORT frame (type 15;
body = request id (8) + a 64-bit coverage bitmap over the 16 KiB
steps (`REPAIR_STEP_BYTES`) of the request payload the assembly
fully holds), and the client then re-sends only the uncovered
steps' byte ranges. The server
validates the header, checks dedup by (peer, request id), and
dispatches the body to the registered handler. The handler runs
once; the reply is recorded; the reply is sent back on the same
stream and message.

The client matches the reply by request id. On a match, the request
is complete and the request's packet credit is freed (the reply is
the ack); on deadline, the request is timed out and the credit is
released the same way. Neither path re-runs the handler.

**Pipelining.** The client pipelines requests: every in-flight
request is a keyed entry (deadline, request id, op, packet number),
the flow's window allows a bounded number of them, and any
client-side concurrency is capped by the window, not by the table.
The small-RPC reply acks its request by name -- `on_ack_packet`
removes the packet from the window; `on_ack_count` exists for
tests, not for the request path.

**The flow window in bytes.** The latency class's flow is credit-
gated: the sender may have at most `max_unacked_frames` unacked
frames in flight, and the sum of their datagram lengths may not
exceed `max_bytes` (`Budget`; the default is `max_unacked_frames`
x `frame_size`; set it explicitly with `Budget::with_max_bytes`).
A submit that finds the window full is refused, not queued. A datagram
larger than the byte window cannot be sent at all:
`SubmitError::OverBudget` (a misconfigured window).

**Retransmit.** A small RPC is retransmitted when the flow declares
the request packet lost (the packet threshold, 3: an ACK naming
packet `n + 3` or later has arrived, so every packet unacked
below `max_acked - 3` is lost). The request is re-sent from the stored
payload under a fresh packet number, with a re-stamped header CRC. A
retransmit does not reset the deadline. There is no exponential
backoff: the threshold already spaces retransmits.

**The reply is the acknowledgement.** No separate ACK frame is
exchanged on the request path; the client acks the request packet by
name when the reply arrives. No session sends an ACK frame; the
codec exists for the latency class, whose flow acknowledges single
packets by name (`on_ack_packet`).

**Time-based resend.** The packet threshold only declares loss once
the ACK frontier has moved 3 packets past the hole, so a burst of
drops that stalls the frontier -- a full receive buffer at the server,
for example -- is invisible to it. A small request that has gone
silent past the loss timer is re-sent under a fresh packet number
even when the threshold has not declared it lost. The timer is the
RFC 9002 PTO over a microsecond RTT estimator (srtt + 4*rttvar +
1 ms ack delay, doubling on consecutive fires; a 50 ms floor before
the first sample, and the HELLO handshake seeds the estimator from
the first round trip). Sessions without a wired microsecond clock
stamp samples from millisecond poll times scaled by 1000.
Duplicates are safe: the server's dedup table replays the stored
reply, and a late duplicate reply is dropped at the client. The
deadline still bounds patience; a resend does not reset it.

## 8. The streaming RPC (blk)

The big-picture contract: a streaming RPC delivers reply messages to
the application **as each message arrives, in stream order**. It does
not wait for the last message. Messages that arrive early are buffered
until their predecessors arrive; the application never sees a gap or
a reordering. The RPC stays open until the message carrying the LAST
flag is delivered.

### 8.1 The exchange

One streaming RPC is one stream: request id R, stream id 1, client
to server, then n reply messages back.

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

- The request is exactly the small-RPC request: the 64-byte header
  (op tag, request id, absolute deadline) and the body, one DATA
  frame, FIRST|LAST. The op tag says "streaming"; the client records
  the request in its in-flight table as `Op::Streaming` and opens the
  stream's receive state.
- Every reply message is sent as one unit: one DATA frame is the
  message's first fragment, one or more fragments carry its body, and
  the LAST flag is on the final message only (an error mid-stream is
  the final message). `message_seq` counts 1, 2, 3, ... per unit.
- A successful streaming message carries status OK. An error that
  ends the stream early carries status ERROR and is always LAST.
  Messages delivered before the error stand; the client completes
  the RPC with the error and everything it collected.

### 8.2 Units and fragments

A unit is at most 1 MiB (`UNIT_BYTES`) at every MTU, and is cut into
fragments of at most the session's negotiated frame size (section
2; the wire cap is `FRAME_BYTES_MAX`, 63 KiB): a full unit is 17
fragments on loopback, 118 at MTU 9000, 745 at MTU 1500 -- as many
frames as the frame size implies. A unit's fragments are addressed
by `(stream, unit, fragment index)`: the stream is the RPC's stream
id, the unit is the message seq, and the fragment index is the body
offset divided by the negotiated frame size. Repair is not
denominated in fragments: both repair bitmaps are 64 bits over the
unit's fixed 16 KiB steps (`REPAIR_STEP_BYTES`), described once in
section 8.5.

`UNIT_END` marks the last fragment of every unit and declares the
unit's size: that fragment's `offset` + body length IS the unit's
total body size; no field declares the size. A total of 0 is
authoritative too: a known-empty unit completes on arrival.

A message body above 1 MiB (`UNIT_BYTES`) is refused whole as
TOO_LARGE (0x0FF4) instead of being split.

Three malformed cases, each counted and dropped before any state
changes (no ack, no reassembler feed): a fragment whose `offset` +
body length lands past 1 MiB; a FIRST fragment with a non-zero
offset; a LAST fragment without UNIT_END.

### 8.3 Grants and the released frontier

The client grants message credits per streaming RPC. The grant is
explicit: when the client submits, it sends a GRANT frame for the
stream's initial units -- a whole number of units, at least one,
taken from `grant_bytes_max` (16 units of 1 MiB by default, 16 MiB).

The rules:

- The server sends only granted units: it may send the units the
  grant names, and nothing beyond them. If the request arrives
  before the grant, the server waits for the grant (the outbox
  exists but sends nothing until the grant lands; an early grant is
  remembered in a bounded table, 1024 entries, and applied when the
  outbox is created). A fragment of an ungranted unit is
  dropped at the client and counted malformed.
- The client re-grants as units are consumed: once at least half of
  the outstanding grant has been delivered, it tops up so the
  granted-but-undelivered units never exceed the grant length. The
  rule reads the frontier as of before the delivery and never fires
  on the final delivery (the stream is ending). When it re-grants,
  the same GRANT carries the delivered frontier (`released_to`),
  and the server records it as its released frontier; the
  retention ring frees a unit's frames the moment the client says
  it has them (via the frontier or the bitmaps).
- The stream is unbounded in length; the client's memory per stream
  is bounded by the grant.
- On completion, timeout or reset, every remaining credit returns
  and the stream's reassembler state is freed.
- The client sends one final pure-release GRANT (`n_units == 0`) at
  completion, carrying the delivered frontier, so the stream's
  last units do not wait for expiry.

This bounds client buffering per streaming RPC to the grant's bytes
(16 MiB by default), in addition to the flow's packet-credit bound
(bytes in flight).

### 8.4 The client receive half

The session feeds every reply frame into the reassembler for the
RPC (keyed by request id) and drains what is complete. A unit
arrives as several fragments: the client registers the unit with an
unknown size on its FIRST fragment, learns the unit's total body
size from its UNIT_END fragment (that fragment's `offset` + body
length), and delivers the unit once its fragments cover every byte
-- joined in OFFSET order, never arrival order. A known-empty unit
(total 0) is complete on arrival -- zero bytes are covered by zero
fragments -- and delivers as its own `StreamChunk` with an empty
body: every message is delivered, never skipped, so `message_seq`
stays contiguous. Every fragment
carries the 11-byte reply header, but the unit's (status, code)
label is taken from the FIRST fragment only.

On every poll, completed messages are delivered in seq order: one
`StreamChunk` per message, immediately, before any end event.
When the LAST message is delivered, the session emits
`StreamCompleted` and closes the RPC: the in-flight entry goes, the
request's packet credit is freed (the reply packets acked the
request), and the client returns the message credits it held for
the stream. `delivered` is the count of messages the stream surfaced
as `StreamChunk` events; the chunks themselves are not repeated --
they were handed over by value as they arrived.

A late frame for a closed streaming RPC is dropped silently, like a
late small reply.

**Per-unit arrival and the step bitmap.** The client tracks arrival
per fragment (1024 bits per unit: bit i set = fragment i arrived,
where fragment i is the body offset divided by the negotiated frame
size), the fragment count from the UNIT_END fragment, and the
first-seen clock. The per-fragment bits are recorded before the
reassembler is fed, so the repair timer has them, and they derive
the unit's step bitmap (section 8.5) at the frame size the server
cut the unit at.

**The report watermark.** The client keeps a watermark: the highest
unit whose current bitmap has been reported. Every unit at or below
it is complete (every bit under its known mask set) or already
delivered and was named in a report or a grant -- so each unit is
named exactly once once it is complete or delivered. A later report
starts above the watermark, naming the units above it (plus the
head unit), which are the incomplete ones. A unit delivered before
any report went out is named by the next report too: its frames
must be freed by the bitmap, not only by the frontier.

**The repair timer.** On every poll, a stream's head unit is
repaired once it has not completed `UNIT_REPAIR_AFTER_MS` (50 ms)
after its first fragment arrived. The head unit needs no end
fragment: it is the stream's head-of-line block, nothing can
deliver past it, and a dropped UNIT_END fragment would otherwise
wedge the stream forever -- its bitmap alone names the steps whose
bytes arrived, and the server re-sends only the clear-step pieces. A
known-incomplete later unit (its end fragment arrived, so the
count is known, and a bit under the full mask is clear) is also
reported, up to 32 entries.

**The head-unit silence report.** When the client has heard NOTHING
about the head unit for `UNIT_REPAIR_AFTER_MS` (50 ms), it reports
the head unit with an empty bitmap. A report for a unit the server
has not sent yet is harmless: the server re-sends only sent
clear-bit pieces. A report repeats no sooner than the repair
interval.

### 8.5 Reports and repair

**The step bitmap.** Both repair bitmaps -- the reply's (REPORT
and the GRANT piggyback) and the request's (ASM_REPORT, section 7)
-- are 64 bits over fixed 16 KiB steps of a unit
(`REPAIR_STEP_BYTES`), whatever the frame size (decision D6,
REVIEW.md): bit k SET means every byte of step k of the unit is
held -- every fragment overlapping the step has arrived. 64 x 16
KiB covers the whole 1 MiB unit. A step that straddles two frames
is repaired by re-sending both pieces; that is the accepted
amplification under loss (at MTU 1500 one lost 1.4 KiB frame
re-sends the 12-13 frames of its step, 16-18 KiB; measured: one
lost frame in a 1 MiB reply cost one REPORT and 13 repair
datagrams).

A report names (unit, bitmap) pairs; a SET step frees the server's
pooled frames lying fully inside it (the client holds every byte of
the step, so it will never need them re-sending); a CLEAR step asks
for its bytes. The server re-sends exactly the already-sent pieces
of every clear step, from their pooled frames, each with a fresh
packet number, taking no packet credit. A piece is re-sent for a
clear step only when every piece of its unit overlapping that step
has been sent: a window-limited unit still in flight is not
duplicated. The re-stamp happens in place -- the
encoded datagram of each sent fragment is cached in the outbox (a
pooled frame), so a repair is a re-stamp and a send, not a
re-encode -- and it recomputes the header CRC (the CRC covers the
packet number). The server patches `sent_packets`: the fragment's
entry points at the new number.

Every GRANT piggybacks the same bitmaps (base unit plus count), so
a re-grant acknowledges everything that arrived since the last
report.

A report for a unit at or below the released frontier with a clear
bit gets no repair: the server ends the stream with
CODE_REPAIR_UNAVAILABLE (0x0FF5) as that unit's single fragment and
frees the stream's frames (the client released the unit, so by its
own account it already has it).

**No per-frame ACK exists in this class.** A bulk stream's loss is
recovered by the unit-bitmap REPORT only; an ACK for a bulk stream is
validated and ignored, counted. Bulk sends no per-frame ACK; an ACK
frame arriving on a server is validated and ignored.

### 8.6 The server send half

Background on the shape: a streamed fragment takes a packet number
but no packet credit. Its bounds are its own byte window
(`window_bytes_blk`, the bytes of sent-but-not-released fragments
across all streams), the frame pool, and the grant.

A body is cut into fragments of at most the session's negotiated
frame size (section 2), each one datagram carrying the reply
header. A unit's last fragment carries `UNIT_END`, and the stream's
last one also `LAST`. A missing piece's bytes return to the account
when its pooled frame is released: by a step bitmap, by the
GRANT-carried frontier, or by expiry.

**The pump.** The pump is fair: every outbox gets one turn per pass
(at most one fragment), passes repeat until nothing more can leave,
and the starting outbox rotates each poll. Streams interleave at
fragment granularity instead of the first stream draining the window.
One fragment per turn: a burst of a whole 1 MiB unit (17 datagrams)
overruns a loopback socket buffer and wedges the stream's tail.

**Retention.** Every sent fragment exists only as its pooled frame,
until a report bitmap or the GRANT-carried frontier frees it. The send buffer is
stream-keyed: a sent fragment leaves recovery scope when its frame
is released by a bitmap bit, by the frontier, or by expiry. The dedup entry
holds no payload for a stream -- only the executed id (REVIEW.md R5),
not a copy of the stream.

**Expiry.** The send buffer leaves when it is done or dead. Done
means every sent fragment's pooled frame is released (by report
bitmaps or the frontier) AND every unit is released-to. Dead means the outbox
expires: at deadline + 60 s grace, or, for a no-deadline stream
(deadline 0), at 60 s of idleness measured from the last send,
retransmit or ACK that newly acked something -- a poll is not
activity. An outbox that has not sent yet is never expired by
idleness: it holds no credits. The frames held by the outbox
release with it, so a dead or silent client cannot drain the byte
window for good, even without a deadline.

**Per-peer ceiling.** A peer that holds frames while another peer
also does is capped in BYTES of held frames: `peer_ceiling_num` x
`pool_bytes` / `peer_ceiling_den` (a fraction of the pool; the
contested ceiling, see config.md's Per-peer table). The gate is
checked per fragment, so a peer holds at most the ceiling plus one
unit's fragments past it. Retransmits bypass the cap. An uncontested
peer uses the whole pool.

### 8.7 Incremental server push

A handler can return `HandlerOutcome::StreamPush(rx)`: the receiving
end of a bounded channel (`sync_channel`) that the handler, or a
thread it started, sends batches of messages on. The session drains
the channel into the outbox as the pump runs: each batch becomes
pieces continuing the unit numbering. The session holds the NEWEST
batch back: only when the next batch arrives is the held one known
not to be the last, and when the producer's channel closes the held
batch carries the LAST flag, so the client's stream completes.
Draining stops once the unsent body bytes (held batch included)
reach `PUSH_BACKLOG_BYTES` (4 MiB), so a producer whose stream
nobody consumes blocks on its full
channel -- that block is the backpressure that reaches the
producer. A producer that closes its channel without ever sending
leaves an empty outbox, which is refused as the stream's single unit.
When the stream expires, is shed, or is cancelled, the outbox's
receiver is dropped and the blocked producer's next send fails, so
it exits.

### 8.8 Defences on the streaming path

**The stream cap.** New streaming RPCs are refused with
RESOURCE_EXHAUSTED (0x0FF3) once the peer holds `peer_max_streams`
concurrent outboxes (64 by default, per config.md's Per-peer table).

**TOO_LARGE.** A reply message whose body exceeds 1 MiB (`UNIT_BYTES`)
is refused whole as TOO_LARGE (0x0FF4) instead of being split.

**The pool watermarks** (re-checked at every poll and at the
admission of each new stream; percent of `pool_bytes` in use; the
constants are in config.md's Constants table):

- pause (at 70 percent): new streams are admitted only from peers
  that hold less than their floor (`peer_floor_bytes`) -- a peer
  under its floor keeps being served;
- shrink (at 85 percent): no new streams at all; a new streaming
  request is refused with OVERLOADED (0x0FF2, "pool pressure"),
  and the refusal is not recorded in the dedup table;
- shed (at 95 percent): every live bulk stream is ended with an
  OVERLOADED final unit (a single FIRST | UNIT_END | LAST fragment,
  sent as the next unsent unit) and the outbox's pooled frames are
  freed, so the pool drains below the resume mark;
- resume: the level falls back to none only once the pool's fill
  drops below 50 percent (hysteresis -- the falling fill between
  the resume mark and the pause mark keeps the level latched).

## 9. Flow control

| Class | What bounds the sender | Default | What releases it |
| --- | --- | --- | --- |
| `lat` | `Budget`: at most `max_unacked_frames` unacked frames, and the sum of their datagram lengths may not exceed `max_bytes` (default `max_unacked_frames x frame_size`; `with_max_bytes` sets it explicitly) | set at session construction; no wire default | a reply acks its request packet by name; a deadline releases the credit |
| `blk` | `window_bytes_blk` (the bytes of sent-but-not-released fragments across all streams) plus the client's grant (`grant_bytes_max` bounds the client's per-stream outstanding units) | 16 MiB window | a SET step in a report/GRANT bitmap frees every pooled frame lying fully inside the step; the GRANT-carried frontier frees every unit at or below it; expiry frees them all |

The latency class is credit-gated on both frames and bytes: a submit
that finds the window full is refused with `NoCredit`, and a
datagram that alone exceeds the byte window is refused with
`OverBudget`. The bulk class is numbering-only on the wire: a
fragment takes a packet number but no packet credit, is bounded by
its own byte window, the frame pool and the grant, and its bytes
return to the account when the pooled frame is released -- by a
bitmap, by the GRANT frontier, or by expiry. Small replies and the ACK are
numbering-only and charge nothing.

## 10. Failure table

One row per failure: the failure, what the client does, what the
server does, and what the caller sees. The small and streaming paths
share the same rows; no row is duplicated.

| Failure | Client does | Server does | Caller sees |
| --- | --- | --- | --- |
| Malformed datagram (wrong magic, version, CRC, length, session id, or 36-byte header mismatch) | - | drop, count malformed; the frame is never parsed | nothing |
| Declared length != buffer length | - | drop, count malformed | nothing |
| DATA frame whose length != payload | - | drop, count malformed | nothing |
| Unknown frame type | - | drop silently | - |
| Fragment past the unit bound (offset + body > 1 MiB), FIRST off zero, or LAST without UNIT_END | - | drop, count malformed before any state change; never delivered | nothing |
| GRANT with kind > 1, rpt_count > 64, overflowing report range, or body length != 24 + 8 x rpt_count | - | drop, count malformed | - |
| Datagram of reserved type 5 | - | drop silently (unknown frame type) | - |
| REPORT with count == 0, count > 32, or body length != 9 + 12 x count | - | drop, count malformed | - |
| ACK with body length != 21 + 2 x count or a run of 0 | - | drop, count malformed | - |
| HELLO with body != 34 or versions == 0 | - | drop, count malformed | - |
| HELLO_ACK with body != 53 or version != 2 | - | drop, count malformed | - |
| Header version other than 2 on a live session | one `Event::HandshakeFailed { VersionMismatch }`, terminal: no further HELLOs | drop at the header, count malformed | nothing (the peer is on another wire version) |
| Request with no handler | - | reply UnknownOp status; the entry is recorded | the error, the request id echoes back |
| Duplicate request id | - | stored reply; the handler does not re-run | the original reply |
| Pool under pressure (pause watermark) | - | answer with OVERLOADED (0x0FF2), recorded in the window | the error; a re-send replays it -- the caller retries under a fresh id |
| Request past a per-peer stream or pending cap | - | refuse with RESOURCE_EXHAUSTED (0x0FF3), recorded in the window | the error; a re-send replays it -- the caller retries under a fresh id |
| Reply message body > 1 MiB | - | refuse the stream with TOO_LARGE (0x0FF4); the stream is refused whole | the error |
| Deadline passes before the reply | TimedOut event; the in-flight entry and credit are released; late replies dropped | the dedup entry stays in the seq window until the base prunes it | TimedOut |
| Deadline passes mid-stream | TimedOut; the stream's receive state is freed; late chunks dropped | the dedup entry stays in the seq window; the outbox lives until deadline + OUTBOX_GRACE_MS | TimedOut |
| Message past the credit grant | - | the client drops and counts malformed; the stream keeps going | nothing |
| Duplicate frame (retransmit) | nothing new (the reassembler drops contained duplicates) | - | nothing |
| Chunk k arrives with k-1 missing | - | keep sending while credits hold | - |
| Chunk k arrives after k-1 | StreamChunk for every newly-complete message, in order | - | - |
| LAST message delivered | StreamChunk then StreamCompleted | final pure-release GRANT frees the send buffer's last units | - |
| Error status on a message | StreamChunk (the error, as a reply) then StreamCompleted | stream is over; no more messages | - |
| Replay of the request | small RPCs: chunks replay from the first message; an in-progress stream resumes below the resume point (the handler does not re-run; the outbox's retained frames serve the resume), a duplicate with no progress is dropped, a finished one gets CODE_REPAIR_UNAVAILABLE (0x0FF5) | handler does not re-run; frames of units the client has are freed; the units above the point that are retained are re-sent | the resume or the error |
| Unknown stream id in a report (or ACK for a stream the server does not hold) | - | ignore and count (never in the garbage window) | - |
| Request that has not retained the units it was asked to report | - | end the stream with CODE_REPAIR_UNAVAILABLE (0x0FF5) as that unit's single fragment | the error |
| Outbox expires (deadline + grace, or idle with no deadline) | - | drop the outbox; the held frames release; a dead or silent client cannot drain the window; late frames dropped; the byte window survives; the dedup record stays in the seq window | - |
| Malformed-datagram blackhole | - | drop at the door, counted; the penalty doubling rule applies | nothing |

## 11. What is deliberately not here

Each item below is out of scope for this wire, with the reason. A
technical phrase like "the frame pool" or "the repair timer" is
fine: the outline is about scope, not about every absent feature.

- FIN, RESET_STREAM, GOODBYE, STATELESS_RESET and PING / PONG have
  codecs (or only type numbers) but no caller; a body for either
  of the no-codec frames decodes to nothing. Cancellation of an RPC
  uses RESET_STREAM at the caller level, not on the wire.
- The ACK frame has a codec, but no session sends one; the latency
  class's reply is the acknowledgement. Bulk sends no per-frame ACK.
- Staged RPC (independent streams): not built; the wire reserves
  the op tag. Each follow-up gets its own design note when it is
  implemented.
- RDMA explicit slots for streaming: the slot grant kind exists in
  the frames; the RDMA bearer is a stub.
- RDMA explicit slots for the re-grant: the re-grant carries only the
  UDP count; the slot grant kind is reserved.
- RTT measurement and the time-threshold timer: not built. The gap
  it leaves, stated plainly: a lone request or the last packets of a
  burst are never declared lost, because nothing later is ever
  acked. For the authoring layer's one-outstanding-call client, a
  lost request is a timeout, not a retransmit -- loss recovery has no
  content there until a timer exists. The blk repair timer (50 ms) is
  a fixed, conservative default and is not RTT-sampled either.
  The design, RFC 9002-style, is a time threshold of `max(kRTT,
  kGranularity)` with SRTT samples taken from reply arrivals.
- A `stream_push!` macro or convenience wrapper around
  `HandlerOutcome::StreamPush`: the channel is built by hand on this
  wire, and batch splitting inside the channel (a batch is whatever the
  producer sends) is not part of this protocol.
- Congestion control beyond the fixed window: out of scope by
  design; the window is the budget.
- Packet-number wrap: closed. Numbers are 64-bit on the wire with
  serial comparison, so no wrap or half-window ambiguity exists.
- Selective ACKs beyond the (gap, run) ranges the ACK frame already
  carries: moot for bulk (no per-frame ACK); the latency class acks
  one request packet per reply.
- Migration and path validation: out of scope by design; the
  protocol defines a trusted, single-path fabric. Path-MTU
  discovery is not a protocol mechanism: the bearer discovers the
  path MTU at bind (`BatchIoUring::bind_for_path`, which also turns
  on path-MTU discovery, so an oversized datagram fails with
  EMSGSIZE -- counted in the existing refusal counters -- instead of
  being IP-fragmented), and the negotiated frame size keeps every
  frame inside it (section 2).

## 12. Test anchors

| Test file | What it pins |
| --- | --- |
| `tests/alloc.rs` | the allocation harness: a steady-state stream drive reports its allocation count and the session counters |
| `tests/grants.rs` | the explicit stream grant: the client grants initial units at submit, the server sends only granted units, the client drops fragments of ungranted units, and re-grants at half the outstanding grant |
| `tests/isolation.rs` | class isolation on the wire: the bulk and latency classes leave on separate sockets, and the latency socket is drained first |
| `tests/limits.rs` | the enforceable limits: per-peer stream and pending caps, the dedup bounds, the contested ceiling, and the expiry knobs |
| `tests/multi_frame.rs` | unit fragmentation: one unit arrives as several DATA frames, the 11-byte reply header travels with each, the client reassembles by offset, malformed fragments are counted and dropped |
| `tests/negotiation.rs` | the HELLO/HELLO_ACK frame-size negotiation over real bearer pairs: the smaller offer wins, both sides cut at it, and an old-version peer is refused with one `HandshakeFailed { VersionMismatch }` |
| `tests/probes.rs` | allocation and copy-cost probes on the small-RPC round trip; measurement tools, not gates |
| `tests/recovery_exchange.rs` | loss recovery over a lossy bearer: retransmission, exactly-once, in-order delivery |
| `tests/regression.rs` | one regression test per archived review finding, pinning the fixes |
| `tests/session_exchange.rs` | the two-peer RPC round trip: submit, dispatch, reply, match by request id |
| `tests/stream_exchange.rs` | the streaming RPC round trip: StreamChunk per message in order, StreamCompleted when the LAST message is delivered |
| `tests/typed_exchange.rs` | the typed authoring layer end to end over a real UDP pair: server registration and client calls, including server errors and malformed payloads |
| `tests/udp_exchange.rs` | the two-peer loop: client sends, server receives and replies, client receives and acks |
| `tests/units.rs` | the server's unit splitter: a body goes out as fragments of the session's frame size (17 on loopback); a body above 1 MiB is refused whole as TOO_LARGE |
| `examples/bench_stream.rs` | the bulk-streaming benchmark: back-to-back streaming RPCs over UDP loopback; the bulk baseline |
