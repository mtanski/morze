# Shinkansen: the network engine

Shinkansen is the network engine: the transport, its RPC, and the client
library the services build on. One wire format over a UDP bearer we own
and an RDMA bearer; one engine; every process in the system speaks it:
the node, the S3 front end and the NVMe-oF service.

The protocol in one sentence: one wire format, one engine, two bearers:
an RPC header followed by a stream of frames, with loss recovery for the
packet layer, delay-target congestion control, message-granularity credits
and slots, and an idempotent RPC surface. Every process speaks it: the
node, the S3 front end and the NVMe-oF service.

Read in order:

- docs/network/protocol.md -- the wire, normative: datagram header, frame
  types, the RPC header, sessions, dedup and replay, the latency and bulk
  classes, flow control, the failure table.
- docs/network/config.md -- every knob and constant, with defaults, ranges
  and the per-machine-class profiles.
- models/shinkansen/ -- the three Quint specs and the checked properties.
- docs/network/rpc-layer.md -- the typed authoring layer on top of the wire.
- docs/network/client.md -- the client library's own decisions.

Three stages run through the design, with one rule above all: every limit
is a knob, and every knob ships with the behaviour it configures and a row
in the reference. The stages: defend first (bound every per-peer and
per-stream resource, partition the server's credits, cap dedup and outbox
memory, close the holes); make bulk slot-driven, on wire v2 (the receiver
grants slots, the sender writes only granted slots, a unit is repaired
from its 16 KiB step bitmap; outstanding becomes bytes sized from the
bandwidth-delay product, with the frame size negotiated per session
from the path MTU); batch at the bearer (the
syscall-per-datagram bearer is the wall; GSO/GRO, sendmmsg/recvmmsg or
io_uring provided buffers, and a frame pool take it down). What is built
is described as built; what is planned is named as such with its reason.

## N3. Layering

Figure S1. Four layers, two bearers.

```
  ops        request, response, fetch, cancel: a command in, a completion out
   |
   streams    ordered messages, many per session, independent of each other
   |          credits, frames, reassembly
   flows      reliable packets between two engines, one congestion window each;
   |          a flow is a session times a class
   bearers    UDP (kernel sockets, AF_XDP later)      RDMA (RC queue pair)
```

Flows are Pony Express's lower layer, streams and ops its upper layer,
bearers its drivers. Two things differ: one wire format serves two
bearers, and a flow is always (session, class).

The engine is a thread-per-NIC-queue role. The lane reactors beside it
own devices and storage work; both roles run the same small loop. One
reactor per lane owns devices and storage work (devices, io_uring,
checksums, index, commits, GC, scrub, repair jobs). One engine per NIC
queue owns sockets, sessions, streams, credits, frame pools, RDMA queue
pairs and completion queues. Both roles are built as the same small
runtime (pollers, a timer wheel, SPSC rings), pinned and budgeted, and
communicate through SPSC rings only. The full design, the loop, the
invariants and the build approach are in `docs/reactor/reactor.md`. Two
roles are why the engine exists as a separate process or role: the
transport holds no storage state, so it can be swapped for the edge
services without touching the node.

## N4. Wire format

Every packet starts with a 36-byte common header, then a frame of one
type. Integers are little-endian.

```
  0                   1                   2                   3
  +---------------+-------+-------+---------------------------------------+
  | magic "SK"    | ver   | type  | flags                                 |
  +---------------+-------+-------+-------------------+-------------------+
  | length        | class | hlen  | reserved          | session id         |
  +---------------+-------+-------+-------------------+                   |
  | session id (continued)                                            |
  +-------------------------------------------------------------------+
  | packet number                                                     |
  +-------------------------------------------------------------------+
  | header CRC32C                                                     |
  +-------------------------------------------------------------------+
```

- `magic`, `ver`: a receiver drops anything else in O(1).
- `type`: HELLO, HELLO_ACK, DATA, ACK, GRANT, PING, PONG, FIN,
  RESET_STREAM, GOODBYE, STATELESS_RESET, REPORT (the bulk-class
  step-bitmap request). Optional extensions go after the header
  (`hlen`), so new frame types need no version change.
- `flags`: header flags, u16, always 0 in v2: no ECN-echo or "ack only"
  bit is defined in code.
- `class`: 0 `lat`, 1 `blk`. Also implied by the UDP port; carried so a
  packet read from the wrong queue is detectable.
- `session id`: 64 bits, chosen by the responder at HELLO_ACK. Packets
  with an unknown id are answered with STATELESS_RESET and dropped.
- `packet number`: 64 bits per flow (wire v2), monotonically increasing,
  never reused inside a session (serial comparison).
- `header CRC32C`: always. Payload CRC is negotiated per class; the
  storage digest remains the authority for chunk data.

Frame bodies:

```
  DATA     stream id (4)   message seq (4)   offset (4)
           length (4)      flags (1: FIRST=1, LAST=2, UNIT_END=4)
           payload...
  ACK      request id (8), credits (4), largest (8), count (1),
           then (gap, run) byte pairs -- one byte each, first gap 0
  GRANT    request id (8)   first_unit (4)   n_units (2)   kind (1)
           rpt_first_unit (4)   rpt_count (1)   released_to (4)
           then rpt_count x 8-byte step bitmaps (a contiguous run
           from rpt_first_unit; bit k SET = step k of the unit -- 16
           KiB, REPAIR_STEP_BYTES -- fully held)
           (n_units 0 = pure release: frontier only; type 5 CREDIT
           retired when the frontier folded into this frame)
  REPORT   request id (8)   count (1)
           then count x (unit_seq (4), bitmap (8))
  HELLO    nonce (8)   versions (2)   feature bits (8)   time (8)
           max message (4)   frame size (4)   -- 34 bytes total
  HELLO_ACK  session id (8)   version (1)   feature bits (8)
           initial packet number (8)   time (8)   reset token (16)
           -- 49 bytes total
```

Feature bits: `RDMA_RC`, `AF_XDP`, `ECN`, `HW_TIMESTAMPS`, `PAYLOAD_CRC`,
`UDP_GSO`. Both ends compute the intersection at HELLO. The
handshake is live: clients open with HELLO on first poll (100 ms
nonce-stable retry), the server assigns session ids idempotently
per (peer, nonce) and hard-rejects version mismatches, and
submits gate on assignment (protocol.md, section 5).

Stream ids: odd are opened by the client, even by the server (pushes).
A message is at most 2^32 bytes; a payload unit is 1 MiB
(`UNIT_BYTES`).

The normative detail -- every body length, every bound, every status
byte -- is in `protocol.md`, sections 2 and 3; nothing here overrides it.

## N5. Flows: reliability and congestion control

Loss recovery follows RFC 9002 (QUIC's loss detection): packet
threshold 3, time threshold 9/8 of the round trip, a tail loss probe,
and a retransmission timeout. The changes: one packet-number space
per flow, not three, and the retransmission timeout starts at 1 ms and
is lowered only from measurements. Only the packet threshold is
implemented (latency class; the time threshold is open; bulk repairs
from REPORT bitmaps, never from an ACK).

Why RFC 9002 and what it costs at speed. RFC 9002 is a sound base and is
kept as the loss detector: packet threshold 3, time threshold 9/8 of the
round trip, a tail loss probe, and one retransmission timeout. The
defaults in RFC 9002 are tuned for internet-scale RTTs and moderate
bandwidth, so three things change for 10-100+ Gebi/s:

- The timers are wrong for our links: the PTO floor is 1 ms and the
  time threshold is a multiple of the round trip, which is good for
  1-100 ms RTTs, not for the 1-10 us fabric delays we aim for. The
  retransmission timeout starts at 1 ms and is lowered only from
  measurements.
- The congestion controller is not inherited from QUIC: RFC 9002 is a
  spec for detection, not control. At very high throughput the
  controller is Swift's delay-target additive increase: separate fabric
  and endpoint windows, pacing, no PFC -- rather than QUIC's default
  CUBIC/Reno-style pacing. QUIC's loss-detection primitives remain the
  detection backbone; Swift supplies the windowing.
- There is no delayed acknowledgements in the data-center case. We keep
  ACK generation immediate (Swift: no delayed ACKs), and we pace when
  the window drops under one packet.

So the answer is: yes, the loss-detection design is good, but it is not
the whole story. The limiter at 10-100+ Gebi/s is the congestion
controller, the pacing, the ACK discipline and the per-flow receive
budget, not the detection algorithm itself.

Acknowledgements. Every packet may carry ACK ranges. A response that
leaves within a few microseconds carries the acknowledgement of the
request. Otherwise the receiver sends a pure ACK after 50 us, so no
acknowledgement is ever delayed by more than that (Swift: no delayed
acknowledgements). Bulk (`blk`) sends no per-frame ACK at all; loss is
repaired from unit bitmaps (REPORT); the ACK path survives for `lat`
only.

Timing. The ACK carries when the packet reached the NIC and when the host
processed it. The sender derives fabric delay and endpoint delay, as
Swift does, and keeps a window for each; the smaller one applies.
Software timestamps on virtual NICs, hardware when present.

Congestion control is Swift-style: additive increase, a multiplicative
decrease proportional to the excess over the target and once per round
trip, pacing whenever the window falls under one packet, and a ceiling
instead of a floor on the initial window because flows are long-lived.
Start targets: fabric delay 20 us above the base round trip, endpoint
delay 50 us. ECN is a second signal when both ends have it.

Per class. `lat` and `blk` have separate windows and targets. Bulk
traffic yields to latency traffic on the same session.

Long-lived. Flows are created at session open and kept open, so no RPC
pays for slow start.

Receive memory is bounded by packet credits, not by the sender's
window: see N6. What is built here is the packet threshold and the
flight-budget window; the time threshold and delay-target congestion
control are not built. The open RTT-timer design: a time threshold of
`max(kRTT, kGranularity)` with SRTT samples taken from reply arrivals,
landing with the reactor timers (which is when deadline expiry stops
being driven by the caller's `poll(now_ms)`). The latency class has no
RTT-timer path; the bulk repair timer (50 ms) is not RTT-sampled either.
For a lone lost request (or the last packets of a burst) there is no
later ACK to declare loss, so loss recovery has no content there: on the
authoring layer's one-outstanding-call client a lost request is a
timeout, not a retransmit, while no timer exists.

What is in place for loss, the inventory:

- `Flow` (transport/flow.rs): packet numbering, the byte window,
  `on_ack_packet` (used by the latency class's reply-acks-request), and
  the RFC 9002 signals: `needs_retransmit()` (packet threshold 3: an ACK
  naming n+3 or later arrived, so n is lost) and `time_threshold_ms`
  (9/8 of the RTT; wired in a later step, when RTT samples exist).
- `Stream` (transport/stream.rs): the reassembler. Buffers frames of
  incomplete messages, drops frames fully contained in stored ones
  (duplicate retransmits are free), delivers whole messages in seq
  order, stalls behind a gap.
- Server `StreamOutbox` (client/session.rs): every sent streaming
  fragment is kept as a pooled frame; a REPORT/GRANT bitmap or the
  GRANT-carried frontier releases it.
- Client dedup + `DedupTable`: a replayed request gets its recorded
  reply served; the handler does not re-run. A finished stream is
  never replayed (the entry holds no payload, REVIEW.md R5): its
  duplicate gets the un-retained refusal. A replayed streaming request carrying a
  resume point resumes the in-progress stream -- the frames of the
  units the client has are freed and the units above the point are
  re-sent; a duplicate with no progress is dropped; a replay of a
  finished stream gets `CODE_REPAIR_UNAVAILABLE`.
- The request packet itself is kept in the client's `InFlight` entry
  (packet number, op, payload, message_seq); the reply acks it.

The interaction, per loss:

| Loss | Detection | Recovery | Why it is exactly-once |
| --- | --- | --- | --- |
| Request datagram lost | client flow threshold / deadline timer | client re-sends request, fresh packet number | server dedup: handler ran once; stored reply replayed |
| Small reply lost | request stays unacked | client retransmits request | dedup replay sends the stored reply again; client had dropped the id, so the second copy is ignored (unknown id) |
| Streaming message k lost | the client's repair timer reports the incomplete unit's bitmap | server re-sends exactly the already-sent pieces of the clear steps, from their pooled frames, fresh packet number, no packet credit | client reassembler drops contained duplicates |
| Client died mid-stream | server outbox deadline (+60 s grace) | entry freed, held frames released, dedup retains the record | late frames dropped; the byte window survives |
| Reply arrives after client gave up | client: unknown request id | datagram dropped | no event, no credit, no state |

Client-side retransmission of requests: the client retransmits a request
when its flow declares the request packet lost (packet threshold; no
timer path). On each poll, before expiring deadlines, every in-flight
entry whose packet number is below `max_acked - packet_threshold` and
has no ACK is re-sent: the request is rebuilt from the stored payload
under a fresh packet number (numbers never repeat; the receiver's flow
would mis-account an old number). A retransmit does not reset the
request's deadline; when the deadline passes, the request is abandoned
exactly as before (timed out; credit released; late replies dropped).
A small RPC retransmits through its deadline; no exponential
backoff: the packet threshold already spaces retransmits (three later
ACKs must arrive first), and localhost/LAN loss is bursty, not random.

Server-side retransmission of replies: small replies are numbering-only
(they do not consume flow credits), so they cannot be flow-retransmitted;
they are re-sent by the client's request retransmit hitting the dedup
replay. Streaming replies have the outbox: the client reports an
incomplete unit's step bitmap, and the server re-sends exactly the
already-sent pieces of the clear steps it has sent, from their pooled
frames, each with a
fresh packet number; the re-stamp recomputes the header CRC (the CRC
covers the packet number; a re-stamp that leaves the old CRC produces a
datagram every receiver drops as malformed). Repair takes no packet
credit and never enters the shared packet window, so a retransmit storm
cannot exceed the byte window.

Client-side reassembly: every DATA datagram on the reply path is fed
into the receiving RPC's reassembler regardless of order or duplication.
Duplicate frames are ignored; out-of-order frames are buffered; messages
surface when the gap fills, in seq order, one `StreamChunk` each. The
per-message status and code travel with the message, not taken from the
last arriving datagram, and the LAST flag completes the RPC when the
LAST message is delivered -- not when a datagram carrying LAST merely
arrives. Incomplete units are reported, not acked: a gap keeps the RPC
open and the repair timer reports the head unit's bitmap (and any
known-incomplete later unit) once the interval has passed, so the
server re-sends exactly the missing fragments.

## N6. Streams, credits and slots

- **Delivery unit.** A message on a stream is delivered once, in order
  with the stream's other messages, only when complete, as a list of
  frames. A lost fragment stalls that message and nothing else.
- **Two credit kinds**, as in Pony Express and eRPC:
  - *Packet credits per flow.* The sender may have at most C packets
    unacknowledged on a flow; each ACK returns credits. C times the
    frame size is the receive budget of that flow (start: C = 2048 with
    8 KiB frames, 16 MiB per flow). This, not the congestion window, is
    what protects memory.
  - *Message credits per stream.* The receiver grants n units of at most
    M bytes; a unit is sent only under a grant; credits return when the
    application has released the unit's frames. A message is a 1 MiB unit
    of fragments at the session's negotiated frame size, the grant is a
    count of units
    (`grant_bytes_max`, default 16 MiB = 16 units), re-granted once half
    is delivered, and a long stream is not capped by a message count.
- **Grants are slots.** On UDP a grant is a count: the receiver's engine
  places packets into frames and assembles the message. On RDMA a grant
  is a list of explicit slots (address, rkey, length, index) and the
  sender writes exactly there. The RPC layer sees one kind of grant.
- **RPCs carry their own grant.** A request carries the reply grant, so
  a reply needs no extra round trip.
- **Fixed request slots.** Following eRPC, a server posts buffers for a
  fixed number of concurrent requests per session (start: 64), which
  bounds per-session state.
- **Aborting.** RESET_STREAM abandons one message; the receiver frees
  its frames and credits return. Cancellation of an RPC uses it.

Figure S2. One RPC, both bearers. Frames are descriptors, never copies.

```
 client lane      client engine          server engine        server lane
    |  op           |                                   |                   |
    |------------->| request + reply grant             |                   |
    |               |-- DATA(req), pkt n, class lat ---->|                   |
    |               |                                   | request complete  |
    |               |                                   |------------------>|
    |               |                     reply message |<------------------|
    |               |<-- DATA(reply) + ACK(n), pkt m ----|                   |
    |  completion   |--- ACK(m) ----------------------->|                   |
    |<--------------|                                   |                   |

 UDP: the server engine copies each packet into a frame it owns.
 RDMA: the server engine gets slots (address, rkey) in the grant and
       RDMA-writes the reply into them, then one SEND with the slot index.
```

The slot rule, the property most worth checking formally:

> A slot has exactly one owner at any time: the receiver, or the single
> sender it was granted to. A sender writes only slots it owns. Ownership
> returns to the receiver when the message is complete, and a slot is
> granted again only after the application has released it.

Why grants and bitmaps beat packet ACK ranges, the trade the engine
made:

| | packet ACK ranges | grants and bitmaps |
| -- | -- | -- |
| Reverse-path frames | one per data frame | one per 50 us per flow, or per unit |
| Bytes of ACK per 1 MiB | ~16 frames x ~60 B = ~1 KB, in 16 packets | 2 B per unit, piggybacked |
| Sender work per report | range walk, per-name release, O(window) | O(1) slot release |
| Loss signal | three later acks | unit timer + bitmap |
| Receive memory bound | frame credits x frame size (a count) | the slots, by construction |
| Bookkeeping per frame | packet number, acked flag, cached copy | a bit |

The receiver's memory bounds the sender, not the other way round: on UDP
the grant is a count the engine turns into frames; on RDMA it is the
list of slots the engine is served into. The receiver keeps the frames,
counts what it holds, and re-sends only what its own bitmap says is
missing.

## N7. RPC

RPCs are Pony Express operations: a command goes in, a completion comes
out. Three kinds cover storage:

| Kind | Messages | Use |
| --- | --- | --- |
| Small | one request (one frame), one reply | metadata lookups, commits, heartbeats |
| Streaming | one request, a credited stream of reply messages | `GET_CHUNK` units, listings, map deltas |
| Staged | independent idempotent messages on separate streams | `APPEND_STAGED` uploads, parallel and unordered |

- **A stream is an RPC.** Small and streaming RPCs take one stream; the
  last reply carries FIN. Staged uploads use one stream per message so
  units do not wait for each other.
- **Request header** is the 64-byte header of the design (op, flags,
  tenant, epochs, request id, deadline, length, digest); the body follows
  as frames.
- **Exactly-once effect.** The server keeps a dedup window keyed by
  (peer, session) over sequential ids (session + per-session seq;
  sequential-ids.md), with the last reply for small results. A
  replayed request gets the same reply and runs nothing twice;
  expired ids are refused explicitly, never re-run.
- **Retry is policy, not transport.** While a stream lives, the flow
  layer retransmits its frames. The client library retries only to
  fail over: another replica, or a new session after a reset, with the
  same request id. That is the failure policy table in
  `client.md`, section 4.11.
- **Cancel** is RESET_STREAM from the client, or an `EXPIRED` reply from
  the server when the deadline has passed before execution.
- **Fetch** is the one compound RPC: one request naming several ranges
  and several grants, answered by several messages. It saves a round
  trip per chunk in a manifest, the way Pony Express's indirect read
  saves a round trip per pointer.

**The codec: scatter-gather native, with a copy fallback.** Serialization
is the tax on small RPCs. Cornflakes (SOSP 2023) reports Google at 9.6% of
fleet-wide cycles and Meta 6.7% in seven important services, all
Protobuf decode. Cornflakes copies small fields and sends large ones in
place, handing the stack the object itself; zBuffer (PPoPP 2026) drops
the schema metadata entirely, derives the field layout by static
reflection, and lets the NIC coalesce.

What the codec takes from them:

- The header is a plain `#[repr(C)]` struct and the payload is a list of
  slices. The codec emits an iovec list (a derive macro supplies field
  offsets) and the bearer sends the iovecs. Nothing is concatenated.
- Hybrid, per piece: pieces below a threshold (512 B to start, measured)
  are copied into the registered header buffer; larger pieces stay in
  place. A piece outside registered memory is always copied.
- Buffers come from registered pools, so "DMA-safe" is a property of the
  pool, not a per-I/O lookup, and the pool slot returned at completion
  is the credit. There is no separate reference count to miss the cache.
- Callers do not mutate a request's buffers while it is in flight (the
  Cornflakes contract). A payload that must change while in flight uses
  staged appends instead.
- Payload units (1 MiB) are always sent in place, one iovec each. The
  gain is on metadata RPCs and list replies, where a million small
  fields per second are the cost.

The authoring layer on top -- `service!`, `ServiceError`, the buffered
and incremental streaming clients -- is documented at
`rpc-layer.md`.

## N8. Copy budget

Principle P4, hot-path bytes move once. A frame is the unit of memory
everywhere: the kernel fills it, the engine passes it, the codec refers
to it, the lane consumes it as an iovec. Nothing gathers a message
into one buffer.

```
  path                      small message          1 MiB unit
  -------------------------  ---------------------  ----------------------------------
  kernel UDP, receive       1: kernel into frame   1: kernel into frames
                            (16 with UDP GRO)      (one frame per GRO
                                                   aggregate)
   kernel UDP, send          1: into skb            0: MSG_ZEROCOPY, one send
                            0 with MSG_ZEROCOPY    per frame with UDP GSO
  AF_XDP, copy mode         1: into frame          1: into frames
  AF_XDP, zero-copy mode    0                      0
  RDMA                      0: inline SEND        0: WRITE into a granted slot
                                                   into a posted buffer
```

Frames are provided buffers: each engine registers a frame ring per
socket (io_uring provided-buffer rings) so the kernel copies straight
into the frame that is then delivered. Two frame classes: small
frames for `lat` (4 KiB), bulk frames for `blk` at the session's
negotiated size -- the path MTU bounds it (`min(63 KiB, mtu - 92)`;
the wire cap is `FRAME_BYTES_MAX`, 63 KiB) -- so a 100-byte
RPC does not occupy a 63 KiB slot. The codec is scatter-gather native:
the header is copied into the first frame, pieces above 512 bytes stay
where they are. Pools are registered once, huge pages where available,
and serve both bearers; a session that changes bearer re-registers
nothing. Digests are computed over iovecs, without a preliminary
concatenation.

What exists at each site, counted on the reply path (client) and request
path (server), per datagram. Copies AND payload-sized allocations are
counted, because an accounting that lists only copies was blind to the
allocator, which was measured to be the largest cost of a 60 KiB round
trip.

| Site | Copy | Alloc (payload-sized) | Why it exists |
| --- | --- | --- | --- |
| bearer poll_recv into `recv_buf` | 1 kernel-to-user copy | 0 (reused) | unavoidable without io_uring / DPDK |
| `decode_datagram` / `decode_body` | 0 (borrowing) | 0 | the codec already returns slices |
| reply/request header fields | 0 (read in place) | 0 | integer fields, no allocation |
| message body `to_vec()` on the reply path | 1 | 1 | the reassembler owns frames; lifetime |
| `Reply` clones (collected, dedup record) | 1 | 1 | the dedup table keeps a copy (by value through `record_or_replay`, one clone, not two) |
| small-request `payload.to_vec()` at submit | 1 | 1 | the in-flight entry keeps it for retransmit |
| outbox message clone per send | 1 | 1 | the outbox holds the unsent pieces (body bytes); sent fragments stay in pooled frames, and the dedup entry keeps no payload for a stream, not a copy of it |
| retransmit datagram `clone()` | 0 (no clone; the slot is re-stamped in place) | 0 | sent fragments live as pooled frames; the retransmit re-stamps the slot |
| send-path build (`send_reply`, `send_stream_message`, `build_request_datagram`) | 0-1 | 0 (reused scratch) | the send path's scratch buffers are cleared, never shrunk; the datagram that leaves the session is one copy |
| reply body at the send boundary | 0 | 0 | `reply_fields` borrows `Ok`/`Chunk` bodies (`Reply::as_bytes`); only error messages are materialized |

The codec is already zero-copy: `decode_body` borrows the datagram and
hands back slices. The copies above are ownership boundaries, not codec
waste.

What is done:

- `decode_body` never allocates: frames parse as borrowed slices over the
  receive buffer.
- The streaming outbox keeps each sent fragment's datagram in a pooled
  frame slot (`transport::pool`) instead of a fresh `Vec<u8>` copy per
  piece. A retransmit re-stamps the slot in place (packet number plus
  header CRC) and sends straight from it. The frames return to the pool
  when the acked prefix advances, on the outbox's expiry drain, and when
  a fully-acked outbox is dropped. Measured (`tests/alloc.rs`, one 4-message
  stream, in-memory bearers, one retransmit in the drive): 86 allocations
  and 4 datagram clones per stream before the pooled cache; `datagram_clones`
  0 after; 68 allocations after the digests rework.
- A streaming reply's dedup entry holds no payload (REVIEW.md R5): the
  id is remembered as executed, and no per-unit hash runs. The server's
  per-stream memory is the outbox's unsent pieces plus the pooled
  frames of the sent ones; an in-progress replay resumes from the
  retained frames and a finished one is refused, so the handler never
  re-runs and nothing is re-answered from a clone.
- A sent fragment has one copy (the pooled frame); unsent pieces hold
  their bytes for the send.
- The bearer's single reusable `recv_buf` (taken with `mem::take` per poll)
  avoids a per-datagram allocation.
- The send path's three build buffers are session scratch, reused across
  sends. Before that, twelve payload-sized buffers were allocated and
  freed per round trip and a 60 KiB RPC paid 26 minor page faults per
  round (41 in memory); glibc trims the freed pages and faults them
  back in. After: 0 faults at every size, with the default allocator
  (`tests/probes.rs`, `p5_faults_udp_vs_inmem`).

What the ownership-boundary copies cost, and what removes them:

- `Arc`-ed receive buffers: the bearer hands out `Arc<[u8]>` + range;
  `Reply`/`Request` hold a slice handle into it instead of a `Vec`. One
  copy (kernel), zero after. This changes the public `Reply`/`Request`
  types. It is deferred: with a single-fragment unit the receive path
  is already one copy, and the rework only pays on a pooled-receive
  transport (io_uring, DPDK). A 4-message stream is 68 allocations in the
  built state, so the rework is premature while the open gaps remain.
- Batched dedup storage: the dedup table keeps one `Vec` per request (its
  reply bytes), not a cloned `Reply` tree; the streaming dedup entry is
  already payload-free. Same slice-handle prerequisite.
- The io_uring receive rings: the kernel-side copy becomes a ring buffer
  the engine borrows; the `recv_buf` hand-off disappears.

While those stay unimplemented, each copy is deliberate: bounded, counted,
and on paths where the correctness win (owned values, trivially safe)
outweighs one memcpy of a 64 KiB-max frame. Principle P4 is not "zero
copies everywhere"; it is "no accidental copies".

Measured on this box, release build, default allocator
(`tests/probes.rs`, `p5_faults_udp_vs_inmem`, UDP loopback vs an in-memory
bearer, p50 over 3000 rounds after a 200-round warm-up, minor page faults
counted from `/proc/self/stat`):

| Payload | UDP p50, before the buffer reuse | UDP p50, after | faults/round, after | in-mem p50, after |
| --- | --- | --- | --- | --- |
| 5 B | 10.0 us, 3 faults | 9.9 us | 0 | 2.1 us |
| 4 KiB | 11.0 us, 0 | 10.7 us | 0 | 2.8 us |
| 8 KiB | 12.1 us, 0 | 12.0 us | 0 | 3.0 us |
| 16 KiB | 12.2 us, 0 | 12.1 us | 0 | 3.9 us |
| 32 KiB | 14.9 us, 0 | 15.2 us | 0 | 5.5 us |
| 60 KiB | 60.2 us, 26 faults | 20.5 us | 0 | 9.4 us (was 64.2 us, 41 faults) |

With the heap pre-warmed via `MALLOC_TRIM_THRESHOLD_` (before the fix) the
60 KiB UDP round trip was 18.9 us: the buffer reuse reaches the same steady
state without touching the allocator. Sizes up to 32 KiB were never affected.

The gates `examples/bench_stream.rs` asserts: it prints a `control/data`
column (client `grants_sent + reports_sent + acks_sent` deltas
over the measured streams, divided by the server's `data_sent()` delta) and
panics after the sweep if any of the following do not hold, over the
measured streams of every shape:

- the server's `datagram_clones()` delta is 0 (no retransmit copy);
- the client's `acks_sent()` delta is 0 (bulk sends no per-frame ACK);
- for the 1 MiB shape only and only when the window is at least half a
  grant (8 MiB), `control/data` is below 0.02 (two control frames per
  136 data frames: a grant and a credit per half grant of 16 units); below
  8 MiB the number is printed and reported, not gated (a smaller window
  lets the 50 ms repair timer free the window, so the ratio is a
  property of the box, not the protocol).

The zero-allocation gate is NOT asserted: a 4-message stream is 60
allocations (the count pinned in `tests/alloc.rs`).

The 1 MiB units the design streams sit above glibc's 128 KiB mmap threshold,
where every allocation is a fresh mapping and no trim setting helps. The send-path scratch buffers grow to the largest payload sent and are
reused, so
a long-lived server that streams 1 MiB units pays the mapping cost once per
buffer, not per message.

## N9. RDMA bearer

The fastest clients and every node-to-node path use the same session,
stream, grant and RPC rules over an RC queue pair.

- **Flow is a queue pair.** One RC queue pair per (engine pair, class).
  WRITEs and SENDs are verbs work requests (libibverbs); the common
  header stays as it is, so a capture reads the same on both bearers.
- **Small messages** are one inline SEND into a posted receive buffer.
- **Large messages** are RDMA WRITEs of the fragments into the granted
  slot, then one SEND whose immediate data is the slot index. One
  completion per message, not per fragment.
- **Grants are explicit** (kind 1): address, rkey, length, index. The
  slot rule of N6 is what makes this safe.
- **RDMA READ** is used only to pull: `PULL_CHUNK` ranges, and a request
  body that the client registered instead of sent.
- **ACK frames** travel as SENDs on the same queue pair; RDMA's own
  reliability is not used for ordering, only for transport, so loss
  recovery and the two windows behave identically on both bearers.
- **Bearer choice** at HELLO: RDMA when both have it, else UDP. A
  deployment may force UDP for measurement.
- **Scale**: queue pairs equal engines times classes times peers. With
  4 engines, 2 classes and 1000 clients that is 8000 queue pairs per
  node, within RC limits. DCT is the later step if clients grow past
  tens of thousands.

## N10. Client library (pointer)

The client is a library built on the surface this engine exposes; the
full design, including the modes and the failure policy, is in
`client.md`:

- One crate, the engine code included, three ways to run it: embedded
  (library starts engine threads next to lanes), fused (host drives the
  engine through `poll()` and `submit()`), external (a separate engine
  process over shared-memory rings, Snap's shape).
- **Surface**: ops in, completions out. An op names a session, a class,
  a deadline, a request as a scatter list, and a reply grant.
- **Buffers** come from registered pools owned by the library, or from
  caller memory registered on first use and cached.
- **Modes** and **failure policy** (thin, map-aware, full) are both on
  top of the surface, in the client library (`client.md`).

## N11. What to specify, and what to check

The protocol needs four kinds of specification; the choice between prose,
an executable state machine and a declarative model is settled in favour
of the last.

1. Wire format: byte-exact, with golden vectors and fuzzed parsers.
2. Flow reliability and congestion: specified by reference (RFC 9002,
   Swift) with the deltas listed in N5.
3. Streams, credits, slots and RPC: the part worth a state machine and a
   fault-injecting simulator.
4. The client surface: Rust traits with doctests.

Properties for the third part, renamed to words so nothing collides
with the design principles:

| # | Property |
| --- | --- |
| the ordered-delivery property | Each stream delivers its messages once, in order, only when complete |
| the no-head-of-line-blocking property | A message on one stream is never held by another stream |
| the credit-conservation property | Frames in flight never exceed the frames posted; messages in flight never exceed the credits granted |
| the slot rule | A slot has exactly one owner at any time: the receiver, or the single sender it was granted to; the slot rule of N6, on both bearers |
| the exactly-once property | A request id executes at most once; every reply matches a request; a replayed request gets the first reply |
| the delivery property | Without loss and with fair scheduling, every message is delivered or its session is reset; every request gets a reply or an error |
| the session-integrity property | A restarted peer never accepts a packet of an old session |

The checked properties live in the three Quint specs under
`models/shinkansen/`:

- `shinkansen.qnt` -- the latency class. One flow, one request lifecycle:
  packet credits as the resource the transport never exceeds (bounded in
  frames AND in bytes), ordered exactly-once delivery, exactly-once
  answers, deadline expiry, admission (a new request that arrives while
  the server is overloaded is refused at the door, never recorded, never
  refused once it has a recorded reply). 12 invariants, no stream
  references; the latency-class verify falls back toward its earlier cost.
- `blk.qnt` -- the bulk class, standalone. One stream, one receiver, one
  sender: the receiver GRANTS units, the sender writes only granted
  slots, the application's RELEASE of a unit is what returns the slot,
  and the grant is the window. It checks loss and repair (a lost fragment
  never arrives unless re-sent; the receiver reports an incomplete unit;
  the sender re-sends from its retention ring at the same address; a
  re-sent fragment can be lost again; a fragment the receiver asked for
  and then received is never asked for again), replay resume (a replay of
  the request is a separate event carrying a resume point: every unit it
  claims is one the sender completed, and the replay re-sends only units
  above the resume point that the original stream sent -- never a unit
  the client already has), and grant-ahead (re-grant once at least half
  the grant's units are released, capped and never past the end of the
  stream). The grant has a unit view and a byte view that must always
  match. 19 invariants.
- `peer.qnt` -- the node's memory hierarchy, standalone. Two abstract
  peers over one pool of 7 units and an abstract "other" load; grants
  are tagged lat or blk. Checks the watermark ladder: a peer never
  exceeds its ceiling, the pool is never over-issued, the shed removes
  only bulk, and the watermark level, once engaged, clears only below
  the resume threshold. 7 invariants.

The three specs are checked by simulation (`quint run`) and by Apalache
(`quint verify`, depth 12), and each carries model mutants that break
exactly the invariant they guard. The byte budget and the admission rules
were added through the model first and caught there, before any code
existed: an uncharged first stream send, and a refusal issued for a
request that already had a recorded reply.

## N12. Open questions

1. Congestion control inside a public-cloud VPC: is ECN marked, and are
   delay targets stable under the hypervisor's virtual NIC? Measured in
   the early phases before the targets in N5 mean anything.
2. AF_XDP in guests and on the cloud NICs (ENA, gVNIC, Hyper-V): which
   support zero-copy, and is the frame size forced by the driver?
3. Engine count per node, and whether storage nodes gain anything from
   more than one engine per NUMA node.
4. Payload CRC: the header CRC is the only CRC in both classes;
   it stays. Whether `lat` should add a payload CRC is open -- it costs
   about a core per 25 Gbps in software; the storage digest remains the
   authority for chunk data.
5. Queue-pair scale on the RDMA bearer, and when DCT becomes necessary.
6. Authentication of the session at HELLO (token in HELLO_ACK) and
   encryption: none inside a trusted fabric, as Pony Express. A peer is
   its socket address; no other authentication exists. The header CRC is
   the only CRC in either class and is unaffected by this question.

## N13. Shinkansen in three services

Shinkansen is a library, not part of the node. The same code serves the
node daemon, the S3 front end and the NVMe-oF service.

Figure S3. Who embeds Shinkansen, and how.

```
                      +---------------------------------------------------+
                      | shinkansen                                        |
                      | reactor, bearers, flows, streams, credits, slots, |
                      | RPC, codec                                        |
                      +---------+----------------------+------------------+
                                |                      |
                 node daemon:   |        S3 front end and NVMe-oF service:
                 embedded or   |        embedded, or clients of one engine
                 fused          |        process on the host (external)
                                |
                                v                      v
                      +-------------------+   +---------------------------+
                      | node daemon       |   | S3 front end: a client    |
                      | lanes and store   |   | NVMe-oF service: a client |
                      +-------------------+   +---------------------------+
```

One crate, `shinkansen`, five modules, bottom up:

| Module | Holds |
| --- | --- |
| `shinkansen::reactor` | the loop, pollers, timer wheel, SPSC rings |
| `shinkansen::bearer` | kernel UDP, AF_XDP, RDMA RC: packets in, frames out, and back |
| `shinkansen::transport` | flows, streams, credits, slots: a pure state machine plus engine glue |
| `shinkansen::rpc` | ops, request ids, dedup, deadlines, the scatter-gather codec |
| `shinkansen::client` | sessions, the three compositions, the transport surface |

Rules that keep it reusable:

1. Nothing above `shinkansen::bearer` knows what a socket or a queue pair is.
2. `shinkansen::transport` and `shinkansen::rpc` contain no storage logic;
   the body of an op is opaque to them.
3. Every service sees the same surface: ops in, completions out, frames
   from registered pools.
- **One engine process** may serve several services, each with its own
  rings, pools and accounting (Snap's shared engines).
- **Protocol tenants.** The RDMA bearer separates queue-pair management
  from the protocol spoken on a queue pair. Ours is one tenant. NVMe-oF
  over RDMA can be another later, which is how the engine could host
  the NVMe-oF target itself.
- A TCP bearer is a possible later feature for standard protocols
  (NVMe/TCP, HTTPS) as kernel sockets over io_uring. It is not for our
  RPC, which stays on UDP and RDMA.

What each service uses:

- **Node daemon**: engines embedded next to lanes (see
  `docs/reactor/reactor.md`), both bearers, the server side of every op.
- **S3 front end**: the client library (`client.md`). HTTPS termination
  stays outside the engine.
- **NVMe-oF service**: to the nodes, the client library. To the hosts,
  SPDK's target first, because it is finished and conforms. Hosting the
  target natively on our RDMA bearer needs NVMe-oF's capsule and data
  rules as a protocol tenant and a conformance run; that is a project of
  its own, so it stays optional.

### Node-side transport

Shinkansen is the only transport, in two layers, the same split Pony
Express uses:

- **Lower**: flows. One flow per (peer, class); packets are reliably
  delivered between two engines; the congestion control lives here.
- **Upper**: streams and operations. Reassembly, ordering, credits, and
  the RPC semantics, on top of the flows.

The node's ingress decodes commands and completions for this protocol:

- One connected flow per (peer, op class).
- Per-reactor completion queues polled in the reactor loop.
- Zero-copy receive: on the RDMA bearer, the client writes a unit into a
  slot from its grant, with the slot index as completion data; on UDP
  the unit arrives as a message into frames from its grant.
- Per-tenant protection domains: rkeys are valid only inside their
  domain. Authorization uses short-lived capability tokens (tenant, op
  scope, expiry) issued by the control plane and verified by the node.
- Reliability: at-least-once requests with idempotent ops; deadline by
  the failure policy (`client.md`, 4.11); the server dedups (4.9).
- QoS: weighted fair queueing per tenant and op class on each reactor;
  background jobs run under separate tokens.

## N14. The numbers the design has to meet

Rates are decimal gigabits; a Gebi/s is 1.074 of a Gbit/s.

Bandwidth-delay product, in bytes in flight (what "more outstanding"
has to mean):

| Rate | 50 us RTT | 200 us RTT | 1 ms RTT |
| -- | --- | --- | --- |
| 10 Gbit/s | 62 KB | 244 KB | 1.2 MiB |
| 100 Gbit/s | 610 KB | 2.4 MiB | 11.9 MiB |
| 400 Gbit/s | 2.4 MiB | 9.5 MiB | 47.7 MiB |

Frames per second, and what per-frame work costs:

| Rate | 8 KiB frames | 64 KiB frames | u32 wraps in |
| -- | -- | -- | -- |
| 10 Gbit/s | 153 K/s | 19 K/s | 7.8 h / 2.6 d |
| 100 Gbit/s | 1.53 M/s | 191 K/s | 47 min / 6.3 h |
| 400 Gbit/s | 6.1 M/s | 763 K/s | 12 min / 1.6 h |

Read from the tables:

- A per-flow window of 16 MiB holds 100 Gbit/s to about 1.3 ms of round
  trip and 400 Gbit/s to 340 us. The window must be a byte number set
  from the BDP, not a frame count tuned by hand.
- At 8 KiB frames and 100 Gbit/s the engine handles 1.5 million frames
  per second. Anything linear in the number of outstanding frames (a
  `Vec::retain` per ack, a scan per poll) is a core lost per 2048-deep
  window. Every per-frame structure has to be O(1).
- One ACK per frame at those rates is a reverse-path packet and a
  syscall per data frame: the ACK path costs as much as the data path.
  ACKs have to be per time (N5: a pure ACK after 50 us) or per unit,
  never per frame.
- 32-bit packet numbers wrap in minutes to hours. Widening them was a
  wire change, free while no deployed peers exist; the wire is 64-bit (wire v2).
- Measured on this box, release build, UDP loopback, 64 KiB datagrams,
  one syscall per datagram each way, both sessions polled from one
  thread: p50 20.5 us for a 60 KiB round trip, about 24 Gbit/s one way
  per core. That is the per-datagram-syscall wall; batching is the only
  way past it.

## N15. Two classes, two mechanisms

Two class rules run through the engine: separate windows (a flow is a
session times a class) and bulk yields to latency traffic on the same
session. The implementation splits the two classes by mechanism, not by
config.

### `lat`: small RPCs, keep the QUIC-shaped recovery

Request and reply, one frame each; the reply is the acknowledgement of
the request. The packet-threshold retransmit stays here, where it fits:
a few small frames in flight, pipelined requests, a 1-round-trip RPC.

- Frames: 4 KiB small frames (`FRAME_BYTES_LAT`; two frame sizes, one
  per class, per N8).
- Window: 1 MiB per flow, per class, never shared with `blk`
  (`WINDOW_BYTES_LAT`).
- Packet numbers: 64-bit on the wire (wire v2; 36-byte header). The
  packet-number field starts at byte 24 and the header CRC moves to
  32..36; `hlen` says so. No deployed peer exists, so the bump is
  free.
- Small replies keep the numbering-only path (not credit-gated), but
  get a per-peer rate limit (N17). The limit was found too coarse
  under load (N24): a static rate gate at the server bounds
  arrivals but nothing bounds the client's OUTSTANDING volume, so
  a client (or eight) pushing past the receive-buffer edge
  converts overload into loss-recovery cycles instead of parking.
  N24 adds the missing piece: a per-peer server-advertised
  outstanding cap (dynamic threshold over the dedup window pool)
  the client parks against -- fair under contention, burstable
  when idle, with no balance state and no AIMD bands.

### `blk`: units over slots, repaired from bitmaps

There are no ACK ranges and no per-frame loss detection in this class;
there is no per-frame ACK at all.

- **Unit.** A message is one 1 MiB unit (`UNIT_BYTES`) at every MTU,
  sent as fragments of at most the session's negotiated frame size
  (seventeen for a full unit on loopback, 118 at MTU 9000, 745 at
  MTU 1500; decision D1, REVIEW.md). A fragment
  is identified by `(stream, unit_seq, frag_idx)`; that triple is its
  address, and the grant says which addresses exist. Repair is not
  denominated in fragments: the bitmaps below are 64 bits over fixed
  16 KiB steps (`REPAIR_STEP_BYTES`), whatever the frame size
  (decision D6, REVIEW.md).
- **Slots.** The receiver grants units, which are byte ranges of its
  receive ring: on the wire
  `GRANT(request_id, first_unit, n_units, released_to)` for UDP (a
  count: the engine places frames; `released_to` is the frontier),
  explicit `(address,
  rkey, length, index)` lists for RDMA (N9). Grants are scoped by
  request id, as ACKs are, because every stream uses stream id 1; they
  travel from the client to the server on the latency class, where the
  small-RPC ACK goes. A frame naming an ungranted slot is dropped and
  counted. The sender may write only slots it holds; this is the slot
  rule of N6, in its per-unit form.
- **Slots return when a GRANT carries the release frontier**, not
  when a packet is acked and not when the application merely
  releases the unit client-side. Grant-ahead: the receiver re-grants
  when half its grant is consumed (a knob, N19), that GRANT carrying
  the delivered frontier; at completion a pure-release GRANT
  (`n_units == 0`) carries the final frontier, so the sender never
  runs dry at the BDP and the tail does not wait for expiry.
- **Repair from bitmaps.** The client reports each unit once: 8 bytes
  per unit (a 64-bit step bitmap over 16 KiB steps: bit k SET =
  every byte of step k is held), sent with the next grant or on a unit
  timer (`UNIT_REPAIR_AFTER_MS`, 50 ms). A unit whose bitmap is not full
  when the interval has passed gets a REPORT; the sender re-sends the
  already-sent pieces of the listed steps from its retention ring (a
  step straddling two frames re-sends both -- the accepted
  amplification under loss, D6: at MTU 1500 one lost 1.4 KiB frame
  re-sends 12-13 frames, 16-18 KiB). Every GRANT piggybacks the
  bitmaps of every unit heard after the last report, so a delivered
  unit's frame is freed by the bitmap instead of waiting for a credit.
  No per-frame ACK ever crosses the wire in this class.
- **Retention ring.** The sender keeps frames for `window + margin`
  units in the frame pool and drops the oldest when the receiver's
  credit says it has them. A report for a unit dropped from the retention
  ring is a stream error.
- **Congestion.** The window is the receiver's memory, not a congestion
  signal (N6). Pacing and the Swift delay targets are a planned rate
  limiter at the bearer; the class is paced to a configured line share.
- **Integrity.** Frame bodies carry no transport CRC in either class; the
  only CRC is the header's, and it stays for both classes. For blk
  bodies the authority is the UDP checksum plus the storage digest,
  which is already the authority for chunk data (N12, question 4).

Window sizes, as built, and the reasoning that sizes them:

| Resource | Default | Range |
| -- | -- | -- |
| Per flow, `lat` | 1 MiB (256 small frames) | fixed; no profile sets it differently |
| Per flow, `blk` | 16 MiB (`window_bytes_blk`, a knob) | 4 MiB - 64 MiB |
| Per stream grant | 16 MiB = 16 units (`grant_bytes_max`, a knob) | 1 unit up |
| Per node frame pool | 1 GiB (`pool_bytes`) | 256 MiB - 8 GiB |

The reasoning: a byte number set from the bandwidth-delay product, never a
frame count tuned by hand. The pool budget is 64 full bulk flows of 16
MiB at the default, which fits in a 1 GiB pool: 400 Gbit/s for round
trips up to 21 ms, or 34 Tbit/s at 250 us -- beyond the scale the design
asks for. The default 1 MiB latency window is never shared with the bulk
class, and the grant is a per-stream client setting, not a window.

## N16. Defending the node's memory

One accountant, four levels, every byte owned by exactly one level:

```
  node pool (1 GiB)
    |- per peer: floor 2 MiB (reserved), ceiling 1/4 of pool (contested)
    |    |- per class: lat 1 MiB / blk the rest of the share
    |    |    |- per stream: the grant (16 units, 16 MiB)
```

Rules: a peer's floor is reserved (nobody else's frames may use it);
above the floor, grants come from the common part first-come; a peer
never exceeds its ceiling. A slow peer therefore stalls only its own
streams, and a fast peer cannot take the node. The ceiling is enforced
in bytes of held frames, not frames, so a 60 KiB frame is the other peer's
ceiling in frames but not in bytes; retransmits bypass it.

**Byte budgets everywhere.** `Budget` carries a byte bound
(`max_bytes`); `Flow` tracks bytes in flight, not frames; `submit_*`,
`pump_outbox` and `send_stream_message` refuse on bytes. A frame count
times a frame size under-counts by up to the ratio of the bearer's
`max_packet` to the nominal frame size: one message is one frame and a
frame may be as large as the bearer's `max_packet`. Every credit-charged
send charges its real datagram length and returns it with the credit.
A datagram that alone exceeds the window is refused with `OverBudget`
(nothing is charged); a full window is `NoCredit` (transient).

What the engine does with a dedup record and a stream: the dedup entry
for a stream holds no payload -- only the executed id (REVIEW.md R5);
the resume point (the highest unit the client has released) lives in
the outbox, not a copy of the message
list. A replay that carries a resume point resumes the in-progress
stream -- the frames of the units the client has are freed and the
units above the point are re-sent; a duplicate with no
progress is dropped; a replay of a finished stream gets
`CODE_REPAIR_UNAVAILABLE`. Small-RPC bodies stay in the table (they are
small); the exact-once window is the entry eviction, which is why a
replayed-past-cap request can re-run.

`StreamCompleted` carries the count, not the stream again; the chunks
were handed over by value at arrival time, and the collection copy is
gone. The outbox keeps frames, not copies: one pooled frame per unit
fragment is the message, the cache and the retransmit source. Unsent
pieces hold their bytes for the send.

The watermarks act on pool bytes in use, with hysteresis:

| Level | Action |
| -- | -- |
| 70% | pause: new bulk streams are admitted only for peers under their floor; existing grants continue to flow |
| 85% | shrink: no new bulk streams are admitted |
| 95% | shed: every live bulk stream is ended with an `OVERLOADED` final unit; new bulk streams are refused; the latency class is unaffected |
| 50% | resume: the level clears below the floor mark (hysteresis) |

Shedding is explicit on the wire: the error travels as the stream's next
expected unit (one past the highest unit that has actually gone out), a
single fragment carrying `STATUS_ERROR` and code `OVERLOADED`, so the
client completes the stream with the error instead of waiting for its
deadline. Refused streams get an `OVERLOADED` error reply (not recorded
in the dedup table; the handler for the refused stream does run, with
no message sent).

The slow consumer, end to end:

1. The client's application stops reading. Its receive ring fills; it
   stops returning credits (slots are released by the application, the
   grant).
2. The sender's grants for that stream run out; the outbox fills to
   its byte cap; the pump skips that stream. No other stream is
   affected (N17, both defects).
3. With incremental push the handler's channel is full and the handler
   blocks; the storage readahead pauses. The backpressure reaches the
   producer, not the pool.
4. After the idle timeout (60 s; the idle clock runs from the last
   send, retransmit, or progress-making ACK) the stream is reset and
   every byte returns to the pool. A stream that has never sent is never
   expired by idleness, so a stream that has never sent keeps its
   place and goes out when the window frees.

## N17. Caps, rates and the fast or broken client

Two defects found while writing the design, and how each closed:

- **Forged ACKs free another client's credits.** An ACK naming a stream
  the server does not hold releases nothing; it is counted in
  `unknown_stream_acks` and is not part of the garbage window. The defect: a client that sends an ACK
  with a random request id and a large `largest` releases the frames of
  every other client's stream from the flow; the credits come back while
  the frames are unacked, so the window is over-committed by
  whoever asks. Expiry releases its own credits, so the branch has no
  legitimate user.
- **The server window is shared by all clients.** One client that stops
  acking pins every server credit with its unacked frames; all other
  clients' streams stall through the 60 s expiry. The answer: per-peer
  shares in bytes. A floor no one else can take, a ceiling that leaves
  the rest of the window for others.

| Limit | Default | When hit |
| -- | -- | -- |
| Concurrent streams per peer (server: outboxes; client: receive state) | 64 | new stream refused: `RESOURCE_EXHAUSTED` (0x0FF3), counted per peer |
| Pending (deferred) per peer | 64 | the request is refused with the same code, not queued |
| Outbox bytes per peer | its credit share (N16) | pump waits; a push blocks |
| Receive buffer per stream | the grant (16 MiB, 16 units by default) | frames past the grant are dropped |
| Message size | 1 MiB (one unit) | `TOO_LARGE` on submit; a frame past it is malformed |
| Dedup | 4096 entries; a streamed entry is payload-free | LRU evict; the cap is the exact-once window |
| Malformed datagrams per peer | at least 1000 malformed datagrams in one second, or more than 1% once 10 000 were seen, then blackholed for 1 s, doubling | peer blackholed for 1 s, doubling up to 60 s |
| New RPCs per peer | grant-clocked credits (N24) | paced locally by the advertised cap (NoCredit parks in the caller); nothing reaches the wire past the cap |
| Stream lifetime | the request deadline | exists; idle expiry stays; the idle clock runs from the last send or progress-making ACK |
| Tracked peers | 4096 | a new peer's datagrams are dropped when the table is full of peers that hold something; an idle peer that holds nothing is evicted instead |

Error codes a client can see: `OVERLOADED` 0x0FF2 (retry later),
`RESOURCE_EXHAUSTED` 0x0FF3 (retry elsewhere or later), `TOO_LARGE`
0x0FF4. Locally: `NoCredit` (the window is full, transient), `OverBudget`
(the datagram alone exceeds the window, fix the configuration), `TooLarge`
(the datagram exceeds the bearer's `max_packet`).

None of this is authentication: inside a trusted fabric (N12, question 6)
a peer is its socket address and the limits are per address.

## N18. Fair scheduling and isolation on the wire

The pump is fair: every outbox gets one turn per pass; a full pass
that sends nothing ends the loop. The starting outbox rotates each poll,
so no stream is always first. A bulk stream sends one
fragment per turn, not one message: a sender that outruns its receiver's
socket buffer before the repair path existed wedged -- the burst
overruns the receiver's kernel buffer, the tail drops, and with no loss
timer the stream wedges and dies with the deadline. One fragment per turn keeps
units testable and stays as the fair shape.

A per-class weighting (latency 4 : bulk 1) is named in the constants of
the design but is not implemented: the pump is fair and unweighted, and
the bulk class is kept out of the way by its own socket and its own
byte window instead.

Isolation on the wire: streaming messages are the bulk class and leave
on their own socket and drain the latency socket first. A server over
`bearer::DualBearer` routes by the header's class byte: the bulk class
(class 1) leaves on the bulk bearer, everything else on the latency
bearer; receives drain the latency socket first, whatever the bulk
socket carries. The same rule keeps `lat` from queuing in front of
bulk frames in the socket buffer.

The client-side mirror is `bearer::MuxBearer`: many client
sessions (sub-sessions) over ONE bearer/socket. Each sub-session
holds a slot handle; whichever slot polls drains the inner bearer
and routes each datagram to a slot queue by (source peer, header
session id) -- the HELLO-assigned id (section 5 of protocol.md),
namespaced by server since distinct servers allocate overlapping
id spaces -- capped per slot (`MUX_QUEUE_CAP` datagrams; overflow
drops and counts, the same loss contract as a socket buffer). Handshakes serialize
through the gate: HELLO_ACK carries no nonce, so while one slot
awaits its ACK other slots' HELLOs are swallowed and retried on
their handshake clock. A slot keeps its old session binding after
a re-HELLO, so in-flight replies under the old id still land.
Dropping a slot unregisters it (bindings, queue, gate).

## N19. Configuration rules

Every limit is a knob, and every knob ships with the behaviour it
configures and a row in the reference. Nothing hidden, nothing dead.

Two questions decide what is a knob and what is a constant:

1. **Does the class of machine change it?** If no two profiles would
   set it differently, it is a constant.
2. **Does the wire depend on it?** Then it is a constant, because a knob
   would make the wire variable: the unit size and the repair step
   fix the bitmap (64 bits over 16 KiB steps of the 1 MiB unit); the
   frame cap bounds what a path may offer. The frame size itself is
   not a constant any more -- it is negotiated per session from the
   path MTU (D1) -- and it is not a knob either: no operator sets it,
   the path does.

Everything else is a knob: memory sizes (pool, windows, grants, floors,
dedup), per-peer caps and rates, and the peer-table bound (it follows the
host's file-descriptor limit). Constants are named `pub const` values in
`shinkansen::config`, documented in the reference, and covered by the
reference-drift test like knobs, so a constant is never a hidden limit
either. `Budget` carries the latency flow's window (`max_unacked_frames`,
`max_bytes`); `Limits` carries the per-peer and memory knobs.

Knobs (fields of `Limits`): `pool_bytes` (1 GiB), `window_bytes_blk`
(16 MiB), `grant_bytes_max` (16 MiB, 16 units), `peer_floor_bytes`
(2 MiB), `peer_ceiling_num` / `peer_ceiling_den` (1 / 4),
`peer_max_streams` (64), `peer_max_pending` (64),
`peer_rpc_per_s` / `peer_rpc_burst` (100 K/s, 1 000 burst),
`max_tracked_peers` (4096).

Constants (named `pub const` values in `shinkansen::config`): `UNIT_BYTES`
(1 MiB), `FRAME_BYTES_MAX` (63 KiB, the wire cap; the live frame size is
per session, negotiated from the path MTU), `FRAME_BYTES_LAT` (4 KiB),
`REPAIR_STEP_BYTES` (16 KiB), `PATH_MTU_DEFAULT` (65536),
`WINDOW_BYTES_LAT` (1 MiB), `GRANT_MIN_UNITS` (1),
`GRANT_AHEAD_NUM` / `GRANT_AHEAD_DEN` (1 / 2),
`OUTBOX_GRACE_MS` / `OUTBOX_IDLE_MS` (60 000),
`PEER_MALFORMED_MIN_PER_S` (1000), `PEER_MALFORMED_PCT` (1),
`PEER_BLACKHOLE_MS` (1000, doubling up to 60 s), `UNIT_REPAIR_AFTER_MS`
(50), the `WATERMARK_*` percentages (70 / 85 / 95 / 50).

`validate()` refuses an inconsistent configuration before the engine
starts: a floor above the ceiling, a pool that cannot honor the eight
floors it promises, a `grant_bytes_max` below one unit, a
`window_bytes_blk` below one bulk datagram, a zero anywhere. Wire
constants are checked in a unit test, not in `validate()`.

The profiles are the named presets, one per class of machine, and they
set only the knobs that grow with the hardware -- never a constant:

| Profile | For | `pool_bytes` | `window_bytes_blk` | `grant_bytes_max` | `peer_floor_bytes` | peer ceiling (contested) | `peer_max_streams` | `peer_rpc_per_s` |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `Client` | SDK hosts, one to a few flows (10-25 G) | 128 MiB | 4 MiB | 4 MiB | 1 MiB | 1/1 | 16 | 5 K |
| `Edge` | small nodes, VMs (10 G) | 256 MiB | 4 MiB | 4 MiB | 1 MiB | 1/2 | 32 | 20 K |
| `Storage100G` | storage nodes (2 x 100 G) | 1 GiB | 16 MiB | 16 MiB | 2 MiB | 1/4 | 64 | 100 K |
| `Storage400G` | dense storage nodes (400 G) | 4 GiB | 64 MiB | 64 MiB | 2 MiB | 1/10 | 64 | 200 K |
| `Custom` | anything else | every row set by hand | | | | | | |

How each row is sized, so a new class is arithmetic, not taste:

1. `window_bytes_blk`: the next power of two at or above
   `2 x (one flow's share of the line rate) x (round trip)`. A 100 G
   node that expects four bulk flows at 1 ms round trip: 2 x 25 Gbit/s
   x 1 ms = 6 MiB, so 8 MiB; the profile's 16 MiB leaves room for a
   slower round trip.
2. `pool_bytes`: `64 x window_bytes_blk`, capped at 10% of RAM.
   Sixty-four full bulk flows per node.
3. `window_bytes_lat`: 1 MiB (256 small frames) on servers, 512 KiB
   where small RPCs are rare.
4. `peer_floor_bytes`: `2 x window_bytes_lat` (small RPCs always fit,
   plus a few bulk frames); the ceiling fraction is `1 / expected busy
   peers`.
5. `peer_max_streams`, `peer_rpc_per_s`: what the node's cores can
   serve, not what the NIC can carry.

A node names its class in its config (`network.profile =
"storage-100g"`) and overrides single rows (`network.pool_bytes =
"2 GiB"`). The daemon may propose a class from the NIC's speed; the
choice is logged with the effective `Limits`.

The docs that ship with the knobs:

- `docs/network/config.md`: the reference. One table per group with
  knob, unit, default, range, what it protects, and one column per
  profile. Every field of `Limits` appears by name; a test reads the
  reference and fails when a field is missing
  (`config_reference_lists_every_knob`), so the doc cannot drift from
  the struct.
- The sizing recipe, worked through for the classes above, with a
  "too small / too large" column per memory knob.
- `shinkansen/README.md`: a Configuration section with the profile
  table and a pointer to the reference.
- The reference is created with the knobs, not before: a reference for
  knobs that do not exist is the kind of document this project rejects.

Loading is the node daemon's job (`docs/design/platform.md`, section
4.10). The crate's contract is the struct, the profiles and `validate()`,
which keeps the default build dependency-free. A loader must reject
unknown keys: a typo must not silently keep a default. Precedence:
built-in default, then the machine-class profile, then the node's file,
then per-node overrides.

The per-peer ceiling is *contested*: a peer that is the only one with
frames outstanding may use the whole pool. The cap bites only when a
second peer also holds frames, which is exactly when fairness matters.
The ceiling is in BYTES of held frames: `peer_ceiling_num x pool_bytes /
peer_ceiling_den`. The gate is checked per fragment, so a unit that
crosses the ceiling mid-unit drains: a contested peer holds at
most the ceiling plus one unit's fragments. Retransmits bypass it: repair
traffic must never be blocked by it. Grant accounting (N24) gates
NEW work only; it is checked after the dedup lookup, so a request
that already has a recorded reply is served from the table and
spends nothing (its slot is already held).

## N20. Gates and measurements

The model-first rule runs through the configuration: whatever the model
expresses changes in the Quint spec before the Rust. The byte budget and
the admission rules were added that way, and the simulation caught two
design gaps before any code existed: an uncharged first stream send
(a send path the implementation had missed) and a refusal issued
for a request that already had a recorded reply -- which settled the
rule "the bucket gates new work only; a stored replay is always served".
`quint run`, model mutants and `quint verify` are the gate.

What `examples/bench_stream.rs` asserts as built, over the measured
streams of every shape:

- the server's `datagram_clones()` delta is 0 (no retransmit copy);
- the client's `acks_sent()` delta is 0 (bulk sends no per-frame ACK);
- for the 1 MiB shape only and only when the window is at least half a
  grant (8 MiB), `control/data` is below 0.02 (two control frames per
  136 data frames: a grant and a credit per half grant of 16 units);
  below 8 MiB the number is printed and reported, not gated (a smaller
  window lets the 50 ms repair timer free the window, so the ratio is a
  property of the box, not the protocol).

The allocation pin is 60 per 4-message stream, pinned in
`tests/alloc.rs`.

Open gates, on this box: 0 allocations per frame in steady state (the
stream is 60 allocations), and syscalls per MiB below 1 at 64 KiB frames
(reported, not asserted). Packet numbers are 64-bit on the wire and are
pinned by codec round-trips at 2^32 and 2^48.

The per-core wall: measured on this box, release build, UDP loopback,
64 KiB datagrams, one syscall per datagram each way, both sessions polled
from one thread: p50 20.5 us for a 60 KiB round trip, about 24 Gbit/s one
does not deliver here. The rest is arithmetic.

## N21. The batched bearer

Stage 5 (DPDK) is planned; GSO/GRO are built (below); the rest of this
note describes the built shape. In order of portability:

1. **Batch API.** `send_batch(&[(Peer, &[u8])]) -> io::Result<usize>`
   on the `Bearer` trait (default impl: a per-datagram `send` loop, so
   bearers without a native batch need no change) and
   `poll_recv` serving one queued datagram per call from a batched
   pull; the session works a batch per poll and builds one ACK report
   per batch.
2. **UDP GSO / GRO.** One syscall per bulk frame (at the negotiated
   size, or more once frames are batched), segmented and coalesced by
   the kernel;
   `MSG_ZEROCOPY` on send. GSO is implemented (`send_gso` in the UDP
   bearer): a leading run of equal-size same-destination datagrams
   leaves as ONE `sendmsg` with the `UDP_SEGMENT` cmsg (value =
   segment SIZE in bytes). Two kernel facts shaped it, both
   probe-verified on this box: the whole segmented payload counts as
   ONE IP datagram, capped at the 65 507-byte UDP limit (2x32 753
   sends; 2x32 754 and even 64x2 048 fail `EMSGSIZE`, `SO_SNDBUF`
   irrelevant), so runs are capped by total bytes; and the send is
   all-or-nothing, so any GSO refusal (`EMSGSIZE`, `EOPNOTSUPP`)
   latches GSO off for the bearer and the batch falls back to
   `sendmmsg`, where each datagram is judged on its own size --
   refusal is backpressure, never loss. On loopback the win is
   neutral (per-op server CPU binds, not syscall count); the stage
   pays off on real NICs. GRO receive is built: the receiving socket
   enables `UDP_GRO`, so a peer's GSO burst arrives as ONE datagram
   with a `UDP_GRO` cmsg carrying the segment size; the ring and UDP
   bearers expand it into per-segment receives (the ring bearer's
   `recv_queue_bytes` includes the kernel-claimed buffers via the
   buf_ring tail, so the advertised limit sees coalesced arrivals).
   Coalescing only affects `UDP_SEGMENT` traffic; plain datagrams
   pass through individually.
3. **`sendmmsg` / `recvmmsg`.** The UDP bearer: receive pulls
   up to 16 datagrams per `recvmmsg` into stable mmap'd slots; send
   hands a burst to one `sendmmsg` with iovecs pointing straight at
   the caller's buffers. `frames_per_syscall` frames per syscall.
4. **io_uring** multishot receive into provided buffer rings: the
   `iouring_batch` bearer -- one armed `RecvMulti` SQE serves every
   datagram into a 64-entry provided buffer ring (the lane's
   `BufArena`); one CQE per datagram, no per-datagram re-arm. TX goes
   through the same ring: same-size same-destination runs become ONE
   `SendMsg` SQE with a `UDP_SEGMENT` cmsg (the run's slices ride the
   slot's iovec array -- no concatenation), everything else one
   SendMsg per datagram, and ONE `io_uring_submit` covers the whole
   batch. TX completions free a fixed slot pool (64, one per ring
   entry); a flush with all slots outstanding reports `Ok(0)` --
   backpressure, the outbox retries. The lane's idle rule is
   spin-then-block: an empty round spins briefly (100 us budget,
   reset by any productive round), then blocks in
   `io_uring_enter(min_complete=1, timeout)` until a CQE lands;
   the lane never returns Quiet to the reactor nap (a 50 us sleep
   measures ~125 us actual on WSL2 -- sleep granularity on the
   request path dominated RTT at low depth).
5. **DPDK bursts** for the 100s-of-Gibi/s tier: 32-64 mbufs per burst,
   hardware segmentation; AF_XDP where the NIC allows (N8).

Where the send batch lives: in the session, not the bearer. Every
send inside a poll round queues into the session's outbox; the round
ends with ONE `send_batch`. The bearer sends exactly what it is told
when it is told, so "sent means handed to the kernel" holds at the
batch boundary (an earlier bearer-level deferral broke the contract
and was reverted). A datagram the kernel refuses mid-batch
(`Ok(n)`, `n < len`) is indistinguishable from wire loss and belongs
to recovery, like any lost datagram.

Two knobs belong to this stage (`frames_per_syscall`, `recv_ring_frames`,
`send_ring_frames`) and are not in `Limits` yet; a reference row for
knobs that do not exist is the kind of document this project rejects.

Zero-copy follows the bearer (N8): pooled frames passed as slice handles
through `Reply` and `Request`, the dedup table storing handles over
iovecs (and no payload for a stream, REVIEW.md R5). Target: one copy (kernel into frame) on the receive path,
one (frame into skb, or zero with `MSG_ZEROCOPY`) on the send path. The
rework pays only on a pooled-receive transport (N8); with a
single-fragment unit the receive path is already one copy, so the rework
is deferred.

## N22. Decisions taken

Each decision, what was chosen, and why:

1. **Bulk reliability: slots and unit bitmaps, not packet ACK ranges.**
   The receiver grants units, the sender writes only granted slots, a
   unit is repaired from its step bitmap sent as a REPORT (or
   piggybacked on a GRANT). Chosen over the packet-ACK shape for the
   bulk class: one ACK datagram per data frame and a window counted in
   frames cannot reach the rate the design asks for; the per-unit step
   bitmap is 8 bytes piggybacked and the slot release is O(1).
2. **Wire v2 in this build**: 64-bit packet numbers, two frame sizes,
   GRANT live (window + released frontier in one frame; the separate
   CREDIT frame was deleted when the frontier folded in). The header
   is 36 bytes with `ver` 1. No deployed
   peer exists, so the bump is free.
3. **The frame follows the path; the unit and the step do not**
   (decisions D1 and D6, REVIEW.md -- the normative record). The blk
   frame is negotiated per session in HELLO/HELLO_ACK as the smaller
   offer, derived from the path MTU (`min(63 KiB, mtu - 92)`; the wire
   cap `FRAME_BYTES_MAX` is 63 KiB because a 64 KiB payload does not
   fit a UDP datagram with the headers, whose limit is 65 507 bytes):
   64512 on loopback, 8908 at MTU 9000, 1408 at MTU 1500, so a frame
   never exceeds the path and nothing is IP-fragmented. The unit is
   1 MiB at every MTU (`UNIT_BYTES`; the old 32-fragment cap and its
   constant are gone) and the repair bitmap is 64 bits over fixed
   16 KiB steps (`REPAIR_STEP_BYTES`) on BOTH repair paths, so nothing
   on the wire is denominated in frames. A dedicated `UNIT_END` flag
   bit remains. One `LAST` flag cannot mark
   both the end of a unit and the end of a stream: a non-final
   multi-fragment unit would never complete, so units end with their
   own flag bit (`UNIT_END`); `LAST` keeps the end of the stream.
4. **Scope key for stream control frames: request id.** Every stream uses
   stream id 1; outboxes key by (peer, request id). A datagram is routed
   by the request id in its reply header (11 bytes per fragment is
   ~0.02 percent of a unit).
5. **One packet-number space per flow.** A flow is a session times a
   class. The latency class's packets consume the flow budget and ack
   via `on_ack_packet`; the bulk class carries a 64-bit number (wire v2)
   but takes no packet credit and sends no per-frame ACK. One packet-number
   space is what an ACK releases; the unknown-stream rule covers the
   class byte.
6. **Replay resume over re-send from unit 1.** A dedup entry marks a
   streamed id executed (no payload) and the outbox retains the frames
   of the units above the client's point; a replay carries a resume point
   ("have through unit r") and re-sends only units above it, from the ring.
   A duplicate with no progress is dropped; a replay of a finished stream
   gets `CODE_REPAIR_UNAVAILABLE`. The reason: a replay that re-sends the
   whole stream is amplification (one small datagram in, up to a grant
   of data out); a replay that resumes sends at most the undelivered
   remainder, and nothing for a fully delivered stream.
7. **Constants, not knobs**, wherever the machine class or the wire does
   not change the number: the unit size, the frame sizes, the fragments
   per unit, the window, the watermark levels, the pump weights, the
   unit timer and the garbage thresholds. A knob would either lie to the
   operator (no class sets it) or make the wire variable.
8. **No huge-page knob** pending a probe that shows a win: `pool_bytes`
   covers the pool; pages commit on first touch, so the 1 GiB default is
   lazy in an idle node.
9. **The resume point travels in the request header's digest field**
    (16 bytes): the header already carries a digest per request, and a
    resume point is the natural carrier. A header extension is the
    alternative.
10. **GRANT is the stream's live control frame.** The
    client sends the grant on submit (the grant is `clamp(2 x BDP, one
    unit, grant_bytes_max)` in whole units); it re-grants once at least
    half the grant is delivered, each re-grant also carrying the
    released frontier; and it sends a final pure-release GRANT
    (`n_units == 0`) at completion. One frame carries window,
    frontier and piggybacked bitmaps -- the separate CREDIT frame was
    deleted. The server sends only granted units; a frame for an
    ungranted unit is dropped and counted.

## N23. Planned and deferred work

The handle rework (zero-copy slice handles through `Reply` and `Request`):
deferred, not overdue. The second step pays only on a pooled-receive
transport (io_uring, DPDK) -- with a single-fragment unit the receive
path is already one copy -- and an allocation-sensitive rework is
premature while a 4-message stream is 68 allocations and the gates
above remain open. The batched bearer (N21) is the first step; the
slice handles and the dedup handles follow it.

The RTT timer for the latency class: a time threshold of
`max(kRTT, kGranularity)` with SRTT samples taken from reply arrivals,
landing with the reactor timers -- which is also when the deadline
expiry stops being driven by the caller's `poll(now_ms)`. With no timer,
packet threshold 3 carries small RPCs, and a lost request is a timeout.
The bulk repair timer is a fixed 50 ms (`UNIT_REPAIR_AFTER_MS`), not
RTT-sampled.

Congestion control beyond the fixed window: the window is the budget;
Swift-style delay-target AIMD and pacing at the bearer are not built.
Details in N5.

The exhaustive check in `validate.sh`: the Quint specs are checked in
CI, but the exhaustive (Apalache) check is not in the shipped
validate.sh gate. Model mutants are the gate for the simulation; the
exhaustive verify is the close step.

The reactor driving the session: the reactor exists and owns the device
work; the session is driven through it (`shinkansen::reactor::drive`
provides the task). The reactor-driven path is what the batched bearer
wires into.

A fifth profile for the S3 front end, when its traffic shape is known.

Other open items: a long stream of units wider than the window stalls
after its first re-grant (cannot happen at the default 16 MiB window,
where a 1 MiB unit is small); the allocation test needs `--
--test-threads=1` (per-process counter); a link that exposes more than
the per-core wall needs the batched bearer above this box.

Deliberately not here: migration, MTU discovery, path validation.
Selective ACKs beyond the (gap, run) ranges the ACK frame already
carries (moot for bulk, which uses no per-frame ACK; the latency class
acks one request packet per reply). The address-space wrap is closed:
numbers are 64-bit on the wire with serial comparison.

What this does not change: the RPC header, the request/reply lifecycle,
dedup for small RPCs, deadlines and cancel (`protocol.md`, sections 2
and 5); the typed authoring layer (`rpc-layer.md`); the latency class's
loss detector (N5, RFC 9002); the copy budget as the goal (N8); the
RDMA bearer and its slot rule (N9).

## Off the shelf for very high speed links

What has been validated at 10-100+ Gebi/s, and what we take from each:

| Primitive | What it is | What we take |
| --- | --- | --- |
| Swift (SIGCOMM 2020) | Delay-target AIMD for Pony Express: no delayed ACKs, fabric/endpoint windows, pacing, ~100 Gbps per server, tail below 50 us near full load, 10x fewer drops than DCTCP | The congestion controller (N5) |
| Homa (Princeton) | Receiver-driven grants and priorities; cold-start-safe, us-tail; no PFC | Grants and priorities are why N6 exists; read it before freezing N5 and N6 |
| DCTCP (SIGCOMM 2015) | ECN-marking scheme, low-queue-length marks; simpler than Swift | Second signal when ECN is usable (N5); not the primary controller |
| Homa/NDP pull patterns | Receiver pulls what it can absorb; sender never drives beyond the receiver | The two-credit-kind rule (N6): packets against frames, messages against grants |
| BBR / delay-based | time-based pacing, model-based fairness | measured-latency-derivation for deadlines and hedge thresholds |
| RDMA RC (RoCEv2/IB verbs) | hardware reliability, zero-copy, 1-10us RTT | the RDMA bearer (N9) for the fastest clients and node-to-node |
| AF_XDP / XDP redirect | kernel-bypass-ish receive and transmit in userspace | the UDP bearer's future zero-copy path (N8), not AF_PACKET |
| AF_XDP + GSO/GRO/MSG_ZEROCOPY, io_uring | kernel-socket batching; GRO/GSO + zerocopy for large units | Copy budget (N8) |
| DPDK, AF_XDP(zeroc), on-NIC steering, DPU | full kernel-bypass or NIC-offloaded data path | Only if a bearer meets a limit (eRPC-style message stacks), not before |
| RDMA over TCP (iWARP) and SoftRoCE/siw | software RDMA: the real verbs API on a stock kernel | The bearer lab in SPDK/dev-environment.md; correctness and scale, never perf sizing |

Not available as a full copy: Homa's implementation and paper. The
stack (NIC timestamps, pacing, grants) can be built on a stock
kernel plus our own protocol, which is what this document does.

## Reference: papers

| Paper | What it established | What we take |
| --- | --- | --- |
| Snap and Pony Express (SOSP 2019) | Userspace network engines. Applications talk to them with asynchronous operation commands and completions over shared-memory queues. The transport splits into reliable packet flows below and operation state machines above. Message streams avoid head-of-line blocking. Flow control is receiver-posted buffers plus a credit pool, not byte windows. Packets are built only when the NIC has slots, so the engine keeps no queue. Default batch is 16 packets. One-sided operations are few and predefined, and richer than read and write (indirect read, scan and read). Three times the Gbps per core of the kernel stack, 5 million operations per second per core | The engine and lane split, command and completion queues, the two-layer split, streams, posted frames with credits, just-in-time packets, and few fixed bearer primitives |
| Swift (SIGCOMM 2020) | Delay-targeted AIMD, deployed in Pony Express. Splits round-trip time into fabric delay and endpoint delay from NIC timestamps and keeps a window for each; the smaller applies. No delayed acknowledgements, one decrease per round trip, paces when the window drops under one packet. Under 50 us tail for short RPCs near full load, about 100 Gbps per server, ten times fewer drops than DCTCP, copes with 10,000-way incast | Acknowledgements that carry receiver timing, separate fabric and endpoint windows, immediate acknowledgements, pacing, and no reliance on PFC or switch support |
| eRPC (NSDI 2019) | General RPC over plain UDP without PFC: 10 million small RPCs per second per core, 75 Gbps for large messages. A session allows a fixed number of concurrent requests (8), each with an MTU-sized buffer posted in advance. A packet credit per session bounds receive memory. The client drives the protocol and rolls back only its own state on retransmission | Packet credits per flow as the receive-memory bound, a fixed number of request slots per session, client-owned protocol state |
| MTP (NSDI 2025) | A transport for in-network computing: reliability at message granularity, detached from packet sequence numbers, with feedback per path | The message, not the byte, is the unit of delivery and of credit. We keep packet numbers because we want fast retransmit |
| Cornflakes (SOSP 2023), zBuffer (PPoPP 2026) | Zero-copy serialization; scatter-gather pays only above about 512 bytes once software overheads are counted | Scatter-gather native codec; frames are passed as lists and never gathered |

Not obtained: Homa (receiver-driven grants and priorities). Its ideas are
close to N5 and N6 and it should be read before those are frozen.




## N24. The outstanding cap for the latency class

The load test found the gap: eight clients at sixteen in-flight each
offer four times the datagram load the receive buffers absorb. The
kernel drops the overflow silently; every drop converts a sub-
millisecond op into a PTO-length recovery cycle (retransmit, dedup
replay). Retries breed drops; throughput is consumed by recovery, not
progress. This is application-layer congestion collapse -- the failure
TCP's congestion window exists to prevent -- and the design's own
machinery could not stop it, because the latency class never had a
mechanism that reaches the client before it sends.

What exists and why it missed:

- **Any server-side rate gate** fires after the datagram has
  already crossed the wire -- the buffer has already overflowed by
  then. It bounds refusal work, not overload. (The old static
  token bucket was deleted for exactly this reason; admission is
  grant-clocked below.)
- **N16's flow window** is per flow. Eight clients are eight
  independent flows, each pushing at its own ceiling; the overflow is
  in the SHARED kernel receive buffer, which no single flow's signal
  reflects.
- **The Swift window (N23)** adapts on RTT inflation, but the
  estimator works in integer milliseconds and loopback queueing
  delay is microseconds: the window stays at ceiling until the
  buffer edge is already past.

The fix is the bulk class's own mechanism, sized for the latency
class: the server advertises an outstanding cap, and the client
parks against it instead of sending into a full buffer.

- **Advertisement.** LIMIT frames carry a per-peer effective cap
  by dynamic threshold over the dedup window pool:
  `occupied(peer) + max(allowance, free slots)`, clamped to the
  ceiling (allowance start: 32). Fair under contention -- every
  peer keeps its occupancy plus the allowance floor, with the
  free pool as equal headroom over occupancy -- and burstable
  when idle: a lone active peer sees the whole free window. No
  per-peer balance state (occupancy is read from the dedup
  table), so nothing drifts and there are no AIMD bands.
- **Enforcement.** `submit_small` counts the session's un-replied
  smalls; past the advertised cap it returns `NoCredit` -- the
  transient error the bulk class already models, and the bench
  client's retry loop already handles. The request parks in the
  caller's hands; NOTHING goes on the wire, so nothing is dropped
  and no PTO cycle starts.
- **Recovery of headroom.** Every reply frees one slot (the reply is
  the ack, N15). The cap reopens as replies arrive; the client's
  retry sends the parked request on the next round.
- **Relation to the other limits.** The cap is the hard ceiling;
  the dynamic-threshold advertisement paces admission underneath
  it; Swift adapts the wire pressure underneath that; the bulk
  class keeps its grant machinery untouched.

The expected shape of the fix, per the load model: aggregate ops/s
stays near-flat as offered load rises past the buffer edge, and the
overload shows up as submit latency (parked submits) instead of
completed-late recovered requests. That is the TCP property -- delay,
not collapse -- at datagram efficiency.
