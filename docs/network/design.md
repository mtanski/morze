# Shinkansen: the network engine

Shinkansen is the shared network engine for the node daemon, the S3
front end, and the NVMe-oF service. It provides one wire format, one
engine, and two bearers: UDP and RDMA. Each packet carries a fixed
RPC header followed by one frame body. Loss recovery follows RFC 9002
packet-threshold and probe-timeout detection, congestion control uses
delay-target windows, receive buffering is bounded by message-granularity
credits and slots, and the RPC layer enforces idempotent execution.

Related manuals:
- [protocol.md](protocol.md) -- normative wire specification: headers,
  frames, sessions, deduplication, small and streaming RPCs, flow
  control, and failures.
- [config.md](config.md) -- configuration knobs, constants, defaults,
  ranges, and machine-class profiles.
- [client.md](client.md) -- layered client library over `Session`,
  `MuxBearer`, and `QueueBearer`.
- [sequential-ids.md](sequential-ids.md) -- sequential request
  identifiers and the deduplication window.
- [models.md](models.md) -- Quint specifications and checked invariants.
- [simulator.md](simulator.md) -- deterministic seed-driven simulator.
- [af-xdp.md](af-xdp.md) -- AF_XDP bearer design.
- [../reactor/reactor.md](../reactor/reactor.md) -- thread-per-core
  reactor runtime.
- [../reactor/coroutines.md](../reactor/coroutines.md) -- stackless
  `PollTask` and stackful fiber drivers.

Every resource limit is either a configurable knob with a row in
[config.md](config.md) or a wire constant.

The architecture rests on three mechanisms:
1. Per-peer and per-stream resources are bounded by partitioned
   credits, deduplication caps, and outbox memory limits.
2. Bulk transfers use slot-driven flow control (wire version 2):
   receivers grant slots, senders transmit only into granted slots,
   units repair from 16 KiB step bitmaps, flow windows are sized in
   bytes from the bandwidth-delay product, and frame size is negotiated
   from the path MTU.
3. The bearer layer batches datagrams with UDP GSO/GRO,
   `sendmmsg`/`recvmmsg`, `io_uring` provided buffers, and pooled
   frames to avoid one system call per datagram.

## N3. Layering

The transport engine contains no storage state. Separating the engine
from storage lanes allows edge services to reuse the same transport
code without linking node storage modules.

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

A flow is always the pair `(session, class)`. One pinned lane thread
per CPU core owns its network bearer, sessions, streams, credits, frame
pools, optional RDMA queue pairs, and local storage or metadata shards
on one shared `io_uring` ring. Cross-lane forwarding and off-lane
workers communicate over lock-free `rtrb` SPSC rings paired with
`laneio::WakeDoorbell` ([../reactor/reactor.md](../reactor/reactor.md)).

## N4. Wire format

Every packet begins with a fixed 36-byte common header followed by one
frame body. All integers are little-endian.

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

The header fields are interpreted as follows:

- `magic` and `ver` are checked first so unrecognized packets are
  discarded in O(1) time.
- `type` selects one of `HELLO`, `HELLO_ACK`, `DATA`, `ACK`, `GRANT`,
  `PING`, `PONG`, `FIN`, `RESET_STREAM`, `GOODBYE`, `STATELESS_RESET`,
  `REPORT`, `RESEND`, `LIMIT`, or `ASM_REPORT`.
- `flags` is always `0` in version 2.
- `class` is `0` for `lat` or `1` for `blk`. Although the UDP port also
  implies the class, carrying it in the header allows receivers to
  detect misrouted packets.
- `session_id` is a 64-bit identifier assigned in `HELLO_ACK`.
- `packet_number` is a 64-bit monotonic counter per flow. Numbers are
  never reused within a session and are compared with RFC 1982 serial
  arithmetic.
- `header_crc32c` is computed and verified on every packet.

Frame body layouts:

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
           (n_units 0 = pure release: frontier only)
  REPORT   request id (8)   count (1)
           then count x (unit_seq (4), bitmap (8))
  HELLO    nonce (8)   versions (2)   features (8)   max_message (4)
           frame_size (4)   time (8)   -- 34 bytes total
  HELLO_ACK  session_id (8)   version (1)   features (8)
             initial_packet_number (8)   time (8)   reset_token (16)
             frame_size (4)   -- 53 bytes total
```

Feature bits negotiated at `HELLO` (bitwise intersection): `RDMA_RC`,
`AF_XDP`, `ECN`, `HW_TIMESTAMPS`, `PAYLOAD_CRC`, and `UDP_GSO`.

During session establishment, clients retry `HELLO` every 100 ms with a
stable nonce, servers allocate `session_id` idempotently per
`(peer, nonce)` and reject version mismatches, and submits wait for
assignment ([protocol.md](protocol.md), section 5). Normative byte
layouts are specified in [protocol.md](protocol.md), sections 2 and 3.

## N5. Flows: reliability and congestion control

The engine retains the RFC 9002 loss-detection backbone (packet
threshold 3, time threshold 9/8 RTT, tail loss probe, and RTO), while
replacing internet-scale defaults with values suited to 10-100+ Gbit/s
data-center fabrics:

- **Timers:** internet RTO defaults assume 1-100 ms RTTs rather than
  1-10 us fabric delays. The target RTO starts at 1 ms and decreases as
  measurements arrive.
- **Congestion control:** RFC 9002 defines loss detection without a
  congestion controller. For high-speed fabrics, the target controller
  is Swift-style delay-target AIMD with separate fabric and endpoint
  windows, pacing, and no priority flow control (PFC).
- **Immediate acknowledgements:** delayed acknowledgements inflate
  tail latency on microsecond fabrics. In `lat`, replies acknowledge
  their requests; pure `ACK` frames would fire after 50 us. In `blk`,
  per-frame `ACK` frames are absent and `REPORT` bitmaps drive repair.

In the target timing and pacing design, acknowledgements carry NIC
arrival and host processing timestamps so senders separate fabric delay
(20 us target above base RTT) from endpoint delay (50 us target). ECN
serves as an optional second signal. Flows are long-lived per
`(session, class)` so individual RPCs do not incur slow start.

The current implementation provides the following components:

- `Flow` (`transport/flow.rs`) maintains 64-bit packet numbering, a
  byte-bounded window, `on_ack_packet`, packet threshold `3`
  (`needs_retransmit()`), and PTO-based retransmission.
- `Stream` (`transport/stream.rs`) performs offset reassembly. It drops
  contained duplicates, passes complete messages to the caller in order,
  and stalls behind gaps.
- Server `StreamOutbox` retains pooled frames until freed by
  `REPORT`/`GRANT` bitmaps, `released_to`, or expiry.
- `DedupTable` replays stored small replies without re-executing
  handlers. Streaming entries store no payload; in-flight replays
  resume from the outbox and finished replays return
  `CODE_REPAIR_UNAVAILABLE`.
- `InFlight` retains small request payloads and packet numbers until
  the reply acknowledges the request or the deadline expires.

| Loss | Detection | Recovery | Exactly-once guarantee |
| --- | --- | --- | --- |
| Request datagram lost | Packet threshold / PTO / deadline | Client re-sends with fresh packet number | Server dedup replays stored reply |
| Small reply lost | Request stays unacked | Client retransmits request | Dedup replays reply; late duplicate dropped |
| Streaming unit fragment lost | 50 ms repair timer emits `REPORT` bitmap | Server re-sends clear-step pooled frames with fresh packet number (no credit charged) | Client reassembler drops contained duplicates |
| Client died mid-stream | Outbox deadline (+60 s grace) or idle timeout | Entry freed, pooled frames released, dedup record kept | Late frames dropped; window survives |
| Reply arrives after timeout | Client: unknown `request_id` | Datagram dropped | No state or credit touched |

Retransmissions always allocate a fresh packet number and recompute the
header CRC. They do not reset the request deadline.

## N6. Streams, credits and slots

Two distinct credit mechanisms operate together because congestion
windows protect network links whereas credits protect receiver memory:

- **Packet credits per flow** bound in-flight frames on the wire
  (`C * frame_size` equals the flow receive budget).
- **Message credits per stream** bound receiver buffering. The client
  grants `n` units (`grant_bytes_max`, default 16 MiB = 16 units) and
  re-grants when half of the grant has been passed to the application.

On UDP, a grant is a unit count. On RDMA, a grant is an explicit list
of `(address, rkey, length, index)` slots. The RPC layer sees a single
grant abstraction. Requests carry their own reply grant so replies do
not wait for an additional round trip.

Figure S2. One RPC, both bearers. Frames are descriptors, never copies.

```
 client lane      client engine          server engine          server lane
    |  op            |                      |                      |
    |--------------->| request + grant      |                      |
    |                |-- DATA(req), pkt n ->|                      |
    |                |   (class lat)        | request complete     |
    |                |                      |--------------------->|
    |                |                      |        reply message |
    |                |                      |<---------------------|
    |                |<-- DATA(reply) ------| pkt m (implicit ack) |
    |  completion    |   (frees pkt n)      |                      |
    |<---------------|                      |                      |

 UDP: the server engine copies each packet into a frame it owns.
 RDMA: the server engine gets slots (address, rkey) in the grant and
       RDMA-writes the reply into them, then one SEND with the slot index.
```

The core slot ownership invariant is stated as follows:

> A slot has exactly one owner at any time: the receiver, or the single
> sender it was granted to. A sender writes only slots it owns.
> Ownership returns to the receiver when the message is complete, and a
> slot is granted again only after the application has released it.

For bulk transfers, grants and step bitmaps replace packet ACK ranges:

| Property | Packet ACK ranges | Grants and bitmaps |
| --- | --- | --- |
| Reverse-path frames | One per data frame | One per 50 us or per unit |
| ACK overhead per 1 MiB | ~16 frames x ~60 B = ~1 KiB | 8 B bitmap per unit, piggybacked |
| Sender work per report | Range walk, O(window) | O(1) slot release |
| Loss signal | Three later ACKs | Unit timer + bitmap |
| Receive memory bound | Frame credits x frame size | Granted slots, by construction |
| Bookkeeping per frame | Packet number, acked flag, copy | One bit |

## N7. RPC

Three RPC shapes cover storage workloads:

| Kind | Messages | Use |
| --- | --- | --- |
| Small | One request, one reply | Metadata lookups, commits, heartbeats |
| Streaming | One request, credited stream of reply units | `GET_CHUNK` units, listings, map deltas |
| Staged | Independent idempotent messages on separate streams | `APPEND_STAGED` uploads (reserved, not built) |

The request header is 64 bytes and contains `op`, `flags`, `tenant`,
`epoch`, `request_id`, `deadline_ms`, `length`, and `digest` (reused as
a resume point on streaming retransmissions). The deduplication window
is keyed by `(peer, session)` over sequential identifiers
([sequential-ids.md](sequential-ids.md)). Expired identifiers fail
explicitly with `ID_EXPIRED` and are never re-executed.

Retry policy belongs to the client library rather than the transport.
Flow recovery handles transient loss inside a live stream, while the
client library manages failover to another replica or session. Fetch
combines multiple ranges and grants in one request to avoid per-chunk
round trips.

The native codec uses scatter-gather encoding to avoid concatenation
overhead on small RPCs (Cornflakes SOSP 2023, zBuffer PPoPP 2026):

- Headers are `#[repr(C)]` structs; payloads are slice lists emitted as
  iovecs without concatenation.
- Small pieces under 512 bytes are copied into the registered header
  buffer; larger pieces and 1 MiB units remain in place.
- Buffers originate from registered pools, making DMA safety a pool
  property.
- Callers must not mutate request buffers while a request is in flight.

## N8. Copy budget

The hot path moves each byte once without intermediate copies. A frame
is the shared unit of memory across kernel, engine, codec, and lane.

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

Two frame classes avoid allocating bulk-sized slots for small RPCs:
4 KiB for `lat`, and negotiated MTU-sized frames (up to 63 KiB) for
`blk`.

Per-datagram copy and payload-sized allocation accounting:

| Site | Copy | Alloc | Reason |
| --- | --- | --- | --- |
| Bearer `poll_recv` into `recv_buf` | 1 | 0 (reused) | Unavoidable without `io_uring` / `AF_XDP` |
| `decode_datagram` / `decode_body` | 0 | 0 | Borrows slices directly |
| Header field reads | 0 | 0 | Fixed integer offsets |
| Message body `to_vec()` on reply | 1 | 1 | Ownership boundary out of reassembler |
| Small `Reply` dedup record | 1 | 1 | Stored for replay |
| Small request `payload.to_vec()` | 1 | 1 | Kept in `InFlight` for retransmit |
| Outbox unsent pieces | 1 | 1 | Held until sent; sent frames live in pool |
| Retransmit datagram | 0 | 0 | Pooled slot re-stamped in place |
| Send-path build buffers | 0-1 | 0 (reused) | Cleared, never shrunk |
| Reply body at send boundary | 0 | 0 | Borrowed via `Reply::as_bytes` |

The current implementation avoids several hot-path copies and
allocations:

- Frames decode as borrowed slices without copying payloads.
- Sent streaming fragments reside in pooled frame slots under
  `transport::pool`. Retransmissions re-stamp the packet number and
  header CRC in place (`datagram_clones == 0`).
- Streaming deduplication entries store only the executed request
  identifier without payload bytes.
- Receive and scratch buffers are reused across poll rounds, eliminating
  per-round glibc trim and page-fault churn.

Measured on UDP loopback (release build, default allocator,
`tests/probes.rs`, p50 over 3000 rounds after 200 warm-up):

| Payload | UDP p50 | Faults/round | In-mem p50 |
| --- | --- | --- | --- |
| 5 B | 9.9 us | 0 | 2.1 us |
| 4 KiB | 10.7 us | 0 | 2.8 us |
| 8 KiB | 12.0 us | 0 | 3.0 us |
| 16 KiB | 12.1 us | 0 | 3.9 us |
| 32 KiB | 15.2 us | 0 | 5.5 us |
| 60 KiB | 20.5 us | 0 | 9.4 us |

Passing `Arc<[u8]>` slice handles through `Reply` and `Request` would
remove the remaining ownership-boundary copy, but it changes public
types and is deferred until pooled-receive transports (`io_uring` and
`AF_XDP`) make the saving worthwhile.

Benchmark gates in `examples/bench_stream.rs` enforce:
- `datagram_clones()` delta is `0`.
- `acks_sent()` delta is `0` on bulk streams.
- For 1 MiB units with window >= 8 MiB, `control/data < 0.02`.

## N9. RDMA bearer

Node-to-node and high-speed client paths will run the same protocol
over an RC queue pair (one QP per engine pair and class):

- Small messages use inline `SEND` into a posted receive buffer.
- Large messages use `RDMA WRITE` fragments into granted slots,
  followed by one `SEND` carrying the slot index as immediate data
  (one completion per message).
- Explicit grants (`kind == 1`) carry `(address, rkey, length, index)`,
  governed by the slot ownership rule (N6).
- `RDMA READ` is used only for pulls (`PULL_CHUNK` ranges or registered
  request bodies).
- Bearer selection is negotiated at `HELLO` (RDMA when both endpoints
  support it, UDP otherwise).
- Queue pair count scales as `engines * classes * peers`. Four engines,
  two classes, and 1000 clients require 8000 QPs per node, within RC
  limits. DCT is the planned fallback for tens of thousands of clients.

## N10. Client library (overview)

The planned client library supports three execution modes:

- **embedded:** the library runs engine threads internally.
- **fused:** the caller drives `poll()` and `submit()` on its own loop.
- **external:** a separate engine process communicates over
  shared-memory rings.

The surface accepts operations (session, class, deadline, scatter list,
and grant) and returns completions. Buffers come from registered
library pools or cached caller registrations. Client profiles (thin,
map-aware, and full) and failure policy sit above this transport crate.

## N11. What to specify, and what to check

Four specification layers cover the crate:

1. Wire format: byte-exact layouts, golden vectors, and fuzzed parsers.
2. Flow reliability and congestion control: RFC 9002 and Swift with the
   N5 adjustments.
3. Streams, credits, slots, and RPC: formal state machines and
   simulation.
4. Client surface: Rust traits and doctests.

Core properties:

| Property | Guarantee |
| --- | --- |
| Ordered delivery | Each stream passes messages to the caller once, in order, only when complete. |
| No head-of-line blocking | One stream never blocks another. |
| Credit conservation | In-flight frames never exceed posted frames; in-flight messages never exceed grants. |
| Slot rule | Every slot has exactly one owner at any time (N6). |
| Exactly-once | A request ID executes at most once; replays return the first reply. |
| Delivery | Without loss and with fair scheduling, every message is delivered or the session resets. |
| Session integrity | A restarted peer never accepts packets from an old session. |

Six Quint specifications under `models/shinkansen/` check these
properties via `quint run`, model mutants, and Apalache/TLC
(`quint verify`; see [models.md](models.md)):

- `models/shinkansen/smalls.qnt` (and shrunk verification variant
  `models/shinkansen/smalls_shrunk.qnt`): latency class lifecycle,
  frame and byte budgets, deduplication, deadlines, and admission
  rules.
- `models/shinkansen/blk.qnt`: bulk grants, slot ownership, step-bitmap
  repair, replay resume, and grant-ahead.
- `models/shinkansen/peer.qnt`: pool watermarks, per-peer ceilings, bulk
  shedding, and hysteresis.
- `models/shinkansen/hello.qnt`: `HELLO` session assignment, single-use
  nonces, wrap recovery, and dynamic-threshold advertised cap.
- `models/shinkansen/lanering.qnt`: shared `io_uring` ring SQ/CQ
  sizing, completion conservation, and liveness.

## N12. Open questions

1. **VPC congestion control:** whether ECN is marked reliably and
   whether delay targets remain stable under hypervisor virtual NICs.
2. **AF_XDP support:** which cloud NICs (ENA, gVNIC, Hyper-V) support
   zero-copy mode and what frame sizes they constrain.
3. **Engine count:** whether storage nodes benefit from more than one
   engine per NUMA node.
4. **Payload CRC for `lat`:** currently only the header CRC runs on
   both classes (software payload CRC costs roughly one core per
   25 Gbit/s). Chunk data is already protected by storage digests.
5. **RDMA QP scale:** at what peer count DCT becomes necessary over RC.
6. **Session authentication and encryption:** none is performed inside
   a trusted fabric; peers are identified by socket address.

## N13. Shinkansen in three services

Shinkansen is a library crate (`shinkansen`), separate from the node
daemon.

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

| Module | Responsibility |
| --- | --- |
| `shinkansen::reactor` | Loop, pollers, timer wheel, SPSC rings. |
| `shinkansen::bearer` | Kernel UDP, AF_XDP, RDMA RC. |
| `shinkansen::transport` | Flows, streams, credits, slots (pure state machine + glue). |
| `shinkansen::rpc` | Ops, request IDs, dedup, deadlines, scatter-gather codec. |
| `shinkansen::client` | Sessions, execution modes, transport surface. |

Three rules preserve crate reusability:

1. Nothing above `bearer` depends on sockets or queue pairs.
2. `transport` and `rpc` contain no storage logic.
3. Every service uses the same surface: operations in, completions out,
   and pooled frames.

Service integration:

- **Node daemon:** transport sessions are fused directly onto each
  storage or metadata lane on one shared `io_uring` ring
  ([../reactor/reactor.md](../reactor/reactor.md)), serving all storage
  operations.
- **S3 front end:** embeds the client library; HTTPS handling remains
  outside the crate.
- **NVMe-oF service:** uses the client library toward storage nodes and
  an SPDK target toward hosts initially.

### Node-side transport

- Flows per `(peer, class)` sit below streams and operations.
- Per-reactor completion queues are polled inside the reactor loop.
- Receive buffers use granted slots on RDMA or pooled frames on UDP.
- Per-tenant protection domains use short-lived capability tokens
  issued by the control plane.
- Each reactor applies weighted fair queueing per tenant and operation
  class.

## N14. The numbers the design has to meet

Rates are decimal gigabits (`1 Gebi/s = 1.074 Gbit/s`).

**Bandwidth-delay product (bytes in flight):**

| Rate | 50 us RTT | 200 us RTT | 1 ms RTT |
| --- | --- | --- | --- |
| 10 Gbit/s | 62 KB | 244 KB | 1.2 MiB |
| 100 Gbit/s | 610 KB | 2.4 MiB | 11.9 MiB |
| 400 Gbit/s | 2.4 MiB | 9.5 MiB | 47.7 MiB |

**Frames per second and u32 wrap time:**

| Rate | 8 KiB frames | 64 KiB frames | u32 wraps in |
| --- | --- | --- | --- |
| 10 Gbit/s | 153 K/s | 19 K/s | 7.8 h / 2.6 d |
| 100 Gbit/s | 1.53 M/s | 191 K/s | 47 min / 6.3 h |
| 400 Gbit/s | 6.1 M/s | 763 K/s | 12 min / 1.6 h |

These numbers dictate the following design constraints:

- Windows must be sized in bytes from the bandwidth-delay product
  rather than fixed frame counts. A 16 MiB flow window sustains
  100 Gbit/s up to approximately 1.3 ms RTT.
- At 1.5M frames/s, every per-frame operation must run in O(1) time.
- One acknowledgement per data frame doubles system-call and packet
  rates, so acknowledgements are sent per timer interval or per unit.
- 32-bit packet numbers wrap in minutes at 400 Gbit/s; wire version 2
  therefore uses 64-bit packet numbers.
- Single-syscall UDP loopback saturates near 20.5 us p50 for 60 KiB
  frames (roughly 24 Gbit/s one-way per core), requiring batching for
  higher throughput.

## N15. Two classes, two mechanisms

Small RPCs and bulk streams have opposing bottlenecks: small RPCs
optimize for one-RTT latency and minimal framing, whereas bulk streams
optimize for low reverse-path overhead and bounded receive memory.
Each class therefore uses a separate mechanism.

### `lat`: small RPCs, keep the QUIC-shaped recovery

- Each RPC consists of one request frame and one reply frame; the reply
  acknowledges the request.
- Uses 4 KiB frames (`FRAME_BYTES_LAT`) and a dedicated 1 MiB window
  (`WINDOW_BYTES_LAT`), never shared with `blk`.
- Uses 64-bit packet numbers with packet threshold `3` and a PTO timer.
- Admission is paced by server-advertised dynamic-threshold `LIMIT`
  caps (N24) so clients park locally instead of overflowing shared
  kernel receive buffers.

### `blk`: units over slots, repaired from bitmaps

- Uses no per-frame acknowledgements and no per-frame loss detection.
- Fixed 1 MiB units (`UNIT_BYTES`) are fragmented to the negotiated
  frame size (17 fragments on loopback, 118 at MTU 9000, and 745 at
  MTU 1500).
- Fixed 64-bit repair bitmaps cover 16 KiB steps (`REPAIR_STEP_BYTES`),
  independent of MTU.
- Receivers grant units via `GRANT(request_id, first_unit, n_units,
  released_to)` on UDP or explicit slots on RDMA.
- Grant-ahead re-grants when half of the current grant is consumed;
  stream completion sends a pure-release `GRANT` (`n_units == 0`).
- Incomplete or silent units trigger `REPORT` after 50 ms
  (`UNIT_REPAIR_AFTER_MS`). Reporting a clear step retransmits its
  already-sent pieces from pooled frames.
- Only the header CRC runs in both classes; chunk integrity relies on
  UDP checksums and storage digests.

| Resource | Default | Range |
| --- | --- | --- |
| Per flow, `lat` | 1 MiB (256 frames) | Fixed |
| Per flow, `blk` | 16 MiB (`window_bytes_blk`) | 4 MiB - 64 MiB |
| Per stream grant | 16 MiB = 16 units (`grant_bytes_max`) | 1 unit up |
| Per node frame pool | 1 GiB (`pool_bytes`) | 256 MiB - 8 GiB |

## N16. Defending the node's memory

One accountant enforces four ownership levels:

```
  node pool (1 GiB)
    |- per peer: floor 2 MiB (reserved), ceiling 1/4 of pool (contested)
    |    |- per class: lat 1 MiB / blk the rest of the share
    |    |    |- per stream: the grant (16 units, 16 MiB)
```

A peer's floor is reserved and cannot be consumed by other peers. Above
the floor, peers share the pool up to the contested ceiling (measured
in bytes, not frames). An uncontested peer may use the entire pool.
Retransmissions bypass the ceiling.

Every credit-charged send accounts for its actual datagram length. Full
windows return `NoCredit`; single datagrams exceeding the window
return `OverBudget`. Streaming deduplication entries hold no payload;
outboxes hold pooled frames for sent fragments and bytes only for
unsent pieces. `StreamCompleted` returns only the delivered unit count
because chunks are moved out by value as they complete.

Pool watermarks (with hysteresis):

| Level | Action |
| --- | --- |
| 70% | **Pause:** admit new bulk streams only for peers below their floor. |
| 85% | **Shrink:** refuse all new bulk streams. |
| 95% | **Shed:** end every live bulk stream with an `OVERLOADED` final unit; `lat` unaffected. |
| 50% | **Resume:** clear watermark state only below 50%. |

Slow-consumer backpressure propagates to the producer in four steps:

1. The application stops reading and the client stops sending
   re-grants.
2. The server grant drains and the pump skips that stream without
   affecting other peers.
3. For incremental push, the bounded channel fills and blocks the
   producer thread.
4. After 60 seconds of inactivity (measured from the last send,
   retransmission, or progress report), the outbox expires and all
   bytes return to the pool.

## N17. Caps, rates and the fast or broken client

Two threats motivate the per-peer limits. First, an `ACK` naming an
unknown stream must release no state; such frames are counted in
`unknown_stream_acks` and excluded from the garbage window. Second, a
stalled client must not pin the node buffer pool; byte-denominated
per-peer floors and ceilings isolate peers from one another.

| Limit | Default | When hit |
| --- | --- | --- |
| Concurrent streams per peer | 64 | Refused with `RESOURCE_EXHAUSTED` (`0x0FF3`) |
| Pending (deferred) per peer | 64 | Refused with `RESOURCE_EXHAUSTED` (`0x0FF3`) |
| Outbox bytes per peer | Per-peer share (N16) | Pump waits; push blocks |
| Receive buffer per stream | Grant (16 MiB default) | Frames past grant dropped |
| Message size | 1 MiB (`UNIT_BYTES`) | `TOO_LARGE` (`0x0FF4`) |
| Dedup entries | 4096 | LRU eviction (streams are payload-free) |
| Malformed datagrams | >= 1000/s or > 1% of >= 10000/s | Blackholed 1 s, doubling to 60 s |
| New RPCs per peer | Dynamic-threshold `LIMIT` (N24) | Client parks locally (`NoCredit`) |
| Stream lifetime | Request deadline / 60 s idle | Outbox freed |
| Tracked peers | 4096 | Idle zero-hold peer evicted; else drop new peer |

In a trusted fabric (N12), a peer is identified by its socket address.

## N18. Fair scheduling and isolation on the wire

**Fair pump.** Each pass grants every outbox one turn to send at most
one fragment. Passes repeat until no outbox can send, rotating the
starting outbox on each poll. Limiting each turn to one fragment avoids
overrunning socket buffers with full 1 MiB bursts.

**Dual-bearer isolation.** `bearer::DualBearer` routes `blk` (class 1)
to a bulk socket and all other traffic to a latency socket. Receives
always drain the latency socket first.

**Client-side multiplexing.** `bearer::MuxBearer` runs multiple client
sub-sessions over a single socket:

- Polling drains the inner bearer and routes datagrams to slot queues
  by `(peer, session_id)`, capped at `MUX_QUEUE_CAP`.
- Handshakes serialize through a gate because `HELLO_ACK` carries no
  nonce.
- Slots retain old session bindings across re-`HELLO` so in-flight
  replies still reach the caller.
- Dropping a slot removes its bindings, queue, and gate entry.

## N19. Configuration rules

Three rules distinguish knobs from constants:

1. If two machine classes would choose different values, the parameter
   is a knob (`Limits` field).
2. If changing the value changes the wire format (such as `UNIT_BYTES`
   or `REPAIR_STEP_BYTES`), the parameter is a constant.
3. Path-MTU-derived `frame_size` is neither: the path determines it
   during handshake negotiation.

`validate()` rejects invalid configurations at startup: a floor above
the ceiling, a pool smaller than eight floors,
`grant_bytes_max < UNIT_BYTES`, `window_bytes_blk` below one datagram,
or any zero bound.

A drift test (`config_reference_lists_every_knob`) verifies that every
`Limits` field appears in [config.md](config.md).

**Machine-class profiles:**

| Profile | Target | `pool_bytes` | `window_bytes_blk` | `grant_bytes_max` | `peer_floor_bytes` | Ceiling | `peer_max_streams` | `peer_rpc_per_s` |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `Client` | SDK hosts (10-25 G) | 128 MiB | 4 MiB | 4 MiB | 1 MiB | 1/1 | 16 | 5 K |
| `Edge` | Small nodes, VMs (10 G) | 256 MiB | 4 MiB | 4 MiB | 1 MiB | 1/2 | 32 | 20 K |
| `Storage100G` | Storage nodes (2x100 G) | 1 GiB | 16 MiB | 16 MiB | 2 MiB | 1/4 | 64 | 100 K |
| `Storage400G` | Dense nodes (400 G) | 4 GiB | 64 MiB | 64 MiB | 2 MiB | 1/10 | 64 | 200 K |
| `Custom` | Manual tuning | -- | -- | -- | -- | -- | -- | -- |

**Sizing formulas:**

1. `window_bytes_blk`: next power of two >= `2 * flow_rate * RTT`.
2. `pool_bytes`: `64 * window_bytes_blk`, capped at 10% of RAM.
3. `window_bytes_lat`: 1 MiB on servers, 512 KiB where small RPCs are
   rare.
4. `peer_floor_bytes`: `2 * window_bytes_lat`. Ceiling fraction:
   `1 / expected_busy_peers`.
5. `peer_max_streams` and `peer_rpc_per_s`: sized to core capacity.

Precedence runs from built-in default, to profile, to configuration
file, to per-node override. Configuration loaders must reject unknown
keys.

## N20. Gates and measurements

Changes to protocol invariants land in Quint specifications before Rust
implementation. Simulation (`quint run`), mutants, and Apalache
(`quint verify`) gate protocol changes.

Implemented gates (`examples/bench_stream.rs`):
- `datagram_clones()` delta is `0`.
- `acks_sent()` delta is `0` on bulk streams.
- For 1 MiB units with window >= 8 MiB, `control/data < 0.02`.

The pinned allocation baseline (`tests/alloc.rs`) is 60 allocations per
4-message stream (executed with `--test-threads=1`).

Open targets are zero allocations per frame in steady state and fewer
than one system call per MiB at 64 KiB frames.

## N21. The batched bearer

Single-syscall UDP hits a per-core ceiling near 20.5 us p50 for
60 KiB datagrams. Batching removes that ceiling in layers:

1. **Batch API:** `Bearer::send_batch(&[(Peer, &[u8])])` flushes all
   sends queued during a session poll round in one call. Keeping the
   batch inside the session preserves the invariant that "sent" means
   handed to the kernel.
2. **UDP GSO and GRO:** `send_gso` coalesces leading runs of equal-size
   same-destination datagrams into one `sendmsg` call with
   `UDP_SEGMENT`. Total payload stays within the 65,507-byte IP/UDP
   limit. If the kernel returns `EMSGSIZE` or `EOPNOTSUPP`, GSO latches
   off and falls back to `sendmmsg`. On receive, `UDP_GRO` expands
   coalesced arrivals into individual segments.
3. **`sendmmsg` and `recvmmsg`:** receives pull up to 16 datagrams per
   `recvmmsg` call into mmap-backed slots; sends transmit bursts via
   `sendmmsg` with zero-copy iovecs.
4. **`io_uring` provided buffers (`iouring_batch`):** one armed
   `RecvMulti` SQE feeds a 64-entry provided buffer ring (`BufArena`).
   Transmits use `SendMsg` SQEs with `UDP_SEGMENT` over a 64-slot pool
   and one `io_uring_submit` per batch. Cross-thread `OwnedRecv::drop`
   returns buffer indices through the lock-free indexed `RecycleQueue`
   without acquiring a mutex on drop or lane drain. Idle loops spin for
   100 us before blocking in `io_uring_enter(min_complete=1)` to avoid
   operating system sleep jitter on RPC latency.
5. **AF_XDP:** `AfXdpBearer` is implemented in
   `shinkansen/src/bearer/af_xdp_bearer.rs`
   ([af-xdp.md](af-xdp.md)).

## N22. Decisions taken

1. **Slots and step bitmaps for bulk:** replaces per-frame ACKs with
   8-byte piggybacked bitmaps (compared to roughly 1 KiB per MiB) and
   O(1) slot release.
2. **Wire version 2:** introduces 64-bit packet numbers, negotiated
   frame sizes, and a unified `GRANT` frame carrying window, frontier,
   and bitmaps.
3. **Path-sized frames, fixed units and steps:** bulk frames negotiate
   to `min(63 KiB, mtu - 92)` to avoid IP fragmentation, while units
   remain 1 MiB and repair bitmaps remain 64 bits over 16 KiB steps.
   `UNIT_END` remains distinct from `LAST` so non-final units complete
   independently.
4. **Request ID scopes stream control:** every stream uses stream ID 1;
   outboxes are keyed by `(peer, request_id)` and fragments carry the
   11-byte reply header (roughly 0.02% of a unit).
5. **One packet-number space per flow:** `lat` charges the budget and
   acknowledges packets by number; `blk` is numbering-only with bitmap
   repair.
6. **Replay resume over restart-from-1:** retransmitting a streaming
   request with a resume point avoids amplification by re-sending only
   undelivered retained units.
7. **Constants over fake knobs:** values fixed by the wire or shared
   across all machine classes remain constants.
8. **No huge-page knob:** `pool_bytes` pages commit lazily on first
   touch.
9. **Resume point in `digest`:** reuses the existing 16-byte request
   header field.
10. **Unified `GRANT` control frame:** carries initial grants,
    half-grant refills with frontier and piggybacked bitmaps, and final
    pure releases (`n_units == 0`).

## N23. Planned and deferred work

- **`Arc<[u8]>` slice handles:** removes the last ownership-boundary
  copy on `Reply` and `Request`; deferred until pooled-receive
  transports (`io_uring` and `AF_XDP`) make the change worthwhile.
- **DPDK PMD bearer:** kernel-bypass UDP currently uses `AfXdpBearer`;
  a full L2/L3/L4 multi-queue DPDK PMD bearer is deferred.
- **Latency RTT time threshold:** RFC 9002 `max(kRTT, kGranularity)`
  timer wired to reactor timers.
- **Swift congestion control:** delay-target AIMD and pacing beyond
  fixed windows and dynamic-threshold `LIMIT` caps.
- **Exhaustive Apalache check in `validate.sh`:** currently executed
  as a separate verification step.
- **S3 front-end profile:** deferred until its traffic shape is
  measured.
- **Open items:** streams with units wider than the window stall after
  the first re-grant (unreachable at the default 16 MiB window and
  1 MiB unit); `tests/alloc.rs` requires `--test-threads=1`.

Out of scope: migration, path validation, selective acknowledgements
beyond `(gap, run)`, and packet-number wrap (eliminated by 64-bit
numbers).

## Off the shelf for very high speed links

| Primitive | Role | Where used |
| --- | --- | --- |
| Swift (SIGCOMM 2020) | Delay-target AIMD, fabric/endpoint windows, pacing | Congestion control (N5) |
| Homa | Receiver-driven grants and priorities without PFC | Grants and credit model (N6) |
| DCTCP (SIGCOMM 2015) | Single-bit ECN marking | Optional second signal (N5) |
| RDMA RC (RoCEv2/IB) | Hardware reliability, zero-copy, 1-10 us RTT | RDMA bearer (N9) |
| AF_XDP / `io_uring` | Low-copy receive/transmit, GSO/GRO | Copy budget and batching (N8, N21) |
| DPDK | Kernel-bypass bursts for 100s Gbit/s | Deferred (N21) |
| SoftRoCE / siw | Software verbs API on stock kernels | Lab testing only |

## Reference: papers

| Paper | Key contribution |
| --- | --- |
| Seastar / ScyllaDB | Shared-nothing thread-per-core reactor, per-core SPSC forwarding mesh, lock-free sharded ownership. |
| Swift (SIGCOMM 2020) | Separate fabric/endpoint delay targets, immediate ACKs, pacing, no PFC. |
| eRPC (NSDI 2019) | Packet credits per flow, fixed concurrent request slots, client-owned recovery state. |
| MTP (NSDI 2025) | Message-granularity reliability and credit independent of packet numbers. |
| Cornflakes (SOSP 2023), zBuffer (PPoPP 2026) | Hybrid scatter-gather serialization (copy small fields, keep large buffers in place). |

## N24. The outstanding cap for the latency class

Under heavy fan-in (many clients issuing concurrent small RPCs),
clients can collectively exceed the server's shared kernel receive
buffer. Silent drops turn sub-millisecond RPCs into PTO recovery
cycles, producing application-layer congestion collapse.

Other mechanisms do not prevent this collapse:

- Server-side rate gates trigger only after datagrams have already
  crossed the wire and overflowed the receive buffer.
- Per-flow windows (N16) are independent per client; no single flow
  observes overflow in the shared buffer.
- Integer-millisecond RTT estimators miss microsecond queueing delay
  until packet drops have already occurred.

Dynamic-threshold `LIMIT` advertisement enforces the cap at the sender:

- **Advertisement:** `LIMIT` frames advertise each peer's effective
  outstanding cap derived from the deduplication window pool:
  `occupied(peer) + max(allowance, free_slots)`, clamped to the ceiling
  (initial allowance: 32). Occupancy is read directly from the
  deduplication table, so the cap does not drift.
- **Enforcement:** `submit_small` counts un-replied small RPCs. Above
  the advertised cap, it returns `NoCredit` locally without sending a
  datagram, turning overload into submit delay rather than packet drops
  and PTO cycles.
- **Recovery:** each reply frees a slot (the reply acknowledges the
  request, N15) and reopens the cap for the next queued submission.
