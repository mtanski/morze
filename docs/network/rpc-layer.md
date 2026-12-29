# The RPC Layer

Subordinate to [protocol.md](protocol.md) and [design.md](design.md).

`shinkansen/src/rpc/` defines the transport-level framing, dispatch table,
and deduplication state machine that sit beneath every `morze` service
(`cnode`, `snode`, `rnode`, `lfsnode`, and `dbnode`). It carries opaque byte
payloads so the transport crate stays dependency-free and schema-agnostic;
services own their own payload schemas (Cap'n Proto for structured RPCs and
manifests, compact fixed-layout headers for hot-path storage ops).

## 1. Module layout

| File | Responsibility |
| --- | --- |
| `shinkansen/src/rpc/header.rs` | 36-byte fixed wire header (`MAGIC_BYTES`, `VER = 2`, `CLASS_LAT` / `CLASS_BLK`, 64-bit `packet_number`, CRC32C) |
| `shinkansen/src/rpc/frame.rs` | `Frame` enum (`Hello`, `HelloAck`, `Data`, `Ack`, `Grant`, `Report`, `Resend`, `Limit`, `AsmReport`, `Ping`, `Pong`, `Goodbye`, `StatelessReset`) and `MAX_HELLO_AUTH_TOKEN_BYTES = 256` |
| `shinkansen/src/rpc/codec.rs` | Little-endian `encode_frame` / `decode_body` with explicit bounds checks before any allocation |
| `shinkansen/src/rpc/wire.rs` | `encode_datagram`, `decode_datagram`, and `build_datagram` combining header + body |
| `shinkansen/src/rpc/request.rs` | 64-byte `RequestHeader` (`op`, `flags`, `tenant`, `epoch`, `request_id`, `deadline_ms`, `length`, `digest`) |
| `shinkansen/src/rpc/op.rs` | `Op::Small(u8)` and `Op::Streaming(u8)` pairing traffic kind with wire dispatch tag |
| `shinkansen/src/rpc/dispatch_types.rs` | `Mutability`, `StatusCode`, `Reply`, `Event`, `Request`, `HandlerOutcome`, `RpcHandler`, `OpClosure`, `StreamClosure` |
| `shinkansen/src/rpc/dispatch.rs` | `DedupTable`, `WindowGate`, `StoredReply`, `InFlightTable`, `rpc_op!`, and `streaming_op!` |

## 2. Wire framing and request header

Every datagram starts with a 36-byte `Header` (`protocol.md`, section 2)
verified by `length` and CRC32C before body decoding. `decode_body` checks
exact lengths and explicit field caps (`FRAME_SIZE_MIN..=FRAME_SIZE_MAX`,
`rpt_count <= 64`, `count <= 32`, `auth_token_len <= 256`) before allocating
any `Vec`.

Inside the first `DATA` payload, every RPC begins with the 64-byte
`RequestHeader` (`design.md`, N7):

- `op` (`u8`): dispatch tag (`0x01` small, `0x02` streaming, `0x03` staged,
  service tags `>= 0x80` or service-assigned op codes).
- `flags` (`u8`): includes `FLAG_IDEMPOTENT` (`0x04`, allows re-execution when
  a reply is unretained or duplicated) and `FLAG_IMPLICIT_GRANT` (`0x08`, lets
  a small-framed request receive a lazily granted streamed reply).
- `tenant` and `epoch` (`u64`): routing and fencing metadata passed straight
  to handlers.
- `request_id` (16 bytes on the wire; low 8 bytes carry `(session: u32,
  seq: u32)` for sequential-id ordering in
  [sequential-ids.md](sequential-ids.md)).
- `deadline_ms` (`u64`): absolute deadline in ms (`0` = no deadline).
- `digest` (`[u8; 16]`): carries the streaming replay resume point (`u64` LE
  in bytes `0..8`) for retransmitted streaming requests (`protocol.md`,
  section 6).

## 3. Handler registration and dispatch

Services register handlers on `Session` using `RpcHandler` or the helper
macros in `shinkansen/src/rpc/dispatch.rs`:

- `rpc_op!(tag, name, closure)` wraps a closure returning `Reply` into an
  `OpClosure`.
- `streaming_op!(tag, name, closure)` wraps a closure returning `Vec<Reply>`
  into a `StreamClosure`.
- Implementing `RpcHandler` directly lets a handler return:
  - `HandlerOutcome::Reply(Reply)` for immediate single-frame replies.
  - `HandlerOutcome::Stream(Vec<Reply>)` for bounded pre-built streams.
  - `HandlerOutcome::StreamPush(mpsc::Receiver<Vec<Reply>>)` for incremental
    server push with bounded-channel backpressure (`protocol.md`, section 8.7).
  - `HandlerOutcome::Pending` for deferred completion via `Session::complete`
    or `Session::complete_by_key` once disk or upstream RPC work finishes.
- Handlers that accept multi-fragment streamed requests can override
  `wants_segments() -> true` to inspect `Request::segments` (`&[Bytes]`)
  without coalescing into a contiguous buffer.

Authentication happens once during the `Frame::Hello` handshake (token
length bounded by `MAX_HELLO_AUTH_TOKEN_BYTES`), avoiding per-RPC credential
parsing or allocations on the hot path.

## 4. Status codes and errors

`StatusCode` maps wire `u16` reply codes into explicit failure categories so
callers never parse error strings:

| Constant | Value | Meaning |
| --- | --- | --- |
| `StatusCode::Ok` | `0x0000` | Success |
| `StatusCode::Decode` | `0x0FF0` | Payload decode failure |
| `StatusCode::Handler` | `0x0FF1` | General handler error |
| `CODE_OVERLOADED` | `0x0FF2` | Peer token bucket exhausted; retry later |
| `CODE_RESOURCE_EXHAUSTED` | `0x0FF3` | Server over per-peer held-state cap (`design.md`, N17) |
| `CODE_TOO_LARGE` | `0x0FF4` | Streamed message body exceeds unit bound (`protocol.md`, section 8.2) |
| `CODE_REPAIR_UNAVAILABLE` | `0x0FF5` | Unit released or non-idempotent reply evicted inside deadline (`protocol.md`, section 8.5) |
| `CODE_ID_EXPIRED` | `0x0FF6` | Request id below window base and past deadline ([sequential-ids.md](sequential-ids.md)) |
| `CODE_ID_AHEAD` | `0x0FF7` | Request id at or past `base + WINDOW` ([sequential-ids.md](sequential-ids.md)) |
| `CODE_NOT_FOUND` | `0x0FF8` | Missing chunk/object (distinct from corruption) |
| `CODE_EMPTY_STREAM` | `0x0FF9` | Streaming handler emitted zero messages |
| `CODE_UNKNOWN_OP` | `0xFFFF` | Unregistered op tag |

Mid-stream failures arrive as `Reply::ChunkErr` on the final message; any
prior `Reply::Chunk` events stand.

## 5. Deduplication and window gating

`DedupTable` enforces sequential-id ordering and at-most-once execution for
mutating operations (`protocol.md`, section 6):

- Each `(peer, session)` pair gets a `SessionWindow` with a contiguous
  `base`, an admit-bit ring, and a seq-addressed `VecDeque` so steady-state
  inserts and front evictions avoid per-request allocations.
- Retention is governed by `deadline_ms + OUTBOX_DEADLINE_GRACE_MS` and two
  per-peer budgets (`DEDUP_MAX_ENTRIES_PER_PEER` and `DEDUP_BYTES_PER_PEER`).
  Streaming replies store only the `StoredReply::Streamed` marker, never the
  streamed payload bytes (`design.md`, N8).
- Defensive caps bound memory against crafted input:
  - `DEDUP_MAX_GAP_PAD = 16_384` bounds tombstone padding on sparse seqs.
  - `DEDUP_MAX_SESSIONS_PER_PEER = 128` caps concurrent session windows per
    peer.
  - `EMPTY_WINDOW_IDLE_MS = 30_000` reclaims idle empty windows without
    resetting `base` during immediate retries.
- `WindowGate::Unretained` separates evicted-but-live requests from expired
  ones: idempotent ops may re-run, while mutating ops return
  `CODE_REPAIR_UNAVAILABLE` rather than risking silent double execution.

## 6. Service-layer payloads (Cap'n Proto)

`shinkansen` intentionally omits a `service!` macro, serde adapters, or a
`capnp` dependency. Above the transport, structured services generate Rust
bindings at build time (Cargo `build.rs` and Bazel `capnp_rust_library`;
never checked into git) from schema files:

- `proto/cnode/schema/cnode.capnp` (unpacked on the wire, packed for Raft
  logs and snapshots)
- `proto/lfsnode/schema/lfs_rpc.capnp` and `proto/lfsnode/schema/lfs_disk.capnp`
- `db/proto/morzedb_rpc.capnp`
- `blocks/log/schema/log_manifest.capnp`
- `rnode/schema/repair.capnp`

## 7. Fiber drivers above `Session`

Synchronous callers can drive `Session::submit_small`,
`Session::submit_stream`, and `Session::poll_into` directly in a loop.
Note that a single outstanding small RPC cannot trigger packet-threshold
fast retransmit because no later ACK arrives; lost single requests wait for
timeout.

For pipelined, multi-outstanding client workflows and handlers that perform
upstream I/O without blocking a lane thread,
`shinkansen/src/reactor/session_bridge.rs` provides `SessionBridge`,
`FiberSpawnHandle`, and `FiberTask` over stackful fibers
([../reactor/coroutines.md](../reactor/coroutines.md)). Each fiber suspends
on a per-fiber result slot while the bridge batches submits, retries
credits, demuxes completions, and drives spin-then-block wakeup.

## 8. Why This (and Not X): Bounded Cap'n Proto Framing

- **Why not JSON?** Text parsing burns CPU and allocates heavily for every
  field, blurs integer widths (`u64` / `u128` IDs), and has no compile-time
  schema contract. Binary framing keeps RPC dispatch predictable and compact.
- **Why not Protobuf (`prost`)?** Protobuf relies on varint decoding and
  generates allocating `Vec`/`String` structs on every message. Cap'n Proto
  uses fixed little-endian word layouts that allow direct slice reads
  (`read_message_from_flat_slice`), natural `Data`/`UInt64` fields, and
  traversal/nesting limits enforced before copying untrusted network input.
- **Why keep `shinkansen/src/rpc/` schema-agnostic?** Hot storage ops can
  carry minimal fixed-layout binary headers without paying for an envelope
  serializer, while control-plane, filesystem, repair, and database services
  share the exact same transport, flow control, and dedup engine.
- **Why no generated `service!` macro inside `shinkansen`?** Keeping `Session`
  explicit about `Mutability`, `HandlerOutcome`, and `Bytes` segments prevents
  hidden allocations and makes deferred/fiber dispatch explicit at every call
  site.
