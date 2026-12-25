# The RPC authoring layer

Subordinate to [protocol.md](protocol.md) and [design.md](design.md).

Why this layer exists: the raw `Session` API (`submit_small`,
`submit_stream`, `poll`) exposes bare byte tags and untyped byte
slices. Without a typed layer, callers can easily submit on a server
session, pair the wrong reply type with a request, or misread partial
messages.

Goal: adding an RPC means writing one handler with typed request,
reply, and error values. Tags, codecs, session plumbing, and client
call sites are generated. Wrong directions, unknown ops, and malformed
payloads become compile errors or typed runtime errors.

## 1. The shape

```rust
shinkansen::service! {
    service Store {
        rpc get(tag = 0x10, error StoreError) -> (GetReq, GetReply);
        stream list(tag = 0x11, error StoreError) -> (ListReq, ListReply);
    }
}
```

The macro generates two handles per service:

- **`Server` handle**: registers a `TypedHandler` or
  `TypedStreamHandler` per RPC using the declared tag and types.
  Calling `add_to(&mut Session)` finishes registration. A `const`
  assert rejects duplicate tags at compile time.
- **`Client` handle**: wraps `&mut Session` and exposes one typed
  method per RPC.
  - `get(&mut self, tenant, epoch, req: &GetReq, deadline, now_ms) -> Result<GetReply, ClientError>`
    drives `session.poll` until the matching completion or deadline.
  - `list(...) -> Result<Vec<ListReply>, ClientError>` buffers all
    stream replies. For per-chunk delivery, see section 6.

## 2. The codec

Why no serde: the typed layer reuses the session's little-endian wire
primitives (`Encodable` / `Decodable`), implemented for integers,
`Vec<u8>`, `String`, and fixed-size arrays. There is one wire format
and no extra serialization layer.

- Fields encode in declaration order with explicit lengths.
- Decodes are total and never panic on truncated input.
- Malformed payloads return `ClientError::Decode` and an error reply,
  never a partial struct.
- Custom structs implement `Encodable` / `Decodable` by hand until a
  derive macro is added.

## 3. What the compiler checks

| Check | Where enforced | Notes |
| --- | --- | --- |
| Tag collisions within a service | Compile time | `const` assert checks tags are pairwise distinct. |
| Request / reply type pairing | Compile time | Generated client methods take and return the declared types. |
| Error codes per service | Compile time / trait | Handlers return `Result<T, E>` where `E: ServiceError` maps errors to wire `code()` and `message()`. `String` implements `ServiceError` with `CODE_HANDLER`. |
| Session direction | Runtime | `Client::new` returns `SubmitError::WrongDirection` on a server session because session mode is a runtime value. |

Using `ServiceError` lets callers distinguish cases like "not found"
from "epoch fenced" by code rather than parsing error text.

## 4. What stays runtime-checked

| Condition | Result |
| --- | --- |
| Unknown op on the wire | Server answers `CODE_UNKNOWN_OP`; client sees `ClientError::Server { code, message }`. |
| Payload decode failure | Server answers `CODE_DECODE` without calling the handler. |
| Deadline exceeded | Client returns `ClientError::TimedOut`. Whichever fires first cleans up the entry: `poll(now_ms)` expiry or explicit `Session::cancel`. |
| Bearer send error during `poll` | Swallowed by `poll` and counted in `errors()`; client call eventually returns `ClientError::TimedOut`. |
| Bearer send error during `submit` | Returned immediately as `ClientError::Submit(SubmitError::Send)`. |

## 5. The client loop (single outstanding call)

`StoreClient::get` submits one request and polls `session.poll` until
completion, timeout, or error. This helper is intentionally synchronous
because the engine has no async runtime.

Loss limitation: with only one request in flight, no later ACK can
arrive to trigger packet threshold 3. A lost request on this helper
therefore times out instead of retransmitting. Pipelined recovery
works at the session layer (protocol.md, section 7) and via fibers
(section 8).

## 6. Streaming delivery

A declared `stream` RPC provides two client methods:

- **Buffered**: `list(tenant, epoch, req, deadline, now_ms) -> Result<Vec<ListReply>, ClientError>`.
  Collects every message and returns the `Vec` on completion.
- **Incremental**: `list_each(..., on_chunk) -> Result<(), ClientError>`.
  Declared as `stream list as list_each` because `macro_rules!` cannot
  synthesize identifiers.
  - `on_chunk(Rep, StreamChunkMeta) -> StreamNext` runs in stream order.
  - `message_seq` is 1-based; `delivered` is the prior count.
  - Returning `StreamNext::Stop` calls `Session::cancel` (releasing the
    entry and credit, dropping late messages) and returns `Ok(())`.
  - A mid-stream server error arrives after prior chunks as
    `Err(ClientError::Server)`.

Callers that need raw `request_id` control or custom polling use
`StreamChunk` events directly on `Session`.

## 7. Deliberately out of scope

- Derive macros for `Encodable` / `Decodable`.
- Versioned schemas, compatibility layers, and IDL codegen.
- Wire-level server cancellation (`RESET_STREAM`). Client early stop
  only cancels client-side state.
- Backpressure beyond grants and incremental server push
  (`HandlerOutcome::StreamPush(rx)`).
- Async/await future adapters over raw sessions (use fibers in
  section 8 instead).

## 8. Fiber drivers above the session

Business logic that must suspend (client workflows, handlers calling
upstream, stream producers) runs as stackful fibers over the session
(docs/reactor/coroutines.md).

- **`SessionBridge`** is one task per session. It drains submit chains,
  demuxes completions into per-fiber result slots, retries credits,
  buffers streams, flushes in batches, and handles spin-then-block
  wakeup.
- **`FiberTask`** is one task per fiber, resumed when its result slot
  fills.
- **`api.call(..)` / `api.call_stream(..)` + `api.next_chunk(..)`**
  perform one RPC round trip or streamed collect per suspend.
  `NoCredit` parks inside the bridge until its deadline. Server error
  statuses are returned as data (`RpcReply.status`).

The typed authoring layer stays synchronous (section 5). Multi-
outstanding client work uses fibers over the raw session bridge.
