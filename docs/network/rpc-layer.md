# The RPC authoring layer: services that are hard to get wrong

Part of the design docs, subordinate to [protocol.md](protocol.md)
(the wire) and [design.md](design.md). The session layer
(submit_small, submit_stream, poll) is correct but raw: op tags are
bare bytes, payloads are bare byte slices, and nothing stops an app
from submitting on a server session, mismatching a reply to a
request, or reading half a message. This file fixes the typed layer
on top: what a service author writes, what the compiler checks, and
what remains runtime-checked.

The core requirement, stated once:

> Adding one RPC means writing one function (or one async-looking
> closure for streams) with typed request and reply values. The op
> tag, the codec, the session plumbing, and the client call site are
> generated. Wrong direction, unknown op, and malformed payloads are
> compile errors or typed errors - never silent misbehavior.

## 1. The shape

```rust
shinkansen::service! {
    service Store {
        // one small RPC: reply type implements Encodable, the error
        // type implements ServiceError
        rpc get(tag = 0x10, error StoreError) -> (GetReq, GetReply);
        // one streaming RPC: the hook returns the whole reply set
        stream list(tag = 0x11, error StoreError) -> (ListReq, ListReply);
    }
}
```

The macro generates, per service:

- a `Server` handle: one method per RPC that registers a
  `TypedHandler`/`TypedStreamHandler` under the declared tag with
  the declared request/reply/error types, then `add_to(&mut Session)`
  closes the registration. Tags inside one declaration are checked
  pairwise distinct at compile time (a `const` assert; a duplicate
  tag fails the build).
- a `Client` handle, built from a `&mut Session` (wrong direction is
  a runtime `SubmitError::WrongDirection` at `new`):
  - one method per RPC with the request and reply types baked in --
    `get(&mut self, tenant, epoch, req: &GetReq, deadline,
    now_ms) -> Result<GetReply, ClientError>` drives the session loop
    itself (poll until the matching completion, with a deadline;
    `now_ms` is the session's clock). A wrong type at the call site is
    a compile error.
  - `list(...) -> Result<Vec<ListReply>, ClientError>` - buffered;
    the per-chunk surface stays on the session (section 6).

## 2. The codec: one wire format, no serde

Payloads encode through the existing little-endian primitives
(`Encodable`/`Decodable`, implemented for the integer types,
`Vec<u8>`, `String`, and fixed-size arrays). A struct with a
`Vec<u64>` field impls the traits by hand; a derive-macro is a
follow-up change. The wire format itself is protocol.md, section 4 --
this file covers only the typed layer's contract:

- The wire format is the same one the session layer speaks; the
  typed layer adds nothing to it. The codec is prefix-safe by
  construction (fields in declaration order, lengths explicit), so a
  malformed payload decodes to `ClientError::Decode` and an error
  reply, never a partial value.
- `Encodable`/`Decodable` are total: no panics on truncated input;
  every decode failure is a typed error.

## 3. What the compiler checks (and what stays runtime)

- Wrong direction: a runtime check -- `Client::new` returns
  `SubmitError::WrongDirection` for a server session (the macro
  cannot look at the session's mode).
- Tag collisions inside one service declaration: a compile error (the
  macro's const block asserts the tags pairwise distinct).
- Request/reply type pairing: the generated client methods take and
  return the declared types; a wrong type at the call site is a
  compile error. (Raw-byte APIs still exist one layer down, on
  `Session`.)
- The error type is fixed per service: handlers return
  `Result<T, StoreError>`, and the wire error code is derived from
  the error value through the `ServiceError` trait (`code()` +
  `message()`), so a "not found" is distinguishable from "epoch
  fenced" without parsing English. `String` implements `ServiceError`
  with the shared `CODE_HANDLER`, so a service can start with
  `String` and grow a real error enum without changing call shapes.

## 4. What stays runtime-checked (and typed)

- Unknown op on the wire: the session already answers
  `CODE_UNKNOWN_OP`; the client surfaces
  `ClientError::Server { code, message }`.
- Payload decode failure on the server: an error reply
  (`CODE_DECODE`), the handler is never called on garbage.
- Deadline exceeded: `ClientError::TimedOut`; the entry is cleaned by
  whoever fires first -- the session's expiry on `poll(now_ms)`, or
  the call loop's own deadline, which cancels explicitly
  (`Session::cancel` releases the entry and the credit; the session
  keeps the retransmit decision, protocol.md, section 7).
- Connection-level failures (bearer send error): a bearer error
  inside the loop is swallowed by `poll` (the session counts it in
  `errors()`), so the call reports `TimedOut`; a submit-time send
  failure surfaces as `ClientError::Submit(SubmitError::Send)`.

## 5. The client loop (single outstanding call)

`StoreClient::get` submits, then drives `session.poll` in a loop
until the completion event for its request id, its timeout, or an
error. This is deliberately not async: the engine has no async
runtime, and a blocking helper with a deadline is honest about that.
Multi-outstanding calls live in the fiber tier above the session
(section 8); the loop documents its single-outstanding limit in
its doc comment.

Loss honesty: one outstanding call means no later ack ever arrives,
so the packet threshold (3 later acks) can never fire -- a lost
request here is a timeout, not a retransmit. The session's
request-retransmit path exists and works when the caller pipelines
(protocol.md, section 7); the typed layer does not. A timer-based
recovery for this layer is a design gap, not a promise.

## 6. Streaming delivery

A declared stream gives the client two methods:

- Buffered: `list(tenant, epoch, req, deadline, now_ms) ->
  Result<Vec<ListReply>, ClientError>`. Every message is collected;
  the `Vec` comes back when the stream completes. The natural call
  is "give me everything".
- Incremental: `list_each(..., on_chunk) -> Result<(),
  ClientError>`. The stream declaration names it (`stream list as
  list_each`) because `macro_rules!` cannot build identifiers.
  `on_chunk(Rep, StreamChunkMeta) -> StreamNext` runs per delivered
  message, in stream order: `message_seq` is the 1-based position,
  `delivered` the count before it. Returning `StreamNext::Stop`
  cancels the request (`Session::cancel`: the entry and the credit
  are released, late messages dropped) and returns `Ok(())` -- the
  consumer keeps what it collected in its own closure. A server error
  mid-stream is the final message: `Err(ClientError::Server)` after
  the chunks that were delivered. The raw-session `StreamChunk`
  events remain underneath for callers who need the request_id or
  want to drive polls themselves.

## 7. What is deliberately not here

- Derive macros for Encodable/Decodable (manual impls for the
  standard payload primitives; a derive is mechanical if the
  derive-macro work lands).
- Versioned schemas, round-trip compatibility, IDL codegen.
- Server-side cancellation wire message (client hangup mid-stream
  cancels client-side state; telling the server to stop producing is
  a RESET_STREAM follow-up).
- Backpressure beyond the grant and incremental server push: a
  streaming handler returns `HandlerOutcome::StreamPush(rx)` with a
  bounded channel, and the pump drains it until 64 pieces are unsent.
- An async facade / future adapter over raw sessions (the fiber
  tier in section 8 is the async surface above the session).

Each of these gets its own design note when implemented.

## 8. Fiber drivers above the session

Business logic that suspends -- client workflows, handlers that
call upstream, producers that pace streams -- runs as stackful
fibers over the session (docs/design/coroutines.md for the tier
rules and the layering default). A fiber resume, a callback
closure, and a stackless `PollTask` are the same executor citizen:
the `SessionBridge` is one task per session (submit-chain drain,
completion demux into per-fiber result slots, credit retry, stream
buffers, one batched flush, spin-then-block wakeup) and each fiber
is a `FiberTask` resumed per round when its slot fills.

- `api.call(..)` / `api.call_stream(..)` + `api.next_chunk(..)` --
  one RPC round trip / streamed collect per suspend. NoCredit
  parks inside the bridge until its deadline; server error
  statuses are data (`RpcReply.status`).
- The typed layer above stays synchronous (section 5): fibers
  call the raw session surface through the bridge, not the
  blocking `StoreClient` loop. Multi-outstanding client work is
  fibers; single-call blocking helpers stay as they are.
