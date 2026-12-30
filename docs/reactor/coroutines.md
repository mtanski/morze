# Coroutines: Two Tiers, One Driver

The reactor executes two tiers of concurrent work under a single driver,
selecting stackless poll tasks for per-datagram hot paths and stackful fibers
for multi-step workflows.

## Description

### Tier 1: Stackless `PollTask` (Hot Path)

Per-datagram protocol code must avoid heap allocation and remain
deterministic. Protocol state machines therefore implement
`reactor::PollTask` directly with explicit state and no call stacks:

- The trait signature accepts `poll(now)` and returns `TaskStatus`.
- Closures implementing `FnMut(u64) -> TaskStatus` qualify through a blanket
  implementation.
- Struct-shaped tasks implement the trait natively.
- `SessionTask` (`shinkansen/src/reactor/session_task.rs`) is the reference
  implementation. It owns one session, polls it, forwards events, and
  reports `Ready` or `Quiet` according to the lane idle rule.

Per-datagram and correctness-critical code remains in Tier 1. The underlying
session state machine (`Session::poll_into`) already uses this poll-driven
shape.

### Tier 2: Stackful Fibers (Business Logic)

Multi-step workflows involving upstream calls and pacing are maintained as
sequential functions using `reactor::fiber`. Suspension handles waiting and
backpressure without hand-rolling explicit state transitions.

A fiber body suspends at `FiberApi` calls and resumes with the result:

| Call | Behavior |
| --- | --- |
| `api.call(tag, payload, deadline)` | One RPC round trip. Server statuses return as data in `RpcReply.status`. |
| `api.call_stream(tag, payload, deadline)` | Starts a streamed reply. |
| `api.next_chunk(rid)` | Suspends until the next stream unit or batch lands. |
| `api.send(..)` / `api.sleep_until(..)` | Raw datagrams and timers below the session layer. |

Two drivers execute fiber operations:

- **`FiberHost`** (`reactor` crate) batches raw sends and drives timers.
  Call-family operations remain parked here untouched because they belong
  to session-aware drivers.
- **`SessionBridge` and `FiberTask`** (`shinkansen` crate) integrate fibers
  into the executor. One `SessionBridge` task owns a session; it drains
  submit chains, demultiplexes completions into per-fiber slots, retries
  credit waits, buffers streams, and flushes one outgoing batch. Each fiber
  runs as a `FiberTask` and resumes when its slot fills. Fibers never poll
  the session directly; every interaction crosses a `FiberOp`.

### Design Rules

- **Keep session internals stackless:** One poll state machine owns timers,
  deduplication windows, flow control, and outboxes through
  `Session::poll_into`.
- **Keep fast paths synchronous:** Handlers that never suspend do not spawn
  fibers (`rpc_op!`, `block_op!`). Code enters a fiber only when it must
  wait on an external event or upstream call.
- **Model backpressure as suspension:** A `call` that encounters `NoCredit`
  parks inside the driver and retries each round until its deadline. A
  `next_chunk` parks until data arrives.
- **Return errors as values:** Server error statuses are carried in
  `RpcReply`. Only stop and timeout conditions return `Err`.
- **Place fibers at the metadata and orchestration layer:** A suspend,
  resume, and routing cycle costs approximately 5 us, which is appropriate
  for work taking roughly 200 us or more (such as multi-step RPCs,
  allocation, repair, and garbage-collection orchestration). Device and
  data-plane paths remain stackless to preserve batching.

### Performance Characteristics

- Each suspend and resume performs a stack switch through `corosensei`.
- Bridge slot reuse caps live fibers at `O(inflight)` rather than
  `O(total)`.
- Steady-state poll cost remains `O(inflight)`.
- Parked fibers are never re-polled in a way that echoes pending `Call`
  payloads.
- Each `poll()` drains ready rounds until quiescent.
- Measured 4 KiB round-trip latency and throughput overhead are dominated by
  resume, routing, and poll rounds rather than stack switching alone, so
  small data-plane operations stay stackless.

### Source Map

| Path | Role |
| --- | --- |
| `reactor/src/fiber.rs` | `Fiber`, `FiberApi`, `FiberOp`, `FiberResult` |
| `reactor/src/executor.rs` | `PollTask` trait and executor |
| `reactor/src/runtime.rs` | `FiberHost` for send and timer ops |
| `shinkansen/src/reactor/session_task.rs` | `SessionTask` (Tier 1) |
| `shinkansen/src/reactor/session_bridge.rs` | `SessionBridge` and `FiberTask` (Tier 2) |
| `shinkansen/tests/fiber_client.rs` | Deterministic sim test for call, stream, and timeout |

## See Also

[reactor.md](reactor.md),
[durable-acks.md](durable-acks.md)
