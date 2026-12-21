# Coroutines: Two Tiers, One Driver

The reactor runs two kinds of concurrent work. Each tier uses the
mechanism that fits its cost and correctness requirements.

## Tier 1: Stackless PollTask (Hot Path)

Per-datagram protocol code must be allocation-free and deterministic
so packet handling stays fast and predictable. Protocol state machines
therefore implement `reactor::PollTask` directly with explicit state
and no stacks.

- Signature: `poll(now)` in, `TaskStatus` out.
- Closures `FnMut(u64) -> TaskStatus` qualify via a blanket impl.
- Struct-shaped tasks implement the trait natively.
- `SessionTask` (`shinkansen/src/reactor/session_task.rs`) is the
  reference implementation. It owns one session, polls it, forwards
  events, and reports `Ready` or `Quiet` by the lane idle rule.

Per-datagram and correctness-critical code stays in Tier 1.
The session FSM underneath (`Session::poll_into`) already has this
shape.

## Tier 2: Stackful Fibers (Business Logic)

Multi-step workflows with upstream calls and pacing are hard to read
and maintain as hand-rolled state machines. Straight-line code runs as
fibers (`reactor::fiber`) so control flow reads sequentially while
suspension handles waiting and backpressure.

A fiber body suspends at `FiberApi` calls and resumes with results:

| Call | Behavior |
| --- | --- |
| `api.call(tag, payload, deadline)` | One RPC round trip. Server statuses return as data in `RpcReply.status`. |
| `api.call_stream(tag, payload, deadline)` | Starts a streamed reply. |
| `api.next_chunk(rid)` | Suspends until the next stream unit or batch lands. |
| `api.send(..)` / `api.sleep_until(..)` | Raw datagrams and timers below the session layer. |

Two drivers execute fiber operations:

- **`FiberHost`** (`reactor` crate): batches raw sends and drives
  timers. Call-family ops park here untouched because they belong to
  session-aware drivers.
- **`SessionBridge` + `FiberTask`** (`shinkansen` crate): integrates
  fibers into the executor.
  - One `SessionBridge` task owns a session. It drains submit chains,
    demuxes completions into per-fiber slots, retries credit waits,
    buffers streams, and flushes one outgoing batch.
  - Each fiber runs as a `FiberTask`. It resumes when its slot fills.
  - Fibers never poll the session directly. Every interaction crosses
    a `FiberOp`.

## Design Rules

- **Keep session internals stackless.** One poll state machine owns
  timers, dedup windows, flow control, and outboxes. The seam is
  `Session::poll_into`.
- **Keep fast paths synchronous.** Handlers that never suspend do not
  spawn fibers (`rpc_op!`, `block_op!`). Enter a fiber only when logic
  must wait on an external event or upstream call.
- **Model backpressure as suspension.** A `call` that hits `NoCredit`
  parks inside the driver and retries each round until its deadline.
  A `next_chunk` parks until data lands.
- **Return errors as values.** Server error statuses ride `RpcReply`.
  Only stop and timeout return `Err`.
- **Place fibers at the metadata and orchestration layer.** A
  suspend/resume and routing cycle costs about 5 us. It pays off when
  waiting on work that takes roughly 200 us or more (multi-step RPCs,
  allocation, repair, GC orchestration). Keep the device and data path
  stackless so batching stays intact.

## Performance Characteristics

- Each suspend/resume performs a stack switch via `corosensei`.
- Bridge slot reuse caps live fibers at `O(inflight)`, not `O(total)`.
- Steady-state poll cost stays `O(inflight)`.
- Parked fibers are never re-polled into echoing pending `Call`
  payloads.
- Each `poll()` drains ready rounds until quiescent.
- Measured 4 KiB put+get (`snode-bench`, in-memory backend):
  - At inflight 16: 176K ops/s stackless vs 106K ops/s fiber executor.
  - At inflight 1: about 20 us added per put+get pair (~10% latency).

The overhead comes from resume, routing, and poll rounds rather than
stack switching alone. That is why small data-plane ops stay stackless.

## Source Map

| Path | Role |
| --- | --- |
| `reactor/src/fiber.rs` | `Fiber`, `FiberApi`, `FiberOp`, `FiberResult` |
| `reactor/src/executor.rs` | `PollTask` trait and executor |
| `reactor/src/runtime.rs` | `FiberHost` for send and timer ops |
| `shinkansen/src/reactor/session_task.rs` | `SessionTask` (Tier 1) |
| `shinkansen/src/reactor/session_bridge.rs` | `SessionBridge` and `FiberTask` (Tier 2) |
| `snode/src/bin/snode-bench.rs` | `--fiber` client benchmark mode |
| `shinkansen/tests/fiber_client.rs` | Deterministic sim test for call, stream, and timeout |
