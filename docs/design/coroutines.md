# Coroutines: two tiers, one driver

The reactor has two kinds of concurrent work, and they want opposite
mechanisms. Getting the boundary right is what makes business logic
easy to write without paying for it on the hot path.

## Tier 1: stackless PollTask (sensitive code)

Protocol state machines -- session drivers, future protocol cores --
implement `reactor::PollTask` directly: explicit state, `poll(now)`
in, `TaskStatus` out, zero allocation, no stacks. `SessionTask`
(`shinkansen/src/reactor/session_task.rs`) is the exemplar: it owns
one session, polls it, forwards events, and reports Ready/Quiet by
the lane idle rule. Closures `FnMut(u64) -> TaskStatus` qualify via
the blanket impl, so existing spawn sites are unchanged;
struct-shaped tasks implement the trait natively. This tier is
where correctness-critical, per-datagram code lives: it must stay
allocation-free and deterministic, and it does -- the session FSM
underneath (`Session::poll_into`) is exactly this shape already.

## Tier 2: stackful fibers (business logic)

Logic that reads as straight-line code -- client drivers, op
handlers that call upstream, producers that pace streams -- runs as
fibers (`reactor::fiber`). A fiber body suspends at `FiberApi`
calls and resumes with results:

- `api.call(tag, payload, deadline)` -- one RPC round trip
  (server error statuses are data: `RpcReply.status`).
- `api.call_stream(tag, payload, deadline)` + `api.next_chunk(rid)`
  -- streamed replies, one suspend per unit (or per batch).
- `api.send(..)` / `api.sleep_until(..)` -- raw datagrams and timers
  (the original fiber ops, still the right tool below the session).

Two drivers perform the ops:

- `FiberHost` (reactor crate): Send batching + timers for raw
  fibers. Call-family ops park here untouched -- they belong to
  session-aware drivers.
- `SessionBridge` + `FiberTask` (shinkansen): the executor-native
  composition. The bridge is one task per session (submit-chain
  drain, completion demux into per-fiber result slots, credit
  retry, stream buffers, one batched flush); each fiber is a
  `FiberTask` resumed per round when its slot fills. A fiber
  resume, a callback closure, and a stackless `PollTask` are the
  same executor citizen. Fibers never poll the session themselves;
  every interaction crosses a `FiberOp`.

## The rules

- **Session internals never become coroutines.** One poll state
  machine owns timers, dedup windows, flow and outboxes; per-request
  coroutines inside it would multiply state machines without removing
  any shared state. The seam is `Session::poll_into` events.
- **Fast paths stay synchronous.** A handler that never suspends
  never spawns (`rpc_op!`, `block_op!`); fibers are entered only
  where the logic actually waits (an upstream call, a producer
  window, an external completion). `block_op!` chose Reply-vs-
  Stream by size; a fiber handler chooses by awaiting.
- **Backpressure is suspension, not queues.** A `call` that hits
  NoCredit parks inside the driver (retried per round until its
  deadline); a `next_chunk` parks until a unit lands. Business code
  writes sequential loops; the driver owns pacing.
- **Errors are values first, Rust errors second.** Server statuses
  ride `RpcReply`; only stop/timeout are `Err`. Deferred completion
  and stream-push producers are the next migrations onto this
  surface (fiber bodies replacing manual `complete()` bookkeeping
  and thread+channel producers).
- **Fibers live at the metadata layer (default going forward).**
  A suspend/resume plus routing cycle costs ~5 us measured; it is
  negligible only when the suspend waits on >= ~200 us of real
  work. So fibers are for metadata management and business logic
  above the session bridge -- multi-step ops (allocate, write,
  index, repair, GC orchestration) whose suspends wait on whole
  RPCs and other ops. The device/data path stays stackless:
  device submission is batched rings driven by poll tasks, and
  per-op fibers there would fight the batching for no measurable
  gain (queue depth already amortizes device latency). Session
  and lane internals were already tier 1; this extends the same
  rule down to the device seam.

## Costs, honestly

- A suspend/resume is a stack switch (corosensei): cheap, but not
  free, and each live fiber holds a stack. Bridge slot reuse caps
  concurrency by construction (the inflight bound), so steady-state
  stacks are O(inflight), not O(total).
- Measured put+get cost (4 KiB, in-memory backend, `snode-bench`
  inflight 16): stackless driver 176K ops/s, fiber executor path
  106K ops/s (~40% tax at saturation); at inflight 1 the tax is
  ~20 us per put+get pair (~10% latency). The tax is resume +
  routing + phase rounds, not stack switching alone -- which is
  why the layer rule above matters more than micro-tuning: at
  this op size nearly everything is overhead, so fibers lose on
  principle at the data-plane layer. Cadence fixes behind the
  current numbers: loop-until-quiescent rounds inside one `poll()`,
  spin-then-block wakeup on the bridge ring
  (executor path), slot reuse so poll cost stays O(inflight),
  never O(total spawned), and parked fibers never re-polled into
  op echoes (a parked Call echoes its whole payload per poll --
  measured, avoided by construction).

## Where things live

- `reactor/src/fiber.rs` -- Fiber, FiberApi, FiberOp/FiberResult.
- `reactor/src/executor.rs` -- PollTask trait + executor.
- `reactor/src/runtime.rs` -- FiberHost (Send/Timer driver).
- `shinkansen/src/reactor/session_task.rs` -- SessionTask (tier 1).
- `shinkansen/src/reactor/session_bridge.rs` -- SessionBridge +
  FiberTask (tier 2 as executor tasks).
- `snode/src/bin/snode-bench.rs` -- `--fiber` client (proof +
  overhead measurement).
- `shinkansen/tests/fiber_client.rs` -- deterministic sim test
  (call, stream collect, timeout on one fiber).
