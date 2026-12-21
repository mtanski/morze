# The Reactor: One Thread per Core

Locks, cross-thread buffer copies, and general-purpose async runtimes
add tail latency and hide `io_uring` control. The reactor gives each
core one thread, one loop, and exclusive ownership of its resources.

The `reactor` crate provides the scheduling primitives and `laneio`
provides the shared per-lane `io_uring` ring. Higher layers -- the
storage lane engine and the network transport engine -- are not part of
this base layer and build on top of these two crates.

Two roles share the same reactor loop model:

- **Lane reactor**: owns storage devices, `io_uring` rings, checksums,
  codecs, indexes, commits, GC, scrub, and repair jobs. One thread per
  core, with zero or more lanes per reactor.
- **Transport engine**: owns sockets, sessions, streams, credits, frame
  pools, and RDMA queue pairs and completion queues. One thread per NIC
  queue (or per NUMA node, whichever is smaller). The engine never
  touches storage devices.

Both roles use the same runtime primitives: pollers, wake deadlines,
and SPSC rings.

## R1. The loop, both roles

```text
+--------------------------------------------------------------------+
|                One Thread per Core (Single-Lane Loop)              |
|                                                                    |
|  1. Poll CQs          ->  2. Drain SPSC queues ->  3. Run tasks    |
|     - io_uring CQ            - cmd in (descs)         - token      |
|     - bearer CQ              - cpl out (descs)          bucket     |
|     - cross-role SPSC                                   budgets    |
|         ^                                                  |       |
|         |                                                  v       |
|  6. Advance timers    <-  5. Reap CQEs         <-  4. Submit SQEs  |
|     - deadlines/leases       - return buffers         - fg batch   |
|     - idle wake via          - advance streams        - bg batch   |
|       io_uring_enter         - check deadlines        (isolated)   |
+--------------------------------------------------------------------+

  lane reactor: polls io_uring rings and lane SPSC rings
  engine:       polls bearer CQs and lane SPSC rings
```

Both roles execute the same six steps in order:

1. **Poll completion queues**: `io_uring` rings, transport bearer CQs,
   and cross-role SPSC rings.
2. **Drain cross-role queues**: commands in and completions out. SPSC
   rings carry buffer descriptors, never data copies.
3. **Run ready tasks**: execute due tasks under budgets so background
   work cannot starve foreground I/O.
4. **Submit `io_uring` SQEs**: foreground and background work use
   separate SQE batches and priorities.
5. **Reap CQEs and return credits**: return buffers to pools, advance
   streams, and check deadlines.
6. **Advance timers**: fire due deadlines and leases. Wake no later
   than the next timer.

Batching amortizes syscall cost. Idle lanes sharing an `io_uring` ring
block in `io_uring_enter(min_complete=1, timeout)` through
`laneio::Ring::wait` or `laneio::Ring::wait_if_idle`. Bearers without
an in-kernel wait fall back to the executor's short nap.

## Invariants

- **Exclusive ownership**: one reactor owns each lane; one engine owns
  each session.
- **Lock-free hot path**: cross-thread traffic uses SPSC rings of
  buffer descriptors. Ownership moves with the descriptor; data stays
  in place.
- **One core, one thread, one loop**: no general-purpose async runtime
  is used on either role.
- **No blocking calls on lane threads**: threads running a reactor lane
  mark themselves with `reactor::enter_reactor_lane()`. Blocking paths
  guard entry with `reactor::assert_not_in_reactor_lane(op)`, which
  panics in both debug and release builds.
- **Pinned threads**: engine threads pin to the NIC's NUMA node; lane
  threads pin to the device's NUMA node (`pin_current_thread` and
  `pin_next_thread`).
- **Isolated background work**: GC, scrub, destage, and jobs use
  separate SQE batches and token-bucket budgets.
- **Off-loop codecs**: EC math, compression, and encryption run on a
  small worker pool fed by reactors.
- **Registered memory**: per-lane pools of aligned buffers are
  registered once with `io_uring` via `laneio::FixedReadPool` to avoid
  pinning and unpinning DMA pages on every `O_DIRECT` read.

## Compositions

An upper-layer transport engine can attach to the host reactor in three
ways:

- **Embedded**: spawn the engine thread beside lane reactors and
  communicate over SPSC rings.
- **Fused**: drive the engine directly from the host reactor loop with
  no extra thread.
- **External**: run a separate engine process serving multiple client
  processes over shared-memory rings.

## Implementation

### `reactor` (`reactor/src`)

The `reactor` crate implements pure scheduling -- no transport and no
protocol:

- **Adaptive loop (`runtime.rs`)**: `Reactor::run()` re-polls
  immediately while any task reports `TaskStatus::Ready`, sleeps to the
  next due wake deadline (capped at 50 ms so `stop` is observed
  promptly), and naps 50 us when idle. `AdaptiveSpinner` provides an
  optional busy-poll window before parking (defaults to `0` us).
- **Lane guard (`lib.rs`)**: a thread-local flag tracks whether the
  current thread is a reactor lane:
  - `reactor::enter_reactor_lane()` marks the current thread as a
    reactor lane thread.
  - `reactor::in_reactor_lane()` reports whether the current thread is
    marked.
  - `reactor::assert_not_in_reactor_lane(op: &'static str)` panics via
    `assert!` (active in both debug and release builds) if a blocking
    operation is invoked on a lane thread.
- **Tasks (`executor.rs`)**: `PollTask` implementations and
  `FnMut(u64) -> TaskStatus` closures run inside `Executor`.
- **Single-round driver (`engine.rs`)**: `Engine` exposes a
  caller-driven iteration of the loop.
- **Buffers (`buf.rs`)**: `BufArena` allocates one anonymous mmap with
  a page-aligned prefix for an `io_uring` provided-buffer ring and
  fixed-size buffers behind it. Dropping a `Buf` returns its ID to a
  LIFO free list with no zeroing or per-message allocation.
- **Fibers (`fiber.rs`)**: wraps `corosensei` so straight-line logic
  can yield `FiberOp`s to a host. Protocol state machines stay
  stackless.
- **Tracing (`trace.rs`)**: `TraceRing` records lightweight ring-buffer
  events (`Ev`, `Rec`) for debugging and timing analysis.

### `laneio` (`laneio/src`)

The `laneio` crate provides one shared `io_uring` ring per lane,
borrowable by multiple I/O domains:

- **`laneio::Ring`**: owns one `io_uring::IoUring` inside `UnsafeCell`
  with `unsafe impl Sync` (one-writer discipline: no mutex on the lane
  hot path, and re-entry during `Ring::with` panics unconditionally).
  Built with `setup_coop_taskrun`, `setup_taskrun_flag`, and
  `setup_cqsize`, with fallbacks for older kernels. Each CQE is routed
  into a per-domain inbox (`DOMAIN_NETWORK`, `DOMAIN_DEVICE`) or an
  `unrouted` catch-all using the top 16 bits of `user_data`
  (`domains::domain_of`). Key loop methods are `submit`,
  `reap_and_park`, `take` / `take_with_flags`, `wait`, and
  `wait_if_idle`.
- **`laneio::RingSource`**: one domain's `Source` borrow of an
  `Arc<Ring>`. Pushes are tag-tracked per domain (`Ring::queued_of`),
  and `RingSource::with_cap` enforces a fair-share cap on unsent SQEs
  so one domain cannot crowd out another.
- **`laneio::Demand` and `laneio::Budget`**: each domain declares a
  `Demand { sq, cq }` covering its maximum unsent SQEs and outstanding
  undispatched completions. `Budget` sums both domains' demands plus
  margins; `Budget::check` enforces that SQ and CQ sizes cover the
  summed demands, and `Ring::for_budget` refuses to build an undersized
  ring.
- **`laneio::FixedReadPool`**: a pool of 4 KiB-aligned buffers
  registered once with the ring for `opcode::ReadFixed`. Supports
  single-class pools (`register`) and two-class tiered `4 KiB` +
  `64 KiB` pools (`register_tiered`). Stored behind
  `Arc<FixedReadPool>` and declared after `ring: IoUring` so the kernel
  unregisters the buffers before the allocation drops; each
  `FixedBufLease` returns its slot to a lock-free atomic bitmap on
  drop. `Ring::ensure_read_buf_pool` and
  `Ring::ensure_tiered_read_buf_pool` step down pool sizes on
  registration failure (such as `ENOMEM` under a tight
  `RLIMIT_MEMLOCK`).

## Terminology

| Term | Meaning |
| --- | --- |
| Lane reactor | Thread-per-core owner of storage devices, `io_uring` rings, index, and commit protocol |
| Transport engine | Thread-per-NIC-queue owner of sockets, sessions, streams, credits, frame pools, and RDMA queues |
| Domain | I/O producer tag carried in the top 16 bits of `user_data` (`DOMAIN_NETWORK`, `DOMAIN_DEVICE`) |
| SPSC ring | Single-producer, single-consumer ring used for lock-free cross-thread handoff |

## References

- Pony Express (SOSP 2019): transport/application thread split
