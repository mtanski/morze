# The Reactor: Shared-Nothing Thread per Core

Locks, cross-thread buffer copies, and general-purpose async runtimes
add tail latency and hide `io_uring` control. Inspired by Seastar and
ScyllaDB, Morze runs one pinned thread per core. Each lane owns its own
`laneio::Ring` (`io_uring`), network socket or queue (`shinkansen` UDP
`SO_REUSEPORT` cBPF, `AF_XDP` 1:1 queue, and optional RDMA CQ),
registered buffer pools, and local storage or metadata shards.

The `reactor` crate provides the scheduling primitives and `laneio`
provides the shared per-lane `io_uring` ring, domain accounting, and
wakeup doorbell. Storage (`snode`), filesystem (`lfsnode`), and database
(`dbnode`) daemons fuse their network sessions and shard state directly
onto these per-core lanes.

## Why This (and Not X)

| Choice | Why this | Why not the obvious alternative |
| --- | --- | --- |
| Fused shared-nothing per-core lane | Steering packets directly to the owning shard lane removes cross-thread hops on the common path and lets one `io_uring_enter` drive both network and disk I/O. | Separate transport and application threads (as in Pony Express) force a cross-core queue hop on every RPC even when the packet already belongs to the local shard. |
| `UnsafeCell` + lock-free `rtrb` SPSC mesh | Exclusive lane ownership eliminates hot-path mutexes, `RwLock`s, and cache-line bouncing while preserving deterministic p99 latency under PCIe 5.0 NVMe saturation. | Tokio or mutex-guarded threadpools introduce work-stealing jitter, shared-state contention, and unpredictable tail spikes. |
| Stackful fibers (`corosensei`) for cold paths | Multi-step metadata, WAL rollover, and repair logic stays straight-line while yielding asynchronously on the lane ring. | Blocking the lane stalls every shard on that core; coloring every protocol state machine with `async` adds boilerplate and complexity. |

## R1. The Per-Core Lane Loop

```text
+----------------------------------------------------------------------+
|                One Thread per Core (Single-Lane Loop)                |
|                                                                      |
|  1. Reap CQEs         ->  2. Drain SPSC rings  ->  3. Run ready work |
|     - io_uring CQ            - cross-lane mesh        - state machs  |
|       (NET / DEV /           - bg worker replies      - shard fibers |
|        WakeDoorbell)           (e.g. UnitManager)     - budgets      |
|     - opt. RDMA/AF_XDP                                       |       |
|         ^                                                    v       |
|         |                                                    |       |
|  6. Park on ring      <-  5. Timers & flushes  <-  4. Submit SQEs    |
|     - arm WakeDoorbell       - deadlines/leases       - net + disk   |
|     - io_uring_enter         - dirty metrics/logs       batched on   |
|       (min_complete=1)                                  one Ring     |
+----------------------------------------------------------------------+
```

Every attached lane repeats the same six steps:

1. **Reap completions:** drain the lane's `io_uring` CQ (routed by the
   top 16 bits of `user_data` into `DOMAIN_NETWORK`, `DOMAIN_DEVICE`,
   and `WakeDoorbell`) and poll any attached `AF_XDP` or RDMA CQ.
2. **Drain SPSC rings:** process cross-lane forwarding requests and
   background-worker replies (such as `UnitManager` unit grants) over
   lock-free `rtrb` SPSC rings carrying descriptors or owned messages.
3. **Run ready work:** advance protocol state machines and per-shard
   fibers under foreground and background budgets so maintenance work
   cannot starve foreground I/O.
4. **Submit SQEs:** push batched network and disk submissions into the
   lane's single `laneio::Ring`.
5. **Advance timers and flushes:** fire due deadlines and leases and
   publish dirty-tracked metrics and non-blocking log ring entries.
6. **Park cleanly:** arm `WakeDoorbell` (Dekker `SeqCst` sleeping flag
   plus bufferless `eventfd` poll SQE) and block in
   `io_uring_enter(min_complete=1, timeout)` via `laneio::Ring::wait`
   or `wait_if_idle`. Sibling lanes and background workers wake parked
   lanes immediately without multi-millisecond polling delays.

## Invariants

- **Exclusive lane ownership:** lane-owned state uses `UnsafeCell` +
  `unsafe impl Sync` (one instance per lane thread). Re-entering
  `Ring::with` panics unconditionally in both debug and release builds.
- **No blocking calls on lane threads:** mutexes, `RwLock`, `std::fs`,
  `eprintln!`, and synchronous disk or DB syscalls are forbidden on
  attached lane threads. Lanes register with
  `reactor::enter_reactor_lane()`; blocking entry points call
  `reactor::assert_not_in_reactor_lane(op)`, which panics in both
  debug and release builds. Verified in CI by
  `scripts/check-hotpath-syscalls.sh` and
  `scripts/check-dbnode-syscalls.sh`.
- **Safe SQE lifetime boundary:** buffer-bearing
  `Ring::{push, push_for, push_many}` and `Source::{push_sqe, push_sqes}`
  are `unsafe fn` so callers must uphold kernel-borrow lifetimes.
  Bufferless helpers (`push_nop`, `push_nop_for`,
  `push_async_cancel_ud`, `push_async_cancel_fd_all`, and
  `ArmedDoorbell`) remain safe.
- **Lost-wakeup-free signaling:** lock-free `rtrb` SPSC queues pair
  with `laneio::WakeDoorbell` (Dekker `SeqCst` flag + `eventfd`). The
  protocol is checked in `models/reactor/wakeup_doorbell.qnt`, including
  an unfenced counterexample that proves omitting the fence can lose
  wakeups (see [models/reactor/README.md](../../models/reactor/README.md)).
- **Pinned threads and registered memory:** lanes pin to physical cores
  on their device/NIC NUMA node (`pin_current_thread` and
  `pin_next_thread`). Per-lane `laneio::FixedReadPool` buffers are
  registered once with `io_uring` for `opcode::ReadFixed` to avoid
  per-read page pinning.

## Implementation

### `reactor` (`reactor/src`)

Pure scheduling primitives with no transport or storage logic:

- **`lib.rs`:** thread-local lane guards (`enter_reactor_lane`,
  `in_reactor_lane`, `assert_not_in_reactor_lane`).
- **`runtime.rs`:** `Reactor::run()` adaptive loop (re-polls while any
  task returns `TaskStatus::Ready`, caps sleep at 50 ms so stop flags
  are observed promptly, naps 50 us when idle).
- **`executor.rs`:** `Executor` driving `PollTask` implementations and
  `FnMut(u64) -> TaskStatus` closures.
- **`engine.rs`:** `Engine` single-round caller-driven loop helper.
- **`buf.rs`:** `BufArena` anonymous mmap arena with page-aligned
  prefix for provided-buffer rings and LIFO free-list recycling.
- **`fiber.rs`:** `corosensei` wrapper allowing straight-line logic to
  yield `FiberOp`s back to a host lane while protocol state machines
  stay stackless.
- **`trace.rs`:** `TraceRing` lightweight ring-buffer events (`Ev`,
  `Rec`) for timing and debugging.

### `laneio` (`laneio/src`)

Shared per-lane `io_uring` ring borrowable across multiple I/O domains:

- **`lib.rs`:** `Ring` (`UnsafeCell<IoUring>` + `unsafe impl Sync`),
  `RingSource` fair-share `Source` borrows with `with_cap`, `Demand` /
  `Budget` sizing checks (`Ring::for_budget`), `unsafe` buffer-bearing
  push APIs, and safe bufferless helpers (`push_nop`, `push_nop_for`,
  `push_async_cancel_ud`, `push_async_cancel_fd_all`).
- **`domains.rs`:** top-16-bit `user_data` domain routing
  (`DOMAIN_NETWORK`, `DOMAIN_DEVICE`, `unrouted`).
- **`doorbell.rs`:** `WakeDoorbell` (`OwnedFd` + Dekker `SeqCst` flag)
  and drop-safe `ArmedDoorbell` (bufferless `PollAdd` with
  `AsyncCancel2` and CQE drain).
- **`enters.rs`:** `io_uring_enter` accounting helpers.
- **`fixed_bufs.rs`:** `FixedReadPool` single-class and two-class
  tiered (`4 KiB` + `64 KiB`) registered read buffer pools behind
  `Arc<FixedReadPool>`, declared after `ring: IoUring` so buffers
  unregister before drop; `FixedBufLease` recycles slots via a
  lock-free atomic bitmap.

## Terminology

| Term | Meaning |
| --- | --- |
| Lane reactor | Pinned thread-per-core owner of one `laneio::Ring`, network bearer/sessions, registered buffer pools, and local storage/metadata shards |
| Domain | I/O producer tag carried in the top 16 bits of `user_data` (`DOMAIN_NETWORK`, `DOMAIN_DEVICE`) |
| SPSC mesh | Matrix of lock-free `rtrb` single-producer, single-consumer rings for cross-lane request forwarding and background-worker handoff |
| `WakeDoorbell` | `eventfd` + Dekker `SeqCst` sleeping flag that wakes a parked lane without polling delays |

## References

- **Seastar / ScyllaDB:** shared-nothing thread-per-core reactor,
  per-core SPSC forwarding mesh, and lock-free sharded ownership.
- **Linux `io_uring`:** unified asynchronous submission and completion
  rings, registered fixed buffers (`IORING_OP_READ_FIXED`), and
  single-syscall submit-and-wait.
- **Formal model:** [models/reactor/README.md](../../models/reactor/README.md)
  (`models/reactor/wakeup_doorbell.qnt`).
