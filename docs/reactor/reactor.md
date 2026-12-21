# The Reactor: One Thread per Core

Locks, cross-thread buffer copies, and general-purpose async runtimes
add tail latency and hide `io_uring` control. The reactor gives each
core one thread, one loop, and exclusive ownership of its resources.

Part of the design docs. See [../README.md](../README.md) for the
section map.

The reactor is the only long-running event loop in the platform.
Two roles share the same implementation:

- **Lane reactor**: owns devices, io_uring rings, checksums, codecs,
  indexes, commits, GC, scrub, and repair jobs. One thread per core,
  with zero or more lanes per reactor
  ([../design/platform.md](../design/platform.md), section 4).
- **Shinkansen engine**: owns sockets, sessions, streams, credits,
  frame pools, and RDMA queue pairs and completion queues. One thread
  per NIC queue (or per NUMA node, whichever is smaller). The engine
  never touches storage devices.

Both roles use the same runtime primitives: pollers, a timer wheel,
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

  lane reactor: polls io_uring rings (NVMe/diskio) and lane SPSC rings
  engine:       polls bearer CQs (UDP/AF_XDP/RDMA) and lane SPSC rings
```

Both roles execute the same six steps in order:

1. **Poll completion queues**: io_uring rings (`IORING_SETUP_IOPOLL`
   for NVMe, interrupt-driven for HDD), `shinkansen::bearer` CQs, and
   cross-role SPSC rings.
2. **Drain cross-role queues**: commands in and completions out.
   SPSC rings carry buffer descriptors, never data copies.
3. **Run ready tasks**: execute due tasks under token-bucket budgets
   so background work cannot starve foreground I/O.
4. **Submit io_uring SQEs**: foreground and background work use
   separate SQE batches and priorities.
5. **Reap CQEs and return credits**: return buffers to pools, advance
   streams, and check deadlines.
6. **Advance timers**: fire due deadlines and leases. Wake no later
   than the next timer.

Batching amortizes syscall cost. Each receive poll takes at most 16
packets by default, and each submit caps SQEs per call. Idle lanes
with ring-driven bearers block in `io_uring_enter(min_complete=1,
timeout)` through `Bearer::wait_for_completion`. Bearers without an
in-kernel wait fall back to the executor's short nap.

## Invariants

- **Exclusive ownership**: one reactor owns each lane; one engine owns
  each session.
- **Lock-free hot path**: cross-thread traffic uses SPSC rings of
  buffer descriptors. Ownership moves with the descriptor; data stays
  in place.
- **One core, one thread, one loop**: no general-purpose async runtime
  is used on either role.
- **Pinned threads**: engine threads pin to the NIC's NUMA node; lane
  threads pin to the device's NUMA node.
- **Isolated background work**: GC, scrub, destage, and jobs use
  separate SQE batches and token-bucket budgets.
- **Off-loop codecs**: EC math, compression, and encryption run on a
  small worker pool fed by reactors.
- **Registered memory**: per-reactor pools of aligned, hugepage-backed
  (or `MADV_HUGEPAGE`) buffers are registered once with the NIC and
  refcounted across NIC -> checksum -> device write.

## Compositions

The engine attaches to the host reactor in three ways
([../network/design.md](../network/design.md)):

- **Embedded** (default for storage nodes): the library spawns the
  engine thread beside lane reactors and communicates over SPSC rings.
- **Fused**: the host reactor drives the engine directly through
  `poll()` and `submit()` with no extra thread.
- **External**: a separate engine process serves multiple client
  processes over shared-memory rings.

## Implementation

The `reactor` crate (`reactor/src`) implements the runtime.
`shinkansen` uses it as `reactor_core`.

- **Adaptive loop (`runtime.rs`)**: `Reactor::run()` runs while any
  task reports `TaskStatus::Ready`, sleeps until the next due timer,
  and naps 50 us only when completely idle.
- **Tasks (`executor.rs`)**: `PollTask` implementations and
  `FnMut(u64) -> TaskStatus` closures run inside `Executor`.
- **Buffers (`buf.rs`)**: `BufArena` allocates one anonymous mmap with
  a page-aligned prefix for an io_uring provided-buffer ring and
  fixed-size buffers behind it. Dropping a `Buf` returns its ID to a
  LIFO free list with no zeroing or per-message allocation.
- **Fibers (`fiber.rs`)**: wraps `corosensei` so straight-line
  business logic can yield `FiberOp`s to `FiberHost`. Protocol state
  machines stay stackless.
- **Batching**: receive uses `recvmmsg` (UDP bearer) or `RecvMulti`
  into the provided-buffer ring (`iouring_batch`). Sends queue into a
  per-session outbox and leave as one `send_batch` (`sendmmsg`) per
  round. Any refused tail is requeued.
- **Rings**: one io_uring instance per lane and one per engine per NIC
  queue, with registered buffers and fixed files.
- **Cross-role rings**: SPSC rings carry descriptors between the engine
  and each lane.

## Terminology

| Term | Meaning |
| --- | --- |
| Lane reactor | Thread-per-lane owner of devices, io_uring rings, index, and commit protocol |
| Shinkansen engine | Thread-per-NIC-queue owner of sockets, sessions, streams, credits, frame pools, and RDMA queues |
| SPSC ring | Single-producer, single-consumer ring used for lock-free cross-thread handoff |
| Timer wheel | Coarse timer structure that wakes the reactor at most once per slot |

## References

- Node engine: [../design/platform.md](../design/platform.md), section 4
- Shinkansen protocol: [../network/design.md](../network/design.md)
- Pony Express (SOSP 2019): transport/application thread split
