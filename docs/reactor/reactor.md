# The Reactor: Shared-Nothing Thread per Core

Morze runs one pinned thread per CPU core. Each lane owns a `laneio`
`io_uring` ring, a network socket or queue (`shinkansen` UDP `SO_REUSEPORT`
cBPF, `AF_XDP` 1:1 queue, or optional RDMA CQ), registered buffer pools, and
local storage or metadata shards.

The `reactor` crate provides scheduling, doorbell, channel, mesh, and fiber
primitives. The `laneio` crate provides the shared per-lane `io_uring` ring,
domain accounting, and registered read buffers. `snode`, `lfsnode`, and
`dbnode` execute their network sessions and shard state directly on these
lanes.

Running network and storage operations on the same lane avoids cross-thread
hops on the common path and submits both through a single `io_uring_enter`
call. Exclusive lane ownership avoids hot-path mutexes and cross-core
cache-line contention. Stackful fibers allow cold multi-step workflows to
yield on the lane ring without stalling sibling shards or converting every
protocol state machine to `async`.

## R1. The Per-Core Lane Loop

```text
+----------------------------------------------------------------------+
|                One Thread per Core (Single-Lane Loop)                |
|                                                                      |
|  1. Reap CQEs         ->  2. Drain queues       ->  3. Run ready work|
|     - io_uring CQ            - reactor::LaneMesh      - state machs  |
|       (NET / DEV /           - reactor::WakeChannel   - shard fibers |
|        WakeDoorbell)           replies                - budgets      |
|     - opt. RDMA/AF_XDP                                       |       |
|         ^                                                    v       |
|         |                                                    |       |
|  6. Park on ring      <-  5. Timers & flushes  <-  4. Submit SQEs    |
|     - arm WakeDoorbell       - deadlines/leases       - net + disk   |
|     - io_uring_enter         - dirty metrics/logs       batched on   |
|       (min_complete=1)                                  one ring     |
+----------------------------------------------------------------------+
```

Every attached lane repeats six steps:

1. Reap completions: drain the lane `io_uring` CQ (routed by the top 16 bits
   of `user_data` into network, device, and doorbell domains) and poll any
   attached `AF_XDP` or RDMA CQ.
2. Drain lock-free queues: process cross-lane forwards (`reactor::LaneMesh`)
   and background-worker replies (`reactor::WakeChannel`).
3. Run ready work: advance protocol state machines and per-shard fibers under
   foreground and background budgets so that maintenance cannot starve
   foreground I/O.
4. Submit SQEs: push batched network and disk submissions into the single
   `io_uring` ring of the lane.
5. Advance timers and flushes: fire due deadlines and leases and publish
   dirty-tracked metrics and nonblocking log entries.
6. Park on the ring: arm `reactor::WakeDoorbell` (Dekker `SeqCst` sleeping
   flag paired with a bufferless `eventfd` poll SQE) and block in
   `io_uring_enter(min_complete=1, timeout)`. Sibling lanes and background
   workers wake parked lanes through the doorbell without relying on
   multi-millisecond poll timeouts.

## Invariants

- **Exclusive lane ownership:** Lane-owned state is owned by a single thread.
  Re-entering the lane ring panics unconditionally in both debug and release
  builds.
- **No blocking calls on lane threads:** Mutexes, `RwLock`, `std::fs`,
  `eprintln!`, and synchronous disk or database syscalls are forbidden on
  attached lane threads. Blocking entry points assert that they are not
  running on a reactor lane and panic in both debug and release builds. CI
  enforces this rule with `scripts/check-hotpath-syscalls.sh` and
  `scripts/check-dbnode-syscalls.sh`.
- **Safe SQE lifetime boundary:** Buffer-bearing submissions are `unsafe` so
  that callers uphold kernel-borrow lifetimes. Bufferless helpers (NOP, async
  cancel, and doorbell poll or cancel) remain safe.
- **Lost-wakeup-free signaling:** `reactor::WakeChannel` and
  `reactor::LaneMesh` pair with `reactor::WakeDoorbell` (Dekker `SeqCst`
  flag and `eventfd`). The protocol is checked in
  `models/reactor/wakeup_doorbell.qnt`, including an unfenced counterexample
  showing that omitting the fence can lose wakeups.
- **Pinned threads and registered memory:** Lanes pin to physical cores on
  their device or NIC NUMA node. Per-lane registered read buffers
  (`IORING_OP_READ_FIXED`) avoid per-read page pinning and unregister before
  the ring is dropped.

## Terminology

| Term | Meaning |
| --- | --- |
| Lane reactor | Pinned thread-per-core owner of one `laneio` ring, network bearer/sessions, registered buffer pools, and local shards |
| Domain | I/O producer tag carried in the top 16 bits of `user_data` (network, device, or unrouted) |
| `reactor::LaneMesh` | Matrix of lock-free SPSC queues for cross-lane request forwarding |
| `reactor::WakeChannel` | Lock-free SPSC channel paired with `reactor::WakeDoorbell` for background-worker handoff |
| `reactor::WakeDoorbell` | `eventfd` and Dekker `SeqCst` sleeping flag that wakes a parked lane without polling delays |

## See Also

- Seastar and ScyllaDB: shared-nothing thread-per-core reactor, per-core
  SPSC forwarding mesh, and lock-free sharded ownership.
- Linux `io_uring`: unified asynchronous submission and completion rings,
  registered fixed buffers (`IORING_OP_READ_FIXED`), and single-syscall
  submit-and-wait.
- Formal model: [models/reactor/README.md](../../models/reactor/README.md)
  (`models/reactor/wakeup_doorbell.qnt`).
