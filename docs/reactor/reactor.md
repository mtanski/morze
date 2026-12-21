# The reactor: one thread per core

Part of the design docs. Section numbers are global: the map is in
[../README.md](../README.md).

The reactor is the only long-running loop in every process of the
platform. Two roles run it, in the same implementation:

- **Lane reactor**: owns devices and storage work (devices, io_uring,
  checksums, codecs, index, commits, GC, scrub, repair jobs). One thread
  per core; zero or more lanes per reactor ([../design/platform.md](../design/platform.md),
  section 4).
- **Shinkansen engine**: owns sockets, sessions, streams, credits, frame
  pools, RDMA queue pairs and completion queues. One thread per NIC queue
  (or per NUMA node, whichever is smaller). The engine never runs storage
  work and never touches a device.

Both are the same loop, built as the same small runtime: pollers, a timer
wheel, SPSC rings. The rules and the build approach below are the part
of this design that every other document matches.

## R1. The loop, both roles

```
          one thread per core

   poll CQs  ->  drain cross-role queues  ->  run ready tasks
     ^                                          |
     | timer wheel                              v
   reap CQEs  <-  submit io_uring SQEs  <-  schedule ops

   a lane reactor polls io_uring rings and its lane's SPSC rings
   an engine   polls its socket/RDMA completion queues and its lane rings
```

## The loop

The order is fixed and the same in both roles:

1. Poll completion queues: io_uring (`IORING_SETUP_IOPOLL` for NVMe lanes,
   interrupt-driven rings for HDD lanes), `shinkansen::bearer` completion
   queues, or the SPSC rings on the other side of the engine/lane boundary.
2. Drain cross-role queues: commands in from the lane (or the application),
   completions out. Both are single-producer single-consumer rings of
   descriptors, never of buffers; the data is already in registered pools.
3. Run ready tasks: codec and digest work that is due, scheduled under
   token-bucket budgets so it cannot starve foreground work.
4. Submit io_uring SQEs: a lane's own ring; the engine submits batches to
   its sockets; background work uses separate SQE batches with their own
   priorities.
5. Reap CQEs and return credits: buffers are returned to pools, streams
   advance, deadlines are checked.
6. Timers: the wheel moves deadlines and leases; the reactor wakes no
   later than the next timer.

Batching is the point of the loop: at most 16 packets per receive poll
(Pony Express default) and at most a bounded number of SQEs per submit,
so each poll amortizes the cost of a full system call. The timer wheel
coalesces related timers; idle lanes with ring-driven bearers block on
`io_uring_enter(min_complete=1, timeout)` -- the kernel wakes them the
microsecond a completion lands, not at nap granularity (the `Bearer`
seam exposes this as `wait_for_completion`; bearers without an
in-kernel wait fall back to the executor's short nap).

## Invariants

- One reactor owns a lane (devices, io_uring, index) and for the engine,
  a share of sessions. A lane is never touched by two reactors; a session
  never by two engines.
- No lock on the hot path. Cross-thread communication is SPSC rings with
  buffer descriptors; ownership moves with the descriptor; the data never
  moves when a frame is consumed in place.
- One core, one thread, one loop: no general-purpose runtime on either
  role. This is Axis A1: a minimal executor built on `std::task::Wake`
  (a few hundred lines, `Wake` only, no state machine of subsystems).
- Every reactor thread is pinned (engine threads to the NIC's NUMA node;
  lane threads to the device's NUMA node). Start with one engine per
  NIC, then measure; the engine count is a tuning knob, not a new
  design decision.
- Background work (GC, scrub, destage, jobs) never blocks foreground
  I/O: separate SQE batches, token-bucket budgets, separate tokens.
- Codec work (EC, compression, encryption) never runs on the reactor:
  small worker pool fed by the reactors, keeping the latency path clean.
- Memory: per-reactor pools of hugepage-backed (or `MADV_HUGEPAGE`)
  aligned buffers registered once with the NIC; buffers carry a refcount;
  a buffer flows NIC -> checksum -> device write without being copied.

## Compositions

The engine can attach to the reactor three ways ([../network/design.md](../network/design.md)):

- **Embedded** (storage nodes, default): the library starts the engine
  thread next to the lane reactors; the application talks to the engine
  through SPSC rings.
- **Fused**: the host's own reactor drives the engine through
  `poll()` and `submit()`; no thread is started. For hosts that are
  already thread-per-core (small instances).
- **External**: a separate engine process serves several processes over
  shared-memory rings, Snap's shape. For the S3 front end when the
  front end is not a node.

## How we build it

A single dependency-light runtime built on the `io-uring` crate with a
minimal executor. The `reactor` crate is that runtime (`reactor/src`),
and shinkansen uses it as `reactor_core`.

- The loop: `Reactor::run()` (`runtime.rs`) is adaptive, not
  fixed-tick: a task reports `TaskStatus {Done, Ready, Quiet}`, the
  loop re-polls while any task is Ready, sleeps out a due timer to the
  microsecond, and naps 50 us only when everything is idle. No async
  runtime, no Tokio, no `std::task::Wake` machinery.
- Tasks: `FnMut(u64) -> TaskStatus` closures in the `Executor`; the
  session pump is one (`session_task::drive`).
- Buffers: `buf.rs` gives each lane a `BufArena`: one anonymous mmap,
  a page-aligned prefix for an io_uring provided-buffer ring,
  fixed-size buffers behind it. `Buf` is an owned handle; dropping it
  returns the id to a LIFO free list. No `clear()`, no zeroing, no
  per-message allocation; untouched pages fault lazily. The
  `iouring_batch` bearer's multishot receive runs on it.
- Fibers: `fiber.rs` wraps corosensei (the one external runtime piece
  we take): a fiber body reads as straight-line business logic with
  `api.send(peer, data)?` and `api.sleep_until(deadline)?`; the yield
  is a `FiberOp` the lane's `FiberHost` performs and resolves
  (collected sends join the round's outgoing batch). Switch cost is
  ~1 ns; protocol state machines stay stackless closures.
- Batching: receive is batched under the `Bearer` seam (`recvmmsg` in
  the UDP bearer, `RecvMulti` multishot into the provided buffer ring
  in `iouring_batch`); send is batched at the session: every send
  inside a poll round queues into a per-session outbox and leaves as
  ONE `send_batch` (one `sendmmsg`) at the round's end. A send the
  kernel refuses is backpressure; the refused tail requeues (the wire
  contract "sent = handed to the kernel" applies to what the kernel
  accepted).
- One ring per lane and one ring per engine per NIC queue: registered
  buffers, fixed files, `IORING_SETUP_IOPOLL` for NVMe lanes,
  interrupt-driven rings for HDD lanes (epoll on the ring fd so idle
  reactors sleep).
- Hugepage-backed registered pools, one per core, shared by device
  writes and engine frames.
- SPSC rings for cross-role traffic (engine rings to each lane, each
  lane back to the engine), carrying buffer descriptors, not data.
- `Shinkansen` owns the socket/RDMA completion queues; the lane does not.

Exit criteria (0.1): per-tick overhead, wake latency and channel-hop
cost are measured on this machine.

## Terminology

- **lane reactor**: the thread-per-lane owner of devices, io_uring rings,
  index, and commit protocol.
- **Shinkansen engine**: the thread-per-NIC-queue owner of sockets,
  sessions, streams, credits, frame pools, RDMA queue pairs and
  completion queues.
- **SPSC ring**: single-producer single-consumer ring; the only
  cross-thread structure on the hot path.
- **timer wheel**: coarse-grained timer storage; the reactor wakes at most
  once per slot.

## References

- Node engine (devices, on-disk format, the loop around them):
  [../design/platform.md](../design/platform.md), section 4.
- Shinkansen (the protocol the engine serves): [../network/design.md](../network/design.md)
- Pony Express (SOSP 2019) for the split between transport threads and
  application threads.
