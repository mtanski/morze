# shinkansen

The network engine: one wire format over a UDP bearer we own and an
RDMA bearer. This repository is the crate that serves the node daemon,
the S3 front end and the NVMe-oF service.

Design documents (read first):

- [docs/network/design.md](docs/network/design.md): the network engine: the service and why it is shaped this way (layers, wire format, flows, streams, credits, slots, RPC, copy budget, RDMA bearer, reuse, open questions; the design tables and references at the bottom).
- [docs/network/protocol.md](docs/network/protocol.md): the normative wire spec: the datagram and frames, the request/reply lifecycle, dedup, deadlines, and the failure table.
- [docs/reactor/reactor.md](docs/reactor/reactor.md): the reactor, one
  thread per core, the loop, the invariants and the build approach.
- [docs/network/client.md](docs/network/client.md): the client library
  the engine serves.

## Status

v0: the pieces in the docs are implemented in the correct shape, with
the obvious gaps marked. This is the foundation.

Implemented and tested:

- `reactor`: the thread-per-core task runtime (engine, executor, timer
  wheel, SPSC ring, the self-owned `Reactor::run()` loop) is its own
  crate at the project root (`../reactor`), with unit tests;
  shinkansen wires it to the session: `drive` turns a `Session` into a
  task, `spawn_lanes` runs one session per thread (tests:
  reactor_session, reactor_threads).
- `transport`: the pure state machine: flows (packet credits, window,
  packet threshold 3), streams (ordered, no cross-stream HOL), slots
  (the slot rule), losses (thresholds): unit-tested.
- `rpc`: 36-byte header (CRC-32C), typed frames, the frame codec
  (DATA/ACK/GRANT/CREDIT/PING/PONG encode/decode), the 64-byte RPC
  header, the 19-byte reply header (status, code, request id), the ops
  (small / streaming / staged), the dedup table (whole replies for
  small RPCs, no payload for streaming RPCs (REVIEW.md R5); a
  replay resumes an in-progress stream, a finished one is refused), the
  in-flight table (deadlines),
  the handler registries (`rpc_op!` for small, `streaming_op!` for
  streaming) for adding new ops, the typed codec traits
  (`rpc/typed.rs`: little-endian, declaration-order, total decodes)
  and the authoring layer (`rpc/service.rs`: TypedHandler /
  TypedStreamHandler for typed server hooks, ServiceClient for the
  blocking typed client loop, the `service!` macro for a declared
  service: named RPCs with tags and request/reply/error types baked
  in, compile-time duplicate-tag check, per-service `ServiceError`
  codes, streaming with both a buffered and an incremental
  per-message client method), per docs/network/rpc-layer.md.
- `bearer`: the UDP bearer (non-blocking socket, verified default),
  the DPDK bearer (dpdk-stdlib 0.3.2 with real bindings): send/poll_recv
  per port, and the compio-driver bearer (compio's maintained io_uring
  layer): completion-based receives with native source addresses, one
  SQE in flight with the receive buffer recycled across completions,
  plain `send_to` for sends. The RDMA RC bearer and AF_XDP are stubs.
  DPDK note: net_ring two-process exchange is not supported on this box
  (single-port echo verified: see examples/dpdk_pingpong.rs;
  two-process attach does not deliver packets in this WSL2 environment).
  The UDP bearer is the working default. Behind the `dpdk` and `compio`
  cargo features (both off by default).
- `client`: the surface: `Session` (client or server mode), which owns
  the bearer, the flow, the in-flight table and the dedup table. A
  session is driven by calling `poll` (the reactor will drive it once
  wired); `submit_small` submits a small RPC, `submit_stream` submits
  a streaming RPC, `poll` returns completions, per-message stream
  chunks and timed-out requests. Loss recovery: lost small requests
   are retransmitted from the in-flight table at packet threshold 3
   (fresh packet number, re-stamped header with a fresh CRC);
   streaming loss is repaired by REPORT bitmaps -- the client reports
   an incomplete unit's fragment bitmap on a 50 ms timer, piggybacked
   on every GRANT, and the server re-sends exactly the clear-bit
   fragments from its pooled frames. The packet-number wrap is closed
   (64-bit numbers with serial comparison); 64-bit numbers ride on the
   v2 wire. The latency class keeps packet threshold 3 only (no
   time-based timer yet). Defenses (docs/network/config.md): the flow
   window is bounded in bytes as well
   as frames; every per-peer limit is a knob (`config::Limits`: a
   contested ceiling in bytes on the shared window, caps on streams
   and deferred requests, a new-RPC token bucket, a malformed-datagram
   blackhole, a bounded peer table); a refused request gets
   `OVERLOADED`, `RESOURCE_EXHAUSTED` or `TOO_LARGE` and is never
   recorded; the pump interleaves streams fairly; an outbox's idle
   clock runs from its last send or retransmit. A server over a
   `bearer::DualBearer` keeps bulk stream messages on their own
   socket. The modes and the routing above this live in px-client.
 - Integration test: the two-peer client/server exchange over localhost
   UDP passes (tests/session_exchange.rs), one regression test per
   regression test (tests/regression.rs), the streaming RPC
   round trip (tests/stream_exchange.rs), the loss/recovery paths
   (tests/recovery_exchange.rs), the limits and defenses
   (tests/limits.rs, tests/isolation.rs) and the typed authoring layer
   (tests/typed_exchange.rs: round trip, handler errors with per-service
   codes, malformed payload refusal, unknown op, wrong-direction
   rejection, buffered streaming, incremental streaming with early
   stop, deadline). Loss/allocation probes:
   tests/probes.rs (ignored by default; run with --ignored --nocapture).
    The allocation harness tests/alloc.rs must run with
    `-- --test-threads=1` (its counter is per process).
    The compio-driver bearer: tests/compio_bearer.rs (loopback with the
    native source address, burst draining, non-blocking idle polling,
    reactor round trip, concurrent substreams; needs `--features
    compio`).
- CLI demo: `examples/pingpong.rs` (two-peer), `examples/serving.rs`
  (the echo example: server + client, both polled from a plain loop),
  `examples/dpdk_pingpong.rs` (single-port DPDK echo).
- Benchmarks: `examples/bench.rs` (UDP round-trip), `examples/bench_rpc.rs`
  (full RPC round-trip through the session: header, frame, dispatch,
  reply). Numbers depend on the box; run it yourself rather than
  trusting a quoted result here.

Known gaps:

- Task scheduling is still executor-polling: the io_uring-based
  bearers drive the receive path (one ring per lane), but tasks cannot
  park on an event or a deadline yet; the coroutine/park layer is the
  next step.
- DPDK multi-process (server, shinkansen -> shinkansen, client) is not
  yet verified: net_ring does not deliver cross-process packets reliably
  on this box. The UDP bearer remains the tested default.
- No RTT sampling: the loss timer is a fixed 50 ms (`UNIT_REPAIR_AFTER_MS`)
  for streaming, and the latency class still recovers by packet
  threshold only -- no time-based loss detection and probing
  (docs/network/design.md, N23: the deferred work).
- The zero-copy handles rework is deferred: step 2 pays only on a
  pooled-receive transport (io_uring, DPDK), while a 4-message stream
  is 68 allocations; a single-fragment unit is already one copy on the
  receive path, so the rework is premature.
- `validate.sh` does not run the exhaustive Quint check (the three
  specs are verified by hand; `shinkansen.qnt` 74 s, `blk.qnt` 342 s,
  `peer.qnt` about 3 h 40 min).
- The allocation harness (tests/alloc.rs) must run with
  `-- --test-threads=1`: its counter is per process.
- Deferred (Pending) completion requires implementing `RpcHandler`
  directly; the `rpc_op!` macro only supports synchronous handlers.
  The same holds for streaming (`streaming_op!` handlers produce all
  messages at once; incremental server push exists --
  `HandlerOutcome::StreamPush`, a bounded channel, the session holds
  the newest batch back, draining stops at 64 unsent pieces -- and
  is available to a handler that returns it directly).
- No client modes 2/3, no map, no manifests, no routing: those are px-client.
- The QUIC loss-detection is deliberately not inherited as the whole
  design; see docs/network/design.md, "Is QUIC's loss detection good".

## Configuration

Session limits (per-peer caps, the RPC token bucket, the bounded peer
table, dedup bounds) live in one struct, `shinkansen::config::Limits`,
applied with `Session::set_limits`; defaults apply otherwise. Numbers
that are not knobs -- the garbage blackhole thresholds and the dedup
and outbox expiry times -- are named constants in
`shinkansen::config` (they are policy, not hardware-shaped). The flow
window is the `Budget` passed at construction: frames, frame size,
and bytes (`with_max_bytes`; the default is frames x frame size). The
reference -- every field and every constant with unit, default, range
and what it protects, plus the error codes a client can see -- is
docs/network/config.md, and a test fails when a name is missing from
it, so the reference cannot drift from the code. A configuration
`validate()` refuses is never run: `set_limits` panics on an
inconsistent value (fail closed at startup). Machine-class profiles
(Client, Edge, Storage100G, Storage400G, Custom; `Limits::for_profile`)
set only the knobs that differ between machine classes; the defaults
are the storage-100g profile.

## Build

```sh
export CARGO_TARGET_DIR="$PWD/../target"   # the shared target dir (the justfile default: <repo>/target, on disk)
../scripts/capped.sh -m 4G -- cargo test     # the suite under a memory cap (its own cgroup; 352 + snode)
cargo run --example pingpong
cargo run --example serving                      # the echo example (plain loop, not the reactor)
cargo run --example bench
cargo run --example bench_rpc                    # RPC round-trip benchmark
cargo run --example dpdk_pingpong                # DPDK echo smoke test (needs --features dpdk)
```

Requirements for the DPDK path: DPDK installed with the ethdev PMD
(`libdpdk`), `libclang` for bindgen, then enable bindgen on `dpdk-stdlib-sys`
(already enabled in Cargo.toml; the feature pulls in real DPDK bindings).

## Layout

```
src/
  reactor/    session as reactor task, thread-per-core lanes; the
              runtime itself is the separate `reactor` crate
  transport/  flows, streams, credits, slots, losses (pure state machine),
              pool (fixed-size frame slots: headers stamped in front of
              the payload in one contiguous buffer)
  rpc/        header, frames, codec, request/reply lifecycle, dedup,
              dispatch (rpc_op!/streaming_op!), typed codec traits,
              the authoring layer (TypedHandler/ServiceClient/service!)

  bearer/     UDP transport, DPDK transport (RDMA stubs tracked in N9),
              and DualBearer (latency/bulk classes on two sockets)
  client/     the session: polled client/server over real sockets
  config.rs   Limits: the per-peer limits and their validation
examples/
  pingpong.rs  the two-peer loop over localhost UDP
  serving.rs   the serving example (server + client, plain poll loop)
  bench.rs     the ping-pong benchmark
  bench_rpc.rs the RPC round-trip benchmark (full upper-layer path)
  bench_stream.rs  the streaming-RPC benchmark (bulk baseline, one thread)
  dpdk_pingpong.rs  the DPDK single-port echo smoke test
tests/
  udp_exchange.rs    the two-peer loop
  session_exchange.rs  the two-peer RPC round trip
  regression.rs      one test per regression case
  stream_exchange.rs the streaming RPC round trip
  recovery_exchange.rs loss, retransmit and dedup paths
  typed_exchange.rs  the typed authoring layer end to end
  limits.rs          every limit: byte window, ceilings, caps, bucket,
                     blackhole, peer table, idle clock, pump order
   isolation.rs       latency/bulk classes on two sockets
   probes.rs          allocation and copy cost measurement probes (ignored; --ignored)
   alloc.rs           the allocation harness (run with -- --test-threads=1)
   support/           shared test support: the counting allocator
```
