# shinkansen

The network engine for Morze storage and metadata services. One wire
format runs over UDP (`io_uring`, AF_XDP) and queue-based bearers.

## Read first

- [docs/network/design.md](../docs/network/design.md) -- architecture
  and why the engine is shaped this way (layers, wire format, flows,
  streams, credits, slots, RPC, copy budget, RDMA bearer).
- [docs/network/protocol.md](../docs/network/protocol.md) -- normative
  wire spec (datagrams, frames, request/reply lifecycle, dedup,
  deadlines, failure table).
- [docs/network/config.md](../docs/network/config.md) -- every knob,
  constant, profile, and error code.
- [docs/network/client.md](../docs/network/client.md) -- layered client
  design built on `Session`, `MuxBearer`, and `QueueBearer`.
- [docs/network/sequential-ids.md](../docs/network/sequential-ids.md) --
  sequential request ids and the per-session dedup window.
- [docs/network/simulator.md](../docs/network/simulator.md) --
  deterministic seed-driven network simulator.
- [docs/network/af-xdp.md](../docs/network/af-xdp.md) -- AF_XDP
  zero-copy bearer design and ring sizing.
- [docs/reactor/reactor.md](../docs/reactor/reactor.md) -- the
  thread-per-core reactor runtime (`reactor`).
- [docs/reactor/coroutines.md](../docs/reactor/coroutines.md) --
  two-tier execution: stackless `PollTask` and stackful fibers.

## Implemented modules

| Module | What it provides |
| --- | --- |
| `reactor` | Wires a `Session` into the standalone `reactor` runtime. `SessionTask` provides the stackless Tier 1 driver; `SessionBridge` and `FiberTask` provide the stackful Tier 2 fiber driver. |
| `transport` | Pure state machine: `Flow` (packet credits, byte window, packet threshold 3, PTO resend), `RttEstimator`, ordered `Stream` reassembler, `pool` (fixed-size frame slots with contiguous header+payload layout). |
| `rpc` | 36-byte datagram header (CRC-32C), typed frame codec, 64-byte RPC header, 11-byte reply header (`REPLY_HEADER_LEN = 11`), ops (small, streaming, staged), `rpc_op!` / `streaming_op!` registries, and request/reply dispatch. |
| `bearer` | `io_uring` batch bearer (`iouring_batch`, default) with `OwnedRecv`, lock-free indexed `RecycleQueue`, and multi-iovec GSO `send_gather`/`send_gathers`; AF_XDP bearer (`af_xdp_bearer`); `DualBearer` (separate sockets for latency and bulk classes); single-lane lock-free `MuxBearer`; and sans-IO `QueueBearer`. |
| `client` | Stackless `Session` (client or server mode) owning the bearer, flow, RTT estimator, in-flight table, dedup table, handshake (including optional `auth_token` via `Session::set_auth_token`), recovery, and stats. |
| `config` | `Limits` struct, `Profile` presets, policy constants, and fail-closed `validate()`. |

### Loss recovery and isolation

- Small requests retransmit from the in-flight table at packet
  threshold 3 or PTO expiry, with a fresh packet number and recomputed
  CRC.
- Request and reply streaming loss uses `ASM_REPORT` and `REPORT`
  bitmaps over 16 KiB steps. The client piggybacks bitmaps on `GRANT`
  frames and reports incomplete units using RTT-scaled timers. The
  server re-sends only the missing steps from its pooled frames.
- Packet numbers are 64-bit with serial comparison.
- A server running on `DualBearer` keeps bulk stream messages on a
  separate socket from latency-class RPCs.

### Defenses and limits

Every per-peer resource is bounded so one misbehaving client cannot
exhaust the node.

- The flow window (`Budget`) is bounded in both frames and bytes.
- Per-peer caps (`config::Limits`) cover contested pool share, active
  streams, deferred requests, tracked peers, and dedup retention.
- Refused requests return `OVERLOADED`, `RESOURCE_EXHAUSTED`, or
  `TOO_LARGE`.
- Malformed-datagram spikes blackhole the offending peer at the door.
- The `HELLO` handshake supports an optional `auth_token`
  (`Session::set_auth_token`) bounded by `MAX_HELLO_AUTH_TOKEN_BYTES`.
- The send pump interleaves active streams fairly.

Configuration is documented in full in
[docs/network/config.md](../docs/network/config.md).
`Session::set_limits` calls `validate()` and panics on inconsistent
values so bad configs fail closed at startup. Machine-class presets are
available via `Limits::for_profile` (`Client`, `Edge`, `Storage100G`,
`Storage400G`, `Custom`). The default is `Storage100G`.

## Known gaps

- **Task parking**: the reactor polls tasks rather than parking them on
  events or deadlines.
- **DPDK PMD bearer (future TODO)**: kernel-bypass UDP currently uses
  `AfXdpBearer`; a full L2/L3/L4 multi-queue DPDK PMD bearer is planned
  future work.
- **RDMA bearer**: design-level only; no hardware verbs backend is
  wired yet (see [docs/network/design.md](../docs/network/design.md),
  section N9).
- **Macro coverage**: `rpc_op!` and `streaming_op!` are synchronous.
  Deferred `Pending` replies and incremental server push require
  implementing `RpcHandler` directly.
- **Higher-layer routing**: client modes, maps, manifests, and cluster
  routing sit above `shinkansen` (see
  [docs/network/client.md](../docs/network/client.md)).
- **Exhaustive model checking**: `validate.sh` runs Quint simulation.
  Exhaustive `quint verify` is run manually (see
  [docs/network/models.md](../docs/network/models.md)).

## Build and test

```sh
cargo test
cargo test --test alloc -- --test-threads=1
cargo test --test probes -- --ignored --nocapture
bazel test //shinkansen/...
```

Examples and benchmarks:

```sh
cargo run --example pingpong
cargo run --example serving
cargo run --example bench_rpc
cargo run --example bench_stream
```

## Layout

```
src/
  reactor/    SessionTask (Tier 1), SessionBridge and FiberTask (Tier 2)
  transport/  flow.rs, rtt.rs, stream.rs, pool.rs
  rpc/        header.rs, frame.rs, codec.rs, request.rs, op.rs,
              dispatch.rs, wire.rs
  bearer/     iouring_batch/, af_xdp.rs, af_xdp_bearer.rs, xdp_pkt.rs,
              reuseport_bpf.rs, dual.rs, mux.rs, queue.rs,
              metrics.rs
  client/     session/ (client, server, dispatch, handshake, link,
              recovery, stats, stream_types, tx, wire)
  config.rs   Limits, Profile presets, constants, validation
examples/
  pingpong.rs       two-peer loop over localhost UDP
  serving.rs        serving example (server + client, plain poll loop)
  bench_rpc.rs      RPC round-trip benchmark
  bench_stream.rs   streaming-RPC benchmark (bulk baseline, one thread)
tests/
  docs.rs              documentation citation and encoding gate
  fiber_client.rs      stackful fiber client over SessionBridge
  io_exchange.rs       two-peer loop
  session_exchange.rs  two-peer RPC round trip
  stream_exchange.rs   streaming RPC round trip
  recovery_exchange.rs loss, retransmit, and dedup paths
  loss_recovery.rs     RTT/PTO and ASM_REPORT/REPORT repair tests
  limits.rs            byte window, ceilings, caps, blackhole, peer table
  isolation.rs         latency/bulk classes on two sockets
  sim_net.rs           deterministic seed-driven network simulator
  probes.rs            allocation and copy cost probes (--ignored)
  alloc.rs             allocation harness (run with --test-threads=1)
  support/             shared test support (counting allocator, sim)
```
