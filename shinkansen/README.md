# shinkansen

The network engine for the node daemon, the S3 front end, and the
NVMe-oF service. One wire format runs over a UDP bearer we own and an
RDMA bearer.

## Read first

- [docs/network/design.md](docs/network/design.md) -- architecture and
  why the engine is shaped this way (layers, wire format, flows,
  streams, credits, slots, RPC, copy budget, RDMA bearer).
- [docs/network/protocol.md](docs/network/protocol.md) -- normative wire
  spec (datagrams, frames, request/reply lifecycle, dedup, deadlines,
  failure table).
- [docs/network/config.md](docs/network/config.md) -- every knob,
  constant, profile, and error code.
- [docs/network/rpc-layer.md](docs/network/rpc-layer.md) -- typed
  authoring layer and fiber drivers above the session.
- [docs/network/client.md](docs/network/client.md) -- the client library
  (`px-client`) built on top of this engine.
- [docs/network/sequential-ids.md](docs/network/sequential-ids.md) --
  sequential request ids and the per-session dedup window.
- [docs/reactor/reactor.md](docs/reactor/reactor.md) -- the
  thread-per-core reactor runtime (`../reactor`).

## Implemented modules

All core pieces are built in their intended shape and covered by unit
and integration tests.

| Module | What it provides |
| --- | --- |
| `reactor` | Wires a `Session` into the standalone `../reactor` runtime. `drive` turns a session into a task; `spawn_lanes` runs one session per thread. |
| `transport` | Pure state machine: flows (packet credits, window, packet threshold 3), ordered streams (no cross-stream head-of-line blocking), slots, losses, and fixed-size frame pools. |
| `rpc` | 36-byte datagram header (CRC-32C), typed frame codec, 64-byte RPC header, 19-byte reply header, ops (small, streaming, staged), dedup table, in-flight table, `rpc_op!` / `streaming_op!` registries, little-endian typed codec (`rpc/typed.rs`), and `service!` authoring layer (`rpc/service.rs`). |
| `bearer` | Working UDP bearer (default), optional `compio` io_uring bearer, optional `dpdk` bearer (behind Cargo features, both off by default), and `DualBearer` (separate sockets for latency and bulk classes). RDMA RC and AF_XDP are stubs. |
| `client` | `Session` (client or server mode) owning the bearer, flow, in-flight table, and dedup table. Supports `submit_small`, `submit_stream`, and `poll`. |
| `config` | `Limits` struct, `Profile` presets, policy constants, and fail-closed `validate()`. |

### Loss recovery and isolation

Why separate latency and bulk recovery: small RPCs need fast tail
recovery without stream state, while 1 MiB streaming units need
targeted fragment repair without re-sending entire units.

- Small requests retransmit from the in-flight table at packet
  threshold 3, with a fresh packet number and recomputed CRC.
- Streaming loss uses `REPORT` bitmaps over 16 KiB steps. The client
  reports incomplete units on a 50 ms timer and piggybacks bitmaps on
  every `GRANT`. The server re-sends only the missing steps from its
  pooled frames.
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
- The send pump interleaves active streams fairly.

Configuration is documented in full in
[docs/network/config.md](docs/network/config.md). `Session::set_limits`
calls `validate()` and panics on inconsistent values so bad configs
fail closed at startup. Machine-class presets are available via
`Limits::for_profile` (`Client`, `Edge`, `Storage100G`, `Storage400G`,
`Custom`). The default is `Storage100G`.

## Known gaps

- **Task parking**: the reactor polls tasks rather than parking them on
  events or deadlines.
- **RTT sampling**: streaming repair uses a fixed 50 ms timer
  (`UNIT_REPAIR_AFTER_MS`). Latency-class recovery uses packet threshold
  3 only, with no time-based loss detection or probing.
- **DPDK multi-process**: single-port echo works; cross-process
  `net_ring` delivery is unreliable in WSL2, so UDP remains the tested
  default.
- **Zero-copy handles**: deferred until pooled-receive transports
  (`io_uring`, DPDK) justify the rework.
- **Macro coverage**: `rpc_op!` and `streaming_op!` are synchronous.
  Deferred `Pending` replies and incremental server push
  (`HandlerOutcome::StreamPush`) require implementing `RpcHandler`
  directly.
- **Higher-layer routing**: client modes 2/3, maps, manifests, and
  routing live in `px-client`, not here.
- **Exhaustive model checking**: `validate.sh` runs Quint simulation.
  Exhaustive `quint verify` is run manually (see
  [docs/network/models.md](docs/network/models.md)).

## Build and test

Run every test, benchmark, and example through `scripts/capped.sh` so
a runaway process cannot exhaust host RAM.

```sh
export CARGO_TARGET_DIR="$PWD/../target"
../scripts/capped.sh -m 4G -- cargo test
../scripts/capped.sh -m 4G -- cargo test --test alloc -- --test-threads=1
../scripts/capped.sh -m 4G -- cargo test --test probes -- --ignored --nocapture
../scripts/capped.sh -m 4G -- cargo test --features compio --test compio_bearer
```

Examples and benchmarks:

```sh
../scripts/capped.sh -m 4G -- cargo run --example pingpong
../scripts/capped.sh -m 4G -- cargo run --example serving
../scripts/capped.sh -m 4G -- cargo run --example bench
../scripts/capped.sh -m 4G -- cargo run --example bench_rpc
../scripts/capped.sh -m 4G -- cargo run --example bench_stream
../scripts/capped.sh -m 4G -- cargo run --features dpdk --example dpdk_pingpong
```

The `dpdk` feature requires `libdpdk` and `libclang` for bindgen.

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
  pingpong.rs      two-peer loop over localhost UDP
  serving.rs       serving example (server + client, plain poll loop)
  bench.rs         ping-pong benchmark
  bench_rpc.rs     RPC round-trip benchmark (full upper-layer path)
  bench_stream.rs  streaming-RPC benchmark (bulk baseline, one thread)
  dpdk_pingpong.rs DPDK single-port echo smoke test
tests/
  udp_exchange.rs      two-peer loop
  session_exchange.rs  two-peer RPC round trip
  regression.rs        one test per regression case
  stream_exchange.rs   streaming RPC round trip
  recovery_exchange.rs loss, retransmit, and dedup paths
  typed_exchange.rs    typed authoring layer end to end
  limits.rs            byte window, ceilings, caps, blackhole, peer table
  isolation.rs         latency/bulk classes on two sockets
  probes.rs            allocation and copy cost probes (--ignored)
  alloc.rs             allocation harness (run with --test-threads=1)
  support/             shared test support (counting allocator)
```
