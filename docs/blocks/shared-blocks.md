# Shared blocks and lane runtime

Shared, low-dependency crates used across Morze daemons (`snode`, `cnode`,
`lfsnode`, `rnode`, and clients). They exist so every daemon reuses the same
shared-nothing hot-path primitives (per-lane `rtrb` rings, store-only metrics
mirrors, sans-IO HTTP parsing, constant-time auth helpers, HLC/lease
coordination, and reusable `io_uring` lane/TCP/fiber building blocks) instead of
duplicating ad-hoc implementations.

## 1. `blocks/http` (`morze-http`)

Sans-IO HTTP/1.x parser and formatter shared by both blocking and per-lane
drivers (`blocks/http/src/`).

- **Limits (`lib.rs`)**: `MAX_HEADER_BYTES = 16 KiB`, `MAX_HEADERS = 64`,
  `MAX_CHUNK_LINE_BYTES = 128`. Rejects conflicting `Content-Length`,
  `Content-Length` + `Transfer-Encoding`, unsupported transfer encodings, and
  invalid control bytes with `HttpError`.
- **Core types (`lib.rs`)**: `HttpRequestHead`, `HttpResponseHead`, `Header`,
  `ByteRange` (with `resolve(total_len)`), `ContentLengthDecoder`,
  `ChunkedDecoder`, `query_param`, and serializers (`write_request_head`,
  `write_response_head`, `write_response`, `write_206_response`, `write_chunk`,
  `write_chunk_end`, `write_100_continue`).
- **Blocking server (`server.rs`)**: `HttpServer` / `HttpServerConfig` with
  `HttpHandler` returning `HttpResponseData`, plus `format_range_response`.
- **Blocking client (`client.rs`)**: `HttpClient` / `HttpClientConfig`
  keep-alive HTTP/1.1 client with connect/read/write timeouts (default 5s),
  `max_response_bytes` (default 16 MiB), and bounded idle pool
  (`max_idle_per_host` default 4, `MAX_IDLE_HOSTS = 64`). Also exposes
  `connect_addrs`.
- **Per-lane fiber server (`fiber_server.rs`)**: `FiberHttpServer` /
  `FiberHttpConfig` (defaults: `max_request_bytes = 4096`, `max_conns = 128`)
  driving one `HttpConnFiber` (`GenericFiber<HttpConnOp, i32, ()>`) per
  connection on a single lane thread over `laneio::tcp::TcpSource`. Yields
  `HttpConnOp::{Recv, Send, Close}` backed by buffers on the suspended fiber
  stack with zero mutexes or cross-thread atomics.

## 2. `blocks/logging` (`morze-logging`)

Shared-nothing, non-blocking structured logger (`blocks/logging/src/lib.rs`).

- **Hot path**: Each lane owns a `LaneLogger` backed by a lock-free `rtrb` SPSC
  ring (`DEFAULT_RING_CAP_PER_LANE = 4096`). Logging checks a relaxed atomic
  level (`LogLevel::{Off, Error, Warn, Info, Debug, Trace}`), builds a
  fixed-size `#[repr(C)]` `LogEvent` on the stack (inline message cap
  `LOG_MSG_CAP = 96` bytes, zero heap allocation), and pushes non-blockingly.
- **Subsystem tags**: `TAG_RPC`, `TAG_SLOW_QUERY`, `TAG_SPLIT`, `TAG_FAILOVER`,
  `TAG_SEAL`, `TAG_COMPACT`, `TAG_OUTBOX`, `TAG_GC`, `TAG_AUTH`, `TAG_LEASE`,
  `TAG_LIFECYCLE`, `TAG_SYSTEM` (mapped via `tag_name`).
- **Background writer & fluent builder**: `LoggerSystem` (alias `LogWriterHandle`) drains all
  lane rings on a background thread (`DEFAULT_FLUSH_INTERVAL = 50ms`), stores
  recent events in a bounded in-memory flight recorder
  (`DEFAULT_FLIGHT_RECORDER_CAP = 1024`), and formats single-line ASCII
  `LogFormat::Kv` or `LogFormat::Json` output. `LogFields<'a>` provides a
  fluent zero-allocation builder (`LogEvent::from_fields`,
  `LaneLogger::*_fields`) alongside the positional APIs.
- **Dynamic control**: `LogControl` allows cold callers (such as
  `MetricsServer`) to read or update the active `LogLevel`.

## 3. `blocks/metrics` (`morze-metrics`)

Shared-nothing per-lane metrics and HTTP scrape/debug server
(`blocks/metrics/src/lib.rs`).

- **Lane-local storage**: Each lane owns a `LaneMetricsWriter` with plain `u64`
  `LocalCounter`, `LocalGauge`, and fixed-bucket log2 microsecond
  `LocalHistogram` (`HISTOGRAM_BUCKETS = 32`, branchless `bucket_for_us`,
  optional sampling via `observe_sampled`). Hot-path updates perform no locks,
  no allocations, and no atomic RMW instructions.
- **Publication**: `LaneMetricsWriter::flush_to_shared` writes store-only
  `Ordering::Relaxed` values into cache-line-aligned (`#[repr(align(64))]`)
  `PaddedAtomicU64` / `HistogramMirror` slots in `MetricsRegistry`. Gauges
  require explicit `GaugeDef::new(name, help, GaugeAgg::Sum | GaugeAgg::Max)`
  (no implicit `Sum` default), and zero-cost `CounterId` / `GaugeId` /
  `HistogramId` newtypes guard slot indexing. `MetricsRegistry::render_prometheus(per_lane)`
  aggregates on the cold scrape path.
- **HTTP server**: `MetricsServer` wraps `morze_http::server::HttpServer`
  (`METRICS_MAX_REQUEST_BYTES = 4096`, optional `tls_cert`/`tls_key` behind
  `--features tls`) and serves:
  - `GET /` (plain-text endpoint index)
  - `GET /metrics` (optional `?per_lane=1|true|yes`) and `GET /metrics/lanes`
  - `GET /healthz` (`200 ok`) and `GET /readyz` (`200 ready` or `503 not ready`)
  - `GET`/`POST /debug/log-level` (uses `LogControl`; `GET ?set=...` returns
    `405`)
  - `GET /debug/logs` (clamped `limit` in `1..=MAX_DEBUG_LOG_LIMIT`, default
    `DEFAULT_DEBUG_LOG_LIMIT = 100`, max `1024`)

## 4. `blocks/auth` (`morze-auth`)

Zero-dependency, lane-safe authentication and authorization primitives
(`blocks/auth/src/lib.rs`).

- **Core traits & types**: `Authenticator`, `Authorizer`, `Principal`
  (`is_expired`, `has_role`), `Resource`, `Action::{Read, Write, Ddl, Admin}`,
  `AuthError`.
- **Constant-time comparison**: `ct_eq(a, b)` accumulates XOR differences over
  `max(a.len(), b.len())` without early exit.
- **Implementations**:
  - `AllowAllAuth`: permissive authenticator/authorizer for dev and benchmarks.
  - `StaticTokenAuth`: fixed-window constant-iteration token check across
    `MAX_STATIC_TOKEN_LEN = 256` bytes with branchless match selection.
  - `PolicyAclAuthorizer` / `AclRule`: ACL-based `Authorizer`.
- **Lane cache**: `LaneAuthCache` caches validated credentials per lane behind
  `Arc` with FIFO eviction, generation tagging (so expiry removals do not evict
  freshly re-inserted entries), TTL expiry, and pre-hash `max_cred_len`
  rejection.

## 5. `blocks/coord` (`morze-coord`)

Pure sans-IO, zero-dependency coordination primitives
(`blocks/coord/src/lib.rs`).

- **`HlcTimestamp`**: 48-bit physical ms (`MAX_PHYSICAL_MS`) + 16-bit logical
  counter packed losslessly into an order-preserving `u64` (`pack_u64` /
  `unpack_u64`). `next(now_ms)` and `observe(remote, now_ms, max_skew_ms)`
  enforce monotonicity, reject excessive skew, and leave state unchanged on
  overflow/error.
- **`EpochIdGen`**: monotonic 64-bit ID generator packing
  `(node_id: 12b, epoch: 20b, seq: 32b)` (`MAX_NODE_ID = 4095`,
  `MAX_EPOCH = 1_048_575`) with explicit overflow and epoch-regression checks.
- **Lease-fenced jobs & platform primitives**: `JobState`, `JobProgress`,
  `JobLeaseStore` trait, `InMemoryJobStore`, and `JobRunner<S: JobLeaseStore>`
  implementing lease-fenced lifecycle transitions and checkpoint-based failover
  resume; `HostLeaseManager` (isolated renewal thread, sticky `lease_lost`
  latch, separate `host_lease_epoch` vs `fencing_epoch`, release on `Drop`);
  `LeaderRootPointer` + `DurableSnapshotProof` (private constructor); and
  `MonotonicEpochAllocator`.
- **Companion helper crates**:
  - `blocks/testkit` (`morze-testkit`): `ImmutableChunkStore`,
    `AppendableLogStore`, `InMemoryCluster`, and deterministic seeded
    `FaultInjectStore`.
  - `client/cli-args` (`morze-cli-args`): dependency-free `CnodeConnectArgs`
    (`--cnode-anchor`, `--cnode-peers`, `MORZE_AUTH_TOKEN`).

## 6. `LaneRuntime`, `laneio::tcp`, and `GenericFiber`

Reusable thread-per-core execution primitives split between `laneio` and
`reactor`:

- **`LaneRuntime` (`laneio/src/runtime.rs`)**: spawns `num_lanes` threads
  (`lane-{id}`), each owning its own `io_uring` `Ring` with optional core
  pinning (`pin_cores`), shared `AtomicBool` shutdown flag (`stop` /
  `shutdown`), and optional `N x N` lock-free `rtrb` SPSC forwarding mesh
  (`CrossLaneMesh` / `LaneMeshHandle`, via `spawn_with_mesh`).
- **`laneio::tcp` (`laneio/src/tcp.rs`)**: `TcpSource` pushes TCP `io_uring`
  SQEs tagged with `DOMAIN_TCP` (`user_data = tag(DOMAIN_TCP) | (token &
  TCP_TOKEN_MASK)`), provides `bind_reuseport` (`SO_REUSEADDR`, `SO_REUSEPORT`,
  `SOCK_NONBLOCK`, `SOCK_CLOEXEC`), and drains `TcpCompletion` values into a
  reusable scratch buffer.
- **`laneio` wakeup & safety primitives**: `DOMAIN_WAKE` + `LaneWaker`
  (`eventfd` + `SeqCst` Dekker barriers; one-shot `PollAdd` must be re-armed
  after each wakeup), `WakingProducer<T>`, `PinnedIoResource<T>` with
  `DrainProof` quarantine-on-drop, `RingToken`/`BearerLease`, and bounded
  `framing.rs`.
- **`reactor::AdaptiveSpinner` & `reactor::LaneCell<T>`**: `AdaptiveSpinner`
  defaults to `idle_poll_time_us = 0` (pure `eventfd` wakeup, 0% idle CPU).
  `LaneCell<T>` tracks active borrows and triggers release-mode `assert!`
  inside `FiberApi::yield_op` / `GenericFiberApi::yield_op` if borrowed across
  a yield.
- **`GenericFiber` (`reactor/src/fiber.rs`)**: parameterized stackful coroutine
  `GenericFiber<Op, Res, R>` using `corosensei` and a thread-local
  `PooledStack` (1 MiB usable stack + guard page, capped at
  `STACK_POOL_MAX = 64` blocks per thread). `!Send` and bound to one lane
  thread; used by `blocks/http::fiber_server::HttpConnFiber` and other custom
  op-yielding drivers via `GenericFiberApi::yield_op` and `GenericFiberStatus`.
