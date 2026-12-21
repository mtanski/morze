# Shared blocks

Low-dependency observability and HTTP crates shared across Morze services.
Each crate isolates cold-path control and scrape plumbing from per-lane hot
paths using lock-free `rtrb` SPSC rings, store-only metrics mirrors, and
sans-IO HTTP/1.x parsing.

## 1. `blocks/http` (`morze-http`)

Sans-IO HTTP/1.x parser, serializers, and blocking HTTP/1.1 server
(`blocks/http/src/`).

- **Limits (`lib.rs`)**: `MAX_HEADER_BYTES = 16 KiB`, `MAX_HEADERS = 64`,
  `MAX_CHUNK_LINE_BYTES = 128`. Rejects conflicting `Content-Length`,
  `Content-Length` combined with `Transfer-Encoding`, unsupported transfer
  encodings, and invalid control bytes with `HttpError`.
- **Core types (`lib.rs`)**: `HttpRequestHead`, `HttpResponseHead`, `Header`,
  `ByteRange` (with `resolve(total_len)`), `ContentLengthDecoder`,
  `ChunkedDecoder`, `query_param`, and serializers (`write_request_head`,
  `write_response_head`, `write_response`, `write_206_response`, `write_chunk`,
  `write_chunk_end`, `write_100_continue`).
- **Off-lane async server (`runtime.rs`, `server.rs`, `tls.rs`)**:
  `OffLaneRuntime` owns a dedicated background `tokio` runtime thread
  (`morze-offlane-tokio`) and exposes `handle()` / `spawn()` so daemons can
  share it across observability servers and future async tasks. `HttpServer`
  runs on `tokio::net::TcpListener` with optional `rustls` HTTPS/mTLS
  (`HttpServerConfig::tls_config`), semaphore-bounded concurrency,
  `watch`-channel instant shutdown, shared `accept_errors: Arc<AtomicU64>`,
  and total read/write deadlines. All start, shutdown, and PEM file loading
  entry points guard against running on a reactor lane via
  `reactor::assert_not_in_reactor_lane`.

## 2. `blocks/logging` (`morze-logging`)

Shared-nothing, non-blocking structured logger (`blocks/logging/src/lib.rs`).

- **Hot path**: Each lane owns a `LaneLogger` backed by a lock-free `rtrb` SPSC
  ring (`DEFAULT_RING_CAP_PER_LANE = 4096`). Logging checks a relaxed atomic
  level (`LogLevel::{Off, Error, Warn, Info, Debug, Trace}`), builds a
  fixed-size `#[repr(C)]` `LogEvent` on the stack with an inline message buffer
  (`LOG_MSG_CAP = 96` bytes, zero heap allocation), and pushes non-blockingly.
- **Subsystem tags**: `TAG_RPC`, `TAG_SLOW_QUERY`, `TAG_SPLIT`, `TAG_FAILOVER`,
  `TAG_SEAL`, `TAG_COMPACT`, `TAG_OUTBOX`, `TAG_GC`, `TAG_AUTH`, `TAG_LEASE`,
  `TAG_LIFECYCLE`, and `TAG_SYSTEM` (mapped to ASCII names by `tag_name`).
- **Background writer and builder**: `LoggerSystem` (alias `LogWriterHandle`)
  drains lane rings on a background thread (`DEFAULT_FLUSH_INTERVAL = 50ms`),
  stores recent events in a bounded in-memory flight recorder
  (`DEFAULT_FLIGHT_RECORDER_CAP = 1024`), and formats single-line ASCII
  `LogFormat::Kv` or `LogFormat::Json` output. `LogFields<'a>` provides a
  zero-allocation builder (`LogEvent::from_fields`, `LaneLogger::*_fields`)
  alongside the positional APIs.
- **Dynamic control and counters**: `LogControl` allows cold callers (such as
  `MetricsServer`) to read or update the active `LogLevel` and inspect
  `dropped_count()`, `drained_count()`, `written_count()`, and
  `write_error_count()`.

## 3. `blocks/metrics` (`morze-metrics`)

Shared-nothing per-lane metrics registry and HTTP scrape/debug server
(`blocks/metrics/src/lib.rs`).

- **Lane-local storage**: Each lane owns a `LaneMetricsWriter` with plain `u64`
  `LocalCounter`, `LocalGauge`, and fixed-bucket log2 microsecond
  `LocalHistogram` (`HISTOGRAM_BUCKETS = 32`, branchless `bucket_for_us`,
  optional sampling via `observe_sampled`). Hot-path updates perform no locks,
  no allocations, and no atomic read-modify-write instructions.
- **Dirty-tracked publication**: `LaneMetricsWriter` tracks per-slot dirty
  flags for counters, gauges, and histograms (for `observe_histogram_sampled`,
  only when a sample is recorded). `LaneMetricsWriter::flush_to_shared` writes
  store-only `Ordering::Relaxed` values exclusively for dirty slots into
  cache-line-aligned (`#[repr(align(64))]`) `PaddedAtomicU64` and
  `HistogramMirror` slots in `MetricsRegistry`, then clears those flags. This
  prevents lanes from clobbering untouched slots such as process-level gauges
  or cold-path counters written directly via `store_gauge_id` /
  `store_counter_id`.
- **Schema and aggregation**: Gauges require explicit
  `GaugeDef::new(name, help, GaugeAgg::Sum | GaugeAgg::Max)` (no default
  aggregation), and zero-cost `CounterId` / `GaugeId` / `HistogramId` newtypes
  guard slot indexing. `MetricsRegistry::render_prometheus(per_lane)`
  aggregates on the cold scrape path.
- **HTTP/HTTPS server**: `MetricsServer` wraps the off-lane async
  `morze_http::server::HttpServer` (`METRICS_MAX_REQUEST_BYTES = 4096`),
  re-exports `OffLaneRuntime` / `OffLaneRuntimeConfig`, supports optional
  `tls_config` / `set_tls_pem_files` and shared `runtime` handles, exposes
  `accept_errors()`, and serves:
  - `GET /` (plain-text endpoint index)
  - `GET /metrics` (optional `?per_lane=1|true|yes`) and `GET /metrics/lanes`,
    appending `<prefix>http_accept_errors_total` and (when `log_control` is
    configured) `<prefix>log_dropped_events_total`,
    `<prefix>log_write_errors_total`, and `<prefix>log_written_events_total`
  - `GET /healthz` (`200 ok`) and `GET /readyz` (`200 ready` or
    `503 not ready`)
  - `GET`/`POST /debug/log-level` (uses `LogControl`; `GET ?set=...` returns
    `405`, and `POST off` returns `400` unless `allow_debug_log_off` is `true`)
  - `GET /debug/logs` (clamped `limit` in `1..=MAX_DEBUG_LOG_LIMIT`, default
    `DEFAULT_DEBUG_LOG_LIMIT = 100`, max `1024`)
  - `GET /debug/trace` (clamped `limit` in `1..=MAX_DEBUG_TRACE_LIMIT`,
    default `DEFAULT_DEBUG_TRACE_LIMIT = 256`, max `4096`)
- **Debug endpoint auth**: When `debug_auth_token` is `Some(token)`, an empty
  token fails closed with `403 Forbidden`; otherwise requests to `/debug/*` must
  supply `Authorization: Bearer <token>` matched via SHA-256 digest and
  `subtle::ConstantTimeEq` (`401 Unauthorized` on missing or mismatched tokens).
  When `debug_auth_token` is `None`, `/debug/*` is allowed only on loopback
  binds and returns `403 Forbidden` on non-loopback binds.
