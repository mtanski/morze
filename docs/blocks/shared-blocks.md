# Building Blocks Overview

Morze isolates reusable data-plane, storage, observability, and control-plane
primitives into small crates under `blocks/` and `diskio/`. This page maps each
block to its role and links to its developer guide.

## 1. Block catalog

| Crate | Path | Model | Primary role | Guide |
| --- | --- | --- | --- | --- |
| `morze-auth` | `blocks/auth` | Session handshake + `Copy` bitmask | Tenant-scoped authn/authz with zero per-op crypto | [auth.md](auth.md) |
| `morze-cache` | `blocks/cache` | Zero-`unsafe` slab | Bounded scan-resistant S3-FIFO cache with pinning | [cache.md](cache.md) |
| `diskio` | `diskio` | Per-lane `io_uring` `O_DIRECT` | Direct block device and sharded extent store (`LaneExtentStore`) | [diskio.md](diskio.md) |
| `morze-ec` | `blocks/ec` | Intel ISA-L GF(2^8) | Reed-Solomon, ULRC, Tamo-Barg, `MZEC` framing, re-encoding | [ec.md](ec.md) |
| `morze-http` | `blocks/http` | Sans-IO + off-lane `tokio` | HTTP/1.1 codec, `rustls` TLS/mTLS, `OffLaneRuntime`, async `HttpServer` | [http.md](http.md) |
| `morze-log` | `blocks/log` | Sans-IO + `clients` adapters | Replicated append-only log with quorum seal fencing | [log.md](log.md) |
| `morze-logging` | `blocks/logging` | Lock-free `rtrb` + writer thread | Structured per-lane logger and in-memory flight recorder | [logging.md](logging.md) |
| `morze-lsm` | `blocks/lsm` | Sans-IO (`#![deny(unsafe_code)]`) | LSM engine over immutable SSTable chunks and manifest CAS | [lsm.md](lsm.md) |
| `morze-mdb` | `blocks/mdb` | Sans-IO CoW B+Tree + WAL | Per-shard metadata engine with two-phase durability | [mdb.md](mdb.md) |
| `morze-metrics` | `blocks/metrics` | Plain `u64` + dirty mirror | Per-lane counters/gauges/histograms + scrape/debug server | Below |
| `morze-placement` | `blocks/placement` | Sans-IO HRW | Overlapping multi-domain constraints and 200k-drive `TopologyTree` | [placement.md](placement.md) |
| `morze-rdma` | `blocks/rdma` | Opt-in `libibverbs` / mock | RDMA transport abstraction, wire descriptors, and MR pool | [rdma.md](../network/rdma.md) |

## 2. Why This (and Not X)

- **Off-lane `tokio` + `rustls` vs HTTP/TLS on reactor lanes:** Data-plane lanes
  stay single-threaded on `io_uring` with no async executor or blocking I/O.
  Observability HTTP/HTTPS endpoints share a dedicated `OffLaneRuntime` thread
  (`blocks/http/src/runtime.rs`) with `reactor::assert_not_in_reactor_lane`
  guards, keeping scrape spikes and TLS handshakes off latency-critical lanes.
- **Hand-rolled sans-IO engines vs embedded DBs (`redb`, RocksDB):** `mdb`,
  `lsm`, and `log` return byte-range I/O descriptors instead of calling
  `pread`/`pwrite`/`fsync`, so lanes execute metadata and storage I/O
  asynchronously on their shared `io_uring` ring.
- **Shared-nothing observability vs global locks:** `blocks/logging` uses
  per-lane `rtrb` SPSC rings and `blocks/metrics` uses plain `u64` locals
  flushed via store-only `Ordering::Relaxed` writes to cache-line-aligned
  mirrors. Cold threads pay the formatting and aggregation cost.

## 3. `blocks/metrics` (`morze-metrics`) summary

`blocks/metrics/src/lib.rs` does not have its own guide yet; its key contract:

- **Hot path (`LaneMetricsWriter`)**: plain `u64` `LocalCounter`, `LocalGauge`,
  and 32-bucket log2 microsecond `LocalHistogram` (`HISTOGRAM_BUCKETS = 32`,
  branchless `bucket_for_us`). No locks, allocations, or atomic RMW instructions.
- **Publication**: `flush_to_shared` writes store-only `Ordering::Relaxed`
  values exclusively for dirty slots into `#[repr(align(64))]`
  `PaddedAtomicU64` / `HistogramMirror` slots inside `MetricsRegistry`, so
  lanes never clobber process-level gauges written on cold paths.
- **Schema**: gauges require explicit `GaugeAgg::Sum` or `GaugeAgg::Max`.
  Zero-cost `CounterId` / `GaugeId` / `HistogramId` newtypes guard indexing.
- **Server (`MetricsServer`)**: wraps the off-lane async
  `morze_http::server::HttpServer` (`METRICS_MAX_REQUEST_BYTES = 4096`),
  re-exports `OffLaneRuntime` / `OffLaneRuntimeConfig`, supports optional
  `rustls` TLS/mTLS, and serves:
  - `GET /`, `GET /metrics` (optional `?per_lane=1|true|yes`), `GET /metrics/lanes`
  - `GET /healthz`, `GET /readyz` (`200` or `503`)
  - `GET`/`POST /debug/log-level` (via `LogControl`; `POST off` returns `400`
    unless `allow_debug_log_off` is `true`)
  - `GET /debug/logs` (default `100`, max `1024`) and `GET /debug/trace`
    (default `256`, max `4096`)
- **Debug auth**: when `debug_auth_token` is `Some(token)`, an empty token fails
  closed with `403 Forbidden`, and non-empty tokens require
  `Authorization: Bearer <token>` verified via SHA-256 + `subtle::ConstantTimeEq`.
  When `None`, `/debug/*` is allowed only on loopback binds.

## 4. Shared isolation contract

Every block that spawns threads, acquires mutexes, reads PEM files, or runs
blocking syscalls guards those entry points with
`reactor::assert_not_in_reactor_lane`. Hot-path types never allocate per op,
never hold `Mutex`/`RwLock`, and never call `eprintln!` on lane threads.
