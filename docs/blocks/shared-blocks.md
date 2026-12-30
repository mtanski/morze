# Building Blocks Overview

The crates under `blocks/` and `diskio/` provide reusable data-plane, storage,
observability, and control-plane primitives shared across the Morze daemons.
This manual maps each crate to its responsibility and summarizes
`morze-metrics`.

## Description

### Block Catalog

| Crate | Path | Model | Primary role | Manual |
| --- | --- | --- | --- | --- |
| `morze-auth` | `blocks/auth` | Session handshake and `Copy` bitmask | Tenant-scoped authentication and authorization without per-operation cryptography | [auth.md](auth.md) |
| `morze-cache` | `blocks/cache` | Slab-backed queue without `unsafe` code | Bounded scan-resistant S3-FIFO cache with pinning | [cache.md](cache.md) |
| `diskio` | `diskio` | Per-lane `io_uring` `O_DIRECT` | Direct block device and sharded extent store (`LaneExtentStore`) | [diskio.md](diskio.md) |
| `morze-ec` | `blocks/ec` | Intel ISA-L GF(2^8) | Reed-Solomon, ULRC, Tamo-Barg, `MZEC` framing, and re-encoding | [ec.md](ec.md) |
| `morze-http` | `blocks/http` | Sans-IO and off-lane `tokio` | HTTP/1.1 codec, `rustls` TLS/mTLS, `OffLaneRuntime`, and async `HttpServer` | [http.md](http.md) |
| `morze-log` | `blocks/log` | Sans-IO and `clients` adapters | Replicated append-only log with quorum seal fencing | [log.md](log.md) |
| `morze-logging` | `blocks/logging` | Lock-free SPSC ring and writer thread | Structured per-lane logger and in-memory flight recorder | [logging.md](logging.md) |
| `morze-lsm` | `blocks/lsm` | Sans-IO (`#![deny(unsafe_code)]`) | LSM engine over immutable SSTable chunks and manifest CAS | [lsm.md](lsm.md) |
| `morze-mdb` | `blocks/mdb` | Sans-IO CoW B+Tree and WAL | Per-shard metadata engine with two-phase durability | [mdb.md](mdb.md) |
| `morze-metrics` | `blocks/metrics` | Plain `u64` and dirty mirror | Per-lane counters, gauges, histograms, and scrape/debug server | Below |
| `morze-placement` | `blocks/placement` | Sans-IO HRW | Overlapping multi-domain constraints and 200k-drive `TopologyTree` | [placement.md](placement.md) |
| `morze-rdma` | `blocks/rdma` | Opt-in `libibverbs` or mock | RDMA transport abstraction, wire descriptors, and MR pool | [rdma.md](../network/rdma.md) |

The `morze-mdb`, `morze-lsm`, and `morze-log` crates do not issue `pread`,
`pwrite`, or `fsync` directly. Instead, they return byte-range I/O descriptors
so that reactor lanes can drive metadata and storage I/O asynchronously on
their `io_uring` rings. Observability HTTP and HTTPS endpoints execute on a
dedicated `OffLaneRuntime` thread so that scrape traffic and TLS handshakes do
not run on data-plane reactor lanes.

### `morze-metrics` (`blocks/metrics`)

The `blocks/metrics/src/lib.rs` module defines the metrics interface used by
lane threads and cold-path servers.

On the hot path, `LaneMetricsWriter` maintains plain `u64` `LocalCounter` and
`LocalGauge` slots together with a 32-bucket base-2 logarithmic microsecond
`LocalHistogram` (`HISTOGRAM_BUCKETS = 32`, using branchless `bucket_for_us`).
Updates do not acquire locks, allocate heap memory, or execute atomic
read-modify-write instructions.

Calling `flush_to_shared` publishes only dirty slots via store-only
`Ordering::Relaxed` writes into `#[repr(align(64))]` `PaddedAtomicU64` and
`HistogramMirror` slots inside `MetricsRegistry`. Lanes do not overwrite
process-level gauges that are updated on cold paths.

Each gauge requires an explicit aggregation mode (`GaugeAgg::Sum` or
`GaugeAgg::Max`). Distinct `CounterId`, `GaugeId`, and `HistogramId` newtypes
prevent accidental cross-kind indexing at compile time without run-time
overhead.

`MetricsServer` wraps the off-lane async `morze_http::server::HttpServer`
(`METRICS_MAX_REQUEST_BYTES = 4096`), re-exports `OffLaneRuntime` and
`OffLaneRuntimeConfig`, and supports optional `rustls` TLS and mutual TLS. It
serves the following endpoints:

- `GET /` and `GET /metrics` (with optional `?per_lane=1|true|yes`), and
  `GET /metrics/lanes`
- `GET /healthz` and `GET /readyz` (returning HTTP `200` or `503`)
- `GET` and `POST /debug/log-level` (backed by `LogControl`; `POST off` returns
  `400` unless `allow_debug_log_off` is `true`)
- `GET /debug/logs` (default `100`, maximum `1024`) and `GET /debug/trace`
  (default `256`, maximum `4096`)

When `debug_auth_token` is `Some(token)`, an empty token fails closed with
`403 Forbidden`. A nonempty token requires an `Authorization: Bearer <token>`
header, verified using SHA-256 and `subtle::ConstantTimeEq`. When
`debug_auth_token` is `None`, `/debug/*` requests are permitted only on
loopback bind addresses.

## Notes

Every block that spawns threads, acquires mutexes, reads PEM files, or executes
blocking system calls guards those entry points with
`reactor::assert_not_in_reactor_lane`. Hot-path types do not allocate per
operation, hold `Mutex` or `RwLock` guards, or call `eprintln!` on lane
threads.

## See Also

[auth.md](auth.md), [cache.md](cache.md), [diskio.md](diskio.md), [ec.md](ec.md),
[http.md](http.md), [log.md](log.md), [logging.md](logging.md), [lsm.md](lsm.md),
[mdb.md](mdb.md), [placement.md](placement.md), [rdma.md](../network/rdma.md)
