# HTTP, TLS, and Off-Lane Runtime (`morze-http`)

`blocks/http` provides three building blocks that keep HTTP/1.1 parsing,
`rustls` TLS/mTLS, and background async servers completely isolated from
data-plane `io_uring` reactor lanes.

## 1. When to use

- Parsing or serializing HTTP/1.1 heads and streaming bodies without tying to a
  socket or async runtime (`blocks/http/src/lib.rs`).
- Terminating TLS or mTLS via `rustls` + `ring` inside `HttpServer` or
  `MetricsServer` (`blocks/http/src/tls.rs`).
- Hosting observability endpoints (`/metrics`, `/readyz`, `/debug/*`) or
  future cold-path async tasks on a dedicated `OffLaneRuntime` thread
  (`blocks/http/src/runtime.rs`, `blocks/http/src/server.rs`).

## 2. Why This (and Not X)

- **Off-lane `tokio` + `rustls` vs running HTTP/TLS on reactor lanes:** HTTP
  scrapes, PEM loading, TLS handshakes, and connection spikes have unbounded
  CPU/allocation jitter. Keeping them on a dedicated `OffLaneRuntime` thread
  keeps reactor lanes purely single-threaded and deterministic on `io_uring`.
- **`rustls` + `ring` vs hand-rolling TLS:** Protocol cryptography, record
  framing, and certificate validation are security-critical and already battle
  tested in `rustls`. We use `ring` unconditionally in both Cargo and Bazel.
- **Sans-IO HTTP/TLS codecs vs coupling to a framework:** Separating parsing
  and framing from sockets allows deterministic unit/fuzz testing and reuse
  outside `tokio`.

## 3. Core concepts

- **Sans-IO HTTP/1.1 codec (`blocks/http/src/lib.rs`)**:
  - Built on `httparse` with incremental scanning (`parse_request_head_from`,
    `parse_response_head_from`) to avoid O(n^2) re-scans on partial reads.
  - Rejects conflicting `Content-Length`, `Content-Length` + `Transfer-Encoding`,
    unsupported transfer encodings, and invalid control bytes with `HttpError`.
  - Streaming decoders: `ContentLengthDecoder` and `ChunkedDecoder`.
  - Helpers: `ByteRange::resolve(total_len)`, `query_param`, and validated
    writers (`write_request_head`, `write_response_head`, `write_response`,
    `write_206_response`, `write_chunk`, `write_chunk_end`,
    `write_100_continue`).
- **TLS / mTLS (`blocks/http/src/tls.rs`)**:
  - Config builders: `build_server_config_pem`, `build_server_config_pem_files`,
    `build_client_config_pem`, plus DER equivalents.
  - Passing client CA certs enables mutual TLS (`WebPkiClientVerifier`).
- **Off-lane runtime and server (`runtime.rs`, `server.rs`)**:
  - `OffLaneRuntime` spawns a background `tokio` thread
    (`morze-offlane-tokio` by default) and exposes `handle()` / `spawn()` so
    daemons can share one runtime across multiple services.
  - `HttpServer` binds `tokio::net::TcpListener`, accepts optional
    `HttpServerConfig::tls_config` (`tokio_rustls::TlsAcceptor`) and shared
    `runtime: Option<Handle>`, bounds concurrency with a semaphore (`max_conns`,
    returning `503` on overload), shuts down immediately via a `watch` channel,
    tracks `accept_errors: Arc<AtomicU64>`, and enforces read/write deadlines.

## 4. Minimal Rust example

```rust
use std::net::SocketAddr;
use std::sync::Arc;
use morze_http::server::{HttpResponseData, HttpServer, HttpServerConfig};
use morze_http::OffLaneRuntime;

let mut rt = OffLaneRuntime::start("example-offlane")?;
let cfg = HttpServerConfig {
    bind_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
    runtime: Some(rt.handle().clone()),
    ..HttpServerConfig::default()
};
let mut server = HttpServer::start(
    cfg,
    Arc::new(|head, _body| {
        if head.path == "/healthz" {
            HttpResponseData::text(200, "OK", b"ok\n")
        } else {
            HttpResponseData::empty(404, "Not Found")
        }
    }),
)?;
let _addr = server.local_addr();
server.shutdown();
rt.shutdown();
# Ok::<(), std::io::Error>(())
```

## 5. Key invariants & limits

- **Lane isolation:** `OffLaneRuntime::start`/`shutdown`,
  `HttpServer::start`/`shutdown`, and `build_server_config_pem_files` call
  `reactor::assert_not_in_reactor_lane`.
- **HTTP bounds:** `MAX_HEADER_BYTES = 16 KiB`, `MAX_HEADERS = 64`,
  `MAX_CHUNK_LINE_BYTES = 128`. `HttpServer` validates `Content-Length` against
  `max_request_bytes` before allocating or sending `100 Continue`.
- **TLS bounds:** `MAX_PEM_BYTES = 256 KiB`, `MAX_PEM_CERTS = 64`.
- **No-body status codes:** `1xx`, `204`, and `304` responses omit
  `Content-Length` and `Transfer-Encoding` per RFC 9110.
- **Overload shedding:** when `max_conns` is saturated, a small bounded
  overload semaphore sends `503 Service Unavailable` and closes the socket
  without starving active requests.
