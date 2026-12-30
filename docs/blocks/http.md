# HTTP, TLS, and Off-Lane Runtime (`morze-http`)

`blocks/http` provides HTTP/1.1 parsing and serialization, `rustls` TLS and
mutual TLS (backed by `ring` in both Cargo and Bazel), and a dedicated async
runtime isolated from data-plane `io_uring` reactor lanes.

## Description

`morze-http` separates protocol parsing from socket I/O and execution. The
sans-IO codec parses and serializes HTTP/1.1 heads and streaming bodies without
depending on sockets or `tokio`, allowing direct unit and fuzz testing.
Observability endpoints (`/metrics`, `/readyz`, and `/debug/*`), PEM loading,
and TLS handshakes execute on a dedicated `OffLaneRuntime` thread so that their
CPU and allocation jitter does not run on single-threaded `io_uring` reactor
lanes.

### Sans-IO HTTP/1.1 Codec

`blocks/http/src/lib.rs` builds on `httparse` with incremental scanning
(`parse_request_head_from` and `parse_response_head_from`) to avoid O(n^2)
re-scans on partial reads. It rejects conflicting `Content-Length` headers,
simultaneous `Content-Length` and `Transfer-Encoding` headers, unsupported
transfer encodings, and invalid control bytes with `HttpError`.

Streaming body decoders are provided by `ContentLengthDecoder` and
`ChunkedDecoder`. Utility and serialization helpers include
`ByteRange::resolve(total_len)`, `query_param`, `write_request_head`,
`write_response_head`, `write_response`, `write_206_response`, `write_chunk`,
`write_chunk_end`, and `write_100_continue`.

### TLS and Mutual TLS

`blocks/http/src/tls.rs` exposes `build_server_config_pem`,
`build_server_config_pem_files`, `build_client_config_pem`, and their DER
equivalents. Supplying client CA certificates enables mutual TLS via
`WebPkiClientVerifier`.

### Off-Lane Runtime and Server

`OffLaneRuntime` (`blocks/http/src/runtime.rs`) spawns a background `tokio`
thread (named `morze-offlane-tokio` by default) and exposes `handle()` and
`spawn()` so that daemons can share a single runtime across multiple services.

`HttpServer` (`blocks/http/src/server.rs`) binds a `tokio::net::TcpListener`,
accepts optional `HttpServerConfig::tls_config` (`tokio_rustls::TlsAcceptor`)
and a shared `runtime: Option<Handle>`, bounds concurrency with a semaphore
(`max_conns`), shuts down via a `watch` channel, records
`accept_errors: Arc<AtomicU64>`, and enforces read and write deadlines.

## Examples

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

## Notes

- **Lane isolation:** `OffLaneRuntime::start`, `OffLaneRuntime::shutdown`,
  `HttpServer::start`, `HttpServer::shutdown`, and
  `build_server_config_pem_files` call `reactor::assert_not_in_reactor_lane`.
- **HTTP bounds:** `MAX_HEADER_BYTES = 16 KiB`, `MAX_HEADERS = 64`, and
  `MAX_CHUNK_LINE_BYTES = 128`. `HttpServer` validates `Content-Length` against
  `max_request_bytes` before allocating body buffers or sending `100 Continue`.
- **TLS bounds:** `MAX_PEM_BYTES = 256 KiB` and `MAX_PEM_CERTS = 64`.
- **No-body status codes:** `1xx`, `204`, and `304` responses omit
  `Content-Length` and `Transfer-Encoding` in accordance with RFC 9110.
- **Overload shedding:** When `max_conns` is saturated, a bounded overload
  semaphore returns `503 Service Unavailable` and closes the socket without
  starving active requests.

## See Also

[shared-blocks.md](shared-blocks.md), [auth.md](auth.md),
[logging.md](logging.md)
