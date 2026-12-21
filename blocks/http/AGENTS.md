# blocks/http Agent Notes

Sans-IO HTTP/1.1 parser/formatter, `rustls` TLS/mTLS adapters, and off-lane `tokio` HTTP/HTTPS server.

## Layout
- `src/lib.rs`: Sans-IO HTTP/1.1 request/response head parsers (`parse_request_head`, `parse_request_head_from`, `parse_response_head`, `parse_response_head_from`), streaming decoders (`ContentLengthDecoder`, `ChunkedDecoder`), `ByteRange`, `query_param`, and response/request writers.
- `src/runtime.rs`: Dedicated off-lane `tokio` runtime thread (`OffLaneRuntime`, `OffLaneRuntimeConfig`) so observability servers and future async background work stay completely off data-plane reactor lanes.
- `src/tls.rs`: `rustls` + `ring` PEM/DER config builders (including bounded off-lane `build_server_config_pem_files`) with mTLS support.
- `src/server.rs`: Async `tokio` + `tokio-rustls` HTTP/1.1 and HTTPS server (`HttpServer`, `HttpServerConfig`, `HttpResponseData`, `HttpHandler`, `format_range_response`) with semaphore-bounded connections, `watch`-channel instant shutdown, shared `accept_errors` counter, and bounded read/write deadlines.

## Core Invariants
- **No `unsafe` in server/runtime:** Built on `tokio`, `tokio-rustls`, and `rustls`.
- **Bounded caps:** Enforce `MAX_HEADER_BYTES` (16 KiB), `MAX_HEADERS` (64), `MAX_CHUNK_LINE_BYTES` (128), `MAX_PEM_BYTES` (256 KiB), `MAX_PEM_CERTS` (64), and bounded request body limits before allocating.
- **Off-lane isolation:** `OffLaneRuntime::start/shutdown`, `HttpServer::start/shutdown`, and `build_server_config_pem_files` call `reactor::assert_not_in_reactor_lane`.
- **Cargo + Bazel parity:** TLS (`rustls`, `rustls-pki-types`, `tokio-rustls`) is enabled unconditionally in both Cargo and Bazel.
