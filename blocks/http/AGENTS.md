# blocks/http Agent Notes

Lightweight HTTP/1.1 parser, client, server, and fiber server.

## Core Invariants
- **Sans-IO parsing:** Keep HTTP request/response framing built on `httparse` with explicit bounds.
- **Bounded caps:** Enforce `MAX_HEADER_BYTES` (16 KiB) and bounded body limits before allocating request/response buffers.
- **Optional `tls` feature:** `tls.rs` (backed by `rustls` + `rustls-pki-types`) is gated behind `#[cfg(feature = "tls")]` in `Cargo.toml` and `src/lib.rs`.
- **Bazel `@crates` offline note:** `blocks/http/BUILD.bazel` currently depends only on `//laneio`, `//reactor`, and `@crates//:httparse` (no `rustls` in Bazel `@crates`), so `tls` tests are Cargo-only (`cargo test -p morze-http --features tls --offline`).

## Testing
- Run tests under `scripts/capped.sh`:
  `timeout 180 ./scripts/capped.sh -m 4G -- cargo test -p morze-http --offline`
