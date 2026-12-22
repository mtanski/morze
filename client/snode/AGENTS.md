# client/snode Agent Notes

Pool-aware sync, async, fiber, and Tokio clients for `snode` replicated storage.

## Core Invariants
- **Protection-spec routing:** Route replicated reads, writes, appends, seals, and deletes through `ProtectionSpec::Replicate { n, w }` using `ClusterMap` + HRW placement and `PlacementCacheKey` caching. Unsupported protection specs (`Ec`, `UniformLrc`) return `SnodeClientError::UnsupportedProtection`.
- **Out-of-band version headers:** Versioned PUT (`OP_POOL_PUT_VER = 0x1C`), GET (`OP_POOL_GET_VER = 0x1D`), and GET_RANGE (`OP_POOL_GET_RANGE_VER = 0x1E`) carry the 12-byte `[ver_epoch: u64 LE][ver_seq: u32 LE]` metadata strictly out of band on the RPC wire. User chunk payloads are never prefixed with in-band headers. Replicated range reads complete in a single RTT and pick the maximum version by `(ver_epoch, ver_seq, raw_body.len())`.
- **Session authentication:** Forward `Anchor.auth_token` (or `with_auth_token`) into every `shinkansen::client::Session` via `Session::set_auth_token` across `SnodeClient`, `AsyncSnodeClient`, `SnodeFiberReactor`, and `TokioSnodeClient`.
- **Bounded peer table:** `AsyncSnodeClient::ensure_peer` enforces `MAX_PEERS`; when full with no idle peers to evict, it returns `Err(SnodeClientError::TooManyPeers(MAX_PEERS))`.
- **Clean session reuse:** Before submitting a new request on a reused cached session in sync fan-out, non-blockingly drain pending events and evict the session if an abandoned request timed out or failed handshake. Poll peers encountering `SubmitError::NoCredit` so late replies retire promptly.
- **Fail-closed inventory:** `list_all_pool_chunks` fails closed if peers are unreachable or `Down` so GC/inventory callers never treat partial listings as complete.
- **Monotonic deadlines:** Use `morze_client_core::now_ms()` for RPC deadlines and `Session::poll` timestamps.
- **Scratch reuse:** Reuse internal scratch buffers and prefer `AsyncSnodeClient::poll_into` over `poll`.

## Testing
- Run tests under `scripts/capped.sh`:
  `timeout 240 ./scripts/capped.sh -m 6G -- cargo test -p morze-snode-client --all-features --offline`
