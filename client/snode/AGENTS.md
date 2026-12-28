# client/snode Agent Notes

Pool-aware sync, async, fiber, and RDMA clients for `snode`.

## Core Invariants
- **Protection-spec routing:** Route reads, writes, seals, and deletes through `ProtectionSpec` (`Replicate`, `Ec`, `UniformLrc`) using `ClusterMap` + HRW placement and `PlacementCacheKey` caching.
- **RDMA fallback contract:** `client/snode/src/rdma.rs` supports zero-copy RDMA paths with clean fallback to the standard RPC transport when RDMA is unavailable or degraded. Model real hardware quirks in mocks (`0`/undefined `byte_len` on `RDMA_WRITE`, `WrFlushErr`).
- **Two-phase range reads (`RangeFetchPhase`):** In `client/snode/src/async_client.rs`, Phase 1 (`Probing`) records the winning `(epoch, seq)` header slots and passes `winning_slots` directly into Phase 2 (`Fetching`) so stale longer bodies cannot override newer replicas.
- **Fail-closed inventory:** `list_all_pool_chunks` must fail closed if peers are unreachable or `Down` so GC/inventory callers never treat partial listings as complete.
- **Scratch reuse:** Reuse internal scratch buffers (`peer_keys_scratch`, `target_addrs_scratch`, `events_scratch`, `evict_scratch`, `expired_scratch`, `fail_scratch`) and prefer `AsyncSnodeClient::poll_into` over `poll`.

## Testing
- Run tests under `scripts/capped.sh`:
  `timeout 180 ./scripts/capped.sh -m 4G -- cargo test -p morze-snode-client --offline`
