# laneio Agent Notes

Low-level shared-nothing `io_uring` ownership and wakeup layer.

## Core Invariants
- **Single-thread ring ownership:** Each lane owns its `Ring` (`laneio/src/lib.rs`). Completions are partitioned by `user_data` domain tags (`DOMAIN_NETWORK`, `DOMAIN_DEVICE`, `DOMAIN_TCP`, `DOMAIN_WAKE`).
- **Wakeup doorbell (`DOMAIN_WAKE`):** Pair lock-free `rtrb` SPSC queues with `LaneWaker` / `WakingProducer` (`laneio/src/wake.rs`). `LaneWaker` uses a Dekker `sleeping` flag + `eventfd` doorbell so cross-thread pushes never wait on multi-millisecond `io_uring_enter` timeouts.
- **DMA safety (`PinnedIoResource`):** Wrap DMA-reachable resources in `PinnedIoResource<T>` (`laneio/src/resources.rs`). Release requires a `DrainProof` confirming the kernel has completed/cancelled and reaped the op; otherwise quarantine via `quarantined_resource_count()`.
- **Hot-path discipline:** Do NOT add `Mutex`, `RwLock`, `std::fs`, or `eprintln!` in `laneio/src/`. Reuse caller-provided completion buffers (`*_into`).

## Testing
- Run unit tests under `scripts/capped.sh`:
  `timeout 180 ./scripts/capped.sh -m 4G -- cargo test -p laneio --offline`
- Also verify `scripts/check-hygiene.sh` stays clean for `laneio/src/`.
