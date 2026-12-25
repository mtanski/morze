# snode Agent Rules

Follow the repo-root [AGENTS.md](../AGENTS.md) rules plus these storage-node standards.

## Hot-Path & Storage Rules
- Never call `flatten_segments` on multi-segment `PUT`/`APPEND` hot paths: use
  zero-copy `submit_pool_put_segments` / `put_segments` or a reusable lane-local
  `scratch` buffer.
- Treat `Mdb::prepare_cow_flush()` `WouldBlock` (inflight WAL) as a benign skip
  (`Ok(false)`), and trigger `maybe_start_cow_flush` from `on_wal_batch_drained`
  so `FlushPolicy::None`/`Delayed` never starve CoW checkpoints.
- When recycling a freed slot in a CLOCK cache, advance the CLOCK hand past the
  refilled slot so freshly inserted entries are never the immediate eviction
  victim.
- Publish per-pool `pg_count` unconditionally on boot and retry loudly on
  `get_map` failure.
