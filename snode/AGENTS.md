# snode Agent Rules

Follow the repo-root [AGENTS.md](../AGENTS.md) rules plus these storage-node standards.

## Architecture & Hot-Path Discipline
- `snode` is standalone: it depends on `diskio`, `laneio`, `reactor`, `shinkansen`,
  `morze-logging`, and `morze-metrics` only (no control-plane or RDMA dependencies).
- Lane threads call `reactor::enter_reactor_lane()` immediately after `attach_lane`
  succeeds. Never perform synchronous disk I/O, `std::fs`, `Mutex`/`RwLock` locking,
  or `eprintln!` on lane threads (`snode/src/lane.rs`, `snode/src/extent_fs.rs`,
  `snode/src/pool_table.rs`).
- `ExtentFs` is purely async on attached lanes: reads use `submit_read_any_in_pool`
  and appends use `submit_create_in_pool` + `submit_append_in_pool` with no
  synchronous fallback.
- Pair reactor parking with `FsBackend::prepare_park()` / `finish_park()` so
  `reactor::WakeDoorbell` wakes a parked lane on `UnitManager` refills.
- Route lane diagnostics through `morze_logging::LaneLogger` and `TraceRing`.
- On a non-`WouldBlock` error from `FsBackend::flush()`, call
  `fail_parked_on_flush_error` and drain completions immediately so parked RPCs fail
  fast instead of hanging.

## Zero-Copy & Storage Safety
- Never flatten multi-segment `PUT`/`APPEND` hot paths unnecessarily: prefer
  `submit_pool_put_segments` / `put_segments` or a reusable lane-local scratch buffer.
- Never touch any raw block device other than `/dev/nvme0n1p4`, and always verify it
  is unmounted and locked via `snode::device_guard` before formatting or writing.
