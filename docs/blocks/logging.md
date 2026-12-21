# Structured Lane Logger (`morze-logging`)

`blocks/logging` provides a shared-nothing, non-blocking structured logger for reactor lane threads.

## Architecture

- **Hot path (`LaneLogger`):** Each lane owns an exclusive [`LaneLogger`](../../blocks/logging/src/lib.rs) backed by a lock-free `rtrb` SPSC ring. Logging checks a single relaxed atomic level byte on its own cache line (`LogControl::enabled`), builds a fixed-size `#[repr(C)]` `LogEvent` on the stack with zero heap allocations, and pushes it non-blockingly into the ring. Full rings increment a lane-local counter without blocking or calling `eprintln!`.
- **Cold writer (`LoggerSystem`):** A dedicated background thread (`morze-log-writer`) drains all lane rings, appends events into a bounded in-memory `FlightRecorder` for `/debug/logs` inspection, and writes single-line printable ASCII output in either key-value (`LogFormat::Kv`, using `itoa`) or JSON (`LogFormat::Json`, using `serde_json`).
- **Lane isolation guards:** `LoggerSystem::start`, `LoggerSystem::dump_flight_recorder`, and `LoggerSystem::shutdown` call `reactor::assert_not_in_reactor_lane` so background I/O, mutex locking, and thread joining cannot run on an attached reactor lane thread.
- **Control & observability counters (`LogControl`):** Runtime log level (`LogLevel`) and per-lane dropped event counters live on separate 64-byte cache lines (`PaddedAtomicU8` / `PaddedAtomicU64`) to prevent false sharing. `drained_count`, `written_count`, and `write_error_count` expose background writer health.
