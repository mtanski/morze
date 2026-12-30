# Structured Lane Logger (`morze-logging`)

`blocks/logging` (`blocks/logging/src/lib.rs`) is a shared-nothing, nonblocking
structured logger for attached `io_uring` reactor lane threads.

## Description

`morze-logging` emits structured operational events (`rpc`, `slow_query`,
`split`, `failover`, `seal`, `compact`, `outbox`, `gc`, `auth`, `lease`,
`lifecycle`, and `system`) from lane reactor threads, exposes recent in-memory
events through `/debug/logs`, and supports changing the log level at run time
via `LogControl` without restarting the process.

A disabled log check performs one relaxed atomic byte load. An enabled log
copies a fixed `#[repr(C)]` record onto a lock-free SPSC ring without heap
allocations or system calls. Formatting and I/O execute exclusively on the
dedicated `morze-log-writer` thread; when a ring is full, events are dropped
and counted rather than stalling lane I/O.

### Hot Path (`LaneLogger`)

Each `LaneLogger` is owned exclusively by one lane thread. It checks
`LogControl::enabled(level)` (a single `Ordering::Relaxed` byte load placed on
its own 64-byte cache line), constructs a stack-allocated `#[repr(C)]`
`LogEvent` containing an inline `LOG_MSG_CAP = 96` byte buffer via positional
methods or the `LogFields<'a>` builder (`info_fields`, `warn_fields`,
`error_fields`, `debug_fields`, and `trace_fields`), and pushes it onto the
lane's `rtrb` ring without blocking.

On ring overflow, `LaneLogger` increments `dropped_local` without blocking.
Callers invoke `flush_dropped()` once per round to publish accumulated drops to
the lane's cache-line-aligned slot.

### Subsystem Tags

The defined tags are `TAG_RPC`, `TAG_SLOW_QUERY`, `TAG_SPLIT`, `TAG_FAILOVER`,
`TAG_SEAL`, `TAG_COMPACT`, `TAG_OUTBOX`, `TAG_GC`, `TAG_AUTH`, `TAG_LEASE`,
`TAG_LIFECYCLE`, and `TAG_SYSTEM`. `tag_name` maps each tag to its ASCII label.

### Cold Path (`LoggerSystem`)

`LoggerSystem` (also aliased as `LogWriterHandle`) spawns the
`morze-log-writer` thread, which drains up to 256 events per lane per pass,
records them in a bounded `FlightRecorder`, and writes single-line ASCII
`LogFormat::Kv` or `LogFormat::Json` output to `LogOutput::{Stderr, File,
Custom, None}`.

### Run-Time Control (`LogControl`)

`get_level()` and `set_level(LogLevel)` adjust verbosity across all lanes at
run time. `dropped_count()`, `drained_count()`, `written_count()`, and
`write_error_count()` reside on cache-line-isolated atomics so that writer
updates do not cause false sharing with `LaneLogger::enabled`.

## Examples

```rust
use std::time::Duration;
use morze_logging::{
    LogFields, LogFormat, LogLevel, LogOutput, LoggerConfig, LoggerSystem, TAG_RPC,
};

let cfg = LoggerConfig {
    num_lanes: 2,
    level: LogLevel::Info,
    format: LogFormat::Kv,
    output: LogOutput::None, // keep in flight recorder only
    flush_interval: Duration::from_millis(50),
    ..LoggerConfig::default()
};
let (mut sys, mut lanes) = LoggerSystem::start(cfg)?;

// On lane 0 (no allocations, no locks, no system calls):
let fields = LogFields::new()
    .req_id(42)
    .shard_id(3)
    .latency_us(120)
    .msg("slow put");
lanes[0].warn_fields(1_000_000, TAG_RPC, fields);
lanes[0].flush_dropped();

// Cold path: adjust level, inspect flight recorder, and drain on shutdown.
sys.control().set_level(LogLevel::Debug);
sys.shutdown();
let _recent = sys.dump_flight_recorder(16, LogFormat::Json);
# Ok::<(), std::io::Error>(())
```

## Notes

- **Lane isolation:** `LoggerSystem::start`, `dump_flight_recorder`, and
  `shutdown` call `reactor::assert_not_in_reactor_lane`.
- **Defaults:** `DEFAULT_RING_CAP_PER_LANE = 4096`,
  `DEFAULT_FLIGHT_RECORDER_CAP = 1024`, `DEFAULT_FLUSH_INTERVAL = 50ms`, and
  `LOG_MSG_CAP = 96` bytes. Messages longer than `LOG_MSG_CAP` are truncated
  silently.
- **Output format:** Every formatted KV or JSON line consists of single-line
  printable ASCII. Non-ASCII and remaining control bytes are replaced with `?`.
- **Shutdown:** `LoggerSystem::shutdown` drains all remaining events from every
  lane ring and flushes output before returning. Calling it more than once is
  safe.
- **Cache-line isolation:** `LogControl::level` (`PaddedAtomicU8`) and each
  lane's drop counter (`PaddedAtomicU64`) reside on separate 64-byte cache
  lines.

## See Also

[shared-blocks.md](shared-blocks.md), [http.md](http.md)
