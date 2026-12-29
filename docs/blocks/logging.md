# Structured Lane Logger (`morze-logging`)

`blocks/logging` (`blocks/logging/src/lib.rs`) is a shared-nothing,
non-blocking structured logger designed for attached `io_uring` reactor lane
threads.

## 1. When to use

- Emitting structured operational events (`rpc`, `slow_query`, `split`,
  `failover`, `seal`, `compact`, `outbox`, `gc`, `auth`, `lease`, `lifecycle`,
  `system`) from lane reactor threads.
- Serving recent in-memory events via `/debug/logs` and toggling log levels at
  runtime through `LogControl` without restarting the process.

## 2. Why This (and Not X)

- **Lock-free `rtrb` SPSC rings + stack `LogEvent` vs `tracing` / `eprintln!`
  on lane threads:** `eprintln!` takes a global stdout/stderr lock and executes
  blocking `write` syscalls directly on the lane thread; general-purpose
  subscriber stacks commonly allocate and lock per event. Here, a disabled log
  is one relaxed atomic byte load, and an enabled log copies a fixed `#[repr(C)]`
  struct onto a lock-free SPSC ring with zero allocations and zero syscalls.
- **Dedicated writer thread + bounded flight recorder vs synchronous file
  append:** Formatting (`itoa` KV or `serde_json` JSON), escaping, and disk/stderr
  flushes happen exclusively on `morze-log-writer`, and full rings drop with a
  counter instead of stalling storage I/O.

## 3. Core concepts

- **Hot path (`LaneLogger`)**:
  - Owned exclusively by one lane thread.
  - Checks `LogControl::enabled(level)` (a single `Ordering::Relaxed` byte
    load on its own 64-byte cache line).
  - Builds a stack `#[repr(C)]` `LogEvent` with an inline `LOG_MSG_CAP = 96`
    byte buffer via positional methods or the fluent `LogFields<'a>` builder
    (`info_fields`, `warn_fields`, `error_fields`, `debug_fields`,
    `trace_fields`).
  - Pushes non-blockingly into the lane's `rtrb` ring. On overflow, increments
    `dropped_local` without blocking. Call `flush_dropped()` once per round to
    publish drops to the lane's cache-line-aligned slot.
- **Subsystem tags**: `TAG_RPC`, `TAG_SLOW_QUERY`, `TAG_SPLIT`, `TAG_FAILOVER`,
  `TAG_SEAL`, `TAG_COMPACT`, `TAG_OUTBOX`, `TAG_GC`, `TAG_AUTH`, `TAG_LEASE`,
  `TAG_LIFECYCLE`, and `TAG_SYSTEM` (mapped to ASCII labels via `tag_name`).
- **Cold path (`LoggerSystem`, alias `LogWriterHandle`)**:
  - Spawns `morze-log-writer` to drain up to 256 events per lane per pass,
    record them into a bounded `FlightRecorder`, and write single-line ASCII
    `LogFormat::Kv` or `LogFormat::Json` to `LogOutput::{Stderr, File, Custom,
    None}`.
- **Runtime control (`LogControl`)**:
  - `get_level()` / `set_level(LogLevel)` toggle verbosity live across lanes.
  - Exposes `dropped_count()`, `drained_count()`, `written_count()`, and
    `write_error_count()` on cache-line-isolated atomics so writer updates never
    false-share with `LaneLogger::enabled`.

## 4. Minimal Rust example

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

// On lane 0 (zero allocations, zero locks, zero syscalls):
let fields = LogFields::new()
    .req_id(42)
    .shard_id(3)
    .latency_us(120)
    .msg("slow put");
lanes[0].warn_fields(1_000_000, TAG_RPC, fields);
lanes[0].flush_dropped();

// Cold path: toggle level live, inspect flight recorder, and drain on shutdown.
sys.control().set_level(LogLevel::Debug);
sys.shutdown();
let _recent = sys.dump_flight_recorder(16, LogFormat::Json);
# Ok::<(), std::io::Error>(())
```

## 5. Key invariants & limits

- **Lane isolation:** `LoggerSystem::start`, `dump_flight_recorder`, and
  `shutdown` call `reactor::assert_not_in_reactor_lane`.
- **Defaults:** `DEFAULT_RING_CAP_PER_LANE = 4096`,
  `DEFAULT_FLIGHT_RECORDER_CAP = 1024`, `DEFAULT_FLUSH_INTERVAL = 50ms`,
  `LOG_MSG_CAP = 96` bytes (longer messages are truncated silently).
- **Output guarantee:** Every formatted KV or JSON line is single-line printable
  ASCII; non-ASCII and remaining control bytes are replaced with `?`.
- **Graceful shutdown:** `LoggerSystem::shutdown` drains all remaining events
  from every lane ring and flushes output before returning. Calling it more than
  once is safe.
- **No false sharing:** `LogControl::level` (`PaddedAtomicU8`) and each lane's
  drop counter (`PaddedAtomicU64`) sit on separate 64-byte cache lines.
