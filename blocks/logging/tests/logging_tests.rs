use std::fs;
use std::io::{self, Write};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use morze_logging::{
    LogEvent, LogFormat, LogLevel, LogOutput, LoggerConfig, LoggerSystem, LOG_MSG_CAP, TAG_AUTH,
    TAG_GC, TAG_RPC, TAG_SLOW_QUERY, TAG_SPLIT,
};

#[derive(Clone, Default)]
struct SharedBuffer(Arc<Mutex<Vec<u8>>>);

impl SharedBuffer {
    fn contents(&self) -> String {
        let guard = self.0.lock().unwrap();
        String::from_utf8(guard.clone()).expect("log output must be valid ASCII")
    }
}

impl Write for SharedBuffer {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn parse_level_and_as_str_roundtrip() {
    assert_eq!(LogLevel::parse_level("off"), Some(LogLevel::Off));
    assert_eq!(LogLevel::parse_level("ERROR"), Some(LogLevel::Error));
    assert_eq!(LogLevel::parse_level(" warn "), Some(LogLevel::Warn));
    assert_eq!(LogLevel::parse_level("Warning"), Some(LogLevel::Warn));
    assert_eq!(LogLevel::parse_level("Info"), Some(LogLevel::Info));
    assert_eq!(LogLevel::parse_level("debug"), Some(LogLevel::Debug));
    assert_eq!(LogLevel::parse_level("TRACE"), Some(LogLevel::Trace));
    assert_eq!(LogLevel::parse_level("verbose"), None);

    for lvl in [
        LogLevel::Off,
        LogLevel::Error,
        LogLevel::Warn,
        LogLevel::Info,
        LogLevel::Debug,
        LogLevel::Trace,
    ] {
        assert_eq!(LogLevel::parse_level(lvl.as_str()), Some(lvl));
        assert_eq!(LogLevel::from_u8(lvl as u8), lvl);
    }
    assert_eq!(LogLevel::from_u8(255), LogLevel::Off);
}

#[test]
fn kv_and_json_formatting_and_escaping() {
    let ev = LogEvent::new(
        1_234_567,
        LogLevel::Warn,
        3,
        TAG_SLOW_QUERY,
        99,
        42,
        -17,
        850,
        "a\"b\\c\nd\re\tf\x00g\x7fh",
    );

    let mut kv = Vec::new();
    ev.format_kv_into(&mut kv);
    assert_eq!(
        std::str::from_utf8(&kv).unwrap(),
        "ts_us=1234567 level=warn lane=3 tag=slow_query req_id=99 shard_id=42 code=-17 latency_us=850 msg=\"a\\\"b\\\\c\\nd\\re\\tf?g?h\"\n"
    );

    let mut json = Vec::new();
    ev.format_json_into(&mut json);
    assert_eq!(
        std::str::from_utf8(&json).unwrap(),
        "{\"ts_us\":1234567,\"level\":\"warn\",\"lane\":3,\"tag\":\"slow_query\",\"req_id\":99,\"shard_id\":42,\"code\":-17,\"latency_us\":850,\"msg\":\"a\\\"b\\\\c\\nd\\re\\tf?g?h\"}\n"
    );

    // Non-ASCII bytes are replaced so output stays valid single-line ASCII.
    let utf8_ev = LogEvent::new(1, LogLevel::Info, 0, TAG_RPC, 1, 2, 0, 10, b"hi-\xC3\xA9-\xFF");
    let mut out = Vec::new();
    utf8_ev.format_json_into(&mut out);
    assert!(out.iter().all(|&b| b == b'\n' || (0x20..=0x7e).contains(&b)));
    assert_eq!(out.iter().filter(|&&b| b == b'\n').count(), 1);
    assert!(std::str::from_utf8(&out).unwrap().contains("\"msg\":\"hi-??-?\""));

    // Oversized messages are truncated cleanly to LOG_MSG_CAP.
    let long_msg = "x".repeat(LOG_MSG_CAP + 40);
    let trunc = LogEvent::new(1, LogLevel::Info, 0, TAG_RPC, 0, 0, 0, 0, &long_msg);
    assert_eq!(trunc.msg_bytes().len(), LOG_MSG_CAP);
    assert!(trunc.msg_bytes().iter().all(|&b| b == b'x'));
}

#[test]
fn runtime_level_gating() {
    let buf = SharedBuffer::default();
    let cfg = LoggerConfig {
        num_lanes: 1,
        ring_cap_per_lane: 64,
        level: LogLevel::Info,
        format: LogFormat::Kv,
        output: LogOutput::Custom(Box::new(buf.clone())),
        flush_interval: Duration::from_millis(5),
        flight_recorder_cap: 64,
    };
    let (mut sys, mut lanes) = LoggerSystem::start(cfg).unwrap();
    let ctrl = sys.control();
    let lane = &mut lanes[0];

    assert!(lane.enabled(LogLevel::Error));
    assert!(lane.enabled(LogLevel::Info));
    assert!(!lane.enabled(LogLevel::Debug));
    assert!(!lane.enabled(LogLevel::Trace));

    lane.info(1, TAG_RPC, 1, 1, 0, 10, "info-visible");
    lane.debug(2, TAG_RPC, 2, 1, 0, 10, "debug-dropped");
    lane.trace(3, TAG_RPC, 3, 1, 0, 10, "trace-dropped");

    ctrl.set_level(LogLevel::Debug);
    assert_eq!(ctrl.get_level(), LogLevel::Debug);
    assert!(lane.enabled(LogLevel::Debug));
    assert!(!lane.enabled(LogLevel::Trace));

    lane.debug(4, TAG_RPC, 4, 1, 0, 10, "debug-visible");
    lane.trace(5, TAG_RPC, 5, 1, 0, 10, "trace-still-dropped");

    sys.shutdown();

    let out = buf.contents();
    assert!(out.contains("info-visible"));
    assert!(!out.contains("debug-dropped"));
    assert!(!out.contains("trace-dropped"));
    assert!(out.contains("debug-visible"));
    assert!(!out.contains("trace-still-dropped"));
    assert_eq!(sys.written_count(), 2);
}

#[test]
fn burst_drop_is_non_blocking() {
    let cfg = LoggerConfig {
        num_lanes: 1,
        ring_cap_per_lane: 16,
        level: LogLevel::Trace,
        format: LogFormat::Json,
        output: LogOutput::None,
        flush_interval: Duration::from_millis(10),
        flight_recorder_cap: 32,
    };
    let (mut sys, mut lanes) = LoggerSystem::start(cfg).unwrap();
    let lane = &mut lanes[0];

    let start = Instant::now();
    for i in 0..1000u64 {
        lane.info(i, TAG_SPLIT, i, 1, 0, 5, "burst");
    }
    let elapsed = start.elapsed();
    lane.flush_dropped();

    assert!(elapsed < Duration::from_secs(2), "burst push took too long: {elapsed:?}");
    let dropped_local = lane.dropped_local();
    assert!(dropped_local > 0, "expected ring overflow drops with cap=16 and 1000 events");
    assert_eq!(sys.dropped_count(), dropped_local);

    sys.shutdown();
    assert_eq!(sys.drained_count() + sys.dropped_count(), 1000);
    assert_eq!(sys.written_count(), 0);
}

#[test]
fn multi_lane_concurrent_drain_and_clean_shutdown() {
    const NUM_LANES: usize = 4;
    const EVENTS_PER_LANE: u64 = 100;

    let buf = SharedBuffer::default();
    let cfg = LoggerConfig {
        num_lanes: NUM_LANES,
        ring_cap_per_lane: 256,
        level: LogLevel::Debug,
        format: LogFormat::Json,
        output: LogOutput::Custom(Box::new(buf.clone())),
        flush_interval: Duration::from_millis(50),
        flight_recorder_cap: 1024,
    };
    let (mut sys, lanes) = LoggerSystem::start(cfg).unwrap();

    let mut handles = Vec::new();
    for (idx, mut lane) in lanes.into_iter().enumerate() {
        handles.push(thread::spawn(move || {
            for seq in 0..EVENTS_PER_LANE {
                lane.info(
                    idx as u64 * 10_000 + seq,
                    TAG_GC,
                    idx as u64 * 1000 + seq,
                    idx as u64,
                    0,
                    seq,
                    "ml",
                );
            }
            lane.flush_dropped();
        }));
    }

    for h in handles {
        h.join().unwrap();
    }
    sys.shutdown();

    let total = NUM_LANES as u64 * EVENTS_PER_LANE;
    assert_eq!(sys.dropped_count(), 0);
    assert_eq!(sys.written_count(), total);

    let out = buf.contents();
    let lines: Vec<&str> = out.lines().collect();
    assert_eq!(lines.len() as u64, total);
    for idx in 0..NUM_LANES as u64 {
        for seq in 0..EVENTS_PER_LANE {
            let needle = format!("\"req_id\":{}", idx * 1000 + seq);
            assert!(out.contains(&needle), "missing {needle}");
        }
    }
}

#[test]
fn flight_recorder_wraparound_and_bounded_dump() {
    let cfg = LoggerConfig {
        num_lanes: 1,
        ring_cap_per_lane: 64,
        level: LogLevel::Info,
        format: LogFormat::Kv,
        output: LogOutput::None,
        flush_interval: Duration::from_millis(5),
        flight_recorder_cap: 5,
    };
    let (mut sys, mut lanes) = LoggerSystem::start(cfg).unwrap();
    let lane = &mut lanes[0];

    for i in 0..12u64 {
        lane.warn(100 + i, TAG_AUTH, i, 7, 0, i, "fr");
    }
    sys.shutdown();

    let all = sys.dump_flight_recorder(100, LogFormat::Kv);
    let all_lines: Vec<&str> = all.lines().collect();
    assert_eq!(all_lines.len(), 5);
    assert!(all_lines[0].contains("req_id=7 "));
    assert!(all_lines[4].contains("req_id=11 "));

    let tail = sys.dump_flight_recorder(2, LogFormat::Json);
    let tail_lines: Vec<&str> = tail.lines().collect();
    assert_eq!(tail_lines.len(), 2);
    assert!(tail_lines[0].contains("\"req_id\":10,"));
    assert!(tail_lines[1].contains("\"req_id\":11,"));

    assert_eq!(sys.dump_flight_recorder(0, LogFormat::Kv), "");
}

#[test]
fn file_output_writes_single_line_ascii() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("morze-logging.log");

    let cfg = LoggerConfig {
        num_lanes: 1,
        ring_cap_per_lane: 32,
        level: LogLevel::Info,
        format: LogFormat::Kv,
        output: LogOutput::File(path.clone()),
        flush_interval: Duration::from_millis(5),
        flight_recorder_cap: 16,
    };
    let (mut sys, mut lanes) = LoggerSystem::start(cfg).unwrap();
    lanes[0].error(42, TAG_RPC, 7, 9, -5, 123, "file\nline\u{00a9}ok");
    sys.shutdown();

    let content = fs::read_to_string(&path).unwrap();

    assert_eq!(sys.write_error_count(), 0);
    let lines: Vec<&str> = content.lines().collect();
    assert_eq!(lines.len(), 1);
    assert!(lines[0].is_ascii());
    assert!(lines[0].contains("level=error"));
    assert!(lines[0].contains("tag=rpc"));
    assert!(lines[0].contains("msg=\"file\\nline??ok\""));
}

struct FailingWriter;

impl Write for FailingWriter {
    fn write(&mut self, _buf: &[u8]) -> io::Result<usize> {
        Err(io::Error::new(io::ErrorKind::BrokenPipe, "boom"))
    }

    fn flush(&mut self) -> io::Result<()> {
        Err(io::Error::new(io::ErrorKind::BrokenPipe, "boom flush"))
    }
}

#[test]
fn edge_cases_off_zero_caps_failing_writer_i64_min_and_double_shutdown() {
    // ring_cap_per_lane = 0 returns InvalidInput error.
    let bad = LoggerConfig {
        ring_cap_per_lane: 0,
        output: LogOutput::None,
        ..LoggerConfig::default()
    };
    let err = LoggerSystem::start(bad).err().expect("expected error");
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

    // LogLevel::Off gates out every level, including Error.
    // flight_recorder_cap = 0 keeps dump empty.
    let buf = SharedBuffer::default();
    let cfg = LoggerConfig {
        num_lanes: 1,
        ring_cap_per_lane: 16,
        level: LogLevel::Off,
        format: LogFormat::Kv,
        output: LogOutput::Custom(Box::new(buf.clone())),
        flush_interval: Duration::from_millis(5),
        flight_recorder_cap: 0,
    };
    let (mut sys, mut lanes) = LoggerSystem::start(cfg).unwrap();
    assert!(!lanes[0].enabled(LogLevel::Error));
    lanes[0].error(1, TAG_RPC, 1, 1, 0, 1, "suppressed");
    sys.shutdown();
    sys.shutdown(); // double shutdown is idempotent
    assert_eq!(sys.written_count(), 0);
    assert_eq!(sys.dump_flight_recorder(10, LogFormat::Kv), "");
    assert_eq!(buf.contents(), "");

    // Failing writer increments write_error_count().
    let fail_cfg = LoggerConfig {
        num_lanes: 1,
        ring_cap_per_lane: 16,
        level: LogLevel::Info,
        format: LogFormat::Kv,
        output: LogOutput::Custom(Box::new(FailingWriter)),
        flush_interval: Duration::from_millis(5),
        flight_recorder_cap: 4,
    };
    let (mut sys, mut lanes) = LoggerSystem::start(fail_cfg).unwrap();
    lanes[0].info(1, TAG_RPC, 1, 1, i64::MIN, 1, "fail");
    sys.shutdown();
    assert!(sys.write_error_count() >= 1);
    assert!(sys.drained_count() > 0 && sys.written_count() == 0);

    // i64::MIN formatting check.
    let ev = LogEvent::new(1, LogLevel::Error, 0, TAG_RPC, 0, 0, i64::MIN, 0, "min");
    let mut kv = Vec::new();
    ev.format_kv_into(&mut kv);
    assert!(std::str::from_utf8(&kv).unwrap().contains("code=-9223372036854775808 "));
}

#[test]
fn start_and_dump_panic_inside_reactor_lane() {
    let start_res = std::thread::spawn(|| {
        reactor::enter_reactor_lane();
        let cfg = LoggerConfig {
            output: LogOutput::None,
            ..LoggerConfig::default()
        };
        let _ = LoggerSystem::start(cfg);
    })
    .join();
    assert!(start_res.is_err(), "LoggerSystem::start must panic on reactor lane");

    let cfg = LoggerConfig {
        output: LogOutput::None,
        ..LoggerConfig::default()
    };
    let (sys, _) = LoggerSystem::start(cfg).unwrap();
    let sys = Arc::new(sys);
    let dump_sys = Arc::clone(&sys);
    let dump_res = std::thread::spawn(move || {
        reactor::enter_reactor_lane();
        let _ = dump_sys.dump_flight_recorder(4, LogFormat::Kv);
    })
    .join();
    assert!(dump_res.is_err(), "dump_flight_recorder must panic on reactor lane");
    let mut sys = Arc::try_unwrap(sys).ok().expect("unique logger handle");
    sys.shutdown();
}

#[test]
fn concurrent_live_and_post_shutdown_flight_recorder_dumps() {
    use std::sync::atomic::{AtomicBool, Ordering};

    const NUM_LANES: usize = 2;
    const NUM_DUMPERS: usize = 4;
    const EVENTS_PER_LANE: u64 = 400;

    let cfg = LoggerConfig {
        num_lanes: NUM_LANES,
        ring_cap_per_lane: 256,
        level: LogLevel::Info,
        format: LogFormat::Kv,
        output: LogOutput::None,
        flush_interval: Duration::from_millis(50),
        flight_recorder_cap: 64,
    };
    let (sys, lanes) = LoggerSystem::start(cfg).unwrap();
    let sys = Arc::new(sys);
    let done = Arc::new(AtomicBool::new(false));

    let mut dumper_handles = Vec::new();
    for tid in 0..NUM_DUMPERS {
        let sys = Arc::clone(&sys);
        let done = Arc::clone(&done);
        let fmt = if tid % 2 == 0 {
            LogFormat::Kv
        } else {
            LogFormat::Json
        };
        dumper_handles.push(thread::spawn(move || {
            let mut non_empty = 0usize;
            while !done.load(Ordering::Relaxed) {
                let dump = sys.dump_flight_recorder(32, fmt);
                assert!(dump.is_ascii());
                assert!(dump.lines().count() <= 32);
                if !dump.is_empty() {
                    non_empty += 1;
                }
            }
            // Final live dump after loggers finished.
            let dump = sys.dump_flight_recorder(64, fmt);
            assert!(dump.is_ascii());
            assert!(dump.lines().count() <= 64);
            non_empty
        }));
    }

    let mut lane_handles = Vec::new();
    for (idx, mut lane) in lanes.into_iter().enumerate() {
        lane_handles.push(thread::spawn(move || {
            for seq in 0..EVENTS_PER_LANE {
                lane.info(
                    idx as u64 * 10_000 + seq,
                    TAG_RPC,
                    idx as u64 * 1000 + seq,
                    idx as u64,
                    0,
                    seq,
                    "live-dump",
                );
            }
            lane.flush_dropped();
        }));
    }

    for h in lane_handles {
        h.join().unwrap();
    }
    done.store(true, Ordering::Release);
    for h in dumper_handles {
        let _ = h.join().unwrap();
    }

    let mut sys = Arc::try_unwrap(sys).ok().expect("unique logger handle");
    sys.shutdown();

    let expected_cap = 64.min(sys.drained_count() as usize);
    assert!(expected_cap > 0);
    let sys = Arc::new(sys);
    let mut post_handles = Vec::new();
    for tid in 0..NUM_DUMPERS {
        let sys = Arc::clone(&sys);
        let fmt = if tid % 2 == 0 {
            LogFormat::Kv
        } else {
            LogFormat::Json
        };
        post_handles.push(thread::spawn(move || {
            let dump = sys.dump_flight_recorder(128, fmt);
            assert!(dump.is_ascii());
            assert_eq!(dump.lines().count(), expected_cap);
            assert!(dump.contains("live-dump"));
        }));
    }
    for h in post_handles {
        h.join().unwrap();
    }
}

struct PanickingWriter;

impl Write for PanickingWriter {
    fn write(&mut self, _buf: &[u8]) -> io::Result<usize> {
        panic!("intentional writer panic");
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn writer_panic_closes_dump_queue_without_hanging() {
    let cfg = LoggerConfig {
        num_lanes: 1,
        ring_cap_per_lane: 16,
        level: LogLevel::Info,
        format: LogFormat::Kv,
        output: LogOutput::Custom(Box::new(PanickingWriter)),
        flush_interval: Duration::from_millis(50),
        flight_recorder_cap: 16,
    };
    let (mut sys, mut lanes) = LoggerSystem::start(cfg).unwrap();
    lanes[0].info(1, TAG_RPC, 1, 1, 0, 1, "boom");
    // Give the writer a brief moment to hit the panic and run CloseOnDrop.
    thread::sleep(Duration::from_millis(20));
    assert_eq!(sys.dump_flight_recorder(16, LogFormat::Kv), "");
    sys.shutdown();
}
