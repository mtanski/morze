//! Integration tests for per-lane metrics, structured logging, and
//! `GET /debug/trace` in `snode`.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::AtomicBool;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use morze_logging::{LogFormat, LogLevel, LogOutput, LoggerConfig, LoggerSystem};
use morze_metrics::{MetricsRegistry, MetricsServer, MetricsServerConfig, OffLaneRuntime};
use shinkansen::bearer::BatchIoUring;
use shinkansen::client::{Session, SubmitError};
use shinkansen::reactor::trace::{Ev, TraceRing};
use shinkansen::transport::Budget;
use snode::{
    extent_fs::ExtentFs, format_trace_rings, spawn_lane, FsBackend, LaneConfig, MemFs, TestFs,
    SNODE_COUNTER_DEFS, SNODE_GAUGE_DEFS,
};

const TIMEOUT: Duration = Duration::from_secs(20);

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("bind ephemeral tcp port")
        .local_addr()
        .unwrap()
        .port()
}

fn http_get(addr: SocketAddr, target: &str) -> (u16, String) {
    http_request(addr, "GET", target)
}

fn http_head(addr: SocketAddr, target: &str) -> (u16, String) {
    http_request(addr, "HEAD", target)
}

fn http_request(addr: SocketAddr, method: &str, target: &str) -> (u16, String) {
    http_request_with_auth(addr, method, target, None)
}

fn http_request_with_auth(
    addr: SocketAddr,
    method: &str,
    target: &str,
    bearer_token: Option<&str>,
) -> (u16, String) {
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(5))
        .unwrap_or_else(|e| panic!("connect {addr}: {e}"));
    stream.set_read_timeout(Some(Duration::from_secs(5))).ok();
    stream.set_write_timeout(Some(Duration::from_secs(5))).ok();
    let auth_header = match bearer_token {
        Some(tok) => format!("Authorization: Bearer {tok}\r\n"),
        None => String::new(),
    };
    let req = format!(
        "{method} {target} HTTP/1.1\r\nHost: {addr}\r\n{auth_header}Connection: close\r\n\r\n"
    );
    stream.write_all(req.as_bytes()).expect("write request");
    let mut raw = String::new();
    stream.read_to_string(&mut raw).expect("read response");
    let (head, body) = raw
        .split_once("\r\n\r\n")
        .unwrap_or_else(|| panic!("malformed HTTP response: {raw:?}"));
    let status_line = head.lines().next().unwrap_or("");
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| panic!("bad status line: {status_line:?}"));
    (status, body.to_string())
}

fn parse_metric_value(body: &str, name: &str) -> Option<u64> {
    for line in body.lines() {
        if let Some(rest) = line.strip_prefix(name) {
            if let Some(val_str) = rest.strip_prefix(' ') {
                return val_str.trim().parse::<u64>().ok();
            }
        }
    }
    None
}

fn send_put_and_get(server_addr: SocketAddr, id: [u8; 16], payload: &[u8]) {
    use shinkansen::rpc::dispatch::Event;
    let bearer = BatchIoUring::bind_with_sizing_reuseport(
        "127.0.0.1:0".parse().unwrap(),
        4096,
        128,
        128,
        1,
    )
    .expect("bind client bearer");
    let mut client = Session::client(bearer, Budget::new(128, 65536), server_addr);
    let deadline = Instant::now() + TIMEOUT;

    let mut put_body = Vec::with_capacity(16 + payload.len());
    put_body.extend_from_slice(&id);
    put_body.extend_from_slice(payload);

    let put_req = loop {
        match client.submit_small(0x10, 0, 0, &put_body, 30_000, now_ms(), false) {
            Ok(rid) => break rid,
            Err(SubmitError::Handshake) | Err(SubmitError::NoCredit)
                if Instant::now() < deadline =>
            {
                let _ = client.poll(now_ms());
                std::thread::sleep(Duration::from_millis(1));
            }
            Err(e) => panic!("put submit failed: {e:?}"),
        }
    };
    loop {
        if Instant::now() >= deadline {
            panic!("put reply timed out");
        }
        let events = client.poll(now_ms());
        if events
            .iter()
            .any(|ev| matches!(ev, Event::Completed { request_id, .. } if *request_id == put_req))
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(1));
    }

    let get_req = loop {
        match client.submit_small(0x11, 0, 0, &id, 30_000, now_ms(), false) {
            Ok(rid) => break rid,
            Err(SubmitError::Handshake) | Err(SubmitError::NoCredit)
                if Instant::now() < deadline =>
            {
                let _ = client.poll(now_ms());
                std::thread::sleep(Duration::from_millis(1));
            }
            Err(e) => panic!("get submit failed: {e:?}"),
        }
    };
    loop {
        if Instant::now() >= deadline {
            panic!("get reply timed out");
        }
        let events = client.poll(now_ms());
        if events.iter().any(|ev| {
            matches!(
                ev,
                Event::Completed { request_id, reply }
                    if *request_id == get_req && reply.body().as_slice() == payload
            )
        }) {
            break;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn in_process_lane_updates_metrics_and_debug_trace() {
    let (mut logger_sys, mut loggers) = LoggerSystem::start(LoggerConfig {
        num_lanes: 1,
        level: LogLevel::Debug,
        output: LogOutput::None,
        ..LoggerConfig::default()
    })
    .expect("start logger");
    let lane_logger = loggers.pop().expect("lane logger");

    let registry = Arc::new(MetricsRegistry::new(
        "snode",
        SNODE_COUNTER_DEFS,
        SNODE_GAUGE_DEFS,
        &[],
        1,
    ));
    let trace = Arc::new(TraceRing::new(0, 10));
    trace.set_level(Ev::Op as u8);

    let mut mcfg = MetricsServerConfig::new("127.0.0.1:0".parse().unwrap());
    let rings = vec![Arc::clone(&trace)];
    mcfg.debug_trace_fn = Some(Arc::new(move |limit| format_trace_rings(&rings, limit)));
    let log_for_dump = logger_sys.control();
    mcfg.log_control = Some(log_for_dump);
    let mut msrv = MetricsServer::start(Arc::clone(&registry), mcfg).expect("start metrics server");
    let maddr = msrv.local_addr();

    let bearer = BatchIoUring::bind_with_sizing_reuseport(
        "127.0.0.1:0".parse().unwrap(),
        4096,
        128,
        128,
        1,
    )
    .expect("bind server bearer");
    let local = bearer.local_addr();
    let stop = Arc::new(AtomicBool::new(false));
    let lane = spawn_lane(
        bearer,
        Arc::new(MemFs::new()),
        LaneConfig {
            local,
            lane: 0,
            lane_count: 1,
            trace: Some(Arc::clone(&trace)),
            limits: shinkansen::config::Limits::default(),
            profile: false,
            stop: Arc::clone(&stop),
            initial_map_epoch: 0,
            shared_epoch: None,
            metrics: Some(registry.lane_writer(0)),
            logger: Some(lane_logger),
            auth_token: None,
            rdma_lane: None,
        },
    )
    .expect("spawn lane");

    let id = [0x42u8; 16];
    let payload = b"hello-observability";
    send_put_and_get(local, id, payload);

    // Wait briefly for the lane round to flush metrics.
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let (st, body) = http_get(maddr, "/metrics");
        assert_eq!(st, 200);
        if parse_metric_value(&body, "snode_puts_total").unwrap_or(0) >= 1
            && parse_metric_value(&body, "snode_gets_total").unwrap_or(0) >= 1
        {
            assert!(
                parse_metric_value(&body, "snode_bytes_in_total").unwrap_or(0)
                    >= payload.len() as u64
            );
            assert!(
                parse_metric_value(&body, "snode_bytes_out_total").unwrap_or(0)
                    >= payload.len() as u64
            );
            break;
        }
        if Instant::now() >= deadline {
            panic!("metrics did not reflect PUT/GET in time: {body}");
        }
        std::thread::sleep(Duration::from_millis(10));
    }

    let (st, per_lane) = http_get(maddr, "/metrics?per_lane=1");
    assert_eq!(st, 200);
    assert!(per_lane.contains("snode_puts_total{lane=\"0\"} 1\n"), "{per_lane}");
    assert!(per_lane.contains("snode_gets_total{lane=\"0\"} 1\n"), "{per_lane}");

    let (st, trace_body) = http_get(maddr, "/debug/trace");
    assert_eq!(st, 200);
    assert!(trace_body.contains("put_done"), "{trace_body}");
    assert!(trace_body.contains("get_found"), "{trace_body}");

    let (st, limited) = http_get(maddr, "/debug/trace?limit=5");
    assert_eq!(st, 200);
    let line_count = limited.lines().count();
    assert!(line_count <= 5 && line_count > 0, "got {line_count} lines: {limited}");

    let (st, _) = http_get(maddr, "/debug/trace?limit=notanumber");
    assert_eq!(st, 400);

    // Silence unused import warning if LogFormat isn't used elsewhere.
    let _ = LogFormat::Kv;

    lane.request_stop();
    lane.handle.join().expect("join lane");
    msrv.shutdown();
    logger_sys.shutdown();
}

#[test]
fn debug_trace_records_stall_when_level_is_zero() {
    let trace = Arc::new(TraceRing::new(0, 8));
    // Level stays 0 (hot path disabled).
    assert!(!trace.enabled(Ev::Rx));
    assert!(!trace.enabled(Ev::Stall));
    // Cold-path stall episode records directly.
    trace.rec(Ev::Stall, 0, 1000, 4);

    let registry = Arc::new(MetricsRegistry::new(
        "snode",
        SNODE_COUNTER_DEFS,
        SNODE_GAUGE_DEFS,
        &[],
        1,
    ));
    let mut mcfg = MetricsServerConfig::new("127.0.0.1:0".parse().unwrap());
    let rings = vec![Arc::clone(&trace)];
    mcfg.debug_trace_fn = Some(Arc::new(move |limit| format_trace_rings(&rings, limit)));
    let mut msrv = MetricsServer::start(registry, mcfg).expect("start metrics server");
    let maddr = msrv.local_addr();

    let (st, body) = http_get(maddr, "/debug/trace");
    assert_eq!(st, 200);
    assert!(body.contains("Stall"), "{body}");
    assert!(body.contains("a=1000 b=4"), "{body}");
    msrv.shutdown();
}

#[test]
fn format_trace_rings_fair_across_lanes_without_starving_lane_zero() {
    let mut rings = Vec::new();
    for lane in 0..4u8 {
        let r = Arc::new(TraceRing::new(lane, 8));
        r.set_level(Ev::Op as u8);
        for i in 0..10u64 {
            r.rec(Ev::Op, i, 0x10, 100 + (lane as u64) * 10 + i);
        }
        rings.push(r);
    }

    assert_eq!(format_trace_rings(&[], 10), "");
    assert_eq!(format_trace_rings(&rings, 0), "");

    let fair = format_trace_rings(&rings, 5);
    let lines: Vec<&str> = fair.lines().collect();
    assert_eq!(lines.len(), 5, "got {fair}");
    assert_eq!(lines.iter().filter(|l| l.contains("lane0")).count(), 2, "{fair}");
    assert_eq!(lines.iter().filter(|l| l.contains("lane1")).count(), 1, "{fair}");
    assert_eq!(lines.iter().filter(|l| l.contains("lane2")).count(), 1, "{fair}");
    assert_eq!(lines.iter().filter(|l| l.contains("lane3")).count(), 1, "{fair}");
    assert!(fair.contains("b=108") && fair.contains("b=109"), "{fair}");
    assert!(fair.contains("b=119"), "{fair}");
    assert!(fair.contains("b=129"), "{fair}");
    assert!(fair.contains("b=139"), "{fair}");

    let all = format_trace_rings(&rings, 99999);
    assert_eq!(all.lines().count(), 40, "{all}");
    assert!(all.len() <= snode::MAX_TRACE_DUMP_BYTES);
}

#[test]
fn debug_trace_head_and_limit_edge_cases() {
    let trace = Arc::new(TraceRing::new(0, 8));
    trace.set_level(Ev::Op as u8);
    for i in 0..10u64 {
        trace.rec(Ev::Op, i, 0x10, i);
    }

    let registry = Arc::new(MetricsRegistry::new(
        "snode",
        SNODE_COUNTER_DEFS,
        SNODE_GAUGE_DEFS,
        &[],
        1,
    ));
    let mut mcfg = MetricsServerConfig::new("127.0.0.1:0".parse().unwrap());
    let rings = vec![Arc::clone(&trace)];
    mcfg.debug_trace_fn = Some(Arc::new(move |limit| format_trace_rings(&rings, limit)));
    let mut msrv = MetricsServer::start(registry, mcfg).expect("start metrics server");
    let maddr = msrv.local_addr();

    let (st, head_body) = http_head(maddr, "/debug/trace");
    assert_eq!(st, 200);
    assert!(head_body.is_empty(), "HEAD body must be empty: {head_body:?}");

    let (st, zero_body) = http_get(maddr, "/debug/trace?limit=0");
    assert_eq!(st, 200);
    assert_eq!(
        zero_body.lines().count(),
        1,
        "limit=0 clamps to 1 in metrics server: {zero_body:?}"
    );

    let (st, big_body) = http_get(maddr, "/debug/trace?limit=99999");
    assert_eq!(st, 200);
    assert_eq!(big_body.lines().count(), 10, "{big_body}");

    msrv.shutdown();
}

#[test]
fn extent_fs_and_test_fs_payload_counters_track_puts_and_gets() {
    let dir = tempfile::tempdir().expect("create temp dir");
    let base = dir.path();

    // TestFs counters
    let tfs_dir = base.join("testfs");
    let tfs = TestFs::new(tfs_dir).expect("new TestFs");
    assert_eq!(tfs.payload_counters(), (0, 0, 0, 0));
    let id = [0x11u8; 16];
    let missing = [0x22u8; 16];
    tfs.put(&id, b"hello").expect("testfs put");
    assert_eq!(tfs.get(&id).expect("testfs get"), Some(b"hello".to_vec()));
    assert_eq!(tfs.get(&missing).expect("testfs miss"), None);
    assert_eq!(tfs.payload_counters(), (1, 5, 2, 5));

    // ExtentFs counters (unattached sync + pool paths)
    let img_path = base.join("extent.img");
    diskio::format_extent_store(
        &img_path,
        &diskio::ExtentFormatConfig {
            device_class: diskio::DeviceClass::Nvme,
            shard_count: Some(1),
            alloc_unit_bytes: 8192,
            unit_count: 64,
            shard_meta_len: 1024 * 1024,
        },
    )
    .expect("format extent img");
    let (_mgr, mut lanes) = diskio::open_lanes(&img_path, 1).expect("open extent lanes");
    let efs = ExtentFs::new(lanes.pop().unwrap(), 1);
    assert_eq!(efs.payload_counters(), (0, 0, 0, 0));

    let payload = b"extent-payload-1234";
    efs.put(&id, payload).expect("extent put");
    assert_eq!(efs.get(&id).expect("extent get"), Some(payload.to_vec()));
    assert_eq!(efs.get(&missing).expect("extent miss"), None);
    assert_eq!(efs.payload_counters(), (1, payload.len() as u64, 2, payload.len() as u64));

    efs.pool_put(3, &id, 0, b"abcdef").expect("extent pool_put");
    assert_eq!(
        efs.pool_get(3, &id).expect("extent pool_get"),
        Some(b"abcdef".to_vec())
    );
    assert_eq!(
        efs.pool_get_range(3, &id, 2, 3).expect("extent pool_get_range"),
        Some(b"cde".to_vec())
    );
    assert_eq!(
        efs.payload_counters(),
        (2, payload.len() as u64 + 6, 4, payload.len() as u64 + 9)
    );
}

struct KillOnDrop(Child);

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn spawn_line_reader(pipe: Box<dyn Read + Send>) -> Receiver<String> {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(pipe).lines() {
            match line {
                Ok(l) => {
                    if tx.send(l).is_err() {
                        return;
                    }
                }
                Err(_) => return,
            }
        }
    });
    rx
}

#[test]
fn snode_binary_exposes_metrics_and_debug_trace() {
    let bin = env!("CARGO_BIN_EXE_snode");
    let metrics_port = free_port();
    let metrics_addr: SocketAddr = format!("127.0.0.1:{metrics_port}").parse().unwrap();

    let mut child = Command::new(bin)
        .args([
            "--mem",
            "--port",
            "0",
            "--trace",
            "--metrics-bind",
            &metrics_addr.to_string(),
            "--log-level",
            "info",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn snode");
    let stdout_rx = spawn_line_reader(Box::new(child.stdout.take().expect("stdout")));
    let _stderr_rx = spawn_line_reader(Box::new(child.stderr.take().expect("stderr")));
    let mut guard = KillOnDrop(child);

    let ready = match stdout_rx.recv_timeout(TIMEOUT) {
        Ok(line) => line,
        Err(RecvTimeoutError::Timeout) => panic!("snode did not emit ready line"),
        Err(RecvTimeoutError::Disconnected) => panic!("snode closed stdout early"),
    };
    let bind_str = ready
        .split("\"bind\":\"")
        .nth(1)
        .expect("bind field")
        .split('"')
        .next()
        .expect("bind value");
    let server_addr: SocketAddr = bind_str.parse().expect("parse bind addr");

    let id = [0x99u8; 16];
    let payload = b"binary-e2e-payload";
    send_put_and_get(server_addr, id, payload);

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let (st, body) = http_get(metrics_addr, "/metrics");
        assert_eq!(st, 200);
        if parse_metric_value(&body, "snode_puts_total").unwrap_or(0) >= 1
            && parse_metric_value(&body, "snode_gets_total").unwrap_or(0) >= 1
        {
            break;
        }
        if Instant::now() >= deadline {
            panic!("snode /metrics did not show PUT/GET counters: {body}");
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    let (st, per_lane) = http_get(metrics_addr, "/metrics?per_lane=1");
    assert_eq!(st, 200);
    assert!(per_lane.contains("snode_puts_total{lane=\"0\"} 1\n"), "{per_lane}");
    assert!(per_lane.contains("snode_gets_total{lane=\"0\"} 1\n"), "{per_lane}");

    let (st, trace_body) = http_get(metrics_addr, "/debug/trace");
    assert_eq!(st, 200);
    assert!(trace_body.contains("put_done"), "{trace_body}");
    assert!(trace_body.contains("get_found"), "{trace_body}");

    let (st, limited) = http_get(metrics_addr, "/debug/trace?limit=5");
    assert_eq!(st, 200);
    assert!(limited.lines().count() <= 5 && !limited.is_empty(), "{limited}");

    let (st, _) = http_get(metrics_addr, "/debug/trace?limit=invalid");
    assert_eq!(st, 400);

    unsafe {
        libc::kill(guard.0.id() as i32, libc::SIGTERM);
    }
    let deadline = Instant::now() + TIMEOUT;
    loop {
        match guard.0.try_wait().expect("try_wait") {
            Some(status) => {
                assert!(status.success(), "snode exited with {status}");
                break;
            }
            None if Instant::now() >= deadline => panic!("snode did not exit after SIGTERM"),
            None => std::thread::sleep(Duration::from_millis(10)),
        }
    }
}

#[test]
fn snode_binary_without_trace_reports_metrics_and_empty_debug_trace() {
    let bin = env!("CARGO_BIN_EXE_snode");
    let metrics_port = free_port();
    let metrics_addr: SocketAddr = format!("127.0.0.1:{metrics_port}").parse().unwrap();

    let mut child = Command::new(bin)
        .args([
            "--mem",
            "--port",
            "0",
            "--metrics-bind",
            &metrics_addr.to_string(),
            "--log-level",
            "info",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn snode");
    let stdout_rx = spawn_line_reader(Box::new(child.stdout.take().expect("stdout")));
    let _stderr_rx = spawn_line_reader(Box::new(child.stderr.take().expect("stderr")));
    let mut guard = KillOnDrop(child);

    let ready = match stdout_rx.recv_timeout(TIMEOUT) {
        Ok(line) => line,
        Err(RecvTimeoutError::Timeout) => panic!("snode did not emit ready line"),
        Err(RecvTimeoutError::Disconnected) => panic!("snode closed stdout early"),
    };
    let bind_str = ready
        .split("\"bind\":\"")
        .nth(1)
        .expect("bind field")
        .split('"')
        .next()
        .expect("bind value");
    let server_addr: SocketAddr = bind_str.parse().expect("parse bind addr");

    let id = [0xAAu8; 16];
    let payload = b"no-trace-payload";
    send_put_and_get(server_addr, id, payload);

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let (st, body) = http_get(metrics_addr, "/metrics");
        assert_eq!(st, 200);
        if parse_metric_value(&body, "snode_puts_total").unwrap_or(0) >= 1
            && parse_metric_value(&body, "snode_gets_total").unwrap_or(0) >= 1
        {
            break;
        }
        if Instant::now() >= deadline {
            panic!("snode /metrics did not show PUT/GET counters without --trace: {body}");
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    let (st, trace_body) = http_get(metrics_addr, "/debug/trace");
    assert_eq!(st, 200);
    assert!(
        trace_body.is_empty() || trace_body.lines().all(|l| l.contains("Stall")),
        "expected empty or stall-only trace without --trace, got: {trace_body}"
    );

    let (st, head_body) = http_head(metrics_addr, "/debug/trace");
    assert_eq!(st, 200);
    assert!(head_body.is_empty());

    unsafe {
        libc::kill(guard.0.id() as i32, libc::SIGTERM);
    }
    let deadline = Instant::now() + TIMEOUT;
    loop {
        match guard.0.try_wait().expect("try_wait") {
            Some(status) => {
                assert!(status.success(), "snode exited with {status}");
                break;
            }
            None if Instant::now() >= deadline => panic!("snode did not exit after SIGTERM"),
            None => std::thread::sleep(Duration::from_millis(10)),
        }
    }
}

#[test]
fn metrics_server_with_shared_off_lane_runtime_and_bearer_auth() {
    let runtime = OffLaneRuntime::start("snode-metrics-test-rt").expect("start off-lane runtime");
    let trace = Arc::new(TraceRing::new(0, 8));
    trace.set_level(Ev::Op as u8);
    trace.rec(Ev::Op, 7, snode::OP_PUT_ADMIT, 42);

    let registry = Arc::new(MetricsRegistry::new(
        "snode",
        SNODE_COUNTER_DEFS,
        SNODE_GAUGE_DEFS,
        &[],
        1,
    ));
    let mut mcfg = MetricsServerConfig::new("127.0.0.1:0".parse().unwrap());
    let rings = vec![Arc::clone(&trace)];
    mcfg.debug_trace_fn = Some(Arc::new(move |limit| format_trace_rings(&rings, limit)));
    mcfg.debug_auth_token = Some("shared-rt-secret".to_string());
    mcfg.runtime = Some(runtime.handle().clone());

    let mut msrv = MetricsServer::start(registry, mcfg).expect("start metrics server");
    let maddr = msrv.local_addr();

    let (st, body) = http_get(maddr, "/metrics");
    assert_eq!(st, 200);
    assert!(body.contains("snode_puts_total"), "{body}");

    let (st, _) = http_get(maddr, "/debug/trace");
    assert_eq!(st, 401);

    let (st, _) = http_request_with_auth(maddr, "GET", "/debug/trace", Some("wrong-token"));
    assert_eq!(st, 401);

    let (st, trace_body) =
        http_request_with_auth(maddr, "GET", "/debug/trace", Some("shared-rt-secret"));
    assert_eq!(st, 200);
    assert!(trace_body.contains("put_admit"), "{trace_body}");

    msrv.shutdown();
    drop(runtime);
}

#[test]
fn snode_binary_auth_token_enforces_debug_bearer_auth() {
    let bin = env!("CARGO_BIN_EXE_snode");
    let metrics_port = free_port();
    let metrics_addr: SocketAddr = format!("127.0.0.1:{metrics_port}").parse().unwrap();
    let token = "test-debug-token";

    let mut child = Command::new(bin)
        .args([
            "--mem",
            "--port",
            "0",
            "--trace",
            "--metrics-bind",
            &metrics_addr.to_string(),
            "--auth-token",
            token,
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn snode");
    let stdout_rx = spawn_line_reader(Box::new(child.stdout.take().expect("stdout")));
    let _stderr_rx = spawn_line_reader(Box::new(child.stderr.take().expect("stderr")));
    let mut guard = KillOnDrop(child);

    let ready = match stdout_rx.recv_timeout(TIMEOUT) {
        Ok(line) => line,
        Err(RecvTimeoutError::Timeout) => panic!("snode did not emit ready line"),
        Err(RecvTimeoutError::Disconnected) => panic!("snode closed stdout early"),
    };
    assert!(ready.starts_with("ready {"), "{ready:?}");

    let (st, _) = http_get(metrics_addr, "/debug/trace");
    assert_eq!(st, 401);

    let (st, _) = http_request_with_auth(metrics_addr, "GET", "/debug/trace", Some(token));
    assert_eq!(st, 200);

    unsafe {
        libc::kill(guard.0.id() as i32, libc::SIGTERM);
    }
    let deadline = Instant::now() + TIMEOUT;
    loop {
        match guard.0.try_wait().expect("try_wait") {
            Some(status) => {
                assert!(status.success(), "snode exited with {status}");
                break;
            }
            None if Instant::now() >= deadline => panic!("snode did not exit after SIGTERM"),
            None => std::thread::sleep(Duration::from_millis(10)),
        }
    }
}

#[test]
fn snode_fsck_cli_format_and_fsck_and_usage_error() {
    let bin = env!("CARGO_BIN_EXE_snode-fsck");
    let dir = tempfile::tempdir().expect("create temp dir");
    let img = dir.path().join("extent.img");

    let format_out = Command::new(bin)
        .args(["format", "--size-mb=64", img.to_str().unwrap()])
        .output()
        .expect("run snode-fsck format");
    assert!(
        format_out.status.success(),
        "format failed: status={} stderr={}",
        format_out.status,
        String::from_utf8_lossy(&format_out.stderr)
    );

    let fsck_out = Command::new(bin)
        .args(["fsck", img.to_str().unwrap()])
        .output()
        .expect("run snode-fsck fsck");
    assert!(
        fsck_out.status.success(),
        "fsck failed: status={} stderr={}",
        fsck_out.status,
        String::from_utf8_lossy(&fsck_out.stderr)
    );

    let bad_out = Command::new(bin)
        .args(["format", "--unknown-flag", img.to_str().unwrap()])
        .output()
        .expect("run snode-fsck with unknown flag");
    assert_eq!(
        bad_out.status.code(),
        Some(2),
        "expected exit code 2 for unknown flag, got {:?}: stderr={}",
        bad_out.status.code(),
        String::from_utf8_lossy(&bad_out.stderr)
    );
}
