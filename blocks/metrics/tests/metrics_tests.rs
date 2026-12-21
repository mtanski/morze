use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use morze_logging::{
    LogControl, LogFormat, LogLevel, LogOutput, LoggerConfig, LoggerSystem, TAG_SYSTEM,
};
use morze_metrics::{
    bucket_for_us, CounterId, GaugeAgg, GaugeDef, GaugeId, LocalHistogram, MetricDef,
    MetricsRegistry, MetricsServer, MetricsServerConfig, HISTOGRAM_BUCKETS, MAX_DEBUG_LOG_LIMIT,
};

const COUNTERS: &[MetricDef] = &[
    MetricDef::new("ops_total", "Total operations."),
    MetricDef::new("errors_total", "Total errors."),
];
const GAUGES: &[GaugeDef] = &[GaugeDef::new(
    "inflight",
    "Current inflight ops.",
    GaugeAgg::Sum,
)];
const HISTS: &[MetricDef] = &[MetricDef::new("op_latency_us", "Op latency in microseconds.")];

fn http_request(addr: SocketAddr, req: &str) -> String {
    let mut stream = TcpStream::connect(addr).expect("connect metrics server");
    stream.write_all(req.as_bytes()).expect("write request");
    stream.flush().expect("flush request");
    let mut resp = String::new();
    stream.read_to_string(&mut resp).expect("read response");
    resp
}

fn parse_metric_value(body: &str, metric: &str) -> u64 {
    let prefix = format!("{metric} ");
    for line in body.lines() {
        if let Some(rest) = line.strip_prefix(&prefix) {
            return rest.trim().parse::<u64>().expect("parse metric value");
        }
    }
    panic!("metric {metric} not found in:\n{body}");
}

#[test]
fn bucket_for_us_edge_cases() {
    assert_eq!(bucket_for_us(0), 0);
    assert_eq!(bucket_for_us(1), 0);
    assert_eq!(bucket_for_us(2), 1);
    assert_eq!(bucket_for_us(100), 6);
    assert_eq!(bucket_for_us((1u64 << 31) - 1), 30);
    assert_eq!(bucket_for_us(1u64 << 31), 31);
    assert_eq!(bucket_for_us(u64::MAX), HISTOGRAM_BUCKETS - 1);
}

#[test]
fn observe_histogram_sampled_records_one_in_n() {
    let mut hist = LocalHistogram::new();
    for seq in 0u64..128 {
        hist.observe_sampled(10, seq, 15);
    }
    assert_eq!(hist.count(), 8);
    assert_eq!(hist.sum_us(), 80);
    assert_eq!(hist.buckets()[bucket_for_us(10)], 8);
}

#[test]
fn dirty_tracked_flush_preserves_process_level_metrics() {
    const PROCESS_COUNTERS: &[MetricDef] = &[
        MetricDef::new("cold_events_total", "Cold-path counter stored on lane 0."),
        MetricDef::new("hot_ops_total", "Hot-path lane counter."),
    ];
    const PROCESS_GAUGES: &[GaugeDef] = &[
        GaugeDef::new("ready", "Ready flag.", GaugeAgg::Max),
        GaugeDef::new("uptime_s", "Uptime seconds.", GaugeAgg::Max),
        GaugeDef::new("inflight", "Inflight ops.", GaugeAgg::Sum),
    ];

    let reg = Arc::new(MetricsRegistry::new(
        "demo",
        PROCESS_COUNTERS,
        PROCESS_GAUGES,
        HISTS,
        2,
    ));
    reg.store_counter_id(0, CounterId(0), 42);
    reg.store_gauge_id(0, GaugeId(0), 1);
    reg.store_gauge_id(0, GaugeId(1), 3600);

    let mut w0 = reg.lane_writer(0);
    w0.add_counter_id(CounterId(1), 5);
    w0.set_gauge_id(GaugeId(2), 9);
    w0.observe_histogram_us(0, 12);
    w0.flush_to_shared();

    assert_eq!(reg.load_counter_id(0, CounterId(0)), 42);
    assert_eq!(reg.load_counter_id(0, CounterId(1)), 5);
    assert_eq!(reg.load_gauge_id(0, GaugeId(0)), 1);
    assert_eq!(reg.load_gauge_id(0, GaugeId(1)), 3600);
    assert_eq!(reg.load_gauge_id(0, GaugeId(2)), 9);

    // Subsequent updates on shared mirror remain intact across another flush.
    reg.store_counter_id(0, CounterId(0), 77);
    reg.store_gauge_id(0, GaugeId(1), 3601);
    w0.flush_to_shared();
    assert_eq!(reg.load_counter_id(0, CounterId(0)), 77);
    assert_eq!(reg.load_gauge_id(0, GaugeId(1)), 3601);
}

#[test]
fn metrics_http_aggregated_and_per_lane() {
    let reg = Arc::new(MetricsRegistry::new("demo", COUNTERS, GAUGES, HISTS, 2));
    let mut w0 = reg.lane_writer(0);
    let mut w1 = reg.lane_writer(1);

    w0.add_counter(0, 10);
    w0.inc_counter(1);
    w0.set_gauge(0, 3);
    w0.observe_histogram_us(0, 1);
    w0.observe_histogram_us(0, 100);
    w0.flush_to_shared();

    w1.add_counter(0, 25);
    w1.set_gauge(0, 4);
    w1.observe_histogram_us(0, 2);
    w1.flush_to_shared();

    let server = MetricsServer::start(
        Arc::clone(&reg),
        MetricsServerConfig::new("127.0.0.1:0".parse().unwrap()),
    )
    .expect("start metrics server");
    let addr = server.local_addr();
    assert_eq!(server.accept_errors(), 0);

    let agg = http_request(
        addr,
        "GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(agg.starts_with("HTTP/1.1 200 OK\r\n"), "{agg}");
    assert!(agg.contains("demo_ops_total 35\n"), "{agg}");
    assert!(agg.contains("demo_errors_total 1\n"), "{agg}");
    assert!(agg.contains("demo_inflight 7\n"), "{agg}");
    assert!(agg.contains("demo_op_latency_us_sum 103\n"), "{agg}");
    assert!(agg.contains("demo_op_latency_us_count 3\n"), "{agg}");
    assert!(
        agg.contains("demo_op_latency_us_bucket{le=\"+Inf\"} 3\n"),
        "{agg}"
    );
    assert!(agg.contains("demo_http_accept_errors_total 0\n"), "{agg}");
    assert!(!agg.contains("lane=\"0\""), "{agg}");

    let q_lane = http_request(
        addr,
        "GET /metrics?per_lane=1 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(q_lane.starts_with("HTTP/1.1 200 OK\r\n"), "{q_lane}");
    assert!(q_lane.contains("demo_ops_total{lane=\"0\"} 10\n"), "{q_lane}");
    assert!(q_lane.contains("demo_ops_total{lane=\"1\"} 25\n"), "{q_lane}");
    assert!(
        q_lane.contains("demo_op_latency_us_count{lane=\"0\"} 2\n"),
        "{q_lane}"
    );
    assert!(
        q_lane.contains("demo_op_latency_us_count{lane=\"1\"} 1\n"),
        "{q_lane}"
    );

    let lanes = http_request(
        addr,
        "GET /metrics/lanes HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(lanes.starts_with("HTTP/1.1 200 OK\r\n"), "{lanes}");
    assert!(lanes.contains("demo_errors_total{lane=\"0\"} 1\n"), "{lanes}");
    assert!(lanes.contains("demo_errors_total{lane=\"1\"} 0\n"), "{lanes}");
    assert!(lanes.contains("demo_http_accept_errors_total 0\n"), "{lanes}");
}

#[test]
fn healthz_and_readyz_endpoints() {
    let reg = Arc::new(MetricsRegistry::new("demo", COUNTERS, &[], &[], 1));
    let server = MetricsServer::start(
        Arc::clone(&reg),
        MetricsServerConfig::new("127.0.0.1:0".parse().unwrap()),
    )
    .expect("start metrics server");
    let addr = server.local_addr();

    let health = http_request(
        addr,
        "GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(health.starts_with("HTTP/1.1 200 OK\r\n"), "{health}");
    assert!(health.ends_with("\r\n\r\nok\n"), "{health}");

    let not_ready = http_request(
        addr,
        "GET /readyz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(
        not_ready.starts_with("HTTP/1.1 503 Service Unavailable\r\n"),
        "{not_ready}"
    );

    reg.set_ready(true);
    let ready = http_request(
        addr,
        "GET /readyz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(ready.starts_with("HTTP/1.1 200 OK\r\n"), "{ready}");
    assert!(ready.ends_with("\r\n\r\nready\n"), "{ready}");
}

#[test]
fn debug_log_level_and_bounded_logs_endpoints() {
    let reg = Arc::new(MetricsRegistry::new("demo", COUNTERS, &[], &[], 1));
    let ctrl = Arc::new(LogControl::new(LogLevel::Info, 1));
    let seen = Arc::new(Mutex::new(Vec::<(usize, LogFormat)>::new()));
    let seen_cb = Arc::clone(&seen);

    let mut cfg = MetricsServerConfig::new("127.0.0.1:0".parse().unwrap());
    cfg.log_control = Some(Arc::clone(&ctrl));
    cfg.debug_logs_fn = Some(Arc::new(move |limit, format| {
        seen_cb.lock().unwrap().push((limit, format));
        match format {
            LogFormat::Kv => format!("limit={limit} fmt=kv\n"),
            LogFormat::Json => format!("{{\"limit\":{limit},\"fmt\":\"json\"}}\n"),
        }
    }));

    let server = MetricsServer::start(reg, cfg).expect("start metrics server");
    let addr = server.local_addr();

    let get_lvl = http_request(
        addr,
        "GET /debug/log-level HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(get_lvl.ends_with("\r\n\r\ninfo\n"), "{get_lvl}");

    let get_set_denied = http_request(
        addr,
        "GET /debug/log-level?set=debug HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(
        get_set_denied.starts_with("HTTP/1.1 405 Method Not Allowed\r\n"),
        "{get_set_denied}"
    );
    assert_eq!(ctrl.get_level(), LogLevel::Info);

    let put_denied = http_request(
        addr,
        "PUT /debug/log-level HTTP/1.1\r\nHost: localhost\r\nContent-Length: 4\r\nConnection: close\r\n\r\nwarn",
    );
    assert!(
        put_denied.starts_with("HTTP/1.1 405 Method Not Allowed\r\n"),
        "{put_denied}"
    );

    let post_warn = http_request(
        addr,
        "POST /debug/log-level HTTP/1.1\r\nHost: localhost\r\nContent-Length: 4\r\nConnection: close\r\n\r\nwarn",
    );
    assert!(post_warn.starts_with("HTTP/1.1 200 OK\r\n"), "{post_warn}");
    assert_eq!(ctrl.get_level(), LogLevel::Warn);

    let post_off = http_request(
        addr,
        "POST /debug/log-level HTTP/1.1\r\nHost: localhost\r\nContent-Length: 3\r\nConnection: close\r\n\r\noff",
    );
    assert!(
        post_off.starts_with("HTTP/1.1 400 Bad Request\r\n"),
        "{post_off}"
    );
    assert_eq!(ctrl.get_level(), LogLevel::Warn);

    let post_bad = http_request(
        addr,
        "POST /debug/log-level HTTP/1.1\r\nHost: localhost\r\nContent-Length: 5\r\nConnection: close\r\n\r\nbogus",
    );
    assert!(
        post_bad.starts_with("HTTP/1.1 400 Bad Request\r\n"),
        "{post_bad}"
    );

    let bad_limit = http_request(
        addr,
        "GET /debug/logs?limit=abc HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(
        bad_limit.starts_with("HTTP/1.1 400 Bad Request\r\n"),
        "{bad_limit}"
    );

    let bad_fmt = http_request(
        addr,
        "GET /debug/logs?format=xml HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(
        bad_fmt.starts_with("HTTP/1.1 400 Bad Request\r\n"),
        "{bad_fmt}"
    );

    let zero_clamped = http_request(
        addr,
        "GET /debug/logs?limit=0 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(
        zero_clamped.starts_with("HTTP/1.1 200 OK\r\n"),
        "{zero_clamped}"
    );
    assert!(
        zero_clamped.ends_with("\r\n\r\nlimit=1 fmt=kv\n"),
        "{zero_clamped}"
    );

    let head_metrics = http_request(
        addr,
        "HEAD /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(
        head_metrics.starts_with("HTTP/1.1 200 OK\r\n"),
        "{head_metrics}"
    );
    assert!(head_metrics.ends_with("\r\n\r\n"), "{head_metrics}");

    let clamped = http_request(
        addr,
        "GET /debug/logs?limit=99999&format=json HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(clamped.starts_with("HTTP/1.1 200 OK\r\n"), "{clamped}");
    assert!(
        clamped.contains(&format!(
            "{{\"limit\":{MAX_DEBUG_LOG_LIMIT},\"fmt\":\"json\"}}\n"
        )),
        "{clamped}"
    );

    let kv = http_request(
        addr,
        "GET /debug/logs?limit=5&format=kv HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(kv.ends_with("\r\n\r\nlimit=5 fmt=kv\n"), "{kv}");

    let calls = seen.lock().unwrap().clone();
    assert_eq!(
        calls,
        vec![
            (1, LogFormat::Kv),
            (MAX_DEBUG_LOG_LIMIT, LogFormat::Json),
            (5, LogFormat::Kv),
        ]
    );
}

#[test]
fn debug_endpoints_auth_matrix_over_http() {
    let reg = Arc::new(MetricsRegistry::new("demo", COUNTERS, &[], &[], 1));
    let ctrl = Arc::new(LogControl::new(LogLevel::Info, 1));

    // Loopback without token -> 200.
    let mut loopback_cfg = MetricsServerConfig::new("127.0.0.1:0".parse().unwrap());
    loopback_cfg.log_control = Some(Arc::clone(&ctrl));
    let loopback_srv = MetricsServer::start(Arc::clone(&reg), loopback_cfg).expect("loopback");
    let resp = http_request(
        loopback_srv.local_addr(),
        "GET /debug/log-level HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"), "{resp}");

    // Non-loopback without token -> 403.
    let mut non_loopback_no_tok = MetricsServerConfig::new("0.0.0.0:0".parse().unwrap());
    non_loopback_no_tok.log_control = Some(Arc::clone(&ctrl));
    let srv_no_tok = MetricsServer::start(Arc::clone(&reg), non_loopback_no_tok).expect("bind");
    let connect_no_tok = SocketAddr::new("127.0.0.1".parse().unwrap(), srv_no_tok.local_addr().port());
    let resp = http_request(
        connect_no_tok,
        "GET /debug/log-level HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(resp.starts_with("HTTP/1.1 403 Forbidden\r\n"), "{resp}");

    // Non-loopback with valid Bearer token -> 200; wrong-length & same-length -> 401.
    let mut non_loopback_tok = MetricsServerConfig::new("0.0.0.0:0".parse().unwrap());
    non_loopback_tok.log_control = Some(Arc::clone(&ctrl));
    non_loopback_tok.debug_auth_token = Some("s3cr3t".to_string());
    let srv_tok = MetricsServer::start(Arc::clone(&reg), non_loopback_tok).expect("bind tok");
    let connect_tok = SocketAddr::new("127.0.0.1".parse().unwrap(), srv_tok.local_addr().port());

    let ok = http_request(
        connect_tok,
        "GET /debug/log-level HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer s3cr3t\r\nConnection: close\r\n\r\n",
    );
    assert!(ok.starts_with("HTTP/1.1 200 OK\r\n"), "{ok}");

    for bad in ["short", "x3cr3t", "much-longer-token"] {
        let req = format!(
            "GET /debug/log-level HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {bad}\r\nConnection: close\r\n\r\n"
        );
        let resp = http_request(connect_tok, &req);
        assert!(
            resp.starts_with("HTTP/1.1 401 Unauthorized\r\n"),
            "expected 401 for {bad}: {resp}"
        );
    }

    let post_off = http_request(
        connect_tok,
        "POST /debug/log-level HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer s3cr3t\r\nContent-Length: 3\r\nConnection: close\r\n\r\noff",
    );
    assert!(
        post_off.starts_with("HTTP/1.1 400 Bad Request\r\n"),
        "{post_off}"
    );

    // Empty configured token -> 403 even on loopback.
    let mut empty_tok_cfg = MetricsServerConfig::new("127.0.0.1:0".parse().unwrap());
    empty_tok_cfg.log_control = Some(Arc::clone(&ctrl));
    empty_tok_cfg.debug_auth_token = Some(String::new());
    let srv_empty = MetricsServer::start(reg, empty_tok_cfg).expect("bind empty tok");
    let resp = http_request(
        srv_empty.local_addr(),
        "GET /debug/log-level HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer \r\nConnection: close\r\n\r\n",
    );
    assert!(resp.starts_with("HTTP/1.1 403 Forbidden\r\n"), "{resp}");
}

#[test]
fn metrics_exposes_http_accept_errors_and_logger_counters() {
    let logger_cfg = LoggerConfig {
        num_lanes: 1,
        ring_cap_per_lane: 4,
        level: LogLevel::Info,
        format: LogFormat::Kv,
        output: LogOutput::None,
        flush_interval: Duration::from_secs(60),
        flight_recorder_cap: 8,
    };
    let (mut logger, mut lanes) = LoggerSystem::start(logger_cfg).expect("start logger");
    let ctrl = logger.control();

    // Overflow the tiny ring and flush local drop count into shared LogControl.
    for i in 0..64u64 {
        lanes[0].info(i, TAG_SYSTEM, i, 0, 0, 0, "overflow");
    }
    lanes[0].flush_dropped();
    assert!(ctrl.dropped_count() > 0);

    let reg = Arc::new(MetricsRegistry::new("demo", COUNTERS, &[], &[], 1));
    let mut cfg = MetricsServerConfig::new("127.0.0.1:0".parse().unwrap());
    cfg.log_control = Some(Arc::clone(&ctrl));
    let mut server = MetricsServer::start(reg, cfg).expect("start metrics server");
    let addr = server.local_addr();

    let resp = http_request(
        addr,
        "GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"), "{resp}");
    assert!(resp.contains("demo_http_accept_errors_total 0\n"), "{resp}");
    assert!(
        parse_metric_value(&resp, "demo_log_dropped_events_total") > 0,
        "{resp}"
    );
    assert!(resp.contains("demo_log_write_errors_total 0\n"), "{resp}");
    assert!(resp.contains("demo_log_written_events_total "), "{resp}");

    server.shutdown();
    logger.shutdown();
}

#[test]
fn debug_endpoints_return_404_when_unset() {
    let reg = Arc::new(MetricsRegistry::new("demo", COUNTERS, &[], &[], 1));
    let server = MetricsServer::start(
        reg,
        MetricsServerConfig::new("127.0.0.1:0".parse().unwrap()),
    )
    .expect("start metrics server");
    let addr = server.local_addr();

    let lvl = http_request(
        addr,
        "GET /debug/log-level HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(lvl.starts_with("HTTP/1.1 404 Not Found\r\n"), "{lvl}");

    let logs = http_request(
        addr,
        "GET /debug/logs HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(logs.starts_with("HTTP/1.1 404 Not Found\r\n"), "{logs}");
}

#[test]
fn metrics_server_shares_offlane_runtime_and_validates_tls_pem_files() {
    let dir = tempfile::tempdir().unwrap();
    let cert_path = dir.path().join("cert.pem");
    let key_path = dir.path().join("key.pem");
    std::fs::write(&cert_path, b"not-a-pem").unwrap();
    std::fs::write(&key_path, b"not-a-key").unwrap();

    let mut cfg = MetricsServerConfig::new("127.0.0.1:0".parse().unwrap());
    assert!(cfg.set_tls_pem_files(&cert_path, &key_path, None).is_err());

    let mut offlane = morze_metrics::OffLaneRuntime::start("metrics-shared-test").unwrap();
    let reg = Arc::new(MetricsRegistry::new("demo", COUNTERS, &[], &[], 1));
    let mut cfg = MetricsServerConfig::new("127.0.0.1:0".parse().unwrap());
    cfg.runtime = Some(offlane.handle().clone());
    let mut server = MetricsServer::start(reg, cfg).expect("start metrics server");
    let addr = server.local_addr();

    let resp = http_request(
        addr,
        "GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"), "{resp}");
    assert!(resp.contains("demo_http_accept_errors_total 0\n"), "{resp}");

    server.shutdown();
    let still_alive = offlane.handle().block_on(offlane.spawn(async { 7u32 })).unwrap();
    assert_eq!(still_alive, 7);
    offlane.shutdown();
}
