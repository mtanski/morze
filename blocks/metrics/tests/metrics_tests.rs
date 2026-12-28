use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::{Arc, Mutex};

use morze_logging::{LogControl, LogFormat, LogLevel};
use morze_metrics::{
    bucket_for_us, GaugeAgg, GaugeDef, LocalHistogram, MetricDef, MetricsRegistry, MetricsServer,
    MetricsServerConfig, HISTOGRAM_BUCKETS, MAX_DEBUG_LOG_LIMIT,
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
    assert!(agg.contains("demo_op_latency_us_bucket{le=\"+Inf\"} 3\n"), "{agg}");
    assert!(!agg.contains("lane=\"0\""), "{agg}");

    let q_lane = http_request(
        addr,
        "GET /metrics?per_lane=1 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(q_lane.starts_with("HTTP/1.1 200 OK\r\n"), "{q_lane}");
    assert!(q_lane.contains("demo_ops_total{lane=\"0\"} 10\n"), "{q_lane}");
    assert!(q_lane.contains("demo_ops_total{lane=\"1\"} 25\n"), "{q_lane}");
    assert!(q_lane.contains("demo_op_latency_us_count{lane=\"0\"} 2\n"), "{q_lane}");
    assert!(q_lane.contains("demo_op_latency_us_count{lane=\"1\"} 1\n"), "{q_lane}");

    let lanes = http_request(
        addr,
        "GET /metrics/lanes HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(lanes.starts_with("HTTP/1.1 200 OK\r\n"), "{lanes}");
    assert!(lanes.contains("demo_errors_total{lane=\"0\"} 1\n"), "{lanes}");
    assert!(lanes.contains("demo_errors_total{lane=\"1\"} 0\n"), "{lanes}");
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
    assert!(not_ready.ends_with("\r\n\r\nnot ready\n"), "{not_ready}");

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

    let post_bad = http_request(
        addr,
        "POST /debug/log-level HTTP/1.1\r\nHost: localhost\r\nContent-Length: 5\r\nConnection: close\r\n\r\nbogus",
    );
    assert!(post_bad.starts_with("HTTP/1.1 400 Bad Request\r\n"), "{post_bad}");

    let bad_limit = http_request(
        addr,
        "GET /debug/logs?limit=abc HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(bad_limit.starts_with("HTTP/1.1 400 Bad Request\r\n"), "{bad_limit}");

    let bad_fmt = http_request(
        addr,
        "GET /debug/logs?format=xml HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(bad_fmt.starts_with("HTTP/1.1 400 Bad Request\r\n"), "{bad_fmt}");

    let zero_clamped = http_request(
        addr,
        "GET /debug/logs?limit=0 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(zero_clamped.starts_with("HTTP/1.1 200 OK\r\n"), "{zero_clamped}");
    assert!(zero_clamped.ends_with("\r\n\r\nlimit=1 fmt=kv\n"), "{zero_clamped}");

    let head_metrics = http_request(
        addr,
        "HEAD /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(head_metrics.starts_with("HTTP/1.1 200 OK\r\n"), "{head_metrics}");
    assert!(head_metrics.ends_with("\r\n\r\n"), "{head_metrics}");

    let clamped = http_request(
        addr,
        "GET /debug/logs?limit=99999&format=json HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(clamped.starts_with("HTTP/1.1 200 OK\r\n"), "{clamped}");
    assert!(
        clamped.contains(&format!("{{\"limit\":{MAX_DEBUG_LOG_LIMIT},\"fmt\":\"json\"}}\n")),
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
