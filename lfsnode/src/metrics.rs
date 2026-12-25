//! Lock-free per-lane metrics counters and optional Prometheus `/metrics` endpoint.
//!
//! Lane threads only perform `Ordering::Relaxed` atomic increments with zero
//! locks or allocations. The optional HTTP listener runs on a dedicated
//! background thread and scrapes the relaxed counters on demand.

use std::fmt::Write as _;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

/// Per-lane relaxed atomic counters.
#[derive(Debug, Default)]
pub struct LaneMetrics {
    pub ops_total: AtomicU64,
    pub reads_total: AtomicU64,
    pub writes_total: AtomicU64,
    pub group_commit_batches: AtomicU64,
    pub hot_cache_hits: AtomicU64,
    pub hot_cache_misses: AtomicU64,
    pub snode_retries: AtomicU64,
    pub overloaded_total: AtomicU64,
    pub splits_completed: AtomicU64,
    pub lsm_mirror_errors: AtomicU64,
}

impl LaneMetrics {
    pub fn new() -> Self {
        Self::default()
    }

    #[inline]
    pub fn inc_ops(&self) {
        self.ops_total.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub fn inc_reads(&self) {
        self.reads_total.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub fn inc_writes(&self) {
        self.writes_total.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub fn inc_group_commit_batches(&self) {
        self.group_commit_batches.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub fn inc_hot_cache_hits(&self) {
        self.hot_cache_hits.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub fn inc_hot_cache_misses(&self) {
        self.hot_cache_misses.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub fn inc_snode_retries(&self) {
        self.snode_retries.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub fn inc_overloaded(&self) {
        self.overloaded_total.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub fn inc_splits_completed(&self) {
        self.splits_completed.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub fn inc_lsm_mirror_errors(&self) {
        self.lsm_mirror_errors.fetch_add(1, Ordering::Relaxed);
    }
}

/// Shared registry holding one [`LaneMetrics`] per lane thread.
#[derive(Debug)]
pub struct MetricsRegistry {
    lanes: Vec<Arc<LaneMetrics>>,
}

impl MetricsRegistry {
    pub fn new(num_lanes: usize) -> Self {
        let count = num_lanes.max(1);
        let lanes = (0..count).map(|_| Arc::new(LaneMetrics::new())).collect();
        Self { lanes }
    }

    pub fn lane(&self, lane_id: usize) -> Arc<LaneMetrics> {
        Arc::clone(&self.lanes[lane_id])
    }

    pub fn lane_count(&self) -> usize {
        self.lanes.len()
    }

    /// Render all lane counters in Prometheus text exposition format.
    pub fn render_prometheus(&self) -> String {
        let mut out = String::with_capacity(1024);
        self.write_counter(
            &mut out,
            "lfsnode_ops_total",
            "Total filesystem metadata operations dispatched.",
            |m| m.ops_total.load(Ordering::Relaxed),
        );
        self.write_counter(
            &mut out,
            "lfsnode_reads_total",
            "Total read metadata operations dispatched.",
            |m| m.reads_total.load(Ordering::Relaxed),
        );
        self.write_counter(
            &mut out,
            "lfsnode_writes_total",
            "Total write metadata operations enqueued.",
            |m| m.writes_total.load(Ordering::Relaxed),
        );
        self.write_counter(
            &mut out,
            "lfsnode_group_commit_batches",
            "Total WAL group-commit batches submitted.",
            |m| m.group_commit_batches.load(Ordering::Relaxed),
        );
        self.write_counter(
            &mut out,
            "lfsnode_hot_cache_hits",
            "Total hot-cache lookup and stat hits.",
            |m| m.hot_cache_hits.load(Ordering::Relaxed),
        );
        self.write_counter(
            &mut out,
            "lfsnode_hot_cache_misses",
            "Total hot-cache lookup and stat misses.",
            |m| m.hot_cache_misses.load(Ordering::Relaxed),
        );
        self.write_counter(
            &mut out,
            "lfsnode_snode_retries",
            "Total WAL batch retries on new snode segments.",
            |m| m.snode_retries.load(Ordering::Relaxed),
        );
        self.write_counter(
            &mut out,
            "lfsnode_overloaded_total",
            "Total requests rejected with CODE_OVERLOADED.",
            |m| m.overloaded_total.load(Ordering::Relaxed),
        );
        self.write_counter(
            &mut out,
            "lfsnode_splits_completed",
            "Total shard subtree splits completed.",
            |m| m.splits_completed.load(Ordering::Relaxed),
        );
        self.write_counter(
            &mut out,
            "lfsnode_lsm_mirror_errors",
            "Total LSM mirror errors encountered during WAL commit.",
            |m| m.lsm_mirror_errors.load(Ordering::Relaxed),
        );
        out
    }

    fn write_counter<F>(&self, out: &mut String, name: &str, help: &str, get: F)
    where
        F: Fn(&LaneMetrics) -> u64,
    {
        let _ = writeln!(out, "# HELP {name} {help}");
        let _ = writeln!(out, "# TYPE {name} counter");
        for (lane_id, m) in self.lanes.iter().enumerate() {
            let val = get(m);
            let _ = writeln!(out, "{name}{{lane=\"{lane_id}\"}} {val}");
        }
    }
}

fn handle_http_conn(mut stream: TcpStream, registry: &MetricsRegistry) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(1)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(1)));
    let mut buf = [0u8; 1024];
    let n = match stream.read(&mut buf) {
        Ok(n) if n > 0 => n,
        _ => return,
    };
    let req = String::from_utf8_lossy(&buf[..n]);
    let first_line = req.lines().next().unwrap_or("");
    let path = first_line.split_whitespace().nth(1).unwrap_or("");

    let (status, content_type, body) = if path == "/metrics" || path.starts_with("/metrics?") {
        (
            "200 OK",
            "text/plain; version=0.0.4; charset=utf-8",
            registry.render_prometheus(),
        )
    } else {
        ("404 Not Found", "text/plain; charset=utf-8", "not found\n".to_string())
    };

    let resp = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(resp.as_bytes());
    let _ = stream.flush();
}

/// Spawn a minimal non-blocking HTTP `/metrics` listener thread.
pub fn spawn_metrics_http(
    bind: SocketAddr,
    registry: Arc<MetricsRegistry>,
    stop: Arc<AtomicBool>,
) -> io::Result<(SocketAddr, JoinHandle<()>)> {
    let listener = TcpListener::bind(bind)?;
    listener.set_nonblocking(true)?;
    let local_addr = listener.local_addr()?;

    let join = thread::Builder::new()
        .name("lfsnode-metrics".to_string())
        .spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let _ = stream.set_nonblocking(false);
                        handle_http_conn(stream, &registry);
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(25));
                    }
                    Err(_) => {
                        thread::sleep(Duration::from_millis(50));
                    }
                }
            }
        })?;

    Ok((local_addr, join))
}
