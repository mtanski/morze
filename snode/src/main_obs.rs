//! Signal handling, metrics server, structured logging, and trace-ring helpers for `snode`.

use std::env;
use std::io::Write as _;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use morze_logging::{
    LaneLogger, LogFormat, LogLevel, LogOutput, LoggerConfig, LoggerSystem, TAG_LIFECYCLE,
};
use morze_metrics::{MetricsRegistry, MetricsServer, MetricsServerConfig, OffLaneRuntime};
use reactor::unix_now_ms as now_ms;
use shinkansen::reactor::trace::{Ev, TraceRing};
use snode::{
    SNODE_COUNTER_DEFS, SNODE_GAUGE_DEFS, SNODE_GAUGE_LANES, SNODE_GAUGE_READY,
    SNODE_GAUGE_UPTIME_S,
};

use crate::main_cli::ResolvedConfig;

pub(crate) fn install_signal_handlers(stop: &Arc<AtomicBool>, dump: &Arc<AtomicBool>) {
    for sig in [signal_hook::consts::SIGINT, signal_hook::consts::SIGTERM] {
        if let Err(e) = signal_hook::flag::register(sig, Arc::clone(stop)) {
            eprintln!("snode: cannot install signal handler for signal {sig}: {e}");
            std::process::exit(1);
        }
    }
    if let Err(e) = signal_hook::flag::register(signal_hook::consts::SIGUSR1, Arc::clone(dump)) {
        eprintln!("snode: cannot install signal handler for SIGUSR1: {e}");
        std::process::exit(1);
    }
}

pub(crate) struct Observability {
    pub(crate) registry: Arc<MetricsRegistry>,
    offlane: Option<OffLaneRuntime>,
    metrics_server: Option<MetricsServer>,
    lifecycle_log: Option<LaneLogger>,
    lane_loggers: Vec<Option<LaneLogger>>,
    trace_rings: Vec<Arc<TraceRing>>,
    logger: Option<Arc<LoggerSystem>>,
    started: std::time::Instant,
}

impl Observability {
    pub(crate) fn start(cfg: &ResolvedConfig) -> Result<Self, String> {
        let lane_count = cfg.lanes.max(1);
        let parsed_level = LogLevel::parse_level(&cfg.log_level).ok_or_else(|| {
            format!(
                "invalid --log-level {:?}: expected off|error|warn|info|debug|trace",
                cfg.log_level
            )
        })?;
        let log_output = match &cfg.log_file {
            Some(path) => LogOutput::File(path.clone()),
            None => LogOutput::Stderr,
        };
        let (logger_sys, mut all_loggers) = LoggerSystem::start(LoggerConfig {
            num_lanes: lane_count + 1,
            level: parsed_level,
            format: cfg.log_format,
            output: log_output,
            ..LoggerConfig::default()
        })
        .map_err(|e| format!("failed to start logger: {e}"))?;
        let logger = Arc::new(logger_sys);
        let lifecycle_log = all_loggers
            .pop()
            .ok_or_else(|| "failed to start logger: missing lifecycle logger".to_string())?;
        let lane_loggers: Vec<Option<LaneLogger>> = all_loggers.into_iter().map(Some).collect();

        let trace_rings: Vec<Arc<TraceRing>> = if cfg.trace {
            (0..lane_count).map(build_trace_ring).collect()
        } else if cfg.metrics_bind.is_some() {
            (0..lane_count)
                .map(|lane_id| Arc::new(TraceRing::new(lane_id as u8, 12)))
                .collect()
        } else {
            Vec::new()
        };

        let registry = Arc::new(MetricsRegistry::new(
            "snode",
            SNODE_COUNTER_DEFS,
            SNODE_GAUGE_DEFS,
            &[],
            lane_count,
        ));
        let (offlane, metrics_server) = if let Some(mbind) = cfg.metrics_bind {
            let offlane = OffLaneRuntime::start("snode-offlane")
                .map_err(|e| format!("failed to start off-lane runtime: {e}"))?;
            let log_for_dump = Arc::clone(&logger);
            let rings_for_dump = trace_rings.clone();
            let mut mcfg = MetricsServerConfig::new(mbind);
            mcfg.default_per_lane = cfg.metrics_per_lane;
            mcfg.debug_auth_token = cfg.auth_token.clone();
            mcfg.log_control = Some(logger.control());
            mcfg.runtime = Some(offlane.handle().clone());
            if let (Some(cert), Some(key)) = (&cfg.http_tls_cert, &cfg.http_tls_key) {
                mcfg.set_tls_pem_files(cert, key, cfg.http_tls_client_ca.as_deref())
                    .map_err(|e| format!("failed to configure metrics server TLS: {e}"))?;
            }
            mcfg.debug_logs_fn = Some(Arc::new(move |limit: usize, format: LogFormat| {
                log_for_dump.dump_flight_recorder(limit, format)
            }));
            mcfg.debug_trace_fn = Some(Arc::new(move |limit: usize| {
                snode::format_trace_rings(&rings_for_dump, limit)
            }));
            let srv = MetricsServer::start(Arc::clone(&registry), mcfg)
                .map_err(|e| format!("failed to start metrics server on {mbind}: {e}"))?;
            (Some(offlane), Some(srv))
        } else {
            (None, None)
        };

        Ok(Self {
            registry,
            offlane,
            metrics_server,
            lifecycle_log: Some(lifecycle_log),
            lane_loggers,
            trace_rings,
            logger: Some(logger),
            started: std::time::Instant::now(),
        })
    }

    pub(crate) fn lane_writer(&self, lane_id: usize) -> morze_metrics::LaneMetricsWriter {
        self.registry.lane_writer(lane_id)
    }

    pub(crate) fn take_lane_logger(&mut self, lane_id: usize) -> Option<LaneLogger> {
        self.lane_loggers.get_mut(lane_id).and_then(Option::take)
    }

    pub(crate) fn trace_ring(&self, lane_id: usize) -> Option<Arc<TraceRing>> {
        self.trace_rings.get(lane_id).cloned()
    }

    pub(crate) fn mark_ready(&mut self, lanes: usize, msg: &str) {
        self.registry.store_gauge(0, SNODE_GAUGE_READY, 1);
        self.registry
            .store_gauge(0, SNODE_GAUGE_LANES, lanes as u64);
        self.registry
            .store_gauge(0, SNODE_GAUGE_UPTIME_S, self.started.elapsed().as_secs());
        self.registry.set_ready(true);
        if let Some(log) = self.lifecycle_log.as_mut() {
            log.info(now_ms().saturating_mul(1000), TAG_LIFECYCLE, 0, 0, 0, 0, msg);
        }
    }

    pub(crate) fn update_uptime(&self) {
        self.registry
            .store_gauge(0, SNODE_GAUGE_UPTIME_S, self.started.elapsed().as_secs());
    }

    pub(crate) fn shutdown(&mut self, msg: &str) {
        self.registry.set_ready(false);
        self.registry.store_gauge(0, SNODE_GAUGE_READY, 0);
        self.registry
            .store_gauge(0, SNODE_GAUGE_UPTIME_S, self.started.elapsed().as_secs());
        if let Some(log) = self.lifecycle_log.as_mut() {
            log.info(now_ms().saturating_mul(1000), TAG_LIFECYCLE, 0, 0, 0, 0, msg);
        }
        self.lifecycle_log.take();
        self.lane_loggers.clear();
        if let Some(mut msrv) = self.metrics_server.take() {
            msrv.shutdown();
        }
        if let Some(mut offlane) = self.offlane.take() {
            offlane.shutdown();
        }
        if let Some(logger) = self.logger.take() {
            if let Ok(mut sys) = Arc::try_unwrap(logger) {
                sys.shutdown();
            }
        }
    }
}

fn build_trace_ring(lane_id: usize) -> Arc<TraceRing> {
    let pow2: u32 = match env::var("SNODE_TRACE_POW2") {
        Ok(v) => match v.trim().parse() {
            Ok(p) => p,
            Err(_) => {
                eprintln!("snode: bad SNODE_TRACE_POW2 {v:?}: not a number");
                std::process::exit(2);
            }
        },
        Err(_) => 16,
    };
    if !(8..=24).contains(&pow2) {
        eprintln!("snode: SNODE_TRACE_POW2 must be 8..=24, got {pow2}");
        std::process::exit(2);
    }
    let ring = Arc::new(TraceRing::new(lane_id as u8, pow2));
    ring.set_level(Ev::Op as u8);
    if let Ok(hex) = env::var("SNODE_TRACE_RID") {
        let h = hex.trim();
        if h.len() != 16 || !h.bytes().all(|c| c.is_ascii_hexdigit()) {
            eprintln!("snode: bad SNODE_TRACE_RID {hex:?}: want 16 hex chars");
            std::process::exit(2);
        }
        let mut bytes = [0u8; 8];
        for (i, b) in bytes.iter_mut().enumerate() {
            let Ok(parsed) = u8::from_str_radix(&h[i * 2..i * 2 + 2], 16) else {
                eprintln!("snode: bad SNODE_TRACE_RID {hex:?}: want 16 hex chars");
                std::process::exit(2);
            };
            *b = parsed;
        }
        ring.set_scope(u64::MAX, u64::from_le_bytes(bytes));
    }
    ring
}

pub(crate) fn dump_trace_stderr(t: &TraceRing) {
    for (seq, r) in t.iter() {
        eprintln!("trace: {}", t.format(seq, r));
    }
}

pub(crate) fn dump_trace_on_shutdown(t: &TraceRing) {
    match env::var("SNODE_TRACE_DUMP") {
        Ok(path) => match std::fs::File::create(&path) {
            Ok(mut f) => {
                for (seq, r) in t.iter() {
                    let _ = writeln!(f, "trace: {}", t.format(seq, r));
                }
            }
            Err(e) => {
                eprintln!("snode: cannot write SNODE_TRACE_DUMP {path}: {e}");
                dump_trace_stderr(t);
            }
        },
        Err(_) => dump_trace_stderr(t),
    }
}
