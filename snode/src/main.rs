//! snode daemon: reactor (io_uring) :: UDP/AF_XDP :: shinkansen.
//!
//! Unified single-lane and multi-lane startup (`--lanes K`, `K >= 1`).
//! Backends:
//!   --mem              in-memory store (MemFs)
//!   --dir <path>       directory-backed store (TestFs, requires --lanes 1)
//!   --device <path>    sharded fixed-unit MZEX extent store (ExtentFs, --lanes K)
//!
//! Stdout emits two machine-readable lines: `ready {...}` at startup (after
//! every lane has attached) and `stats {...}` at shutdown. Human diagnostics
//! go to stderr. SIGINT/SIGTERM trigger graceful shutdown; SIGUSR1 dumps the
//! trace ring to stderr when `--trace` is active.

#[cfg(feature = "jemalloc")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

mod main_cli;
mod main_obs;
mod main_runtime;

use std::io::Write as _;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use clap::Parser;
use snode::{SNODE_GAUGE_LANES, SNODE_GAUGE_READY};

use main_cli::{resolve_cli, Cli};
use main_obs::{dump_trace_on_shutdown, dump_trace_stderr, install_signal_handlers, Observability};
use main_runtime::{
    setup_backend, shutdown_flush_and_sync, spawn_all_lanes, sum_io_counters, ReadyLine, StatsLine,
};

fn main() {
    let stop = Arc::new(AtomicBool::new(false));
    let dump = Arc::new(AtomicBool::new(false));
    install_signal_handlers(&stop, &dump);

    let cli = Cli::parse();
    let cfg = match resolve_cli(cli) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("snode: {e}");
            std::process::exit(2);
        }
    };

    let mut obs = match Observability::start(&cfg) {
        Ok(o) => o,
        Err(e) => {
            eprintln!("snode: {e}");
            std::process::exit(2);
        }
    };

    let backend = match setup_backend(&cfg) {
        Ok(b) => b,
        Err((code, msg)) => {
            eprintln!("snode: {msg}");
            obs.shutdown("snode backend setup failed");
            std::process::exit(code);
        }
    };
    let _dev_lock = backend._dev_lock;
    let mgr_opt = backend.mgr;
    let shutdown_fses = backend.fses.clone();
    let counters_at_start = sum_io_counters(&shutdown_fses);
    let started = std::time::Instant::now();
    let shared_epoch = Arc::new(AtomicU64::new(cfg.map_epoch));

    let (bound, mtu, lanes, rdma_caps) =
        match spawn_all_lanes(&cfg, backend.fses, &mut obs, &stop, &shared_epoch) {
            Ok(v) => v,
            Err(e) => {
                eprintln!("snode: {e}");
                stop.store(true, Ordering::Release);
                obs.shutdown("snode lane spawn failed");
                std::process::exit(1);
            }
        };

    // Wait for every spawned lane to finish attaching before advertising ready.
    let mut failed = false;
    for (lane_id, lane) in lanes.iter().enumerate() {
        if let Err(e) = lane.wait_until_attached() {
            eprintln!("snode: lane {lane_id} failed to attach: {e}");
            failed = true;
        }
    }
    if failed {
        stop.store(true, Ordering::Release);
        for (lane_id, lane) in lanes.into_iter().enumerate() {
            if lane.handle.join().is_err() {
                eprintln!("snode: lane {lane_id} thread panicked during startup abort");
            }
        }
        drop(shutdown_fses);
        drop(mgr_opt);
        obs.shutdown("snode startup attach failed");
        std::process::exit(1);
    }

    if cfg.map_epoch != snode::cluster_caps::FENCE_UNINITIALIZED {
        obs.mark_ready(cfg.lanes, "snode started");
    } else {
        obs.registry.store_gauge(0, SNODE_GAUGE_READY, 0);
        obs.registry
            .store_gauge(0, SNODE_GAUGE_LANES, cfg.lanes as u64);
        obs.registry.set_ready(false);
    }
    let cnode_ctrl_handle = cfg.cnode_anchor.clone().and_then(|anchor| {
        snode::cnode_ctrl::spawn_cnode_ctrl(snode::cnode_ctrl::CnodeCtrlConfig {
            anchor,
            node_id: cfg.node_id,
            rack: cfg.rack.clone(),
            bind_ip: cfg.bind_ip.to_string(),
            udp_port: bound.port(),
            lanes: cfg.lanes,
            real_caps: backend.real_caps,
            shared_epoch: Arc::clone(&shared_epoch),
            rdma_caps,
            registry: Arc::clone(&obs.registry),
            stop: Arc::clone(&stop),
        })
        .map_err(|e| eprintln!("snode: failed to spawn cnode control thread: {e}"))
        .ok()
    });
    let ready = ReadyLine {
        bind: &bound.to_string(),
        backend: backend.name,
        flush: cfg.flush_label,
        lanes: cfg.lanes,
        mtu,
        verify_read_crc: cfg.verify_on_read,
        map_epoch: cfg.map_epoch,
        pid: std::process::id(),
    };
    let ready_json =
        serde_json::to_string(&ready).unwrap_or_else(|e| format!("{{\"error\":\"{e}\"}}"));
    println!("ready {ready_json}");
    let _ = std::io::stdout().flush();

    // Supervise lanes: exit non-zero if any lane exits unexpectedly while serving.
    let mut lane_died = false;
    while !stop.load(Ordering::Relaxed) {
        for (lane_id, lane) in lanes.iter().enumerate() {
            if lane.is_finished() && !stop.load(Ordering::Relaxed) {
                eprintln!(
                    "snode: lane {lane_id} exited unexpectedly while serving; initiating shutdown"
                );
                stop.store(true, Ordering::Release);
                lane_died = true;
                break;
            }
        }
        if stop.load(Ordering::Relaxed) {
            break;
        }
        if dump.swap(false, Ordering::Relaxed) && cfg.trace {
            for lane_id in 0..cfg.lanes {
                if let Some(t) = obs.trace_ring(lane_id) {
                    dump_trace_stderr(&t);
                }
            }
        }
        obs.update_uptime();
        std::thread::sleep(std::time::Duration::from_millis(20));
    }

    let mut total_stalls = 0u64;
    let mut total_busy_ns = 0u64;
    let mut total_idle_ns = 0u64;
    let mut total_rounds_work = 0u64;
    let mut total_rounds_idle = 0u64;
    let mut total_rx_errors = 0u64;
    let mut total_tx_failed = 0u64;
    let mut first_census = String::new();
    let mut exit_failed = lane_died;

    for (lane_id, lane) in lanes.into_iter().enumerate() {
        let census_lock = Arc::clone(&lane.census);
        let outcome_lock = Arc::clone(&lane.outcome);
        let stalls = lane.stalls.load(Ordering::Relaxed);
        let busy_ns = lane.busy_ns.load(Ordering::Relaxed);
        let idle_ns = lane.idle_ns.load(Ordering::Relaxed);
        let rounds_work = lane.rounds_with_work.load(Ordering::Relaxed);
        let rounds_idle = lane.rounds_idle.load(Ordering::Relaxed);
        let rx_errors = lane.rx_errors.load(Ordering::Relaxed);
        let tx_failed = lane.tx_failed.load(Ordering::Relaxed);
        if lane.handle.join().is_err() {
            eprintln!("snode: lane {lane_id} thread panicked");
            exit_failed = true;
        }
        if cfg.trace {
            if let Some(t) = obs.trace_ring(lane_id) {
                dump_trace_on_shutdown(&t);
            }
        }
        let c = census_lock.get().cloned().unwrap_or_default();
        if first_census.is_empty() && !c.is_empty() {
            first_census = c;
        }
        total_stalls = total_stalls.saturating_add(stalls);
        total_busy_ns = total_busy_ns.saturating_add(busy_ns);
        total_idle_ns = total_idle_ns.saturating_add(idle_ns);
        total_rounds_work = total_rounds_work.saturating_add(rounds_work);
        total_rounds_idle = total_rounds_idle.saturating_add(rounds_idle);
        total_rx_errors = total_rx_errors.saturating_add(rx_errors);
        total_tx_failed = total_tx_failed.saturating_add(tx_failed);
        if let Some(Err(e)) = outcome_lock.get() {
            eprintln!("snode: lane {lane_id} shutdown failed: {e}");
            exit_failed = true;
        }
    }

    let any_attached = shutdown_fses.iter().any(|fs| fs.lane_attached());
    let ring_mode = if any_attached { "lane" } else { "owned" };
    if first_census.is_empty() {
        if let Some(fs) = shutdown_fses.first() {
            first_census = fs.io_enters_json();
        }
    }

    for (lane_id, fs) in shutdown_fses.iter().enumerate() {
        let was_attached = fs.lane_attached();
        if let Err(e) = fs.detach_lane() {
            if was_attached {
                eprintln!("snode: lane {lane_id} detach_lane failed: {e}");
                exit_failed = true;
            }
        }
        if let Err(e) = shutdown_flush_and_sync(fs.as_ref()) {
            eprintln!("snode: lane {lane_id} flush/sync_all failed: {e}");
            exit_failed = true;
        }
    }

    let now_counters = sum_io_counters(&shutdown_fses);
    let mut puts = 0u64;
    let mut put_bytes = 0u64;
    let mut gets = 0u64;
    let mut get_bytes = 0u64;
    let mut attached_refusals = 0u64;
    for fs in &shutdown_fses {
        let (p, pb, g, gb) = fs.payload_counters();
        puts = puts.saturating_add(p);
        put_bytes = put_bytes.saturating_add(pb);
        gets = gets.saturating_add(g);
        get_bytes = get_bytes.saturating_add(gb);
        attached_refusals = attached_refusals.saturating_add(fs.attached_refusals());
    }
    let ops = gets + puts;
    let lane_busy_us_per_op = if ops > 0 {
        total_busy_ns as f64 / 1000.0 / ops as f64
    } else {
        0.0
    };
    let acc_total = total_busy_ns + total_idle_ns;
    let lane_idle_pct = if acc_total > 0 {
        100.0 * total_idle_ns as f64 / acc_total as f64
    } else {
        0.0
    };
    let io_enters = if first_census.is_empty() {
        None
    } else {
        serde_json::from_str::<serde_json::Value>(&first_census).ok()
    };
    let stats = StatsLine {
        backend: backend.name,
        ring: ring_mode,
        lanes: cfg.lanes,
        puts,
        put_bytes,
        gets,
        get_bytes,
        dev_writes: now_counters
            .dev_writes
            .saturating_sub(counters_at_start.dev_writes),
        dev_write_bytes: now_counters
            .dev_write_bytes
            .saturating_sub(counters_at_start.dev_write_bytes),
        dev_reads: now_counters
            .dev_reads
            .saturating_sub(counters_at_start.dev_reads),
        dev_read_bytes: now_counters
            .dev_read_bytes
            .saturating_sub(counters_at_start.dev_read_bytes),
        dev_syncs: now_counters
            .dev_syncs
            .saturating_sub(counters_at_start.dev_syncs),
        attached_refusals,
        stalls: total_stalls,
        uptime_ms: (started.elapsed().as_secs_f64() * 1000.0 * 1000.0).round() / 1000.0,
        lane_busy_us_per_op: (lane_busy_us_per_op * 1000.0).round() / 1000.0,
        lane_idle_pct: (lane_idle_pct * 100.0).round() / 100.0,
        rounds_with_work: total_rounds_work,
        rounds_idle: total_rounds_idle,
        rx_errors: total_rx_errors,
        tx_failed: total_tx_failed,
        io_enters,
    };
    let stats_json =
        serde_json::to_string(&stats).unwrap_or_else(|e| format!("{{\"error\":\"{e}\"}}"));
    println!("stats {stats_json}");
    let _ = std::io::stdout().flush();

    drop(shutdown_fses);
    drop(mgr_opt);
    if let Some(h) = cnode_ctrl_handle {
        let _ = h.join();
    }
    if exit_failed {
        obs.shutdown("snode stopped with errors");
        std::process::exit(1);
    }
    obs.shutdown("snode stopped");
    eprintln!("stopped");
}

#[cfg(test)]
mod tests {
    use super::*;
    use diskio::FlushPolicy;
    use main_cli::{BearerKind, ResolvedConfig, SelectedBackend};
    use main_runtime::ConfiguredMtu;
    use shinkansen::bearer::{Bearer, Capabilities};

    fn args(flags: &[&str]) -> Vec<String> {
        let mut v = vec!["snode".to_string()];
        v.extend(flags.iter().map(|s| s.to_string()));
        v
    }

    fn parse(flags: &[&str]) -> Result<ResolvedConfig, String> {
        let cli = Cli::try_parse_from(args(flags)).map_err(|e| e.to_string())?;
        resolve_cli(cli)
    }

    #[test]
    fn removed_flags_are_rejected() {
        for flag in ["--shared-hdd", "--device-mode"] {
            assert!(
                parse(&["--mem", flag, "x"]).is_err(),
                "{flag} must be rejected"
            );
        }
    }

    #[test]
    fn rdma_flags_parse_and_validate() {
        let cfg = parse(&["--mem", "--rdma-dev", "mlx5_0"]).unwrap();
        assert_eq!(
            (
                cfg.rdma_dev.as_deref(),
                cfg.rdma_gid_index,
                cfg.rdma_port,
                cfg.rdma_netdev.as_deref()
            ),
            (Some("mlx5_0"), None, 1, None)
        );
        let cfg = parse(&[
            "--mem",
            "--rdma-dev",
            "rxe0",
            "--rdma-gid-index",
            "3",
            "--rdma-port",
            "2",
            "--rdma-netdev",
            "eth0",
        ])
        .unwrap();
        assert_eq!(
            (
                cfg.rdma_dev.as_deref(),
                cfg.rdma_gid_index,
                cfg.rdma_port,
                cfg.rdma_netdev.as_deref()
            ),
            (Some("rxe0"), Some(3), 2, Some("eth0"))
        );
        for bad in [
            &["--mem", "--rdma-dev", ""][..],
            &["--mem", "--rdma-gid-index", "3"],
            &["--mem", "--rdma-dev", "rxe0", "--rdma-port", "0"],
            &["--mem", "--rdma-port", "2"],
            &["--mem", "--rdma-dev", "rxe0", "--rdma-netdev", ""],
        ] {
            assert!(parse(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn backend_mutual_exclusion_and_dir_single_lane() {
        assert!(parse(&["--mem", "--device", "/tmp/a.img"]).is_err());
        assert!(parse(&["--mem", "--dir", "/tmp/d"]).is_err());
        assert!(parse(&["--dir", "/tmp/d", "--device", "/tmp/a.img"]).is_err());
        assert!(parse(&["--dir", "/tmp/d", "--lanes", "2"]).is_err());
        let cfg = parse(&["--dir", "/tmp/d", "--lanes", "1", "--device-flush", "durable"]).unwrap();
        assert!(matches!(cfg.backend, SelectedBackend::Dir(_)));
        assert_eq!(cfg.flush_label, "dir-unsynced");
        assert!(matches!(cfg.flush_policy, FlushPolicy::None));
    }

    #[test]
    fn verify_and_auth_flags_parse() {
        let cfg = parse(&["--mem", "--verify-on-read", "--auth-token", "secret"]).unwrap();
        assert!(cfg.verify_on_read);
        assert_eq!(cfg.auth_token.as_deref(), Some("secret"));

        let cfg = parse(&["--mem", "--verify-read-crc", "--http-bind", "127.0.0.1:0"]).unwrap();
        assert!(cfg.verify_on_read);
        assert!(cfg.metrics_bind.is_some());

        let cfg = parse(&["--mem", "--no-verify-read-crc"]).unwrap();
        assert!(!cfg.verify_on_read);
    }

    #[test]
    fn mtu_and_bearer_validation() {
        assert_eq!(parse(&["--mem", "--mtu", "9000"]).unwrap().mtu, Some(9000));
        assert!(parse(&["--mem", "--mtu", "1279"]).is_err());
        assert!(parse(&["--mem", "--bearer", "afxdp"]).is_err());
        let cfg = parse(&["--mem", "--bearer", "afxdp", "--port", "9400"]).unwrap();
        assert_eq!(cfg.bearer, BearerKind::AfXdp);
    }

    #[test]
    fn configured_mtu_preserves_other_capabilities() {
        struct Fake;
        impl Bearer for Fake {
            type Peer = u32;
            fn capabilities(&self) -> Capabilities {
                Capabilities {
                    max_packet: 4096,
                    path_mtu: 9000,
                    multi_iovec_gso_seg_max: Some(9000),
                    zero_copy_recv: true,
                }
            }
            fn send(&mut self, bytes: &[u8], _peer: &u32) -> std::io::Result<usize> {
                Ok(bytes.len())
            }
            fn poll_recv(&mut self, _buf: &mut [u8]) -> std::io::Result<Option<(usize, u32)>> {
                Ok(None)
            }
            fn sent_packets(&self) -> usize {
                0
            }
            fn received_packets(&self) -> usize {
                0
            }
        }
        let wrapped = ConfiguredMtu {
            inner: Fake,
            mtu: 1500,
        };
        let caps = wrapped.capabilities();
        assert_eq!(caps.path_mtu, 1500);
        assert_eq!(caps.multi_iovec_gso_seg_max, Some(9000));
        assert!(caps.zero_copy_recv);
        assert_eq!(caps.max_packet, 4096);
    }

    #[test]
    fn standalone_extent_device_accepts_nonzero_pool_id() {
        let path = std::env::temp_dir().join(format!(
            "snode_standalone_pool_{}.img",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        let fmt = diskio::ExtentFormatConfig {
            device_class: diskio::DeviceClass::Nvme,
            shard_count: Some(1),
            alloc_unit_bytes: 64 * 1024,
            unit_count: 16,
            shard_meta_len: 1024 * 1024,
        };
        diskio::format_extent_store(&path, &fmt).expect("format");
        let cfg = parse(&["--device", path.to_str().unwrap(), "--lanes", "1"]).expect("parse");
        assert!(cfg.cnode_anchor.is_none());
        let backend = setup_backend(&cfg).expect("setup_backend");
        let fs = &backend.fses[0];
        let id = 42u128.to_le_bytes();
        let body = b"standalone-pool-payload";
        match fs.submit_pool_put(7, id, 0, body).expect("submit_pool_put") {
            snode::Submit::Done(Ok(())) => {}
            snode::Submit::Refused(code) => panic!("unexpectedly refused with code {code:#x}"),
            _other => panic!("unexpected submit outcome"),
        }
        match fs
            .submit_pool_get_range(7, id, 0, 1024)
            .expect("submit_pool_get_range")
        {
            snode::Submit::Done(Ok(Some(got))) => assert_eq!(&got[..], body),
            _other => panic!("unexpected get outcome"),
        }
        drop(backend);
        let _ = std::fs::remove_file(path);
    }
}
