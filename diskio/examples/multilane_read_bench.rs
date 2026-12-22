//! Read-only storage-only multi-lane scaling benchmark.
//!
//! Opens a backing file/device **read-only** with `K` pinned worker threads,
//! each owning its own `O_DIRECT` fd, `io_uring` ring, and `ReadFixed` buffer
//! pool (`diskio::BlockDevice`). Zero network, zero disk writes.
//!
//! Usage:
//!   cargo run --release --example multilane_read_bench -- \
//!       [--path <file>] [--block-size <bytes>] [--qd <depth>] \
//!       [--duration <secs>] [--lanes 1,2,4,8]

use std::collections::HashMap;
use std::env;
use std::path::PathBuf;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use diskio::device::{DevCompletion, ALIGN};
use diskio::{BlockDevice, DeviceConfig, FlushPolicy, IoMode};

const HIST_MAX_US: usize = 100_000; // 1 us buckets up to 100 ms

struct Config {
    path: PathBuf,
    block_size: usize,
    qd: usize,
    duration_secs: u64,
    lanes: Vec<usize>,
}

fn default_store_path() -> PathBuf {
    let home = env::var("HOME").unwrap_or_else(|_| ".".to_string());
    PathBuf::from(home).join("scratch/integration/read-store/lane-0.img")
}

fn parse_args() -> Config {
    let mut path = default_store_path();
    let mut block_size: usize = 4096;
    let mut qd: usize = 64;
    let mut duration_secs: u64 = 3;
    let mut lanes: Vec<usize> = vec![1, 2, 4, 8];

    let args: Vec<String> = env::args().collect();
    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--path" => {
                i += 1;
                path = PathBuf::from(&args[i]);
            }
            "--block-size" => {
                i += 1;
                block_size = args[i].parse().expect("invalid --block-size");
            }
            "--qd" => {
                i += 1;
                qd = args[i].parse().expect("invalid --qd");
            }
            "--duration" => {
                i += 1;
                duration_secs = args[i].parse().expect("invalid --duration");
            }
            "--lanes" => {
                i += 1;
                lanes = args[i]
                    .split(',')
                    .map(|s| s.parse::<usize>().expect("invalid lane count"))
                    .collect();
            }
            other => {
                eprintln!("unknown argument: {other}");
                std::process::exit(2);
            }
        }
        i += 1;
    }

    assert!(
        block_size > 0 && (block_size as u64).is_multiple_of(ALIGN),
        "block-size must be a positive multiple of {ALIGN}"
    );
    assert!(qd > 0, "qd must be > 0");
    assert!(duration_secs > 0, "duration must be > 0");

    Config {
        path,
        block_size,
        qd,
        duration_secs,
        lanes,
    }
}

/// Fast per-thread xorshift64 PRNG (zero locks, zero atomics).
struct XorShift64(u64);

impl XorShift64 {
    fn new(seed: u64) -> Self {
        Self(if seed == 0 { 0x9e37_79b9_7f4a_7c15 } else { seed })
    }

    #[inline]
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
}

/// Best-effort pin of the current thread to logical CPU `cpu`.
#[cfg(target_os = "linux")]
fn pin_to_cpu(cpu: usize) {
    #[repr(C)]
    struct CpuSet {
        bits: [u64; 16], // 1024 CPUs
    }
    extern "C" {
        fn sched_setaffinity(pid: i32, cpusetsize: usize, mask: *const CpuSet) -> i32;
    }
    let mut set = CpuSet { bits: [0; 16] };
    let idx = cpu / 64;
    if idx < set.bits.len() {
        set.bits[idx] |= 1u64 << (cpu % 64);
        unsafe {
            let _ = sched_setaffinity(0, std::mem::size_of::<CpuSet>(), &set);
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn pin_to_cpu(_cpu: usize) {}

struct WorkerResult {
    ops: u64,
    bytes: u64,
    elapsed: Duration,
    hist: Vec<u64>,
    read_fixed_ops: u64,
    fallback_ops: u64,
}

fn run_worker(
    lane_id: usize,
    cpu_count: usize,
    path: PathBuf,
    block_size: usize,
    qd: usize,
    duration: Duration,
    barrier: Arc<Barrier>,
) -> WorkerResult {
    if cpu_count > 0 {
        pin_to_cpu(lane_id % cpu_count);
    }

    let cfg = DeviceConfig {
        path,
        mode: IoMode::Direct,
        read_only: true,
        create_bytes: None,
        nsid: 1,
        flush_policy: FlushPolicy::Delayed { max_ms: 50 },
    };
    let dev = BlockDevice::open(&cfg).expect("open read-only BlockDevice failed");
    let dev_size = dev.size();
    assert!(
        dev_size >= block_size as u64,
        "device size {dev_size} < block size {block_size}"
    );
    let num_blocks = dev_size / block_size as u64;

    let mut rng = XorShift64::new(0x1234_5678_9abc_def0 ^ ((lane_id as u64 + 1) * 0x9e37_79b9));
    let mut inflight: HashMap<u64, Instant> = HashMap::with_capacity(qd * 2);
    let mut completions: Vec<DevCompletion> = Vec::with_capacity(qd * 2);
    let mut hist = vec![0u64; HIST_MAX_US + 1];
    let mut ops: u64 = 0;

    barrier.wait();
    let start = Instant::now();
    let deadline = start + duration;

    // Prime the queue.
    while inflight.len() < qd {
        let blk = rng.next_u64() % num_blocks;
        let offset = blk * block_size as u64;
        match dev.submit_read_auto(offset, block_size, None) {
            Ok(tok) => {
                inflight.insert(tok, Instant::now());
            }
            Err((e, _)) if e.kind() == std::io::ErrorKind::WouldBlock => break,
            Err((e, _)) => panic!("lane {lane_id}: submit_read_auto failed: {e}"),
        }
    }
    dev.submit_pending_now();

    loop {
        completions.clear();
        dev.poll_completions_into(&mut completions);

        if completions.is_empty() {
            if inflight.is_empty() {
                break;
            }
            let waited = dev.wait_completions().expect("wait_completions failed");
            completions.extend(waited);
        }

        let now = Instant::now();
        for c in completions.drain(..) {
            let tok = c.token();
            let sent = inflight.remove(&tok).expect("unknown completion token");
            let lat_us = now.duration_since(sent).as_micros() as usize;
            hist[lat_us.min(HIST_MAX_US)] += 1;
            match c {
                DevCompletion::ReadFixed { result, .. } => {
                    let lease = result.expect("ReadFixed failed");
                    drop(lease);
                }
                DevCompletion::Read { result, .. } => {
                    let buf = result.expect("Read failed");
                    drop(buf);
                }
                other => panic!("unexpected completion: {other:?}"),
            }
            ops += 1;
        }

        if now < deadline {
            while inflight.len() < qd {
                let blk = rng.next_u64() % num_blocks;
                let offset = blk * block_size as u64;
                match dev.submit_read_auto(offset, block_size, None) {
                    Ok(tok) => {
                        inflight.insert(tok, Instant::now());
                    }
                    Err((e, _)) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                    Err((e, _)) => panic!("lane {lane_id}: submit_read_auto failed: {e}"),
                }
            }
            dev.submit_pending_now();
        } else if inflight.is_empty() {
            break;
        }
    }

    let elapsed = start.elapsed();
    WorkerResult {
        ops,
        bytes: ops * block_size as u64,
        elapsed,
        hist,
        read_fixed_ops: dev.read_fixed_ops(),
        fallback_ops: dev.read_fixed_fallback_ops(),
    }
}

fn percentile_us(hist: &[u64], pct: f64) -> usize {
    let total: u64 = hist.iter().sum();
    if total == 0 {
        return 0;
    }
    let target = ((total as f64) * pct).ceil() as u64;
    let mut seen = 0u64;
    for (bucket, &count) in hist.iter().enumerate() {
        seen += count;
        if seen >= target {
            return bucket;
        }
    }
    hist.len() - 1
}

fn main() {
    let cfg = parse_args();
    let cpu_count = thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);

    println!(
        "multilane_read_bench: path={} block_size={} qd={} duration={}s cpus={}",
        cfg.path.display(),
        cfg.block_size,
        cfg.qd,
        cfg.duration_secs,
        cpu_count
    );
    println!(
        "{:>4} {:>12} {:>10} {:>9} {:>10} {:>12} {:>10}",
        "K", "IOPS", "GB/s", "scaling", "p99_us", "read_fixed", "fallback"
    );

    let mut base_iops: Option<f64> = None;

    for &k in &cfg.lanes {
        let barrier = Arc::new(Barrier::new(k));
        let duration = Duration::from_secs(cfg.duration_secs);
        let mut handles = Vec::with_capacity(k);

        for lane_id in 0..k {
            let path = cfg.path.clone();
            let barrier = Arc::clone(&barrier);
            let bs = cfg.block_size;
            let qd = cfg.qd;
            handles.push(thread::spawn(move || {
                run_worker(lane_id, cpu_count, path, bs, qd, duration, barrier)
            }));
        }

        let mut total_ops: u64 = 0;
        let mut total_bytes: u64 = 0;
        let mut max_elapsed = Duration::ZERO;
        let mut merged_hist = vec![0u64; HIST_MAX_US + 1];
        let mut total_fixed: u64 = 0;
        let mut total_fallback: u64 = 0;

        for h in handles {
            let r = h.join().expect("worker panicked");
            total_ops += r.ops;
            total_bytes += r.bytes;
            if r.elapsed > max_elapsed {
                max_elapsed = r.elapsed;
            }
            for (dst, src) in merged_hist.iter_mut().zip(r.hist.iter()) {
                *dst += *src;
            }
            total_fixed += r.read_fixed_ops;
            total_fallback += r.fallback_ops;
        }

        let secs = max_elapsed.as_secs_f64();
        let iops = total_ops as f64 / secs;
        let gbps = (total_bytes as f64 / 1e9) / secs;
        let base = *base_iops.get_or_insert(iops);
        let scaling = iops / base;
        let p99_us = percentile_us(&merged_hist, 0.99);

        println!(
            "{:>4} {:>12.0} {:>10.3} {:>8.2}x {:>10} {:>12} {:>10}",
            k, iops, gbps, scaling, p99_us, total_fixed, total_fallback
        );
    }
}
