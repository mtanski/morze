//! Microbenchmark for `morze-ec` (`RsCodec` encode and 1-shard / 2-shard reconstruct).
//!
//! Run with:
//! ```text
//! ./scripts/capped.sh -m 4G -- cargo run --release --manifest-path blocks/ec/Cargo.toml --example ec_bench
//! ```

use std::time::Instant;

use morze_ec::{EcCodec, RsCodec};

const STRIPE_BYTES: usize = 4 * 1024 * 1024;
const WARMUP_ITERS: usize = 5;
const MEASURE_ITERS: usize = 50;

fn fill_pattern(seed: usize, len: usize) -> Vec<u8> {
    let mut buf = vec![0u8; len];
    let mut x = (seed as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ 0x517c_c1b7_2722_0a95;
    for b in &mut buf {
        x = x
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        *b = (x >> 33) as u8;
    }
    buf
}

fn bench_scheme(k: u8, m: u8) {
    let codec = RsCodec::new(k, m).expect("valid RS params");
    let ku = k as usize;
    let mu = m as usize;
    let shard_len = STRIPE_BYTES / ku;
    let actual_data_bytes = shard_len * ku;

    let data: Vec<Vec<u8>> = (0..ku).map(|i| fill_pattern(i + 1, shard_len)).collect();
    let data_refs: Vec<&[u8]> = data.iter().map(Vec::as_slice).collect();
    let mut parity: Vec<Vec<u8>> = (0..mu).map(|_| vec![0u8; shard_len]).collect();

    // Encode benchmark.
    for _ in 0..WARMUP_ITERS {
        let mut p_refs: Vec<&mut [u8]> = parity.iter_mut().map(Vec::as_mut_slice).collect();
        codec.encode(&data_refs, &mut p_refs).expect("encode");
    }
    let start = Instant::now();
    for _ in 0..MEASURE_ITERS {
        let mut p_refs: Vec<&mut [u8]> = parity.iter_mut().map(Vec::as_mut_slice).collect();
        codec.encode(&data_refs, &mut p_refs).expect("encode");
    }
    let encode_secs = start.elapsed().as_secs_f64();
    let encode_gbps = (actual_data_bytes * MEASURE_ITERS) as f64 / encode_secs / 1e9;

    // Reference full shard set for reconstruct benchmarks.
    let full: Vec<Vec<u8>> = data.iter().chain(parity.iter()).cloned().collect();

    // 1-shard reconstruct benchmark (missing data shard 0).
    let mut r1_secs = 0.0f64;
    for iter in 0..(WARMUP_ITERS + MEASURE_ITERS) {
        let mut shards: Vec<Option<Vec<u8>>> = full.iter().cloned().map(Some).collect();
        shards[0] = None;
        let t0 = Instant::now();
        codec.reconstruct(&mut shards).expect("reconstruct 1");
        if iter >= WARMUP_ITERS {
            r1_secs += t0.elapsed().as_secs_f64();
        }
        assert!(shards[0].is_some());
    }
    let r1_gbps = (actual_data_bytes * MEASURE_ITERS) as f64 / r1_secs / 1e9;

    // 2-shard reconstruct benchmark (missing data shards 0 and 1).
    let mut r2_secs = 0.0f64;
    for iter in 0..(WARMUP_ITERS + MEASURE_ITERS) {
        let mut shards: Vec<Option<Vec<u8>>> = full.iter().cloned().map(Some).collect();
        shards[0] = None;
        shards[1] = None;
        let t0 = Instant::now();
        codec.reconstruct(&mut shards).expect("reconstruct 2");
        if iter >= WARMUP_ITERS {
            r2_secs += t0.elapsed().as_secs_f64();
        }
        assert!(shards[0].is_some() && shards[1].is_some());
    }
    let r2_gbps = (actual_data_bytes * MEASURE_ITERS) as f64 / r2_secs / 1e9;

    println!(
        "RS({k:2},{m})  shard={:7} B  encode={:6.2} GB/s  reconstruct-1={:6.2} GB/s  reconstruct-2={:6.2} GB/s",
        shard_len, encode_gbps, r1_gbps, r2_gbps
    );
}

fn main() {
    let backend = "isal";
    println!(
        "morze-ec bench: backend={backend}, stripe={} MiB, iters={MEASURE_ITERS}",
        STRIPE_BYTES / (1024 * 1024)
    );
    bench_scheme(5, 2);
    bench_scheme(10, 3);
    bench_scheme(32, 4);
}
