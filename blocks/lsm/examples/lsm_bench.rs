use std::time::Instant;

use morze_lsm::{
    BloomFilter, LsmConfig, LsmEngine, LsmGet, LsmScan, SstBuilder, ValueEntry,
    DEFAULT_BITS_PER_KEY,
};

fn main() {
    let n = 100_000usize;
    let keys: Vec<Vec<u8>> = (0..n).map(|i| format!("ns/obj/{:08}", i).into_bytes()).collect();
    let val = vec![0x42u8; 64];

    // 1. MemTable PUT / GET
    let config = LsmConfig {
        num_levels: 4,
        block_size: 16 * 1024,
        l0_compaction_trigger: 4,
        level_size_base_bytes: 16 * 1024 * 1024,
        level_size_multiplier: 4,
        target_sst_bytes: 8 * 1024 * 1024,
        max_cached_blocks: 1024,
        bits_per_key: DEFAULT_BITS_PER_KEY,
        ..LsmConfig::default()
    };
    let mut engine = LsmEngine::new(config.clone());

    let t0 = Instant::now();
    for (i, k) in keys.iter().enumerate() {
        engine.put(k.clone(), val.clone(), (i + 1) as u64);
    }
    let dt = t0.elapsed().as_secs_f64();
    println!(
        "memtable_put:   {:>10.0} ops/s  ({:.2} ms for {} ops)",
        n as f64 / dt,
        dt * 1000.0,
        n
    );

    let t0 = Instant::now();
    let mut hits = 0usize;
    for k in &keys {
        if matches!(engine.get(k), LsmGet::Hit(Some(_))) {
            hits += 1;
        }
    }
    let dt = t0.elapsed().as_secs_f64();
    assert_eq!(hits, n);
    println!(
        "memtable_get:   {:>10.0} ops/s  ({:.2} ms for {} ops)",
        n as f64 / dt,
        dt * 1000.0,
        n
    );

    // 2. SSTable build throughput
    let t0 = Instant::now();
    let mut builder = SstBuilder::new(16 * 1024);
    for k in &keys {
        builder
            .add(k.clone(), ValueEntry::Put(val.clone()))
            .unwrap();
    }
    let built = builder.finish().unwrap();
    let dt = t0.elapsed().as_secs_f64();
    let mb = built.bytes.len() as f64 / (1024.0 * 1024.0);
    println!(
        "sstable_build:  {:>10.1} MB/s   ({:.2} MiB in {:.2} ms, {} blocks)",
        mb / dt,
        mb,
        dt * 1000.0,
        built.footer.num_blocks
    );

    // 3. Bloom filter hit / miss
    let bloom = BloomFilter::from_keys(keys.iter().map(|k| k.as_slice()), DEFAULT_BITS_PER_KEY);
    let t0 = Instant::now();
    let mut b_hits = 0usize;
    for k in &keys {
        if bloom.may_contain(k) {
            b_hits += 1;
        }
    }
    let dt = t0.elapsed().as_secs_f64();
    assert_eq!(b_hits, n);
    println!(
        "bloom_hit:      {:>10.0} ops/s  ({:.2} ms)",
        n as f64 / dt,
        dt * 1000.0
    );

    let miss_keys: Vec<Vec<u8>> = (0..n).map(|i| format!("miss/{:08}", i).into_bytes()).collect();
    let t0 = Instant::now();
    let mut fps = 0usize;
    for k in &miss_keys {
        if bloom.may_contain(k) {
            fps += 1;
        }
    }
    let dt = t0.elapsed().as_secs_f64();
    println!(
        "bloom_miss:     {:>10.0} ops/s  ({:.2} ms, fpr={:.3}%)",
        n as f64 / dt,
        dt * 1000.0,
        fps as f64 * 100.0 / n as f64
    );

    // 4. Flush into L0 and benchmark cold vs cached block GET
    engine.freeze_memtable();
    let (meta, sst_bytes) = engine.build_l0_sst(1).unwrap();
    engine.commit_flush(meta.clone(), n as u64);

    // Cold GET (fresh engine per pass, decoding blocks on demand)
    let cold_samples = 5_000usize;
    let mut cold_engine = LsmEngine::open(config.clone(), engine.manifest().clone());
    let t0 = Instant::now();
    for k in keys.iter().take(cold_samples) {
        loop {
            match cold_engine.get(k) {
                LsmGet::Hit(Some(_)) => break,
                LsmGet::Hit(None) => panic!("expected hit"),
                LsmGet::NeedMeta {
                    sst_id,
                    offset,
                    len,
                    ..
                } => {
                    let s = offset as usize;
                    cold_engine
                        .on_meta_loaded(sst_id, &sst_bytes[s..s + len as usize])
                        .unwrap();
                }
                LsmGet::NeedBlock {
                    sst_id,
                    offset,
                    len,
                    ..
                } => {
                    let s = offset as usize;
                    cold_engine
                        .on_block_loaded(sst_id, offset, &sst_bytes[s..s + len as usize])
                        .unwrap();
                }
            }
        }
    }
    let dt = t0.elapsed().as_secs_f64();
    println!(
        "cold_sst_get:   {:>10.0} ops/s  ({:.2} ms for {} ops)",
        cold_samples as f64 / dt,
        dt * 1000.0,
        cold_samples
    );

    // Cached GET (all touched blocks now resident in S3-FIFO cache)
    let t0 = Instant::now();
    for k in keys.iter().take(cold_samples) {
        assert!(matches!(cold_engine.get(k), LsmGet::Hit(Some(_))));
    }
    let dt = t0.elapsed().as_secs_f64();
    println!(
        "cached_sst_get: {:>10.0} ops/s  ({:.2} ms for {} ops)",
        cold_samples as f64 / dt,
        dt * 1000.0,
        cold_samples
    );

    // 5. Prefix scan (1000 entries)
    let scan_limit = 1000usize;
    let t0 = Instant::now();
    let scanned = loop {
        match cold_engine.scan_prefix(b"ns/obj/0000", None, scan_limit) {
            LsmScan::Done(rows) => break rows,
            LsmScan::NeedMeta {
                sst_id,
                offset,
                len,
                ..
            } => {
                let s = offset as usize;
                cold_engine
                    .on_meta_loaded(sst_id, &sst_bytes[s..s + len as usize])
                    .unwrap();
            }
            LsmScan::NeedBlock {
                sst_id,
                offset,
                len,
                ..
            } => {
                let s = offset as usize;
                cold_engine
                    .on_block_loaded(sst_id, offset, &sst_bytes[s..s + len as usize])
                    .unwrap();
            }
        }
    };
    let dt = t0.elapsed().as_secs_f64();
    println!(
        "prefix_scan:    {:>10.0} rows/s ({} rows in {:.2} ms)",
        scanned.len() as f64 / dt,
        scanned.len(),
        dt * 1000.0
    );
}
