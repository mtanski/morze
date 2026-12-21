//! Performance benchmark for `morze-mdb` (in-memory backing store, no blocking syscalls).

use std::time::Instant;

use morze_mdb::{GetResult, Mdb, ShardLayout, PAGE_SIZE};

fn main() {
    println!("morze-mdb bench: in-memory Vec<u8> backing (CPU/codec microbenchmark, not disk I/O)");
    let region_len = 64 * 1024 * 1024u64;
    let wal_len = 4 * 1024 * 1024u64;
    let layout = ShardLayout::from_region(region_len, wal_len).unwrap();
    let mut disk = vec![0u8; region_len as usize];

    let n = 50_000usize;
    let mut mdb = Mdb::new(layout, 4096);

    // 1. PUT + WAL-batch encode benchmark
    let t0 = Instant::now();
    let mut wal_frames = 0usize;
    for i in 0..n {
        let k = format!("k-{i:08}");
        let v = format!("val-{i:08}-0123456789abcdef0123456789abcdef");
        mdb.put(k.as_bytes(), v.as_bytes()).unwrap();
        if i % 64 == 63 {
            if let Some(wf) = mdb.prepare_wal_flush() {
                let off = wf.dev_off as usize;
                disk[off..off + wf.data.len()].copy_from_slice(&wf.data);
                mdb.commit_wal_flush(wf.seq);
                wal_frames += 1;
            }
        }
    }
    if let Some(wf) = mdb.prepare_wal_flush() {
        let off = wf.dev_off as usize;
        disk[off..off + wf.data.len()].copy_from_slice(&wf.data);
        mdb.commit_wal_flush(wf.seq);
        wal_frames += 1;
    }
    let put_dt = t0.elapsed();
    println!(
        "PUT + WAL encode: {n} ops in {:.3}s ({:.0} ops/s, {wal_frames} WAL frames)",
        put_dt.as_secs_f64(),
        n as f64 / put_dt.as_secs_f64()
    );

    // 2. CoW flush benchmark
    let t1 = Instant::now();
    let cf = mdb.prepare_cow_flush().unwrap().unwrap();
    let pages_written = cf.page_writes.len();
    for (off, data) in &cf.page_writes {
        let s = *off as usize;
        disk[s..s + data.len()].copy_from_slice(data);
    }
    let ms = cf.manifest_write.0 as usize;
    disk[ms..ms + cf.manifest_write.1.len()].copy_from_slice(&cf.manifest_write.1);
    mdb.complete_cow_flush(cf.new_checkpoint_seq);
    let cow_dt = t1.elapsed();
    println!(
        "CoW flush:        {pages_written} pages in {:.3}ms ({:.0} pages/s, {:.2} MB/s)",
        cow_dt.as_secs_f64() * 1e3,
        pages_written as f64 / cow_dt.as_secs_f64(),
        (pages_written * PAGE_SIZE) as f64 / (1024.0 * 1024.0) / cow_dt.as_secs_f64()
    );

    // 3. Hot-cache GET benchmark
    let t2 = Instant::now();
    let mut hits = 0usize;
    for i in 0..n {
        let k = format!("k-{i:08}");
        match mdb.get(k.as_bytes()) {
            GetResult::Hit(Some(v)) => {
                std::hint::black_box(v);
                hits += 1;
            }
            other => panic!("unexpected hot-cache result: {other:?}"),
        }
    }
    let get_dt = t2.elapsed();
    println!(
        "Hot-cache GET:    {hits} ops in {:.3}s ({:.0} ops/s)",
        get_dt.as_secs_f64(),
        hits as f64 / get_dt.as_secs_f64()
    );

    // 4. Cold-cache eviction reload latency (max_cached_pages = 8)
    let read_page = |pid: u32| {
        let off = layout.page_dev_off(pid) as usize;
        Ok(disk[off..off + PAGE_SIZE].to_vec())
    };
    let manifest_a = &disk[0..PAGE_SIZE];
    let manifest_b = &disk[PAGE_SIZE..2 * PAGE_SIZE];
    let wal_bytes = &disk[layout.wal_offset as usize..(layout.wal_offset + layout.wal_len) as usize];

    let mut cold = Mdb::recover(layout, 8, manifest_a, manifest_b, wal_bytes, read_page).unwrap();
    let cold_ops = 5_000usize;
    let mut reloads = 0usize;
    let t3 = Instant::now();
    for i in 0..cold_ops {
        let idx = (i * 7919) % n;
        let k = format!("k-{idx:08}");
        loop {
            match cold.get(k.as_bytes()) {
                GetResult::Hit(Some(_)) => break,
                GetResult::Hit(None) => panic!("missing key {k}"),
                GetResult::NeedPage { page_id, .. } => {
                    reloads += 1;
                    let raw = read_page(page_id).unwrap();
                    cold.on_page_loaded(page_id, &raw).unwrap();
                }
            }
        }
    }
    let cold_dt = t3.elapsed();
    println!(
        "Cold-cache GET:   {cold_ops} ops ({reloads} page reloads) in {:.3}s ({:.0} ops/s, {:.1} us/op)",
        cold_dt.as_secs_f64(),
        cold_ops as f64 / cold_dt.as_secs_f64(),
        cold_dt.as_secs_f64() * 1e6 / cold_ops as f64
    );
}
