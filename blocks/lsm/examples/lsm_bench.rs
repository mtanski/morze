use std::sync::Arc;
use std::time::Instant;

use morze_lsm::{
    BloomFilter, ColumnType, ColumnValue, CompressionCodec, CursorStepRef, LsmConfig, LsmEngine,
    LsmGet, LsmScan, RowCodec, SstBlock, SstBuilder, SstError, SstFooter, SstIndex, TableSchema,
    ValueEntry, DEFAULT_BITS_PER_KEY, DEFAULT_BLOCK_SIZE, SST_FOOTER_SIZE,
};

fn main() {
    if std::env::args().any(|a| a == "--pax-compare") {
        run_pax_compare();
        return;
    }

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

const XET_TABLE_ID: u16 = 1;
const XET_BUCKETS: [&str; 4] = ["hf-models", "hf-datasets", "hf-spaces", "hf-private"];
const XET_CHUNK_LENS: [i64; 4] = [65_536, 131_072, 262_144, 524_288];

struct XetChunkCodec {
    schema: TableSchema,
}

impl XetChunkCodec {
    fn new() -> Self {
        Self {
            schema: TableSchema {
                table_id: XET_TABLE_ID,
                columns: vec![
                    ColumnType::Text,  // bucket_id
                    ColumnType::Text,  // object_id
                    ColumnType::Int64, // chunk_idx
                    ColumnType::Int64, // byte_offset
                    ColumnType::Int64, // byte_len
                    ColumnType::Blob,  // xorb_hash (32B)
                ],
            },
        }
    }

    fn encode_values(
        bucket_id: &str,
        object_id: &str,
        chunk_idx: i64,
        byte_offset: i64,
        byte_len: i64,
        xorb_hash: &[u8; 32],
        out: &mut Vec<u8>,
    ) {
        out.clear();
        out.reserve(4 + bucket_id.len() + 4 + object_id.len() + 24 + 4 + 32);
        out.extend_from_slice(&(bucket_id.len() as u32).to_le_bytes());
        out.extend_from_slice(bucket_id.as_bytes());
        out.extend_from_slice(&(object_id.len() as u32).to_le_bytes());
        out.extend_from_slice(object_id.as_bytes());
        out.extend_from_slice(&chunk_idx.to_le_bytes());
        out.extend_from_slice(&byte_offset.to_le_bytes());
        out.extend_from_slice(&byte_len.to_le_bytes());
        out.extend_from_slice(&(xorb_hash.len() as u32).to_le_bytes());
        out.extend_from_slice(xorb_hash);
    }
}

impl RowCodec for XetChunkCodec {
    fn table_id_for_key(&self, key: &[u8]) -> Option<u16> {
        if key.starts_with(b"c/") {
            Some(XET_TABLE_ID)
        } else {
            None
        }
    }

    fn schema(&self, table_id: u16) -> Option<&TableSchema> {
        if table_id == XET_TABLE_ID {
            Some(&self.schema)
        } else {
            None
        }
    }

    fn decode_row<'a>(
        &self,
        table_id: u16,
        value: &'a [u8],
        out: &mut Vec<Option<ColumnValue<'a>>>,
    ) -> Result<(), SstError> {
        if table_id != XET_TABLE_ID {
            return Err(SstError::InvalidEncoding("unknown table_id"));
        }
        let mut cur = 0usize;
        let read_u32 = |cur: &mut usize| -> Result<usize, SstError> {
            let s = value.get(*cur..*cur + 4).ok_or(SstError::Truncated)?;
            *cur += 4;
            Ok(u32::from_le_bytes([s[0], s[1], s[2], s[3]]) as usize)
        };
        let read_i64 = |cur: &mut usize| -> Result<i64, SstError> {
            let s = value.get(*cur..*cur + 8).ok_or(SstError::Truncated)?;
            *cur += 8;
            Ok(i64::from_le_bytes([
                s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
            ]))
        };

        let blen = read_u32(&mut cur)?;
        let bbytes = value.get(cur..cur + blen).ok_or(SstError::Truncated)?;
        cur += blen;
        let bucket = std::str::from_utf8(bbytes)
            .map_err(|_| SstError::InvalidEncoding("invalid bucket utf8"))?;

        let olen = read_u32(&mut cur)?;
        let obytes = value.get(cur..cur + olen).ok_or(SstError::Truncated)?;
        cur += olen;
        let object = std::str::from_utf8(obytes)
            .map_err(|_| SstError::InvalidEncoding("invalid object utf8"))?;

        let chunk_idx = read_i64(&mut cur)?;
        let byte_offset = read_i64(&mut cur)?;
        let byte_len = read_i64(&mut cur)?;

        let hlen = read_u32(&mut cur)?;
        let hbytes = value.get(cur..cur + hlen).ok_or(SstError::Truncated)?;
        cur += hlen;
        if cur != value.len() {
            return Err(SstError::InvalidEncoding("trailing bytes"));
        }

        out.push(Some(ColumnValue::Text(bucket)));
        out.push(Some(ColumnValue::Text(object)));
        out.push(Some(ColumnValue::Int64(chunk_idx)));
        out.push(Some(ColumnValue::Int64(byte_offset)));
        out.push(Some(ColumnValue::Int64(byte_len)));
        out.push(Some(ColumnValue::Blob(hbytes)));
        Ok(())
    }

    fn encode_row(
        &self,
        table_id: u16,
        cols: &[Option<ColumnValue<'_>>],
        out: &mut Vec<u8>,
    ) -> Result<(), SstError> {
        if table_id != XET_TABLE_ID || cols.len() != 6 {
            return Err(SstError::InvalidEncoding("bad xet row"));
        }
        let bucket = match cols[0] {
            Some(ColumnValue::Text(s)) => s,
            _ => return Err(SstError::InvalidEncoding("expected bucket text")),
        };
        let object = match cols[1] {
            Some(ColumnValue::Text(s)) => s,
            _ => return Err(SstError::InvalidEncoding("expected object text")),
        };
        let chunk_idx = match cols[2] {
            Some(ColumnValue::Int64(v)) => v,
            _ => return Err(SstError::InvalidEncoding("expected chunk_idx")),
        };
        let byte_offset = match cols[3] {
            Some(ColumnValue::Int64(v)) => v,
            _ => return Err(SstError::InvalidEncoding("expected byte_offset")),
        };
        let byte_len = match cols[4] {
            Some(ColumnValue::Int64(v)) => v,
            _ => return Err(SstError::InvalidEncoding("expected byte_len")),
        };
        let hash = match cols[5] {
            Some(ColumnValue::Blob(b)) => b,
            _ => return Err(SstError::InvalidEncoding("expected xorb_hash")),
        };
        out.extend_from_slice(&(bucket.len() as u32).to_le_bytes());
        out.extend_from_slice(bucket.as_bytes());
        out.extend_from_slice(&(object.len() as u32).to_le_bytes());
        out.extend_from_slice(object.as_bytes());
        out.extend_from_slice(&chunk_idx.to_le_bytes());
        out.extend_from_slice(&byte_offset.to_le_bytes());
        out.extend_from_slice(&byte_len.to_le_bytes());
        out.extend_from_slice(&(hash.len() as u32).to_le_bytes());
        out.extend_from_slice(hash);
        Ok(())
    }
}

fn splitmix64(x: &mut u64) -> u64 {
    *x = x.wrapping_add(0x9e3779b97f4a7c15);
    let mut z = *x;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
    z ^ (z >> 31)
}

fn xorb_hash_for(i: u64) -> [u8; 32] {
    let mut s = i.wrapping_mul(0x517cc1b727220a95).wrapping_add(1);
    let mut h = [0u8; 32];
    for chunk in h.chunks_exact_mut(8) {
        chunk.copy_from_slice(&splitmix64(&mut s).to_le_bytes());
    }
    h
}

fn percentile_us(samples_ns: &mut [u64], pct: f64) -> f64 {
    if samples_ns.is_empty() {
        return 0.0;
    }
    samples_ns.sort_unstable();
    let idx = (((samples_ns.len() - 1) as f64) * pct).round() as usize;
    samples_ns[idx.min(samples_ns.len() - 1)] as f64 / 1_000.0
}

fn bench_pax_mode(
    label: &str,
    rows: &[(Vec<u8>, Vec<u8>)],
    raw_input_bytes: usize,
    codec: CompressionCodec,
    row_codec: Option<Arc<dyn RowCodec>>,
    sample_indices: &[usize],
) {
    let t0 = Instant::now();
    let mut builder =
        SstBuilder::with_options(DEFAULT_BLOCK_SIZE, DEFAULT_BITS_PER_KEY, codec)
            .with_row_codec(row_codec.clone());
    for (k, v) in rows {
        builder
            .add_borrowed(k.as_slice(), morze_lsm::ValueEntryRef::Put(v.as_slice()))
            .expect("builder add");
    }
    let built = builder.finish().expect("builder finish");
    let build_dt = t0.elapsed().as_secs_f64();
    let sst_bytes = &built.bytes;
    let sst_len = sst_bytes.len();
    let ratio = raw_input_bytes as f64 / sst_len as f64;
    let build_rows_s = rows.len() as f64 / build_dt;
    let build_mb_s = (raw_input_bytes as f64 / (1024.0 * 1024.0)) / build_dt;

    // Decode index and pre-decode blocks to measure warm point-lookup + projection.
    let footer = SstFooter::decode(&sst_bytes[sst_len - SST_FOOTER_SIZE..]).expect("footer");
    let index = SstIndex::decode(
        &sst_bytes[footer.index_off as usize..(footer.index_off as usize + footer.index_len as usize)],
    )
    .expect("index");
    let blocks: Vec<SstBlock> = index
        .entries()
        .iter()
        .map(|ie| {
            let s = ie.offset as usize;
            let e = s + ie.len as usize;
            if let Some(ref rc) = row_codec {
                SstBlock::decode_with_codec(&sst_bytes[s..e], rc.clone()).expect("decode pax block")
            } else {
                SstBlock::decode(&sst_bytes[s..e]).expect("decode raw block")
            }
        })
        .collect();

    // Point lookup (`get`).
    let mut get_lat_ns = Vec::with_capacity(sample_indices.len());
    let mut get_hits = 0usize;
    let t_get = Instant::now();
    for &idx in sample_indices {
        let key = &rows[idx].0;
        let op_t0 = Instant::now();
        let bi = index.find_block_idx(key).expect("find_block_idx");
        if let Some(ValueEntry::Put(_)) = blocks[bi].get(key) {
            get_hits += 1;
        }
        get_lat_ns.push(op_t0.elapsed().as_nanos() as u64);
    }
    let get_dt = t_get.elapsed().as_secs_f64();
    assert_eq!(get_hits, sample_indices.len());
    let get_ops_s = sample_indices.len() as f64 / get_dt;
    let get_p99_us = percentile_us(&mut get_lat_ns, 0.99);

    // Projected lookup (2 of 6 columns: bucket_id + byte_len) for ColumnarPax.
    let proj_summary = if let Some(ref rc) = row_codec {
        let col_mask = (1u64 << 0) | (1u64 << 4);
        let mut proj_lat_ns = Vec::with_capacity(sample_indices.len());
        let mut proj_hits = 0usize;
        let t_proj = Instant::now();
        for &idx in sample_indices {
            let key = &rows[idx].0;
            let op_t0 = Instant::now();
            let bi = index.find_block_idx(key).expect("find_block_idx");
            if let Ok(Some((_, cols))) = blocks[bi].get_projected(key, col_mask, rc.as_ref()) {
                assert_eq!(cols.len(), 6);
                assert!(cols[0].is_some() && cols[4].is_some());
                assert!(cols[1].is_none() && cols[5].is_none());
                proj_hits += 1;
            }
            proj_lat_ns.push(op_t0.elapsed().as_nanos() as u64);
        }
        let proj_dt = t_proj.elapsed().as_secs_f64();
        assert_eq!(proj_hits, sample_indices.len());
        let proj_ops_s = sample_indices.len() as f64 / proj_dt;
        let proj_p99_us = percentile_us(&mut proj_lat_ns, 0.99);
        format!("{:>10.0} ops/s (p99={:>5.1}us)", proj_ops_s, proj_p99_us)
    } else {
        "       n/a (RawKv)".to_string()
    };

    // Full scan via LsmCursor::seek_ge_ref / next_ref.
    let cfg = LsmConfig {
        num_levels: 4,
        block_size: DEFAULT_BLOCK_SIZE,
        max_cached_bytes: 64 * 1024 * 1024,
        max_meta_cache_bytes: 16 * 1024 * 1024,
        level_compression: vec![codec; 4],
        ..LsmConfig::default()
    };
    let mut engine = LsmEngine::new(cfg);
    if let Some(ref rc) = row_codec {
        engine.register_cf_row_codec(0, rc.clone());
    }
    let meta = morze_lsm::SstMeta {
        sst_id: 1,
        chunk_id: 1,
        level: 0,
        size_bytes: sst_len as u64,
        min_key: rows.first().unwrap().0.clone(),
        max_key: rows.last().unwrap().0.clone(),
        num_entries: built.footer.num_entries,
        footer_off: (sst_len - SST_FOOTER_SIZE) as u64,
        index_off: built.footer.index_off,
        index_len: built.footer.index_len,
        bloom_off: built.footer.bloom_off,
        bloom_len: built.footer.bloom_len,
        chunk_id_hi: 0,
        clamp_low: None,
        clamp_high: None,
        shared: false,
        tombstone_count: 0,
        pool_id: 0,
    };
    engine.commit_flush(meta, rows.len() as u64);

    // Warm meta & block cache with one pass so scan measures steady-state cursor speed.
    let load_step = |eng: &mut LsmEngine, sst_id: u64, is_meta: bool, off: u64, len: u64| {
        let s = off as usize;
        let e = s + len as usize;
        if is_meta {
            eng.on_meta_loaded(sst_id, &sst_bytes[s..e]).expect("meta");
        } else {
            eng.on_block_loaded(sst_id, off, &sst_bytes[s..e]).expect("block");
        }
    };
    let run_scan = |eng: &mut LsmEngine| -> usize {
        let mut count = 0usize;
        let mut last_key_buf: Vec<u8> = Vec::new();
        let mut has_last = false;
        loop {
            let mut need: Option<(u64, bool, u64, u64)> = None;
            let mut done = false;
            {
                let mut cur = eng.cursor();
                let mut step = if !has_last {
                    cur.seek_ge_ref(b"c/").expect("seek_ge_ref")
                } else {
                    match cur.seek_ge_ref(&last_key_buf).expect("re-seek") {
                        CursorStepRef::Ready(Some(entry)) if entry.key == last_key_buf.as_slice() => {
                            cur.next_ref().expect("next_ref after reseek")
                        }
                        other => other,
                    }
                };
                loop {
                    match step {
                        CursorStepRef::Ready(Some(entry)) => {
                            count += 1;
                            last_key_buf.clear();
                            last_key_buf.extend_from_slice(entry.key);
                            has_last = true;
                            step = cur.next_ref().expect("next_ref");
                        }
                        CursorStepRef::Ready(None) => {
                            done = true;
                            break;
                        }
                        CursorStepRef::NeedMeta {
                            sst_id,
                            offset,
                            len,
                            ..
                        } => {
                            need = Some((sst_id, true, offset, u64::from(len)));
                            break;
                        }
                        CursorStepRef::NeedBlock {
                            sst_id,
                            offset,
                            len,
                            ..
                        } => {
                            need = Some((sst_id, false, offset, u64::from(len)));
                            break;
                        }
                    }
                }
            }
            if done {
                break;
            }
            if let Some((sst_id, is_meta, off, len)) = need {
                load_step(eng, sst_id, is_meta, off, len);
            }
        }
        count
    };

    assert_eq!(run_scan(&mut engine), rows.len());
    let t_scan = Instant::now();
    let scanned = run_scan(&mut engine);
    let scan_dt = t_scan.elapsed().as_secs_f64();
    assert_eq!(scanned, rows.len());
    let scan_rows_s = scanned as f64 / scan_dt;

    println!(
        "{:<18} {:>10} B  {:>5.2}x  {:>9.0} r/s ({:>5.1} MB/s)  get:{:>9.0} op/s (p99={:>5.1}us)  proj2/6:{}  scan:{:>9.0} r/s",
        label,
        sst_len,
        ratio,
        build_rows_s,
        build_mb_s,
        get_ops_s,
        get_p99_us,
        proj_summary,
        scan_rows_s
    );
}

fn run_pax_compare() {
    let n = 100_000usize;
    let mut rows: Vec<(Vec<u8>, Vec<u8>)> = Vec::with_capacity(n);
    let mut raw_input_bytes = 0usize;
    let mut byte_offset = 0i64;
    let mut val_buf = Vec::new();

    for i in 0..n {
        let bucket = XET_BUCKETS[i % XET_BUCKETS.len()];
        let object = format!(
            "models/llama3-70b/shard-{:05}-of-00050.safetensors",
            i / 20
        );
        let chunk_idx = i as i64;
        let byte_len = XET_CHUNK_LENS[i % XET_CHUNK_LENS.len()];
        let xorb_hash = xorb_hash_for(i as u64);

        let key = format!("c/{bucket}/{object}/{chunk_idx:08}").into_bytes();
        XetChunkCodec::encode_values(
            bucket,
            &object,
            chunk_idx,
            byte_offset,
            byte_len,
            &xorb_hash,
            &mut val_buf,
        );
        byte_offset += byte_len;
        raw_input_bytes += key.len() + val_buf.len();
        rows.push((key, val_buf.clone()));
    }
    rows.sort_by(|a, b| a.0.cmp(&b.0));

    let mut rng = 0xCAFE_BABE_1234_5678u64;
    let sample_indices: Vec<usize> = (0..5_000)
        .map(|_| (splitmix64(&mut rng) as usize) % n)
        .collect();

    let row_codec: Arc<dyn RowCodec> = Arc::new(XetChunkCodec::new());
    println!(
        "PAX vs RawKv comparison: n={n} rows, raw_input={} B ({:.2} MiB), block_size={DEFAULT_BLOCK_SIZE} B",
        raw_input_bytes,
        raw_input_bytes as f64 / (1024.0 * 1024.0)
    );
    bench_pax_mode("RawKv/None", &rows, raw_input_bytes, CompressionCodec::None, None, &sample_indices);
    bench_pax_mode("RawKv/Lz4", &rows, raw_input_bytes, CompressionCodec::Lz4, None, &sample_indices);
    bench_pax_mode(
        "ColumnarPax/None",
        &rows,
        raw_input_bytes,
        CompressionCodec::None,
        Some(row_codec.clone()),
        &sample_indices,
    );
    bench_pax_mode(
        "ColumnarPax/Lz4",
        &rows,
        raw_input_bytes,
        CompressionCodec::Lz4,
        Some(row_codec),
        &sample_indices,
    );
}
