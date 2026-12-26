use std::collections::{BTreeMap, HashMap};

use morze_lsm::compaction::StreamingCompactionError;
use morze_lsm::{
    CompressionCodec, LsmConfig, LsmEngine, SstBlock, SstFooter, SstIndex, SstMeta, ValueEntry,
    SST_FOOTER_SIZE,
};

fn read_all_entries(bytes: &[u8]) -> Vec<(Vec<u8>, ValueEntry)> {
    let footer_start = bytes.len() - SST_FOOTER_SIZE;
    let footer = SstFooter::decode(&bytes[footer_start..]).expect("footer decode");
    let idx_start = footer.index_off as usize;
    let idx_end = idx_start + footer.index_len as usize;
    let index = SstIndex::decode(&bytes[idx_start..idx_end]).expect("index decode");
    let mut out = Vec::new();
    for ie in index.entries() {
        let b_start = ie.offset as usize;
        let b_end = b_start + ie.len as usize;
        let block = SstBlock::decode(&bytes[b_start..b_end]).expect("block decode");
        out.extend(block.to_entries());
    }
    out
}

fn collect_kv_from_outputs(outputs: &[(SstMeta, Vec<u8>)]) -> BTreeMap<Vec<u8>, ValueEntry> {
    let mut map = BTreeMap::new();
    for (_, bytes) in outputs {
        for (k, v) in read_all_entries(bytes) {
            assert!(map.insert(k, v).is_none(), "duplicate key in compacted output");
        }
    }
    map
}

fn tiny_config(target_sst_bytes: u64) -> LsmConfig {
    LsmConfig {
        num_levels: 3,
        block_size: 256,
        l0_compaction_trigger: 2,
        level_size_base_bytes: 1024,
        level_size_multiplier: 4,
        target_sst_bytes,
        max_cached_blocks: 64,
        max_cached_bytes: 0,
        max_meta_cache_bytes: 64 * 1024,
        bits_per_key: 10,
        tombstone_compaction_ratio: 0.0,
        clamped_waste_threshold: 0.5,
        level_pool_ids: vec![0, 0, 0],
        level_compression: vec![CompressionCodec::None, CompressionCodec::Lz4, CompressionCodec::None],
        l2_compression: None,
        l0_backpressure_threshold: 64,
    }
}

#[test]
fn streaming_compaction_matches_buffered_multi_sst_multi_block_and_split_outputs() {
    let cfg = tiny_config(1024);
    let mut engine = LsmEngine::new(cfg);
    let mut store: HashMap<u128, Vec<u8>> = HashMap::new();
    let mut next_chunk = 100u128;

    // Flush 3 overlapping L0 SSTs, each spanning multiple 256B blocks.
    for round in 0..3u32 {
        for i in 0..40u32 {
            let key = format!("k{:04}", i * 2 + (round % 2)).into_bytes();
            let val = format!("round-{round}-val-{i:04}-{}", "x".repeat(40)).into_bytes();
            engine.put(key, val, (round * 100 + i + 1) as u64);
        }
        // Overlap some common keys across rounds to test newest-wins deduplication.
        for i in [0u32, 4, 10, 20, 30] {
            let key = format!("k{:04}", i).into_bytes();
            let val = format!("shadow-round-{round}-{}", "y".repeat(32)).into_bytes();
            engine.put(key, val, (round * 100 + 50 + i) as u64);
        }
        engine.freeze_memtable();
        let cid = next_chunk;
        next_chunk += 1;
        let (meta, bytes) = engine.build_l0_sst(cid as u64).expect("l0 sst");
        store.insert(cid, bytes);
        engine.commit_flush(meta, (round + 1) as u64);
    }

    let job = engine.pick_compaction().expect("compaction job");
    assert!(job.input_ssts.len() >= 3);

    let input_bytes: Vec<Vec<u8>> = job
        .input_ssts
        .iter()
        .map(|m| store[&m.chunk_id_128()].clone())
        .collect();

    let mut buf_cid = 1000u128;
    let buffered = engine
        .build_compaction_cf_with_alloc(0, &job, &input_bytes, || {
            let c = buf_cid;
            buf_cid += 1;
            c
        })
        .expect("buffered compaction");

    let mut stream_cid = 1000u128;
    let mut streamed_outputs: Vec<(SstMeta, Vec<u8>)> = Vec::new();
    let mut max_read_len = 0usize;
    let mut read_calls = 0usize;

    let (stream_metas, stream_obsolete, stream_manifest) = engine
        .build_compaction_cf_streaming(
            0,
            &job,
            |cid, off, len| -> Result<Vec<u8>, String> {
                let data = store
                    .get(&cid)
                    .ok_or_else(|| format!("missing chunk {cid}"))?;
                // Streaming compaction must never read an entire multi-block SST in one call.
                assert!(
                    (len as usize) < data.len(),
                    "read_range requested full SST ({len} >= {})",
                    data.len()
                );
                max_read_len = max_read_len.max(len as usize);
                read_calls += 1;
                let s = off as usize;
                let e = s + len as usize;
                Ok(data[s..e].to_vec())
            },
            || {
                let c = stream_cid;
                stream_cid += 1;
                Ok(c)
            },
            |meta, bytes| {
                streamed_outputs.push((meta.clone(), bytes.to_vec()));
                Ok(())
            },
        )
        .expect("streaming compaction");

    assert!(read_calls > job.input_ssts.len() * 2);
    assert!(stream_metas.len() > 1, "expected multiple split output SSTs");
    assert_eq!(stream_metas.len(), buffered.new_ssts.len());
    assert_eq!(stream_obsolete, buffered.obsolete_ssts);
    assert_eq!(stream_manifest, buffered.new_manifest);

    for ((bm, _), sm) in buffered.new_ssts.iter().zip(stream_metas.iter()) {
        assert_eq!(bm, sm);
    }

    assert_eq!(
        collect_kv_from_outputs(&buffered.new_ssts),
        collect_kv_from_outputs(&streamed_outputs)
    );
}

#[test]
fn streaming_compaction_tombstones_bottom_and_non_bottom() {
    let cfg = tiny_config(64 * 1024);
    let mut engine = LsmEngine::new(cfg);
    let mut store: HashMap<u128, Vec<u8>> = HashMap::new();

    // SST 1: live keys.
    for i in 0..10u32 {
        engine.put(
            format!("t{:02}", i).into_bytes(),
            format!("v{i}").into_bytes(),
            (i + 1) as u64,
        );
    }
    engine.freeze_memtable();
    let (m1, b1) = engine.build_l0_sst(1).expect("sst1");
    store.insert(1, b1);
    engine.commit_flush(m1, 1);

    // SST 2: tombstones for even keys, update for key 1.
    for i in (0..10u32).step_by(2) {
        engine.delete(format!("t{:02}", i).into_bytes(), (20 + i) as u64);
    }
    engine.put(b"t01".to_vec(), b"updated".to_vec(), 40);
    engine.freeze_memtable();
    let (m2, b2) = engine.build_l0_sst(2).expect("sst2");
    store.insert(2, b2);
    engine.commit_flush(m2, 2);

    let mut job = engine.pick_compaction().expect("compaction job");
    let input_bytes: Vec<Vec<u8>> = job
        .input_ssts
        .iter()
        .map(|m| store[&m.chunk_id_128()].clone())
        .collect();

    for is_bottom in [false, true] {
        job.is_bottom_level = is_bottom;
        let mut bc = 500u128;
        let buffered = engine
            .build_compaction_cf_with_alloc(0, &job, &input_bytes, || {
                let c = bc;
                bc += 1;
                c
            })
            .expect("buffered");

        let mut sc = 500u128;
        let mut streamed_out = Vec::new();
        let (s_metas, _, s_manifest) = engine
            .build_compaction_cf_streaming(
                0,
                &job,
                |cid, off, len| -> Result<Vec<u8>, String> {
                    let data = &store[&cid];
                    Ok(data[off as usize..(off as usize + len as usize)].to_vec())
                },
                || {
                    let c = sc;
                    sc += 1;
                    Ok(c)
                },
                |meta, bytes| {
                    streamed_out.push((meta.clone(), bytes.to_vec()));
                    Ok(())
                },
            )
            .expect("streaming");

        assert_eq!(s_manifest, buffered.new_manifest);
        assert_eq!(s_metas.len(), buffered.new_ssts.len());
        let kv = collect_kv_from_outputs(&streamed_out);
        assert_eq!(kv, collect_kv_from_outputs(&buffered.new_ssts));
        if is_bottom {
            assert!(!kv.contains_key(&b"t00".to_vec()));
        } else {
            assert_eq!(kv.get(&b"t00".to_vec()), Some(&ValueEntry::Tombstone));
        }
        assert_eq!(kv.get(&b"t01".to_vec()), Some(&ValueEntry::Put(b"updated".to_vec())));
    }
}

#[test]
fn streaming_compaction_clamped_sst_matches_buffered() {
    let cfg = tiny_config(64 * 1024);
    let mut engine = LsmEngine::new(cfg);
    let mut store: HashMap<u128, Vec<u8>> = HashMap::new();

    for i in 0..80u32 {
        let key = format!("c{:04}", i).into_bytes();
        let val = format!("payload-{i:04}-{}", "z".repeat(48)).into_bytes();
        engine.put(key, val, (i + 1) as u64);
    }
    engine.freeze_memtable();
    let (mut meta, bytes) = engine.build_l0_sst(10).expect("sst");
    meta.clamp_low = Some(b"c0020".to_vec());
    meta.clamp_high = Some(b"c0055".to_vec());
    meta.shared = true;
    store.insert(10, bytes.clone());
    engine.commit_flush(meta.clone(), 1);

    let job = morze_lsm::CompactionJob {
        source_level: 0,
        target_level: 1,
        input_ssts: vec![meta],
        is_bottom_level: true,
    };

    let buffered = engine
        .build_compaction_cf_with_alloc(0, &job, &[bytes], || 200)
        .expect("buffered");

    let mut streamed_out = Vec::new();
    let (_, _, s_manifest) = engine
        .build_compaction_cf_streaming(
            0,
            &job,
            |cid, off, len| -> Result<Vec<u8>, String> {
                let data = &store[&cid];
                Ok(data[off as usize..(off as usize + len as usize)].to_vec())
            },
            || Ok(200),
            |m, b| {
                streamed_out.push((m.clone(), b.to_vec()));
                Ok(())
            },
        )
        .expect("streaming");

    assert_eq!(s_manifest, buffered.new_manifest);
    let kv = collect_kv_from_outputs(&streamed_out);
    assert_eq!(kv, collect_kv_from_outputs(&buffered.new_ssts));
    assert_eq!(kv.len(), 35);
    assert!(kv.contains_key(&b"c0020".to_vec()));
    assert!(!kv.contains_key(&b"c0019".to_vec()));
    assert!(kv.contains_key(&b"c0054".to_vec()));
    assert!(!kv.contains_key(&b"c0055".to_vec()));
}

#[test]
fn streaming_compaction_propagates_write_sst_error() {
    let cfg = tiny_config(1024);
    let mut engine = LsmEngine::new(cfg);
    let mut store: HashMap<u128, Vec<u8>> = HashMap::new();

    for round in 0..2u32 {
        for i in 0..30u32 {
            let key = format!("e{:04}", i + round * 10).into_bytes();
            let val = format!("val-{i:04}-{}", "w".repeat(60)).into_bytes();
            engine.put(key, val, (round * 100 + i + 1) as u64);
        }
        engine.freeze_memtable();
        let cid = (round + 1) as u128;
        let (meta, bytes) = engine.build_l0_sst(cid as u64).expect("l0");
        store.insert(cid, bytes);
        engine.commit_flush(meta, (round + 1) as u64);
    }

    let job = engine.pick_compaction().expect("compaction job");
    let mut next_cid = 300u128;
    let mut writes = 0usize;
    let err = engine
        .build_compaction_cf_streaming(
            0,
            &job,
            |cid, off, len| -> Result<Vec<u8>, String> {
                let data = &store[&cid];
                Ok(data[off as usize..(off as usize + len as usize)].to_vec())
            },
            || {
                let c = next_cid;
                next_cid += 1;
                Ok(c)
            },
            |_meta, _bytes| {
                writes += 1;
                if writes == 2 {
                    Err("disk full".to_string())
                } else {
                    Ok(())
                }
            },
        )
        .expect_err("expected write_sst failure");

    match err {
        StreamingCompactionError::Io(msg) => assert_eq!(msg, "disk full"),
        StreamingCompactionError::Lsm(other) => panic!("unexpected Lsm error: {other}"),
    }
    assert_eq!(writes, 2);
}
