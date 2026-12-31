use std::collections::HashMap;
use std::ops::Bound;

use morze_lsm::{
    find_shortest_separator, ByteMetaCache, CompressionCodec, CursorStep, LaneBlockCache,
    LsmConfig, LsmEngine, LsmGet, LsmManifest, SstBlock, SstBuilder, SstError, SstFooter, SstMeta,
    ValueEntry, RESTART_INTERVAL, SST_VERSION,
};

struct Rng(u64);

impl Rng {
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn gen_range(&mut self, upper: usize) -> usize {
        (self.next_u64() as usize) % upper
    }
}

struct TestStore {
    chunks: HashMap<u64, Vec<u8>>,
    next_chunk_id: u64,
}

impl TestStore {
    fn new() -> Self {
        Self {
            chunks: HashMap::new(),
            next_chunk_id: 1,
        }
    }

    fn alloc_chunk(&mut self) -> u64 {
        let id = self.next_chunk_id;
        self.next_chunk_id += 1;
        id
    }

    fn flush_cf(&mut self, engine: &mut LsmEngine, cf_id: u32, lsn: u64) -> SstMeta {
        engine.freeze_memtable_cf(cf_id);
        let chunk_id = self.alloc_chunk();
        let (meta, bytes) = engine.build_l0_sst_cf(cf_id, chunk_id, 0).expect("flush");
        self.chunks.insert(meta.sst_id, bytes);
        engine.commit_flush_cf(cf_id, meta.clone(), lsn);
        meta
    }

    fn load_meta(&self, engine: &mut LsmEngine, meta: &SstMeta) {
        let (off, len) = meta.meta_region();
        let buf = &self.chunks[&meta.sst_id];
        engine
            .on_meta_loaded(meta.sst_id, &buf[off as usize..(off as usize + len as usize)])
            .expect("meta load");
    }

    fn load_block(&self, engine: &mut LsmEngine, sst_id: u64, offset: u64, len: u32) {
        let buf = &self.chunks[&sst_id];
        engine
            .on_block_loaded(sst_id, offset, &buf[offset as usize..(offset as usize + len as usize)])
            .expect("block load");
    }

    fn drive_cursor_first(&self, engine: &mut LsmEngine, cf_id: u32) -> Option<(Vec<u8>, Vec<u8>)> {
        loop {
            let step = {
                let mut cur = engine.cursor_cf(cf_id);
                cur.first().unwrap()
            };
            match step {
                CursorStep::Ready(val) => return val,
                CursorStep::NeedMeta {
                    sst_id,
                    offset,
                    len,
                    ..
                } => {
                    let buf = &self.chunks[&sst_id];
                    engine
                        .on_meta_loaded(sst_id, &buf[offset as usize..(offset as usize + len as usize)])
                        .unwrap();
                }
                CursorStep::NeedBlock {
                    sst_id,
                    offset,
                    len,
                    ..
                } => self.load_block(engine, sst_id, offset, len),
            }
        }
    }
}

#[test]
fn prefix_delta_restart_fuzz_10k_keys() {
    assert_eq!(SST_VERSION, 3);
    let mut rng = Rng(0x5eed_1234_5678_9abc);
    let mut entries: Vec<(Vec<u8>, ValueEntry)> = Vec::with_capacity(10_000);

    // Include empty key + empty value as entry 0.
    entries.push((Vec::new(), ValueEntry::Put(Vec::new())));

    let prefixes = [
        b"cluster/ns/alpha/dir/subdir/".as_slice(),
        b"cluster/ns/alpha/dir/sube/".as_slice(),
        b"cluster/ns/beta/objects/".as_slice(),
        b"z/".as_slice(),
    ];

    for i in 1..10_000usize {
        let pfx = prefixes[i / 2500];
        let mut key = pfx.to_vec();
        key.extend_from_slice(format!("item_{:08x}", i).as_bytes());
        let val = match rng.gen_range(10) {
            0 => ValueEntry::Tombstone,
            1 => ValueEntry::Put(Vec::new()),
            _ => {
                let vlen = rng.gen_range(48) + 1;
                let mut v = vec![0u8; vlen];
                for b in &mut v {
                    *b = (rng.next_u64() & 0xff) as u8;
                }
                ValueEntry::Put(v)
            }
        };
        entries.push((key, val));
    }

    for codec in [CompressionCodec::None, CompressionCodec::Lz4] {
        let mut encoded = Vec::new();
        SstBlock::encode_into_compressed(&entries, codec, &mut encoded);
        let block = SstBlock::decode(&encoded).expect("decode should succeed");
        assert_eq!(block.num_entries() as usize, entries.len());
        assert_eq!(
            block.restart_offsets().len(),
            entries.len().div_ceil(RESTART_INTERVAL)
        );

        // Verify borrowed sequential iteration matches input exactly.
        let mut iter = block.iter();
        for (ek, ev) in &entries {
            let (dk, dv) = iter.next_borrowed().expect("missing entry");
            assert_eq!(dk, ek.as_slice());
            match ev {
                ValueEntry::Put(v) => assert_eq!(dv, Some(v.as_slice())),
                ValueEntry::Tombstone => assert_eq!(dv, None),
            }
        }
        assert!(iter.next_borrowed().is_none());

        // Verify every present key via restart binary search (get_into).
        let mut key_buf = Vec::new();
        for (ek, ev) in &entries {
            let got = block.get_into(ek, &mut key_buf);
            match ev {
                ValueEntry::Put(v) => assert_eq!(got, Some(Some(v.as_slice()))),
                ValueEntry::Tombstone => assert_eq!(got, Some(None)),
            }
        }

        // Verify absent keys return None.
        for i in 0..500usize {
            let probe = format!("cluster/ns/alpha/dir/subdir/missing_{:08x}", i);
            assert!(block.get_into(probe.as_bytes(), &mut key_buf).is_none());
        }

        // Verify first_entry_ge and last_entry_le on boundaries.
        let mut kout = Vec::new();
        let (first_k, first_v) = &entries[0];
        let got_first = block.first_entry_ge(Bound::Unbounded, None, None, &mut kout);
        assert_eq!(got_first.as_ref(), Some(first_v));
        assert_eq!(&kout, first_k);

        let (last_k, last_v) = entries.last().unwrap();
        let got_last = block.last_entry_le(Bound::Unbounded, None, None, &mut kout);
        assert_eq!(got_last.as_ref(), Some(last_v));
        assert_eq!(&kout, last_k);
    }
}

#[test]
fn lz4_compression_shrinks_repetitive_sst_and_tracks_estimated_bytes() {
    let mut b_none = SstBuilder::with_options(4096, 10, CompressionCodec::None);
    let mut b_lz4 = SstBuilder::with_options(4096, 10, CompressionCodec::Lz4);
    let repetitive_val = vec![b'A'; 256];

    for i in 0..1000u32 {
        let key = format!("tenant/0001/bucket/0002/object/{:08}", i).into_bytes();
        b_none
            .add(key.clone(), ValueEntry::Put(repetitive_val.clone()))
            .unwrap();
        b_lz4
            .add(key, ValueEntry::Put(repetitive_val.clone()))
            .unwrap();
    }

    let est_none = b_none.estimated_bytes();
    let est_lz4 = b_lz4.estimated_bytes();
    let r_none = b_none.finish().unwrap();
    let r_lz4 = b_lz4.finish().unwrap();

    assert!(
        est_lz4 < est_none,
        "expected LZ4 estimated_bytes ({est_lz4}) < uncompressed ({est_none})"
    );
    // Note: MZST v3's column_codec already dictionary-encodes repetitive values even
    // with CompressionCodec::None, so LZ4 compresses the remaining key/metadata bytes.
    assert!(
        r_lz4.bytes.len() * 2 < r_none.bytes.len(),
        "expected LZ4 SST ({} bytes) to be <50% of uncompressed ({} bytes)",
        r_lz4.bytes.len(),
        r_none.bytes.len()
    );
}

#[test]
fn lz4_falls_back_to_none_on_incompressible_data() {
    let mut rng = Rng(0xdead_beef_cafe_babe);
    let mut val = vec![0u8; 4096];
    for b in &mut val {
        *b = (rng.next_u64() & 0xff) as u8;
    }
    let entries = [(b"random_key".to_vec(), ValueEntry::Put(val))];
    let mut encoded = Vec::new();
    SstBlock::encode_into_compressed(&entries, CompressionCodec::Lz4, &mut encoded);
    // Tag byte 0 means automatic fallback to CompressionCodec::None.
    assert_eq!(encoded[0], CompressionCodec::None as u8);
    let decoded = SstBlock::decode(&encoded).unwrap();
    assert_eq!(decoded.num_entries(), 1);
}

#[test]
fn shortest_separator_properties() {
    assert_eq!(find_shortest_separator(b"abcd", b"abef"), b"abd");
    assert_eq!(find_shortest_separator(b"ab", b"abc"), b"ab");
    assert_eq!(find_shortest_separator(b"a\xffx", b"b\x00y"), b"a\xffx");
    assert_eq!(find_shortest_separator(b"foo", b"fop"), b"foo");
    assert_eq!(find_shortest_separator(b"alpha", b"gamma"), b"b");

    let mut rng = Rng(0x1122_3344_5566_7788);
    for _ in 0..2000 {
        let len_a = 1 + rng.gen_range(24);
        let len_b = 1 + rng.gen_range(24);
        let mut a: Vec<u8> = (0..len_a).map(|_| (rng.next_u64() & 0xff) as u8).collect();
        let mut b: Vec<u8> = (0..len_b).map(|_| (rng.next_u64() & 0xff) as u8).collect();
        if a == b {
            continue;
        }
        if a > b {
            std::mem::swap(&mut a, &mut b);
        }
        let sep = find_shortest_separator(&a, &b);
        assert!(sep.as_slice() >= a.as_slice(), "sep < a: {sep:?} < {a:?}");
        assert!(sep.as_slice() < b.as_slice(), "sep >= b: {sep:?} >= {b:?}");
        assert!(sep.len() <= a.len(), "sep longer than a");
    }
}

#[test]
fn cursor_hit_bumps_s3fifo_freq_and_resists_scan_eviction() {
    let config = LsmConfig {
        num_levels: 3,
        block_size: 128,
        l0_compaction_trigger: 100,
        max_cached_blocks: 16,
        ..LsmConfig::default()
    };
    let mut engine = LsmEngine::new(config);
    let mut store = TestStore::new();

    // Flush 1 hot SST with key "0000_hot".
    engine.put(b"0000_hot".to_vec(), vec![b'h'; 64], 1);
    let hot_meta = store.flush_cf(&mut engine, 0, 1);
    store.load_meta(&mut engine, &hot_meta);

    // First cursor read loads the block into S3-FIFO Small queue.
    let first = store.drive_cursor_first(&mut engine, 0);
    assert_eq!(first, Some((b"0000_hot".to_vec(), vec![b'h'; 64])));

    // Second cursor read must HIT block cache and bump S3-FIFO freq (> 0).
    let hits_before = engine.block_cache().hits();
    let second = store.drive_cursor_first(&mut engine, 0);
    assert_eq!(second, Some((b"0000_hot".to_vec(), vec![b'h'; 64])));
    assert!(
        engine.block_cache().hits() > hits_before,
        "cursor read must bump S3-FIFO hit counter and freq"
    );

    // Flood cache with 100 cold single-access blocks (each fetched once, never re-hit).
    for i in 1..=100u64 {
        engine.put(format!("cold_{:04}", i).into_bytes(), vec![b'c'; 64], 10 + i);
        let m = store.flush_cf(&mut engine, 0, 10 + i);
        store.load_meta(&mut engine, &m);
        let first_step = engine.get_cf(0, format!("cold_{:04}", i).as_bytes());
        if let LsmGet::NeedBlock {
            sst_id,
            offset,
            len,
            ..
        } = first_step
        {
            store.load_block(&mut engine, sst_id, offset, len);
        }
    }

    assert!(engine.block_cache().evictions() > 0);
    assert!(
        engine.block_cache().peek((hot_meta.sst_id, 0)).is_some(),
        "hot block touched via LsmCursor must survive cold scan eviction"
    );
}

#[test]
fn compact_all_cf_and_bottom_level_tombstone_self_compaction_and_pool_ids() {
    let config = LsmConfig {
        num_levels: 3,
        block_size: 128,
        l0_compaction_trigger: 100,
        target_sst_bytes: 1024 * 1024,
        tombstone_compaction_ratio: 0.25,
        level_pool_ids: vec![10, 20, 30],
        level_compression: vec![
            CompressionCodec::None,
            CompressionCodec::Lz4,
            CompressionCodec::Lz4,
        ],
        ..LsmConfig::default()
    };
    let mut engine = LsmEngine::new(config);
    let mut store = TestStore::new();

    // Flush 20 live keys into L0 (pool_id = 10).
    for i in 0..20u32 {
        engine.put(format!("k{:03}", i).into_bytes(), b"val".to_vec(), i as u64 + 1);
    }
    let m1 = store.flush_cf(&mut engine, 0, 20);
    assert_eq!(m1.pool_id, 10);

    // Delete 10 of those keys in a second L0 SST.
    for i in 0..10u32 {
        engine.delete(format!("k{:03}", i).into_bytes(), 100 + i as u64);
    }
    store.flush_cf(&mut engine, 0, 110);

    // Major compaction collapses L0..L2 -> bottom level L2 (pool_id = 30), stripping all tombstones.
    let job = engine.compact_all_cf(0).expect("major compaction job");
    assert_eq!(job.target_level, 2);
    assert!(job.is_bottom_level);
    let refs: Vec<&[u8]> = job
        .input_ssts
        .iter()
        .map(|m| store.chunks[&m.sst_id].as_slice())
        .collect();
    let res = engine
        .build_compaction_cf(0, &job, &refs, 500)
        .expect("build major compaction");
    assert_eq!(res.new_ssts.len(), 1);
    let (bottom_meta, bottom_bytes) = &res.new_ssts[0];
    assert_eq!(bottom_meta.level, 2);
    assert_eq!(bottom_meta.pool_id, 30);
    assert_eq!(bottom_meta.num_entries, 10);
    assert_eq!(bottom_meta.tombstone_count, 0);

    store.chunks.insert(bottom_meta.sst_id, bottom_bytes.clone());
    engine.commit_compaction_cf(0, res.new_manifest, &res.obsolete_ssts);
    assert!(engine.manifest().levels[0].is_empty());
    assert_eq!(engine.manifest().levels[2].len(), 1);

    // Now test bottom-level Lmax tombstone self-compaction:
    // Inject a bottom-level SST with 50% tombstones directly into L2.
    let mut b = SstBuilder::with_options(128, 10, CompressionCodec::Lz4);
    for i in 0..10u32 {
        let k = format!("z{:03}", i).into_bytes();
        let v = if i % 2 == 0 {
            ValueEntry::Tombstone
        } else {
            ValueEntry::Put(b"live".to_vec())
        };
        b.add(k, v).unwrap();
    }
    let built = b.finish().unwrap();
    let self_meta = SstMeta {
        sst_id: engine.manifest().next_sst_id,
        chunk_id: 777,
        level: 2,
        size_bytes: built.bytes.len() as u64,
        min_key: built.min_key,
        max_key: built.max_key,
        num_entries: built.num_entries,
        footer_off: built.footer_off,
        index_off: built.index_off,
        index_len: built.index_len,
        bloom_off: built.bloom_off,
        bloom_len: built.bloom_len,
        chunk_id_hi: 0,
        clamp_low: None,
        clamp_high: None,
        shared: false,
        tombstone_count: built.tombstone_count,
        pool_id: 30,
    };
    store.chunks.insert(self_meta.sst_id, built.bytes);
    let mut patched = engine.manifest().clone();
    patched.next_sst_id += 1;
    patched.levels[2].push(self_meta.clone());
    engine = LsmEngine::open(engine.config().clone(), patched);

    let self_job = engine.pick_compaction_cf(0).expect("self-compaction job");
    assert_eq!(self_job.source_level, 2);
    assert_eq!(self_job.target_level, 2);
    assert!(self_job.is_bottom_level);
    let self_refs: Vec<&[u8]> = self_job
        .input_ssts
        .iter()
        .map(|m| store.chunks[&m.sst_id].as_slice())
        .collect();
    let self_res = engine
        .build_compaction_cf(0, &self_job, &self_refs, 888)
        .unwrap();
    assert_eq!(self_res.new_ssts[0].0.num_entries, 5);
    assert_eq!(self_res.new_ssts[0].0.tombstone_count, 0);

    // Commit self-compaction and read back all 5 surviving live values.
    let (comp_meta, comp_bytes) = self_res.new_ssts[0].clone();
    store.chunks.insert(comp_meta.sst_id, comp_bytes);
    engine.commit_compaction_cf(0, self_res.new_manifest, &self_res.obsolete_ssts);
    store.load_meta(&mut engine, &comp_meta);
    for i in 0..10u32 {
        let key = format!("z{:03}", i).into_bytes();
        let expected = if i % 2 == 0 {
            None
        } else {
            Some(b"live".to_vec())
        };
        let got = loop {
            match engine.get_cf(0, &key) {
                LsmGet::Hit(v) => break v,
                LsmGet::NeedBlock {
                    sst_id,
                    offset,
                    len,
                    ..
                } => store.load_block(&mut engine, sst_id, offset, len),
                LsmGet::NeedMeta { .. } => panic!("meta already loaded"),
            }
        };
        assert_eq!(got, expected, "key z{i:03} mismatch after self-compaction");
    }
}

#[test]
fn smart_victim_picker_prefers_higher_tombstones_over_index_zero() {
    let config = LsmConfig {
        num_levels: 3,
        l0_compaction_trigger: 10,
        level_size_base_bytes: 500,
        level_size_multiplier: 2,
        tombstone_compaction_ratio: 0.99, // Disable Priority 3 so Priority 2 runs.
        ..LsmConfig::default()
    };
    let mut manifest = morze_lsm::LsmManifest::new(3);
    let make_meta = |sst_id: u64, min: &[u8], max: &[u8], size: u64, entries: u64, tombs: u64| SstMeta {
        sst_id,
        chunk_id: sst_id,
        level: 1,
        size_bytes: size,
        min_key: min.to_vec(),
        max_key: max.to_vec(),
        num_entries: entries,
        footer_off: 0,
        index_off: 0,
        index_len: 0,
        bloom_off: 0,
        bloom_len: 0,
        chunk_id_hi: 0,
        clamp_low: None,
        clamp_high: None,
        shared: false,
        tombstone_count: tombs,
        pool_id: 0,
    };

    // Index 0: zero tombstones, 400 bytes.
    manifest.levels[1].push(make_meta(1, b"a00", b"a99", 400, 100, 0));
    // Index 1: 60% tombstones, 400 bytes -> MUST be chosen over index 0.
    manifest.levels[1].push(make_meta(2, b"b00", b"b99", 400, 100, 60));

    let engine = LsmEngine::open(config, manifest);
    let job = engine.pick_compaction_cf(0).expect("priority 2 job");
    assert_eq!(job.source_level, 1);
    assert_eq!(job.target_level, 2);
    assert_eq!(job.input_ssts[0].sst_id, 2);
}

#[test]
fn l0_backpressure_threshold() {
    let config = LsmConfig {
        l0_backpressure_threshold: 3,
        l0_compaction_trigger: 10,
        ..LsmConfig::default()
    };
    let mut engine = LsmEngine::new(config);
    let mut store = TestStore::new();

    for i in 0..2u64 {
        engine.put(format!("k{i}").into_bytes(), b"v".to_vec(), i + 1);
        store.flush_cf(&mut engine, 0, i + 1);
        assert!(!engine.is_l0_backpressured(0));
    }
    engine.put(b"k2".to_vec(), b"v".to_vec(), 3);
    store.flush_cf(&mut engine, 0, 3);
    assert!(engine.is_l0_backpressured(0));
    assert!(!engine.is_l0_backpressured(1));

    // Compaction clears backpressure.
    let job = engine.compact_all_cf(0).expect("compact all");
    let refs: Vec<&[u8]> = job
        .input_ssts
        .iter()
        .map(|m| store.chunks[&m.sst_id].as_slice())
        .collect();
    let res = engine
        .build_compaction_cf(0, &job, &refs, 99)
        .unwrap();
    engine.commit_compaction_cf(0, res.new_manifest, &res.obsolete_ssts);
    assert!(!engine.is_l0_backpressured(0));

    // threshold == 0 disables backpressure entirely.
    let disabled_cfg = LsmConfig {
        l0_backpressure_threshold: 0,
        l0_compaction_trigger: 100,
        ..LsmConfig::default()
    };
    let mut disabled = LsmEngine::new(disabled_cfg);
    for i in 0..5u64 {
        disabled.put(format!("d{i}").into_bytes(), b"v".to_vec(), i + 1);
        store.flush_cf(&mut disabled, 0, i + 1);
        assert!(!disabled.is_l0_backpressured(0));
    }
}

fn wrap_framed(codec: u8, uncomp_len: u32, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(1 + 4 + body.len() + 4);
    out.push(codec);
    out.extend_from_slice(&uncomp_len.to_le_bytes());
    out.extend_from_slice(body);
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&out);
    out.extend_from_slice(&hasher.finalize().to_le_bytes());
    out
}

#[test]
fn block_decode_rejects_bad_codec_and_restart_corruption() {
    let entries = [(b"k1".to_vec(), ValueEntry::Put(b"v1".to_vec()))];
    let mut encoded = Vec::new();
    SstBlock::encode_into(&entries, &mut encoded);

    // Flip codec tag to unknown value 99 and recompute CRC.
    let mut bad_codec = encoded.clone();
    bad_codec[0] = 99;
    let payload_len = bad_codec.len() - 4;
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&bad_codec[..payload_len]);
    bad_codec[payload_len..].copy_from_slice(&hasher.finalize().to_le_bytes());
    assert!(matches!(
        SstBlock::decode(&bad_codec),
        Err(SstError::InvalidEncoding(_))
    ));

    // Set uncompressed length above 64 MiB limit.
    let mut huge_len = encoded.clone();
    huge_len[1..5].copy_from_slice(&(u32::MAX).to_le_bytes());
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&huge_len[..payload_len]);
    huge_len[payload_len..].copy_from_slice(&hasher.finalize().to_le_bytes());
    assert!(matches!(
        SstBlock::decode(&huge_len),
        Err(SstError::InvalidEncoding(_))
    ));

    // uncomp_len mismatch for CompressionCodec::None.
    let raw_mismatch = wrap_framed(CompressionCodec::None as u8, 12, b"short");
    assert!(matches!(
        SstBlock::decode(&raw_mismatch),
        Err(SstError::InvalidEncoding(_))
    ));

    // Corrupt LZ4 body with valid CRC.
    let bad_lz4 = wrap_framed(CompressionCodec::Lz4 as u8, 64, &[0xff, 0xee, 0xdd, 0xcc]);
    assert!(matches!(
        SstBlock::decode(&bad_lz4),
        Err(SstError::InvalidEncoding(_))
    ));

    // restarts[0] != 0.
    let mut r0_nonzero = Vec::new();
    let mut key_sec = Vec::new();
    key_sec.extend_from_slice(&[0, 1, b'k']);
    key_sec.extend_from_slice(&1u32.to_le_bytes()); // restarts[0] = 1 != 0
    key_sec.extend_from_slice(&1u32.to_le_bytes()); // restart_count = 1
    r0_nonzero.extend_from_slice(&1u16.to_le_bytes()); // num_rows = 1
    r0_nonzero.push(0u8); // RawKv
    r0_nonzero.extend_from_slice(&(key_sec.len() as u32).to_le_bytes());
    r0_nonzero.extend_from_slice(&key_sec);
    r0_nonzero.push(1u8); // AllNull tombstone header
    let framed = wrap_framed(0, r0_nonzero.len() as u32, &r0_nonzero);
    assert!(matches!(
        SstBlock::decode(&framed),
        Err(SstError::InvalidEncoding(_))
    ));

    // Non-ascending restart offsets.
    let mut r_non_asc = Vec::new();
    let mut key_sec = Vec::new();
    key_sec.extend_from_slice(&[0, 1, b'k']);
    key_sec.extend_from_slice(&0u32.to_le_bytes()); // restarts[0] = 0
    key_sec.extend_from_slice(&0u32.to_le_bytes()); // restarts[1] = 0 (not strictly ascending)
    key_sec.extend_from_slice(&2u32.to_le_bytes()); // restart_count = 2
    r_non_asc.extend_from_slice(&2u16.to_le_bytes()); // num_rows = 2
    r_non_asc.push(0u8); // RawKv
    r_non_asc.extend_from_slice(&(key_sec.len() as u32).to_le_bytes());
    r_non_asc.extend_from_slice(&key_sec);
    r_non_asc.push(1u8);
    let framed = wrap_framed(0, r_non_asc.len() as u32, &r_non_asc);
    assert!(matches!(
        SstBlock::decode(&framed),
        Err(SstError::InvalidEncoding(_))
    ));

    // Restart offset >= data_end.
    let mut r_oob = Vec::new();
    let mut key_sec = Vec::new();
    key_sec.extend_from_slice(&[0, 1, b'k']);
    key_sec.extend_from_slice(&3u32.to_le_bytes()); // data_end == 3 -> OOB
    key_sec.extend_from_slice(&1u32.to_le_bytes()); // restart_count = 1
    r_oob.extend_from_slice(&1u16.to_le_bytes());
    r_oob.push(0u8);
    r_oob.extend_from_slice(&(key_sec.len() as u32).to_le_bytes());
    r_oob.extend_from_slice(&key_sec);
    r_oob.push(1u8);
    let framed = wrap_framed(0, r_oob.len() as u32, &r_oob);
    assert!(matches!(
        SstBlock::decode(&framed),
        Err(SstError::InvalidEncoding(_))
    ));

    // restart_count == 0 on non-empty block.
    let mut r_empty = Vec::new();
    let mut key_sec = Vec::new();
    key_sec.extend_from_slice(&[0, 1, b'k']);
    key_sec.extend_from_slice(&0u32.to_le_bytes()); // restart_count = 0
    r_empty.extend_from_slice(&1u16.to_le_bytes());
    r_empty.push(0u8);
    r_empty.extend_from_slice(&(key_sec.len() as u32).to_le_bytes());
    r_empty.extend_from_slice(&key_sec);
    r_empty.push(1u8);
    let framed = wrap_framed(0, r_empty.len() as u32, &r_empty);
    assert!(matches!(
        SstBlock::decode(&framed),
        Err(SstError::InvalidEncoding(_))
    ));

    // Trailer overflow (restart_count = u32::MAX).
    let mut r_overflow = Vec::new();
    let key_sec = u32::MAX.to_le_bytes();
    r_overflow.extend_from_slice(&1u16.to_le_bytes());
    r_overflow.push(0u8);
    r_overflow.extend_from_slice(&(key_sec.len() as u32).to_le_bytes());
    r_overflow.extend_from_slice(&key_sec);
    r_overflow.push(1u8);
    let framed = wrap_framed(0, r_overflow.len() as u32, &r_overflow);
    assert!(matches!(
        SstBlock::decode(&framed),
        Err(SstError::Truncated) | Err(SstError::InvalidEncoding(_))
    ));

    // Truncated / overflowing varint at a restart offset is rejected strictly on decode.
    let mut bad_varint = Vec::new();
    let mut key_sec = Vec::new();
    key_sec.extend_from_slice(&[0x80; 11]); // 11 continuation bytes -> varint too long
    key_sec.extend_from_slice(&0u32.to_le_bytes()); // restarts[0] = 0
    key_sec.extend_from_slice(&1u32.to_le_bytes()); // restart_count = 1
    bad_varint.extend_from_slice(&1u16.to_le_bytes());
    bad_varint.push(0u8);
    bad_varint.extend_from_slice(&(key_sec.len() as u32).to_le_bytes());
    bad_varint.extend_from_slice(&key_sec);
    bad_varint.push(1u8);
    let framed = wrap_framed(0, bad_varint.len() as u32, &bad_varint);
    assert!(matches!(
        SstBlock::decode(&framed),
        Err(SstError::InvalidEncoding("varint too long"))
    ));

    // Wrong footer version.
    let footer = SstFooter {
        index_off: 100,
        index_len: 20,
        bloom_off: 120,
        bloom_len: 16,
        num_entries: 5,
        num_blocks: 1,
    };
    let mut fbytes = footer.encode();
    fbytes[4..6].copy_from_slice(&99u16.to_le_bytes());
    assert!(matches!(
        SstFooter::decode(&fbytes),
        Err(SstError::UnsupportedVersion(99))
    ));
}

#[test]
fn meta_cache_oversized_guard_and_overwrite_gen_safety() {
    let mut mc = ByteMetaCache::new(200, 1);
    mc.insert(1, 0, 100, "l0_pinned");
    mc.insert(2, 1, 100, "l1_pinned");

    // Oversized entry must be ignored without evicting pinned L0/L1 entries.
    mc.insert(99, 2, 500, "too_big");
    assert!(mc.get(1).is_some());
    assert!(mc.get(2).is_some());
    assert!(mc.get(99).is_none());
    assert_eq!(mc.current_bytes(), 200);

    // Overwrite-generation safety: refreshing an existing sst_id must not cause
    // stale queue entries to prematurely evict the refreshed entry.
    let mut mc2 = ByteMetaCache::new(300, 1);
    mc2.insert(10, 2, 100, "v1");
    mc2.insert(11, 2, 100, "other_a");
    for i in 2..=5 {
        mc2.insert(10, 2, 100, format!("v{i}").leak());
    }
    // Insert a third cold entry (total 300 == budget): nothing should be evicted.
    mc2.insert(12, 2, 100, "other_b");
    assert_eq!(mc2.get(10).copied(), Some("v5"));
    assert!(mc2.get(11).is_some());
    assert!(mc2.get(12).is_some());

    // Insert a fourth cold entry: oldest unrefreshed entry 11 should be evicted, not 10.
    mc2.insert(13, 2, 100, "other_c");
    assert_eq!(mc2.get(10).copied(), Some("v5"));
    assert!(mc2.get(11).is_none());
    assert!(mc2.get(12).is_some());
    assert!(mc2.get(13).is_some());
}

#[test]
fn meta_cache_point_lookup_freq_resists_cold_l2_eviction() {
    let config = LsmConfig {
        num_levels: 3,
        block_size: 128,
        l0_compaction_trigger: 100,
        max_meta_cache_bytes: 512,
        ..LsmConfig::default()
    };
    let mut mc = ByteMetaCache::new(config.max_meta_cache_bytes, 1);
    mc.insert(1, 2, 128, "hot_l2");
    // Bump freq via get_arc (matching lookup_in_sst and scan_prefix).
    assert!(mc.get_arc(1).is_some());
    assert!(mc.get_arc(1).is_some());
    assert_eq!(mc.hits(), 2);

    // Flood cold L2 entries to fill and evict from the cache.
    for id in 2..=10u64 {
        mc.insert(id, 2, 128, "cold_l2");
    }
    assert!(mc.evictions() > 0);
    assert!(
        mc.get(1).is_some(),
        "frequently accessed L2 meta entry must resist cold scan eviction"
    );
}

#[test]
fn smart_victim_picker_tie_breaks_by_overlap_ratio() {
    let config = LsmConfig {
        num_levels: 3,
        l0_compaction_trigger: 10,
        level_size_base_bytes: 500,
        level_size_multiplier: 2,
        tombstone_compaction_ratio: 0.99,
        ..LsmConfig::default()
    };
    let mut manifest = LsmManifest::new(3);
    let make_meta =
        |sst_id: u64, level: u32, min: &[u8], max: &[u8], size: u64, entries: u64, tombs: u64| {
            SstMeta {
                sst_id,
                chunk_id: sst_id,
                level,
                size_bytes: size,
                min_key: min.to_vec(),
                max_key: max.to_vec(),
                num_entries: entries,
                footer_off: 0,
                index_off: 0,
                index_len: 0,
                bloom_off: 0,
                bloom_len: 0,
                chunk_id_hi: 0,
                clamp_low: None,
                clamp_high: None,
                shared: false,
                tombstone_count: tombs,
                pool_id: 0,
            }
        };

    // Both L1 SSTs have identical 10% tombstone ratio and size 400.
    manifest.levels[1].push(make_meta(1, 1, b"a00", b"a99", 400, 100, 10));
    manifest.levels[1].push(make_meta(2, 1, b"b00", b"b99", 400, 100, 10));
    // L2 heavily overlaps SST 1 (2000 bytes) and barely overlaps SST 2 (100 bytes).
    manifest.levels[2].push(make_meta(10, 2, b"a00", b"a99", 2000, 500, 0));
    manifest.levels[2].push(make_meta(11, 2, b"b00", b"b50", 100, 20, 0));

    let engine = LsmEngine::open(config, manifest);
    let job = engine.pick_compaction_cf(0).expect("priority 2 job");
    assert_eq!(job.input_ssts[0].sst_id, 2);
}

#[test]
fn manifest_v2_round_trip_with_nonzero_pool_id() {
    let mut manifest = LsmManifest::new(3);
    manifest.levels[1].push(SstMeta {
        sst_id: 42,
        chunk_id: 1001,
        level: 1,
        size_bytes: 4096,
        min_key: b"aaa".to_vec(),
        max_key: b"zzz".to_vec(),
        num_entries: 100,
        footer_off: 4032,
        index_off: 3900,
        index_len: 100,
        bloom_off: 4000,
        bloom_len: 32,
        chunk_id_hi: 7,
        clamp_low: Some(b"bbb".to_vec()),
        clamp_high: Some(b"yyy".to_vec()),
        shared: true,
        tombstone_count: 15,
        pool_id: 77,
    });
    let encoded = manifest.encode();
    let decoded = LsmManifest::decode(&encoded).expect("decode manifest v2");
    assert_eq!(decoded.levels[1][0].pool_id, 77);
    assert_eq!(decoded.levels[1][0].chunk_id_hi, 7);
    assert_eq!(decoded.levels[1][0].tombstone_count, 15);
    assert!(decoded.levels[1][0].shared);
}

#[test]
fn compact_all_cf_empty_and_nonzero_cf_id() {
    let config = LsmConfig {
        num_levels: 3,
        l0_compaction_trigger: 100,
        level_pool_ids: vec![1, 2, 3],
        ..LsmConfig::default()
    };
    let mut engine = LsmEngine::new(config);
    let mut store = TestStore::new();

    // Empty CF returns None.
    assert!(engine.compact_all_cf(0).is_none());
    assert!(engine.compact_all_cf(42).is_none());

    // Populate non-zero CF 42 and verify compact_all_cf builds a job for it.
    engine.put_cf(42, b"cf42_a".to_vec(), b"v1".to_vec(), 1);
    engine.delete_cf(42, b"cf42_a".to_vec(), 2);
    engine.put_cf(42, b"cf42_b".to_vec(), b"v2".to_vec(), 3);
    store.flush_cf(&mut engine, 42, 3);

    assert!(engine.compact_all_cf(0).is_none());
    let job = engine.compact_all_cf(42).expect("cf 42 compaction job");
    assert_eq!(job.target_level, 2);
    assert!(job.is_bottom_level);
    let refs: Vec<&[u8]> = job
        .input_ssts
        .iter()
        .map(|m| store.chunks[&m.sst_id].as_slice())
        .collect();
    let res = engine
        .build_compaction_cf(42, &job, &refs, 1234)
        .unwrap();
    assert_eq!(res.new_ssts[0].0.pool_id, 3);
    assert_eq!(res.new_ssts[0].0.num_entries, 1);
    assert_eq!(res.new_ssts[0].0.tombstone_count, 0);
    engine.commit_compaction_cf(42, res.new_manifest, &res.obsolete_ssts);
    assert_eq!(engine.manifest().cf_levels(42).unwrap()[2].len(), 1);
}

#[test]
fn shared_lane_block_cache_hits_and_evicts_across_shards() {
    let config = LsmConfig {
        num_levels: 3,
        l0_compaction_trigger: 100,
        ..LsmConfig::default()
    };
    let mut store = TestStore::new();

    // Build an SST in shard 1.
    let shared_init = unsafe { LaneBlockCache::with_byte_limit(1024 * 1024) };
    let mut shard1 = LsmEngine::open_with_shared_cache(
        config.clone(),
        LsmManifest::new(config.num_levels),
        shared_init.clone(),
    );
    shard1.put_cf(0, b"shared_key".to_vec(), vec![b'x'; 256], 1);
    let meta1 = store.flush_cf(&mut shard1, 0, 1);

    // First lookup in shard 1 misses metadata, then misses the shared block cache,
    // loads the block into `shared_init`, and hits on retry.
    match shard1.get(b"shared_key") {
        LsmGet::NeedMeta { sst_id, .. } => {
            assert_eq!(sst_id, meta1.sst_id);
            store.load_meta(&mut shard1, &meta1);
        }
        other => panic!("expected NeedMeta, got {other:?}"),
    }
    let block_bytes = match shard1.get(b"shared_key") {
        LsmGet::NeedBlock {
            sst_id,
            offset,
            len,
            ..
        } => {
            store.load_block(&mut shard1, sst_id, offset, len);
            len as usize
        }
        other => panic!("expected NeedBlock, got {other:?}"),
    };
    assert_eq!(shard1.get(b"shared_key"), LsmGet::Hit(Some(vec![b'x'; 256])));
    assert_eq!(shard1.block_cache().len(), 0);
    assert_eq!(shared_init.len(), 1);
    assert_eq!(shared_init.misses(), 1);
    assert_eq!(shared_init.hits(), 1);

    // Measure the exact estimated size of the decoded cached block.
    let one_block_bytes = shared_init.current_bytes();
    assert!(one_block_bytes >= block_bytes || one_block_bytes > 0);

    // Build a tight byte-bounded cache that fits exactly one of these blocks.
    let shared = unsafe { LaneBlockCache::with_byte_limit(one_block_bytes) };
    let mut shard1 = LsmEngine::open_with_shared_cache(
        config.clone(),
        shard1.manifest().clone(),
        shared.clone(),
    );
    match shard1.get(b"shared_key") {
        LsmGet::NeedMeta { .. } => store.load_meta(&mut shard1, &meta1),
        other => panic!("expected NeedMeta, got {other:?}"),
    }
    match shard1.get(b"shared_key") {
        LsmGet::NeedBlock {
            sst_id,
            offset,
            len,
            ..
        } => store.load_block(&mut shard1, sst_id, offset, len),
        other => panic!("expected NeedBlock, got {other:?}"),
    }
    assert_eq!(shard1.get(b"shared_key"), LsmGet::Hit(Some(vec![b'x'; 256])));
    assert_eq!(shared.len(), 1);
    assert_eq!(shared.misses(), 1);
    assert_eq!(shared.hits(), 1);

    // Shard 2 references the SAME (chunk_id_128, block_offset) under a different sst_id.
    let mut meta2_shared = meta1.clone();
    meta2_shared.sst_id = meta1.sst_id + 100;
    let mut m2 = LsmManifest::new(config.num_levels);
    m2.levels[0].push(meta2_shared.clone());
    let mut shard2 = LsmEngine::open(config.clone(), m2);
    shard2.set_shared_block_cache(shared.clone());
    let raw1 = store.chunks[&meta1.sst_id].clone();
    store.chunks.insert(meta2_shared.sst_id, raw1);

    match shard2.get(b"shared_key") {
        LsmGet::NeedMeta { .. } => store.load_meta(&mut shard2, &meta2_shared),
        other => panic!("expected NeedMeta, got {other:?}"),
    }
    // Must hit the shared block cache immediately without NeedBlock!
    assert_eq!(shard2.get(b"shared_key"), LsmGet::Hit(Some(vec![b'x'; 256])));
    assert_eq!(shard2.block_cache().len(), 0);
    assert_eq!(shared.hits(), 2);
    assert_eq!(shared.misses(), 1);
    assert_eq!(shared.evictions(), 0);

    // Loading a second distinct chunk's block into shard 2 must evict shard 1's block
    // under the shared byte budget.
    shard2.put_cf(0, b"other_key".to_vec(), vec![b'y'; 256], 2);
    let meta2_other = store.flush_cf(&mut shard2, 0, 2);
    match shard2.get(b"other_key") {
        LsmGet::NeedMeta { .. } => store.load_meta(&mut shard2, &meta2_other),
        other => panic!("expected NeedMeta, got {other:?}"),
    }
    match shard2.get(b"other_key") {
        LsmGet::NeedBlock {
            sst_id,
            offset,
            len,
            ..
        } => store.load_block(&mut shard2, sst_id, offset, len),
        other => panic!("expected NeedBlock, got {other:?}"),
    }
    assert_eq!(shard2.get(b"other_key"), LsmGet::Hit(Some(vec![b'y'; 256])));
    assert_eq!(shared.len(), 1);
    assert_eq!(shared.evictions(), 1);
    assert!(shared.current_bytes() <= shared.max_bytes());
    assert_eq!(shared.hits(), 3);
    assert_eq!(shared.misses(), 2);
}

#[test]
fn l2_compression_config_level_selection() {
    let mut cfg = LsmConfig::default();
    assert_eq!(cfg.l2_compression, None);
    assert_eq!(cfg.compression_for_level(0), CompressionCodec::Lz4);
    assert_eq!(cfg.compression_for_level(1), CompressionCodec::Lz4);
    assert_eq!(cfg.compression_for_level(2), CompressionCodec::Lz4);
    assert_eq!(cfg.compression_for_level(3), CompressionCodec::Lz4);

    cfg.l2_compression = Some(CompressionCodec::Zstd);
    assert_eq!(cfg.compression_for_level(0), CompressionCodec::Lz4);
    assert_eq!(cfg.compression_for_level(1), CompressionCodec::Lz4);
    assert_eq!(cfg.compression_for_level(2), CompressionCodec::Zstd);
    assert_eq!(cfg.compression_for_level(5), CompressionCodec::Zstd);

    // Explicit `level_compression` entry overrides `l2_compression`.
    cfg.level_compression = vec![
        CompressionCodec::None,
        CompressionCodec::Lz4,
        CompressionCodec::None,
    ];
    assert_eq!(cfg.compression_for_level(0), CompressionCodec::None);
    assert_eq!(cfg.compression_for_level(1), CompressionCodec::Lz4);
    assert_eq!(cfg.compression_for_level(2), CompressionCodec::None);
    assert_eq!(cfg.compression_for_level(3), CompressionCodec::Zstd);
}

#[test]
fn zstd_block_round_trip_fallback_and_negative_cases() {
    assert_eq!(
        CompressionCodec::from_tag(CompressionCodec::Zstd as u8),
        Ok(CompressionCodec::Zstd)
    );

    // 1. Compressible block uses Zstd tag and round-trips cleanly.
    let mut entries = Vec::new();
    for i in 0..64u32 {
        entries.push((
            format!("zstd/prefix/key/{i:06}").into_bytes(),
            ValueEntry::Put(vec![b'a'; 256]),
        ));
    }
    let mut encoded_zstd = Vec::new();
    let mut encoded_none = Vec::new();
    SstBlock::encode_into_compressed(&entries, CompressionCodec::Zstd, &mut encoded_zstd);
    SstBlock::encode_into_compressed(&entries, CompressionCodec::None, &mut encoded_none);
    assert_eq!(encoded_zstd[0], CompressionCodec::Zstd as u8);
    assert!(
        encoded_zstd.len() < encoded_none.len(),
        "expected zstd ({}) < none ({})",
        encoded_zstd.len(),
        encoded_none.len()
    );
    let decoded = SstBlock::decode(&encoded_zstd).unwrap();
    assert_eq!(decoded.to_entries(), entries);

    // 2. Non-shrinking (high-entropy) block falls back cleanly to CompressionCodec::None.
    let mut x = 0x1234_5678_9abc_def0u64;
    let mut random_val = vec![0u8; 512];
    for b in &mut random_val {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        *b = x as u8;
    }
    let rand_entries = vec![(b"rand".to_vec(), ValueEntry::Put(random_val))];
    let mut encoded_rand = Vec::new();
    SstBlock::encode_into_compressed(&rand_entries, CompressionCodec::Zstd, &mut encoded_rand);
    assert_eq!(encoded_rand[0], CompressionCodec::None as u8);
    assert_eq!(SstBlock::decode(&encoded_rand).unwrap().to_entries(), rand_entries);

    // 3. Corrupt Zstd body with valid CRC is rejected.
    let bad_zstd = wrap_framed(CompressionCodec::Zstd as u8, 64, &[0x28, 0xb5, 0x2f, 0xfd, 0xff]);
    assert!(matches!(
        SstBlock::decode(&bad_zstd),
        Err(SstError::InvalidEncoding(_))
    ));

    // 4. Truncated Zstd frame is rejected.
    let trunc_zstd = wrap_framed(CompressionCodec::Zstd as u8, 128, &[0x28, 0xb5]);
    assert!(matches!(
        SstBlock::decode(&trunc_zstd),
        Err(SstError::InvalidEncoding(_))
    ));

    // 5. Oversized uncompressed length header (> MAX_DECOMPRESSED_BLOCK_BYTES) is rejected
    // before decompression / allocation.
    let huge_zstd = wrap_framed(CompressionCodec::Zstd as u8, u32::MAX, &[]);
    assert!(matches!(
        SstBlock::decode(&huge_zstd),
        Err(SstError::InvalidEncoding("uncompressed block size exceeds limit"))
    ));
}

#[test]
fn lz4_all_zero_64k_round_trip_and_ratio_limit() {
    let entries = vec![(b"zero".to_vec(), ValueEntry::Put(vec![0u8; 64 * 1024]))];
    let mut encoded = Vec::new();
    SstBlock::encode_into_compressed(&entries, CompressionCodec::Lz4, &mut encoded);
    assert_eq!(encoded[0], CompressionCodec::Lz4 as u8);
    assert_eq!(SstBlock::decode(&encoded).unwrap().to_entries(), entries);

    // Forged header claiming 64 MiB uncompressed from a 1-byte body is rejected.
    let forged = wrap_framed(CompressionCodec::Lz4 as u8, 64 * 1024 * 1024, &[0u8]);
    assert!(matches!(
        SstBlock::decode(&forged),
        Err(SstError::InvalidEncoding("lz4 uncompressed size exceeds ratio limit"))
    ));
}
