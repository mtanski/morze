//! Comprehensive tests for manifest v2, multi-CF engine, split clamping,
//! streaming compaction, compaction triggers, and bidirectional sans-IO cursor.

use std::collections::{BTreeMap, HashMap};

use morze_lsm::{
    CursorStep, LsmConfig, LsmEngine, LsmGet, LsmManifest, ManifestError, SstBuilder, SstMeta,
    ValueEntry, MANIFEST_MAGIC, MANIFEST_VERSION, MAX_KEY_BYTES,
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

struct ChunkStore {
    next_chunk_id: u128,
    chunks: HashMap<u64, Vec<u8>>,
}

impl ChunkStore {
    fn new() -> Self {
        Self {
            next_chunk_id: 1,
            chunks: HashMap::new(),
        }
    }

    fn flush_cf(&mut self, engine: &mut LsmEngine, cf_id: u32, lsn: u64) -> Option<SstMeta> {
        engine.freeze_memtable_cf(cf_id);
        let cid = self.next_chunk_id;
        let lo = cid as u64;
        let hi = (cid >> 64) as u64;
        let (meta, bytes) = engine.build_l0_sst_cf(cf_id, lo, hi)?;
        self.next_chunk_id += 1;
        self.chunks.insert(meta.sst_id, bytes);
        engine.commit_flush_cf(cf_id, meta.clone(), lsn);
        Some(meta)
    }

    fn compact_cf(&mut self, engine: &mut LsmEngine, cf_id: u32) -> usize {
        let mut count = 0;
        while let Some(job) = engine.pick_compaction_cf(cf_id) {
            let inputs: Vec<&[u8]> = job
                .input_ssts
                .iter()
                .map(|m| self.chunks.get(&m.sst_id).unwrap().as_slice())
                .collect();
            let cid = self.next_chunk_id;
            let res = engine
                .build_compaction_cf(cf_id, &job, &inputs, cid)
                .expect("compaction failed");
            self.next_chunk_id += res.new_ssts.len().max(1) as u128;
            for (meta, bytes) in &res.new_ssts {
                self.chunks.insert(meta.sst_id, bytes.clone());
            }
            engine.commit_compaction_cf(cf_id, res.new_manifest, &res.obsolete_ssts);
            count += 1;
        }
        count
    }

    fn drive_get_cf(&self, engine: &mut LsmEngine, cf_id: u32, key: &[u8]) -> Option<Vec<u8>> {
        for _ in 0..1024 {
            match engine.get_cf(cf_id, key) {
                LsmGet::Hit(val) => return val,
                LsmGet::NeedMeta {
                    sst_id,
                    offset,
                    len,
                    ..
                } => {
                    let bytes = self.chunks.get(&sst_id).expect("missing chunk");
                    let start = offset as usize;
                    engine
                        .on_meta_loaded(sst_id, &bytes[start..start + len as usize])
                        .unwrap();
                }
                LsmGet::NeedBlock {
                    sst_id,
                    offset,
                    len,
                    ..
                } => {
                    let bytes = self.chunks.get(&sst_id).expect("missing chunk");
                    let start = offset as usize;
                    engine
                        .on_block_loaded(sst_id, offset, &bytes[start..start + len as usize])
                        .unwrap();
                }
            }
        }
        panic!("drive_get_cf did not converge");
    }

    fn drive_cursor_op<F>(&self, engine: &mut LsmEngine, cf_id: u32, mut f: F) -> Option<(Vec<u8>, Vec<u8>)>
    where
        F: FnMut(&mut morze_lsm::LsmCursor<'_>) -> Result<CursorStep, morze_lsm::LsmError>,
    {
        for _ in 0..4096 {
            let step = {
                let mut cur = engine.cursor_cf(cf_id);
                f(&mut cur).expect("cursor step error")
            };
            match step {
                CursorStep::Ready(val) => return val,
                CursorStep::NeedMeta {
                    sst_id,
                    offset,
                    len,
                    ..
                } => {
                    let bytes = self.chunks.get(&sst_id).expect("missing chunk");
                    let start = offset as usize;
                    engine
                        .on_meta_loaded(sst_id, &bytes[start..start + len as usize])
                        .unwrap();
                }
                CursorStep::NeedBlock {
                    sst_id,
                    offset,
                    len,
                    ..
                } => {
                    let bytes = self.chunks.get(&sst_id).expect("missing chunk");
                    let start = offset as usize;
                    engine
                        .on_block_loaded(sst_id, offset, &bytes[start..start + len as usize])
                        .unwrap();
                }
            }
        }
        panic!("drive_cursor_op did not converge");
    }

    fn scan_all_forward(&self, engine: &mut LsmEngine, cf_id: u32) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut out = Vec::new();
        let mut cur_opt = self.drive_cursor_op(engine, cf_id, |c| c.first());
        while let Some((k, v)) = cur_opt {
            let prev_k = k.clone();
            out.push((k, v));
            cur_opt = self.drive_cursor_op(engine, cf_id, |c| {
                let step = c.seek_ge(&prev_k)?;
                if matches!(step, CursorStep::Ready(Some((ref rk, _))) if rk == &prev_k) {
                    c.next()
                } else {
                    Ok(step)
                }
            });
        }
        out
    }

    fn scan_all_reverse(&self, engine: &mut LsmEngine, cf_id: u32) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut out = Vec::new();
        let mut cur_opt = self.drive_cursor_op(engine, cf_id, |c| c.last());
        while let Some((k, v)) = cur_opt {
            let prev_k = k.clone();
            out.push((k, v));
            cur_opt = self.drive_cursor_op(engine, cf_id, |c| c.seek_lt(&prev_k));
        }
        out
    }
}

fn with_crc(mut payload: Vec<u8>) -> Vec<u8> {
    let sum = crc32fast::hash(&payload);
    payload.extend_from_slice(&sum.to_le_bytes());
    payload
}

#[test]
fn manifest_v2_roundtrip_and_negative_tests() {
    let sample = SstMeta {
        sst_id: 7,
        chunk_id: 42,
        level: 0,
        size_bytes: 1234,
        min_key: b"aaa".to_vec(),
        max_key: b"zzz".to_vec(),
        num_entries: 10,
        footer_off: 1170,
        index_off: 1000,
        index_len: 100,
        bloom_off: 1100,
        bloom_len: 70,
        chunk_id_hi: 0x1234_5678_9abc_def0,
        clamp_low: Some(b"bbb".to_vec()),
        clamp_high: Some(b"yyy".to_vec()),
        shared: true,
        tombstone_count: 3,
        pool_id: 0,
    };

    // v2 round-trip preserves all fields across multiple CFs.
    let mut v2 = LsmManifest::new(3);
    v2.manifest_gen = 11;
    v2.wal_checkpoint_lsn = 222;
    v2.next_sst_id = 100;
    v2.levels[0].push(sample.clone());
    let mut cf2_meta = sample.clone();
    cf2_meta.sst_id = 8;
    cf2_meta.chunk_id = 99;
    cf2_meta.chunk_id_hi = 0xfeed_face;
    v2.cf_levels_mut(2, 3)[1].push(cf2_meta.clone());

    let encoded_v2 = v2.encode();
    let decoded_v2 = LsmManifest::decode(&encoded_v2).expect("v2 decode should succeed");
    assert_eq!(decoded_v2, v2);
    assert_eq!(decoded_v2.cf_ids(), vec![0, 2]);
    assert_eq!(decoded_v2.all_live_sst_ids().len(), 2);
    assert_eq!(decoded_v2.all_live_chunk_ids_128().len(), 2);
    assert!(decoded_v2.find_sst(8).is_some());
    assert_eq!(
        decoded_v2.find_sst(7).unwrap().chunk_id_128(),
        ((0x1234_5678_9abc_def0u128) << 64) | 42
    );

    // Negative tests: truncated, bad magic, unsupported versions (including v1), bad CRC, oversized key.
    assert_eq!(LsmManifest::decode(&encoded_v2[..10]), Err(ManifestError::Truncated));

    let mut v1_ver = encoded_v2[..encoded_v2.len() - 4].to_vec();
    v1_ver[4..6].copy_from_slice(&1u16.to_le_bytes());
    assert_eq!(
        LsmManifest::decode(&with_crc(v1_ver)),
        Err(ManifestError::UnsupportedVersion(1))
    );

    let mut bad_crc = encoded_v2.clone();
    bad_crc[10] ^= 0xff;
    assert!(matches!(
        LsmManifest::decode(&bad_crc),
        Err(ManifestError::ChecksumMismatch { .. })
    ));

    let mut bad_magic = encoded_v2[..encoded_v2.len() - 4].to_vec();
    bad_magic[0] = b'X';
    assert_eq!(
        LsmManifest::decode(&with_crc(bad_magic)),
        Err(ManifestError::InvalidMagic)
    );

    let mut bad_ver = encoded_v2[..encoded_v2.len() - 4].to_vec();
    bad_ver[4..6].copy_from_slice(&99u16.to_le_bytes());
    assert_eq!(
        LsmManifest::decode(&with_crc(bad_ver)),
        Err(ManifestError::UnsupportedVersion(99))
    );

    // Oversized key length must be rejected before allocating.
    let mut bad_key = Vec::new();
    bad_key.extend_from_slice(&MANIFEST_MAGIC);
    bad_key.extend_from_slice(&MANIFEST_VERSION.to_le_bytes());
    bad_key.extend_from_slice(&0u16.to_le_bytes());
    bad_key.extend_from_slice(&0u64.to_le_bytes()); // gen
    bad_key.extend_from_slice(&0u64.to_le_bytes()); // lsn
    bad_key.extend_from_slice(&1u64.to_le_bytes()); // next_sst_id
    bad_key.extend_from_slice(&1u32.to_le_bytes()); // num_cfs = 1
    bad_key.extend_from_slice(&0u32.to_le_bytes()); // cf_id = 0
    bad_key.extend_from_slice(&1u32.to_le_bytes()); // num_levels = 1
    bad_key.extend_from_slice(&1u32.to_le_bytes()); // count = 1
    bad_key.extend_from_slice(&1u64.to_le_bytes()); // sst_id
    bad_key.extend_from_slice(&1u64.to_le_bytes()); // chunk_id
    bad_key.extend_from_slice(&0u32.to_le_bytes()); // level
    bad_key.extend_from_slice(&1u64.to_le_bytes()); // size_bytes
    bad_key.extend_from_slice(&((MAX_KEY_BYTES as u32) + 1).to_le_bytes());
    assert!(matches!(
        LsmManifest::decode(&with_crc(bad_key)),
        Err(ManifestError::InvalidEncoding(_))
    ));

    // Empty split_key rejected.
    assert!(v2.split_manifest(b"").is_err());

    // Trailing bytes in manifest payload rejected.
    let mut trailing = encoded_v2[..encoded_v2.len() - 4].to_vec();
    trailing.push(0x42);
    assert_eq!(
        LsmManifest::decode(&with_crc(trailing)),
        Err(ManifestError::InvalidEncoding("trailing bytes in manifest"))
    );

    // Helper for v2 manifest header prefix: magic + version + reserved + gen + lsn + next_sst_id.
    let v2_hdr = || {
        let mut b = Vec::new();
        b.extend_from_slice(&MANIFEST_MAGIC);
        b.extend_from_slice(&MANIFEST_VERSION.to_le_bytes());
        b.extend_from_slice(&0u16.to_le_bytes());
        b.extend_from_slice(&0u64.to_le_bytes());
        b.extend_from_slice(&0u64.to_le_bytes());
        b.extend_from_slice(&1u64.to_le_bytes());
        b
    };

    // num_cfs == 0 rejected.
    let mut zero_cfs = v2_hdr();
    zero_cfs.extend_from_slice(&0u32.to_le_bytes());
    assert_eq!(
        LsmManifest::decode(&with_crc(zero_cfs)),
        Err(ManifestError::InvalidEncoding("num_cfs out of bounds"))
    );

    // num_levels == 0 rejected.
    let mut zero_lvls = v2_hdr();
    zero_lvls.extend_from_slice(&1u32.to_le_bytes()); // num_cfs = 1
    zero_lvls.extend_from_slice(&0u32.to_le_bytes()); // cf_id = 0
    zero_lvls.extend_from_slice(&0u32.to_le_bytes()); // num_levels = 0
    assert_eq!(
        LsmManifest::decode(&with_crc(zero_lvls)),
        Err(ManifestError::InvalidEncoding("num_levels out of bounds"))
    );

    // Duplicate CF 0 rejected.
    let mut dup_cf0 = v2_hdr();
    dup_cf0.extend_from_slice(&2u32.to_le_bytes()); // num_cfs = 2
    dup_cf0.extend_from_slice(&0u32.to_le_bytes()); // cf_id = 0
    dup_cf0.extend_from_slice(&1u32.to_le_bytes()); // 1 level
    dup_cf0.extend_from_slice(&0u32.to_le_bytes()); // 0 ssts
    dup_cf0.extend_from_slice(&0u32.to_le_bytes()); // duplicate cf_id = 0
    dup_cf0.extend_from_slice(&1u32.to_le_bytes()); // 1 level
    dup_cf0.extend_from_slice(&0u32.to_le_bytes()); // 0 ssts
    assert_eq!(
        LsmManifest::decode(&with_crc(dup_cf0)),
        Err(ManifestError::InvalidEncoding("duplicate cf 0"))
    );

    // Duplicate non-zero CF id rejected.
    let mut dup_cf = v2_hdr();
    dup_cf.extend_from_slice(&3u32.to_le_bytes()); // num_cfs = 3
    for cf in [0u32, 5, 5] {
        dup_cf.extend_from_slice(&cf.to_le_bytes());
        dup_cf.extend_from_slice(&1u32.to_le_bytes());
        dup_cf.extend_from_slice(&0u32.to_le_bytes());
    }
    assert_eq!(
        LsmManifest::decode(&with_crc(dup_cf)),
        Err(ManifestError::InvalidEncoding("duplicate column family id"))
    );

    // Helper for a single v2 SST entry with custom clamp_low tag and shared byte.
    let make_sst_payload = |opt_tag: u8, shared_byte: u8| {
        let mut b = v2_hdr();
        b.extend_from_slice(&1u32.to_le_bytes()); // num_cfs = 1
        b.extend_from_slice(&0u32.to_le_bytes()); // cf_id = 0
        b.extend_from_slice(&1u32.to_le_bytes()); // num_levels = 1
        b.extend_from_slice(&1u32.to_le_bytes()); // count = 1
        b.extend_from_slice(&1u64.to_le_bytes()); // sst_id
        b.extend_from_slice(&1u64.to_le_bytes()); // chunk_id
        b.extend_from_slice(&0u32.to_le_bytes()); // level
        b.extend_from_slice(&100u64.to_le_bytes()); // size_bytes
        b.extend_from_slice(&1u32.to_le_bytes()); // min_key len
        b.push(b'a');
        b.extend_from_slice(&1u32.to_le_bytes()); // max_key len
        b.push(b'z');
        b.extend_from_slice(&1u64.to_le_bytes()); // num_entries
        b.extend_from_slice(&0u64.to_le_bytes()); // footer_off
        b.extend_from_slice(&0u64.to_le_bytes()); // index_off
        b.extend_from_slice(&0u32.to_le_bytes()); // index_len
        b.extend_from_slice(&0u64.to_le_bytes()); // bloom_off
        b.extend_from_slice(&0u32.to_le_bytes()); // bloom_len
        b.extend_from_slice(&0u64.to_le_bytes()); // chunk_id_hi
        b.push(opt_tag); // clamp_low tag
        b.push(0); // clamp_high = None
        b.push(shared_byte); // shared flag
        b.extend_from_slice(&0u64.to_le_bytes()); // tombstone_count
        b
    };

    // Invalid option tag byte rejected.
    assert_eq!(
        LsmManifest::decode(&with_crc(make_sst_payload(2, 0))),
        Err(ManifestError::InvalidEncoding("invalid option tag byte"))
    );

    // Invalid shared flag byte rejected.
    assert_eq!(
        LsmManifest::decode(&with_crc(make_sst_payload(0, 2))),
        Err(ManifestError::InvalidEncoding("invalid shared flag byte"))
    );
}

#[test]
fn correlated_multi_cf_split_clamp_and_drop_cf() {
    let config = LsmConfig {
        num_levels: 3,
        block_size: 128,
        l0_compaction_trigger: 100,
        level_size_base_bytes: 1024 * 1024,
        level_size_multiplier: 2,
        target_sst_bytes: 1024 * 1024,
        max_cached_blocks: 32,
        bits_per_key: 10,
        ..LsmConfig::default()
    };
    let mut engine = LsmEngine::new(config.clone());
    let mut store = ChunkStore::new();

    for cf in [0u32, 1, 2] {
        for i in 0u32..60 {
            let k = format!("k{:03}", i).into_bytes();
            let v = format!("cf{cf}_v{i:03}").into_bytes();
            engine.put_cf(cf, k, v, i as u64 + 1);
        }
        store.flush_cf(&mut engine, cf, 60).unwrap();
    }

    let split_key = b"k030";
    let split = engine
        .manifest()
        .split_manifest(split_key)
        .expect("split_manifest failed");
    assert_eq!(split.shared_ssts.len(), 3);
    assert_eq!(split.left.manifest_gen, engine.manifest().manifest_gen + 1);
    assert_eq!(split.right.manifest_gen, engine.manifest().manifest_gen + 1);

    // Verify reads and cursors on left and right siblings never leak out-of-range keys.
    let mut left_engine = LsmEngine::open(config.clone(), split.left.clone());
    let mut right_engine = LsmEngine::open(config.clone(), split.right.clone());

    for cf in [0u32, 1, 2] {
        for i in 0u32..60 {
            let k = format!("k{:03}", i).into_bytes();
            let expected = Some(format!("cf{cf}_v{i:03}").into_bytes());
            if i < 30 {
                assert_eq!(store.drive_get_cf(&mut left_engine, cf, &k), expected);
                assert_eq!(store.drive_get_cf(&mut right_engine, cf, &k), None);
            } else {
                assert_eq!(store.drive_get_cf(&mut left_engine, cf, &k), None);
                assert_eq!(store.drive_get_cf(&mut right_engine, cf, &k), expected);
            }
        }
        let left_all = store.scan_all_forward(&mut left_engine, cf);
        let right_all = store.scan_all_forward(&mut right_engine, cf);
        assert_eq!(left_all.len(), 30);
        assert_eq!(right_all.len(), 30);
        assert!(left_all.iter().all(|(k, _)| k.as_slice() < split_key));
        assert!(right_all.iter().all(|(k, _)| k.as_slice() >= split_key));
    }

    // Verify compaction of clamped SSTs drops out-of-bounds keys completely.
    for cf in [0u32, 1, 2] {
        let ssts = left_engine.manifest().cf_levels(cf).unwrap()[0].clone();
        let job = morze_lsm::CompactionJob {
            source_level: 0,
            target_level: 1,
            input_ssts: ssts,
            is_bottom_level: true,
        };
        let inputs: Vec<&[u8]> = job
            .input_ssts
            .iter()
            .map(|m| store.chunks.get(&m.sst_id).unwrap().as_slice())
            .collect();
        let cid = store.next_chunk_id;
        store.next_chunk_id += 1;
        let res = left_engine
            .build_compaction_cf(cf, &job, &inputs, cid)
            .unwrap();
        assert_eq!(res.new_ssts.len(), 1);
        let (new_meta, new_bytes) = &res.new_ssts[0];
        assert!(new_meta.max_key.as_slice() < split_key);
        assert_eq!(new_meta.num_entries, 30);
        store.chunks.insert(new_meta.sst_id, new_bytes.clone());
        left_engine.commit_compaction_cf(cf, res.new_manifest, &res.obsolete_ssts);
        let after = store.scan_all_forward(&mut left_engine, cf);
        assert_eq!(after.len(), 30);
    }

    // Verify drop_cf(1) leaves CF 0 and CF 2 completely intact.
    let removed = right_engine.drop_cf(1);
    assert_eq!(removed.len(), 1);
    assert_eq!(right_engine.manifest().cf_ids(), vec![0, 2]);
    assert_eq!(store.scan_all_forward(&mut right_engine, 0).len(), 30);
    assert_eq!(store.scan_all_forward(&mut right_engine, 1).len(), 0);
    assert_eq!(store.scan_all_forward(&mut right_engine, 2).len(), 30);
}

#[test]
fn tombstone_ratio_and_clamped_rewrite_triggers() {
    let config = LsmConfig {
        num_levels: 3,
        block_size: 128,
        l0_compaction_trigger: 10,
        level_size_base_bytes: 1024 * 1024,
        level_size_multiplier: 2,
        target_sst_bytes: 1024 * 1024,
        max_cached_blocks: 32,
        bits_per_key: 10,
        tombstone_compaction_ratio: 0.25,
        clamped_waste_threshold: 0.50,
        ..LsmConfig::default()
    };
    let mut engine = LsmEngine::new(config.clone());
    let mut store = ChunkStore::new();

    // Flush an SST with 50% tombstones -> triggers pick_compaction_cf.
    for i in 0u32..20 {
        let k = format!("t{:03}", i).into_bytes();
        if i % 2 == 0 {
            engine.delete_cf(0, k, i as u64 + 1);
        } else {
            engine.put_cf(0, k, b"val".to_vec(), i as u64 + 1);
        }
    }
    let meta = store.flush_cf(&mut engine, 0, 20).unwrap();
    assert_eq!(meta.tombstone_count, 10);
    assert!((meta.tombstone_ratio() - 0.5).abs() < 1e-9);
    let job = engine
        .pick_compaction_cf(0)
        .expect("tombstone ratio should trigger compaction");
    assert_eq!(job.input_ssts[0].sst_id, meta.sst_id);

    // Split so left sibling retains only 20% of the key space -> > 50% waste triggers L0 -> L1 rewrite.
    let split = engine.manifest().split_manifest(b"t004").unwrap();
    let left_engine = LsmEngine::open(config, split.left);
    let rewrite = left_engine
        .pick_clamped_rewrite_cf(0)
        .expect("clamped L0 SST with ~80% waste should trigger rewrite");
    assert_eq!(rewrite.source_level, 0);
    assert_eq!(rewrite.target_level, 1);
    assert_eq!(rewrite.input_ssts.len(), 1);
    assert!(rewrite.input_ssts[0].shared);
}

#[test]
fn cursor_oracle_fuzz_50k_ops() {
    let config = LsmConfig {
        num_levels: 4,
        block_size: 192,
        l0_compaction_trigger: 3,
        level_size_base_bytes: 2048,
        level_size_multiplier: 2,
        target_sst_bytes: 2048,
        max_cached_blocks: 16,
        bits_per_key: 10,
        ..LsmConfig::default()
    };

    let mut rng = Rng(0x5eed_cafe_1234_5678);
    let mut engine = LsmEngine::new(config);
    let mut store = ChunkStore::new();
    let mut oracle: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut lsn = 1u64;
    let key_space = 250usize;
    let prefixes = ["p0/", "p1/", "p2/", "p3/"];

    let make_key = |idx: usize| -> Vec<u8> {
        let p = prefixes[idx % prefixes.len()];
        format!("{p}k{:04}", idx).into_bytes()
    };

    for step in 0..50_000usize {
        let op = rng.gen_range(100);
        if op < 30 {
            // PUT
            let k = make_key(rng.gen_range(key_space));
            let v = format!("v{lsn}").into_bytes();
            engine.put(k.clone(), v.clone(), lsn);
            oracle.insert(k, v);
            lsn += 1;
        } else if op < 45 {
            // DELETE
            let k = make_key(rng.gen_range(key_space));
            engine.delete(k.clone(), lsn);
            oracle.remove(&k);
            lsn += 1;
        } else if op < 50 {
            // FLUSH / COMPACT occasionally (keep multiple levels and overlapping L0 SSTs)
            if engine.active_memtable_len() >= 12 {
                store.flush_cf(&mut engine, 0, lsn);
            }
            if step % 3 == 0 {
                store.compact_cf(&mut engine, 0);
            }
        } else if op < 60 {
            // seek_ge + next
            let target = make_key(rng.gen_range(key_space));
            let expected = oracle.range(target.clone()..).next().map(|(k, v)| (k.clone(), v.clone()));
            let got = store.drive_cursor_op(&mut engine, 0, |c| c.seek_ge(&target));
            assert_eq!(got, expected, "seek_ge mismatch at step {step}");
        } else if op < 70 {
            // seek_lt
            let target = make_key(rng.gen_range(key_space));
            let expected = oracle.range(..target.clone()).next_back().map(|(k, v)| (k.clone(), v.clone()));
            let got = store.drive_cursor_op(&mut engine, 0, |c| c.seek_lt(&target));
            assert_eq!(got, expected, "seek_lt mismatch at step {step}");
        } else if op < 78 {
            // first
            let expected = oracle.iter().next().map(|(k, v)| (k.clone(), v.clone()));
            let got = store.drive_cursor_op(&mut engine, 0, |c| c.first());
            assert_eq!(got, expected, "first mismatch at step {step}");
        } else if op < 86 {
            // last
            let expected = oracle.iter().next_back().map(|(k, v)| (k.clone(), v.clone()));
            let got = store.drive_cursor_op(&mut engine, 0, |c| c.last());
            assert_eq!(got, expected, "last mismatch at step {step}");
        } else if op < 93 {
            // seek_next_prefix (prefix_len = 3, e.g. "p0/")
            let target = make_key(rng.gen_range(key_space));
            let first = store.drive_cursor_op(&mut engine, 0, |c| c.seek_ge(&target));
            if let Some((ref fk, _)) = first {
                let mut upper = fk[..3].to_vec();
                upper[2] += 1;
                let expected = oracle.range(upper..).next().map(|(k, v)| (k.clone(), v.clone()));
                let fk_clone = fk.clone();
                let got = store.drive_cursor_op(&mut engine, 0, |c| {
                    let s = c.seek_ge(&fk_clone)?;
                    if matches!(s, CursorStep::Ready(Some(_))) {
                        c.seek_next_prefix(3)
                    } else {
                        Ok(s)
                    }
                });
                assert_eq!(got, expected, "seek_next_prefix mismatch at step {step}");
            }
        } else {
            // Point get verification
            let k = make_key(rng.gen_range(key_space));
            assert_eq!(store.drive_get_cf(&mut engine, 0, &k), oracle.get(&k).cloned());
        }
    }

    // Final full forward and reverse scans must match oracle exactly.
    let expected_fwd: Vec<(Vec<u8>, Vec<u8>)> = oracle.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    let mut expected_rev = expected_fwd.clone();
    expected_rev.reverse();
    assert_eq!(store.scan_all_forward(&mut engine, 0), expected_fwd);
    assert_eq!(store.scan_all_reverse(&mut engine, 0), expected_rev);
}

#[cfg(target_os = "linux")]
fn current_rss_bytes() -> usize {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            let kb: usize = rest
                .split_whitespace()
                .next()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
            return kb * 1024;
        }
    }
    0
}

#[cfg(not(target_os = "linux"))]
fn current_rss_bytes() -> usize {
    0
}

#[test]
fn streaming_compaction_low_rss() {
    let config = LsmConfig {
        num_levels: 3,
        block_size: 4096,
        l0_compaction_trigger: 2,
        level_size_base_bytes: 1024 * 1024,
        level_size_multiplier: 2,
        target_sst_bytes: 2 * 1024 * 1024,
        max_cached_blocks: 8,
        bits_per_key: 10,
        ..LsmConfig::default()
    };

    let engine = LsmEngine::new(config);
    let mut inputs: HashMap<u64, Vec<u8>> = HashMap::new();
    let mut job_ssts = Vec::new();
    let val = vec![0xABu8; 256];

    // Build 4 SSTs of ~1 MiB each (~4 MiB total input).
    for sst_idx in 0u64..4 {
        let mut builder = SstBuilder::with_bloom(4096, 10);
        for i in 0u32..4000 {
            let k = format!("k{:07}_{sst_idx}", i).into_bytes();
            builder.add(k, ValueEntry::Put(val.clone())).unwrap();
        }
        let built = builder.finish().unwrap();
        let meta = SstMeta {
            sst_id: sst_idx + 1,
            chunk_id: sst_idx + 1,
            level: 0,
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
            pool_id: 0,
        };
        inputs.insert(meta.sst_id, built.bytes);
        job_ssts.push(meta);
    }

    let job = morze_lsm::CompactionJob {
        source_level: 0,
        target_level: 1,
        input_ssts: job_ssts,
        is_bottom_level: true,
    };

    let rss_before = current_rss_bytes();
    let input_refs: Vec<&[u8]> = job
        .input_ssts
        .iter()
        .map(|m| inputs.get(&m.sst_id).unwrap().as_slice())
        .collect();
    let res = engine
        .build_compaction_cf(0, &job, &input_refs, 100)
        .expect("streaming compaction failed");
    let rss_after = current_rss_bytes();

    let total_entries: u64 = res.new_ssts.iter().map(|(m, _)| m.num_entries).sum();
    assert_eq!(total_entries, 16_000);
    if rss_before > 0 && rss_after > rss_before {
        let delta_bytes = rss_after - rss_before;
        assert!(
            delta_bytes <= 16 * 1024 * 1024,
            "streaming compaction RSS delta too high: {} bytes",
            delta_bytes
        );
    }

    // Verify streaming compaction deduplicates overlapping keys and drops tombstones at bottom level.
    let mut dedup_inputs: HashMap<u64, Vec<u8>> = HashMap::new();
    let mut dedup_ssts = Vec::new();
    let make_sst = |id: u64, level: u32, entries: Vec<(&[u8], ValueEntry)>| {
        let mut b = SstBuilder::with_bloom(128, 10);
        for (k, v) in entries {
            b.add(k.to_vec(), v).unwrap();
        }
        let built = b.finish().unwrap();
        let meta = SstMeta {
            sst_id: id,
            chunk_id: id,
            level,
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
            pool_id: 0,
        };
        (meta, built.bytes)
    };
    let (m_old, b_old) = make_sst(
        1,
        1,
        vec![
            (b"a", ValueEntry::Put(b"old_a".to_vec())),
            (b"b", ValueEntry::Put(b"old_b".to_vec())),
            (b"c", ValueEntry::Put(b"old_c".to_vec())),
        ],
    );
    let (m_new, b_new) = make_sst(
        2,
        0,
        vec![
            (b"a", ValueEntry::Put(b"new_a".to_vec())),
            (b"b", ValueEntry::Tombstone),
            (b"d", ValueEntry::Put(b"new_d".to_vec())),
        ],
    );
    dedup_inputs.insert(m_old.sst_id, b_old);
    dedup_inputs.insert(m_new.sst_id, b_new);
    dedup_ssts.push(m_old);
    dedup_ssts.push(m_new);

    let dedup_job = morze_lsm::CompactionJob {
        source_level: 0,
        target_level: 1,
        input_ssts: dedup_ssts,
        is_bottom_level: true,
    };
    let dedup_refs: Vec<&[u8]> = dedup_job
        .input_ssts
        .iter()
        .map(|m| dedup_inputs.get(&m.sst_id).unwrap().as_slice())
        .collect();
    let dedup_res = engine
        .build_compaction_cf(0, &dedup_job, &dedup_refs, 200)
        .expect("dedup compaction failed");
    let mut store = ChunkStore::new();
    for (m, b) in &dedup_res.new_ssts {
        store.chunks.insert(m.sst_id, b.clone());
    }
    let mut check_engine = LsmEngine::open(engine.config().clone(), dedup_res.new_manifest);
    assert_eq!(
        store.scan_all_forward(&mut check_engine, 0),
        vec![
            (b"a".to_vec(), b"new_a".to_vec()),
            (b"c".to_vec(), b"old_c".to_vec()),
            (b"d".to_vec(), b"new_d".to_vec()),
        ]
    );
}

#[test]
fn nested_splits_monotonic_clamps_forward_and_reverse() {
    let config = LsmConfig {
        num_levels: 3,
        block_size: 128,
        l0_compaction_trigger: 100,
        max_cached_blocks: 32,
        ..LsmConfig::default()
    };
    let mut engine = LsmEngine::new(config.clone());
    let mut store = ChunkStore::new();

    for i in 0u32..100 {
        let k = format!("k{:03}", i).into_bytes();
        let v = format!("v{:03}", i).into_bytes();
        engine.put_cf(0, k, v, i as u64 + 1);
    }
    store.flush_cf(&mut engine, 0, 100).unwrap();

    // A -> B (< k060) / C (>= k060)
    let split1 = engine.manifest().split_manifest(b"k060").unwrap();
    // B -> D (< k025) / E (>= k025)
    let split2 = split1.left.split_manifest(b"k025").unwrap();
    // E -> F (< k045) / G (>= k045)
    let split3 = split2.right.split_manifest(b"k045").unwrap();

    let s_d = &split2.left.levels[0][0];
    assert_eq!(s_d.clamp_low, None);
    assert_eq!(s_d.clamp_high.as_deref(), Some(b"k025".as_slice()));

    let s_f = &split3.left.levels[0][0];
    assert_eq!(s_f.clamp_low.as_deref(), Some(b"k025".as_slice()));
    assert_eq!(s_f.clamp_high.as_deref(), Some(b"k045".as_slice()));

    let s_g = &split3.right.levels[0][0];
    assert_eq!(s_g.clamp_low.as_deref(), Some(b"k045".as_slice()));
    assert_eq!(s_g.clamp_high.as_deref(), Some(b"k060".as_slice()));

    let s_c = &split1.right.levels[0][0];
    assert_eq!(s_c.clamp_low.as_deref(), Some(b"k060".as_slice()));
    assert_eq!(s_c.clamp_high, None);

    let cases: Vec<(LsmManifest, std::ops::Range<u32>)> = vec![
        (split2.left, 0..25),
        (split3.left, 25..45),
        (split3.right, 45..60),
        (split1.right, 60..100),
    ];
    for (manifest, range) in cases {
        let mut sib = LsmEngine::open(config.clone(), manifest);
        let expected_fwd: Vec<(Vec<u8>, Vec<u8>)> = range
            .clone()
            .map(|i| (format!("k{:03}", i).into_bytes(), format!("v{:03}", i).into_bytes()))
            .collect();
        let mut expected_rev = expected_fwd.clone();
        expected_rev.reverse();
        assert_eq!(store.scan_all_forward(&mut sib, 0), expected_fwd);
        assert_eq!(store.scan_all_reverse(&mut sib, 0), expected_rev);
    }
}

#[test]
fn cursor_stateful_reversals_exhausted_and_all_ff_prefix() {
    let mut engine = LsmEngine::new(LsmConfig::default());
    engine.put(b"a1".to_vec(), b"v1".to_vec(), 1);
    engine.put(b"b1".to_vec(), b"v2".to_vec(), 2);
    engine.put(b"c1".to_vec(), b"v3".to_vec(), 3);
    engine.put(vec![0xFF, 0xFF, 0x01], b"vmax".to_vec(), 4);

    let mut cur = engine.cursor();
    assert_eq!(
        cur.first().unwrap(),
        CursorStep::Ready(Some((b"a1".to_vec(), b"v1".to_vec())))
    );
    assert_eq!(
        cur.next().unwrap(),
        CursorStep::Ready(Some((b"b1".to_vec(), b"v2".to_vec())))
    );
    assert_eq!(
        cur.prev().unwrap(),
        CursorStep::Ready(Some((b"a1".to_vec(), b"v1".to_vec())))
    );
    assert_eq!(
        cur.next().unwrap(),
        CursorStep::Ready(Some((b"b1".to_vec(), b"v2".to_vec())))
    );
    assert_eq!(
        cur.seek_lt(b"c1").unwrap(),
        CursorStep::Ready(Some((b"b1".to_vec(), b"v2".to_vec())))
    );
    assert_eq!(
        cur.last().unwrap(),
        CursorStep::Ready(Some((vec![0xFF, 0xFF, 0x01], b"vmax".to_vec())))
    );
    assert_eq!(
        cur.prev().unwrap(),
        CursorStep::Ready(Some((b"c1".to_vec(), b"v3".to_vec())))
    );
    assert_eq!(
        cur.next().unwrap(),
        CursorStep::Ready(Some((vec![0xFF, 0xFF, 0x01], b"vmax".to_vec())))
    );

    // seek_next_prefix on all-0xFF prefix returns Ready(None) and invalidates cursor.
    assert_eq!(cur.seek_next_prefix(2).unwrap(), CursorStep::Ready(None));
    // Calls on exhausted cursor return Ready(None).
    assert_eq!(cur.next().unwrap(), CursorStep::Ready(None));
    assert_eq!(cur.prev().unwrap(), CursorStep::Ready(None));
    assert_eq!(cur.seek_next_prefix(1).unwrap(), CursorStep::Ready(None));
}

#[test]
fn clamped_rewrite_no_resurrection_with_newer_l0_shadow() {
    let config = LsmConfig {
        num_levels: 3,
        block_size: 128,
        l0_compaction_trigger: 100,
        level_size_base_bytes: 1024 * 1024,
        level_size_multiplier: 2,
        target_sst_bytes: 1024 * 1024,
        max_cached_blocks: 32,
        bits_per_key: 10,
        tombstone_compaction_ratio: 0.99,
        clamped_waste_threshold: 0.50,
        ..LsmConfig::default()
    };
    let mut engine = LsmEngine::new(config.clone());
    let mut store = ChunkStore::new();

    // Older L0 SST: keys k000..k099 with "old" values.
    for i in 0u32..100 {
        engine.put_cf(
            0,
            format!("k{:03}", i).into_bytes(),
            format!("old_{i:03}").into_bytes(),
            i as u64 + 1,
        );
    }
    store.flush_cf(&mut engine, 0, 100).unwrap();

    // Split so left sibling retains k000..k019 (80% waste -> triggers clamped rewrite).
    let split = engine.manifest().split_manifest(b"k020").unwrap();
    let mut left_engine = LsmEngine::open(config, split.left);

    // Newer L0 SST shadowing k002 (overwrite) and k005 (tombstone).
    left_engine.put_cf(0, b"k002".to_vec(), b"new_002".to_vec(), 200);
    left_engine.delete_cf(0, b"k005".to_vec(), 201);
    store.flush_cf(&mut left_engine, 0, 201).unwrap();

    let job = left_engine
        .pick_clamped_rewrite_cf(0)
        .expect("should pick clamped rewrite job");
    assert_eq!(job.source_level, 0);
    assert_eq!(job.target_level, 1);
    assert_eq!(job.input_ssts.len(), 2);

    let inputs: Vec<&[u8]> = job
        .input_ssts
        .iter()
        .map(|m| store.chunks.get(&m.sst_id).unwrap().as_slice())
        .collect();
    let cid = store.next_chunk_id;
    let res = left_engine
        .build_compaction_cf(0, &job, &inputs, cid)
        .expect("rewrite compaction failed");
    store.next_chunk_id += res.new_ssts.len().max(1) as u128;
    for (m, b) in &res.new_ssts {
        assert!(!m.shared);
        store.chunks.insert(m.sst_id, b.clone());
    }
    left_engine.commit_compaction_cf(0, res.new_manifest, &res.obsolete_ssts);

    assert_eq!(left_engine.manifest().levels[0].len(), 0);
    assert!(left_engine.manifest().levels[1].iter().all(|m| !m.shared));

    assert_eq!(
        store.drive_get_cf(&mut left_engine, 0, b"k002"),
        Some(b"new_002".to_vec())
    );
    assert_eq!(store.drive_get_cf(&mut left_engine, 0, b"k005"), None);
    assert_eq!(
        store.drive_get_cf(&mut left_engine, 0, b"k010"),
        Some(b"old_010".to_vec())
    );
    assert_eq!(store.drive_get_cf(&mut left_engine, 0, b"k020"), None);
    assert_eq!(store.scan_all_forward(&mut left_engine, 0).len(), 19);
}

#[test]
fn overlaps_range_bound_returns_false_for_empty_other_or_self() {
    let sst = SstMeta {
        sst_id: 1,
        chunk_id: 1,
        level: 0,
        size_bytes: 100,
        min_key: b"b".to_vec(),
        max_key: b"f".to_vec(),
        num_entries: 5,
        footer_off: 0,
        index_off: 0,
        index_len: 0,
        bloom_off: 0,
        bloom_len: 0,
        chunk_id_hi: 0,
        clamp_low: None,
        clamp_high: None,
        shared: false,
        tombstone_count: 0,
        pool_id: 0,
    };

    // Empty half-open range [d, d) and inverted [e, c) must never overlap.
    assert!(!sst.overlaps_range_bound(b"d", b"d", true));
    assert!(!sst.overlaps_range_bound(b"e", b"c", true));
    // Inverted closed range [e, c] must never overlap.
    assert!(!sst.overlaps_range_bound(b"e", b"c", false));
    // Non-empty overlapping range still returns true.
    assert!(sst.overlaps_range_bound(b"d", b"e", true));
    assert!(sst.overlaps_range_bound(b"d", b"d", false));

    // Empty effective self range must never overlap.
    let mut empty_self = sst.clone();
    empty_self.clamp_high = Some(b"b".to_vec());
    assert!(empty_self.is_empty_effective_range());
    assert!(!empty_self.overlaps_range_bound(b"a", b"z", false));
}

#[test]
fn build_compaction_cf_assigns_distinct_chunk_ids_per_output_sst() {
    let cfg = LsmConfig {
        block_size: 1024,
        target_sst_bytes: 1024,
        l0_compaction_trigger: 2,
        bits_per_key: 10,
        ..LsmConfig::default()
    };
    let mut store = ChunkStore::new();
    let mut engine = LsmEngine::open(cfg, LsmManifest::new(4));

    let mut lsn = 1u64;
    for round in 0..2u32 {
        for i in 0..20u32 {
            let k = format!("k{round:02}_{i:04}").into_bytes();
            let v = vec![b'v'; 256];
            engine.put(k, v, lsn);
            lsn += 1;
        }
        store.flush_cf(&mut engine, 0, lsn).expect("flush");
    }

    let job = engine.pick_compaction_cf(0).expect("compaction job");
    let inputs: Vec<&[u8]> = job
        .input_ssts
        .iter()
        .map(|m| store.chunks.get(&m.sst_id).unwrap().as_slice())
        .collect();
    let start_chunk_id = 0x1_0000_0000_0000_0000u128 + 10;
    let res = engine
        .build_compaction_cf(0, &job, &inputs, start_chunk_id)
        .expect("multi-SST compaction");
    assert!(
        res.new_ssts.len() >= 2,
        "expected multiple output SSTs, got {}",
        res.new_ssts.len()
    );
    let mut seen_chunks = std::collections::BTreeSet::new();
    for (idx, (meta, _)) in res.new_ssts.iter().enumerate() {
        let cid = meta.chunk_id_128();
        assert_eq!(cid, start_chunk_id + idx as u128);
        assert!(
            seen_chunks.insert(cid),
            "duplicate chunk_id {cid:#x} in compaction output"
        );
    }
}

#[test]
fn commit_compaction_cf_preserves_concurrent_flush_and_pending_cf_drops() {
    let cfg = LsmConfig {
        block_size: 1024,
        l0_compaction_trigger: 2,
        bits_per_key: 10,
        ..LsmConfig::default()
    };
    let mut store = ChunkStore::new();
    let mut engine = LsmEngine::open(cfg, LsmManifest::new(4));

    // Seed two L0 SSTs in CF 0 so compaction can run.
    for round in 0..2u32 {
        engine.put(
            format!("base_{round}").into_bytes(),
            b"val".to_vec(),
            (round + 1) as u64,
        );
        store
            .flush_cf(&mut engine, 0, (round + 1) as u64)
            .expect("flush");
    }

    // Seed an SST in CF 7.
    engine.put_cf(7, b"cf7_k".to_vec(), b"cf7_v".to_vec(), 3);
    store.flush_cf(&mut engine, 7, 3).expect("cf7 flush");

    // Stage compaction for CF 0 (snapshot includes CF 7 and only the first 2 CF 0 SSTs).
    let job = engine.pick_compaction_cf(0).expect("job");
    let inputs: Vec<&[u8]> = job
        .input_ssts
        .iter()
        .map(|m| store.chunks.get(&m.sst_id).unwrap().as_slice())
        .collect();
    let res = engine
        .build_compaction_cf(0, &job, &inputs, store.next_chunk_id)
        .expect("build compaction");
    store.next_chunk_id += res.new_ssts.len() as u128;

    // Concurrent flush into CF 0 after compaction was staged.
    engine.put(b"concurrent".to_vec(), b"keep_me".to_vec(), 4);
    let conc_meta = store.flush_cf(&mut engine, 0, 4).expect("concurrent flush");
    let conc_id = conc_meta.sst_id;

    // Concurrent uncommitted drop of CF 7.
    let dropped = engine.drop_cf(7);
    assert_eq!(dropped.len(), 1);

    // Commit compaction: must keep `conc_id` and must NOT resurrect CF 7.
    engine.commit_compaction_cf(0, res.new_manifest, &res.obsolete_ssts);
    assert!(
        engine.manifest().find_sst(conc_id).is_some(),
        "concurrently flushed SST must survive commit_compaction_cf"
    );
    assert!(
        !engine.manifest().extra_cfs.contains_key(&7),
        "pending dropped CF 7 must not be resurrected by commit_compaction_cf"
    );
    assert_eq!(engine.manifest().wal_checkpoint_lsn, 4);
}

#[test]
fn on_block_loaded_rejects_unknown_sst_id() {
    let mut engine = LsmEngine::open(LsmConfig::default(), LsmManifest::new(4));
    let err = engine
        .on_block_loaded(999_999, 0, &[0u8; 32])
        .expect_err("unknown sst_id must return UnknownSst");
    assert!(matches!(err, morze_lsm::LsmError::UnknownSst(999_999)));
}

#[test]
fn cursor_skips_long_tombstone_runs_without_reprobing_distant_ssts() {
    let mut store = ChunkStore::new();
    let mut engine = LsmEngine::open(LsmConfig::default(), LsmManifest::new(4));

    // Populate an L0 SST strictly above the forward tombstone run and one below the reverse run.
    engine.put(b"a_live".to_vec(), b"first".to_vec(), 1);
    store.flush_cf(&mut engine, 0, 1).expect("flush low");
    engine.put(b"z_live".to_vec(), b"last".to_vec(), 2);
    store.flush_cf(&mut engine, 0, 2).expect("flush high");
    // Compact high/low into L1, then add another overlapping L0 SST with a shadowed tombstone.
    store.compact_cf(&mut engine, 0);
    engine.put(b"k000".to_vec(), b"shadowed".to_vec(), 3);
    engine.put(b"m_mid".to_vec(), b"mid".to_vec(), 3);
    store.flush_cf(&mut engine, 0, 3).expect("flush mid");

    // 500 consecutive tombstones strictly between "a_live" and "m_mid".
    for i in 0..500u32 {
        engine.delete(format!("k{i:03}").into_bytes(), 4);
    }

    // Warm SST metadata/blocks, then confirm forward & reverse scans over 500
    // consecutive active-memtable tombstones perform O(1) SST probes.
    let _ = store.scan_all_forward(&mut engine, 0);

    let mut cur = engine.cursor_cf(0);
    let step = cur.seek_ge(b"k000").expect("seek_ge");
    let probes = cur.sst_probes();
    assert_eq!(
        step,
        CursorStep::Ready(Some((b"m_mid".to_vec(), b"mid".to_vec())))
    );
    assert!(
        probes <= 8,
        "expected O(1) SST probes across 500 tombstones forward, got {probes}"
    );
    drop(cur);

    // Reverse scan starting below "m_mid" must skip 500 tombstones and land on "a_live"
    // without reprobing distant SSTs on every tombstone.
    let mut cur = engine.cursor_cf(0);
    let step = cur.seek_lt(b"m_mid").expect("seek_lt");
    let probes_rev = cur.sst_probes();
    assert_eq!(
        step,
        CursorStep::Ready(Some((b"a_live".to_vec(), b"first".to_vec())))
    );
    assert!(
        probes_rev <= 8,
        "expected O(1) SST probes across 500 tombstones reverse, got {probes_rev}"
    );
}

#[test]
fn split_manifest_with_cf_keys_applies_overrides_and_preserves_unclamped_cf() {
    let mut manifest = LsmManifest::new(3);
    manifest.cf_levels_mut(0, 3)[0].push(SstMeta {
        sst_id: 1,
        chunk_id: 1,
        chunk_id_hi: 0,
        level: 0,
        min_key: b"a".to_vec(),
        max_key: b"z".to_vec(),
        clamp_low: None,
        clamp_high: None,
        size_bytes: 100,
        num_entries: 10,
        footer_off: 0,
        index_off: 0,
        index_len: 0,
        bloom_off: 0,
        bloom_len: 0,
        shared: false,
        tombstone_count: 0,
        pool_id: 0,
    });
    manifest.cf_levels_mut(1, 3)[0].push(SstMeta {
        sst_id: 2,
        chunk_id: 2,
        chunk_id_hi: 0,
        level: 0,
        min_key: vec![0x00, 0x00, b'a'],
        max_key: vec![0x00, 0x00, b'z'],
        clamp_low: None,
        clamp_high: None,
        size_bytes: 100,
        num_entries: 10,
        footer_off: 0,
        index_off: 0,
        index_len: 0,
        bloom_off: 0,
        bloom_len: 0,
        shared: false,
        tombstone_count: 0,
        pool_id: 0,
    });
    manifest.cf_levels_mut(99, 3)[0].push(SstMeta {
        sst_id: 3,
        chunk_id: 3,
        chunk_id_hi: 0,
        level: 0,
        min_key: b"wm_1".to_vec(),
        max_key: b"wm_9".to_vec(),
        clamp_low: None,
        clamp_high: None,
        size_bytes: 50,
        num_entries: 5,
        footer_off: 0,
        index_off: 0,
        index_len: 0,
        bloom_off: 0,
        bloom_len: 0,
        shared: false,
        tombstone_count: 0,
        pool_id: 0,
    });

    let mut overrides = BTreeMap::new();
    overrides.insert(1, Some(vec![0x00, 0x00, b'm']));
    overrides.insert(99, None);

    assert!(manifest.split_manifest_with_cf_keys(b"", &overrides).is_err());
    let mut bad = BTreeMap::new();
    bad.insert(1, Some(Vec::new()));
    assert!(manifest.split_manifest_with_cf_keys(b"m", &bad).is_err());

    let res = manifest
        .split_manifest_with_cf_keys(b"m", &overrides)
        .expect("split with overrides");

    // CF 0 uses default key "m".
    assert_eq!(res.left.cf_levels(0).unwrap()[0][0].clamp_high.as_deref(), Some(&b"m"[..]));
    assert_eq!(res.right.cf_levels(0).unwrap()[0][0].clamp_low.as_deref(), Some(&b"m"[..]));

    // CF 1 uses prefixed override [0x00, 0x00, b'm'].
    let cf1_split = [0x00, 0x00, b'm'];
    assert_eq!(res.left.cf_levels(1).unwrap()[0][0].clamp_high.as_deref(), Some(&cf1_split[..]));
    assert_eq!(res.right.cf_levels(1).unwrap()[0][0].clamp_low.as_deref(), Some(&cf1_split[..]));

    // CF 99 is preserved unclamped in both children and marked shared.
    let l99 = &res.left.cf_levels(99).unwrap()[0][0];
    let r99 = &res.right.cf_levels(99).unwrap()[0][0];
    assert!(l99.shared && r99.shared);
    assert!(l99.clamp_low.is_none() && l99.clamp_high.is_none());
    assert!(r99.clamp_low.is_none() && r99.clamp_high.is_none());
    assert!(res.shared_ssts.iter().any(|m| m.sst_id == 3 && m.shared));
}
