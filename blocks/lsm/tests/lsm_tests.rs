use std::collections::HashMap;

use morze_lsm::{
    BloomFilter, LsmConfig, LsmEngine, LsmGet, LsmManifest, LsmScan, SstBlock, SstBuilder,
    SstError, SstFooter, SstIndex, ValueEntry, DEFAULT_BITS_PER_KEY, SST_FOOTER_SIZE,
};

struct MemChunkStore {
    chunks: HashMap<u64, Vec<u8>>, // sst_id -> raw SSTable bytes
    next_chunk_id: u64,
}

impl MemChunkStore {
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

    fn put_sst(&mut self, sst_id: u64, bytes: Vec<u8>) {
        self.chunks.insert(sst_id, bytes);
    }

    fn remove_sst(&mut self, sst_id: u64) {
        self.chunks.remove(&sst_id);
    }

    fn read_slice(&self, sst_id: u64, offset: u64, len: u32) -> &[u8] {
        let buf = self
            .chunks
            .get(&sst_id)
            .unwrap_or_else(|| panic!("missing SSTable {}", sst_id));
        let start = offset as usize;
        let end = start + len as usize;
        &buf[start..end]
    }

    fn drive_get(&self, engine: &mut LsmEngine, key: &[u8]) -> Option<Vec<u8>> {
        loop {
            match engine.get(key) {
                LsmGet::Hit(val) => return val,
                LsmGet::NeedMeta {
                    sst_id,
                    offset,
                    len,
                    ..
                } => {
                    let bytes = self.read_slice(sst_id, offset, len);
                    engine
                        .on_meta_loaded(sst_id, bytes)
                        .expect("meta load should succeed");
                }
                LsmGet::NeedBlock {
                    sst_id,
                    offset,
                    len,
                    ..
                } => {
                    let bytes = self.read_slice(sst_id, offset, len);
                    engine
                        .on_block_loaded(sst_id, offset, bytes)
                        .expect("block load should succeed");
                }
            }
        }
    }

    fn drive_scan(
        &self,
        engine: &mut LsmEngine,
        prefix: &[u8],
        cursor: Option<&[u8]>,
        limit: usize,
    ) -> Vec<(Vec<u8>, Vec<u8>)> {
        loop {
            match engine.scan_prefix(prefix, cursor, limit) {
                LsmScan::Done(rows) => return rows,
                LsmScan::NeedMeta {
                    sst_id,
                    offset,
                    len,
                    ..
                } => {
                    let bytes = self.read_slice(sst_id, offset, len);
                    engine
                        .on_meta_loaded(sst_id, bytes)
                        .expect("meta load should succeed");
                }
                LsmScan::NeedBlock {
                    sst_id,
                    offset,
                    len,
                    ..
                } => {
                    let bytes = self.read_slice(sst_id, offset, len);
                    engine
                        .on_block_loaded(sst_id, offset, bytes)
                        .expect("block load should succeed");
                }
            }
        }
    }

    fn flush_one(&mut self, engine: &mut LsmEngine) -> Option<LsmManifest> {
        engine.freeze_memtable();
        let lsn = engine.oldest_frozen_lsn()?;
        let chunk_id = self.alloc_chunk();
        let (meta, bytes) = engine.build_l0_sst(chunk_id)?;
        self.put_sst(meta.sst_id, bytes);
        Some(engine.commit_flush(meta, lsn))
    }

    fn compact_all(&mut self, engine: &mut LsmEngine) -> usize {
        let mut jobs = 0;
        while let Some(job) = engine.pick_compaction() {
            let chunk_id = self.alloc_chunk();
            let refs: Vec<(u64, &[u8])> = job
                .input_ssts
                .iter()
                .map(|m| (m.sst_id, self.chunks[&m.sst_id].as_slice()))
                .collect();
            let res = engine
                .build_compaction(&job, &refs, chunk_id)
                .expect("compaction should succeed");
            for (meta, bytes) in res.new_ssts {
                self.put_sst(meta.sst_id, bytes);
            }
            engine.commit_compaction(res.new_manifest, &res.obsolete_ssts);
            for obs in res.obsolete_ssts {
                self.remove_sst(obs.sst_id);
            }
            jobs += 1;
        }
        jobs
    }
}

#[test]
fn sstable_round_trip_and_crc() {
    let mut builder = SstBuilder::new(256);
    for i in 0u32..50 {
        let key = format!("key/{:04}", i).into_bytes();
        let val = if i % 7 == 0 {
            ValueEntry::Tombstone
        } else {
            ValueEntry::Put(format!("value-{:04}-payload", i).into_bytes())
        };
        builder.add(key, val).unwrap();
    }
    let built = builder.finish().unwrap();
    assert_eq!(built.num_entries, 50);
    assert!(built.footer.num_blocks > 1);

    let footer_slice = &built.bytes[built.bytes.len() - SST_FOOTER_SIZE..];
    let footer = SstFooter::decode(footer_slice).unwrap();
    assert_eq!(footer, built.footer);

    let idx_bytes =
        &built.bytes[footer.index_off as usize..(footer.index_off as usize + footer.index_len as usize)];
    let index = SstIndex::decode(idx_bytes).unwrap();
    assert_eq!(index.entries().len() as u32, footer.num_blocks);

    let bloom_bytes =
        &built.bytes[footer.bloom_off as usize..(footer.bloom_off as usize + footer.bloom_len as usize)];
    let bloom = BloomFilter::decode(bloom_bytes).unwrap();

    for i in 0u32..50 {
        let key = format!("key/{:04}", i).into_bytes();
        assert!(bloom.may_contain(&key));
        let idx_entry = index.find_block(&key).unwrap();
        let block_bytes = &built.bytes
            [idx_entry.offset as usize..(idx_entry.offset as usize + idx_entry.len as usize)];
        let block = SstBlock::decode(block_bytes).unwrap();
        let expected = if i % 7 == 0 {
            ValueEntry::Tombstone
        } else {
            ValueEntry::Put(format!("value-{:04}-payload", i).into_bytes())
        };
        assert_eq!(block.get(&key), Some(expected));
    }

    // Corrupt a single byte in the first data block and verify CRC failure.
    let first = &index.entries()[0];
    let mut bad_block = built.bytes[first.offset as usize..(first.offset as usize + first.len as usize)].to_vec();
    bad_block[1] ^= 0x5a;
    assert!(matches!(
        SstBlock::decode(&bad_block),
        Err(SstError::ChecksumMismatch { .. })
    ));

    // Corrupt footer magic / checksum.
    let mut bad_footer = footer_slice.to_vec();
    bad_footer[10] ^= 0x01;
    assert!(matches!(
        SstFooter::decode(&bad_footer),
        Err(SstError::ChecksumMismatch { .. })
    ));
}

#[test]
fn bloom_filter_fpr_within_budget() {
    let n = 10_000usize;
    let keys: Vec<Vec<u8>> = (0..n).map(|i| format!("present:{:08}", i).into_bytes()).collect();
    let bloom = BloomFilter::from_keys(keys.iter().map(|k| k.as_slice()), DEFAULT_BITS_PER_KEY);

    // Zero false negatives.
    for k in &keys {
        assert!(bloom.may_contain(k));
    }

    // Round-trip encode/decode.
    let encoded = bloom.encode();
    let decoded = BloomFilter::decode(&encoded).unwrap();
    assert_eq!(bloom, decoded);

    // False positive rate at 10 bits/key should be ~1% (assert generous <= 2.5%).
    let probes = 20_000usize;
    let mut fps = 0usize;
    for i in 0..probes {
        let probe = format!("absent:{:08}", i).into_bytes();
        if decoded.may_contain(&probe) {
            fps += 1;
        }
    }
    let fpr = fps as f64 / probes as f64;
    assert!(fpr <= 0.025, "bloom FPR too high: {:.4}", fpr);
}

#[test]
fn flush_compaction_and_tombstone_gc() {
    let config = LsmConfig {
        num_levels: 3,
        block_size: 256,
        l0_compaction_trigger: 3,
        level_size_base_bytes: 1024,
        level_size_multiplier: 2,
        target_sst_bytes: 2048,
        max_cached_blocks: 16,
        bits_per_key: 10,
        ..LsmConfig::default()
    };
    let mut engine = LsmEngine::new(config.clone());
    let mut store = MemChunkStore::new();

    // Flush 3 L0 SSTables with overlapping updates.
    for i in 0u32..40 {
        engine.put(format!("k{:03}", i).into_bytes(), format!("v1_{}", i).into_bytes(), (i + 1) as u64);
    }
    let m1 = store.flush_one(&mut engine).unwrap();
    assert_eq!(m1.manifest_gen, 1);
    assert_eq!(m1.wal_checkpoint_lsn, 40);

    for i in 10u32..50 {
        engine.put(format!("k{:03}", i).into_bytes(), format!("v2_{}", i).into_bytes(), (41 + i) as u64);
    }
    store.flush_one(&mut engine).unwrap();

    // Delete a slice of keys.
    for i in 0u32..15 {
        engine.delete(format!("k{:03}", i).into_bytes(), (100 + i) as u64);
    }
    store.flush_one(&mut engine).unwrap();

    // L0 trigger reached -> compaction should push into L1/L2 and drop bottom-level tombstones.
    let jobs = store.compact_all(&mut engine);
    assert!(jobs >= 1);
    assert!(engine.manifest().levels[0].is_empty());

    // Verify all keys reflect latest state.
    for i in 0u32..50 {
        let got = store.drive_get(&mut engine, format!("k{:03}", i).as_bytes());
        if i < 15 {
            assert_eq!(got, None, "deleted key k{:03} resurrected", i);
        } else {
            assert_eq!(got, Some(format!("v2_{}", i).into_bytes()));
        }
    }

    // Verify total SST entries no longer retain the 15 deleted tombstones at bottom level.
    let total_entries: u64 = engine
        .manifest()
        .levels
        .iter()
        .flatten()
        .map(|m| m.num_entries)
        .sum();
    assert_eq!(total_entries, 35, "tombstones should have been GC'd at bottom level");

    // Reopen from encoded manifest and verify round-trip.
    let raw_manifest = engine.manifest().encode();
    let decoded_manifest = LsmManifest::decode(&raw_manifest).unwrap();
    let mut reopened = LsmEngine::open(config, decoded_manifest);
    assert_eq!(
        store.drive_get(&mut reopened, b"k020"),
        Some(b"v2_20".to_vec())
    );
    assert_eq!(store.drive_get(&mut reopened, b"k005"), None);
}

#[test]
fn prefix_scan_readdir_and_tight_lru_eviction() {
    let config = LsmConfig {
        num_levels: 3,
        block_size: 128,
        l0_compaction_trigger: 10, // Keep multiple overlapping L0 SSTables.
        level_size_base_bytes: 4096,
        level_size_multiplier: 2,
        target_sst_bytes: 4096,
        max_cached_blocks: 4, // Tight LRU cache.
        bits_per_key: 10,
        ..LsmConfig::default()
    };
    let mut engine = LsmEngine::new(config);
    let mut store = MemChunkStore::new();

    // Flush 5 overlapping L0 SSTables covering dir/ and other/.
    for i in 0u32..30 {
        engine.put(format!("dir/f{:02}", i).into_bytes(), format!("v1_{}", i).into_bytes(), (i + 1) as u64);
        engine.put(format!("other/{:02}", i).into_bytes(), b"skip".to_vec(), (i + 1) as u64);
    }
    store.flush_one(&mut engine).unwrap();

    for i in (0u32..30).step_by(2) {
        engine.put(format!("dir/f{:02}", i).into_bytes(), format!("v2_{}", i).into_bytes(), 100 + i as u64);
    }
    store.flush_one(&mut engine).unwrap();

    for i in (0u32..30).step_by(5) {
        engine.delete(format!("dir/f{:02}", i).into_bytes(), 200 + i as u64);
    }
    store.flush_one(&mut engine).unwrap();

    // Active memtable adds a new entry and deletes another.
    engine.put(b"dir/f30".to_vec(), b"mem_new".to_vec(), 300);
    engine.delete(b"dir/f03".to_vec(), 301);

    // Full paginated prefix scan with limit=5.
    let mut cursor: Option<Vec<u8>> = None;
    let mut collected = Vec::new();
    loop {
        let page = store.drive_scan(&mut engine, b"dir/", cursor.as_deref(), 5);
        if page.is_empty() {
            break;
        }
        assert!(page.len() <= 5);
        cursor = page.last().map(|(k, _)| k.clone());
        collected.extend(page);
    }

    let mut expected = Vec::new();
    for i in 0u32..=30 {
        if i != 30 && (i % 5 == 0 || i == 3) {
            continue;
        }
        let val = if i == 30 {
            b"mem_new".to_vec()
        } else if i % 2 == 0 {
            format!("v2_{}", i).into_bytes()
        } else {
            format!("v1_{}", i).into_bytes()
        };
        expected.push((format!("dir/f{:02}", i).into_bytes(), val));
    }

    assert_eq!(collected, expected);
    assert!(engine.block_cache().len() <= 4);
    assert!(engine.block_cache().evictions() > 0, "tight LRU should have evicted blocks");
}

#[test]
fn build_compaction_is_pure_and_commit_compaction_evicts_obsolete() {
    let config = LsmConfig {
        num_levels: 3,
        block_size: 256,
        l0_compaction_trigger: 2,
        level_size_base_bytes: 1024,
        level_size_multiplier: 2,
        target_sst_bytes: 4096,
        max_cached_blocks: 16,
        bits_per_key: 10,
        ..LsmConfig::default()
    };
    let mut engine = LsmEngine::new(config);
    let mut store = MemChunkStore::new();

    engine.put(b"a".to_vec(), b"1".to_vec(), 1);
    store.flush_one(&mut engine).unwrap();
    engine.put(b"b".to_vec(), b"2".to_vec(), 2);
    store.flush_one(&mut engine).unwrap();

    // Warm the block cache for both L0 SSTs.
    assert_eq!(store.drive_get(&mut engine, b"a"), Some(b"1".to_vec()));
    assert_eq!(store.drive_get(&mut engine, b"b"), Some(b"2".to_vec()));
    let cache_len_before = engine.block_cache().len();
    assert!(cache_len_before >= 2);
    let manifest_before = engine.manifest().clone();

    let job = engine.pick_compaction().expect("compaction job");
    let refs: Vec<(u64, &[u8])> = job
        .input_ssts
        .iter()
        .map(|m| (m.sst_id, store.chunks[&m.sst_id].as_slice()))
        .collect();
    let res = engine
        .build_compaction(&job, &refs, 999)
        .expect("build_compaction");

    // build_compaction must not mutate manifest or evict caches.
    assert_eq!(engine.manifest(), &manifest_before);
    assert_eq!(engine.block_cache().len(), cache_len_before);

    // After commit_compaction, manifest updates and obsolete SST blocks are evicted.
    for (meta, bytes) in res.new_ssts {
        store.put_sst(meta.sst_id, bytes);
    }
    engine.commit_compaction(res.new_manifest.clone(), &res.obsolete_ssts);
    assert_eq!(engine.manifest(), &res.new_manifest);
    assert_eq!(engine.block_cache().len(), 0);
}

#[test]
fn on_block_loaded_ignores_evicted_or_unknown_sst() {
    let config = LsmConfig::default();
    let mut engine = LsmEngine::new(config);
    let mut store = MemChunkStore::new();

    engine.put(b"k".to_vec(), b"v".to_vec(), 1);
    store.flush_one(&mut engine).unwrap();
    let sst_id = engine.manifest().levels[0][0].sst_id;

    // Fetch a real encoded block slice.
    let sst_bytes = &store.chunks[&sst_id];
    let block_bytes = match engine.get(b"k") {
        LsmGet::NeedMeta { offset, len, .. } => {
            engine
                .on_meta_loaded(sst_id, &sst_bytes[offset as usize..(offset as usize + len as usize)])
                .unwrap();
            match engine.get(b"k") {
                LsmGet::NeedBlock { offset, len, .. } => {
                    (offset, sst_bytes[offset as usize..(offset as usize + len as usize)].to_vec())
                }
                other => panic!("expected NeedBlock, got {other:?}"),
            }
        }
        other => panic!("expected NeedMeta, got {other:?}"),
    };

    // Unknown SST id must return UnknownSst without caching (matching on_meta_loaded).
    let err = engine
        .on_block_loaded(sst_id + 42, block_bytes.0, &block_bytes.1)
        .expect_err("unknown sst_id must fail");
    assert!(matches!(err, morze_lsm::LsmError::UnknownSst(id) if id == sst_id + 42));
    assert_eq!(engine.block_cache().len(), 0);
}

#[test]
fn freeze_memtable_resets_active_max_lsn() {
    let mut engine = LsmEngine::new(LsmConfig::default());
    let mut store = MemChunkStore::new();

    engine.put(b"k1".to_vec(), b"v1".to_vec(), 50);
    engine.freeze_memtable();
    assert_eq!(engine.oldest_frozen_lsn(), Some(50));
    let m1 = store.flush_one(&mut engine).unwrap();
    assert_eq!(m1.wal_checkpoint_lsn, 50);

    // Next batch with lower LSN must report 10, not stale 50.
    engine.put(b"k2".to_vec(), b"v2".to_vec(), 10);
    engine.freeze_memtable();
    assert_eq!(engine.oldest_frozen_lsn(), Some(10));
}
