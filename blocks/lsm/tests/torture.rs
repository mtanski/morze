use std::collections::{BTreeMap, BTreeSet, HashMap};

use morze_lsm::{
    LsmConfig, LsmEngine, LsmError, LsmGet, LsmManifest, LsmScan, SstError,
};

/// Simple deterministic xorshift64 PRNG.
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
    ssts: HashMap<u64, Vec<u8>>,
    next_chunk_id: u64,
}

impl ChunkStore {
    fn new() -> Self {
        Self {
            ssts: HashMap::new(),
            next_chunk_id: 1,
        }
    }

    fn alloc_chunk(&mut self) -> u64 {
        let id = self.next_chunk_id;
        self.next_chunk_id += 1;
        id
    }

    fn read_slice(&self, sst_id: u64, offset: u64, len: u32) -> &[u8] {
        let data = self
            .ssts
            .get(&sst_id)
            .unwrap_or_else(|| panic!("missing live SSTable {}", sst_id));
        &data[offset as usize..(offset as usize + len as usize)]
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
                    engine
                        .on_meta_loaded(sst_id, self.read_slice(sst_id, offset, len))
                        .expect("meta load failed");
                }
                LsmGet::NeedBlock {
                    sst_id,
                    offset,
                    len,
                    ..
                } => {
                    engine
                        .on_block_loaded(sst_id, offset, self.read_slice(sst_id, offset, len))
                        .expect("block load failed");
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
                    engine
                        .on_meta_loaded(sst_id, self.read_slice(sst_id, offset, len))
                        .expect("meta load failed");
                }
                LsmScan::NeedBlock {
                    sst_id,
                    offset,
                    len,
                    ..
                } => {
                    engine
                        .on_block_loaded(sst_id, offset, self.read_slice(sst_id, offset, len))
                        .expect("block load failed");
                }
            }
        }
    }
}

fn assert_no_orphaned_live_ssts(manifest: &LsmManifest, store: &ChunkStore) {
    let live: BTreeSet<u64> = manifest.all_live_sst_ids();
    for id in &live {
        assert!(
            store.ssts.contains_key(id),
            "live SST {} missing from chunk store",
            id
        );
    }
    let stored: BTreeSet<u64> = store.ssts.keys().copied().collect();
    assert_eq!(live, stored, "chunk store contains orphaned SSTables");
}

#[test]
fn differential_torture_50k_ops() {
    let config = LsmConfig {
        num_levels: 4,
        block_size: 256,
        l0_compaction_trigger: 3,
        level_size_base_bytes: 2048,
        level_size_multiplier: 2,
        target_sst_bytes: 2048,
        max_cached_blocks: 8,
        bits_per_key: 10,
        ..LsmConfig::default()
    };

    let mut rng = Rng(0x00c0_ffee_dead_beef);
    let mut engine = LsmEngine::new(config.clone());
    let mut store = ChunkStore::new();
    let mut oracle: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut durable_oracle: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut durable_manifest = engine.manifest().clone();
    let mut lsn = 1u64;

    let key_space = 400usize;
    let prefixes: [&[u8]; 4] = [b"p0/", b"p1/", b"p2/", b"p3/"];

    for op in 0..50_000usize {
        let roll = rng.gen_range(100);
        if roll < 38 {
            // PUT
            let k_idx = rng.gen_range(key_space);
            let pfx = prefixes[k_idx % prefixes.len()];
            let mut key = pfx.to_vec();
            key.extend_from_slice(format!("{:04}", k_idx).as_bytes());
            let val = format!("v_{}_{}", op, lsn).into_bytes();
            engine.put(key.clone(), val.clone(), lsn);
            oracle.insert(key, val);
            lsn += 1;
        } else if roll < 52 {
            // DELETE
            let k_idx = rng.gen_range(key_space);
            let pfx = prefixes[k_idx % prefixes.len()];
            let mut key = pfx.to_vec();
            key.extend_from_slice(format!("{:04}", k_idx).as_bytes());
            engine.delete(key.clone(), lsn);
            oracle.remove(&key);
            lsn += 1;
        } else if roll < 86 {
            // GET
            let k_idx = rng.gen_range(key_space);
            let pfx = prefixes[k_idx % prefixes.len()];
            let mut key = pfx.to_vec();
            key.extend_from_slice(format!("{:04}", k_idx).as_bytes());
            let got = store.drive_get(&mut engine, &key);
            let expected = oracle.get(&key).cloned();
            assert_eq!(got, expected, "GET mismatch at op {}", op);
        } else if roll < 92 {
            // PREFIX SCAN
            let pfx = prefixes[rng.gen_range(prefixes.len())];
            let limit = 1 + rng.gen_range(20);
            let got = store.drive_scan(&mut engine, pfx, None, limit);
            let expected: Vec<(Vec<u8>, Vec<u8>)> = oracle
                .iter()
                .filter(|(k, _)| k.starts_with(pfx))
                .take(limit)
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            assert_eq!(got, expected, "SCAN mismatch at op {}", op);
        } else if roll < 96 {
            // FLUSH (occasionally abort before commit to simulate uncommitted SST crash)
            engine.freeze_memtable();
            if let Some(frozen_lsn) = engine.oldest_frozen_lsn() {
                let chunk_id = store.alloc_chunk();
                if let Some((meta, bytes)) = engine.build_l0_sst(chunk_id) {
                    if rng.gen_range(10) == 0 {
                        // Simulated uncommitted flush crash: discard SST and reopen durable manifest.
                        let _discarded = (meta, bytes);
                        engine = LsmEngine::open(config.clone(), durable_manifest.clone());
                        oracle = durable_oracle.clone();
                        assert_no_orphaned_live_ssts(&durable_manifest, &store);
                    } else {
                        store.ssts.insert(meta.sst_id, bytes);
                        durable_manifest = engine.commit_flush(meta, frozen_lsn);
                        durable_oracle = oracle.clone();
                        assert_no_orphaned_live_ssts(&durable_manifest, &store);
                    }
                }
            }
        } else {
            // COMPACTION
            while let Some(job) = engine.pick_compaction() {
                let chunk_id = store.alloc_chunk();
                let refs: Vec<(u64, &[u8])> = job
                    .input_ssts
                    .iter()
                    .map(|m| (m.sst_id, store.ssts[&m.sst_id].as_slice()))
                    .collect();
                let res = engine
                    .build_compaction(&job, &refs, chunk_id)
                    .expect("compaction failed");
                for (meta, bytes) in res.new_ssts {
                    store.ssts.insert(meta.sst_id, bytes);
                }
                engine.commit_compaction(res.new_manifest.clone(), &res.obsolete_ssts);
                for obs in res.obsolete_ssts {
                    store.ssts.remove(&obs.sst_id);
                }
                durable_manifest = res.new_manifest;
                // Re-encode manifest round-trip check.
                let encoded = durable_manifest.encode();
                let decoded = LsmManifest::decode(&encoded).expect("manifest decode failed");
                assert_eq!(decoded, durable_manifest);
                assert_no_orphaned_live_ssts(&durable_manifest, &store);
            }
        }
    }

    // Final flush + full verify against oracle.
    engine.freeze_memtable();
    if let Some(frozen_lsn) = engine.oldest_frozen_lsn() {
        let chunk_id = store.alloc_chunk();
        if let Some((meta, bytes)) = engine.build_l0_sst(chunk_id) {
            store.ssts.insert(meta.sst_id, bytes);
            durable_manifest = engine.commit_flush(meta, frozen_lsn);
            durable_oracle = oracle.clone();
        }
    }
    assert_no_orphaned_live_ssts(&durable_manifest, &store);

    // Reopen fresh engine from durable manifest and verify every key.
    let mut reopened = LsmEngine::open(config.clone(), durable_manifest.clone());
    for (k, v) in &durable_oracle {
        assert_eq!(store.drive_get(&mut reopened, k), Some(v.clone()));
    }

    // Corrupt a block in any live SST and verify CRC32 detection on load.
    if let Some(&sst_id) = durable_manifest.all_live_sst_ids().iter().next() {
        let mut corrupt_engine = LsmEngine::open(config, durable_manifest);
        let meta = corrupt_engine.manifest().find_sst(sst_id).unwrap().clone();
        let (off, len) = meta.meta_region();
        corrupt_engine
            .on_meta_loaded(sst_id, store.read_slice(sst_id, off, len))
            .unwrap();
        let mut bad_block = store.read_slice(sst_id, 0, 12).to_vec();
        bad_block[0] ^= 0xff;
        let err = corrupt_engine
            .on_block_loaded(sst_id, 0, &bad_block)
            .unwrap_err();
        assert!(matches!(err, LsmError::Sst(SstError::ChecksumMismatch { .. })));
    }
}
