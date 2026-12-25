use std::collections::BTreeMap;
use std::io;

use morze_mdb::manifest::{MANIFEST_A_OFFSET, MANIFEST_B_OFFSET};
use morze_mdb::{GetResult, Mdb, ShardLayout, PAGE_SIZE};

/// Simple in-memory block device backing a single shard region.
struct MemDisk {
    layout: ShardLayout,
    buf: Vec<u8>,
}

impl MemDisk {
    fn new(region_len: u64, wal_len: u64) -> Self {
        let layout = ShardLayout::from_region(region_len, wal_len).unwrap();
        Self {
            layout,
            buf: vec![0u8; region_len as usize],
        }
    }

    fn write_at(&mut self, off: u64, data: &[u8]) {
        let start = off as usize;
        let end = start + data.len();
        self.buf[start..end].copy_from_slice(data);
    }

    fn read_page(&self, page_id: u32) -> io::Result<Vec<u8>> {
        let off = self.layout.page_dev_off(page_id) as usize;
        Ok(self.buf[off..off + PAGE_SIZE].to_vec())
    }

    fn manifest_a(&self) -> &[u8] {
        &self.buf[MANIFEST_A_OFFSET as usize..MANIFEST_A_OFFSET as usize + PAGE_SIZE]
    }

    fn manifest_b(&self) -> &[u8] {
        &self.buf[MANIFEST_B_OFFSET as usize..MANIFEST_B_OFFSET as usize + PAGE_SIZE]
    }

    fn wal_bytes(&self) -> &[u8] {
        let start = self.layout.wal_offset as usize;
        let end = start + self.layout.wal_len as usize;
        &self.buf[start..end]
    }

    fn apply_wal_flush(&mut self, mdb: &mut Mdb) {
        if let Some(wf) = mdb.prepare_wal_flush() {
            assert_eq!(wf.dev_off % PAGE_SIZE as u64, 0);
            assert_eq!(wf.data.len() % PAGE_SIZE, 0);
            self.write_at(wf.dev_off, &wf.data);
            mdb.commit_wal_flush(wf.seq);
        }
    }

    fn apply_cow_flush(&mut self, mdb: &mut Mdb) {
        if let Some(cf) = mdb.prepare_cow_flush().unwrap() {
            for (off, data) in &cf.page_writes {
                assert_eq!(off % PAGE_SIZE as u64, 0);
                assert_eq!(data.len(), PAGE_SIZE);
                self.write_at(*off, data);
            }
            self.write_at(cf.manifest_write.0, &cf.manifest_write.1);
            mdb.complete_cow_flush(cf.new_checkpoint_seq);
        }
    }

    fn recover(&self, max_cached_pages: usize) -> io::Result<Mdb> {
        Mdb::recover(
            self.layout,
            max_cached_pages,
            self.manifest_a(),
            self.manifest_b(),
            self.wal_bytes(),
            |pid| self.read_page(pid),
        )
    }
}

fn fetch_get(mdb: &mut Mdb, disk: &MemDisk, key: &[u8]) -> Option<Vec<u8>> {
    let mut hops = 0usize;
    loop {
        match mdb.get(key) {
            GetResult::Hit(v) => return v,
            GetResult::NeedPage { page_id, dev_off } => {
                assert_eq!(dev_off, disk.layout.page_dev_off(page_id));
                let raw = disk.read_page(page_id).unwrap();
                mdb.on_page_loaded(page_id, &raw).unwrap();
                hops += 1;
                assert!(hops < 64, "too many page fetches for key {:?}", key);
            }
        }
    }
}

#[test]
fn round_trip_put_get_overwrite_delete() {
    let disk = MemDisk::new(1024 * 1024, 64 * 1024);
    let mut mdb = Mdb::new(disk.layout, 64);

    assert_eq!(fetch_get(&mut mdb, &disk, b"missing"), None);

    mdb.put(b"alpha", b"one").unwrap();
    mdb.put(b"beta", b"two").unwrap();
    mdb.put(b"gamma", b"three").unwrap();

    assert_eq!(fetch_get(&mut mdb, &disk, b"alpha"), Some(b"one".to_vec()));
    assert_eq!(fetch_get(&mut mdb, &disk, b"beta"), Some(b"two".to_vec()));
    assert_eq!(fetch_get(&mut mdb, &disk, b"gamma"), Some(b"three".to_vec()));

    // Overwrite
    mdb.put(b"beta", b"TWO_UPDATED").unwrap();
    assert_eq!(
        fetch_get(&mut mdb, &disk, b"beta"),
        Some(b"TWO_UPDATED".to_vec())
    );

    // Delete existing and missing
    assert!(mdb.delete(b"alpha").unwrap());
    assert!(!mdb.delete(b"alpha").unwrap());
    assert!(!mdb.delete(b"never-existed").unwrap());
    assert_eq!(fetch_get(&mut mdb, &disk, b"alpha"), None);
    assert_eq!(
        fetch_get(&mut mdb, &disk, b"gamma"),
        Some(b"three".to_vec())
    );
}

#[test]
fn btree_splits_across_10000_keys() {
    let mut disk = MemDisk::new(8 * 1024 * 1024, 512 * 1024);
    let mut mdb = Mdb::new(disk.layout, 256);

    let count = 10_000u32;
    for i in 0..count {
        let k = format!("key-{i:06}");
        let v = format!("val-{i:06}-payload");
        mdb.put(k.as_bytes(), v.as_bytes()).unwrap();
        if i % 500 == 499 {
            disk.apply_wal_flush(&mut mdb);
            disk.apply_cow_flush(&mut mdb);
        }
    }
    disk.apply_wal_flush(&mut mdb);
    disk.apply_cow_flush(&mut mdb);

    for i in 0..count {
        let k = format!("key-{i:06}");
        let expected = format!("val-{i:06}-payload");
        assert_eq!(
            fetch_get(&mut mdb, &disk, k.as_bytes()),
            Some(expected.into_bytes()),
            "mismatch at key {i}"
        );
    }

    // Reopen from disk and verify every key survives recovery.
    let mut reopened = disk.recover(128).unwrap();
    for i in 0..count {
        let k = format!("key-{i:06}");
        let expected = format!("val-{i:06}-payload");
        assert_eq!(
            fetch_get(&mut reopened, &disk, k.as_bytes()),
            Some(expected.into_bytes()),
            "reopen mismatch at key {i}"
        );
    }
}

#[test]
fn eviction_with_tiny_cache_need_page_loop() {
    let mut disk = MemDisk::new(4 * 1024 * 1024, 256 * 1024);
    let mut mdb = Mdb::new(disk.layout, 64);

    let count = 2_000u32;
    for i in 0..count {
        let k = format!("k{i:05}");
        let v = format!("value-{i:05}-0123456789abcdef");
        mdb.put(k.as_bytes(), v.as_bytes()).unwrap();
    }
    disk.apply_wal_flush(&mut mdb);
    disk.apply_cow_flush(&mut mdb);

    // Reopen with max_cached_pages = 8 (much smaller than the tree).
    let mut cold = disk.recover(8).unwrap();
    assert!(cold.cached_pages() <= 8);

    let mut need_page_events = 0usize;
    for i in (0..count).rev() {
        let k = format!("k{i:05}");
        let expected = format!("value-{i:05}-0123456789abcdef").into_bytes();
        loop {
            match cold.get(k.as_bytes()) {
                GetResult::Hit(v) => {
                    assert_eq!(v, Some(expected));
                    break;
                }
                GetResult::NeedPage { page_id, dev_off } => {
                    need_page_events += 1;
                    assert_eq!(dev_off, disk.layout.page_dev_off(page_id));
                    let raw = disk.read_page(page_id).unwrap();
                    cold.on_page_loaded(page_id, &raw).unwrap();
                    assert!(
                        cold.cached_pages() <= 8,
                        "cache exceeded bound: {}",
                        cold.cached_pages()
                    );
                }
            }
        }
    }
    assert!(
        need_page_events > 0,
        "expected NeedPage fetches when tree exceeds cache"
    );
}

#[test]
fn crash_torn_wal_tail_ignored() {
    let mut disk = MemDisk::new(1024 * 1024, 128 * 1024);
    let mut mdb = Mdb::new(disk.layout, 64);

    // Batch 1 (committed via CoW)
    mdb.put(b"a", b"1").unwrap();
    disk.apply_wal_flush(&mut mdb);
    disk.apply_cow_flush(&mut mdb);

    // Batch 2 (WAL only, durable)
    mdb.put(b"b", b"2").unwrap();
    disk.apply_wal_flush(&mut mdb);

    // Batch 3 (WAL only, corrupted/torn tail)
    mdb.put(b"c", b"3").unwrap();
    let wf3 = mdb.prepare_wal_flush().unwrap();
    let mut torn = wf3.data.clone();
    // Corrupt a byte inside the payload.
    torn[30] ^= 0xFF;
    disk.write_at(wf3.dev_off, &torn);
    mdb.commit_wal_flush(wf3.seq);

    let mut recovered = disk.recover(64).unwrap();
    assert_eq!(fetch_get(&mut recovered, &disk, b"a"), Some(b"1".to_vec()));
    assert_eq!(fetch_get(&mut recovered, &disk, b"b"), Some(b"2".to_vec()));
    assert_eq!(fetch_get(&mut recovered, &disk, b"c"), None);
}

#[test]
fn crash_mid_cow_flush_falls_back_to_prev_manifest_plus_wal() {
    let mut disk = MemDisk::new(1024 * 1024, 128 * 1024);
    let mut mdb = Mdb::new(disk.layout, 64);

    // Commit gen 1
    mdb.put(b"k1", b"v1").unwrap();
    disk.apply_wal_flush(&mut mdb);
    disk.apply_cow_flush(&mut mdb);
    assert_eq!(mdb.manifest_gen(), 1);

    // Add more keys and flush WAL
    mdb.put(b"k2", b"v2").unwrap();
    mdb.put(b"k1", b"v1-new").unwrap();
    disk.apply_wal_flush(&mut mdb);

    // Prepare CoW flush gen 2, write pages, but CRASH before writing Manifest!
    let cf = mdb.prepare_cow_flush().unwrap().unwrap();
    for (off, data) in &cf.page_writes {
        disk.write_at(*off, data);
    }

    let mut recovered = disk.recover(64).unwrap();
    assert_eq!(recovered.manifest_gen(), 1);
    assert_eq!(
        fetch_get(&mut recovered, &disk, b"k1"),
        Some(b"v1-new".to_vec())
    );
    assert_eq!(fetch_get(&mut recovered, &disk, b"k2"), Some(b"v2".to_vec()));
}

#[test]
fn crash_mid_manifest_write_uses_valid_ab_partner() {
    let mut disk = MemDisk::new(1024 * 1024, 128 * 1024);
    let mut mdb = Mdb::new(disk.layout, 64);

    // Commit gen 1 to Manifest A
    mdb.put(b"gen1", b"ok").unwrap();
    disk.apply_wal_flush(&mut mdb);
    disk.apply_cow_flush(&mut mdb);

    // Commit gen 2 to Manifest B, corrupting Manifest B mid-write
    mdb.put(b"gen2", b"should-not-commit-via-manifest").unwrap();
    let cf = mdb.prepare_cow_flush().unwrap().unwrap();
    for (off, data) in &cf.page_writes {
        disk.write_at(*off, data);
    }
    let mut bad_manifest = cf.manifest_write.1.clone();
    bad_manifest[12] ^= 0xAA; // Corrupt manifest_gen bytes so CRC fails
    disk.write_at(cf.manifest_write.0, &bad_manifest);

    let mut recovered = disk.recover(64).unwrap();
    assert_eq!(recovered.manifest_gen(), 1);
    assert_eq!(
        fetch_get(&mut recovered, &disk, b"gen1"),
        Some(b"ok".to_vec())
    );
    // gen2 was never WAL-flushed, and Manifest B was torn, so gen2 must be absent.
    assert_eq!(fetch_get(&mut recovered, &disk, b"gen2"), None);
}

#[test]
fn differential_vs_btreemap_5000_ops() {
    let mut disk = MemDisk::new(4 * 1024 * 1024, 256 * 1024);
    let mut mdb = Mdb::new(disk.layout, 128);
    let mut model = BTreeMap::<Vec<u8>, Vec<u8>>::new();

    let mut rng: u64 = 0xDEAD_BEEF_CAFE_BABEu64;
    let next = |s: &mut u64| -> u64 {
        let mut x = *s;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        *s = x;
        x
    };

    for step in 0..5_000usize {
        let op = next(&mut rng) % 10;
        let key_id = next(&mut rng) % 800;
        let key = format!("k-{key_id:04}").into_bytes();

        if op < 5 {
            let vlen = (next(&mut rng) % 64) as usize;
            let val = vec![(next(&mut rng) & 0xFF) as u8; vlen];
            let _ = fetch_get(&mut mdb, &disk, &key);
            mdb.put(&key, &val).unwrap();
            model.insert(key, val);
        } else if op < 8 {
            let _ = fetch_get(&mut mdb, &disk, &key);
            let got = mdb.delete(&key).unwrap();
            let expected = model.remove(&key).is_some();
            assert_eq!(got, expected, "delete mismatch at step {step}");
        } else {
            let got = fetch_get(&mut mdb, &disk, &key);
            let expected = model.get(&key).cloned();
            assert_eq!(got, expected, "get mismatch at step {step}");
        }

        if step % 100 == 99 {
            disk.apply_wal_flush(&mut mdb);
        }
        if step % 350 == 349 {
            disk.apply_cow_flush(&mut mdb);
        }
        if step % 700 == 699 {
            mdb = disk.recover(128).unwrap();
        }
    }

    disk.apply_wal_flush(&mut mdb);
    disk.apply_cow_flush(&mut mdb);
    let mut reopened = disk.recover(64).unwrap();

    for key_id in 0..800u64 {
        let key = format!("k-{key_id:04}").into_bytes();
        assert_eq!(
            fetch_get(&mut reopened, &disk, &key),
            model.get(&key).cloned(),
            "final mismatch for key {key_id}"
        );
    }
}
