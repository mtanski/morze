//! Seeded deterministic torture / chaos suite for `morze-mdb`.

use std::collections::{BTreeMap, HashSet};
use std::io;

use morze_mdb::manifest::{Manifest, MANIFEST_A_OFFSET, MANIFEST_B_OFFSET};
use morze_mdb::page::{NodeKind, Page};
use morze_mdb::{GetResult, Mdb, ShardLayout, EMPTY_PAGE, PAGE_SIZE};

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

    fn range(&mut self, n: u64) -> u64 {
        self.next_u64() % n
    }
}

struct SimDisk {
    layout: ShardLayout,
    buf: Vec<u8>,
}

impl SimDisk {
    fn new(region_len: u64, wal_len: u64) -> Self {
        let layout = ShardLayout::from_region(region_len, wal_len).unwrap();
        Self {
            layout,
            buf: vec![0u8; region_len as usize],
        }
    }

    fn write_at(&mut self, off: u64, data: &[u8]) {
        let start = off as usize;
        self.buf[start..start + data.len()].copy_from_slice(data);
    }

    fn read_page(&self, pid: u32) -> io::Result<Vec<u8>> {
        let off = self.layout.page_dev_off(pid) as usize;
        Ok(self.buf[off..off + PAGE_SIZE].to_vec())
    }

    fn manifest_a(&self) -> &[u8] {
        &self.buf[MANIFEST_A_OFFSET as usize..MANIFEST_A_OFFSET as usize + PAGE_SIZE]
    }

    fn manifest_b(&self) -> &[u8] {
        &self.buf[MANIFEST_B_OFFSET as usize..MANIFEST_B_OFFSET as usize + PAGE_SIZE]
    }

    fn wal_bytes(&self) -> &[u8] {
        let s = self.layout.wal_offset as usize;
        let e = s + self.layout.wal_len as usize;
        &self.buf[s..e]
    }

    fn recover(&self, max_cached: usize) -> io::Result<Mdb> {
        Mdb::recover(
            self.layout,
            max_cached,
            self.manifest_a(),
            self.manifest_b(),
            self.wal_bytes(),
            |pid| self.read_page(pid),
        )
    }

    /// Walks the committed on-disk B+Tree from the latest valid A/B Manifest
    /// and asserts zero duplicate/overlapping page references and valid bounds.
    fn verify_on_disk_tree_invariants(&self, mdb: &Mdb) -> usize {
        let total_pages = self.layout.page_count as usize;
        assert_eq!(
            mdb.committed_page_count() + mdb.free_page_count(),
            total_pages,
            "page accounting leak: committed={} free={} total={}",
            mdb.committed_page_count(),
            mdb.free_page_count(),
            total_pages
        );

        let Some((manifest, _)) = Manifest::pick_latest(self.manifest_a(), self.manifest_b())
        else {
            return 0;
        };
        if manifest.root_page == EMPTY_PAGE {
            assert_eq!(mdb.committed_page_count(), 0);
            return 0;
        }

        let mut seen = HashSet::new();
        let mut stack = vec![manifest.root_page];
        while let Some(pid) = stack.pop() {
            assert!(
                pid < self.layout.page_count,
                "reachable page {pid} out of bounds"
            );
            assert!(
                seen.insert(pid),
                "double-referenced page {pid} in committed CoW tree"
            );
            let raw = self.read_page(pid).unwrap();
            let page = Page::decode(pid, &raw).expect("committed page CRC/decode failed");
            if let NodeKind::Internal { children, keys } = page.kind {
                assert_eq!(children.len(), keys.len() + 1);
                for c in children {
                    stack.push(c);
                }
            }
        }
        assert_eq!(
            seen.len(),
            mdb.committed_page_count(),
            "leaked pages: reachable={} tracked_committed={}",
            seen.len(),
            mdb.committed_page_count()
        );
        seen.len()
    }
}

fn ensure_get(mdb: &mut Mdb, disk: &SimDisk, key: &[u8]) -> Option<Vec<u8>> {
    let mut fetches = 0usize;
    loop {
        match mdb.get(key) {
            GetResult::Hit(v) => return v,
            GetResult::NeedPage { page_id, .. } => {
                let raw = disk.read_page(page_id).unwrap();
                mdb.on_page_loaded(page_id, &raw).unwrap();
                fetches += 1;
                assert!(fetches < 64, "runaway NeedPage loop");
            }
        }
    }
}

#[test]
fn torture_50k_differential_fuzz_with_flushes_reopens_and_invariants() {
    let mut disk = SimDisk::new(8 * 1024 * 1024, 512 * 1024);
    let mut mdb = Mdb::new(disk.layout, 128);
    let mut model = BTreeMap::<Vec<u8>, Vec<u8>>::new();
    let mut rng = Rng(0xA5A5_1234_5678_9ABCu64);

    let key_space = 2_500u64;

    for step in 0..50_000usize {
        let choice = rng.range(100);
        let kid = rng.range(key_space);
        let key = format!("k-{kid:05}").into_bytes();

        if choice < 48 {
            // Put / overwrite
            let vlen = (rng.range(96) + 1) as usize;
            let fill = (rng.range(255) + 1) as u8;
            let val = vec![fill; vlen];
            let _ = ensure_get(&mut mdb, &disk, &key);
            mdb.put(&key, &val).unwrap();
            model.insert(key, val);
        } else if choice < 78 {
            // Delete
            let _ = ensure_get(&mut mdb, &disk, &key);
            let got = mdb.delete(&key).unwrap();
            let exp = model.remove(&key).is_some();
            assert_eq!(got, exp, "delete mismatch at step {step}");
        } else if choice < 94 {
            // Point get
            let got = ensure_get(&mut mdb, &disk, &key);
            assert_eq!(got, model.get(&key).cloned(), "get mismatch at step {step}");
        } else {
            // Short ordered probe (range-like adjacency check)
            let start = rng.range(key_space.saturating_sub(16));
            for k in start..start + 16 {
                let rk = format!("k-{k:05}").into_bytes();
                assert_eq!(
                    ensure_get(&mut mdb, &disk, &rk),
                    model.get(&rk).cloned(),
                    "range-probe mismatch at step {step} key {k}"
                );
            }
        }

        if step % 250 == 249 {
            if let Some(wf) = mdb.prepare_wal_flush() {
                disk.write_at(wf.dev_off, &wf.data);
                mdb.commit_wal_flush(wf.seq);
            }
        }
        if step % 1_000 == 999 {
            if let Some(wf) = mdb.prepare_wal_flush() {
                disk.write_at(wf.dev_off, &wf.data);
                mdb.commit_wal_flush(wf.seq);
            }
            if let Some(cf) = mdb.prepare_cow_flush().unwrap() {
                for (off, data) in &cf.page_writes {
                    disk.write_at(*off, data);
                }
                disk.write_at(cf.manifest_write.0, &cf.manifest_write.1);
                mdb.complete_cow_flush(cf.new_checkpoint_seq);
            }
            disk.verify_on_disk_tree_invariants(&mdb);
        }
        if step % 5_000 == 4_999 {
            mdb = disk.recover(128).unwrap();
            disk.verify_on_disk_tree_invariants(&mdb);
        }
    }

    // Final flush + reopen + exhaustive verification of the whole key space.
    if let Some(wf) = mdb.prepare_wal_flush() {
        disk.write_at(wf.dev_off, &wf.data);
        mdb.commit_wal_flush(wf.seq);
    }
    if let Some(cf) = mdb.prepare_cow_flush().unwrap() {
        for (off, data) in &cf.page_writes {
            disk.write_at(*off, data);
        }
        disk.write_at(cf.manifest_write.0, &cf.manifest_write.1);
        mdb.complete_cow_flush(cf.new_checkpoint_seq);
    }
    disk.verify_on_disk_tree_invariants(&mdb);

    let mut reopened = disk.recover(64).unwrap();
    disk.verify_on_disk_tree_invariants(&reopened);
    for kid in 0..key_space {
        let key = format!("k-{kid:05}").into_bytes();
        assert_eq!(
            ensure_get(&mut reopened, &disk, &key),
            model.get(&key).cloned(),
            "final mismatch on key {kid}"
        );
    }
}

#[test]
fn torture_random_torn_wal_partial_cow_and_bitflip_detection() {
    let mut rng = Rng(0x51C0_FFEE_BADC_0DE1u64);

    for trial in 0..25usize {
        let mut disk = SimDisk::new(2 * 1024 * 1024, 128 * 1024);
        let mut mdb = Mdb::new(disk.layout, 64);

        // Durable base checkpoint.
        let mut base = BTreeMap::<Vec<u8>, Vec<u8>>::new();
        for i in 0..80u32 {
            let k = format!("base-{i:03}").into_bytes();
            let v = format!("v-{trial}-{i:03}").into_bytes();
            mdb.put(&k, &v).unwrap();
            base.insert(k, v);
        }
        if let Some(wf) = mdb.prepare_wal_flush() {
            disk.write_at(wf.dev_off, &wf.data);
            mdb.commit_wal_flush(wf.seq);
        }
        if let Some(cf) = mdb.prepare_cow_flush().unwrap() {
            for (off, data) in &cf.page_writes {
                disk.write_at(*off, data);
            }
            disk.write_at(cf.manifest_write.0, &cf.manifest_write.1);
            mdb.complete_cow_flush(cf.new_checkpoint_seq);
        }

        // Durable WAL batch on top of base.
        let mut with_wal = base.clone();
        for i in 0..20u32 {
            let k = format!("wal-{i:03}").into_bytes();
            let v = format!("wv-{trial}-{i:03}").into_bytes();
            mdb.put(&k, &v).unwrap();
            with_wal.insert(k, v);
        }
        if let Some(wf) = mdb.prepare_wal_flush() {
            disk.write_at(wf.dev_off, &wf.data);
            mdb.commit_wal_flush(wf.seq);
        }

        // Torn WAL batch at an arbitrary byte offset inside the frame.
        mdb.put(b"torn-key", b"should-never-appear").unwrap();
        let torn_wf = mdb.prepare_wal_flush().unwrap();
        let mut torn_buf = torn_wf.data.clone();
        let cut = (rng.range((torn_buf.len() - 1) as u64) + 1) as usize;
        torn_buf[cut] ^= 0x5A;
        disk.write_at(torn_wf.dev_off, &torn_buf);
        mdb.commit_wal_flush(torn_wf.seq);

        // Partial CoW flush: write only a subset of pages, never flip manifest.
        let mut snapshot = disk.buf.clone();
        if let Some(cf) = mdb.prepare_cow_flush().unwrap() {
            let take = if cf.page_writes.len() > 1 {
                (rng.range((cf.page_writes.len() - 1) as u64) + 1) as usize
            } else {
                cf.page_writes.len()
            };
            for (off, data) in &cf.page_writes[..take] {
                let s = *off as usize;
                snapshot[s..s + data.len()].copy_from_slice(data);
            }
            // Corrupt inactive manifest write too.
            let mut bad_m = cf.manifest_write.1.clone();
            let mpos = rng.range(44) as usize;
            bad_m[mpos] ^= 0xFF;
            let ms = cf.manifest_write.0 as usize;
            snapshot[ms..ms + bad_m.len()].copy_from_slice(&bad_m);
        }
        disk.buf = snapshot;

        // Recovery must succeed and match `with_wal` exactly (base + valid WAL).
        let mut recovered = disk.recover(32).unwrap();
        for (k, v) in &with_wal {
            assert_eq!(ensure_get(&mut recovered, &disk, k), Some(v.clone()));
        }
        assert_eq!(ensure_get(&mut recovered, &disk, b"torn-key"), None);

        // Flipping a single bit in the committed root page MUST be detected.
        let root = recovered.root_page();
        if root != EMPTY_PAGE {
            let mut corrupted_page = disk.read_page(root).unwrap();
            let byte_idx = rng.range(PAGE_SIZE as u64) as usize;
            let bit = 1u8 << (rng.range(8) as u8);
            corrupted_page[byte_idx] ^= bit;
            assert!(
                Page::decode(root, &corrupted_page).is_err(),
                "single-bit flip on root page {root} byte {byte_idx} went undetected"
            );
        }
    }
}

#[test]
fn torture_tight_cache_eviction_mixed_workload() {
    let mut disk = SimDisk::new(4 * 1024 * 1024, 256 * 1024);
    let mut mdb = Mdb::new(disk.layout, 8);
    let mut model = BTreeMap::<Vec<u8>, Vec<u8>>::new();
    let mut rng = Rng(0x0123_4567_89AB_CDEFu64);

    // Populate 1,500 keys and flush so tree is much larger than 8 pages.
    for i in 0..1_500u32 {
        let k = format!("tight-{i:04}").into_bytes();
        let v = format!("payload-{i:04}-abcdef0123456789").into_bytes();
        mdb.put(&k, &v).unwrap();
        model.insert(k, v);
    }
    if let Some(wf) = mdb.prepare_wal_flush() {
        disk.write_at(wf.dev_off, &wf.data);
        mdb.commit_wal_flush(wf.seq);
    }
    if let Some(cf) = mdb.prepare_cow_flush().unwrap() {
        for (off, data) in &cf.page_writes {
            disk.write_at(*off, data);
        }
        disk.write_at(cf.manifest_write.0, &cf.manifest_write.1);
        mdb.complete_cow_flush(cf.new_checkpoint_seq);
    }

    let mut tight = disk.recover(8).unwrap();
    assert!(tight.cached_pages() <= 8);

    for step in 0..3_000usize {
        let kid = rng.range(1_500);
        let k = format!("tight-{kid:04}").into_bytes();
        let op = rng.range(10);
        if op < 5 {
            assert_eq!(ensure_get(&mut tight, &disk, &k), model.get(&k).cloned());
        } else if op < 8 {
            let v = format!("upd-{step:05}").into_bytes();
            let _ = ensure_get(&mut tight, &disk, &k);
            tight.put(&k, &v).unwrap();
            model.insert(k, v);
        } else {
            let _ = ensure_get(&mut tight, &disk, &k);
            assert_eq!(tight.delete(&k).unwrap(), model.remove(&k).is_some());
        }

        if step % 150 == 149 {
            if let Some(wf) = tight.prepare_wal_flush() {
                disk.write_at(wf.dev_off, &wf.data);
                tight.commit_wal_flush(wf.seq);
            }
            if let Some(cf) = tight.prepare_cow_flush().unwrap() {
                for (off, data) in &cf.page_writes {
                    disk.write_at(*off, data);
                }
                disk.write_at(cf.manifest_write.0, &cf.manifest_write.1);
                tight.complete_cow_flush(cf.new_checkpoint_seq);
            }
            assert!(tight.cached_pages() <= 8);
            disk.verify_on_disk_tree_invariants(&tight);
        }
    }
}
