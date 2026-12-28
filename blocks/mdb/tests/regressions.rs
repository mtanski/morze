use std::collections::HashSet;
use std::io;

use morze_mdb::manifest::{Manifest, MANIFEST_A_OFFSET, MANIFEST_B_OFFSET};
use morze_mdb::page::{NodeKind, Page, MAX_KEY_LEN};
use morze_mdb::wal::{encode_batch, scan_wal, WalOp};
use morze_mdb::{GetResult, Mdb, ShardLayout, EMPTY_PAGE, PAGE_SIZE};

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
        self.buf[start..start + data.len()].copy_from_slice(data);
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
        let s = self.layout.wal_offset as usize;
        let e = s + self.layout.wal_len as usize;
        &self.buf[s..e]
    }

    fn apply_cow_flush(&mut self, mdb: &mut Mdb) {
        if let Some(cf) = mdb.prepare_cow_flush().unwrap() {
            for (off, data) in &cf.page_writes {
                self.write_at(*off, data);
            }
            self.write_at(cf.manifest_write.0, &cf.manifest_write.1);
            mdb.complete_cow_flush(cf.new_checkpoint_seq);
        }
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

    fn reachable_pages(&self) -> HashSet<u32> {
        let mut seen = HashSet::new();
        let Some((manifest, _)) = Manifest::pick_latest(self.manifest_a(), self.manifest_b())
        else {
            return seen;
        };
        if manifest.root_page == EMPTY_PAGE {
            return seen;
        }
        let mut stack = vec![manifest.root_page];
        while let Some(pid) = stack.pop() {
            assert!(seen.insert(pid));
            let raw = self.read_page(pid).unwrap();
            let page = Page::decode(pid, &raw).unwrap();
            if let NodeKind::Internal { children, .. } = page.kind {
                stack.extend(children);
            }
        }
        seen
    }
}

fn fetch_get(mdb: &mut Mdb, disk: &MemDisk, key: &[u8]) -> Option<Vec<u8>> {
    let mut hops = 0usize;
    loop {
        match mdb.get(key) {
            GetResult::Hit(v) => return v,
            GetResult::NeedPage { page_id, .. } => {
                let raw = disk.read_page(page_id).unwrap();
                mdb.on_page_loaded(page_id, &raw).unwrap();
                hops += 1;
                assert!(hops < 64);
            }
        }
    }
}

#[test]
fn abort_cow_flush_restores_non_inflight_and_reclaims_deferred_pages() {
    let mut disk = MemDisk::new(256 * 1024, 32 * 1024);
    let mut mdb = Mdb::new(disk.layout, 64);

    // No-op when nothing is in flight.
    mdb.abort_cow_flush();

    // Commit gen 1.
    mdb.put(b"k1", b"v1").unwrap();
    disk.apply_cow_flush(&mut mdb);
    assert_eq!(mdb.manifest_gen(), 1);
    assert_eq!(mdb.committed_page_count(), 1);

    // Prepare gen 2, verify second prepare fails with WouldBlock, then abort.
    mdb.put(b"k1", b"v2").unwrap();
    let _cf_aborted = mdb.prepare_cow_flush().unwrap().unwrap();
    let err = mdb.prepare_cow_flush().unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::WouldBlock);

    mdb.abort_cow_flush();
    assert_eq!(mdb.manifest_gen(), 1);

    // Additional mutation after abort, then retry CoW flush and verify commit.
    mdb.put(b"k2", b"v2-extra").unwrap();
    disk.apply_cow_flush(&mut mdb);
    assert_eq!(mdb.manifest_gen(), 2);

    // Deferred superseded page from aborted flush must be reclaimed.
    let reachable = disk.reachable_pages();
    assert_eq!(reachable.len(), mdb.committed_page_count());

    let mut reopened = disk.recover(64).unwrap();
    assert_eq!(fetch_get(&mut reopened, &disk, b"k1"), Some(b"v2".to_vec()));
    assert_eq!(
        fetch_get(&mut reopened, &disk, b"k2"),
        Some(b"v2-extra".to_vec())
    );
}

#[test]
fn p0_07_post_prepare_mutations_remain_dirty_after_complete() {
    let mut disk = MemDisk::new(256 * 1024, 32 * 1024);
    let mut mdb = Mdb::new(disk.layout, 64);

    // Commit gen 1.
    mdb.put(b"a", b"v0").unwrap();
    disk.apply_cow_flush(&mut mdb);

    // Prepare gen 2 with a=v1.
    mdb.put(b"a", b"v1").unwrap();
    let cf2 = mdb.prepare_cow_flush().unwrap().unwrap();

    // Mutate after prepare, before complete.
    mdb.put(b"a", b"v2").unwrap();
    mdb.put(b"b", b"vb").unwrap();

    // Finish gen 2 (which contains a=v1, NOT a=v2 or b=vb).
    for (off, data) in &cf2.page_writes {
        disk.write_at(*off, data);
    }
    disk.write_at(cf2.manifest_write.0, &cf2.manifest_write.1);
    mdb.complete_cow_flush(cf2.new_checkpoint_seq);

    // Recovering from disk right now sees gen 2 snapshot (a=v1).
    let mut at_gen2 = disk.recover(64).unwrap();
    assert_eq!(fetch_get(&mut at_gen2, &disk, b"a"), Some(b"v1".to_vec()));
    assert_eq!(fetch_get(&mut at_gen2, &disk, b"b"), None);

    // The in-memory engine MUST still consider post-prepare mutations dirty!
    let cf3 = mdb
        .prepare_cow_flush()
        .unwrap()
        .expect("post-prepare mutation must stay dirty for next CoW flush");
    for (off, data) in &cf3.page_writes {
        disk.write_at(*off, data);
    }
    disk.write_at(cf3.manifest_write.0, &cf3.manifest_write.1);
    mdb.complete_cow_flush(cf3.new_checkpoint_seq);

    let mut at_gen3 = disk.recover(64).unwrap();
    assert_eq!(fetch_get(&mut at_gen3, &disk, b"a"), Some(b"v2".to_vec()));
    assert_eq!(fetch_get(&mut at_gen3, &disk, b"b"), Some(b"vb".to_vec()));
}

#[test]
fn p0_08_prepare_wal_flush_rejects_oversized_and_uncheckpointed_overlap() {
    // Region with 3-page (12 KiB) WAL ring.
    let mut disk = MemDisk::new(256 * 1024, (3 * PAGE_SIZE) as u64);
    let mut mdb = Mdb::new(disk.layout, 64);

    // (a) Oversized batch (> 12 KiB WAL) must be rejected without losing pending ops.
    for i in 0..10u32 {
        let k = format!("big-{i:02}").into_bytes();
        let v = vec![0xABu8; 1500];
        mdb.put(&k, &v).unwrap();
    }
    assert!(
        mdb.prepare_wal_flush().is_none(),
        "frame_len > wal_len must be refused"
    );
    // Ops must still be absorbed cleanly by CoW checkpoint.
    disk.apply_cow_flush(&mut mdb);
    let mut reopened = disk.recover(64).unwrap();
    for i in 0..10u32 {
        let k = format!("big-{i:02}").into_bytes();
        assert_eq!(fetch_get(&mut reopened, &disk, &k), Some(vec![0xABu8; 1500]));
    }

    // (b) Fill WAL ring completely with 3 un-checkpointed 4 KiB frames.
    let mut mdb = Mdb::new(MemDisk::new(256 * 1024, (3 * PAGE_SIZE) as u64).layout, 64);
    let mut disk = MemDisk::new(256 * 1024, (3 * PAGE_SIZE) as u64);

    // Checkpoint frame 1 so wal_checkpoint_off advances to 4 KiB (non-zero).
    mdb.put(b"c1", b"1").unwrap();
    let wf1 = mdb.prepare_wal_flush().unwrap();
    assert_eq!(wf1.dev_off, disk.layout.wal_offset);
    disk.write_at(wf1.dev_off, &wf1.data);
    mdb.commit_wal_flush(wf1.seq);
    disk.apply_cow_flush(&mut mdb);

    // Flush frames 2 (at 4 KiB), 3 (at 8 KiB), 4 (wraps to 0).
    for (k, v, exp_off) in [
        (b"w2", b"2", PAGE_SIZE as u64),
        (b"w3", b"3", (2 * PAGE_SIZE) as u64),
        (b"w4", b"4", 0u64),
    ] {
        mdb.put(k, v).unwrap();
        let wf = mdb.prepare_wal_flush().expect("ring should have room");
        assert_eq!(wf.dev_off, disk.layout.wal_offset + exp_off);
        disk.write_at(wf.dev_off, &wf.data);
        mdb.commit_wal_flush(wf.seq);
    }

    // Frame 5 MUST be refused because ring is full of un-checkpointed frames.
    mdb.put(b"w5", b"5").unwrap();
    assert!(
        mdb.prepare_wal_flush().is_none(),
        "must refuse to overwrite un-checkpointed WAL frame"
    );

    // Recovering from disk sees c1 + w2 + w3 + w4 intact.
    let mut rec = disk.recover(64).unwrap();
    assert_eq!(fetch_get(&mut rec, &disk, b"c1"), Some(b"1".to_vec()));
    assert_eq!(fetch_get(&mut rec, &disk, b"w2"), Some(b"2".to_vec()));
    assert_eq!(fetch_get(&mut rec, &disk, b"w3"), Some(b"3".to_vec()));
    assert_eq!(fetch_get(&mut rec, &disk, b"w4"), Some(b"4".to_vec()));
    assert_eq!(fetch_get(&mut rec, &disk, b"w5"), None);

    // After checkpointing, ring space is reclaimed and w5 can be flushed.
    disk.apply_cow_flush(&mut mdb);
    mdb.put(b"w6", b"6").unwrap();
    let wf6 = mdb
        .prepare_wal_flush()
        .expect("checkpoint should free WAL ring space");
    disk.write_at(wf6.dev_off, &wf6.data);
    mdb.commit_wal_flush(wf6.seq);

    let mut rec2 = disk.recover(64).unwrap();
    assert_eq!(fetch_get(&mut rec2, &disk, b"w5"), Some(b"5".to_vec()));
    assert_eq!(fetch_get(&mut rec2, &disk, b"w6"), Some(b"6".to_vec()));
}

#[test]
fn p0_09_scan_wal_follows_wrap_over_stale_non_zero_tail() {
    let mut wal = vec![0u8; 3 * PAGE_SIZE];

    // Stale frame at tail offset 2 * PAGE_SIZE (seq=5 < expected 12).
    let stale = encode_batch(5, &[WalOp::Put(b"stale".to_vec(), b"old".to_vec())]);
    wal[2 * PAGE_SIZE..3 * PAGE_SIZE].copy_from_slice(&stale);

    // Valid frame seq=11 at start_off=PAGE_SIZE.
    let f11 = encode_batch(11, &[WalOp::Put(b"k11".to_vec(), b"v11".to_vec())]);
    wal[PAGE_SIZE..2 * PAGE_SIZE].copy_from_slice(&f11);

    // Writer wrapped to offset 0 for seq=12 because tail had stale bytes (not zeroed).
    let f12 = encode_batch(12, &[WalOp::Put(b"k12".to_vec(), b"v12".to_vec())]);
    wal[0..PAGE_SIZE].copy_from_slice(&f12);

    let (frames, last_seq, tail_off) = scan_wal(&wal, PAGE_SIZE, 10);
    assert_eq!(last_seq, 12);
    assert_eq!(tail_off, PAGE_SIZE as u32);
    assert_eq!(frames.len(), 2);
    assert_eq!(frames[0].0, 11);
    assert_eq!(frames[1].0, 12);
}

#[test]
fn p0_10_scan_wal_rejects_non_contiguous_sequence_numbers() {
    let mut wal = vec![0u8; 3 * PAGE_SIZE];

    let f1 = encode_batch(1, &[WalOp::Put(b"a".to_vec(), b"1".to_vec())]);
    let f3 = encode_batch(3, &[WalOp::Put(b"c".to_vec(), b"3".to_vec())]); // gap: missing seq 2
    let f4 = encode_batch(4, &[WalOp::Put(b"d".to_vec(), b"4".to_vec())]);

    wal[0..PAGE_SIZE].copy_from_slice(&f1);
    wal[PAGE_SIZE..2 * PAGE_SIZE].copy_from_slice(&f3);
    wal[2 * PAGE_SIZE..3 * PAGE_SIZE].copy_from_slice(&f4);

    let (frames, last_seq, tail_off) = scan_wal(&wal, 0, 0);
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].0, 1);
    assert_eq!(last_seq, 1);
    assert_eq!(tail_off, PAGE_SIZE as u32);
}

#[test]
fn p0_11_prepare_cow_flush_is_atomic_on_storage_full() {
    // 2 manifests (8 KiB) + 1 WAL page (4 KiB) + 1 data page (4 KiB) = 16 KiB.
    let mut disk = MemDisk::new((4 * PAGE_SIZE) as u64, PAGE_SIZE as u64);
    let mut mdb = Mdb::new(disk.layout, 16);

    // Commit gen 1 using the sole data page (page 0).
    mdb.put(b"k1", b"v1").unwrap();
    disk.apply_cow_flush(&mut mdb);
    assert_eq!(mdb.committed_page_count(), 1);
    assert_eq!(mdb.free_page_count(), 0);

    // Mutate page 0 in memory; pending_wal_ops holds k1=v2.
    mdb.put(b"k1", b"v2").unwrap();

    // CoW flush needs a free page and MUST fail with StorageFull.
    let err = mdb.prepare_cow_flush().unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::StorageFull);

    // Engine must NOT have lost pending_wal_ops or entered inflight_cow.
    let wf = mdb
        .prepare_wal_flush()
        .expect("pending_wal_ops must remain intact after failed prepare_cow_flush");
    disk.write_at(wf.dev_off, &wf.data);
    mdb.commit_wal_flush(wf.seq);

    let mut recovered = disk.recover(16).unwrap();
    assert_eq!(fetch_get(&mut recovered, &disk, b"k1"), Some(b"v2".to_vec()));
}

#[test]
fn p1_11_internal_node_split_by_byte_size_handles_skewed_keys() {
    let mut disk = MemDisk::new(4 * 1024 * 1024, 256 * 1024);
    let mut mdb = Mdb::new(disk.layout, 256);

    let mut expected = Vec::new();

    // Many tiny separator keys on the left side of the tree.
    for i in 0..80u32 {
        let k = format!("a{i:02}").into_bytes();
        let v = vec![b'x'; 1800];
        mdb.put(&k, &v).unwrap();
        expected.push((k, v));
    }

    // Skewed large (MAX_KEY_LEN) separator keys on the right side of the tree.
    for i in 0..40u32 {
        let mut k = vec![b'z'; MAX_KEY_LEN];
        let tag = format!("{i:04}");
        k[MAX_KEY_LEN - 4..].copy_from_slice(tag.as_bytes());
        let v = vec![b'y'; 1400];
        mdb.put(&k, &v).unwrap();
        expected.push((k, v));
    }

    // Must encode and commit without internal page overflow!
    disk.apply_cow_flush(&mut mdb);
    assert_eq!(disk.reachable_pages().len(), mdb.committed_page_count());

    let mut reopened = disk.recover(128).unwrap();
    for (k, v) in &expected {
        assert_eq!(fetch_get(&mut reopened, &disk, k), Some(v.clone()));
    }
}

#[test]
fn p1_16_cow_alloc_skips_pages_present_in_cache() {
    let mut disk = MemDisk::new((8 * PAGE_SIZE) as u64, PAGE_SIZE as u64);
    let mut mdb = Mdb::new(disk.layout, 16);

    // Commit gen 1 (uses page 0).
    mdb.put(b"a", b"1").unwrap();
    disk.apply_cow_flush(&mut mdb);

    // Pre-populate page 1 in cache as a clean page (even though uncommitted/free).
    let dummy_page = Page {
        page_id: 1,
        page_gen: 99,
        kind: NodeKind::Leaf {
            entries: vec![(b"cached".to_vec(), b"keep".to_vec())],
        },
    };
    let dummy_bytes = dummy_page.encode().unwrap();
    mdb.on_page_loaded(1, &dummy_bytes).unwrap();

    // Mutate and run CoW flush; it must skip cached page 1 and pick another page.
    mdb.put(b"a", b"2").unwrap();
    let cf = mdb.prepare_cow_flush().unwrap().unwrap();
    for (off, _) in &cf.page_writes {
        assert_ne!(
            *off,
            disk.layout.page_dev_off(1),
            "CoW flush must not allocate a page ID still present in cache"
        );
    }
}

#[test]
fn p1_01_aborted_wal_flush_retries_without_sequence_gap() {
    let mut disk = MemDisk::new(256 * 1024, (8 * PAGE_SIZE) as u64);
    let mut mdb = Mdb::new(disk.layout, 64);

    // Apply op 1 and commit it durably so we have seq=1 on disk.
    mdb.put(b"k1", b"v1").unwrap();
    let wf1 = mdb.prepare_wal_flush().unwrap();
    assert_eq!(wf1.seq, 1);
    disk.write_at(wf1.dev_off, &wf1.data);
    mdb.commit_wal_flush(wf1.seq);

    // Apply op 2, prepare WAL flush (seq=2), then simulate a write failure.
    mdb.put(b"k2", b"v2").unwrap();
    let wf2_fail = mdb.prepare_wal_flush().unwrap();
    assert_eq!(wf2_fail.seq, 2);
    // While in flight, a second prepare_wal_flush must return None.
    mdb.put(b"k3", b"v3").unwrap();
    assert!(mdb.prepare_wal_flush().is_none());

    // Abort wf2_fail; seq=2 ops (k2=v2) must be restored ahead of k3=v3.
    mdb.abort_wal_flush(wf2_fail.seq);

    // Apply another op (k4=v4), then prepare, write, and commit.
    mdb.put(b"k4", b"v4").unwrap();
    let wf2_retry = mdb.prepare_wal_flush().unwrap();
    assert_eq!(
        wf2_retry.seq, 2,
        "aborted WAL flush must retry with the exact same seq (no gap)"
    );
    assert_eq!(wf2_retry.dev_off, wf2_fail.dev_off);
    disk.write_at(wf2_retry.dev_off, &wf2_retry.data);
    mdb.commit_wal_flush(wf2_retry.seq);

    // Next flush must use seq=3.
    mdb.put(b"k5", b"v5").unwrap();
    let wf3 = mdb.prepare_wal_flush().unwrap();
    assert_eq!(wf3.seq, 3);
    disk.write_at(wf3.dev_off, &wf3.data);
    mdb.commit_wal_flush(wf3.seq);

    // Recover and verify ALL ops survive without truncation.
    let mut recovered = disk.recover(64).unwrap();
    assert_eq!(fetch_get(&mut recovered, &disk, b"k1"), Some(b"v1".to_vec()));
    assert_eq!(fetch_get(&mut recovered, &disk, b"k2"), Some(b"v2".to_vec()));
    assert_eq!(fetch_get(&mut recovered, &disk, b"k3"), Some(b"v3".to_vec()));
    assert_eq!(fetch_get(&mut recovered, &disk, b"k4"), Some(b"v4".to_vec()));
    assert_eq!(fetch_get(&mut recovered, &disk, b"k5"), Some(b"v5".to_vec()));
}

#[test]
fn w1_1_cow_flush_guards_inflight_wal_and_restores_wal_state_on_abort() {
    let mut disk = MemDisk::new(256 * 1024, (8 * PAGE_SIZE) as u64);
    let mut mdb = Mdb::new(disk.layout, 64);

    // Commit seq=1 via WAL.
    mdb.put(b"k1", b"v1").unwrap();
    let wf1 = mdb.prepare_wal_flush().unwrap();
    assert_eq!(wf1.seq, 1);

    // prepare_cow_flush must refuse while a WAL flush is in flight.
    let err = mdb.prepare_cow_flush().unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::WouldBlock);

    disk.write_at(wf1.dev_off, &wf1.data);
    mdb.commit_wal_flush(wf1.seq);

    // Apply k2=v2, prepare CoW flush (captures pending WAL ops with candidate seq=2).
    mdb.put(b"k2", b"v2").unwrap();
    let cf = mdb.prepare_cow_flush().unwrap().unwrap();
    assert_eq!(cf.new_checkpoint_seq, 2);

    // While CoW with captured pending WAL ops is in flight, a post-prepare op must
    // not race on seq=2 via prepare_wal_flush.
    mdb.put(b"k3", b"v3").unwrap();
    assert!(mdb.prepare_wal_flush().is_none());

    // Abort the CoW flush: k2=v2 and seq=2 must be restored ahead of k3=v3.
    mdb.abort_cow_flush();
    let wf2 = mdb.prepare_wal_flush().unwrap();
    assert_eq!(wf2.seq, 2);
    disk.write_at(wf2.dev_off, &wf2.data);
    mdb.commit_wal_flush(wf2.seq);

    let mut recovered = disk.recover(64).unwrap();
    assert_eq!(fetch_get(&mut recovered, &disk, b"k1"), Some(b"v1".to_vec()));
    assert_eq!(fetch_get(&mut recovered, &disk, b"k2"), Some(b"v2".to_vec()));
    assert_eq!(fetch_get(&mut recovered, &disk, b"k3"), Some(b"v3".to_vec()));
}

#[test]
fn n1_scan_wal_skips_leading_checkpoint_seq_frame() {
    let mut wal = vec![0u8; 3 * PAGE_SIZE];

    // Poisoned image: start_off=0 still points at frame seq == checkpoint_seq (10),
    // followed by seq=11 and seq=12.
    let f10 = encode_batch(10, &[WalOp::Put(b"ckpt".to_vec(), b"old".to_vec())]);
    let f11 = encode_batch(11, &[WalOp::Put(b"k11".to_vec(), b"v11".to_vec())]);
    let f12 = encode_batch(12, &[WalOp::Put(b"k12".to_vec(), b"v12".to_vec())]);

    wal[0..PAGE_SIZE].copy_from_slice(&f10);
    wal[PAGE_SIZE..2 * PAGE_SIZE].copy_from_slice(&f11);
    wal[2 * PAGE_SIZE..3 * PAGE_SIZE].copy_from_slice(&f12);

    let (frames, last_seq, tail_off) = scan_wal(&wal, 0, 10);
    assert_eq!(last_seq, 12);
    assert_eq!(tail_off, 0);
    assert_eq!(frames.len(), 2);
    assert_eq!(frames[0].0, 11);
    assert_eq!(frames[1].0, 12);
}

#[test]
fn empty_leaf_reclamation_and_root_collapse_on_cow_cycles() {
    let mut disk = MemDisk::new(512 * 1024, 32 * 1024);
    let mut mdb = Mdb::new(disk.layout, 128);

    // Repeated insert + delete + CoW checkpoint cycles must reclaim empty leaves
    // and collapse root internal nodes without unbounded page growth.
    let val = vec![0x55u8; 1500];
    for cycle in 0..8u32 {
        let mut keys = Vec::new();
        for i in 0..16u32 {
            let k = format!("c{cycle:02}-k{i:03}").into_bytes();
            mdb.put(&k, &val).unwrap();
            keys.push(k);
        }
        disk.apply_cow_flush(&mut mdb);
        assert!(mdb.committed_page_count() > 1, "expected multi-page tree");
        assert_eq!(disk.reachable_pages().len(), mdb.committed_page_count());

        for k in &keys {
            assert!(mdb.delete(k).unwrap());
        }
        disk.apply_cow_flush(&mut mdb);
        assert_eq!(
            mdb.committed_page_count(),
            0,
            "cycle {cycle}: empty tree must reclaim all committed pages"
        );
        assert_eq!(mdb.root_page(), EMPTY_PAGE);
        assert!(disk.reachable_pages().is_empty());

        let reopened = disk.recover(64).unwrap();
        assert_eq!(reopened.root_page(), EMPTY_PAGE);
        assert_eq!(reopened.committed_page_count(), 0);
    }

    // Also test partial deletion that collapses an internal root down to its sole leaf.
    // With 1500 B values, split_off(mid=1) puts [k0] in the left leaf and [k1, k2] in the right.
    let k0 = b"left-00".to_vec();
    let k1 = b"left-01".to_vec();
    let k2 = b"right-0".to_vec();
    mdb.put(&k0, &val).unwrap();
    mdb.put(&k1, &val).unwrap();
    mdb.put(&k2, &val).unwrap();
    disk.apply_cow_flush(&mut mdb);
    assert!(mdb.committed_page_count() >= 3);

    assert!(mdb.delete(&k0).unwrap());
    disk.apply_cow_flush(&mut mdb);
    assert_eq!(mdb.committed_page_count(), 1);
    assert_eq!(disk.reachable_pages().len(), 1);

    let mut reopened = disk.recover(64).unwrap();
    assert_eq!(fetch_get(&mut reopened, &disk, &k0), None);
    assert_eq!(fetch_get(&mut reopened, &disk, &k1), Some(val.clone()));
    assert_eq!(fetch_get(&mut reopened, &disk, &k2), Some(val));
}

#[test]
fn bounded_page_cache_evicts_clean_pages_pins_root_and_faults_back() {
    use std::collections::BTreeMap;

    let mut disk = MemDisk::new(4 * 1024 * 1024, 64 * 1024);
    let mut mdb = Mdb::new(disk.layout, 16);
    assert_eq!(mdb.max_cached_pages(), 16);

    let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let total_keys = 1500u32;

    // Helper to fault in a key path when `put` or `delete` returns WouldBlock.
    let fault_in = |mdb: &mut Mdb, disk: &MemDisk, key: &[u8]| {
        let mut hops = 0usize;
        loop {
            match mdb.get(key) {
                GetResult::Hit(_) => return,
                GetResult::NeedPage { page_id, .. } => {
                    let raw = disk.read_page(page_id).unwrap();
                    mdb.on_page_loaded(page_id, &raw).unwrap();
                    hops += 1;
                    assert!(hops < 64);
                }
            }
        }
    };

    for i in 0..total_keys {
        let key = format!("k-{i:06}").into_bytes();
        let val = vec![(i % 251) as u8; 120];
        if let Err(e) = mdb.put(&key, &val) {
            assert_eq!(e.kind(), io::ErrorKind::WouldBlock);
            fault_in(&mut mdb, &disk, &key);
            mdb.put(&key, &val).unwrap();
        }
        model.insert(key, val);
        if i % 100 == 99 {
            disk.apply_cow_flush(&mut mdb);
            assert!(
                mdb.cached_pages() <= 16,
                "after CoW checkpoint, cached_pages {} exceeded cap 16",
                mdb.cached_pages()
            );
        }
    }
    disk.apply_cow_flush(&mut mdb);

    // Ensure the committed tree has many more pages than the cache cap.
    assert!(
        mdb.committed_page_count() > 48,
        "expected multi-level tree > 48 pages, got {}",
        mdb.committed_page_count()
    );
    assert!(mdb.cached_pages() <= 16);

    // Verify lowering max_cached_pages dynamically evicts immediately while keeping root.
    mdb.set_max_cached_pages(8);
    assert_eq!(mdb.max_cached_pages(), 8);
    assert!(mdb.cached_pages() <= 8);

    // Reopen with a tiny cap of 12 pages and verify every key via NeedPage faulting.
    let mut reopened = disk.recover(12).unwrap();
    assert!(reopened.cached_pages() <= 12);
    for (k, expected) in &model {
        assert_eq!(fetch_get(&mut reopened, &disk, k).as_ref(), Some(expected));
        assert!(reopened.cached_pages() <= 12);
    }

    // Delete every third key under the tiny cache cap and checkpoint.
    let mut to_delete = Vec::new();
    for (idx, k) in model.keys().enumerate() {
        if idx % 3 == 0 {
            to_delete.push(k.clone());
        }
    }
    for (n, k) in to_delete.iter().enumerate() {
        let deleted = match reopened.delete(k) {
            Ok(d) => d,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                fault_in(&mut reopened, &disk, k);
                reopened.delete(k).unwrap()
            }
            Err(e) => panic!("unexpected delete error: {e}"),
        };
        assert!(deleted);
        if n % 64 == 63 {
            disk.apply_cow_flush(&mut reopened);
            assert!(reopened.cached_pages() <= 12);
        }
    }
    for k in &to_delete {
        model.remove(k);
    }
    disk.apply_cow_flush(&mut reopened);
    assert!(reopened.cached_pages() <= 12);

    // Final reopen check with cap 8.
    let mut final_mdb = disk.recover(8).unwrap();
    assert!(final_mdb.cached_pages() <= 8);
    for (k, expected) in &model {
        assert_eq!(fetch_get(&mut final_mdb, &disk, k).as_ref(), Some(expected));
    }
    for k in &to_delete {
        assert_eq!(fetch_get(&mut final_mdb, &disk, k), None);
    }
}

#[test]
fn s3fifo_page_cache_is_scan_resistant_and_uses_ghost_readmission() {
    use morze_mdb::cache::PageCache;

    let dummy = |page_id: u32| Page {
        page_id,
        page_gen: 1,
        kind: NodeKind::Leaf {
            entries: Vec::new(),
        },
    };

    let cap = 32usize;
    let mut cache = PageCache::new(cap);

    // Hot pages get accessed once (freq >= 1) and must survive a 10x cold scan.
    for id in 0..4u32 {
        cache.insert_clean(dummy(id));
        assert!(cache.get(id).is_some());
    }
    for id in 100..(100 + (10 * cap) as u32) {
        cache.insert_clean(dummy(id));
    }
    assert!(cache.len() <= cap);
    for id in 0..4u32 {
        assert!(
            cache.contains(id),
            "hot page {id} must survive 10x sequential cold scan"
        );
    }

    // Ghost re-admission: an evicted unhit page re-enters directly into main.
    let mut ghost_cache = PageCache::new(20);
    ghost_cache.insert_clean(dummy(42));
    for id in 100..122u32 {
        ghost_cache.insert_clean(dummy(id));
    }
    assert!(!ghost_cache.contains(42));
    ghost_cache.insert_clean(dummy(42));
    assert!(ghost_cache.contains(42));
    for id in 1000..(1000 + 10 * 20u32) {
        ghost_cache.insert_clean(dummy(id));
    }
    assert!(
        ghost_cache.contains(42),
        "ghost-readmitted page 42 must survive 10x sequential cold scan"
    );
}

#[test]
fn abort_cow_flush_after_concurrent_wal_writes_preserves_seq_and_offset() {
    let mut disk = MemDisk::new(256 * 1024, (8 * PAGE_SIZE) as u64);
    let mut mdb = Mdb::new(disk.layout, 64);

    // Commit seq=1 at offset 0 and checkpoint it.
    mdb.put(b"k1", b"v1").unwrap();
    let wf1 = mdb.prepare_wal_flush().unwrap();
    assert_eq!(wf1.seq, 1);
    assert_eq!(wf1.dev_off, disk.layout.wal_offset);
    disk.write_at(wf1.dev_off, &wf1.data);
    mdb.commit_wal_flush(wf1.seq);
    disk.apply_cow_flush(&mut mdb);

    // Mutate k2=v2 and start a CoW flush (captures pending WAL ops with seq=2).
    mdb.put(b"k2", b"v2").unwrap();
    let cf = mdb.prepare_cow_flush().unwrap().unwrap();
    assert_eq!(cf.new_checkpoint_seq, 2);

    // Concurrent writes while CoW flush is in flight.
    mdb.put(b"k3", b"v3").unwrap();
    mdb.put(b"k4", b"v4").unwrap();
    assert!(mdb.prepare_wal_flush().is_none());

    // Abort the CoW flush; WAL sequence and offset must be preserved.
    mdb.abort_cow_flush();
    let wf2 = mdb.prepare_wal_flush().unwrap();
    assert_eq!(wf2.seq, 2);
    assert_eq!(wf2.dev_off, disk.layout.wal_offset + PAGE_SIZE as u64);
    disk.write_at(wf2.dev_off, &wf2.data);
    mdb.commit_wal_flush(wf2.seq);

    // Next WAL flush advances cleanly to seq=3.
    mdb.put(b"k5", b"v5").unwrap();
    let wf3 = mdb.prepare_wal_flush().unwrap();
    assert_eq!(wf3.seq, 3);
    assert_eq!(wf3.dev_off, disk.layout.wal_offset + (2 * PAGE_SIZE) as u64);
    disk.write_at(wf3.dev_off, &wf3.data);
    mdb.commit_wal_flush(wf3.seq);

    let mut reopened = disk.recover(64).unwrap();
    for (k, v) in [
        (b"k1".as_slice(), b"v1".as_slice()),
        (b"k2", b"v2"),
        (b"k3", b"v3"),
        (b"k4", b"v4"),
        (b"k5", b"v5"),
    ] {
        assert_eq!(fetch_get(&mut reopened, &disk, k), Some(v.to_vec()));
    }
}

#[test]
fn enospc_mid_split_leaves_tree_intact_no_lost_keys() {
    // 2 manifests (8 KiB) + 2 WAL pages (8 KiB) + 2 data pages (8 KiB) = 24 KiB.
    let mut disk = MemDisk::new((6 * PAGE_SIZE) as u64, (2 * PAGE_SIZE) as u64);
    let mut mdb = Mdb::new(disk.layout, 16);

    let val_a = vec![b'a'; 1500];
    let val_b = vec![b'b'; 1500];
    let val_c = vec![b'c'; 1500];

    mdb.put(b"k1", &val_a).unwrap();
    disk.apply_cow_flush(&mut mdb);
    assert_eq!(mdb.committed_page_count(), 1);
    assert_eq!(mdb.free_page_count(), 1);

    // Force a leaf split: 3 * 1500 B > PAGE_BODY_CAPACITY while only 1 free page exists.
    mdb.put(b"k2", &val_b).unwrap();
    let err = mdb.put(b"k3", &val_c).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::StorageFull);

    // In-memory tree must remain intact with k1 and k2 (k3 rejected cleanly).
    assert_eq!(fetch_get(&mut mdb, &disk, b"k1"), Some(val_a.clone()));
    assert_eq!(fetch_get(&mut mdb, &disk, b"k2"), Some(val_b.clone()));
    assert_eq!(fetch_get(&mut mdb, &disk, b"k3"), None);

    // Pending WAL ops must also survive so reopening after WAL flush loses nothing.
    let wf = mdb
        .prepare_wal_flush()
        .expect("WAL flush must still be possible after StorageFull on split");
    disk.write_at(wf.dev_off, &wf.data);
    mdb.commit_wal_flush(wf.seq);

    let mut reopened = disk.recover(16).unwrap();
    assert_eq!(fetch_get(&mut reopened, &disk, b"k1"), Some(val_a));
    assert_eq!(fetch_get(&mut reopened, &disk, b"k2"), Some(val_b));
    assert_eq!(fetch_get(&mut reopened, &disk, b"k3"), None);
}

#[test]
fn asymmetric_large_values_split_within_page_body_capacity() {
    use morze_mdb::page::{MAX_LEAF_ENTRY_BYTES, PAGE_BODY_CAPACITY};

    let mut disk = MemDisk::new(512 * 1024, 64 * 1024);
    let mut mdb = Mdb::new(disk.layout, 64);

    let mut expected = Vec::new();
    // Many tiny entries on the left side.
    for i in 0..20u32 {
        let k = format!("a-{i:02}").into_bytes();
        let v = vec![b's'; 4];
        mdb.put(&k, &v).unwrap();
        expected.push((k, v));
    }
    // Two asymmetric large values near MAX_LEAF_ENTRY_BYTES on the right side.
    for i in 0..3u32 {
        let k = format!("z-{i:02}").into_bytes();
        let v = vec![b'L'; MAX_LEAF_ENTRY_BYTES - k.len() - 16];
        mdb.put(&k, &v).unwrap();
        expected.push((k, v));
    }

    disk.apply_cow_flush(&mut mdb);
    for pid in disk.reachable_pages() {
        let raw = disk.read_page(pid).unwrap();
        let page = Page::decode(pid, &raw).unwrap();
        match &page.kind {
            NodeKind::Leaf { entries } => {
                assert!(
                    Page::leaf_body_bytes(entries) <= PAGE_BODY_CAPACITY,
                    "leaf page {pid} exceeded PAGE_BODY_CAPACITY"
                );
            }
            NodeKind::Internal { keys, .. } => {
                assert!(
                    Page::internal_body_bytes(keys) <= PAGE_BODY_CAPACITY,
                    "internal page {pid} exceeded PAGE_BODY_CAPACITY"
                );
            }
        }
    }

    let mut reopened = disk.recover(64).unwrap();
    for (k, v) in &expected {
        assert_eq!(fetch_get(&mut reopened, &disk, k), Some(v.clone()));
    }
}

#[test]
fn deterministic_seeded_fuzz_mdb_oracle() {
    use std::collections::BTreeMap;

    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            self.0 = x;
            x
        }
    }

    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    let mut disk = MemDisk::new(4 * 1024 * 1024, 256 * 1024);
    let mut mdb = Mdb::new(disk.layout, 32);
    let mut oracle: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();

    let fault_in = |mdb: &mut Mdb, disk: &MemDisk, key: &[u8]| {
        let mut hops = 0usize;
        loop {
            match mdb.get(key) {
                GetResult::Hit(_) => return,
                GetResult::NeedPage { page_id, .. } => {
                    let raw = disk.read_page(page_id).unwrap();
                    mdb.on_page_loaded(page_id, &raw).unwrap();
                    hops += 1;
                    assert!(hops < 64);
                }
            }
        }
    };

    for step in 0..600u32 {
        let op = rng.next() % 100;
        if op < 55 {
            let key_id = rng.next() % 120;
            let key = format!("k-{key_id:04}").into_bytes();
            let vlen = (rng.next() % 200) as usize;
            let fill = (rng.next() & 0xFF) as u8;
            let val = vec![fill; vlen];
            if let Err(e) = mdb.put(&key, &val) {
                assert_eq!(e.kind(), io::ErrorKind::WouldBlock);
                fault_in(&mut mdb, &disk, &key);
                mdb.put(&key, &val).unwrap();
            }
            oracle.insert(key, val);
        } else if op < 75 {
            let key_id = rng.next() % 120;
            let key = format!("k-{key_id:04}").into_bytes();
            let existed = match mdb.delete(&key) {
                Ok(b) => b,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    fault_in(&mut mdb, &disk, &key);
                    mdb.delete(&key).unwrap()
                }
                Err(e) => panic!("step {step}: unexpected delete error: {e}"),
            };
            assert_eq!(existed, oracle.remove(&key).is_some());
        } else if op < 85 {
            if let Some(cf) = mdb.prepare_cow_flush().unwrap() {
                if rng.next() % 3 == 0 {
                    mdb.abort_cow_flush();
                } else {
                    for (off, data) in &cf.page_writes {
                        disk.write_at(*off, data);
                    }
                    disk.write_at(cf.manifest_write.0, &cf.manifest_write.1);
                    mdb.complete_cow_flush(cf.new_checkpoint_seq);
                }
            }
        } else if op < 95 {
            if let Some(wf) = mdb.prepare_wal_flush() {
                if rng.next() % 3 == 0 {
                    mdb.abort_wal_flush(wf.seq);
                } else {
                    disk.write_at(wf.dev_off, &wf.data);
                    mdb.commit_wal_flush(wf.seq);
                }
            }
        } else {
            // Flush current state and reopen.
            disk.apply_cow_flush(&mut mdb);
            mdb = disk.recover(32).unwrap();
            for key_id in (0..120u32).step_by(7) {
                let key = format!("k-{key_id:04}").into_bytes();
                assert_eq!(
                    fetch_get(&mut mdb, &disk, &key).as_ref(),
                    oracle.get(&key),
                    "step {step}: mismatch on reopened key {key_id}"
                );
            }
        }
    }

    disk.apply_cow_flush(&mut mdb);
    let mut final_mdb = disk.recover(32).unwrap();
    for key_id in 0..120u32 {
        let key = format!("k-{key_id:04}").into_bytes();
        assert_eq!(
            fetch_get(&mut final_mdb, &disk, &key).as_ref(),
            oracle.get(&key),
            "final mismatch on key {key_id}"
        );
    }
}

#[test]
fn leaf_split_boundary_4073_4074_bytes_prepares_cow_flush_cleanly() {
    // PAGE_BODY_CAPACITY is 4072. An insert that would bring leaf_body_bytes to
    // 4073 or 4074 must split (with the 6-byte klen+vlen header per entry) so
    // prepare_cow_flush never fails with "leaf page overflow".
    for target_total in [4073usize, 4074usize] {
        let layout = ShardLayout::from_region(128 * 4096, 64 * 4096).unwrap();
        let mut mdb = Mdb::new(layout, 32);

        // Entry 1: 6 + 1 + 2000 = 2007 bytes
        mdb.put(b"a", &vec![1u8; 2000]).unwrap();
        // Entry 2: 6 + 1 + 2000 = 2007 bytes -> total 4014 bytes
        mdb.put(b"b", &vec![2u8; 2000]).unwrap();
        // Entry 3: 6 + 1 + val_len = target_total - 4014
        let val_len = target_total - 4014 - 7;
        mdb.put(b"c", &vec![3u8; val_len]).unwrap();

        let cf = mdb
            .prepare_cow_flush()
            .unwrap_or_else(|e| panic!("target_total={target_total}: prepare_cow_flush failed: {e}"));
        assert!(cf.is_some(), "target_total={target_total}: expected dirty flush");
        let cf = cf.unwrap();
        mdb.complete_cow_flush(cf.new_checkpoint_seq);

        assert!(matches!(mdb.get(b"a"), GetResult::Hit(Some(v)) if v.len() == 2000));
        assert!(matches!(mdb.get(b"b"), GetResult::Hit(Some(v)) if v.len() == 2000));
        assert!(matches!(mdb.get(b"c"), GetResult::Hit(Some(v)) if v.len() == val_len));
    }
}

#[test]
fn internal_split_boundary_uses_6_byte_overhead_and_flushes_cleanly() {
    // Fill an internal root node just below PAGE_BODY_CAPACITY (4072) and force
    // another child split with a key whose +6 overhead crosses 4072 while +2 would not.
    let layout = ShardLayout::from_region(2 * 1024 * 1024, 128 * 1024).unwrap();
    let mut mdb = Mdb::new(layout, 256);

    // Insert enough distinct keys with large values to trigger many leaf splits
    // and push the internal root node across the +6 vs +2 boundary.
    let mut expected = Vec::new();
    for i in 0..180u32 {
        let mut k = format!("k{i:03}_").into_bytes();
        k.extend(std::iter::repeat_n(b'x', 200));
        let v = vec![(i & 0xff) as u8; 1800];
        mdb.put(&k, &v).unwrap();
        expected.push((k, v));
    }

    let cf = mdb
        .prepare_cow_flush()
        .expect("prepare_cow_flush must not overflow internal page");
    assert!(cf.is_some());
    let cf = cf.unwrap();
    mdb.complete_cow_flush(cf.new_checkpoint_seq);

    for (k, v) in &expected {
        assert_eq!(mdb.get(k), GetResult::Hit(Some(v.clone())));
    }
}

#[test]
fn split_storage_full_does_not_orphan_child_split() {
    // Build a 2-level tree in a tight region with limited pages. When a leaf split
    // triggers a parent/root split that hits StorageFull, uncommitted pages must be
    // rolled back cleanly with no orphaned child split.
    let page_count = 6u64;
    let region_len = (2 + 2 + page_count) * PAGE_SIZE as u64;
    let layout = ShardLayout::from_region(region_len, 2 * PAGE_SIZE as u64).unwrap();
    let mut mdb = Mdb::new(layout, 64);

    let mut inserted = Vec::new();
    let mut hit_full = false;
    let mut before_free = 0usize;
    for i in 0..40u32 {
        let k = format!("key_{i:03}").into_bytes();
        let v = vec![b'a' + (i % 26) as u8; 1800];
        let snap_free = mdb.free_page_count();
        match mdb.put(&k, &v) {
            Ok(()) => {
                inserted.push((k, v));
            }
            Err(e) if e.kind() == io::ErrorKind::StorageFull => {
                hit_full = true;
                before_free = snap_free;
                break;
            }
            Err(e) => panic!("unexpected error: {e}"),
        }
    }

    assert!(hit_full, "expected StorageFull in tight shard region");
    assert_eq!(
        mdb.free_page_count(),
        before_free,
        "StorageFull must not leak/orphan uncommitted split pages"
    );
    // Every previously inserted key must still be readable and consistent.
    for (k, v) in &inserted {
        assert_eq!(mdb.get(k), GetResult::Hit(Some(v.clone())));
    }
}
