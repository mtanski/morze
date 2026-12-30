//! WAL flush, CoW checkpoint flush/abort, and crash recovery for [`Mdb`].

use std::io;

use rustc_hash::{FxHashMap, FxHashSet};

use crate::layout::{
    BitSet, CowFlush, GetResult, InflightCow, InflightWal, ShardLayout, WalFlush, WalFlushPrep,
    EMPTY_PAGE, PAGE_SIZE,
};
use crate::manifest::Manifest;
use crate::page::{NodeKind, Page};
use crate::wal::{self, WalOp};
use crate::Mdb;

impl Mdb {
    /// Recovers an `Mdb` instance from dual Manifests, WAL ring bytes, and a
    /// synchronous page-loader callback.
    ///
    /// Picks the valid A/B Manifest with the highest `manifest_gen`, verifies
    /// all committed tree pages reachable from its root, and replays every
    /// contiguous valid WAL frame with `seq > wal_checkpoint_seq` until EOF
    /// or the first torn/corrupted tail frame.
    pub fn recover(
        layout: ShardLayout,
        max_cached_pages: usize,
        manifest_a: &[u8],
        manifest_b: &[u8],
        wal_bytes: &[u8],
        read_page: impl Fn(u32) -> io::Result<Vec<u8>>,
    ) -> io::Result<Self> {
        let mut mdb = Self::new(layout, max_cached_pages);

        if let Some((manifest, slot)) = Manifest::pick_latest(manifest_a, manifest_b) {
            mdb.active_slot = slot;
            mdb.manifest_gen = manifest.manifest_gen;
            mdb.committed_root_page = manifest.root_page;
            mdb.root_page = manifest.root_page;
            mdb.wal_checkpoint_seq = manifest.wal_checkpoint_seq;
            mdb.last_flushed_wal_seq = manifest.wal_checkpoint_seq;
            mdb.next_wal_seq = manifest.wal_checkpoint_seq.saturating_add(1);
            mdb.wal_write_off = if (manifest.wal_tail_off as u64) < layout.wal_len
                && manifest.wal_tail_off.is_multiple_of(PAGE_SIZE as u32)
            {
                manifest.wal_tail_off
            } else {
                0
            };
            mdb.wal_checkpoint_off = mdb.wal_write_off;

            // Verify the committed tree and mark every live page in `committed_pages`.
            if manifest.root_page != EMPTY_PAGE {
                let mut stack = vec![manifest.root_page];
                while let Some(pid) = stack.pop() {
                    if pid >= layout.page_count {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!("committed page {pid} out of bounds"),
                        ));
                    }
                    if mdb.committed_pages.contains(pid) {
                        continue;
                    }
                    let raw = read_page(pid)?;
                    let decoded = Page::decode(pid, &raw)?;
                    if let NodeKind::Internal { ref children, .. } = decoded.kind {
                        for &c in children {
                            stack.push(c);
                        }
                    }
                    mdb.committed_pages.insert(pid);
                    mdb.cache.insert_clean_except(decoded, mdb.root_page);
                }
            }
        }

        // Scan and replay WAL delta batches with `seq > wal_checkpoint_seq`.
        let wal_slice = if wal_bytes.len() as u64 > layout.wal_len {
            &wal_bytes[..layout.wal_len as usize]
        } else {
            wal_bytes
        };
        let (frames, last_seq, new_tail_off) =
            wal::scan_wal(wal_slice, mdb.wal_write_off as usize, mdb.wal_checkpoint_seq);

        for (_seq, ops) in frames {
            for op in ops {
                match op {
                    WalOp::Put(k, v) => {
                        mdb.ensure_path_loaded(&k, &read_page)?;
                        mdb.apply_put_internal(&k, &v)?;
                    }
                    WalOp::Delete(k) => {
                        mdb.ensure_path_loaded(&k, &read_page)?;
                        let _ = mdb.apply_delete_internal(&k)?;
                    }
                }
            }
        }

        if last_seq > mdb.last_flushed_wal_seq {
            mdb.last_flushed_wal_seq = last_seq;
            mdb.next_wal_seq = last_seq.saturating_add(1);
            mdb.wal_write_off = new_tail_off;
        }

        Ok(mdb)
    }

    fn ensure_path_loaded(
        &mut self,
        key: &[u8],
        read_page: &impl Fn(u32) -> io::Result<Vec<u8>>,
    ) -> io::Result<()> {
        loop {
            match self.get(key) {
                GetResult::Hit(_) => return Ok(()),
                GetResult::NeedPage { page_id, .. } => {
                    let raw = read_page(page_id)?;
                    self.on_page_loaded(page_id, &raw)?;
                }
            }
        }
    }

    /// Returns `true` if there are unflushed delta operations queued in memory.
    pub fn has_pending_wal(&self) -> bool {
        !self.pending_wal_ops.is_empty()
    }

    /// Drains pending delta operations into a 4 KiB-aligned `MDBW` WAL write descriptor.
    ///
    /// Returns `None` if a WAL flush is already in flight, if there are no
    /// pending ops, if the encoded frame exceeds `layout.wal_len`, or if
    /// writing the frame would overwrite un-checkpointed WAL frames. In the
    /// refusal cases `pending_wal_ops` and sequence state are left untouched.
    ///
    /// Two-phase: callers MUST follow up with either [`Self::commit_wal_flush`]
    /// once the frame is durable on disk, or [`Self::abort_wal_flush`] on
    /// write/sync failure.
    pub fn prepare_wal_flush(&mut self) -> Option<WalFlush> {
        match self.prepare_wal_flush_checked() {
            WalFlushPrep::Ready(wf) => Some(wf),
            WalFlushPrep::Empty | WalFlushPrep::Full => None,
        }
    }

    /// Like [`Self::prepare_wal_flush`], but distinguishes an empty/in-flight
    /// queue from a full WAL ring that requires a CoW checkpoint first.
    pub fn prepare_wal_flush_checked(&mut self) -> WalFlushPrep {
        if self.inflight_wal.is_some()
            || self.inflight_cow.as_ref().is_some_and(|c| c.has_pending_wal)
            || self.pending_wal_ops.is_empty()
        {
            return WalFlushPrep::Empty;
        }
        let seq = self.next_wal_seq;
        let data = wal::encode_batch(seq, &self.pending_wal_ops);
        let frame_len = data.len() as u64;
        let wal_len = self.layout.wal_len;

        if frame_len > wal_len {
            return WalFlushPrep::Full;
        }

        let write_off = self.wal_write_off as u64;
        let ckpt_off = self.wal_checkpoint_off as u64;
        let has_live = self.last_flushed_wal_seq > self.wal_checkpoint_seq;

        let target_off = if !has_live {
            if write_off + frame_len <= wal_len {
                write_off
            } else {
                0
            }
        } else if write_off > ckpt_off {
            if write_off + frame_len <= wal_len {
                write_off
            } else if frame_len <= ckpt_off {
                0
            } else {
                return WalFlushPrep::Full;
            }
        } else if write_off < ckpt_off {
            if write_off + frame_len <= ckpt_off {
                write_off
            } else {
                return WalFlushPrep::Full;
            }
        } else {
            // Ring is completely full of un-checkpointed frames.
            return WalFlushPrep::Full;
        };

        let new_write_off = ((target_off + frame_len) % wal_len) as u32;
        let ops = std::mem::take(&mut self.pending_wal_ops);
        self.inflight_wal = Some(InflightWal {
            seq,
            new_write_off,
            ops,
        });

        let dev_off = self.layout.wal_offset + target_off;
        WalFlushPrep::Ready(WalFlush { dev_off, data, seq })
    }

    /// Commits an in-flight WAL flush after its frame is durable on disk.
    pub fn commit_wal_flush(&mut self, seq: u64) {
        let Some(inflight) = self.inflight_wal.take() else {
            return;
        };
        if inflight.seq != seq {
            debug_assert_eq!(inflight.seq, seq);
            self.inflight_wal = Some(inflight);
            return;
        }
        self.next_wal_seq = seq.saturating_add(1);
        self.last_flushed_wal_seq = seq;
        self.wal_write_off = inflight.new_write_off;
    }

    /// Aborts an in-flight WAL flush on write/sync failure.
    /// Restores the in-flight ops ahead of any newly appended `pending_wal_ops`
    /// and leaves sequence/offset state unchanged so the next flush retries
    /// with the exact same `seq` (zero sequence gap).
    pub fn abort_wal_flush(&mut self, seq: u64) {
        let Some(mut inflight) = self.inflight_wal.take() else {
            return;
        };
        if inflight.seq != seq {
            debug_assert_eq!(inflight.seq, seq);
            self.inflight_wal = Some(inflight);
            return;
        }
        inflight.ops.append(&mut self.pending_wal_ops);
        self.pending_wal_ops = inflight.ops;
    }

    /// Prepares a CoW checkpoint flush.
    ///
    /// Copies all dirty leaves and ancestors to fresh free 4 KiB pages without
    /// mutating any committed page in place, and encodes the inactive A/B Manifest.
    /// Validates all allocations and encodes all pages before mutating `Mdb` state.
    pub fn prepare_cow_flush(&mut self) -> io::Result<Option<CowFlush>> {
        if self.inflight_cow.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "a CoW flush is already in flight",
            ));
        }
        if self.inflight_wal.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "a WAL flush is already in flight",
            ));
        }

        let dirty_ids = self.cache.dirty_page_ids();
        if dirty_ids.is_empty() && self.root_page == self.committed_root_page {
            return Ok(None);
        }

        let new_manifest_gen = self.manifest_gen.saturating_add(1);
        let new_slot = self.active_slot.other();
        let has_pending_wal = !self.pending_wal_ops.is_empty();

        // Compute candidate checkpoint seq without mutating engine state yet.
        let new_checkpoint_seq = if has_pending_wal {
            self.next_wal_seq
        } else {
            self.last_flushed_wal_seq
        };
        let new_checkpoint_wal_off = self.wal_write_off;

        // Collect reachable dirty pages in post-order (children before parents).
        let dirty_set: FxHashSet<u32> = dirty_ids.into_iter().collect();
        let mut order = Vec::with_capacity(dirty_set.len());
        if self.root_page != EMPTY_PAGE {
            self.collect_dirty_postorder(self.root_page, &dirty_set, &mut order);
        }

        // Phase 1 (fallible, read-only on `self`): allocate all CoW page IDs.
        let mut alloc_cursor_next = self.alloc_cursor;
        let mut remap: FxHashMap<u32, u32> =
            FxHashMap::with_capacity_and_hasher(order.len(), Default::default());
        let mut pending_pages = Vec::with_capacity(order.len());
        let mut pending_set = BitSet::new(self.layout.page_count as usize);
        let mut superseded_pages = Vec::new();

        for &old_id in &order {
            let new_id = if self.committed_pages.contains(old_id) {
                let fresh = self.find_free_cow_page(&mut alloc_cursor_next, &pending_set)?;
                superseded_pages.push(old_id);
                fresh
            } else {
                old_id
            };
            remap.insert(old_id, new_id);
            pending_pages.push(new_id);
            pending_set.insert(new_id);
        }

        // Phase 2 (fallible, read-only on `self`): encode every page from a snapshot.
        let mut page_writes = Vec::with_capacity(order.len());
        for &old_id in &order {
            let new_id = remap[&old_id];
            let mut tmp_page = self.cache.peek(old_id).unwrap().page.clone();
            tmp_page.page_id = new_id;
            tmp_page.page_gen = new_manifest_gen;
            if let NodeKind::Internal { children, .. } = &mut tmp_page.kind {
                for c in children.iter_mut() {
                    if let Some(&mapped) = remap.get(c) {
                        *c = mapped;
                    }
                }
            }
            let bytes = tmp_page.encode()?;
            page_writes.push((self.layout.page_dev_off(new_id), bytes));
        }

        let new_root_page = if self.root_page == EMPTY_PAGE {
            EMPTY_PAGE
        } else {
            *remap.get(&self.root_page).unwrap_or(&self.root_page)
        };

        let manifest = Manifest {
            manifest_gen: new_manifest_gen,
            root_page: new_root_page,
            wal_checkpoint_seq: new_checkpoint_seq,
            wal_tail_off: new_checkpoint_wal_off,
            free_list_head: self.committed_pages.first_unset(0).unwrap_or(EMPTY_PAGE),
        };
        let manifest_write = (new_slot.offset(), manifest.encode());

        // Phase 3 (infallible): commit state changes to `self`.
        let captured_wal_ops = if has_pending_wal {
            std::mem::take(&mut self.pending_wal_ops)
        } else {
            Vec::new()
        };
        self.alloc_cursor = alloc_cursor_next;

        let mut written_pages = Vec::with_capacity(order.len());
        for &old_id in &order {
            let new_id = remap[&old_id];
            if new_id == old_id {
                self.remove_uncommitted(old_id);
            } else {
                self.cache.rekey_page(old_id, new_id);
            }
            self.insert_pending(new_id);
            let mut_seq = self
                .cache
                .update_page_for_cow(new_id, |page| {
                    page.page_id = new_id;
                    page.page_gen = new_manifest_gen;
                    if let NodeKind::Internal { children, .. } = &mut page.kind {
                        for c in children.iter_mut() {
                            if let Some(&mapped) = remap.get(c) {
                                *c = mapped;
                            }
                        }
                    }
                })
                .unwrap();
            written_pages.push((new_id, mut_seq));
        }

        if !self.deferred_reclaim.is_empty() {
            superseded_pages.append(&mut self.deferred_reclaim);
        }
        self.root_page = new_root_page;

        self.inflight_cow = Some(InflightCow {
            new_manifest_gen,
            new_root_page,
            new_checkpoint_seq,
            new_checkpoint_wal_off,
            new_slot,
            has_pending_wal,
            captured_wal_ops,
            written_pages,
            pending_pages,
            superseded_pages,
        });

        Ok(Some(CowFlush {
            page_writes,
            manifest_write,
            new_checkpoint_seq,
        }))
    }

    fn collect_dirty_postorder(
        &self,
        page_id: u32,
        dirty_set: &FxHashSet<u32>,
        out: &mut Vec<u32>,
    ) {
        if !dirty_set.contains(&page_id) {
            return;
        }
        if let Some(entry) = self.cache.peek(page_id) {
            if let NodeKind::Internal { children, .. } = &entry.page.kind {
                for &c in children {
                    self.collect_dirty_postorder(c, dirty_set, out);
                }
            }
            out.push(page_id);
        }
    }

    /// Completes an in-flight CoW flush after both `page_writes` and `manifest_write`
    /// are durable on disk. Reclaims superseded pages and advances `wal_checkpoint_seq`.
    /// Pages mutated after `prepare_cow_flush()` remain dirty.
    pub fn complete_cow_flush(&mut self, new_checkpoint_seq: u64) {
        let Some(cow) = self.inflight_cow.take() else {
            return;
        };
        debug_assert_eq!(cow.new_checkpoint_seq, new_checkpoint_seq);

        for pid in cow.pending_pages {
            self.remove_pending(pid);
            self.committed_pages.insert(pid);
        }
        for pid in cow.superseded_pages {
            self.committed_pages.remove(pid);
            self.cache.remove(pid);
        }
        for (pid, snapshot_mut_seq) in cow.written_pages {
            self.cache
                .mark_clean_if_unmodified(pid, cow.new_manifest_gen, snapshot_mut_seq);
        }

        if cow.has_pending_wal {
            self.next_wal_seq = cow.new_checkpoint_seq.saturating_add(1);
            self.last_flushed_wal_seq = cow.new_checkpoint_seq;
        }
        self.active_slot = cow.new_slot;
        self.manifest_gen = cow.new_manifest_gen;
        self.committed_root_page = cow.new_root_page;
        self.wal_checkpoint_seq = cow.new_checkpoint_seq;
        self.wal_checkpoint_off = cow.new_checkpoint_wal_off;
        self.cache.evict_if_needed_except(self.root_page);
    }

    /// Aborts an in-flight CoW flush on I/O error before the manifest is committed.
    /// Restores non-inflight state while keeping all live in-memory pages dirty and
    /// deferring reclamation of committed pages still referenced by the on-disk manifest.
    pub fn abort_cow_flush(&mut self) {
        let Some(mut cow) = self.inflight_cow.take() else {
            return;
        };

        if !cow.captured_wal_ops.is_empty() {
            cow.captured_wal_ops.append(&mut self.pending_wal_ops);
            self.pending_wal_ops = cow.captured_wal_ops;
        }

        for pid in cow.pending_pages {
            self.remove_pending(pid);
            if self.cache.contains(pid) {
                self.insert_uncommitted(pid);
            }
        }
        self.deferred_reclaim.extend(cow.superseded_pages);
    }
}
