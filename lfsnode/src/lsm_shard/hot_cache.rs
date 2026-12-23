//! Bounded, lane-local CLOCK hot cache for a shard's inodes and directory entries.

use std::cell::Cell;
use std::collections::HashMap;
use std::sync::Arc;

use crate::model::{DirEntry, Inode};
use crate::shard_table::InodeId;

/// Default maximum number of cached inodes per shard hot cache.
pub const DEFAULT_HOT_CACHE_INODES: usize = 16_384;
/// Default maximum number of cached directory entries per shard hot cache.
pub const DEFAULT_HOT_CACHE_DIRENTS: usize = 32_768;

struct InodeCacheEntry {
    inode: Inode,
    slot: usize,
    freq: Cell<u8>,
}

struct DirentCacheEntry {
    entry: DirEntry,
    slot: usize,
    freq: Cell<u8>,
}

/// Bounded, lane-local hot cache using a 2-bit CLOCK slab for scan-resistant
/// eviction with zero locks, zero `unsafe`, and zero key cloning on cache hits.
pub struct HotCache {
    inode_cap: usize,
    dirent_cap: usize,
    inodes: HashMap<InodeId, InodeCacheEntry>,
    inode_slots: Vec<Option<InodeId>>,
    inode_free: Vec<usize>,
    inode_hand: usize,
    dirents: HashMap<InodeId, HashMap<Arc<str>, DirentCacheEntry>>,
    dirent_slots: Vec<Option<(InodeId, Arc<str>)>>,
    dirent_free: Vec<usize>,
    dirent_hand: usize,
    dirent_len: usize,
}

impl Default for HotCache {
    fn default() -> Self {
        Self::new(DEFAULT_HOT_CACHE_INODES, DEFAULT_HOT_CACHE_DIRENTS)
    }
}

impl HotCache {
    pub fn new(inode_cap: usize, dirent_cap: usize) -> Self {
        Self {
            inode_cap: inode_cap.max(1),
            dirent_cap: dirent_cap.max(1),
            inodes: HashMap::new(),
            inode_slots: Vec::new(),
            inode_free: Vec::new(),
            inode_hand: 0,
            dirents: HashMap::new(),
            dirent_slots: Vec::new(),
            dirent_free: Vec::new(),
            dirent_hand: 0,
            dirent_len: 0,
        }
    }

    #[inline]
    pub fn get_inode(&self, id: InodeId) -> Option<&Inode> {
        let entry = self.inodes.get(&id)?;
        let f = entry.freq.get();
        if f < 3 {
            entry.freq.set(f + 1);
        }
        Some(&entry.inode)
    }

    pub fn put_inode(&mut self, inode: Inode) {
        let id = inode.id;
        if let Some(existing) = self.inodes.get_mut(&id) {
            existing.inode = inode;
            let f = existing.freq.get();
            if f < 3 {
                existing.freq.set(f + 1);
            }
            return;
        }
        let slot = if let Some(idx) = self.inode_free.pop() {
            self.inode_slots[idx] = Some(id);
            if self.inode_hand == idx {
                self.inode_hand = if idx + 1 >= self.inode_slots.len() {
                    0
                } else {
                    idx + 1
                };
            }
            idx
        } else if self.inode_slots.len() < self.inode_cap {
            let idx = self.inode_slots.len();
            self.inode_slots.push(Some(id));
            idx
        } else {
            let cap = self.inode_slots.len();
            loop {
                let idx = self.inode_hand;
                self.inode_hand = if idx + 1 >= cap { 0 } else { idx + 1 };
                match self.inode_slots[idx] {
                    None => {
                        self.inode_slots[idx] = Some(id);
                        break idx;
                    }
                    Some(old_id) => {
                        if let Some(old) = self.inodes.get(&old_id) {
                            let f = old.freq.get();
                            if f > 0 {
                                old.freq.set(f - 1);
                                continue;
                            }
                        }
                        self.inodes.remove(&old_id);
                        self.inode_slots[idx] = Some(id);
                        break idx;
                    }
                }
            }
        };
        self.inodes.insert(
            id,
            InodeCacheEntry {
                inode,
                slot,
                freq: Cell::new(0),
            },
        );
    }

    pub fn remove_inode(&mut self, id: InodeId) {
        if let Some(removed) = self.inodes.remove(&id) {
            if let Some(slot) = self.inode_slots.get_mut(removed.slot) {
                *slot = None;
                self.inode_free.push(removed.slot);
            }
        }
    }

    #[inline]
    pub fn get_dirent(&self, parent: InodeId, name: &str) -> Option<&DirEntry> {
        let entry = self.dirents.get(&parent)?.get(name)?;
        let f = entry.freq.get();
        if f < 3 {
            entry.freq.set(f + 1);
        }
        Some(&entry.entry)
    }

    pub fn put_dirent(&mut self, parent: InodeId, name: String, entry: DirEntry) {
        if let Some(children) = self.dirents.get_mut(&parent) {
            if let Some(existing) = children.get_mut(name.as_str()) {
                existing.entry = entry;
                let f = existing.freq.get();
                if f < 3 {
                    existing.freq.set(f + 1);
                }
                return;
            }
        }
        let name_rc: Arc<str> = Arc::from(name);
        let slot = if let Some(idx) = self.dirent_free.pop() {
            self.dirent_slots[idx] = Some((parent, Arc::clone(&name_rc)));
            if self.dirent_hand == idx {
                self.dirent_hand = if idx + 1 >= self.dirent_slots.len() {
                    0
                } else {
                    idx + 1
                };
            }
            idx
        } else if self.dirent_slots.len() < self.dirent_cap {
            let idx = self.dirent_slots.len();
            self.dirent_slots.push(Some((parent, Arc::clone(&name_rc))));
            idx
        } else {
            let cap = self.dirent_slots.len();
            loop {
                let idx = self.dirent_hand;
                self.dirent_hand = if idx + 1 >= cap { 0 } else { idx + 1 };
                let Some((old_parent, old_name)) = self.dirent_slots[idx].clone() else {
                    self.dirent_slots[idx] = Some((parent, Arc::clone(&name_rc)));
                    break idx;
                };
                let mut skip = false;
                let mut remove_parent = false;
                if let Some(children) = self.dirents.get_mut(&old_parent) {
                    if let Some(old) = children.get(old_name.as_ref()) {
                        let f = old.freq.get();
                        if f > 0 {
                            old.freq.set(f - 1);
                            skip = true;
                        }
                    }
                    if !skip && children.remove(old_name.as_ref()).is_some() {
                        self.dirent_len -= 1;
                        remove_parent = children.is_empty();
                    }
                }
                if skip {
                    continue;
                }
                if remove_parent {
                    self.dirents.remove(&old_parent);
                }
                self.dirent_slots[idx] = Some((parent, Arc::clone(&name_rc)));
                break idx;
            }
        };
        self.dirents.entry(parent).or_default().insert(
            name_rc,
            DirentCacheEntry {
                entry,
                slot,
                freq: Cell::new(0),
            },
        );
        self.dirent_len += 1;
    }

    pub fn remove_dirent(&mut self, parent: InodeId, name: &str) {
        let mut remove_parent = false;
        if let Some(children) = self.dirents.get_mut(&parent) {
            if let Some(removed) = children.remove(name) {
                if let Some(slot) = self.dirent_slots.get_mut(removed.slot) {
                    *slot = None;
                    self.dirent_free.push(removed.slot);
                }
                self.dirent_len -= 1;
                remove_parent = children.is_empty();
            }
        }
        if remove_parent {
            self.dirents.remove(&parent);
        }
    }

    pub fn remove_dir_children(&mut self, parent: InodeId) {
        if let Some(removed) = self.dirents.remove(&parent) {
            for (_, entry) in removed {
                if let Some(slot) = self.dirent_slots.get_mut(entry.slot) {
                    *slot = None;
                    self.dirent_free.push(entry.slot);
                }
                self.dirent_len = self.dirent_len.saturating_sub(1);
            }
        }
    }

    pub fn inode_len(&self) -> usize {
        self.inodes.len()
    }

    pub fn dirent_len(&self) -> usize {
        self.dirent_len
    }

    pub fn clear(&mut self) {
        self.inodes.clear();
        self.inode_slots.clear();
        self.inode_free.clear();
        self.inode_hand = 0;
        self.dirents.clear();
        self.dirent_slots.clear();
        self.dirent_free.clear();
        self.dirent_hand = 0;
        self.dirent_len = 0;
    }
}
