//! LSM-backed shard metadata store integrating `morze_lsm::LsmEngine` with
//! `lfsnode`'s [`ShardStore`] and [`CoordClient`].
//!
//! Key schema:
//! - Inode header: `0x01 | inode_id (8B BE)` -> packed [`Inode`] (with `extents: Vec::new()`)
//! - Directory entry: `0x02 | parent_inode_id (8B BE) | name (UTF-8)` -> packed [`DirEntry`]
//! - File extent: `0x03 | inode_id (8B BE) | extent_idx (4B BE)` -> packed [`FileExtent`]
//! - Meta watermark: `0x04 | b"lsn"` -> `u64` BE durable `applied_lsn`

mod codec;
mod compaction;
mod wal;

use codec::{decode_extent_packed, encode_extent_packed, encode_inode_header};

use std::collections::BTreeSet;

use cnode::{ChunkId, PoolId, ProtectionSpec};
use morze_lsm::{BlockCache, LsmConfig, LsmEngine, LsmGet, LsmManifest, LsmScan, SstMeta};

pub use wal::{
    applied_lsn_key, cas_lsm_manifest, cas_lsm_wal_state, decode_dirent_key, decode_extent_key,
    decode_inode_key, decode_lsm_manifest, decode_wal_records, dirent_key, dirent_prefix,
    encode_lsm_manifest, encode_wal_record, extent_key, extent_prefix, format_protection_spec,
    inode_key, load_lsm_manifest, load_lsm_wal_state, lsm_manifest_key, lsm_wal_key,
    parse_protection_spec, LsmWalRecord, LsmWalState, KEY_PREFIX_DIRENT, KEY_PREFIX_EXTENT,
    KEY_PREFIX_INODE, KEY_PREFIX_META, WAL_KIND_DELETE, WAL_KIND_PUT, WAL_MAGIC,
};

use crate::model::{DirEntry, FileExtent, FsError, Inode};
use crate::shard_table::{FsShardId, InodeId};
use crate::traits::{CoordClient, ShardStore, StoreError};

/// Maximum exclusive shard ID that fits in the top 24 bits of a 64-bit chunk ID.
pub const SHARD_ID_LIMIT: u64 = 1u64 << 24;

/// 40-bit per-shard chunk ID window mask.
pub const SST_ID_WINDOW_MASK: u64 = (1u64 << 40) - 1;

/// Upper-half base offset inside a shard's 40-bit window reserved for SSTable chunks.
pub const SST_ID_BASE_OFFSET: u64 = 0x0080_0000_0000u64;

/// Maximum number of SSTable IDs allowed inside one shard's reserved SST window (`2^39`).
pub const SST_ID_WINDOW_LIMIT: u64 = 1u64 << 39;

/// Base offset inside a shard's 40-bit window reserved for LSM memtable WAL chunks.
pub const WAL_ID_BASE_OFFSET: u64 = 0x0040_0000_0000u64;

/// Maximum number of rotated LSM WAL chunk IDs inside one shard's reserved window (`2^38`).
pub const WAL_ID_WINDOW_LIMIT: u64 = 1u64 << 38;

/// Default MemTable entry count threshold that triggers an L0 SSTable flush.
pub const DEFAULT_MEMTABLE_FLUSH_THRESHOLD: usize = 256;

/// Default L0 SSTable count that triggers automatic L0 -> L1 compaction.
pub const DEFAULT_L0_COMPACTION_TRIGGER: usize = 8;

/// Default target maximum byte size for compacted output SSTables (4 MiB).
pub const DEFAULT_TARGET_SST_BYTES: u64 = 4 * 1024 * 1024;

const DEFAULT_MAX_FETCH_STEPS: usize = 100_000;

/// Default `ProtectionSpec` for WAL and SSTable chunks (`rep:3:2`).
pub const DEFAULT_PROTECTION: ProtectionSpec = ProtectionSpec::Replicate { n: 3, w: 2 };

/// Configuration for [`LsmMetadataStore`].
#[derive(Debug, Clone)]
pub struct LsmStoreConfig {
    pub shard_id: FsShardId,
    pub meta_pool_id: PoolId,
    pub wal_protection: ProtectionSpec,
    pub sst_protection: ProtectionSpec,
    pub lsm: LsmConfig,
    pub memtable_flush_threshold: usize,
    pub sst_chunk_id_base: u64,
}

impl LsmStoreConfig {
    pub fn new(shard_id: FsShardId, meta_pool_id: PoolId) -> Self {
        let sst_chunk_id_base = (shard_id << 40) | SST_ID_BASE_OFFSET;
        let lsm = LsmConfig {
            l0_compaction_trigger: DEFAULT_L0_COMPACTION_TRIGGER,
            target_sst_bytes: DEFAULT_TARGET_SST_BYTES,
            ..LsmConfig::default()
        };
        Self {
            shard_id,
            meta_pool_id,
            wal_protection: DEFAULT_PROTECTION,
            sst_protection: DEFAULT_PROTECTION,
            lsm,
            memtable_flush_threshold: DEFAULT_MEMTABLE_FLUSH_THRESHOLD,
            sst_chunk_id_base,
        }
    }

    pub fn validate(&self) -> Result<(), FsError> {
        self.wal_protection.validate()?;
        self.sst_protection.validate()?;
        Ok(())
    }
}

/// Summary of one completed compaction cycle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionOutcome {
    pub source_level: usize,
    pub target_level: usize,
    pub new_ssts: Vec<SstMeta>,
    pub obsolete_ssts: Vec<SstMeta>,
    pub deleted_chunk_ids: Vec<ChunkId>,
}

/// LSM-backed metadata store wrapping [`LsmEngine`] with a bounded LRU block cache,
/// on-demand range fetching, incremental `KEY_PREFIX_EXTENT` records, immutable
/// `MZST` flushes, atomic manifest CAS, and leveled compaction.
pub struct LsmMetadataStore {
    config: LsmStoreConfig,
    engine: LsmEngine,
    max_fetch_steps: usize,
    active_wal: Option<LsmWalState>,
    wal_buf: Vec<u8>,
    manifest_version: u64,
}

impl LsmMetadataStore {
    pub fn new(config: LsmStoreConfig) -> Result<Self, FsError> {
        config.validate()?;
        let engine = LsmEngine::new(config.lsm.clone());
        Ok(Self {
            config,
            engine,
            max_fetch_steps: DEFAULT_MAX_FETCH_STEPS,
            active_wal: None,
            wal_buf: Vec::new(),
            manifest_version: 0,
        })
    }

    pub fn open(config: LsmStoreConfig, manifest: LsmManifest) -> Result<Self, FsError> {
        config.validate()?;
        let engine = LsmEngine::open(config.lsm.clone(), manifest);
        Ok(Self {
            config,
            engine,
            max_fetch_steps: DEFAULT_MAX_FETCH_STEPS,
            active_wal: None,
            wal_buf: Vec::new(),
            manifest_version: 0,
        })
    }

    pub fn open_from_coord(
        config: LsmStoreConfig,
        coord: &dyn CoordClient,
    ) -> Result<Self, FsError> {
        config.validate()?;
        let _map = coord.get_map()?;
        let manifest_with_ver = wal::load_lsm_manifest_with_version(coord, config.shard_id)?;
        let active_wal = load_lsm_wal_state(coord, config.shard_id)?;
        let (engine, manifest_version) = match manifest_with_ver {
            Some((m, ver)) => (LsmEngine::open(config.lsm.clone(), m), ver),
            None => (LsmEngine::new(config.lsm.clone()), 0),
        };
        Ok(Self {
            config,
            engine,
            max_fetch_steps: DEFAULT_MAX_FETCH_STEPS,
            active_wal,
            wal_buf: Vec::new(),
            manifest_version,
        })
    }

    pub fn open_with_wal(
        config: LsmStoreConfig,
        coord: &dyn CoordClient,
        store: &dyn ShardStore,
    ) -> Result<Self, FsError> {
        let mut s = Self::open_from_coord(config, coord)?;
        s.replay_active_wal(store)?;
        Ok(s)
    }

    pub fn replay_active_wal(&mut self, store: &dyn ShardStore) -> Result<usize, FsError> {
        let Some(ref wal_state) = self.active_wal else {
            return Ok(0);
        };
        let bytes = match store.get_chunk_protected(
            self.config.meta_pool_id,
            wal_state.chunk_id,
            &self.config.wal_protection,
        ) {
            Ok(b) => b,
            Err(StoreError::NotFound { .. }) => {
                self.wal_buf.clear();
                return Ok(0);
            }
            Err(e) => return Err(FsError::Store(e)),
        };
        let records = decode_wal_records(&bytes)?;
        let mut lsn = self.engine.manifest().wal_checkpoint_lsn.saturating_add(1);
        for rec in &records {
            match rec {
                LsmWalRecord::Put { key, value } => {
                    self.engine.put(key.clone(), value.clone(), lsn);
                }
                LsmWalRecord::Delete { key } => {
                    self.engine.delete(key.clone(), lsn);
                }
            }
            lsn = lsn.saturating_add(1);
        }
        self.wal_buf = bytes;
        Ok(records.len())
    }

    pub fn active_wal(&self) -> Option<&LsmWalState> {
        self.active_wal.as_ref()
    }

    pub fn config(&self) -> &LsmStoreConfig {
        &self.config
    }

    pub fn wal_protection(&self) -> &ProtectionSpec {
        &self.config.wal_protection
    }

    pub fn sst_protection(&self) -> &ProtectionSpec {
        &self.config.sst_protection
    }

    pub fn engine(&self) -> &LsmEngine {
        &self.engine
    }

    pub fn manifest(&self) -> &LsmManifest {
        self.engine.manifest()
    }

    pub fn manifest_version(&self) -> u64 {
        self.manifest_version
    }

    pub fn memtable_len(&self) -> usize {
        self.engine
            .active_memtable_len()
            .saturating_add(self.engine.frozen_memtable_count())
    }

    pub fn needs_compaction(&self) -> bool {
        self.engine.pick_compaction().is_some()
    }

    pub fn apply_compacted_manifest(&mut self, manifest: LsmManifest, version: u64) {
        if version <= self.manifest_version {
            return;
        }
        let new_ids: BTreeSet<u64> = manifest
            .levels
            .iter()
            .flat_map(|lvl| lvl.iter().map(|m| m.sst_id))
            .collect();
        let obsolete: Vec<SstMeta> = self
            .engine
            .manifest()
            .levels
            .iter()
            .flat_map(|lvl| lvl.iter())
            .filter(|m| !new_ids.contains(&m.sst_id))
            .cloned()
            .collect();
        self.engine.commit_compaction(manifest, &obsolete);
        self.manifest_version = version;
    }

    pub fn block_cache(&self) -> &BlockCache {
        self.engine.block_cache()
    }

    pub fn chunk_id_for_sst(&self, sst_id: u64) -> Result<u64, FsError> {
        if self.config.shard_id >= SHARD_ID_LIMIT {
            return Err(FsError::InvalidState(format!(
                "shard_id {} exceeds 24-bit limit {SHARD_ID_LIMIT}",
                self.config.shard_id
            )));
        }
        if sst_id >= SST_ID_WINDOW_LIMIT {
            return Err(FsError::InvalidState(format!(
                "sst_id {sst_id} exceeds shard {} SST ID window limit {SST_ID_WINDOW_LIMIT}",
                self.config.shard_id
            )));
        }
        let cid = self
            .config
            .sst_chunk_id_base
            .checked_add(sst_id)
            .ok_or_else(|| {
                FsError::InvalidState(format!(
                    "sst_id {sst_id} overflows sst_chunk_id_base {}",
                    self.config.sst_chunk_id_base
                ))
            })?;
        let base_shard_bits = self.config.sst_chunk_id_base & !SST_ID_WINDOW_MASK;
        if (cid & !SST_ID_WINDOW_MASK) != base_shard_bits {
            return Err(FsError::InvalidState(format!(
                "sst_id {sst_id} crosses shard {} SST ID window boundary",
                self.config.shard_id
            )));
        }
        Ok(cid)
    }

    pub fn chunk_id_for_wal(&self, seq: u64) -> Result<ChunkId, FsError> {
        if self.config.shard_id >= SHARD_ID_LIMIT {
            return Err(FsError::InvalidState(format!(
                "shard_id {} exceeds 24-bit limit {SHARD_ID_LIMIT}",
                self.config.shard_id
            )));
        }
        if seq >= WAL_ID_WINDOW_LIMIT {
            return Err(FsError::InvalidState(format!(
                "wal seq {seq} exceeds shard {} WAL ID window limit {WAL_ID_WINDOW_LIMIT}",
                self.config.shard_id
            )));
        }
        let base = (self.config.shard_id << 40) | WAL_ID_BASE_OFFSET;
        let cid = base.checked_add(seq).ok_or_else(|| {
            FsError::InvalidState(format!(
                "wal seq {seq} overflows shard {} WAL chunk base",
                self.config.shard_id
            ))
        })?;
        Ok(u128::from(cid))
    }

    fn rotate_wal_after_flush(
        &mut self,
        store: &dyn ShardStore,
        coord: &dyn CoordClient,
        lease_epoch: u64,
    ) -> Result<(), FsError> {
        let Some(prev) = self.active_wal.clone() else {
            return Ok(());
        };
        let next_seq = prev.seq.checked_add(1).ok_or_else(|| {
            FsError::InvalidState(format!(
                "lsm wal seq overflow on shard {}",
                self.config.shard_id
            ))
        })?;
        let next = LsmWalState {
            chunk_id: self.chunk_id_for_wal(next_seq)?,
            seq: next_seq,
        };
        cas_lsm_wal_state(coord, self.config.shard_id, lease_epoch, &next)?;
        self.active_wal = Some(next);
        self.wal_buf.clear();
        let _ = store.delete_chunk_protected(
            self.config.meta_pool_id,
            prev.chunk_id,
            &self.config.wal_protection,
        );
        Ok(())
    }

    pub fn get_raw(
        &mut self,
        store: &dyn ShardStore,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, FsError> {
        let pool_id = self.config.meta_pool_id;
        let prot = self.config.sst_protection;
        for _ in 0..self.max_fetch_steps {
            match self.engine.get(key) {
                LsmGet::Hit(val) => return Ok(val),
                LsmGet::NeedMeta {
                    sst_id,
                    chunk_id,
                    offset,
                    len,
                } => {
                    let bytes = store.get_range_protected(
                        pool_id,
                        chunk_id,
                        offset,
                        len as usize,
                        &prot,
                    )?;
                    self.engine
                        .on_meta_loaded(sst_id, &bytes)
                        .map_err(|e| FsError::Corrupt(format!("sst {sst_id} meta decode: {e}")))?;
                }
                LsmGet::NeedBlock {
                    sst_id,
                    chunk_id,
                    offset,
                    len,
                } => {
                    let bytes = store.get_range_protected(
                        pool_id,
                        chunk_id,
                        offset,
                        len as usize,
                        &prot,
                    )?;
                    self.engine
                        .on_block_loaded(sst_id, offset, &bytes)
                        .map_err(|e| FsError::Corrupt(format!("sst {sst_id} block decode: {e}")))?;
                }
            }
        }
        Err(FsError::Corrupt(
            "lsm get_raw exceeded maximum fetch steps".into(),
        ))
    }

    #[allow(clippy::type_complexity)]
    pub fn scan_prefix_raw(
        &mut self,
        store: &dyn ShardStore,
        prefix: &[u8],
        after_key: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, FsError> {
        let pool_id = self.config.meta_pool_id;
        let prot = self.config.sst_protection;
        for _ in 0..self.max_fetch_steps {
            match self.engine.scan_prefix(prefix, after_key, limit) {
                LsmScan::Done(items) => return Ok(items),
                LsmScan::NeedMeta {
                    sst_id,
                    chunk_id,
                    offset,
                    len,
                } => {
                    let bytes = store.get_range_protected(
                        pool_id,
                        chunk_id,
                        offset,
                        len as usize,
                        &prot,
                    )?;
                    self.engine
                        .on_meta_loaded(sst_id, &bytes)
                        .map_err(|e| FsError::Corrupt(format!("sst {sst_id} meta decode: {e}")))?;
                }
                LsmScan::NeedBlock {
                    sst_id,
                    chunk_id,
                    offset,
                    len,
                } => {
                    let bytes = store.get_range_protected(
                        pool_id,
                        chunk_id,
                        offset,
                        len as usize,
                        &prot,
                    )?;
                    self.engine
                        .on_block_loaded(sst_id, offset, &bytes)
                        .map_err(|e| FsError::Corrupt(format!("sst {sst_id} block decode: {e}")))?;
                }
            }
        }
        Err(FsError::Corrupt(
            "lsm scan_prefix exceeded maximum fetch steps".into(),
        ))
    }

    /// Record the durable `applied_lsn` watermark in the LSM memtable.
    pub fn put_applied_lsn(&mut self, applied_lsn: u64, lsn: u64) {
        self.engine
            .put(applied_lsn_key(), applied_lsn.to_be_bytes().to_vec(), lsn);
    }

    /// Load the durable `applied_lsn` watermark from the LSM store (defaults to `0`).
    pub fn load_applied_lsn(&mut self, store: &dyn ShardStore) -> Result<u64, FsError> {
        let Some(bytes) = self.get_raw(store, &applied_lsn_key())? else {
            return Ok(0);
        };
        let arr: [u8; 8] = bytes
            .as_slice()
            .try_into()
            .map_err(|_| FsError::Corrupt("invalid applied_lsn byte length".into()))?;
        Ok(u64::from_be_bytes(arr))
    }

    /// Put an [`Inode`] header under `KEY_PREFIX_INODE` (with `extents: Vec::new()`)
    /// and each extent under `KEY_PREFIX_EXTENT`.
    pub fn put_inode(&mut self, inode: &Inode, lsn: u64) -> Result<(), FsError> {
        let header_val = encode_inode_header(inode)?;
        self.engine.put(inode_key(inode.id), header_val, lsn);
        for (idx, ext) in inode.extents.iter().enumerate() {
            self.put_extent(inode.id, idx as u32, ext, lsn)?;
        }
        Ok(())
    }

    /// Put only the [`Inode`] header (leaving existing `KEY_PREFIX_EXTENT` entries untouched).
    pub fn put_inode_header_only(&mut self, inode: &Inode, lsn: u64) -> Result<(), FsError> {
        let header_val = encode_inode_header(inode)?;
        self.engine.put(inode_key(inode.id), header_val, lsn);
        Ok(())
    }

    /// Put a single [`FileExtent`] under `0x03 | inode_id (8B BE) | extent_idx (4B BE)`.
    pub fn put_extent(
        &mut self,
        inode_id: InodeId,
        extent_idx: u32,
        extent: &FileExtent,
        lsn: u64,
    ) -> Result<(), FsError> {
        let val = encode_extent_packed(extent)?;
        self.engine.put(extent_key(inode_id, extent_idx), val, lsn);
        Ok(())
    }

    /// Delete a single extent record.
    pub fn delete_extent(&mut self, inode_id: InodeId, extent_idx: u32, lsn: u64) {
        self.engine.delete(extent_key(inode_id, extent_idx), lsn);
    }

    /// Load all extents for `inode_id` in ascending `extent_idx` order.
    pub fn get_inode_extents(
        &mut self,
        store: &dyn ShardStore,
        inode_id: InodeId,
    ) -> Result<Vec<FileExtent>, FsError> {
        let prefix = extent_prefix(inode_id);
        let mut cursor: Option<Vec<u8>> = None;
        let mut out = Vec::new();
        const PAGE: usize = 1024;
        loop {
            let batch = self.scan_prefix_raw(store, &prefix, cursor.as_deref(), PAGE)?;
            if batch.is_empty() {
                break;
            }
            let fetched = batch.len();
            cursor = batch.last().map(|(k, _)| k.clone());
            for (k, v) in batch {
                let (id, _idx) = decode_extent_key(&k)
                    .ok_or_else(|| FsError::Corrupt("invalid extent key in scan".into()))?;
                if id != inode_id {
                    continue;
                }
                out.push(decode_extent_packed(&v)?);
            }
            if fetched < PAGE {
                break;
            }
        }
        Ok(out)
    }

    /// Read an [`Inode`] by ID, reassembling its extents from `KEY_PREFIX_EXTENT`.
    pub fn get_inode(
        &mut self,
        store: &dyn ShardStore,
        inode_id: InodeId,
    ) -> Result<Option<Inode>, FsError> {
        let key = inode_key(inode_id);
        let Some(bytes) = self.get_raw(store, &key)? else {
            return Ok(None);
        };
        let mut inode = morze_lfs_proto::disk_codec::decode_inode_packed(&bytes)
            .map_err(|e| FsError::Corrupt(format!("decode inode {inode_id}: {e}")))?;
        let extents = self.get_inode_extents(store, inode_id)?;
        if !extents.is_empty() {
            inode.extents = extents;
        }
        Ok(Some(inode))
    }

    /// Delete an inode header (does not scan/remove extents; call
    /// [`Self::delete_inode_extents`] when unlinking the last hardlink).
    pub fn delete_inode(&mut self, inode_id: InodeId, lsn: u64) {
        self.engine.delete(inode_key(inode_id), lsn);
    }

    /// Delete all `KEY_PREFIX_EXTENT` records belonging to `inode_id`.
    pub fn delete_inode_extents(
        &mut self,
        store: &dyn ShardStore,
        inode_id: InodeId,
        lsn: u64,
    ) -> Result<(), FsError> {
        let prefix = extent_prefix(inode_id);
        let mut cursor: Option<Vec<u8>> = None;
        const PAGE: usize = 1024;
        loop {
            let batch = self.scan_prefix_raw(store, &prefix, cursor.as_deref(), PAGE)?;
            if batch.is_empty() {
                break;
            }
            let fetched = batch.len();
            cursor = batch.last().map(|(k, _)| k.clone());
            for (k, _) in batch {
                self.engine.delete(k, lsn);
            }
            if fetched < PAGE {
                break;
            }
        }
        Ok(())
    }

    pub fn put_dirent(
        &mut self,
        parent: InodeId,
        name: &str,
        entry: &DirEntry,
        lsn: u64,
    ) -> Result<(), FsError> {
        let val = morze_lfs_proto::disk_codec::encode_dir_entry_packed(entry)
            .map_err(|e| FsError::Corrupt(format!("encode dirent {parent}/{name}: {e}")))?;
        self.engine.put(dirent_key(parent, name), val, lsn);
        Ok(())
    }

    pub fn get_dirent(
        &mut self,
        store: &dyn ShardStore,
        parent: InodeId,
        name: &str,
    ) -> Result<Option<DirEntry>, FsError> {
        let key = dirent_key(parent, name);
        let Some(bytes) = self.get_raw(store, &key)? else {
            return Ok(None);
        };
        let entry = morze_lfs_proto::disk_codec::decode_dir_entry_packed(&bytes)
            .map_err(|e| FsError::Corrupt(format!("decode dirent {parent}/{name}: {e}")))?;
        Ok(Some(entry))
    }

    pub fn delete_dirent(&mut self, parent: InodeId, name: &str, lsn: u64) {
        self.engine.delete(dirent_key(parent, name), lsn);
    }

    /// Paginated `readdir` prefix scan returning up to `limit` entries strictly after `after_name`.
    pub fn readdir(
        &mut self,
        store: &dyn ShardStore,
        parent: InodeId,
        after_name: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(String, DirEntry)>, FsError> {
        let prefix = dirent_prefix(parent);
        let cursor = after_name.map(|name| dirent_key(parent, name));
        let raw = self.scan_prefix_raw(store, &prefix, cursor.as_deref(), limit)?;
        let mut out = Vec::with_capacity(raw.len());
        for (k, v) in raw {
            let (p, name) = decode_dirent_key(&k)
                .ok_or_else(|| FsError::Corrupt("invalid dirent key in scan".into()))?;
            if p != parent {
                continue;
            }
            let entry = morze_lfs_proto::disk_codec::decode_dir_entry_packed(&v)
                .map_err(|e| FsError::Corrupt(format!("decode dirent {parent}/{name}: {e}")))?;
            out.push((name.to_string(), entry));
        }
        Ok(out)
    }

    #[allow(clippy::type_complexity)]
    pub fn scan_dir_page(
        &mut self,
        store: &dyn ShardStore,
        parent: InodeId,
        cursor: &str,
        limit: usize,
    ) -> Result<(Vec<(String, DirEntry)>, bool, String), FsError> {
        let after = if cursor.is_empty() {
            None
        } else {
            Some(cursor)
        };
        let page_cap = limit.max(1);
        let mut entries = self.readdir(store, parent, after, page_cap + 1)?;
        let has_more = entries.len() > page_cap;
        if has_more {
            entries.truncate(page_cap);
        }
        let next_cursor = if has_more {
            entries
                .last()
                .map(|(name, _)| name.clone())
                .unwrap_or_default()
        } else {
            String::new()
        };
        Ok((entries, has_more, next_cursor))
    }

    /// Populate a [`ShardEngine`] from all live inodes, extents, and dirents
    /// stored in this LSM store.
    pub fn load_snapshot_into(
        &mut self,
        store: &dyn ShardStore,
        engine: &mut crate::shard::ShardEngine,
    ) -> Result<(usize, usize), FsError> {
        let mut inodes_loaded = 0usize;
        let mut dirents_loaded = 0usize;
        const PAGE: usize = 4096;

        let inode_prefix = [KEY_PREFIX_INODE];
        let mut inode_cursor: Option<Vec<u8>> = None;
        loop {
            let batch =
                self.scan_prefix_raw(store, &inode_prefix, inode_cursor.as_deref(), PAGE)?;
            if batch.is_empty() {
                break;
            }
            let fetched = batch.len();
            inode_cursor = batch.last().map(|(k, _)| k.clone());
            for (k, v) in batch {
                let id = decode_inode_key(&k)
                    .ok_or_else(|| FsError::Corrupt("invalid inode key in snapshot scan".into()))?;
                let mut inode = morze_lfs_proto::disk_codec::decode_inode_packed(&v)
                    .map_err(|e| FsError::Corrupt(format!("decode inode {id}: {e}")))?;
                let extents = self.get_inode_extents(store, id)?;
                if !extents.is_empty() {
                    inode.extents = extents;
                }
                if id >= engine.next_inode && id < engine.inode_hi {
                    engine.next_inode = id + 1;
                }
                engine.inodes.insert(id, inode);
                inodes_loaded += 1;
            }
            if fetched < PAGE {
                break;
            }
        }

        let dirent_prefix = [KEY_PREFIX_DIRENT];
        let mut dirent_cursor: Option<Vec<u8>> = None;
        loop {
            let batch =
                self.scan_prefix_raw(store, &dirent_prefix, dirent_cursor.as_deref(), PAGE)?;
            if batch.is_empty() {
                break;
            }
            let fetched = batch.len();
            dirent_cursor = batch.last().map(|(k, _)| k.clone());
            for (k, v) in batch {
                let (parent, name) = decode_dirent_key(&k).ok_or_else(|| {
                    FsError::Corrupt("invalid dirent key in snapshot scan".into())
                })?;
                let entry = morze_lfs_proto::disk_codec::decode_dir_entry_packed(&v)
                    .map_err(|e| FsError::Corrupt(format!("decode dirent {parent}/{name}: {e}")))?;
                engine
                    .dir_entries
                    .insert((parent, name.to_string()), entry);
                dirents_loaded += 1;
            }
            if fetched < PAGE {
                break;
            }
        }

        let lsm_applied = self.load_applied_lsn(store)?;
        if lsm_applied > engine.applied_lsn {
            engine.applied_lsn = lsm_applied;
        }
        Ok((inodes_loaded, dirents_loaded))
    }

    /// Synchronize any committed in-memory [`ShardEngine`] state into this LSM
    /// store when the LSM is unseeded (e.g. freshly split child shard with
    /// `applied_lsn == 0`) or when `engine.applied_lsn > lsm_applied_lsn`.
    pub fn replay_missing_from_engine(
        &mut self,
        store: &dyn ShardStore,
        engine: &crate::shard::ShardEngine,
    ) -> Result<bool, FsError> {
        let raw_lsn = self.get_raw(store, &applied_lsn_key())?;
        let lsm_applied = match raw_lsn {
            Some(ref bytes) => {
                let arr: [u8; 8] = bytes
                    .as_slice()
                    .try_into()
                    .map_err(|_| FsError::Corrupt("invalid applied_lsn byte length".into()))?;
                u64::from_be_bytes(arr)
            }
            None => 0,
        };
        if raw_lsn.is_some() && engine.applied_lsn <= lsm_applied {
            return Ok(false);
        }
        let write_lsn = engine.applied_lsn;
        const PAGE: usize = 4096;
        let mut stale_keys = Vec::new();

        // Tombstone any inode headers, obsolete extent sub-keys, and dirents
        // present in the LSM mirror that are absent from `engine`.
        let inode_prefix = [KEY_PREFIX_INODE];
        let mut inode_cursor: Option<Vec<u8>> = None;
        loop {
            let batch =
                self.scan_prefix_raw(store, &inode_prefix, inode_cursor.as_deref(), PAGE)?;
            if batch.is_empty() {
                break;
            }
            let fetched = batch.len();
            inode_cursor = batch.last().map(|(k, _)| k.clone());
            for (k, _) in batch {
                let id = decode_inode_key(&k)
                    .ok_or_else(|| FsError::Corrupt("invalid inode key in replay scan".into()))?;
                if !engine.inodes.contains_key(&id) {
                    stale_keys.push(k);
                }
            }
            if fetched < PAGE {
                break;
            }
        }

        let extent_prefix_byte = [KEY_PREFIX_EXTENT];
        let mut extent_cursor: Option<Vec<u8>> = None;
        loop {
            let batch = self.scan_prefix_raw(
                store,
                &extent_prefix_byte,
                extent_cursor.as_deref(),
                PAGE,
            )?;
            if batch.is_empty() {
                break;
            }
            let fetched = batch.len();
            extent_cursor = batch.last().map(|(k, _)| k.clone());
            for (k, _) in batch {
                let (id, idx) = decode_extent_key(&k)
                    .ok_or_else(|| FsError::Corrupt("invalid extent key in replay scan".into()))?;
                let live_extent = engine
                    .inodes
                    .get(&id)
                    .is_some_and(|ino| (idx as usize) < ino.extents.len());
                if !live_extent {
                    stale_keys.push(k);
                }
            }
            if fetched < PAGE {
                break;
            }
        }

        let dirent_prefix_byte = [KEY_PREFIX_DIRENT];
        let mut dirent_cursor: Option<Vec<u8>> = None;
        loop {
            let batch = self.scan_prefix_raw(
                store,
                &dirent_prefix_byte,
                dirent_cursor.as_deref(),
                PAGE,
            )?;
            if batch.is_empty() {
                break;
            }
            let fetched = batch.len();
            dirent_cursor = batch.last().map(|(k, _)| k.clone());
            for (k, _) in batch {
                let (parent, name) = decode_dirent_key(&k)
                    .ok_or_else(|| FsError::Corrupt("invalid dirent key in replay scan".into()))?;
                if !engine.dir_entries.contains_key(&(parent, name.to_string())) {
                    stale_keys.push(k);
                }
            }
            if fetched < PAGE {
                break;
            }
        }

        for k in stale_keys {
            self.engine.delete(k, write_lsn);
        }
        for inode in engine.inodes.values() {
            self.put_inode(inode, write_lsn)?;
        }
        for ((parent, name), entry) in &engine.dir_entries {
            self.put_dirent(*parent, name, entry, write_lsn)?;
        }
        self.put_applied_lsn(engine.applied_lsn, write_lsn);
        Ok(true)
    }
}
