//! LSM-backed shard metadata store integrating `morze_lsm::LsmEngine` with
//! `lfsnode`'s [`ShardStore`] and [`CoordClient`].
//!
//! Key schema:
//! - Inode record: `0x01 | inode_id (8B BE)` -> JSON-encoded [`Inode`]
//! - Directory entry: `0x02 | parent_inode_id (8B BE) | name (UTF-8)` -> JSON-encoded [`DirEntry`]
//!
//! WAL and SSTable protection specs (`wal_protection`, `sst_protection`) are
//! independently configurable per [`LsmStoreConfig`], supporting both
//! replication (`rep:<n>:<w>`) and erasure coding (`ec:<k>:<m>:<stripe_unit>`).

use std::collections::BTreeSet;

use cnode::{ChunkId, ClusterMap, CnodeCommand, KvCompare, KvOp, PoolId, ProtectionSpec};
use morze_lsm::{
    BlockCache, CompactionJob, LsmConfig, LsmEngine, LsmGet, LsmManifest, LsmScan, SstMeta,
};

use crate::model::{DirEntry, FsError, Inode};
use crate::shard_table::{self, FsShardId, InodeId};
use crate::traits::{CoordClient, ShardStore, StoreError};

/// Key prefix byte for [`Inode`] records (`0x01 | inode_id (8B BE)`).
pub const KEY_PREFIX_INODE: u8 = 0x01;

/// Key prefix byte for [`DirEntry`] records (`0x02 | parent_inode_id (8B BE) | name`).
pub const KEY_PREFIX_DIRENT: u8 = 0x02;

/// Default MemTable entry count threshold that triggers an L0 SSTable flush.
pub const DEFAULT_MEMTABLE_FLUSH_THRESHOLD: usize = 256;

/// Guardrail against runaway sans-IO fetch loops on corrupted metadata.
const DEFAULT_MAX_FETCH_STEPS: usize = 100_000;

/// Default `ProtectionSpec` for WAL and SSTable chunks (`rep:3:2`).
pub const DEFAULT_PROTECTION: ProtectionSpec = ProtectionSpec::Replicate { n: 3, w: 2 };

/// `cnode` KV key storing the binary-encoded [`LsmManifest`] (`MZMF`) for `shard_id`.
pub fn lsm_manifest_key(shard_id: FsShardId) -> String {
    format!("fs/shards/{shard_id}/lsm_manifest")
}

/// Encode an inode lookup key: `0x01 | inode_id (8B BE)`.
pub fn inode_key(inode_id: InodeId) -> Vec<u8> {
    let mut key = Vec::with_capacity(9);
    key.push(KEY_PREFIX_INODE);
    key.extend_from_slice(&inode_id.to_be_bytes());
    key
}

/// Decode an inode key produced by [`inode_key`].
pub fn decode_inode_key(key: &[u8]) -> Option<InodeId> {
    if key.len() != 9 || key[0] != KEY_PREFIX_INODE {
        return None;
    }
    let mut buf = [0u8; 8];
    buf.copy_from_slice(&key[1..9]);
    Some(u64::from_be_bytes(buf))
}

/// Encode the scan prefix covering all directory entries under `parent_inode_id`.
pub fn dirent_prefix(parent_inode_id: InodeId) -> Vec<u8> {
    let mut prefix = Vec::with_capacity(9);
    prefix.push(KEY_PREFIX_DIRENT);
    prefix.extend_from_slice(&parent_inode_id.to_be_bytes());
    prefix
}

/// Encode a directory entry key: `0x02 | parent_inode_id (8B BE) | name`.
pub fn dirent_key(parent_inode_id: InodeId, name: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(9 + name.len());
    key.push(KEY_PREFIX_DIRENT);
    key.extend_from_slice(&parent_inode_id.to_be_bytes());
    key.extend_from_slice(name.as_bytes());
    key
}

/// Decode a directory entry key produced by [`dirent_key`].
pub fn decode_dirent_key(key: &[u8]) -> Option<(InodeId, &str)> {
    if key.len() < 9 || key[0] != KEY_PREFIX_DIRENT {
        return None;
    }
    let mut buf = [0u8; 8];
    buf.copy_from_slice(&key[1..9]);
    let parent = u64::from_be_bytes(buf);
    let name = std::str::from_utf8(&key[9..]).ok()?;
    Some((parent, name))
}

/// Parse a protection specification string such as `rep:3:2`, `ec:5:2:4096`, or `ec:8:3:4096`.
pub fn parse_protection_spec(spec: &str) -> Result<ProtectionSpec, FsError> {
    let parts: Vec<&str> = spec.split(':').collect();
    let parsed = match parts.as_slice() {
        ["rep", n, w] => {
            let n = n
                .parse::<u8>()
                .map_err(|_| FsError::InvalidState(format!("invalid rep n in {spec:?}")))?;
            let w = w
                .parse::<u8>()
                .map_err(|_| FsError::InvalidState(format!("invalid rep w in {spec:?}")))?;
            ProtectionSpec::Replicate { n, w }
        }
        ["ec", k, m, stripe_unit] => {
            let k = k
                .parse::<u8>()
                .map_err(|_| FsError::InvalidState(format!("invalid ec k in {spec:?}")))?;
            let m = m
                .parse::<u8>()
                .map_err(|_| FsError::InvalidState(format!("invalid ec m in {spec:?}")))?;
            let stripe_unit = stripe_unit.parse::<u32>().map_err(|_| {
                FsError::InvalidState(format!("invalid ec stripe_unit in {spec:?}"))
            })?;
            ProtectionSpec::Ec { k, m, stripe_unit }
        }
        _ => {
            return Err(FsError::InvalidState(format!(
                "invalid protection spec {spec:?}: expected rep:<n>:<w> or ec:<k>:<m>:<stripe_unit>"
            )));
        }
    };
    parsed.validate()?;
    Ok(parsed)
}

/// Format a [`ProtectionSpec`] into canonical `rep:<n>:<w>` or `ec:<k>:<m>:<stripe_unit>` form.
pub fn format_protection_spec(spec: &ProtectionSpec) -> String {
    match *spec {
        ProtectionSpec::Replicate { n, w } => format!("rep:{n}:{w}"),
        ProtectionSpec::Ec { k, m, stripe_unit } => format!("ec:{k}:{m}:{stripe_unit}"),
    }
}

/// Encode an [`LsmManifest`] into its compact `MZMF` binary frame with CRC32 trailer.
pub fn encode_lsm_manifest(manifest: &LsmManifest) -> Vec<u8> {
    manifest.encode()
}

/// Decode and CRC32-verify an [`LsmManifest`] binary frame.
pub fn decode_lsm_manifest(bytes: &[u8]) -> Result<LsmManifest, FsError> {
    LsmManifest::decode(bytes).map_err(|e| FsError::Corrupt(format!("invalid lsm manifest: {e}")))
}

/// Load a shard's [`LsmManifest`] from a `ClusterMap` snapshot (or `None` if unset).
pub fn load_lsm_manifest_from_map(
    map: &ClusterMap,
    shard_id: FsShardId,
) -> Result<Option<LsmManifest>, FsError> {
    let key = lsm_manifest_key(shard_id);
    let Some(entry) = map.kv.get(&key) else {
        return Ok(None);
    };
    decode_lsm_manifest(&entry.value).map(Some)
}

/// Atomically CAS a shard's [`LsmManifest`] under the shard's `lease_epoch`.
pub fn cas_lsm_manifest(
    coord: &dyn CoordClient,
    shard_id: FsShardId,
    expected_epoch: u64,
    manifest: &LsmManifest,
) -> Result<(), FsError> {
    let lkey = shard_table::lease_key(shard_id);
    let mkey = lsm_manifest_key(shard_id);
    let value = encode_lsm_manifest(manifest);
    let cmd = CnodeCommand::KvTxn {
        compares: vec![KvCompare::LeaseEpochEq {
            lease_key: lkey.clone(),
            epoch: expected_epoch,
        }],
        ops: vec![KvOp::Put {
            key: mkey,
            value,
            lease_key: Some(lkey),
        }],
    };
    coord.propose(cmd).map(|_| ()).map_err(|e| {
        let msg = e.to_string();
        if is_stale_lease_msg(&msg) {
            FsError::StaleLease(msg)
        } else {
            FsError::Coord(e)
        }
    })
}

fn is_stale_lease_msg(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("kv transaction failed")
        || lower.contains("txnfailed")
        || lower.contains("epoch mismatch")
        || lower.contains("lease")
}

/// Configuration for [`LsmMetadataStore`].
#[derive(Debug, Clone)]
pub struct LsmStoreConfig {
    /// Owning filesystem shard ID.
    pub shard_id: FsShardId,
    /// Pool ID storing WAL and SSTable metadata chunks.
    pub meta_pool_id: PoolId,
    /// Protection policy for WAL chunks (e.g. `rep:3:2`).
    pub wal_protection: ProtectionSpec,
    /// Protection policy for immutable `MZST` SSTable chunks (e.g. `ec:5:2:4096`).
    pub sst_protection: ProtectionSpec,
    /// Inner `morze-lsm` configuration (levels, block size, cache size, triggers).
    pub lsm: LsmConfig,
    /// Flush the active MemTable once it reaches this many entries.
    pub memtable_flush_threshold: usize,
    /// Starting chunk ID offset reserved for SSTable chunks owned by this shard.
    pub sst_chunk_id_base: u64,
}

impl LsmStoreConfig {
    /// Create a default configuration for `(shard_id, meta_pool_id)` with `rep:3:2` protection.
    pub fn new(shard_id: FsShardId, meta_pool_id: PoolId) -> Self {
        let sst_chunk_id_base = (shard_id << 40) | 0x0080_0000_0000u64;
        Self {
            shard_id,
            meta_pool_id,
            wal_protection: DEFAULT_PROTECTION,
            sst_protection: DEFAULT_PROTECTION,
            lsm: LsmConfig::default(),
            memtable_flush_threshold: DEFAULT_MEMTABLE_FLUSH_THRESHOLD,
            sst_chunk_id_base,
        }
    }

    /// Validate protection specs.
    pub fn validate(&self) -> Result<(), FsError> {
        self.wal_protection.validate()?;
        self.sst_protection.validate()?;
        Ok(())
    }
}

/// Summary of one completed compaction cycle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionOutcome {
    /// Source LSM level.
    pub source_level: usize,
    /// Target LSM level.
    pub target_level: usize,
    /// Newly written SSTables committed into the manifest.
    pub new_ssts: Vec<SstMeta>,
    /// Superseded SSTables that were removed from the manifest.
    pub obsolete_ssts: Vec<SstMeta>,
    /// Chunk IDs deleted after the manifest CAS succeeded.
    pub deleted_chunk_ids: Vec<ChunkId>,
}

/// LSM-backed metadata store wrapping [`LsmEngine`] with a bounded LRU block cache,
/// on-demand `read_range` fetching, immutable `MZST` flushes, atomic manifest CAS,
/// and leveled compaction with obsolete SST cleanup.
pub struct LsmMetadataStore {
    config: LsmStoreConfig,
    engine: LsmEngine,
    max_fetch_steps: usize,
}

impl LsmMetadataStore {
    /// Create a fresh empty LSM metadata store.
    pub fn new(config: LsmStoreConfig) -> Result<Self, FsError> {
        config.validate()?;
        let engine = LsmEngine::new(config.lsm.clone());
        Ok(Self {
            config,
            engine,
            max_fetch_steps: DEFAULT_MAX_FETCH_STEPS,
        })
    }

    /// Open an LSM metadata store from a durable [`LsmManifest`].
    pub fn open(config: LsmStoreConfig, manifest: LsmManifest) -> Result<Self, FsError> {
        config.validate()?;
        let engine = LsmEngine::open(config.lsm.clone(), manifest);
        Ok(Self {
            config,
            engine,
            max_fetch_steps: DEFAULT_MAX_FETCH_STEPS,
        })
    }

    /// Load the shard's [`LsmManifest`] from `cnode` (or start empty if unset).
    pub fn open_from_coord(
        config: LsmStoreConfig,
        coord: &dyn CoordClient,
    ) -> Result<Self, FsError> {
        config.validate()?;
        let map = coord.get_map()?;
        let manifest = load_lsm_manifest_from_map(&map, config.shard_id)?;
        let engine = match manifest {
            Some(m) => LsmEngine::open(config.lsm.clone(), m),
            None => LsmEngine::new(config.lsm.clone()),
        };
        Ok(Self {
            config,
            engine,
            max_fetch_steps: DEFAULT_MAX_FETCH_STEPS,
        })
    }

    /// Borrow store configuration.
    pub fn config(&self) -> &LsmStoreConfig {
        &self.config
    }

    /// Configured WAL chunk protection policy.
    pub fn wal_protection(&self) -> &ProtectionSpec {
        &self.config.wal_protection
    }

    /// Configured SSTable chunk protection policy.
    pub fn sst_protection(&self) -> &ProtectionSpec {
        &self.config.sst_protection
    }

    /// Borrow the underlying [`LsmEngine`].
    pub fn engine(&self) -> &LsmEngine {
        &self.engine
    }

    /// Current manifest snapshot.
    pub fn manifest(&self) -> &LsmManifest {
        self.engine.manifest()
    }

    /// Borrow the bounded LRU block cache.
    pub fn block_cache(&self) -> &BlockCache {
        self.engine.block_cache()
    }

    /// Deterministic `u64` chunk ID mapping for a given `sst_id` (widens losslessly to `cnode::ChunkId`).
    pub fn chunk_id_for_sst(&self, sst_id: u64) -> u64 {
        self.config.sst_chunk_id_base.wrapping_add(sst_id)
    }

    /// Insert or overwrite a raw key/value pair in the active MemTable.
    pub fn put_raw(&mut self, key: Vec<u8>, value: Vec<u8>, lsn: u64) {
        self.engine.put(key, value, lsn);
    }

    /// Record a tombstone for `key` in the active MemTable.
    pub fn delete_raw(&mut self, key: Vec<u8>, lsn: u64) {
        self.engine.delete(key, lsn);
    }

    /// Point lookup driving [`LsmGet`] with on-demand `get_range_protected` fetches.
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
                        u128::from(chunk_id),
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
                        u128::from(chunk_id),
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
            "lsm get exceeded maximum fetch steps".into(),
        ))
    }

    /// Prefix scan driving [`LsmScan`] with on-demand `get_range_protected` fetches.
    #[allow(clippy::type_complexity)]
    pub fn scan_prefix_raw(
        &mut self,
        store: &dyn ShardStore,
        prefix: &[u8],
        cursor: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, FsError> {
        let pool_id = self.config.meta_pool_id;
        let prot = self.config.sst_protection;
        for _ in 0..self.max_fetch_steps {
            match self.engine.scan_prefix(prefix, cursor, limit) {
                LsmScan::Done(items) => return Ok(items),
                LsmScan::NeedMeta {
                    sst_id,
                    chunk_id,
                    offset,
                    len,
                } => {
                    let bytes = store.get_range_protected(
                        pool_id,
                        u128::from(chunk_id),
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
                        u128::from(chunk_id),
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

    /// Put an [`Inode`] under key `0x01 | inode_id (8B BE)`.
    pub fn put_inode(&mut self, inode: &Inode, lsn: u64) -> Result<(), FsError> {
        let val = serde_json::to_vec(inode)
            .map_err(|e| FsError::Corrupt(format!("encode inode {}: {e}", inode.id)))?;
        self.engine.put(inode_key(inode.id), val, lsn);
        Ok(())
    }

    /// Read an [`Inode`] by ID, fetching cold SSTable blocks on demand.
    pub fn get_inode(
        &mut self,
        store: &dyn ShardStore,
        inode_id: InodeId,
    ) -> Result<Option<Inode>, FsError> {
        let key = inode_key(inode_id);
        let Some(bytes) = self.get_raw(store, &key)? else {
            return Ok(None);
        };
        let inode = serde_json::from_slice::<Inode>(&bytes)
            .map_err(|e| FsError::Corrupt(format!("decode inode {inode_id}: {e}")))?;
        Ok(Some(inode))
    }

    /// Record a tombstone for an inode.
    pub fn delete_inode(&mut self, inode_id: InodeId, lsn: u64) {
        self.engine.delete(inode_key(inode_id), lsn);
    }

    /// Put a [`DirEntry`] under key `0x02 | parent_inode_id (8B BE) | name`.
    pub fn put_dirent(
        &mut self,
        parent: InodeId,
        name: &str,
        entry: &DirEntry,
        lsn: u64,
    ) -> Result<(), FsError> {
        let val = serde_json::to_vec(entry)
            .map_err(|e| FsError::Corrupt(format!("encode dirent {parent}/{name}: {e}")))?;
        self.engine.put(dirent_key(parent, name), val, lsn);
        Ok(())
    }

    /// Read a [`DirEntry`] by `(parent, name)`, fetching cold SSTable blocks on demand.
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
        let entry = serde_json::from_slice::<DirEntry>(&bytes)
            .map_err(|e| FsError::Corrupt(format!("decode dirent {parent}/{name}: {e}")))?;
        Ok(Some(entry))
    }

    /// Record a tombstone for a directory entry.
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
            let entry = serde_json::from_slice::<DirEntry>(&v)
                .map_err(|e| FsError::Corrupt(format!("decode dirent {parent}/{name}: {e}")))?;
            out.push((name.to_string(), entry));
        }
        Ok(out)
    }

    /// Return `true` when the active MemTable has reached `memtable_flush_threshold`.
    pub fn should_flush(&self) -> bool {
        self.config.memtable_flush_threshold > 0
            && self.engine.active_memtable_len() >= self.config.memtable_flush_threshold
    }

    /// Flush the active MemTable if it has reached `memtable_flush_threshold`.
    pub fn flush_if_needed(
        &mut self,
        store: &dyn ShardStore,
        coord: &dyn CoordClient,
        lease_epoch: u64,
    ) -> Result<Option<SstMeta>, FsError> {
        if !self.should_flush() {
            return Ok(None);
        }
        self.flush(store, coord, lease_epoch)
    }

    /// Freeze and flush pending MemTables to immutable `MZST` SSTable chunks,
    /// then atomically CAS the updated [`LsmManifest`] to `cnode`.
    pub fn flush(
        &mut self,
        store: &dyn ShardStore,
        coord: &dyn CoordClient,
        lease_epoch: u64,
    ) -> Result<Option<SstMeta>, FsError> {
        self.engine.freeze_memtable();
        let pool_id = self.config.meta_pool_id;
        let prot = self.config.sst_protection;
        let mut last_meta = None;

        while let Some(checkpoint_lsn) = self.engine.oldest_frozen_lsn() {
            let next_id = self.engine.manifest().next_sst_id;
            let chunk_id = self.chunk_id_for_sst(next_id);
            let prev_manifest = self.engine.manifest().clone();
            let Some((meta, bytes)) = self.engine.build_l0_sst(chunk_id) else {
                break;
            };
            store.put_chunk_protected(pool_id, u128::from(meta.chunk_id), &bytes, &prot)?;

            let mut candidate_manifest = prev_manifest.clone();
            candidate_manifest.next_sst_id = meta.sst_id + 1;
            candidate_manifest.levels[0].push(meta.clone());
            candidate_manifest.manifest_gen += 1;
            if checkpoint_lsn > candidate_manifest.wal_checkpoint_lsn {
                candidate_manifest.wal_checkpoint_lsn = checkpoint_lsn;
            }

            if let Err(err) = cas_lsm_manifest(coord, self.config.shard_id, lease_epoch, &candidate_manifest) {
                let _ = store.delete_chunk_protected(pool_id, u128::from(meta.chunk_id), &prot);
                return Err(err);
            }

            self.engine.commit_flush(meta.clone(), checkpoint_lsn);
            last_meta = Some(meta);
        }

        Ok(last_meta)
    }

    /// Run one compaction job if `LsmEngine::pick_compaction` selects one:
    /// read input SSTs, merge into new immutable SST chunk(s), CAS the new manifest,
    /// and delete obsolete SST chunks only after the manifest CAS succeeds.
    pub fn compact_once(
        &mut self,
        store: &dyn ShardStore,
        coord: &dyn CoordClient,
        lease_epoch: u64,
    ) -> Result<Option<CompactionOutcome>, FsError> {
        let Some(job) = self.engine.pick_compaction() else {
            return Ok(None);
        };
        let outcome = self.run_compaction_job(&job, store, coord, lease_epoch)?;
        Ok(Some(outcome))
    }

    /// Run compaction repeatedly until no more jobs are eligible.
    pub fn compact_all(
        &mut self,
        store: &dyn ShardStore,
        coord: &dyn CoordClient,
        lease_epoch: u64,
    ) -> Result<Vec<CompactionOutcome>, FsError> {
        let mut outcomes = Vec::new();
        while let Some(outcome) = self.compact_once(store, coord, lease_epoch)? {
            outcomes.push(outcome);
        }
        Ok(outcomes)
    }

    fn run_compaction_job(
        &mut self,
        job: &CompactionJob,
        store: &dyn ShardStore,
        coord: &dyn CoordClient,
        lease_epoch: u64,
    ) -> Result<CompactionOutcome, FsError> {
        let pool_id = self.config.meta_pool_id;
        let prot = self.config.sst_protection;
        let prev_manifest = self.engine.manifest().clone();

        let mut loaded: Vec<(u64, Vec<u8>)> = Vec::with_capacity(job.input_ssts.len());
        for meta in &job.input_ssts {
            let bytes = store.get_chunk_protected(pool_id, u128::from(meta.chunk_id), &prot)?;
            loaded.push((meta.sst_id, bytes));
        }
        let borrowed: Vec<(u64, &[u8])> = loaded.iter().map(|(id, b)| (*id, b.as_slice())).collect();

        let placeholder_chunk = self.chunk_id_for_sst(prev_manifest.next_sst_id);
        let result = match self
            .engine
            .execute_compaction(job, &borrowed, placeholder_chunk)
        {
            Ok(res) => res,
            Err(e) => {
                return Err(FsError::Corrupt(format!("lsm compaction failed: {e}")));
            }
        };

        // Assign each output SST its own unique chunk_id so multi-SST compaction
        // outputs never overwrite each other in the chunk store.
        let mut final_manifest = result.new_manifest.clone();
        let mut final_new_ssts = Vec::with_capacity(result.new_ssts.len());
        let mut written_chunks = Vec::with_capacity(result.new_ssts.len());
        let mut chunk_remapped = false;

        for (mut meta, bytes) in result.new_ssts {
            let target_chunk = self.chunk_id_for_sst(meta.sst_id);
            if meta.chunk_id != target_chunk {
                chunk_remapped = true;
                meta.chunk_id = target_chunk;
                if let Some(level) = final_manifest.levels.get_mut(meta.level as usize) {
                    if let Some(entry) = level.iter_mut().find(|m| m.sst_id == meta.sst_id) {
                        entry.chunk_id = target_chunk;
                    }
                }
            }
            if let Err(err) =
                store.put_chunk_protected(pool_id, u128::from(meta.chunk_id), &bytes, &prot)
            {
                for cid in &written_chunks {
                    let _ = store.delete_chunk_protected(pool_id, *cid, &prot);
                }
                self.engine = LsmEngine::open(self.config.lsm.clone(), prev_manifest);
                return Err(err.into());
            }
            written_chunks.push(u128::from(meta.chunk_id));
            final_new_ssts.push(meta);
        }

        if let Err(err) =
            cas_lsm_manifest(coord, self.config.shard_id, lease_epoch, &final_manifest)
        {
            for cid in &written_chunks {
                let _ = store.delete_chunk_protected(pool_id, *cid, &prot);
            }
            self.engine = LsmEngine::open(self.config.lsm.clone(), prev_manifest);
            return Err(err);
        }

        if chunk_remapped {
            self.engine = LsmEngine::open(self.config.lsm.clone(), final_manifest.clone());
        }

        // Delete obsolete SST chunks only after the new manifest is durably committed.
        let live_chunks: BTreeSet<u64> = final_manifest.all_live_chunk_ids();
        let mut deleted_chunk_ids: Vec<ChunkId> = Vec::new();
        for old in &result.obsolete_ssts {
            if live_chunks.contains(&old.chunk_id) {
                continue;
            }
            let cid = u128::from(old.chunk_id);
            match store.delete_chunk_protected(pool_id, cid, &prot) {
                Ok(()) | Err(StoreError::NotFound { .. }) => {
                    deleted_chunk_ids.push(cid);
                }
                Err(e) => {
                    return Err(FsError::Store(e));
                }
            }
        }

        Ok(CompactionOutcome {
            source_level: job.source_level,
            target_level: job.target_level,
            new_ssts: final_new_ssts,
            obsolete_ssts: result.obsolete_ssts,
            deleted_chunk_ids,
        })
    }
}
