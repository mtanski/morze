//! Cluster consistency checker and age-guarded orphan chunk reaper for `morzedb`.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use morze_log::decode_manifest;
use morze_lsm::{LsmManifest, ValueEntry};
use morzedb_dbnode::meta::{
    decode_log_manifest_pointer, decode_shard_record, decode_shared_sst_ref_record,
    read_sst_entries, RootMetaPointer, CF_LOG_MANIFESTS, CF_SHARDS, CF_SHARED_SST_REFS,
};
use morzedb_dbnode::{ClusterMetaStore, RealClusterStore, ShardRecord, ShardZero, TempPinTable};
use serde::{Deserialize, Serialize};

/// Consistency issue discovered while auditing a `morzedb` cluster.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum FsckIssue {
    /// `morzedb/<tenant_id>/root_meta_shard` pointer is absent in `ClusterMetaStore`.
    MissingRootMetaPointer,
    /// `morzedb/<tenant_id>/root_meta_shard` pointer or referenced `Shard 0` snapshot is invalid.
    CorruptRootMeta { err: String },
    /// Two active shards in the same table group have overlapping key ranges.
    OverlappingShards {
        group_id: u64,
        shard_a: u64,
        shard_b: u64,
    },
    /// Consecutive active shards in the same table group leave an uncovered key gap.
    GapBetweenShards {
        group_id: u64,
        expected_low: Vec<u8>,
        actual_low: Vec<u8>,
    },
    /// Active shards in a table group do not cover the unbounded `-inf` or `+inf` boundary.
    ShardRangeGap {
        group_id: u64,
        boundary: String,
        shard_id: u64,
        actual_key: Vec<u8>,
    },
    /// A shard points to a manifest chunk that does not exist in `ClusterMetaStore`.
    MissingManifestChunk { shard_id: u64, chunk_id: u128 },
    /// A shard manifest chunk could not be fetched or failed wire/CRC32 validation.
    CorruptManifestChunk {
        shard_id: u64,
        chunk_id: u128,
        err: String,
    },
    /// An SSTable referenced by a live manifest does not exist in `ClusterMetaStore`.
    MissingSstChunk {
        shard_id: u64,
        sst_id: u64,
        chunk_id: u128,
    },
    /// An SSTable referenced by a live manifest could not be read due to a store error.
    SstReadError {
        shard_id: u64,
        sst_id: u64,
        chunk_id: u128,
        err: String,
    },
    /// Recorded `sys_shared_sst_refs` count differs from active manifest references.
    SharedRefCountMismatch {
        chunk_id: u128,
        recorded: u64,
        actual: u64,
    },
    /// An outbox consumer watermark exceeded the source shard's max committed sequence.
    WatermarkRegression {
        source_shard_id: u64,
        watermark: u64,
        max_committed_seq: u64,
    },
    /// A chunk exists in storage inventory without any live metadata reference.
    OrphanChunk { chunk_id: u128, age_secs: u64 },
    /// Deleting an orphan chunk from storage inventory failed.
    DeleteChunkError { chunk_id: u128, err: String },
    /// Orphan GC barrier timestamp is invalid (e.g. `u64::MAX` clock skew).
    InvalidBarrierTimestamp { now_ms: u64 },
}

fn format_key_preview(key: &[u8]) -> String {
    if key.is_empty() {
        return "<empty>".to_string();
    }
    let mut out = String::with_capacity(key.len() * 2 + 2);
    out.push_str("0x");
    for b in key.iter().take(32) {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    if key.len() > 32 {
        out.push_str("...");
    }
    out
}

impl std::fmt::Display for FsckIssue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            FsckIssue::MissingRootMetaPointer => {
                write!(f, "missing root metadata pointer in cluster store")
            }
            FsckIssue::CorruptRootMeta { err } => {
                write!(f, "corrupt root metadata: {err}")
            }
            FsckIssue::OverlappingShards {
                group_id,
                shard_a,
                shard_b,
            } => write!(
                f,
                "overlapping shards in group {group_id}: shard {shard_a} and shard {shard_b}"
            ),
            FsckIssue::GapBetweenShards {
                group_id,
                expected_low,
                actual_low,
            } => write!(
                f,
                "key range gap in group {group_id}: expected low key {} but found {}",
                format_key_preview(expected_low),
                format_key_preview(actual_low)
            ),
            FsckIssue::ShardRangeGap {
                group_id,
                boundary,
                shard_id,
                actual_key,
            } => write!(
                f,
                "uncovered {boundary} boundary in group {group_id} at shard {shard_id} (key {})",
                format_key_preview(actual_key)
            ),
            FsckIssue::MissingManifestChunk { shard_id, chunk_id } => write!(
                f,
                "missing manifest chunk {chunk_id:#034x} for shard {shard_id}"
            ),
            FsckIssue::CorruptManifestChunk {
                shard_id,
                chunk_id,
                err,
            } => write!(
                f,
                "corrupt manifest chunk {chunk_id:#034x} for shard {shard_id}: {err}"
            ),
            FsckIssue::MissingSstChunk {
                shard_id,
                sst_id,
                chunk_id,
            } => write!(
                f,
                "missing SST chunk {chunk_id:#034x} (sst_id={sst_id}) referenced by shard {shard_id}"
            ),
            FsckIssue::SstReadError {
                shard_id,
                sst_id,
                chunk_id,
                err,
            } => write!(
                f,
                "failed to read SST chunk {chunk_id:#034x} (sst_id={sst_id}) for shard {shard_id}: {err}"
            ),
            FsckIssue::SharedRefCountMismatch {
                chunk_id,
                recorded,
                actual,
            } => write!(
                f,
                "shared SST refcount mismatch for chunk {chunk_id:#034x}: recorded={recorded}, actual={actual}"
            ),
            FsckIssue::WatermarkRegression {
                source_shard_id,
                watermark,
                max_committed_seq,
            } => write!(
                f,
                "outbox watermark regression for source shard {source_shard_id}: watermark={watermark} > max_committed_seq={max_committed_seq}"
            ),
            FsckIssue::OrphanChunk { chunk_id, age_secs } => write!(
                f,
                "orphan chunk {chunk_id:#034x} (age={age_secs}s)"
            ),
            FsckIssue::DeleteChunkError { chunk_id, err } => write!(
                f,
                "failed to delete orphan chunk {chunk_id:#034x}: {err}"
            ),
            FsckIssue::InvalidBarrierTimestamp { now_ms } => write!(
                f,
                "invalid orphan GC barrier timestamp: {now_ms}"
            ),
        }
    }
}

/// Summary returned by [`audit_cluster`].
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct FsckReport {
    /// All consistency issues found during the audit.
    pub issues: Vec<FsckIssue>,
    /// Number of active user shards audited.
    pub checked_shards: usize,
    /// Number of SSTable entries verified across decoded manifests.
    pub checked_ssts: usize,
    /// Number of orphan chunks deleted by GC.
    pub reaped_orphans: usize,
}

impl FsckReport {
    /// Returns `true` when no issues were reported.
    pub fn is_clean(&self) -> bool {
        self.issues.is_empty()
    }
}

/// Inventory abstraction over chunks stored in object/snode storage for orphan checks and GC.
pub trait ChunkInventory {
    /// Return `(chunk_id, age_secs)` for all chunks currently visible in storage.
    fn list_chunks_with_age(&self) -> Vec<(u128, u64)>;

    /// Delete the specified chunk from storage.
    fn delete_chunk(&self, chunk_id: u128) -> Result<(), String>;
}

/// Thread-safe in-memory [`ChunkInventory`] for tests and offline verification.
#[derive(Default)]
pub struct InMemoryChunkInventory {
    chunks: Mutex<BTreeMap<u128, u64>>,
    deleted: Mutex<Vec<u128>>,
}

impl InMemoryChunkInventory {
    /// Create a new inventory seeded with `(chunk_id, age_secs)` entries.
    pub fn new(entries: impl IntoIterator<Item = (u128, u64)>) -> Self {
        Self {
            chunks: Mutex::new(entries.into_iter().collect()),
            deleted: Mutex::new(Vec::new()),
        }
    }

    /// Insert or update a chunk entry and its age in seconds.
    pub fn insert(&self, chunk_id: u128, age_secs: u64) {
        self.chunks
            .lock()
            .expect("inventory lock poisoned")
            .insert(chunk_id, age_secs);
    }

    /// Return all chunk IDs deleted so far, in deletion order.
    pub fn deleted(&self) -> Vec<u128> {
        self.deleted
            .lock()
            .expect("inventory lock poisoned")
            .clone()
    }

    /// Return whether `chunk_id` is still present in the inventory.
    pub fn contains(&self, chunk_id: u128) -> bool {
        self.chunks
            .lock()
            .expect("inventory lock poisoned")
            .contains_key(&chunk_id)
    }

    /// Number of chunks currently present in the inventory.
    pub fn len(&self) -> usize {
        self.chunks.lock().expect("inventory lock poisoned").len()
    }

    /// Return `true` when the inventory holds no chunks.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl ChunkInventory for InMemoryChunkInventory {
    fn list_chunks_with_age(&self) -> Vec<(u128, u64)> {
        self.chunks
            .lock()
            .expect("inventory lock poisoned")
            .iter()
            .map(|(&cid, &age)| (cid, age))
            .collect()
    }

    fn delete_chunk(&self, chunk_id: u128) -> Result<(), String> {
        self.chunks
            .lock()
            .expect("inventory lock poisoned")
            .remove(&chunk_id);
        self.deleted
            .lock()
            .expect("inventory lock poisoned")
            .push(chunk_id);
        Ok(())
    }
}

/// Backend operations used by [`SnodeChunkInventory`] to list and delete pool chunks.
pub trait PoolChunkBackend {
    /// List every chunk ID currently present in the pool (sorted, deduplicated).
    /// Must fail closed if any active storage node cannot be queried.
    fn list_all_pool_chunks(&self) -> Result<Vec<u128>, String>;

    /// Delete the specified chunk from storage.
    fn delete_chunk(&self, chunk_id: u128) -> Result<(), String>;
}

impl PoolChunkBackend for RealClusterStore {
    fn list_all_pool_chunks(&self) -> Result<Vec<u128>, String> {
        RealClusterStore::list_all_pool_chunks(self)
    }

    fn delete_chunk(&self, chunk_id: u128) -> Result<(), String> {
        ClusterMetaStore::delete_chunk(self, chunk_id)
    }
}

static TMP_FILE_SEQ: AtomicU64 = AtomicU64::new(0);

fn current_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_secs()
}

fn parse_chunk_id_key(raw: &str) -> Result<u128, String> {
    let trimmed = raw.trim();
    if let Some(hex) = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
    {
        u128::from_str_radix(hex, 16)
            .map_err(|e| format!("invalid hex chunk id key '{raw}' in seen-state: {e}"))
    } else {
        trimmed
            .parse::<u128>()
            .map_err(|e| format!("invalid chunk id key '{raw}' in seen-state: {e}"))
    }
}

fn load_seen_state(path: &Path) -> Result<BTreeMap<u128, u64>, String> {
    if !path.exists() {
        return Ok(BTreeMap::new());
    }
    let bytes = fs::read(path)
        .map_err(|e| format!("failed to read seen-state '{}': {e}", path.display()))?;
    let raw: BTreeMap<String, u64> = serde_json::from_slice(&bytes)
        .map_err(|e| format!("corrupt seen-state '{}': {e}", path.display()))?;
    let mut out = BTreeMap::new();
    for (k, ts) in raw {
        if ts == u64::MAX {
            return Err(format!(
                "corrupt seen-state '{}': invalid first_seen timestamp u64::MAX for key '{k}'",
                path.display()
            ));
        }
        let cid = parse_chunk_id_key(&k)?;
        if out.insert(cid, ts).is_some() {
            return Err(format!(
                "corrupt seen-state '{}': duplicate chunk id {cid:#x} (key '{k}')",
                path.display()
            ));
        }
    }
    Ok(out)
}

fn persist_seen_state(path: &Path, seen: &BTreeMap<u128, u64>) -> Result<(), String> {
    let encoded_map: BTreeMap<String, u64> = seen
        .iter()
        .map(|(&cid, &ts)| (format!("{cid:#034x}"), ts))
        .collect();
    let bytes = serde_json::to_vec_pretty(&encoded_map)
        .map_err(|e| format!("failed to serialize seen-state '{}': {e}", path.display()))?;

    let parent = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    if !parent.exists() {
        fs::create_dir_all(parent).map_err(|e| {
            format!(
                "failed to create seen-state parent directory '{}': {e}",
                parent.display()
            )
        })?;
    }
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("seen-state.json");
    let seq = TMP_FILE_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_path = parent.join(format!(".{file_name}.tmp.{}.{seq}", std::process::id()));

    let write_res = (|| -> Result<(), String> {
        let mut f = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp_path)
            .map_err(|e| {
                format!(
                    "failed to create temporary seen-state '{}': {e}",
                    tmp_path.display()
                )
            })?;
        f.write_all(&bytes).map_err(|e| {
            format!(
                "failed to write temporary seen-state '{}': {e}",
                tmp_path.display()
            )
        })?;
        f.sync_all().map_err(|e| {
            format!(
                "failed to sync temporary seen-state '{}': {e}",
                tmp_path.display()
            )
        })?;
        drop(f);
        fs::rename(&tmp_path, path).map_err(|e| {
            format!(
                "failed to atomically replace seen-state '{}': {e}",
                path.display()
            )
        })?;
        if let Ok(dir) = File::open(parent) {
            let _ = dir.sync_all();
        }
        Ok(())
    })();

    if write_res.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    write_res
}

struct SeenState {
    seen: BTreeMap<u128, u64>,
    snapshot: Vec<(u128, u64)>,
    refreshed: bool,
}

/// Live `snode` [`ChunkInventory`] backed by a persistent first-seen timestamp file.
///
/// Newly discovered chunks are recorded with `first_seen = now_secs` (age `0`) so they
/// can only be reaped after genuinely surviving at least `min_age_secs` across scans.
/// Call [`Self::refresh`] before [`audit_cluster`] so listing or state persistence errors
/// fail closed before any deletion can occur.
pub struct SnodeChunkInventory<'a, B: PoolChunkBackend = RealClusterStore> {
    backend: &'a B,
    seen_state_path: PathBuf,
    now_secs: Option<u64>,
    state: Mutex<SeenState>,
}

impl<'a, B: PoolChunkBackend> SnodeChunkInventory<'a, B> {
    /// Load or initialize persistent seen-state using the current unix epoch timestamp.
    pub fn new(backend: &'a B, seen_state_path: impl Into<PathBuf>) -> Result<Self, String> {
        let path = seen_state_path.into();
        let seen = load_seen_state(&path)?;
        Ok(Self {
            backend,
            seen_state_path: path,
            now_secs: None,
            state: Mutex::new(SeenState {
                seen,
                snapshot: Vec::new(),
                refreshed: false,
            }),
        })
    }

    /// Load or initialize persistent seen-state using an explicit unix epoch timestamp.
    pub fn with_now_secs(
        backend: &'a B,
        seen_state_path: impl Into<PathBuf>,
        now_secs: u64,
    ) -> Result<Self, String> {
        if now_secs == u64::MAX {
            return Err("invalid now_secs timestamp: u64::MAX".to_string());
        }
        let path = seen_state_path.into();
        let seen = load_seen_state(&path)?;
        Ok(Self {
            backend,
            seen_state_path: path,
            now_secs: Some(now_secs),
            state: Mutex::new(SeenState {
                seen,
                snapshot: Vec::new(),
                refreshed: false,
            }),
        })
    }

    /// Query the live pool chunk listing, update first-seen timestamps, prune disappeared
    /// chunk IDs, atomically persist the seen-state file, and cache the snapshot for
    /// [`ChunkInventory::list_chunks_with_age`].
    pub fn refresh(&self) -> Result<Vec<(u128, u64)>, String> {
        let now_secs = self.now_secs.unwrap_or_else(current_unix_secs);
        if now_secs == u64::MAX {
            return Err("invalid now_secs timestamp: u64::MAX".to_string());
        }
        let live_ids = self.backend.list_all_pool_chunks()?;
        let live_set: BTreeSet<u128> = live_ids.into_iter().collect();

        let mut st = self.state.lock().expect("seen-state lock poisoned");
        let mut new_seen: BTreeMap<u128, u64> = BTreeMap::new();
        let mut snapshot: Vec<(u128, u64)> = Vec::with_capacity(live_set.len());

        for cid in live_set {
            let first_seen = st.seen.get(&cid).copied().unwrap_or(now_secs);
            new_seen.insert(cid, first_seen);
            snapshot.push((cid, now_secs.saturating_sub(first_seen)));
        }

        persist_seen_state(&self.seen_state_path, &new_seen)?;
        st.seen = new_seen;
        st.snapshot = snapshot.clone();
        st.refreshed = true;
        Ok(snapshot)
    }

    /// Return whether [`Self::refresh`] has completed at least once.
    pub fn is_refreshed(&self) -> bool {
        self.state
            .lock()
            .expect("seen-state lock poisoned")
            .refreshed
    }

    /// Return a copy of the currently tracked `chunk_id -> first_seen_secs` map.
    pub fn seen_map(&self) -> BTreeMap<u128, u64> {
        self.state
            .lock()
            .expect("seen-state lock poisoned")
            .seen
            .clone()
    }
}

impl<B: PoolChunkBackend> ChunkInventory for SnodeChunkInventory<'_, B> {
    fn list_chunks_with_age(&self) -> Vec<(u128, u64)> {
        let st = self.state.lock().expect("seen-state lock poisoned");
        assert!(
            st.refreshed,
            "SnodeChunkInventory::refresh() must be called before list_chunks_with_age()"
        );
        st.snapshot.clone()
    }

    fn delete_chunk(&self, chunk_id: u128) -> Result<(), String> {
        self.backend.delete_chunk(chunk_id)?;
        let mut st = self.state.lock().expect("seen-state lock poisoned");
        let mut next_seen = st.seen.clone();
        next_seen.remove(&chunk_id);
        persist_seen_state(&self.seen_state_path, &next_seen)?;
        st.seen = next_seen;
        st.snapshot.retain(|(cid, _)| *cid != chunk_id);
        Ok(())
    }
}

/// Global outbox-barrier and timestamp context guarding orphan chunk GC.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutboxBarrier {
    /// True only when all global outbox consumers have caught up to their producers.
    pub global_outbox_caught_up: bool,
    /// Evaluation timestamp in milliseconds for `TempPinTable` expiry checks.
    pub now_ms: u64,
}

impl OutboxBarrier {
    /// Construct a new barrier state.
    pub fn new(global_outbox_caught_up: bool, now_ms: u64) -> Self {
        Self {
            global_outbox_caught_up,
            now_ms,
        }
    }

    /// Convenience constructor representing a caught-up global outbox barrier.
    pub fn caught_up(now_ms: u64) -> Self {
        Self::new(true, now_ms)
    }

    /// Convenience constructor representing a lagging global outbox barrier.
    pub fn lagging(now_ms: u64) -> Self {
        Self::new(false, now_ms)
    }
}

fn read_cf_live_entries(
    store: &dyn ClusterMetaStore,
    manifest: &LsmManifest,
    cf_id: u32,
) -> Result<BTreeMap<Vec<u8>, Vec<u8>>, String> {
    let mut out = BTreeMap::new();
    let Some(levels) = manifest.cf_levels(cf_id) else {
        return Ok(out);
    };
    // Iterate oldest level -> newest L0; LsmManifest stores L0 oldest-first
    // (ascending sst_id), so forward iteration within each level ensures
    // newer puts and tombstones overwrite older ones.
    for level in levels.iter().rev() {
        for sst in level {
            let cid = sst.chunk_id_128();
            let bytes = store
                .get_chunk(cid)?
                .ok_or_else(|| format!("missing shard 0 SST chunk {cid:#x}"))?;
            for (k, v) in read_sst_entries(&bytes)? {
                match v {
                    ValueEntry::Put(val) => {
                        out.insert(k, val);
                    }
                    ValueEntry::Tombstone => {
                        out.remove(&k);
                    }
                }
            }
        }
    }
    Ok(out)
}

fn validate_shard_log_manifest(
    store: &dyn ClusterMetaStore,
    shard_id: u64,
    lm_chunk_id: u128,
    validated: &mut BTreeSet<u128>,
    referenced_chunks: &mut BTreeSet<u128>,
    metadata_incomplete: &mut bool,
    issues: &mut Vec<FsckIssue>,
) {
    if lm_chunk_id == 0 || !validated.insert(lm_chunk_id) {
        return;
    }
    referenced_chunks.insert(lm_chunk_id);
    match store.get_chunk(lm_chunk_id) {
        Ok(Some(bytes)) => match decode_manifest(&bytes) {
            Ok(lm) => {
                for seg in lm.segments {
                    if seg.chunk_id != 0 {
                        referenced_chunks.insert(seg.chunk_id);
                    }
                }
            }
            Err(err) => {
                *metadata_incomplete = true;
                issues.push(FsckIssue::CorruptManifestChunk {
                    shard_id,
                    chunk_id: lm_chunk_id,
                    err: format!("decode log manifest: {err}"),
                });
            }
        },
        Ok(None) => {
            *metadata_incomplete = true;
            issues.push(FsckIssue::MissingManifestChunk {
                shard_id,
                chunk_id: lm_chunk_id,
            });
        }
        Err(err) => {
            *metadata_incomplete = true;
            issues.push(FsckIssue::CorruptManifestChunk {
                shard_id,
                chunk_id: lm_chunk_id,
                err,
            });
        }
    }
}

/// Inspect a binary `Shard 0` `LsmManifest` tablet for `CF_SHARDS`, `CF_SHARED_SST_REFS`,
/// and `CF_LOG_MANIFESTS` references so GC never relies solely on an in-memory `ShardZero`.
fn parse_binary_root_manifest(
    store: &dyn ClusterMetaStore,
    manifest: &LsmManifest,
    referenced_chunks: &mut BTreeSet<u128>,
    snapshot_shared_refs: &mut BTreeSet<u128>,
    persisted_shard_manifests: &mut BTreeSet<(u64, u128)>,
    persisted_log_manifests: &mut BTreeSet<(u64, u128)>,
) -> Result<(), String> {
    // Collect all SST chunks referenced by the Shard 0 manifest itself.
    for sst in manifest.iter_all_ssts() {
        referenced_chunks.insert(sst.chunk_id_128());
    }

    // CF 2: sys_shards.
    for val in read_cf_live_entries(store, manifest, CF_SHARDS)?.into_values() {
        let rec = decode_shard_record(&val)?;
        if rec.log_manifest_chunk_id != 0 {
            referenced_chunks.insert(rec.log_manifest_chunk_id);
            persisted_log_manifests.insert((rec.shard_id, rec.log_manifest_chunk_id));
        }
        if rec.manifest_chunk_id != 0 {
            referenced_chunks.insert(rec.manifest_chunk_id);
            persisted_shard_manifests.insert((rec.shard_id, rec.manifest_chunk_id));
        }
    }

    // CF 3: sys_shared_sst_refs.
    for val in read_cf_live_entries(store, manifest, CF_SHARED_SST_REFS)?.into_values() {
        let rec = decode_shared_sst_ref_record(&val)?;
        if rec.ref_count > 0 {
            snapshot_shared_refs.insert(rec.chunk_id);
            referenced_chunks.insert(rec.chunk_id);
        }
    }

    // CF 5: log_manifests.
    for val in read_cf_live_entries(store, manifest, CF_LOG_MANIFESTS)?.into_values() {
        let rec = decode_log_manifest_pointer(&val)?;
        if rec.chunk_id != 0 {
            referenced_chunks.insert(rec.chunk_id);
            persisted_log_manifests.insert((rec.shard_id, rec.chunk_id));
        }
    }

    Ok(())
}

/// Read-only cluster audit covering metadata, shard range coverage, manifests,
/// SST chunks, shared refcounts, outbox watermarks, and optional orphan detection.
///
/// This function never deletes chunks from storage. Passing `gc_orphans = true`
/// panics immediately; use [`gc_orphans_with_barrier`] to reap orphan chunks.
pub fn audit_cluster(
    store: &dyn ClusterMetaStore,
    shard_zero: &ShardZero,
    outbox_watermarks: &[(u64, u64, u64)],
    inventory: Option<&dyn ChunkInventory>,
    gc_orphans: bool,
    min_age_secs: u64,
) -> FsckReport {
    assert!(
        !gc_orphans,
        "audit_cluster is strictly read-only; use gc_orphans_with_barrier to reap orphan chunks"
    );
    audit_cluster_internal(
        store,
        shard_zero,
        outbox_watermarks,
        inventory,
        false,
        min_age_secs,
        None,
    )
}

/// Audit cluster metadata and reap unreferenced orphan chunks ONLY when every
/// [`TempPinTable::can_gc_target`] precondition holds:
/// - `ref_count == 0` in `ShardZero::shared_ref_count`
/// - no unexpired pin exists in `pin_table` at `barrier.now_ms`
/// - `barrier.global_outbox_caught_up` is `true`
/// - chunk age is at least `min_age_secs`
/// - root metadata and all shard manifests loaded cleanly.
pub fn gc_orphans_with_barrier(
    store: &dyn ClusterMetaStore,
    shard_zero: &ShardZero,
    outbox_watermarks: &[(u64, u64, u64)],
    inventory: &dyn ChunkInventory,
    pin_table: &TempPinTable,
    barrier: &OutboxBarrier,
    min_age_secs: u64,
) -> FsckReport {
    audit_cluster_internal(
        store,
        shard_zero,
        outbox_watermarks,
        Some(inventory),
        true,
        min_age_secs,
        Some((pin_table, barrier)),
    )
}

fn audit_cluster_internal(
    store: &dyn ClusterMetaStore,
    shard_zero: &ShardZero,
    outbox_watermarks: &[(u64, u64, u64)],
    inventory: Option<&dyn ChunkInventory>,
    gc_orphans: bool,
    min_age_secs: u64,
    gc_guard: Option<(&TempPinTable, &OutboxBarrier)>,
) -> FsckReport {
    let mut report = FsckReport::default();
    let mut referenced_chunks: BTreeSet<u128> = BTreeSet::new();
    let mut snapshot_shared_refs: BTreeSet<u128> = BTreeSet::new();
    let mut persisted_shard_manifests: BTreeSet<(u64, u128)> = BTreeSet::new();
    let mut persisted_log_manifests: BTreeSet<(u64, u128)> = BTreeSet::new();
    let mut decoded_manifests: BTreeSet<u128> = BTreeSet::new();
    let mut validated_log_manifests: BTreeSet<u128> = BTreeSet::new();
    let mut metadata_incomplete = false;

    // 1. Validate Shard 0 binary `MZR2` root metadata pointer, `LsmManifest`, and `LogManifest`.
    match store.get_root_meta_pointer() {
        Err(err) => {
            metadata_incomplete = true;
            report.issues.push(FsckIssue::CorruptRootMeta { err });
        }
        Ok(None) => {
            metadata_incomplete = true;
            report.issues.push(FsckIssue::MissingRootMetaPointer);
        }
        Ok(Some(ptr_bytes)) => match RootMetaPointer::decode(&ptr_bytes) {
            Err(err) => {
                metadata_incomplete = true;
                report.issues.push(FsckIssue::CorruptRootMeta { err });
            }
            Ok(ptr) => {
                // Verify paired `morze-log` binary manifest chunk is present and non-empty.
                match store.get_chunk(ptr.log_manifest_chunk_id) {
                    Err(err) => {
                        metadata_incomplete = true;
                        report.issues.push(FsckIssue::CorruptRootMeta { err });
                    }
                    Ok(None) => {
                        metadata_incomplete = true;
                        report.issues.push(FsckIssue::CorruptRootMeta {
                            err: format!(
                                "root meta log manifest chunk {:#x} not found",
                                ptr.log_manifest_chunk_id
                            ),
                        });
                    }
                    Ok(Some(lm_bytes)) if lm_bytes.is_empty() => {
                        metadata_incomplete = true;
                        report.issues.push(FsckIssue::CorruptRootMeta {
                            err: format!(
                                "root meta log manifest chunk {:#x} is empty",
                                ptr.log_manifest_chunk_id
                            ),
                        });
                    }
                    Ok(Some(lm_bytes)) => match decode_manifest(&lm_bytes) {
                        Ok(lm) => {
                            referenced_chunks.insert(ptr.log_manifest_chunk_id);
                            for seg in lm.segments {
                                if seg.chunk_id != 0 {
                                    referenced_chunks.insert(seg.chunk_id);
                                }
                            }
                        }
                        Err(err) => {
                            metadata_incomplete = true;
                            report.issues.push(FsckIssue::CorruptRootMeta {
                                err: format!(
                                    "decode root meta log manifest chunk {:#x}: {err}",
                                    ptr.log_manifest_chunk_id
                                ),
                            });
                        }
                    },
                }

                // Decode and validate the binary `LsmManifest` chunk and its CF SSTs.
                match store.get_chunk(ptr.manifest_chunk_id) {
                    Err(err) => {
                        metadata_incomplete = true;
                        report.issues.push(FsckIssue::CorruptRootMeta { err });
                    }
                    Ok(None) => {
                        metadata_incomplete = true;
                        report.issues.push(FsckIssue::CorruptRootMeta {
                            err: format!(
                                "root meta manifest chunk {:#x} not found",
                                ptr.manifest_chunk_id
                            ),
                        });
                    }
                    Ok(Some(manifest_bytes)) => match LsmManifest::decode(&manifest_bytes) {
                        Err(err) => {
                            metadata_incomplete = true;
                            report.issues.push(FsckIssue::CorruptRootMeta {
                                err: format!("decode shard 0 LsmManifest: {err}"),
                            });
                        }
                        Ok(manifest) => {
                            referenced_chunks.insert(ptr.manifest_chunk_id);
                            if let Err(err) = parse_binary_root_manifest(
                                store,
                                &manifest,
                                &mut referenced_chunks,
                                &mut snapshot_shared_refs,
                                &mut persisted_shard_manifests,
                                &mut persisted_log_manifests,
                            ) {
                                metadata_incomplete = true;
                                report.issues.push(FsckIssue::CorruptRootMeta { err });
                            }
                        }
                    },
                }
            }
        },
    }

    // 2. Gather active user shards (protecting Shard 0 and draining shard chunks from GC).
    let log_store = shard_zero.log_manifest_store();
    let mut by_group: BTreeMap<u64, Vec<ShardRecord>> = BTreeMap::new();
    let mut active_shards: Vec<ShardRecord> = Vec::new();
    for shard_id in shard_zero.all_shard_ids() {
        let Some(rec) = shard_zero.get_shard(shard_id) else {
            continue;
        };
        if shard_id == 0 || rec.state == "draining" || rec.state == "split" {
            if rec.log_manifest_chunk_id != 0 {
                validate_shard_log_manifest(
                    store,
                    rec.shard_id,
                    rec.log_manifest_chunk_id,
                    &mut validated_log_manifests,
                    &mut referenced_chunks,
                    &mut metadata_incomplete,
                    &mut report.issues,
                );
            }
            if let Some(lm_ptr) = log_store.get(shard_id) {
                if lm_ptr.chunk_id != 0 {
                    validate_shard_log_manifest(
                        store,
                        shard_id,
                        lm_ptr.chunk_id,
                        &mut validated_log_manifests,
                        &mut referenced_chunks,
                        &mut metadata_incomplete,
                        &mut report.issues,
                    );
                }
            }
            if rec.manifest_chunk_id != 0 {
                referenced_chunks.insert(rec.manifest_chunk_id);
                decoded_manifests.insert(rec.manifest_chunk_id);
                match store.get_chunk(rec.manifest_chunk_id) {
                    Ok(Some(bytes)) => match LsmManifest::decode(&bytes) {
                        Ok(manifest) => {
                            for sst in manifest.iter_all_ssts() {
                                referenced_chunks.insert(sst.chunk_id_128());
                            }
                        }
                        Err(err) => {
                            metadata_incomplete = true;
                            report.issues.push(FsckIssue::CorruptManifestChunk {
                                shard_id: rec.shard_id,
                                chunk_id: rec.manifest_chunk_id,
                                err: err.to_string(),
                            });
                        }
                    },
                    Ok(None) => {
                        metadata_incomplete = true;
                        report.issues.push(FsckIssue::MissingManifestChunk {
                            shard_id: rec.shard_id,
                            chunk_id: rec.manifest_chunk_id,
                        });
                    }
                    Err(err) => {
                        metadata_incomplete = true;
                        report.issues.push(FsckIssue::CorruptManifestChunk {
                            shard_id: rec.shard_id,
                            chunk_id: rec.manifest_chunk_id,
                            err,
                        });
                    }
                }
            }
            continue;
        }
        if rec.log_manifest_chunk_id != 0 {
            validate_shard_log_manifest(
                store,
                rec.shard_id,
                rec.log_manifest_chunk_id,
                &mut validated_log_manifests,
                &mut referenced_chunks,
                &mut metadata_incomplete,
                &mut report.issues,
            );
        }
        if let Some(lm_ptr) = log_store.get(shard_id) {
            if lm_ptr.chunk_id != 0 {
                validate_shard_log_manifest(
                    store,
                    shard_id,
                    lm_ptr.chunk_id,
                    &mut validated_log_manifests,
                    &mut referenced_chunks,
                    &mut metadata_incomplete,
                    &mut report.issues,
                );
            }
        }
        by_group
            .entry(rec.group_id)
            .or_default()
            .push(rec.clone());
        active_shards.push(rec);
    }
    report.checked_shards = active_shards.len();

    // 3. Check contiguous non-overlapping [low_key, high_key) coverage per group_id.
    for (group_id, mut shards) in by_group {
        shards.sort_by(|a, b| a.low_key.cmp(&b.low_key).then(a.shard_id.cmp(&b.shard_id)));
        if let Some(first) = shards.first() {
            if !first.low_key.is_empty() {
                report.issues.push(FsckIssue::ShardRangeGap {
                    group_id,
                    boundary: "-inf".to_string(),
                    shard_id: first.shard_id,
                    actual_key: first.low_key.clone(),
                });
            }
        }
        if let Some(last) = shards.last() {
            if !last.high_key.is_empty() {
                report.issues.push(FsckIssue::ShardRangeGap {
                    group_id,
                    boundary: "+inf".to_string(),
                    shard_id: last.shard_id,
                    actual_key: last.high_key.clone(),
                });
            }
        }
        for pair in shards.windows(2) {
            let prev = &pair[0];
            let curr = &pair[1];
            if prev.high_key.is_empty() || curr.low_key < prev.high_key {
                report.issues.push(FsckIssue::OverlappingShards {
                    group_id,
                    shard_a: prev.shard_id,
                    shard_b: curr.shard_id,
                });
            } else if curr.low_key > prev.high_key {
                report.issues.push(FsckIssue::GapBetweenShards {
                    group_id,
                    expected_low: prev.high_key.clone(),
                    actual_low: curr.low_key.clone(),
                });
            }
        }
    }

    // 4. Decode every live LsmManifest chunk and check referenced SST chunks.
    let mut actual_shared_counts: BTreeMap<u128, u64> = BTreeMap::new();
    for rec in &active_shards {
        if rec.manifest_chunk_id == 0 {
            continue;
        }
        referenced_chunks.insert(rec.manifest_chunk_id);
        decoded_manifests.insert(rec.manifest_chunk_id);
        let bytes = match store.get_chunk(rec.manifest_chunk_id) {
            Err(err) => {
                metadata_incomplete = true;
                report.issues.push(FsckIssue::CorruptManifestChunk {
                    shard_id: rec.shard_id,
                    chunk_id: rec.manifest_chunk_id,
                    err,
                });
                continue;
            }
            Ok(None) => {
                metadata_incomplete = true;
                report.issues.push(FsckIssue::MissingManifestChunk {
                    shard_id: rec.shard_id,
                    chunk_id: rec.manifest_chunk_id,
                });
                continue;
            }
            Ok(Some(b)) => b,
        };

        let manifest = match LsmManifest::decode(&bytes) {
            Ok(m) => m,
            Err(err) => {
                metadata_incomplete = true;
                report.issues.push(FsckIssue::CorruptManifestChunk {
                    shard_id: rec.shard_id,
                    chunk_id: rec.manifest_chunk_id,
                    err: err.to_string(),
                });
                continue;
            }
        };

        let mut seen_shared_in_shard: BTreeSet<u128> = BTreeSet::new();
        for sst in manifest.iter_all_ssts() {
            report.checked_ssts += 1;
            let cid = sst.chunk_id_128();
            referenced_chunks.insert(cid);
            match store.get_chunk(cid) {
                Ok(Some(_)) => {}
                Ok(None) => {
                    report.issues.push(FsckIssue::MissingSstChunk {
                        shard_id: rec.shard_id,
                        sst_id: sst.sst_id,
                        chunk_id: cid,
                    });
                }
                Err(err) => {
                    report.issues.push(FsckIssue::SstReadError {
                        shard_id: rec.shard_id,
                        sst_id: sst.sst_id,
                        chunk_id: cid,
                        err,
                    });
                }
            }
            if sst.shared {
                seen_shared_in_shard.insert(cid);
            }
        }

        for cid in seen_shared_in_shard {
            *actual_shared_counts.entry(cid).or_insert(0) += 1;
        }
    }

    // 4b. Protect SST/WAL chunks referenced by sys_shards and log_manifests in the persisted
    // root snapshot even if the caller passed a stale or empty in-memory ShardZero.
    for (shard_id, lm_chunk_id) in persisted_log_manifests {
        validate_shard_log_manifest(
            store,
            shard_id,
            lm_chunk_id,
            &mut validated_log_manifests,
            &mut referenced_chunks,
            &mut metadata_incomplete,
            &mut report.issues,
        );
    }
    for (shard_id, manifest_chunk_id) in persisted_shard_manifests {
        if decoded_manifests.contains(&manifest_chunk_id) {
            continue;
        }
        decoded_manifests.insert(manifest_chunk_id);
        referenced_chunks.insert(manifest_chunk_id);
        match store.get_chunk(manifest_chunk_id) {
            Ok(Some(bytes)) => match LsmManifest::decode(&bytes) {
                Ok(manifest) => {
                    for sst in manifest.iter_all_ssts() {
                        referenced_chunks.insert(sst.chunk_id_128());
                    }
                }
                Err(err) => {
                    metadata_incomplete = true;
                    report.issues.push(FsckIssue::CorruptManifestChunk {
                        shard_id,
                        chunk_id: manifest_chunk_id,
                        err: err.to_string(),
                    });
                }
            },
            Ok(None) => {
                metadata_incomplete = true;
                report.issues.push(FsckIssue::MissingManifestChunk {
                    shard_id,
                    chunk_id: manifest_chunk_id,
                });
            }
            Err(err) => {
                metadata_incomplete = true;
                report.issues.push(FsckIssue::CorruptManifestChunk {
                    shard_id,
                    chunk_id: manifest_chunk_id,
                    err,
                });
            }
        }
    }

    // 5. Compare actual active manifest shared references against sys_shared_sst_refs.
    let mut all_shared_ids: BTreeSet<u128> = actual_shared_counts.keys().copied().collect();
    all_shared_ids.extend(snapshot_shared_refs.iter().copied());
    for cid in all_shared_ids {
        let recorded = shard_zero.shared_ref_count(cid);
        let actual = actual_shared_counts.get(&cid).copied().unwrap_or(0);
        if recorded != actual {
            report.issues.push(FsckIssue::SharedRefCountMismatch {
                chunk_id: cid,
                recorded,
                actual,
            });
        }
    }

    // 6. Verify outbox watermark records do not exceed max_committed_seq.
    for &(source_shard_id, watermark, max_committed_seq) in outbox_watermarks {
        if watermark > max_committed_seq {
            metadata_incomplete = true;
            report.issues.push(FsckIssue::WatermarkRegression {
                source_shard_id,
                watermark,
                max_committed_seq,
            });
        }
    }

    // 7. Scan storage inventory for unreferenced orphans and optionally reap old ones.
    // Never delete chunks if root metadata or any shard manifest failed to load/decode.
    if let Some((_, barrier)) = gc_guard {
        if barrier.now_ms == u64::MAX {
            metadata_incomplete = true;
            report.issues.push(FsckIssue::InvalidBarrierTimestamp {
                now_ms: barrier.now_ms,
            });
        }
    }
    if let Some(inv) = inventory {
        for (chunk_id, age_secs) in inv.list_chunks_with_age() {
            // Persisted `TempPinTable` (`MTP2`) metadata chunks use top nibble `0x4`
            // and must never be reaped as orphans.
            if (chunk_id >> 124) == 0x4 {
                continue;
            }
            if !referenced_chunks.contains(&chunk_id) {
                let guard_allows = match gc_guard {
                    None => true,
                    Some((pin_table, barrier)) => {
                        let ref_count = shard_zero.shared_ref_count(chunk_id);
                        pin_table.can_gc_target(
                            &chunk_id.to_le_bytes(),
                            ref_count,
                            barrier.now_ms,
                            barrier.global_outbox_caught_up,
                        )
                    }
                };
                if age_secs >= min_age_secs {
                    if gc_orphans && !metadata_incomplete && guard_allows {
                        match inv.delete_chunk(chunk_id) {
                            Ok(()) => report.reaped_orphans += 1,
                            Err(err) => {
                                report
                                    .issues
                                    .push(FsckIssue::OrphanChunk { chunk_id, age_secs });
                                report
                                    .issues
                                    .push(FsckIssue::DeleteChunkError { chunk_id, err });
                            }
                        }
                    } else {
                        report
                            .issues
                            .push(FsckIssue::OrphanChunk { chunk_id, age_secs });
                    }
                }
            }
        }
    }

    report
}
