//! Lightweight DB-level metadata `fsck` over [`DbFsBackend`].
//!
//! Validates `ShardZero` root pointer/snapshot integrity, monotonic IDs,
//! non-overlapping active shard ranges per table group, active shard `cnode`
//! manifest pointers, CRC32-valid LFS manifests, referenced SST existence,
//! and `SYS_META_CF_ID` outbox watermark consistency.
//!
//! Fails closed on unreadable `cnode`/`lfs` state. Underlying LFS chunk and
//! extent integrity is checked separately by `morze-ctl fs fsck`.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io;
use std::path::Path;
use std::sync::Arc;

use morze_lsm::{LsmConfig, LsmEngine, LsmManifest, SstFooter, SST_FOOTER_SIZE};
use morzedb_dbnode::lane::OUTBOX_WM_KEY_PREFIX;
use morzedb_dbnode::{
    root_meta_key, shard0_snapshot_path, shard_manifest_path, shard_manifest_ptr_key,
    shard_manifests_dir, shard_sst_dir, shard_sst_path, temp_pins_path, DbFsBackend,
    DbStorageError, RootMetaPointer, ShardManifestFile, ShardManifestPtr, ShardRecord,
    ShardSstStore, ShardZeroSnapshot, SstFileId, TempPinTable, SYS_META_CF_ID,
};
use morzedb_turso_lsm::drive_cursor_batch_forward_with_scratch;
use serde::{Deserialize, Serialize};

/// Operator reminder pointing to LFS-level chunk integrity checking.
pub const LFS_FSCK_NOTE: &str =
    "Run `morze-ctl fs fsck` to verify underlying LFS chunk and extent integrity.";

/// Severity classification for a metadata `fsck` finding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FsckSeverity {
    Error,
    Warning,
}

/// One metadata inconsistency detected by [`check_db_metadata`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FsckIssue {
    pub severity: FsckSeverity,
    pub scope: String,
    pub message: String,
}

/// Summary report returned by [`check_db_metadata`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FsckReport {
    pub tenant_id: String,
    pub root_snapshot_gen: u64,
    pub active_shards: usize,
    pub checked_manifests: usize,
    pub checked_ssts: usize,
    pub checked_outbox_watermarks: usize,
    pub issues: Vec<FsckIssue>,
    pub lfs_note: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub orphan_gc: Option<OrphanGcReport>,
}

impl FsckReport {
    /// Return `true` only when zero [`FsckSeverity::Error`] issues were found.
    pub fn is_ok(&self) -> bool {
        !self.issues.iter().any(|i| i.severity == FsckSeverity::Error)
    }

    /// Format a concise human-readable report.
    pub fn format_human(&self) -> String {
        let status = if self.is_ok() { "OK" } else { "FAILED" };
        let mut out = format!(
            "morzedb fsck {status} (tenant={}, snapshot_gen={}, active_shards={}, \
             manifests={}, ssts={}, outbox_watermarks={})\n",
            self.tenant_id,
            self.root_snapshot_gen,
            self.active_shards,
            self.checked_manifests,
            self.checked_ssts,
            self.checked_outbox_watermarks
        );
        for issue in &self.issues {
            let tag = match issue.severity {
                FsckSeverity::Error => "ERROR",
                FsckSeverity::Warning => "WARN",
            };
            out.push_str(&format!("  [{tag}] {}: {}\n", issue.scope, issue.message));
        }
        out.push_str(&format!("note: {}\n", self.lfs_note));
        out
    }
}

fn push_err(issues: &mut Vec<FsckIssue>, scope: impl Into<String>, message: impl Into<String>) {
    issues.push(FsckIssue {
        severity: FsckSeverity::Error,
        scope: scope.into(),
        message: message.into(),
    });
}

fn validate_shard0_invariants(snap: &ShardZeroSnapshot, issues: &mut Vec<FsckIssue>) {
    let mut group_ids = BTreeSet::new();
    let mut group_names = BTreeSet::new();
    let mut max_group_id = 0u64;
    for g in &snap.table_groups {
        if !group_ids.insert(g.group_id) {
            push_err(
                issues,
                format!("group:{}", g.group_id),
                "duplicate table group ID",
            );
        }
        let lower = g.group_name.to_ascii_lowercase();
        if !group_names.insert(lower) {
            push_err(
                issues,
                format!("group:{}", g.group_name),
                "duplicate table group name",
            );
        }
        max_group_id = max_group_id.max(g.group_id);
    }
    if snap.next_group_id <= max_group_id {
        push_err(
            issues,
            "shard0",
            format!(
                "non-monotonic next_group_id={} <= max group_id={max_group_id}",
                snap.next_group_id
            ),
        );
    }

    let mut shard_ids = BTreeSet::new();
    let mut max_shard_id = 0u64;
    let mut active_by_group: BTreeMap<u64, Vec<&ShardRecord>> = BTreeMap::new();
    for s in &snap.shards {
        if !shard_ids.insert(s.shard_id) {
            push_err(
                issues,
                format!("shard:{}", s.shard_id),
                "duplicate shard ID",
            );
        }
        max_shard_id = max_shard_id.max(s.shard_id);
        if s.state == "active" {
            if !group_ids.contains(&s.group_id) {
                push_err(
                    issues,
                    format!("shard:{}", s.shard_id),
                    format!("references missing table group_id={}", s.group_id),
                );
            }
            if !s.low_key.is_empty() && !s.high_key.is_empty() && s.low_key >= s.high_key {
                push_err(
                    issues,
                    format!("shard:{}", s.shard_id),
                    "inverted or empty key range (low_key >= high_key)",
                );
            }
            active_by_group.entry(s.group_id).or_default().push(s);
        }
    }
    if snap.next_shard_id <= max_shard_id {
        push_err(
            issues,
            "shard0",
            format!(
                "non-monotonic next_shard_id={} <= max shard_id={max_shard_id}",
                snap.next_shard_id
            ),
        );
    }

    let mut max_ddl_seq = 0u64;
    let mut ddl_seqs = BTreeSet::new();
    for d in &snap.ddl_history {
        if !ddl_seqs.insert(d.seq) {
            push_err(
                issues,
                format!("ddl:{}", d.seq),
                "duplicate DDL history sequence",
            );
        }
        max_ddl_seq = max_ddl_seq.max(d.seq);
    }
    if snap.next_ddl_seq <= max_ddl_seq {
        push_err(
            issues,
            "shard0",
            format!(
                "non-monotonic next_ddl_seq={} <= max ddl_seq={max_ddl_seq}",
                snap.next_ddl_seq
            ),
        );
    }

    // Check active shard range overlap within each table group.
    // Empty `low_key` denotes -inf; empty `high_key` denotes +inf.
    for (group_id, mut list) in active_by_group {
        list.sort_by(|a, b| {
            let ak = (!a.low_key.is_empty(), a.low_key.as_slice());
            let bk = (!b.low_key.is_empty(), b.low_key.as_slice());
            ak.cmp(&bk).then_with(|| a.shard_id.cmp(&b.shard_id))
        });
        for pair in list.windows(2) {
            let prev = pair[0];
            let curr = pair[1];
            let overlaps = if prev.high_key.is_empty() {
                true
            } else if curr.low_key.is_empty() {
                true
            } else {
                prev.high_key.as_slice() > curr.low_key.as_slice()
            };
            if overlaps {
                push_err(
                    issues,
                    format!("group:{group_id}"),
                    format!(
                        "overlapping active shard key ranges between shard {} and shard {}",
                        prev.shard_id, curr.shard_id
                    ),
                );
            }
        }
    }
}

fn check_outbox_watermarks(
    tenant_id: &str,
    shard_id: u64,
    manifest: LsmManifest,
    backend: Arc<dyn DbFsBackend>,
    issues: &mut Vec<FsckIssue>,
) -> usize {
    const PAGE_SIZE: usize = 1024;
    let has_sys_ssts = manifest
        .cf_levels(SYS_META_CF_ID)
        .is_some_and(|levels| levels.iter().any(|l| !l.is_empty()));
    if !has_sys_ssts {
        return 0;
    }
    let store = ShardSstStore::new(tenant_id, shard_id, backend);
    let mut cfg = LsmConfig::default();
    cfg.num_levels = manifest.levels.len().max(1);
    let mut engine = LsmEngine::open(cfg, manifest);

    let wm_klen = OUTBOX_WM_KEY_PREFIX.len() + 8;
    let mut checked = 0usize;
    let mut watermarks = BTreeMap::new();
    let mut max_applied: BTreeMap<u64, u64> = BTreeMap::new();
    let mut resume = Vec::new();
    let mut prev_resume = Vec::new();
    let mut page = Vec::with_capacity(PAGE_SIZE);

    loop {
        page.clear();
        prev_resume.clear();
        prev_resume.extend_from_slice(&resume);
        let exhausted = match drive_cursor_batch_forward_with_scratch(
            &mut engine,
            SYS_META_CF_ID,
            &[],
            PAGE_SIZE,
            &store,
            &mut resume,
            &mut page,
        ) {
            Ok(done) => done,
            Err(e) => {
                push_err(
                    issues,
                    format!("shard:{shard_id}:outbox"),
                    format!("failed to scan SYS_META_CF_ID: {e}"),
                );
                return checked;
            }
        };

        for (k, v) in page.drain(..) {
            if k.starts_with(OUTBOX_WM_KEY_PREFIX) {
                if k.len() != wm_klen || v.len() != 8 {
                    push_err(
                        issues,
                        format!("shard:{shard_id}:outbox"),
                        format!(
                            "malformed outbox watermark entry: key_len={} (expected {wm_klen}), val_len={} (expected 8)",
                            k.len(),
                            v.len()
                        ),
                    );
                    continue;
                }
                let src = u64::from_be_bytes([
                    k[wm_klen - 8],
                    k[wm_klen - 7],
                    k[wm_klen - 6],
                    k[wm_klen - 5],
                    k[wm_klen - 4],
                    k[wm_klen - 3],
                    k[wm_klen - 2],
                    k[wm_klen - 1],
                ]);
                let wm = u64::from_be_bytes([v[0], v[1], v[2], v[3], v[4], v[5], v[6], v[7]]);
                watermarks.insert(src, wm);
                checked += 1;
            } else {
                // Real dbnode layout: key = [source_shard_id: u64 BE][outbox_seq: u64 BE][target_hash...],
                // val = [delta: i64 LE][op_kind UTF-8...].
                if k.len() < 16 || v.len() < 8 {
                    push_err(
                        issues,
                        format!("shard:{shard_id}:outbox"),
                        format!(
                            "malformed SYS_META_CF_ID outbox row: key_len={} (min 16), val_len={} (min 8)",
                            k.len(),
                            v.len()
                        ),
                    );
                    continue;
                }
                let src = u64::from_be_bytes([k[0], k[1], k[2], k[3], k[4], k[5], k[6], k[7]]);
                let seq = u64::from_be_bytes([k[8], k[9], k[10], k[11], k[12], k[13], k[14], k[15]]);
                max_applied
                    .entry(src)
                    .and_modify(|cur| *cur = (*cur).max(seq))
                    .or_insert(seq);
            }
        }

        if exhausted {
            break;
        }
        if resume == prev_resume {
            push_err(
                issues,
                format!("shard:{shard_id}:outbox"),
                "SYS_META_CF_ID cursor did not advance with exhausted=false",
            );
            break;
        }
    }

    for (src, max_seq) in max_applied {
        if let Some(&wm) = watermarks.get(&src) {
            if max_seq > wm {
                push_err(
                    issues,
                    format!("shard:{shard_id}:outbox"),
                    format!(
                        "applied outbox row (source={src}, seq={max_seq}) exceeds watermark {wm}"
                    ),
                );
            }
        }
    }

    checked
}

/// Run lightweight DB-level metadata checks across `ShardZero`, active shard
/// `cnode` manifest pointers, LFS manifest files, referenced SSTs, and outbox
/// watermarks.
///
/// Fails closed (`Err`) if `cnode` or `lfs` metadata cannot be read.
pub fn check_db_metadata(
    backend: Arc<dyn DbFsBackend>,
    tenant_id: &str,
) -> Result<FsckReport, String> {
    let root_key = root_meta_key(tenant_id);
    let ptr_bytes = backend
        .kv_get(&root_key)
        .map_err(|e| format!("failed to read root pointer '{root_key}': {e}"))?
        .ok_or_else(|| format!("missing ShardZero root pointer '{root_key}'"))?;
    let root_ptr = RootMetaPointer::decode(&ptr_bytes)
        .map_err(|e| format!("corrupt ShardZero root pointer '{root_key}': {e}"))?;

    let snap_path = shard0_snapshot_path(tenant_id, root_ptr.snapshot_gen);
    let snap_bytes = backend
        .read_file(&snap_path)
        .map_err(|e| format!("failed to read ShardZero snapshot '{snap_path}': {e}"))?;
    let snap = ShardZeroSnapshot::decode(&snap_bytes)
        .map_err(|e| format!("corrupt ShardZero snapshot '{snap_path}': {e}"))?;

    let mut issues = Vec::new();
    if snap.snapshot_gen != root_ptr.snapshot_gen {
        push_err(
            &mut issues,
            "shard0",
            format!(
                "snapshot generation mismatch: root_ptr={}, snapshot={}",
                root_ptr.snapshot_gen, snap.snapshot_gen
            ),
        );
    }

    validate_shard0_invariants(&snap, &mut issues);

    let mut active_shards = 0usize;
    let mut checked_manifests = 0usize;
    let mut checked_ssts = 0usize;
    let mut checked_outbox_watermarks = 0usize;

    for shard in &snap.shards {
        if shard.state != "active" {
            continue;
        }
        active_shards += 1;
        let scope = format!("shard:{}", shard.shard_id);
        let ptr_key = shard_manifest_ptr_key(tenant_id, shard.shard_id);

        let ptr_opt = backend
            .kv_get(&ptr_key)
            .map_err(|e| format!("failed to read manifest pointer '{ptr_key}': {e}"))?;

        let Some(raw_ptr) = ptr_opt else {
            if shard.manifest_gen > 0 {
                push_err(
                    &mut issues,
                    &scope,
                    format!(
                        "missing cnode manifest_ptr '{ptr_key}' for shard with manifest_gen={}",
                        shard.manifest_gen
                    ),
                );
            } else {
                let mdir = shard_manifests_dir(tenant_id, shard.shard_id);
                match backend.readdir_names(&mdir) {
                    Ok(names) if !names.is_empty() => {
                        push_err(
                            &mut issues,
                            &scope,
                            format!(
                                "missing cnode manifest_ptr '{ptr_key}' but {mdir} contains {} manifest file(s)",
                                names.len()
                            ),
                        );
                    }
                    Ok(_) | Err(DbStorageError::NotFound(_)) => {}
                    Err(e) => {
                        return Err(format!("failed to read directory '{mdir}': {e}"));
                    }
                }
            }
            continue;
        };

        let ptr = match ShardManifestPtr::decode(&raw_ptr) {
            Ok(p) => p,
            Err(e) => {
                push_err(&mut issues, &scope, format!("corrupt manifest_ptr: {e}"));
                continue;
            }
        };
        if ptr.manifest_gen < shard.manifest_gen {
            push_err(
                &mut issues,
                &scope,
                format!(
                    "manifest_ptr gen {} regressed below ShardZero manifest_gen {}",
                    ptr.manifest_gen, shard.manifest_gen
                ),
            );
        }

        let mpath = shard_manifest_path(tenant_id, shard.shard_id, ptr.manifest_gen);
        let mbytes = match backend.read_file(&mpath) {
            Ok(b) => b,
            Err(DbStorageError::NotFound(msg)) => {
                push_err(
                    &mut issues,
                    &scope,
                    format!("manifest file '{mpath}' missing: {msg}"),
                );
                continue;
            }
            Err(e) => {
                return Err(format!("failed to read manifest '{mpath}': {e}"));
            }
        };

        let mfile = match ShardManifestFile::decode(&mbytes) {
            Ok(m) => m,
            Err(e) => {
                push_err(
                    &mut issues,
                    &scope,
                    format!("corrupt manifest '{mpath}': {e}"),
                );
                continue;
            }
        };
        checked_manifests += 1;

        if mfile.manifest_gen != ptr.manifest_gen
            || mfile.flushed_wal_seg != ptr.flushed_wal_seg
            || mfile.flushed_tx_seq != ptr.flushed_tx_seq
        {
            push_err(
                &mut issues,
                &scope,
                format!(
                    "manifest '{mpath}' header does not match cnode manifest_ptr"
                ),
            );
        }

        let lsm_manifest = match LsmManifest::decode(&mfile.lsm_manifest_bytes) {
            Ok(m) => m,
            Err(e) => {
                push_err(
                    &mut issues,
                    &scope,
                    format!("corrupt LSM manifest inside '{mpath}': {e}"),
                );
                continue;
            }
        };

        let mut all_ssts_ok = true;
        for sst in lsm_manifest.iter_all_ssts() {
            let fid = SstFileId::from_lo_hi(sst.chunk_id, sst.chunk_id_hi);
            let spath = shard_sst_path(tenant_id, shard.shard_id, fid);
            if sst.size_bytes < SST_FOOTER_SIZE as u64 {
                push_err(
                    &mut issues,
                    &scope,
                    format!(
                        "SST '{spath}' size_bytes={} smaller than footer size {SST_FOOTER_SIZE}",
                        sst.size_bytes
                    ),
                );
                all_ssts_ok = false;
                continue;
            }
            if sst.footer_off.saturating_add(SST_FOOTER_SIZE as u64) != sst.size_bytes {
                push_err(
                    &mut issues,
                    &scope,
                    format!(
                        "SST '{spath}' footer_off={} + {SST_FOOTER_SIZE} != size_bytes={}",
                        sst.footer_off, sst.size_bytes
                    ),
                );
                all_ssts_ok = false;
                continue;
            }
            match backend.read_range(&spath, sst.footer_off, SST_FOOTER_SIZE) {
                Ok(data) if data.len() == SST_FOOTER_SIZE => {
                    match SstFooter::decode(&data) {
                        Ok(footer) => {
                            let idx_end = footer.index_off.checked_add(footer.index_len as u64);
                            let bloom_end = footer.bloom_off.checked_add(footer.bloom_len as u64);
                            let bounds_ok = idx_end.is_some_and(|e| e <= sst.footer_off)
                                && bloom_end.is_some_and(|e| e <= sst.footer_off);
                            if !bounds_ok {
                                push_err(
                                    &mut issues,
                                    &scope,
                                    format!("SST '{spath}' footer section offsets exceed footer_off"),
                                );
                                all_ssts_ok = false;
                            }
                            checked_ssts += 1;
                        }
                        Err(e) => {
                            push_err(
                                &mut issues,
                                &scope,
                                format!("SST '{spath}' invalid footer: {e}"),
                            );
                            all_ssts_ok = false;
                        }
                    }
                }
                Ok(_) => {
                    push_err(
                        &mut issues,
                        &scope,
                        format!("SST '{spath}' appears truncated or empty"),
                    );
                    all_ssts_ok = false;
                }
                Err(DbStorageError::NotFound(_)) => {
                    push_err(
                        &mut issues,
                        &scope,
                        format!("missing referenced SST '{spath}'"),
                    );
                    all_ssts_ok = false;
                }
                Err(e) => {
                    return Err(format!("failed to read SST '{spath}': {e}"));
                }
            }
        }

        if all_ssts_ok {
            checked_outbox_watermarks += check_outbox_watermarks(
                tenant_id,
                shard.shard_id,
                lsm_manifest,
                Arc::clone(&backend),
                &mut issues,
            );
        }
    }

    Ok(FsckReport {
        tenant_id: tenant_id.to_string(),
        root_snapshot_gen: root_ptr.snapshot_gen,
        active_shards,
        checked_manifests,
        checked_ssts,
        checked_outbox_watermarks,
        issues,
        lfs_note: LFS_FSCK_NOTE.to_string(),
        orphan_gc: None,
    })
}

/// Persisted first-seen timestamps used by two-pass orphan GC so files created
/// by in-flight flushes are protected until they remain unreferenced for the
/// configured grace window.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrphanSeenState {
    pub first_seen_ms: BTreeMap<String, u64>,
}

impl OrphanSeenState {
    /// Load seen-state JSON from `path`. Returns an empty state if `path` does
    /// not yet exist.
    pub fn load_from_path(path: &Path) -> Result<Self, String> {
        let raw = match fs::read_to_string(path) {
            Ok(s) => s,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Self::default()),
            Err(e) => {
                return Err(format!(
                    "failed to read orphan seen-state '{}': {e}",
                    path.display()
                ));
            }
        };
        serde_json::from_str(&raw).map_err(|e| {
            format!(
                "failed to parse orphan seen-state '{}': {e}",
                path.display()
            )
        })
    }

    /// Persist seen-state JSON to `path`, creating parent directories if needed.
    pub fn save_to_path(&self, path: &Path) -> Result<(), String> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent).map_err(|e| {
                    format!(
                        "failed to create orphan seen-state directory '{}': {e}",
                        parent.display()
                    )
                })?;
            }
        }
        let text = serde_json::to_string_pretty(self)
            .map_err(|e| format!("failed to serialize orphan seen-state: {e}"))?;
        let tmp_path = path.with_extension("tmp");
        fs::write(&tmp_path, text).map_err(|e| {
            format!(
                "failed to write orphan seen-state temp file '{}': {e}",
                tmp_path.display()
            )
        })?;
        fs::rename(&tmp_path, path).map_err(|e| {
            let _ = fs::remove_file(&tmp_path);
            format!(
                "failed to replace orphan seen-state '{}': {e}",
                path.display()
            )
        })
    }
}

/// Summary report returned by [`gc_orphans`] and [`gc_orphans_with_seen_state`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrphanGcReport {
    pub tenant_id: String,
    pub scanned_files: usize,
    pub orphan_files: Vec<String>,
    pub pinned_skipped: Vec<String>,
    #[serde(default)]
    pub grace_skipped: Vec<String>,
    pub deleted_files: Vec<String>,
    pub apply: bool,
}

impl OrphanGcReport {
    /// Format a concise human-readable orphan GC summary.
    pub fn format_human(&self) -> String {
        let mode = if self.apply { "apply" } else { "dry-run" };
        let mut out = format!(
            "morzedb fsck gc-orphans ({mode}, tenant={}, scanned={}, orphans={}, pinned_skipped={}, grace_skipped={}, deleted={})\n",
            self.tenant_id,
            self.scanned_files,
            self.orphan_files.len(),
            self.pinned_skipped.len(),
            self.grace_skipped.len(),
            self.deleted_files.len()
        );
        for path in &self.orphan_files {
            out.push_str(&format!("  [ORPHAN] {path}\n"));
        }
        for path in &self.pinned_skipped {
            out.push_str(&format!("  [PINNED] {path}\n"));
        }
        for path in &self.grace_skipped {
            out.push_str(&format!("  [GRACE] {path}\n"));
        }
        for path in &self.deleted_files {
            out.push_str(&format!("  [DELETED] {path}\n"));
        }
        out
    }
}

struct OrphanGcRunner<'a> {
    live_paths: &'a BTreeSet<String>,
    pins: &'a TempPinTable,
    backend: &'a dyn DbFsBackend,
    seen: &'a mut OrphanSeenState,
    observed_orphans: BTreeSet<String>,
    now_ms: u64,
    grace_ms: u64,
    apply: bool,
    report: OrphanGcReport,
}

impl<'a> OrphanGcRunner<'a> {
    fn check_candidate(&mut self, full_path: String, name: &str) -> Result<(), DbStorageError> {
        self.report.scanned_files += 1;
        if self.live_paths.contains(&full_path) {
            return Ok(());
        }
        if self.pins.is_pinned(full_path.as_bytes(), self.now_ms)
            || self.pins.is_pinned(name.as_bytes(), self.now_ms)
        {
            self.report.pinned_skipped.push(full_path);
            return Ok(());
        }
        self.observed_orphans.insert(full_path.clone());
        let first = *self
            .seen
            .first_seen_ms
            .entry(full_path.clone())
            .or_insert(self.now_ms);
        self.report.orphan_files.push(full_path.clone());
        if self.apply {
            if self.grace_ms > 0 && self.now_ms.saturating_sub(first) < self.grace_ms {
                self.report.grace_skipped.push(full_path);
            } else {
                self.backend.unlink_and_gc(&full_path)?;
                self.report.deleted_files.push(full_path.clone());
                self.seen.first_seen_ms.remove(&full_path);
                self.observed_orphans.remove(&full_path);
            }
        }
        Ok(())
    }
}

/// Scan `ShardZero` snapshots, shard manifests, and SST directories for files
/// unreferenced by the live `ShardZero` snapshot and shard manifests,
/// respecting persisted [`TempPinTable`] entries and a two-pass grace window.
///
/// Fails closed if `ShardZero` root pointer, snapshot, any active shard
/// manifest pointer/file, or the persisted temp-pin table cannot be read or
/// decoded. When `apply` is `false`, only reports orphans without deleting.
pub fn gc_orphans_with_seen_state(
    tenant_id: &str,
    backend: &dyn DbFsBackend,
    now_ms: u64,
    apply: bool,
    seen: &mut OrphanSeenState,
    grace_ms: u64,
) -> Result<OrphanGcReport, DbStorageError> {
    let root_key = root_meta_key(tenant_id);
    let ptr_bytes = backend
        .kv_get(&root_key)?
        .ok_or_else(|| DbStorageError::NotFound(format!("ShardZero root pointer '{root_key}'")))?;
    let root_ptr = RootMetaPointer::decode(&ptr_bytes)?;

    let snap_path = shard0_snapshot_path(tenant_id, root_ptr.snapshot_gen);
    let snap_bytes = backend.read_file(&snap_path)?;
    let snap = ShardZeroSnapshot::decode(&snap_bytes)?;

    let mut live_paths = BTreeSet::new();
    live_paths.insert(snap_path);

    for s in &snap.shards {
        let ptr_key = shard_manifest_ptr_key(tenant_id, s.shard_id);
        let ptr_opt = backend.kv_get(&ptr_key)?;
        let Some(raw_ptr) = ptr_opt else {
            if s.state == "active" && s.manifest_gen > 0 {
                return Err(DbStorageError::Corrupt(format!(
                    "missing cnode manifest_ptr '{ptr_key}' for active shard {} with manifest_gen={}",
                    s.shard_id, s.manifest_gen
                )));
            }
            continue;
        };

        let ptr = ShardManifestPtr::decode(&raw_ptr)?;
        let mpath = shard_manifest_path(tenant_id, s.shard_id, ptr.manifest_gen);
        let mbytes = backend.read_file(&mpath)?;
        let mfile = ShardManifestFile::decode(&mbytes)?;
        let lsm_manifest = LsmManifest::decode(&mfile.lsm_manifest_bytes)
            .map_err(|e| DbStorageError::Corrupt(format!("corrupt LSM manifest '{mpath}': {e}")))?;

        live_paths.insert(mpath);
        for sst in lsm_manifest.iter_all_ssts() {
            let fid = SstFileId::from_lo_hi(sst.chunk_id, sst.chunk_id_hi);
            live_paths.insert(shard_sst_path(tenant_id, s.shard_id, fid));
        }
    }

    let pins_file = temp_pins_path(tenant_id);
    let pins = match backend.read_file(&pins_file) {
        Ok(raw) => TempPinTable::deserialize(&raw).map_err(DbStorageError::Corrupt)?,
        Err(DbStorageError::NotFound(_)) => TempPinTable::new(),
        Err(e) => return Err(e),
    };

    let mut runner = OrphanGcRunner {
        live_paths: &live_paths,
        pins: &pins,
        backend,
        seen,
        observed_orphans: BTreeSet::new(),
        now_ms,
        grace_ms,
        apply,
        report: OrphanGcReport {
            tenant_id: tenant_id.to_string(),
            scanned_files: 0,
            orphan_files: Vec::new(),
            pinned_skipped: Vec::new(),
            grace_skipped: Vec::new(),
            deleted_files: Vec::new(),
            apply,
        },
    };

    let snap_dir = morzedb_dbnode::shard0_snapshots_dir(tenant_id);
    match backend.readdir_names(&snap_dir) {
        Ok(names) => {
            for name in names {
                if !name.ends_with(".snap") {
                    continue;
                }
                let full_path = format!("{snap_dir}/{name}");
                runner.check_candidate(full_path, &name)?;
            }
        }
        Err(DbStorageError::NotFound(_)) => {}
        Err(e) => return Err(e),
    }

    for s in &snap.shards {
        let mdir = shard_manifests_dir(tenant_id, s.shard_id);
        match backend.readdir_names(&mdir) {
            Ok(names) => {
                for name in names {
                    if !name.ends_with(".manifest") {
                        continue;
                    }
                    let full_path = format!("{mdir}/{name}");
                    runner.check_candidate(full_path, &name)?;
                }
            }
            Err(DbStorageError::NotFound(_)) => {}
            Err(e) => return Err(e),
        }

        let sst_dir = shard_sst_dir(tenant_id, s.shard_id, 0);
        match backend.readdir_names(&sst_dir) {
            Ok(entries) => {
                for name in entries {
                    if name.ends_with(".sst") {
                        let full_path = format!("{sst_dir}/{name}");
                        runner.check_candidate(full_path, &name)?;
                    } else if let Some(rest) = name.strip_prefix('p') {
                        if rest.parse::<u32>().is_ok() {
                            let pool_dir = format!("{sst_dir}/{name}");
                            match backend.readdir_names(&pool_dir) {
                                Ok(pool_entries) => {
                                    for pname in pool_entries {
                                        if !pname.ends_with(".sst") {
                                            continue;
                                        }
                                        let full_path = format!("{pool_dir}/{pname}");
                                        runner.check_candidate(full_path, &pname)?;
                                    }
                                }
                                Err(DbStorageError::NotFound(_)) => {}
                                Err(e) => return Err(e),
                            }
                        }
                    }
                }
            }
            Err(DbStorageError::NotFound(_)) => {}
            Err(e) => return Err(e),
        }
    }

    let observed = runner.observed_orphans;
    runner
        .seen
        .first_seen_ms
        .retain(|path, _| observed.contains(path));

    let mut report = runner.report;
    report.orphan_files.sort();
    report.pinned_skipped.sort();
    report.grace_skipped.sort();
    report.deleted_files.sort();
    Ok(report)
}

/// Convenience single-pass wrapper around [`gc_orphans_with_seen_state`] with
/// `grace_ms = 0`.
pub fn gc_orphans(
    tenant_id: &str,
    backend: &dyn DbFsBackend,
    now_ms: u64,
    apply: bool,
) -> Result<OrphanGcReport, DbStorageError> {
    gc_orphans_with_seen_state(
        tenant_id,
        backend,
        now_ms,
        apply,
        &mut OrphanSeenState::default(),
        0,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use morze_lsm::SstMeta;
    use morzedb_dbnode::{CasOutcome, InMemoryFsBackend};

    #[test]
    fn gc_orphans_respects_live_refs_temp_pins_and_apply_flag() {
        let tenant = "gc-test";
        let backend = InMemoryFsBackend::new();
        let now_ms = 1_000;

        let live_fid = SstFileId::new(0, 1, 1).unwrap();
        let orphan_fid = SstFileId::new(0, 1, 2).unwrap();
        let pinned_fid = SstFileId::new(1, 1, 3).unwrap();

        let mut lsm = LsmManifest::new(1);
        lsm.levels[0].push(SstMeta {
            sst_id: 1,
            chunk_id: live_fid.chunk_lo(),
            level: 0,
            size_bytes: 128,
            min_key: b"a".to_vec(),
            max_key: b"z".to_vec(),
            num_entries: 1,
            footer_off: 64,
            index_off: 0,
            index_len: 32,
            bloom_off: 32,
            bloom_len: 32,
            chunk_id_hi: live_fid.chunk_hi(),
            clamp_low: None,
            clamp_high: None,
            shared: false,
            tombstone_count: 0,
            pool_id: 0,
        });
        let mfile = ShardManifestFile {
            manifest_gen: 2,
            flushed_wal_seg: 1,
            flushed_tx_seq: 10,
            lsm_manifest_bytes: lsm.encode(),
            catalog_bytes: Vec::new(),
        };
        let live_mpath = shard_manifest_path(tenant, 1, 2);
        let orphan_mpath = shard_manifest_path(tenant, 1, 1);
        let live_sst = shard_sst_path(tenant, 1, live_fid);
        let orphan_sst = shard_sst_path(tenant, 1, orphan_fid);
        let pinned_sst = shard_sst_path(tenant, 1, pinned_fid);

        backend
            .mkdir_p(&shard_manifests_dir(tenant, 1))
            .unwrap();
        backend
            .mkdir_p(&shard_sst_dir(tenant, 1, 0))
            .unwrap();
        backend
            .mkdir_p(&shard_sst_dir(tenant, 1, 1))
            .unwrap();
        backend
            .mkdir_p(&morzedb_dbnode::shard0_snapshots_dir(tenant))
            .unwrap();

        backend.put_file(&live_mpath, &mfile.encode().unwrap()).unwrap();
        backend.put_file(&orphan_mpath, b"stale").unwrap();
        backend.put_file(&live_sst, b"live").unwrap();
        backend.put_file(&orphan_sst, b"orphan").unwrap();
        backend.put_file(&pinned_sst, b"pinned").unwrap();

        let snap = ShardZeroSnapshot {
            snapshot_gen: 1,
            next_group_id: 2,
            next_shard_id: 2,
            next_ddl_seq: 1,
            latest_route_epoch: 1,
            table_groups: Vec::new(),
            shards: vec![ShardRecord {
                shard_id: 1,
                group_id: 1,
                low_key: Vec::new(),
                high_key: Vec::new(),
                owner_node_id: 1,
                owner_addr: String::new(),
                owner_lane: 0,
                host_lease_epoch: 1,
                manifest_gen: 2,
                route_epoch: 1,
                size_bytes: 128,
                state: "active".to_string(),
            }],
            ddl_history: Vec::new(),
        };
        let snap_path = shard0_snapshot_path(tenant, 1);
        let orphan_snap_path = shard0_snapshot_path(tenant, 0);
        backend.put_file(&snap_path, &snap.encode().unwrap()).unwrap();
        backend.put_file(&orphan_snap_path, b"stale-snap").unwrap();
        let root_ptr = RootMetaPointer {
            snapshot_gen: 1,
            leader_epoch: 1,
        };
        assert_eq!(
            backend.kv_cas(&root_meta_key(tenant), None, &root_ptr.encode(), None),
            CasOutcome::Committed
        );
        let mptr = ShardManifestPtr {
            manifest_gen: 2,
            flushed_wal_seg: 1,
            flushed_tx_seq: 10,
        };
        assert_eq!(
            backend.kv_cas(&shard_manifest_ptr_key(tenant, 1), None, &mptr.encode(), None),
            CasOutcome::Committed
        );

        // Pin the pool-1 orphan SST.
        let mut pins = TempPinTable::new();
        pins.pin(pinned_sst.as_bytes().to_vec(), 60_000, now_ms)
            .unwrap();
        let pins_path = temp_pins_path(tenant);
        if let Some(parent) = pins_path.rsplit_once('/').map(|(p, _)| p) {
            backend.mkdir_p(parent).unwrap();
        }
        backend
            .put_file(&pins_path, &pins.try_serialize().unwrap())
            .unwrap();

        let mut expected_orphans = vec![
            orphan_snap_path.clone(),
            orphan_mpath.clone(),
            orphan_sst.clone(),
        ];
        expected_orphans.sort();

        // Dry run reports orphans (including stale snapshot) and pinned skips without deleting.
        let dry = gc_orphans(tenant, &backend, now_ms, false).unwrap();
        assert_eq!(dry.scanned_files, 7);
        assert_eq!(dry.orphan_files, expected_orphans);
        assert_eq!(dry.pinned_skipped, vec![pinned_sst.clone()]);
        assert!(dry.grace_skipped.is_empty());
        assert!(dry.deleted_files.is_empty());
        assert!(backend.read_file(&orphan_snap_path).is_ok());
        assert!(backend.read_file(&orphan_sst).is_ok());
        assert!(backend.read_file(&orphan_mpath).is_ok());

        // Two-pass GC with grace window: pass 1 records first_seen_ms and skips deletion.
        let mut seen = OrphanSeenState::default();
        let pass1 =
            gc_orphans_with_seen_state(tenant, &backend, 1_000, true, &mut seen, 5_000).unwrap();
        assert_eq!(pass1.orphan_files, expected_orphans);
        assert_eq!(pass1.grace_skipped, expected_orphans);
        assert_eq!(pass1.pinned_skipped, vec![pinned_sst.clone()]);
        assert!(pass1.deleted_files.is_empty());
        assert_eq!(seen.first_seen_ms.len(), 3);
        assert!(backend.read_file(&orphan_snap_path).is_ok());
        assert!(backend.read_file(&orphan_sst).is_ok());
        assert!(backend.read_file(&orphan_mpath).is_ok());

        // Pass 2 at t=6000 (grace elapsed) deletes unpinned orphans while keeping pinned & live.
        let pass2 =
            gc_orphans_with_seen_state(tenant, &backend, 6_000, true, &mut seen, 5_000).unwrap();
        assert_eq!(pass2.deleted_files, expected_orphans);
        assert!(pass2.grace_skipped.is_empty());
        assert_eq!(pass2.pinned_skipped, vec![pinned_sst.clone()]);
        assert!(seen.first_seen_ms.is_empty());
        assert!(backend.read_file(&snap_path).is_ok());
        assert!(backend.read_file(&live_sst).is_ok());
        assert!(backend.read_file(&live_mpath).is_ok());
        assert!(backend.read_file(&pinned_sst).is_ok());
        assert!(matches!(
            backend.read_file(&orphan_snap_path),
            Err(DbStorageError::NotFound(_))
        ));
        assert!(matches!(
            backend.read_file(&orphan_sst),
            Err(DbStorageError::NotFound(_))
        ));
        assert!(matches!(
            backend.read_file(&orphan_mpath),
            Err(DbStorageError::NotFound(_))
        ));
    }
}
