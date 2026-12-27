//! Deterministic in-memory [`DbFsBackend`] with CoW extent-refcounted reflinks,
//! TTL/epoch-fenced leases, and fault-injection hooks for tests.

#![allow(clippy::disallowed_types)]

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use crate::backend::{CasOutcome, DbFsBackend, DbStorageError, LeaseFence, LeaseInfo};

struct MemExtent {
    data: Vec<u8>,
    ref_count: u64,
}

#[derive(Default)]
struct MemFile {
    extent_ids: Vec<u64>,
    sealed: bool,
}

struct MemState {
    dirs: BTreeSet<String>,
    dir_pools: HashMap<String, u32>,
    files: HashMap<String, MemFile>,
    extents: HashMap<u64, MemExtent>,
    next_extent_id: u64,
    kv: BTreeMap<String, Vec<u8>>,
    leases: BTreeMap<String, LeaseInfo>,
}

impl Default for MemState {
    fn default() -> Self {
        let mut dirs = BTreeSet::new();
        dirs.insert("/".to_string());
        Self {
            dirs,
            dir_pools: HashMap::new(),
            files: HashMap::new(),
            extents: HashMap::new(),
            next_extent_id: 1,
            kv: BTreeMap::new(),
            leases: BTreeMap::new(),
        }
    }
}

impl MemState {
    fn alloc_extent(&mut self, data: Vec<u8>) -> u64 {
        let id = self.next_extent_id;
        self.next_extent_id = self.next_extent_id.wrapping_add(1).max(1);
        self.extents.insert(id, MemExtent { data, ref_count: 1 });
        id
    }

    fn release_extents(&mut self, ids: Vec<u64>) {
        for id in ids {
            let remove = match self.extents.get_mut(&id) {
                Some(ext) => {
                    ext.ref_count = ext.ref_count.saturating_sub(1);
                    ext.ref_count == 0
                }
                None => false,
            };
            if remove {
                self.extents.remove(&id);
            }
        }
    }

    fn read_file_bytes(&self, path: &str) -> Result<Vec<u8>, DbStorageError> {
        let file = self
            .files
            .get(path)
            .ok_or_else(|| DbStorageError::NotFound(path.to_string()))?;
        let mut out = Vec::new();
        for &id in &file.extent_ids {
            let ext = self
                .extents
                .get(&id)
                .ok_or_else(|| DbStorageError::Corrupt(format!("missing extent {id} for {path}")))?;
            out.extend_from_slice(&ext.data);
        }
        Ok(out)
    }

    fn ensure_parent_exists(&self, path: &str) -> Result<(), DbStorageError> {
        let parent = parent_dir(path)?;
        if !self.dirs.contains(parent) {
            return Err(DbStorageError::NotFound(format!(
                "parent directory missing: {parent}"
            )));
        }
        Ok(())
    }

    fn apply_cas(
        &mut self,
        key: &str,
        expected_value: Option<&[u8]>,
        new_value: &[u8],
        required_lease: Option<&LeaseFence>,
    ) -> CasOutcome {
        if let Some(fence) = required_lease {
            let now = crate::backend::now_ms();
            let valid = self.leases.get(&fence.lease_key).is_some_and(|l| {
                l.owner == Some(fence.expected_owner)
                    && l.lease_epoch == fence.expected_epoch
                    && l.lease_until_ms > now
            });
            if !valid {
                return CasOutcome::Rejected;
            }
        }
        let actual = self.kv.get(key).map(|v| v.as_slice());
        if actual != expected_value {
            return CasOutcome::Rejected;
        }
        self.kv.insert(key.to_string(), new_value.to_vec());
        CasOutcome::Committed
    }
}

fn norm_path(path: &str) -> Result<String, DbStorageError> {
    if !path.starts_with('/') {
        return Err(DbStorageError::InvalidArgument(format!(
            "path must start with '/': {path}"
        )));
    }
    if path == "/" {
        return Ok("/".to_string());
    }
    let parts: Vec<&str> = path.split('/').filter(|p| !p.is_empty()).collect();
    if parts.iter().any(|p| *p == "." || *p == "..") {
        return Err(DbStorageError::InvalidArgument(format!(
            "path must not contain '.' or '..' segments: {path}"
        )));
    }
    if parts.is_empty() {
        Ok("/".to_string())
    } else {
        Ok(format!("/{}", parts.join("/")))
    }
}

fn parent_dir(path: &str) -> Result<&str, DbStorageError> {
    let idx = path
        .rfind('/')
        .ok_or_else(|| DbStorageError::InvalidArgument(format!("invalid path: {path}")))?;
    if idx == 0 {
        Ok("/")
    } else {
        Ok(&path[..idx])
    }
}

type PutHook = Arc<dyn Fn(&str) + Send + Sync>;

/// Thread-safe in-memory filesystem and `cnode` mock for unit/integration tests.
#[derive(Clone, Default)]
pub struct InMemoryFsBackend {
    state: Arc<Mutex<MemState>>,
    fail_cas_ambiguous_after_apply: Arc<AtomicBool>,
    fail_cas_ambiguous_without_apply: Arc<AtomicBool>,
    fail_cas_rejected: Arc<AtomicBool>,
    fail_kv_get: Arc<AtomicBool>,
    fail_read: Arc<AtomicBool>,
    fail_append: Arc<AtomicBool>,
    fail_unlink: Arc<AtomicBool>,
    fail_reflink: Arc<AtomicBool>,
    fail_put: Arc<AtomicBool>,
    put_hook: Arc<Mutex<Option<PutHook>>>,
    cas_hook: Arc<Mutex<Option<PutHook>>>,
}

impl InMemoryFsBackend {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn fail_next_cas_ambiguous_after_apply(&self) {
        self.fail_cas_ambiguous_after_apply
            .store(true, Ordering::Release);
    }

    pub fn fail_next_cas_ambiguous_without_apply(&self) {
        self.fail_cas_ambiguous_without_apply
            .store(true, Ordering::Release);
    }

    pub fn fail_next_cas_rejected(&self) {
        self.fail_cas_rejected.store(true, Ordering::Release);
    }

    pub fn fail_next_kv_get(&self) {
        self.fail_kv_get.store(true, Ordering::Release);
    }

    pub fn fail_next_read(&self) {
        self.fail_read.store(true, Ordering::Release);
    }

    pub fn fail_next_append(&self) {
        self.fail_append.store(true, Ordering::Release);
    }

    pub fn fail_next_unlink(&self) {
        self.fail_unlink.store(true, Ordering::Release);
    }

    pub fn fail_next_reflink(&self) {
        self.fail_reflink.store(true, Ordering::Release);
    }

    pub fn fail_next_put(&self) {
        self.fail_put.store(true, Ordering::Release);
    }

    /// Install an optional hook invoked during `put_file` outside the state lock.
    pub fn set_put_hook(&self, hook: Option<PutHook>) {
        if let Ok(mut g) = self.put_hook.lock() {
            *g = hook;
        }
    }

    /// Install an optional hook invoked during `kv_cas` outside the state lock.
    pub fn set_cas_hook(&self, hook: Option<PutHook>) {
        if let Ok(mut g) = self.cas_hook.lock() {
            *g = hook;
        }
    }

    /// Return the configured storage `pool_id` for directory `path`.
    pub fn dir_pool(&self, path: &str) -> Option<u32> {
        let p = norm_path(path).ok()?;
        let guard = self.state.lock().ok()?;
        guard.dir_pools.get(&p).copied()
    }

    /// Return the number of live underlying data extents (to verify zero-copy reflinks).
    pub fn live_extent_count(&self) -> usize {
        self.state.lock().map(|g| g.extents.len()).unwrap_or(0)
    }

    /// Return the refcount for every extent backing `path`.
    pub fn file_extent_refcounts(&self, path: &str) -> Option<Vec<u64>> {
        let p = norm_path(path).ok()?;
        let guard = self.state.lock().ok()?;
        let file = guard.files.get(&p)?;
        Some(
            file.extent_ids
                .iter()
                .filter_map(|id| guard.extents.get(id).map(|e| e.ref_count))
                .collect(),
        )
    }

    /// Return the number of sealed extents backing `path`.
    pub fn file_extent_count(&self, path: &str) -> Option<usize> {
        let p = norm_path(path).ok()?;
        let guard = self.state.lock().ok()?;
        guard.files.get(&p).map(|f| f.extent_ids.len())
    }

    /// Return whether `path` currently exists as a file.
    pub fn file_exists(&self, path: &str) -> bool {
        let Ok(p) = norm_path(path) else {
            return false;
        };
        self.state
            .lock()
            .map(|g| g.files.contains_key(&p))
            .unwrap_or(false)
    }

    /// Force-expire a lease entry at `now_ms` without waiting for real time.
    pub fn expire_lease_for_test(&self, key: &str, now_ms: u64) {
        if let Ok(mut guard) = self.state.lock() {
            if let Some(rec) = guard.leases.get_mut(key) {
                if rec.lease_until_ms <= now_ms {
                    rec.owner = None;
                }
            }
        }
    }

    fn lock_state(&self) -> Result<std::sync::MutexGuard<'_, MemState>, DbStorageError> {
        self.state
            .lock()
            .map_err(|_| DbStorageError::Io("in-memory backend lock poisoned".to_string()))
    }
}

impl DbFsBackend for InMemoryFsBackend {
    fn mkdir_p(&self, path: &str) -> Result<(), DbStorageError> {
        let p = norm_path(path)?;
        if p == "/" {
            return Ok(());
        }
        let mut st = self.lock_state()?;
        let mut cur = String::new();
        for part in p.split('/').filter(|s| !s.is_empty()) {
            cur.push('/');
            cur.push_str(part);
            if st.files.contains_key(&cur) {
                return Err(DbStorageError::AlreadyExists(format!(
                    "path component is a file: {cur}"
                )));
            }
            st.dirs.insert(cur.clone());
        }
        Ok(())
    }

    fn put_file(&self, path: &str, data: &[u8]) -> Result<(), DbStorageError> {
        if self.fail_put.swap(false, Ordering::AcqRel) {
            return Err(DbStorageError::Io("injected put failure".to_string()));
        }
        let p = norm_path(path)?;
        let hook = self.put_hook.lock().ok().and_then(|g| g.clone());
        if let Some(h) = hook {
            h(&p);
        }
        let mut st = self.lock_state()?;
        st.ensure_parent_exists(&p)?;
        if st.dirs.contains(&p) {
            return Err(DbStorageError::AlreadyExists(format!(
                "path is a directory: {p}"
            )));
        }
        let old = st.files.remove(&p);
        if let Some(old_file) = old {
            st.release_extents(old_file.extent_ids);
        }
        let mut extent_ids = Vec::new();
        if !data.is_empty() {
            extent_ids.push(st.alloc_extent(data.to_vec()));
        }
        st.files.insert(
            p,
            MemFile {
                extent_ids,
                sealed: false,
            },
        );
        Ok(())
    }

    fn append_file(&self, path: &str, data: &[u8]) -> Result<(), DbStorageError> {
        if self.fail_append.swap(false, Ordering::AcqRel) {
            return Err(DbStorageError::Io("injected append failure".to_string()));
        }
        if data.is_empty() {
            return Ok(());
        }
        let p = norm_path(path)?;
        let mut st = self.lock_state()?;
        st.ensure_parent_exists(&p)?;
        if st.dirs.contains(&p) {
            return Err(DbStorageError::AlreadyExists(format!(
                "path is a directory: {p}"
            )));
        }
        if st.files.get(&p).is_some_and(|f| f.sealed) {
            return Err(DbStorageError::LeaseLost(format!("file is sealed: {p}")));
        }
        let ext_id = st.alloc_extent(data.to_vec());
        let file = st.files.entry(p).or_default();
        file.extent_ids.push(ext_id);
        Ok(())
    }

    fn seal_file(&self, path: &str) -> Result<(), DbStorageError> {
        let p = norm_path(path)?;
        let mut st = self.lock_state()?;
        let file = st
            .files
            .get_mut(&p)
            .ok_or_else(|| DbStorageError::NotFound(p))?;
        file.sealed = true;
        Ok(())
    }

    fn read_file(&self, path: &str) -> Result<Vec<u8>, DbStorageError> {
        if self.fail_read.swap(false, Ordering::AcqRel) {
            return Err(DbStorageError::Io("injected read failure".to_string()));
        }
        let p = norm_path(path)?;
        let st = self.lock_state()?;
        st.read_file_bytes(&p)
    }

    fn read_range(&self, path: &str, offset: u64, len: usize) -> Result<Vec<u8>, DbStorageError> {
        if self.fail_read.swap(false, Ordering::AcqRel) {
            return Err(DbStorageError::Io("injected read failure".to_string()));
        }
        let p = norm_path(path)?;
        let st = self.lock_state()?;
        let data = st.read_file_bytes(&p)?;
        let start = usize::try_from(offset)
            .map_err(|_| DbStorageError::InvalidArgument("range offset overflow".to_string()))?;
        if start >= data.len() || len == 0 {
            return Ok(Vec::new());
        }
        let end = start.saturating_add(len).min(data.len());
        Ok(data[start..end].to_vec())
    }

    fn readdir_names(&self, path: &str) -> Result<Vec<String>, DbStorageError> {
        let dir = norm_path(path)?;
        let st = self.lock_state()?;
        if !st.dirs.contains(&dir) {
            return Err(DbStorageError::NotFound(dir));
        }
        let prefix = if dir == "/" {
            "/".to_string()
        } else {
            format!("{dir}/")
        };
        let mut names = BTreeSet::new();
        for p in st.dirs.iter().chain(st.files.keys()) {
            if let Some(rest) = p.strip_prefix(&prefix) {
                if !rest.is_empty() && !rest.contains('/') {
                    names.insert(rest.to_string());
                }
            }
        }
        Ok(names.into_iter().collect())
    }

    fn reflink(&self, src: &str, dst: &str) -> Result<(), DbStorageError> {
        if self.fail_reflink.swap(false, Ordering::AcqRel) {
            return Err(DbStorageError::Io("injected reflink failure".to_string()));
        }
        let src_p = norm_path(src)?;
        let dst_p = norm_path(dst)?;
        let mut st = self.lock_state()?;
        st.ensure_parent_exists(&dst_p)?;
        if st.dirs.contains(&dst_p) || st.files.contains_key(&dst_p) {
            return Err(DbStorageError::AlreadyExists(dst_p));
        }
        let src_extents = st
            .files
            .get(&src_p)
            .ok_or_else(|| DbStorageError::NotFound(src_p))?
            .extent_ids
            .clone();
        for &id in &src_extents {
            if let Some(ext) = st.extents.get_mut(&id) {
                ext.ref_count = ext.ref_count.saturating_add(1);
            }
        }
        st.files.insert(
            dst_p,
            MemFile {
                extent_ids: src_extents,
                sealed: false,
            },
        );
        Ok(())
    }

    fn unlink_and_gc(&self, path: &str) -> Result<(), DbStorageError> {
        if self.fail_unlink.swap(false, Ordering::AcqRel) {
            return Err(DbStorageError::Io("injected unlink failure".to_string()));
        }
        let p = norm_path(path)?;
        let mut st = self.lock_state()?;
        let file = st
            .files
            .remove(&p)
            .ok_or_else(|| DbStorageError::NotFound(p))?;
        st.release_extents(file.extent_ids);
        Ok(())
    }

    fn set_dir_pool(&self, path: &str, pool_id: u32) -> Result<(), DbStorageError> {
        let p = norm_path(path)?;
        let mut st = self.lock_state()?;
        if !st.dirs.contains(&p) {
            return Err(DbStorageError::NotFound(p));
        }
        st.dir_pools.insert(p, pool_id);
        Ok(())
    }

    fn kv_get(&self, key: &str) -> Result<Option<Vec<u8>>, DbStorageError> {
        if self.fail_kv_get.swap(false, Ordering::AcqRel) {
            return Err(DbStorageError::Io("injected kv_get failure".to_string()));
        }
        let st = self.lock_state()?;
        Ok(st.kv.get(key).cloned())
    }

    fn kv_cas(
        &self,
        key: &str,
        expected_value: Option<&[u8]>,
        new_value: &[u8],
        required_lease: Option<&LeaseFence>,
    ) -> CasOutcome {
        if self.fail_cas_rejected.swap(false, Ordering::AcqRel) {
            return CasOutcome::Rejected;
        }
        if self
            .fail_cas_ambiguous_without_apply
            .swap(false, Ordering::AcqRel)
        {
            return CasOutcome::Ambiguous("injected ambiguous CAS before apply".to_string());
        }
        let ambig_after = self
            .fail_cas_ambiguous_after_apply
            .swap(false, Ordering::AcqRel);
        let outcome = {
            let mut st = match self.lock_state() {
                Ok(g) => g,
                Err(e) => return CasOutcome::Ambiguous(e.to_string()),
            };
            st.apply_cas(key, expected_value, new_value, required_lease)
        };
        let hook = self.cas_hook.lock().ok().and_then(|g| g.clone());
        if let Some(h) = hook {
            h(key);
        }
        if ambig_after && outcome == CasOutcome::Committed {
            return CasOutcome::Ambiguous("injected ambiguous CAS after apply".to_string());
        }
        outcome
    }

    fn acquire_lease(
        &self,
        key: &str,
        owner: u64,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<LeaseInfo, DbStorageError> {
        if ttl_ms == 0 {
            return Err(DbStorageError::InvalidArgument(
                "lease ttl_ms must be > 0".to_string(),
            ));
        }
        let until = now_ms.saturating_add(ttl_ms);
        let mut st = self.lock_state()?;
        if let Some(rec) = st.leases.get_mut(key) {
            if let Some(holder) = rec.owner {
                if rec.lease_until_ms > now_ms {
                    if holder == owner {
                        rec.lease_until_ms = rec.lease_until_ms.max(until);
                        return Ok(rec.clone());
                    }
                    return Err(DbStorageError::LeaseLost(format!(
                        "lease '{key}' held by node {holder} until {}",
                        rec.lease_until_ms
                    )));
                }
            }
            rec.lease_epoch = rec.lease_epoch.saturating_add(1);
            rec.owner = Some(owner);
            rec.lease_until_ms = until;
            return Ok(rec.clone());
        }
        let info = LeaseInfo {
            key: key.to_string(),
            owner: Some(owner),
            lease_epoch: 1,
            lease_until_ms: until,
        };
        st.leases.insert(key.to_string(), info.clone());
        Ok(info)
    }

    fn renew_lease(
        &self,
        key: &str,
        owner: u64,
        expected_epoch: u64,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<LeaseInfo, DbStorageError> {
        if ttl_ms == 0 {
            return Err(DbStorageError::InvalidArgument(
                "lease ttl_ms must be > 0".to_string(),
            ));
        }
        let until = now_ms.saturating_add(ttl_ms);
        let mut st = self.lock_state()?;
        let Some(rec) = st.leases.get_mut(key) else {
            return Err(DbStorageError::LeaseLost(format!("lease '{key}' missing")));
        };
        if rec.owner != Some(owner) || rec.lease_epoch != expected_epoch {
            return Err(DbStorageError::LeaseLost(format!(
                "lease '{key}' mismatch: owner={:?} epoch={}, expected owner={owner} epoch={expected_epoch}",
                rec.owner, rec.lease_epoch
            )));
        }
        if rec.lease_until_ms <= now_ms {
            rec.owner = None;
            return Err(DbStorageError::LeaseLost(format!(
                "lease '{key}' expired at {} (now {now_ms})",
                rec.lease_until_ms
            )));
        }
        rec.lease_until_ms = rec.lease_until_ms.max(until);
        Ok(rec.clone())
    }

    fn release_lease(
        &self,
        key: &str,
        owner: u64,
        expected_epoch: u64,
    ) -> Result<(), DbStorageError> {
        let mut st = self.lock_state()?;
        if let Some(rec) = st.leases.get_mut(key) {
            if rec.owner == Some(owner) && rec.lease_epoch == expected_epoch {
                rec.owner = None;
                rec.lease_until_ms = 0;
            }
        }
        Ok(())
    }

    fn list_leases(&self, prefix: &str, now_ms: u64) -> Result<Vec<LeaseInfo>, DbStorageError> {
        let st = self.lock_state()?;
        let mut out = Vec::new();
        for (k, rec) in &st.leases {
            if k.starts_with(prefix) {
                let mut item = rec.clone();
                if item.lease_until_ms <= now_ms {
                    item.owner = None;
                }
                out.push(item);
            }
        }
        Ok(out)
    }
}
