//! `raft_engine::env::FileSystem` adapter backed by `morze` (`lfsnode` + `snode`)
//! via [`FsClientPool`].
//!
//! Because `raft-engine` 0.4.2 scans its configured local directory with
//! `std::fs::read_dir` during startup recovery, [`MorzeRaftFs`] maintains empty
//! (0-byte) stub marker files at the local paths while storing all Raft log data
//! in Morze LFS via direct `OP_POOL_APPEND` and `OP_POOL_GET_RANGE` RPCs.

use std::collections::HashSet;
use std::io::{Error as IoError, ErrorKind, Read, Result as IoResult, Seek, SeekFrom, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use cnode::map::{PoolId, ProtectionSpec};
use cnode::ChunkId;
use lfsnode::model::{AppendCommitMode, DirSettings, FsProtectionSpec, Inode};
use morze_fs_client::{AppendHandle, AppendOpts, FsClient, FsClientError, FsClientPool};
use raft_engine::env::{FileSystem, Handle, Permission, WriteExt};
use thiserror::Error;

/// Default LFS directory prefix under which `raft-engine` log files are stored.
pub const DEFAULT_ROOT_PREFIX: &str = "/tikv-raft";

static NEXT_TMP_SEQ: AtomicU64 = AtomicU64::new(1);

fn next_tmp_path(lfs_path: &str) -> String {
    let seq = NEXT_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    format!("{lfs_path}.tmp.{}.{seq}", std::process::id())
}

/// Clamp the size returned by `recover_unsealed_tail` to the committed,
/// extent-backed boundary so corrupt metadata, empty extents, or missing/
/// truncated unsealed tails never expose phantom bytes.
fn clamp_recovered_size(recovered_size: u64, inode: &Inode) -> u64 {
    let Some(last) = inode.extents.last() else {
        return 0;
    };
    let extent_end = last.file_offset.saturating_add(last.len);
    recovered_size.min(extent_end).min(inode.meta.size)
}

/// Default protection spec for Raft log chunks (`Replicate { n: 3, w: 2 }`).
pub fn default_protection() -> ProtectionSpec {
    ProtectionSpec::Replicate { n: 3, w: 2 }
}

/// Errors produced by [`MorzeRaftFs`] configuration or internal operations.
#[derive(Debug, Error)]
pub enum AdapterError {
    #[error("morze fs error: {0}")]
    Fs(#[from] FsClientError),
    #[error("io error: {0}")]
    Io(#[from] IoError),
}

fn to_io_err(e: FsClientError) -> IoError {
    match e {
        FsClientError::NotFound(msg) => IoError::new(ErrorKind::NotFound, msg),
        FsClientError::Io(io) => io,
        FsClientError::Timeout(ms) => {
            IoError::new(ErrorKind::TimedOut, format!("morze rpc timed out after {ms} ms"))
        }
        other => IoError::other(other.to_string()),
    }
}

fn normalize_prefix(prefix: &str) -> String {
    let trimmed = prefix.trim();
    if trimmed.is_empty() || trimmed == "/" {
        return "/".to_string();
    }
    let mut out = String::with_capacity(trimmed.len() + 1);
    if !trimmed.starts_with('/') {
        out.push('/');
    }
    out.push_str(trimmed.trim_end_matches('/'));
    out
}

fn fs_prot_to_snode(p: &FsProtectionSpec) -> ProtectionSpec {
    match p {
        FsProtectionSpec::Replicate { n, w } => ProtectionSpec::Replicate { n: *n, w: *w },
        FsProtectionSpec::Ec { k, m, stripe_unit } => ProtectionSpec::Ec {
            k: *k,
            m: *m,
            stripe_unit: *stripe_unit,
        },
        FsProtectionSpec::UniformLrc {
            k,
            l,
            g,
            stripe_unit,
        } => ProtectionSpec::UniformLrc {
            k: *k,
            l: *l,
            g: *g,
            stripe_unit: *stripe_unit,
        },
        FsProtectionSpec::Compose { tail, .. } => fs_prot_to_snode(tail),
    }
}

fn snode_prot_to_fs(p: &ProtectionSpec) -> FsProtectionSpec {
    match p {
        ProtectionSpec::Replicate { n, w } => FsProtectionSpec::Replicate { n: *n, w: *w },
        ProtectionSpec::Ec { k, m, stripe_unit } => FsProtectionSpec::Ec {
            k: *k,
            m: *m,
            stripe_unit: *stripe_unit,
        },
        ProtectionSpec::UniformLrc {
            k,
            l,
            g,
            stripe_unit,
        } => FsProtectionSpec::UniformLrc {
            k: *k,
            l: *l,
            g: *g,
            stripe_unit: *stripe_unit,
        },
    }
}

fn is_already_exists_err(e: &FsClientError) -> bool {
    match e {
        FsClientError::Rpc { code, .. } => *code == lfsnode::wire::CODE_ALREADY_EXISTS,
        FsClientError::Fs(message) => message.to_ascii_lowercase().contains("already exists"),
        _ => false,
    }
}

/// Morze-backed implementation of [`raft_engine::env::FileSystem`].
pub struct MorzeRaftFs {
    pool: Arc<FsClientPool>,
    root_prefix: String,
    protection: ProtectionSpec,
    commit_mode: AppendCommitMode,
    max_chunk_bytes: Option<u64>,
    known_dirs: Mutex<HashSet<String>>,
}

impl MorzeRaftFs {
    /// Create a new [`MorzeRaftFs`] using the default prefix (`/tikv-raft`),
    /// `ProtectionSpec::Replicate { n: 3, w: 2 }`, and
    /// [`AppendCommitMode::OnSealOrRollover`].
    pub fn new(pool: Arc<FsClientPool>) -> Self {
        Self::with_prefix(pool, DEFAULT_ROOT_PREFIX)
    }

    /// Create a new [`MorzeRaftFs`] with a custom LFS root prefix.
    pub fn with_prefix(pool: Arc<FsClientPool>, root_prefix: impl AsRef<str>) -> Self {
        Self {
            pool,
            root_prefix: normalize_prefix(root_prefix.as_ref()),
            protection: default_protection(),
            commit_mode: AppendCommitMode::OnSealOrRollover,
            max_chunk_bytes: None,
            known_dirs: Mutex::new(HashSet::new()),
        }
    }

    /// Override the chunk protection specification for newly created log files.
    pub fn with_protection(mut self, protection: ProtectionSpec) -> Self {
        self.protection = protection;
        self
    }

    /// Override the [`AppendCommitMode`] used by [`AppendHandle`].
    pub fn with_commit_mode(mut self, commit_mode: AppendCommitMode) -> Self {
        self.commit_mode = commit_mode;
        self
    }

    /// Override the maximum chunk size before rolling over to a new tail chunk.
    pub fn with_max_chunk_bytes(mut self, max_chunk_bytes: u64) -> Self {
        self.max_chunk_bytes = Some(max_chunk_bytes);
        self
    }

    /// Return the configured LFS root prefix.
    pub fn root_prefix(&self) -> &str {
        &self.root_prefix
    }

    /// Return a clone of the underlying [`FsClientPool`].
    pub fn pool(&self) -> Arc<FsClientPool> {
        Arc::clone(&self.pool)
    }

    /// Map a local `raft-engine` path into its deterministic LFS path under `root_prefix`.
    pub fn map_path(&self, path: &Path) -> String {
        let mut rel = Vec::new();
        for comp in path.components() {
            match comp {
                Component::Normal(os) => rel.push(os.to_string_lossy()),
                Component::ParentDir => {
                    rel.pop();
                }
                Component::RootDir | Component::CurDir | Component::Prefix(_) => {}
            }
        }
        let mut out = if self.root_prefix == "/" {
            String::new()
        } else {
            self.root_prefix.clone()
        };
        for seg in rel {
            out.push('/');
            out.push_str(&seg);
        }
        if out.is_empty() {
            "/".to_string()
        } else {
            out
        }
    }

    fn ensure_parent_dirs(&self, client: &mut FsClient, lfs_path: &str) -> IoResult<()> {
        let parent = match lfs_path.rfind('/') {
            Some(0) | None => return Ok(()),
            Some(idx) => &lfs_path[..idx],
        };
        {
            let known = self.known_dirs.lock().unwrap_or_else(|e| e.into_inner());
            if known.contains(parent) {
                return Ok(());
            }
        }

        let mut cur = String::new();
        for seg in parent.split('/').filter(|s| !s.is_empty()) {
            cur.push('/');
            cur.push_str(seg);
            let already_known = {
                let known = self.known_dirs.lock().unwrap_or_else(|e| e.into_inner());
                known.contains(&cur)
            };
            if already_known {
                continue;
            }
            match client.stat(&cur) {
                Ok(_) => {}
                Err(FsClientError::NotFound(_)) => {
                    let settings = DirSettings {
                        default_protection: Some(snode_prot_to_fs(&self.protection)),
                        commit_mode: Some(self.commit_mode),
                        ..Default::default()
                    };
                    match client.mkdir(&cur, Some(settings)) {
                        Ok(_) => {}
                        Err(ref e) if is_already_exists_err(e) => {}
                        Err(e) => return Err(to_io_err(e)),
                    }
                }
                Err(e) => return Err(to_io_err(e)),
            }
            let mut known = self.known_dirs.lock().unwrap_or_else(|e| e.into_inner());
            known.insert(cur.clone());
        }
        Ok(())
    }

    fn file_settings(&self) -> DirSettings {
        DirSettings {
            default_protection: Some(snode_prot_to_fs(&self.protection)),
            commit_mode: Some(self.commit_mode),
            ..Default::default()
        }
    }

    fn append_opts(&self) -> AppendOpts {
        AppendOpts {
            protection: Some(self.protection),
            commit_mode: Some(self.commit_mode),
            max_chunk_bytes: self.max_chunk_bytes,
        }
    }

    fn fsync_parent_dir(path: &Path) -> IoResult<()> {
        let dir = match path.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        let file = std::fs::File::open(dir)?;
        file.sync_all()
    }

    fn create_local_stub(path: &Path) -> IoResult<()> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        let _ = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(path)?;
        Self::fsync_parent_dir(path)?;
        Ok(())
    }

    /// Reconcile local stub files in `local_dir` against the LFS directory
    /// mapped by `self.map_path(local_dir)`: removes orphaned local stubs that
    /// no longer exist in LFS, creates missing local stubs for existing LFS
    /// files, and fsyncs the directory.
    ///
    /// Returns the number of orphaned local stubs removed.
    pub fn reconcile_stubs<P: AsRef<Path>>(&self, local_dir: P) -> IoResult<usize> {
        let local_dir = local_dir.as_ref();
        let mut client = self.pool.acquire().map_err(to_io_err)?;
        let mut removed = 0usize;
        match std::fs::read_dir(local_dir) {
            Ok(entries) => {
                for entry in entries {
                    let entry = entry?;
                    let path = entry.path();
                    if !path.is_file() {
                        continue;
                    }
                    let lfs_path = self.map_path(&path);
                    match client.stat(&lfs_path) {
                        Ok(_) => {}
                        Err(FsClientError::NotFound(_)) => {
                            match std::fs::remove_file(&path) {
                                Ok(()) => removed += 1,
                                Err(e) if e.kind() == ErrorKind::NotFound => {}
                                Err(e) => return Err(e),
                            }
                        }
                        Err(e) => return Err(to_io_err(e)),
                    }
                }
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }

        let lfs_dir = self.map_path(local_dir);
        let lfs_entries = match client.readdir(&lfs_dir) {
            Ok(list) => list,
            Err(FsClientError::NotFound(_)) => Vec::new(),
            Err(e) => return Err(to_io_err(e)),
        };
        let mut created = 0usize;
        let lfs_dir_trimmed = lfs_dir.trim_end_matches('/');
        for (name, _entry) in lfs_entries {
            if name.is_empty() || name == "." || name == ".." || name.contains('/') {
                continue;
            }
            let local_path = local_dir.join(&name);
            if local_path.exists() {
                continue;
            }
            let child_lfs_path = if lfs_dir_trimmed.is_empty() {
                format!("/{name}")
            } else {
                format!("{lfs_dir_trimmed}/{name}")
            };
            match client.stat(&child_lfs_path) {
                Ok(ino) if ino.kind == lfsnode::InodeKind::File => {
                    Self::create_local_stub(&local_path)?;
                    created += 1;
                }
                Ok(_) | Err(FsClientError::NotFound(_)) => {}
                Err(e) => return Err(to_io_err(e)),
            }
        }
        if removed > 0 || created > 0 {
            let dir = std::fs::File::open(local_dir)?;
            dir.sync_all()?;
        }
        Ok(removed)
    }

    fn create_empty_lfs_file(&self, client: &mut FsClient, lfs_path: &str) -> IoResult<()> {
        self.ensure_parent_dirs(client, lfs_path)?;
        match client.stat(lfs_path) {
            Ok(_) => {
                client.unlink_and_gc(lfs_path).map_err(to_io_err)?;
            }
            Err(FsClientError::NotFound(_)) => {}
            Err(e) => return Err(to_io_err(e)),
        }
        client
            .create(lfs_path, Some(self.file_settings()))
            .map_err(to_io_err)?;
        self.pool.invalidate(lfs_path);
        Ok(())
    }
}

#[derive(Clone, Copy, Debug)]
struct TailSnapshot {
    file_offset: u64,
    chunk_offset: u64,
    pool_id: PoolId,
    chunk_id: ChunkId,
    protection: ProtectionSpec,
}

impl TailSnapshot {
    fn from_handle(h: &AppendHandle) -> Self {
        Self {
            file_offset: h.file_offset,
            chunk_offset: h.chunk_offset,
            pool_id: h.pool_id,
            chunk_id: h.chunk_id,
            protection: h.protection,
        }
    }
}

/// Writer-only RPC state guarded by `io_lock`.
/// Strict lock order: `io_lock` (outer) -> `state` (inner). Never reverse.
struct WriterIo {
    pinned_client: Option<FsClient>,
    append_handle: Option<AppendHandle>,
}

/// In-memory file state guarded briefly by `state`.
/// Never held across any network RPC.
struct WriteState {
    pending: Vec<u8>,
    flushed_len: usize,
    generation: u64,
    tail: Option<TailSnapshot>,
}

/// File handle for a Raft log file stored in Morze LFS.
pub struct MorzeRaftHandle {
    pool: Arc<FsClientPool>,
    lfs_path: String,
    local_path: PathBuf,
    protection: ProtectionSpec,
    commit_mode: AppendCommitMode,
    max_chunk_bytes: Option<u64>,
    read_only: bool,
    logical_size: AtomicUsize,
    /// Serializes writers/truncates/syncs/rewrites. Readers never acquire this.
    io_lock: Mutex<WriterIo>,
    /// Read-only handle state lock; never held across network RPCs.
    state: Mutex<WriteState>,
}

impl Drop for MorzeRaftHandle {
    fn drop(&mut self) {
        if self.read_only {
            return;
        }
        let mut io = match self.io_lock.lock() {
            Ok(g) => g,
            Err(e) => e.into_inner(),
        };
        let WriterIo {
            pinned_client,
            append_handle,
        } = &mut *io;
        if let (Some(client), Some(handle)) = (pinned_client.as_mut(), append_handle.as_mut()) {
            if !handle.sealed && handle.chunk_offset > handle.committed_len {
                let _ = handle.flush_meta(client);
            }
        }
    }
}

impl MorzeRaftHandle {
    fn append_opts(&self) -> AppendOpts {
        AppendOpts {
            protection: Some(self.protection),
            commit_mode: Some(self.commit_mode),
            max_chunk_bytes: self.max_chunk_bytes,
        }
    }

    fn file_settings(&self) -> DirSettings {
        DirSettings {
            default_protection: Some(snode_prot_to_fs(&self.protection)),
            commit_mode: Some(self.commit_mode),
            ..Default::default()
        }
    }

    /// Return the mapped LFS path for this handle.
    pub fn lfs_path(&self) -> &str {
        &self.lfs_path
    }

    /// Return the local stub marker file path for this handle.
    pub fn local_path(&self) -> &Path {
        &self.local_path
    }

    fn ensure_pinned_client(&self, io: &mut WriterIo) -> IoResult<()> {
        if io.pinned_client.is_none() {
            let anchor = self
                .pool
                .with_client(|c| Ok(c.anchor().clone()))
                .map_err(to_io_err)?;
            let client = FsClient::from_anchor(&anchor).map_err(to_io_err)?;
            io.pinned_client = Some(client);
        }
        Ok(())
    }

    fn read_flushed_range_with_tail(
        &self,
        flushed_len: usize,
        tail: Option<TailSnapshot>,
        offset: usize,
        len: usize,
        pinned: Option<&mut FsClient>,
    ) -> IoResult<Vec<u8>> {
        if len == 0 || offset >= flushed_len {
            return Ok(Vec::new());
        }
        let end = offset.saturating_add(len).min(flushed_len);
        let Some(tail) = tail else {
            return self
                .pool
                .read_range_cached(&self.lfs_path, offset as u64, end - offset)
                .map_err(to_io_err);
        };
        let tail_start = tail.file_offset as usize;
        let tail_end = tail.file_offset.saturating_add(tail.chunk_offset) as usize;

        let mut out = Vec::with_capacity(end - offset);
        if offset < tail_start {
            let prefix_end = end.min(tail_start);
            let prefix_len = prefix_end - offset;
            let prefix = self
                .pool
                .read_range_cached(&self.lfs_path, offset as u64, prefix_len)
                .map_err(to_io_err)?;
            out.extend_from_slice(&prefix);
            if prefix.len() < prefix_len {
                return Ok(out);
            }
        }
        if end > tail_start && tail_end > tail_start {
            let req_start = offset.max(tail_start);
            let req_end = end.min(tail_end);
            if req_end > req_start {
                let chunk_off = (req_start - tail_start) as u64;
                let req_len = req_end - req_start;
                let req_len_u32 = u32::try_from(req_len).map_err(|_| {
                    IoError::new(
                        ErrorKind::InvalidInput,
                        format!("range read length {req_len} exceeds u32::MAX"),
                    )
                })?;
                let tail_bytes = match pinned {
                    Some(client) => client
                        .snode_mut()
                        .get_range_protected(
                            tail.pool_id,
                            tail.chunk_id,
                            chunk_off,
                            req_len_u32,
                            &tail.protection,
                        )
                        .map_err(|e| to_io_err(e.into()))?,
                    None => self
                        .pool
                        .with_client(|c| {
                            c.snode_mut()
                                .get_range_protected(
                                    tail.pool_id,
                                    tail.chunk_id,
                                    chunk_off,
                                    req_len_u32,
                                    &tail.protection,
                                )
                                .map_err(Into::into)
                        })
                        .map_err(to_io_err)?,
                };
                out.extend_from_slice(&tail_bytes[..tail_bytes.len().min(req_len)]);
            }
        }
        Ok(out)
    }

    fn rewrite_all(&self, io: &mut WriterIo, new_data: &[u8]) -> IoResult<()> {
        self.ensure_pinned_client(io)?;
        let client = io.pinned_client.as_mut().expect("pinned client set");
        let tmp_path = next_tmp_path(&self.lfs_path);

        let result = (|| -> IoResult<Option<AppendHandle>> {
            client
                .create(&tmp_path, Some(self.file_settings()))
                .map_err(to_io_err)?;
            let handle = if new_data.is_empty() {
                None
            } else {
                let mut h = client
                    .open_append(&tmp_path, self.append_opts())
                    .map_err(to_io_err)?;
                h.append(client, new_data).map_err(to_io_err)?;
                h.flush_meta(client).map_err(to_io_err)?;
                Some(h)
            };
            client
                .rename(&tmp_path, &self.lfs_path)
                .map_err(to_io_err)?;
            Ok(handle)
        })();

        let mut new_handle = match result {
            Ok(h) => h,
            Err(e) => {
                // Best-effort cleanup so failed rewrites leave no orphan temp
                // file and keep the original self.lfs_path intact.
                let _ = client.unlink_and_gc(&tmp_path);
                self.pool.invalidate(&tmp_path);
                return Err(e);
            }
        };

        if let Some(ref mut h) = new_handle {
            h.path = self.lfs_path.clone();
        }
        let tail = new_handle.as_ref().map(TailSnapshot::from_handle);
        io.append_handle = new_handle;
        {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            st.pending.clear();
            st.flushed_len = new_data.len();
            st.generation = st.generation.wrapping_add(1);
            st.tail = tail;
        }
        self.logical_size.store(new_data.len(), Ordering::Release);
        self.pool.invalidate(&self.lfs_path);
        self.pool.invalidate(&tmp_path);
        Ok(())
    }

    fn read_at(&self, offset: usize, buf: &mut [u8]) -> IoResult<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        // Snapshot metadata under `state`, release the lock for network I/O,
        // and retry cleanly if a concurrent rewrite bumped `generation`.
        const MAX_ATTEMPTS: usize = 3;
        for attempt in 0..MAX_ATTEMPTS {
            let (flushed_len, want_end, snap_gen, tail, pend_copy) = {
                let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                let flushed_len = st.flushed_len;
                let total_size = flushed_len + st.pending.len();
                if offset >= total_size {
                    return Ok(0);
                }
                let want_end = offset.saturating_add(buf.len()).min(total_size);
                if offset >= flushed_len {
                    // Pure in-memory read from pending tail; no RPC needed.
                    let pend_start = offset - flushed_len;
                    let pend_end = want_end - flushed_len;
                    let n = pend_end - pend_start;
                    buf[..n].copy_from_slice(&st.pending[pend_start..pend_end]);
                    return Ok(n);
                }
                let pend_copy = if want_end > flushed_len {
                    let pend_end = want_end - flushed_len;
                    st.pending[..pend_end].to_vec()
                } else {
                    Vec::new()
                };
                (flushed_len, want_end, st.generation, st.tail, pend_copy)
            };

            let lfs_end = want_end.min(flushed_len);
            let lfs_len = lfs_end - offset;
            let data = match self.read_flushed_range_with_tail(
                flushed_len,
                tail,
                offset,
                lfs_len,
                None,
            ) {
                Ok(d) => d,
                Err(e) => {
                    let cur_gen = self
                        .state
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .generation;
                    if cur_gen != snap_gen && attempt + 1 < MAX_ATTEMPTS {
                        self.pool.invalidate(&self.lfs_path);
                        continue;
                    }
                    return Err(e);
                }
            };

            let cur_gen = self
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .generation;
            if cur_gen != snap_gen {
                self.pool.invalidate(&self.lfs_path);
                continue;
            }

            let n = data.len().min(lfs_len);
            buf[..n].copy_from_slice(&data[..n]);
            let mut copied = n;
            if n < lfs_len {
                return Ok(copied);
            }
            if !pend_copy.is_empty() {
                let pend_n = pend_copy.len();
                buf[copied..copied + pend_n].copy_from_slice(&pend_copy);
                copied += pend_n;
            }
            return Ok(copied);
        }
        Err(IoError::new(
            ErrorKind::Interrupted,
            "concurrent log rewrite during read_at",
        ))
    }

    fn write_at(&self, offset: usize, buf: &[u8]) -> IoResult<usize> {
        if self.read_only {
            return Err(IoError::new(
                ErrorKind::PermissionDenied,
                "morze raft handle opened read-only",
            ));
        }
        if buf.is_empty() {
            return Ok(0);
        }
        let mut io = self.io_lock.lock().unwrap_or_else(|e| e.into_inner());
        let (flushed_len, cur_len, tail, pend_snapshot) = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let flushed_len = st.flushed_len;
            let cur_len = flushed_len + st.pending.len();
            if offset >= flushed_len {
                // Fast sequential/tail path: append or overwrite inside pending buffer.
                let rel = offset - flushed_len;
                let end_rel = rel + buf.len();
                if rel > st.pending.len() {
                    st.pending.resize(rel, 0);
                }
                if end_rel > st.pending.len() {
                    st.pending.resize(end_rel, 0);
                }
                st.pending[rel..end_rel].copy_from_slice(buf);
                let new_len = flushed_len + st.pending.len();
                self.logical_size.store(new_len, Ordering::Release);
                return Ok(buf.len());
            }
            (flushed_len, cur_len, st.tail, st.pending.clone())
        };

        // Non-sequential write overlapping already-flushed prefix: read existing
        // data with `state` unlocked, patch in memory, and atomically replace.
        let new_len = cur_len.max(offset + buf.len());
        let mut full = vec![0u8; new_len];
        if flushed_len > 0 {
            self.ensure_pinned_client(&mut io)?;
            let existing = self.read_flushed_range_with_tail(
                flushed_len,
                tail,
                0,
                flushed_len,
                io.pinned_client.as_mut(),
            )?;
            let copy_len = existing.len().min(flushed_len);
            full[..copy_len].copy_from_slice(&existing[..copy_len]);
        }
        if !pend_snapshot.is_empty() {
            full[flushed_len..cur_len].copy_from_slice(&pend_snapshot);
        }
        full[offset..offset + buf.len()].copy_from_slice(buf);
        self.rewrite_all(&mut io, &full)?;
        Ok(buf.len())
    }
}

impl Handle for MorzeRaftHandle {
    fn truncate(&self, offset: usize) -> IoResult<()> {
        if self.read_only {
            return Err(IoError::new(
                ErrorKind::PermissionDenied,
                "morze raft handle opened read-only",
            ));
        }
        let mut io = self.io_lock.lock().unwrap_or_else(|e| e.into_inner());
        let (flushed_len, tail) = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let flushed_len = st.flushed_len;
            let cur = flushed_len + st.pending.len();
            if offset == cur {
                return Ok(());
            }
            if offset > cur {
                st.pending.resize(offset - flushed_len, 0);
                self.logical_size.store(offset, Ordering::Release);
                return Ok(());
            }
            if offset >= flushed_len {
                st.pending.truncate(offset - flushed_len);
                self.logical_size.store(offset, Ordering::Release);
                return Ok(());
            }
            (flushed_len, st.tail)
        };

        // Truncate shrinks into already-flushed bytes: read prefix with `state`
        // unlocked, then atomically replace the LFS file.
        let prefix = if offset == 0 {
            Vec::new()
        } else {
            self.ensure_pinned_client(&mut io)?;
            self.read_flushed_range_with_tail(
                flushed_len,
                tail,
                0,
                offset,
                io.pinned_client.as_mut(),
            )?
        };
        if prefix.len() < offset {
            return Err(IoError::new(
                ErrorKind::UnexpectedEof,
                format!("short read during truncate: need {offset}, got {}", prefix.len()),
            ));
        }
        self.rewrite_all(&mut io, &prefix)
    }

    fn file_size(&self) -> IoResult<usize> {
        Ok(self.logical_size.load(Ordering::Acquire))
    }

    fn sync(&self) -> IoResult<()> {
        if self.read_only {
            return Ok(());
        }
        let mut io = self.io_lock.lock().unwrap_or_else(|e| e.into_inner());
        let pending = {
            let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if st.pending.is_empty() {
                return Ok(());
            }
            // Keep `st.pending` intact in `state` while the RPC is in flight so
            // concurrent readers still observe the exact bytes without blocking.
            st.pending.clone()
        };

        self.ensure_pinned_client(&mut io)?;
        let WriterIo {
            pinned_client,
            append_handle,
        } = &mut *io;
        let client = pinned_client.as_mut().expect("pinned client set");
        if append_handle.is_none() {
            let h = client
                .open_append(&self.lfs_path, self.append_opts())
                .map_err(to_io_err)?;
            *append_handle = Some(h);
        }
        let h = append_handle.as_mut().expect("append handle set");
        // 1-RTT fast path: append directly to snode quorum with zero
        // lfsnode flush_meta RPCs. Unsealed tail length is recovered via
        // seal_replicated on cold reopen.
        let res = h.append(client, &pending).map_err(to_io_err);
        let tail = Some(TailSnapshot::from_handle(h));
        if let Err(err) = res {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            st.tail = tail;
            return Err(err);
        }

        let new_flushed = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            st.pending.clear();
            st.flushed_len += pending.len();
            st.tail = tail;
            st.flushed_len
        };
        self.logical_size.store(new_flushed, Ordering::Release);
        Ok(())
    }
}

/// Random-access reader for [`MorzeRaftHandle`].
pub struct MorzeRaftReader {
    handle: Arc<MorzeRaftHandle>,
    offset: usize,
}

impl Read for MorzeRaftReader {
    fn read(&mut self, buf: &mut [u8]) -> IoResult<usize> {
        let n = self.handle.read_at(self.offset, buf)?;
        self.offset += n;
        Ok(n)
    }
}

impl Seek for MorzeRaftReader {
    fn seek(&mut self, pos: SeekFrom) -> IoResult<u64> {
        let next = match pos {
            SeekFrom::Start(off) => off as i128,
            SeekFrom::Current(delta) => self.offset as i128 + delta as i128,
            SeekFrom::End(delta) => self.handle.file_size()? as i128 + delta as i128,
        };
        if next < 0 {
            return Err(IoError::new(
                ErrorKind::InvalidInput,
                "seek to negative offset",
            ));
        }
        self.offset = next as usize;
        Ok(self.offset as u64)
    }
}

/// Append-oriented writer for [`MorzeRaftHandle`].
pub struct MorzeRaftWriter {
    handle: Arc<MorzeRaftHandle>,
    offset: usize,
}

impl Write for MorzeRaftWriter {
    fn write(&mut self, buf: &[u8]) -> IoResult<usize> {
        let n = self.handle.write_at(self.offset, buf)?;
        self.offset += n;
        Ok(n)
    }

    fn flush(&mut self) -> IoResult<()> {
        Ok(())
    }
}

impl Seek for MorzeRaftWriter {
    fn seek(&mut self, pos: SeekFrom) -> IoResult<u64> {
        let next = match pos {
            SeekFrom::Start(off) => off as i128,
            SeekFrom::Current(delta) => self.offset as i128 + delta as i128,
            SeekFrom::End(delta) => self.handle.file_size()? as i128 + delta as i128,
        };
        if next < 0 {
            return Err(IoError::new(
                ErrorKind::InvalidInput,
                "seek to negative offset",
            ));
        }
        self.offset = next as usize;
        Ok(self.offset as u64)
    }
}

impl WriteExt for MorzeRaftWriter {
    fn truncate(&mut self, offset: usize) -> IoResult<()> {
        self.handle.truncate(offset)?;
        self.offset = offset;
        Ok(())
    }

    fn allocate(&mut self, _offset: usize, _size: usize) -> IoResult<()> {
        // Morze chunks grow dynamically on append; no preallocation needed.
        Ok(())
    }
}

impl FileSystem for MorzeRaftFs {
    type Handle = MorzeRaftHandle;
    type Reader = MorzeRaftReader;
    type Writer = MorzeRaftWriter;

    fn create<P: AsRef<Path>>(&self, path: P) -> IoResult<Self::Handle> {
        let local_path = path.as_ref().to_path_buf();
        let lfs_path = self.map_path(&local_path);
        let anchor = {
            let mut client = self.pool.acquire().map_err(to_io_err)?;
            self.create_empty_lfs_file(&mut client, &lfs_path)?;
            client.anchor().clone()
        };
        let mut writer_client = FsClient::from_anchor(&anchor).map_err(to_io_err)?;
        let append_handle = writer_client
            .open_append(&lfs_path, self.append_opts())
            .map_err(to_io_err)?;
        Self::create_local_stub(&local_path)?;

        let tail = Some(TailSnapshot::from_handle(&append_handle));
        Ok(MorzeRaftHandle {
            pool: Arc::clone(&self.pool),
            lfs_path,
            local_path,
            protection: self.protection,
            commit_mode: self.commit_mode,
            max_chunk_bytes: self.max_chunk_bytes,
            read_only: false,
            logical_size: AtomicUsize::new(0),
            io_lock: Mutex::new(WriterIo {
                pinned_client: Some(writer_client),
                append_handle: Some(append_handle),
            }),
            state: Mutex::new(WriteState {
                pending: Vec::new(),
                flushed_len: 0,
                generation: 0,
                tail,
            }),
        })
    }

    fn open<P: AsRef<Path>>(&self, path: P, perm: Permission) -> IoResult<Self::Handle> {
        let local_path = path.as_ref().to_path_buf();
        let lfs_path = self.map_path(&local_path);
        let mut client = self.pool.acquire().map_err(to_io_err)?;
        let (clamped_size, tail) = if perm == Permission::ReadOnly {
            let inode = client.stat(&lfs_path).map_err(to_io_err)?;
            let (ro_size, ro_tail) = match inode.extents.last() {
                Some(ext) if !ext.sealed => {
                    let prot = fs_prot_to_snode(&ext.protection);
                    let actual_len = client.probe_extent_len(ext).map_err(to_io_err)?;
                    let tail_len = actual_len.max(ext.len);
                    let recovered_end = ext.file_offset.saturating_add(tail_len).max(inode.meta.size);
                    let snap = TailSnapshot {
                        file_offset: ext.file_offset,
                        chunk_offset: tail_len,
                        pool_id: ext.pool_id,
                        chunk_id: ext.chunk_id,
                        protection: prot,
                    };
                    (recovered_end, Some(snap))
                }
                _ => (inode.meta.size, None),
            };
            (ro_size, ro_tail)
        } else {
            let recovered_size = client.recover_unsealed_tail(&lfs_path).map_err(to_io_err)?;
            let inode = client.stat(&lfs_path).map_err(to_io_err)?;
            (clamp_recovered_size(recovered_size, &inode), None)
        };
        self.pool.invalidate(&lfs_path);
        let size = usize::try_from(clamped_size)
            .map_err(|_| IoError::new(ErrorKind::InvalidData, "file size exceeds usize"))?;

        Ok(MorzeRaftHandle {
            pool: Arc::clone(&self.pool),
            lfs_path,
            local_path,
            protection: self.protection,
            commit_mode: self.commit_mode,
            max_chunk_bytes: self.max_chunk_bytes,
            read_only: perm == Permission::ReadOnly,
            logical_size: AtomicUsize::new(size),
            io_lock: Mutex::new(WriterIo {
                pinned_client: None,
                append_handle: None,
            }),
            state: Mutex::new(WriteState {
                pending: Vec::new(),
                flushed_len: size,
                generation: 0,
                tail,
            }),
        })
    }

    fn delete<P: AsRef<Path>>(&self, path: P) -> IoResult<()> {
        let local_path = path.as_ref();
        let lfs_path = self.map_path(local_path);
        self.pool.unlink(&lfs_path).map_err(to_io_err)?;
        match std::fs::remove_file(local_path) {
            Ok(()) => {
                Self::fsync_parent_dir(local_path)?;
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        Ok(())
    }

    fn rename<P: AsRef<Path>>(&self, src_path: P, dst_path: P) -> IoResult<()> {
        let src_local = src_path.as_ref();
        let dst_local = dst_path.as_ref();
        let src_lfs = self.map_path(src_local);
        let dst_lfs = self.map_path(dst_local);
        {
            let mut client = self.pool.acquire().map_err(to_io_err)?;
            self.ensure_parent_dirs(&mut client, &dst_lfs)?;
        }
        self.pool.rename(&src_lfs, &dst_lfs).map_err(to_io_err)?;
        if let Some(parent) = dst_local.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        std::fs::rename(src_local, dst_local)?;
        Self::fsync_parent_dir(dst_local)?;
        if src_local.parent() != dst_local.parent() {
            Self::fsync_parent_dir(src_local)?;
        }
        Ok(())
    }

    fn reuse<P: AsRef<Path>>(&self, src_path: P, dst_path: P) -> IoResult<()> {
        let src_local = src_path.as_ref();
        let dst_local = dst_path.as_ref();
        let src_lfs = self.map_path(src_local);
        let dst_lfs = self.map_path(dst_local);

        self.pool.invalidate(&src_lfs);
        let mut client = self.pool.acquire().map_err(to_io_err)?;
        match client.stat(&src_lfs) {
            Ok(_) => {
                client.unlink_and_gc(&src_lfs).map_err(to_io_err)?;
            }
            Err(FsClientError::NotFound(_)) => {}
            Err(e) => return Err(to_io_err(e)),
        }
        self.create_empty_lfs_file(&mut client, &dst_lfs)?;

        match std::fs::remove_file(src_local) {
            Ok(()) => {
                Self::fsync_parent_dir(src_local)?;
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        Self::create_local_stub(dst_local)?;
        Ok(())
    }

    fn new_reader(&self, handle: Arc<Self::Handle>) -> IoResult<Self::Reader> {
        Ok(MorzeRaftReader { handle, offset: 0 })
    }

    fn new_writer(&self, handle: Arc<Self::Handle>) -> IoResult<Self::Writer> {
        Ok(MorzeRaftWriter { handle, offset: 0 })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lfsnode::model::{FileExtent, InodeMeta};

    fn test_extent(file_offset: u64, len: u64, sealed: bool) -> FileExtent {
        FileExtent {
            file_offset,
            len,
            pool_id: 1,
            chunk_id: 42,
            chunk_offset: 0,
            protection: FsProtectionSpec::Replicate { n: 3, w: 2 },
            sealed,
        }
    }

    #[test]
    fn normalize_prefix_cases() {
        assert_eq!(normalize_prefix(""), "/");
        assert_eq!(normalize_prefix("/"), "/");
        assert_eq!(normalize_prefix("tikv-raft"), "/tikv-raft");
        assert_eq!(normalize_prefix("/tikv-raft/"), "/tikv-raft");
    }

    #[test]
    fn next_tmp_path_is_sibling_and_unique() {
        let a = next_tmp_path("/tikv-raft/00000001.raftlog");
        let b = next_tmp_path("/tikv-raft/00000001.raftlog");
        assert_ne!(a, b);
        assert!(a.starts_with("/tikv-raft/00000001.raftlog.tmp."));
        assert!(b.starts_with("/tikv-raft/00000001.raftlog.tmp."));
        assert_eq!(a.rfind('/'), "/tikv-raft/00000001.raftlog".rfind('/'));
    }

    #[test]
    fn clamp_recovered_size_invariants() {
        // Empty extents must never expose phantom bytes even if meta.size is corrupt.
        let mut empty = Inode::new_file(2, 1, InodeMeta::new(0, 0, 0o644, 0), None);
        empty.meta.size = 4096;
        assert_eq!(clamp_recovered_size(4096, &empty), 0);

        // Sealed extent matches committed size exactly.
        let mut sealed = Inode::new_file(3, 1, InodeMeta::new(0, 0, 0o644, 0), None);
        sealed.meta.size = 1024;
        sealed.extents.push(test_extent(0, 1024, true));
        assert_eq!(clamp_recovered_size(1024, &sealed), 1024);

        // Phantom recovered_size beyond extent end is clamped.
        assert_eq!(clamp_recovered_size(2048, &sealed), 1024);

        // Unsealed missing/truncated tail where meta.size exceeds extent end is clamped.
        let mut unsealed = Inode::new_file(4, 1, InodeMeta::new(0, 0, 0o644, 0), None);
        unsealed.meta.size = 4096;
        unsealed.extents.push(test_extent(512, 0, false));
        assert_eq!(clamp_recovered_size(4096, &unsealed), 512);

        // Valid sealed multi-extent file uses last extent end.
        let mut multi = Inode::new_file(5, 1, InodeMeta::new(0, 0, 0o644, 0), None);
        multi.meta.size = 3072;
        multi.extents.push(test_extent(0, 1024, true));
        multi.extents.push(test_extent(1024, 2048, true));
        assert_eq!(clamp_recovered_size(3072, &multi), 3072);
    }
}
