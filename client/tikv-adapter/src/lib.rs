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
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use cnode::map::ProtectionSpec;
use lfsnode::model::{AppendCommitMode, DirSettings, FsProtectionSpec};
use morze_fs_client::{AppendHandle, AppendOpts, FsClient, FsClientError, FsClientPool};
use raft_engine::env::{FileSystem, Handle, Permission, WriteExt};
use thiserror::Error;

/// Default LFS directory prefix under which `raft-engine` log files are stored.
pub const DEFAULT_ROOT_PREFIX: &str = "/tikv-raft";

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

fn snode_prot_to_fs(p: &ProtectionSpec) -> FsProtectionSpec {
    match p {
        ProtectionSpec::Replicate { n, w } => FsProtectionSpec::Replicate { n: *n, w: *w },
        ProtectionSpec::Ec { k, m, stripe_unit } => FsProtectionSpec::Ec {
            k: *k,
            m: *m,
            stripe_unit: *stripe_unit,
        },
    }
}

fn is_already_exists_err(e: &FsClientError) -> bool {
    match e {
        FsClientError::Rpc { message, .. } | FsClientError::Fs(message) => {
            let lower = message.to_ascii_lowercase();
            lower.contains("already exists") || lower.contains("exists")
        }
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
        let mut out = if self.root_prefix == "/" {
            String::new()
        } else {
            self.root_prefix.clone()
        };
        for comp in path.components() {
            match comp {
                Component::Normal(os) => {
                    out.push('/');
                    out.push_str(&os.to_string_lossy());
                }
                Component::ParentDir => {
                    if let Some(pos) = out.rfind('/') {
                        out.truncate(pos);
                    }
                }
                Component::RootDir | Component::CurDir | Component::Prefix(_) => {}
            }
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
        Ok(())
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

struct WriteState {
    pinned_client: Option<FsClient>,
    append_handle: Option<AppendHandle>,
    pending: Vec<u8>,
    flushed_len: usize,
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
    state: Mutex<WriteState>,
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

    fn ensure_pinned_client(&self, st: &mut WriteState) -> IoResult<()> {
        if st.pinned_client.is_none() {
            let anchor = self
                .pool
                .with_client(|c| Ok(c.anchor().clone()))
                .map_err(to_io_err)?;
            let client = FsClient::from_anchor(&anchor).map_err(to_io_err)?;
            st.pinned_client = Some(client);
        }
        Ok(())
    }

    fn read_flushed_range(
        &self,
        st: &mut WriteState,
        offset: usize,
        len: usize,
    ) -> IoResult<Vec<u8>> {
        if len == 0 || offset >= st.flushed_len {
            return Ok(Vec::new());
        }
        let end = offset.saturating_add(len).min(st.flushed_len);
        let tail_info = st.append_handle.as_ref().map(|h| {
            (
                h.file_offset as usize,
                (h.file_offset.saturating_add(h.chunk_offset)) as usize,
                h.pool_id,
                h.chunk_id,
                h.protection,
            )
        });
        let Some((tail_start, tail_end, pool_id, chunk_id, protection)) = tail_info else {
            return self
                .pool
                .read_range_cached(&self.lfs_path, offset as u64, end - offset)
                .map_err(to_io_err);
        };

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
                self.ensure_pinned_client(st)?;
                let client = st.pinned_client.as_mut().expect("pinned client set");
                let tail_bytes = client
                    .snode_mut()
                    .get_range_protected(pool_id, chunk_id, chunk_off, req_len_u32, &protection)
                    .map_err(|e| to_io_err(e.into()))?;
                out.extend_from_slice(&tail_bytes[..tail_bytes.len().min(req_len)]);
            }
        }
        Ok(out)
    }

    fn rewrite_all(
        &self,
        st: &mut WriteState,
        new_data: &[u8],
    ) -> IoResult<()> {
        self.ensure_pinned_client(st)?;
        let client = st.pinned_client.as_mut().expect("pinned client set");
        st.append_handle = None;
        self.pool.invalidate(&self.lfs_path);
        match client.stat(&self.lfs_path) {
            Ok(_) => {
                client.unlink_and_gc(&self.lfs_path).map_err(to_io_err)?;
            }
            Err(FsClientError::NotFound(_)) => {}
            Err(e) => return Err(to_io_err(e)),
        }
        client
            .create(&self.lfs_path, Some(self.file_settings()))
            .map_err(to_io_err)?;
        if !new_data.is_empty() {
            let mut h = client
                .open_append(&self.lfs_path, self.append_opts())
                .map_err(to_io_err)?;
            h.append(client, new_data).map_err(to_io_err)?;
            st.append_handle = Some(h);
        }
        st.pending.clear();
        st.flushed_len = new_data.len();
        self.logical_size.store(new_data.len(), Ordering::Release);
        self.pool.invalidate(&self.lfs_path);
        Ok(())
    }

    fn read_at(&self, offset: usize, buf: &mut [u8]) -> IoResult<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let total_size = st.flushed_len + st.pending.len();
        if offset >= total_size {
            return Ok(0);
        }
        let want_end = offset.saturating_add(buf.len()).min(total_size);
        let want_len = want_end - offset;
        let flushed_len = st.flushed_len;

        let mut copied = 0usize;
        if offset < flushed_len {
            let lfs_end = want_end.min(flushed_len);
            let lfs_len = lfs_end - offset;
            // Read flushed portion (sealed prefix on lfsnode + unsealed tail on
            // snode) while holding state lock so a concurrent truncate/rewrite
            // cannot race with the offset window.
            let data = self.read_flushed_range(&mut st, offset, lfs_len)?;
            let n = data.len().min(lfs_len);
            buf[..n].copy_from_slice(&data[..n]);
            copied += n;
            if n < lfs_len {
                return Ok(copied);
            }
        }

        if want_end > flushed_len {
            let pend_start = offset.saturating_sub(flushed_len);
            let pend_end = want_end - flushed_len;
            let n = pend_end - pend_start;
            buf[copied..copied + n].copy_from_slice(&st.pending[pend_start..pend_end]);
            copied += n;
        }
        debug_assert_eq!(copied, want_len);
        Ok(copied)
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

        // Non-sequential write overlapping already-flushed prefix: read existing
        // data, patch in memory, and replace the LFS file.
        let new_len = cur_len.max(offset + buf.len());
        let mut full = vec![0u8; new_len];
        if flushed_len > 0 {
            let existing = self.read_flushed_range(&mut st, 0, flushed_len)?;
            let copy_len = existing.len().min(flushed_len);
            full[..copy_len].copy_from_slice(&existing[..copy_len]);
        }
        if !st.pending.is_empty() {
            full[flushed_len..cur_len].copy_from_slice(&st.pending);
        }
        full[offset..offset + buf.len()].copy_from_slice(buf);
        self.rewrite_all(&mut st, &full)?;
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

        // Truncate shrinks into already-flushed bytes.
        let prefix = if offset == 0 {
            Vec::new()
        } else {
            self.read_flushed_range(&mut st, 0, offset)?
        };
        if prefix.len() < offset {
            return Err(IoError::new(
                ErrorKind::UnexpectedEof,
                format!("short read during truncate: need {offset}, got {}", prefix.len()),
            ));
        }
        self.rewrite_all(&mut st, &prefix)
    }

    fn file_size(&self) -> IoResult<usize> {
        Ok(self.logical_size.load(Ordering::Acquire))
    }

    fn sync(&self) -> IoResult<()> {
        if self.read_only {
            return Ok(());
        }
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if st.pending.is_empty() {
            return Ok(());
        }
        let pending = std::mem::take(&mut st.pending);
        let res = (|| -> IoResult<()> {
            self.ensure_pinned_client(&mut st)?;
            let WriteState {
                pinned_client,
                append_handle,
                flushed_len,
                ..
            } = &mut *st;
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
            h.append(client, &pending).map_err(to_io_err)?;
            *flushed_len += pending.len();
            Ok(())
        })();
        if res.is_err() {
            // Put unsent bytes back so callers see consistent state.
            let mut restored = pending;
            restored.extend_from_slice(&st.pending);
            st.pending = restored;
            return res;
        }
        self.logical_size.store(st.flushed_len, Ordering::Release);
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

        Ok(MorzeRaftHandle {
            pool: Arc::clone(&self.pool),
            lfs_path,
            local_path,
            protection: self.protection,
            commit_mode: self.commit_mode,
            max_chunk_bytes: self.max_chunk_bytes,
            read_only: false,
            logical_size: AtomicUsize::new(0),
            state: Mutex::new(WriteState {
                pinned_client: Some(writer_client),
                append_handle: Some(append_handle),
                pending: Vec::new(),
                flushed_len: 0,
            }),
        })
    }

    fn open<P: AsRef<Path>>(&self, path: P, perm: Permission) -> IoResult<Self::Handle> {
        let local_path = path.as_ref().to_path_buf();
        let lfs_path = self.map_path(&local_path);
        let mut client = self.pool.acquire().map_err(to_io_err)?;
        let recovered_size = client.recover_unsealed_tail(&lfs_path).map_err(to_io_err)?;
        self.pool.invalidate(&lfs_path);
        let size = usize::try_from(recovered_size)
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
            state: Mutex::new(WriteState {
                pinned_client: None,
                append_handle: None,
                pending: Vec::new(),
                flushed_len: size,
            }),
        })
    }

    fn delete<P: AsRef<Path>>(&self, path: P) -> IoResult<()> {
        let local_path = path.as_ref();
        let lfs_path = self.map_path(local_path);
        self.pool.unlink(&lfs_path).map_err(to_io_err)?;
        match std::fs::remove_file(local_path) {
            Ok(()) => {}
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
            Ok(()) => {}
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

    #[test]
    fn normalize_prefix_cases() {
        assert_eq!(normalize_prefix(""), "/");
        assert_eq!(normalize_prefix("/"), "/");
        assert_eq!(normalize_prefix("tikv-raft"), "/tikv-raft");
        assert_eq!(normalize_prefix("/tikv-raft/"), "/tikv-raft");
    }
}
