//! Pure C ABI bindings for `morze-fs-client` and `morze-snode-client`.

use std::cell::RefCell;
use std::ffi::{CStr, CString};
use std::os::raw::c_char;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::ptr;

use cnode::map::ProtectionSpec;
use cnode::wire::{Anchor, AnchorPeer};
use cnode::ChunkId;
use lfsnode::model::{AppendCommitMode, InodeKind};
use morze_cnode_client::CnodeClientError;
use morze_fs_client::{AppendHandle, AppendOpts, FsClient, FsClientError, FsClientPool, ReadHandle};
use morze_snode_client::{SnodeClient, SnodeClientError, CODE_OFFSET_MISMATCH, CODE_SEALED};

const CODE_NOT_FOUND: u16 = 0x0ff8; // shinkansen::rpc::dispatch::CODE_NOT_FOUND

pub const MORZE_OK: i32 = 0;
pub const MORZE_ERR_INVALID_ARG: i32 = 1;
pub const MORZE_ERR_NOT_FOUND: i32 = 2;
pub const MORZE_ERR_ALREADY_EXISTS: i32 = 3;
pub const MORZE_ERR_SEALED: i32 = 4;
pub const MORZE_ERR_OFFSET_MISMATCH: i32 = 5;
pub const MORZE_ERR_TIMEOUT: i32 = 6;
pub const MORZE_ERR_IO: i32 = 7;
pub const MORZE_ERR_INTERNAL: i32 = 8;

pub const MORZE_COMMIT_DEFAULT: u8 = 0;
pub const MORZE_COMMIT_PER_FLUSH: u8 = 1;
pub const MORZE_COMMIT_ON_SEAL_OR_ROLLOVER: u8 = 2;

pub const MORZE_KIND_DIR: u8 = 0;
pub const MORZE_KIND_FILE: u8 = 1;

thread_local! {
    static LAST_ERROR: RefCell<CString> = RefCell::new(CString::new("").expect("empty cstring"));
}

fn clear_error() {
    LAST_ERROR.with(|cell| {
        if !cell.borrow().as_bytes().is_empty() {
            *cell.borrow_mut() = CString::new("").expect("empty cstring");
        }
    });
}

fn set_error(msg: impl AsRef<str>) {
    let s = msg.as_ref();
    let cstr = CString::new(s).unwrap_or_else(|_| {
        let sanitized = s.replace('\0', " ");
        CString::new(sanitized).expect("sanitized cstring")
    });
    LAST_ERROR.with(|cell| {
        *cell.borrow_mut() = cstr;
    });
}

fn panic_message(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        format!("panic: {s}")
    } else if let Some(s) = payload.downcast_ref::<String>() {
        format!("panic: {s}")
    } else {
        "panic: unknown error".to_string()
    }
}

fn run_i32<F: FnOnce() -> Result<(), (i32, String)>>(f: F) -> i32 {
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(Ok(())) => {
            clear_error();
            MORZE_OK
        }
        Ok(Err((code, msg))) => {
            set_error(msg);
            code
        }
        Err(payload) => {
            set_error(panic_message(payload));
            MORZE_ERR_INTERNAL
        }
    }
}

fn run_ptr<T, F: FnOnce() -> Result<*mut T, String>>(f: F) -> *mut T {
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(Ok(p)) => {
            clear_error();
            p
        }
        Ok(Err(msg)) => {
            set_error(msg);
            ptr::null_mut()
        }
        Err(payload) => {
            set_error(panic_message(payload));
            ptr::null_mut()
        }
    }
}

pub struct MorzeFsClient(FsClient);
pub struct MorzeFsPool(FsClientPool);
pub struct MorzeAppendHandle(AppendHandle);
pub struct MorzeReadHandle(ReadHandle);
pub struct MorzeSnodeClient(SnodeClient);

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MorzeBytes {
    pub ptr: *mut u8,
    pub len: usize,
    pub cap: usize,
}

impl MorzeBytes {
    fn from_vec(mut v: Vec<u8>) -> Self {
        let len = v.len();
        let cap = v.capacity();
        let ptr = v.as_mut_ptr();
        std::mem::forget(v);
        Self { ptr, len, cap }
    }
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MorzeStat {
    pub inode: u64,
    pub kind: u8,
    pub uid: u32,
    pub gid: u32,
    pub mode: u16,
    pub size: u64,
    pub ctime_ms: u64,
    pub mtime_ms: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MorzeAppendOpts {
    pub rep_n: u8,
    pub rep_w: u8,
    pub commit_mode: u8,
    pub max_chunk_bytes: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MorzeFsckReport {
    pub shards_checked: usize,
    pub inodes_checked: usize,
    pub issue_count: usize,
}

fn chunk_id_from_parts(lo: u64, hi: u64) -> ChunkId {
    (lo as u128) | ((hi as u128) << 64)
}

fn protection_from_rep(rep_n: u8, rep_w: u8) -> Result<ProtectionSpec, (i32, String)> {
    if rep_n == 0 || rep_w == 0 || rep_w > rep_n {
        return Err((
            MORZE_ERR_INVALID_ARG,
            format!("invalid replication spec n={rep_n}, w={rep_w}"),
        ));
    }
    Ok(ProtectionSpec::Replicate { n: rep_n, w: rep_w })
}

fn map_append_opts(opts: MorzeAppendOpts) -> Result<AppendOpts, (i32, String)> {
    let protection = if opts.rep_n == 0 && opts.rep_w == 0 {
        None
    } else {
        Some(protection_from_rep(opts.rep_n, opts.rep_w)?)
    };
    let commit_mode = match opts.commit_mode {
        MORZE_COMMIT_DEFAULT => None,
        MORZE_COMMIT_PER_FLUSH => Some(AppendCommitMode::PerFlush),
        MORZE_COMMIT_ON_SEAL_OR_ROLLOVER => Some(AppendCommitMode::OnSealOrRollover),
        other => {
            return Err((
                MORZE_ERR_INVALID_ARG,
                format!("invalid commit_mode={other}"),
            ));
        }
    };
    let max_chunk_bytes = if opts.max_chunk_bytes == 0 {
        None
    } else {
        Some(opts.max_chunk_bytes)
    };
    Ok(AppendOpts {
        protection,
        commit_mode,
        max_chunk_bytes,
    })
}

fn cstr_arg<'a>(p: *const c_char, name: &str) -> Result<&'a str, (i32, String)> {
    if p.is_null() {
        return Err((MORZE_ERR_INVALID_ARG, format!("{name} is null")));
    }
    let cs = unsafe { CStr::from_ptr(p) };
    cs.to_str()
        .map_err(|e| (MORZE_ERR_INVALID_ARG, format!("{name} is not valid UTF-8: {e}")))
}

fn slice_arg<'a>(data: *const u8, len: usize, name: &str) -> Result<&'a [u8], (i32, String)> {
    if len == 0 {
        return Ok(&[]);
    }
    if data.is_null() {
        return Err((
            MORZE_ERR_INVALID_ARG,
            format!("{name} is null with non-zero len={len}"),
        ));
    }
    Ok(unsafe { std::slice::from_raw_parts(data, len) })
}

fn mut_ref<'a, T>(p: *mut T, name: &str) -> Result<&'a mut T, (i32, String)> {
    if p.is_null() {
        return Err((MORZE_ERR_INVALID_ARG, format!("{name} is null")));
    }
    Ok(unsafe { &mut *p })
}

fn parse_peers_csv(peers_csv: &str) -> Result<Anchor, String> {
    let mut peers = Vec::new();
    for (idx, raw) in peers_csv.split(',').enumerate() {
        let addr = raw.trim();
        if addr.is_empty() {
            continue;
        }
        peers.push(AnchorPeer {
            id: (idx as u64) + 1,
            addr: addr.to_string(),
        });
    }
    if peers.is_empty() {
        return Err("peers_csv contained no valid peers".to_string());
    }
    Ok(Anchor {
        cluster_uuid: 0,
        peers,
        auth_token: None,
    })
}

fn map_snode_err(err: &SnodeClientError) -> i32 {
    match err {
        SnodeClientError::Timeout(_) => MORZE_ERR_TIMEOUT,
        SnodeClientError::Rpc { code, message } => {
            if *code == CODE_SEALED {
                MORZE_ERR_SEALED
            } else if *code == CODE_OFFSET_MISMATCH {
                MORZE_ERR_OFFSET_MISMATCH
            } else if *code == CODE_NOT_FOUND
                || message.to_ascii_lowercase().contains("not found")
            {
                MORZE_ERR_NOT_FOUND
            } else if message.to_ascii_lowercase().contains("already exists") {
                MORZE_ERR_ALREADY_EXISTS
            } else {
                MORZE_ERR_IO
            }
        }
        SnodeClientError::AllReplicasFailed { last_error, .. } => {
            let lower = last_error.to_ascii_lowercase();
            if lower.contains("not found")
                || lower.contains("0xff8")
                || lower.contains("0x0ff8")
            {
                MORZE_ERR_NOT_FOUND
            } else if lower.contains("timed out") {
                MORZE_ERR_TIMEOUT
            } else {
                MORZE_ERR_IO
            }
        }
        SnodeClientError::Cnode(ce) => map_cnode_err(ce),
        SnodeClientError::Bind { .. }
        | SnodeClientError::Submit(_)
        | SnodeClientError::Handshake(_)
        | SnodeClientError::QuorumNotReached { .. } => MORZE_ERR_IO,
        SnodeClientError::InvalidAddr { .. } => MORZE_ERR_INVALID_ARG,
        SnodeClientError::Placement(_)
        | SnodeClientError::Ec(_)
        | SnodeClientError::UnexpectedReply(_)
        | SnodeClientError::MalformedResponse(_) => MORZE_ERR_INTERNAL,
    }
}

fn map_cnode_err(err: &CnodeClientError) -> i32 {
    match err {
        CnodeClientError::Timeout(_) => MORZE_ERR_TIMEOUT,
        CnodeClientError::InvalidAddr { .. } => MORZE_ERR_INVALID_ARG,
        CnodeClientError::Bind { .. }
        | CnodeClientError::Submit(_)
        | CnodeClientError::Handshake(_)
        | CnodeClientError::Rpc { .. }
        | CnodeClientError::NotLeader { .. } => MORZE_ERR_IO,
        _ => MORZE_ERR_INTERNAL,
    }
}

fn map_fs_err(err: &FsClientError) -> i32 {
    match err {
        FsClientError::InvalidPath(_) | FsClientError::InvalidAddr { .. } => MORZE_ERR_INVALID_ARG,
        FsClientError::NotFound(_) => MORZE_ERR_NOT_FOUND,
        FsClientError::Timeout(_) => MORZE_ERR_TIMEOUT,
        FsClientError::Io(_) | FsClientError::Submit(_) | FsClientError::Handshake(_) => {
            MORZE_ERR_IO
        }
        FsClientError::Snode(se) => map_snode_err(se),
        FsClientError::Cnode(ce) => map_cnode_err(ce),
        FsClientError::Rpc { code, message } => {
            let lower = message.to_ascii_lowercase();
            if *code == CODE_SEALED || lower.contains("sealed") {
                MORZE_ERR_SEALED
            } else if *code == CODE_OFFSET_MISMATCH || lower.contains("offset mismatch") {
                MORZE_ERR_OFFSET_MISMATCH
            } else if lower.contains("not found") {
                MORZE_ERR_NOT_FOUND
            } else if lower.contains("already exists") {
                MORZE_ERR_ALREADY_EXISTS
            } else {
                MORZE_ERR_IO
            }
        }
        FsClientError::Fs(msg) => {
            let lower = msg.to_ascii_lowercase();
            if lower.contains("sealed") {
                MORZE_ERR_SEALED
            } else if lower.contains("not found") {
                MORZE_ERR_NOT_FOUND
            } else if lower.contains("already exists") {
                MORZE_ERR_ALREADY_EXISTS
            } else {
                MORZE_ERR_INTERNAL
            }
        }
        FsClientError::NoNodes
        | FsClientError::CrossShardRename
        | FsClientError::UnexpectedReply(_)
        | FsClientError::Json(_) => MORZE_ERR_INTERNAL,
    }
}

fn fs_err(err: FsClientError) -> (i32, String) {
    let code = map_fs_err(&err);
    (code, err.to_string())
}

fn snode_err(err: SnodeClientError) -> (i32, String) {
    let code = map_snode_err(&err);
    (code, err.to_string())
}

#[no_mangle]
pub extern "C" fn morze_bytes_free(buf: MorzeBytes) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if !buf.ptr.is_null() && buf.cap > 0 {
            unsafe {
                drop(Vec::from_raw_parts(buf.ptr, buf.len, buf.cap));
            }
        }
    }));
}

#[no_mangle]
pub extern "C" fn morze_last_error() -> *const c_char {
    LAST_ERROR.with(|cell| cell.borrow().as_ptr())
}

/// # Safety
/// `anchor_path` must be null or a valid, null-terminated C string.
#[no_mangle]
pub unsafe extern "C" fn morze_fs_open_anchor(anchor_path: *const c_char) -> *mut MorzeFsClient {
    run_ptr(|| {
        let path = cstr_arg(anchor_path, "anchor_path").map_err(|(_, m)| m)?;
        let anchor = Anchor::load(path).map_err(|e| format!("failed to load anchor: {e}"))?;
        let client = FsClient::from_anchor(&anchor).map_err(|e| e.to_string())?;
        Ok(Box::into_raw(Box::new(MorzeFsClient(client))))
    })
}

/// # Safety
/// `peers_csv` must be null or a valid, null-terminated C string.
#[no_mangle]
pub unsafe extern "C" fn morze_fs_open_peers(peers_csv: *const c_char) -> *mut MorzeFsClient {
    run_ptr(|| {
        let csv = cstr_arg(peers_csv, "peers_csv").map_err(|(_, m)| m)?;
        let anchor = parse_peers_csv(csv)?;
        let client = FsClient::from_anchor(&anchor).map_err(|e| e.to_string())?;
        Ok(Box::into_raw(Box::new(MorzeFsClient(client))))
    })
}

/// # Safety
/// `fs` must be null or a live pointer returned by `morze_fs_open_*` not freed elsewhere.
#[no_mangle]
pub unsafe extern "C" fn morze_fs_close(fs: *mut MorzeFsClient) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if !fs.is_null() {
            unsafe {
                drop(Box::from_raw(fs));
            }
        }
    }));
}

/// # Safety
/// `fs` must be null or a valid, exclusively accessed `MorzeFsClient` pointer.
#[no_mangle]
pub unsafe extern "C" fn morze_fs_init_root(fs: *mut MorzeFsClient, meta_pool_id: u32) -> i32 {
    run_i32(|| {
        let fs = mut_ref(fs, "fs")?;
        fs.0.init_root(meta_pool_id).map_err(fs_err)
    })
}

/// # Safety
/// Pointer arguments must be null or valid and exclusively accessed for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn morze_fs_mkdir(
    fs: *mut MorzeFsClient,
    path: *const c_char,
    out_inode: *mut u64,
) -> i32 {
    run_i32(|| {
        let fs = mut_ref(fs, "fs")?;
        let path = cstr_arg(path, "path")?;
        let inode = fs.0.mkdir(path, None).map_err(fs_err)?;
        if !out_inode.is_null() {
            unsafe { *out_inode = inode };
        }
        Ok(())
    })
}

/// # Safety
/// Pointer arguments must be null or valid and exclusively accessed for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn morze_fs_create(
    fs: *mut MorzeFsClient,
    path: *const c_char,
    out_inode: *mut u64,
) -> i32 {
    run_i32(|| {
        let fs = mut_ref(fs, "fs")?;
        let path = cstr_arg(path, "path")?;
        let inode = fs.0.create(path, None).map_err(fs_err)?;
        if !out_inode.is_null() {
            unsafe { *out_inode = inode };
        }
        Ok(())
    })
}

/// # Safety
/// Pointer arguments must be null or valid and exclusively accessed for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn morze_fs_unlink(fs: *mut MorzeFsClient, path: *const c_char) -> i32 {
    run_i32(|| {
        let fs = mut_ref(fs, "fs")?;
        let path = cstr_arg(path, "path")?;
        let _ = fs.0.unlink(path).map_err(fs_err)?;
        Ok(())
    })
}

/// # Safety
/// Pointer arguments must be null or valid and exclusively accessed for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn morze_fs_rmdir(fs: *mut MorzeFsClient, path: *const c_char) -> i32 {
    run_i32(|| {
        let fs = mut_ref(fs, "fs")?;
        let path = cstr_arg(path, "path")?;
        fs.0.rmdir(path).map_err(fs_err)
    })
}

/// # Safety
/// Pointer arguments must be null or valid and exclusively accessed for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn morze_fs_rename(
    fs: *mut MorzeFsClient,
    src: *const c_char,
    dst: *const c_char,
) -> i32 {
    run_i32(|| {
        let fs = mut_ref(fs, "fs")?;
        let src = cstr_arg(src, "src")?;
        let dst = cstr_arg(dst, "dst")?;
        fs.0.rename(src, dst).map_err(fs_err)
    })
}

/// # Safety
/// Pointer arguments must be null or valid and exclusively accessed for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn morze_fs_stat(
    fs: *mut MorzeFsClient,
    path: *const c_char,
    out_stat: *mut MorzeStat,
) -> i32 {
    run_i32(|| {
        let fs = mut_ref(fs, "fs")?;
        let path = cstr_arg(path, "path")?;
        let out = mut_ref(out_stat, "out_stat")?;
        let ino = fs.0.stat(path).map_err(fs_err)?;
        *out = MorzeStat {
            inode: ino.id,
            kind: match ino.kind {
                InodeKind::Dir => MORZE_KIND_DIR,
                InodeKind::File => MORZE_KIND_FILE,
            },
            uid: ino.meta.uid,
            gid: ino.meta.gid,
            mode: ino.meta.mode,
            size: ino.meta.size,
            ctime_ms: ino.meta.ctime_ms,
            mtime_ms: ino.meta.mtime_ms,
        };
        Ok(())
    })
}

/// # Safety
/// Pointer arguments must be null or valid and exclusively accessed for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn morze_fs_readdir_json(
    fs: *mut MorzeFsClient,
    path: *const c_char,
    out_json: *mut MorzeBytes,
) -> i32 {
    run_i32(|| {
        let fs = mut_ref(fs, "fs")?;
        let path = cstr_arg(path, "path")?;
        let out = mut_ref(out_json, "out_json")?;
        let entries = fs.0.readdir(path).map_err(fs_err)?;
        let bytes = serde_json::to_vec(&entries)
            .map_err(|e| (MORZE_ERR_INTERNAL, format!("json encode failed: {e}")))?;
        *out = MorzeBytes::from_vec(bytes);
        Ok(())
    })
}

/// # Safety
/// Pointer arguments must be null or valid; `data` must be readable for `len` bytes when `len > 0`.
#[no_mangle]
pub unsafe extern "C" fn morze_fs_write_append(
    fs: *mut MorzeFsClient,
    path: *const c_char,
    data: *const u8,
    len: usize,
    out_size: *mut u64,
) -> i32 {
    run_i32(|| {
        let fs = mut_ref(fs, "fs")?;
        let path = cstr_arg(path, "path")?;
        let slice = slice_arg(data, len, "data")?;
        let size = fs.0.write_append(path, slice).map_err(fs_err)?;
        if !out_size.is_null() {
            unsafe { *out_size = size };
        }
        Ok(())
    })
}

/// # Safety
/// Pointer arguments must be null or valid and exclusively accessed for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn morze_fs_read_file(
    fs: *mut MorzeFsClient,
    path: *const c_char,
    out_bytes: *mut MorzeBytes,
) -> i32 {
    run_i32(|| {
        let fs = mut_ref(fs, "fs")?;
        let path = cstr_arg(path, "path")?;
        let out = mut_ref(out_bytes, "out_bytes")?;
        let data = fs.0.read_file(path).map_err(fs_err)?;
        *out = MorzeBytes::from_vec(data);
        Ok(())
    })
}

/// # Safety
/// Pointer arguments must be null or valid; `dst` must be writable for `dst_cap` bytes.
#[no_mangle]
pub unsafe extern "C" fn morze_fs_read_into(
    fs: *mut MorzeFsClient,
    path: *const c_char,
    dst: *mut u8,
    dst_cap: usize,
    out_len: *mut usize,
) -> i32 {
    run_i32(|| {
        let fs = mut_ref(fs, "fs")?;
        let path = cstr_arg(path, "path")?;
        let out_len = mut_ref(out_len, "out_len")?;
        let data = fs.0.read_file(path).map_err(fs_err)?;
        *out_len = data.len();
        if data.len() > dst_cap {
            return Err((
                MORZE_ERR_INVALID_ARG,
                format!(
                    "destination buffer too small: need {} bytes, have {dst_cap}",
                    data.len()
                ),
            ));
        }
        if !data.is_empty() {
            if dst.is_null() {
                return Err((
                    MORZE_ERR_INVALID_ARG,
                    "dst is null for non-empty file".to_string(),
                ));
            }
            unsafe {
                ptr::copy_nonoverlapping(data.as_ptr(), dst, data.len());
            }
        }
        Ok(())
    })
}

/// # Safety
/// Pointer arguments must be null or valid; `dst` must be writable for `len` bytes when `len > 0`.
#[no_mangle]
pub unsafe extern "C" fn morze_fs_read_range(
    fs: *mut MorzeFsClient,
    path: *const c_char,
    offset: u64,
    dst: *mut u8,
    len: usize,
    out_read: *mut usize,
) -> i32 {
    run_i32(|| {
        let fs = mut_ref(fs, "fs")?;
        let path = cstr_arg(path, "path")?;
        if len > 0 && dst.is_null() {
            return Err((
                MORZE_ERR_INVALID_ARG,
                format!("dst is null with non-zero len={len}"),
            ));
        }
        let data = fs.0.read_range(path, offset, len).map_err(fs_err)?;
        let copy_len = data.len().min(len);
        if !out_read.is_null() {
            unsafe { *out_read = copy_len };
        }
        if copy_len > 0 {
            unsafe {
                ptr::copy_nonoverlapping(data.as_ptr(), dst, copy_len);
            }
        }
        Ok(())
    })
}

/// # Safety
/// Pointer arguments must be null or valid and exclusively accessed for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn morze_fs_lock_file(
    fs: *mut MorzeFsClient,
    path: *const c_char,
    owner_id: u64,
    ttl_ms: u64,
    out_epoch: *mut u64,
) -> i32 {
    run_i32(|| {
        let fs = mut_ref(fs, "fs")?;
        let path = cstr_arg(path, "path")?;
        let epoch = fs.0.lock_file(path, owner_id, ttl_ms).map_err(fs_err)?;
        if !out_epoch.is_null() {
            unsafe { *out_epoch = epoch };
        }
        Ok(())
    })
}

/// # Safety
/// Pointer arguments must be null or valid and exclusively accessed for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn morze_fs_unlock_file(
    fs: *mut MorzeFsClient,
    path: *const c_char,
    owner_id: u64,
) -> i32 {
    run_i32(|| {
        let fs = mut_ref(fs, "fs")?;
        let path = cstr_arg(path, "path")?;
        fs.0.unlock_file(path, owner_id).map_err(fs_err)
    })
}

/// # Safety
/// Pointer arguments must be null or valid and exclusively accessed for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn morze_fs_seal_file(fs: *mut MorzeFsClient, path: *const c_char) -> i32 {
    run_i32(|| {
        let fs = mut_ref(fs, "fs")?;
        let path = cstr_arg(path, "path")?;
        fs.0.seal_file(path).map_err(fs_err)
    })
}

/// # Safety
/// Pointer arguments must be null or valid and exclusively accessed for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn morze_fs_reconcile_open_tail(
    fs: *mut MorzeFsClient,
    path: *const c_char,
    out_size: *mut u64,
) -> i32 {
    run_i32(|| {
        let fs = mut_ref(fs, "fs")?;
        let path = cstr_arg(path, "path")?;
        let size = fs.0.reconcile_open_tail(path).map_err(fs_err)?;
        if !out_size.is_null() {
            unsafe { *out_size = size };
        }
        Ok(())
    })
}

/// # Safety
/// Pointer arguments must be null or valid and exclusively accessed for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn morze_fs_fsck(
    fs: *mut MorzeFsClient,
    out_report: *mut MorzeFsckReport,
) -> i32 {
    run_i32(|| {
        let fs = mut_ref(fs, "fs")?;
        let out = mut_ref(out_report, "out_report")?;
        let report = fs.0.fsck().map_err(fs_err)?;
        *out = MorzeFsckReport {
            shards_checked: report.shards_checked,
            inodes_checked: report.inodes_checked,
            issue_count: report.issues.len(),
        };
        Ok(())
    })
}

/// # Safety
/// Pointer arguments must be null or valid and exclusively accessed for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn morze_append_open(
    fs: *mut MorzeFsClient,
    path: *const c_char,
    opts: MorzeAppendOpts,
) -> *mut MorzeAppendHandle {
    run_ptr(|| {
        let fs = mut_ref(fs, "fs").map_err(|(_, m)| m)?;
        let path = cstr_arg(path, "path").map_err(|(_, m)| m)?;
        let mapped = map_append_opts(opts).map_err(|(_, m)| m)?;
        let handle = fs.0.open_append(path, mapped).map_err(|e| e.to_string())?;
        Ok(Box::into_raw(Box::new(MorzeAppendHandle(handle))))
    })
}

/// # Safety
/// Pointer arguments must be null or valid; `data` must be readable for `len` bytes when `len > 0`.
#[no_mangle]
pub unsafe extern "C" fn morze_append_write(
    h: *mut MorzeAppendHandle,
    fs: *mut MorzeFsClient,
    data: *const u8,
    len: usize,
    out_offset: *mut u64,
) -> i32 {
    run_i32(|| {
        let h = mut_ref(h, "h")?;
        let fs = mut_ref(fs, "fs")?;
        let slice = slice_arg(data, len, "data")?;
        let offset = h.0.append(&mut fs.0, slice).map_err(fs_err)?;
        if !out_offset.is_null() {
            unsafe { *out_offset = offset };
        }
        Ok(())
    })
}

/// # Safety
/// Pointer arguments must be null or valid and exclusively accessed for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn morze_append_flush_meta(
    h: *mut MorzeAppendHandle,
    fs: *mut MorzeFsClient,
    out_offset: *mut u64,
) -> i32 {
    run_i32(|| {
        let h = mut_ref(h, "h")?;
        let fs = mut_ref(fs, "fs")?;
        let offset = h.0.flush_meta(&mut fs.0).map_err(fs_err)?;
        if !out_offset.is_null() {
            unsafe { *out_offset = offset };
        }
        Ok(())
    })
}

/// # Safety
/// `h` must be null or a live pointer returned by `morze_append_open` not freed elsewhere.
/// When non-null, `h` is always freed before returning.
#[no_mangle]
pub unsafe extern "C" fn morze_append_close(
    h: *mut MorzeAppendHandle,
    fs: *mut MorzeFsClient,
    out_offset: *mut u64,
) -> i32 {
    run_i32(|| {
        if h.is_null() {
            return Err((MORZE_ERR_INVALID_ARG, "h is null".to_string()));
        }
        // Always take ownership and free `h`, even if `fs` is null or close fails.
        let handle = unsafe { Box::from_raw(h) };
        let fs = mut_ref(fs, "fs")?;
        let offset = handle.0.close(&mut fs.0).map_err(fs_err)?;
        if !out_offset.is_null() {
            unsafe { *out_offset = offset };
        }
        Ok(())
    })
}

/// # Safety
/// `h` must be null or a live pointer returned by `morze_append_open` not freed elsewhere.
#[no_mangle]
pub unsafe extern "C" fn morze_append_free(h: *mut MorzeAppendHandle) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if !h.is_null() {
            unsafe {
                drop(Box::from_raw(h));
            }
        }
    }));
}

/// # Safety
/// Pointer arguments must be null or valid and exclusively accessed for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn morze_read_open(
    fs: *mut MorzeFsClient,
    path: *const c_char,
) -> *mut MorzeReadHandle {
    run_ptr(|| {
        let fs = mut_ref(fs, "fs").map_err(|(_, m)| m)?;
        let path = cstr_arg(path, "path").map_err(|(_, m)| m)?;
        let handle = fs.0.open_read(path).map_err(|e| e.to_string())?;
        Ok(Box::into_raw(Box::new(MorzeReadHandle(handle))))
    })
}

/// # Safety
/// `h` must be null or a live pointer returned by `morze_read_open`.
#[no_mangle]
pub unsafe extern "C" fn morze_read_size(h: *const MorzeReadHandle) -> u64 {
    catch_unwind(AssertUnwindSafe(|| {
        if h.is_null() {
            return 0;
        }
        unsafe { (*h).0.size() }
    }))
    .unwrap_or(0)
}

/// # Safety
/// Pointer arguments must be null or valid; `dst` must be writable for `len` bytes when `len > 0`.
#[no_mangle]
pub unsafe extern "C" fn morze_read_at(
    h: *const MorzeReadHandle,
    fs: *mut MorzeFsClient,
    offset: u64,
    dst: *mut u8,
    len: usize,
    out_read: *mut usize,
) -> i32 {
    run_i32(|| {
        if h.is_null() {
            return Err((MORZE_ERR_INVALID_ARG, "h is null".to_string()));
        }
        let h = unsafe { &*h };
        let fs = mut_ref(fs, "fs")?;
        if len > 0 && dst.is_null() {
            return Err((
                MORZE_ERR_INVALID_ARG,
                format!("dst is null with non-zero len={len}"),
            ));
        }
        let data = h.0.read_at(&mut fs.0, offset, len).map_err(fs_err)?;
        let copy_len = data.len().min(len);
        if !out_read.is_null() {
            unsafe { *out_read = copy_len };
        }
        if copy_len > 0 {
            unsafe {
                ptr::copy_nonoverlapping(data.as_ptr(), dst, copy_len);
            }
        }
        Ok(())
    })
}

/// # Safety
/// `h` must be null or a live pointer returned by `morze_read_open` not freed elsewhere.
#[no_mangle]
pub unsafe extern "C" fn morze_read_close(h: *mut MorzeReadHandle) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if !h.is_null() {
            unsafe {
                drop(Box::from_raw(h));
            }
        }
    }));
}

/// # Safety
/// `anchor_path` must be null or a valid, null-terminated C string.
/// `out_pool` must be null or a valid, writable pointer to a `MorzeFsPool*`.
#[no_mangle]
pub unsafe extern "C" fn morze_pool_open(
    anchor_path: *const c_char,
    max_clients: usize,
    out_pool: *mut *mut MorzeFsPool,
) -> i32 {
    run_i32(|| {
        let path = cstr_arg(anchor_path, "anchor_path")?;
        let out = mut_ref(out_pool, "out_pool")?;
        let anchor = Anchor::load(path)
            .map_err(|e| (MORZE_ERR_IO, format!("failed to load anchor: {e}")))?;
        let pool = FsClientPool::from_anchor(anchor, max_clients);
        *out = Box::into_raw(Box::new(MorzeFsPool(pool)));
        Ok(())
    })
}

/// # Safety
/// `pool` must be null or a live pointer returned by `morze_pool_open` not freed elsewhere.
#[no_mangle]
pub unsafe extern "C" fn morze_pool_close(pool: *mut MorzeFsPool) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if !pool.is_null() {
            unsafe {
                drop(Box::from_raw(pool));
            }
        }
    }));
}

/// # Safety
/// `pool` must be null or a live pointer returned by `morze_pool_open` (safe to share across
/// threads for concurrent calls). `path` must be null or a valid, null-terminated C string.
/// `dst` must be writable for `len` bytes when `len > 0`. `out_read` may be null.
#[no_mangle]
pub unsafe extern "C" fn morze_pool_read_range(
    pool: *mut MorzeFsPool,
    path: *const c_char,
    offset: u64,
    dst: *mut u8,
    len: usize,
    out_read: *mut usize,
) -> i32 {
    run_i32(|| {
        if pool.is_null() {
            return Err((MORZE_ERR_INVALID_ARG, "pool is null".to_string()));
        }
        let pool = unsafe { &*pool };
        let path = cstr_arg(path, "path")?;
        if len > 0 && dst.is_null() {
            return Err((
                MORZE_ERR_INVALID_ARG,
                format!("dst is null with non-zero len={len}"),
            ));
        }
        let data = pool.0.read_range_cached(path, offset, len).map_err(fs_err)?;
        let copy_len = data.len().min(len);
        if !out_read.is_null() {
            unsafe { *out_read = copy_len };
        }
        if copy_len > 0 {
            unsafe {
                ptr::copy_nonoverlapping(data.as_ptr(), dst, copy_len);
            }
        }
        Ok(())
    })
}

/// # Safety
/// `pool` must be null or a live pointer returned by `morze_pool_open` (safe to share across
/// threads). `path` must be null or a valid, null-terminated C string. `data` must be readable
/// for `len` bytes when `len > 0`.
#[no_mangle]
pub unsafe extern "C" fn morze_pool_put_file(
    pool: *mut MorzeFsPool,
    path: *const c_char,
    data: *const u8,
    len: usize,
) -> i32 {
    run_i32(|| {
        if pool.is_null() {
            return Err((MORZE_ERR_INVALID_ARG, "pool is null".to_string()));
        }
        let pool = unsafe { &*pool };
        let path = cstr_arg(path, "path")?;
        let slice = slice_arg(data, len, "data")?;
        let _ = pool.0.put_file(path, slice, None).map_err(fs_err)?;
        Ok(())
    })
}

/// # Safety
/// `pool` must be null or a live pointer returned by `morze_pool_open` (safe to share across
/// threads). `path` must be null or a valid, null-terminated C string. `data` must be readable
/// for `len` bytes when `len > 0`.
#[no_mangle]
pub unsafe extern "C" fn morze_pool_put_file_ec(
    pool: *mut MorzeFsPool,
    path: *const c_char,
    data: *const u8,
    len: usize,
    k: u8,
    m: u8,
    stripe_unit: u32,
) -> i32 {
    run_i32(|| {
        if pool.is_null() {
            return Err((MORZE_ERR_INVALID_ARG, "pool is null".to_string()));
        }
        if k == 0 || m == 0 || stripe_unit == 0 {
            return Err((
                MORZE_ERR_INVALID_ARG,
                format!("invalid EC spec k={k}, m={m}, stripe_unit={stripe_unit}"),
            ));
        }
        let pool = unsafe { &*pool };
        let path = cstr_arg(path, "path")?;
        let slice = slice_arg(data, len, "data")?;
        let prot = ProtectionSpec::Ec { k, m, stripe_unit };
        let _ = pool.0.put_file(path, slice, Some(prot)).map_err(fs_err)?;
        Ok(())
    })
}

/// # Safety
/// `pool` must be null or a live pointer returned by `morze_pool_open` (safe to share across
/// threads). `path` must be null or a valid, null-terminated C string.
#[no_mangle]
pub unsafe extern "C" fn morze_pool_mkdir_p(pool: *mut MorzeFsPool, path: *const c_char) -> i32 {
    run_i32(|| {
        if pool.is_null() {
            return Err((MORZE_ERR_INVALID_ARG, "pool is null".to_string()));
        }
        let pool = unsafe { &*pool };
        let path = cstr_arg(path, "path")?;
        pool.0.mkdir_p(path).map_err(fs_err)
    })
}

/// # Safety
/// `pool` must be null or a live pointer returned by `morze_pool_open` (safe to share across
/// threads). `path` must be null or a valid, null-terminated C string.
#[no_mangle]
pub unsafe extern "C" fn morze_pool_unlink(pool: *mut MorzeFsPool, path: *const c_char) -> i32 {
    run_i32(|| {
        if pool.is_null() {
            return Err((MORZE_ERR_INVALID_ARG, "pool is null".to_string()));
        }
        let pool = unsafe { &*pool };
        let path = cstr_arg(path, "path")?;
        pool.0.unlink(path).map_err(fs_err)
    })
}

/// # Safety
/// `pool` must be null or a live pointer returned by `morze_pool_open` (safe to share across
/// threads). `src` and `dst` must be null or valid, null-terminated C strings.
#[no_mangle]
pub unsafe extern "C" fn morze_pool_rename(
    pool: *mut MorzeFsPool,
    src: *const c_char,
    dst: *const c_char,
) -> i32 {
    run_i32(|| {
        if pool.is_null() {
            return Err((MORZE_ERR_INVALID_ARG, "pool is null".to_string()));
        }
        let pool = unsafe { &*pool };
        let src = cstr_arg(src, "src")?;
        let dst = cstr_arg(dst, "dst")?;
        pool.0.rename(src, dst).map_err(fs_err)
    })
}

/// # Safety
/// `pool` must be null or a live pointer returned by `morze_pool_open` (safe to share across
/// threads). `path` must be null or a valid, null-terminated C string. `out_stat` must be null
/// or a valid, writable pointer to a `MorzeStat`.
#[no_mangle]
pub unsafe extern "C" fn morze_pool_stat(
    pool: *mut MorzeFsPool,
    path: *const c_char,
    out_stat: *mut MorzeStat,
) -> i32 {
    run_i32(|| {
        if pool.is_null() {
            return Err((MORZE_ERR_INVALID_ARG, "pool is null".to_string()));
        }
        let pool = unsafe { &*pool };
        let path = cstr_arg(path, "path")?;
        let out = mut_ref(out_stat, "out_stat")?;
        let ino = pool.0.stat(path).map_err(fs_err)?;
        *out = MorzeStat {
            inode: ino.id,
            kind: match ino.kind {
                InodeKind::Dir => MORZE_KIND_DIR,
                InodeKind::File => MORZE_KIND_FILE,
            },
            uid: ino.meta.uid,
            gid: ino.meta.gid,
            mode: ino.meta.mode,
            size: ino.meta.size,
            ctime_ms: ino.meta.ctime_ms,
            mtime_ms: ino.meta.mtime_ms,
        };
        Ok(())
    })
}

/// # Safety
/// `pool` must be null or a live pointer returned by `morze_pool_open` (safe to share across
/// threads). `path` must be null or a valid, null-terminated C string. `out_json` must be null
/// or a valid, writable pointer to a `MorzeBytes`. Returned bytes must be freed with
/// `morze_bytes_free()`.
#[no_mangle]
pub unsafe extern "C" fn morze_pool_readdir(
    pool: *mut MorzeFsPool,
    path: *const c_char,
    out_json: *mut MorzeBytes,
) -> i32 {
    run_i32(|| {
        if pool.is_null() {
            return Err((MORZE_ERR_INVALID_ARG, "pool is null".to_string()));
        }
        let pool = unsafe { &*pool };
        let path = cstr_arg(path, "path")?;
        let out = mut_ref(out_json, "out_json")?;
        let entries = pool.0.readdir(path).map_err(fs_err)?;
        let bytes = serde_json::to_vec(&entries)
            .map_err(|e| (MORZE_ERR_INTERNAL, format!("json encode failed: {e}")))?;
        *out = MorzeBytes::from_vec(bytes);
        Ok(())
    })
}

/// # Safety
/// `pool` must be null or a live pointer returned by `morze_pool_open` (safe to share across
/// threads). `path` must be null or a valid, null-terminated C string.
#[no_mangle]
pub unsafe extern "C" fn morze_pool_reencode_file(
    pool: *mut MorzeFsPool,
    path: *const c_char,
    k: u8,
    m: u8,
    stripe_unit: u32,
) -> i32 {
    run_i32(|| {
        if pool.is_null() {
            return Err((MORZE_ERR_INVALID_ARG, "pool is null".to_string()));
        }
        let pool = unsafe { &*pool };
        let path = cstr_arg(path, "path")?;
        let target = ProtectionSpec::Ec { k, m, stripe_unit };
        pool.0.reencode_file(path, target).map_err(fs_err)
    })
}

/// # Safety
/// `anchor_path` must be null or a valid, null-terminated C string.
#[no_mangle]
pub unsafe extern "C" fn morze_snode_open_anchor(
    anchor_path: *const c_char,
) -> *mut MorzeSnodeClient {
    run_ptr(|| {
        let path = cstr_arg(anchor_path, "anchor_path").map_err(|(_, m)| m)?;
        let anchor = Anchor::load(path).map_err(|e| format!("failed to load anchor: {e}"))?;
        let client = SnodeClient::from_anchor(&anchor).map_err(|e| e.to_string())?;
        Ok(Box::into_raw(Box::new(MorzeSnodeClient(client))))
    })
}

/// # Safety
/// `sc` must be null or a live pointer returned by `morze_snode_open_anchor` not freed elsewhere.
#[no_mangle]
pub unsafe extern "C" fn morze_snode_close(sc: *mut MorzeSnodeClient) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if !sc.is_null() {
            unsafe {
                drop(Box::from_raw(sc));
            }
        }
    }));
}

/// # Safety
/// Pointer arguments must be null or valid; `data` must be readable for `len` bytes when `len > 0`.
#[no_mangle]
pub unsafe extern "C" fn morze_snode_put(
    sc: *mut MorzeSnodeClient,
    pool_id: u32,
    chunk_lo: u64,
    chunk_hi: u64,
    data: *const u8,
    len: usize,
    rep_n: u8,
    rep_w: u8,
) -> i32 {
    run_i32(|| {
        let sc = mut_ref(sc, "sc")?;
        let slice = slice_arg(data, len, "data")?;
        let prot = protection_from_rep(rep_n, rep_w)?;
        let chunk_id = chunk_id_from_parts(chunk_lo, chunk_hi);
        let _ = sc
            .0
            .put_replicated(pool_id, chunk_id, slice, &prot)
            .map_err(snode_err)?;
        Ok(())
    })
}

/// # Safety
/// Pointer arguments must be null or valid and exclusively accessed for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn morze_snode_get(
    sc: *mut MorzeSnodeClient,
    pool_id: u32,
    chunk_lo: u64,
    chunk_hi: u64,
    rep_n: u8,
    rep_w: u8,
    out_bytes: *mut MorzeBytes,
) -> i32 {
    run_i32(|| {
        let sc = mut_ref(sc, "sc")?;
        let out = mut_ref(out_bytes, "out_bytes")?;
        let prot = protection_from_rep(rep_n, rep_w)?;
        let chunk_id = chunk_id_from_parts(chunk_lo, chunk_hi);
        let data = sc
            .0
            .get_replicated(pool_id, chunk_id, &prot)
            .map_err(snode_err)?;
        *out = MorzeBytes::from_vec(data);
        Ok(())
    })
}

/// # Safety
/// Pointer arguments must be null or valid; `data` must be readable for `len` bytes when `len > 0`.
#[no_mangle]
pub unsafe extern "C" fn morze_snode_append(
    sc: *mut MorzeSnodeClient,
    pool_id: u32,
    chunk_lo: u64,
    chunk_hi: u64,
    offset: u64,
    data: *const u8,
    len: usize,
    rep_n: u8,
    rep_w: u8,
    out_new_len: *mut u64,
) -> i32 {
    run_i32(|| {
        let sc = mut_ref(sc, "sc")?;
        let slice = slice_arg(data, len, "data")?;
        let prot = protection_from_rep(rep_n, rep_w)?;
        let chunk_id = chunk_id_from_parts(chunk_lo, chunk_hi);
        let new_len = sc
            .0
            .append_replicated(pool_id, chunk_id, offset, slice, &prot)
            .map_err(snode_err)?;
        if !out_new_len.is_null() {
            unsafe { *out_new_len = new_len };
        }
        Ok(())
    })
}

/// # Safety
/// Pointer arguments must be null or valid and exclusively accessed for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn morze_snode_seal(
    sc: *mut MorzeSnodeClient,
    pool_id: u32,
    chunk_lo: u64,
    chunk_hi: u64,
    rep_n: u8,
    rep_w: u8,
    out_len: *mut u64,
) -> i32 {
    run_i32(|| {
        let sc = mut_ref(sc, "sc")?;
        let prot = protection_from_rep(rep_n, rep_w)?;
        let chunk_id = chunk_id_from_parts(chunk_lo, chunk_hi);
        let final_len = sc
            .0
            .seal_replicated(pool_id, chunk_id, &prot)
            .map_err(snode_err)?;
        if !out_len.is_null() {
            unsafe { *out_len = final_len };
        }
        Ok(())
    })
}

/// # Safety
/// Pointer arguments must be null or valid and exclusively accessed for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn morze_snode_delete(
    sc: *mut MorzeSnodeClient,
    pool_id: u32,
    chunk_lo: u64,
    chunk_hi: u64,
    rep_n: u8,
    rep_w: u8,
) -> i32 {
    run_i32(|| {
        let sc = mut_ref(sc, "sc")?;
        let prot = protection_from_rep(rep_n, rep_w)?;
        let chunk_id = chunk_id_from_parts(chunk_lo, chunk_hi);
        let _ = sc
            .0
            .delete_replicated(pool_id, chunk_id, &prot)
            .map_err(snode_err)?;
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn last_error_str() -> String {
        unsafe { CStr::from_ptr(morze_last_error()) }
            .to_string_lossy()
            .into_owned()
    }

    #[test]
    fn test_null_pointer_safety_and_error_strings() {
        unsafe {
            assert!(morze_fs_open_anchor(ptr::null()).is_null());
            assert!(last_error_str().contains("anchor_path"));

            assert!(morze_fs_open_peers(ptr::null()).is_null());
            assert!(last_error_str().contains("peers_csv"));

            assert!(morze_snode_open_anchor(ptr::null()).is_null());
            assert!(last_error_str().contains("anchor_path"));

            assert_eq!(morze_fs_init_root(ptr::null_mut(), 1), MORZE_ERR_INVALID_ARG);
            assert!(last_error_str().contains("fs"));

            assert_eq!(
                morze_fs_mkdir(ptr::null_mut(), ptr::null(), ptr::null_mut()),
                MORZE_ERR_INVALID_ARG
            );
            assert_eq!(
                morze_fs_read_into(
                    ptr::null_mut(),
                    ptr::null(),
                    ptr::null_mut(),
                    0,
                    ptr::null_mut()
                ),
                MORZE_ERR_INVALID_ARG
            );
            assert_eq!(
                morze_append_close(ptr::null_mut(), ptr::null_mut(), ptr::null_mut()),
                MORZE_ERR_INVALID_ARG
            );
            assert_eq!(
                morze_snode_put(ptr::null_mut(), 1, 0, 0, ptr::null(), 0, 3, 2),
                MORZE_ERR_INVALID_ARG
            );
            assert_eq!(
                morze_snode_get(ptr::null_mut(), 1, 0, 0, 3, 2, ptr::null_mut()),
                MORZE_ERR_INVALID_ARG
            );
            assert_eq!(
                morze_snode_delete(ptr::null_mut(), 1, 0, 0, 3, 2),
                MORZE_ERR_INVALID_ARG
            );
            assert!(morze_read_open(ptr::null_mut(), ptr::null()).is_null());
            assert_eq!(morze_read_size(ptr::null()), 0);
            assert_eq!(
                morze_read_at(
                    ptr::null(),
                    ptr::null_mut(),
                    0,
                    ptr::null_mut(),
                    0,
                    ptr::null_mut()
                ),
                MORZE_ERR_INVALID_ARG
            );
            assert_eq!(
                morze_fs_read_range(
                    ptr::null_mut(),
                    ptr::null(),
                    0,
                    ptr::null_mut(),
                    0,
                    ptr::null_mut()
                ),
                MORZE_ERR_INVALID_ARG
            );
            assert_eq!(
                morze_fs_lock_file(ptr::null_mut(), ptr::null(), 1, 1000, ptr::null_mut()),
                MORZE_ERR_INVALID_ARG
            );
            assert_eq!(
                morze_fs_unlock_file(ptr::null_mut(), ptr::null(), 1),
                MORZE_ERR_INVALID_ARG
            );
            assert_eq!(
                morze_pool_put_file_ec(ptr::null_mut(), ptr::null(), ptr::null(), 0, 5, 2, 4096),
                MORZE_ERR_INVALID_ARG
            );
            assert_eq!(
                morze_pool_mkdir_p(ptr::null_mut(), ptr::null()),
                MORZE_ERR_INVALID_ARG
            );
            assert_eq!(
                morze_pool_unlink(ptr::null_mut(), ptr::null()),
                MORZE_ERR_INVALID_ARG
            );
            assert_eq!(
                morze_pool_rename(ptr::null_mut(), ptr::null(), ptr::null()),
                MORZE_ERR_INVALID_ARG
            );
            assert_eq!(
                morze_pool_stat(ptr::null_mut(), ptr::null(), ptr::null_mut()),
                MORZE_ERR_INVALID_ARG
            );
            assert_eq!(
                morze_pool_readdir(ptr::null_mut(), ptr::null(), ptr::null_mut()),
                MORZE_ERR_INVALID_ARG
            );

            // Close/free on null must be no-ops.
            morze_fs_close(ptr::null_mut());
            morze_append_free(ptr::null_mut());
            morze_read_close(ptr::null_mut());
            morze_snode_close(ptr::null_mut());
        }
    }

    #[test]
    fn test_bytes_roundtrip_and_free() {
        let data = b"hello morze ffi".to_vec();
        let buf = MorzeBytes::from_vec(data.clone());
        assert!(!buf.ptr.is_null());
        assert_eq!(buf.len, data.len());
        assert!(buf.cap >= data.len());
        let observed = unsafe { std::slice::from_raw_parts(buf.ptr, buf.len) };
        assert_eq!(observed, data.as_slice());
        morze_bytes_free(buf);

        // Empty / null MorzeBytes free must be safe.
        morze_bytes_free(MorzeBytes {
            ptr: ptr::null_mut(),
            len: 0,
            cap: 0,
        });
    }

    #[test]
    fn test_slice_arg_empty_with_null() {
        assert_eq!(slice_arg(ptr::null(), 0, "data").unwrap(), &[] as &[u8]);
        assert!(slice_arg(ptr::null(), 4, "data").is_err());
    }

    #[test]
    fn test_append_opts_mapping() {
        let def = map_append_opts(MorzeAppendOpts {
            rep_n: 0,
            rep_w: 0,
            commit_mode: MORZE_COMMIT_DEFAULT,
            max_chunk_bytes: 0,
        })
        .unwrap();
        assert!(def.protection.is_none());
        assert!(def.commit_mode.is_none());
        assert!(def.max_chunk_bytes.is_none());

        let custom = map_append_opts(MorzeAppendOpts {
            rep_n: 3,
            rep_w: 2,
            commit_mode: MORZE_COMMIT_ON_SEAL_OR_ROLLOVER,
            max_chunk_bytes: 1024,
        })
        .unwrap();
        assert_eq!(
            custom.protection,
            Some(ProtectionSpec::Replicate { n: 3, w: 2 })
        );
        assert_eq!(custom.commit_mode, Some(AppendCommitMode::OnSealOrRollover));
        assert_eq!(custom.max_chunk_bytes, Some(1024));

        assert!(map_append_opts(MorzeAppendOpts {
            rep_n: 2,
            rep_w: 3,
            commit_mode: MORZE_COMMIT_PER_FLUSH,
            max_chunk_bytes: 0,
        })
        .is_err());
        assert!(map_append_opts(MorzeAppendOpts {
            rep_n: 3,
            rep_w: 2,
            commit_mode: 99,
            max_chunk_bytes: 0,
        })
        .is_err());
    }

    #[test]
    fn test_chunk_id_conversion() {
        let lo = 0x0123_4567_89ab_cdefu64;
        let hi = 0xfedc_ba98_7654_3210u64;
        let id = chunk_id_from_parts(lo, hi);
        assert_eq!(id as u64, lo);
        assert_eq!((id >> 64) as u64, hi);
        assert_eq!(id, 0xfedc_ba98_7654_3210_0123_4567_89ab_cdefu128);
    }

    #[test]
    fn test_parse_peers_csv() {
        let anchor = parse_peers_csv("127.0.0.1:9001, 127.0.0.1:9002").unwrap();
        assert_eq!(anchor.peers.len(), 2);
        assert_eq!(anchor.peers[0].id, 1);
        assert_eq!(anchor.peers[0].addr, "127.0.0.1:9001");
        assert_eq!(anchor.peers[1].id, 2);
        assert_eq!(anchor.peers[1].addr, "127.0.0.1:9002");
        assert!(parse_peers_csv(" , ").is_err());
    }

    #[test]
    fn test_map_snode_err_not_found_code() {
        let nf = SnodeClientError::Rpc {
            code: CODE_NOT_FOUND,
            message: "missing chunk".to_string(),
        };
        assert_eq!(map_snode_err(&nf), MORZE_ERR_NOT_FOUND);

        let old_dead_code = SnodeClientError::Rpc {
            code: 0x2,
            message: "other error".to_string(),
        };
        assert_eq!(map_snode_err(&old_dead_code), MORZE_ERR_IO);
    }
}
