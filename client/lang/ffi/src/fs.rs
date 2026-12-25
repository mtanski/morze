//! C ABI bindings for `morze-fs-client` (`FsClient`, `AppendHandle`, `ReadHandle`).

use std::os::raw::c_char;
use std::ptr;

use lfsnode::model::{AppendCommitMode, Inode, InodeKind};
use lfsnode_server::fsck::check_cluster;
use lfsnode_server::{CnodeCoordClient, SnodeShardStore};
use morze_fs_client::{AppendHandle, AppendOpts, FsClient, ReadHandle};

use crate::cnode::{load_anchor_arg, parse_peers_csv, parse_rdma_client_config, protection_from_rep};
use crate::error::{
    const_ref, cstr_arg, fs_err, mut_ref, run_i32, run_ptr, run_val, run_void, slice_arg,
    validate_mut_buf, FfiResult, MorzeBytes, MORZE_ERR_INTERNAL, MORZE_ERR_INVALID_ARG,
    MORZE_ERR_IO,
};

pub const MORZE_COMMIT_DEFAULT: u8 = 0;
pub const MORZE_COMMIT_PER_FLUSH: u8 = 1;
pub const MORZE_COMMIT_ON_SEAL_OR_ROLLOVER: u8 = 2;

pub const MORZE_KIND_DIR: u8 = 0;
pub const MORZE_KIND_FILE: u8 = 1;

pub struct MorzeFsClient(pub(crate) FsClient);
pub struct MorzeAppendHandle(AppendHandle);
pub struct MorzeReadHandle(ReadHandle);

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

pub(crate) fn stat_from_inode(ino: &Inode) -> MorzeStat {
    MorzeStat {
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
    }
}

pub(crate) fn map_append_opts(opts: MorzeAppendOpts) -> FfiResult<AppendOpts> {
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

/// # Safety
/// `anchor_path` must be null or a valid, null-terminated C string.
#[no_mangle]
pub unsafe extern "C" fn morze_fs_open_anchor(anchor_path: *const c_char) -> *mut MorzeFsClient {
    run_ptr(|| {
        let anchor = load_anchor_arg(anchor_path)?;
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
    run_void(|| {
        if !fs.is_null() {
            unsafe {
                drop(Box::from_raw(fs));
            }
        }
    });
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
        let _ = fs.0.unlink_and_gc(path).map_err(fs_err)?;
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
        *out = stat_from_inode(&ino);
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
        validate_mut_buf(dst, dst_cap, "dst")?;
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
        validate_mut_buf(dst, len, "dst")?;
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
    lease_epoch: u64,
) -> i32 {
    run_i32(|| {
        let fs = mut_ref(fs, "fs")?;
        let path = cstr_arg(path, "path")?;
        fs.0.unlock_file(path, owner_id, lease_epoch)
            .map_err(fs_err)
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
        let anchor = fs.0.anchor();
        let coord = CnodeCoordClient::from_anchor(anchor)
            .map_err(|e| (MORZE_ERR_IO, format!("failed to init cnode coord: {e}")))?;
        let store = SnodeShardStore::from_anchor(anchor)
            .map_err(|e| (MORZE_ERR_IO, format!("failed to init snode store: {e}")))?;
        let report = check_cluster(&coord, &store);
        *out = MorzeFsckReport {
            shards_checked: report.shards_checked,
            inodes_checked: report.inodes_checked,
            issue_count: report.issues.len(),
        };
        Ok(())
    })
}

/// Enable RDMA on the underlying `SnodeClient` owned by `client`.
///
/// # Safety
/// Pointer arguments must be null or valid and exclusively accessed for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn morze_fs_enable_rdma(
    client: *mut MorzeFsClient,
    dev_name: *const c_char,
    gid_index: i32,
    threshold_bytes: usize,
) -> i32 {
    run_i32(|| {
        let client = mut_ref(client, "client")?;
        let cfg = parse_rdma_client_config(dev_name, gid_index, threshold_bytes)?;
        client.0.snode_mut().enable_rdma(cfg);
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
    run_void(|| {
        if !h.is_null() {
            unsafe {
                drop(Box::from_raw(h));
            }
        }
    });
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
    run_val(0, || {
        if h.is_null() {
            return 0;
        }
        unsafe { (*h).0.size() }
    })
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
        let h = const_ref(h, "h")?;
        let fs = mut_ref(fs, "fs")?;
        validate_mut_buf(dst, len, "dst")?;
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
    run_void(|| {
        if !h.is_null() {
            unsafe {
                drop(Box::from_raw(h));
            }
        }
    });
}
