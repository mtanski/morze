//! Thread-safe pooled filesystem client C ABI bindings (`MorzeFsPool`).

use std::collections::HashMap;
use std::os::raw::c_char;
use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};

use morze_fs_client::FsClientPool;

use crate::cnode::{ec_protection, load_anchor_arg, ulrc_protection};
use crate::error::{
    cstr_arg, fs_err, mut_ref, run_i32, run_void, set_error, slice_arg, validate_mut_buf,
    FfiResult, MorzeBytes, MORZE_ERR_INTERNAL, MORZE_ERR_INVALID_ARG,
};
use crate::fs::{stat_from_inode, MorzeStat};

pub struct MorzeFsPool {
    pub(crate) inner: FsClientPool,
    pub(crate) closed: AtomicBool,
    pub(crate) in_flight: Mutex<usize>,
    pub(crate) zero_in_flight: Condvar,
}

fn pool_table() -> &'static Mutex<HashMap<usize, Arc<MorzeFsPool>>> {
    static TABLE: OnceLock<Mutex<HashMap<usize, Arc<MorzeFsPool>>>> = OnceLock::new();
    TABLE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn next_pool_handle() -> usize {
    static NEXT: AtomicUsize = AtomicUsize::new(1);
    loop {
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        if id != 0 {
            return id;
        }
    }
}

pub(crate) fn register_pool(pool: MorzeFsPool) -> *mut MorzeFsPool {
    let key = next_pool_handle();
    let mut table = pool_table().lock().unwrap_or_else(|e| e.into_inner());
    table.insert(key, Arc::new(pool));
    key as *mut MorzeFsPool
}

pub(crate) struct PoolGuard {
    pool: Arc<MorzeFsPool>,
}

impl PoolGuard {
    pub(crate) fn acquire(raw: *mut MorzeFsPool) -> FfiResult<Self> {
        if raw.is_null() {
            return Err((MORZE_ERR_INVALID_ARG, "pool is null".to_string()));
        }
        let pool = {
            let table = pool_table().lock().unwrap_or_else(|e| e.into_inner());
            table.get(&(raw as usize)).cloned()
        }
        .ok_or_else(|| (MORZE_ERR_INVALID_ARG, "pool is closed".to_string()))?;
        let mut count = pool.in_flight.lock().unwrap_or_else(|e| e.into_inner());
        if pool.closed.load(Ordering::Acquire) {
            return Err((MORZE_ERR_INVALID_ARG, "pool is closed".to_string()));
        }
        *count += 1;
        drop(count);
        Ok(Self { pool })
    }
}

impl Drop for PoolGuard {
    fn drop(&mut self) {
        let mut count = self
            .pool
            .in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *count = count.saturating_sub(1);
        if *count == 0 {
            self.pool.zero_in_flight.notify_all();
        }
    }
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
        let anchor = load_anchor_arg(anchor_path).map_err(|m| (MORZE_ERR_INVALID_ARG, m))?;
        let out = mut_ref(out_pool, "out_pool")?;
        let pool = FsClientPool::from_anchor(anchor, max_clients);
        *out = register_pool(MorzeFsPool {
            inner: pool,
            closed: AtomicBool::new(false),
            in_flight: Mutex::new(0),
            zero_in_flight: Condvar::new(),
        });
        Ok(())
    })
}

/// # Safety
/// `pool` must be null or a handle returned by `morze_pool_open`.
#[no_mangle]
pub unsafe extern "C" fn morze_pool_close(pool: *mut MorzeFsPool) {
    run_void(|| {
        if pool.is_null() {
            return;
        }
        let pool_arc = {
            let mut table = pool_table().lock().unwrap_or_else(|e| e.into_inner());
            table.remove(&(pool as usize))
        };
        let Some(pool_arc) = pool_arc else {
            set_error("pool already closed");
            return;
        };
        let mut count = pool_arc.in_flight.lock().unwrap_or_else(|e| e.into_inner());
        pool_arc.closed.store(true, Ordering::SeqCst);
        while *count > 0 {
            count = pool_arc
                .zero_in_flight
                .wait(count)
                .unwrap_or_else(|e| e.into_inner());
        }
        drop(count);
        drop(pool_arc);
    });
}

/// # Safety
/// `pool` must be null or a live pointer returned by `morze_pool_open`.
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
        let guard = PoolGuard::acquire(pool)?;
        let path = cstr_arg(path, "path")?;
        validate_mut_buf(dst, len, "dst")?;
        let data = guard
            .pool
            .inner
            .read_range_cached(path, offset, len)
            .map_err(fs_err)?;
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
/// `pool` must be null or a live pointer returned by `morze_pool_open`.
#[no_mangle]
pub unsafe extern "C" fn morze_pool_put_file(
    pool: *mut MorzeFsPool,
    path: *const c_char,
    data: *const u8,
    len: usize,
) -> i32 {
    run_i32(|| {
        let guard = PoolGuard::acquire(pool)?;
        let path = cstr_arg(path, "path")?;
        let slice = slice_arg(data, len, "data")?;
        let _ = guard.pool.inner.put_file(path, slice, None).map_err(fs_err)?;
        Ok(())
    })
}

/// # Safety
/// `pool` must be null or a live pointer returned by `morze_pool_open`.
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
        let guard = PoolGuard::acquire(pool)?;
        let prot = ec_protection(k, m, stripe_unit)?;
        let path = cstr_arg(path, "path")?;
        let slice = slice_arg(data, len, "data")?;
        let _ = guard
            .pool
            .inner
            .put_file(path, slice, Some(prot))
            .map_err(fs_err)?;
        Ok(())
    })
}

/// # Safety
/// `pool` must be null or a live pointer returned by `morze_pool_open`.
#[no_mangle]
pub unsafe extern "C" fn morze_pool_put_file_ulrc(
    pool: *mut MorzeFsPool,
    path: *const c_char,
    data: *const u8,
    len: usize,
    k: u8,
    l: u8,
    g: u8,
    stripe_unit: u32,
) -> i32 {
    run_i32(|| {
        let guard = PoolGuard::acquire(pool)?;
        let prot = ulrc_protection(k, l, g, stripe_unit)?;
        let path = cstr_arg(path, "path")?;
        let slice = slice_arg(data, len, "data")?;
        let _ = guard
            .pool
            .inner
            .put_file(path, slice, Some(prot))
            .map_err(fs_err)?;
        Ok(())
    })
}

/// # Safety
/// `pool` must be null or a live pointer returned by `morze_pool_open`.
#[no_mangle]
pub unsafe extern "C" fn morze_pool_mkdir_p(pool: *mut MorzeFsPool, path: *const c_char) -> i32 {
    run_i32(|| {
        let guard = PoolGuard::acquire(pool)?;
        let path = cstr_arg(path, "path")?;
        guard.pool.inner.mkdir_p(path).map_err(fs_err)
    })
}

/// # Safety
/// `pool` must be null or a live pointer returned by `morze_pool_open`.
#[no_mangle]
pub unsafe extern "C" fn morze_pool_unlink(pool: *mut MorzeFsPool, path: *const c_char) -> i32 {
    run_i32(|| {
        let guard = PoolGuard::acquire(pool)?;
        let path = cstr_arg(path, "path")?;
        guard.pool.inner.unlink(path).map_err(fs_err)
    })
}

/// # Safety
/// `pool` must be null or a live pointer returned by `morze_pool_open`.
#[no_mangle]
pub unsafe extern "C" fn morze_pool_rename(
    pool: *mut MorzeFsPool,
    src: *const c_char,
    dst: *const c_char,
) -> i32 {
    run_i32(|| {
        let guard = PoolGuard::acquire(pool)?;
        let src = cstr_arg(src, "src")?;
        let dst = cstr_arg(dst, "dst")?;
        guard.pool.inner.rename(src, dst).map_err(fs_err)
    })
}

/// # Safety
/// `pool` must be null or a live pointer returned by `morze_pool_open`.
#[no_mangle]
pub unsafe extern "C" fn morze_pool_stat(
    pool: *mut MorzeFsPool,
    path: *const c_char,
    out_stat: *mut MorzeStat,
) -> i32 {
    run_i32(|| {
        let guard = PoolGuard::acquire(pool)?;
        let path = cstr_arg(path, "path")?;
        let out = mut_ref(out_stat, "out_stat")?;
        let ino = guard.pool.inner.stat(path).map_err(fs_err)?;
        *out = stat_from_inode(&ino);
        Ok(())
    })
}

/// # Safety
/// `pool` must be null or a live pointer returned by `morze_pool_open`.
#[no_mangle]
pub unsafe extern "C" fn morze_pool_readdir(
    pool: *mut MorzeFsPool,
    path: *const c_char,
    out_json: *mut MorzeBytes,
) -> i32 {
    run_i32(|| {
        let guard = PoolGuard::acquire(pool)?;
        let path = cstr_arg(path, "path")?;
        let out = mut_ref(out_json, "out_json")?;
        let entries = guard.pool.inner.readdir(path).map_err(fs_err)?;
        let bytes = serde_json::to_vec(&entries)
            .map_err(|e| (MORZE_ERR_INTERNAL, format!("json encode failed: {e}")))?;
        *out = MorzeBytes::from_vec(bytes);
        Ok(())
    })
}

/// # Safety
/// `pool` must be null or a live pointer returned by `morze_pool_open`.
#[no_mangle]
pub unsafe extern "C" fn morze_pool_reencode_file(
    pool: *mut MorzeFsPool,
    path: *const c_char,
    k: u8,
    m: u8,
    stripe_unit: u32,
) -> i32 {
    run_i32(|| {
        let guard = PoolGuard::acquire(pool)?;
        let target = ec_protection(k, m, stripe_unit)?;
        let path = cstr_arg(path, "path")?;
        guard.pool.inner.reencode_file(path, target).map_err(fs_err)
    })
}

/// # Safety
/// `pool` must be null or a live pointer returned by `morze_pool_open`.
#[no_mangle]
pub unsafe extern "C" fn morze_pool_reencode_file_ulrc(
    pool: *mut MorzeFsPool,
    path: *const c_char,
    k: u8,
    l: u8,
    g: u8,
    stripe_unit: u32,
) -> i32 {
    run_i32(|| {
        let guard = PoolGuard::acquire(pool)?;
        let target = ulrc_protection(k, l, g, stripe_unit)?;
        let path = cstr_arg(path, "path")?;
        guard.pool.inner.reencode_file(path, target).map_err(fs_err)
    })
}
