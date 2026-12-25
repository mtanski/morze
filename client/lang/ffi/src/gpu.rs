//! C ABI bindings for `morze-gpu-rdma` (`GpuSnodeClient`, `GpuFsClient`).

use std::ffi::c_void;
use std::os::raw::c_char;

use morze_fs_client::FsClient;
use morze_gpu_rdma::{GpuFsClient, GpuRdmaConfig, GpuSnodeClient};
use morze_snode_client::SnodeClient;

use crate::cnode::{chunk_id_from_parts, parse_anchor_json_arg, parse_gpu_mode, protection_from_rep};
use crate::error::{
    cstr_arg, gpu_err, mut_ref, opt_cstr_arg, run_i32, run_ptr, run_val, validate_gpu_ptr,
    MORZE_ERR_INVALID_ARG,
};

pub const MORZE_GPU_RDMA_STRICT: u8 = 0;
pub const MORZE_GPU_RDMA_ALLOW_HOST_STAGING: u8 = 1;

pub struct MorzeGpuSnodeClient(GpuSnodeClient);
pub struct MorzeGpuFsClient(GpuFsClient);

fn build_gpu_config(
    rdma_dev: *const c_char,
    gpu_mode: u8,
    allow_peermem: u8,
) -> Result<GpuRdmaConfig, String> {
    let dev_opt = opt_cstr_arg(rdma_dev, "rdma_dev")
        .map_err(|(_, m)| m)?
        .map(str::to_string);
    let mode = parse_gpu_mode(gpu_mode)?;
    Ok(GpuRdmaConfig {
        mode,
        rdma_device: dev_opt,
        rdma_port: 1,
        rdma_netdev: None,
        gid_index: None,
        allow_peermem: allow_peermem != 0,
    })
}

/// Return `1` if `libcuda.so.1` can be loaded at runtime, else `0`.
#[no_mangle]
pub extern "C" fn morze_gpu_rdma_available() -> i32 {
    run_val(0, || i32::from(morze_gpu_rdma::gpu_rdma_available()))
}

/// Open a GPUDirect RDMA `snode` client from anchor JSON.
///
/// # Safety
/// `anchor_json` must be null or a valid, null-terminated C string.
/// `rdma_dev` may be null or a valid, null-terminated C string.
#[no_mangle]
pub unsafe extern "C" fn morze_gpu_snode_open(
    anchor_json: *const c_char,
    rdma_dev: *const c_char,
    gpu_mode: u8,
    allow_peermem: u8,
) -> *mut MorzeGpuSnodeClient {
    run_ptr(|| {
        let anchor = parse_anchor_json_arg(anchor_json)?;
        let cfg = build_gpu_config(rdma_dev, gpu_mode, allow_peermem)?;
        let snode = SnodeClient::from_anchor(&anchor).map_err(|e| e.to_string())?;
        let gpu_snode = GpuSnodeClient::new(snode, cfg).map_err(|e| e.to_string())?;
        Ok(Box::into_raw(Box::new(MorzeGpuSnodeClient(gpu_snode))))
    })
}

/// Close and free a `MorzeGpuSnodeClient` handle. Passing null is a no-op returning `MORZE_OK`.
///
/// # Safety
/// `client` must be null or a live pointer returned by `morze_gpu_snode_open` not closed elsewhere.
#[no_mangle]
pub unsafe extern "C" fn morze_gpu_snode_close(client: *mut MorzeGpuSnodeClient) -> i32 {
    run_i32(|| {
        if client.is_null() {
            return Ok(());
        }
        let mut boxed = unsafe { Box::from_raw(client) };
        boxed.0.close().map_err(gpu_err)
    })
}

/// Read a replicated chunk into GPU device memory `[gpu_dev_ptr, gpu_dev_ptr + len)`.
///
/// # Safety
/// `gpu_dev_ptr` must reference at least `len` writable CUDA device bytes.
#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub unsafe extern "C" fn morze_gpu_snode_get_into_ptr(
    client: *mut MorzeGpuSnodeClient,
    pool_id: u32,
    chunk_lo: u64,
    chunk_hi: u64,
    rep_n: u8,
    rep_w: u8,
    gpu_dev_ptr: *mut c_void,
    len: usize,
    cuda_stream: *mut c_void,
    out_bytes_read: *mut usize,
) -> i32 {
    run_i32(|| {
        let client = mut_ref(client, "client")?;
        let prot = protection_from_rep(rep_n, rep_w)?;
        let dev_ptr = validate_gpu_ptr(gpu_dev_ptr, len, "gpu_dev_ptr")?;
        let chunk_id = chunk_id_from_parts(chunk_lo, chunk_hi);
        let (read_len, _kind) = unsafe {
            client
                .0
                .get_into_gpu(pool_id, chunk_id, &prot, dev_ptr, len, cuda_stream as u64)
        }
        .map_err(gpu_err)?;
        if !out_bytes_read.is_null() {
            unsafe { *out_bytes_read = read_len };
        }
        Ok(())
    })
}

/// Read a byte range of a replicated chunk into GPU device memory.
///
/// # Safety
/// `gpu_dev_ptr` must reference at least `len` writable CUDA device bytes.
#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub unsafe extern "C" fn morze_gpu_snode_get_range_into_ptr(
    client: *mut MorzeGpuSnodeClient,
    pool_id: u32,
    chunk_lo: u64,
    chunk_hi: u64,
    offset: u64,
    req_len: u32,
    rep_n: u8,
    rep_w: u8,
    gpu_dev_ptr: *mut c_void,
    len: usize,
    cuda_stream: *mut c_void,
    out_bytes_read: *mut usize,
) -> i32 {
    run_i32(|| {
        let client = mut_ref(client, "client")?;
        let prot = protection_from_rep(rep_n, rep_w)?;
        let dev_ptr = validate_gpu_ptr(gpu_dev_ptr, len, "gpu_dev_ptr")?;
        let chunk_id = chunk_id_from_parts(chunk_lo, chunk_hi);
        let (read_len, _kind) = unsafe {
            client.0.get_range_into_gpu(
                pool_id,
                chunk_id,
                offset,
                req_len,
                &prot,
                dev_ptr,
                len,
                cuda_stream as u64,
            )
        }
        .map_err(gpu_err)?;
        if !out_bytes_read.is_null() {
            unsafe { *out_bytes_read = read_len };
        }
        Ok(())
    })
}

/// Write a replicated chunk from GPU device memory `[gpu_dev_ptr, gpu_dev_ptr + len)`.
///
/// # Safety
/// `gpu_dev_ptr` must reference at least `len` readable CUDA device bytes.
#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub unsafe extern "C" fn morze_gpu_snode_put_from_ptr(
    client: *mut MorzeGpuSnodeClient,
    pool_id: u32,
    chunk_lo: u64,
    chunk_hi: u64,
    rep_n: u8,
    rep_w: u8,
    gpu_dev_ptr: *const c_void,
    len: usize,
    cuda_stream: *mut c_void,
) -> i32 {
    run_i32(|| {
        let client = mut_ref(client, "client")?;
        let prot = protection_from_rep(rep_n, rep_w)?;
        let dev_ptr = validate_gpu_ptr(gpu_dev_ptr, len, "gpu_dev_ptr")?;
        let chunk_id = chunk_id_from_parts(chunk_lo, chunk_hi);
        let (_acked, _kind) = unsafe {
            client
                .0
                .put_from_gpu(pool_id, chunk_id, &prot, dev_ptr, len, cuda_stream as u64)
        }
        .map_err(gpu_err)?;
        Ok(())
    })
}

/// Append bytes from GPU device memory `[gpu_dev_ptr, gpu_dev_ptr + len)` to a replicated chunk.
///
/// # Safety
/// `gpu_dev_ptr` must reference at least `len` readable CUDA device bytes.
#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub unsafe extern "C" fn morze_gpu_snode_append_from_ptr(
    client: *mut MorzeGpuSnodeClient,
    pool_id: u32,
    chunk_lo: u64,
    chunk_hi: u64,
    offset: u64,
    rep_n: u8,
    rep_w: u8,
    gpu_dev_ptr: *const c_void,
    len: usize,
    cuda_stream: *mut c_void,
    out_new_len: *mut u64,
) -> i32 {
    run_i32(|| {
        let client = mut_ref(client, "client")?;
        let prot = protection_from_rep(rep_n, rep_w)?;
        let dev_ptr = validate_gpu_ptr(gpu_dev_ptr, len, "gpu_dev_ptr")?;
        let chunk_id = chunk_id_from_parts(chunk_lo, chunk_hi);
        let (new_len, _kind) = unsafe {
            client.0.append_from_gpu(
                pool_id,
                chunk_id,
                offset,
                &prot,
                dev_ptr,
                len,
                cuda_stream as u64,
            )
        }
        .map_err(gpu_err)?;
        if !out_new_len.is_null() {
            unsafe { *out_new_len = new_len };
        }
        Ok(())
    })
}

/// Evict and deregister all idle cached GPU MRs matching `dev_ptr` on a `MorzeGpuSnodeClient`.
///
/// # Safety
/// `client` must be null or a live pointer returned by `morze_gpu_snode_open`.
/// `out_evicted` must be null or writable for one `size_t`.
#[no_mangle]
pub unsafe extern "C" fn morze_gpu_snode_evict_ptr(
    client: *mut MorzeGpuSnodeClient,
    dev_ptr: u64,
    out_evicted: *mut usize,
) -> i32 {
    run_i32(|| {
        let client = mut_ref(client, "client")?;
        if dev_ptr == 0 {
            return Err((
                MORZE_ERR_INVALID_ARG,
                "dev_ptr must be non-zero".to_string(),
            ));
        }
        let evicted = client.0.evict_ptr(dev_ptr).map_err(gpu_err)?;
        if !out_evicted.is_null() {
            unsafe { *out_evicted = evicted };
        }
        Ok(())
    })
}

/// Open a GPUDirect RDMA filesystem client from anchor JSON.
///
/// # Safety
/// `anchor_json` must be null or a valid, null-terminated C string.
/// `rdma_dev` may be null or a valid, null-terminated C string.
#[no_mangle]
pub unsafe extern "C" fn morze_gpu_fs_open(
    anchor_json: *const c_char,
    rdma_dev: *const c_char,
    gpu_mode: u8,
    allow_peermem: u8,
) -> *mut MorzeGpuFsClient {
    run_ptr(|| {
        let anchor = parse_anchor_json_arg(anchor_json)?;
        let cfg = build_gpu_config(rdma_dev, gpu_mode, allow_peermem)?;
        let fs = FsClient::from_anchor(&anchor).map_err(|e| e.to_string())?;
        let gpu_fs = GpuFsClient::new(fs, cfg).map_err(|e| e.to_string())?;
        Ok(Box::into_raw(Box::new(MorzeGpuFsClient(gpu_fs))))
    })
}

/// Close and free a `MorzeGpuFsClient` handle. Passing null is a no-op returning `MORZE_OK`.
///
/// # Safety
/// `client` must be null or a live pointer returned by `morze_gpu_fs_open` not closed elsewhere.
#[no_mangle]
pub unsafe extern "C" fn morze_gpu_fs_close(client: *mut MorzeGpuFsClient) -> i32 {
    run_i32(|| {
        if client.is_null() {
            return Ok(());
        }
        let mut boxed = unsafe { Box::from_raw(client) };
        boxed.0.close().map_err(gpu_err)
    })
}

/// Read a byte range from `path` into GPU device memory `[gpu_dev_ptr, gpu_dev_ptr + len)`.
///
/// # Safety
/// Pointer arguments must be null or valid; `gpu_dev_ptr` must reference at least `len`
/// writable CUDA device bytes.
#[no_mangle]
pub unsafe extern "C" fn morze_gpu_fs_read_into_ptr(
    client: *mut MorzeGpuFsClient,
    path: *const c_char,
    offset: u64,
    len: usize,
    gpu_dev_ptr: *mut c_void,
    cuda_stream: *mut c_void,
    out_bytes_read: *mut usize,
) -> i32 {
    run_i32(|| {
        let client = mut_ref(client, "client")?;
        let path = cstr_arg(path, "path")?;
        let dev_ptr = validate_gpu_ptr(gpu_dev_ptr, len, "gpu_dev_ptr")?;
        let (read_len, _kind) = unsafe {
            client
                .0
                .read_at_into_gpu(path, offset, dev_ptr, len, cuda_stream as u64)
        }
        .map_err(gpu_err)?;
        if !out_bytes_read.is_null() {
            unsafe { *out_bytes_read = read_len };
        }
        Ok(())
    })
}

/// Write bytes from GPU device memory `[gpu_dev_ptr, gpu_dev_ptr + len)` to `path`.
///
/// # Safety
/// Pointer arguments must be null or valid; `gpu_dev_ptr` must reference at least `len`
/// readable CUDA device bytes.
#[no_mangle]
pub unsafe extern "C" fn morze_gpu_fs_write_from_ptr(
    client: *mut MorzeGpuFsClient,
    path: *const c_char,
    gpu_dev_ptr: *const c_void,
    len: usize,
    cuda_stream: *mut c_void,
) -> i32 {
    run_i32(|| {
        let client = mut_ref(client, "client")?;
        let path = cstr_arg(path, "path")?;
        let dev_ptr = validate_gpu_ptr(gpu_dev_ptr, len, "gpu_dev_ptr")?;
        let (_written, _kind) = unsafe {
            client
                .0
                .write_from_gpu(path, dev_ptr, len, cuda_stream as u64)
        }
        .map_err(gpu_err)?;
        Ok(())
    })
}

/// Append bytes from GPU device memory `[gpu_dev_ptr, gpu_dev_ptr + len)` to `path`.
///
/// # Safety
/// Pointer arguments must be null or valid; `gpu_dev_ptr` must reference at least `len`
/// readable CUDA device bytes.
#[no_mangle]
pub unsafe extern "C" fn morze_gpu_fs_append_from_ptr(
    client: *mut MorzeGpuFsClient,
    path: *const c_char,
    gpu_dev_ptr: *const c_void,
    len: usize,
    cuda_stream: *mut c_void,
    out_new_size: *mut u64,
) -> i32 {
    run_i32(|| {
        let client = mut_ref(client, "client")?;
        let path = cstr_arg(path, "path")?;
        let dev_ptr = validate_gpu_ptr(gpu_dev_ptr, len, "gpu_dev_ptr")?;
        let (new_size, _kind) = unsafe {
            client
                .0
                .append_from_gpu(path, dev_ptr, len, cuda_stream as u64)
        }
        .map_err(gpu_err)?;
        if !out_new_size.is_null() {
            unsafe { *out_new_size = new_size };
        }
        Ok(())
    })
}

/// Evict and deregister all idle cached GPU MRs matching `dev_ptr` on a `MorzeGpuFsClient`.
///
/// # Safety
/// `client` must be null or a live pointer returned by `morze_gpu_fs_open`.
/// `out_evicted` must be null or writable for one `size_t`.
#[no_mangle]
pub unsafe extern "C" fn morze_gpu_fs_evict_ptr(
    client: *mut MorzeGpuFsClient,
    dev_ptr: u64,
    out_evicted: *mut usize,
) -> i32 {
    run_i32(|| {
        let client = mut_ref(client, "client")?;
        if dev_ptr == 0 {
            return Err((
                MORZE_ERR_INVALID_ARG,
                "dev_ptr must be non-zero".to_string(),
            ));
        }
        let evicted = client.0.evict_ptr(dev_ptr).map_err(gpu_err)?;
        if !out_evicted.is_null() {
            unsafe { *out_evicted = evicted };
        }
        Ok(())
    })
}
