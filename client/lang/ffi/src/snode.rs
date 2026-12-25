//! C ABI bindings for `morze-snode-client`.

use std::os::raw::c_char;

use morze_snode_client::SnodeClient;

use crate::cnode::{
    chunk_id_from_parts, load_anchor_arg, parse_rdma_client_config, protection_from_rep,
};
use crate::error::{mut_ref, run_i32, run_ptr, run_void, slice_arg, snode_err, MorzeBytes};

pub struct MorzeSnodeClient(pub(crate) SnodeClient);

/// Open a raw `snode` client from a cluster anchor JSON file path.
///
/// # Safety
/// `anchor_path` must be null or a valid, null-terminated C string.
#[no_mangle]
pub unsafe extern "C" fn morze_snode_open_anchor(
    anchor_path: *const c_char,
) -> *mut MorzeSnodeClient {
    run_ptr(|| {
        let anchor = load_anchor_arg(anchor_path)?;
        let client = SnodeClient::from_anchor(&anchor).map_err(|e| e.to_string())?;
        Ok(Box::into_raw(Box::new(MorzeSnodeClient(client))))
    })
}

/// Close and free a `MorzeSnodeClient` handle. Passing null is a no-op.
///
/// # Safety
/// `sc` must be null or a live pointer returned by `morze_snode_open_anchor` not freed elsewhere.
#[no_mangle]
pub unsafe extern "C" fn morze_snode_close(sc: *mut MorzeSnodeClient) {
    run_void(|| {
        if !sc.is_null() {
            unsafe {
                drop(Box::from_raw(sc));
            }
        }
    });
}

/// Write a replicated chunk to `snode`.
///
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

/// Read a replicated chunk from `snode` into a newly allocated [`MorzeBytes`] buffer.
///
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

/// Append bytes to a replicated chunk at `offset`.
///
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

/// Seal a replicated chunk so future appends fail with `MORZE_ERR_SEALED`.
///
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

/// Delete a replicated chunk across its acting set.
///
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

/// Return `1` because RDMA client support is compiled in unconditionally
/// (runtime `libibverbs.so.1` availability is checked when enabling a device).
#[no_mangle]
pub extern "C" fn morze_rdma_available() -> i32 {
    1
}

/// Enable RDMA on a `MorzeSnodeClient` for `dev_name`.
///
/// # Safety
/// Pointer arguments must be null or valid and exclusively accessed for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn morze_snode_enable_rdma(
    client: *mut MorzeSnodeClient,
    dev_name: *const c_char,
    gid_index: i32,
    threshold_bytes: usize,
) -> i32 {
    run_i32(|| {
        let client = mut_ref(client, "client")?;
        let cfg = parse_rdma_client_config(dev_name, gid_index, threshold_bytes)?;
        client.0.enable_rdma(cfg);
        Ok(())
    })
}
