//! Extensible erasure-coding trait and GF(2^8) Reed-Solomon codec backed by
//! Intel ISA-L (`erasure-isa-l-sys`).
//!
//! `RsCodec` uses a systematic Cauchy generator matrix over GF(2^8) with
//! primitive polynomial `0x11d` (`x^8 + x^4 + x^3 + x^2 + 1`). Any `k` surviving
//! shards out of `k + m` (with `k >= 1`, `m >= 1`, `k + m <= 255`) uniquely
//! reconstruct the original stripe via Gauss-Jordan inversion.

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Primitive polynomial for GF(2^8): x^8 + x^4 + x^3 + x^2 + 1.
const GF_POLY: u16 = 0x11d;

/// Strip size for ISA-L encode/decode calls so wide stripes stay L2-resident.
const ISAL_STRIP_LEN: usize = 64 * 1024;

/// Errors returned by erasure coding, framing, and re-encoding operations.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum EcError {
    #[error("invalid RS parameters k={k}, m={m} (require k>=1, m>=1, k+m<=255)")]
    InvalidParams { k: u8, m: u8 },
    #[error("invalid Tamo-Barg parameters n={n}, k={k}, r_loc={r_loc}: {reason}")]
    InvalidTamoBargParams {
        n: u8,
        k: u8,
        r_loc: u8,
        reason: &'static str,
    },
    #[error("invalid Uniform Cauchy LRC parameters k={k}, l={l}, g={g}: {reason}")]
    InvalidUlrcParams {
        k: u8,
        l: u8,
        g: u8,
        reason: &'static str,
    },
    #[error("shard count mismatch: expected {expected}, got {got}")]
    ShardCountMismatch { expected: usize, got: usize },
    #[error("shard length mismatch: expected {expected}, got {got}")]
    ShardLenMismatch { expected: usize, got: usize },
    #[error("too few shards for reconstruction: need {required}, have {available}")]
    TooFewShards { required: usize, available: usize },
    #[error("coding submatrix is singular")]
    SingularMatrix,
    #[error("invalid MZEC shard header: {0}")]
    BadHeader(&'static str),
    #[error("MZEC shard header mismatch: expected {expected}, got {got}")]
    HeaderMismatch { expected: String, got: String },
    #[error("store error: {0}")]
    Store(String),
    #[error("metadata error: {0}")]
    Meta(String),
    #[error("chunk not found: {0}")]
    NotFound(String),
}

/// Erasure-coding scheme descriptor.
///
/// Marked `#[non_exhaustive]` to allow future schemes such as LRC.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum EcScheme {
    Rs { k: u8, m: u8 },
    TamoBarg { n: u8, k: u8, r_loc: u8 },
    UniformLrc { k: u8, l: u8, g: u8 },
}

/// Plan describing which helper shards are needed to repair one target shard.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RepairPlan {
    pub target_shard: usize,
    pub helper_shards: Vec<usize>,
}

/// Codec interface for systematic erasure-coding schemes.
pub trait EcCodec: Send + Sync {
    /// Returns the scheme descriptor.
    fn scheme(&self) -> EcScheme;

    /// Returns the number of data shards (`k`).
    fn data_shards(&self) -> usize;

    /// Returns the number of parity shards (`m`).
    fn parity_shards(&self) -> usize;

    /// Returns the total number of shards (`k + m`).
    fn total_shards(&self) -> usize {
        self.data_shards() + self.parity_shards()
    }

    /// Encodes `k` equal-length data slices into `m` equal-length parity slices.
    fn encode(&self, data: &[&[u8]], parity: &mut [&mut [u8]]) -> Result<(), EcError>;

    /// Reconstructs all missing (`None`) shards in place from surviving shards.
    fn reconstruct(&self, shards: &mut [Option<Vec<u8>>]) -> Result<(), EcError>;

    /// Plans a repair for `target_shard` given an availability bitmap of length
    /// `total_shards()`. Returns `None` if repair is impossible.
    fn plan_repair(&self, target_shard: usize, available: &[bool]) -> Option<RepairPlan>;
}

/// Precomputed GF(2^8) log/antilog tables for polynomial `0x11d`.
pub(crate) struct GfTables {
    pub(crate) exp: [u8; 512],
    pub(crate) log: [u8; 256],
}

const fn build_gf_tables() -> GfTables {
    let mut exp = [0u8; 512];
    let mut log = [0u8; 256];
    let mut x: u16 = 1;
    let mut i = 0usize;
    while i < 255 {
        exp[i] = x as u8;
        exp[i + 255] = x as u8;
        log[x as usize] = i as u8;
        x <<= 1;
        if (x & 0x100) != 0 {
            x ^= GF_POLY;
        }
        i += 1;
    }
    exp[510] = exp[0];
    exp[511] = exp[1];
    GfTables { exp, log }
}

pub(crate) const GF: GfTables = build_gf_tables();

#[inline]
pub(crate) fn gf_mul(a: u8, b: u8) -> u8 {
    if a == 0 || b == 0 {
        0
    } else {
        GF.exp[GF.log[a as usize] as usize + GF.log[b as usize] as usize]
    }
}

#[inline]
pub(crate) fn gf_inv(a: u8) -> Result<u8, EcError> {
    if a == 0 {
        return Err(EcError::SingularMatrix);
    }
    Ok(GF.exp[255 - GF.log[a as usize] as usize])
}

#[cfg(test)]
#[inline]
fn gf_mul_add_slice(dst: &mut [u8], src: &[u8], coeff: u8) {
    if coeff == 0 {
        return;
    }
    if coeff == 1 {
        for (d, s) in dst.iter_mut().zip(src.iter()) {
            *d ^= *s;
        }
        return;
    }
    let log_c = GF.log[coeff as usize] as usize;
    for (d, s) in dst.iter_mut().zip(src.iter()) {
        if *s != 0 {
            *d ^= GF.exp[log_c + GF.log[*s as usize] as usize];
        }
    }
}

/// Calls Intel ISA-L `ec_encode_data` strip-blocked in `ISAL_STRIP_LEN` chunks.
pub(crate) fn isal_encode_striped(
    k: usize,
    rows: usize,
    tbls: &[u8],
    data: &[&[u8]],
    out: &mut [&mut [u8]],
    len: usize,
) {
    if len == 0 || rows == 0 {
        return;
    }
    debug_assert_eq!(data.len(), k);
    debug_assert_eq!(out.len(), rows);
    debug_assert!(tbls.len() >= 32 * k * rows);

    let mut data_ptrs: Vec<*mut u8> = Vec::with_capacity(k);
    let mut out_ptrs: Vec<*mut u8> = Vec::with_capacity(rows);

    let mut offset = 0usize;
    while offset < len {
        let chunk = (len - offset).min(ISAL_STRIP_LEN);
        data_ptrs.clear();
        for src in data {
            debug_assert!(src.len() >= offset + chunk);
            data_ptrs.push(src.as_ptr().wrapping_add(offset) as *mut u8);
        }
        out_ptrs.clear();
        for dst in out.iter_mut() {
            debug_assert!(dst.len() >= offset + chunk);
            out_ptrs.push(dst.as_mut_ptr().wrapping_add(offset));
        }
        // SAFETY: Each pointer references at least `chunk` valid bytes, output
        // slices are mutually disjoint and disjoint from `data`, and `tbls` was
        // initialized via `ec_init_tables` for `(k, rows)`.
        unsafe {
            erasure_isa_l_sys::ec_encode_data(
                chunk as std::ffi::c_int,
                k as std::ffi::c_int,
                rows as std::ffi::c_int,
                tbls.as_ptr() as *mut u8,
                data_ptrs.as_mut_ptr(),
                out_ptrs.as_mut_ptr(),
            );
        }
        offset += chunk;
    }
}

// `erasure-isa-l-sys` links `libisal` but only binds `erasure_code.h`, so
// declare `xor_gen` from `isa-l/raid.h` directly.
extern "C" {
    fn xor_gen(
        vects: std::ffi::c_int,
        len: std::ffi::c_int,
        array: *mut *mut std::ffi::c_void,
    ) -> std::ffi::c_int;
}

/// Computes the bitwise XOR parity of `inputs` into `out`.
///
/// Intended as a building block for future LRC local parity groups. When all
/// pointers are 32-byte aligned with at least two inputs, this dispatches to
/// Intel ISA-L's `xor_gen` kernel in `ISAL_STRIP_LEN` chunks.
pub fn xor_parity(inputs: &[&[u8]], out: &mut [u8]) {
    let len = out.len();
    if len == 0 {
        return;
    }
    if inputs.is_empty() {
        out.fill(0);
        return;
    }
    for src in inputs {
        assert_eq!(src.len(), len, "xor_parity input length mismatch");
    }
    if inputs.len() == 1 {
        out.copy_from_slice(inputs[0]);
        return;
    }

    let misalign = (out.as_ptr() as usize) % 32;
    let common_align = inputs.iter().all(|s| (s.as_ptr() as usize) % 32 == misalign);
    if common_align {
        let prefix = if misalign == 0 {
            0
        } else {
            (32 - misalign).min(len)
        };
        if prefix > 0 {
            out[..prefix].copy_from_slice(&inputs[0][..prefix]);
            for src in &inputs[1..] {
                for (d, s) in out[..prefix].iter_mut().zip(src[..prefix].iter()) {
                    *d ^= *s;
                }
            }
        }
        let body_len = len - prefix;
        if body_len == 0 {
            return;
        }
        let vects = inputs.len() + 1;
        let mut ptrs: Vec<*mut std::ffi::c_void> = Vec::with_capacity(vects);
        let mut offset = prefix;
        let mut ok = true;
        while offset < len {
            let chunk = (len - offset).min(ISAL_STRIP_LEN);
            ptrs.clear();
            for src in inputs {
                ptrs.push(src.as_ptr().wrapping_add(offset) as *mut std::ffi::c_void);
            }
            ptrs.push(out.as_mut_ptr().wrapping_add(offset) as *mut std::ffi::c_void);
            // SAFETY: All pointers are 32-byte aligned (since `offset` starts at
            // `prefix` to align the common misalignment and `ISAL_STRIP_LEN` is
            // a multiple of 32), each buffer has at least `chunk` valid bytes,
            // `vects >= 3`, and `out` does not alias any slice in `inputs`.
            let rc = unsafe {
                xor_gen(
                    vects as std::ffi::c_int,
                    chunk as std::ffi::c_int,
                    ptrs.as_mut_ptr(),
                )
            };
            if rc != 0 {
                ok = false;
                break;
            }
            offset += chunk;
        }
        if ok {
            return;
        }
    }

    xor_parity_scalar(inputs, out);
}

fn xor_parity_scalar(inputs: &[&[u8]], out: &mut [u8]) {
    out.copy_from_slice(inputs[0]);
    for src in &inputs[1..] {
        for (d, s) in out.iter_mut().zip(src.iter()) {
            *d ^= *s;
        }
    }
}

/// Inverts a `n x n` row-major matrix over GF(2^8) using Gauss-Jordan elimination.
fn invert_matrix(mat: &[u8], n: usize) -> Result<Vec<u8>, EcError> {
    let mut a = mat.to_vec();
    let mut inv = vec![0u8; n * n];
    for i in 0..n {
        inv[i * n + i] = 1;
    }

    for col in 0..n {
        // Find a non-zero pivot in this column at or below row `col`.
        let mut pivot_row = None;
        for row in col..n {
            if a[row * n + col] != 0 {
                pivot_row = Some(row);
                break;
            }
        }
        let pivot_row = pivot_row.ok_or(EcError::SingularMatrix)?;

        if pivot_row != col {
            for j in 0..n {
                a.swap(col * n + j, pivot_row * n + j);
                inv.swap(col * n + j, pivot_row * n + j);
            }
        }

        let scale = gf_inv(a[col * n + col])?;
        if scale != 1 {
            for j in 0..n {
                a[col * n + j] = gf_mul(a[col * n + j], scale);
                inv[col * n + j] = gf_mul(inv[col * n + j], scale);
            }
        }

        for row in 0..n {
            if row == col {
                continue;
            }
            let factor = a[row * n + col];
            if factor == 0 {
                continue;
            }
            for j in 0..n {
                a[row * n + j] ^= gf_mul(factor, a[col * n + j]);
                inv[row * n + j] ^= gf_mul(factor, inv[col * n + j]);
            }
        }
    }

    Ok(inv)
}

/// Systematic Cauchy Reed-Solomon codec over GF(2^8).
///
/// Uses Intel ISA-L (`erasure-isa-l-sys`) for SIMD-accelerated encoding and
/// reconstruction.
#[derive(Clone, Debug)]
pub struct RsCodec {
    k: u8,
    m: u8,
    /// Parity rows of the systematic generator matrix: `m` rows x `k` columns.
    /// `parity_mat[p * k + d] = 1 / (x_p ^ y_d)` with `x_p = p`, `y_d = m + d`.
    parity_mat: Vec<u8>,
    /// Precomputed Intel ISA-L GF(2^8) encode tables (`32 * k * m` bytes).
    encode_tbls: Vec<u8>,
}

impl RsCodec {
    /// Creates a new `RsCodec` with `k` data shards and `m` parity shards.
    ///
    /// Requires `k >= 1`, `m >= 1`, and `k + m <= 255`.
    pub fn new(k: u8, m: u8) -> Result<Self, EcError> {
        let total = (k as u16) + (m as u16);
        if k == 0 || m == 0 || total > 255 {
            return Err(EcError::InvalidParams { k, m });
        }

        let ku = k as usize;
        let mu = m as usize;
        let mut parity_mat = vec![0u8; mu * ku];
        for p in 0..mu {
            let x = p as u8;
            for d in 0..ku {
                let y = (mu + d) as u8;
                parity_mat[p * ku + d] = gf_inv(x ^ y)?;
            }
        }

        let encode_tbls = {
            let mut tbls = vec![0u8; 32 * ku * mu];
            // SAFETY: `parity_mat` has `mu * ku` bytes and `tbls` has
            // `32 * ku * mu` bytes, matching `ec_init_tables`.
            unsafe {
                erasure_isa_l_sys::ec_init_tables(
                    ku as std::ffi::c_int,
                    mu as std::ffi::c_int,
                    parity_mat.as_ptr() as *mut u8,
                    tbls.as_mut_ptr(),
                );
            }
            tbls
        };

        Ok(Self {
            k,
            m,
            parity_mat,
            encode_tbls,
        })
    }

    /// Returns row `row_idx` (`0..k+m`) of the full systematic generator matrix.
    fn generator_row(&self, row_idx: usize, out: &mut [u8]) {
        let k = self.k as usize;
        if row_idx < k {
            out.fill(0);
            out[row_idx] = 1;
        } else {
            let p = row_idx - k;
            out.copy_from_slice(&self.parity_mat[p * k..(p + 1) * k]);
        }
    }
}

impl EcCodec for RsCodec {
    fn scheme(&self) -> EcScheme {
        EcScheme::Rs {
            k: self.k,
            m: self.m,
        }
    }

    fn data_shards(&self) -> usize {
        self.k as usize
    }

    fn parity_shards(&self) -> usize {
        self.m as usize
    }

    fn encode(&self, data: &[&[u8]], parity: &mut [&mut [u8]]) -> Result<(), EcError> {
        let k = self.k as usize;
        let m = self.m as usize;
        if data.len() != k {
            return Err(EcError::ShardCountMismatch {
                expected: k,
                got: data.len(),
            });
        }
        if parity.len() != m {
            return Err(EcError::ShardCountMismatch {
                expected: m,
                got: parity.len(),
            });
        }

        let shard_len = data[0].len();
        for d in data {
            if d.len() != shard_len {
                return Err(EcError::ShardLenMismatch {
                    expected: shard_len,
                    got: d.len(),
                });
            }
        }
        for p in parity.iter() {
            if p.len() != shard_len {
                return Err(EcError::ShardLenMismatch {
                    expected: shard_len,
                    got: p.len(),
                });
            }
        }

        isal_encode_striped(k, m, &self.encode_tbls, data, parity, shard_len);
        Ok(())
    }

    fn reconstruct(&self, shards: &mut [Option<Vec<u8>>]) -> Result<(), EcError> {
        let k = self.k as usize;
        let m = self.m as usize;
        let total = k + m;
        if shards.len() != total {
            return Err(EcError::ShardCountMismatch {
                expected: total,
                got: shards.len(),
            });
        }

        let mut present_indices = Vec::with_capacity(k);
        let mut available_count = 0usize;
        let mut shard_len: Option<usize> = None;

        for (i, slot) in shards.iter().enumerate() {
            if let Some(buf) = slot {
                match shard_len {
                    None => shard_len = Some(buf.len()),
                    Some(expected) if buf.len() != expected => {
                        return Err(EcError::ShardLenMismatch {
                            expected,
                            got: buf.len(),
                        });
                    }
                    Some(_) => {}
                }
                available_count += 1;
                if present_indices.len() < k {
                    present_indices.push(i);
                }
            }
        }

        if available_count < k {
            return Err(EcError::TooFewShards {
                required: k,
                available: available_count,
            });
        }

        if available_count == total {
            return Ok(());
        }

        let shard_len = shard_len.unwrap_or(0);

        let missing: Vec<usize> = (0..total).filter(|&i| shards[i].is_none()).collect();
        let need_data = missing.iter().any(|&i| i < k);

        let (src_indices, decode_mat) = if need_data {
            let mut sub = vec![0u8; k * k];
            for (row, &shard_idx) in present_indices.iter().enumerate() {
                self.generator_row(shard_idx, &mut sub[row * k..(row + 1) * k]);
            }
            let inv = invert_matrix(&sub, k)?;

            let mut mat = vec![0u8; missing.len() * k];
            for (row_idx, &miss_idx) in missing.iter().enumerate() {
                let dst = &mut mat[row_idx * k..(row_idx + 1) * k];
                if miss_idx < k {
                    dst.copy_from_slice(&inv[miss_idx * k..(miss_idx + 1) * k]);
                } else {
                    let p_row = &self.parity_mat[(miss_idx - k) * k..(miss_idx - k + 1) * k];
                    for col in 0..k {
                        let mut acc = 0u8;
                        for j in 0..k {
                            acc ^= gf_mul(p_row[j], inv[j * k + col]);
                        }
                        dst[col] = acc;
                    }
                }
            }
            (present_indices, mat)
        } else {
            // All `k` data shards are present; only parity shards are missing.
            let mut mat = vec![0u8; missing.len() * k];
            for (row_idx, &miss_idx) in missing.iter().enumerate() {
                let p = miss_idx - k;
                mat[row_idx * k..(row_idx + 1) * k]
                    .copy_from_slice(&self.parity_mat[p * k..(p + 1) * k]);
            }
            ((0..k).collect(), mat)
        };

        let mut decode_tbls = vec![0u8; 32 * k * missing.len()];
        // SAFETY: `decode_mat` has `missing.len() * k` bytes and `decode_tbls`
        // has `32 * k * missing.len()` bytes, matching `ec_init_tables`.
        unsafe {
            erasure_isa_l_sys::ec_init_tables(
                k as std::ffi::c_int,
                missing.len() as std::ffi::c_int,
                decode_mat.as_ptr() as *mut u8,
                decode_tbls.as_mut_ptr(),
            );
        }

        let src_slices: Vec<&[u8]> = src_indices
            .iter()
            .map(|&idx| shards[idx].as_deref().unwrap())
            .collect();
        let mut out_bufs: Vec<Vec<u8>> = missing.iter().map(|_| vec![0u8; shard_len]).collect();
        {
            let mut out_slices: Vec<&mut [u8]> =
                out_bufs.iter_mut().map(Vec::as_mut_slice).collect();
            isal_encode_striped(
                k,
                missing.len(),
                &decode_tbls,
                &src_slices,
                &mut out_slices,
                shard_len,
            );
        }
        for (miss_idx, buf) in missing.into_iter().zip(out_bufs) {
            shards[miss_idx] = Some(buf);
        }

        Ok(())
    }

    fn plan_repair(&self, target_shard: usize, available: &[bool]) -> Option<RepairPlan> {
        let k = self.k as usize;
        let total = self.total_shards();
        if target_shard >= total || available.len() < total {
            return None;
        }
        let mut helpers = Vec::with_capacity(k);
        for (idx, &is_up) in available.iter().take(total).enumerate() {
            if idx != target_shard && is_up {
                helpers.push(idx);
                if helpers.len() == k {
                    return Some(RepairPlan {
                        target_shard,
                        helper_shards: helpers,
                    });
                }
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fill_pattern(seed: usize, len: usize) -> Vec<u8> {
        let mut buf = vec![0u8; len];
        let mut x = (seed as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ 0x517c_c1b7_2722_0a95;
        for b in &mut buf {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            *b = (x >> 33) as u8;
        }
        buf
    }

    fn scalar_encode(codec: &RsCodec, data: &[&[u8]], parity: &mut [&mut [u8]]) {
        let k = codec.k as usize;
        for (p_idx, p_buf) in parity.iter_mut().enumerate() {
            p_buf.fill(0);
            let row = &codec.parity_mat[p_idx * k..(p_idx + 1) * k];
            for (d_idx, d_buf) in data.iter().enumerate() {
                gf_mul_add_slice(p_buf, d_buf, row[d_idx]);
            }
        }
    }

    fn scalar_reconstruct(codec: &RsCodec, shards: &mut [Option<Vec<u8>>]) {
        let k = codec.k as usize;
        let m = codec.m as usize;
        let total = k + m;
        let shard_len = shards.iter().find_map(|s| s.as_ref().map(Vec::len)).unwrap_or(0);
        let present: Vec<usize> = (0..total)
            .filter(|&i| shards[i].is_some())
            .take(k)
            .collect();

        if (0..k).any(|i| shards[i].is_none()) {
            let mut sub = vec![0u8; k * k];
            for (row, &idx) in present.iter().enumerate() {
                codec.generator_row(idx, &mut sub[row * k..(row + 1) * k]);
            }
            let inv = invert_matrix(&sub, k).unwrap();
            let mut recovered = Vec::new();
            for d in 0..k {
                if shards[d].is_some() {
                    continue;
                }
                let mut out = vec![0u8; shard_len];
                let inv_row = &inv[d * k..(d + 1) * k];
                for (j, &src_idx) in present.iter().enumerate() {
                    gf_mul_add_slice(&mut out, shards[src_idx].as_deref().unwrap(), inv_row[j]);
                }
                recovered.push((d, out));
            }
            for (d, buf) in recovered {
                shards[d] = Some(buf);
            }
        }

        for p in 0..m {
            let idx = k + p;
            if shards[idx].is_some() {
                continue;
            }
            let mut out = vec![0u8; shard_len];
            let row = &codec.parity_mat[p * k..(p + 1) * k];
            for d in 0..k {
                gf_mul_add_slice(&mut out, shards[d].as_deref().unwrap(), row[d]);
            }
            shards[idx] = Some(out);
        }
    }

    #[test]
    fn isal_matches_scalar_reference() {
        let schemes = [(3u8, 2u8), (5, 2), (10, 3), (32, 4)];
        let lengths = [0usize, 137, ISAL_STRIP_LEN + 137];

        for (k, m) in schemes {
            let codec = RsCodec::new(k, m).unwrap();
            let ku = k as usize;
            let mu = m as usize;

            for &len in &lengths {
                let data: Vec<Vec<u8>> = (0..ku).map(|i| fill_pattern(i + 1, len)).collect();
                let data_refs: Vec<&[u8]> = data.iter().map(Vec::as_slice).collect();

                let mut isal_parity: Vec<Vec<u8>> = (0..mu).map(|_| vec![0u8; len]).collect();
                let mut scalar_parity: Vec<Vec<u8>> = (0..mu).map(|_| vec![0u8; len]).collect();

                {
                    let mut isal_refs: Vec<&mut [u8]> =
                        isal_parity.iter_mut().map(Vec::as_mut_slice).collect();
                    codec.encode(&data_refs, &mut isal_refs).unwrap();
                }
                {
                    let mut scalar_refs: Vec<&mut [u8]> =
                        scalar_parity.iter_mut().map(Vec::as_mut_slice).collect();
                    scalar_encode(&codec, &data_refs, &mut scalar_refs);
                }
                assert_eq!(
                    isal_parity, scalar_parity,
                    "encode mismatch for RS({k},{m}) len={len}"
                );

                // Reconstruct with mixed data + parity loss (up to `m` shards).
                let full: Vec<Vec<u8>> = data.iter().chain(isal_parity.iter()).cloned().collect();
                let mut isal_shards: Vec<Option<Vec<u8>>> = full.iter().cloned().map(Some).collect();
                let mut scalar_shards = isal_shards.clone();
                isal_shards[0] = None;
                scalar_shards[0] = None;
                if ku > 2 && mu >= 2 {
                    isal_shards[ku / 2] = None;
                    scalar_shards[ku / 2] = None;
                }
                if mu >= 3 {
                    isal_shards[ku + mu - 1] = None;
                    scalar_shards[ku + mu - 1] = None;
                }
                codec.reconstruct(&mut isal_shards).unwrap();
                scalar_reconstruct(&codec, &mut scalar_shards);
                assert_eq!(
                    isal_shards, scalar_shards,
                    "mixed reconstruct mismatch for RS({k},{m}) len={len}"
                );

                // Reconstruct with parity-only loss.
                let mut p_only_isal: Vec<Option<Vec<u8>>> = full.iter().cloned().map(Some).collect();
                let mut p_only_scalar = p_only_isal.clone();
                p_only_isal[ku] = None;
                p_only_scalar[ku] = None;
                codec.reconstruct(&mut p_only_isal).unwrap();
                scalar_reconstruct(&codec, &mut p_only_scalar);
                assert_eq!(
                    p_only_isal, p_only_scalar,
                    "parity-only reconstruct mismatch for RS({k},{m}) len={len}"
                );
            }
        }
    }

    #[test]
    fn xor_parity_edge_cases_and_large() {
        let mut empty = [];
        xor_parity(&[], &mut empty);

        let mut out = vec![0xaa; 32];
        xor_parity(&[], &mut out);
        assert!(out.iter().all(|&b| b == 0));

        let single = fill_pattern(7, 64);
        let mut out_single = vec![0u8; 64];
        xor_parity(&[&single], &mut out_single);
        assert_eq!(out_single, single);

        // Multi-input across strip boundary.
        let len = 64 * 1024 + 97;
        let a = fill_pattern(1, len);
        let b = fill_pattern(2, len);
        let c = fill_pattern(3, len);
        let mut expected = vec![0u8; len];
        xor_parity_scalar(&[&a, &b, &c], &mut expected);

        let mut got = vec![0u8; len];
        xor_parity(&[&a, &b, &c], &mut got);
        assert_eq!(got, expected);

        // Deliberately unaligned slice check.
        let mut unaligned_expected = vec![0u8; len - 1];
        xor_parity_scalar(&[&a[1..], &b[1..], &c[1..]], &mut unaligned_expected);
        let mut unaligned_got = vec![0u8; len];
        xor_parity(&[&a[1..], &b[1..], &c[1..]], &mut unaligned_got[1..]);
        assert_eq!(&unaligned_got[1..], &unaligned_expected[..]);
    }
}
