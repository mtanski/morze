//! Extensible erasure-coding trait and pure-Rust GF(2^8) Reed-Solomon codec.
//!
//! `RsCodec` uses a systematic Cauchy generator matrix over GF(2^8) with
//! primitive polynomial `0x11d` (`x^8 + x^4 + x^3 + x^2 + 1`). Any `k` surviving
//! shards out of `k + m` (with `k >= 1`, `m >= 1`, `k + m <= 255`) uniquely
//! reconstruct the original stripe via Gauss-Jordan inversion.

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Primitive polynomial for GF(2^8): x^8 + x^4 + x^3 + x^2 + 1.
const GF_POLY: u16 = 0x11d;

/// Errors returned by erasure coding, framing, and re-encoding operations.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum EcError {
    #[error("invalid RS parameters k={k}, m={m} (require k>=1, m>=1, k+m<=255)")]
    InvalidParams { k: u8, m: u8 },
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
struct GfTables {
    exp: [u8; 512],
    log: [u8; 256],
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

const GF: GfTables = build_gf_tables();

#[inline]
fn gf_mul(a: u8, b: u8) -> u8 {
    if a == 0 || b == 0 {
        0
    } else {
        GF.exp[GF.log[a as usize] as usize + GF.log[b as usize] as usize]
    }
}

#[inline]
fn gf_inv(a: u8) -> Result<u8, EcError> {
    if a == 0 {
        return Err(EcError::SingularMatrix);
    }
    Ok(GF.exp[255 - GF.log[a as usize] as usize])
}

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

/// Pure-Rust systematic Cauchy Reed-Solomon codec over GF(2^8).
#[derive(Clone, Debug)]
pub struct RsCodec {
    k: u8,
    m: u8,
    /// Parity rows of the systematic generator matrix: `m` rows x `k` columns.
    /// `parity_mat[p * k + d] = 1 / (x_p ^ y_d)` with `x_p = p`, `y_d = m + d`.
    parity_mat: Vec<u8>,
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

        Ok(Self { k, m, parity_mat })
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

        for (p_idx, p_buf) in parity.iter_mut().enumerate() {
            p_buf.fill(0);
            let row = &self.parity_mat[p_idx * k..(p_idx + 1) * k];
            for (d_idx, d_buf) in data.iter().enumerate() {
                gf_mul_add_slice(p_buf, d_buf, row[d_idx]);
            }
        }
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

        // If any data shard is missing, invert the `k x k` submatrix of the
        // first `k` surviving shards and recover all missing data shards.
        let need_data = (0..k).any(|i| shards[i].is_none());
        if need_data {
            let mut sub = vec![0u8; k * k];
            for (row, &shard_idx) in present_indices.iter().enumerate() {
                self.generator_row(shard_idx, &mut sub[row * k..(row + 1) * k]);
            }
            let inv = invert_matrix(&sub, k)?;

            let mut recovered_data: Vec<(usize, Vec<u8>)> = Vec::new();
            for d in 0..k {
                if shards[d].is_some() {
                    continue;
                }
                let mut out = vec![0u8; shard_len];
                let inv_row = &inv[d * k..(d + 1) * k];
                for (j, &src_idx) in present_indices.iter().enumerate() {
                    let src = shards[src_idx].as_deref().unwrap();
                    gf_mul_add_slice(&mut out, src, inv_row[j]);
                }
                recovered_data.push((d, out));
            }
            for (d, buf) in recovered_data {
                shards[d] = Some(buf);
            }
        }

        // Now all `k` data shards are present; regenerate any missing parity shards.
        for p in 0..m {
            let shard_idx = k + p;
            if shards[shard_idx].is_some() {
                continue;
            }
            let mut out = vec![0u8; shard_len];
            let row = &self.parity_mat[p * k..(p + 1) * k];
            for d in 0..k {
                let src = shards[d].as_deref().unwrap();
                gf_mul_add_slice(&mut out, src, row[d]);
            }
            shards[shard_idx] = Some(out);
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
