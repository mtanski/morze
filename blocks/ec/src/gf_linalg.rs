//! Shared GF(2^8) linear algebra helpers for erasure-coding codecs.

use crate::codec::{gf_inv, gf_mul, EcError};

/// Inverts an `n x n` row-major matrix over GF(2^8) using Gauss-Jordan elimination.
pub(crate) fn invert_matrix(mat: &[u8], n: usize) -> Result<Vec<u8>, EcError> {
    let mut a = mat.to_vec();
    let mut inv = vec![0u8; n * n];
    for i in 0..n {
        inv[i * n + i] = 1;
    }

    for col in 0..n {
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

/// Multiplies row-major GF(2^8) matrices `a` (`a_rows x inner`) and `b` (`inner x b_cols`).
pub(crate) fn mat_mul(a: &[u8], a_rows: usize, inner: usize, b: &[u8], b_cols: usize) -> Vec<u8> {
    let mut out = vec![0u8; a_rows * b_cols];
    for i in 0..a_rows {
        for p in 0..inner {
            let aip = a[i * inner + p];
            if aip == 0 {
                continue;
            }
            for j in 0..b_cols {
                out[i * b_cols + j] ^= gf_mul(aip, b[p * b_cols + j]);
            }
        }
    }
    out
}

/// Selects `k` linearly independent rows from an `n x k` generator matrix `g_sys`
/// restricted to indices where `available[idx]` is `true`.
///
/// Returns `(chosen_row_indices, k_by_k_submatrix)` on success.
pub(crate) fn select_independent_rows(
    g_sys: &[u8],
    n: usize,
    k: usize,
    available: &[bool],
) -> Option<(Vec<usize>, Vec<u8>)> {
    let mut chosen = Vec::with_capacity(k);
    let mut basis: Vec<Vec<u8>> = Vec::with_capacity(k);
    let mut pivot_cols: Vec<usize> = Vec::with_capacity(k);
    let mut row_buf = vec![0u8; k];

    for (idx, &ok) in available.iter().enumerate().take(n) {
        if !ok {
            continue;
        }
        row_buf.copy_from_slice(&g_sys[idx * k..(idx + 1) * k]);
        for (b_row, &pcol) in basis.iter().zip(pivot_cols.iter()) {
            let factor = row_buf[pcol];
            if factor != 0 {
                for c in 0..k {
                    row_buf[c] ^= gf_mul(factor, b_row[c]);
                }
            }
        }
        if let Some(pcol) = row_buf.iter().position(|&v| v != 0) {
            let inv_p = gf_inv(row_buf[pcol]).ok()?;
            for v in &mut row_buf {
                *v = gf_mul(*v, inv_p);
            }
            basis.push(row_buf.clone());
            pivot_cols.push(pcol);
            chosen.push(idx);
            if chosen.len() == k {
                let mut sub = Vec::with_capacity(k * k);
                for &r in &chosen {
                    sub.extend_from_slice(&g_sys[r * k..(r + 1) * k]);
                }
                return Some((chosen, sub));
            }
        }
    }
    None
}
