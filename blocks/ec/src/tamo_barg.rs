//! Tamo-Barg distance-optimal Locally Recoverable Code (LRC) over GF(2^8),
//! backed by Intel ISA-L (`erasure-isa-l-sys`).
//!
//! Reference: I. Tamo and A. Barg, "A Family of Optimal Locally Recoverable
//! Codes," IEEE Trans. Information Theory, 2014 (arXiv:1311.3284).
//!
//! Supports both exact GF(2^8) coset constructions:
//! - Multiplicative cosets of GF(2^8)*: group size `g = r_loc + 1` divides 255
//!   (e.g., `r_loc = 2, 4, 14, 16`), good polynomial `g(x) = x^g`.
//! - Additive cosets of (GF(2^8), +): group size `g = r_loc + 1` is a power of 2
//!   (e.g., `r_loc = 1, 3, 7, 15, 31, 63`), good polynomial `g(x) = prod(x ^ h)`.

use crate::codec::{gf_inv, gf_mul, isal_encode_striped, EcCodec, EcError, EcScheme, RepairPlan, GF};

fn gf_pow(mut base: u8, mut exp: u32) -> u8 {
    let mut acc = 1u8;
    while exp > 0 {
        if (exp & 1) != 0 {
            acc = gf_mul(acc, base);
        }
        base = gf_mul(base, base);
        exp >>= 1;
    }
    acc
}

fn invert_matrix(mat: &[u8], n: usize) -> Result<Vec<u8>, EcError> {
    let mut a = mat.to_vec();
    let mut inv = vec![0u8; n * n];
    for i in 0..n {
        inv[i * n + i] = 1;
    }
    for col in 0..n {
        let mut pivot = col;
        while pivot < n && a[pivot * n + col] == 0 {
            pivot += 1;
        }
        if pivot == n {
            return Err(EcError::SingularMatrix);
        }
        if pivot != col {
            for j in 0..n {
                a.swap(col * n + j, pivot * n + j);
                inv.swap(col * n + j, pivot * n + j);
            }
        }
        let inv_diag = gf_inv(a[col * n + col])?;
        for j in 0..n {
            a[col * n + j] = gf_mul(a[col * n + j], inv_diag);
            inv[col * n + j] = gf_mul(inv[col * n + j], inv_diag);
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
                let sub_a = gf_mul(factor, a[col * n + j]);
                let sub_i = gf_mul(factor, inv[col * n + j]);
                a[row * n + j] ^= sub_a;
                inv[row * n + j] ^= sub_i;
            }
        }
    }
    Ok(inv)
}

fn mat_mul(a: &[u8], a_rows: usize, inner: usize, b: &[u8], b_cols: usize) -> Vec<u8> {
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

/// Systematic GF(2^8) Tamo-Barg distance-optimal LRC codec accelerated by
/// Intel ISA-L (`ec_init_tables` + `ec_encode_data`).
pub struct TamoBargCodec {
    n: usize,
    k: usize,
    r_loc: usize,
    num_groups: usize,
    /// Systematic generator matrix `G_sys` of shape `n x k` (row-major).
    /// Rows `0..k` form the identity matrix `I_k`.
    g_sys: Vec<u8>,
    /// Precomputed Intel ISA-L encode tables for `k -> (n - k)` parity shards.
    encode_tbls: Vec<u8>,
    /// Maps each shard index `0..n` to its local repair group `0..num_groups`.
    coset_of_shard: Vec<usize>,
    /// Disjoint local repair groups of shard indices (each of size `r_loc + 1`).
    coset_members: Vec<Vec<usize>>,
    /// Evaluation point `alpha_s` in GF(2^8) for each shard `s in 0..n`.
    eval_points: Vec<u8>,
}

impl TamoBargCodec {
    /// Construct a new systematic Tamo-Barg codec over GF(2^8).
    pub fn new(n: u8, k: u8, r_loc: u8) -> Result<Self, EcError> {
        let invalid = |reason: &'static str| EcError::InvalidTamoBargParams { n, k, r_loc, reason };
        if k == 0 || r_loc == 0 {
            return Err(invalid("k and r_loc must be >= 1"));
        }
        if n <= k {
            return Err(invalid("n must be > k"));
        }
        let g = r_loc as u16 + 1;
        if !(255 % g == 0 || g.is_power_of_two()) {
            return Err(invalid(
                "group size r_loc+1 must divide 255 (multiplicative) or be a power of 2 (additive)",
            ));
        }
        if (n as u16) % g != 0 {
            return Err(invalid("n must be divisible by group size r_loc+1"));
        }
        let num_groups = (n as usize) / (g as usize);
        let max_k = num_groups * (r_loc as usize);
        if (k as usize) > max_k {
            return Err(invalid("k exceeds num_groups * r_loc"));
        }
        let d_min = (n as usize)
            .saturating_sub(k as usize)
            .saturating_sub((k as usize).div_ceil(r_loc as usize))
            + 2;
        if d_min < 2 {
            return Err(invalid("minimum distance must be >= 2"));
        }

        let is_mult = 255 % g == 0;
        let g_usize = g as usize;
        let n_usize = n as usize;
        let k_usize = k as usize;
        let r_usize = r_loc as usize;
        let m_usize = n_usize - k_usize;

        // Build `num_groups` disjoint cosets of size `g = r_loc + 1`.
        let mut cosets: Vec<Vec<u8>> = Vec::with_capacity(num_groups);
        if is_mult {
            let step = 255usize / g_usize;
            for c in 0..num_groups {
                let mut group = Vec::with_capacity(g_usize);
                for t in 0..g_usize {
                    let exp = (c + t * step) % 255;
                    group.push(GF.exp[exp]);
                }
                cosets.push(group);
            }
        } else {
            // Additive cosets of subspace H = {0..g}.
            for c in 0..num_groups {
                let base = (c * g_usize) as u8;
                let mut group = Vec::with_capacity(g_usize);
                for h in 0..g_usize {
                    group.push(base ^ (h as u8));
                }
                cosets.push(group);
            }
        }

        // Good polynomial g(x) constant on each coset.
        let eval_good = |x: u8| -> u8 {
            if is_mult {
                gf_pow(x, g as u32)
            } else {
                let mut prod = 1u8;
                for h in 0..g_usize {
                    prod = gf_mul(prod, x ^ (h as u8));
                }
                prod
            }
        };

        // Choose information set (size k) so M_info is block-Vandermonde and invertible:
        // first `r_loc` points of each coset until we have `k` systematic positions.
        let mut info_pairs: Vec<(usize, usize)> = Vec::with_capacity(k_usize);
        let mut parity_pairs: Vec<(usize, usize)> = Vec::with_capacity(m_usize);
        for (c_idx, group) in cosets.iter().enumerate() {
            for p_idx in 0..group.len() {
                if p_idx < r_usize && info_pairs.len() < k_usize {
                    info_pairs.push((c_idx, p_idx));
                } else {
                    parity_pairs.push((c_idx, p_idx));
                }
            }
        }
        debug_assert_eq!(info_pairs.len(), k_usize);
        debug_assert_eq!(parity_pairs.len(), m_usize);

        let mut ordered_points: Vec<u8> = Vec::with_capacity(n_usize);
        let mut coset_of_shard: Vec<usize> = Vec::with_capacity(n_usize);
        let mut coset_members: Vec<Vec<usize>> = vec![Vec::with_capacity(g_usize); num_groups];

        for (c_idx, p_idx) in info_pairs.into_iter().chain(parity_pairs.into_iter()) {
            let shard_idx = ordered_points.len();
            ordered_points.push(cosets[c_idx][p_idx]);
            coset_of_shard.push(c_idx);
            coset_members[c_idx].push(shard_idx);
        }

        // Build n x k evaluation matrix M over basis f_{j, i}(x) = x^i * g(x)^j
        // with i in 0..r_loc and j = 0, 1, ... until we have k basis terms.
        let mut m_mat = vec![0u8; n_usize * k_usize];
        for (row, &x) in ordered_points.iter().enumerate() {
            let gx = eval_good(x);
            let mut x_pows = vec![1u8; r_usize];
            for i in 1..r_usize {
                x_pows[i] = gf_mul(x_pows[i - 1], x);
            }
            let mut gx_pow = 1u8;
            let mut col = 0usize;
            while col < k_usize {
                for i in 0..r_usize {
                    if col >= k_usize {
                        break;
                    }
                    m_mat[row * k_usize + col] = gf_mul(x_pows[i], gx_pow);
                    col += 1;
                }
                gx_pow = gf_mul(gx_pow, gx);
            }
        }

        let m_info = &m_mat[0..k_usize * k_usize];
        let m_info_inv = invert_matrix(m_info, k_usize)?;
        let g_sys = mat_mul(&m_mat, n_usize, k_usize, &m_info_inv, k_usize);

        let parity_rows = &g_sys[k_usize * k_usize..];
        let mut encode_tbls = vec![0u8; 32 * k_usize * m_usize];
        // SAFETY: `encode_tbls` has length `32 * k * m` and `parity_rows` has length `k * m`.
        unsafe {
            erasure_isa_l_sys::ec_init_tables(
                k_usize as std::ffi::c_int,
                m_usize as std::ffi::c_int,
                parity_rows.as_ptr() as *mut u8,
                encode_tbls.as_mut_ptr(),
            );
        }

        Ok(Self {
            n: n_usize,
            k: k_usize,
            r_loc: r_usize,
            num_groups,
            g_sys,
            encode_tbls,
            coset_of_shard,
            coset_members,
            eval_points: ordered_points,
        })
    }

    /// Return the local repair group containing `shard_idx`.
    pub fn local_group_of(&self, shard_idx: usize) -> &[usize] {
        &self.coset_members[self.coset_of_shard[shard_idx]]
    }

    /// Number of disjoint local repair groups.
    pub fn num_groups(&self) -> usize {
        self.num_groups
    }

    /// Singleton-optimal minimum distance `d_min = n - k - ceil(k / r_loc) + 2`.
    pub fn min_distance(&self) -> usize {
        self.n - self.k - self.k.div_ceil(self.r_loc) + 2
    }

    /// Guaranteed arbitrary erasure tolerance `t_min = d_min - 1`.
    pub fn guaranteed_tolerance(&self) -> usize {
        self.min_distance() - 1
    }

    /// Precompute Lagrange interpolation coefficients at `target_shard` from its
    /// `r_loc` sibling evaluation points in the same coset.
    fn local_lagrange_coeffs(&self, target_shard: usize, helpers: &[usize]) -> Result<Vec<u8>, EcError> {
        let x_target = self.eval_points[target_shard];
        let mut coeffs = Vec::with_capacity(helpers.len());
        for (i, &hi) in helpers.iter().enumerate() {
            let xi = self.eval_points[hi];
            let mut num = 1u8;
            let mut den = 1u8;
            for (j, &hj) in helpers.iter().enumerate() {
                if i == j {
                    continue;
                }
                let xj = self.eval_points[hj];
                num = gf_mul(num, x_target ^ xj);
                den = gf_mul(den, xi ^ xj);
            }
            coeffs.push(gf_mul(num, gf_inv(den)?));
        }
        Ok(coeffs)
    }

    /// Select `k` linearly independent surviving rows from `available`.
    fn select_independent_rows(&self, available: &[bool]) -> Option<(Vec<usize>, Vec<u8>)> {
        let mut chosen = Vec::with_capacity(self.k);
        let mut basis: Vec<Vec<u8>> = Vec::with_capacity(self.k);
        let mut pivot_cols: Vec<usize> = Vec::with_capacity(self.k);
        let mut row_buf = vec![0u8; self.k];

        for (idx, &ok) in available.iter().enumerate().take(self.n) {
            if !ok {
                continue;
            }
            row_buf.copy_from_slice(&self.g_sys[idx * self.k..(idx + 1) * self.k]);
            for (b_row, &pcol) in basis.iter().zip(pivot_cols.iter()) {
                let factor = row_buf[pcol];
                if factor != 0 {
                    for c in 0..self.k {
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
                if chosen.len() == self.k {
                    let mut sub = Vec::with_capacity(self.k * self.k);
                    for &r in &chosen {
                        sub.extend_from_slice(&self.g_sys[r * self.k..(r + 1) * self.k]);
                    }
                    return Some((chosen, sub));
                }
            }
        }
        None
    }
}

impl EcCodec for TamoBargCodec {
    fn scheme(&self) -> EcScheme {
        EcScheme::TamoBarg {
            n: self.n as u8,
            k: self.k as u8,
            r_loc: self.r_loc as u8,
        }
    }

    fn data_shards(&self) -> usize {
        self.k
    }

    fn parity_shards(&self) -> usize {
        self.n - self.k
    }

    fn encode(&self, data: &[&[u8]], parity: &mut [&mut [u8]]) -> Result<(), EcError> {
        let m = self.n - self.k;
        if data.len() != self.k {
            return Err(EcError::ShardCountMismatch {
                expected: self.k,
                got: data.len(),
            });
        }
        if parity.len() != m {
            return Err(EcError::ShardCountMismatch {
                expected: m,
                got: parity.len(),
            });
        }
        let len = data[0].len();
        for s in data.iter().skip(1) {
            if s.len() != len {
                return Err(EcError::ShardLenMismatch {
                    expected: len,
                    got: s.len(),
                });
            }
        }
        for p in parity.iter() {
            if p.len() != len {
                return Err(EcError::ShardLenMismatch {
                    expected: len,
                    got: p.len(),
                });
            }
        }
        isal_encode_striped(self.k, m, &self.encode_tbls, data, parity, len);
        Ok(())
    }

    fn plan_repair(&self, target_shard: usize, available: &[bool]) -> Option<RepairPlan> {
        if target_shard >= self.n || available.len() != self.n {
            return None;
        }
        // Fast local repair path: works uniformly for BOTH data and parity shards!
        let group = self.local_group_of(target_shard);
        let mut helpers = Vec::with_capacity(self.r_loc);
        let mut local_ok = true;
        for &s in group {
            if s == target_shard {
                continue;
            }
            if !available[s] {
                local_ok = false;
                break;
            }
            helpers.push(s);
        }
        if local_ok && helpers.len() == self.r_loc {
            return Some(RepairPlan {
                target_shard,
                helper_shards: helpers,
            });
        }
        // Global fallback: pick k linearly independent surviving shards excluding target.
        let mut masked = available.to_vec();
        masked[target_shard] = false;
        let (chosen, _) = self.select_independent_rows(&masked)?;
        Some(RepairPlan {
            target_shard,
            helper_shards: chosen,
        })
    }

    fn reconstruct(&self, shards: &mut [Option<Vec<u8>>]) -> Result<(), EcError> {
        if shards.len() != self.n {
            return Err(EcError::ShardCountMismatch {
                expected: self.n,
                got: shards.len(),
            });
        }
        let mut shard_len = None;
        let mut missing = Vec::new();
        for (idx, slot) in shards.iter().enumerate() {
            match slot {
                Some(buf) => match shard_len {
                    None => shard_len = Some(buf.len()),
                    Some(expected) if buf.len() != expected => {
                        return Err(EcError::ShardLenMismatch {
                            expected,
                            got: buf.len(),
                        });
                    }
                    Some(_) => {}
                },
                None => missing.push(idx),
            }
        }
        if missing.is_empty() {
            return Ok(());
        }
        let len = shard_len.ok_or(EcError::TooFewShards {
            required: self.r_loc,
            available: 0,
        })?;

        // Fast local path: if there is exactly 1 missing shard and all r_loc
        // siblings in its local coset are present, recover with Intel ISA-L in r_loc reads!
        if missing.len() == 1 {
            let target = missing[0];
            let group = self.local_group_of(target);
            let helpers: Vec<usize> = group.iter().copied().filter(|&s| s != target).collect();
            if helpers.len() == self.r_loc && helpers.iter().all(|&h| shards[h].is_some()) {
                let coeffs = self.local_lagrange_coeffs(target, &helpers)?;
                let mut tbls = vec![0u8; 32 * self.r_loc];
                // SAFETY: `tbls` has length `32 * r_loc * 1` and `coeffs` has length `r_loc`.
                unsafe {
                    erasure_isa_l_sys::ec_init_tables(
                        self.r_loc as std::ffi::c_int,
                        1,
                        coeffs.as_ptr() as *mut u8,
                        tbls.as_mut_ptr(),
                    );
                }
                let inputs: Vec<&[u8]> = helpers
                    .iter()
                    .map(|&h| shards[h].as_deref().unwrap())
                    .collect();
                let mut recovered = vec![0u8; len];
                let mut outs = [recovered.as_mut_slice()];
                isal_encode_striped(self.r_loc, 1, &tbls, &inputs, &mut outs, len);
                shards[target] = Some(recovered);
                return Ok(());
            }
        }

        // Global path: choose k linearly independent surviving rows, invert, and
        // recover all missing shards in one Intel ISA-L call.
        let available: Vec<bool> = shards.iter().map(Option::is_some).collect();
        let (chosen, sub) = self.select_independent_rows(&available).ok_or_else(|| {
            let avail_cnt = available.iter().filter(|&&b| b).count();
            if avail_cnt >= self.k {
                EcError::SingularMatrix
            } else {
                EcError::TooFewShards {
                    required: self.k,
                    available: avail_cnt,
                }
            }
        })?;
        let sub_inv = invert_matrix(&sub, self.k)?;
        let mut dec_rows = Vec::with_capacity(missing.len() * self.k);
        for &m_idx in &missing {
            let target_row = &self.g_sys[m_idx * self.k..(m_idx + 1) * self.k];
            let rec_row = mat_mul(target_row, 1, self.k, &sub_inv, self.k);
            dec_rows.extend_from_slice(&rec_row);
        }
        let mut tbls = vec![0u8; 32 * self.k * missing.len()];
        // SAFETY: `tbls` has length `32 * k * missing.len()` and `dec_rows` has length `k * missing.len()`.
        unsafe {
            erasure_isa_l_sys::ec_init_tables(
                self.k as std::ffi::c_int,
                missing.len() as std::ffi::c_int,
                dec_rows.as_mut_ptr(),
                tbls.as_mut_ptr(),
            );
        }
        let inputs: Vec<&[u8]> = chosen
            .iter()
            .map(|&idx| shards[idx].as_deref().unwrap())
            .collect();
        let mut recovered: Vec<Vec<u8>> = missing.iter().map(|_| vec![0u8; len]).collect();
        let mut outs: Vec<&mut [u8]> = recovered.iter_mut().map(Vec::as_mut_slice).collect();
        isal_encode_striped(self.k, missing.len(), &tbls, &inputs, &mut outs, len);
        for (m_idx, buf) in missing.into_iter().zip(recovered) {
            shards[m_idx] = Some(buf);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_data(k: usize, len: usize) -> Vec<Vec<u8>> {
        (0..k)
            .map(|i| {
                (0..len)
                    .map(|j| ((i * 73 + j * 19 + 11) & 0xFF) as u8)
                    .collect()
            })
            .collect()
    }

    fn check_codec_local_and_global(n: u8, k: u8, r_loc: u8, len: usize) {
        let codec = TamoBargCodec::new(n, k, r_loc).expect("construct TamoBargCodec");
        let data = make_data(k as usize, len);
        let data_refs: Vec<&[u8]> = data.iter().map(Vec::as_slice).collect();
        let m = (n - k) as usize;
        let mut parity: Vec<Vec<u8>> = (0..m).map(|_| vec![0u8; len]).collect();
        let mut parity_refs: Vec<&mut [u8]> = parity.iter_mut().map(Vec::as_mut_slice).collect();
        codec.encode(&data_refs, &mut parity_refs).expect("encode");

        let full: Vec<Vec<u8>> = data.into_iter().chain(parity).collect();

        // 1. Every single shard (data AND parity) repairs locally with exactly r_loc helpers.
        let step = (n as usize / 16).max(1);
        for target in (0..n as usize).step_by(step) {
            let mut avail = vec![true; n as usize];
            avail[target] = false;
            let plan = codec.plan_repair(target, &avail).expect("local plan");
            assert_eq!(plan.helper_shards.len(), r_loc as usize);
            assert!(plan.helper_shards.iter().all(|&h| {
                codec.coset_of_shard[h] == codec.coset_of_shard[target] && h != target
            }));

            let mut shards: Vec<Option<Vec<u8>>> = full.iter().cloned().map(Some).collect();
            shards[target] = None;
            codec.reconstruct(&mut shards).expect("local reconstruct");
            assert_eq!(shards[target].as_ref().unwrap(), &full[target]);
        }

        // 2. Global recovery of `guaranteed_tolerance()` arbitrary erasures.
        let t_min = codec.guaranteed_tolerance();
        let mut shards: Vec<Option<Vec<u8>>> = full.iter().cloned().map(Some).collect();
        let erased: Vec<usize> = (0..t_min).map(|i| (i * 3) % (n as usize)).collect();
        for &e in &erased {
            shards[e] = None;
        }
        codec.reconstruct(&mut shards).expect("global reconstruct");
        for &e in &erased {
            assert_eq!(shards[e].as_ref().unwrap(), &full[e]);
        }
    }

    #[test]
    fn tamo_barg_multiplicative_and_additive_roundtrip_isal() {
        check_codec_local_and_global(15, 11, 4, 4096);
        check_codec_local_and_global(16, 12, 7, 4096);
        check_codec_local_and_global(105, 92, 14, 1024);
        check_codec_local_and_global(135, 118, 14, 1024);
        check_codec_local_and_global(144, 128, 15, 1024);
        check_codec_local_and_global(165, 145, 14, 1024);
    }

    #[test]
    fn tamo_barg_plan_repair_excludes_target() {
        let codec = TamoBargCodec::new(15, 11, 4).expect("codec");
        let all_avail = vec![true; codec.total_shards()];
        for target in 0..codec.total_shards() {
            let plan = codec.plan_repair(target, &all_avail).expect("plan");
            assert!(
                !plan.helper_shards.contains(&target),
                "target {target} must not appear in helper_shards {:?}",
                plan.helper_shards
            );
        }
    }
}
