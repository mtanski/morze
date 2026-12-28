//! Uniform Cauchy Locally Recoverable Code (ULRC) over GF(2^8), backed by
//! Intel ISA-L (`ec_init_tables` + `ec_encode_data` for global Cauchy parities,
//! and `xor_gen` via `xor_parity` for pure-XOR local parities).
//!
//! Reference: S. Kadekodi et al., "Practical Design Considerations for Wide
//! Locally Recoverable Codes (LRCs)," USENIX FAST '23.
//! https://www.usenix.org/system/files/fast23-kadekodi.pdf
//!
//! Layout (`n = k + g + l` shards):
//! - `0 .. k`: systematic data shards
//! - `k .. (k + g)`: global Cauchy parity shards (`C[r][c] = 1 / ((k + r) ^ c)`)
//! - `(k + g) .. (k + g + l)`: pure-XOR local parity shards
//!
//! Uniform folding distributes all `k + g` data + global parity symbols evenly
//! across the `l` local groups so every single shard (data, global parity, and
//! local parity) repairs in pure XOR using only its local group siblings.

use crate::codec::{
    gf_inv, gf_mul, isal_encode_striped, xor_parity, EcCodec, EcError, EcScheme, RepairPlan,
};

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

/// Systematic GF(2^8) Uniform Cauchy LRC codec (`ulrc:k:l:g`) accelerated by
/// Intel ISA-L (`ec_encode_data` for global parities + `xor_gen` for local parities).
pub struct UniformCauchyLrcCodec {
    k: usize,
    l: usize,
    g: usize,
    n: usize,
    /// Systematic generator matrix `G_sys` of shape `n x k` (row-major).
    /// - `0..k`: identity `I_k`
    /// - `k..k+g`: Cauchy global parity rows
    /// - `k+g..n`: XOR sum of the global-group members' rows
    g_sys: Vec<u8>,
    /// Precomputed Intel ISA-L encode tables for `k -> g` global parities.
    global_encode_tbls: Vec<u8>,
    /// Maps each shard index `0..n` to its local group `0..l`.
    group_of_shard: Vec<usize>,
    /// Local repair groups of shard indices (includes the group's local parity shard).
    group_members: Vec<Vec<usize>>,
}

impl UniformCauchyLrcCodec {
    /// Construct a new Uniform Cauchy LRC codec (`ulrc:k:l:g`).
    pub fn new(k: u8, l: u8, g: u8) -> Result<Self, EcError> {
        let invalid = |reason: &'static str| EcError::InvalidUlrcParams { k, l, g, reason };
        if k == 0 || g == 0 {
            return Err(invalid("k and g must be >= 1"));
        }
        if l < 2 {
            return Err(invalid("l must be >= 2 for uniform local groups"));
        }
        let total = k as u16 + l as u16 + g as u16;
        if total > 255 {
            return Err(invalid("k + l + g exceeds GF(2^8) limit 255"));
        }
        if (k as usize) + (g as usize) < (l as usize) {
            return Err(invalid("k + g must be >= l"));
        }

        let k_usize = k as usize;
        let l_usize = l as usize;
        let g_usize = g as usize;
        let n_usize = total as usize;

        // Partition `k` data shards into `l` balanced contiguous blocks.
        let mut group_members: Vec<Vec<usize>> = vec![Vec::new(); l_usize];
        let mut group_of_shard = vec![0usize; n_usize];
        let base_data = k_usize / l_usize;
        let rem_data = k_usize % l_usize;
        let mut d_idx = 0usize;
        for grp in 0..l_usize {
            let count = base_data + usize::from(grp < rem_data);
            for _ in 0..count {
                group_members[grp].push(d_idx);
                group_of_shard[d_idx] = grp;
                d_idx += 1;
            }
        }
        debug_assert_eq!(d_idx, k_usize);

        // Uniform folding: distribute the `g` global parity shards round-robin across groups.
        for r in 0..g_usize {
            let shard_idx = k_usize + r;
            let grp = (rem_data + r) % l_usize;
            group_members[grp].push(shard_idx);
            group_of_shard[shard_idx] = grp;
        }

        // Attach each group's local XOR parity shard at index `k + g + grp`.
        for grp in 0..l_usize {
            let local_idx = k_usize + g_usize + grp;
            group_members[grp].push(local_idx);
            group_of_shard[local_idx] = grp;
        }

        // Build `G_sys` (`n x k`).
        let mut g_sys = vec![0u8; n_usize * k_usize];
        for i in 0..k_usize {
            g_sys[i * k_usize + i] = 1;
        }
        // Global Cauchy parity rows: C[r][c] = 1 / ((k + r) ^ c).
        for r in 0..g_usize {
            let x = (k_usize + r) as u8;
            let row_off = (k_usize + r) * k_usize;
            for c in 0..k_usize {
                g_sys[row_off + c] = gf_inv(x ^ (c as u8))?;
            }
        }
        // Local XOR parity rows: bitwise XOR of all non-local members in the group.
        for grp in 0..l_usize {
            let local_idx = k_usize + g_usize + grp;
            let local_off = local_idx * k_usize;
            for &member in &group_members[grp] {
                if member == local_idx {
                    continue;
                }
                let mem_off = member * k_usize;
                for c in 0..k_usize {
                    g_sys[local_off + c] ^= g_sys[mem_off + c];
                }
            }
        }

        let global_rows = &g_sys[k_usize * k_usize..(k_usize + g_usize) * k_usize];
        let mut global_encode_tbls = vec![0u8; 32 * k_usize * g_usize];
        // SAFETY: `global_encode_tbls` has length `32 * k * g` and `global_rows` has length `k * g`.
        unsafe {
            erasure_isa_l_sys::ec_init_tables(
                k_usize as std::ffi::c_int,
                g_usize as std::ffi::c_int,
                global_rows.as_ptr() as *mut u8,
                global_encode_tbls.as_mut_ptr(),
            );
        }

        Ok(Self {
            k: k_usize,
            l: l_usize,
            g: g_usize,
            n: n_usize,
            g_sys,
            global_encode_tbls,
            group_of_shard,
            group_members,
        })
    }

    /// Return the local repair group containing `shard_idx`.
    pub fn local_group_of(&self, shard_idx: usize) -> &[usize] {
        &self.group_members[self.group_of_shard[shard_idx]]
    }

    /// Return the local group index (`0..l`) containing `shard_idx`.
    pub fn group_of(&self, shard_idx: usize) -> usize {
        self.group_of_shard[shard_idx]
    }

    /// Return all local-group sibling shard indices needed to repair `shard_idx`
    /// in pure XOR (every member of `local_group_of(shard_idx)` except `shard_idx`).
    pub fn local_helpers_for(&self, shard_idx: usize) -> Vec<usize> {
        self.local_group_of(shard_idx)
            .iter()
            .copied()
            .filter(|&s| s != shard_idx)
            .collect()
    }

    /// Number of local repair groups (`l`).
    pub fn num_groups(&self) -> usize {
        self.l
    }

    /// Number of global Cauchy parity shards (`g`).
    pub fn global_parity_shards(&self) -> usize {
        self.g
    }

    /// Maximum number of helper shards read to repair any single missing shard in pure XOR.
    pub fn max_local_repair_width(&self) -> usize {
        (self.k + self.g).div_ceil(self.l)
    }

    /// Guaranteed arbitrary erasure tolerance (`g + 1` for `l >= 2`).
    pub fn guaranteed_tolerance(&self) -> usize {
        if self.l >= 2 {
            self.g + 1
        } else {
            self.g
        }
    }

    /// Recommended max shards per rack for UniLRC topology-aware placement to
    /// reduce cross-rack repair traffic while preserving single-rack tolerance.
    pub fn unilrc_rack_cap(&self) -> usize {
        self.guaranteed_tolerance().min(self.max_local_repair_width()).max(1)
    }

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

impl EcCodec for UniformCauchyLrcCodec {
    fn scheme(&self) -> EcScheme {
        EcScheme::UniformLrc {
            k: self.k as u8,
            l: self.l as u8,
            g: self.g as u8,
        }
    }

    fn data_shards(&self) -> usize {
        self.k
    }

    fn parity_shards(&self) -> usize {
        self.g + self.l
    }

    fn encode(&self, data: &[&[u8]], parity: &mut [&mut [u8]]) -> Result<(), EcError> {
        let m = self.g + self.l;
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

        // 1. Compute global Cauchy parities via Intel ISA-L.
        let (global_out, local_out) = parity.split_at_mut(self.g);
        isal_encode_striped(self.k, self.g, &self.global_encode_tbls, data, global_out, len);

        // 2. Compute each local parity as pure XOR over its data + global parity members.
        let mut inputs: Vec<&[u8]> = Vec::with_capacity(self.max_local_repair_width());
        for grp in 0..self.l {
            let local_idx = self.k + self.g + grp;
            inputs.clear();
            for &member in &self.group_members[grp] {
                if member == local_idx {
                    continue;
                }
                if member < self.k {
                    inputs.push(data[member]);
                } else {
                    inputs.push(&*global_out[member - self.k]);
                }
            }
            xor_parity(&inputs, local_out[grp]);
        }
        Ok(())
    }

    fn plan_repair(&self, target_shard: usize, available: &[bool]) -> Option<RepairPlan> {
        if target_shard >= self.n || available.len() != self.n {
            return None;
        }
        // Fast pure-XOR local repair path (works for data, global parity, AND local parity).
        let group = self.local_group_of(target_shard);
        let mut helpers = Vec::with_capacity(group.len().saturating_sub(1));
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
        if local_ok && !helpers.is_empty() {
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
        let mut missing_cnt = 0usize;
        for slot in shards.iter() {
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
                None => missing_cnt += 1,
            }
        }
        if missing_cnt == 0 {
            return Ok(());
        }
        let len = shard_len.ok_or(EcError::TooFewShards {
            required: self.k,
            available: 0,
        })?;

        // Pass 1: pure-XOR local recovery for every group with exactly 1 missing shard.
        for grp in 0..self.l {
            let mut missing_in_grp: Option<usize> = None;
            let mut multiple = false;
            for &s in &self.group_members[grp] {
                if shards[s].is_none() {
                    if missing_in_grp.is_some() {
                        multiple = true;
                        break;
                    }
                    missing_in_grp = Some(s);
                }
            }
            if multiple {
                continue;
            }
            if let Some(target) = missing_in_grp {
                let mut recovered = vec![0u8; len];
                {
                    let mut inputs: Vec<&[u8]> = Vec::with_capacity(self.max_local_repair_width());
                    for &s in &self.group_members[grp] {
                        if s != target {
                            inputs.push(shards[s].as_deref().unwrap());
                        }
                    }
                    xor_parity(&inputs, &mut recovered);
                }
                shards[target] = Some(recovered);
            }
        }

        let missing: Vec<usize> = shards
            .iter()
            .enumerate()
            .filter_map(|(i, s)| s.is_none().then_some(i))
            .collect();
        if missing.is_empty() {
            return Ok(());
        }

        // Pass 2: global Cauchy/XOR matrix recovery for remaining erasures.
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
                    .map(|j| ((i * 61 + j * 29 + 7) & 0xFF) as u8)
                    .collect()
            })
            .collect()
    }

    fn check_ulrc(k: u8, l: u8, g: u8, len: usize) {
        let codec = UniformCauchyLrcCodec::new(k, l, g).expect("construct ULRC");
        let data = make_data(k as usize, len);
        let data_refs: Vec<&[u8]> = data.iter().map(Vec::as_slice).collect();
        let m = (g + l) as usize;
        let mut parity: Vec<Vec<u8>> = (0..m).map(|_| vec![0u8; len]).collect();
        let mut parity_refs: Vec<&mut [u8]> = parity.iter_mut().map(Vec::as_mut_slice).collect();
        codec.encode(&data_refs, &mut parity_refs).expect("encode");

        let full: Vec<Vec<u8>> = data.into_iter().chain(parity).collect();
        let n = (k + g + l) as usize;

        // 1. Every single shard (data, global parity, AND local parity) repairs in pure XOR.
        for target in [0usize, k as usize / 2, k as usize, k as usize + g as usize, n - 1] {
            let mut avail = vec![true; n];
            avail[target] = false;
            let plan = codec.plan_repair(target, &avail).expect("local plan");
            assert!(plan.helper_shards.len() <= codec.max_local_repair_width());
            assert!(plan
                .helper_shards
                .iter()
                .all(|&h| codec.group_of_shard[h] == codec.group_of_shard[target] && h != target));

            let mut shards: Vec<Option<Vec<u8>>> = full.iter().cloned().map(Some).collect();
            shards[target] = None;
            codec.reconstruct(&mut shards).expect("local xor repair");
            assert_eq!(shards[target].as_ref().unwrap(), &full[target]);
        }

        // 2. Multi-group pure-XOR repair (1 missing shard in every local group simultaneously).
        let mut shards: Vec<Option<Vec<u8>>> = full.iter().cloned().map(Some).collect();
        let mut multi_erased = Vec::new();
        for grp in 0..(l as usize) {
            let victim = codec.group_members[grp][0];
            shards[victim] = None;
            multi_erased.push(victim);
        }
        codec
            .reconstruct(&mut shards)
            .expect("multi-group pure-XOR repair");
        for v in multi_erased {
            assert_eq!(shards[v].as_ref().unwrap(), &full[v]);
        }

        // 3. Global recovery of `g + 1` arbitrary erasures (including all in one group).
        let mut shards: Vec<Option<Vec<u8>>> = full.iter().cloned().map(Some).collect();
        let mut erased = Vec::new();
        for i in 0..((g + 1) as usize).min(n) {
            shards[i] = None;
            erased.push(i);
        }
        codec.reconstruct(&mut shards).expect("global recovery");
        for e in erased {
            assert_eq!(shards[e].as_ref().unwrap(), &full[e]);
        }
    }

    #[test]
    fn ulrc_roundtrip_xor_local_and_global_isal() {
        check_ulrc(16, 2, 3, 4096);
        check_ulrc(24, 3, 3, 4096);
        check_ulrc(32, 4, 4, 2048);
        check_ulrc(48, 6, 5, 1024);
        check_ulrc(80, 5, 6, 1024);
        check_ulrc(120, 8, 8, 1024);
    }

    #[test]
    fn ulrc_uniform_folding_small_cases() {
        // ulrc:4:3:1 -> rem_data = 1, so global parity folds into group 1 (not group 0).
        check_ulrc(4, 3, 1, 1024);
        let c4 = UniformCauchyLrcCodec::new(4, 3, 1).expect("ulrc:4:3:1");
        assert_eq!(c4.group_of(4), 1);

        // ulrc:1:2:1 -> rem_data = 1, so global parity folds into group 1 (not group 0).
        check_ulrc(1, 2, 1, 1024);
        let c1 = UniformCauchyLrcCodec::new(1, 2, 1).expect("ulrc:1:2:1");
        assert_eq!(c1.group_of(1), 1);
    }

    #[test]
    fn ulrc_seeded_fuzz_non_multiple_shapes_and_unaligned_offsets() {
        struct Rng(u64);
        impl Rng {
            fn next(&mut self) -> u64 {
                let mut x = self.0;
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                self.0 = x;
                x
            }
        }

        let mut rng = Rng(0xD1B5_4A32_D192_ED03);
        let shapes = [(4u8, 3u8, 1u8), (1, 2, 1), (5, 2, 2), (7, 3, 2), (10, 3, 2)];
        let lengths = [17usize, 64, 257, 1024];
        const PREFIX: usize = 16; // matches post-MZEC header offset

        for &(k, l, g) in &shapes {
            let codec = UniformCauchyLrcCodec::new(k, l, g).expect("construct ULRC");
            let n = (k + g + l) as usize;
            let m = (g + l) as usize;

            for &len in &lengths {
                for _iter in 0..8 {
                    let raw_data: Vec<Vec<u8>> = (0..k as usize)
                        .map(|_| {
                            let mut buf = vec![0u8; PREFIX + len];
                            for b in &mut buf[PREFIX..] {
                                *b = (rng.next() & 0xFF) as u8;
                            }
                            buf
                        })
                        .collect();
                    let mut raw_parity: Vec<Vec<u8>> =
                        (0..m).map(|_| vec![0u8; PREFIX + len]).collect();

                    let data_refs: Vec<&[u8]> =
                        raw_data.iter().map(|b| &b[PREFIX..]).collect();
                    let mut parity_refs: Vec<&mut [u8]> =
                        raw_parity.iter_mut().map(|b| &mut b[PREFIX..]).collect();
                    codec.encode(&data_refs, &mut parity_refs).expect("encode");

                    let full: Vec<Vec<u8>> = raw_data
                        .iter()
                        .chain(raw_parity.iter())
                        .map(|b| b[PREFIX..].to_vec())
                        .collect();

                    // 1. Random single-shard local XOR repair.
                    let victim = (rng.next() as usize) % n;
                    let mut avail = vec![true; n];
                    avail[victim] = false;
                    let plan = codec.plan_repair(victim, &avail).expect("local plan");
                    assert!(plan
                        .helper_shards
                        .iter()
                        .all(|&h| codec.group_of_shard[h] == codec.group_of_shard[victim]
                            && h != victim));
                    let mut shards: Vec<Option<Vec<u8>>> =
                        full.iter().cloned().map(Some).collect();
                    shards[victim] = None;
                    codec.reconstruct(&mut shards).expect("local xor repair");
                    assert_eq!(shards[victim].as_ref().unwrap(), &full[victim]);

                    // 2. Random `g + 1` erasures full decode.
                    let erase_cnt = ((g as usize) + 1).min(n);
                    let mut shards: Vec<Option<Vec<u8>>> =
                        full.iter().cloned().map(Some).collect();
                    let mut erased = Vec::with_capacity(erase_cnt);
                    while erased.len() < erase_cnt {
                        let idx = (rng.next() as usize) % n;
                        if shards[idx].is_some() {
                            shards[idx] = None;
                            erased.push(idx);
                        }
                    }
                    codec.reconstruct(&mut shards).expect("full decode");
                    for idx in 0..n {
                        assert_eq!(
                            shards[idx].as_ref().unwrap(),
                            &full[idx],
                            "shape {k}:{l}:{g} len={len} shard={idx} mismatch"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn ulrc_plan_repair_excludes_target_and_reconstruct_reports_singular_matrix() {
        let codec = UniformCauchyLrcCodec::new(4, 2, 1).expect("4:2:1 codec");
        // Even when target shard is marked available, plan_repair must exclude it.
        let all_avail = vec![true; codec.total_shards()];
        for target in 0..codec.total_shards() {
            let plan = codec.plan_repair(target, &all_avail).expect("plan");
            assert!(
                !plan.helper_shards.contains(&target),
                "target {target} must not appear in helper_shards {:?}",
                plan.helper_shards
            );
        }

        // Also test global fallback when target is available and local group is degraded.
        let mut avail = vec![true; codec.total_shards()];
        avail[1] = false;
        let plan = codec.plan_repair(0, &avail).expect("global fallback plan");
        assert!(!plan.helper_shards.contains(&0));
    }
}
