//! Integer-indexed hierarchical topology tree and fast top-down HRW ranking.
//!
//! Designed for clusters with hundreds of thousands of drives where scanning
//! and sorting every candidate per PG is prohibitive. A [`TopologyTree`] is
//! built once per `(ClusterMap, pool)` snapshot in flat contiguous `Vec`s with
//! precomputed subtree weights and zero per-lookup heap allocations inside the
//! scoring loop.
//!
//! Weight sanitization differs intentionally from [`crate::rank_candidates`]:
//! `rank_candidates` clamps non-finite and `< 1.0` weights to `1.0`, whereas
//! [`TopologyTree`] skips leaves with `!weight.is_finite() || weight <= 0.0`
//! and preserves positive fractional weights in `(0.0, 1.0)` so internal
//! subtree sums remain strictly positive and finite.

use std::cmp::Ordering;
use std::collections::VecDeque;

use crate::{hash_unit_open_01, splitmix64};

/// Compact node stored in [`TopologyTree::nodes`].
///
/// Internal nodes have `child_count > 0` and `candidate_index == usize::MAX`.
/// Leaf nodes have `child_count == 0` and store the caller's `candidate_index`.
#[derive(Clone, Copy, Debug)]
struct TopologyNode {
    id: u64,
    weight: f64,
    first_child: u32,
    child_count: u32,
    candidate_index: usize,
}

/// Flat, canonical, integer-indexed rooted topology tree.
///
/// Node `0` is always the root. Depth `0` is the root, depth `1` corresponds to
/// `path[0]`, and so on. `disjoint_depth` identifies the path level at which
/// selected candidates must be mutually disjoint (0-indexed into `path`, so
/// `disjoint_depth == 0` enforces at most one selected leaf per direct child of
/// the root).
#[derive(Clone, Debug)]
pub struct TopologyTree {
    nodes: Vec<TopologyNode>,
    children: Vec<u32>,
    /// Precomputed bucket node indices when `disjoint_depth > 0`.
    /// Empty when `disjoint_depth == 0`, in which case the root's child slice
    /// is used directly.
    disjoint_buckets: Vec<u32>,
    disjoint_depth: u32,
    leaf_count: usize,
}

impl TopologyTree {
    /// Build a tree directly from `(candidate_index, id, weight, path)` entries.
    ///
    /// For large clusters, prefer [`TopologyBuilder`] to avoid allocating one
    /// `Vec<u64>` per leaf.
    pub fn from_leaves<'a>(
        leaves: impl IntoIterator<Item = (usize, u64, f64, &'a [u64])>,
        disjoint_depth: usize,
    ) -> Self {
        let mut builder = TopologyBuilder::new();
        for (candidate_index, id, weight, path) in leaves {
            builder.push(candidate_index, id, weight, path);
        }
        builder.build(disjoint_depth)
    }

    /// Returns `true` if the tree contains no valid leaves.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.leaf_count == 0
    }

    /// Number of valid leaf candidates stored in the tree.
    #[inline]
    pub fn leaf_count(&self) -> usize {
        self.leaf_count
    }

    /// Total number of nodes (root + internal + leaf) stored in the tree.
    #[inline]
    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }

    /// Number of disjoint failure-domain buckets selectable at `disjoint_depth`.
    #[inline]
    pub fn bucket_count(&self) -> usize {
        self.disjoint_bucket_indices().len()
    }

    /// Zero-based path level at which domain disjointness is enforced.
    #[inline]
    pub fn disjoint_depth(&self) -> usize {
        self.disjoint_depth as usize
    }

    /// Precomputed total weight across all valid leaves in the tree.
    #[inline]
    pub fn total_weight(&self) -> f64 {
        self.nodes.first().map_or(0.0, |n| n.weight)
    }

    #[inline]
    fn disjoint_bucket_indices(&self) -> &[u32] {
        if self.disjoint_depth == 0 {
            let root = self.nodes[0];
            let first = root.first_child as usize;
            let end = first + root.child_count as usize;
            &self.children[first..end]
        } else {
            &self.disjoint_buckets
        }
    }

    #[inline]
    fn pick_best_leaf(&self, seed_a: u64, seed_b: u64, start_node: u32, start_depth: u32) -> usize {
        let mut cur = start_node;
        let mut depth = start_depth;
        loop {
            let node = self.nodes[cur as usize];
            if node.child_count == 0 {
                return node.candidate_index;
            }
            let s_a = level_seed(seed_a ^ splitmix64(node.id), depth);
            let first = node.first_child as usize;
            let end = first + node.child_count as usize;
            let mut best_child = self.children[first];
            let first_node = self.nodes[best_child as usize];
            let mut best_score = hrw_score(s_a, seed_b, first_node.id, first_node.weight);
            let mut best_id = first_node.id;
            for &child_idx in &self.children[first + 1..end] {
                let child = self.nodes[child_idx as usize];
                let score = hrw_score(s_a, seed_b, child.id, child.weight);
                let cmp = score.total_cmp(&best_score);
                if cmp.is_gt() || (cmp.is_eq() && child.id < best_id) {
                    best_score = score;
                    best_id = child.id;
                    best_child = child_idx;
                }
            }
            cur = best_child;
            depth = depth.saturating_add(1);
        }
    }
}

#[derive(Clone, Copy)]
struct BuilderEntry {
    candidate_index: usize,
    id: u64,
    weight: f64,
    path_start: u32,
    path_len: u32,
}

/// Zero-per-leaf-allocation builder for [`TopologyTree`].
#[derive(Default)]
pub struct TopologyBuilder {
    entries: Vec<BuilderEntry>,
    path_buf: Vec<u64>,
}

impl TopologyBuilder {
    /// Create an empty builder.
    pub fn new() -> Self {
        Self::default()
    }

    /// Create a builder with preallocated capacity for `leaves` entries and
    /// `path_elems` total path segments across all leaves.
    pub fn with_capacity(leaves: usize, path_elems: usize) -> Self {
        Self {
            entries: Vec::with_capacity(leaves),
            path_buf: Vec::with_capacity(path_elems),
        }
    }

    /// Append a leaf candidate with its ancestor domain path (ordered from
    /// outermost domain to innermost parent of the leaf).
    ///
    /// Leaves whose `weight` is non-finite or `<= 0.0` are ignored.
    pub fn push(&mut self, candidate_index: usize, id: u64, weight: f64, path: &[u64]) {
        if !weight.is_finite() || weight <= 0.0 {
            return;
        }
        let path_start = u32::try_from(self.path_buf.len()).expect("topology path buffer overflow");
        let path_len = u32::try_from(path.len()).expect("topology path depth overflow");
        self.path_buf.extend_from_slice(path);
        self.entries.push(BuilderEntry {
            candidate_index,
            id,
            weight,
            path_start,
            path_len,
        });
    }

    /// Consume the builder and construct a canonical [`TopologyTree`] whose
    /// layout is independent of insertion order.
    pub fn build(self, disjoint_depth: usize) -> TopologyTree {
        let Self {
            mut entries,
            path_buf,
        } = self;

        let disjoint_depth_u32 =
            u32::try_from(disjoint_depth).expect("topology disjoint_depth overflow");

        let leaf_count = entries.len();
        let mut nodes = Vec::new();
        nodes.push(TopologyNode {
            id: 0,
            weight: 0.0,
            first_child: 0,
            child_count: 0,
            candidate_index: usize::MAX,
        });

        if entries.is_empty() {
            return TopologyTree {
                nodes,
                children: Vec::new(),
                disjoint_buckets: Vec::new(),
                disjoint_depth: disjoint_depth_u32,
                leaf_count: 0,
            };
        }

        // Canonical lexicographical ordering ensures the tree layout is
        // completely independent of input insertion order.
        entries.sort_unstable_by(|a, b| {
            let pa = entry_path(&path_buf, a);
            let pb = entry_path(&path_buf, b);
            pa.cmp(pb)
                .then_with(|| a.id.cmp(&b.id))
                .then_with(|| a.candidate_index.cmp(&b.candidate_index))
        });

        let mut children: Vec<u32> = Vec::new();
        let mut disjoint_buckets: Vec<u32> = Vec::new();
        let mut queue: VecDeque<(u32, usize, usize, usize)> = VecDeque::new();
        queue.push_back((0, 0, entries.len(), 0));

        while let Some((parent_idx, start, end, depth)) = queue.pop_front() {
            let first_child = u32::try_from(children.len()).expect("topology children overflow");
            let mut pos = start;

            // Entries with path.len() == depth sort immediately before entries
            // with path.len() > depth under lexicographical slice ordering.
            while pos < end && (entries[pos].path_len as usize) == depth {
                let e = entries[pos];
                let leaf_idx = u32::try_from(nodes.len()).expect("topology node count overflow");
                nodes.push(TopologyNode {
                    id: e.id,
                    weight: e.weight,
                    first_child: 0,
                    child_count: 0,
                    candidate_index: e.candidate_index,
                });
                children.push(leaf_idx);
                if disjoint_depth > 0 && depth <= disjoint_depth {
                    disjoint_buckets.push(leaf_idx);
                }
                pos += 1;
            }

            while pos < end {
                let group_id = path_buf[entries[pos].path_start as usize + depth];
                let run_start = pos;
                pos += 1;
                while pos < end && path_buf[entries[pos].path_start as usize + depth] == group_id {
                    pos += 1;
                }
                let child_idx = u32::try_from(nodes.len()).expect("topology node count overflow");
                nodes.push(TopologyNode {
                    id: group_id,
                    weight: 0.0,
                    first_child: 0,
                    child_count: 0,
                    candidate_index: usize::MAX,
                });
                children.push(child_idx);
                if disjoint_depth > 0 && depth == disjoint_depth {
                    disjoint_buckets.push(child_idx);
                }
                queue.push_back((child_idx, run_start, pos, depth + 1));
            }

            let child_count = u32::try_from(children.len() - first_child as usize)
                .expect("topology fanout overflow");
            nodes[parent_idx as usize].first_child = first_child;
            nodes[parent_idx as usize].child_count = child_count;
        }

        // Every child has index strictly greater than its parent (BFS order),
        // so a single reverse pass computes exact hierarchical subtree weights.
        for idx in (0..nodes.len()).rev() {
            let node = nodes[idx];
            if node.child_count > 0 {
                let first = node.first_child as usize;
                let end = first + node.child_count as usize;
                let mut sum = 0.0;
                for &child_idx in &children[first..end] {
                    sum += nodes[child_idx as usize].weight;
                }
                assert!(
                    sum.is_finite() && sum > 0.0,
                    "topology subtree weight overflow or non-positive sum: {sum}"
                );
                nodes[idx].weight = sum;
            }
        }

        TopologyTree {
            nodes,
            children,
            disjoint_buckets,
            disjoint_depth: disjoint_depth_u32,
            leaf_count,
        }
    }
}

#[inline]
fn entry_path<'a>(path_buf: &'a [u64], entry: &BuilderEntry) -> &'a [u64] {
    let start = entry.path_start as usize;
    &path_buf[start..start + entry.path_len as usize]
}

#[inline]
fn level_seed(seed_a: u64, depth: u32) -> u64 {
    if depth == 0 {
        seed_a
    } else {
        seed_a ^ splitmix64(u64::from(depth).wrapping_add(0x517c_c1b7_2722_0a95))
    }
}

#[inline]
fn hrw_score(seed_a: u64, seed_b: u64, id: u64, weight: f64) -> f64 {
    let u = hash_unit_open_01(seed_a, seed_b, id);
    weight / (-u.ln())
}

#[inline]
fn cmp_bucket_desc(a: (f64, u64, u32), b: (f64, u64, u32)) -> Ordering {
    b.0.total_cmp(&a.0)
        .then_with(|| a.1.cmp(&b.1))
        .then_with(|| a.2.cmp(&b.2))
}

/// Rank up to `limit` failure-domain-disjoint candidate indices using top-down
/// capacity-weighted HRW, reusing caller-provided `scratch` and `out` buffers.
///
/// The ordering is strictly prefix-consistent: for any `k < m`, the output for
/// `limit = k` is an exact prefix of the output for `limit = m`. At most one
/// leaf is chosen from each bucket at `tree.disjoint_depth()`, so if `limit`
/// exceeds the number of disjoint buckets the returned length equals
/// `tree.bucket_count()`.
pub fn rank_hierarchical_into(
    seed_a: u64,
    seed_b: u64,
    tree: &TopologyTree,
    limit: usize,
    scratch: &mut Vec<(f64, u64, u32)>,
    out: &mut Vec<usize>,
) {
    out.clear();
    if limit == 0 || tree.is_empty() {
        return;
    }
    let buckets = tree.disjoint_bucket_indices();
    let k = limit.min(buckets.len());
    if k == 0 {
        return;
    }

    let bucket_seed_a = level_seed(seed_a, tree.disjoint_depth);
    scratch.clear();
    if k <= 64 {
        // Maintain a sorted top-k buffer without sorting the full bucket slice.
        for &b_idx in buckets {
            let node = tree.nodes[b_idx as usize];
            let score = hrw_score(bucket_seed_a, seed_b, node.id, node.weight);
            let item = (score, node.id, b_idx);
            if scratch.len() < k {
                scratch.push(item);
                let mut i = scratch.len() - 1;
                while i > 0 && cmp_bucket_desc(scratch[i], scratch[i - 1]).is_lt() {
                    scratch.swap(i, i - 1);
                    i -= 1;
                }
            } else if cmp_bucket_desc(item, scratch[k - 1]).is_lt() {
                scratch[k - 1] = item;
                let mut i = k - 1;
                while i > 0 && cmp_bucket_desc(scratch[i], scratch[i - 1]).is_lt() {
                    scratch.swap(i, i - 1);
                    i -= 1;
                }
            }
        }
    } else {
        scratch.reserve(buckets.len());
        for &b_idx in buckets {
            let node = tree.nodes[b_idx as usize];
            let score = hrw_score(bucket_seed_a, seed_b, node.id, node.weight);
            scratch.push((score, node.id, b_idx));
        }
        if k < scratch.len() {
            scratch.select_nth_unstable_by(k - 1, |a, b| cmp_bucket_desc(*a, *b));
            scratch.truncate(k);
        }
        scratch.sort_unstable_by(|a, b| cmp_bucket_desc(*a, *b));
    }

    let descend_depth = tree.disjoint_depth.saturating_add(1);
    out.reserve(k);
    for &(_score, _id, b_idx) in scratch.iter() {
        out.push(tree.pick_best_leaf(seed_a, seed_b, b_idx, descend_depth));
    }
}

/// Convenience wrapper around [`rank_hierarchical_into`] returning a freshly
/// allocated vector of up to `limit` failure-domain-disjoint candidate indices.
pub fn rank_hierarchical(
    seed_a: u64,
    seed_b: u64,
    tree: &TopologyTree,
    limit: usize,
) -> Vec<usize> {
    let mut scratch = Vec::with_capacity(limit.min(tree.bucket_count()));
    let mut out = Vec::with_capacity(limit.min(tree.bucket_count()));
    rank_hierarchical_into(seed_a, seed_b, tree, limit, &mut scratch, &mut out);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    fn build_sample_tree(racks: u64, hosts_per_rack: u64, drives_per_host: u64) -> (TopologyTree, Vec<(u64, u64)>) {
        let mut builder = TopologyBuilder::new();
        let mut meta = Vec::new();
        let mut idx = 0usize;
        let mut dev_id = 1u64;
        for r in 0..racks {
            for h in 0..hosts_per_rack {
                let host_id = r * 1_000 + h + 1;
                for _ in 0..drives_per_host {
                    let rack_id = r + 1;
                    builder.push(idx, dev_id, 1.0, &[rack_id, host_id]);
                    meta.push((rack_id, host_id));
                    idx += 1;
                    dev_id += 1;
                }
            }
        }
        (builder.build(0), meta)
    }

    #[test]
    fn prefix_consistency_across_limits_including_selection_threshold() {
        // 80 racks > 64 to exercise both the top-k insertion path and select_nth path.
        let (tree, meta) = build_sample_tree(80, 2, 3);
        let full = rank_hierarchical(7, 42, &tree, 80);
        assert_eq!(full.len(), 80);

        let mut seen_racks = HashSet::new();
        for &idx in &full {
            assert!(seen_racks.insert(meta[idx].0), "duplicate rack selected");
        }

        for limit in [1, 2, 3, 10, 32, 63, 64, 65, 79, 80, 120] {
            let ranked = rank_hierarchical(7, 42, &tree, limit);
            let expected_len = limit.min(80);
            assert_eq!(ranked.len(), expected_len);
            assert_eq!(&ranked[..], &full[..expected_len], "prefix mismatch at limit={limit}");
        }
    }

    #[test]
    fn disjoint_depth_below_root_spreads_across_inner_level() {
        // zone -> rack -> host -> drive, disjoint at rack (depth index 1).
        let mut builder = TopologyBuilder::new();
        let mut racks = Vec::new();
        let mut idx = 0usize;
        let mut dev_id = 1u64;
        for z in 0..2u64 {
            for r in 0..5u64 {
                let rack_id = 100 + z * 10 + r;
                for h in 0..2u64 {
                    let host_id = 1_000 + z * 100 + r * 10 + h;
                    for _ in 0..2u64 {
                        builder.push(idx, dev_id, 1.0, &[z + 1, rack_id, host_id]);
                        racks.push(rack_id);
                        idx += 1;
                        dev_id += 1;
                    }
                }
            }
        }
        let tree = builder.build(1);
        assert_eq!(tree.bucket_count(), 10);

        for pg in 0..50u64 {
            let full = rank_hierarchical(3, pg, &tree, 20);
            assert_eq!(full.len(), 10);
            let unique_racks: HashSet<u64> = full.iter().map(|&i| racks[i]).collect();
            assert_eq!(unique_racks.len(), 10);

            let top3 = rank_hierarchical(3, pg, &tree, 3);
            assert_eq!(&top3[..], &full[..3]);
        }
    }

    #[test]
    fn input_order_independence() {
        let mut leaves: Vec<(usize, u64, f64, [u64; 2])> = Vec::new();
        let mut idx = 0usize;
        for r in 0..8u64 {
            for h in 0..3u64 {
                for d in 0..4u64 {
                    let dev_id = r * 100 + h * 10 + d + 1;
                    let w = (d + 1) as f64;
                    leaves.push((idx, dev_id, w, [r + 1, r * 10 + h + 1]));
                    idx += 1;
                }
            }
        }

        let mut rev = leaves.clone();
        rev.reverse();

        // Deterministic pseudo-shuffle using splitmix64.
        let mut shuf = leaves.clone();
        for i in (1..shuf.len()).rev() {
            let j = (splitmix64(i as u64 ^ 0xdead_beef) as usize) % (i + 1);
            shuf.swap(i, j);
        }

        let t1 = TopologyTree::from_leaves(
            leaves.iter().map(|(i, id, w, p)| (*i, *id, *w, &p[..])),
            0,
        );
        let t2 = TopologyTree::from_leaves(
            rev.iter().map(|(i, id, w, p)| (*i, *id, *w, &p[..])),
            0,
        );
        let t3 = TopologyTree::from_leaves(
            shuf.iter().map(|(i, id, w, p)| (*i, *id, *w, &p[..])),
            0,
        );

        for pg in 0..64u64 {
            let r1 = rank_hierarchical(11, pg, &t1, 8);
            let r2 = rank_hierarchical(11, pg, &t2, 8);
            let r3 = rank_hierarchical(11, pg, &t3, 8);
            assert_eq!(r1, r2);
            assert_eq!(r1, r3);
        }
    }

    #[test]
    fn capacity_weight_proportionality() {
        // Rack 1 has weight 10 (1 drive * 10), Rack 2 has weight 30 (3 drives * 10),
        // Rack 3 has weight 60 (6 drives * 10). Total = 100.
        let mut builder = TopologyBuilder::new();
        let mut rack_of = Vec::new();
        let mut idx = 0usize;
        let mut dev_id = 1u64;
        for (rack, count) in [(1u64, 1usize), (2u64, 3usize), (3u64, 6usize)] {
            for _ in 0..count {
                builder.push(idx, dev_id, 10.0, &[rack]);
                rack_of.push(rack);
                idx += 1;
                dev_id += 1;
            }
        }
        let tree = builder.build(0);
        assert!((tree.total_weight() - 100.0).abs() < 1e-9);

        let trials = 10_000u64;
        let mut wins = [0u64; 4];
        let mut scratch = Vec::new();
        let mut out = Vec::new();
        for pg in 0..trials {
            rank_hierarchical_into(5, pg, &tree, 1, &mut scratch, &mut out);
            wins[rack_of[out[0]] as usize] += 1;
        }
        let f1 = wins[1] as f64 / trials as f64;
        let f2 = wins[2] as f64 / trials as f64;
        let f3 = wins[3] as f64 / trials as f64;
        assert!((f1 - 0.10).abs() < 0.02, "rack1 expected ~0.10, got {f1:.4}");
        assert!((f2 - 0.30).abs() < 0.02, "rack2 expected ~0.30, got {f2:.4}");
        assert!((f3 - 0.60).abs() < 0.02, "rack3 expected ~0.60, got {f3:.4}");
    }

    #[test]
    fn edge_cases_empty_single_limits_and_invalid_weights() {
        let empty = TopologyBuilder::new().build(0);
        assert!(empty.is_empty());
        assert_eq!(empty.leaf_count(), 0);
        assert_eq!(empty.bucket_count(), 0);
        assert_eq!(empty.total_weight(), 0.0);
        assert!(rank_hierarchical(1, 2, &empty, 5).is_empty());

        let mut builder = TopologyBuilder::new();
        builder.push(0, 1, 0.0, &[10]);
        builder.push(1, 2, -5.0, &[10]);
        builder.push(2, 3, f64::NAN, &[20]);
        builder.push(3, 4, f64::INFINITY, &[20]);
        builder.push(4, 5, f64::NEG_INFINITY, &[30]);
        let all_invalid = builder.build(0);
        assert!(all_invalid.is_empty());
        assert!(rank_hierarchical(1, 2, &all_invalid, 3).is_empty());

        let mut single_b = TopologyBuilder::new();
        single_b.push(42, 7, 1.0, &[100]);
        let single = single_b.build(0);
        assert_eq!(single.leaf_count(), 1);
        assert_eq!(single.bucket_count(), 1);
        assert!(rank_hierarchical(1, 2, &single, 0).is_empty());
        assert_eq!(rank_hierarchical(1, 2, &single, 1), vec![42]);
        assert_eq!(rank_hierarchical(1, 2, &single, 10), vec![42]);
    }

    #[test]
    fn sibling_buckets_with_identical_child_labels_are_decorrelated() {
        // Two racks both have local hosts labeled 10 and 11 (e.g., rack-local host-0 / host-1).
        let mut builder = TopologyBuilder::new();
        let mut idx = 0usize;
        for rack in [1u64, 2u64] {
            for (local_pos, local_host_id) in [10u64, 11u64].into_iter().enumerate() {
                let leaf_id = rack * 100 + local_pos as u64;
                builder.push(idx, leaf_id, 1.0, &[rack, local_host_id]);
                idx += 1;
            }
        }
        let tree = builder.build(0);
        // Pick both racks across 200 PGs and record local slot chosen in each rack.
        let mut same_slot = 0usize;
        let trials = 200u64;
        for pg in 0..trials {
            let ranked = rank_hierarchical(13, pg, &tree, 2);
            assert_eq!(ranked.len(), 2);
            let mut slot_r1 = 0usize;
            let mut slot_r2 = 0usize;
            for &c_idx in &ranked {
                if c_idx < 2 {
                    slot_r1 = c_idx;
                } else {
                    slot_r2 = c_idx - 2;
                }
            }
            if slot_r1 == slot_r2 {
                same_slot += 1;
            }
        }
        // Independent choices agree ~50% of the time; correlated choices would agree 100%.
        assert!(
            same_slot > 50 && same_slot < 150,
            "expected decorrelated sibling picks near 100/200, got {same_slot}/{trials}"
        );
    }
}
