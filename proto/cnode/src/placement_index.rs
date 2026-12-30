//! Prebuilt integer-indexed placement structure for fast per-PG lookups.
//!
//! Builds a compact [`PlacementIndex`] once per `(ClusterMap, pool_id)` snapshot
//! so per-PG placement avoids full-cluster iteration and per-drive `String`
//! allocations. Pools with a single `max_one` failure-domain constraint use
//! [`morze_placement::TopologyTree`] for sub-linear hierarchical HRW ranking;
//! multi-dimensional or `max_per_domain > 1` policies fall back cleanly to
//! [`morze_placement::rank_candidates`].

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;

use morze_placement::{
    rank_hierarchical_into, DomainConstraint, TopologyBuilder, TopologyTree,
};

use crate::map::{
    ClusterMap, DeviceId, DeviceState, MapEpoch, NodeRecord, NodeState, PgId, PoolId, PoolPolicy,
};
use crate::placement::{PlacementError, PlacementTarget};

/// Compact per-drive metadata stored inside [`PlacementIndex`].
#[derive(Clone, Copy, Debug)]
struct IndexedTarget {
    node_id: u64,
    device_id: DeviceId,
    addr_idx: u32,
    udp_port: u16,
    shard_count: u16,
    lanes: u8,
}

struct FallbackCandidate {
    id: u64,
    weight: f64,
}

struct FallbackIndex {
    candidates: Vec<FallbackCandidate>,
    constraint_max: Vec<usize>,
    /// Per-(candidate, constraint) slice `(start, len)` into `domain_slots`,
    /// laid out in row-major order `cand_idx * constraint_max.len() + c_idx`.
    cand_ranges: Vec<(u32, u16)>,
    /// Flattened global domain-counter slot indices across all constraints.
    domain_slots: Vec<usize>,
    total_domain_slots: usize,
}

impl FallbackIndex {
    fn rank_into(
        &self,
        seed_a: u64,
        seed_b: u64,
        limit: usize,
        scored: &mut Vec<(f64, u64, usize)>,
        domain_counts: &mut Vec<usize>,
        out: &mut Vec<usize>,
    ) {
        out.clear();
        if limit == 0 || self.candidates.is_empty() {
            return;
        }
        let target = limit.min(self.candidates.len());
        scored.clear();
        scored.reserve(self.candidates.len());
        for (idx, cand) in self.candidates.iter().enumerate() {
            let u = hash_unit_open_01(seed_a, seed_b, cand.id);
            let score = cand.weight / (-u.ln());
            scored.push((score, cand.id, idx));
        }
        scored.sort_by(|a, b| b.0.total_cmp(&a.0).then_with(|| a.1.cmp(&b.1)));

        domain_counts.clear();
        domain_counts.resize(self.total_domain_slots, 0);
        let num_constraints = self.constraint_max.len();
        out.reserve(target);

        for &(_score, _id, idx) in scored.iter() {
            if out.len() == target {
                break;
            }
            let base = idx * num_constraints;
            let mut ok = true;
            for (c_idx, &max_per_domain) in self.constraint_max.iter().enumerate() {
                let (start, len) = self.cand_ranges[base + c_idx];
                let s = start as usize;
                let e = s + len as usize;
                for &slot in &self.domain_slots[s..e] {
                    if domain_counts[slot] >= max_per_domain {
                        ok = false;
                        break;
                    }
                }
                if !ok {
                    break;
                }
            }
            if !ok {
                continue;
            }
            for c_idx in 0..num_constraints {
                let (start, len) = self.cand_ranges[base + c_idx];
                let s = start as usize;
                let e = s + len as usize;
                for &slot in &self.domain_slots[s..e] {
                    domain_counts[slot] += 1;
                }
            }
            out.push(idx);
        }
    }
}

enum IndexStrategy {
    Hierarchical(TopologyTree),
    Fallback(FallbackIndex),
}

/// Reusable scratch buffers for [`rank_drives_indexed_into`] to avoid
/// per-lookup heap allocations inside the inner scoring loop.
#[derive(Default)]
pub struct PlacementScratch {
    buckets: Vec<(f64, u64, u32)>,
    indices: Vec<usize>,
    scored: Vec<(f64, u64, usize)>,
    domain_counts: Vec<usize>,
}

/// Prebuilt placement index for a single `(map_epoch, pool_id)` snapshot.
pub struct PlacementIndex {
    pool_id: PoolId,
    map_epoch: MapEpoch,
    pg_count: u64,
    ideal: bool,
    addrs: Vec<String>,
    targets: Vec<IndexedTarget>,
    overrides: BTreeMap<PgId, Result<Vec<IndexedTarget>, DeviceId>>,
    strategy: IndexStrategy,
}

impl PlacementIndex {
    /// Pool ID this index was built for.
    #[inline]
    pub fn pool_id(&self) -> PoolId {
        self.pool_id
    }

    /// `ClusterMap` epoch this index was built from.
    #[inline]
    pub fn map_epoch(&self) -> MapEpoch {
        self.map_epoch
    }

    /// Placement group count configured on the pool.
    #[inline]
    pub fn pg_count(&self) -> u64 {
        self.pg_count
    }

    /// Number of eligible drives indexed.
    #[inline]
    pub fn target_count(&self) -> usize {
        self.targets.len()
    }

    /// Returns `true` when lookups use the hierarchical [`TopologyTree`] fast path.
    #[inline]
    pub fn is_hierarchical(&self) -> bool {
        matches!(self.strategy, IndexStrategy::Hierarchical(_))
    }

    /// Number of disjoint failure-domain buckets when using the hierarchical fast path.
    #[inline]
    pub fn bucket_count(&self) -> Option<usize> {
        match &self.strategy {
            IndexStrategy::Hierarchical(tree) => Some(tree.bucket_count()),
            IndexStrategy::Fallback { .. } => None,
        }
    }

    #[inline]
    fn materialize(&self, t: IndexedTarget, pg_id: PgId) -> PlacementTarget {
        let shard = (pg_id as usize % t.shard_count.max(1) as usize) as u16;
        let lane = (shard as usize % t.lanes.max(1) as usize) as u8;
        PlacementTarget {
            node_id: t.node_id,
            device_id: t.device_id,
            addr: self.addrs[t.addr_idx as usize].clone(),
            udp_port: t.udp_port,
            shard,
            lane,
        }
    }

    fn rank_without_overrides_into(
        &self,
        pg_id: PgId,
        limit: usize,
        scratch: &mut PlacementScratch,
        out: &mut Vec<PlacementTarget>,
    ) {
        out.clear();
        if limit == 0 || self.targets.is_empty() {
            return;
        }
        match &self.strategy {
            IndexStrategy::Hierarchical(tree) => {
                rank_hierarchical_into(
                    u64::from(self.pool_id),
                    pg_id,
                    tree,
                    limit,
                    &mut scratch.buckets,
                    &mut scratch.indices,
                );
            }
            IndexStrategy::Fallback(fb) => {
                fb.rank_into(
                    u64::from(self.pool_id),
                    pg_id,
                    limit,
                    &mut scratch.scored,
                    &mut scratch.domain_counts,
                    &mut scratch.indices,
                );
            }
        }
        out.reserve(scratch.indices.len());
        for &idx in &scratch.indices {
            out.push(self.materialize(self.targets[idx], pg_id));
        }
    }
}

/// Stable 64-bit hash (FNV-1a with splitmix64 avalanche) for domain labels.
///
/// Using a deterministic content hash instead of sequential interned indices
/// keeps node IDs stable when domains are added or removed, preserving HRW
/// movement minimality.
#[inline]
fn stable_domain_hash(s: &str) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in s.as_bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    mix64(h)
}

#[inline]
fn mix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

#[inline]
fn hash_unit_open_01(seed_a: u64, seed_b: u64, id: u64) -> f64 {
    const MAX_OPEN_01: f64 = f64::from_bits(1.0_f64.to_bits() - 1);
    let h = mix64(seed_a ^ mix64(seed_b ^ mix64(id)));
    let mantissa = (h >> 11) as f64;
    ((mantissa + 0.5) / ((1u64 << 53) as f64)).min(MAX_OPEN_01)
}

#[inline]
fn stable_node_bucket_id(node_id: u64) -> u64 {
    mix64(node_id ^ 0x6a09_e667_f3bc_c909)
}

#[inline]
fn hierarchical_dimension(policy: &PoolPolicy) -> Option<&str> {
    if policy.domain_constraints.is_empty() {
        Some(policy.failure_domain_level.as_str())
    } else if policy.domain_constraints.len() == 1
        && policy.domain_constraints[0].max_per_domain == 1
    {
        Some(policy.domain_constraints[0].dimension.as_str())
    } else {
        None
    }
}

/// Return the unique value for `dim` on `node` if present, `Ok(None)` if
/// absent, or `Err(())` if the node carries two distinct values for `dim`.
fn single_domain_value<'a>(node: &'a NodeRecord, dim: &str) -> Result<(Option<usize>, Option<&'a str>), ()> {
    let mut first_pos: Option<usize> = None;
    let mut first_val: Option<&'a str> = None;
    for (pos, (k, v)) in node.failure_domain.0.iter().enumerate() {
        if k == dim {
            match first_val {
                None => {
                    first_pos = Some(pos);
                    first_val = Some(v.as_str());
                }
                Some(prev) if prev == v.as_str() => {}
                Some(_) => return Err(()),
            }
        }
    }
    Ok((first_pos, first_val))
}

#[derive(PartialEq, Eq)]
enum SeenBucket<'a> {
    Label(Cow<'a, str>),
    Node(u64),
}

fn check_and_insert_hash<'a>(
    seen: &mut HashMap<u64, SeenBucket<'a>>,
    label: Cow<'a, str>,
) -> Option<u64> {
    let h = stable_domain_hash(&label);
    let key = SeenBucket::Label(label);
    match seen.get(&h) {
        Some(existing) if *existing == key => Some(h),
        Some(_) => None, // Hash collision: caller falls back to rank_candidates.
        None => {
            seen.insert(h, key);
            Some(h)
        }
    }
}

fn check_and_insert_node_bucket(
    seen: &mut HashMap<u64, SeenBucket<'_>>,
    node_id: u64,
) -> Option<u64> {
    let h = stable_node_bucket_id(node_id);
    let key = SeenBucket::Node(node_id);
    match seen.get(&h) {
        Some(existing) if *existing == key => Some(h),
        Some(_) => None,
        None => {
            seen.insert(h, key);
            Some(h)
        }
    }
}

fn try_build_hierarchical_strategy(
    map: &ClusterMap,
    policy: &PoolPolicy,
    ideal: bool,
) -> Option<TopologyTree> {
    let dim = hierarchical_dimension(policy)?;
    let mut builder = TopologyBuilder::new();
    let mut seen_hashes: HashMap<u64, SeenBucket<'_>> = HashMap::new();
    let mut path: Vec<u64> = Vec::with_capacity(4);
    let mut fallback_buf = String::new();
    let mut target_idx = 0usize;

    for node in map.nodes.values() {
        if !node_eligible(node.state, ideal) {
            continue;
        }
        let mut eligible_devs = 0usize;
        for dev in node.devices.values() {
            if !device_eligible(dev.state, ideal) {
                continue;
            }
            if let Some(ref required_class) = policy.device_class {
                if dev.caps.device_class != *required_class {
                    continue;
                }
            }
            eligible_devs += 1;
        }
        if eligible_devs == 0 {
            continue;
        }

        let (dim_pos, dim_val) = single_domain_value(node, dim).ok()?;
        let primary_hash = match dim_val {
            Some(val) => check_and_insert_hash(&mut seen_hashes, Cow::Borrowed(val))?,
            None => {
                fallback_buf.clear();
                let _ = write!(&mut fallback_buf, "{}", node.node_id);
                check_and_insert_hash(&mut seen_hashes, Cow::Owned(fallback_buf.clone()))?
            }
        };

        path.clear();
        path.push(primary_hash);
        if let Some(start) = dim_pos {
            for (k, v) in &node.failure_domain.0[start + 1..] {
                if k != dim {
                    let h = check_and_insert_hash(&mut seen_hashes, Cow::Borrowed(v.as_str()))?;
                    path.push(h);
                }
            }
        }
        // Add a stable node-level bucket beneath the failure domain when no
        // finer-grained label is present so multi-drive hosts are traversed
        // in O(hosts_per_domain + drives_per_host).
        if path.len() == 1 && dim != "host" {
            path.push(check_and_insert_node_bucket(&mut seen_hashes, node.node_id)?);
        }

        for dev in node.devices.values() {
            if !device_eligible(dev.state, ideal) {
                continue;
            }
            if let Some(ref required_class) = policy.device_class {
                if dev.caps.device_class != *required_class {
                    continue;
                }
            }
            let weight = dev.capacity_bytes.max(1) as f64;
            builder.push(target_idx, dev.device_id, weight, &path);
            target_idx += 1;
        }
    }

    Some(builder.build(0))
}

#[inline]
fn node_eligible(state: NodeState, ideal: bool) -> bool {
    if ideal {
        matches!(state, NodeState::Up | NodeState::Draining)
    } else {
        state == NodeState::Up
    }
}

#[inline]
fn device_eligible(state: DeviceState, ideal: bool) -> bool {
    if ideal {
        matches!(state, DeviceState::In | DeviceState::Degraded)
    } else {
        state == DeviceState::In
    }
}

fn build_index(
    map: &ClusterMap,
    pool_id: PoolId,
    ideal: bool,
) -> Result<PlacementIndex, PlacementError> {
    let pool = map
        .pools
        .get(&pool_id)
        .ok_or(PlacementError::UnknownPool(pool_id))?;

    let mut addrs: Vec<String> = Vec::new();
    let mut targets: Vec<IndexedTarget> = Vec::new();
    let mut addr_indices: HashMap<&str, u32> = HashMap::new();

    for node in map.nodes.values() {
        if !node_eligible(node.state, ideal) {
            continue;
        }
        let mut node_addr_idx: Option<u32> = None;
        for dev in node.devices.values() {
            if !device_eligible(dev.state, ideal) {
                continue;
            }
            if let Some(ref required_class) = pool.policy.device_class {
                if dev.caps.device_class != *required_class {
                    continue;
                }
            }
            let addr_idx = match node_addr_idx {
                Some(idx) => idx,
                None => {
                    let idx = *addr_indices.entry(node.addr.as_str()).or_insert_with(|| {
                        let next = u32::try_from(addrs.len()).expect("address table overflow");
                        addrs.push(node.addr.clone());
                        next
                    });
                    node_addr_idx = Some(idx);
                    idx
                }
            };
            targets.push(IndexedTarget {
                node_id: node.node_id,
                device_id: dev.device_id,
                addr_idx,
                udp_port: dev.udp_port,
                shard_count: dev.shard_count,
                lanes: dev.caps.lanes,
            });
        }
    }

    let strategy = match try_build_hierarchical_strategy(map, &pool.policy, ideal) {
        Some(tree) => IndexStrategy::Hierarchical(tree),
        None => {
            let constraints = if pool.policy.domain_constraints.is_empty() {
                vec![DomainConstraint::max_one(&pool.policy.failure_domain_level)]
            } else {
                pool.policy.domain_constraints.clone()
            };
            let constraint_max: Vec<usize> =
                constraints.iter().map(|c| c.max_per_domain).collect();
            let mut dim_intern: Vec<HashMap<String, usize>> =
                (0..constraints.len()).map(|_| HashMap::new()).collect();
            let mut candidates: Vec<FallbackCandidate> = Vec::with_capacity(targets.len());
            let mut cand_ranges: Vec<(u32, u16)> =
                Vec::with_capacity(targets.len() * constraints.len());
            let mut domain_slots: Vec<usize> = Vec::with_capacity(targets.len() * constraints.len());
            let mut next_slot = 0usize;
            let mut vals_buf: Vec<&str> = Vec::new();
            let mut fallback_buf = String::new();

            for node in map.nodes.values() {
                if !node_eligible(node.state, ideal) {
                    continue;
                }
                fallback_buf.clear();
                let _ = write!(&mut fallback_buf, "{}", node.node_id);
                for dev in node.devices.values() {
                    if !device_eligible(dev.state, ideal) {
                        continue;
                    }
                    if let Some(ref required_class) = pool.policy.device_class {
                        if dev.caps.device_class != *required_class {
                            continue;
                        }
                    }
                    let raw_weight = dev.capacity_bytes.max(1) as f64;
                    let weight = if raw_weight.is_finite() && raw_weight >= 1.0 {
                        raw_weight
                    } else {
                        1.0
                    };
                    candidates.push(FallbackCandidate {
                        id: dev.device_id,
                        weight,
                    });
                    for (c_idx, constraint) in constraints.iter().enumerate() {
                        vals_buf.clear();
                        for (k, v) in &node.failure_domain.0 {
                            if *k == constraint.dimension && !vals_buf.contains(&v.as_str()) {
                                vals_buf.push(v.as_str());
                            }
                        }
                        let start = u32::try_from(domain_slots.len())
                            .expect("fallback domain slots overflow");
                        let intern = &mut dim_intern[c_idx];
                        let len = if vals_buf.is_empty() {
                            let val = fallback_buf.as_str();
                            let slot = match intern.get(val) {
                                Some(&s) => s,
                                None => {
                                    let s = next_slot;
                                    next_slot += 1;
                                    intern.insert(val.to_owned(), s);
                                    s
                                }
                            };
                            domain_slots.push(slot);
                            1u16
                        } else {
                            let len = u16::try_from(vals_buf.len())
                                .expect("fallback candidate domain count overflow");
                            for &val in &vals_buf {
                                let slot = match intern.get(val) {
                                    Some(&s) => s,
                                    None => {
                                        let s = next_slot;
                                        next_slot += 1;
                                        intern.insert(val.to_owned(), s);
                                        s
                                    }
                                };
                                domain_slots.push(slot);
                            }
                            len
                        };
                        cand_ranges.push((start, len));
                    }
                }
            }
            IndexStrategy::Fallback(FallbackIndex {
                candidates,
                constraint_max,
                cand_ranges,
                domain_slots,
                total_domain_slots: next_slot,
            })
        }
    };

    let mut overrides = BTreeMap::new();
    if !ideal {
        let range = map
            .acting_overrides
            .range((pool_id, 0)..=(pool_id, PgId::MAX));
        let mut needed: HashMap<DeviceId, Option<IndexedTarget>> = HashMap::new();
        let entries: Vec<(PgId, &[DeviceId])> = range
            .map(|(&(_, pg_id), devs)| {
                for &dev_id in devs {
                    needed.entry(dev_id).or_insert(None);
                }
                (pg_id, devs.as_slice())
            })
            .collect();

        if !needed.is_empty() {
            for node in map.nodes.values() {
                for (&dev_id, dev) in &node.devices {
                    if let Some(slot) = needed.get_mut(&dev_id) {
                        let addr_idx =
                            *addr_indices.entry(node.addr.as_str()).or_insert_with(|| {
                                let next =
                                    u32::try_from(addrs.len()).expect("address table overflow");
                                addrs.push(node.addr.clone());
                                next
                            });
                        *slot = Some(IndexedTarget {
                            node_id: node.node_id,
                            device_id: dev.device_id,
                            addr_idx,
                            udp_port: dev.udp_port,
                            shard_count: dev.shard_count,
                            lanes: dev.caps.lanes,
                        });
                    }
                }
            }
            for (pg_id, devs) in entries {
                let mut resolved = Vec::with_capacity(devs.len());
                let mut err_dev = None;
                for &dev_id in devs {
                    match needed.get(&dev_id).copied().flatten() {
                        Some(t) => resolved.push(t),
                        None => {
                            err_dev = Some(dev_id);
                            break;
                        }
                    }
                }
                match err_dev {
                    Some(dev_id) => {
                        overrides.insert(pg_id, Err(dev_id));
                    }
                    None => {
                        overrides.insert(pg_id, Ok(resolved));
                    }
                }
            }
        } else {
            for (pg_id, _) in entries {
                overrides.insert(pg_id, Ok(Vec::new()));
            }
        }
    }

    Ok(PlacementIndex {
        pool_id,
        map_epoch: map.map_epoch,
        pg_count: pool.pg_count,
        ideal,
        addrs,
        targets,
        overrides,
        strategy,
    })
}

impl ClusterMap {
    /// Build a reusable [`PlacementIndex`] for acting placement (`NodeState::Up`
    /// and `DeviceState::In`, honoring `acting_overrides`).
    pub fn build_placement_index(&self, pool_id: PoolId) -> Result<PlacementIndex, PlacementError> {
        build_index(self, pool_id, false)
    }

    /// Build a reusable [`PlacementIndex`] for ideal placement
    /// (`NodeState::Up | NodeState::Draining` and `DeviceState::In | DeviceState::Degraded`,
    /// ignoring `acting_overrides`).
    pub fn build_ideal_placement_index(
        &self,
        pool_id: PoolId,
    ) -> Result<PlacementIndex, PlacementError> {
        build_index(self, pool_id, true)
    }
}

/// Rank up to `limit` acting drives for `pg_id` into `out`, reusing `scratch`
/// and `out` buffers to avoid heap allocations inside the hierarchical scoring
/// loop.
pub fn rank_drives_indexed_into(
    index: &PlacementIndex,
    pg_id: PgId,
    limit: usize,
    scratch: &mut PlacementScratch,
    out: &mut Vec<PlacementTarget>,
) -> Result<(), PlacementError> {
    out.clear();
    if let Some(entry) = index.overrides.get(&pg_id) {
        let devs = entry
            .as_ref()
            .map_err(|&dev_id| PlacementError::InvalidOverrideDevice(dev_id))?;
        let take = devs.len().min(limit);
        out.reserve(take);
        for &t in &devs[..take] {
            out.push(index.materialize(t, pg_id));
        }
        return Ok(());
    }
    index.rank_without_overrides_into(pg_id, limit, scratch, out);
    Ok(())
}

/// Rank up to `limit` acting drives for `pg_id` using a prebuilt [`PlacementIndex`].
///
/// Honors any `acting_overrides` recorded for `(index.pool_id(), pg_id)` when
/// the index was constructed.
pub fn rank_drives_indexed(
    index: &PlacementIndex,
    pg_id: PgId,
    limit: usize,
) -> Result<Vec<PlacementTarget>, PlacementError> {
    let mut scratch = PlacementScratch::default();
    let mut out = Vec::new();
    rank_drives_indexed_into(index, pg_id, limit, &mut scratch, &mut out)?;
    Ok(out)
}

/// Rank up to `limit` ideal drives for `pg_id` using a prebuilt ideal
/// [`PlacementIndex`], always ignoring `acting_overrides`.
///
/// Panics if `index` was not built with [`ClusterMap::build_ideal_placement_index`].
pub fn rank_ideal_drives_indexed(
    index: &PlacementIndex,
    pg_id: PgId,
    limit: usize,
) -> Vec<PlacementTarget> {
    assert!(
        index.ideal,
        "rank_ideal_drives_indexed requires an index built with build_ideal_placement_index"
    );
    let mut scratch = PlacementScratch::default();
    let mut out = Vec::new();
    index.rank_without_overrides_into(pg_id, limit, &mut scratch, &mut out);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::map::{
        DeviceRecord, DriveCaps, FailureDomain, NodeRecord, Pool, ProtectionSpec,
    };
    use crate::placement::{place_chunk, rank_drives};
    use morze_placement::{DeviceClass, FlushPolicy};
    use std::collections::HashSet;
    use std::time::Instant;

    const REP3: ProtectionSpec = ProtectionSpec::Replicate { n: 3, w: 2 };

    fn build_large_map(
        racks: usize,
        hosts_per_rack: usize,
        drives_per_host: usize,
        pg_count: u64,
    ) -> ClusterMap {
        let mut map = ClusterMap::new(1);
        let mut node_id = 1u64;
        let mut dev_id = 1u64;
        let caps = DriveCaps {
            device_class: DeviceClass::Nvme,
            alloc_unit_bytes: 4 * 1024 * 1024,
            lanes: 4,
        };
        for rack in 0..racks {
            let rack_name = format!("rack-{rack}");
            // Give the upper half of racks 2x capacity per drive to test weighting.
            let cap_bytes = if rack >= racks / 2 {
                2_000_000_000_000u64
            } else {
                1_000_000_000_000u64
            };
            for host in 0..hosts_per_rack {
                let mut devices = BTreeMap::new();
                for d in 0..drives_per_host {
                    devices.insert(
                        dev_id,
                        DeviceRecord {
                            device_id: dev_id,
                            udp_port: 9000 + d as u16,
                            caps,
                            shard_count: 64,
                            capacity_bytes: cap_bytes,
                            used_bytes: 0,
                            state: DeviceState::In,
                            rdma: None,
                        },
                    );
                    dev_id += 1;
                }
                map.nodes.insert(
                    node_id,
                    NodeRecord {
                        node_id,
                        addr: format!("10.{}.{}.{}", rack / 256, rack % 256, host + 1),
                        failure_domain: FailureDomain(vec![
                            ("rack".to_string(), rack_name.clone()),
                            ("host".to_string(), format!("host-{node_id}")),
                        ]),
                        state: NodeState::Up,
                        lease_until_ms: 60_000,
                        down_since_ms: None,
                        devices,
                    },
                );
                node_id += 1;
            }
        }
        map.pools.insert(
            1,
            Pool {
                pool_id: 1,
                name: "scale".to_string(),
                pg_count,
                policy: PoolPolicy {
                    device_class: Some(DeviceClass::Nvme),
                    failure_domain_level: "rack".to_string(),
                    flush_policy: FlushPolicy::None,
                    default_protection: REP3,
                    allowed_protections: vec![REP3],
                    max_bytes: None,
                    domain_constraints: Vec::new(),
                    is_meta: false,
                },
            },
        );
        map
    }

    #[test]
    fn indexed_matches_rank_drives_and_ideal_includes_draining_degraded() {
        let mut map = build_large_map(6, 2, 2, 256);
        // Mark rack-0's first node Draining and rack-1's first device Degraded.
        map.nodes.get_mut(&1).unwrap().state = NodeState::Draining;
        let second_rack_node = map.nodes.values().find(|n| {
            n.failure_domain.domain_at("rack") == Some("rack-1")
        }).unwrap().node_id;
        let degraded_dev = *map.nodes[&second_rack_node].devices.keys().next().unwrap();
        map.nodes
            .get_mut(&second_rack_node)
            .unwrap()
            .devices
            .get_mut(&degraded_dev)
            .unwrap()
            .state = DeviceState::Degraded;

        let acting_idx = map.build_placement_index(1).unwrap();
        assert!(acting_idx.is_hierarchical());
        assert_eq!(acting_idx.target_count(), 21);

        let ideal_idx = map.build_ideal_placement_index(1).unwrap();
        assert!(ideal_idx.is_hierarchical());
        assert_eq!(ideal_idx.target_count(), 24);

        let mut saw_draining_or_degraded = false;
        for pg in 0..64u64 {
            let direct = rank_drives(&map, 1, pg).unwrap();
            let indexed = rank_drives_indexed(&acting_idx, pg, usize::MAX).unwrap();
            assert_eq!(direct, indexed);

            let ideal = rank_ideal_drives_indexed(&ideal_idx, pg, 6);
            assert_eq!(ideal.len(), 6);
            for t in &ideal {
                if map.nodes[&t.node_id].state == NodeState::Draining
                    || t.device_id == degraded_dev
                {
                    saw_draining_or_degraded = true;
                }
            }
        }
        assert!(saw_draining_or_degraded);

        // Acting override honored by acting index and ignored by ideal index.
        let pg = 5;
        let override_devs = vec![degraded_dev];
        map.acting_overrides.insert((1, pg), override_devs.clone());
        let acting_with_ov = map.build_placement_index(1).unwrap();
        let got = rank_drives_indexed(&acting_with_ov, pg, 3).unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].device_id, degraded_dev);
        assert_eq!(place_chunk(&map, 1, 0, &REP3).unwrap().len(), 3);

        let ideal_with_ov = map.build_ideal_placement_index(1).unwrap();
        assert_eq!(rank_ideal_drives_indexed(&ideal_with_ov, pg, 3).len(), 3);
    }

    #[test]
    fn fallback_paths_multi_constraint_max_gt_one_and_conflicting_tags() {
        let mut map = build_large_map(6, 2, 2, 256);
        for (idx, node) in map.nodes.values_mut().enumerate() {
            node.failure_domain
                .0
                .push(("power".to_string(), format!("pdu-{}", idx % 3)));
        }

        // 1. Multiple domain constraints -> fallback path.
        map.pools.get_mut(&1).unwrap().policy.domain_constraints = vec![
            DomainConstraint::max_one("rack"),
            DomainConstraint::parse("power:2").unwrap(),
        ];
        let multi_idx = map.build_placement_index(1).unwrap();
        assert!(!multi_idx.is_hierarchical());
        let targets = rank_drives_indexed(&multi_idx, 17, 6).unwrap();
        assert_eq!(targets.len(), 6);
        assert_eq!(targets, rank_drives(&map, 1, 17).unwrap()[..6]);

        // 2. Single constraint with max_per_domain > 1 -> fallback path.
        map.pools.get_mut(&1).unwrap().policy.domain_constraints =
            vec![DomainConstraint::parse("rack:2").unwrap()];
        let max2_idx = map.build_placement_index(1).unwrap();
        assert!(!max2_idx.is_hierarchical());
        let targets2 = rank_drives_indexed(&max2_idx, 17, 12).unwrap();
        assert_eq!(targets2.len(), 12);

        // 3. Conflicting duplicate domain keys on a single node -> fallback path.
        map.pools.get_mut(&1).unwrap().policy.domain_constraints.clear();
        map.nodes
            .get_mut(&1)
            .unwrap()
            .failure_domain
            .0
            .push(("rack".to_string(), "rack-alt".to_string()));
        let conflict_idx = map.build_placement_index(1).unwrap();
        assert!(!conflict_idx.is_hierarchical());
        let mut scratch = PlacementScratch::default();
        let mut out = Vec::new();
        rank_drives_indexed_into(&conflict_idx, 9, 5, &mut scratch, &mut out).unwrap();
        assert_eq!(out, rank_drives(&map, 1, 9).unwrap()[..5]);
    }

    #[test]
    fn acting_overrides_out_down_and_missing_devices() {
        let mut map = build_large_map(4, 1, 2, 256);
        map.nodes.get_mut(&1).unwrap().state = NodeState::Down;
        map.nodes
            .get_mut(&2)
            .unwrap()
            .devices
            .get_mut(&3)
            .unwrap()
            .state = DeviceState::Out;

        // Override referencing Down node's device 1 and Out device 3.
        map.acting_overrides.insert((1, 11), vec![1, 3, 5]);
        // Override referencing non-existent device 9999.
        map.acting_overrides.insert((1, 12), vec![1, 9999]);

        let idx = map.build_placement_index(1).unwrap();
        let got_direct = rank_drives(&map, 1, 11).unwrap();
        let got_indexed = rank_drives_indexed(&idx, 11, 2).unwrap();
        let ids_direct: Vec<DeviceId> = got_direct.iter().map(|t| t.device_id).collect();
        let ids_indexed: Vec<DeviceId> = got_indexed.iter().map(|t| t.device_id).collect();
        assert_eq!(ids_direct, vec![1, 3, 5]);
        assert_eq!(ids_indexed, vec![1, 3]);

        assert_eq!(
            rank_drives(&map, 1, 12).unwrap_err(),
            PlacementError::InvalidOverrideDevice(9999)
        );
        assert_eq!(
            rank_drives_indexed(&idx, 12, 3).unwrap_err(),
            PlacementError::InvalidOverrideDevice(9999)
        );

        let mut scratch = PlacementScratch::default();
        let mut out = Vec::new();
        assert_eq!(
            rank_drives_indexed_into(&idx, 12, 3, &mut scratch, &mut out).unwrap_err(),
            PlacementError::InvalidOverrideDevice(9999)
        );
        assert!(out.is_empty());

        // place_chunk must honor acting_overrides and check InsufficientDrives.
        let pg_zero = crate::placement::chunk_pg(0, 256);
        map.acting_overrides.insert((1, pg_zero), vec![1, 3]);
        assert_eq!(
            place_chunk(&map, 1, 0, &REP3).unwrap_err(),
            PlacementError::InsufficientDrives { need: 3, got: 2 }
        );
        map.acting_overrides.insert((1, pg_zero), vec![1, 3, 5, 7]);
        let placed = place_chunk(&map, 1, 0, &REP3).unwrap();
        assert_eq!(
            placed.iter().map(|t| t.device_id).collect::<Vec<_>>(),
            vec![1, 3, 5]
        );
    }

    #[test]
    #[should_panic(expected = "build_ideal_placement_index")]
    fn rank_ideal_drives_indexed_panics_on_acting_index() {
        let map = build_large_map(3, 1, 1, 64);
        let acting = map.build_placement_index(1).unwrap();
        let _ = rank_ideal_drives_indexed(&acting, 0, 3);
    }

    #[test]
    fn scale_200k_drives_prefix_disjoint_weighted_and_fast() {
        // 400 racks x 25 hosts x 20 drives = 200,000 drives.
        let map = build_large_map(400, 25, 20, 1 << 20);
        let build_start = Instant::now();
        let index = map.build_placement_index(1).unwrap();
        let build_elapsed = build_start.elapsed();
        assert!(index.is_hierarchical());
        assert_eq!(index.target_count(), 200_000);
        assert_eq!(index.bucket_count(), Some(400));

        // 1,000 PG lookups with limit 10 (typical EC 6+4 / 8+2 width).
        let mut scratch = PlacementScratch::default();
        let mut out = Vec::with_capacity(10);
        let lookup_start = Instant::now();
        let mut heavy_rack_wins = 0usize;
        for pg in 0..1_000u64 {
            rank_drives_indexed_into(&index, pg, 10, &mut scratch, &mut out).unwrap();
            assert_eq!(out.len(), 10);
            let primary_rack = (out[0].node_id - 1) / 25;
            if primary_rack >= 200 {
                heavy_rack_wins += 1;
            }
            // Verify rack disjointness.
            let racks: HashSet<u64> = out.iter().map(|t| (t.node_id - 1) / 25).collect();
            assert_eq!(racks.len(), 10, "duplicate rack in pg {pg}");
        }
        let lookup_elapsed = lookup_start.elapsed();

        // Prefix consistency check on sample PGs (including across k=64 boundary).
        for pg in [0u64, 1, 7, 42, 999, 1_048_575] {
            let top80 = rank_drives_indexed(&index, pg, 80).unwrap();
            assert_eq!(top80.len(), 80);
            for k in [1, 3, 6, 10, 40, 64, 65] {
                let topk = rank_drives_indexed(&index, pg, k).unwrap();
                assert_eq!(&topk[..], &top80[..k], "prefix mismatch for pg={pg} k={k}");
            }
        }

        // Upper half of racks has 2x weight -> expected fraction is 2/3 (~667 / 1000).
        let heavy_frac = heavy_rack_wins as f64 / 1_000.0;
        assert!(
            (heavy_frac - (2.0 / 3.0)).abs() < 0.08,
            "expected ~0.667 heavy-rack primary wins, got {heavy_frac:.3} ({heavy_rack_wins}/1000)"
        );

        eprintln!(
            "200k-drive index build: {build_elapsed:?}, 1000x rank(limit=10): {lookup_elapsed:?}, heavy_frac: {heavy_frac:.3}"
        );
        #[cfg(not(debug_assertions))]
        assert!(
            lookup_elapsed.as_millis() < 100,
            "1,000 PG lookups took {lookup_elapsed:?} (expected < 100 ms in release mode)"
        );
    }
}
