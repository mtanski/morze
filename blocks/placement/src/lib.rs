//! Sans-IO hierarchical and overlapping failure-domain placement.
//!
//! Ranks candidates using capacity-weighted HRW (rendezvous hashing) computed
//! with a `splitmix64` mixing function over `(seed_a, seed_b, candidate.id)`.
//! Supports both arbitrary simultaneous failure-domain constraints (via
//! [`rank_candidates`]) and O(domains + fanout) integer-indexed hierarchical
//! trees (via [`TopologyTree`] and [`rank_hierarchical`]).

pub mod device_types;
pub mod hierarchy;

pub use device_types::{DeviceClass, FlushPolicy};
pub use hierarchy::{
    rank_hierarchical, rank_hierarchical_into, TopologyBuilder, TopologyTree,
};

use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Errors returned by placement constraint parsing and validation.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum PlacementError {
    #[error("invalid constraint format '{0}', expected 'dimension:max'")]
    InvalidConstraintFormat(String),
    #[error("constraint dimension must not be empty")]
    EmptyDimension,
    #[error("max_per_domain must be >= 1 for dimension '{0}'")]
    ZeroMaxPerDomain(String),
}

/// Maximum number of selected candidates allowed to share a value on `dimension`.
#[derive(Serialize, Deserialize, PartialEq, Eq, Clone, Debug)]
pub struct DomainConstraint {
    pub dimension: String,
    pub max_per_domain: usize,
}

impl DomainConstraint {
    /// Parse a constraint of the form `"dimension:max"`, e.g. `"power:2"`.
    pub fn parse(spec: &str) -> Result<Self, PlacementError> {
        let (dim, max_str) = spec
            .split_once(':')
            .ok_or_else(|| PlacementError::InvalidConstraintFormat(spec.to_string()))?;
        let dimension = dim.trim().to_string();
        let max_per_domain: usize = max_str
            .trim()
            .parse()
            .map_err(|_| PlacementError::InvalidConstraintFormat(spec.to_string()))?;
        let constraint = Self {
            dimension,
            max_per_domain,
        };
        constraint.validate()?;
        Ok(constraint)
    }

    /// Construct a constraint allowing at most one shard per value on `dimension`.
    pub fn max_one(dimension: impl Into<String>) -> Self {
        Self {
            dimension: dimension.into(),
            max_per_domain: 1,
        }
    }

    /// Validate that the dimension is non-empty and `max_per_domain >= 1`.
    pub fn validate(&self) -> Result<(), PlacementError> {
        if self.dimension.trim().is_empty() {
            return Err(PlacementError::EmptyDimension);
        }
        if self.max_per_domain == 0 {
            return Err(PlacementError::ZeroMaxPerDomain(self.dimension.clone()));
        }
        Ok(())
    }
}

/// Optional local-group anti-affinity rule.
///
/// Ensures shards assigned to the same local group `idx % group_count` do not
/// share any domain value across `dimensions`.
#[derive(Serialize, Deserialize, PartialEq, Eq, Clone, Debug)]
pub struct GroupAntiAffinity {
    pub group_count: usize,
    pub dimensions: Vec<String>,
}

/// Candidate target considered during placement ranking.
#[derive(Clone, Debug)]
pub struct PlacementCandidate {
    pub id: u64,
    pub weight: f64,
    pub domains: Vec<(String, String)>,
    pub fallback_domain: String,
}

/// Audit summary for a single constraint dimension.
#[derive(Serialize, Deserialize, PartialEq, Eq, Clone, Debug)]
pub struct DimensionAudit {
    pub dimension: String,
    pub max_allowed: usize,
    pub max_observed: usize,
    /// Total number of shard assignments exceeding `max_allowed` across all
    /// domain values in this dimension.
    pub violations: usize,
}

/// Audit report across all constraint dimensions for a selected placement.
#[derive(Serialize, Deserialize, PartialEq, Eq, Clone, Debug)]
pub struct PlacementAudit {
    pub selected_count: usize,
    pub dimensions: Vec<DimensionAudit>,
    pub feasible: bool,
}

/// Splitmix64 mixing step used for deterministic HRW scoring.
#[inline]
pub(crate) fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = x;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

const MAX_OPEN_01: f64 = f64::from_bits(1.0_f64.to_bits() - 1);

#[inline]
fn mantissa_to_open_01(h: u64) -> f64 {
    let mantissa = (h >> 11) as f64;
    ((mantissa + 0.5) / ((1u64 << 53) as f64)).min(MAX_OPEN_01)
}

/// Deterministic open-interval `(0.0, 1.0)` hash over `(seed_a, seed_b, id)`.
///
/// Clamps the top bucket to the largest `f64` strictly below `1.0` so
/// `-u.ln()` is strictly positive and `weight / (-u.ln())` never hits `-inf`.
#[inline]
pub(crate) fn hash_unit_open_01(seed_a: u64, seed_b: u64, id: u64) -> f64 {
    let h = splitmix64(seed_a ^ splitmix64(seed_b ^ splitmix64(id)));
    mantissa_to_open_01(h)
}

/// Collect unique domain values for `dimension` on `candidate` into `out`,
/// falling back to `candidate.fallback_domain` when the candidate has no tag
/// for `dimension`.
fn fill_domain_values<'a>(
    candidate: &'a PlacementCandidate,
    dimension: &str,
    out: &mut Vec<&'a str>,
) {
    out.clear();
    for (k, v) in &candidate.domains {
        if k == dimension && !out.contains(&v.as_str()) {
            out.push(v.as_str());
        }
    }
    if out.is_empty() {
        out.push(candidate.fallback_domain.as_str());
    }
}

/// Rank and select candidate indices using capacity-weighted HRW while
/// enforcing all `constraints` simultaneously and optional local-group
/// `anti_affinity`.
///
/// Returns indices into `candidates` in selected order. If fewer than `limit`
/// candidates satisfy the constraints, the returned vector is shorter than
/// `limit`.
pub fn rank_candidates(
    seed_a: u64,
    seed_b: u64,
    candidates: &[PlacementCandidate],
    constraints: &[DomainConstraint],
    anti_affinity: Option<&GroupAntiAffinity>,
    limit: Option<usize>,
) -> Vec<usize> {
    let target = limit.unwrap_or(candidates.len());
    if target == 0 || candidates.is_empty() {
        return Vec::new();
    }

    let mut scored: Vec<(f64, u64, usize)> = Vec::with_capacity(candidates.len());
    for (idx, cand) in candidates.iter().enumerate() {
        let u = hash_unit_open_01(seed_a, seed_b, cand.id);
        let weight = if cand.weight.is_finite() && cand.weight >= 1.0 {
            cand.weight
        } else {
            1.0
        };
        let score = weight / (-u.ln());
        scored.push((score, cand.id, idx));
    }
    scored.sort_by(|a, b| b.0.total_cmp(&a.0).then_with(|| a.1.cmp(&b.1)));

    let mut dim_counts: Vec<HashMap<&str, usize>> =
        constraints.iter().map(|_| HashMap::new()).collect();

    let aa = anti_affinity.filter(|a| a.group_count > 0 && !a.dimensions.is_empty());
    let mut selected: Vec<usize> = Vec::with_capacity(target.min(candidates.len()));
    let mut vals_buf: Vec<&str> = Vec::new();

    if let Some(a) = aa {
        let mut group_used: Vec<Vec<HashSet<&str>>> = (0..a.group_count)
            .map(|_| a.dimensions.iter().map(|_| HashSet::new()).collect())
            .collect();
        // Pre-cache per-candidate used flags so we do not re-pick an already chosen
        // candidate when scanning across rounds for local-group anti-affinity.
        let mut chosen = vec![false; candidates.len()];

        while selected.len() < target {
            let group = selected.len() % a.group_count;
            let mut picked = false;

            for &(_score, _id, idx) in &scored {
                if chosen[idx] {
                    continue;
                }
                let cand = &candidates[idx];

                // Check all domain constraints simultaneously.
                let mut ok = true;
                for (c_idx, constraint) in constraints.iter().enumerate() {
                    fill_domain_values(cand, &constraint.dimension, &mut vals_buf);
                    let counts = &dim_counts[c_idx];
                    if vals_buf
                        .iter()
                        .any(|v| counts.get(v).copied().unwrap_or(0) >= constraint.max_per_domain)
                    {
                        ok = false;
                        break;
                    }
                }
                if !ok {
                    continue;
                }

                // Check local-group anti-affinity.
                for (d_idx, dim) in a.dimensions.iter().enumerate() {
                    fill_domain_values(cand, dim, &mut vals_buf);
                    let used = &group_used[group][d_idx];
                    if vals_buf.iter().any(|v| used.contains(v)) {
                        ok = false;
                        break;
                    }
                }
                if !ok {
                    continue;
                }

                // Accept candidate and update counters.
                chosen[idx] = true;
                for (c_idx, constraint) in constraints.iter().enumerate() {
                    fill_domain_values(cand, &constraint.dimension, &mut vals_buf);
                    let counts = &mut dim_counts[c_idx];
                    for &v in &vals_buf {
                        *counts.entry(v).or_insert(0) += 1;
                    }
                }
                for (d_idx, dim) in a.dimensions.iter().enumerate() {
                    fill_domain_values(cand, dim, &mut vals_buf);
                    let used = &mut group_used[group][d_idx];
                    for &v in &vals_buf {
                        used.insert(v);
                    }
                }
                selected.push(idx);
                picked = true;
                break;
            }

            if !picked {
                break;
            }
        }
    } else {
        // Without group anti-affinity, domain counts only grow monotonically,
        // so a skipped candidate can never become eligible later.
        for &(_score, _id, idx) in &scored {
            if selected.len() == target {
                break;
            }
            let cand = &candidates[idx];

            // Check all domain constraints simultaneously.
            let mut ok = true;
            for (c_idx, constraint) in constraints.iter().enumerate() {
                fill_domain_values(cand, &constraint.dimension, &mut vals_buf);
                let counts = &dim_counts[c_idx];
                if vals_buf
                    .iter()
                    .any(|v| counts.get(v).copied().unwrap_or(0) >= constraint.max_per_domain)
                {
                    ok = false;
                    break;
                }
            }
            if !ok {
                continue;
            }

            // Accept candidate and update counters.
            for (c_idx, constraint) in constraints.iter().enumerate() {
                fill_domain_values(cand, &constraint.dimension, &mut vals_buf);
                let counts = &mut dim_counts[c_idx];
                for &v in &vals_buf {
                    *counts.entry(v).or_insert(0) += 1;
                }
            }
            selected.push(idx);
        }
    }

    selected
}

/// Audit a selected placement against `constraints`.
///
/// Reports the maximum observed shards in any single domain value per
/// dimension, the total excess shard count (`violations`), and overall
/// feasibility (`true` when every dimension has zero violations).
pub fn audit_placement(
    candidates: &[PlacementCandidate],
    selected_indices: &[usize],
    constraints: &[DomainConstraint],
) -> PlacementAudit {
    let mut dimensions = Vec::with_capacity(constraints.len());
    let mut feasible = true;
    let mut vals_buf: Vec<&str> = Vec::new();

    for constraint in constraints {
        let mut counts: HashMap<&str, usize> = HashMap::new();
        for &idx in selected_indices {
            if let Some(cand) = candidates.get(idx) {
                fill_domain_values(cand, &constraint.dimension, &mut vals_buf);
                for &v in &vals_buf {
                    *counts.entry(v).or_insert(0) += 1;
                }
            }
        }
        let max_observed = counts.values().copied().max().unwrap_or(0);
        let violations: usize = counts
            .values()
            .map(|&c| c.saturating_sub(constraint.max_per_domain))
            .sum();
        if violations > 0 {
            feasible = false;
        }
        dimensions.push(DimensionAudit {
            dimension: constraint.dimension.clone(),
            max_allowed: constraint.max_per_domain,
            max_observed,
            violations,
        });
    }

    PlacementAudit {
        selected_count: selected_indices.len(),
        dimensions,
        feasible,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_and_validate_constraints() {
        let c = DomainConstraint::parse("power:2").unwrap();
        assert_eq!(c.dimension, "power");
        assert_eq!(c.max_per_domain, 2);

        let r = DomainConstraint::max_one("rack");
        assert_eq!(r.dimension, "rack");
        assert_eq!(r.max_per_domain, 1);
        r.validate().unwrap();

        assert!(DomainConstraint::parse("power").is_err());
        assert!(DomainConstraint::parse("power:abc").is_err());
        assert_eq!(
            DomainConstraint::parse(":2").unwrap_err(),
            PlacementError::EmptyDimension
        );
        assert_eq!(
            DomainConstraint::parse("net:0").unwrap_err(),
            PlacementError::ZeroMaxPerDomain("net".to_string())
        );
    }

    #[test]
    fn hrw_hash_is_deterministic_open_unit_interval() {
        let seed_a = 1u64;
        let seed_b = 42u64;
        let id = 7u64;
        let u = hash_unit_open_01(seed_a, seed_b, id);
        assert!(u > 0.0 && u < 1.0);
        let h = splitmix64(seed_a ^ splitmix64(seed_b ^ splitmix64(id)));
        let expected = mantissa_to_open_01(h);
        assert_eq!(u.to_bits(), expected.to_bits());

        // Extreme mantissa values must stay strictly inside (0.0, 1.0).
        let u_min = mantissa_to_open_01(0);
        let u_max = mantissa_to_open_01(u64::MAX);
        assert!(u_min > 0.0 && u_min < 1.0);
        assert!(u_max > 0.0 && u_max < 1.0);
        assert!((-u_max.ln()) > 0.0);
        assert!((1.0 / (-u_max.ln())).is_finite());
    }

    #[test]
    fn fallback_domain_used_when_tag_missing() {
        let candidates = vec![
            PlacementCandidate {
                id: 1,
                weight: 1.0,
                domains: vec![],
                fallback_domain: "fb-a".to_string(),
            },
            PlacementCandidate {
                id: 2,
                weight: 1.0,
                domains: vec![],
                fallback_domain: "fb-a".to_string(),
            },
            PlacementCandidate {
                id: 3,
                weight: 1.0,
                domains: vec![],
                fallback_domain: "fb-b".to_string(),
            },
        ];
        let constraints = [DomainConstraint::max_one("rack")];
        let selected = rank_candidates(1, 0, &candidates, &constraints, None, Some(3));
        assert_eq!(selected.len(), 2);
        let audit = audit_placement(&candidates, &selected, &constraints);
        assert!(audit.feasible);
        assert_eq!(audit.dimensions[0].max_observed, 1);
    }

    #[test]
    fn multi_value_dimension_enforces_cap_on_every_value() {
        let candidates = vec![
            PlacementCandidate {
                id: 1,
                weight: 100.0,
                domains: vec![
                    ("power".to_string(), "pdu-a".to_string()),
                    ("power".to_string(), "pdu-b".to_string()),
                ],
                fallback_domain: "d1".to_string(),
            },
            PlacementCandidate {
                id: 2,
                weight: 1.0,
                domains: vec![("power".to_string(), "pdu-b".to_string())],
                fallback_domain: "d2".to_string(),
            },
            PlacementCandidate {
                id: 3,
                weight: 1.0,
                domains: vec![("power".to_string(), "pdu-c".to_string())],
                fallback_domain: "d3".to_string(),
            },
        ];
        let constraints = [DomainConstraint::max_one("power")];
        let selected = rank_candidates(1, 0, &candidates, &constraints, None, Some(3));
        let audit = audit_placement(&candidates, &selected, &constraints);
        assert!(audit.feasible);
        assert_eq!(audit.dimensions[0].max_observed, 1);
        assert_eq!(selected.len(), 2);
    }

    #[test]
    fn non_finite_and_sub_unit_weights_sanitized_to_one() {
        let candidates = vec![
            PlacementCandidate {
                id: 1,
                weight: f64::NAN,
                domains: vec![],
                fallback_domain: "d1".to_string(),
            },
            PlacementCandidate {
                id: 2,
                weight: f64::INFINITY,
                domains: vec![],
                fallback_domain: "d2".to_string(),
            },
            PlacementCandidate {
                id: 3,
                weight: -5.0,
                domains: vec![],
                fallback_domain: "d3".to_string(),
            },
        ];
        let selected = rank_candidates(1, 0, &candidates, &[], None, Some(3));
        assert_eq!(selected.len(), 3);
    }

    #[test]
    fn rank_2000_candidates_single_pass_host_constraint() {
        let candidates: Vec<PlacementCandidate> = (0..2_000u64)
            .map(|i| PlacementCandidate {
                id: i + 1,
                weight: 1.0,
                domains: vec![("host".to_string(), format!("host-{}", i % 250))],
                fallback_domain: format!("fb-{i}"),
            })
            .collect();
        let constraints = [DomainConstraint::parse("host:1").unwrap()];
        let selected = rank_candidates(7, 42, &candidates, &constraints, None, None);
        assert_eq!(selected.len(), 250);
        let audit = audit_placement(&candidates, &selected, &constraints);
        assert!(audit.feasible);
        assert_eq!(audit.dimensions[0].max_observed, 1);

        // Verify limit truncation matches prefix of full ranking.
        let top10 = rank_candidates(7, 42, &candidates, &constraints, None, Some(10));
        assert_eq!(top10, &selected[..10]);
    }
}
