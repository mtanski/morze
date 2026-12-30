# Failure-Domain Placement (`morze-placement`)

`blocks/placement` is a sans-IO library for deterministic, capacity-weighted
highest-random-weight (HRW, rendezvous) placement across both overlapping
multi-dimensional failure domains and large hierarchical cluster trees
(`TopologyTree`, sized for 200,000 or more drives).

## Description

`morze-placement` supports two placement models and a feasibility auditor:

- `TopologyTree` and `rank_hierarchical` (or `rank_hierarchical_into`) place
  placement groups or shards over a strict tree (for example,
  `zone -> rack -> host -> drive`) without sorting every candidate per
  placement group.
- `rank_candidates` and `DomainConstraint` enforce overlapping, non-tree
  failure domains simultaneously (such as `power`, `net`, and `upgrade`
  cohorts) as well as ULRC `GroupAntiAffinity`.
- `audit_placement` verifies whether a selected placement satisfies all active
  constraints before rolling out a pool policy or after topology changes.

Named domain dimensions represent cross-cutting failure domains (such as PDUs,
ToR switches, and upgrade cohorts) that span rack boundaries. Deterministic
`splitmix64` HRW requires no central placement table, and draining or adding a
device moves only placement groups that rank that device ahead of an existing
selection.

### Overlapping Constraints

`blocks/placement/src/lib.rs` defines the constraint types:

- `DomainConstraint { dimension, max_per_domain }` limits how many selected
  candidates may share any value in `dimension`. It can be parsed from
  `"dimension:max"` (e.g., `"power:2"`) or constructed with
  `DomainConstraint::max_one("rack")`.
- `PlacementCandidate { id, weight, domains, fallback_domain }` carries
  multi-value `(dimension, value)` tags. Missing tags fall back to
  `fallback_domain` so that untagged devices cannot bypass anti-affinity.
- `GroupAntiAffinity { group_count, dimensions }` prevents shards assigned to
  the same local parity group (`selected_idx % group_count`) from sharing a
  domain value across `dimensions` (used for ULRC local groups).
- `audit_placement` returns `PlacementAudit { selected_count, dimensions,
  feasible }` with per-dimension `max_observed` and `violations`.

### Hierarchical Fast Path

`blocks/placement/src/hierarchy.rs` implements the tree-structured fast path:

- `TopologyBuilder` appends `(candidate_index, id, weight, path)` leaves into
  flat buffers without per-leaf `Vec` allocations and sorts canonically so that
  the tree layout is independent of input order.
- `build(disjoint_depth)` precomputes subtree weights bottom-up and records
  bucket indices at `disjoint_depth` (0-indexed into `path`).
- `rank_hierarchical_into` maintains a sorted top-`k` buffer for `k <= 64`
  (avoiding a full bucket sort) and calls `select_nth_unstable_by` for larger
  `k`. It then descends top-down inside each chosen bucket using
  depth-decorrelated seeds with no per-lookup heap allocations.

## Examples

```rust
use morze_placement::{
    audit_placement, rank_candidates, rank_hierarchical_into,
    DomainConstraint, PlacementCandidate, TopologyBuilder,
};

// 1. Hierarchical fast path: zone -> rack -> host -> drive, disjoint at rack (depth 1).
let mut builder = TopologyBuilder::with_capacity(4, 12);
builder.push(0, 101, 10.0, &[1, 10, 100]);
builder.push(1, 102, 10.0, &[1, 10, 101]);
builder.push(2, 201, 10.0, &[1, 20, 200]);
builder.push(3, 301, 10.0, &[2, 30, 300]);
let tree = builder.build(1);

let mut scratch = Vec::new();
let mut selected = Vec::new();
rank_hierarchical_into(7, 42, &tree, 3, &mut scratch, &mut selected);
assert_eq!(selected.len(), 3); // one drive from each of racks 10, 20, 30

// 2. Overlapping multi-dimension placement and feasibility audit.
let candidates = vec![
    PlacementCandidate {
        id: 1,
        weight: 10.0,
        domains: vec![("rack".into(), "r1".into()), ("power".into(), "pdu-a".into())],
        fallback_domain: "d1".into(),
    },
    PlacementCandidate {
        id: 2,
        weight: 10.0,
        domains: vec![("rack".into(), "r2".into()), ("power".into(), "pdu-a".into())],
        fallback_domain: "d2".into(),
    },
    PlacementCandidate {
        id: 3,
        weight: 10.0,
        domains: vec![("rack".into(), "r3".into()), ("power".into(), "pdu-b".into())],
        fallback_domain: "d3".into(),
    },
];
let constraints = [
    DomainConstraint::max_one("rack"),
    DomainConstraint::parse("power:1")?,
];
let picks = rank_candidates(7, 42, &candidates, &constraints, None, Some(3));
let audit = audit_placement(&candidates, &picks, &constraints);
assert!(audit.feasible);
assert_eq!(picks.len(), 2); // pdu-a allows only one of candidates 1 and 2
# Ok::<(), morze_placement::PlacementError>(())
```

## Notes

- **Weight handling:** `rank_candidates` clamps non-finite or `< 1.0` weights
  to `1.0`. `TopologyTree` skips leaves with `!weight.is_finite() || weight <=
  0.0` and retains positive fractional weights in `(0.0, 1.0)`.
- **Open-interval scoring:** `hash_unit_open_01` clamps the top 53-bit mantissa
  below `1.0` so that `-u.ln()` remains strictly positive and
  `weight / (-u.ln())` never produces `-inf`.
- **Prefix consistency:** For `k < m`, `rank_hierarchical(..., k)` is an exact
  prefix of `rank_hierarchical(..., m)`. Without `GroupAntiAffinity`, the same
  property holds for `rank_candidates`.
- **Short results:** If fewer than `limit` candidates can satisfy all
  constraints (or `limit > tree.bucket_count()`), both ranking functions
  return the feasible subset rather than relaxing constraints or panicking.
- **Sibling decorrelation:** `TopologyTree::pick_best_leaf` mixes `node.id` and
  `depth` into the seed at every level so that sibling buckets with identical
  local child IDs do not make correlated selections.
- `DomainConstraint::validate` rejects empty dimensions and
  `max_per_domain == 0`.

## See Also

[shared-blocks.md](shared-blocks.md), [ec.md](ec.md)
