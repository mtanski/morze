# Failure-Domain Placement (`morze-placement`)

`blocks/placement` is a sans-IO library for deterministic, capacity-weighted
HRW (rendezvous) placement across both overlapping multi-dimensional domains
and large hierarchical cluster trees (`TopologyTree`, built for 200k+ drives).

## 1. When to use

- Use `TopologyTree` + `rank_hierarchical` (or `rank_hierarchical_into`) when
  placing PGs/shards over a strict tree (for example `zone -> rack -> host ->
  drive`) at large cluster scale where sorting all candidates per PG is too
  slow.
- Use `rank_candidates` + `DomainConstraint` when placement must respect
  overlapping, non-tree failure domains simultaneously (such as `power`, `net`,
  and `upgrade` cohorts) or ULRC `GroupAntiAffinity`.
- Use `audit_placement` to verify whether a selected placement satisfies all
  active constraints before rolling out a pool policy or after topology changes.

## 2. Why This (and Not X)

- **Overlapping multi-dimension HRW vs single-hierarchy CRUSH:** Real clusters
  share PDUs, ToR switches, and upgrade cohorts across rack boundaries. CRUSH
  encodes one strict tree and struggles with cross-cutting domains; modeling
  constraints as named dimensions handles arbitrary simultaneous rules cleanly.
- **Flat integer-indexed `TopologyTree` vs per-PG full-cluster sort:** At 200k
  drives, sorting every candidate per PG is prohibitive. `TopologyTree` stores
  contiguous `Vec` nodes with precomputed subtree weights and runs top-down
  HRW selection with zero per-lookup heap allocations via
  `rank_hierarchical_into`.
- **Deterministic `splitmix64` HRW vs central placement tables:** Identical
  inputs always produce the same ranking with no coordination state, and
  draining or adding a device only moves PGs that rank that device ahead of an
  existing choice.

## 3. Core concepts

- **Overlapping constraints (`blocks/placement/src/lib.rs`)**:
  - `DomainConstraint { dimension, max_per_domain }` caps how many selected
    candidates may share any value in `dimension` (parseable from
    `"dimension:max"`, e.g. `"power:2"`, or `DomainConstraint::max_one("rack")`).
  - `PlacementCandidate { id, weight, domains, fallback_domain }` carries
    multi-value `(dimension, value)` tags. Missing tags fall back to
    `fallback_domain` so untagged devices cannot bypass anti-affinity.
  - `GroupAntiAffinity { group_count, dimensions }` prevents shards assigned to
    the same local parity group (`selected_idx % group_count`) from sharing a
    domain value across `dimensions` (useful for ULRC local groups).
  - `audit_placement` returns `PlacementAudit { selected_count, dimensions,
    feasible }` with per-dimension `max_observed` and `violations`.
- **Hierarchical fast path (`blocks/placement/src/hierarchy.rs`)**:
  - `TopologyBuilder` appends `(candidate_index, id, weight, path)` leaves into
    flat buffers (zero per-leaf `Vec` allocations) and sorts canonically so the
    tree layout is independent of input order.
  - `build(disjoint_depth)` precomputes subtree weights bottom-up and records
    bucket indices at `disjoint_depth` (0-indexed into `path`).
  - `rank_hierarchical_into` maintains a sorted top-`k` buffer for `k <= 64`
    (avoiding a full bucket sort) and uses `select_nth_unstable_by` for larger
    `k`, then descends top-down inside each chosen bucket using
    depth-decorrelated seeds.

## 4. Minimal Rust example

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

// 2. Overlapping multi-dimension placement + feasibility audit.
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

## 5. Key invariants & limits

- **Weight handling differs intentionally:** `rank_candidates` clamps
  non-finite or `< 1.0` weights to `1.0`; `TopologyTree` skips leaves with
  `!weight.is_finite() || weight <= 0.0` and keeps positive fractional weights
  in `(0.0, 1.0)`.
- **Open-interval scoring:** `hash_unit_open_01` clamps the top 53-bit mantissa
  below `1.0` so `-u.ln()` stays strictly positive and `weight / (-u.ln())`
  never produces `-inf`.
- **Prefix consistency:** For `k < m`, `rank_hierarchical(..., k)` is an exact
  prefix of `rank_hierarchical(..., m)`. Without `GroupAntiAffinity`, the same
  holds for `rank_candidates`.
- **Short results instead of panicking:** If fewer than `limit` candidates can
  satisfy all constraints (or `limit > tree.bucket_count()`), both ranking
  functions return the feasible subset rather than relaxing constraints.
- **Sibling decorrelation:** `TopologyTree::pick_best_leaf` mixes `node.id` and
  `depth` into the seed at every level so sibling buckets with identical local
  child IDs do not make correlated picks.
- `DomainConstraint::validate` rejects empty dimensions and
  `max_per_domain == 0`.
