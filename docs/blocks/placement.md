# `blocks/placement` Design

Multi-dimensional failure-domain placement library for deterministic,
capacity-weighted HRW (rendezvous) selection across hierarchical and overlapping
failure domains, with ULRC group anti-affinity and feasibility auditing.

## 1. Hierarchical vs Overlapping Failure Domains

Traditional cluster placement models failure domains as a single strict tree:

```text
az -> rack -> host -> disk
```

In real clusters, hardware and operational failure domains also overlap across
tree boundaries. Two hosts in different racks may share:

- `power`: a PDU, UPS, or electrical feed.
- `net`: a top-of-rack switch, spine leaf, or optical trunk.
- `upgrade`: a rolling upgrade wave, kernel cohort, or firmware batch.

`blocks/placement` models both hierarchical and overlapping domains uniformly as
named **dimensions**. A device can belong to a single value in a hierarchical
dimension (for example, `rack = "rack-a"`) and zero, one, or multiple values in
an overlapping dimension (for example, `power = ["pdu-1", "feed-north"]`).

## 2. `DomainConstraint` and `PlacementCandidate`

Placement rules are expressed as a slice of `DomainConstraint` values applied
simultaneously during candidate selection:

- `DomainConstraint`:
  - `dimension: String` -- the failure-domain dimension name (for example,
    `"az"`, `"rack"`, `"host"`, `"disk"`, `"power"`, `"net"`, `"upgrade"`).
  - `max_per_domain: usize` -- maximum number of selected shards/replicas that
    may share any single value in `dimension`.
- `PlacementCandidate`:
  - `id: u64` -- stable candidate identifier (such as `DeviceId`).
  - `weight: f64` -- positive capacity weight used in HRW scoring.
  - `dimensions: Vec<(String, Vec<String>)>` (or equivalent map) -- multi-value
    dimension tags for this candidate.
  - `fallback_domain: Option<String>` -- optional fallback label used when a
    candidate is missing a tag for a constrained dimension, preventing untagged
    devices from bypassing anti-affinity checks.

A candidate is eligible for selection only if adding it does not exceed
`max_per_domain` for any value across any active `DomainConstraint`. For
multi-value dimensions, the count for *every* tag value on the candidate is
checked before accepting it and incremented once selected.

## 3. Capacity-Weighted HRW Ranking

Candidates are ranked using deterministic Highest Random Weight (rendezvous)
hashing driven by `splitmix64`:

1. Hash `(seed, candidate_id)` with `splitmix64` and map the top 53 bits to an
   open-interval uniform value `u in (0.0, 1.0)`.
2. Compute the weighted score `score = -weight / ln(u)` (or equivalent
   `weight / -ln(u)`).
3. Sort candidates by descending `score` and greedily select the highest-ranked
   eligible candidates that satisfy all `DomainConstraint`s.

Properties:

- **Deterministic**: identical inputs and cluster maps always yield the same
  ranking without coordination or mutable state.
- **Minimal movement**: adding or draining a device only moves shards/replicas
  that rank that device above a previously selected member; unrelated placement
  groups stay put.
- **Backward compatibility**: `PoolPolicy.failure_domain_level` maps directly
  to a single `DomainConstraint { dimension: level, max_per_domain: 1 }`. When
  `domain_constraints` is empty, placement falls back to the legacy
  `failure_domain_level` rule unchanged.

## 4. ULRC `GroupAntiAffinity` Hook

Erasure coding with Uniform Cauchy Locally Recoverable Codes (ULRC) groups
shards into local parity groups so a single-shard failure can be repaired from a
small subset of shards. If two shards from the same local group land in the same
rack or PDU, a single rack/PDU outage forces a global reconstruction.

`blocks/placement` provides a `GroupAntiAffinity` hook that associates each
output slot index with a local group ID and an extra anti-affinity dimension
(such as `rack` or `power`). During greedy selection for slot `i`, the selector
rejects candidates that share a value in that dimension with any already-selected
slot in the same local group, keeping local parity group members in distinct
racks or PDUs.

## 5. `PlacementAudit` Feasibility Reporting

Before rolling out a new `PoolPolicy` or after topology changes (draining a
rack, losing a PDU), operators need to know whether a target shard count `N` is
achievable and which dimension is the bottleneck.

`PlacementAudit` evaluates a candidate pool against a set of
`DomainConstraint`s and target count `N`, reporting:

- `feasible: bool` -- whether `N` candidates can satisfy all constraints.
- `selected_count: usize` -- maximum count placed under greedy selection.
- `limiting_dimensions` -- dimensions where `max_per_domain` blocked remaining
  candidates, along with available domain counts and shortfall details.

## 6. Integration with `cnode` and `morze-ctl`

- **`cnode`**: `PoolPolicy` carries an optional `domain_constraints: Vec<DomainConstraint>`
  field alongside the existing `failure_domain_level`. `cnode::placement` builds
  `PlacementCandidate`s from `ClusterMap` node/device topology tags and runs the
  constraint-aware HRW selector (defaulting to `failure_domain_level` when
  `domain_constraints` is empty).
- **`morze-ctl ec --layer`**: The CLI accepts `--layer` to inspect and audit
  placement feasibility across failure-domain layers (for example, `rack`,
  `power`, `net`, `upgrade`) using `PlacementAudit`, surfacing constrained or
  under-provisioned domains before enabling an EC or ULRC policy.
