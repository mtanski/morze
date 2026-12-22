# Placement & Failure-Domain Architecture

`morze-placement` (`blocks/placement/src/lib.rs`) is a sans-IO library that ranks storage candidates for a placement group (PG) using capacity-weighted Highest Random Weight (rendezvous) hashing while enforcing arbitrary simultaneous failure-domain constraints.

## Scoring Formula

For each candidate `c` with identifier `id = c.id` and sanitized weight `w` (`c.weight` when finite and `>= 1.0`, otherwise `1.0`), `rank_candidates` computes:

```text
h     = splitmix64(seed_a ^ splitmix64(seed_b ^ splitmix64(id)))
u     = ((h >> 11) + 0.5) / 2^53          // open interval (0.0, 1.0)
score = w / (-ln(u))
```

Candidates are sorted by descending `score` with ascending `id` as a deterministic tie-breaker. Adding or removing a drive moves approximately `1 / N` of PGs, matching ideal consistent hashing.

## Simultaneous & Overlapping Failure-Domain Constraints

Each `DomainConstraint` specifies `"dimension:max_per_domain"` (for example `rack:1`, `power:2`, or `net:2`). When a candidate carries no tag for a requested dimension, `fallback_domain` is used so untagged nodes never accidentally collapse into a single shared key.

- **Monotonic fast path (`anti_affinity = None`):** Domain counts only grow as candidates are accepted, so `rank_candidates` performs a single linear scan over the sorted candidates and stops as soon as `limit` targets are selected.
- **Local-group anti-affinity (`GroupAntiAffinity`):** Assigns selected slots round-robin to `idx % group_count` and prevents any two slots in the same local group from sharing a value along the configured dimensions.
- **Auditing (`audit_placement`):** Computes `max_observed`, total `violations`, and overall `feasible` across every constraint dimension.

## Replication Quorum Invariant

For replicated pools configured as `rep:n:w` (`n` total replicas, write quorum `w`), the read quorum is:

```text
R = n - w + 1
```

Because `R + w > n`, every read quorum intersects every committed write quorum in at least one replica. Placement ensures the `n` replicas land in distinct failure domains whenever the cluster topology satisfies the pool's constraints.
