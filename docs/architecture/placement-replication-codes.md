# Placement, Failure Domains, and Protection Codes

`morze` computes shard locations locally using capacity-weighted Highest
Random Weight (HRW) rendezvous hashing and supports hot replication, Cauchy
Reed-Solomon (RS), and Uniform Cauchy Locally Recoverable Codes (ULRC) inside
the same storage pool.

See [cnode.md](cnode.md) for how `cnode` publishes `ClusterMap` and pools,
[rnode.md](rnode.md) for automated repair execution, and
[../blocks/ec.md](../blocks/ec.md) for GF(2^8) codec and `MZEC` framing
internals. The placement engine itself lives in `blocks/placement/src/lib.rs`
and `blocks/placement/src/hierarchy.rs`.

## 1. Role & Guarantees

- **Zero-coordinator placement:** any client, `snode`, or `rnode` with the
  current `ClusterMap` computes identical ranked drive lists locally for any
  `(pool_id, pg_id)`.
- **Minimal movement on change:** adding or removing a drive moves roughly
  `1 / N` of PGs, matching ideal consistent hashing.
- **Hard failure-domain separation:** simultaneous constraints (such as
  `rack:1`, `power:2`, `net:2`) keep shards spread across independent fault
  domains whenever cluster topology permits.
- **Per-encoding repair precision:** every chunk carries an implicit 1-byte
  `encoding_id` so mixed-encoding pools never probe unrelated chunk headers
  during repair.

## 2. Design Rationale (Why This, Not X)

| Decision | Why chosen | Why not the obvious alternative |
| --- | --- | --- |
| Capacity-weighted HRW (`splitmix64`) | Stateless math with tiny metadata (`O(nodes)`), ideal `1/N` movement, and deterministic prefix ordering across protection schemes. | Static PG-to-device tables (CRUSH-like giant maps or central assignment DBs) require heavy rebalancing state and complex migration bookkeeping. |
| Single pool with implicit `encoding_id` chunk tags | Hot `rep:3:2` writes and cold `ec`/`ulrc` stripes share one pool, allowing in-place re-encoding/tiering and instant `OP_POOL_LIST_PG` filtering during repair. | Separate per-encoding pools force cross-pool data copies to tier cold files; untagged mixed pools force `rnode` to read and parse headers on millions of unrelated chunks. |
| `UniformLrc` at wide scale | Pure-XOR local repair reads only local-group siblings (~9x less traffic than wide RS) while preserving strong global fault tolerance. | Wide plain RS (`rs:16:4`, `rs:32:4`) must read all `k` surviving shards over the network to rebuild a single lost drive. |

## 3. How It Works

### Capacity-Weighted HRW Scoring

For each candidate `c` with identifier `id = c.id` and sanitized capacity
weight `w` (`c.weight` when finite and `>= 1.0`, otherwise `1.0` in
`rank_candidates`), `morze-placement` computes:

```text
h     = splitmix64(seed_a ^ splitmix64(seed_b ^ splitmix64(id)))
u     = ((h >> 11) + 0.5) / 2^53          // open interval (0.0, 1.0)
score = w / (-ln(u))
```

Candidates sort by descending `score` with ascending `id` as a deterministic
tie-breaker. Because the ranked list for a PG does not depend on which
`ProtectionSpec` you ask for, any smaller scheme is an exact prefix of a
wider one for the same `(pool_id, chunk_id)`.

### Failure-Domain Constraints & 200k-Drive Hierarchy

Each `DomainConstraint` has the form `"dimension:max_per_domain"` (for
example, `rack:1`, `power:2`, or `net:2`). Untagged candidates use
`fallback_domain` so missing labels never accidentally collapse into one
shared bucket.

- **Hierarchical fast path (`TopologyTree`):** for pools with a single
  `max_per_domain = 1` constraint (or empty `domain_constraints` using
  `failure_domain_level`), `PlacementIndex` builds a flat, contiguous
  `TopologyTree` (`blocks/placement/src/hierarchy.rs`). Lookups run top-down
  in `O(domains + fanout)` time with zero per-lookup heap allocations.
- **General constraint fallback (`rank_candidates`):** pools with overlapping
  constraints or `max_per_domain > 1` scan the sorted candidates once and stop
  at `limit` targets. Optional `GroupAntiAffinity` ensures slots assigned to
  the same local group (`idx % group_count`) never share a domain value.
- **Auditing (`audit_placement`):** reports `max_observed`, total
  `violations`, and `feasible` across every constraint dimension.

Note on weight sanitization: `rank_candidates` clamps non-finite or `< 1.0`
weights to `1.0`, whereas `TopologyTree` skips leaves with non-finite or
`<= 0.0` weights and preserves positive fractional weights in `(0.0, 1.0)`.

### The `Replicate -> RS -> ULRC` Protection Ladder

`morze` uses one `ProtectionSpec` enum across placement, storage, re-encoding,
and repair:

```text
  Small / Hot Tier            Medium Cluster              Wide / Cold Tier
  +----------------+         +----------------+          +-------------------+
  | Replicate(n,w) | ------> |   Ec(k, m)     | -------> | UniformLrc(k,l,g) |
  | e.g. rep:3:2   |  grow   | e.g. ec:4:2,   |   grow   | e.g. ulrc:16:2:3, |
  |                |  or     | ec:10:4        |   or     | ulrc:32:4:4       |
  | Low write lat  |  tier   | 1.33-1.50x OH  |   tier   | 1.23-1.31x OH     |
  | 3.0x overhead  |         | Read k to fix  |          | Pure-XOR local    |
  +----------------+         +----------------+          +-------------------+
```

When to choose each scheme (matching `recommended_scheme_for_slots` in
`proto/cnode/src/placement.rs`):

| Placeable failure domains | Recommended scheme | Overhead | Notes |
| --- | --- | ---: | --- |
| `3-6` domains (or hot WAL/small files) | `rep:3:2` | `3.00x` | Lowest write latency; `4+` domains needed for rebuild headroom after 1 loss. |
| `7-11` domains | `ec:4:2:4096` | `1.50x` | Full 2-domain rebuild headroom at `8+` domains. |
| `12-17` domains | `ec:8:3:4096` or `ec:6:3:4096` | `1.38-1.50x` | Good balance before widening to `10+4` or ULRC. |
| `18-24` domains | `ec:10:4:4096` or `ec:12:4:4096` | `1.33-1.40x` | Full parity rebuild headroom with spike tolerance. |
| `25-43` domains | `ulrc:16:2:3:4096` or `ulrc:24:3:3:4096` | `1.25-1.31x` | Fast pure-XOR local repair; global fallback on multi-loss. |
| `44+` domains (and `2,000+` drives) | `ulrc:32:4:4:4096`, `ulrc:48:6:5:4096`, cold `ulrc:80:5:6` / `ulrc:120:8:8` | `~1.13-1.25x` | Lowest storage cost at scale with bounded single-drive repair fan-in. |

### Mixed-Encoding Pools via Implicit `encoding_id`

Each `Pool` assigns a compact 1-byte `encoding_id` to every distinct scheme it
allows (`proto/cnode/src/map.rs`):

- `0` (`ENCODING_ID_DEFAULT`): the pool's `default_protection`.
- `1..=254`: distinct entries in `allowed_protections` (in declaration order).
- `0xFF` (`ENCODING_ID_ANY`): wildcard reserved for unfiltered PG listings.

`snode` stores that 1-byte tag alongside chunk metadata so:

- `OP_POOL_LIST_PG` returns only chunks matching `(pg_id, Some(encoding_id))`.
- `OP_POOL_RETAG` updates a chunk's `encoding_id` in place with zero data copy.
- `rnode` repairs replicated, RS, and ULRC chunks inside the same PG cleanly
  without probing headers of unrelated encodings.

## 4. Data/Control Flow & Failure Modes

### Replication Quorum Invariant

For `Replicate { n, w }` (`n` total replicas, write quorum `w`), the read
quorum is:

```text
R = n - w + 1
```

Because `R + w > n`, every read quorum intersects every committed write quorum
in at least one replica.

### Feasibility & In-Place Re-Encoding

- **Cluster feasibility:** `proto/cnode/src/placement.rs` computes
  `PoolFeasibility` with severity `Ok`, `Warning`, or `Error`, checking
  whether enough distinct failure domains exist both to place a stripe and to
  rebuild it after a domain loss.
- **Write-before-commit re-encoding:** `blocks/ec/src/reencode.rs` provides
  `transcode_extent` (rewrite a sealed extent as a packed `MZEC` stripe) and
  `add_parity_in_place` (add `m` parity chunks to `k` replicated data chunks).
  Both strictly write new shards first, atomically commit metadata second, and
  drop old/extra replicas only after commit so retries after a crash are safe.

## 5. Operator & Verification Notes

```bash
# Evaluate one scheme with the offline Markov durability calculator
morze-ctl ec calc ulrc:24:3:3 --domains 40 --drives-per-domain 12 \
  --drive-size-tb 16 --rebuild-bw-mbps 200

# Compare multiple schemes side-by-side
morze-ctl ec compare rep:3:2,rs:8:2,rs:10:3,ulrc:24:3:3 --domains 40

# Search Pareto-optimal RS / UniformLRC shapes for at least 11 nines
morze-ctl ec search --min-dur-nines 11 --domains 40 --drive-size-tb 16

# Simulate failure-domain placement on a synthetic cluster
morze-ctl viz --racks 6 --nodes-per-rack 2 --drives-per-node 2 \
  --rep rep:3:2 --domain-constraint rack:1 --samples 256 --pg-count 64

# Preview exact placement for one chunk in a live pool
morze-ctl --cnode-anchor ./anchor.json place --pool 1 --chunk 42 --rep rep:3:2

# Re-encode a sealed file in place under an allowed scheme
morze-ctl --cnode-anchor ./anchor.json fs reencode \
  --protection ulrc:24:3:3:4096 /path/to/file
```
