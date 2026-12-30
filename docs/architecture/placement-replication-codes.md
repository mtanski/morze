# Placement, Failure Domains, and Protection Codes

`morze` computes shard locations locally using capacity-weighted Highest
Random Weight (HRW) rendezvous hashing. Storage pools support replication,
systematic Cauchy Reed-Solomon (RS), and Uniform Cauchy Locally Recoverable
Codes (ULRC) within the same pool.

## 1. Guarantees

Any client, `snode`, or `rnode` holding the current cluster map computes
identical ranked drive lists for any `(pool_id, pg_id)` without contacting a
placement coordinator. Cluster metadata stays `O(nodes)` with deterministic
prefix ordering instead of maintaining static PG-to-device assignment tables.

Adding or removing a drive moves roughly `1 / N` of placement groups (PGs).
Simultaneous failure-domain constraints (for example, `rack:1`, `power:2`, and
`net:2`) spread shards across independent fault domains whenever the cluster
topology permits.

Each chunk carries an implicit 1-byte `encoding_id`. Hot replicated writes and
cold erasure-coded stripes can therefore share one pool for in-place tiering
and filtered repair scans without cross-pool data copies or probing unrelated
chunk headers.

## 2. Capacity-Weighted HRW Scoring

For each candidate `c` with identifier `id` and capacity weight `w`,
`blocks/placement` computes:

```text
h     = splitmix64(seed_a ^ splitmix64(seed_b ^ splitmix64(id)))
u     = ((h >> 11) + 0.5) / 2^53          // open interval (0.0, 1.0)
score = w / (-ln(u))
```

Candidates sort by descending `score`, breaking ties by ascending `id`.
Because the ranked drive list for a PG does not depend on the protection
scheme, any smaller scheme is an exact prefix of a wider scheme for the same
`(pool_id, chunk_id)`.

Weight sanitization differs between the two lookup paths: the general
constraint fallback clamps non-finite or `< 1.0` weights to `1.0`, whereas the
hierarchical fast path skips leaves with non-finite or `<= 0.0` weights and
preserves positive fractional weights in `(0.0, 1.0)`.

## 3. Failure-Domain Constraints

Each constraint has the form `dimension:max_per_domain` (for example,
`rack:1`, `power:2`, or `net:2`). Untagged candidates map to a fallback domain
so missing labels do not collapse into a single shared bucket.

Pools with a single `max_per_domain = 1` constraint (or no explicit
constraints, using the default failure-domain level) take a hierarchical fast
path. It builds a flat, integer-indexed topology tree once per
`(map_epoch, pool_id)` and runs lookups top-down in `O(domains + fanout)` time
without allocating on the heap per lookup.

Pools with multiple simultaneous constraints or `max_per_domain > 1` use the
general fallback path, which ranks and filters candidates linearly and stops
once enough targets are selected. Optional group anti-affinity prevents slots in
the same local group (`idx % group_count`) from sharing a domain value.

Placement auditing reports observed maximums, constraint violations, and
feasibility across every dimension.

## 4. Protection Ladder

All storage, placement, re-encoding, and repair paths share one protection
specification covering three schemes:

- `rep:n:w` -- `n` replicas with write quorum `w`.
- `ec:k:m:stripe_unit` -- systematic Cauchy Reed-Solomon (`k + m <= 255`).
- `ulrc:k:l:g:stripe_unit` -- Uniform Cauchy LRC with `g` global parities
  and `l >= 2` pure-XOR local groups (`k + g >= l`, `k + l + g <= 255`).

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

Plain Reed-Solomon must read all `k` surviving shards to rebuild one lost
drive. ULRC repairs a single failure inside a local group using pure XOR over
only the surviving local siblings, reducing rebuild traffic by roughly 9x while
retaining global parity tolerance for multi-shard losses.

Recommended schemes by placeable failure-domain count are listed below:

| Placeable failure domains | Recommended scheme | Overhead | Notes |
| --- | --- | ---: | --- |
| `3-6` domains (or hot WAL/small files) | `rep:3:2` | `3.00x` | Lowest write latency; `4+` domains needed for rebuild headroom after 1 loss. |
| `7-11` domains | `ec:4:2:4096` | `1.50x` | Full 2-domain rebuild headroom at `8+` domains. |
| `12-17` domains | `ec:8:3:4096` or `ec:6:3:4096` | `1.38-1.50x` | Balance between overhead and domain count before widening. |
| `18-24` domains | `ec:10:4:4096` or `ec:12:4:4096` | `1.33-1.40x` | Full parity rebuild headroom with spike tolerance. |
| `25-43` domains | `ulrc:16:2:3:4096` or `ulrc:24:3:3:4096` | `1.25-1.31x` | Pure-XOR local repair; global RS fallback on multi-loss. |
| `44+` domains (and `2,000+` drives) | `ulrc:32:4:4:4096`, `ulrc:48:6:5:4096`, cold `ulrc:80:5:6` / `ulrc:120:8:8` | `~1.13-1.25x` | Lowest overhead at scale with bounded single-drive repair fan-in. |

## 5. Mixed-Encoding Pools and `encoding_id`

Each pool assigns a stable 1-byte `encoding_id` to every protection scheme it
permits:

- `0`: pool default protection.
- `1..=254`: distinct allowed protections, numbered in declaration order.
- `0xFF`: wildcard reserved for unfiltered PG listings.

`snode` stores `encoding_id` alongside chunk metadata. `OP_POOL_LIST_PG`
filters strictly by `(pg_id, encoding_id)`. `OP_POOL_RETAG` updates a chunk's
`encoding_id` in place without copying data.

## 6. Invariants and Failure Modes

### Replication Quorum

For `rep:n:w`, the read quorum is:

```text
R = n - w + 1
```

Because `R + w > n`, every read quorum intersects every committed write quorum
in at least one replica.

### Feasibility and In-Place Re-Encoding

Cluster feasibility checks classify each pool as `Ok`, `Warning`, or `Error`
based on whether enough distinct failure domains exist both to place a stripe
and to rebuild it after a domain loss.

In-place re-encoding (rewriting a sealed extent as an `MZEC` stripe or adding
`m` parity chunks to `k` replicated data chunks) writes new shards first,
commits metadata atomically second, and drops old replicas only after commit.
Retrying after a crash is safe.

## 7. Operator Commands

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

## See Also

- [cnode.md](cnode.md) -- topology and pool publication
- [rnode.md](rnode.md) -- automated repair execution
- [../blocks/ec.md](../blocks/ec.md) -- GF(2^8) codec and `MZEC` framing
  details
