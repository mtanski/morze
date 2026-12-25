# Chunk Allocation, Overlapping Placement & Erasure Coding Architecture

> Status: Living architecture specification for `morze` chunk ID allocation, capacity-weighted overlapping failure-domain placement, permanent-vs-transient durability modeling, and distance-optimal erasure coding (RS, LRC, and Tamo-Barg).

## 1. Structured 128-Bit `ChunkId` & Bulk Allocation

Every data extent, cold super-block pack, LSM SST, WAL segment, and repair staging object is identified by a 128-bit `ChunkId` allocated without any control-plane RPC via `cnode::ChunkIdAllocator` (single-threaded) or `cnode::AtomicChunkIdAllocator` (lock-free multi-threaded), shared by `client/fs`, `rnode`, `lfsnode`, and `blocks/log`.

### Bit Layout

```text
 127..124      123..108               107..48                     47..0
+---------+--------------------+-------------------------+---------------------+
| kind(4) | placement_set (16) |    instance_id (60)     |      seq (48)       |
+---------+--------------------+-------------------------+---------------------+
```

- **`kind` (4 bits):** Identifies the owning subsystem so `snode-fsck` and orphan GC never guess:
  - `0`: `Legacy` (pre-structured random/hash IDs)
  - `1`: `DataExtent` (`FsClient` file data chunks)
  - `2`: `ColdPack` (`rnode` / background re-encoded EC or Tamo-Barg cold super-blocks)
  - `3`: `LsmSst` (`lfsnode` `LsmMetadataStore` SSTables)
  - `4`: `WalSegment` (`blocks/log` and `lfsnode` WAL segments)
  - `5`: `RepairStaging` (`rnode` transient rebuild / migration chunks)
- **`placement_set_hint` (16 bits):** `0` for default hash-based placement across the pool; `1..=65535` to steer bulk allocations (such as `rnode` cold super-block packing or rebalance writes) into a specific healthy, non-full `PlacementSet`.
- **`instance_id` (60 bits):** Seeded via `splitmix64(nanos ^ (pid << 32) ^ counter)` per allocator instance (or deterministic seed in simulation). With 60 bits of entropy, 1,000,000 concurrent writers/workers have collision probability `< 10^-6` across the lifetime of the cluster with zero central coordination.
- **`seq` (48 bits):** Per-allocator monotonic counter (`281 trillion` chunks per instance).

### Bulk Generation for Fast Writers & `rnode`

Fast writers (multi-GB/s checkpoint writers, `rnode` cold-pack re-encoders) reserve `N` contiguous IDs in **O(1)** via a single integer add (`alloc_range(count) -> ChunkIdRange` or `alloc_bulk_into(count, &mut scratch)`), with zero locks and zero heap allocation. Because `chunk_pg(chunk_id, pg_count)` hashes the full 128-bit `ChunkId` through `splitmix64`, sequential `seq` values spread uniformly across all PGs, shards, and lanes without hot-spotting.

## 2. Placement Pipeline: Chunk -> PG -> Drives -> Shard -> Lane

```text
ChunkId (u128)
   |
   |  splitmix64(lo ^ (hi * 0x9e3779b97f4a7c15)) & (pg_count - 1)
   v
PgId (0 .. pool.pg_count)
   |
   |  capacity-weighted HRW + overlapping DomainConstraints (+ GroupAntiAffinity)
   v
Ordered PlacementTargets [d_0, d_1, ..., d_{N-1}]
   |
   |  shard = pg_id % dev.shard_count
   |  lane  = shard % dev.caps.lanes
   v
(node_id, device_id, addr:udp_port, shard, lane)
```

Key invariants:
1. **Prefix property:** `rank_drives(map, pool_id, pg_id)` produces a deterministic total order independent of `ProtectionSpec`. Any smaller scheme (e.g., `rep:3:2`) is an exact prefix of a wider scheme (e.g., `rs:8:3`) on the same `(pool_id, pg_id)`.
2. **Heterogeneous drive weights:** Every eligible `Up`/`In` drive is weighted by `capacity_bytes` via continuous capacity-weighted HRW (`-ln(u) / weight`, smallest score wins). A 122.88 TB QLC drive automatically receives `8x` the PGs of a 15.36 TB TLC drive in the same pool.
3. **Single-pass O(N) constraint enforcement:** `blocks/placement::rank_candidates` enforces arbitrary simultaneous overlapping `DomainConstraint`s (e.g. `rack:1`, `power:2`, `cooling:2`, `fw:2`) in a single linear pass (and supports `GroupAntiAffinity` so shards in the same LRC / Tamo-Barg local repair group never share a failure domain).
4. **PG-keyed client caching:** `SnodeClient` and `AsyncSnodeClient` cache resolved targets by `(pool_id, pg_id, protection)` in a 16,384-entry CLOCK cache, so all chunks landing on the same PG share one cached resolution.

## 3. Overlapping Failure-Domain Hierarchy

Real neo-cloud data halls are **not** strict trees. Failure domains overlap orthogonally across two distinct fault classes:

| Layer | Type | Fault Class | Typical Domains (1 EB / 10 EB) | Typical AFR | Typical MTTR |
| --- | --- | --- | ---: | ---: | ---: |
| `drive` | Leaf | **Permanent** | 20,352 / 203,520+ | `2.0%` | `17 - 34 h` (60-122 TB @ 1 GB/s) |
| `host` | Hierarchical | **Transient** (reboot) / **Permanent** (chassis) | 848 / 8,480+ | `3.0%` | `1.0 h` |
| `rack` | Hierarchical (ToR) | **Transient** (ToR) / **Permanent** (fire) | 40 / 160+ | `1.0%` | `2.0 h` |
| `power` | **Overlapping** (PDU/UPS bus) | **Transient** (w/ PLP) / **Permanent** (non-PLP) | 8 / 24+ | `0.5%` | `2.0 h` |
| `cooling` | **Overlapping** (CRAH/liquid loop) | **Transient** | 6 / 16+ | `0.3%` | `4.0 h` |
| `network` | **Overlapping** (spine plane) | **Transient** | 4 / 8+ | `0.4%` | `1.0 h` |
| `fw` | **Overlapping** (drive vendor/lot/FW cohort) | **Permanent** (2.5% spike driver) | 6 / 16+ | `1.0%` | `6.0 h` |

### The Overlapping-Layer Feasibility Law

For any stripe of total width `N` and guaranteed minimum erasure tolerance `t_min` (`m` for RS, `r + 1` for Azure LRC, `n - k - ceil(k / r_loc) + 1` for Tamo-Barg) spanning an overlapping layer `L` with `D_L` independent domains:

```text
max_shards_per_domain(L) = ceil(N / D_L)
effective_tolerance(L)   = floor(t_min / max_shards_per_domain(L))
```

- For **Permanent** layers (`drive`, `fw`, non-PLP `power`), we require `max_shards_per_domain(L) <= t_min` (`effective_tolerance >= 1`), i.e., `N <= D_L * t_min`. Violating this means a single firmware-cohort bug or permanent domain loss destroys data.
- For **Transient** layers (`UPS power`, `cooling`, `ToR`, `spine`), violating `N <= D_L * t_min` causes **temporary read unavailability** (reflected in `availability_nines`), not permanent data loss.

## 4. Standardized Code Families: `rep` -> `RS` -> `ULRC` / `UniLRC`

Morze standardizes on **three production protection families** over `GF(2^8)` (`N <= 255`), all accelerated by Intel ISA-L (`ec_encode_data` and `xor_gen`):

1. **Replication (`rep:3:2`):** Lowest latency, `1x` repair read amp, `1.00x` spike `AVG_RD`. Used for WALs, metadata, and hot ingest `< 1 MiB` (or 3-6 domain clusters).
2. **Reed-Solomon (`rs:K:M`, `K <= 12`):** MDS-optimal storage overhead (`(K+M)/K`), `t_min = M`, repair amp `K`. Used for small/medium clusters (`rs:6:3`, `rs:8:3`, `rs:10:4`, `rs:12:4`). Beyond `K = 12`, `K`-way repair read amp saturates cluster NICs during 2.5% outage spikes.
3. **Uniform Cauchy LRC (`ulrc:K:L:G`) & UniLRC (Kadekodi et al., FAST '23; Xu et al., 2025):**
   - Computes `G` global Cauchy parities via Intel ISA-L `ec_encode_data`, then **uniformly folds all `K + G` data + global parity symbols** across `L` local groups, each protected by **1 pure-XOR local parity** (`xor_gen`).
   - Every single shard (data, global parity, **and** local parity) repairs in **pure XOR** with locality `ceil((K + G) / L)` (~`9x` for `ulrc:32:4:4`, `ulrc:48:6:5`; ~`16x-17x` for `ulrc:80:5:6`, `ulrc:120:8:8`), with `t_min = G + 1` and max erasures `L + G`.
   - With **UniLRC topology-aware placement** (`UniformCauchyLrcCodec::unilrc_rack_cap()`), placing controlled siblings per rack (`<= t_min`) cuts cross-rack spine repair traffic by 2-3x while preserving single-rack fault tolerance.

### Why Plain Azure LRC and Tamo-Barg Are Not Production Defaults

Both remain available in `blocks/ec` (`calc.rs` and `TamoBargCodec`) for modeling and comparison, **but Morze does not recommend either as the default LRC tier**:

1. **Why not plain Azure / Xorbas LRC (`lrc:K:L:R`)?** It leaves global parities outside local repair groups, so losing a global parity triggers an expensive `K`-way repair and causes ~33% more unavailability events than Uniform Cauchy LRC at the exact same storage overhead and `t_min` (FAST '23).
2. **Why not Tamo-Barg (`tb:N:K:R_loc`)?** When `L = ceil(K / R_loc)` and `N - K = L + G`, Tamo-Barg's Singleton-optimal bound reduces to `t_min = (L + G) - L + 1 = G + 1` -- the **exact same `t_min`** as Uniform Cauchy LRC! Yet Tamo-Barg requires slower `GF(2^8)` Lagrange multiply for local repair instead of pure XOR (`xor_gen`), and imposes rigid coset divisibility constraints (`(R_loc + 1) | 255` or power of 2).
3. **Why no sub-15% wide code for random point reads?** During a 2.5% outage spike, if a local group has `r_loc = 14`, the probability that a second shard in the same group is also unavailable is `1 - 0.975^14 ~= 30%`, forcing fallback to `K`-way global reconstruction and pushing random point-read `AVG_RD` above `2.0x`. Sub-15% wide codes (`ulrc:80:5:6`, `ulrc:120:8:8`) belong **strictly in cold sequential / full-stripe tiers** (`STRP_RD ~= 1.10x`).

## 5. Visualizing Topology & Placement Simulation (`morze-ctl`)

Operators can inspect both live and synthetic topologies before creating or graduating pools:
- `morze-ctl ec compare ... --layer "fw:8:0.01:6.0:auto:perm" --layer "power:8:0.005:2.0:auto:trans"`: compares permanent `durability_nines`, transient `availability_nines`, 2.5%-spike `FAIL_P`, and repair read amplification across RS, LRC, ULRC, and Tamo-Barg codes.
- `morze-ctl topo`: visualizes the live cluster's overlapping failure-domain hierarchy (racks, power, cooling, fw, hosts, drives, capacities, health) or a synthetic heterogeneous topology.
- `morze-ctl place-sim`: simulates thousands of PGs/chunks across a live or synthetic overlapping topology, printing per-drive and per-domain balance histograms, constraint violation audits, and a sample stripe placement map.
- `morze-ctl pool check` / `morze-ctl pool create`: enforces hard placement errors and non-rebuildable warnings with graduation hints.

## 6. References & Papers

- S. Kadekodi et al., "Practical Design Considerations for Wide Locally Recoverable Codes (LRCs)" (Uniform Cauchy LRC), *USENIX FAST 2023*. [fast23-kadekodi.pdf](https://www.usenix.org/system/files/fast23-kadekodi.pdf)
- Xu et al., "New Wide Locally Recoverable Codes with Unified Locality (UniLRC)," 2025.
- I. Tamo and A. Barg, "A Family of Optimal Locally Recoverable Codes," *IEEE Trans. Information Theory*, 2014. [arXiv:1311.3284](https://arxiv.org/abs/1311.3284)
- C. Huang et al., "Erasure Coding in Windows Azure Storage," *USENIX ATC 2012*. [USENIX ATC 2012](https://www.usenix.org/conference/atc12/technical-sessions/presentation/huang)
- M. Sathiamoorthy et al., "XORing Elephants: Novel Erasure Codes for Big Data" (Xorbas LRC), *VLDB 2013*. [arXiv:1301.3791](https://arxiv.org/abs/1301.3791)
- M. Vajha et al., "Clay Codes: Moulding MDS Codes to Yield an MSR Code," *USENIX FAST 2018*. [USENIX FAST 2018](https://www.usenix.org/conference/fast18/presentation/vajha)
- A. Cidon et al., "Copysets: Reducing the Frequency of Data Loss in Cloud Storage," *USENIX ATC 2013*. [USENIX ATC 2013](https://www.usenix.org/conference/atc13/technical-sessions/presentation/cidon)
- S. Pan et al., "Facebook's Tectonic Filesystem: Efficiency from Exascale," *USENIX FAST 2021*. [USENIX FAST 2021](https://www.usenix.org/conference/fast21/presentation/pan)
- D. G. Thaler and C. V. Ravishankar, "Using Name-Based Mappings to Increase Hit Rates" (HRW / Rendezvous Hashing), *IEEE/ACM Trans. Networking*, 1998. [doi:10.1109/90.663936](https://doi.org/10.1109/90.663936)
- S. A. Weil et al., "CRUSH: Controlled, Scalable, Decentralized Placement of Replicated Data," *SC 2006*. [doi:10.1145/1188455.1188582](https://doi.org/10.1145/1188455.1188582)
- J. Yang et al., "FIFO Queues are All You Need for Cache Eviction" (S3-FIFO), *SOSP 2023*. [doi:10.1145/3600006.3613147](https://doi.org/10.1145/3600006.3613147)
