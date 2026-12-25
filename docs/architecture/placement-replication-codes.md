# Placement, Replication, Erasure Coding & Repair Architecture

> Status: Living architecture specification for `morze` chunk ID allocation, capacity-weighted overlapping failure-domain placement, permanent-vs-transient durability modeling, standardized replication/RS/ULRC choice codes, and stateless `rnode` repair tradeoffs.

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
  - `2`: `ColdPack` (`rnode` / background re-encoded EC or ULRC cold super-blocks)
  - `3`: `LsmSst` (`lfsnode` `LsmMetadataStore` SSTables)
  - `4`: `WalSegment` (`blocks/log` and `lfsnode` WAL segments)
  - `5`: `RepairStaging` (`rnode` transient rebuild / migration chunks)
- **`placement_set_hint` (16 bits):** `0` for default hash-based placement across the pool; `1..=65535` to steer bulk allocations (such as `rnode` cold super-block packing or rebalance writes) into a specific healthy, non-full `PlacementSet`.
- **`instance_id` (60 bits):** Seeded via `splitmix64(nanos ^ (pid << 32) ^ counter)` per allocator instance (or deterministic seed in simulation). With 60 bits of entropy, 1,000,000 concurrent writers/workers have collision probability `< 10^-6` across the lifetime of the cluster with zero central coordination.
- **`seq` (48 bits):** Per-allocator monotonic counter (`281 trillion` chunks per instance).

### Bulk Generation for Fast Writers & `rnode`

Fast writers (multi-GB/s AI checkpoint writers, `rnode` cold-pack re-encoders) reserve `N` contiguous IDs in **O(1)** via a single integer add (`alloc_range(count) -> ChunkIdRange` or `alloc_bulk_into(count, &mut scratch)`), with zero locks, zero RPCs, and zero heap allocation. Because `chunk_pg(chunk_id, pg_count)` hashes the full 128-bit `ChunkId` through `splitmix64`, sequential `seq` values spread uniformly across all PGs, shards, and lanes without hot-spotting.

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
1. **Prefix property:** `rank_drives(map, pool_id, pg_id)` produces a deterministic total order independent of `ProtectionSpec`. Any narrower scheme (for example, `rep:3:2`) is an exact prefix of a wider scheme (for example, `rs:8:3` or `ulrc:32:4:4`) on the same `(pool_id, pg_id)`.
2. **Heterogeneous drive weights:** Every eligible `Up`/`In` drive is weighted by `capacity_bytes` via continuous capacity-weighted HRW (`-ln(u) / weight`, smallest score wins). In a heterogeneous neo-cloud pool mixing 15.36 TB TLC and 122.88 TB QLC drives, the 122.88 TB drive automatically receives `8x` the PGs of the 15.36 TB drive with no manual weight tables.
3. **Single-pass O(N) constraint enforcement:** `blocks/placement::rank_candidates` enforces arbitrary simultaneous overlapping `DomainConstraint`s (e.g., `rack:1`, `power:2`, `cooling:2`, `fw:2`) in a single linear pass, and supports `GroupAntiAffinity` so shards in the same ULRC local repair group never share a failure domain.
4. **PG-keyed client caching:** `SnodeClient` and `AsyncSnodeClient` cache resolved targets by `(pool_id, pg_id, protection)` in a 16,384-entry CLOCK cache, so all chunks landing on the same PG share one cached resolution.
5. **Single-cluster 1,000,000-drive scaling path (Tier C):** At >100k drives, flat HRW over the entire fleet becomes both slow (`O(N_drives)`) and fragile (every drive combination forms a CopySet, increasing simultaneous multi-drive loss odds). The Tier C design partitions a single `ClusterMap` into `PlacementSet`s of ~1,000-4,000 drives using 4-level hierarchical HRW (`PlacementSet -> Rack -> Node -> Drive`), giving `O(log N)` placement, `N_sets^2` CopySet durability bounds, lazy `OP_GET_PLACEMENT_SET` client caching, and per-set `set_epoch` fencing (avoiding cluster-wide `CODE_STALE_EPOCH` storms during background churn).

## 3. Overlapping Failure-Domain Hierarchy & Permanent vs. Transient Faults

Real neo-cloud data halls are **not** strict trees. Failure domains overlap orthogonally across two fundamentally different fault classes:

| Layer | Topology | Fault Class | Typical Domains (1 EB / 10 EB) | Typical AFR | Typical MTTR |
| --- | --- | --- | ---: | ---: | ---: |
| `drive` | Leaf | **Permanent** | 20,352 / 203,520+ | `2.0%` | `17 - 34 h` (61-122 TB @ 1 GB/s) |
| `host` | Hierarchical | **Transient** (reboot) / **Permanent** (chassis) | 848 / 8,480+ | `3.0%` | `1.0 h` |
| `rack` | Hierarchical (ToR) | **Transient** (ToR) / **Permanent** (fire) | 40 / 160+ | `1.0%` | `2.0 h` |
| `power` | **Overlapping** (PDU/UPS bus) | **Transient** (w/ PLP) / **Permanent** (non-PLP) | 8 / 24+ | `0.5%` | `2.0 h` |
| `cooling` | **Overlapping** (CRAH/liquid loop) | **Transient** | 6 / 16+ | `0.3%` | `4.0 h` |
| `network` | **Overlapping** (spine plane) | **Transient** | 4 / 8+ | `0.4%` | `1.0 h` |
| `fw` | **Overlapping** (vendor/lot/FW cohort) | **Permanent** (2.5% spike driver) | 16 / 32 - 48+ | `1.0%` | `6.0 h` |

Separating `FaultKind::Permanent` from `FaultKind::Transient` is critical:
- **`DUR_9S` (Permanent Durability Nines):** Models permanent data loss across drives and permanent correlated layers (`fw` firmware/media-lot cohorts, non-PLP power rails). Transient cooling or UPS trips do **not** falsely drag down `DUR_9S`.
- **`AVAIL_9S` (Steady-State Read Availability Nines):** Models temporary read unavailability across **all** layers (permanent + transient `host`, `rack`, `power`, `cooling`, `network`).

### The Overlapping-Layer Pigeonhole Law

For any stripe of total width `N` and guaranteed minimum erasure tolerance `t_min` (`m` for RS, `g + 1` for ULRC/LRC, `n - k - ceil(k / r_loc) + 1` for Tamo-Barg) spanning an overlapping layer `L` with `D_L` independent domains:

```text
max_shards_per_domain(L) = ceil(N / D_L)
effective_tolerance(L)   = floor(t_min / max_shards_per_domain(L))
```

- **Hard survival floor (`eff_tol >= 1`, i.e., `N <= D_L * t_min`):** Violating this on a permanent layer means a single domain loss (e.g., one bad firmware rollout) destroys data.
- **High-durability floor (`eff_tol >= 2` or `>= 3`):** On permanent correlated layers with ~1%/yr cohort risk, surviving only 1 cohort (`eff_tol = 1`) caps durability around ~4-5 nines. Reaching >9-11 nines requires `eff_tol >= 3` (or reducing cohort AFR to <=0.1%/yr via strict canary waves).

### Proof by Live `morze-ctl ec compare`: Firmware Cohort Diversity (`16` vs. `32` vs. `48` `fw` Cohorts)

Measured on a 160-rack, 61.44 TB enterprise NVMe cluster (`drive_afr = 2%`, `rebuild = 1000 MB/s`, `pgs = 16384`, `fw` layer at `1%/yr` AFR, `6 h` MTTR):

| Scheme | `N` | `t_min` | `16` `fw` Cohorts (`ceil`, `eff_tol`, `DUR_9S`) | `32` `fw` Cohorts (`ceil`, `eff_tol`, `DUR_9S`) | `48` `fw` Cohorts (`ceil`, `eff_tol`, `DUR_9S`) |
| --- | ---: | ---: | --- | --- | --- |
| `ulrc:32:4:4` | 40 | 5 | `3`, `eff_tol=1`, **`4.78`** | `2`, `eff_tol=2`, **`7.86`** | `1`, `eff_tol=5`, **`14.31`** (drive-bound) |
| `ulrc:48:6:5` | 59 | 6 | `4`, `eff_tol=1`, **`4.78`** | `2`, `eff_tol=3`, **`11.56`** | `2`, `eff_tol=3`, **`10.82`** |
| `ulrc:80:5:6` | 91 | 7 | `6`, `eff_tol=1`, **`4.78`** | `3`, `eff_tol=2`, **`7.86`** | `2`, `eff_tol=3`, **`10.82`** |
| `ulrc:120:8:8` | 136 | 9 | `9`, `eff_tol=1`, **`4.78`** | `5`, `eff_tol=1`, **`4.17`** | `3`, `eff_tol=3`, **`10.82`** |

Takeaway: **You cannot widen a stripe to `N = 91..136` and keep >9 nines of permanent durability unless you simultaneously diversify permanent `fw` / batch cohorts (`D_fw >= ceil(N / floor(t_min / 3))`)** or enforce multi-week staged canary firmware rollouts that cut correlated cohort AFR by >=10x.

### Overlapping Failure-Domain Matrix

Orthogonal layers cut across the same physical drives independently:

```text
                       rack-0       rack-1       rack-2       rack-3
                     +------------+------------+------------+------------+
  pdu-A (power)      | d0  [fw-0] | d2  [fw-1] |            |            |
                     | d1  [fw-2] | d3  [fw-0] |            |            |
                     +------------+------------+------------+------------+
  pdu-B (power)      |            |            | d4  [fw-3] | d6  [fw-1] |
                     |            |            | d5  [fw-2] | d7  [fw-3] |
                     +------------+------------+------------+------------+
                       <-- crah-0 (cooling) --> <-- crah-1 (cooling) -->

  Stripe width N = 136 (ulrc:120:8:8, t_min = 9):
    16 fw cohorts -> ceil(136/16) = 9 shards/cohort -> eff_tol = 1 -> DUR_9S =  4.78
    48 fw cohorts -> ceil(136/48) = 3 shards/cohort -> eff_tol = 3 -> DUR_9S = 10.82
```

## 4. Standardized Choice-Code Ladder & Quantitative Tradeoffs

Morze standardizes on **three production protection families** over `GF(2^8)` (`N <= 255`), all backed by Intel ISA-L (`ec_encode_data` for Cauchy Reed-Solomon global parities and `xor_gen` / `xor_parity` for pure-XOR local parities):

```text
  Hot / WAL / Meta / <1 MiB      Small-Medium Pools         Warm Random / Point-Read        Cold Sequential / Archival
  (or 3-8 failure domains)      (10-20 failure domains)     (24-70 failure domains)         (100-160+ failure domains)
  +-----------------------+     +----------------------+    +--------------------------+    +----------------------------+
  |   Replication         | --> |   Reed-Solomon (RS)  | -> |   Warm ULRC / UniLRC     | -> |   Cold Wide ULRC / UniLRC  |
  |   rep:3:2             |     |   rs:6:3 .. rs:12:4  |    |   ulrc:16:2:3 .. 48:6:5  |    |   ulrc:80:5:6 .. 120:8:8   |
  |   3.00x, 1x repair    |     |   1.33-1.50x, K<=12  |    |   1.23-1.31x, ~9x XOR    |    |   1.13-1.14x, ~16-18x XOR  |
  +-----------------------+     +----------------------+    +--------------------------+    +----------------------------+
                                     Crossover: K > 12           Crossover: K >= 64 (ONLY for streaming / full-stripe)
```

### Code-Selection Decision Tree

```text
  Workload / Pool
     |
     +-- Hot / WAL / Meta / payload < 1 MiB (or < 9 domains)?
     |      +--> YES --> rep:3:2  (3.00x, 1x repair, lowest tail latency)
     |
     +-- NO (payload >= 1-4 MiB, bulk or cold data)
            |
            +-- Fewer than 24 failure domains?
            |      +--> YES --> RS (rs:6:3 .. rs:12:4, MDS-optimal, NEVER K > 12)
            |
            +-- NO (>= 24 failure domains)
                   |
                   +-- Random point-reads required (2.5% spike AVG_RD <= 1.45x)?
                   |      +--> YES --> Warm ULRC (ulrc:16:2:3 .. ulrc:48:6:5)
                   |                   (1.20-1.31x, 9-12x pure-XOR repair)
                   |
                   +-- NO (cold sequential / full-stripe streaming, HDD/SMR/QLC)
                          +--> Cold Wide ULRC (ulrc:48:3:4 .. ulrc:120:6:5)
                               (1.09-1.15x, 16-22x pure-XOR repair, >= 48 fw)
                                 |
                                 +-- N > racks or oversubscribed spine?
                                        +--> Enable UniLRC rack:c (c <= t_min)
                                             + pod/rack-local rnode workers
```

### Exact Transition Crossover Points

1. **`rep:3:2` -> `RS` (`K = 6..12`):**
   - Stay on `rep:3:2` for metadata pools, WAL segments, small objects `< 1 MiB` (where EC write IOPS fan-out `WR_IO = 9..16` and tail latency hurt more than `3.00x` space), or tiny clusters (`< 9` domains).
   - Transition to `RS` (`rs:6:3`, `rs:8:3`, `rs:10:4`, `rs:12:4`) once chunk payloads are `>= 1-4 MiB` and the cluster has `>= 10-20` failure domains. `RS` is MDS-optimal (`1.33x-1.50x`), has manageable `6x-12x` repair read amp, and keeps 2.5%-spike `AVG_RD` low (`1.13x-1.28x`).
2. **`RS` -> Warm `ULRC` (`K = 16..48`, `r_loc ~= 9-10`):**
   - **Never widen plain `RS` past `K = 12`.** At `K >= 16`, `RS`'s `K`-way single-shard repair amplification saturates cluster NICs and drives during 2.5% outage spikes.
   - Transition to **Uniform Cauchy LRC (`ulrc:K:L:G`)** from `K = 16` upward (`ulrc:16:2:3`, `ulrc:24:3:3`, `ulrc:32:4:4`, `ulrc:48:6:5`). Storage overhead drops to `1.23x-1.31x`, **every** shard (data, global parity, and local parity) repairs in **pure XOR (`xor_gen`)** by reading only `9-10` shards, and 2.5%-spike random point-read `AVG_RD` stays controlled (`1.26x-1.40x`).
3. **Warm `ULRC` -> Cold Wide `ULRC` (`K = 80..120`, `1.13x-1.14x`, streaming-only):**
   - Only transition past `K = 48` (e.g., `ulrc:80:5:6`, `ulrc:120:8:8`) for **cold sequential / full-stripe streaming tiers** (datasets, archival checkpoints, compacted cold super-blocks packed via `ChunkKind::ColdPack`) on clusters with `>= 100-160` racks and `>= 48` permanent `fw` cohorts.
   - Full-stripe sequential read amplification stays `1.12x-1.18x` even during a 2.5% spike, whereas random point-read `AVG_RD` jumps to `1.99x-2.24x` (explained in Section 5).

### Full Quantitative Tradeoff Matrix (`morze-ctl ec compare`)

Measured on a 160-rack, 61.44 TB enterprise NVMe cluster (`drive_afr = 2%`, `rebuild = 1000 MB/s`, `pgs = 16384`, `rack:160:trans`, `power:24:trans`, `cooling:16:trans`, `fw:32:perm` and `fw:48:perm`):

| Scheme | `N` | `MIN/MAX` | `OVHD` | `WR_BW` | `WR_IO` | Steady `AVG_RD` (0.1%) | Spike `AVG_RD` (2.5%) | Spike `STRP_RD` (2.5%) | `REPAIR` | `DUR_9S` (32 / 48 `fw`) | `AVAIL_9S` | Spike `FAIL_P` (2.5%) | Recommended Tier |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `rep:3:2` | 3 | 2 | `3.000` | `3.00` | 3 | `1.000` | `1.000` | `1.000` | `1.0` | `7.86` / `11.5+` | `13.23` | `1.56e-5` | Hot, WAL, Meta, `< 1 MiB` |
| `rs:6:3` | 9 | 3 | `1.500` | `1.50` | 9 | `1.005` | `1.125` | `1.117` | `6.0` | `11.45` / `11.45` | `>15.0` | `4.45e-5` | Small pools (9-12 doms) |
| `rs:8:3` | 11 | 3 | `1.375` | `1.38` | 11 | `1.007` | `1.175` | `1.160` | `8.0` | `11.03` / `11.03` | `>15.0` | `1.12e-4` | Small-med pools (12-16 doms) |
| `rs:10:4` | 14 | 4 | `1.400` | `1.40` | 14 | `1.009` | `1.225` | `1.201` | `10.0` | `13.96` / `13.96` | `>15.0` | `1.62e-5` | High-durability small-med |
| `rs:12:4` | 16 | 4 | `1.333` | `1.33` | 16 | `1.011` | `1.275` | `1.240` | `12.0` | `13.62` / `13.62` | `>15.0` | `3.39e-5` | Max practical plain RS |
| `ulrc:16:2:3` | 21 | 4/5 | `1.313` | `1.31` | 21 | `1.009` | `1.259` | `1.187` | `10.0` | `12.95` / `12.95` | `>15.0` | `1.42e-4` | Entry Warm ULRC (24+ doms) |
| `ulrc:24:3:3` | 30 | 4/6 | `1.250` | `1.25` | 30 | `1.008` | `1.276` | `1.152` | `9.0` | `12.10` / `12.10` | `14.73` | `8.25e-4` | Mid Warm ULRC (32+ doms) |
| `ulrc:32:4:4` | 40 | 5/8 | `1.250` | `1.25` | 40 | `1.008` | `1.317` | `1.139` | `9.0` | `7.86` / `14.31` | `9.77` | `4.51e-4` | Default Warm ULRC (48+ doms) |
| `ulrc:48:6:5` | 59 | 6/11 | `1.229` | `1.23` | 59 | `1.008` | `1.399` | `1.117` | `9.0` | `11.56` / `10.82` | `9.71` | `6.67e-4` | Large Warm ULRC (64+ doms) |
| `ulrc:80:5:6` | 91 | 7/11 | `1.138` | `1.14` | 91 | `1.018` | `1.992` | `1.184` | `18.0` | `7.86` / `10.82` | `9.25` | `2.06e-3` | Cold streaming-only (100+ doms) |
| `ulrc:120:8:8` | 136 | 9/16 | `1.134` | `1.13` | 136 | `1.017` | `2.241` | `1.119` | `16.0` | `4.17` / `10.82` | `7.74` | `2.33e-3` | Ultra-cold streaming (140+ doms) |

### Write Overhead & Media-Tier Ingest Tradeoffs

- **Write Bandwidth (`WR_BW = N / K`)** improves monotonically with width (`3.00x -> 1.33x -> 1.23x -> 1.13x`), saving SSD Program/Erase cycles and write-endurance wear (critical for QLC and HM-SMR tiers).
- **Write IOPS Fan-Out (`WR_IO = N`)** grows linearly with `N` (`3 -> 16 -> 59 -> 136`). Issuing 59 or 136 parallel RPCs per small write destroys tail latency and wastes NVMe IOPS.
- **Architectural solution (two-stage ingest + cold pack):**
  1. Small / latency-sensitive writes (`< 1-4 MiB`) and WALs ingest onto `rep:3:2` or `rs:6:3` on fast PLP-TLC / SLC write-cache tiers (`WR_IO = 3..9`).
  2. Background `rnode` workers compact sealed immutable chunks into large super-blocks (`16-128 MiB`, `ChunkKind::ColdPack`) and write them sequentially to warm/cold `ULRC` pools on high-capacity QLC / CMR / HM-SMR drives, amortizing `WR_IO = 40..136` over tens of megabytes per stripe.

### How Uniform Cauchy LRC & UniLRC Work (`blocks/ec/src/ulrc.rs`)

Concrete layout for `ulrc:6:2:2` (`N = 10` total shards, `t_min = g + 1 = 3`, max erasures `l + g = 4`):

```text
  Group 0 (pure XOR: L0 = D0^D1^D2^G0)     Group 1 (pure XOR: L1 = D3^D4^D5^G1)
  +----+----+----+----+----+               +----+----+----+----+----+
  | D0 | D1 | D2 | G0 | L0 |               | D3 | D4 | D5 | G1 | L1 |
  +----+----+----+----+----+               +----+----+----+----+----+
                   ^                                        ^
                   +-- Global Cauchy parity G0 (folded!)    +-- G1 (folded!)

  Case A: 1 shard lost (D1 OR G0 OR L0)
    Read ONLY 4 siblings in Group 0 --> pure XOR (xor_gen) --> repaired!
    (Group 1 is NEVER touched; works identically for data AND global shards.)

  Case B: 2 shards lost in Group 0 (e.g. D0 + D1)
    Local XOR cannot solve 2 unknowns --> fall back to global Cauchy RS
    using G0, G1 + surviving data/local shards (survives up to t_min = 3).
```

1. **Global parities (`G` shards):** Computed over the `K` data shards with an explicit Cauchy matrix using Intel ISA-L `ec_encode_data` (SIMD AVX2/AVX-512/NEON accelerated).
2. **Uniform local parities (`L` shards):** All `K + G` symbols (both data **and** global parities) are partitioned uniformly into `L` disjoint local groups of size `ceil((K + G) / L)` or `floor((K + G) / L)`. Each local group gets 1 pure-XOR local parity computed via Intel ISA-L `xor_gen` / `xor_parity`.
3. **Two-pass reconstruction (`UniformCauchyLrcCodec::reconstruct`):**
   - *Pass 1 (pure XOR):* Any local group missing exactly 1 shard (whether data, global parity, or local parity) is reconstructed immediately via `xor_gen` reading only `r_loc - 1` sibling shards.
   - *Pass 2 (global Cauchy RS fallback):* If a group loses `>= 2` shards, the global `G` parities plus any remaining linearly independent local parities recover up to `t_min = G + 1` guaranteed erasures (and up to `L + G` erasures when spread across local groups).
4. **UniLRC topology-aware rack placement (`UniformCauchyLrcCodec::unilrc_rack_cap()`):** Rather than forcing `N` distinct racks for a 136-shard stripe, placing controlled local-group siblings within the same rack (capped at `<= t_min` total shards per rack, or tighter per operator policy) cuts cross-rack spine repair traffic by `2-3x` while preserving full single-rack fault tolerance.

### HDD / HM-SMR / QLC Pareto-Optimal Code Search

Live `morze-ctl ec compare` search results filtered by `DUR_9S >= 9.0`, `AVAIL_9S >= 5.0`, under a 2.5% outage spike:

| Topology (`racks / fw`) | Media Tier | Workload | Recommended Code | `N` | `OVHD` | `REPAIR` | Spike Read (`rd` / `strp`) | `DUR_9S` |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: |
| 16 racks / 8 `fw` | CMR / SMR / QLC | Random & Stream | `rs:10:4` | 14 | `1.400x` | `10x` rep | `1.23x` rd | `11.0-11.9n` |
| 32 racks / 16 `fw` | CMR / SMR / QLC | Random & Stream | `ulrc:24:2:3` | 29 | `1.208x` | `14x` XOR | `1.40x` rd | `9.3-10.1n` |
| 64 racks / 32 `fw` | 24 TB CMR HDD | Random | `ulrc:32:3:3` | 38 | `1.188x` | `12x` XOR | `1.41x` rd | `9.3n` |
| 64 racks / 32 `fw` | 24 TB CMR HDD | Stream | `ulrc:48:3:4` | 55 | `1.146x` | `18x` XOR | `1.25x` strp | `10.7n` |
| 64 racks / 32 `fw` | 32 TB HM-SMR | Random | `ulrc:40:4:4` | 48 | `1.200x` | `11x` XOR | `1.43x` rd | `10.2n` |
| 64 racks / 32 `fw` | 32 TB HM-SMR | Stream | `ulrc:48:3:4` | 55 | `1.146x` | `18x` XOR | `1.25x` strp | `9.8n` |
| 64 racks / 32 `fw` | 122 TB QLC NVMe | Random | `ulrc:32:3:3` | 38 | `1.188x` | `12x` XOR | `1.41x` rd | `9.5n` |
| 64 racks / 32 `fw` | 122 TB QLC NVMe | Stream | `ulrc:40:2:3` | 45 | `1.125x` | `22x` XOR | `1.33x` strp | `9.1n` |
| 160 racks / 48 `fw` | CMR / QLC | Random | `ulrc:32:3:3` | 38 | `1.188x` | `12x` XOR | `1.41x` rd | `9.3-9.5n` |
| 160 racks / 48 `fw` | 32 TB HM-SMR | Random | `ulrc:40:4:4` | 48 | `1.200x` | `11x` XOR | `1.43x` rd | `10.2n` |
| 160 racks / 48 `fw` | CMR / SMR / QLC | Cold Stream | `ulrc:120:6:5` | 131 | `1.092x` | `21x` XOR | `1.16x` strp | `9.1-10.3n` |

### UniLRC Topology-Aware Layout Tradeoffs

```text
  Warm NVMe (rack:1, racks >= N)           Dense Cold HDD/SMR/QLC (UniLRC rack:c)
  ------------------------------           --------------------------------------
  rack-0  rack-1  rack-2  rack-3 ...       rack-0 (Group 0)     rack-1 (Group 1)
   [D0]    [D1]    [D2]    [G0]            [D0][D1][D2]         [D3][D4][D5]
                                           [rnode-local]        [rnode-local]

  1-shard loss: cross-rack XOR             1-shard loss: INTRA-rack XOR (2-3x
                                                         less spine traffic!)
  ToR reboot:   1 shard down               ToR reboot:   c <= t_min shards down
                -> stays in local XOR                    -> survives permanently,
                -> zero latency cliff                    -> triggers global RS
                                                            fallback transiently
```

- **When UniLRC rack packing (`c <= t_min` local siblings per rack) IS beneficial:**
  - Dense cold HDD, HM-SMR, and QLC pods where stripe width exceeds rack count (`N > racks`).
  - Oversubscribed spine networks paired with pod- or rack-local `rnode` repair workers, keeping single-shard XOR repair traffic inside the rack/pod.
- **When UniLRC rack packing is NOT beneficial:**
  - Warm random-read NVMe tiers where `racks >= N` (full rack spread avoids correlated blast radius with minimal spine cost).
  - Deployments with remote cross-spine `rnode` workers that cannot exploit rack-local repair.
  - Scenarios where a ToR reboot takes out `>= 2` shards in the same local group, triggering global Cauchy RS fallback instead of pure-XOR local repair.

## 5. Why Plain Azure LRC, Tamo-Barg, and Sub-15% Random-Read Codes Are Not Production Defaults

Both Azure/Xorbas LRC (`lrc:K:L:R`) and Tamo-Barg (`tb:N:K:R_loc`, implemented via Intel ISA-L in `blocks/ec/src/tamo_barg.rs`) remain in `blocks/ec` and `morze-ctl ec compare` for modeling and benchmarking, **but Morze does not recommend either as a production default**.

### Side-by-Side Comparison (`morze-ctl ec compare`, 2.5% Spike, 32 `fw` Cohorts)

| Scheme | `N` | `MIN/MAX` | `OVHD` | `WR_IO` | Spike `AVG_RD` | Spike `STRP_RD` | `REPAIR` | Repair Math | Coset Flexibility |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- |
| `lrc:32:4:4` (Azure) | 40 | `5/8` | `1.250` | 40 | `1.285` | `1.121` | `8.0` data / **`32.0` global** | XOR (data) / GF mul (global) | Any `(K, L, R)` |
| `ulrc:32:4:4` (ULRC) | 40 | `5/8` | `1.250` | 40 | `1.317` | `1.139` | **`9.0` ALL shards** | **Pure XOR for ALL shards** | **Any `(K, L, G)`** |
| `tb:40:31:7` (Tamo-Barg) | 40 | `5/9` | `1.290` | 40 | `1.247` | `1.105` | `7.0` ALL shards | GF(2^8) Lagrange multiply | **Rigid (`r+1 \| 255` or `2^a`)** |
| `lrc:120:8:8` (Azure) | 136 | `9/16` | `1.134` | 136 | `2.179` | `1.111` | `15.0` data / **`120.0` global** | XOR (data) / GF mul (global) | Any `(K, L, R)` |
| `ulrc:120:8:8` (ULRC) | 136 | `9/16` | `1.134` | 136 | `2.241` | `1.119` | **`16.0` ALL shards** | **Pure XOR for ALL shards** | **Any `(K, L, G)`** |
| `tb:135:118:14` (Tamo-Barg) | 135 | `9/17` | `1.145` | 135 | `2.101` | `1.105` | `14.0` ALL shards | GF(2^8) Lagrange multiply | **Rigid (`15 \| 255`, `15 \| 135`)** |

### Three Core Reasons for Standardizing on ULRC

1. **Why not plain Azure / Xorbas LRC (`lrc:K:L:R`)?**
   - Azure LRC computes local XOR parities over the `K` data shards only, leaving the `R` global parities unprotected by any local group.
   - Losing any global parity triggers a full `K`-way repair (`32x` or `120x` read amp!), and as Kadekodi et al. proved in USENIX FAST '23, leaving global parities outside local groups causes **~33% more stripe unavailability events** than Uniform Cauchy LRC at the exact same storage overhead and `t_min`.
   - Folding the `G` global parities uniformly into the `L` local groups increases local group size by only `ceil(G / L)` (~1 shard) while eliminating all `K`-way single-shard repairs.

2. **Why not Tamo-Barg (`tb:N:K:R_loc`)?**
   - **No extra guaranteed `t_min`:** Tamo-Barg achieves the Singleton-optimal LRC minimum distance `d_min = N - K - ceil(K / r_loc) + 2`, so `t_min = d_min - 1 = (N - K) - ceil(K / r_loc) + 1`. Whenever `L = ceil(K / r_loc)` and `N - K = L + G`, that simplifies to **`t_min = G + 1`** -- the exact same guaranteed fault tolerance as Uniform Cauchy LRC (`5` vs `5` at `N=40`, `9` vs `9` at `N=135/136`)!
   - **Slower local repair CPU:** Every Tamo-Barg local group is a Reed-Solomon sub-code over a coset of `GF(2^8)` requiring `GF(2^8)` multiply-accumulate (`ec_encode_data`), whereas ULRC local repair is pure bitwise XOR (`xor_gen`) -- significantly faster in CPU/SIMD throughput and far simpler to verify.
   - **Rigid `GF(2^8)` coset divisibility:** Tamo-Barg requires `(r_loc + 1)` to divide `255` (multiplicative cosets: `3, 5, 15, 17, 51, 85`) or be a power of 2 (additive cosets: `2, 4, 8, 16, 32, 64`), **and** `(r_loc + 1)` must divide `N`. For example, trying `r_loc = 8` (`r_loc + 1 = 9`) on `N = 36` or `N = 40` is mathematically impossible in `GF(2^8)` (forcing awkward parameters like `tb:40:31:7` at `1.290x` overhead vs `ulrc:32:4:4` at `1.250x`). ULRC supports **any** `(K, L, G)` cleanly.

3. **Why no sub-15% wide code can serve random point reads:**
   - Achieving `< 1.15x` storage overhead requires wide stripes (`K >= 80`, `r_loc >= 14`).
   - During a 2.5% outage spike, if a client tries to read a missing data shard in a local group of size `r_loc = 14`, the probability that **at least one other sibling in that same local group is also unavailable** is:
     ```text
     P(local group double-miss) = 1 - (1 - 0.025)^14 = 1 - 0.7016 ~= 29.8%
     ```
   - Nearly **30% of degraded point reads fail local repair** and fall back to reading `K = 80..120` shards globally! That single probability drives random point-read `AVG_RD` to **`1.99x - 2.24x`** across ALL wide LRC families (`lrc:120:8:8`, `ulrc:120:8:8`, and `tb:135:118:14` alike).
   - By contrast, a **full-stripe sequential read** already reads all `K` data shards; missing shards simply pull `~1` extra parity shard each, keeping `STRP_RD = 1.11x - 1.18x` even during a 2.5% spike.
   - **Rule of thumb:** Keep random point-read pools at `r_loc <= 10` (`ulrc:16:2:3` through `ulrc:48:6:5`, `1.23x-1.31x`, spike `AVG_RD <= 1.40x`). Reserve sub-15% wide codes (`ulrc:80:5:6`, `ulrc:120:8:8`) strictly for **cold sequential / full-stripe streaming tiers**.

## 6. Repair Architecture Tradeoffs: Dedicated Stateless `rnode`s vs. Local `snode` Host Repair

A tempting optimization for wide EC is to run repair directly on the storage hosts (`snode` machines) -- either on the host owning the replacement drive or via a pipelined ring across sibling `snode` hosts. **Morze explicitly rejects host-local `snode` repair orchestration in favor of a dedicated, stateless, autoscalable `rnode` fleet.**

### Why Local `snode` Host Repair Fails at Neo-Cloud Scale

| Dimension | Local Repair on `snode` Storage Hosts | Stateless `rnode` Worker Fleet (Morze Design) |
| --- | --- | --- |
| **Pinned Reactor CPU & Cache** | `snode` lanes are pinned thread-per-core shared-nothing reactors serving low-latency foreground I/O. Running `xor_gen` / `ec_encode_data`, decompression, and repair state machines on `snode` hosts pollutes L2/L3 caches and causes tail latency spikes (p99 regressions) on foreground reads/writes. | `snode` lanes execute **zero** EC math or repair coordination. All XOR/Cauchy math and retry logic run on separate `rnode` compute CPUs. |
| **RAM Pressure (24-36 Drives/Host)** | A dense 2U NVMe host packs 24-36 `snode` drives (up to 4 PB raw). During a 2.5% outage spike, that host participates in dozens of simultaneous wide-stripe rebuilds; multi-GiB reconstruction buffers starve `Mdb::PageCache` and risk host OOMs that knock out all 36 healthy drives at once. | `rnode` workers hold only **~16-32 MiB per active repair** via strip streaming (below) on isolated compute RAM; an `rnode` OOM or restart never drops a single storage drive. |
| **NIC Fan-In Contention** | Pulling `9-16` source shards into the destination `snode` host (or chaining shards through busy `snode` peers) multiplies ingress/egress traffic on storage NICs that are simultaneously serving client traffic for 24-36 NVMe drives. | `rnode` workers absorb the `r_loc`-to-1 fan-in on dedicated/spare compute NICs; each source `snode` sends only 1 read stream, and the destination `snode` receives only 1 write stream. |
| **Elasticity During 2.5% Spikes** | Storage hosts have fixed, lean CPU budgets sized for steady-state I/O, not 10x spike rebuild bursts. Adding repair CPU requires buying more storage servers. | `rnode` is completely stateless (`cnode` KV + `LeaseEpochEq` fencing). Operators autoscale `rnode` replicas up onto idle neo-cloud compute nodes during a 2.5% outage spike and scale back down when healthy. |
| **Failure Blast Radius** | Coupling repair state/bugs to `snode` increases `snode` code complexity, crash surface, and restart recovery time. | `snode` stays minimal, audited, and hot-path pure; killing any `rnode` simply expires its lease so another worker resumes cleanly. |

### How Morze Makes Dedicated `rnode` Repair Fast and Network-Efficient

1. **`snode` stays dumb and fast with hard QoS caps:**
   - Storage hosts only serve standard `OP_POOL_GET_RANGE` (reads) and `OP_POOL_PUT` (replacement shard writes) through `shinkansen`.
   - Repair traffic is tagged with `shinkansen`'s **bulk QoS traffic class**, yielding immediately to foreground interactive reads/writes.
   - Each `snode` lane enforces a hard repair bandwidth/IOPS budget, with reserved emergency headroom unlocked only for `P0` (`slack == 0`) critical repairs.
2. **Strip-streamed L2-resident reconstruction (~16-32 MiB/repair):**
   - `rnode` never buffers an entire 64 MiB x 136-shard stripe in RAM.
   - Instead, it streams aligned `256 KiB - 1 MiB` sub-strips via `OP_POOL_GET_RANGE` across the `r_loc` surviving shards in the target local group (for ULRC) or `K` shards (for RS / global fallback), runs Intel ISA-L `xor_gen` / `ec_encode_data` while the strip is hot in L2 cache, and streams the reconstructed shard to the replacement `snode`.
   - Even for `ulrc:120:8:8` (`r_loc = 16`), 16 strips x `1 MiB` + 1 output buffer = **17 MiB RAM per active wide repair**.
3. **Pod / `PlacementSet`-local `rnode` affinity:**
   - Placing `rnode` workers inside each compute/storage pod (and matching workers to `PlacementSet`-local jobs first) keeps the `r_loc`-way read fan-in inside the pod aggregation layer rather than traversing the top-level datacenter spine, capturing most of the network-locality benefit of host-local repair **without** touching storage host CPU, RAM, or NIC budgets.
   - Combined with UniLRC rack-aware placement (`unilrc_rack_cap()`), cross-rack repair traffic drops another `2-3x`.
4. **`Down` vs. `Out` grace separation & `P0`-`P3` EC-aware priority:**
   - Transient disconnects (`Down` -- host reboot, ToR flap, power blink) wait `down_out_grace_ms` (e.g., 10-15 min) before enqueueing full-drive rebuilds, preventing self-inflicted repair storms. Confirmed hardware death reported by per-host `mnode` transitions immediately to `Out`.
   - `rnode` orders jobs by `(slack = surviving - min_recoverable ASC, hazard_drives DESC, domain_risk_bps DESC, is_meta_pool DESC, age ASC)` (see [design/rnode.md](rnode.md)), ensuring `P0` (`slack == 0`) stripes and metadata pools preempt routine `P2`/`P3` backfills.
5. **2.5% Spike Bandwidth Math (Why ULRC + Stateless `rnode` Works):**
   - Consider a 10,000-drive pool of 61.44 TB drives (`614 PB` raw) hit by a 2.5% correlated outage (**250 drives = 15.36 PB** to rebuild within a 24-hour MTTR target = `~178 GB/s` aggregate write rebuild rate):
     - Under plain `rs:48:6` (`48x` repair read amp): aggregate repair reads = **`737 PB`** (`8.53 TB/s`, or `~875 MB/s` sustained read load on **every** surviving drive just for repair!).
     - Under `ulrc:48:6:5` (`9x` pure-XOR repair read amp): aggregate repair reads drop **5.3x** to **`138 PB`** (`1.60 TB/s`, or **`~164 MB/s` per surviving drive** -- less than 5% of a Gen4/Gen5 NVMe drive's sequential read ceiling), easily absorbed by ~40-80 autoscaled stateless `rnode` workers at `20-40 GB/s` each with zero foreground tail-latency impact.

## 7. Pool Feasibility Guards & Online Code Graduation

`cnode::assess_pool_feasibility` evaluates every pool creation (`morze-ctl pool create`) and live health check (`morze-ctl pool check`) against active eligible failure domains:

- **Hard errors (rejected unless `--force`):**
  - Populated cluster (`> 0` drives) with fewer failure domains than required by `ProtectionSpec` (`domains < N`, or violating a permanent overlapping domain constraint `N > D_L * t_min`).
  - Empty bootstrap cluster (`0` drives) emits a warning by default (so pools can be provisioned before `snode`s join) and hard-errors under `--strict`.
- **Warnings (promoted to error under `--strict`):**
  - **Non-rebuildable:** Zero spare domains (`domains == N`), meaning a single domain loss cannot be healed onto a replacement domain.
  - **Partial headroom / 2.5% spike risk:** Fewer than `ceil(1.05 * N)` domains (or insufficient headroom to absorb a 2.5% concurrent outage without stalling rebuilds).
- **Online Graduation Path:**
  - Start small clusters on `rep:3:2` (3-8 domains) -> graduate to `rs:6:3` / `rs:8:3` (10-16 domains) -> `rs:10:4` / `rs:12:4` (16-24 domains) -> `ulrc:16:2:3` / `ulrc:32:4:4` / `ulrc:48:6:5` (24-70+ domains) -> cold streaming `ulrc:80:5:6` / `ulrc:120:8:8` (100-160+ domains, `>= 48` `fw` cohorts).
  - Because `ChunkId`s are immutable and `rank_drives` has the deterministic prefix property, `morze-ctl fs reencode` / background `rnode` re-encoding migrates cold files online into newly created wider pools with zero client downtime.

## 8. Operator Tooling (`morze-ctl`)

Operators can model, visualize, and verify topologies and codes before touching production data:

```bash
# 1. Compare standardized ladder under steady-state (0.1%) or 2.5% outage spikes
morze-ctl ec compare \
  --domains 160 --drives-per-domain 64 --drive-size-tb 61.44 \
  --drive-afr 0.02 --rebuild-bw-mbps 1000 --loss-rate 0.025 --pg-count 16384 \
  --layer "rack:160:0.01:2.0:auto:trans" \
  --layer "power:24:0.005:2.0:auto:trans" \
  --layer "cooling:16:0.003:4.0:auto:trans" \
  --layer "fw:48:0.01:6.0:auto:perm" \
  rep:3:2,rs:6:3,rs:10:4,rs:12:4,ulrc:16:2:3,ulrc:32:4:4,ulrc:48:6:5,ulrc:80:5:6,ulrc:120:8:8

# 2. Visualize live or synthetic heterogeneous overlapping failure-domain topology
morze-ctl topo --racks 48 --nodes-per-rack 4 --drives-per-node 24 \
  --power-domains 12 --cooling-domains 8 --fw-cohorts 16 \
  --drive-sizes-tb 15.36,30.72,61.44,122.88

# 3. Simulate bulk ChunkIdAllocator placement + overlapping constraint audit
morze-ctl place-sim --racks 48 --nodes-per-rack 4 --drives-per-node 12 \
  --power-domains 12 --cooling-domains 8 --fw-cohorts 16 \
  --scheme ulrc:32:4:4 --samples 8192 --pg-count 4096 \
  --domain-constraint rack:1 --domain-constraint power:4 --domain-constraint fw:3

# 4. Validate pool rebuildability & spike headroom on a live cnode cluster
morze-ctl --anchor /etc/morze/anchor.json pool check --pool 1
morze-ctl --anchor /etc/morze/anchor.json pool create --name cold --scheme ulrc:48:6:5 --strict
```

## 9. References & Papers

- S. Kadekodi, S. Pimpale, G. R. Ganger, and K. V. Rashmi, "Practical Design Considerations for Wide Locally Recoverable Codes (LRCs)" (Uniform Cauchy LRC), *USENIX FAST 2023*. [fast23-kadekodi.pdf](https://www.usenix.org/system/files/fast23-kadekodi.pdf)
- L. Xu et al., "New Wide Locally Recoverable Codes with Unified Locality (UniLRC)," 2025.
- I. Tamo and A. Barg, "A Family of Optimal Locally Recoverable Codes," *IEEE Trans. Information Theory*, 2014. [arXiv:1311.3284](https://arxiv.org/abs/1311.3284)
- C. Huang et al., "Erasure Coding in Windows Azure Storage," *USENIX ATC 2012*. [USENIX ATC 2012](https://www.usenix.org/conference/atc12/technical-sessions/presentation/huang)
- M. Sathiamoorthy et al., "XORing Elephants: Novel Erasure Codes for Big Data" (Xorbas LRC), *VLDB 2013*. [arXiv:1301.3791](https://arxiv.org/abs/1301.3791)
- M. Vajha et al., "Clay Codes: Moulding MDS Codes to Yield an MSR Code," *USENIX FAST 2018*. [USENIX FAST 2018](https://www.usenix.org/conference/fast18/presentation/vajha)
- A. Cidon et al., "Copysets: Reducing the Frequency of Data Loss in Cloud Storage," *USENIX ATC 2013*. [USENIX ATC 2013](https://www.usenix.org/conference/atc13/technical-sessions/presentation/cidon)
- S. Pan et al., "Facebook's Tectonic Filesystem: Efficiency from Exascale," *USENIX FAST 2021*. [USENIX FAST 2021](https://www.usenix.org/conference/fast21/presentation/pan)
- D. G. Thaler and C. V. Ravishankar, "Using Name-Based Mappings to Increase Hit Rates" (HRW / Rendezvous Hashing), *IEEE/ACM Trans. Networking*, 1998. [doi:10.1109/90.663936](https://doi.org/10.1109/90.663936)
- S. A. Weil et al., "CRUSH: Controlled, Scalable, Decentralized Placement of Replicated Data," *SC 2006*. [doi:10.1145/1188455.1188582](https://doi.org/10.1145/1188455.1188582)
- J. Yang et al., "FIFO Queues are All You Need for Cache Eviction" (S3-FIFO), *SOSP 2023*. [doi:10.1145/3600006.3613147](https://doi.org/10.1145/3600006.3613147)
