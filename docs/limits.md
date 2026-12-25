# Platform Scaling Limits & Sizing Guide

> Status: Work in Progress (WIP) -- actively updated as scaling limits are burned down toward single-cluster production scale (up to 1,000,000+ heterogeneous drives without multi-cluster code).

This document records the current hard and practical scaling limits of the morze platform at `HEAD`, closed-form resource sizing formulas (storage, control plane, metadata, and repair), media endurance and durability modes, global state management design, reference deployment tiers from 50 TB to 1,000,000 heterogeneous neo-cloud drives, and the prioritized burn-down roadmap.

All constants cited below match the current source tree. Measured throughput figures come from [perf.md](perf.md).

## 1. At a Glance: Current Ceilings

| Subsystem | Metric / Knob | Current Ceiling / Value | Source / Notes |
| --- | --- | --- | --- |
| Drive / MZEX | Max addressable drive capacity | `UnitId: u32 * alloc_unit_bytes` (72 PB @ 16 MiB, 288 PB @ 64 MiB) | `diskio/src/unit_manager.rs` |
| Drive / MZEX | `snode-fsck` `shard_meta_len` | Auto-sized `(total_bytes / 200) / shard_count`, clamped `[8 MiB, 1 GiB]` | `snode/src/bin/snode-fsck.rs` (`--meta-mib 0` auto; **Tier A Done**) |
| Drive / MZEX | `PACKED_THRESHOLD_BYTES` | `128 KiB` (64 KiB + 16 B `MZEC` shards stay in `ZoneKind::Packed`) | `diskio/src/sharded_extent/mod.rs` (**Tier A Done**) |
| Drive / MZEX | Per-lane tail cache | `4,096` entries (~16 MiB @ 4 KiB) | `diskio/src/sharded_extent/mod.rs` (`TAIL_CACHE_CAP`) |
| `snode` RAM | Per-chunk RAM (live & post-reopen) | ~294 B/chunk (`index` 166 B + 100%-RAM `Mdb::PageCache` 128 B) | `recovered_entries` dropped after `open_lanes` (-28% post-reopen RAM; **Tier A Done**) |
| `blocks/mdb` | Page size / max key / max leaf entry | `PAGE_SIZE = 4096 B`, `MAX_KEY_LEN = 512 B`, `MAX_LEAF_ENTRY_BYTES = 2036 B` | `blocks/mdb/src/lib.rs`, `blocks/mdb/src/page.rs` (`PAGE_BODY_CAPACITY / 2`) |
| `blocks/mdb` | Empty-leaf reclamation & root collapse | Active (CoW-safe `retire_page` / `deferred_reclaim`) | `blocks/mdb/src/lib.rs` (**Tier A Done**) |
| `blocks/mdb` | Max extents per chunk | 166 v2 extents or 498 v1 units per chunk | Bounded by `MAX_LEAF_ENTRY_BYTES` |
| `blocks/mdb` | Metadata headroom floor | 90% (`META_HEADROOM_NUM / DEN = 9 / 10`) | `diskio/src/sharded_extent/mod.rs` |
| `blocks/mdb` | WAL ring length (`wal_len`) | Clamped `[16 KiB, 4 MiB]` (`(shard_meta_len / 4)` aligned to 4 KiB) | `diskio/src/sharded_extent/mod.rs` (`shard_wal_len`) |
| `blocks/ec` | Field / parity / framing / shard cap | GF(2^8), `k + m <= 255`, 16 B `MZEC` header, `MAX_EC_SHARD_BYTES = 64 MiB` | `blocks/ec/src/stripe.rs` |
| `blocks/log` | Default max segment size | `64 MiB` | `blocks/log/src/model.rs` (`DEFAULT_MAX_SEGMENT_BYTES`) |
| `cnode` | `OP_GET_MAP` / `OP_KV_LIST` / `OP_LEASE_LIST` / `MsgSnapshot` | Hard-capped at `shinkansen::config::UNIT_BYTES = 1 MiB` | ~8,016 drives w/ RDMA or ~14,048 no-RDMA (`OP_GET_MAP`); ~14,480 / ~28,920 (`MsgSnapshot`); **Tier B target** |
| `cnode` | Cap'n Proto packed reader limit | `PACKED_READER_OPTIONS = 32 MiB` (traversal limit `64M` words) | `proto/cnode/src/capnp_codec.rs` |
| `cnode` | Snapshot interval / max lease | `SNAPSHOT_INTERVAL = 2,048`, `MAX_LEASE_MS = 60 s` | `cnode/src/node.rs` |
| `placement` | `rank_candidates` complexity | Single linear $O(N)$ pass when `anti_affinity.is_none()` | `blocks/placement/src/lib.rs` (**Tier A Done**) |
| `placement` | Default PG count | `DEFAULT_PG_COUNT = 1024` | `snode/src/cluster_caps.rs`; needs per-pool scaling + hierarchical `PlacementSet`s (**Tier B/C**) |
| `rnode` | Repair probe scope | Scoped to `pg_candidate_devices(...)` (no cluster-wide scan) | `rnode/src/worker.rs` (**Tier A Done**) |
| `rnode` | Cap'n Proto packed reader limit | `64M` words traversal limit | `rnode/src/codec.rs` (`PACKED_READER_OPTIONS`) |
| `lfsnode` | `InodeId` range per shard | 32-bit (`4.29B` inodes/shard) | `lfsnode` |
| `lfsnode` | `FsShardId` in `LsmMetadataStore` | 24-bit guarded (`16.78M` shards); separate KV prefixes (`fs/lsm_manifests/`, `fs/lsm_wal/`, `fs/wal_manifests/`) | `lfsnode/src/lsm_store.rs`, `log_bridge.rs` (**Tier A Done**) |
| `lfsnode` | `Readdir` reply size | Paginated (`cursor`, `limit`, default `4,096`, `hasMore`, `nextCursor`) | `proto/lfsnode/schema/lfs_rpc.capnp`, `lfsnode`, `client/fs` (**Tier A Done**) |
| `lfsnode` | `ShardEngine` RAM per file | ~760 B/file | ~79M files / 64 GiB, ~325M files / 256 GiB (**Tier B**: LSM compaction + out-of-RAM reads) |
| `lfsnode` | `LsmMetadataStore` compaction | Write-only mirror today (no compaction) | ~1.14M creates/shard before ceiling (**Tier B**) |
| `lfsnode` | `ShardCheckpoint` size | `64M` words traversal limit | ~1.97M files/shard (**Tier B**) |
| `lfsnode` | `DedupeCache` | `4,096` entries/lane (`DEDUPE_CACHE_CAP`) | `lfsnode/src/server.rs`; evicts in < 1.5 s above 2,730 writes/s/lane |
| `snode` | Max lanes per `snode` | 16 lanes (`SO_REUSEPORT` cBPF & AF_XDP) | Single-host RSS / steering limit |
| `shinkansen` | `UNIT_BYTES` | `1 MiB` (`1 << 20`) | `shinkansen/src/config.rs` |
| `shinkansen` | `max_tracked_peers` | `4,096` peers/lane | `shinkansen/src/config.rs` |
| `RDMA` | QPs per lane | `MAX_QPS_PER_LANE = 512` | `snode/src/rdma_lane.rs` |
| `RDMA` | Staging pool | `32 x 256 KiB = 8 MiB` (256 KiB max PUT/APPEND) | `snode/src/rdma_lane.rs` |
| `snode` I/O | `FixedReadPool` | `32 MiB`/lane (`16 MiB`/lane w/ RDMA) | Registered `ReadFixed` buffer pool |
| `snode` I/O | `RLIMIT_MEMLOCK` | ~32 MiB/lane UDP, ~48 MiB/lane AF_XDP | `diskio/src/device.rs` requests up to 64 MiB |
| Clients | `placement_cache` | `16,384`-entry PG-keyed `HashMap` in `SnodeClient` & `AsyncSnodeClient` | `client/snode` (**Tier A Done**) |
| Clients | `SnodeClient` sessions / smalls | Bounded `MAX_CLIENT_SESSIONS = 256`, `max_outstanding_smalls = 256` | `client/snode`, `client/core` (**Tier A Done**) |
| Clients | `SnodeClient` per `(addr, lane)` | `4.82 MiB` eager `TxSlot` + 3 FDs (1 `BatchIoUring` per peer) | `client/snode` (**Tier B**: shared `BatchIoUring`) |
| Clients | `GpuMrPool` default cap | `DEFAULT_POOL_CAP = 256` | `client/gpu-rdma/src/pool.rs` |

## 2. Closed-Form Resource Sizing Formulas

### Per-Drive `snode` RAM

```text
RAM_drive = (C_chunks * B_per_chunk) + RAM_zones + RAM_UM + (RAM_fixed_per_lane * K_lanes)
```

Where:
- `C_chunks = drive_bytes / avg_chunk_bytes`
- `B_per_chunk = 294 B` live & post-reopen (`index` 166 B + 100%-RAM `Mdb::PageCache` 128 B; `recovered_entries` 112 B is now freed after `open_lanes`).
- `RAM_zones + RAM_UM`: small overhead proportional to zone/unit count (a few MiB per drive at 16-64 MiB alloc units).
- `RAM_fixed_per_lane`: `FixedReadPool` (32 MiB UDP or 16 MiB w/ RDMA) + `TAIL_CACHE_CAP` (~16 MiB) + network buffers (~32-48 MiB memlock). For `K = 4` lanes this is roughly `0.32-0.38 GiB` per drive before chunk metadata.

Approximate chunk-index RAM (`C_chunks * 294 B`, excluding fixed per-lane buffers) across drive capacities and average chunk sizes:

| Drive Size | 4 KiB chunks | 64 KiB chunks | 1 MiB chunks | 4 MiB chunks | 64 MiB chunks |
| --- | ---: | ---: | ---: | ---: | ---: |
| 15 TB | 1.00 TiB | 64.5 GiB | 4.03 GiB | 1.01 GiB | 64.5 MiB |
| 60 TB | 4.01 TiB | 258 GiB | 16.1 GiB | 4.03 GiB | 258 MiB |
| 122 TB | 8.15 TiB | 525 GiB | 32.8 GiB | 8.20 GiB | 525 MiB |

At 4 KiB or 64 KiB average chunk sizes on 60-122 TB drives, keeping `Mdb::PageCache` at 100% RAM is infeasible; Tier B adds a bounded LRU `Mdb::PageCache` and disk-backed index/cache so dense QLC drives fit comfortably inside standard server RAM (e.g., 16-64 GiB per 24-drive storage node).

### Control Plane (`cnode`) Sizing (Up to 1,000,000 Drives in One Cluster)

```text
RAM_cnode = (N_drives * B_dev) + (N_nodes * B_node) + (N_kv * B_kv) + RAM_map_cache + RAM_delta_ring + RAM_soft_health
```

Target sizes once `RdmaCaps` is hoisted from `DeviceRecord` to `NodeRecord` and heartbeats move off Raft:
- `B_dev ~= 24 B` wire / `~64 B` in-memory struct -> **~64 MiB** for 1,000,000 drives.
- `B_node ~= 80 B` wire / `~256 B` in-memory struct -> **~10 MiB** for 40,000 nodes.
- `RAM_map_cache`: 1 pre-serialized raw + compressed full map (~27 MB raw + ~10 MB zstd) + per-`PlacementSet` slices (~27 MB) = **~64 MiB**.
- `RAM_delta_ring`: 4,096 recent epoch deltas (~32 B - 4 KiB each) = **~16 MiB**.
- `RAM_soft_health`: off-Raft liveness & coarse `usedBytes` telemetry for 40,000 nodes = **~32 MiB**.
- `cnode` Raft commit rate (current vs. target):
  - **Current (heartbeats on Raft):** `commits_per_s = (N_snode / 2) + S_shards + (2 * W_rnode)` -> saturates ~1,000 commits/s at ~2,000 `snode`s or ~1,000 shards.
  - **Target (off-Raft heartbeats + per-host `lfsnode` leases):** Raft only commits real topology transitions (`Join`, `In/Out/Draining`, `PoolPolicy`, `PlacementSet`) + per-host leases + repair job CAS -> **< 10-50 commits/s even at 1,000,000 drives** (well within a single 3- or 5-node `cnode` Raft cluster on 16-32 core / 64-128 GiB NVMe hosts).

### Per-`lfsnode` RAM

```text
RAM_lfsnode = (N_files * B_file) + RAM_HotCache + RAM_standbys
```

- **Current:** `B_file = 760 B` per live file in `ShardEngine` (~79M files per 64 GiB, ~325M files per 256 GiB, before `HotCache` and standby replicas).
- **Target (Tier B out-of-RAM LSM serving):** `RAM_lfsnode` is bounded by working-set cache (`HotCache` + LSM block/Bloom cache), decoupling total file count from RAM so metadata scales to trillions of files across horizontally sharded `lfsnode` nodes.

### Single-Drive Rebuild MTTR, Concurrent Rebuilds & `rnode` Fleet Sizing (Little's Law)

Assume per-drive rebuild rate `R_rebuild` (throttled below drive/NIC peak to protect foreground traffic):

```text
MTTR_sec = drive_bytes / R_rebuild
lambda_failures_per_sec = (N_drives * AFR) / (365.25 * 86400)
E[concurrent_rebuilds] = lambda_failures_per_sec * MTTR_sec
rnode_nodes_needed = ceil((E[concurrent_rebuilds] * 2.0 * R_rebuild) / NIC_rebuild_budget_per_rnode)
```

Example at `AFR = 1%` to `2%` and `R_rebuild = 250 MB/s` vs `1.0 GB/s`:

| Drive Size | `R_rebuild` | MTTR | Concurrent @ 1,000 drives | Concurrent @ 20,352 drives (1 EB) | Concurrent @ 203,520 drives (10 EB) | Concurrent @ 1,000,000 drives |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 60 TB | 250 MB/s | 66.7 h | 0.08 - 0.15 | 1.55 - 3.10 | 15.5 - 31.0 | 76.1 - 152 |
| 60 TB | 1.0 GB/s | 16.7 h | 0.02 - 0.04 | 0.39 - 0.77 | 3.87 - 7.74 | 19.0 - 38.0 |
| 122 TB | 250 MB/s | 135.6 h | 0.15 - 3.10 | 3.15 - 6.30 | 31.5 - 63.0 | 155 - 309 |
| 122 TB | 1.0 GB/s | 33.9 h | 0.04 - 0.08 | 0.79 - 1.57 | 7.87 - 15.7 | 38.7 - 77.4 |

At 1,000,000 drives (2% AFR, 60 TB avg, 1 GB/s rebuild), ~38 drives rebuild simultaneously (~38 GB/s aggregate repair bandwidth, ~76 GB/s with 2x peak headroom) -> easily served by **8-16 stateless `rnode` workers** (at 10-25 GB/s repair budget per 400 GbE `rnode`), each assigned a disjoint slice of `PlacementSet`s.

### CopySet / `PlacementSet` Durability Math (Why Flat 1M-Drive Declustering Fails)

With EC(8, 2) (width `W = 10`, tolerates `m = 2` losses per stripe) scattered randomly across a flat pool of `N` drives, there are `C(N, 3)` triple-drive combinations. At `N = 1,000,000`, `C(N, 3) ~= 1.67e17`, and ~27-55 drives fail per day (~1 every 26 minutes). If stripes span the entire cluster uniformly, almost every overlapping triple-drive failure hits at least one stripe.

Partitioning the **same single cluster** into `N_sets` bounded `PlacementSet`s of `1,000 - 4,000` drives each (e.g., `N_sets = 500` sets of `2,000` drives across 20 racks):
- Each stripe/PG is placed strictly within **one** `PlacementSet` (still under one `ClusterMap`, one `PoolId`, one namespace, zero multi-cluster code).
- A triple-drive failure only causes data loss if all 3 drives fall in the *same* `PlacementSet`, reducing correlated stripe-loss probability by approximately `N_sets^2` (`~250,000x` for 500 sets) compared to flat declustering.
- Placement evaluation drops from `O(1,000,000)` flat hashes (~10-25 ms) to 4 tiny capacity-weighted HRW steps (`500 sets + 20 racks + 8 nodes + 24 drives ~= 552` hashes, a few microseconds).

## 3. Global State Management at 100k - 1M Drives

Managing global cluster state inside **one** cluster at 1,000,000 drives requires four explicit mechanisms (all inside `cnode`, `proto/cnode`, and `client/*` without multi-cluster federation):

1. **Epoch-Cached Serialization & Bounded Delta Ring:**
   - Never re-serialize `ClusterMap` from scratch on every `OP_GET_MAP`. Cache the encoded bytes per `map_epoch` (raw + compressed) and maintain a bounded ring of epoch deltas `[epoch - K .. epoch]`.
   - When a drive changes state (`In -> Out`), `OP_GET_MAP(since_epoch)` returns a ~32 B delta instead of a 27+ MB full map.
   - Only durable topology changes bump `map_epoch`; ephemeral heartbeats and `usedBytes` telemetry never trigger map broadcasts.
2. **Partial Iteration & Pagination Across All Global RPCs:**
   - Every list/scan RPC must carry `(cursor, limit)` and return `(items, has_more, next_cursor)` so no reply ever exceeds `UNIT_BYTES` or stalls the reactor:
     - `Readdir` (**Done** in Tier A)
     - `OP_LIST_POOL_CHUNKS` (**Done** in N9)
     - `OP_KV_LIST` and `OP_LEASE_LIST` (**Tier B**)
     - `OP_GET_MAP` / `OP_GET_MAP_SUMMARY` / `OP_GET_PLACEMENT_SET` (**Tier B/C**)
     - Repair job listing & node/device listing (**Tier B**)
3. **Partial Client-Side Topology Caching:**
   - Clients fetch the lightweight cluster summary (pools + `PlacementSet` directory, a few tens of KiB) and lazily fetch/cache only the `PlacementSet` slices they touch (bounded LRU), applying `since_epoch` deltas in place.
   - A GPU worker touching 50 storage nodes holds only those `PlacementSet`s in RAM rather than all 1,000,000 drives.
4. **Chunked Raft Snapshots & Internal KV/Lease Sharding:**
   - Stream `MsgSnapshot` in <= 512 KiB chunks over `shinkansen` instead of fitting snapshots into one `UNIT_BYTES = 1 MiB` message.
   - If KV/lease volume ever exceeds one Raft group (e.g., millions of metadata shards), shard the KV/lease keyspace internally across `K` Raft groups behind the same `cnode` router/API -- still one cluster, one client library, zero multi-cluster glue.

## 4. Media Grades, Endurance & Durability Modes

| Media Class | Typical Size | Endurance | Device Class / Mode | Key Characteristics & Role |
| --- | --- | --- | --- | --- |
| Consumer non-PLP NVMe (TLC) | 2-4 TB | 0.3-0.6 DWPD | `DeviceClass::Nvme` | Measured 4-lane NVMe `durable` 0.73 GB/s vs `delayed` 3.05 GB/s (4.2x gap due to flash commit on `RWF_DSYNC`). Dev/lab or UPS-backed clusters only. |
| Enterprise PLP NVMe (TLC) | 3.84-30.72 TB | 1-3 DWPD | `DeviceClass::Nvme` | Capacitor-backed DRAM cache closes the `durable` vs `delayed` gap (~10-30 us flush). Primary hot/metadata/general-purpose tier. |
| Enterprise PLP QLC NVMe | 60-122 TB | 0.1-0.3 DWPD | `DeviceClass::Nvme` | High-density flash for 1-50 EB footprints. Requires sequential `ZoneKind::Packed` appends and large EC stripes (>= 4-64 MiB) to minimize write amplification. |
| SLC / Optane / Write-Cache Tier | 0.4-3.2 TB | 10-60 DWPD | `DeviceClass::Nvme` | Absorbs WAL and small `durable` random writes; drains cold sealed stripes sequentially to QLC, CMR, or HM-SMR tiers. |
| CMR HDD | 20-30 TB | High (mechanical) | `DeviceClass::CmrHdd` | ~250 MB/s sequential, `SharedHddFs` (1 default shard/drive). Cold bulk capacity with sequential appends. |
| HM-SMR HDD | 28-36+ TB | High (mechanical) | `DeviceClass::HmSmr` | Host-managed zoned HDD, `BLKRESETZONE`, 256 MiB append-only zones (1 default shard/drive). Lowest $/TB for cold archival tiers. |

### Heterogeneous Neo-Cloud Fleets (Mixed Drive Sizes & Media Classes)

A single neo-cloud cluster commonly mixes 3.84 TB / 7.68 TB / 15.36 TB / 30.72 TB TLC NVMe, 61.44 TB / 122.88 TB QLC NVMe, and 24-36 TB CMR/HM-SMR HDDs:
- **Mixed capacities within a pool:** Capacity-weighted hierarchical HRW weights each drive by `capacity_bytes` (and each node/rack/`PlacementSet` by the sum of its eligible drives' `capacity_bytes`), balancing utilization proportionally across heterogeneous sizes automatically.
- **Mixed performance/endurance across pools:** Because a 122 TB QLC drive has ~1/10th the random-write IOPS/TB of a 7.68 TB TLC drive, tag `DriveCaps` with media tier / PLP / endurance attributes, group compatible IOPS-per-TB tiers into pools, and use single-cluster write-cache tiering (WAL + small `durable` writes on PLP-TLC/SLC -> sequential sealed EC stripes drained to QLC / HDD).

### Durability & UPS Modes

- **No-UPS (`FlushPolicy::Durable`)**: Every write group-commits through `data_fsync -> meta_sync` before acknowledging. Required on hardware without battery-backed power loss protection or when single-drive power-loss durability is mandatory. On consumer non-PLP NVMe, this incurs the ~4.2x flash-commit penalty measured above (0.73 GB/s vs 3.05 GB/s).
- **UPS / Battery-backed racks (`FlushPolicy::Delayed`)**: When racks have redundant UPS/BBU power, `W >= 2` cross-domain replication, and orchestrated graceful shutdown on power event, `FlushPolicy::Delayed` (default `max_ms: 50`) recovers the full ~4.2x write throughput on non-PLP drives while relying on cross-domain copies for individual node power loss.
- **Enterprise PLP NVMe**: Runs `FlushPolicy::Durable` at near-`delayed` throughput because capacitor-backed write cache absorbs the flush commit in ~10-30 us.

## 5. Reference Deployment Tiers (Small -> 1 EB -> 10 EB -> 1M-Drive Neo-Cloud)

| Tier | Usable Capacity | Raw Capacity (EC 8,2) | Storage Nodes / Drives | `cnode` / `rnode` / `lfsnode` Sizing (Target) | Est. NIC-Capped Read | Est. Delayed Write |
| --- | ---: | ---: | --- | --- | ---: | ---: |
| Small | 50 TB | ~62.5 TB (or 3x rep) | 4 nodes / 16-32 drives | 3 `cnode` (4c/8G), 1 `rnode`, 2 `lfsnode` | ~20-40 GB/s | ~10-20 GB/s |
| Medium | 1-10 PB | 1.25-12.5 PB | 16-64 nodes / 384-1,536 drives | 3 `cnode` (8c/16G), 2 `rnode`, 4-8 `lfsnode` | 0.4-3 TB/s | 0.3-2 TB/s |
| Large | 100 PB | 125 PB | ~200 nodes / ~4,800 drives | 5 `cnode` (16c/32G), 2-4 `rnode`, 8-32 `lfsnode` | ~9 TB/s | ~7 TB/s |
| **1 EB usable** | 1 EB | 1.25 EB | 848 nodes x 24 x 61.44 TB = **20,352 drives** | 5 `cnode` (16c/64G), 4 `rnode`, 16-128 `lfsnode` | **39 TB/s** | **31 TB/s** |
| **10 EB usable** | 10 EB | 12.5 EB | 8,480 nodes x 24 x 61.44 TB = **203,520 drives** | 5 `cnode` (32c/128G), 8 `rnode`, 64-512 `lfsnode` | **390 TB/s** | **312 TB/s** |
| **1M-Drive Neo-Cloud** | ~10-40 EB (mixed) | ~12.5-50 EB (mixed) | ~40,000 nodes / **1,000,000 drives** (mixed sizes/tiers) | 5 `cnode` (32c/128G, off-Raft health + internal KV shards if needed), 16 `rnode` (by `PlacementSet`), 128-2,048 `lfsnode` | **~1.5+ PB/s** | **~1.2+ PB/s** |

### Workload Shapes at 1 EB and 10 EB

| Workload | Avg Object Size | Files / Chunks @ 1 EB | Files / Chunks @ 10 EB | Primary Bottleneck |
| --- | ---: | ---: | ---: | --- |
| **Workload A (AI / checkpoints)** | 64 MiB | ~16B | ~160B | Network/NIC bandwidth, EC stripe width, `cnode` map delta sync |
| **Workload B (small files)** | 64 KiB | ~16T | ~160T | `snode` bounded `Mdb` cache, `lfsnode` LSM compaction + out-of-RAM reads, shard count |

### Which Limits Still Break at 1 EB / 10 EB / 1M Drives (Post-Tier-A)

| Limit | Status | Breaks at 1 EB? | Breaks at 1M Drives? | Why / Threshold |
| --- | --- | --- | --- | --- |
| `snode-fsck` `shard_meta_len` | **Fixed (Tier A)** | No | No | Adaptive `(total_bytes / 200) / shards` clamped `[8 MiB, 1 GiB]` |
| Post-reopen `recovered_entries` leak | **Fixed (Tier A)** | No | No | Freed after `open_lanes` (-28% RAM) |
| `Mdb` empty-leaf leak on delete | **Fixed (Tier A)** | No | No | Reclaimed via CoW `retire_page` + root collapse |
| `64 KiB + 16 B` EC shard zone spillover | **Fixed (Tier A)** | No | No | `PACKED_THRESHOLD_BYTES = 128 KiB` |
| `rnode` cluster-wide repair probes | **Fixed (Tier A)** | No | No | Scoped to `pg_candidate_devices(...)` |
| `lfsnode` `Readdir` 1 MiB cap | **Fixed (Tier A)** | No | No | Paginated (`cursor`, `limit`, `hasMore`, `nextCursor`) |
| `placement` `rank_candidates` $O(M^2)$ | **Fixed (Tier A)** | No | No | Single linear $O(N)$ pass (still needs `PlacementSet` tree at 1M drives) |
| Client 16-entry chunk placement cache | **Fixed (Tier A)** | No | No | 16,384-entry PG-keyed `HashMap` + bounded 256 sessions |
| `cnode` `OP_GET_MAP` / `OP_KV_LIST` / `MsgSnapshot` (`1 MiB` cap) | **Open (Tier B)** | **Yes** | **Yes** | Hard cap ~8,016 drives (RDMA) or ~14,048 (no-RDMA); no epoch cache or `since_epoch` delta |
| `cnode` heartbeats & `usedBytes` on Raft | **Open (Tier B/C)** | **Yes** | **Yes** | Saturates single Raft leader (~1,000 commits/s) at ~2,000 `snode`s |
| `DEFAULT_PG_COUNT = 1024` + flat HRW | **Open (Tier B/C)** | **Yes** | **Yes** | Needs per-pool `pg_count` (Tier B) + hierarchical `PlacementSet`s for CopySet safety & $O(\log N)$ placement (Tier C) |
| `lfsnode` `LsmMetadataStore` (no compaction) & `ShardCheckpoint` (`64M` words) | **Open (Tier B)** | **Yes** | **Yes** | Hits ~1.14M creates/shard and ~1.97M files/shard; ~760 B/file RAM |
| `snode` 100%-RAM `Mdb::PageCache` & `Packed` reopen conversion | **Open (Tier B)** | Yes (Workload B) | Yes (Workload B + SMR) | 122 TB @ 64 KiB needs ~525 GiB RAM; `recovery.rs` converts `Packed` to `FreeExtent` |
| `SnodeClient` 1 `BatchIoUring` per `(addr, lane)` | **Open (Tier B)** | Tight | **Yes** | 4.82 MiB + 3 FDs per peer session |
| `shinkansen` `max_tracked_peers = 4,096` / `RDMA` 512 QPs/lane | **Open (Tier B)** | Likely | **Yes** | Exceeded under large GPU-worker fan-out |
| `lfsnode` `DedupeCache` (`4,096`/lane) & `FsShardId` (24-bit) | **Open (Tier B/C)** | Marginal | Yes (Workload B) | Evicts in < 1.5 s above 2,730 w/s/lane; widen `FsShardId` for > 16.78M shards |

## 6. Production-Scale Burn-Down Roadmap

### Tier A: Quick Wins -- **DONE**

All 10 Tier A ceilings are landed and verified under Bazel (`//...` + `//:e2e`):
- [x] **A1:** Drop `ShardHandle::recovered_entries` after `open_lanes` (-28% / -112 B/chunk post-reopen RAM).
- [x] **A2:** Adaptive `shard_meta_len` sizing in `snode-fsck` (`--meta-mib 0` auto `(total_bytes / 200) / shard_count`, clamped `[8 MiB, 1 GiB]`).
- [x] **A3:** `Mdb::delete_from` empty-leaf reclamation + root internal collapse via CoW-safe `retire_page`.
- [x] **A4:** Raise `PACKED_THRESHOLD_BYTES` to `128 KiB` so `64 KiB + 16 B` `MZEC` shards stay in `ZoneKind::Packed`.
- [x] **A5:** Scope `rnode` repair probes (`execute_ec` & `execute_replicate`) to `pg_candidate_devices(...)`.
- [x] **A6:** Paginate `lfsnode` `Readdir` RPC (`cursor`, `limit`, `hasMore`, `nextCursor`, default `4,096`).
- [x] **A7:** Guard 24-bit `shard_id` in `LsmMetadataStore` and split KV prefixes (`fs/lsm_manifests/`, `fs/lsm_wal/`, `fs/wal_manifests/`).
- [x] **A8:** 16,384-entry PG-keyed placement cache in `SnodeClient` and `AsyncSnodeClient`.
- [x] **A9:** Bound `SnodeClient::sessions` (`MAX_CLIENT_SESSIONS = 256`) and raise `max_outstanding_smalls` to `256`.
- [x] **A10:** Fix `blocks/placement::rank_candidates` $O(M^2)$ inner restart to a single linear $O(N)$ pass.

### Tier B: 100 PB - 1 EB Single-Cluster Unlocks (Next)

- **B1 -- `cnode` Global State Scaling (Epoch Cache, Delta Map, Pagination, Chunked Snapshots):**
  - Pre-serialize and cache `ClusterMap` per `map_epoch` + bounded delta ring for `OP_GET_MAP(since_epoch)`.
  - Paginate `OP_KV_LIST` and `OP_LEASE_LIST` with `(cursor, limit, has_more, next_cursor)`.
  - Stream `OP_GET_MAP` (full sync) and Raft `MsgSnapshot` past `UNIT_BYTES = 1 MiB` in chunks so `cnode` cleanly passes 8k / 20k / 200k+ drives.
  - Hoist `RdmaCaps` from `DeviceRecord` to `NodeRecord` (cuts per-drive map size to ~24 B).
- **B2 -- `lfsnode` Out-of-RAM LSM Compaction, Read Path & Batched Leases:**
  - Wire `LogWriter::set_epoch` into `ShardEngine::set_lease_epoch`.
  - Add background LSM compaction + out-of-RAM lookup/readdir fallback in `LsmShard` / `LsmMetadataStore` (removes 1.14M create ceiling and 760 B/file RAM requirement).
  - Add chunked/incremental `ShardCheckpoint` or LSM-backed recovery (removes `64M`-word ~1.97M files/shard cap) and size-based shard split.
  - Batch/coalesce `lfsnode` lease renewals per host (eliminates 2 Raft writes/shard/2s).
- **B3 -- `snode` Per-Pool `pg_count`, Bounded `Mdb::PageCache` & `ZoneKind::Packed` Reopen:**
  - Derive per-pool `pg_count` from `ClusterMap` instead of hardcoded `DEFAULT_PG_COUNT = 1024`.
  - Bound `Mdb::PageCache` with LRU eviction (eliminates 100%-RAM chunk index on 60-122 TB drives).
  - Preserve `ZoneKind::Packed` on reopen in `recovery.rs` (eliminates ~4.5 GiB bitmap allocation on 122 TB and preserves HM-SMR append-only zones + `gc_candidate`).
  - Support multi-drive `snode` (1 daemon per host managing all local drives).
- **B4 -- Client & Transport Concurrency:**
  - Share a single `BatchIoUring` across peers in `SnodeClient` / `AsyncSnodeClient` (eliminates 4.82 MiB + 3 FDs per peer).
  - Make `shinkansen` `max_tracked_peers` and `RdmaLane` QP/staging limits scalable + LRU-recycled for 1,000-50,000 GPU workers.

### Tier C: 1,000,000-Drive Heterogeneous Single-Cluster Unlocks (No Multi-Cluster Code)

- **C1 -- Hierarchical `PlacementSet` (CopySets) & Partial Topology Caching:**
  - Add `PlacementSet` (~1,000-4,000 drives) inside `ClusterMap` with 4-level capacity-weighted hierarchical HRW (`PlacementSet -> Rack -> Node -> Drive`) for $O(\log N)$ placement and $N_{\text{sets}}^2$ CopySet durability.
  - Add `OP_GET_MAP_SUMMARY` + lazy per-`PlacementSet` fetch and LRU client caching; shard `rnode` repair queues by `PlacementSet`.
- **C2 -- Off-Raft Liveness & Telemetry + Internal KV/Lease Sharding:**
  - Move `snode` heartbeats and `usedBytes` telemetry off Raft into soft-state/in-memory health tracking (Raft only commits actual `Up <-> Down` / `In <-> Out` transitions).
  - Internally partition `cnode` KV/lease keyspace across `K` Raft groups behind one `cnode` API if needed (still one cluster, zero multi-cluster glue).
- **C3 -- Heterogeneous Neo-Cloud Tiering & Write-Cache Placement:**
  - Tag `DriveCaps` with media tier / PLP / endurance / IOPS weight; route WAL and small `durable` writes to SLC/Optane/PLP-TLC pools and drain sealed EC stripes sequentially to QLC, CMR HDD, and HM-SMR HDD pools.
  - Automated failure-domain-aware rebuild throttling sized from Little's Law concurrent rebuild targets.
  - Widen `FsShardId` beyond 24 bits if multi-trillion-file namespaces exceed 16.78M shards.
