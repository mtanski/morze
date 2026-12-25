# Platform Scaling Limits & Sizing Guide

> Status: Work in Progress (WIP) -- actively updated as scaling limits are burned down toward single-cluster production scale (up to 1,000,000+ heterogeneous drives without multi-cluster code).

This document records the current hard and practical scaling limits of the morze platform at `HEAD`, closed-form resource sizing formulas (storage, control plane, metadata, and repair), EC/LRC rebuildability and online graduation rules, stale/partial-view forward progress, per-host local management and 2.5% outage-spike recovery math, media endurance and durability modes, reference deployment tiers from 50 TB to 1,000,000 heterogeneous neo-cloud drives, and the prioritized burn-down roadmap.

All constants cited below match the current source tree. Measured throughput figures come from [perf.md](perf.md).

## 1. At a Glance: Current Ceilings

| Subsystem | Metric / Knob | Current Ceiling / Value | Source / Notes |
| --- | --- | --- | --- |
| Drive / MZEX | Max addressable drive capacity | `UnitId: u32 * alloc_unit_bytes` (72 PB @ 16 MiB, 288 PB @ 64 MiB) | `diskio/src/unit_manager.rs` |
| Drive / MZEX | `snode-fsck` `shard_meta_len` | Auto-sized `(total_bytes / 200) / shard_count`, clamped `[8 MiB, 1 GiB]` | `snode/src/bin/snode-fsck.rs` (`--meta-mib 0` auto; **Tier A Done**) |
| Drive / MZEX | `PACKED_THRESHOLD_BYTES` | `128 KiB` (64 KiB + 16 B `MZEC` shards stay in `ZoneKind::Packed`) | `diskio/src/sharded_extent/mod.rs` (**Tier A Done**) |
| Drive / MZEX | `ZoneKind::Packed` reopen | Preserved on reopen (`bitmap: None`, live `cursor_blocks`/`live_blocks`, GC intact) | `diskio/src/sharded_extent/recovery.rs` (**Tier B Done**) |
| Drive / MZEX | Per-lane tail cache | `4,096` entries (~16 MiB @ 4 KiB), fixed-slot CLOCK second-chance | `diskio/src/sharded_extent/mod.rs` (`TAIL_CACHE_CAP`) |
| `snode` RAM | Per-chunk RAM (live & post-reopen) | ~166 B `index` + bounded S3-FIFO `Mdb::PageCache` (`set_mdb_max_cached_pages`) | `recovered_entries` dropped (Tier A); scan-resistant S3-FIFO (**Tier B Done**) |
| `blocks/mdb` | Page size / max key / max leaf entry | `PAGE_SIZE = 4096 B`, `MAX_KEY_LEN = 512 B`, `MAX_LEAF_ENTRY_BYTES = 2036 B` | `blocks/mdb/src/lib.rs`, `blocks/mdb/src/page.rs` (`PAGE_BODY_CAPACITY / 2`) |
| `blocks/mdb` | Empty-leaf reclamation & root collapse | Active (CoW-safe `retire_page` / `deferred_reclaim`) | `blocks/mdb/src/lib.rs` (**Tier A Done**) |
| `blocks/mdb` | Bounded clean page cache | Scan-resistant S3-FIFO (`FxHashMap`, 2-bit freq, `GhostQueue`, dirty + root pinned) | `blocks/mdb/src/{cache,lib}.rs`, `diskio` (**Tier B Done**) |
| `blocks/mdb` | Max extents per chunk | 166 v2 extents or 498 v1 units per chunk | Bounded by `MAX_LEAF_ENTRY_BYTES` |
| `blocks/mdb` | Metadata headroom floor | 90% (`META_HEADROOM_NUM / DEN = 9 / 10`) | `diskio/src/sharded_extent/mod.rs` |
| `blocks/mdb` | WAL ring length (`wal_len`) | Clamped `[16 KiB, 4 MiB]` (`(shard_meta_len / 4)` aligned to 4 KiB) | `diskio/src/sharded_extent/mod.rs` (`shard_wal_len`) |
| `blocks/ec` | Field / parity / framing / shard cap | GF(2^8), `k + m <= 255`, 16 B `MZEC` header, `MAX_EC_SHARD_BYTES = 64 MiB` | `blocks/ec/src/stripe.rs` (wide LRC like 150+10+4 fits GF(2^8)) |
| `blocks/log` | Default max segment size & epoch sync | `64 MiB`; `LogWriter::set_epoch` wired into `ShardEngine::set_lease_epoch` | `blocks/log/src/{model,writer}.rs` (**Tier B Done**) |
| `cnode` | `OP_GET_MAP` | Epoch-cached bytes + `since_epoch` `Unchanged` / 256-epoch `Deltas` + `<= 512 KiB` chunked full sync past `1 MiB` | `cnode/src/node.rs`, `client/cnode/src/lib.rs` (tested at 20,000 drives; **Tier B Done**) |
| `cnode` | `OP_KV_LIST` & `OP_LEASE_LIST` | Cursor + `limit` (default `1,024`) + `512 KiB` byte budget pagination | `proto/cnode`, `cnode/src/node.rs`, `client/cnode` (**Tier B Done**) |
| `cnode` | Raft `MsgSnapshot` transfer | Chunked via `OP_RAFT_SNAP_CHUNK` (`<= 512 KiB`/chunk) past `UNIT_BYTES = 1 MiB` | `cnode/src/node.rs` (tested >1.5 MiB out-of-order reassembly; **Tier B Done**) |
| `cnode` | Cap'n Proto packed reader limit | `PACKED_READER_OPTIONS = 32 MiB` (traversal limit `64M` words) | `proto/cnode/src/capnp_codec.rs` |
| `cnode` | Snapshot interval / max lease | `SNAPSHOT_INTERVAL = 2,048`, `MAX_LEASE_MS = 60 s` | `cnode/src/node.rs` |
| `placement` | `rank_candidates` & pool feasibility | Single linear $O(N)$ pass; `assess_pool_feasibility` checks unplaceable / non-rebuildable / 2.5% spike | `blocks/placement`, `proto/cnode/src/placement.rs`, `morze-ctl` (**Tier A/B Done**) |
| `snode` PG | Per-pool `pg_count` | Derived from `ClusterMap` (`PoolPgTable` / `SharedPoolPgTable`, fallback `1024`) | `snode/src/{cluster_caps,extent_fs,main}.rs` (**Tier B Done**) |
| `rnode` | Repair probe scope | Scoped to `pg_candidate_devices(...)` (no cluster-wide scan) | `rnode/src/worker.rs` (**Tier A Done**) |
| `rnode` | Cap'n Proto packed reader limit | `64M` words traversal limit | `rnode/src/codec.rs` (`PACKED_READER_OPTIONS`) |
| `lfsnode` | `InodeId` range per shard | 32-bit (`4.29B` inodes/shard) | `lfsnode` |
| `lfsnode` | `FsShardId` in `LsmMetadataStore` | 24-bit guarded (`16.78M` shards); separate KV prefixes (`fs/lsm_manifests/`, `fs/lsm_wal/`, `fs/wal_manifests/`) | `lfsnode/src/lsm_store.rs`, `log_bridge.rs` (**Tier A Done**) |
| `lfsnode` | `Readdir` reply size | Paginated (`cursor`, `limit`, default `4,096`, `hasMore`, `nextCursor`) | `proto/lfsnode`, `lfsnode`, `client/fs` (**Tier A Done**) |
| `lfsnode` | `LsmMetadataStore` compaction & out-of-RAM | Wired in `LfsServer`: `open_with_wal`, legacy KV key fallback, `*_with_store` fault-in, `max_cached_inodes` (default `1,000,000`), `rtrb` background compaction, mirror error fencing | `blocks/lsm/src/cache.rs`, `lfsnode/src/{lsm_store,lsm_shard,server}.rs` (**Tier B Done**) |
| `lfsnode` | `DedupeCache` & lease renewals | `DEDUPE_CACHE_CAP = 65,536`/lane; `DEFAULT_LEASE_TTL_MS = 30 s` renewed at TTL/3 with jitter | `lfsnode/src/server.rs` (**Tier B Done**) |
| `snode` | Max lanes per `snode` | 16 lanes (`SO_REUSEPORT` cBPF & AF_XDP) | Single-host RSS / steering limit |
| `shinkansen` | `UNIT_BYTES` / `max_tracked_peers` | `1 MiB` (`1 << 20`); `max_tracked_peers = 16,384` peers/lane (amortized O(1) CLOCK eviction) | `shinkansen/src/config.rs`, `dispatch.rs` (**Tier B Done**) |
| `shinkansen` | Server restart session isolation | Per-boot randomized `next_session_id` preserving `SO_REUSEPORT` lane modulo | `shinkansen/src/client/session/{mod,handshake}.rs` (**Tier B Done**) |
| `RDMA` | QPs per lane & staging pool | Configurable `max_qps` (default `512`) with amortized O(1) idle QP CLOCK eviction; configurable `staging_slot_size` | `snode/src/rdma_lane.rs` (**Tier B Done**) |
| `snode` I/O | `FixedReadPool` / `RLIMIT_MEMLOCK` | `32 MiB`/lane (`16 MiB`/lane w/ RDMA); ~32 MiB/lane UDP, ~48 MiB/lane AF_XDP | `diskio/src/device.rs` requests up to 64 MiB |
| Clients | `placement_cache` & sessions | `16,384`-entry PG-keyed CLOCK cache; `MAX_CLIENT_SESSIONS = 4,096` CLOCK sessions over 1 shared `MuxBearer<BatchIoUring>` | `client/snode`, `client/core`, `shinkansen/src/bearer/mux.rs` (**Tier A/B Done**) |
| Clients | `GpuMrPool` default cap | `DEFAULT_POOL_CAP = 256`, CLOCK second-chance eviction | `client/gpu-rdma/src/pool.rs` |

## 2. Closed-Form Resource Sizing Formulas

### Per-Drive `snode` RAM

```text
RAM_drive = (C_chunks * B_index) + (P_cached_pages * 4096) + RAM_zones + RAM_UM + (RAM_fixed_per_lane * K_lanes)
```

Where:
- `C_chunks = drive_bytes / avg_chunk_bytes`
- `B_index = 166 B` live `LaneExtentStore::index` entry (`recovered_entries` 112 B is freed after `open_lanes`).
- `P_cached_pages * 4096`: bounded by `LaneExtentStore::set_mdb_max_cached_pages` (Tier B). Without a cap, all B+Tree pages stay cached (~128 B/chunk, total ~294 B/chunk). With a cap (e.g., 65,536 pages = 256 MiB/shard), `Mdb` RAM is strictly bounded regardless of drive size.
- `RAM_zones + RAM_UM`: small overhead (a few MiB per drive at 16-64 MiB alloc units; `ZoneKind::Packed` allocates zero `FreeExtent` bitmap even across reopen after Tier B).
- `RAM_fixed_per_lane`: `FixedReadPool` (32 MiB UDP or 16 MiB w/ RDMA) + `TAIL_CACHE_CAP` (~16 MiB) + network buffers (~32-48 MiB memlock). For `K = 4` lanes this is roughly `0.32-0.38 GiB` per drive before chunk metadata.

Approximate unbounded chunk-index RAM (`C_chunks * 294 B`, excluding fixed per-lane buffers) across drive capacities and average chunk sizes:

| Drive Size | 4 KiB chunks | 64 KiB chunks | 1 MiB chunks | 4 MiB chunks | 64 MiB chunks |
| --- | ---: | ---: | ---: | ---: | ---: |
| 15 TB | 1.00 TiB | 64.5 GiB | 4.03 GiB | 1.01 GiB | 64.5 MiB |
| 60 TB | 4.01 TiB | 258 GiB | 16.1 GiB | 4.03 GiB | 258 MiB |
| 122 TB | 8.15 TiB | 525 GiB | 32.8 GiB | 8.20 GiB | 525 MiB |

With bounded `Mdb::PageCache` (Tier B), B+Tree page RAM drops to the configured cap; for 64 KiB / 4 KiB chunks on 60-122 TB drives, also bounding `LaneExtentStore::index` (or packing cold small files into larger extent packs / super-blocks) keeps per-drive RAM under 1-4 GiB.

### Control Plane (`cnode`) Sizing (Up to 1,000,000 Drives in One Cluster)

```text
RAM_cnode = (N_drives * B_dev) + (N_nodes * B_node) + (N_kv * B_kv) + RAM_map_cache + RAM_delta_ring + RAM_soft_health
```

Target sizes once `RdmaCaps` is hoisted from `DeviceRecord` to `NodeRecord` and heartbeats move off Raft (Tier C):
- `B_dev ~= 24 B` wire / `~64 B` in-memory struct -> **~64 MiB** for 1,000,000 drives.
- `B_node ~= 80 B` wire / `~256 B` in-memory struct -> **~10 MiB** for 40,000 nodes.
- `RAM_map_cache`: 1 epoch-cached full map (~27 MB raw + ~10 MB compressed) + per-`PlacementSet` slices (~27 MB) = **~64 MiB**.
- `RAM_delta_ring`: 256-4,096 recent epoch deltas (~32 B - 4 KiB each) = **~16 MiB**.
- `RAM_soft_health`: off-Raft liveness & coarse `usedBytes` telemetry for 40,000 hosts = **~32 MiB**.
- `cnode` Raft commit rate (current vs. Tier C target):
  - **Current (heartbeats on Raft):** `commits_per_s = (N_snode / 2) + (S_shards / 10) + (2 * W_rnode)` (Tier B reduced `lfsnode` shard lease churn 5x via 30 s TTL renewed at TTL/3 with jitter).
  - **Target (per-host `mnode` + off-Raft heartbeats + per-host `lfsnode` leases):** Raft only commits real topology transitions (`Join`, `In/Out/Draining`, `PoolPolicy`, `PlacementSet`) + per-host leases + repair job CAS -> **< 10-50 commits/s even at 1,000,000 drives** (well within a single 5-node `cnode` Raft cluster on 32-core / 128 GiB NVMe hosts).

### Per-`lfsnode` RAM

```text
RAM_lfsnode = (min(N_files, max_cached_inodes) * 760 B) + RAM_HotCache + RAM_lsm_block_cache + RAM_standbys
```

- With Tier B `LsmShard::set_max_cached_inodes` + `LsmMetadataStore` auto-compaction + `open_from_lsm`, total file count is decoupled from RAM: cold clean inodes/dirents are evicted to compacted `snode`-backed SSTs and faulted back on demand.

### Single-Drive Rebuild MTTR, Concurrent Rebuilds & `rnode` Fleet Sizing (Little's Law)

```text
MTTR_sec = drive_bytes / R_rebuild
lambda_failures_per_sec = (N_drives * AFR) / (365.25 * 86400)
E[concurrent_rebuilds] = lambda_failures_per_sec * MTTR_sec
rnode_nodes_needed = ceil((E[concurrent_rebuilds] * 2.0 * R_rebuild) / NIC_rebuild_budget_per_rnode)
```

Steady-state example at `AFR = 1%` to `2%` and `R_rebuild = 250 MB/s` vs `1.0 GB/s`:

| Drive Size | `R_rebuild` | MTTR | Concurrent @ 1,000 drives | Concurrent @ 20,352 drives (1 EB) | Concurrent @ 203,520 drives (10 EB) | Concurrent @ 1,000,000 drives |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 60 TB | 250 MB/s | 66.7 h | 0.08 - 0.15 | 1.55 - 3.10 | 15.5 - 31.0 | 76.1 - 152 |
| 60 TB | 1.0 GB/s | 16.7 h | 0.02 - 0.04 | 0.39 - 0.77 | 3.87 - 7.74 | 19.0 - 38.0 |
| 122 TB | 250 MB/s | 135.6 h | 0.15 - 0.31 | 3.15 - 6.30 | 31.5 - 63.0 | 155 - 309 |
| 122 TB | 1.0 GB/s | 33.9 h | 0.04 - 0.08 | 0.79 - 1.57 | 7.87 - 15.7 | 38.7 - 77.4 |

### CopySet / `PlacementSet` Durability Math (Why Flat 1M-Drive Declustering Fails)

With EC(8, 2) (`W = 10`, tolerates `m = 2`) scattered randomly across a flat pool of `N = 1,000,000` drives, `C(N, 3) ~= 1.67e17`, and ~27-55 drives fail per day (~1 every 26 minutes). If stripes span the entire cluster uniformly, almost every overlapping triple-drive failure hits at least one stripe.

Partitioning the **same single cluster** into `N_sets` bounded `PlacementSet`s of `1,000 - 4,000` drives each (e.g., `N_sets = 500` sets of `2,000` drives across 20-40 racks):
- Each stripe/PG is placed strictly within **one** `PlacementSet` (under one `ClusterMap`, one `PoolId`, one namespace, zero multi-cluster code).
- A triple-drive failure only causes data loss if all 3 drives fall in the *same* `PlacementSet`, reducing correlated stripe-loss probability by approximately `N_sets^2` (`~250,000x` for 500 sets).
- Placement drops from `O(1,000,000)` flat hashes (~10-25 ms) to 4 capacity-weighted HRW steps (`500 sets + 20 racks + 8 nodes + 24 drives ~= 552` hashes, a few microseconds).

## 3. Global State Management at 100k - 1M Drives

1. **Epoch-Cached Serialization & Bounded Delta Ring (Tier B Done):**
   - `CnodeServer` caches serialized `ClusterMap` bytes per `map_epoch` and keeps a 256-epoch ring of compact `MapDelta`s.
   - `OP_GET_MAP(since_epoch)` returns `Unchanged` (0 map bytes), `Deltas` (tens of bytes per drive state change), or epoch-pinned `<= 512 KiB` chunks past `UNIT_BYTES = 1 MiB` (verified at 20,000 drives).
   - Tier C removes heartbeats and `usedBytes` telemetry from Raft so only real topology transitions bump `map_epoch`.
2. **Partial Iteration & Pagination Across All Global RPCs:**
   - `Readdir` (**Tier A Done**)
   - `OP_LIST_POOL_CHUNKS` (**N9 Done**)
   - `OP_KV_LIST` and `OP_LEASE_LIST` with `(cursor, limit, 512 KiB byte budget, hasMore, nextCursor)` (**Tier B Done**)
   - `OP_GET_MAP` chunked streaming (**Tier B Done**); `OP_GET_MAP_SUMMARY` + lazy `OP_GET_PLACEMENT_SET` slices (**Tier C**)
3. **Partial Client-Side Topology Caching (Tier C):**
   - Clients hold the lightweight cluster summary (pools + `PlacementSet` directory) and lazily fetch/cache only the `PlacementSet` slices they touch in an LRU, applying per-set deltas in place.
4. **Chunked Raft Snapshots & Internal KV/Lease Sharding:**
   - `OP_RAFT_SNAP_CHUNK` streams `> 768 KiB` Raft snapshots in `<= 512 KiB` chunks (**Tier B Done**).
   - If KV/lease volume ever exceeds one Raft group, shard the KV/lease keyspace internally across `K` Raft groups behind one `cnode` API -- still one cluster, zero multi-cluster glue.

## 4. Erasure Coding Feasibility, Non-Rebuildable Thresholds & Graduation Guide

A cluster can often **write** a protection scheme that it **cannot rebuild** when a failure domain dies. Morze enforces this directly via `cnode::assess_pool_feasibility` and `morze-ctl pool create` / `morze-ctl pool check`:

- **Hard Error (`FeasibilitySeverity::Error` -- Unplaceable):** `placeable_slots < total_shards` (`k + m` or `n`). On any populated cluster (`eligible_drives > 0`), `morze-ctl pool create` **refuses** to create the pool unless `--force` is passed. On an empty bootstrap cluster (`0` registered drives), it warns and reminds the operator to run `morze-ctl pool check` once `snode`s join (or hard-fails under `--strict`).
- **Warning (`FeasibilitySeverity::Warning` -- Non-Rebuildable on 1 Failure):** `placeable_slots == total_shards` (or losing 1 failure domain drops `survivable_after_one_domain_loss < total_shards`). Stripes can be written, **but if 1 drive/rack fails there is no spare failure-domain-compliant target to rebuild the missing shard**. `morze-ctl pool create` emits a prominent warning (or hard error with `--strict`).
- **Warning (Partial Parity Headroom):** `total_shards + 1 <= placeable_slots < total_shards + parity`. Cluster can rebuild 1 failure, but cannot simultaneously rebuild full parity (`m` or `n - w` concurrent losses).
- **Warning (2.5% Outage-Spike Risk):** On clusters with `>= 200` eligible drives using `m <= 2` wide EC (e.g., `EC(8, 2)` where `10 * 0.025 = 0.25` expected dead shards/stripe), warns to graduate to `m >= 3` or wide LRC.

### Scheme Rebuildability & Graduation Matrix (1 Shard per Failure Domain)

| Scheme | Raw Overhead | Min Domains to Write | Min Domains to Rebuild 1 Loss | Min Domains for Full Parity Rebuild | Repair Read Amp (1 Shard) | 2.5% Uncorrelated Spike Safe? | Typical Cluster Tier |
| --- | ---: | ---: | ---: | ---: | ---: | --- | --- |
| `Replicate(3, 2)` | 3.00x | 3 | 4 | 4 | 1x | Yes | 4-6 domains (50-200 TB, hot/meta) |
| `EC(4, 2)` | 1.50x | 6 | 7 | 8 | 4x | Marginal (mu=0.15) | 7-11 domains (200 TB - 1 PB) |
| `EC(6, 2)` | 1.33x | 8 | 9 | 10 | 6x | Marginal (mu=0.20) | 9-12 domains |
| `EC(8, 2)` | 1.25x | 10 | 11 | 12 | 8x | No if permanent (mu=0.25, P(>=3)~0.16%) | 12-20 domains (1-10 PB, low-AFR) |
| `EC(8, 3)` | 1.38x | 11 | 12 | 14 | 8x | Yes (mu=0.28, m=3) | 14-40 domains (10-100 PB) |
| `EC(10, 4)` | 1.40x | 14 | 15 | 18 | 10x | Yes (mu=0.35, m=4) | 18+ domains (high-durability general) |
| `LRC(16, 2, 2)` | 1.25x | 20 (or 10 racks x 2) | 21 | 24 | 8x | Yes (local + global) | 24+ domains (10-100 PB) |
| `LRC(32, 4, 3)` | 1.22x | 39 (or 20 racks x 2) | 40 | 46 | 8x | Yes | 40+ domains (100 PB+) |
| `LRC(150, 10, 4)` *(Tier C)* | **1.093x** | 164 drives across >= 20-40 racks (w/ `GroupAntiAffinity`) | 165+ drives (+10% spare in `PlacementSet`) | 178+ drives | **15x** (vs 150x RS!) | **Yes** (mu=4.1 inside 10 local + 4 global) | Cold sealed super-blocks (600 MiB - 2.4 GiB) at 1-50 EB |

**Why wide LRC(150, 10, 4) beats RS(150, 14) at 10 EB - 50 EB:**
- **Raw savings:** `1.093x` vs `1.25x` (`EC(8,2)`) saves **~1.57 EB of raw flash per 10 EB usable** (~25,500 fewer 61.44 TB drives).
- **Fits GF(2^8) natively:** `150 + 10 + 4 = 164 <= 255` fits `blocks/ec` over GF(2^8) without switching finite fields.
- **No 164-way small writes:** Foreground writes land on the hot replicated / PLP tier; cold sealed data is packed asynchronously into 600 MiB - 2.4 GiB (`150 x 4-16 MiB`) LRC stripes.

### Online Zero-Downtime Graduation Procedure

Never jump straight to a wide code before the cluster has rebuild headroom. Graduate online as failure domains are added:

1. **Dry-run before expanding policy:** Run `morze-ctl pool check --domain rack --ec 8+2` (or `--allowed rep:3:2,ec:4:2:4096,ec:8:2:4096`) to verify `placeable_slots >= total_shards + parity` and confirm zero non-rebuildable warnings.
2. **Admit the new scheme into `allowed_protections`:** Keep the current `default_protection` active while adding the target scheme to `allowed_protections` (e.g., `rep:3:2` -> add `ec:4:2:4096` once at >= 8 domains -> add `ec:8:3:4096` once at >= 14 domains -> add cold `LRC(150,10,4)` once `PlacementSet`s have >= 2,000 drives across >= 20-40 racks).
3. **Flip `default_protection` for new sealed data:** New writes/seals use the wider scheme immediately while existing chunks continue reading cleanly under their recorded protection.
4. **Re-encode cold sealed data in the background:** Run `morze-ctl fs reencode --path <path> --protection <target>` (or automated background tiering) to pack existing cold chunks into the wider scheme, verify the new stripe, atomically update metadata, and GC old chunks.

## 5. Forward Progress on Stale or Partial Views

At 1,000,000 drives (27-55 failures/day plus rolling upgrades), clients and `snode`s constantly operate on slightly stale or partial views. Four rules guarantee uninterrupted forward progress (Tier C):

1. **Per-`PlacementSet` `set_epoch` fencing (never global `cluster_epoch`):**
   - A drive failure in `PlacementSet #412` increments only `PlacementSet #412`'s `set_epoch`. The other 499 `PlacementSet`s (99.8% of the cluster) never return `CODE_STALE_EPOCH`, even to clients with an hour-old global `cluster_epoch` or a partial map that never fetched `PlacementSet #412`.
2. **Immutable / sealed reads bypass epoch fencing:**
   - Sealed EC/LRC stripes and sealed log segments are immutable by `ChunkId`. Any live shard serves `GET` / `GET_RANGE` regardless of reader `map_epoch`.
3. **Targeted redirect hints on `CODE_STALE_EPOCH`:**
   - When a mutable write genuinely hits a stale `set_epoch`, `snode` returns `(set_id, required_set_epoch)` in the error body so the client fetches only that one `PlacementSet`'s delta instead of hammering `cnode` for the whole map.
4. **Local degraded progress ahead of `cnode`:**
   - Before `cnode` marks a dead drive `Out`, clients locally circuit-break the unreachable endpoint for a short TTL: reads reconstruct from any `k` surviving shards (or local LRC group), and mutable replicated writes succeed on `W` live replicas (`degraded = true`) with an async repair hint.

## 6. Per-Host Local Manager (`mnode`), Continuous Recovery & 2.5% Outage Spikes

### Per-Host Local Manager (`mnode`) Architecture (Tier C)

Running a lightweight per-host manager above local `snode` processes preserves per-drive fault isolation while cutting control-plane scale by **24-36x**:
- **Uplink aggregation:** Aggregates heartbeats, liveness, coarse `usedBytes`, and SMART/NVMe wear telemetry for all 24-36 drives on a host into **1 host report** (~40,000 hosts instead of 1,000,000 drive endpoints).
- **Downlink delta fan-out:** Receives `ClusterMap` / `PlacementSet` deltas once per host and distributes them over loopback / Unix socket to local `snode`s.
- **Host lifecycle & fast confirmed death:** Discovers NIC `RdmaCaps` once per host (stored on `NodeRecord`), supervises `snode` restarts, formats hot-plugged drives via `snode-fsck`, relays UPS power-loss flush signals to `FlushPolicy::Delayed` lanes, and immediately marks confirmed NVMe/SMART fatal drives `DeviceState::Out` without waiting out network grace timers.

### Constant Background Recovery & 2.5% Spike Math

Degraded mode is permanent steady state at 200k-1M drives, and real neo-clouds experience **2.5% simultaneous outage spikes** (25,000 drives on a 1M-drive fleet; 5,088 drives at 10 EB):

- **Two-stage failure handling (`Down` vs `Out`):**
  - Transient unreachability marks drives **`Down`** (clients immediately route around them; no rebuild storm during a 5-minute ToR switch reboot).
  - Only after `down_out_grace_ms` (e.g., 5-15 min) -- or immediately on a confirmed hardware death from `mnode` -- does a drive flip to **`Out`** and trigger `rnode` rebuild.
- **2.5% permanent spike bandwidth math (1,000,000 x 60 TB drives = 25,000 dead drives = 1.5 EB to rebuild):**
  - Rebuilding 1.5 EB in **24 hours** requires **17.4 TB/s** write bandwidth (~1.4% of a 1.2 PB/s cluster write capacity).
  - **Repair read amplification decides survival:**
    - `LRC(150, 10, 4)` (15x local repair read amp): `261 TB/s` (~17% of 1.5 PB/s cluster read capacity -- **survivable** alongside foreground traffic).
    - `EC(8, 2)` (8x read amp): `139 TB/s` (~9% of read capacity -- **survivable**, though `m = 2` suffers triple-loss risk under an uncorrelated 2.5% permanent spike).
    - Plain `RS(150, 14)` (150x read amp): `2.61 PB/s` (**174% of cluster NIC** -- network meltdown).
- **Four required recovery mechanisms:**
  1. **Priority-tiered `rnode` queue:** `P0` critical stripes at `k` surviving shards (1 loss from data loss) -> `P1` multi-degraded -> `P2` single-degraded -> `P3` rebalance / cold LRC re-encode (paused automatically whenever `P0`/`P1` is non-empty).
  2. **Hard per-lane repair QoS cap on `snode`:** Bound background repair IOPS/BW (e.g., 15-25% of lane headroom) so spikes never degrade foreground p99 latency.
  3. **Reserved spare capacity per `PlacementSet`:** Maintain `>= 10%` free headroom inside each `PlacementSet` (`2.5%` spike + spare rack + `Mdb` headroom) so rebuilds complete inside the set.
  4. **Spike-sized stateless `rnode` fleet:** Horizontally scaled and sharded by `PlacementSet` to absorb 2.5% spikes without central queueing bottlenecks.

## 7. Media Grades, Endurance & Durability Modes

| Media Class | Typical Size | Endurance | Device Class / Mode | Key Characteristics & Role |
| --- | --- | --- | --- | --- |
| Consumer non-PLP NVMe (TLC) | 2-4 TB | 0.3-0.6 DWPD | `DeviceClass::Nvme` | Measured 4-lane NVMe `durable` 0.73 GB/s vs `delayed` 3.05 GB/s (4.2x gap due to flash commit on `RWF_DSYNC`). Dev/lab or UPS-backed clusters only. |
| Enterprise PLP NVMe (TLC) | 3.84-30.72 TB | 1-3 DWPD | `DeviceClass::Nvme` | Capacitor-backed DRAM cache closes the `durable` vs `delayed` gap (~10-30 us flush). Primary hot/metadata/general-purpose tier. |
| Enterprise PLP QLC NVMe | 60-122 TB | 0.1-0.3 DWPD | `DeviceClass::Nvme` | High-density flash for 1-50 EB footprints. Requires sequential `ZoneKind::Packed` appends and large EC/LRC stripes (>= 4-64 MiB) to minimize write amplification. |
| SLC / Optane / Write-Cache Tier | 0.4-3.2 TB | 10-60 DWPD | `DeviceClass::Nvme` | Absorbs WAL and small `durable` random writes; drains cold sealed stripes sequentially to QLC, CMR, or HM-SMR tiers. |
| CMR HDD | 20-30 TB | High (mechanical) | `DeviceClass::CmrHdd` | ~250 MB/s sequential, `SharedHddFs` (1 default shard/drive). Cold bulk capacity with sequential appends. |
| HM-SMR HDD | 28-36+ TB | High (mechanical) | `DeviceClass::HmSmr` | Host-managed zoned HDD, `BLKRESETZONE`, 256 MiB append-only zones (1 default shard/drive). Lowest $/TB for cold archival tiers. |

### Heterogeneous Neo-Cloud Fleets (Mixed Drive Sizes & Media Classes)

- **Mixed capacities within a pool:** Capacity-weighted hierarchical HRW weights each drive by `capacity_bytes` (and each node/rack/`PlacementSet` by the sum of its eligible drives' `capacity_bytes`), balancing utilization proportionally across heterogeneous sizes automatically.
- **Mixed performance/endurance across pools:** Tag `DriveCaps` with media tier / PLP / endurance attributes, group compatible IOPS-per-TB classes into pools, and absorb WAL + small `durable` writes on PLP-TLC/SLC tiers before draining cold sealed EC/LRC stripes sequentially to QLC / HDD tiers.

### Durability & UPS Modes

- **No-UPS (`FlushPolicy::Durable`):** Every write group-commits through `data_fsync -> meta_sync` before acknowledging. Required on non-PLP hardware without battery-backed racks (~4.2x flash-commit penalty on consumer non-PLP NVMe).
- **UPS / Battery-backed racks (`FlushPolicy::Delayed`):** With redundant UPS/BBU power, `W >= 2` cross-domain replication, and `mnode`-driven graceful flush on power event, `FlushPolicy::Delayed` (default `max_ms: 50`) recovers full ~4.2x write throughput on non-PLP drives.
- **Enterprise PLP NVMe:** Runs `FlushPolicy::Durable` at near-`delayed` throughput (~10-30 us capacitor-backed flush).

## 8. Reference Deployment Tiers (Small -> 1 EB -> 10 EB -> 1M-Drive Neo-Cloud)

| Tier | Usable Capacity | Raw Capacity (EC 8,2 / Cold LRC) | Storage Nodes / Drives | `cnode` / `rnode` / `lfsnode` Sizing (Target) | Est. NIC-Capped Read | Est. Delayed Write |
| --- | ---: | ---: | --- | --- | ---: | ---: |
| Small | 50 TB | ~62.5 TB (or 3x rep) | 4 nodes / 16-32 drives | 3 `cnode` (4c/8G), 1 `rnode`, 2 `lfsnode` | ~20-40 GB/s | ~10-20 GB/s |
| Medium | 1-10 PB | 1.25-12.5 PB | 16-64 nodes / 384-1,536 drives | 3 `cnode` (8c/16G), 2 `rnode`, 4-8 `lfsnode` | 0.4-3 TB/s | 0.3-2 TB/s |
| Large | 100 PB | 125 PB | ~200 nodes / ~4,800 drives | 5 `cnode` (16c/32G), 2-4 `rnode`, 8-32 `lfsnode` | ~9 TB/s | ~7 TB/s |
| **1 EB usable** | 1 EB | 1.25 EB (1.09 EB LRC) | 848 nodes x 24 x 61.44 TB = **20,352 drives** | 5 `cnode` (16c/64G), 4-8 `rnode`, 16-128 `lfsnode` | **39 TB/s** | **31 TB/s** |
| **10 EB usable** | 10 EB | 12.5 EB (10.9 EB LRC) | 8,480 nodes x 24 x 61.44 TB = **203,520 drives** | 5 `cnode` (32c/128G), 16-32 `rnode`, 64-512 `lfsnode` | **390 TB/s** | **312 TB/s** |
| **1M-Drive Neo-Cloud** | ~10-40 EB (mixed) | ~12.5-50 EB (mixed) | ~40,000 nodes / **1,000,000 drives** (mixed sizes/tiers) | 5 `cnode` (32c/128G, off-Raft health + internal KV shards if needed), 32-64 `rnode` (spike-sized by `PlacementSet`), 128-2,048 `lfsnode` | **~1.5+ PB/s** | **~1.2+ PB/s** |

### Workload Shapes at 1 EB and 10 EB

| Workload | Avg Object Size | Files / Chunks @ 1 EB | Files / Chunks @ 10 EB | Primary Bottleneck |
| --- | ---: | ---: | ---: | --- |
| **Workload A (AI / checkpoints)** | 64 MiB | ~16B | ~160B | Network/NIC bandwidth, wide cold LRC packing, per-set epoch fencing |
| **Workload B (small files)** | 64 KiB | ~16T | ~160T | `snode` bounded `index` + `Mdb` cache, `lfsnode` LSM compaction + shard count |

## 9. Production-Scale Burn-Down Roadmap

### Tier A: Quick Wins -- **DONE**

All 10 Tier A ceilings are landed and verified (`//...` + `//:e2e`):
- [x] **A1:** Drop `ShardHandle::recovered_entries` after `open_lanes` (-28% / -112 B/chunk post-reopen RAM).
- [x] **A2:** Adaptive `shard_meta_len` sizing in `snode-fsck` (`--meta-mib 0` auto `(total_bytes / 200) / shard_count`, clamped `[8 MiB, 1 GiB]`).
- [x] **A3:** `Mdb::delete_from` empty-leaf reclamation + root internal collapse via CoW-safe `retire_page`.
- [x] **A4:** Raise `PACKED_THRESHOLD_BYTES` to `128 KiB` so `64 KiB + 16 B` `MZEC` shards stay in `ZoneKind::Packed`.
- [x] **A5:** Scope `rnode` repair probes (`execute_ec` & `execute_replicate`) to `pg_candidate_devices(...)`.
- [x] **A6:** Paginate `lfsnode` `Readdir` RPC (`cursor`, `limit`, `hasMore`, `nextCursor`, default `4,096`).
- [x] **A7:** Guard 24-bit `shard_id` in `LsmMetadataStore` and split KV prefixes (`fs/lsm_manifests/`, `fs/lsm_wal/`, `fs/wal_manifests/`).
- [x] **A8:** 16,384-entry PG-keyed placement cache in `SnodeClient` and `AsyncSnodeClient`.
- [x] **A9:** Bound `SnodeClient::sessions` and raise `max_outstanding_smalls` to `256`.
- [x] **A10:** Fix `blocks/placement::rank_candidates` $O(M^2)$ inner restart to a single linear $O(N)$ pass.

### Tier B: 100 PB - 1 EB Single-Cluster Unlocks -- **DONE**

All Tier B ceilings and pool feasibility guards are landed and verified (`35/35` unit/drift + `//shinkansen:docs` + `21/21` E2E):
- [x] **B1 (`cnode` global state):** Epoch-cached `ClusterMap` + 256-epoch `MapDelta` ring + `since_epoch` `Unchanged`/`Deltas`/chunked `<= 512 KiB` sync (verified at 20,000 drives); cursor + limit + `512 KiB` byte-budget pagination on `OP_KV_LIST` & `OP_LEASE_LIST`; `OP_RAFT_SNAP_CHUNK` chunked Raft snapshot transfer (>1.5 MiB verified).
- [x] **B2 (`lfsnode` out-of-RAM LSM & leases):** Wired end-to-end in `LfsServer`: `LogWriter::set_epoch` wired into `ShardEngine::set_lease_epoch`; `open_with_wal` with legacy KV key fallback (`fs/shards/{id}/lsm_*` -> `fs/lsm_*`); `LfsConfig::max_cached_inodes` (default `1,000,000`) with CLOCK cold eviction and `*_with_store` fault-in on `Lookup`/`Stat`/`Readdir`; `rtrb` background-thread LSM compaction (zero mutexes on lane hot paths); LSM mirror error counters + degraded eviction guard + shard eviction fencing; `DEDUPE_CACHE_CAP = 65,536` and 30 s default lease TTL renewed at TTL/3 with jitter.
- [x] **B3 (`snode` & `mdb`):** Bounded S3-FIFO `Mdb::PageCache` clean-page eviction (dirty + root pinned) with `NeedPage` fault-in (tight production cap in `snode` awaits async `io_uring` page fault-in in Tier C); `ZoneKind::Packed` preserved across reopen with zero bitmap allocation and intact `gc_candidate()`; per-pool `pg_count` derived from `ClusterMap` via `PoolPgTable` / `SharedPoolPgTable`.
- [x] **B4 (client & transport concurrency):** Shared `MuxBearer<BatchIoUring>` (1 UDP socket per bind scope across all peers in `SnodeClient` & `AsyncSnodeClient`, `MAX_CLIENT_SESSIONS = 4,096`) with per-peer non-blocking `HELLO` handshakes and per-boot randomized server `next_session_id` (eliminating restart dedup collisions); `max_tracked_peers = 16,384`; configurable `RdmaLaneConfig::max_qps` with O(Q) idle QP LRU eviction and configurable staging slot sizes.
- [x] **B5 (pool feasibility & rebuildability guards):** `cnode::assess_pool_feasibility` + `morze-ctl pool create` / `morze-ctl pool check` hard-rejecting unplaceable pools (`--force` for empty bootstrap) and warning (`--strict` to error) on non-rebuildable, partial-headroom, or 2.5% spike-risky EC configurations with concrete graduation hints.

### Tier C: 1,000,000-Drive Heterogeneous Single-Cluster Unlocks (Next)

- **C1 -- Hierarchical `PlacementSet` (CopySets), Per-Set Epoch Fencing & Partial Client Caching:**
  - Add `PlacementSet` (~1,000-4,000 drives) inside `ClusterMap` with 4-level capacity-weighted hierarchical HRW (`PlacementSet -> Rack -> Node -> Drive`) for $O(\log N)$ placement and $N_{\text{sets}}^2$ CopySet durability.
  - Scope `snode` write fencing to `set_epoch` / `pg_epoch` with targeted redirect hints on `CODE_STALE_EPOCH`; allow immutable sealed reads regardless of reader epoch.
  - Add `OP_GET_MAP_SUMMARY` + lazy `OP_GET_PLACEMENT_SET` fetch with client LRU caching; hoist `RdmaCaps` from `DeviceRecord` to `NodeRecord`.
- **C2 -- Wide Cold LRC (e.g. `LRC(150, 10, 4)`) & Online Tiering:**
  - Add `ProtectionSpec::Lrc { k, local_groups, global_m, stripe_unit }` in `proto/cnode` and GF(2^8) LRC encoder + single-local-group fast decoder in `blocks/ec` (15-shard single-failure repair instead of 150-shard).
  - Wire `client/snode` and `rnode` local-group recovery + background cold super-block re-encoding and heterogeneous media-tier write-cache placement (SLC/PLP-TLC ingest -> QLC / CMR / HM-SMR cold LRC).
- **C3 -- Per-Host Local Manager (`mnode`), Off-Raft Liveness & 2.5% Spike Recovery:**
  - Introduce per-host `mnode` aggregating local `snode` heartbeats/SMART/`usedBytes` uplink and fanning out `ClusterMap` deltas downlink (24-36x control-plane reduction).
  - Move heartbeats and `usedBytes` telemetry off Raft into soft-state health tracking with `Down` -> `down_out_grace_ms` -> `Out` separation (immediate `Out` on confirmed `mnode` hardware failure).
  - Add `P0`-`P3` priority-tiered `rnode` scheduling sharded by `PlacementSet` + per-lane `snode` repair QoS budgets; optionally partition `cnode` KV/leases across internal Raft groups behind one `cnode` API; async `io_uring` `Mdb` page fault-in and `FsShardId` > 24-bit widening when needed.

## 10. References

See [../architecture/placement-replication-codes.md](../architecture/placement-replication-codes.md) for the full chunk allocation, overlapping failure-domain, standardized `rep`/`RS`/`ULRC` choice-code tradeoffs, stateless `rnode` repair architecture, and bibliography, including Uniform Cauchy LRC ([USENIX FAST 2023](https://www.usenix.org/system/files/fast23-kadekodi.pdf)), Tamo-Barg LRC ([arXiv:1311.3284](https://arxiv.org/abs/1311.3284)), Windows Azure LRC ([USENIX ATC 2012](https://www.usenix.org/conference/atc12/technical-sessions/presentation/huang)), Copysets ([USENIX ATC 2013](https://www.usenix.org/conference/atc13/technical-sessions/presentation/cidon)), Tectonic ([USENIX FAST 2021](https://www.usenix.org/conference/fast21/presentation/pan)), and S3-FIFO ([doi:10.1145/3600006.3613147](https://doi.org/10.1145/3600006.3613147)).
