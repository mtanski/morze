# System Design Limits, Cluster Topology & Configuration Guide

This reference documents the hard and configurable design limits of the morze platform, cluster construction and topology constraints, closed-form resource sizing formulas, media-class guidance, and configuration knobs. Measured throughput baselines live in [perf.md](perf.md); erasure coding, overlapping failure domains, placement math, and repair architecture live in [../architecture/placement-replication-codes.md](../architecture/placement-replication-codes.md).

## 1. System Design Limits

| Subsystem | Metric / Knob | Limit / Default | Source |
| --- | --- | --- | --- |
| Drive / MZEX | Max addressable drive capacity | `UnitId: u32 * alloc_unit_bytes` (72 PB @ 16 MiB, 288 PB @ 64 MiB) | `diskio/src/unit_manager.rs` |
| Drive / MZEX | `snode-fsck` `shard_meta_len` | Auto `(total_bytes / 200) / shard_count`, clamped `[8 MiB, 1 GiB]` | `snode/src/bin/snode-fsck.rs` (`--meta-mib 0`) |
| Drive / MZEX | `PACKED_THRESHOLD_BYTES` | `128 KiB` (small writes & 64 KiB + 16 B `MZEC` shards use `ZoneKind::Packed`) | `diskio/src/sharded_extent/mod.rs` |
| Drive / MZEX | Per-lane tail cache | `4,096` entries (~16 MiB @ 4 KiB), fixed-slot CLOCK | `diskio/src/sharded_extent/mod.rs` (`TAIL_CACHE_CAP`) |
| `blocks/mdb` | Page size / max key / max leaf entry | `PAGE_SIZE = 4096 B`, `MAX_KEY_LEN = 512 B`, `MAX_LEAF_ENTRY_BYTES = 2036 B` | `blocks/mdb/src/{lib,page}.rs` |
| `blocks/mdb` | Max extents per chunk | 166 v2 extents or 498 v1 units per chunk | Bounded by `MAX_LEAF_ENTRY_BYTES` |
| `blocks/mdb` | Metadata headroom floor | 90% (`META_HEADROOM_NUM / DEN = 9 / 10`) | `diskio/src/sharded_extent/mod.rs` |
| `blocks/mdb` | WAL ring length (`wal_len`) | Clamped `[16 KiB, 4 MiB]` (`(shard_meta_len / 4)` aligned to 4 KiB) | `diskio/src/sharded_extent/mod.rs` |
| `blocks/mdb` | Page cache | Scan-resistant S3-FIFO (`FxHashMap`, 2-bit freq, `GhostQueue`) | `blocks/mdb/src/cache.rs` |
| `blocks/ec` | Field / max stripe width / shard cap | GF(2^8), `N <= 255`, 16 B `MZEC` header, `MAX_EC_SHARD_BYTES = 64 MiB` | `blocks/ec/src/stripe.rs` |
| `blocks/log` | Default max segment size | `64 MiB` | `blocks/log/src/model.rs` |
| `cnode` | `OP_GET_MAP` | Epoch-cached bytes, `since_epoch` `Unchanged` / 256-epoch `Deltas`, `<= 512 KiB` chunks | `cnode/src/node.rs`, `client/cnode/src/lib.rs` |
| `cnode` | `OP_KV_LIST` & `OP_LEASE_LIST` | Cursor + `limit` (default `1,024`) + `512 KiB` byte budget pagination | `proto/cnode`, `cnode/src/node.rs` |
| `cnode` | Raft `MsgSnapshot` | Chunked via `OP_RAFT_SNAP_CHUNK` (`<= 512 KiB`/chunk, max `32 MiB` packed) | `cnode/src/node.rs` |
| `cnode` | Cap'n Proto packed reader limit | `32 MiB` (`4M` words traversal limit) | `proto/cnode/src/capnp_codec.rs` |
| `cnode` | Snapshot interval / max lease | `SNAPSHOT_INTERVAL = 2,048`, `MAX_LEASE_MS = 60 s` | `cnode/src/node.rs` |
| `snode` | Max lanes per `snode` | 16 lanes (`SO_REUSEPORT` cBPF & AF_XDP) | Single-host RSS / steering limit |
| `snode` | Per-pool `pg_count` | Derived from `ClusterMap` (`PoolPgTable`, fallback `1024`) | `snode/src/cluster_caps.rs` |
| `snode` | `FixedReadPool` / `RLIMIT_MEMLOCK` | `32 MiB`/lane (`16 MiB`/lane w/ RDMA); ~32 MiB/lane UDP, ~48 MiB/lane AF_XDP | `diskio/src/device.rs` |
| `shinkansen` | `UNIT_BYTES` / `max_tracked_peers` | `1 MiB` (`1 << 20`); `16,384` peers/lane (CLOCK eviction) | `shinkansen/src/{config,dispatch}.rs` |
| `RDMA` | QPs per lane & staging pool | `max_qps` default `512` (O(1) idle QP CLOCK eviction); configurable `staging_slot_size` | `snode/src/rdma_lane.rs` |
| `lfsnode` | `InodeId` range per shard | 32-bit (`4.29B` inodes/shard) | `lfsnode` |
| `lfsnode` | `FsShardId` in `LsmMetadataStore` | 24-bit guarded (`16.78M` shards) | `lfsnode/src/lsm_store.rs` |
| `lfsnode` | `Readdir` reply size | Paginated (`cursor`, `limit`, default `4,096`, `hasMore`, `nextCursor`) | `proto/lfsnode`, `lfsnode`, `client/fs` |
| `lfsnode` | `max_cached_inodes` | Default `1,000,000` (CLOCK cold eviction + LSM fault-in + `rtrb` bg compaction) | `lfsnode/src/server.rs` |
| `lfsnode` | `DedupeCache` & lease TTL | `65,536`/lane; `DEFAULT_LEASE_TTL_MS = 30 s` (renewed at TTL/3 with jitter) | `lfsnode/src/server.rs` |
| `rnode` | Cap'n Proto packed reader limit | `64K` words traversal limit | `rnode/src/codec.rs` |
| Clients | `placement_cache` & sessions | `16,384` PG-keyed CLOCK entries; `MAX_CLIENT_SESSIONS = 4,096` over 1 shared `MuxBearer` | `client/snode`, `shinkansen/src/bearer/mux.rs` |
| Clients | `GpuMrPool` default cap | `DEFAULT_POOL_CAP = 256` (CLOCK eviction) | `client/gpu-rdma/src/pool.rs` |

## 2. Cluster Construction & Topology Limits

- **Minimum failure domains:** Redundant pools require `placeable_slots >= total_shards` to write, `total_shards + 1` to rebuild after 1 domain loss, and `total_shards + parity` for full parity rebuild headroom. `cnode::assess_pool_feasibility` rejects unplaceable pools on populated clusters unless `--force` is passed.
- **Heterogeneous capacities:** Continuous capacity-weighted HRW weights every eligible `Up`/`In` drive by `capacity_bytes`, balancing utilization proportionally across mixed drive sizes (e.g., 15.36 TB TLC and 122.88 TB QLC) without manual weight tables.
- **Overlapping failure domains & codes:** Real halls have orthogonal `rack`, `power`, `cooling`, `network`, and `fw` (firmware/lot cohort) layers. See [../architecture/placement-replication-codes.md](../architecture/placement-replication-codes.md) for the `N <= D_L * t_min` pigeonhole law, the `rep` -> `RS` -> `ULRC` ladder, HDD/SMR/QLC Pareto-optimal codes, UniLRC rack packing tradeoffs, and online graduation.
- **Large-scale topology (`> 100k` drives):** Flat pools spanning hundreds of thousands of drives amplify correlated multi-drive loss odds and `O(N)` placement cost. Bound placement domains (`PlacementSet`s of ~1,000-4,000 drives) with `>= 10%` spare capacity reserved per set for rebuilds and 2.5% outage spikes.

### Reference Deployment Tiers

| Tier | Usable Capacity | Raw Capacity (EC 8,2 / Cold ULRC) | Storage Nodes / Drives | `cnode` / `rnode` / `lfsnode` Sizing | Est. NIC-Capped Read | Est. Delayed Write |
| --- | ---: | ---: | --- | --- | ---: | ---: |
| Small | 50 TB | ~62.5 TB (or 3x rep) | 4 nodes / 16-32 drives | 3 `cnode` (4c/8G), 1 `rnode`, 2 `lfsnode` | ~20-40 GB/s | ~10-20 GB/s |
| Medium | 1-10 PB | 1.25-12.5 PB | 16-64 nodes / 384-1,536 drives | 3 `cnode` (8c/16G), 2 `rnode`, 4-8 `lfsnode` | 0.4-3 TB/s | 0.3-2 TB/s |
| Large | 100 PB | 125 PB | ~200 nodes / ~4,800 drives | 5 `cnode` (16c/32G), 2-4 `rnode`, 8-32 `lfsnode` | ~9 TB/s | ~7 TB/s |
| 1 EB usable | 1 EB | 1.25 EB (1.09 EB ULRC) | 848 nodes x 24 x 61.44 TB = 20,352 drives | 5 `cnode` (16c/64G), 4-8 `rnode`, 16-128 `lfsnode` | 39 TB/s | 31 TB/s |
| 10 EB usable | 10 EB | 12.5 EB (10.9 EB ULRC) | 8,480 nodes x 24 x 61.44 TB = 203,520 drives | 5 `cnode` (32c/128G), 16-32 `rnode`, 64-512 `lfsnode` | 390 TB/s | 312 TB/s |
| 1M-drive fleet | ~10-40 EB | ~12.5-50 EB (mixed) | ~40,000 nodes / 1,000,000 drives | 5 `cnode` (32c/128G), 32-64 `rnode`, 128-2,048 `lfsnode` | ~1.5+ PB/s | ~1.2+ PB/s |

### Workload Shapes

| Workload | Avg Object Size | Files / Chunks @ 1 EB | Files / Chunks @ 10 EB | Primary Bottleneck |
| --- | ---: | ---: | ---: | --- |
| Workload A (AI / checkpoints) | 64 MiB | ~16B | ~160B | Network/NIC bandwidth, cold `ULRC` super-block packing |
| Workload B (small files) | 64 KiB | ~16T | ~160T | `snode` chunk index & `Mdb` cache, `lfsnode` LSM compaction & shard count |

## 3. Resource Sizing Formulas

### Per-Drive `snode` RAM

```text
RAM_drive = (C_chunks * B_index) + (P_cached_pages * 4096) + RAM_zones + RAM_UM + (RAM_fixed_per_lane * K_lanes)
```

- `C_chunks = drive_bytes / avg_chunk_bytes`
- `B_index = 166 B` live `LaneExtentStore::index` entry.
- `P_cached_pages * 4096`: bounded by `Mdb::PageCache` when a page cap is configured (~128 B/chunk unbounded, total ~294 B/chunk).
- `RAM_fixed_per_lane`: `FixedReadPool` (32 MiB UDP or 16 MiB w/ RDMA) + `TAIL_CACHE_CAP` (~16 MiB) + network buffers (~32-48 MiB memlock).

Unbounded chunk-index RAM (`C_chunks * 294 B`, excluding fixed per-lane buffers):

| Drive Size | 4 KiB chunks | 64 KiB chunks | 1 MiB chunks | 4 MiB chunks | 64 MiB chunks |
| --- | ---: | ---: | ---: | ---: | ---: |
| 15 TB | 1.00 TiB | 64.5 GiB | 4.03 GiB | 1.01 GiB | 64.5 MiB |
| 60 TB | 4.01 TiB | 258 GiB | 16.1 GiB | 4.03 GiB | 258 MiB |
| 122 TB | 8.15 TiB | 525 GiB | 32.8 GiB | 8.20 GiB | 525 MiB |

### Control Plane (`cnode`) RAM

```text
RAM_cnode = (N_drives * B_dev) + (N_nodes * B_node) + (N_kv * B_kv) + RAM_map_cache + RAM_delta_ring
```

- `B_dev ~= 24 B` wire / `~64 B` struct; `B_node ~= 80 B` wire / `~256 B` struct.
- `RAM_map_cache`: 1 epoch-cached serialized `ClusterMap` (keep under the `32 MiB` packed Raft snapshot limit when sizing single-group deployments).

### Per-`lfsnode` RAM

```text
RAM_lfsnode = (min(N_files, max_cached_inodes) * 760 B) + RAM_HotCache + RAM_lsm_block_cache + RAM_standbys
```

### Single-Drive Rebuild MTTR & `rnode` Fleet Sizing (Little's Law)

```text
MTTR_sec = drive_bytes / R_rebuild
lambda_failures_per_sec = (N_drives * AFR) / (365.25 * 86400)
E[concurrent_rebuilds] = lambda_failures_per_sec * MTTR_sec
rnode_nodes_needed = ceil((E[concurrent_rebuilds] * 2.0 * R_rebuild) / NIC_rebuild_budget_per_rnode)
```

Concurrent single-drive rebuilds at `AFR = 1% - 2%`:

| Drive Size | `R_rebuild` | MTTR | @ 1,000 drives | @ 20,352 drives (1 EB) | @ 203,520 drives (10 EB) | @ 1,000,000 drives |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 60 TB | 250 MB/s | 66.7 h | 0.08 - 0.15 | 1.55 - 3.10 | 15.5 - 31.0 | 76.1 - 152 |
| 60 TB | 1.0 GB/s | 16.7 h | 0.02 - 0.04 | 0.39 - 0.77 | 3.87 - 7.74 | 19.0 - 38.0 |
| 122 TB | 250 MB/s | 135.6 h | 0.15 - 0.31 | 3.15 - 6.30 | 31.5 - 63.0 | 155 - 309 |
| 122 TB | 1.0 GB/s | 33.9 h | 0.04 - 0.08 | 0.79 - 1.57 | 7.87 - 15.7 | 38.7 - 77.4 |

## 4. Media Classes & Endurance

| Media Class | Typical Size | Endurance | `DeviceClass` | Role & Constraints |
| --- | --- | --- | --- | --- |
| Consumer non-PLP NVMe (TLC) | 2-4 TB | 0.3-0.6 DWPD | `Nvme` | Dev/lab or UPS-backed racks only (`durable` incurs ~4.2x penalty vs `delayed` on `RWF_DSYNC`). |
| Enterprise PLP NVMe (TLC) | 3.84-30.72 TB | 1-3 DWPD | `Nvme` | Capacitor-backed flush (~10-30 us). Primary hot, WAL, metadata, and general-purpose tier. |
| Enterprise PLP QLC NVMe | 60-122 TB | 0.1-0.3 DWPD | `Nvme` | High-density flash. Pair with sequential `ZoneKind::Packed` appends and cold `ULRC` stripes (`>= 4-64 MiB`). |
| SLC / Optane write cache | 0.4-3.2 TB | 10-60 DWPD | `Nvme` | Absorbs WAL and small `durable` random writes before draining cold packs to QLC / HDD / SMR. |
| CMR HDD | 20-30 TB | High (mechanical) | `CmrHdd` | ~180-250 MB/s sequential, `SharedHddFs` (1 default shard/drive). Cold bulk capacity. |
| HM-SMR HDD | 28-36+ TB | High (mechanical) | `HmSmr` | Host-managed zoned HDD, `BLKRESETZONE`, 256 MiB append-only zones. Lowest $/TB cold archival tier. |

## 5. Configuration & Durability Modes

### `FlushPolicy` Selection

- **No-UPS / non-PLP drives (`--device-flush durable`):** Every write group-commits through `data_fsync -> meta_sync` before replying OK. See [../reactor/durable-acks.md](../reactor/durable-acks.md).
- **UPS / battery-backed racks (`--device-flush delayed`):** Default `max_ms = 50`. Requires redundant UPS/BBU power and `W >= 2` cross-domain replication to recover full write throughput on non-PLP media.
- **Enterprise PLP NVMe (`--device-flush durable`):** Runs near `delayed` throughput thanks to capacitor-backed DRAM caches.
- **`--device-flush fsync` / `none`:** `fsync` for strict per-op sync debugging; `none` for ephemeral/bench runs only.

### Key Tuning & Pre-Flight Validation

- **`snode`:** `--lanes` (1..=16, must match steering/RSS), `--meta-mib 0` (auto-size `shard_meta_len`), `RLIMIT_MEMLOCK` (raise to cover `FixedReadPool` + network/RDMA buffers).
- **`lfsnode`:** `LfsConfig::max_cached_inodes` (default `1,000,000`), `DEFAULT_LEASE_TTL_MS = 30 s`.
- **`morze-ctl` pre-flight commands:**
  - `morze-ctl pool create --strict` / `morze-ctl pool check` -- validate placement & rebuild headroom.
  - `morze-ctl topo` -- inspect live or synthetic overlapping failure domains.
  - `morze-ctl place-sim` -- simulate bulk `ChunkIdAllocator` balance and constraint violations.
  - `morze-ctl ec compare` -- compare `OVHD`, `WR_BW`, `WR_IO`, `AVG_RD`, `STRP_RD`, `REPAIR`, `DUR_9S`, and `AVAIL_9S`.

## 6. Related Documentation

| Topic | Document |
| --- | --- |
| Placement, overlapping domains, `rep`/`RS`/`ULRC`, UniLRC, and `rnode` repair | [../architecture/placement-replication-codes.md](../architecture/placement-replication-codes.md) |
| Multi-lane storage, `UnitManager`, `DriveCaps`, and steering | [../architecture/multi-lane-storage.md](../architecture/multi-lane-storage.md) |
| Control plane (`cnode`), Raft, `ClusterMap`, and delta sync | [../architecture/cnode.md](../architecture/cnode.md) |
| Metadata server (`lfsnode`), sharding, and LSM integration | [../architecture/lfsnode.md](../architecture/lfsnode.md) |
| Repair daemon (`rnode`) priority, fencing, and lifecycle | [../architecture/rnode.md](../architecture/rnode.md) |
| `blocks/mdb` CoW B+tree, delta WAL, and S3-FIFO `PageCache` | [../blocks/mdb.md](../blocks/mdb.md) |
| `blocks/lsm` `MZST` SSTables, `MZMF` manifests, and `MLWL` WAL | [../blocks/lsm.md](../blocks/lsm.md) |
| Durable ack contract and crash testing | [../reactor/durable-acks.md](../reactor/durable-acks.md) |
| `shinkansen` network config knobs and limits | [../network/config.md](../network/config.md) |
| Measured performance baselines and harness caveats | [perf.md](perf.md) |
