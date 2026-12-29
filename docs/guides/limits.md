# System Design Limits & Sizing Guide

Hard and configurable limits across Morze, topology and `UniformLrc` scaling
guidance, closed-form RAM/rebuild formulas, and media-class selection.
Measured throughput baselines live in [perf.md](perf.md); lane sizing lives in
[hardware.md](hardware.md); erasure-coding math lives in
[../architecture/placement-replication-codes.md](../architecture/placement-replication-codes.md).

## 1. System Design Limits

| Subsystem | Metric / Knob | Limit / Default | Source |
| --- | --- | --- | --- |
| Drive / `MZEX` | Max addressable drive capacity | `UnitId: u32 * alloc_unit_bytes` (72 PB @ 16 MiB, 288 PB @ 64 MiB) | `diskio/src/unit_manager.rs` |
| Drive / `MZEX` | `shard_meta_len` | Auto `(total_bytes / 200) / shard_count`, clamped `[8 MiB, 1 GiB]` | `snode/src/bin/snode-fsck.rs` |
| Drive / `MZEX` | `PACKED_THRESHOLD_BYTES` | `128 KiB` (small writes & 64 KiB + 16 B `MZEC` shards) | `diskio/src/sharded_extent/mod.rs` |
| Drive / `MZEX` | Per-lane tail cache | `4,096` entries (~16 MiB @ 4 KiB), fixed-slot CLOCK | `diskio/src/sharded_extent/mod.rs` |
| `blocks/mdb` | Page / max key / max leaf entry | `4096 B` / `512 B` / `2036 B` | `blocks/mdb/src/page.rs` |
| `blocks/mdb` | Page cache | Scan-resistant S3-FIFO (`GhostQueue`) | `blocks/mdb/src/cache.rs` |
| `blocks/ec` | Field / max stripe / shard cap | GF(2^8), `N <= 255`, 16 B `MZEC` header, `64 MiB` max shard | `blocks/ec/src/stripe.rs` |
| `blocks/ec` | `UniformLrc` (`ulrc:k:l:g`) | Uniform Cauchy LRC over GF(2^8); `k + l + g` total shards | `blocks/ec/src/calc.rs` |
| `blocks/log` | Default max segment size | `64 MiB` | `blocks/log/src/model.rs` |
| `cnode` | `OP_GET_MAP` | Epoch-cached, `since_epoch` deltas (256 epochs), `<= 512 KiB` chunks | `cnode/src/node/mod.rs` |
| `cnode` | `OP_KV_LIST` / `OP_LEASE_LIST` | Cursor + `limit` (default `1,024`) + `512 KiB` byte budget | `cnode/src/node/mod.rs` |
| `cnode` | Cap'n Proto packed reader limit | `32 MiB` (`4M` words traversal limit) | `proto/cnode/src/capnp_codec/mod.rs` |
| `cnode` | Snapshot interval / max lease | `SNAPSHOT_INTERVAL = 2,048`, `MAX_LEASE_MS = 60 s` | `cnode/src/node/mod.rs` |
| `placement` | Hierarchical HRW fast path | `O(domains + fanout)` via `TopologyTree` / `PlacementIndex` (verified to 200,000 drives) | `proto/cnode/src/placement_index.rs` |
| `snode` | Max lanes per daemon | `16` (`SO_REUSEPORT` cBPF & `AF_XDP`) | `snode/src/main.rs` |
| `snode` | Per-drive `shard_count` | Non-zero power of two in `MZEX` superblock (`chunk_hash(id) % shard_count`; no `ClusterMap` sync) | `snode/src/cluster_caps.rs` |
| `snode` | `FixedReadPool` / memlock | `32 MiB`/lane UDP (`SNODE_FIXED_READ_MIB`, `1..=64`); `~48 MiB`/lane `AF_XDP` | `diskio/src/device/mod.rs` |
| `shinkansen` | `UNIT_BYTES` / max tracked peers | `1 MiB` (`1 << 20`); `16,384` peers/lane (CLOCK eviction) | `shinkansen/src/config.rs` |
| `RDMA` | QPs per lane | `max_qps` default `512` (idle QP CLOCK eviction) | `snode/src/rdma_lane/mod.rs` |
| `lfsnode` | `InodeId` / `FsShardId` | 32-bit inodes/shard; 24-bit guarded shards (`16.78M`) | `lfsnode/src/lsm_store/mod.rs` |
| `lfsnode` | `Readdir` pagination | Cursor + `limit` (default `4,096`) | `lfsnode/src/server/mod.rs` |
| `lfsnode` | `max_cached_inodes` / `DedupeCache` | `DEFAULT_MAX_CACHED_INODES = 1,000,000` (defined in `lfsnode/src/server/mod.rs`, unused by the binary which currently sets `max_cached_inodes: None` / unbounded in `lfsnode/src/main.rs`); `65,536`/lane dedupe | `lfsnode/src/server/mod.rs`, `lfsnode/src/main.rs` |
| `rnode` | Cap'n Proto traversal limit | `64K` words | `rnode/src/codec.rs` |
| Clients | `MAX_CLIENT_SESSIONS` / `MUX_QUEUE_CAP` / `GpuMrPool` | `4,096` sessions (`client/snode/src/lib.rs`), `256` datagrams/slot (`shinkansen/src/bearer/mux.rs`), `256` GPU MR pool cap | `client/snode/src/lib.rs`, `shinkansen/src/bearer/mux.rs` |
| `morzedb` | `dbnode` backing store | Layered directly on `lfsnode` (manifests, reflinks, `MZST` v2 SSTs, `MDBC` v2 WAL) | `docs/db/architecture.md` |

## 2. Cluster Topology, `UniformLrc`, and 200k-Drive Placement

- **Minimum failure domains:** Redundant pools require `placeable_slots >= total_shards` to write, `total_shards + 1` to recover after one domain loss, and `total_shards + parity` for full rebuild headroom.
- **Heterogeneous capacities:** Continuous capacity-weighted HRW weights eligible `Up`/`In` drives by `capacity_bytes`, balancing utilization across mixed drive sizes (for example 15.36 TB TLC and 122.88 TB QLC).
- **Uniform Cauchy LRC (`UniformLrc`):** Encodes `k` data, `l` local parity, and `g` global parity shards (`ulrc:k:l:g`) over GF(2^8), reducing single-drive repair read amplification relative to wide Reed-Solomon while keeping local group overhead uniform even when `k` is not divisible by `l`. See `morze-ctl ec compare` and `morze-ctl ec search` to evaluate shapes against durability targets.
- **Hierarchical placement at 200k+ drives:** When a pool policy uses a single disjoint failure-domain dimension, `PlacementIndex` builds a `TopologyTree` (`blocks/placement/src/hierarchy.rs`) for `O(domains + fanout)` HRW ranking instead of scanning all drives per PG. Multi-layer overlapping constraints (`rack`, `power`, `cooling`, `network`, `fw`) fall back to exact constraint ranking.
- **`dbnode` on LFS:** `morzedb` stores SSTables and WALs as immutable extents and copy-on-write manifests inside `lfsnode`. Size `lfsnode` shard counts, `max_cached_inodes`, and metadata-pool NVMe capacity alongside `dbnode` lane count.

### Why `PlacementSet`s Instead of One Flat 200k-Drive Pool

| Choice | Why this | Why not a flat 200k-drive pool |
| --- | --- | --- |
| Bounded `PlacementSet`s (~1,000-4,000 drives) with `>= 10%` spare capacity | Contains correlated multi-drive failure blast radius and keeps rebuild fan-out and placement-map churn local to one set. | A flat pool spanning 200k drives raises the probability of hitting `parity + 1` simultaneous failures in some PG, inflates `ClusterMap` update cost, and turns every rack event into a cluster-wide rebalance. |

### Reference Deployment Tiers

| Tier | Usable | Raw (EC 8,2 / ULRC) | Nodes / Drives | `cnode` / `rnode` / `lfsnode` |
| --- | ---: | ---: | --- | --- |
| Small | 50 TB | ~62.5 TB (or 3x rep) | 4 nodes / 16-32 drives | 3 `cnode`, 1 `rnode`, 2 `lfsnode` |
| Medium | 1-10 PB | 1.25-12.5 PB | 16-64 nodes / 384-1,536 drives | 3 `cnode`, 2 `rnode`, 4-8 `lfsnode` |
| Large | 100 PB | 125 PB | ~200 nodes / ~4,800 drives | 5 `cnode`, 2-4 `rnode`, 8-32 `lfsnode` |
| 1 EB | 1 EB | 1.25 EB (1.09 EB ULRC) | 848 nodes x 24 x 61.44 TB (~20k drives) | 5 `cnode`, 4-8 `rnode`, 16-128 `lfsnode` |
| 10 EB | 10 EB | 12.5 EB (10.9 EB ULRC) | 8,480 nodes x 24 x 61.44 TB (~204k drives) | 5 `cnode`, 16-32 `rnode`, 64-512 `lfsnode` |

## 3. Resource Sizing Formulas

### Per-Drive `snode` RAM

```text
RAM_drive = (C_chunks * B_index) + (P_cached_pages * 4096) + RAM_zones + RAM_UM + (RAM_fixed_per_lane * K_lanes)
```

- `C_chunks = drive_bytes / avg_chunk_bytes`
- `B_index = 166 B` live index entry (total ~294 B/chunk with unbounded page cache).
- `RAM_fixed_per_lane`: `FixedReadPool` (`32 MiB` UDP) + `TAIL_CACHE_CAP` (`~16 MiB`) + transport/UMEM buffers (`~32-48 MiB` memlock).

| Drive Size | 4 KiB chunks | 64 KiB chunks | 1 MiB chunks | 4 MiB chunks | 64 MiB chunks |
| --- | ---: | ---: | ---: | ---: | ---: |
| 15 TB | 1.00 TiB | 64.5 GiB | 4.03 GiB | 1.01 GiB | 64.5 MiB |
| 60 TB | 4.01 TiB | 258 GiB | 16.1 GiB | 4.03 GiB | 258 MiB |
| 122 TB | 8.15 TiB | 525 GiB | 32.8 GiB | 8.20 GiB | 525 MiB |

### `cnode`, `lfsnode`, and `rnode` Sizing

```text
RAM_cnode   = (N_drives * B_dev) + (N_nodes * B_node) + (N_kv * B_kv) + RAM_map_cache + RAM_delta_ring
RAM_lfsnode = (min(N_files, max_cached_inodes) * 760 B) + RAM_HotCache + RAM_lsm_block_cache + RAM_standbys
MTTR_sec    = drive_bytes / R_rebuild
rnodes      = ceil((E[concurrent_rebuilds] * 2.0 * R_rebuild) / NIC_rebuild_budget_per_rnode)
```

Keep `RAM_map_cache` under the `32 MiB` packed Raft snapshot limit for
single-group `cnode` deployments.

## 4. Media Classes & Endurance

| Media Class | Typical Size | Endurance | `--class` | Role |
| --- | --- | --- | --- | --- |
| Consumer non-PLP NVMe (TLC) | 2-4 TB | 0.3-0.6 DWPD | `nvme` | Dev/lab or UPS-backed racks (`durable` has higher flush latency) |
| Enterprise PLP NVMe (TLC) | 3.84-30.72 TB | 1-3 DWPD | `nvme` | Hot data, WAL, `lfsnode`/`dbnode` metadata |
| Enterprise PLP QLC NVMe | 60-122 TB | 0.1-0.3 DWPD | `nvme` | High-density capacity with sequential packs and cold `UniformLrc` |
| CMR HDD | 20-30 TB | Mechanical | `cmrhdd` | Cold bulk capacity (1 lane/shard) |
| HM-SMR HDD | 28-36+ TB | Mechanical | `hmsmr` | Lowest $/TB cold archive (256 MiB append-only zones) |

## 5. Pre-Flight Validation

- `morze-ctl ec compare rep:3:2 rs:8:2 ulrc:32:4:4` -- compare overhead, read/write amp, and durability.
- `morze-ctl viz --racks 6 --nodes-per-rack 2 --rep rep:3:2` -- inspect synthetic or live failure-domain placement.
- `morze-ctl place --pool 1 --chunk 42` -- verify deterministic HRW placement for a chunk.
- See [hardware.md](hardware.md) for `--device-flush` policy selection (`durable`, `delayed`, `fsync`, `none`).
