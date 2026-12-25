# Control Plane (`cnode`) and Storage Hierarchies

`cnode` is the cluster control plane for `morze`.
It tracks machines, devices, lanes, storage pools, and `map_epoch` so
clients and `snode` storage nodes can compute placement locally with
zero coordinator on the data path.

See [platform.md](platform.md) for the overall system architecture and
[multi-lane-storage.md](multi-lane-storage.md) for per-drive `M` shard
and `K` lane execution inside `snode`.

## 1. Role & Non-Goals

`cnode` owns only `O(nodes)` cluster metadata:

- Membership and health (`NodeRecord`, failure domains, leases).
- Physical device inventory (`DeviceRecord`, `DriveCaps`, `M` shards,
  runtime `K` lanes, capacity/used bytes).
- Storage pools (`Pool`, `PoolPolicy`, `pg_count`).
- Monotonic `map_epoch` progression and rare `ActingOverride`
  exceptions during migration or repair.

Non-goals:

- `cnode` never sits on the data path for reads or writes.
- `cnode` does not store user objects, S3 keys, directory trees, or
  per-chunk metadata.
- `cnode` has no external dependencies (no etcd, ZooKeeper, or
  Postgres).
- `snode` boots independently from its local `MZEX` superblock and
  never needs `cnode` to open its devices.

## 2. Hierarchies

Physical hardware, durability/tiering pools, and upper-layer
namespaces are kept cleanly separated:

```text
  S3    POSIX / Apps
   \      /
    v    v
     fs/        DB / Log / Raw Block / ML
       \           /
        v         v
   [ client/fs  |  client/snode  |  client/cnode ]  <-->  [ cnode ]
                 |
                 v
           [ snode: (pool_id, chunk_id) -> fixed-unit extents ]
```

### Physical Hierarchy (`ClusterMap`, `O(nodes)`)

```text
Cluster (cluster_uuid, map_epoch)
 +-- FailureDomain (region / zone / rack)
      +-- Node (node_id, ip, state, lease_until_ms)
           +-- Device (device_id, udp_port, DriveCaps)
                +-- Shards (M fixed at format: 8 NVMe, 4 ZNS, 1 HDD)
                |    +-- Lanes (K runtime power-of-2 dividing M)
                +-- Units (alloc_unit_bytes: 4 MiB NVMe, 256 MiB SMR)
```

### Storage Pool Hierarchy

```text
Cluster
 +-- Pool (pool_id: u32, name, PoolPolicy, pg_count)
      +-- PlacementGroup (pg_id = hash(chunk_id) & (pg_count - 1))
           +-- Chunk (pool_id: u32, chunk_id: u128)
                +-- Extents ([UnitId] on each Device's shard = pg_id % M)
```

- `Pool` defines the hardware and isolation domain (`DeviceClass`
  filter, failure-domain rule, durability class, `pg_count`, quotas).
- `Chunk` is addressed by an explicit `(pool_id: u32, chunk_id: u128)`
  pair on the wire and in `redb` -- no bit-packing namespace bits into
  `chunk_id`.
- Upper-layer systems that sit below `fs/` (databases, streaming logs,
  raw block managers, ML checkpoints) simply allocate their own `Pool`
  and call the low-level chunk client library directly.

### Upper-Layer Hierarchy (above `snode`)

- `fs/` maps paths (`fs/<user>/...`), S3 buckets, and block volumes to
  `(pool_id, chunk_id, offset, len)` manifests, compaction, and GC.
- S3 and block frontends use the metadata layer for manifests and the
  low-level client library directly for data I/O.

## 3. Ranked HRW Placement & Per-Stripe `ProtectionSpec`

Unlike Ceph pools that enforce one fixed replication/EC policy per
pool, `morze` lets a `Pool` carry a **default** `ProtectionSpec` and a
set of **allowed** schemes. Each file or stripe manifest records the
exact `ProtectionSpec` it uses:

- `Replicate { n, w }` (for example, `3/2`).
- `Ec { k, m, stripe_unit }` (for example, `4+2` or `8+2`).

Why ranked HRW makes this free:

1. Compute `pg_id = hash(chunk_id) & (pg_count - 1)`.
2. Run weighted HRW over the pool's matching `DeviceClass` drives
   across distinct failure domains to produce **one deterministic
   ranked list** `[d0, d1, d2, ...]`.
3. Take the top `N` (or `k + m`) drives for the stripe's
   `ProtectionSpec`.
4. Within each drive, compute `shard = pg_id % M` and `lane = shard % K`.

This supports mixed schemes inside the same pool with zero extra
placement state:

- Full stripes can use `EC(8+2)` while the short tail uses
  `Replicate(3)` or `EC(4+2)` (Colossus-style tail packing).
- Hot ingest writes can land as `Replicate(3)` and transcode to
  `EC(8+2)` once sealed and cold.
- Rare `ActingOverride` entries record temporary migration or repair
  sets on top of desired placement, keeping `ClusterMap` size
  `O(nodes)`.

## 4. Consensus & Persistence (`raft-rs` + `redb`)

`cnode` runs as a 3-node or 5-node consensus group using:

- **`raft-rs` (sans-IO `RawNode<S: Storage>`):** provides pre-vote,
  log replication, snapshots, `ReadIndex`, and `ConfChangeV2`
  membership changes without pulling in Tokio or tonic. All Raft
  messages travel over `shinkansen` RPCs.
- **Local `redb` (`RedbRaftStorage`):** persists `HardState` and newly
  appended log entries atomically in a single ACID write transaction.
  Ordered `u64` B-tree keys serve `entries(low..high)` range scans and
  log truncation directly. Because `cnode` commits only `O(nodes)`
  events, `redb` has ample headroom.

### Bootstrap

1. `cnode init` generates `cluster_uuid` and writes a small
   `anchor.json` containing the initial 3 or 5 `cnode` peer addresses.
2. `cnode serve --anchor anchor.json` opens local `redb`, joins the
   `raft-rs` group, and elects a leader.
3. `snode` instances boot independently from their `MZEX` superblocks,
   then register with `cnode` using `anchor.json`.

## 5. `snode` Integration & Wire Contracts

### `Pool` + `ChunkId` Key

- `snode` keys chunks by `(pool_id: u32, chunk_id: u128)`.
- `LIST_CHUNKS(pool_id, cursor)` scopes scrub, orphan sweep, and
  repair cleanly to one pool without string paths or bit-packing.

### `snode` Registration & Epoch Sync

- On startup and periodically thereafter, each `snode` sends
  `RegisterNode` / `Heartbeat` to the `cnode` leader reporting its
  `node_id`, failure domain, single UDP port, `DriveCaps`, shard count
  `M`, active lane count `K`, and capacity/used bytes.
- When `ClusterMap` advances `map_epoch`, `cnode` (or the client path)
  installs the new epoch on `snode` lanes via `0x13 InstallEpoch`
  (`EpochFence`). Stale writes are rejected with `CODE_STALE_EPOCH`.

### `cnode` RPC Surface (v0)

- `RegisterNode(node_id, addr, failure_domain, devices[])`
- `Heartbeat(node_id, device_stats[]) -> map_epoch`
- `GetMap(since_epoch) -> ClusterMap`
- `CreatePool(name, pool_policy, pg_count) -> pool_id`
- `SetNodeState(node_id, Up | Draining | Down)`
- `SetDeviceState(device_id, In | Out | Degraded)`

## 6. Phased Implementation & Verification Plan

| Phase | Scope | Exit gate |
| --- | --- | --- |
| 1. Data model & storage | `cnode/` crate: `ClusterMap`, `Pool`, `PoolPolicy`, ranked HRW placement, and `RedbRaftStorage`. | Unit tests verify domain spread, mixed `ProtectionSpec` top-N consistency, and atomic `HardState + Entries` recovery. |
| 2. Consensus, CLI & `client/cnode` | `raft-rs` over `shinkansen`, `cnode` binary (`init`, `serve`), `client/cnode`, `morze-ctl` CLI (`status`, `nodes`, `devices`, `pools`, `place`) + TUI (`top`), and Quint model (`models/cnode/`). | 3-node failover, `ConfChangeV2` replacement, partition tests, and live `morze-ctl` inspection pass. |
| 3. `snode` wiring | `(pool_id, chunk_id)` key in `snode`/`diskio`, `RegisterNode`/`Heartbeat`, and `map_epoch` sync via `0x13 InstallEpoch`. | `snode` registers devices/lanes, survives `cnode` leader restart, and fences stale epochs. |
| 4. `client/snode` & `client/fs` | `client/snode` (`ClusterMap` cache, `r=3` replicated chunk stream over `shinkansen`, hedged `READ_RANGE`), `morze-ctl chunks` inspection, and `client/fs` layered above it. | Multi-node write/read/failover benchmark passes end-to-end. |
