# Roadmap / TODO

Open features and scaling work for `morze`, organized by service.

## cnode

- [x] **Adopt incremental `ClusterMap` delta sync across remaining callers:**
  - `cnode` records `MapDelta`s (`cnode/src/node/raft_io.rs`) and serves
    `GetMapBody::Deltas` (`cnode/src/node/rpc.rs`). `CnodeClient::sync_map`,
    `cnode_sync_map` (fiber), `TokioCnodeClient::sync_map`, `lfsnode`
    (`cnode_coord.rs`, `server/fibers.rs`, `lfsnode-bench.rs`), and `rnode`
    (`adapters.rs`) all consume incremental deltas with snapshot fallback on
    cold start or cache gap.
- [x] **Flap damping (`Down -> down_out_grace_ms -> Out`):**
  - `cnode` records `down_since_ms` when a node transitions `Up -> Down` and
    marks its `In` devices `Out` only after `down_out_grace_ms` (CLI flag
    `--down-out-grace-ms`, default `300_000` ms; `0` disables). Recovery before
    the grace window expires preserves `DeviceState::In`. Modeled in
    `models/cnode/cluster_map.qnt`.
- [ ] **Off-Raft liveness, `mnode`, and cell sharding:**
  - Move heartbeats and `used_bytes` telemetry off Raft into soft-state health
    tracking, add a per-host local manager (`mnode`) to aggregate local `snode`
    uplinks, and shard clusters above ~200k drives into cells.
  - *Why:* Deferred until single-Raft throughput or fan-in becomes a measured
    bottleneck; keeps the current control plane simpler while preserving a
    clean scale-out boundary.

## snode

- [ ] **Background CRC32 scrubber and durable bad-chunk log:**
  - Paced async `io_uring` reads verifying chunk CRC32 checksums on disk with
    zero network traffic on healthy chunks.
  - Quarantine failing chunks so foreground reads return `CODE_CORRUPT`
    immediately and clients fail over to another replica or parity shard.
  - Append `(device_id, pool_id, chunk_id, encoding_id, detected_at_ms)` to a
    bounded, durable bad-chunk log exposed via `corrupt_seq` in `cnode`
    heartbeats, an `OP_LIST_CORRUPT` pull RPC for `rnode`, and metrics/status
    endpoints.
  - Clear the `corrupt` flag and log entry once `rnode` writes back a verified
    copy; escalate drives crossing an error threshold to `DeviceState::Degraded`
    -> `Out` so `rnode` writes repaired chunks to a healthy replacement drive.
  - *Why:* Silent media bit-rot must be detected proactively off-lane so it is
    repaired before a second failure loses redundancy; pushing only a monotonic
    `corrupt_seq` keeps heartbeats tiny.
- [ ] **Secondary `(pool_id, pg_id, encoding_id)` RAM index in `ExtentFs`:**
  - Index chunks per PG in memory so `OP_POOL_LIST_PG` on a single degraded PG
    never scans unrelated PGs on the same drive.
  - *Why:* Avoids O(drive chunks) scans during targeted PG repair; trades a
    small bounded RAM index for predictable repair latency on dense drives.
- [ ] **Per-lane repair QoS token buckets:**
  - Separate background repair and rebalance bandwidth/IOPS budgets from
    foreground reads and writes inside `snode` and `rnode`.
  - *Why:* Protects foreground tail latency during large rebuilds without
    requiring global coordinator locks.

## rnode

- [ ] **Metadata-only cross-replica PG scrub:**
  - Exchange `(chunk_id, ver_epoch, ver_seq, crc)` digests across a PG's drives
    to detect silent replica divergence without transferring bulk payloads.
  - *Why:* Catches missed writes or split-brain drift at minimal network cost
    compared to full byte-for-byte comparison.
- [ ] **Online PG rebalance via `acting_overrides`:**
  - Rate-limited backfill from current acting set to ideal HRW targets with
    dual-write or WAL-seal fencing before atomic `acting_overrides` cutover
    and old-replica trim.
  - *Why:* Moves data onto new or drained drives without stalling foreground
    writes or losing redundancy; builds on the existing `acting_overrides`
    placement support in `proto/cnode` and `rnode`.
- [ ] **Repair QoS pacing integration:**
  - Enforce token-bucket concurrency/bandwidth caps per destination drive and
    rack across `rnode` workers.
  - *Why:* Prevents coordinated repair storms from saturating surviving drives
    after a rack or host loss.

## lfsnode

- [ ] **Cross-chunk `EcStripeGroup` metadata, tail-packing, and compaction:**
  - Persist `EcStripeGroup` descriptors (`blocks/ec/src/reencode.rs`) in
    sharded `lfsnode` metadata, tail-pack cold small files into wide stripes,
    and run a background compactor to reclaim space from partially deleted
    stripes.
  - *Why:* Small files waste capacity under fixed-width erasure coding;
    packing only cold data avoids write amplification on hot mutable files.
- [ ] **`lfsnode`-resolved extent targets:**
  - Return `(chunk_id, targets[0..N], map_epoch)` directly from `lfsnode` on
    extent allocation and lookup so `client/fs` and `dbnode` perform direct
    client-to-`snode` I/O without pulling full `ClusterMap`s.
  - *Why:* Shrinks client memory/control-plane traffic at large drive counts
    while preserving direct data-plane reads and writes.

## dbnode

- [ ] **Live shard rebalancing and migration across hosts:**
  - Add automatic balancing so joining a new `dbnode` pulls hot shards off
    existing hosts instead of moving shards only on drain or failover.
  - *Why:* Current placement recovers cleanly from loss but leaves hot shards
    skewed after horizontal scale-out.
- [ ] **`ShardZero` root metadata CAS scaling:**
  - Reduce contention when high-frequency splits, DDL, and manifest commits
    serialize on the single `ShardZero` root pointer in `cnode` KV.
  - *Why:* Steady-state SQL traffic already scales across `dbnode` lanes; only
    metadata churn hits the single root CAS. Deferred until metadata commit
    rates warrant hierarchical or batched root commits.
- [ ] **Cross-shard 2PC and distributed SQL:**
  - Add multi-shard transactions and distributed joins/global secondary
    indexes on top of the current single-shard ACID engine (cross-shard
    refcount updates already use the exact-once outbox).
  - *Why:* Single-shard transactions avoid two-phase commit latency and
    coordinator failure modes on the common path; multi-shard SQL is deferred
    until workloads require it.
- [ ] **Follower reads and read replicas:**
  - Support stale or bounded-staleness reads from non-owner nodes (currently
    each shard has one active owner lane).
  - *Why:* Adds read-scaling for hot shards without splitting ranges, at the
    cost of replication/staleness semantics that must be explicit.
- [ ] **Online DDL and shard `MERGE`:**
  - Add online `CREATE INDEX` backfill, online `ALTER TABLE` data rewrites,
    and range `MERGE` for under-utilized shards.
  - *Why:* Range splitting handles growth today; online schema changes and
    merging cold ranges keep long-lived clusters compact without downtime.
- [ ] **Wire protocol compatibility, security, and DR:**
  - PostgreSQL/MySQL wire protocol compatibility (native Rust client and CLI
    only today).
  - Multi-tenant RBAC beyond `Principal.tenant_id` checks, mTLS, long-lived
    MVCC snapshot reads for analytical scans, backup/PITR, and multi-region
    WAN replication.
  - *Why:* Deferred outside the core storage/SQL engine until external
    client compatibility and enterprise DR requirements are prioritized.
- [ ] **Shared-crate adoption and minor cleanup:**
  - Replace remaining ad-hoc test mocks in `db/crates/dbnode/tests/` with
    shared helpers as those helpers land (CLI argument parsing already uses
    `morze-cli-args`).
  - Simplify `EngineState::cf_memtable_bytes` (`db/crates/turso-lsm`) from
    `BTreeMap<u32, usize>` to `BTreeSet<u32>` since only keys are read.
  - *Why:* Low-risk hygiene that trims dead map values and duplicate test
    plumbing without changing behavior.

## shinkansen

- [ ] **Real DPDK poll-mode bearer:**
  - Implement a dedicated DPDK bearer once a DPDK-capable NIC testbed is
    available.
  - *Why:* Deferred until target hardware exists; the current `io_uring` batch
    bearer covers kernel-path development and benchmarking cleanly.
- [ ] **Physical HCA / GPUDirect hardware validation:**
  - Validate striped EC/ULRC RDMA scatter-gather reads (`OP_POOL_GET_SHARD_RDMA`)
    and GPU-side partial span recovery on real HCAs (SoftRoCE `rdma_rxe` and
    local CUDA/PyTorch E2E are automated via `//:e2e_local_rdma_gpu`).
  - *Why:* Mock RDMA tests catch protocol bugs deterministically, but real
    verbs/NIC behavior (completion lengths, registration limits, PCIe topology)
    must be verified on hardware before claiming production readiness.
