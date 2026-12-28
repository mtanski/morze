# Database Roadmap / TODO (`db/` / `dbnode`)

Open items and current scope boundaries for `morzedb`.

## Priority (Next Up)
- [ ] **Wire `SnodeFiberReactor` (`AsyncSnodeClient` on `lane.ring`) into `dbnode` lane WAL & cold SST reads:**
  - Replace synchronous `SnodeClient` calls on cold SST misses and WAL appends by yielding `GenericFiber` onto `SnodeFiberReactor` sharing `lane.ring` with an explicit cap on concurrent suspended fibers.
- [ ] **Async foreground Tier-2 `NvmeReadCache` reads/fills:**
  - Drive `NvmeReadCache` (`db/crates/dbnode/src/nvme_cache.rs`) via `lane.ring` (`io_uring` file I/O) or `GenericFiber` offload instead of off-lane `bg_worker` only.

## Current Scope Boundaries & Scaling Gaps
These capabilities are **not yet implemented or automatic**:
- [ ] **Live shard rebalancing / migration across `dbnode` hosts:**
  - Shards currently move only on drain/failover; adding a new `dbnode` does not automatically pull hot shards off existing nodes.
- [ ] **`ShardZero` root metadata CAS scaling:**
  - Steady-state SQL reads/writes scale linearly across `dbnode`s, but high-frequency splits, DDL, and manifest commits serialize on the single `ShardZero` root pointer in `cnode` KV.
- [ ] **Cross-shard 2PC & distributed SQL:**
  - Single-shard ACID transactions only (no cross-shard 2PC or distributed SQL joins/GSI; cross-shard refcount updates use the exact-once outbox).
- [ ] **Follower reads / read replicas:**
  - Each shard currently has a single active owner lane.
- [ ] **Online DDL & shard `MERGE`:**
  - No online `CREATE INDEX` backfill, online `ALTER TABLE` data rewrites, or shard `MERGE` for under-utilized ranges.
- [ ] **Wire protocol & enterprise security/DR:**
  - Native Rust client and CLI only (no PostgreSQL/MySQL wire protocol).
  - Single-tenant `Principal.tenant_id` check only; no full multi-tenant RBAC, mTLS, MVCC snapshot reads for long analytical scans, backup/PITR, or multi-region WAN replication.

## Cleanup & Follow-Ups
- [ ] **Switch `db/crates/dbnode/src/lane/` live reload call site** from `install_manifest()` to `replace_manifest_preserve_memtables()` so `install_manifest()` can be restricted to construction only.
- [ ] **Adopt shared `morze` platform crates (`morze-coord`, `morze-testkit`, `morze-cli-args`)** inside `db/` crates and replace remaining ad-hoc test mocks in `db/crates/dbnode/tests/`.
- [ ] **Avoid spinning on sustained `mesh_retry` backpressure** (`db/crates/dbnode/src/server/driver.rs`).
- [ ] **Log unexpected `Err(e)` from `TcpSource::attach_reuseport_cbpf`.**
- [ ] **Align `DbnodeConfig::default().manifest_gc_grace_ms` (`5_000`)** with `cleanup::DEFAULT_MANIFEST_GC_GRACE_MS` (`30_000`).
- [ ] **Deduplicate `strip_leading_comments` / `quote_ident`** in `db/crates/cli/src/backend.rs` and `db/crates/dbnode/src/lane/sql_helpers.rs` onto `morzedb_sql`.
- [ ] **Convert `EngineState::cf_memtable_bytes` map values to `dirty_cfs: BTreeSet<u32>`.**
- [ ] **Split remaining large files:** `db/crates/cli/src/backend.rs`, `db/crates/dbnode/src/meta.rs`, `db/crates/client/src/client.rs`.
- [ ] **Deduplicate `now_ms()` helpers** across `db/`.
