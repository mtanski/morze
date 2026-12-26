# morzedb

A distributed, shared-nothing transactional SQL tablet database built on
`morze` storage, logging, and reactor primitives.

## Documentation

- [Architecture](docs/architecture.md) -- crate layout, sans-IO core vs `mdnode` lanes, `cnode` keys, `Shard 0`, `TABLE GROUP`, splits, failover, outbox & GC
- [Storage and Wire Formats](docs/storage-format.md) -- `MZMF` v2 manifest, `MZST` v2 SSTable, `memcomparable` keys, `MDBC` v2 WAL, `morzedb_rpc.capnp`
- [Client, Snapshot Reader, and CLI](docs/client-and-cli.md) -- `morzedb-client`, `morzedb-snapshot`, `morzedb-cli` options and slash commands
- [Operations Guide](docs/operations.md) -- `mdnode.toml`, `morze-metrics`, `morze-logging`, `morze-auth`, `morzedb-fsck`, `morzedb-bench`, syscall gate

## Architecture

- **Storage engine (`morze-lsm` + `morzedb-turso-lsm`):**
  Pure-Rust `turso_core 0.8.4` wired through a minimal `RowStorageEngine`
  hook to store SQL rows directly in `morze-lsm` column families using
  `MZST` v2 SSTables (prefix-delta LEB128, LZ4 block compression, restart
  points every 16 keys), `MZMF` v2 manifests, and `memcomparable` keys
  (including compact `i64`/`bool` and `DESC` inversion). Transactions write
  atomic `MDBC` v2 commit batches to `morze-log` with embedded
  `request_id`/`tx_seq`/`rows_affected`/`response_kind`
  (`Exec`/`ExecBatch`/`TxCommit`), CRC32 validation before allocation,
  and zero-copy crash-tail replay.
- **Multi-CF table groups (`morzedb-sql`):**
  A `TABLE GROUP` is the unit of sharding, ownership, WAL, and splitting:
  - Inlined (`INTERLEAVE IN PARENT`): parent, child, and local index rows
    share a CF and live physically adjacent in the same SST block.
  - Co-located un-inlined (`IN TABLE GROUP`): separate CFs inside the same
    shard manifest with zero block mixing, correlated zero-copy `SPLIT AT`,
    shared single-shard ACID WAL, and `O(1)` `DROP TABLE` CF drop.
  - Single-tablet (`SHARD BY NONE`): multiple small tables in one tablet.
- **Control & data plane (`morzedb-proto`, `morzedb-mdnode`):**
  - `cnode` Raft stores only tenant-namespaced cluster topology, host session
    leases (`morzedb/<tenant_id>/...`), and the root pointer to `Shard 0`.
  - `Shard 0` holds table groups, shard bounds/owners/epochs, `LogManifest`
    pointers (`ShardZeroLogManifestStore`), and `sys_shared_sst_refs`.
  - `mdnode` runs shared-nothing `io_uring` lane threads (`laneio::LaneRuntime`,
    `TcpSource::bind_reuseport`) with an `N x N` lock-free `rtrb` cross-lane
    steering mesh, multiplexed `reactor::GenericFiber` connections,
    lane-local `PreparedStmtCache` (cap 128), `ExecBatch`/`QueryOutbox`/`Drain`
    RPCs, lane-local route caches invalidated by generation counter, bounded
    TCP framing, `(shard_id, request_id)` dedupe, CLOCK idle-shard eviction,
    short-TTL interactive transactions, background `Compact`/`AutoSplit`/
    `DrainOutbox`/`TempPin`/`GcManifests` workers, optional off-lane Tier-2
    local NVMe CRC32 read cache, and an isolated host-lease renewal thread.
  - Observability and auth via `morze-metrics` (`/metrics`, `/metrics/lanes`,
    `/healthz`, `/readyz`), `morze-logging` (zero-alloc `rtrb` ring,
    `POST /debug/log-level`, `/debug/logs`), and `morze-auth`
    (single-tenant `Principal.tenant_id` check).
- **Dead-data cleanup, snapshots & exact-once outbox:**
  Streaming `BinaryHeap` k-way merge compaction, tombstone-ratio trigger,
  cold-sibling clamped-SST rewrite, `sys_shared_sst_refs` `2 -> 1 -> 0` GC,
  `LogWriter::trim_before`, grace-delayed manifest GC, synchronous durable
  `TempPinTable` ACKs, watermark-deduped `OutboxDrainer` (deferring `-1`
  deltas that would drop a refcount below zero until the causal `+1` arrives),
  and `morzedb-snapshot` (`plan_shard_splits` + batched
  `SplitReader::next_kv`).
- **Clients & tools:**
  - `morzedb-client`: typed Rust client with `--cnode-anchor` discovery
    (`connect_via_cnode_anchor`), typed `encode_partition_key` /
    `partition_typed`, `params![]` / `try_params![]`, `ToSql`/`FromSql`/
    `FromRow`, `exec_batch`, batched `tx()`, read-modify-write `tx_rmw()`,
    interactive `begin_tx()` with savepoints and rollback-on-drop, delta-synced
    `ShardRouter`, `(owner_addr, owner_lane)` connection pool grouping,
    transparent retries, mid-scan-split-safe `scan_range`/`skip_scan_prefixes`,
    parallel `fan_out_partitions`, and admin APIs.
  - `morzedb-cli`: interactive REPL and scriptable CLI (`--local`, `--anchor`,
    and `--cnode-anchor` + `--tenant-id`) with `table|json|csv` output,
    `MORZEDB_AUTH_TOKEN` fallback, `\timing`, `\x`, `\i`, and slash commands.
  - `morzedb-fsck`: cluster metadata, manifest CRC, shard coverage, shared
    refcount, watermark auditor, and live `--gc-orphans --seen-state <path>`
    using `SnodeClient::list_pool_chunks`, `TempPinTable`, and `OutboxBarrier`
    (`--assume-outbox-caught-up`).
  - `morzedb-bench`: generic workload generator (`oltp-kv`, `range-scan`,
    `skip-scan`, `split-under-load`).

## Repository Layout

```text
models/                    # Quint models (split/failover, outbox/GC, Shard 0)
proto/morzedb_rpc.capnp    # Cap'n Proto RPC schema
docs/                      # Architecture, formats, client/CLI, operations docs
scripts/capped.sh          # Hard MemoryMax cgroup test/bench wrapper
scripts/check-hotpath-syscalls.sh # Lane reactor syscall gate
scripts/gen-capnp.sh       # Cap'n Proto Rust codegen sync script
scripts/quint.sh           # Quint parse/typecheck/invariant/witness runner
vendor/turso_core/         # Vendored turso_core 0.8.4 with RowStorageEngine hook
crates/
  turso-lsm/               # memcomparable codec, MDBC v2 WAL, overlay, CursorTrait
  sql/                     # Extended DDL parser, catalog, UDFs, LocalTablet
  proto/                   # Bounded Cap'n Proto codecs + drift & fuzz tests
  mdnode/                  # Multi-lane server, cleanup, outbox, chaos tests
  snapshot/                # Pinned immutable snapshots & direct snode reader
  client/                  # Ergonomic Rust client + live TCP integration tests
  cli/                     # morzedb-cli (--local and --anchor)
  fsck/                    # morzedb-fsck integrity & barrier-GC tool
  bench/                   # morzedb-bench generic workload generator
```

## Build & Test

Every test, benchmark, and server process runs under `scripts/capped.sh`:

```bash
# Run full workspace tests (Cargo or Bazel)
./scripts/capped.sh -m 6G -- cargo test --workspace --offline
./scripts/capped.sh -m 6G -- bazel test --jobs=4 --test_output=errors //...

# Build binaries
cargo build --release --workspace

# Regenerate Cap'n Proto code after editing proto/morzedb_rpc.capnp
./scripts/gen-capnp.sh
```

## `morzedb-client` Quickstart

```rust
use std::time::Duration;
use morzedb_client::{params, ClientConfig, MorzeDb};

let db = MorzeDb::connect(ClientConfig {
    anchor_addrs: vec!["127.0.0.1:7100".into()],
    request_timeout: Duration::from_secs(5),
    ..Default::default()
})?;

db.exec_ddl("CREATE TABLE tenants (tenant_id INT PRIMARY KEY, name TEXT)")?;

let p = db.partition("tenants", b"1");
p.exec("INSERT INTO tenants (tenant_id, name) VALUES (?1, ?2)", params![1_i64, "acme"])?;
let rows = p.query("SELECT tenant_id, name FROM tenants WHERE tenant_id = ?1", params![1_i64])?;

// Interactive transaction with savepoint and rollback-on-drop
let mut tx = p.begin_tx(Duration::from_secs(10))?;
tx.exec("UPDATE tenants SET name = ?1 WHERE tenant_id = ?2", params!["beta", 1_i64])?;
tx.begin_savepoint("s1")?;
tx.exec("DELETE FROM tenants WHERE tenant_id = ?1", params![1_i64])?;
tx.rollback_to_savepoint("s1")?;
tx.commit()?;
```

## CLI & Tooling Examples

```bash
# Local embedded mode
./scripts/capped.sh -m 4G -- cargo run -p morzedb-cli -- --local /tmp/morzedb-local \
  --mode json -c "CREATE TABLE kv (k INT PRIMARY KEY, v TEXT); INSERT INTO kv VALUES (1, 'ok'); SELECT * FROM kv;"

# Cluster mode
./scripts/capped.sh -m 4G -- cargo run -p morzedb-cli -- --anchor 127.0.0.1:7100

# Benchmark on tmpfs
./scripts/capped.sh -m 6G -- cargo run --release -p morzedb-bench -- \
  --workload oltp-kv --ops 1000 --keys 200
```

Useful REPL slash commands: `\groups`, `\tables`, `\schema [group]`,
`\shards [group]`, `\explain route <group> <key>`, `\split <shard_id> <key>`,
`\compact <shard_id> [--rewrite-clamped]`, `\scan`/`\skipscan ... [--cf ID]`,
`\stats`/`\metrics`, `\outbox [shard_id]`, `\health`, `\fsck`,
`\mode table|json|csv`, `\timing on|off`, `\quit`.

## Current Scope Boundaries

- Single-shard ACID transactions only (no cross-shard 2PC or distributed SQL
  joins/GSI; cross-shard refcount updates use the exact-once outbox).
- No online `CREATE INDEX` backfill or online `ALTER TABLE` data rewrites.
- No shard `MERGE`, automatic shard rebalancing, or follower reads.
- Native Rust client and CLI only (no PostgreSQL/MySQL wire protocol).
- Single-tenant `Principal.tenant_id` check only; no full multi-tenant RBAC,
  mTLS, backup/PITR, or multi-region WAN replication.
- `vendor/turso_core` remains vendored in-tree until extracted to a pinned git
  fork.
