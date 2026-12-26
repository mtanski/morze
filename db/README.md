# morzedb

A distributed, shared-nothing transactional SQL tablet database built on
`morze` storage, logging, and reactor primitives.

## Architecture

- **Storage engine (`morze-lsm` + `morzedb-turso-lsm`):**
  Pure-Rust `turso_core 0.8.4` wired through a minimal `RowStorageEngine`
  hook to store SQL rows directly in `morze-lsm` column families using
  `memcomparable` keys (`NULL`, exact `i64`/`f64`, escaped `TEXT`/`NOCASE`,
  `BLOB`, and `DESC`). Transactions write atomic `MDBC` commit batches to
  `morze-log` with CRC32 validation before allocation and crash-tail replay.
- **Multi-CF table groups (`morzedb-sql`):**
  A `TABLE GROUP` is the unit of sharding, ownership, WAL, and splitting:
  - Inlined (`INTERLEAVE IN PARENT`): parent, child, and local index rows
    share a CF and live physically adjacent in the same SST block.
  - Co-located un-inlined (`IN TABLE GROUP`): separate CFs inside the same
    shard manifest with zero block mixing, correlated zero-copy `SPLIT AT`,
    shared single-shard ACID WAL, and `O(1)` `DROP TABLE` CF drop.
  - Single-tablet (`SHARD BY NONE`): multiple small tables in one tablet.
- **Control & data plane (`morzedb-proto`, `morzedb-mdnode`):**
  - `cnode` Raft stores only cluster topology, one host session lease per
    `mdnode`, and the root pointer to `Shard 0`.
  - `Shard 0` holds table groups, shard bounds/owners/epochs, `LogManifest`
    pointers (`ShardZeroLogManifestStore`), and `sys_shared_sst_refs`.
  - `mdnode` runs shared-nothing lanes with pooled `reactor::Fiber` handlers,
    lane-local route caches invalidated by generation counter, bounded TCP
    framing (`4 MiB`), `(shard_id, request_id)` dedupe, CLOCK idle-shard
    eviction, short-TTL interactive transactions, and an isolated host-lease
    renewal thread.
- **Dead-data cleanup & exact-once outbox:**
  Streaming `BinaryHeap` k-way merge compaction, tombstone-ratio trigger,
  cold-sibling clamped-SST rewrite, `sys_shared_sst_refs` `2 -> 1 -> 0` GC,
  `LogWriter::trim_before`, grace-delayed manifest GC, `TempPinTable`, and
  watermark-deduped `OutboxDrainer`.
- **Clients & tools:**
  - `morzedb-client`: typed Rust client with `params![]` / `try_params![]`,
    `ToSql`/`FromSql`/`FromRow`, batched `tx()`, interactive `begin_tx()`
    with savepoints and rollback-on-drop, delta-synced `ShardRouter`,
    transparent retries, mid-scan-split-safe `scan_range`/`skip_scan_prefixes`,
    and admin APIs.
  - `morzedb-cli`: interactive REPL and scriptable CLI (`--local` and
    `--anchor`) with `table|json|csv` output, `\timing`, and slash commands.
  - `morzedb-fsck`: cluster metadata, manifest CRC, shard coverage, shared
    refcount, watermark, and age-guarded `--gc-orphans` auditor.
  - `morzedb-bench`: generic workload generator (`oltp-kv`, `range-scan`,
    `skip-scan`, `split-under-load`).

## Repository Layout

```text
proto/morzedb_rpc.capnp    # Cap'n Proto RPC schema
scripts/capped.sh          # Hard MemoryMax cgroup test/bench wrapper
scripts/gen-capnp.sh       # Cap'n Proto Rust codegen sync script
vendor/turso_core/         # Vendored turso_core 0.8.4 with RowStorageEngine hook
crates/
  turso-lsm/               # memcomparable codec, MDBC WAL, overlay, CursorTrait
  sql/                     # Extended DDL parser, catalog, UDFs, LocalTablet
  proto/                   # Bounded Cap'n Proto codecs + drift & fuzz tests
  mdnode/                  # Multi-lane server, cleanup, outbox, chaos tests
  client/                  # Ergonomic Rust client + live TCP integration tests
  cli/                     # morzedb-cli (--local and --anchor)
  fsck/                    # morzedb-fsck integrity & orphan GC tool
  bench/                   # morzedb-bench generic workload generator
```

## Build & Test

Every test, benchmark, and server process runs under `scripts/capped.sh`:

```bash
# Run full workspace tests
./scripts/capped.sh -m 6G -- cargo test --workspace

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
`\compact <shard_id> [--rewrite-clamped]`, `\outbox [shard_id]`, `\health`,
`\fsck`, `\mode table|json|csv`, `\timing on|off`, `\quit`.

## Current Scope Boundaries

- Single-shard ACID transactions only (no cross-shard 2PC or distributed SQL
  joins/GSI; cross-shard refcount updates use the exact-once outbox).
- No online `CREATE INDEX` backfill or online `ALTER TABLE` data rewrites.
- No shard `MERGE`, automatic shard rebalancing, or follower reads.
- Native Rust client and CLI only (no PostgreSQL/MySQL wire protocol).
- No built-in authN/authZ, mTLS, backup/PITR, Prometheus HTTP exporter, or
  multi-region WAN replication.
