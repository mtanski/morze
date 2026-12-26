# Client, Snapshot Reader, and CLI

## `morzedb-client`

Synchronous Rust client built on `std::net::TcpStream` with bounded
`(owner_addr, owner_lane)` connection pooling (and a per-host idle cap),
pre-allocation frame length checks, delta-synced `ShardRouter`, and idempotent
retries.

### Connection and Auto-Discovery

```rust
use std::time::Duration;
use morzedb_client::{ClientConfig, MorzeDb};

let db = MorzeDb::connect(ClientConfig {
    anchor_addrs: vec!["127.0.0.1:7100".into()],
    request_timeout: Duration::from_secs(5),
    ..Default::default()
})?;
```

`MorzeDb::connect` syncs `ShardRouteInfo` and `TableGroupInfo` from the anchor
via `syncRoutes`, automatically populating the router from `table_groups`.
To discover live `mdnode` anchors from `cnode`, use
`MorzeDb::connect_via_cnode_anchor(peers, tenant_id, cfg)`, which queries
`morzedb/<tenant_id>/lease/shard0` and `morzedb/<tenant_id>/lease/mdnode/`.

### Typed Parameters and Rows

- `params![]` and `try_params![]` encode values implementing `ToSql`.
- Supported `ToSql` types include `SqlValue`, `i64`, `i32`, `i16`, `u32`, `u64`
  (checked into `i64`), `f64`, `bool`, `&str`, `String`, `&[u8]`, `Vec<u8>`,
  `[u8; 16]`, `&[u8; 16]`, and `Option<T>`.
- Query rows implement `FromSql` / `FromRow` for typed extraction.
- `encode_partition_key(values)` and `db.partition_typed(group, values)` build
  memcomparable partition keys matching `morzedb-turso-lsm::memcmp`.

### Single Statements, `exec_batch`, and Transactions

```rust
use std::time::Duration;
use morzedb_client::params;

let p = db.partition("tenants", b"1");

// Single write / read
p.exec("INSERT INTO tenants (tenant_id, name) VALUES (?1, ?2)", params![1_i64, "acme"])?;
let rows = p.query("SELECT tenant_id, name FROM tenants WHERE tenant_id = ?1", params![1_i64])?;

// Atomic multi-statement batch
let request_id = 1_u64;
let batch = p.exec_batch(
    vec![
        ("INSERT INTO tenants (tenant_id, name) VALUES (?1, ?2)".to_string(), params![2_i64, "beta"]),
        ("INSERT INTO tenants (tenant_id, name) VALUES (?1, ?2)".to_string(), params![3_i64, "gamma"]),
    ],
    request_id,
)?;

// Batched tx() helper (use tx_rmw() for read-modify-write closures that inspect rows)
p.tx(|tx| {
    tx.exec("UPDATE tenants SET name = ?1 WHERE tenant_id = ?2", params!["b2", 2_i64])?;
    Ok(())
})?;

// Read-modify-write transaction returning a value (retries only pre-commit rejections)
let updated: i64 = p.tx_rmw(|tx| {
    let rows = tx.query("SELECT tenant_id FROM tenants WHERE tenant_id = ?1", params![2_i64])?;
    Ok(rows.len() as i64)
})?;

// Interactive transaction with savepoints and rollback-on-drop
let mut itx = p.begin_tx(Duration::from_secs(10))?;
itx.exec("UPDATE tenants SET name = ?1 WHERE tenant_id = ?2", params!["x", 1_i64])?;
itx.begin_savepoint("s1")?;
itx.exec("DELETE FROM tenants WHERE tenant_id = ?1", params![1_i64])?;
itx.rollback_to_savepoint("s1")?;
itx.commit()?;
```

### Scans and Parallel Partition Fan-Out

- `db.scan_range(...)` returns a `RangeScanIter` over `[low_key, high_key)`
  that handles mid-scan shard splits transparently.
- `db.skip_scan_prefixes(...)` returns a `SkipScanIter` yielding distinct
  prefixes of length `prefix_len` starting from `start_key`.
- `db.fan_out_partitions(...)` executes work across multiple partitions in
  parallel.

### Error and Retry Semantics

The client classifies RPC `ErrorCode` responses via `MorzeDbError` and retries
idempotent operations on stale routing (`staleEpoch`, `notOwner`,
`shardSplitting`, `leaseLost`) after refreshing routes from `syncRoutes`.
Requests carry `deadlineMs` and `authToken` in the `RpcRequest` envelope.

## `morzedb-snapshot`

Direct-to-`snode` immutable snapshot reader (`crates/snapshot`) for analytical
and bulk scans without routing data reads through `mdnode` lane reactors:

- `SnapshotHandle::capture(group_id, shard_zero, store, pin_table, now_ms, ttl_ms)`
  freezes all active shard manifests for a table group and pins every manifest
  chunk and referenced SST chunk in `TempPinTable`.
- Fails with `SnapshotError::PinFailed` without evicting live pins if
  `MAX_TEMP_PIN_ENTRIES` would be exceeded.
- Validates manifest CRC32 and bounds cursor reload steps (`MAX_RELOAD_STEPS`).
- Supports direct-to-`snode` split planning and streaming SST reads:
  - `plan_shard_splits(snapshot, cf_id)` returns one reconciled `ShardSplit`
    per shard containing at least one non-empty SST for `cf_id`. Pair each
    split with `SplitReader::from_shard` so L0..Lmax overwrites and tombstones
    reconcile across SSTs.
  - `SplitReader::next_kv` prefetches sequential live `(key, value)` pairs in
    batches (`PREFETCH_BATCH_SIZE = 256`) while reusing a single `LsmCursor` to
    avoid per-row re-seeking.
- Call `release` when finished so pinned chunks become eligible for GC.

## `morzedb-cli`

Interactive REPL and scriptable CLI for embedded (`--local`) and cluster
(`--anchor`) modes. Both `--flag value` and `--flag=value` forms are accepted.

### Command-Line Options

| Flag | Description |
| --- | --- |
| `--local <data_dir>` | Run embedded local mode (default: `./morzedb-data`) |
| `--anchor <addr>` | Connect to a `morzedb` `mdnode` anchor |
| `--cnode-anchor <peers>` | Discover `mdnode` anchors via `cnode` (`[ID=]host:port,...`) |
| `--tenant-id <tenant>` | Tenant namespace used with `--cnode-anchor` (1..=128 ASCII) |
| `-c <sql>` | Execute SQL statement(s) and exit |
| `-f <file.sql>` | Execute SQL statements from file and exit |
| `--mode table\|json\|csv` | Output format mode (default: `table`) |
| `--timeout-ms <ms>` | RPC request timeout in milliseconds |
| `--auth-token <token>` | Authentication token for cluster RPCs (fallback: `MORZEDB_AUTH_TOKEN`) |
| `--timing` | Print execution time after each command |
| `-h`, `--help` | Show usage text |

In `--mode json`, values emit native JSON types (`null`, integer/float numbers,
strings; blobs as `"0x..."` hex strings).

### REPL Slash Commands

| Command | Description |
| --- | --- |
| `\help` | Show slash command help |
| `\quit`, `\q` | Exit `morzedb-cli` |
| `\mode table\|json\|csv` | Change output format mode |
| `\x` | Toggle expanded vertical output mode |
| `\timing on\|off` | Toggle elapsed time reporting |
| `\i <file.sql>` | Execute SQL statements from file (nested include cap: 16) |
| `\groups` | List table groups, strategy, schema version |
| `\tables` | List tables, group, placement, parent |
| `\schema [group]` | Show canonical normalized DDL |
| `\shards [group]` | Show shard IDs, bounds, SST counts |
| `\use <group> <key>` | Set active group and routing key |
| `\shard <id>` | Set active shard ID |
| `\scan <group> <lo> <hi> [limit] [--cf ID]` | Range-scan raw KV pairs (optional column family ID) |
| `\skipscan <group> <plen> <start> [lim] [--cf ID]` | Skip-scan distinct key prefixes (optional column family ID) |
| `\explain route <group> <key>` | Show target shard ID and hex routing key |
| `\split <shard_id> <key>` | Split a shard at the given key |
| `\compact <shard_id> [--cf ID] [--major] [--rewrite-clamped]` | Trigger compaction on a shard |
| `\health` | Show cluster node health |
| `\stats`, `\metrics` | Show cluster or local tablet metrics |
| `\outbox [shard_id]` | Show outbox `pending_count`, `max_outbox_seq`, and `watermarks` |
| `\fsck` | Check shard bound contiguity and health |
