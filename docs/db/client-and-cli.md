# morzedb Clients, CLI, and Benchmark

## 1. Client Library (`morzedb-client`)

The `morzedb-client` crate provides three execution models. All three share
`DbClientConfig`, `RouteTable`, bounded exponential-backoff `RetryPolicy`,
`DbClientError`, and collision-free `client_instance_id` generation for
idempotent writes:

| Client | Execution model | Use case |
| --- | --- | --- |
| `MorzeDbClient` | Blocking synchronous (`&mut self`) with `TxHandle` | CLIs, tools, and worker threads |
| `FiberDbReactor` / `FiberDbClient` | Single-threaded stackful fibers sharing a caller-owned `Arc<laneio::Ring>` | Co-located fiber services and shared-nothing lane reactors |
| `TokioDbClient` (`feature = "tokio"`) | Async `Clone + Send + Sync` handle backed by a dedicated driver thread | Tokio applications |

Shared behavior across all three clients:

- Every `exec`, `exec_batch`, `tx_commit`, `ddl`, `split_shard`, and
  `temp_pin` carries `(client_instance_id, request_id)` for idempotent
  retries.
- `refresh_routes` paginates `SyncRoutes` in ascending `(route_epoch, shard_id)`
  order and returns an error on failure instead of retaining stale routes.
- `query_all` rejects `has_more = true` responses whose `next_cursor` is empty
  or does not advance.

### Blocking Example (`MorzeDbClient` and `TxHandle`)

```rust
use std::net::SocketAddr;
use std::time::Duration;

use morzedb_client::{DbClientConfig, MorzeDbClient, SqlValue};

let addr: SocketAddr = "127.0.0.1:9400".parse()?;
let cfg = DbClientConfig::new(vec![addr])
    .with_tenant_id("default")
    .with_auth_token(b"replace-with-cluster-secret".to_vec())
    .with_request_timeout(Duration::from_secs(10));

let mut client = MorzeDbClient::connect(cfg)?;
client.refresh_routes()?;

let _ver = client.ddl("default", "CREATE TABLE kv (k INTEGER PRIMARY KEY, v TEXT);")?;
let _res = client.exec(
    1,
    "INSERT INTO kv (k, v) VALUES (?1, ?2);",
    vec![SqlValue::Int(1), SqlValue::Text("hello".to_string())],
)?;

let mut tx = client.begin_tx(1)?;
tx.step(
    "INSERT INTO kv (k, v) VALUES (?1, ?2);",
    vec![SqlValue::Int(2), SqlValue::Text("world".to_string())],
)?;
let _tx_seq = tx.commit()?;

let rows = client.query_all(1, "SELECT k, v FROM kv ORDER BY k;", vec![], 256)?;
assert_eq!(rows.rows.len(), 2);
```

### Fiber Example (`FiberDbReactor` and `FiberDbClient`)

```rust
use std::net::SocketAddr;

use morze_client_core::now_ms;
use morzedb_client::{DbClientConfig, FiberDbReactor, SqlValue};

let addr: SocketAddr = "127.0.0.1:9400".parse()?;
let cfg = DbClientConfig::new(vec![addr])
    .with_tenant_id("default")
    .with_auth_token(b"replace-with-cluster-secret".to_vec());

let mut reactor: FiberDbReactor<usize> = FiberDbReactor::standalone(cfg)?;
reactor.spawn(|db| {
    db.refresh_routes().expect("routes");
    let _ = db.ddl("default", "CREATE TABLE items (id INTEGER PRIMARY KEY);");
    db.exec(1, "INSERT INTO items VALUES (?1);", vec![SqlValue::Int(1)])
        .expect("exec");
    let page = db
        .query(1, "SELECT id FROM items;", vec![], 64, &[])
        .expect("query");
    page.rows.len()
}, now_ms());

while reactor.pending_count() > 0 {
    reactor.drive_once(now_ms());
}
let counts = reactor.take_finished();
assert_eq!(counts, vec![1]);
```

To share a lane reactor's `Arc<laneio::Ring>`, construct the reactor with
`FiberDbReactor::new(cfg, ring)`.

### Tokio Example (`TokioDbClient`, `feature = "tokio"`)

```rust
use std::net::SocketAddr;

use morzedb_client::{DbClientConfig, SqlValue, TokioDbClient};

let addr: SocketAddr = "127.0.0.1:9400".parse()?;
let cfg = DbClientConfig::new(vec![addr])
    .with_tenant_id("default")
    .with_auth_token(b"replace-with-cluster-secret".to_vec());

let client = TokioDbClient::connect(cfg)?;
client.refresh_routes().await?;
client
    .ddl("default", "CREATE TABLE kv (k INTEGER PRIMARY KEY, v TEXT);")
    .await?;
client
    .exec(
        1,
        "INSERT INTO kv VALUES (?1, ?2);",
        vec![SqlValue::Int(1), SqlValue::Text("async".to_string())],
    )
    .await?;
let res = client
    .query_all(1, "SELECT k, v FROM kv ORDER BY k;", vec![], 256)
    .await?;
assert_eq!(res.rows.len(), 1);
```

## 2. `morzedb-cli`

`morzedb-cli` provides an interactive SQL shell, a single-node offline engine,
and database-level metadata verification (`fsck`). Line input uses `BufRead`
and `Write` without `rustyline`. Command-line usage errors exit with code
`2`.

### SYNOPSIS

```text
morzedb-cli [OPTIONS] [COMMAND]
morzedb-cli fsck [OPTIONS]
```

### OPTIONS

| Flag | Default | Description |
| --- | --- | --- |
| `--dbnode <ADDR>` | none | Target `dbnode` UDP address (cluster mode; conflicts with `--local`) |
| `--cnode-anchor <PATH>` | none | Path to the `cnode` anchor JSON file (conflicts with `--cnode-peers`) |
| `--cnode-peers <PEERS>` | none | Comma-separated `cnode` peers (for example, `1=127.0.0.1:7001,2=127.0.0.1:7002`) |
| `--tenant <ID>` | `default` | Tenant identifier |
| `--auth-token <TOKEN>` | `$MORZEDB_AUTH_TOKEN` | Authentication token |
| `--local <DIR>` | none | Embedded local database directory (single-node offline mode) |
| `--exec <SQL>` | none | Execute a single SQL string and exit |
| `--file <PATH>` | none | Execute SQL statements from a file and exit |
| `--format <FMT>` | `table` | Output format: `table`, `json`, or `csv` |
| `--shard-id <ID>` | `1` | Active shard ID for cluster SQL operations |
| `--group <NAME>` | `default` | Default table group name for DDL operations |

#### `fsck` Options

| Flag | Default | Description |
| --- | --- | --- |
| `--cnode-anchor <PATH>` | none | Path to `cnode` anchor JSON file (conflicts with `--cnode-peers`) |
| `--cnode-peers <PEERS>` | none | Comma-separated `cnode` peers |
| `--tenant <ID>` | `default` | Tenant identifier |
| `--auth-token <TOKEN>` | `$MORZEDB_AUTH_TOKEN` | Cluster authentication token |
| `--json` | `false` | Emit one JSON object (embedding `orphan_gc` when `--gc-orphans` is set) |
| `--gc-orphans` | `false` | Scan for unreferenced snapshots, manifests, and SSTables (dry-run by default) |
| `--apply` | `false` | Delete eligible unpinned orphans found by `--gc-orphans` |
| `--seen-state <PATH>` | none | JSON state file tracking first-seen timestamps for two-pass GC |
| `--gc-grace-ms <MS>` | `30000` | Minimum elapsed time between observations before `--apply` deletes an orphan |

### EXAMPLES

```bash
# Cluster SQL query returning JSON
export MORZEDB_AUTH_TOKEN="replace-with-cluster-secret"
morzedb-cli --dbnode 127.0.0.1:9400 --tenant default --format json \
  --exec "SELECT k, v FROM kv ORDER BY k;"

# Execute a schema/seed script file against shard 1 in group "app"
morzedb-cli --dbnode 127.0.0.1:9400 --group app --shard-id 1 --file schema.sql

# Offline single-node local scratch database
morzedb-cli --local /tmp/morzedb-scratch \
  --exec "CREATE TABLE t (id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1); SELECT * FROM t;"

# DB-level metadata consistency check (plus separate LFS chunk check)
morzedb-cli fsck --cnode-anchor /etc/morze/anchor.json --tenant default --json
morze-ctl fs fsck --cnode-anchor /etc/morze/anchor.json

# Two-pass orphan GC (dry-run without --apply; respects persisted temp_pins.bin)
morzedb-cli fsck --cnode-anchor /etc/morze/anchor.json --tenant default \
  --gc-orphans --apply --seen-state /var/lib/morze/fsck-seen.json --json
```

### Statement Splitting and Classification

`morzedb_sql::split_statements` splits input scripts while preserving
`CREATE [TEMP] TRIGGER ... BEGIN ... END` bodies, including nested
`CASE ... END` expressions.

Statement classification uses `morzedb_sql::strip_leading_comments` and
`turso_parser::lexer::Lexer`. Only read-only queries (`SELECT`, `VALUES`,
read-only `WITH ... SELECT/VALUES`, and `EXPLAIN` over a read-only query)
route to the `Query` RPC. `WITH ... INSERT/UPDATE/DELETE/REPLACE` and any
statement containing `RETURNING` route to `Exec`.

### REPL Dot Commands

| Command | Mode | Action |
| --- | --- | --- |
| `.tables` | cluster, local | List tables |
| `.routes` | cluster | Refresh and display shard routes |
| `.checkpoint` | cluster, local | Compact the active shard (cluster) or flush SSTables and truncate the WAL (local) |
| `.shard <id>` | cluster | Switch the active shard ID |
| `.group <name>` | cluster | Switch the default table group |
| `.format <table\|json\|csv>` | cluster, local | Switch the output format |
| `.help` | cluster, local | Print the dot-command summary |
| `.quit` / `.exit` | cluster, local | Exit the REPL |

### Database-Level `fsck` Checks

`morzedb-cli fsck` fails closed on unreadable `cnode` or `lfs` state and
performs the following checks:

1. Verifies the `ShardZero` root pointer (`MDR2`) and snapshot (`MDS0`) CRC32
   values, monotonic IDs (`next_group_id`, `next_shard_id`, `next_ddl_seq`),
   and non-overlapping active shard key ranges per table group.
2. Verifies that every active shard's `cnode` `manifest_ptr` (`MDFP`) points
   to a readable, CRC32-valid LFS manifest (`MDMF`) whose `MZMF` v2 SSTable
   references exist on LFS and pass footer validation.
3. Verifies `SYS_META_CF_ID` outbox watermark format and pending-outbox
   consistency when system-meta SSTables are present.
4. When `--gc-orphans` is passed and metadata checks succeed, scans
   `shard0/snapshots/`, shard `manifests/`, and shard `sst/` (including
   `p<pool_id>/` subdirectories) for files unreferenced by `ShardZero` and live
   shard manifests. Paths or filenames pinned in
   `/morzedb/<tenant>/shard0/temp_pins.bin` are skipped.
5. With `--json`, emits a single JSON object containing `orphan_gc`.
6. With `--apply`, deletes an unpinned orphan only after it is observed across
   two passes separated by `--gc-grace-ms`. Passing `--apply` with
   `--gc-grace-ms > 0` requires `--seen-state <PATH>`.

`morzedb-cli fsck` inspects database metadata only. Run `morze-ctl fs fsck`
separately to verify underlying LFS chunk and extent integrity.

## 3. `morzedb-bench`

`morzedb-bench` executes end-to-end OLTP workloads against an external cluster
(`--dbnode`) or in self-contained `--embedded-lfs` mode, which starts an
in-process `cnode`, `ExtentFs` `snode`, `lfsnode`, and multi-lane `dbnode` on
`tmpfs`.

### SYNOPSIS

```text
morzedb-bench [OPTIONS]
```

### OPTIONS

| Flag | Default | Description |
| --- | --- | --- |
| `--dbnode <ADDR>` | none | Target `dbnode` UDP address (conflicts with `--embedded-lfs`) |
| `--embedded-lfs` | `false` | Spawn an in-process `cnode`, `ExtentFs` `snode`, `lfsnode`, and `dbnode` |
| `--embedded-lanes <N>` | `2` | Number of `dbnode` lanes in `--embedded-lfs` mode |
| `--tenant <ID>` | `default` | Tenant identifier |
| `--auth-token <TOKEN>` | `$MORZEDB_AUTH_TOKEN` | Authentication token |
| `--shard-id <ID>` | `1` | Target shard ID |
| `--group <NAME>` | `bench` | Table group name used when creating `bench_kv` |
| `--workload <MODE>` | `mixed` | `point-read`, `point-write`, `mixed`, or `scan` |
| `--rows <N>` | `100` | Number of rows to seed |
| `--ops <N>` | `500` | Total workload operations to execute |
| `--threads <N>` | `1` | Concurrent client threads |
| `--read-ratio <F>` | `0.8` | Fraction of reads in the `mixed` workload (`[0.0, 1.0]`) |
| `--value-bytes <N>` | `64` | Value payload size in bytes |
| `--timeout-ms <MS>` | `10000` | Per-RPC timeout in milliseconds |
| `--skip-seed` | `false` | Skip table creation and initial seeding |
| `--json` | `false` | Emit JSON output instead of human-readable text |

### EXAMPLES

```bash
# Self-contained embedded LFS benchmark
morzedb-bench --embedded-lfs --embedded-lanes 2 \
  --workload mixed --rows 200 --ops 2000 --threads 4 --json

# External cluster point-read benchmark
MORZEDB_AUTH_TOKEN="replace-with-cluster-secret" \
morzedb-bench --dbnode 127.0.0.1:9400 --tenant default \
  --workload point-read --rows 1000 --ops 10000 --threads 8 --skip-seed
```

Both seeding and workload worker clients propagate the configured `tenant_id`
and `auth_token`. Output reports `ops`, `ops_per_sec`, `p50_us`, `p95_us`,
`p99_us`, `errors`, and `retries`.

## See Also

[README.md](README.md), [sql.md](sql.md), [operations.md](operations.md).
