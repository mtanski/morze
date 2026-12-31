# morzedb SQL Dialect, Differences, and Limits

`morzedb` executes SQL using `turso_core` and `turso_parser` (the SQLite
dialect) over `LaneRowEngine` and `morze-lsm` rather than SQLite's local
B-tree pager. This manual specifies the Morze SQL extensions, differences and
restrictions relative to SQLite, and protocol, query, and storage limits.

## 1. Base Dialect and Value Types

SQL syntax and execution semantics follow SQLite via `turso_parser` and
`turso_core`. On the wire (`morzedb-proto`), values use five variants:

- `Null`
- `Int(i64)`
- `Real(f64)` (IEEE-754 passthrough on the wire; `NaN` binds as `Null` on
  execution via `sql_value_to_turso`)
- `Text(String)` (valid UTF-8)
- `Blob(Vec<u8>)`

Identifiers are quoted with double quotes (`quote_ident`), escaping each
embedded `"` as `""`. Block comments (`/* ... */`) do not nest, matching
SQLite.

## 2. Morze SQL Extensions

The parser in `db/crates/sql/src/ddl.rs` and `db/crates/sql/src/ddl_parse.rs`
accepts the following extensions:

```sql
-- Group related tables under one sharding strategy (HASH default, RANGE, or NONE)
CREATE TABLE GROUP accounts SHARD BY RANGE;

-- Composite partition + clustering primary key (DESC rejected in partition list)
CREATE TABLE balances (
  tenant_id INTEGER NOT NULL,
  acct_id   INTEGER NOT NULL,
  ts        INTEGER NOT NULL,
  amount    INTEGER NOT NULL,
  PRIMARY KEY ((tenant_id, acct_id), ts DESC)
) IN TABLE GROUP accounts WITHOUT ROWID, STRICT;

-- Share the parent table's column family (child partition prefix must match parent PK)
CREATE TABLE entries (
  tenant_id INTEGER NOT NULL,
  acct_id   INTEGER NOT NULL,
  entry_id  INTEGER NOT NULL,
  delta     INTEGER NOT NULL,
  PRIMARY KEY ((tenant_id, acct_id), entry_id)
) INTERLEAVE IN PARENT balances;

-- Truncate via fast DropCf when table owns its CF exclusively, or ClearPrefix if shared
TRUNCATE TABLE entries;

-- Manual shard split and compaction commands
SPLIT AT (1000) ON accounts;
ALTER TABLE GROUP accounts SPLIT AT (2000, 3000);
COMPACT SHARD 1;
COMPACT SHARD 1 REWRITE CLAMPED;
```

Extension semantics:

- `SHARD BY` on `CREATE TABLE ... IN TABLE GROUP <g>` must match the group's
  declared strategy. Mismatched strategies are rejected.
- `CREATE TABLE ... WITHOUT ROWID` and `STRICT` (comma-separated) are
  accepted and preserved in the normalized SQLite DDL.
- Strict typing is enforced by default on inserts for declared `INT`, `REAL`,
  `TEXT`, and `BLOB` columns (`NULL` and `INT` into `REAL` are permitted;
  mismatched types are rejected with `ErrorCode::SqlError`).
- `INTERLEAVE IN PARENT <parent>` assigns the child a CF-scoped `table_id`
  (`0x0400..=0xFBFF`) inside the parent's column family and latches `inlined`
  on the parent CF. Keys use the interleaved layout
  `encode(parent_pk) || table_id (u16 BE) || encode(child_pk)` so parent rows
  and their children are physically adjacent. Attaching a child to a non-empty
  parent that was not already inlined is rejected. `WITHOUT ROWID` interleaved
  hierarchies support parent-boundary shard splits; `SHARD BY HASH` groups with
  tables and tables with secondary or implicit auto-indexes fail closed.
- `TRUNCATE TABLE` emits `DropCf` when the table owns its column family
  exclusively, and `ClearPrefix` when the column family is shared with
  interleaved tables or secondary indexes.
- `db/crates/sql/src/udf.rs` provides the pure-Rust helper
  `morze_next_prefix`.

## 3. Differences and Restrictions

### Single Statement per RPC

`db/crates/dbnode/src/lane/sql_helpers.rs` (`classify_sql`) rejects
multi-statement strings (`SqlKind::MultiStmt`) on `Query`, `Exec`, `ExecBatch`
entries, and `TxStep`. The sole exception is a `BEGIN ... END` block inside a
`CREATE [TEMP|TEMPORARY] TRIGGER` body. Multiple statements must be sent using
`ExecBatch` or an interactive transaction (`TxBegin`, `TxStep`, `TxCommit`).

### Fail-Closed RPC Routing

Every statement is tokenized with `turso_parser`'s lexer and classified before
execution. Lexer errors, unknown leading tokens, and mismatches between
statement kind and RPC method are rejected:

| RPC method | Accepted SQL | Rejected |
| --- | --- | --- |
| `Query` | `SELECT`, `VALUES`, read-only `WITH` CTEs, `EXPLAIN [QUERY PLAN] <read-only>`, allowlisted read-only `PRAGMA`s | Mutations, mutating CTEs, `RETURNING`, DDL, `PRAGMA` writes, transaction control, multi-statement strings |
| `Exec` / `ExecBatch` | `INSERT`, `UPDATE`, `DELETE`, `REPLACE`, `RETURNING` | DDL (`CREATE`/`DROP`/`ALTER`/`TRUNCATE`/`REINDEX`/`VACUUM`/`ANALYZE`), transaction control, forbidden statements, multi-statement strings |
| `TxStep` | DML only (same gate as `Exec`) plus typed `SavepointOp` | DDL, inline transaction control, forbidden statements, multi-statement strings |
| `Ddl` | DDL statements (including the Morze extensions in Section 2) | Rejects partial local DDL when active shards exist on remote nodes (`ErrorCode::NotOwner`) |

### No Inline Transaction Control SQL

`BEGIN`, `COMMIT`, `ROLLBACK`, `END`, `SAVEPOINT`, and `RELEASE` are
classified as `SqlKind::TxControl` and rejected in SQL text. Callers must use
the typed RPCs `TxBegin`, `TxStep` (with `SavepointOp`), `TxCommit`, and
`TxRollback`. Savepoint names must match `[A-Za-z_][A-Za-z0-9_]*` and be at
most 128 bytes.

### Restricted `PRAGMA` Allowlist

Only five read-only schema inspection pragmas (without `=`) are permitted:

- `PRAGMA table_info(...)`
- `PRAGMA table_list`
- `PRAGMA index_list(...)`
- `PRAGMA index_info(...)`
- `PRAGMA foreign_key_list(...)`

All `PRAGMA` writes and all other pragmas are rejected as `SqlKind::Forbidden`.

### Forbidden Statements

`ATTACH`, `DETACH`, and `LOAD_EXTENSION` are always rejected as
`SqlKind::Forbidden`.

### Single-Shard Transactions and Exclusive Shard Lock

Interactive transactions (`TxBegin` through `TxCommit` or `TxRollback`)
execute against a single shard and hold an exclusive per-shard lock. While a
shard is locked, concurrent queries, writes, outbox applies, and splits
targeting that shard fail with `ErrorCode::Overloaded`.

Transactions expire after `DEFAULT_TX_TTL_MS` (30 s, capped at
`MAX_TX_TTL_MS` = 300 s) and return `ErrorCode::TxExpired`. Cross-shard
two-phase commit is not implemented; cross-shard propagation uses
`OutboxDrainer` with idempotent watermarks.

### Storage and Multi-Lane DDL

`morzedb` does not store a local SQLite `.db` file or SQLite journal. Schema
metadata resides in the shard manifest (`MDMF`), and rows and indexes reside
in `morze-lsm` (`MZST` v3 SSTables and the `MDBC` v2 WAL).

`Ddl` acquires a bounded-TTL prepared DDL lock (`DEFAULT_DDL_LOCK_TTL_MS = 5000`)
across all local lanes owning active shards of the target table group.
`dbnode-bg` registers and persists new table groups only after commit
succeeds.

## 4. Protocol, Query, and Storage Limits

| Limit or constant | Value | Defining file |
| --- | ---: | --- |
| `MAX_FRAME_BYTES` | `4 MiB` | `db/crates/proto/src/lib.rs` |
| `MAX_SQL_BYTES` | `256 KiB` | `db/crates/proto/src/lib.rs` |
| `MAX_PARAMS` | `1,024` | `db/crates/proto/src/lib.rs` |
| `MAX_BATCH_STMTS` | `1,024` | `db/crates/proto/src/lib.rs` |
| `MAX_ROWS_PER_PAGE` | `10,000` | `db/crates/proto/src/lib.rs` |
| `MAX_COLUMNS` | `1,024` | `db/crates/proto/src/lib.rs` |
| `MAX_QUERY_CURSOR_OFFSET` | `10,000` | `db/crates/dbnode/src/lane/sql_helpers.rs` |
| `DbnodeConfig::max_vm_steps` (default) | `1,000,000` | `db/crates/dbnode/src/config.rs` |
| `MAX_KEY_BYTES` / `MAX_KEY_LEN` | `64 KiB` | `db/crates/proto/src/lib.rs`, `db/crates/turso-lsm/src/wal.rs` |
| `MAX_VAL_BYTES` (wire) / `MAX_VAL_LEN` (WAL) | `4 MiB` / `16 MiB` | `db/crates/proto/src/lib.rs`, `db/crates/turso-lsm/src/wal.rs` |
| `MAX_BATCH_BYTES` (WAL commit frame) | `64 MiB` | `db/crates/turso-lsm/src/wal.rs` |
| `MAX_OP_COUNT` (WAL ops per frame) | `1,000,000` | `db/crates/turso-lsm/src/wal.rs` |
| `MAX_PREFIXES_PER_SKIP_SCAN` | `4,096` | `db/crates/proto/src/lib.rs` |
| `MAX_ROUTES_PER_PAGE` | `4,096` | `db/crates/proto/src/lib.rs` |
| `MAX_TABLE_GROUPS` | `4,096` | `db/crates/proto/src/lib.rs` |
| `MAX_OUTBOX_BATCH` | `4,096` | `db/crates/proto/src/lib.rs` |
| `MAX_WATERMARKS` | `10,000` | `db/crates/proto/src/lib.rs` |
| `DEFAULT_TX_TTL_MS` / `MAX_TX_TTL_MS` | `30 s` / `300 s` | `db/crates/dbnode/src/lane/mod.rs` |
| `DEFAULT_DDL_LOCK_TTL_MS` | `5 s` | `db/crates/dbnode/src/lane/mod.rs` |
| `MAX_SAVEPOINT_NAME_LEN` | `128` bytes | `db/crates/dbnode/src/lane/sql_helpers.rs` |
| `MAX_TEXT_FIELD_BYTES` / `MAX_AUTH_TOKEN_BYTES` | `4 KiB` | `db/crates/proto/src/lib.rs` |
| `MAX_TENANT_ID_LEN` | `128` bytes | `db/crates/dbnode/src/config.rs` |
| Per-CF `table_id` / index ID range | `0x0400..=0xFBFF` | `db/crates/sql/src/catalog.rs` |

## See Also

[architecture.md](architecture.md), [storage-format.md](storage-format.md),
[client-and-cli.md](client-and-cli.md).
