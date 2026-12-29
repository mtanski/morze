# morzedb SQL Dialect, Differences, and Limits

`morzedb` executes SQL using `turso_core` and `turso_parser` (SQLite dialect)
over `LaneRowEngine` and `morze-lsm` instead of SQLite's local B-tree pager.
This document covers Morze SQL extensions, differences and restrictions versus
standard SQLite, and hard protocol/query/storage limits.

## 1. Base Dialect & Value Types

- SQL syntax and execution semantics follow SQLite via `turso_parser` and
  `turso_core`.
- On the wire (`morzedb-proto`), values use five variants:
  - `Null`
  - `Int(i64)`
  - `Real(f64)` (IEEE-754 passthrough on the wire; `NaN` binds as `Null` on
    execution via `sql_value_to_turso`)
  - `Text(String)` (valid UTF-8)
  - `Blob(Vec<u8>)`
- Identifiers are quoted with double quotes (`quote_ident`), escaping embedded
  `"` as `""`. Block comments (`/* ... */`) do not nest, matching SQLite.

## 2. Morze SQL Extensions

Parsed by `db/crates/sql/src/ddl.rs` and `db/crates/sql/src/ddl_parse.rs`:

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

Notes on extensions:

- `SHARD BY` on `CREATE TABLE ... IN TABLE GROUP <g>` must match the group's
  declared strategy; mismatched strategies are rejected.
- `CREATE TABLE ... WITHOUT ROWID` and `STRICT` (comma-separated) are
  accepted and preserved in the normalized SQLite DDL.
- `INTERLEAVE IN PARENT <parent>` assigns the child a CF-scoped `table_id`
  (`0x0400..=0xFBFF`) inside the parent's column family and latches `inlined`
  on the parent CF. Rows currently share the same column family under per-table
  ID prefixes rather than physically interleaving parent and child rows at the
  same key prefix.
- `TRUNCATE TABLE` emits `DropCf` when a table owns its CF exclusively and
  `ClearPrefix` when the CF is shared with interleaved tables or secondary
  indexes.
- Pure-Rust helpers live in `db/crates/sql/src/udf.rs`:
  `morze_next_prefix`, `morze_u128_cmp`, `morze_u128_cmp_be`,
  `morze_u128_cmp_le`, and `morze_xxh3`.

## 3. Differences & Restrictions vs. Standard SQLite

### Single Statement per RPC

`db/crates/dbnode/src/lane/sql_helpers.rs` (`classify_sql`) rejects
multi-statement strings (`SqlKind::MultiStmt`) on `Query`, `Exec`, `ExecBatch`
entries, and `TxStep`. The only exception is `BEGIN ... END` blocks inside a
`CREATE [TEMP|TEMPORARY] TRIGGER` body. Use `ExecBatch` or interactive
transactions (`TxBegin` / `TxStep` / `TxCommit`) to run multiple statements.

### Strict Fail-Closed RPC Routing

Every statement is tokenized with `turso_parser`'s lexer and classified before
execution. Lexer errors, unknown statement starts, and mismatches between
statement kind and RPC method fail closed:

| RPC Method | Accepted SQL | Rejected |
| --- | --- | --- |
| `Query` | `SELECT`, `VALUES`, read-only `WITH` CTEs, `EXPLAIN [QUERY PLAN] <read-only>`, allowlisted read-only `PRAGMA`s | Mutations, mutating CTEs, `RETURNING`, DDL, `PRAGMA` writes, tx control, multi-statement |
| `Exec` / `ExecBatch` | `INSERT`, `UPDATE`, `DELETE`, `REPLACE`, `RETURNING` | DDL (`CREATE`/`DROP`/`ALTER`/`TRUNCATE`/`REINDEX`/`VACUUM`/`ANALYZE`), tx control, forbidden statements, multi-statement |
| `TxStep` | DML only (same gate as `Exec`) plus typed `SavepointOp` | DDL, inline tx control, forbidden statements, multi-statement |
| `Ddl` | DDL statements (including Morze extensions above) | Refuses partial local DDL when active shards exist on remote nodes (`ErrorCode::NotOwner`) |

### No Inline Transaction Control SQL

`BEGIN`, `COMMIT`, `ROLLBACK`, `END`, `SAVEPOINT`, and `RELEASE` are classified
as `SqlKind::TxControl` and rejected in SQL text. Use typed RPCs instead:
`TxBegin`, `TxStep` (with `SavepointOp`), `TxCommit`, and `TxRollback`.
Savepoint names must match `[A-Za-z_][A-Za-z0-9_]*` and be at most 128 bytes.

### Restricted `PRAGMA` Allowlist

Only five read-only schema inspection pragmas (without `=`) are permitted:

- `PRAGMA table_info(...)`
- `PRAGMA table_list`
- `PRAGMA index_list(...)`
- `PRAGMA index_info(...)`
- `PRAGMA foreign_key_list(...)`

All `PRAGMA` writes and all other pragmas are rejected as `SqlKind::Forbidden`.

### Forbidden Statements

`ATTACH`, `DETACH`, and `LOAD_EXTENSION` are always rejected
(`SqlKind::Forbidden`).

### Single-Shard Transactions & Exclusive Shard Lock

- Interactive transactions (`TxBegin` .. `TxCommit` / `TxRollback`) execute
  against a single shard and hold an exclusive per-shard lock.
- While locked, concurrent queries, writes, outbox applies, and splits targeting
  that shard fail with `ErrorCode::Overloaded`.
- Transactions expire after `DEFAULT_TX_TTL_MS` (30 s, capped at
  `MAX_TX_TTL_MS` = 300 s), returning `ErrorCode::TxExpired`.
- There is no global distributed 2PC across shards; cross-shard propagation uses
  `OutboxDrainer` with idempotent watermarks.

### Storage & Multi-Lane DDL

- There is no local SQLite `.db` file or SQLite journal; schema metadata lives
  in the shard manifest (`MDMF`) and rows/indexes live in `morze-lsm`
  (`MZST` v2 SSTs + `MDBC` v2 WAL).
- `Ddl` acquires a bounded-TTL prepared DDL lock
  (`DEFAULT_DDL_LOCK_TTL_MS = 5000`) across all local lanes owning active
  shards of the target table group. New table groups are registered and
  persisted on `dbnode-bg` only after commit succeeds.

## 4. Hard Protocol, Query, and Storage Limits

| Limit / Constant | Value | Defining File |
| --- | ---: | --- |
| `MAX_FRAME_BYTES` | `4 MiB` | `db/crates/proto/src/lib.rs` |
| `MAX_SQL_BYTES` | `256 KiB` | `db/crates/proto/src/lib.rs` |
| `MAX_PARAMS` | `1,024` | `db/crates/proto/src/lib.rs` |
| `MAX_BATCH_STMTS` | `1,024` | `db/crates/proto/src/lib.rs` |
| `MAX_ROWS_PER_PAGE` | `10,000` | `db/crates/proto/src/lib.rs` |
| `MAX_COLUMNS` | `1,024` | `db/crates/proto/src/lib.rs` |
| `MAX_QUERY_CURSOR_OFFSET` | `1,000,000` | `db/crates/dbnode/src/lane/sql_helpers.rs` |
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

See also [architecture.md](architecture.md), [storage-format.md](storage-format.md),
and [client-and-cli.md](client-and-cli.md).
