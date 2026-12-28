# Clients, CLI, and Benchmark

## 1. Client Library (`morzedb-client`)

All three client execution models share `DbClientConfig`, `RouteTable`,
bounded exponential-backoff `RetryPolicy`, `DbClientError`, and collision-free
`client_instance_id` minting for idempotent writes:

| Client | Execution model | Best for |
| --- | --- | --- |
| `MorzeDbClient` | Blocking synchronous (`&mut self`) with `TxHandle` | CLIs, tools, worker threads |
| `FiberDbReactor` / `FiberDbClient` | Single-threaded stackful fibers sharing a caller-owned `Arc<laneio::Ring>` | Co-located fiber services, zero-lock hot paths |
| `TokioDbClient` (`feature = "tokio"`) | Async `Clone + Send + Sync` handle backed by a dedicated driver thread | Tokio services |

Key behaviors:

- **Idempotency**: Every `exec`, `exec_batch`, `tx_commit`, `ddl`, `split_shard`,
  and `temp_pin` carries `(client_instance_id, request_id)`.
- **Route refresh**: `refresh_routes` paginates `SyncRoutes` strictly in
  ascending `(route_epoch, shard_id)` order and fails visibly on errors
  (never silently keeps stale routes).
- **Cursor safety**: `query_all` rejects `has_more = true` responses whose
  `next_cursor` is empty or fails to advance.

## 2. `morzedb-cli`

`morzedb-cli` provides cluster SQL, offline local embedded SQL, and DB-level
metadata `fsck` with zero `rustyline` dependency (uses `BufRead` + `Write`).

### Connection Modes

- Cluster mode: `--dbnode <addr>` (and/or `--cnode-anchor <path>` /
  `--cnode-peers <[id=]addr,...>`), `--tenant <id>`, `--auth-token <tok>` (or
  `MORZEDB_AUTH_TOKEN`), `--shard-id <id>`, `--group <name>`.
- Local offline mode: `--local <dir>` (uses `turso_core`, `morze-lsm`,
  CRC32-framed `MDBC` v2 WAL, and atomic `MDMF` manifest checkpoints).

### Statement Splitting and Classification

- Statements split via `morzedb_sql::split_statements`, preserving
  `CREATE [TEMP] TRIGGER ... BEGIN ... END` bodies (including nested
  `CASE ... END`).
- Statements classify strictly via `morzedb_sql::strip_leading_comments` and
  `turso_parser::lexer::Lexer`:
  - Only strictly read-only queries (`SELECT`, `VALUES`, read-only
    `WITH ... SELECT/VALUES`, and `EXPLAIN` over a read-only query) route to
    the `Query` RPC.
  - `WITH ... INSERT/UPDATE/DELETE/REPLACE` and any `... RETURNING`
    statement route to `Exec` (never `Query`).
- Output formats: `--format table|json|csv`.
- Usage errors exit with code `2`.

### REPL Dot Commands

- `.tables` -- list tables
- `.routes` -- refresh and display shard routes (cluster mode)
- `.checkpoint` -- flush SSTs and truncate WAL (local) or compact shard (cluster)
- `.shard <id>` / `.group <name>` -- switch active target (cluster mode)
- `.format <table|json|csv>` -- switch output format
- `.help` / `.quit`

### DB-Level `fsck`

```bash
morzedb-cli fsck --cnode-anchor /etc/morze/anchor.json --tenant default [--json]
```

Checks performed (fails closed on unreadable `cnode`/`lfs` state):

1. `ShardZero` root pointer (`MDR2`) and snapshot (`MDS0`) CRC32, monotonic
   IDs (`next_group_id`, `next_shard_id`, `next_ddl_seq`), and non-overlapping
   active shard key ranges per table group.
2. Every active shard's `cnode` `manifest_ptr` (`MDFP`) points to a readable,
   CRC32-valid LFS manifest (`MDMF`) whose `MZMF` v2 SST references all exist
   and pass footer checks on LFS.
3. `SYS_META_CF_ID` outbox watermark format and pending-outbox consistency
   when system-meta SSTs are present.

`morzedb-cli fsck` checks database metadata only. Run **`morze-ctl fs fsck`**
separately to verify underlying LFS chunk and extent integrity.

## 3. `morzedb-bench`

`morzedb-bench` measures honest end-to-end OLTP latency and throughput in two
modes:

- **External cluster mode**: `--dbnode <addr>` (with `--tenant` and
  `--auth-token` / `MORZEDB_AUTH_TOKEN`).
- **Embedded LFS mode**: `--embedded-lfs [--embedded-lanes N]`, spawning an
  in-process `cnode` + 3 `ExtentFs` `snode`s + `lfsnode` + multi-lane
  `DbnodeServer` on tmpfs.

Both seeding and workload worker clients propagate the configured `tenant_id`
and `auth_token`.

Workloads: `point-read`, `point-write`, `mixed` (`--read-ratio`), and `scan`.
Reports `ops`, `ops_per_sec`, `p50_us`, `p95_us`, `p99_us`, `errors`, and
`retries` in human-readable text or `--json`.
