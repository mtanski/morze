# morzedb

A distributed, shared-nothing transactional SQL database built on `morze` storage, logging, and `io_uring` reactor primitives.

**Docs map:**

| Doc | What's inside |
| --- | --- |
| [Overview](../docs/db/README.md) | Scaling limits, benchmark snapshot, layered client overview |
| [Architecture](../docs/db/architecture.md) | Crate layout, `dbnode` lanes, `cnode` keys, `Shard 0`, splits, failover, outbox & GC |
| [Storage & Wire Formats](../docs/db/storage-format.md) | On-disk `MZMF` / `MZST` / `MDBC` specs and `morzedb_rpc.capnp` |
| [Client, Snapshot & CLI](../docs/db/client-and-cli.md) | Full `morzedb-client`, `morzedb-snapshot`, and `morzedb-cli` reference |
| [Operations](../docs/db/operations.md) | `dbnode.toml`, metrics/logging/auth, `morzedb-fsck`, `morzedb-bench`, Quint models |

---

## How It Fits Together

```text
  Clients
  (MorzeDb / AsyncMorzeDb / DbReactorClient / morzedb-cli)
          |
          |  SQL + RPC (TCP, Cap'n Proto)
          v
  +-------------------------------------------------------+
  |  dbnode (compute, N shared-nothing io_uring lanes)    |
  |                                                       |
  |   [lane 0] <-- rtrb mesh --> [lane 1] ... [lane N-1]  |
  |      |   turso_core SQL  +  morze-lsm  +  stmt cache  |
  |      |   optional local NVMe read cache (off-lane)    |
  +------+-----------------------------------+------------+
         |                                   |
         | routes, leases, Shard 0 ptr       | immutable SST chunks
         v                                   | & replicated WAL
  +-----------------------------+            v
  |  cnode (Raft control plane) |   +---------------------+
  |  - cluster map & leases     |   |  snode (storage)    |
  |  - root ptr -> Shard 0      |   |  - SSTables         |
  +-----------------------------+   |  - WAL segments     |
                                    +---------------------+

  * morzedb-snapshot reads immutable SST chunks directly from snode,
    bypassing live dbnode lanes.
```

| Layer | What it owns | Why it matters |
| --- | --- | --- |
| **SQL + LSM** (`turso_core`, `morze-lsm`) | Row engine, `memcomparable` keys, LZ4-compressed SSTables, manifests, atomic WAL batches | Pure Rust (`mtanski/turso` fork), range scans with `DESC` keys, crash-tail replay |
| **Compute** (`dbnode`) | Shared-nothing `io_uring` lanes, `rtrb` cross-lane mesh, route cache, idempotency dedupe, background workers | No cross-lane locks on hot paths; `/metrics`, `/healthz`, `/readyz`, `/debug/logs` |
| **Control** (`cnode` + `Shard 0`) | `cnode` holds topology, host leases, and root pointer; `Shard 0` holds table groups, shard bounds/owners/epochs, WAL pointers, shared SST refs | Keeps Raft tiny while scaling shard metadata independently |
| **Storage** (`snode`) | Immutable SST chunks and replicated WAL segments | Zero-copy shard splits share SST chunks via refcounts (`2 -> 1 -> 0`) |

**Background work (off the hot path):**
- **Compaction & GC:** k-way merge compaction, tombstone cleanup, clamped-SST rewrite for cold split siblings, `LogWriter::trim_before`, grace-delayed manifest GC.
- **Cross-shard refcounts:** exact-once `OutboxDrainer` (defers `-1` deltas until the causal `+1` arrives).
- **Direct snapshots:** `morzedb-snapshot` pins manifests/SSTs in `TempPinTable` and streams straight from `snode`.

For on-disk and wire specs (manifests, SSTables, WAL framing, RPC schema), see [Storage & Wire Formats](../docs/db/storage-format.md).

---

## Table Groups: Inlining vs. Co-location

A `TABLE GROUP` is the unit of **sharding, ownership, WAL, and zero-copy splitting**. Pick how tables inside a group sit on disk:

### 1. Inlined (`INTERLEAVE IN PARENT`)

Parent and child rows **share one column family** and sit physically adjacent inside the same SST block.

```sql
CREATE TABLE GROUP accounts SHARD BY (tenant_id);

CREATE TABLE tenants (
    tenant_id INT PRIMARY KEY,
    name      TEXT
) IN TABLE GROUP accounts;

CREATE TABLE users (
    tenant_id INT,
    user_id   INT,
    email     TEXT,
    PRIMARY KEY (tenant_id, user_id)
) INTERLEAVE IN PARENT tenants;
```

```text
One SST block (CF 1):
+--------------------------------------------------+
| (tenant=1)             -> "acme"                 |
| (tenant=1, user=10)    -> "a@acme.io"            |
| (tenant=1, user=11)    -> "b@acme.io"            |
| (tenant=2)             -> "beta"                 |
| (tenant=2, user=20)    -> "c@beta.io"            |
+--------------------------------------------------+
  1 block read fetches tenant 1 + all its users.
```

### 2. Co-located (`IN TABLE GROUP`, separate CFs)

Tables share the **same shard, WAL, and split boundary**, but each gets its **own column family** with no block mixing.

```sql
CREATE TABLE GROUP store SHARD BY (bucket_id);

CREATE TABLE buckets (
    bucket_id INT PRIMARY KEY,
    name      TEXT
) IN TABLE GROUP store;

CREATE TABLE objects (
    bucket_id INT,
    obj_key   TEXT,
    size      INT,
    PRIMARY KEY (bucket_id, obj_key)
) IN TABLE GROUP store;
```

```text
Same shard manifest & WAL, separate SST blocks:
  CF 1 (buckets): [ bucket=1 | bucket=2 | ... ]
  CF 2 (objects): [ (1,"a.bin") | (1,"b.bin") | (2,"x.bin") ]

  + Single-shard ACID transactions across buckets + objects
  + Zero-copy correlated SPLIT AT moves both CFs together
  + Scanning buckets never reads object bytes
  + O(1) DROP TABLE (drops the CF, no row scan)
```

### 3. Single-tablet (`SHARD BY NONE`)

Small config/lookup tables pinned together in one unsharded tablet.

### Which one should I pick?

| Need | Use |
| --- | --- |
| Always fetch parent + children together | `INTERLEAVE IN PARENT` (inlined) |
| Need ACID + correlated splits, but scan tables separately or want `O(1)` drop | `IN TABLE GROUP` (co-located) |
| Small config/metadata tables that never split | `SHARD BY NONE` (single-tablet) |

---

## Clients

Pick the layer that matches your runtime (full guide: [client-and-cli.md](../docs/db/client-and-cli.md) and [layered clients](../docs/db/README.md#clients--shared-tcp-streams)):

| Client | Runtime | Best for |
| --- | --- | --- |
| `MorzeDb` | Sync (`std::net`) | CLIs, admin tools, simple services |
| `AsyncMorzeDb` | Tokio (`features = ["tokio"]`) | Async Rust web/API servers |
| `DbReactorClient` / `DbClientCore` | Morze `io_uring` / sans-IO | Zero-Tokio gateways sharing a lane ring (`laneio::stream`) |
| `morzedb-snapshot` | Direct-to-`snode` | Bulk/analytical scans without touching `dbnode` lanes |

### Quickstart (`morzedb-client`)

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

// Interactive transaction with savepoint (auto-rolls back on drop)
let mut tx = p.begin_tx(Duration::from_secs(10))?;
tx.exec("UPDATE tenants SET name = ?1 WHERE tenant_id = ?2", params!["beta", 1_i64])?;
tx.begin_savepoint("s1")?;
tx.exec("DELETE FROM tenants WHERE tenant_id = ?1", params![1_i64])?;
tx.rollback_to_savepoint("s1")?;
tx.commit()?;
```

Also available: `exec_batch`, `tx()`, `tx_rmw()`, `scan_range`, `skip_scan_prefixes`, `fan_out_partitions`, and `connect_via_cnode_anchor`.

---

## CLI & Tools

### `morzedb-cli` (SQL REPL & scripting)

```bash
# Embedded local database (no cluster needed)
cargo run -p morzedb-cli -- --local /tmp/morzedb-local \
  --mode json \
  -c "CREATE TABLE kv (k INT PRIMARY KEY, v TEXT); INSERT INTO kv VALUES (1, 'ok'); SELECT * FROM kv;"

# Connect directly to a dbnode anchor
cargo run -p morzedb-cli -- --anchor 127.0.0.1:7100

# Discover dbnode anchors via cnode (uses MORZEDB_AUTH_TOKEN if set)
MORZEDB_AUTH_TOKEN=secret cargo run -p morzedb-cli -- \
  --cnode-anchor 1=127.0.0.1:7001,2=127.0.0.1:7002 \
  --tenant-id default -f schema.sql
```

Interactive REPL commands:

```text
\timing on
\x                          -- toggle vertical row output
\mode table|json|csv        -- switch output format
\groups                     -- list table groups & schema versions
\tables                     -- list tables, placement, parent
\schema [group]             -- print normalized DDL
\shards [group]             -- shard IDs, key bounds, SST counts
\explain route <grp> <key>  -- show owning shard, node, and lane
\split <shard_id> <key>     -- trigger zero-copy shard split
\compact <shard_id> [--rewrite-clamped]
\scan <grp> <lo> <hi> [limit] [--cf ID]
\skipscan <grp> <plen> <start> [lim] [--cf ID]
\outbox [shard_id]          -- inspect outbox rows & watermarks
\stats | \metrics | \health | \fsck
\i file.sql                 -- run SQL script
\quit
```

Full flag table: [docs/db/client-and-cli.md](../docs/db/client-and-cli.md#morzedb-cli).

### `morzedb-fsck` (integrity audit & orphan GC)

```bash
# Audit metadata, manifest CRCs, shard coverage, refcounts, and watermarks
morzedb-fsck --cnode-peers 1=127.0.0.1:7001,2=127.0.0.1:7002 \
  --tenant-id default --pool-id 1 --cluster-uuid 0x1 --json

# Barrier-gated orphan chunk GC (fails closed on Down snodes / unreadable pins)
morzedb-fsck --cnode-peers 1=127.0.0.1:7001,2=127.0.0.1:7002 \
  --tenant-id default --pool-id 1 --cluster-uuid 0x1 \
  --gc-orphans --seen-state /var/lib/morzedb/fsck-seen.json \
  --min-age-secs 3600 --assume-outbox-caught-up
```

### `morzedb-bench` (workload generator)

```bash
# Built-in workloads: oltp-kv | range-scan | skip-scan | split-under-load
cargo run --release -p morzedb-bench -- \
  --workload oltp-kv --ops 1000 --keys 200 --json

cargo run --release -p morzedb-bench -- \
  --workload skip-scan --ops 1000 --keys 200 --prefixes 16 --json

# Benchmark a live cluster anchor
cargo run --release -p morzedb-bench -- \
  --anchor 127.0.0.1:7100 --workload split-under-load --ops 1000
```

---

## Build, Test & Repo Layout

```bash
# Cargo
cargo build --release --workspace
cargo test --workspace --offline

# Bazel (Cap'n Proto bindings are generated at build time)
bazel test --jobs=4 --test_output=errors //db/...
```

```text
db/
  models/      # Quint specs (split/failover, outbox/GC, Shard 0)
  proto/       # morzedb_rpc.capnp
  scripts/     # check-hotpath-syscalls.sh, quint.sh
  crates/
    turso-lsm/ # memcomparable codec, WAL framing, overlay, CursorTrait
    sql/       # DDL parser, catalog, UDFs, LocalTablet
    proto/     # Bounded Cap'n Proto codecs + fuzz tests
    dbnode/    # Multi-lane server, cleanup, outbox, chaos tests
    snapshot/  # Pinned immutable snapshots & direct snode reader
    client/    # Sync, sans-IO/reactor, and optional Tokio clients
    cli/       # morzedb-cli
    fsck/      # morzedb-fsck
    bench/     # morzedb-bench
```

---

## Current Scope Boundaries

- Single-shard ACID transactions only (no cross-shard 2PC, distributed joins, or GSI; cross-shard refcounts use the exact-once outbox).
- No online `CREATE INDEX` backfill or online `ALTER TABLE` data rewrites.
- No shard `MERGE`, automatic shard rebalancing, or follower reads.
- Native Rust client and CLI only (no PostgreSQL/MySQL wire protocol).
- Single-tenant `Principal.tenant_id` check only; no multi-tenant RBAC, mTLS, backup/PITR, or multi-region WAN replication.
