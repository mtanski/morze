# morzedb Documentation

`morzedb` is Morze's distributed SQL database layered directly on top of
`cnode` (coordination, leases, CAS pointers), `lfsnode` (immutable extent
manifests and copy-on-write reflinks), `snode` (durable chunk storage), and
`shinkansen` (unified UDP RPC transport).

## Quick Map

| Doc | What you get |
| --- | --- |
| [architecture.md](architecture.md) | Layer stack, design rationale, lane reactor, `LaneLfsBridge`, multi-lane DDL, zero-copy splits, failover |
| [sql.md](sql.md) | Morze SQL extensions, differences/restrictions vs. SQLite, and hard protocol/query/storage limits |
| [storage-format.md](storage-format.md) | Design rationale, `MZST` v2 SSTs, `MDBC` v2 WAL, LFS layout, manifests, `ShardZero`, deferred GC |
| [client-and-cli.md](client-and-cli.md) | Rust client examples (`MorzeDbClient`, `FiberDbReactor`, `TokioDbClient`), `morzedb-cli`, `morzedb-bench` |
| [operations.md](operations.md) | `dbnode` CLI reference, fail-closed auth, failover tuning, compaction/WAL trim, metrics, syscall gate |
| `dbnode.example.toml` | Validated example TOML config for `dbnode` |

## 30-Second Quickstart

1. Start `dbnode` pointing at your `cnode` cluster (auth is required by default):

   ```bash
   export MORZEDB_AUTH_TOKEN="replace-with-cluster-secret"
   dbnode \
     --cnode-anchor /etc/morze/anchor.json \
     --bind 0.0.0.0:9400 \
     --lanes 4 \
     --node-id 1 \
     --tenant default \
     --metrics-bind 127.0.0.1:9401
   ```

2. Run SQL with `morzedb-cli`:

   ```bash
   morzedb-cli --dbnode 127.0.0.1:9400 --tenant default --exec "SELECT 1;"
   ```

3. Run a local single-node scratch database (offline, SST + `MDBC` v2 WAL):

   ```bash
   morzedb-cli --local /tmp/morzedb-scratch \
     --exec "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'hi'); SELECT * FROM t;"
   ```

4. Check DB-level metadata consistency (and LFS chunk integrity separately):

   ```bash
   morzedb-cli fsck --cnode-anchor /etc/morze/anchor.json --tenant default
   morze-ctl fs fsck --cnode-anchor /etc/morze/anchor.json
   ```

5. Benchmark end-to-end OLTP throughput on an ephemeral in-process LFS stack:

   ```bash
   morzedb-bench --embedded-lfs --embedded-lanes 2 \
     --workload mixed --rows 200 --ops 2000 --threads 4 --json
   ```

For the lower-level filesystem and client hierarchy that `dbnode` builds on, see
[../guides/clients.md](../guides/clients.md) and
[../guides/lfs-client.md](../guides/lfs-client.md).
