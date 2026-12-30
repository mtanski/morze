# morzedb Documentation

`morzedb` is Morze's distributed SQL database. It layers on top of `cnode`
(coordination, leases, and compare-and-swap pointers), `lfsnode` (immutable
extent manifests and copy-on-write reflinks), `snode` (durable chunk storage),
and `shinkansen` (unified UDP RPC transport).

## Manuals

| Document | Description |
| --- | --- |
| [architecture.md](architecture.md) | Layer stack, lane reactor, `LaneLfsBridge`, multi-lane DDL, `reflink` shard splits, and failover |
| [sql.md](sql.md) | Morze SQL extensions, restrictions relative to SQLite, and protocol, query, and storage limits |
| [storage-format.md](storage-format.md) | `MZST` v2 SSTables, `MDBC` v2 WAL frames, LFS directory layout, manifests, `ShardZero`, and deferred garbage collection |
| [client-and-cli.md](client-and-cli.md) | Rust clients (`MorzeDbClient`, `FiberDbReactor`, `TokioDbClient`), `morzedb-cli`, and `morzedb-bench` |
| [operations.md](operations.md) | `dbnode` command-line reference, fail-closed authentication, failover tuning, compaction, WAL trimming, metrics, and syscall verification |
| `dbnode.example.toml` | Validated example TOML configuration file for `dbnode` |

## Quickstart

1. Start `dbnode` pointing at the `cnode` cluster. Authentication is required
   by default:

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

2. Execute a SQL query with `morzedb-cli`:

   ```bash
   morzedb-cli --dbnode 127.0.0.1:9400 --tenant default --exec "SELECT 1;"
   ```

3. Run a local single-node scratch database offline using local SSTables and
   the `MDBC` v2 WAL:

   ```bash
   morzedb-cli --local /tmp/morzedb-scratch \
     --exec "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'hi'); SELECT * FROM t;"
   ```

4. Verify database-level metadata consistency, and verify LFS chunk integrity
   separately:

   ```bash
   morzedb-cli fsck --cnode-anchor /etc/morze/anchor.json --tenant default
   morze-ctl fs fsck --cnode-anchor /etc/morze/anchor.json
   ```

5. Run an end-to-end OLTP benchmark on an ephemeral in-process LFS stack:

   ```bash
   morzedb-bench --embedded-lfs --embedded-lanes 2 \
     --workload mixed --rows 200 --ops 2000 --threads 4 --json
   ```

## See Also

For the underlying filesystem and client libraries used by `dbnode`, see
[../guides/clients.md](../guides/clients.md) and
[../guides/lfs-client.md](../guides/lfs-client.md).
