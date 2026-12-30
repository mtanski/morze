# Operator Quickstart

This manual describes the sequence for bringing up a local single-host Morze
cluster using the release binaries:

```text
cnode -> snode -> morze-ctl pool create -> rnode -> lfsnode -> dbnode -> morzedb-cli
```

For the complete option tables for each program, see
[cli-reference.md](cli-reference.md). For raw NVMe sizing and `AF_XDP` host
configuration, see [hardware.md](hardware.md).

## Prerequisites

Build the release binaries with `cargo build --release --workspace`. Create a
scratch directory and export the shared authentication tokens. The `cnode`,
`snode`, `rnode`, and `morze-ctl` binaries read `MORZE_AUTH_TOKEN`, while
`dbnode` and `morzedb-cli` read `MORZEDB_AUTH_TOKEN`:

```sh
mkdir -p /tmp/morze-qs
export MORZE_AUTH_TOKEN="$(openssl rand -hex 32)"
export MORZEDB_AUTH_TOKEN="$MORZE_AUTH_TOKEN"
```

## 1. Initialize and Start `cnode`

Generate a bootstrap anchor file containing the Raft peer list and the cluster
authentication token. Production deployments require three Raft peers; a single
peer suffices for a local smoke test:

```sh
./target/release/cnode init \
  --peers 1=127.0.0.1:7001 \
  --out /tmp/morze-qs/anchor.json \
  --generate-auth-token
```

By default, `cnode init` generates a random 32-byte hexadecimal token. To reuse
the `MORZE_AUTH_TOKEN` exported above, write it to a file and pass
`--auth-token-file /tmp/morze-qs/token` instead, or export the generated
`auth_token` field from `anchor.json`.

Start the `cnode` Raft server:

```sh
./target/release/cnode serve \
  --id 1 \
  --anchor /tmp/morze-qs/anchor.json \
  --data /tmp/morze-qs/cnode-1.redb \
  --bind 127.0.0.1:7001 \
  --metrics-bind 127.0.0.1:7101
```

In a second terminal, verify Raft leader election and map state:

```sh
./target/release/morze-ctl \
  --cnode-anchor /tmp/morze-qs/anchor.json \
  status
```

## 2. Format and Start `snode`

Format a sharded `MZEX` extent store image. For raw NVMe storage, pass
`/dev/nvmeXnYpZ` only after confirming that `findmnt` reports no mount on that
device:

```sh
./target/release/snode-fsck format-extent \
  /tmp/morze-qs/snode-1.img \
  --class nvme \
  --shards 8 \
  --unit-mib 4 \
  --units 512
```

Start `snode` attached to the control plane:

```sh
./target/release/snode \
  --device /tmp/morze-qs/snode-1.img \
  --lanes 2 \
  --bearer udp \
  --bind-ip 127.0.0.1 \
  --port 9000 \
  --device-flush durable \
  --cnode-anchor /tmp/morze-qs/anchor.json \
  --node-id 1 \
  --rack rack-0 \
  --metrics-bind 127.0.0.1:9100
```

Confirm that the node appears in the cluster map:

```sh
./target/release/morze-ctl \
  --cnode-anchor /tmp/morze-qs/anchor.json \
  node list
```

## 3. Create Pools with `morze-ctl`

Create a data pool and a metadata pool. On a single-node test cluster, pass
`--rep rep:1:1 --domain host`. On a multi-rack deployment, pass a replicated
policy such as `--rep rep:3:2 --domain rack` or `3/2`. The `pool create --rep`
option currently accepts replication specifications only; `ec:`, `+`, and
`ulrc:` specifications are rejected. Offline erasure-coding and Uniform LRC
overhead comparisons are available through `morze-ctl ec compare`:

```sh
./target/release/morze-ctl \
  --cnode-anchor /tmp/morze-qs/anchor.json \
  pool create --id 1 --name data --pg-count 64 --domain host --rep rep:1:1

./target/release/morze-ctl \
  --cnode-anchor /tmp/morze-qs/anchor.json \
  pool create --id 2 --name meta --pg-count 64 --domain host --rep rep:1:1 --is-meta

./target/release/morze-ctl \
  --cnode-anchor /tmp/morze-qs/anchor.json \
  pool list
```

## 4. Start `rnode` (Autonomous Repair)

Start a repair worker watching pool `1`:

```sh
./target/release/rnode \
  --id 1 \
  --cnode-anchor /tmp/morze-qs/anchor.json \
  --pool 1 \
  --metrics-bind 127.0.0.1:9201
```

Inspect the repair queue:

```sh
./target/release/morze-ctl \
  --cnode-anchor /tmp/morze-qs/anchor.json \
  repair queue
```

## 5. Initialize and Start `lfsnode`

Initialize the root filesystem shard on the metadata pool (`--meta-pool 2`),
then start `lfsnode`:

```sh
./target/release/morze-ctl \
  --cnode-anchor /tmp/morze-qs/anchor.json \
  fs init --meta-pool 2

./target/release/lfsnode \
  --id 1 \
  --bind 127.0.0.1:9300 \
  --cnode-anchor /tmp/morze-qs/anchor.json \
  --lanes 2 \
  --auto-split \
  --metrics-bind 127.0.0.1:9301
```

Verify the root directory and the registered filesystem nodes:

```sh
./target/release/morze-ctl \
  --cnode-anchor /tmp/morze-qs/anchor.json \
  fs nodes

./target/release/morze-ctl \
  --cnode-anchor /tmp/morze-qs/anchor.json \
  fs ls /
```

## 6. Start `dbnode` and Query with `morzedb-cli`

Start `dbnode` backed by `cnode` and `lfsnode`. Unless
`--allow-unauthenticated` is explicitly passed, `dbnode` requires
`MORZEDB_AUTH_TOKEN` (or `--auth-token`) and exits with status `2` when no
token is supplied:

```sh
./target/release/dbnode \
  --cnode-anchor /tmp/morze-qs/anchor.json \
  --bind 127.0.0.1:9400 \
  --lanes 2 \
  --node-id 1 \
  --tenant default \
  --metrics-bind 127.0.0.1:9401
```

Execute a SQL smoke test against the running cluster:

```sh
./target/release/morzedb-cli \
  --dbnode 127.0.0.1:9400 \
  --cnode-anchor /tmp/morze-qs/anchor.json \
  --tenant default \
  --exec "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'hello'); SELECT * FROM t;"
```

For offline testing without running daemons, pass `--local <dir>` to
`morzedb-cli`. See [../db/README.md](../db/README.md) for SQL details.

## 7. Health, Readiness, and Metrics Endpoints

When `--metrics-bind` is specified, all five daemons (`cnode`, `snode`,
`rnode`, `lfsnode`, and `dbnode`) expose the shared
`morze_metrics::MetricsServer` HTTP surface:

| Endpoint | Auth | Purpose |
| --- | --- | --- |
| `GET /healthz` | None | Liveness probe (`200 ok`) |
| `GET /readyz` | None | Readiness probe |
| `GET /metrics` | None | Prometheus scrape endpoint (aggregated across lanes) |
| `GET /metrics/lanes` | None | Per-lane Prometheus series |
| `GET /debug/trace` | Required token | Recent in-memory trace ring entries (`?limit=N`) |
| `GET /debug/logs` | Required token | Recent structured log ring entries |
| `POST /debug/log-level` | Required token | Adjust run-time log verbosity |

```sh
curl -fsS http://127.0.0.1:7101/healthz
curl -fsS http://127.0.0.1:9100/readyz
curl -fsS http://127.0.0.1:9100/metrics | head -n 20
curl -fsS -H "Authorization: Bearer $MORZE_AUTH_TOKEN" http://127.0.0.1:9100/debug/trace?limit=5
```

Pass `--http-tls-cert`, `--http-tls-key`, and optionally
`--http-tls-client-ca` on `cnode` and `snode` to serve HTTPS or mTLS on
`--metrics-bind`.

## 8. Offline and Cluster Consistency Checks (`fsck`)

Verify the storage, filesystem, and database layers independently:

```sh
# 1. Offline MZEX extent-store check (stop snode first)
./target/release/snode-fsck fsck /tmp/morze-qs/snode-1.img

# 2. Cluster-wide LFS check (add --dry-run or --gc to inspect or reclaim leaked chunks)
./target/release/morze-ctl \
  --cnode-anchor /tmp/morze-qs/anchor.json \
  fs fsck --dry-run

# 3. DB-level ShardZero, manifest, SST, and outbox check
./target/release/morzedb-cli fsck \
  --cnode-anchor /tmp/morze-qs/anchor.json \
  --tenant default
```

## See Also

- [cli-reference.md](cli-reference.md) - complete option reference for every binary
- [hardware.md](hardware.md) - raw NVMe sizing, `AF_XDP`, and `RLIMIT_MEMLOCK`
- [clients.md](clients.md) - connecting from Rust, C, C++, Go, and Python
- [lfs-client.md](lfs-client.md) - `lfsnode` client API and failover semantics
