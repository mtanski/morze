# morzedb Operations Guide

## 1. `dbnode` Command-Line Reference

### SYNOPSIS

```text
dbnode [OPTIONS]
```

### OPTIONS

All defaults come from `DbnodeConfig::default()` in
`db/crates/dbnode/src/config.rs`. All flags accept the `--flag=value` form.
Command-line usage errors exit with code `2`.

| Flag | Default | Description |
| --- | --- | --- |
| `--config <CONFIG>` | none | Load and strictly validate a TOML configuration file (see `dbnode.example.toml`) |
| `--cnode-anchor <CNODE_ANCHOR>` | none | Path to the `cnode` cluster anchor JSON file (conflicts with `--cnode-peers`) |
| `--cnode-peers <CNODE_PEERS>` | none | Comma-separated `cnode` peers (for example, `1=127.0.0.1:7001,2=127.0.0.1:7002`) |
| `--bind <BIND>` | `127.0.0.1:9400` | UDP bind address for `OP_MORZEDB_RPC` |
| `--lanes <LANES>` | `1` | Number of thread-per-core lane reactor threads |
| `--node-id <NODE_ID>` | `1` | Unique positive node ID |
| `--tenant <TENANT>` | `default` | Tenant identifier (ASCII alphanumeric, `-`, and `_`; maximum 128 bytes) |
| `--auth-token <AUTH_TOKEN>` | `$MORZEDB_AUTH_TOKEN` | Cluster and database authentication token |
| `--allow-unauthenticated` | `false` | Opt in to running without authentication in isolated development or test clusters |
| `--metrics-bind <METRICS_BIND>` | none | Optional HTTP bind address serving Prometheus `/metrics` |
| `--log-level <LOG_LEVEL>` | `info` | `off`, `error`, `warn`, `info`, `debug`, or `trace` |
| `--log-file <LOG_FILE>` | stderr | Optional structured log output path |

### EXAMPLES

```bash
# Production start using an anchor file and TOML config
export MORZEDB_AUTH_TOKEN="replace-with-cluster-secret"
dbnode \
  --config /etc/morze/dbnode.toml \
  --cnode-anchor /etc/morze/anchor.json \
  --bind 0.0.0.0:9400 \
  --lanes 4 \
  --node-id 1 \
  --metrics-bind 127.0.0.1:9401

# Isolated local dev node without auth (never use in production)
dbnode \
  --cnode-peers 1=127.0.0.1:7001 \
  --bind 127.0.0.1:9400 \
  --allow-unauthenticated \
  --log-level debug
```

## 2. Authentication

`dbnode` fails closed and refuses to start unless at least one authentication
source is configured:

1. `--auth-token <tok>` or the `MORZEDB_AUTH_TOKEN` environment variable.
2. `auth_token` inside `--cnode-anchor <path>`.
3. `auth_tenants` entries in the TOML configuration file.
4. `--allow-unauthenticated`, intended only for isolated development or test
   clusters.

`morzedb-cli` and `morzedb-bench` both read `MORZEDB_AUTH_TOKEN` when
`--auth-token` is omitted, and propagate both `tenant_id` and `auth_token` on
every RPC client, including seeding clients in `morzedb-bench`.

## 3. Bootstrap and Failover Watchdog

On startup, when `bootstrap_default_shard = true` (production default;
`false` in `DbnodeConfig::for_test()`) and `ShardZero` is empty, the
`ShardZero` leader registers table group `"default"` and creates shard `1`.
Followers reload the persisted snapshot.

The dead-lease failover watchdog runs on `dbnode-bg`:

- `failover_poll_ms = 1000` is the production default
  (`DEFAULT_FAILOVER_POLL_MS = 1_000` in `db/crates/dbnode/src/config.rs`).
- Setting `failover_poll_ms = 0` disables background failover polling.
  `DbnodeConfig::for_test()` uses this value for deterministic unit and
  integration tests.
- `lease_ttl_ms` defaults to `3000`. Host leases expire after `lease_ttl_ms`.
- Before claiming a shard from an expired owner, `dbnode-bg` seals each WAL
  segment via `OP_LFS_SEAL_FILE`. A shard whose WAL listing or seal fails is
  skipped while other dead shards proceed. After sealing, `dbnode-bg`
  re-checks its own host lease before reassigning ownership and incrementing
  `route_epoch`.
- On `ShardZero` reload, nodes evict shards they no longer own. If a node's
  own host lease is lost, `Health` reports `"lease_lost"` and `dbnode` exits
  cleanly.

## 4. Compaction, WAL Trimming, Limits, and GC Grace

All defaults below match `DbnodeConfig::default()` and `default_lsm_config()`
in `db/crates/dbnode/src/config.rs`:

| Setting | Default | Description |
| --- | --- | --- |
| `pool_id` | `1` | Default LFS storage pool ID |
| `bootstrap_default_shard` | `true` | Auto-create group `"default"` and shard `1` when `ShardZero` is empty |
| `ingress_channel_cap` | `1024` | Per-node queued RPC cap (divided across lanes; returns `Overloaded` when full) |
| `max_connections` | `256` | Maximum tracked `shinkansen` peer sessions per lane |
| `reply_timeout_ms` | `10000` | Timeout applied to forwarded RPCs, DDL/drain coordination, fibers, and LFS bridge |
| `block_cache_bytes` | `67108864` (64 MiB) | Per-node SSTable block cache budget |
| `memtable_budget_bytes` | `67108864` (64 MiB) | Total memtable budget |
| `memtable_flush_bytes` | `16777216` (16 MiB) | Per-lane dirty memtable flush threshold (`0` disables automatic flush) |
| `manifest_gc_grace_ms` | `5000` | Grace window before deleting superseded manifests and SSTables |
| `max_wal_seg_bytes` | `8388608` (8 MiB) | Maximum WAL segment size before automatic roll |
| `max_wal_seg_extents` | `64` | Maximum append extents per WAL segment before roll |
| `tombstone_compaction_ratio` | `0.25` | Tombstone fraction triggering rewrite compaction |
| `clamped_waste_threshold` | `0.50` | Dead fraction outside split clamp triggering rewrite |
| `lsm.num_levels` | `5` | LSM level count (`0..5`) |
| `lsm.l0_compaction_trigger` | `4` | L0 SSTable count triggering automatic background compaction |
| `lsm.l0_backpressure_threshold` | `16` | L0 SSTable count shedding writes with `Overloaded` |
| `lsm.level_size_base_bytes` | `67108864` (64 MiB) | L1 byte target |
| `lsm.target_sst_bytes` | `16777216` (16 MiB) | Target SSTable file size |
| `lsm.max_cached_bytes` | `67108864` (64 MiB) | LSM block cache cap |
| `lsm.max_meta_cache_bytes` | `16777216` (16 MiB) | LSM index and bloom metadata cache cap |

`dbnode-bg` schedules compaction automatically after auto-flushes and on
periodic ticks whenever a column family reaches `lsm.l0_compaction_trigger`.
Writes shed with `Overloaded` when a column family reaches
`lsm.l0_backpressure_threshold`. Temporary GC pins persist at
`/morzedb/<tenant>/shard0/temp_pins.bin`.

`DbnodeConfig::from_toml_file` uses `#[serde(deny_unknown_fields)]`, so
unknown keys in TOML fail startup immediately. See `dbnode.example.toml` for
a complete configuration file.

## 5. Observability and Hot-Path Syscall Gate

When `--metrics-bind <ip:port>` is set, `dbnode` exposes Prometheus metrics on
`http://<metrics-bind>/metrics`:

- Counters: `requests_total`, `errors_total`, `exec_commits_total`,
  `queries_total`, `dedupe_hits_total`, `auth_denied_total`, `splits_total`,
  and `outbox_applied_total`.
- Gauges: `open_shards`, `memtable_bytes`, and `active_txs`.
- Histogram: `rpc_latency_us`.
- Setting `metrics_per_lane = true` in TOML emits per-lane metric breakdowns.

To verify that no forbidden synchronous data or filesystem syscalls occur on
any `dbnode-lane-*` thread under load, run:

```bash
scripts/check-dbnode-syscalls.sh
```

After unexpected restarts or node replacements, run both database-level and
LFS-level consistency checks:

```bash
morzedb-cli fsck --cnode-anchor /etc/morze/anchor.json --tenant default
morze-ctl fs fsck --cnode-anchor /etc/morze/anchor.json
```

For live-cluster orphan cleanup (see [client-and-cli.md](client-and-cli.md)
for all `fsck` options):

```bash
morzedb-cli fsck --cnode-anchor /etc/morze/anchor.json --tenant default \
  --gc-orphans
morzedb-cli fsck --cnode-anchor /etc/morze/anchor.json --tenant default \
  --gc-orphans --apply --seen-state /var/lib/morze/fsck-seen.json
```

## See Also

[README.md](README.md), [architecture.md](architecture.md),
[client-and-cli.md](client-and-cli.md), [storage-format.md](storage-format.md).
