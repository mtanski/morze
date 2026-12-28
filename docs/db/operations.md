# morzedb Operations Guide

## 1. `dbnode` CLI Flags

| Flag | Default | Purpose |
| --- | --- | --- |
| `--config <path>` | none | Load and strictly validate TOML config (see `dbnode.example.toml`) |
| `--cnode-anchor <path>` | none | Path to `cnode` anchor JSON file (conflicts with `--cnode-peers`) |
| `--cnode-peers <[id=]addr,...>` | none | Comma-separated `cnode` peer list |
| `--bind <ip:port>` | `127.0.0.1:9400` | UDP bind address for `OP_MORZEDB_RPC` |
| `--lanes <N>` | `1` | Number of thread-per-core lane reactor threads |
| `--node-id <id>` | `1` | Unique positive node ID |
| `--tenant <id>` | `default` | Tenant identifier (ASCII alphanumeric, `-`, `_`) |
| `--auth-token <tok>` | `$MORZEDB_AUTH_TOKEN` | Cluster/DB authentication token |
| `--allow-unauthenticated` | `false` | Explicit opt-in for dev/test clusters without auth |
| `--metrics-bind <ip:port>` | none | HTTP bind address serving Prometheus `/metrics` |
| `--log-level <lvl>` | `info` | `off`, `error`, `warn`, `info`, `debug`, or `trace` |
| `--log-file <path>` | stderr | Optional structured log output path |

All CLI binaries accept `--flag=value` and exit with code `2` on usage errors.

## 2. Authentication (Fail-Closed by Default)

`dbnode` refuses to start unless at least one authentication source is set:

1. `--auth-token <tok>` or `MORZEDB_AUTH_TOKEN` environment variable.
2. `auth_token` inside `--cnode-anchor <path>`.
3. `auth_tenants` entries in TOML config.
4. Explicit `--allow-unauthenticated` (only for isolated local dev/testing).

`morzedb-cli` and `morzedb-bench` both read `MORZEDB_AUTH_TOKEN` when
`--auth-token` is omitted, and propagate both `tenant_id` and `auth_token` on
every RPC client (including seeding clients in `morzedb-bench`).

## 3. Failover Watchdog

The autonomous dead-lease failover watchdog runs on `dbnode-bg`:

- **`failover_poll_ms = 1000`** is the production default
  (`DEFAULT_FAILOVER_POLL_MS = 1_000` in `db/crates/dbnode/src/config.rs`).
- Setting `failover_poll_ms = 0` disables background failover polling (used by
  `DbnodeConfig::for_test()` for deterministic unit/integration tests).
- `lease_ttl_ms` defaults to `3000` (must be `>= 100`). Host leases expire
  after `lease_ttl_ms`, allowing the `ShardZero` leader to reassign active
  shards to healthy peers and bump `route_epoch`.

## 4. Compaction, WAL Trimming, and GC Grace

| Setting | Default | Notes |
| --- | --- | --- |
| `manifest_gc_grace_ms` | `5000` | Grace window before deleting superseded manifests and SSTs |
| `max_wal_seg_bytes` | `8388608` (8 MiB) | Max WAL segment size before automatic roll |
| `max_wal_seg_extents` | `64` | Max append extents per WAL segment before roll |
| `split_threshold_bytes` | `67108864` (64 MiB) | Shard split threshold |
| `tombstone_compaction_ratio` | `0.25` | Tombstone fraction triggering rewrite compaction |
| `clamped_waste_threshold` | `0.50` | Dead fraction outside split clamp triggering rewrite |
| `lsm.num_levels` | `5` | LSM level count (`0..5`) |
| `lsm.l0_compaction_trigger` | `4` | L0 SST count triggering compaction |
| `lsm.l0_backpressure_threshold` | `16` | L0 SST count applying write backpressure |
| `lsm.level_size_base_bytes` | `67108864` (64 MiB) | L1 byte target |
| `lsm.target_sst_bytes` | `16777216` (16 MiB) | Target SSTable file size |

## 5. Observability and Hot-Path Syscall Gate

When `--metrics-bind <ip:port>` is set, `dbnode` exposes Prometheus metrics on
`http://<metrics-bind>/metrics` covering counters (`requests_total`,
`errors_total`, `exec_commits_total`, `queries_total`, `dedupe_hits_total`,
`auth_denied_total`, `splits_total`, `outbox_applied_total`), gauges
(`open_shards`, `memtable_bytes`, `active_txs`), and latency histogram
`rpc_latency_us`. Set `metrics_per_lane = true` in TOML to emit per-lane
breakdowns.

To verify zero forbidden synchronous data/filesystem syscalls occur on any
`dbnode-lane-*` thread under load, run:

```bash
scripts/check-dbnode-syscalls.sh
```

For DB-level and LFS-level consistency checks after unexpected restarts or
node replacements:

```bash
morzedb-cli fsck --cnode-anchor /etc/morze/anchor.json --tenant default
morze-ctl fs fsck --cnode-anchor /etc/morze/anchor.json
```
