# Operations Guide

## `dbnode.toml` Configuration

`DbnodeConfig::from_toml` loads configuration with `deny_unknown_fields` and
strict startup validation (`DbnodeConfig::validate`). Invalid values fail
startup immediately rather than being silently clamped.

| Key | Default | Validation / Notes |
| --- | --- | --- |
| `node_id` | `1` | Must be `> 0` |
| `tenant_id` | `"default"` | Non-empty ASCII alphanumeric, `-`, or `_`; max 128 bytes |
| `pool_id` | `1` | Must be `> 0` |
| `cluster_uuid` | `0` | Decimal or `0x`-prefixed hex; must be non-zero when `cnode_peers` is set |
| `bind_addr` | `127.0.0.1:9400` | SocketAddr; must differ from `metrics_bind` |
| `cnode_peers` | `[]` | Unique list of `SocketAddr` strings |
| `data_dir` | `./dbnode-data` | Local data directory |
| `lanes` | `1` | Must be in `1..=253` (tags `254..=255` reserved for background chunk IDs) |
| `lease_ttl_ms` | `3000` | Must be `>= 100` |
| `ingress_channel_cap` | `1024` | Must be `> 0` |
| `block_cache_bytes` | `67108864` (64 MiB) | Must be `> 0`; propagates to `lsm.max_cached_bytes` if unset |
| `memtable_budget_bytes` | `67108864` (64 MiB) | Must be `> 0` |
| `max_open_shards` | unset | If set, must be `> 0` |
| `split_threshold_bytes` | `67108864` (64 MiB) | Auto-split threshold |
| `tombstone_compaction_ratio` | `0.25` | Finite, strictly in `(0.0, 1.0)` |
| `clamped_waste_threshold` | `0.50` | Finite, strictly in `(0.0, 1.0)` |
| `metrics_bind` | unset | Optional HTTP bind addr; must differ from `bind_addr` |
| `metrics_per_lane` | `false` | Enable per-lane metrics export |
| `log_level` | `"info"` | `trace`, `debug`, `info`, `warn`, or `error` |
| `log_file` | unset | Optional structured log output path |
| `slow_query_ms` | `250` | Slow query logging threshold |
| `max_vm_steps` | `1000000` | If set, must be `> 0` |
| `nvme_cache_path` | unset | Optional off-lane Tier-2 local NVMe CRC32 read cache directory |
| `nvme_cache_max_bytes` | `268435456` (256 MiB) | Must be `> 0` when `nvme_cache_path` is set |
| `max_connections` | `256` | Must be `> 0` |
| `reply_timeout_ms` | `10000` | Must be `> 0` |
| `dedupe_ring_cap` | `1024` | Must be `> 0` |
| `manifest_gc_grace_ms` | `5000` | Must be `> 0` |
| `failover_poll_ms` | `0` | Dead-lease failover watchdog interval in ms (`0` disables background polling) |

### `[lsm]` Section Defaults

| Key | Default | Notes |
| --- | --- | --- |
| `lsm.num_levels` | `5` | Must be `> 0` |
| `lsm.block_size` | unset (uses `morze-lsm` default `16 KiB`) | Must be `> 0` |
| `lsm.l0_compaction_trigger` | `4` | Must be `> 0` |
| `lsm.l0_backpressure_threshold` | `16` | Must be `>= lsm.l0_compaction_trigger` |
| `lsm.level_size_base_bytes` | `67108864` (64 MiB) | Must be `> 0` |
| `lsm.level_size_multiplier` | `morze-lsm` default | Must be `> 0` |
| `lsm.target_sst_bytes` | `16777216` (16 MiB) | Must be `> 0` |
| `lsm.max_cached_blocks` | `morze-lsm` default | Optional block count cap |
| `lsm.max_cached_bytes` | `67108864` (64 MiB) | Must be `> 0` |
| `lsm.max_meta_cache_bytes` | `16777216` (16 MiB) | Must be `> 0` |
| `lsm.bits_per_key` | `morze-lsm` default | Must be `> 0` |
| `lsm.tombstone_compaction_ratio` | `0.25` | Finite, strictly in `(0.0, 1.0)` |
| `lsm.clamped_waste_threshold` | `0.50` | Finite, strictly in `(0.0, 1.0)` |
| `lsm.level_pool_ids` | `[]` | Every entry must be `> 0` |

## Observability and Auth

- **`morze-metrics` HTTP endpoints** (when `metrics_bind` is configured):
  - `GET /metrics` -- Prometheus-style node metrics
  - `GET /metrics/lanes` -- per-lane metrics snapshot
  - `GET /healthz` -- liveness check (`200 ok`)
  - `GET /readyz` -- readiness check
- **`morze-logging`:**
  - Zero-allocation SPSC `rtrb` ring forwarding from lane threads to a
    background writer so logging never blocks or performs disk I/O on lanes.
  - Runtime endpoints served alongside metrics:
    - `POST /debug/log-level` -- adjust log level dynamically
    - `GET /debug/logs` -- inspect recent buffered log entries
- **`morze-auth`:**
  - Single-tenant enforcement on lane handlers checks `Principal.tenant_id`
    against the configured `dbnode` `tenant_id` and rejects mismatches.

## `morzedb-fsck`

Audits cluster metadata, manifest CRC32 integrity, shard range contiguity,
shared SST refcounts, and outbox watermarks, and supports live barrier-gated
orphan chunk GC:

```bash
# Audit only
morzedb-fsck --cnode-peers 1=127.0.0.1:7001,2=127.0.0.1:7002 \
  --tenant-id default --pool-id 1 --cluster-uuid 0x1 --json

# Live orphan GC (requires persistent --seen-state; refuses deletion unless
# --assume-outbox-caught-up is passed and fails closed on missing Down snodes
# or unreadable TempPinTable state)
morzedb-fsck --cnode-peers 1=127.0.0.1:7001,2=127.0.0.1:7002 \
  --tenant-id default --pool-id 1 --cluster-uuid 0x1 \
  --gc-orphans --seen-state /var/lib/morzedb/fsck-seen.json \
  --min-age-secs 3600 --assume-outbox-caught-up
```

`SnodeChunkInventory` lists live chunks across all `Up` and `Draining` snodes
serving `--pool-id` via `SnodeClient::list_pool_chunks`, failing closed if any
matching `Down` node exists or any query fails. Unseen chunks record age `0`
in `--seen-state` (written atomically via `create_new` temp file + `sync_all` +
rename) and are deleted only after surviving `--min-age-secs` while unpinned
in the merged cluster `TempPinTable` (covering `shard_zero` owners, active
leases from `list_leases`, and `--node-id` flags).

## `morzedb-bench`

Workload generator supporting in-process servers or live `--anchor <addr>`
targets:

```bash
./scripts/capped.sh -m 6G -- ./target/release/morzedb-bench \
  --workload oltp-kv --ops 500 --keys 100 --prefixes 16 --json
```

Workloads: `oltp-kv`, `range-scan`, `skip-scan`, `split-under-load`.

## Hot-Path Syscall Verification

```bash
./scripts/check-hotpath-syscalls.sh
```

Starts `dbnode` with 2 lanes and `--log-level debug` under `capped.sh`, attaches
`strace` to `dbnode-lane-*` threads, runs `morzedb-bench --ops 1000`, and fails
if any `pread64`, `pwrite64`, `fsync`, or `fdatasync` syscall occurs on a lane
thread.

## Quint Formal Verification

```bash
./scripts/capped.sh -m 4G -- bash scripts/quint.sh
```

Parses, typechecks, simulates invariants, and verifies reachability witnesses
for `models/split_and_failover.qnt`, `models/outbox_gc_barrier.qnt`, and
`models/shard_zero_election.qnt`.

## Current Scope Boundaries

- Single-shard ACID transactions only (no cross-shard 2PC, distributed SQL
  joins, or global secondary indexes).
- No online `CREATE INDEX` backfill or online `ALTER TABLE` data rewrites.
- No shard `MERGE`, automatic shard rebalancing, or follower reads.
- Native Rust client and CLI only (no PostgreSQL or MySQL wire protocol).
- Single-tenant `Principal.tenant_id` check only; no full multi-tenant RBAC,
  mTLS, backup/PITR, or multi-region WAN replication.
- `vendor/turso_core` remains vendored in-tree until extracted to a pinned git
  fork.
