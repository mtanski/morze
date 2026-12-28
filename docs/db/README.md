# morzedb Documentation (`db/` / `dbnode`)

`morzedb` is the distributed, shared-nothing transactional SQL database built directly into `morze` under `db/`. It uses `morze-lsm`, `morze-log`, `laneio`, `reactor`, `cnode`, and `snode` to provide range-partitioned SQL metadata and control-plane storage for higher-level services (object storage/S3 catalogs, NVMe-oF volume lineage and snapshots, RL/AI dataset catalogs).

## Reading Order

| Document | Summary |
| --- | --- |
| [architecture.md](architecture.md) | Crate layout, sans-IO core vs `dbnode` lanes, `cnode` keys, `Shard 0`, `TABLE GROUP`, splits, failover, outbox, and GC |
| [storage-format.md](storage-format.md) | `MZMF` v2 manifest, `MZST` v2 SSTable, `memcomparable` keys, `MDBC` v2 WAL, and `morzedb_rpc.capnp` |
| [client-and-cli.md](client-and-cli.md) | `morzedb-client`, `morzedb-snapshot`, and `morzedb-cli` options and slash commands |
| [operations.md](operations.md) | `dbnode.toml`, `morze-metrics`, `morze-logging`, `morze-auth`, `morzedb-fsck`, `morzedb-bench`, and syscall gate |
| [dbnode.example.toml](dbnode.example.toml) | Annotated example configuration covering every key, unit, and default |

## Scaling & Current Limits

- **Storage (`snode`):** Scales horizontally across `snode` pools using `cnode` HRW placement (`rep:n:w`, `ec:k:m`, `ulrc:k:l:g`).
- **Compute (`dbnode`):** Scales vertically across `--lanes N` (up to 253 shared-nothing `io_uring` lanes per process) and horizontally across `dbnode` hosts via `ShardZero` range routing and `cnode` lease failover/drain.
- **Current limits (not yet automatic):**
  - **Live shard rebalancing:** Shards move across `dbnode` hosts on drain/failover; spinning up a new `dbnode` does not automatically pull hot shards off existing nodes yet.
  - **`ShardZero` CAS contention:** Steady-state SQL reads/writes scale linearly across `dbnode`s, but high-frequency splits, DDL, and manifest commits serialize on the single `ShardZero` root pointer in `cnode` KV.
  - **Cross-shard 2PC:** Transactions are ACID within a single shard (and co-located `TABLE GROUP` tables); cross-shard mutations use async outbox delivery.
  - **Read replicas / follower reads:** Each shard currently has a single active owner lane.
  - **Async cold storage path:** Cold SST misses and WAL appends on `dbnode` lanes still use synchronous `SnodeClient` calls until `SnodeFiberReactor` and async foreground `NvmeReadCache` I/O are wired onto `lane.ring`.

## Performance Snapshot (`tmpfs` `morzedb-bench`, release, `idle_poll_time_us = 0`)

| Workload | Ops | Throughput | p50 | p99 | Errors |
| --- | ---: | ---: | ---: | ---: | ---: |
| `oltp-kv` | 2,000 | 49,376 ops/s | 20 us | 31 us | 0 |
| `range-scan` | 1,000 | 54,333 ops/s | 17 us | 28 us | 0 |
| `skip-scan` | 1,000 | 58,046 ops/s | 17 us | 23 us | 0 |
| `split-under-load` | 1,000 | 44,307 ops/s | 19 us | 36 us | 0 |

Cross-lane wakeup uses `laneio::LaneWaker` (`DOMAIN_WAKE` + `eventfd` + Dekker `SeqCst` barriers) with `reactor::AdaptiveSpinner` defaulting to `idle_poll_time_us = 0` (0% idle CPU).

## Quick Build & Test

```bash
# Cargo (from repo root)
cargo build --bin cnode --bin snode --bin dbnode --bin morzedb-fsck
cargo test -p morzedb-{turso-lsm,sql,proto,dbnode,client,cli,fsck,bench,snapshot}

# Bazel (from repo root)
bazel test --jobs=4 --test_output=errors //db/...
```
