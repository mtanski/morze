# CLI Reference

Command-line reference for Morze daemons and utility programs. Each entry
follows the section 1 and section 8 manual page conventions (`NAME`, `SYNOPSIS`,
`DESCRIPTION`, `OPTIONS`, `ENVIRONMENT`, `EXIT STATUS`, and `EXAMPLES`).

---

## `cnode`

**NAME**
`cnode` - cluster Raft control-plane node

**SYNOPSIS**
```text
cnode init --peers <id=ip:port,...> --out <path> [OPTIONS]
cnode serve --id <id> --anchor <path> --data <redb> --bind <ip:port> [OPTIONS]
```

**DESCRIPTION**
`cnode` implements the Raft-replicated control plane storing the `ClusterMap`,
replicated key-value entries, leases, and placement policy. The `init`
subcommand writes a bootstrap anchor JSON file containing the peer list and,
unless disabled, a shared cluster authentication token. The `serve` subcommand
persists the Raft log in the `redb` database specified by `--data` and listens
for peer and client RPC traffic on `--bind`. On invalid peer specifications,
token resolution errors, or run-time failures, `cnode` exits with status `1`;
command-line parse errors exit with status `2`.

**OPTIONS**

| Subcommand | Flag | Default | Description |
| --- | --- | --- | --- |
| `init` | `--peers <PEERS>` | required | Comma-separated `id=ip:port` Raft peers |
| `init` | `--out <OUT>` | required | Output path for anchor JSON file |
| `init` | `--auth-token-file <PATH>` | - | Write generated token or read existing token |
| `init` | `--generate-auth-token` | on | Generate random 32-byte hex cluster auth token |
| `init` | `--no-auth-token` | off | Opt out of generating an auth token (tests only) |
| `serve` | `--id <ID>` | required | Raft node ID (must appear in anchor JSON) |
| `serve` | `--anchor <ANCHOR>` | required | Path to cluster anchor JSON file |
| `serve` | `--data <DATA>` | required | Path to `redb` Raft log file |
| `serve` | `--bind <BIND>` | required | Local UDP bind address (`ip:port`) |
| `serve` | `--auth-token <TOKEN>` | anchor | Shared auth token overriding `anchor.auth_token` |
| `serve` | `--allow-unauthenticated` | off | Allow serving with no auth/Raft token (dev/tests only) |
| `serve` | `--down-out-grace-ms <MS>` | `300000` | Grace window after `Down` before marking devices `Out` (`0` disables) |
| `serve` | `--metrics-bind <ADDR>` | - | HTTP bind address for `/metrics`, `/healthz`, `/readyz`, `/debug/*` |
| `serve` | `--metrics-per-lane` | off | Emit per-lane Prometheus series on `/metrics` |
| `serve` | `--http-tls-cert <PATH>` | - | PEM cert chain enabling HTTPS on `--metrics-bind` |
| `serve` | `--http-tls-key <PATH>` | - | PEM private key enabling HTTPS on `--metrics-bind` |
| `serve` | `--http-tls-client-ca <PATH>` | - | PEM client CA bundle enabling mTLS |
| `serve` | `--log-level <LEVEL>` | `info` | `off`, `error`, `warn`, `info`, `debug`, `trace` |
| `serve` | `--log-file <PATH>` | stderr | Optional structured log file path |

**ENVIRONMENT**
- `MORZE_AUTH_TOKEN`: shared authentication token for `cnode serve`.

**EXIT STATUS**
- `0`: success.
- `1`: run-time or configuration error (including invalid `--peers` and token resolution errors in `cnode init`).
- `2`: `clap` command-line parse error.

**EXAMPLES**
```sh
cnode init --peers 1=127.0.0.1:7001 --out anchor.json --generate-auth-token
cnode serve --id 1 --anchor anchor.json --data cnode-1.redb --bind 127.0.0.1:7001
```

---

## `snode`

**NAME**
`snode` - multi-lane chunk and extent storage daemon

**SYNOPSIS**
```text
snode [OPTIONS]
```

**DESCRIPTION**
`snode` serves chunk and extent storage operations across one or more
`io_uring` lane threads over UDP (`BatchIoUring`), `AF_XDP`, or an optional
per-lane RDMA verbs data plane. Storage is backed by an in-memory store
(`--mem`), a single-lane directory (`--dir`), or a sharded fixed-unit `MZEX`
extent store image or block device (`--device`). When `--cnode-anchor` is
supplied, `snode` registers with `cnode` off-lane and enforces `ClusterMap`
write fencing. Invalid flags or environment variables exit with status `2`;
run-time I/O or initialization errors exit with status `1`.

**OPTIONS**

| Flag | Default | Description |
| --- | --- | --- |
| `--port <PORT>` | `0` | UDP port to bind (`0` = ephemeral) |
| `--bind-ip <IP>` | `127.0.0.1` | Local bind IP address |
| `--bearer <MODE>` | `udp` | Packet bearer: `udp` (`BatchIoUring`) or `afxdp` (`AF_XDP`) |
| `--mem` | off | In-memory backend (no persistence) |
| `--dir <DIR>` | - | Directory-backed chunk store (requires `--lanes 1`) |
| `--device <PATH>` | - | Sharded fixed-unit `MZEX` extent store image or block device |
| `--lanes <N>` | `1` | Serving lanes: `1`, `2`, `4`, `8`, or `16` |
| `--rx-buffers <N>` | auto | Per-lane RX ring size (`4096` at `<=9000` MTU, `512` on loopback) |
| `--staging-buf-kb <KB>` | `2048` | Per-lane packed-write staging buffer in KiB |
| `--map-epoch <EPOCH>` | `0` / fenced | Installed `ClusterMap` epoch for write fencing (`FENCE_UNINITIALIZED` until `cnode` registration when `--cnode-anchor` is set) |
| `--cnode-anchor <PATH>` | - | Anchor JSON enabling off-lane registration and epoch sync |
| `--node-id <ID>` | `1` | Node ID advertised to `cnode` |
| `--rack <LABEL>` | `rack-0` | Rack failure-domain label advertised to `cnode` |
| `--rdma-dev <DEV>` | - | Optional RDMA verbs device (for example, `mlx5_0` or `rxe0`) enabling per-lane RDMA data plane |
| `--rdma-gid-index <IDX>` | auto | RoCEv2/IB GID index (requires `--rdma-dev`; auto-discovered from `--bind-ip` if unset) |
| `--rdma-port <PORT>` | `1` | RDMA port number (must be `>= 1`, requires `--rdma-dev`) |
| `--rdma-netdev <IFACE>` | - | Netdev name to filter RoCEv2 GID auto-discovery (requires `--rdma-dev`) |
| `--device-flush <POLICY>` | `delayed` | `delayed`, `fsync`, `none`, or `durable` |
| `--durable-commit-ms <MS>` | `2` | Group-commit timer in ms for `--device-flush durable` |
| `--delayed-sync-ms <MS>` | `50` | Max sync window in ms for `--device-flush delayed` |
| `--trace` | off | Record op diagnostics in in-memory lane event ring |
| `--profile` | off | Collect lane timing profile counters |
| `--verify-on-read` | on | Verify each record's payload CRC on read |
| `--no-verify-read-crc` | off | Skip read-path payload CRC check |
| `--peer <ADDR>` | - | Optional expected peer address (diagnostics) |
| `--qd <N>` | `1024` | Outstanding small-RPC ceiling per session |
| `--mtu <BYTES>` | auto | Path MTU override (`1280..=65536`) |
| `--auth-token <TOKEN>` | - | Shared token for session `HELLO` and `/debug/*` |
| `--metrics-bind <ADDR>` | - | HTTP bind address for `/metrics` and `/debug/*` |
| `--metrics-per-lane` | off | Emit per-lane Prometheus series on `/metrics` |
| `--http-tls-cert`, `--http-tls-key`, `--http-tls-client-ca` | - | Optional HTTPS / mTLS files for `--metrics-bind` |
| `--log-level <LEVEL>` | `info` | `off`, `error`, `warn`, `info`, `debug`, `trace` |
| `--log-format <FMT>` | `text` | `text` or `json` |
| `--log-file <PATH>` | stderr | Optional log file path |

**ENVIRONMENT**
- `MORZE_AUTH_TOKEN`: shared authentication token for session `HELLO` and `/debug/*`.
- `SNODE_VERIFY_READ_CRC`: `1/true/on` or `0/false/off` (default on).
- `SNODE_FIXED_READ_MIB`: registered `FixedReadPool` size per lane (`1..=64`, default `32`).
- `SNODE_TRACE_POW2`: ring capacity `2^N` records (`8..=24`, default `16`).
- `SNODE_TRACE_RID`: filter trace to one chunk ID (first 8 bytes as 16 hex chars).
- `SNODE_TRACE_DUMP`: file path for shutdown trace dump (default stderr).

**EXIT STATUS**
- `0`: success.
- `1`: run-time error.
- `2`: usage error or invalid flag or environment variable value.

**EXAMPLES**
```sh
snode --device /dev/nvme0n1p4 --lanes 4 --bearer udp --bind-ip 10.77.0.1 \
  --port 9000 --device-flush durable --cnode-anchor anchor.json --node-id 1
```

---

## `snode-fsck`

**NAME**
`snode-fsck` - offline formatter and integrity checker for `MZEX` extent stores

**SYNOPSIS**
```text
snode-fsck format [OPTIONS] <IMAGE>            # alias: extent-format
snode-fsck format-extent [OPTIONS] <IMAGE>
snode-fsck fsck <IMAGE>                        # aliases: check, extent-fsck, check-extent
snode-fsck populate-extent [OPTIONS] <IMAGE>
```

**DESCRIPTION**
`snode-fsck` formats, populates, and verifies `MZEX` extent store image files
and block devices while `snode` is stopped. `format` and `format-extent`
initialize shard headers, superblocks, and metadata regions for the selected
device class. `fsck` checks on-disk metadata and allocation invariants without
modifying a healthy store; `populate-extent` writes deterministic test chunks
for validation. Format or verification failures exit with status `1`, and usage
errors exit with status `2`.

**OPTIONS**

| Subcommand | Flag | Default | Description |
| --- | --- | --- | --- |
| `format` | `--size-mb <MB>` | `64` | Total image size in MiB |
| `format` | `--unit-kb <KB>` | `4096` | Allocation unit size in KiB |
| `format-extent` | `--unit-mib <MB>` | `4` | Allocation unit size in MiB |
| `format-extent` | `--units <N>` | `512` | Total allocation unit count |
| both format | `--class <CLASS>` | `nvme` | `nvme`, `zns`, `cmrhdd`, or `hmsmr` |
| both format | `--shards <N>` | by class | Fixed shard count (`nvme=8`, `zns=4`, `cmrhdd=1`, `hmsmr=1`) |
| both format | `--meta-mib <MB>` | `0` | Metadata region size per shard (`0` = auto) |
| `populate-extent` | `--chunks <N>` | `512` | Deterministic test chunks to write |
| `populate-extent` | `--chunk-mib <MB>` | `4` | Chunk size in MiB |

**ENVIRONMENT**
- None.

**EXIT STATUS**
- `0`: success.
- `1`: format or verification error.
- `2`: usage error.

**EXAMPLES**
```sh
snode-fsck format-extent /dev/nvme0n1p4 --class nvme --shards 16 --unit-mib 64 --units 16384
snode-fsck fsck /dev/nvme0n1p4
```

---

## `rnode`

**NAME**
`rnode` - autonomous chunk and placement-group repair worker daemon

**SYNOPSIS**
```text
rnode --id <ID> [OPTIONS]
```

**DESCRIPTION**
`rnode` polls `cnode` for queued repair jobs targeting `--pool`, acquires
time-bounded job leases, and reconstructs or replicates degraded chunks across
`snode` peers. When the fraction of `out` or `down` devices exceeds
`--max-out-fraction`, the circuit breaker halts automatic enqueueing to avoid
cascading rebuild traffic. With `--once`, `rnode` executes a single repair tick
and exits; run-time errors exit with status `1` and usage errors exit with
status `2`.

**OPTIONS**

| Flag | Default | Description |
| --- | --- | --- |
| `--id <ID>` | required | Unique worker node ID |
| `--cnode-anchor <PATH>` | - | Path to `cnode` anchor JSON file |
| `--cnode-peers <PEERS>` | - | Comma-separated `[id=]addr` peers |
| `--auth-token <TOKEN>` | - | Shared cluster auth token |
| `--pool <ID>` | `1` | Pool ID to repair |
| `--poll-ms <MS>` | `1000` | Poll interval in ms |
| `--lease-ttl-ms <MS>` | `30000` | Job lease TTL in ms |
| `--max-out-fraction <F>` | `0.15` | Circuit breaker halting auto-enqueue above out/down ratio |
| `--once` | off | Run one repair tick and exit |
| `--metrics-bind <ADDR>` | - | HTTP bind address for `/metrics` |
| `--metrics-per-lane` | off | Emit per-lane Prometheus series |
| `--log-level <LEVEL>` | `info` | `off`, `error`, `warn`, `info`, `debug`, `trace` |
| `--log-file <PATH>` | stderr | Optional log file path |

**ENVIRONMENT**
- `MORZE_AUTH_TOKEN`: optional shared cluster authentication token.

**EXIT STATUS**
- `0`: success.
- `1`: run-time error.
- `2`: usage error.

**EXAMPLES**
```sh
rnode --id 1 --cnode-anchor anchor.json --pool 1 --once
```

---

## `lfsnode`

**NAME**
`lfsnode` - nonblocking multi-lane distributed filesystem metadata daemon

**SYNOPSIS**
```text
lfsnode --id <ID> --bind <ADDR> [OPTIONS]
```

**DESCRIPTION**
`lfsnode` serves distributed filesystem metadata operations (directories,
inodes, extent manifests, renames, splits, and merges) over UDP across one or
more thread-per-core lanes. Shard ownership is fenced by time-bounded leases
stored in `cnode`, and shard WAL state is persisted on `snode`. When `--follow`
is enabled, the daemon tracks remote active shards as warm standbys; when
`--auto-split` is enabled, hot subdirectories split based on `HeatTracker`
signals. Run-time errors exit with status `1` and usage errors exit with
status `2`.

**OPTIONS**

| Flag | Default | Description |
| --- | --- | --- |
| `--id <ID>` | required | Unique node ID |
| `--bind <ADDR>` | required | UDP socket address for `lfsnode` RPCs |
| `--cnode-anchor <PATH>` | - | Path to `cnode` anchor JSON file |
| `--cnode-peers <PEERS>` | - | Comma-separated `[id=]addr` peers |
| `--lease-ttl-ms <MS>` | `10000` | Shard lease TTL in ms |
| `--max-cached-inodes <N>` | `1000000` | Per-shard cached inode cap (`0` for unbounded) |
| `--lanes <N>` | `1` | Thread-per-core lane count |
| `--follow` | off | Track remote active shards as warm standbys |
| `--auto-split` | off | Split hot subdirectories based on `HeatTracker` signals |
| `--metrics-bind <ADDR>` | - | HTTP bind address for `/metrics` |
| `--metrics-per-lane` | off | Emit per-lane Prometheus series |
| `--log-level <LEVEL>` | `info` | `off`, `error`, `warn`, `info`, `debug`, `trace` |
| `--log-file <PATH>` | stderr | Optional log file path |

**ENVIRONMENT**
- `MORZE_AUTH_TOKEN`: optional shared authentication token read when `--cnode-peers` is supplied; otherwise uses the token in `--cnode-anchor` when present.

**EXIT STATUS**
- `0`: success.
- `1`: run-time error.
- `2`: usage error.

**EXAMPLES**
```sh
lfsnode --id 1 --bind 127.0.0.1:9300 --cnode-anchor anchor.json --lanes 2 --auto-split
```

---

## `morze-ctl`

**NAME**
`morze-ctl` - cluster control-plane, filesystem, repair, and EC utility

**SYNOPSIS**
```text
morze-ctl [GLOBAL OPTIONS] <COMMAND> [SUBCOMMAND] [OPTIONS]
```

**DESCRIPTION**
`morze-ctl` is the administrative command-line interface for Morze clusters. It
issues RPCs to `cnode` for cluster map inspection, node and device state
changes, pool management, KV entries, leases, and Raft membership changes; to
`lfsnode` and `snode` for filesystem administration, re-encoding, garbage
collection, and `fsck`; and to `rnode` queues for repair inspection. The `ec`,
`viz`, and `tui` commands perform offline coding analysis, placement
visualization, and live status display. Run-time or RPC failures exit with
status `1`; usage errors exit with status `2`.

**OPTIONS**
Global options accepted before or after subcommands:

| Flag | Description |
| --- | --- |
| `--cnode-anchor <PATH>` | Path to `cnode` anchor JSON file (alias: `--anchor`) |
| `--cnode-peers <PEERS>` | Comma-separated `[id=]host:port` peers (alias: `--peers`) |
| `--auth-token <TOKEN>` | Cluster auth token |
| `--json` | Emit JSON output |

Commands:

| Command | Subcommands / Purpose |
| --- | --- |
| `status` | Raft leader, term, `map_epoch`, and cluster counts |
| `map` | Print the full `ClusterMap` |
| `node` | `list`, `set-state` (`up`, `draining`, `down`) |
| `device` | `set-state` (`in`, `out`, `degraded`) |
| `pool` | `create`, `list`, `override-pg`, `clear-override`, `chunks` |
| `place` | Preview HRW placement (`--pool`, `--chunk`, `--rep`) |
| `kv`, `lease`, `conf-change` | Replicated KV, leases, and Raft membership changes |
| `fs` | `init`, `ls`, `stat`, `mkdir`, `put`, `cat`, `rm`, `rmdir`, `settings`, `shards`, `nodes`, `reencode`, `gc`, `fsck` |
| `repair` | `queue`, `scan`, `report-corrupt` |
| `ec` | `calc`, `compare`, `search` (offline EC / `UniformLrc` calculator) |
| `viz` | ASCII failure-domain and PG placement visualizer |
| `tui` | Interactive live cluster dashboard |

Key subcommand flags:

| Subcommand | Key flags / defaults |
| --- | --- |
| `pool create` | `--id`, `--name`, `--pg-count` (`64`), `--domain` (`rack`), `--rep` (replication only, e.g., `rep:3:2` or `3/2`), `--allowed`, `--domain-constraint`, `--is-meta` |
| `kv` | `get`, `put`, `delete`, `list` (optional prefix) |
| `lease` | `get`, `acquire`, `release`, `list` (optional prefix) |
| `conf-change` | `add-voter`, `remove-voter` |
| `fs put` / `fs reencode` | `fs put [--file <PATH> \| --data <DATA>] <PATH>`; `fs reencode --protection <SPEC> <PATH>` (e.g., `rep:3:2`, `ec:5:2:4096`, `ulrc:24:3:3[:4096]`) |
| `fs gc` / `fs fsck` | `fs gc` resumes pending tombstones; `fs fsck [--dry-run] [--gc] [--gc-grace-ms <MS>]` (default `5000`) |
| `repair scan` / `report-corrupt` | `repair scan` enqueues degraded PGs; `report-corrupt --pool <ID> --chunk <U128> --device <ID> [--surviving <N>]` |
| `ec calc` / `compare` / `search` | `--domains` (`40`), `--drives-per-domain` (`12`), `--drive-size-tb` (`16`), `--drive-afr` (`0.02`), `--domain-afr` (`0.005`), `--domain-mttr-hours` (`2`), `--rebuild-bw-mbps` (`200`), `--mttr-hours`, `--chunk-bytes` (`4194304`), `--loss-rate` (`0.01`), `--pg-count` (`1024`), `--layer`; `search` adds `--min-dur-nines` (`11`) |
| `viz` | `--racks` (`6`), `--nodes-per-rack` (`2`), `--drives-per-node` (`2`), `--drive-sizes-tb` (`15.36,30.72,61.44`), `--max-racks-shown` (`8`), `--rep` (`rep:3:2`), `--samples` (`256`), `--pg-count` (`64`), `--domain-constraint` |
| `tui` | Uses global options only (`--cnode-anchor`, `--cnode-peers`, `--auth-token`, `--json`) |

**ENVIRONMENT**
- `MORZE_AUTH_TOKEN`: optional cluster authentication token.

**EXIT STATUS**
- `0`: success.
- `1`: run-time error.
- `2`: usage error.

**EXAMPLES**
```sh
morze-ctl --cnode-anchor anchor.json pool create --id 1 --name data --pg-count 64 --rep rep:3:2
morze-ctl --cnode-anchor anchor.json fs fsck --dry-run
morze-ctl ec compare rep:3:2 rs:8:2 ulrc:32:4:4
```

---

## `dbnode`

**NAME**
`dbnode` - multi-lane SQL database server backed by `lfsnode` and `cnode`

**SYNOPSIS**
```text
dbnode [OPTIONS]
```

**DESCRIPTION**
`dbnode` serves `morzedb` SQL RPC traffic over UDP across one or more
thread-per-core lanes, storing manifests, WAL segments, and SSTables in
`lfsnode` and `snode` with coordination via `cnode`. Options may be supplied
from a TOML configuration file via `--config` and overridden on the command
line. Unless `--allow-unauthenticated` is passed, `dbnode` fails closed with
exit status `2` when neither `--auth-token` nor `MORZEDB_AUTH_TOKEN` is set;
run-time failures exit with status `1`.

**OPTIONS**

| Flag | Default | Description |
| --- | --- | --- |
| `--config <PATH>` | - | Optional TOML config file (see `docs/db/dbnode.example.toml`) |
| `--cnode-anchor <PATH>` | - | Path to `cnode` anchor JSON file |
| `--cnode-peers <PEERS>` | - | Comma-separated `[id=]host:port` peers |
| `--bind <ADDR>` | config | UDP bind address for `dbnode` RPCs |
| `--lanes <N>` | config | Number of thread-per-core lane threads |
| `--node-id <ID>` | config | Unique node ID |
| `--tenant <NAME>` | config | Tenant identifier |
| `--auth-token <TOKEN>` | - | Auth token (required unless `--allow-unauthenticated`) |
| `--allow-unauthenticated` | off | Opt into unauthenticated mode (fail-closed by default) |
| `--metrics-bind <ADDR>` | - | HTTP bind address for `/metrics` |
| `--log-level <LEVEL>` | config | `off`, `error`, `warn`, `info`, `debug`, `trace` |
| `--log-file <PATH>` | stderr | Optional structured log file path |

**ENVIRONMENT**
- `MORZEDB_AUTH_TOKEN`: fallback authentication token.

**EXIT STATUS**
- `0`: success.
- `1`: run-time error.
- `2`: usage error or missing authentication token.

**EXAMPLES**
```sh
dbnode --cnode-anchor anchor.json --bind 0.0.0.0:9400 --lanes 4 --node-id 1 --tenant default
```

---

## `morzedb-cli`

**NAME**
`morzedb-cli` - interactive SQL shell, batch runner, and database `fsck`

**SYNOPSIS**
```text
morzedb-cli [OPTIONS]
morzedb-cli fsck [OPTIONS]
```

**DESCRIPTION**
`morzedb-cli` executes SQL statements interactively, from `--exec`, or from
`--file` against either a live `dbnode` cluster (`--dbnode`) or an offline
embedded database directory (`--local`). The `fsck` subcommand validates
ShardZero metadata, manifests, SSTables, and outbox state for the given tenant
via `cnode`. Query, verification, or run-time errors exit nonzero; usage errors
exit with status `2`.

**OPTIONS**

| Flag | Default | Description |
| --- | --- | --- |
| `--dbnode <ADDR>` | - | Target `dbnode` UDP address (cluster mode) |
| `--cnode-anchor <PATH>` | - | Path to `cnode` anchor JSON file |
| `--cnode-peers <PEERS>` | - | Comma-separated `[id=]host:port` peers |
| `--tenant <NAME>` | `default` | Tenant identifier |
| `--auth-token <TOKEN>` | - | Authentication token |
| `--local <DIR>` | - | Embedded offline local database directory |
| `--exec <SQL>` | - | Execute one SQL string and exit |
| `--file <PATH>` | - | Execute SQL statements from file and exit |
| `--format <FMT>` | `table` | `table`, `json`, or `csv` |
| `--shard-id <ID>` | `1` | Active shard ID for cluster SQL ops |
| `--group <NAME>` | `default` | Default table group name for DDL |

The `fsck` subcommand accepts `--cnode-anchor`, `--cnode-peers`, `--tenant`,
`--auth-token`, and `--json`.

**ENVIRONMENT**
- `MORZEDB_AUTH_TOKEN`: default authentication token.

**EXIT STATUS**
- `0`: success.
- `1`: query, `fsck`, or run-time error (nonzero).
- `2`: usage error.

**EXAMPLES**
```sh
morzedb-cli --local /tmp/scratch --exec "SELECT 1;"
morzedb-cli fsck --cnode-anchor anchor.json --tenant default --json
```

---

## `morzedb-bench`

**NAME**
`morzedb-bench` - end-to-end OLTP benchmark driver for `morzedb`

**SYNOPSIS**
```text
morzedb-bench [OPTIONS]
```

**DESCRIPTION**
`morzedb-bench` drives point-read, point-write, mixed, or scan SQL workloads
against an external `dbnode` (`--dbnode`) or an in-process cluster created on
`tmpfs` (`--embedded-lfs`). It creates and seeds the `bench_kv` table unless
`--skip-seed` is supplied, executes `--ops` operations across `--threads`
client threads, and reports throughput and latency as text or JSON. Benchmark
or run-time failures exit nonzero; usage errors exit with status `2`.

**OPTIONS**

| Flag | Default | Description |
| --- | --- | --- |
| `--dbnode <ADDR>` | - | Target `dbnode` UDP address (external cluster mode) |
| `--embedded-lfs` | off | Spawn in-process `cnode` + `snode` + `lfsnode` + `dbnode` on tmpfs |
| `--embedded-lanes <N>` | `2` | `dbnode` lane count in `--embedded-lfs` mode |
| `--tenant <NAME>` | `default` | Tenant identifier |
| `--auth-token <TOKEN>` | - | Authentication token |
| `--shard-id <ID>` | `1` | Target shard ID |
| `--group <NAME>` | `bench` | Table group name for `bench_kv` |
| `--workload <NAME>` | `mixed` | `point-read`, `point-write`, `mixed`, or `scan` |
| `--rows <N>` | `100` | Rows to seed |
| `--ops <N>` | `500` | Total workload operations |
| `--threads <N>` | `1` | Concurrent client threads |
| `--read-ratio <F>` | `0.8` | Read fraction in `mixed` workload (`[0.0, 1.0]`) |
| `--value-bytes <N>` | `64` | Value payload size in bytes |
| `--timeout-ms <MS>` | `10000` | Per-RPC timeout in ms |
| `--skip-seed` | off | Skip table creation and initial seeding |
| `--json` | off | Emit JSON report |

**ENVIRONMENT**
- `MORZEDB_AUTH_TOKEN`: default authentication token.

**EXIT STATUS**
- `0`: success.
- `1`: benchmark or run-time error (nonzero).
- `2`: usage error.

**EXAMPLES**
```sh
morzedb-bench --embedded-lfs --embedded-lanes 2 --workload mixed --rows 200 --ops 2000 --threads 4 --json
```
