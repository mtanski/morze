# Control Plane (`cnode`) and Storage Hierarchies

`cnode` is the cluster control plane daemon for `morze`. It maintains cluster
membership, device inventory, storage pools, monotonic `map_epoch` revisions,
and generic key-value and lease state. Using this metadata, clients and `snode`
storage nodes compute chunk placement locally without consulting `cnode` on
the data path.

## 1. Role and Guarantees

`cnode` stores only `O(nodes)` cluster metadata and replicates it through an
embedded Raft consensus group:

- Membership and health records store node identities, ordered failure-domain
  labels, state (`Up`, `Draining`, or `Down`), and lease expiry timestamps.
- Physical device inventory records store device class, allocation unit size,
  run-time lane count, fixed shard count, capacity and used byte counts, state
  (`In`, `Out`, or `Degraded`), and optional RDMA capabilities.
- Storage pool records store pool ID, name, protection policy, and a
  power-of-two `pg_count` bounded by `1_048_576` (`1 << 20`).
- Topology versioning maintains a monotonic `map_epoch`, incremental map
  deltas, and acting-set overrides for migration or repair.
- Generic coordination state provides key-value entries, monotonic-epoch
  leases, and atomic compare-and-swap (CAS) transactions consumed by `lfsnode`
  and `rnode`.

`cnode` is excluded from the read and write data paths, and it does not store
user objects, directory trees, or per-chunk maps. It has no external run-time
dependencies such as etcd, ZooKeeper, or Postgres. An `snode` daemon boots from
its local `MZEX` superblock and does not require `cnode` to open its devices.

## 2. Physical and Logical Hierarchies

Hardware topology and logical durability or tiering policies are represented as
two separate trees:

```text
Physical topology (owned by cluster hardware)
Cluster (cluster_uuid, map_epoch)
 +-- FailureDomain (for example, region / zone / rack)
      +-- Node (node_id, addr, state, lease_until_ms)
           +-- Device (device_id, udp_port, class, unit, lanes, rdma?)
                +-- Shards (shard_count fixed at format time)
                |    +-- Lanes (run-time power-of-2 dividing shards)
                +-- Units (alloc_unit_bytes: for example, 4 MiB NVMe)

Logical placement (owned by pools)
Cluster
 +-- Pool (pool_id: u32, name, policy, pg_count <= 1_048_576)
      +-- PlacementGroup (pg_id = chunk_pg(chunk_id, pg_count))
           +-- Chunk (pool_id: u32, chunk_id: u128, encoding_id: u8)
                +-- Extents on each target drive's shard = pg_id % shard_count
```

Placement follows the HRW algorithm and failure-domain rules defined in
[placement-replication-codes.md](placement-replication-codes.md). Within each
selected drive, the shard index is `shard = pg_id % shard_count` and the lane
index is `lane = shard % lanes`.

## 3. 128-Bit Chunk IDs and Placement Hints

Each 128-bit `chunk_id` packs four bit fields:

- `[127..124]` (4 bits): chunk kind.
- `[123..108]` (16 bits): `placement_set_hint`.
- `[107..48]` (60 bits): instance ID.
- `[47..0]` (48 bits): sequence number.

A `placement_set_hint` of `0` selects standard hash placement across the pool.
Values in `1..=65535` carry an explicit affinity hint for cold or superblock
packing without adding a separate table in `cnode`.

## 4. Consensus, Persistence, and Failure Modes

`cnode` runs as a 3-node or 5-node Raft group embedding sans-IO `raft-rs` with
`redb` in a single static binary, with no Tokio run time on the consensus
loop.

```text
Client / lfsnode / rnode
   |  OP_PROPOSE (client_id, proposal_seq, command)
   v
cnode leader (shinkansen over io_uring)
   |-- lookup applied-proposal cache -> hit returns committed map_epoch
   |-- propose -> raft-rs -> single redb write txn
   |-- replicate via OP_RAFT_STEP / OP_RAFT_SNAP_CHUNK (HMAC-tagged)
   v
Commit -> state machine apply (dedupes within 16_384-entry window)
```

Each Raft ready batch commits `HardState`, log entries, conflict truncations,
and snapshots in a single `redb` write transaction. Fatal storage or snapshot
decode errors terminate `cnode serve` with exit status `1`.

Retried proposals are deduplicated across leader failovers within a bounded
`16_384`-entry window, providing exact-once application for retries that remain
in that window. Incoming `OP_RAFT_STEP` and `OP_RAFT_SNAP_CHUNK` messages are
dropped if the sender matches the local node ID or is not a configured peer.

## 5. Authentication and Transport Security

Authentication is performed once per session during the `shinkansen`
`Frame::Hello` handshake. The verified credentials are cached as a session
bitmask that is checked in `O(1)` time per RPC, without per-operation
cryptographic envelopes or allocations.

`cnode init` generates a 32-byte (64-hex-character) random auth token and Raft
token, writing `anchor.json` (and an optional `--auth-token-file`) with mode
`0600`. `--generate-auth-token` matches the default; `--no-auth-token` disables
token generation for local unauthenticated test anchors.

`cnode serve` loads the anchor before starting the HTTP metrics server and
accepts `--auth-token` (environment variable `MORZE_AUTH_TOKEN`) to override
the anchor token. It refuses to start without configured client and Raft tokens
unless `--allow-unauthenticated` is specified explicitly.

The off-lane HTTP metrics and debug server requires a debug auth token for
`/debug/*` endpoints and supports TLS and mTLS through `--http-tls-cert`,
`--http-tls-key`, and `--http-tls-client-ca`.

## 6. Metrics and Operator Commands

`cnode` exports lock-free Prometheus counters and writes warnings and errors
through nonblocking structured logging; it does not call `eprintln!` on the
consensus loop.

- `raft_step_decode_errors_total` counts malformed `OP_RAFT_STEP` or
  reassembled snapshot payloads that were dropped.
- `raft_unknown_peer_drops_total` counts messages rejected for unknown or
  spoofed self peer IDs.
- `raft_inbound_queue_drops_total` counts inbound RPCs rejected when the
  bounded event-loop channel is full.
- `raft_outbound_queue_drops_total` counts outbound Raft messages dropped due
  to per-peer queue overflow (`256` entries per peer).
- `raft_outbound_submit_errors_total` counts outbound Raft messages that failed
  permanently during submission; transient handshake or credit stalls remain
  queued.

The following commands initialize a 3-node anchor, start node 1 with metrics
enabled, create a mixed-encoding pool, and preview placement:

```bash
# 1. Initialize a 3-node anchor (generates 0600 auth token by default)
cnode init --peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 \
  --out ./anchor.json

# 2. Start node 1 with metrics enabled
cnode serve --id 1 --anchor ./anchor.json --data ./cnode-1.redb \
  --bind 127.0.0.1:7001 --metrics-bind 127.0.0.1:9101

# 3. Inspect cluster status and create/list a mixed-encoding pool
morze-ctl --cnode-anchor ./anchor.json status
morze-ctl --cnode-anchor ./anchor.json pool create \
  --id 1 --name data --pg-count 64 --domain rack \
  --rep rep:3:2 --allowed ec:4:2:4096,ulrc:16:2:3:4096
morze-ctl --cnode-anchor ./anchor.json pool list

# 4. Preview placement and render failure-domain topology in ASCII
morze-ctl --cnode-anchor ./anchor.json place --pool 1 --chunk 42 --rep rep:3:2
morze-ctl --cnode-anchor ./anchor.json viz --racks 6 --nodes-per-rack 2 \
  --drives-per-node 2 --rep rep:3:2 --domain-constraint rack:1
```

## See Also

- [multi-lane-storage.md](multi-lane-storage.md) -- per-drive shard and lane
  execution inside `snode`
- [placement-replication-codes.md](placement-replication-codes.md) -- HRW
  scoring, failure-domain constraints, protection ladder, and `encoding_id`
- [rnode.md](rnode.md) -- repair daemon using `cnode` KV state and leases
- [lfs.md](lfs.md) -- metadata daemon using `cnode` leases
