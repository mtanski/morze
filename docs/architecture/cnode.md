# Control Plane (`cnode`) and Storage Hierarchies

`cnode` is the cluster control plane for `morze`.
It tracks machines, devices, lanes, storage pools, generic KV/lease state, and
`map_epoch` so clients and `snode` storage nodes can compute placement locally
with zero coordinator on the data path.

See [multi-lane-storage.md](multi-lane-storage.md) for per-drive `M` shard and
`K` lane execution inside `snode`.

## 1. Role & Non-Goals

`cnode` owns only `O(nodes)` cluster metadata:

- Membership and health (`NodeRecord`, failure domains, leases).
- Physical device inventory (`DeviceRecord`, `DriveCaps`, `M` shards, runtime
  `K` lanes, capacity/used bytes).
- Storage pools (`Pool`, `PoolPolicy`, `pg_count` bounded by
  `MAX_POOL_PG_COUNT = 8192`).
- Monotonic `map_epoch` progression and rare `ActingOverride` exceptions during
  migration or repair.
- Generic KV entries, monotonic-epoch leases, and atomic CAS transactions.

Non-goals:

- `cnode` never sits on the data path for reads or writes.
- `cnode` does not store user objects, S3 keys, directory trees, or per-chunk
  metadata.
- `cnode` has no external dependencies (no etcd, ZooKeeper, or Postgres).
- `snode` boots independently from its local `MZEX` superblock and never needs
  `cnode` to open its devices.

## 2. Storage Pool & Physical Hierarchies

Physical hardware and durability/tiering pools are kept cleanly separated:

```text
Cluster (cluster_uuid, map_epoch)
 +-- FailureDomain (region / zone / rack)
      +-- Node (node_id, ip, state, lease_until_ms)
           +-- Device (device_id, udp_port, DriveCaps)
                +-- Shards (M fixed at format: 8 NVMe, 4 ZNS, 1 HDD)
                |    +-- Lanes (K runtime power-of-2 dividing M)
                +-- Units (alloc_unit_bytes: 4 MiB NVMe, 256 MiB SMR)
```

```text
Cluster
 +-- Pool (pool_id: u32, name, PoolPolicy, pg_count <= 8192)
      +-- PlacementGroup (pg_id = hash(chunk_id) & (pg_count - 1))
           +-- Chunk (pool_id: u32, chunk_id: u128)
                +-- Extents ([UnitId] on each Device's shard = pg_id % M)
```

## 3. Ranked HRW Placement & Per-Stripe `ProtectionSpec`

A `Pool` carries a default `ProtectionSpec` and a set of allowed schemes. Each
stripe manifest records the exact `ProtectionSpec` it uses:

- `Replicate { n, w }` (for example, `3/2`).
- `Ec { k, m, stripe_unit }` (for example, `4+2` or `8+2`).

Placement steps:

1. Compute `pg_id = hash(chunk_id) & (pg_count - 1)`.
2. Run weighted HRW over the pool's matching `DeviceClass` drives across
   distinct failure domains to produce one deterministic ranked list.
3. Take the top `N` (or `k + m`) drives for the stripe's `ProtectionSpec`.
4. Within each drive, compute `shard = pg_id % M` and `lane = shard % K`.

## 4. Consensus, Persistence & Exact-Once Proposals

`cnode` runs as a 3-node or 5-node consensus group using:

- **`raft-rs` (sans-IO `RawNode<RedbRaftStorage>`):** drives log replication,
  snapshots, and `ConfChangeV2` membership changes over `shinkansen` RPCs with
  no Tokio runtime on the consensus loop.
- **Local `redb` (`RedbRaftStorage`):** commits `HardState`, log entries,
  conflict truncations, and snapshots atomically in one write transaction.
  Fatal storage errors (`persist_ready`, `set_conf_state`, `save_peers`, or
  snapshot decode failure) terminate `CnodeServer::run` with `Err`, causing
  `cnode serve` to exit with status `1`.
- **Exact-once `OP_PROPOSE`:** every `OP_PROPOSE` carries a `ProposeEnvelope`
  with `(client_id, proposal_seq, command)`. On the leader, previously applied
  keys fast-path directly from `CnodeState::lookup_applied_proposal` and return
  the original committed `map_epoch`. On commit, `CnodeState::apply_envelope`
  deduplicates retries across leader failover within the bounded
  `MAX_APPLIED_PROPOSALS` window.

## 5. Authentication & Transport Security

- **`cnode init` default auth token:** generates a 32-byte (64-hex-char) random
  `auth_token` from `/dev/urandom` by default and writes `anchor.json` (and
  optional `--auth-token-file`) with mode `0600`. `--generate-auth-token`
  matches the default; `--no-auth-token` explicitly opts out for unauthenticated
  test anchors.
- **Session-level `Frame::Hello` auth:** `cnode serve` loads `Anchor` before
  starting the HTTP metrics server and accepts `--auth-token` (env
  `MORZE_AUTH_TOKEN`) to override `anchor.auth_token`. It fails closed if
  neither client nor Raft authentication tokens (`auth_token`, `raft_token`, or
  peer `raft_secret`) are configured unless `--allow-unauthenticated` is
  explicitly passed for local tests or development. Both the inbound server
  session and outbound peer client sessions enforce the token once at session
  handshake (zero per-op crypto on the RPC path).
- **Peer identity check:** `OP_RAFT_STEP` and `OP_RAFT_SNAP_CHUNK` reject
  messages with `msg.from == self.id` or unknown peer IDs.
- **Metrics & debug HTTP server:** runs on `morze_metrics::OffLaneRuntime`,
  wires `debug_auth_token` for `/debug/*` endpoints, and supports TLS/mTLS via
  `--http-tls-cert`, `--http-tls-key`, and `--http-tls-client-ca`.

## 6. Observability & Raft Drop Counters

`cnode` exports lock-free Prometheus counters via `CNODE_COUNTER_DEFS` and
routes loop warnings/errors through `morze_logging::LaneLogger` (no `eprintln!`
inside the consensus loop):

- `raft_step_decode_errors_total`: malformed `OP_RAFT_STEP` or reassembled
  snapshot payloads dropped.
- `raft_unknown_peer_drops_total`: Raft messages rejected due to unknown or
  spoofed self peer ID.
- `raft_inbound_queue_drops_total`: inbound RPCs rejected when the bounded
  event-loop channel is full.
- `raft_outbound_queue_drops_total`: outbound Raft messages evicted due to
  per-peer queue overflow (`MAX_OUTBOUND_QUEUE_PER_PEER`).
- `raft_outbound_submit_errors_total`: outbound Raft messages that failed
  permanently during submission (transient `Handshake`/`NoCredit` backpressure
  stays queued at the head for retry).
