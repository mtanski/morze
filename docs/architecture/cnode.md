# Control Plane (`cnode`) and Storage Hierarchies

`cnode` is the cluster control plane for `morze`. It tracks nodes, devices,
lanes, storage pools, generic KV/lease state, and monotonic `map_epoch`
revisions so clients and `snode` storage nodes can compute placement locally
with zero coordinator on the data path.

See [multi-lane-storage.md](multi-lane-storage.md) for per-drive shard and
lane execution inside `snode`, and
[placement-replication-codes.md](placement-replication-codes.md) for the HRW
ranking math and protection ladder.

## 1. Role & Guarantees

`cnode` owns only `O(nodes)` cluster metadata:

- **Membership and health:** `NodeRecord`, ordered `FailureDomain` labels,
  node state (`Up`, `Draining`, `Down`), and lease expiry timestamps.
- **Physical device inventory:** `DeviceRecord`, `DriveCaps` (`device_class`,
  `alloc_unit_bytes`, runtime `lanes`), `shard_count`, capacity/used bytes,
  device state (`In`, `Out`, `Degraded`), and optional `RdmaCaps`.
- **Storage pools:** `Pool`, `PoolPolicy`, and power-of-two `pg_count` bounded
  by `MAX_POOL_PG_COUNT = 1_048_576` (`1 << 20`).
- **Topology versioning:** monotonic `map_epoch` progression, incremental
  `MapDelta` diffs, and rare `acting_overrides` exceptions for migration or
  repair.
- **Generic coordination state:** KV entries, monotonic-epoch leases, and
  atomic compare-and-swap `KvTxn` transactions used by `lfsnode` and `rnode`.

Non-goals:

- `cnode` never sits on the data path for reads or writes.
- `cnode` does not store user objects, directory trees, or per-chunk maps.
- `cnode` has no external dependencies (no etcd, ZooKeeper, or Postgres).
- `snode` boots independently from its local `MZEX` superblock and does not
  require `cnode` to open its devices.

## 2. Design Rationale (Why This, Not X)

| Decision | Why chosen | Why not the obvious alternative |
| --- | --- | --- |
| Embedded sans-IO `raft-rs` + `redb` | Single static binary, zero external moving parts, atomic single-transaction commit of `HardState`, log, and snapshots, and no Tokio runtime on the consensus loop. | External etcd/ZooKeeper adds an extra distributed system to deploy, secure, upgrade, and debug alongside `morze`. |
| `O(nodes)` metadata only, off the data path | Clients and `snode` compute placement locally from a cached `ClusterMap`; Raft throughput never bottlenecks object I/O. | Coordinator-mediated writes or per-chunk location tables force every I/O through a central quorum and blow up metadata RAM. |
| Session-level `Frame::Hello` auth | Verify tokens once at connection handshake and check a lightweight session bitmask per RPC. | Per-op cryptographic envelopes burn CPU and allocate on every metadata RPC. |

## 3. How It Works

### Physical vs. Pool Hierarchies

Hardware topology and logical durability/tiering policies stay decoupled:

```text
Physical topology (owned by cluster hardware)
Cluster (cluster_uuid, map_epoch)
 +-- FailureDomain (e.g. region / zone / rack)
      +-- Node (node_id, addr, state, lease_until_ms)
           +-- Device (device_id, udp_port, DriveCaps, RdmaCaps?)
                +-- Shards (shard_count fixed at format time)
                |    +-- Lanes (runtime power-of-2 dividing shards)
                +-- Units (alloc_unit_bytes: e.g. 4 MiB NVMe)

Logical placement (owned by pools)
Cluster
 +-- Pool (pool_id: u32, name, PoolPolicy, pg_count <= 1_048_576)
      +-- PlacementGroup (pg_id = chunk_pg(chunk_id, pg_count))
           +-- Chunk (pool_id: u32, chunk_id: u128, encoding_id: u8)
                +-- Extents on each target drive's shard = pg_id % shard_count
```

### Hierarchical 200k-Drive Topology & `placement_set_hint`

At hundreds of thousands of drives, scanning and sorting every drive per PG is
too expensive. `PlacementIndex` (`proto/cnode/src/placement_index.rs`) builds
an immutable snapshot once per `(map_epoch, pool_id)`:

- **Hierarchical fast path:** When a pool has a single `max_per_domain = 1`
  constraint (or an empty `domain_constraints` list using
  `failure_domain_level`), `PlacementIndex` builds a flat, integer-indexed
  `TopologyTree` (`blocks/placement/src/hierarchy.rs`). Lookups run top-down
  with zero per-lookup heap allocations using reusable `PlacementScratch`
  buffers.
- **General constraint fallback:** Pools with multiple simultaneous
  constraints or `max_per_domain > 1` fall back cleanly to `rank_candidates`
  in `blocks/placement/src/lib.rs`.
- **16-bit `placement_set_hint`:** `ChunkIdAllocator`
  (`proto/cnode/src/chunk_alloc.rs`) packs four fields into each 128-bit
  `ChunkId`: 4-bit `ChunkKind` (`[127..124]`), 16-bit `placement_set_hint`
  (`[123..108]`), 60-bit `instance_id` (`[107..48]`), and 48-bit `seq`
  (`[47..0]`). A hint of `0` means standard hash placement across the pool;
  `1..=65535` carries an explicit `PlacementSet` affinity hint for cold or
  super-block packing without adding a separate table in `cnode`.

### `ProtectionSpec` and Mixed-Encoding Pools

Each `PoolPolicy` declares a `default_protection` and optional
`allowed_protections` from three `ProtectionSpec` variants:

- `Replicate { n, w }` -- `n` copies, write quorum `w` (for example, `3/2`).
- `Ec { k, m, stripe_unit }` -- systematic Cauchy Reed-Solomon (`k + m <= 255`).
- `UniformLrc { k, l, g, stripe_unit }` -- Uniform Cauchy LRC with `g` global
  parities and `l >= 2` pure-XOR local groups (`k + g >= l`,
  `k + l + g <= 255`).

`Pool` assigns each distinct scheme a stable 1-byte `encoding_id`:
`ENCODING_ID_DEFAULT = 0` for `default_protection`, `1..=254` for distinct
entries in `allowed_protections`, and `ENCODING_ID_ANY = 0xFF` reserved as a
wildcard for filtered PG listings. Placement computes one deterministic ranked
drive list per PG regardless of scheme, taking the first `total_shards()`
drives (`n`, `k + m`, or `k + l + g`). Within each selected drive:
`shard = pg_id % shard_count` and `lane = shard % lanes`.

## 4. Data/Control Flow & Failure Modes

### Consensus, Persistence & Exact-Once Proposals

`cnode` runs as a 3-node or 5-node Raft group with zero Tokio runtime on the
consensus loop:

```text
Client / lfsnode / rnode
   |  OP_PROPOSE (ProposeEnvelope: client_id, proposal_seq, command)
   v
cnode leader (shinkansen Session<BatchIoUring>)
   |-- lookup_applied_proposal -> cache hit returns committed map_epoch
   |-- propose -> raft-rs RawNode -> RedbRaftStorage (single redb write txn)
   |-- replicate via OP_RAFT_STEP / OP_RAFT_SNAP_CHUNK (HMAC-tagged)
   v
Commit -> CnodeState::apply_envelope (dedupes within MAX_APPLIED_PROPOSALS)
```

- **Atomic `redb` commits:** `RedbRaftStorage` commits `HardState`, log
  entries, conflict truncations, and snapshots in one write transaction.
  Fatal storage errors (`persist_ready`, `set_conf_state`, `save_peers`, or
  snapshot decode failure) terminate `CnodeServer::run` with `Err`, exiting
  `cnode serve` with status `1`.
- **Exact-once retries:** `CnodeState::apply_envelope` deduplicates retried
  `ProposeEnvelope` entries across leader failovers inside the bounded
  `MAX_APPLIED_PROPOSALS` window (`16_384`).
- **Stale peer rejection:** `OP_RAFT_STEP` and `OP_RAFT_SNAP_CHUNK` drop
  messages where `msg.from == self.id` or the sender is not a known peer.

### Authentication & Transport Security

- **`cnode init` defaults:** generates a 32-byte (64-hex-char) random
  `auth_token` (and Raft token) and writes `anchor.json` (plus optional
  `--auth-token-file`) with mode `0600`. `--generate-auth-token` matches the
  default; `--no-auth-token` explicitly opts out for local unauthenticated
  test anchors.
- **`cnode serve` fail-closed auth:** loads `Anchor` before starting the HTTP
  metrics server and accepts `--auth-token` (env `MORZE_AUTH_TOKEN`) to
  override `anchor.auth_token`. It refuses to start if no client or Raft
  token is configured unless `--allow-unauthenticated` is passed explicitly.
- **Metrics & debug HTTP server:** runs on `morze_metrics::OffLaneRuntime`,
  wires `debug_auth_token` for `/debug/*`, and supports TLS/mTLS via
  `--http-tls-cert`, `--http-tls-key`, and `--http-tls-client-ca`.

## 5. Operator & Verification Notes

`cnode` exports lock-free Prometheus counters via `CNODE_COUNTER_DEFS` and
logs loop warnings/errors through `morze_logging::LaneLogger` (no `eprintln!`
in the consensus loop):

- `raft_step_decode_errors_total`: malformed `OP_RAFT_STEP` or reassembled
  snapshot payloads dropped.
- `raft_unknown_peer_drops_total`: messages rejected for unknown or spoofed
  self peer IDs.
- `raft_inbound_queue_drops_total`: inbound RPCs rejected when the bounded
  event-loop channel is full.
- `raft_outbound_queue_drops_total`: outbound Raft messages dropped due to
  per-peer queue overflow (`MAX_OUTBOUND_QUEUE_PER_PEER = 256`).
- `raft_outbound_submit_errors_total`: outbound Raft messages that failed
  permanently during submit (transient `Handshake`/`NoCredit` stays queued).

Example operator workflow:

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
