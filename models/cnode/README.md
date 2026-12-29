# `cnode` Quint Models

Formal specifications for `cnode` cluster map epoch fencing, node lifecycle,
KV/lease CAS transactions, and Raft leader failover proposal deduplication.

## Why Quint + Reachability + Counterexamples (and Not Only Unit/Chaos Tests)

- Two-actor races -- stale-epoch writes, zombie lease-holder CAS calls, and
  retried `OP_PROPOSE` commands across leader failover -- rarely reproduce in
  single-node unit tests.
- Explicit reachability observations prove simulation paths actually hit
  fenced zombie CAS and post-failover deduplication instead of passing
  vacuously.
- Quint checks state-machine safety across thousands of random interleavings
  in seconds, complementing integration and chaos tests.

## Specs

| File | What it models |
| --- | --- |
| `models/cnode/cluster_map.qnt` | `ClusterMap` epoch synchronization (`map_epoch`, `installed_epoch`, per-lane `lane_epoch` / `0x13 InstallEpoch`), node lifecycle (`register_node`, `expire_lease`, `drain_node`, `heartbeat`), fenced writes (`write_at`), KV leases with monotonic `lease_epoch` and in-flight atomic CAS transactions, and Raft leader failover with exact-once `OP_PROPOSE` deduplication. |

## Invariants (`AllInvariants`)

- `EpochMonotonic`: `installed_epoch <= map_epoch` and `map_epoch >= 0`.
- `NoStaleWriteAccepted`: accepted writes satisfy `incoming >= lane_epoch`.
- `AllLanesBoundedByMapEpoch`: every lane's epoch is at most `map_epoch`.
- `DownNodeNotUp`: node states remain within valid lifecycle states (`Up`, `Draining`, `Down`).
- `MonotonicLeaseEpoch`: per-key `kv_lease_epoch` never regresses.
- `AtMostOneLeaseOwner`: each key has either no owner or one valid node id.
- `ZombieCasRejected`: stale-epoch CAS attempts never succeed and accepted CAS matches the current `kv_lease_epoch`.
- `ProposeAppliedAtMostOnce`: no `OP_PROPOSE` id applies more than once across failover.

## Reachability Observations Checked by `scripts/quint.sh`

- `ObsZombieCasFenced`: confirms at least one in-flight zombie CAS arrived
  after lease advancement and was fenced.
- `ObsProposeDedupedAcrossFailover`: confirms a retried proposal hit the
  dedup table after a Raft leader failover.

## Running

```bash
bash scripts/quint.sh --quick
# or full gate:
just quint
```

Or run directly:

```bash
Q=models/shinkansen/node_modules/.bin/quint

$Q parse models/cnode/cluster_map.qnt
$Q typecheck models/cnode/cluster_map.qnt
$Q run --invariant=AllInvariants models/cnode/cluster_map.qnt
```
