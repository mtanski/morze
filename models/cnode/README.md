# cnode Quint Models

Formal specifications for `cnode` cluster map epoch fencing, node lifecycle,
and generic KV/lease CAS transactions.

## Files

- `cluster_map.qnt`: Models `ClusterMap` state (`map_epoch`, `installed_epoch`,
  `node_state`, `device_in`, `last_write_ok`), node lifecycle transitions
  (`register_node`, `expire_lease`, `drain_node`, `heartbeat`), epoch
  synchronization (`sync_epoch` / `0x13 InstallEpoch`), fenced writes
  (`write_at` / `CODE_STALE_EPOCH`), and KV leases with monotonic `lease_epoch`
  and CAS transactions.

## Running Checks

```bash
quint parse models/cnode/cluster_map.qnt
quint typecheck models/cnode/cluster_map.qnt
quint run models/cnode/cluster_map.qnt --invariant=AllInvariants
```
