# Models: snode

Quint models for the `snode` storage node and its `diskio` segment store.

## Why Model Storage Durability

Power-loss reordering, volatile SSD caches, coalesced `fdatasync` calls, and GC copy-forward races are hard to reproduce deterministically in normal tests.
These specs model the crash state space explicitly and verify invariants before relying on the T1-T7 torture suite alone.

## Specs

| File | What it models |
| --- | --- |
| `extent_store.qnt` | Multi-lane fixed-unit extent store (`docs/architecture/multi-lane-storage.md`): `M` shards, `K` lanes (`lane = shard % K`) with dynamic `K` restart resharding, `UnitManager` free pool, per-lane SPSC `standby` caches, off-lane `in_discard`, strict `data_fsync -> mdb commit`, strict `durable DELETE -> push -> discard -> free`, and `EpochFence` stale-write rejection. |

## Running

These specs reuse the Quint CLI installed in `models/shinkansen/node_modules`.
If it is not installed yet, run `npm install --no-save @informalsystems/quint` in `models/shinkansen/`.

Run all models plus the `shinkansen` Rust test suite from the repo root:

```sh
bash models/shinkansen/validate.sh
```

Or run an individual spec directly:

```sh
Q=models/shinkansen/node_modules/.bin/quint

$Q parse models/snode/extent_store.qnt
$Q typecheck models/snode/extent_store.qnt
$Q run models/snode/extent_store.qnt
```
