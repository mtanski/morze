# Models: snode

Quint models for the `snode` storage node and its `diskio` segment store.

## Why Model Storage Durability

Power-loss reordering, volatile SSD caches, coalesced `fdatasync` calls, and GC copy-forward races are hard to reproduce deterministically in normal tests.
These specs model the crash state space explicitly and verify invariants before relying on the T1-T7 torture suite alone.

## Specs

| File | What it models |
| --- | --- |
| `flush.qnt` | Flush policies (`Fsync`, `Durable`, `Delayed`, `Plp`), volatile SSD cache vs durable media, partial flushes, power-loss crashes, overlapping coalesced syncs (`SyncInflight::covered_bytes`), parked ACK lifecycles, `fdatasync` error fan-out, and `data_fsync -> meta_sync` ordering for `MZSS` segment summary trailers. Verified with Apalache for invariants F1-F5. |
| `diskstore.qnt` | On-disk segment store (`diskio/src/store/`): SB v5 split-metadata MZCM v5 commit blocks, per-segment generation fencing, delete tombstones, ping-pong manifest/index checkpoints, `LOG_KIND_SEG_FREE` recycling, and crash-safe GC copy-forward with drain-before-free. |
| `extent_store.qnt` | Multi-lane fixed-unit extent store (`docs/design/multi-lane-storage.md`): `M` shards, `K` lanes (`lane = shard % K`) with dynamic `K` restart resharding, `UnitManager` free pool, per-lane SPSC `standby` caches, off-lane `in_discard`, strict `data_fsync -> redb commit`, strict `durable DELETE -> push -> discard -> free`, and `EpochFence` stale-write rejection. |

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

$Q parse models/snode/flush.qnt
$Q typecheck models/snode/flush.qnt
$Q run models/snode/flush.qnt

$Q parse models/snode/diskstore.qnt
$Q typecheck models/snode/diskstore.qnt
$Q run models/snode/diskstore.qnt

$Q parse models/snode/extent_store.qnt
$Q typecheck models/snode/extent_store.qnt
$Q run models/snode/extent_store.qnt
```
