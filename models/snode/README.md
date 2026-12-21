# Models: snode

Quint models for the storage node (`snode`) and its on-disk store (`diskio`).

## What this directory holds

- `flush.qnt` -- flush policies (`Fsync`, `Durable`, `Delayed`, `Plp`),
  volatile SSD cache vs. durable media, partial flushes, power-loss
  crashes, overlapping coalesced syncs (`SyncInflight::covered_bytes`),
  parked ACK lifecycles, `fdatasync` error fan-out, and
  `data_fsync -> meta_sync` ordering for advisory `MZSS` segment summary
  trailers. Verified with Apalache (invariants F1-F5).
- `diskstore.qnt` -- the on-disk segment store (`diskio/src/store/`):
  SB v5 split-metadata MZCM v5 commit blocks, per-segment generation
  fencing, delete tombstones, ping-pong manifest/index checkpoints,
  `LOG_KIND_SEG_FREE` recycling, and crash-safe GC copy-forward with
  drain-before-free.

## Running

These specs reuse the Quint installation in `models/shinkansen/node_modules`
(install once there with `npm install --no-save @informalsystems/quint`).

From the repository root, run all specs (both `models/shinkansen/` and
`models/snode/`) plus the `shinkansen` Rust suite:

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
```
