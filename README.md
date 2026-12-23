# morze

A distributed storage platform for neo-clouds.
This repository contains the `shinkansen` network engine, the `snode` storage node, design documentation, and Quint models.

## Why It Is Built This Way

- **Custom UDP and `AF_XDP` transport (`shinkansen`)**: TCP couples unrelated streams with head-of-line blocking and kernel-managed buffering. A custom transport keeps small RPCs low-latency alongside bulk transfers and leaves a clean path to kernel bypass (`AF_XDP`, RDMA/DPDK).
- **Thread-per-core reactor (`reactor`, `laneio`)**: Sharing locks or queues across threads hurts tail latency at NVMe speeds. One pinned loop per core polls both network completions and a single lane `io_uring` ring without cross-thread contention.
- **`morze-mdb` metadata + `O_DIRECT` data extents (`diskio`, `blocks/mdb`)**: Storing chunk metadata in per-shard sans-IO CoW B+trees with delta WALs keeps small updates off the read hot path with zero `redb` in `diskio`, while 4 KiB-aligned `O_DIRECT` extents bypass page-cache copies.
- **Quint models (`models/`)**: Slot leaks, ring overflows, and power-loss flush races happen only on rare interleavings. Formal state-machine checks catch those bugs before relying on stress tests alone.

## Components

- `shinkansen/` -- Network engine built on `reactor`.
  - Bearers: `BatchIoUring` UDP (default) and `AF_XDP` (`etherparse 0.21`, `SKB_MODE` fallback on veth, `fence(SeqCst)` wakeup).
  - Features: byte-quantum GSO fair pump, in-place `OutboxSlab`, MTU negotiation, flow/stream control, loss recovery, duplicate pending idempotent request suppression, and `Session::submit()` RPC.
- `reactor/` -- Thread-per-core task runtime with `rtrb` SPSC rings, a timer wheel, and a self-owned `run()` loop.
- `laneio/` -- Single-ring-per-lane `io_uring` multiplexer with budgeted reserves.
- `blocks/mdb/` (`morze-mdb`) -- Sans-IO CoW B+tree + delta WAL metadata engine backing `snode` / `diskio` (zero `redb` in `diskio`).
- `blocks/lsm/` (`morze-lsm`) -- Sans-IO LSM with `MZST` SSTables, Bloom filters, bounded LRU, `LsmManifest` CAS, and user-selectable `wal_protection`/`sst_protection` for `lfsnode`.
- `diskio/` -- Sharded extent store (`ShardedExtentStore` / `ExtentFs`) backed by `morze-mdb`.
  - Metadata: per-shard `morze-mdb` CoW B+tree + async `io_uring` delta WAL (zero `redb` in `diskio`).
  - Data: 4 KiB-aligned `O_DIRECT` fixed units / variable extents with `opcode::ReadFixed` (`128 x 64 KiB` registered buffer pool).
  - Durability: `FlushPolicy` (`Fsync`, `Durable { commit_ms }`, `Delayed { max_ms }` via `--delayed-sync-ms`, and `None` via `--device-flush none` for benchmarking/ephemeral use only) with strict `data_fsync -> meta_sync` ordering.
- `snode/` -- Storage node daemon (`snode`, with lane stall watchdog in `LaneTask`), benchmark driver (`snode-bench`), and offline checker (`snode-fsck`).

Replication and erasure coding are specified in the design docs and are not built yet. The NVMe passthrough backend (`ExtentFs` over raw block devices) is built and available in `snode`.

## Architecture Overview

### High-Level Stack

```text
+-------------------------------------------------------------------+
|  snode (storage daemon) | snode-bench (driver) | snode-fsck       |
+-------------------------------------------------------------------+
|  shinkansen (network engine)                                      |
|  RPC / streams / flows / credit / loss recovery / dedup           |
|  bearers: BatchIoUring UDP (default) | AF_XDP                     |
+---------------------------------+---------------------------------+
|  reactor (thread-per-core loop) |  laneio (io_uring mux + budget) |
|  rtrb SPSC rings, timer wheel   |  shared ring per lane           |
+---------------------------------+---------------------------------+
|  diskio (ShardedExtentStore + morze-mdb)                          |
|  SB A/B (MZEX) | morze-mdb CoW B+tree + WAL | O_DIRECT 4K extents |
|  strict data_fsync -> meta_sync   | ReadFixed 128 x 64 KiB pool   |
+-------------------------------------------------------------------+
```

### Four Engine Layers

```
ops       request, response, fetch, cancel
 |
streams   ordered messages, many per session, independent
 |        credits, frames, reassembly
flows     reliable packets between two engines, one congestion window each
 |        a flow is a session times a class
bearers   pluggable: io_uring UDP and AF_XDP built; RDMA/DPDK planned (N9)
```

### One Loop, Both Roles

```
            one thread per core

  poll CQs  ->  drain cross-role queues  ->  run ready tasks
    ^                                          |
    | timer wheel                              v
  reap CQEs  <-  submit io_uring SQEs  <-  schedule ops

  lane reactor: polls io_uring rings and lane SPSC rings
  engine:       polls bearer completion queues and lane rings
```

### Embedding Shinkansen

```
  +----------------------------------------------------+
  | shinkansen                                         |
  | reactor, bearers, flows, streams, credits, slots,  |
  | RPC, codec                                         |
  +----------+-----------------------+-----------------+
             |                       |
             v                       v
  +--------------------+  +----------------------------+
  | node daemon        |  | S3 front end / NVMe-oF     |
  | embedded or fused  |  | embedded or external       |
  +--------------------+  +----------------------------+
```

The full figures index lives in [docs/README.md](docs/README.md).
Protocol terms are defined in [docs/network/protocol.md](docs/network/protocol.md).

## Repository Layout

| Path | Description |
| --- | --- |
| `reactor/` | Thread-per-core task runtime (executor, timer wheel, SPSC rings) |
| `laneio/` | Single-ring-per-lane `io_uring` multiplexer and budgeting |
| `diskio/` | `ShardedExtentStore`, `morze-mdb` metadata, GC, scrub, and `BlockDevice` |
| `blocks/mdb/` | Sans-IO CoW B+tree + delta WAL (`morze-mdb`) backing `diskio` |
| `blocks/lsm/` | Sans-IO LSM (`morze-lsm`): `MZST` SSTables, Bloom filters, bounded LRU, `LsmManifest` CAS |
| `shinkansen/` | Network engine crate (bearers, transport, RPC, client library) |
| `snode/` | `snode` daemon, `snode-bench`, and `snode-fsck` |
| `models/shinkansen/` | Transport Quint specs and [validate.sh](models/shinkansen/validate.sh) |
| `models/snode/` | Storage Quint specs (`flush.qnt`, `diskstore.qnt`, and `extent_store.qnt`) |
| `docs/` | Design docs; start at [docs/README.md](docs/README.md) |
| `justfile` | Command runner (`just --list`) |

## Build and Validate

```sh
just validate
```

`just validate` runs the Quint specs (typecheck and run) followed by the Rust test suite.

```sh
just integration all
```

`just integration` runs the veth-pair integration and benchmark harness.
It requires passwordless `sudo`.

Start reading the engine design in [docs/network/design.md](docs/network/design.md) and the wire specification in [docs/network/protocol.md](docs/network/protocol.md).
