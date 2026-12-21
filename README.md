# morze

A distributed storage platform for neo-clouds. The repository holds the
**shinkansen** network engine, the design docs for the whole system, and
the Quint models of the engine. Everything is described in the docs; this
file is a landing page.

## What is built

- **shinkansen** -- network engine with `BatchIoUring` UDP (default)
  and `AF_XDP` (`etherparse 0.21`, `SKB_MODE` fallback on veth,
  `fence(SeqCst)` wakeup) bearers, byte-quantum GSO fair pump,
  in-place `OutboxSlab`, MTU negotiation, flow/stream control, loss
  recovery, duplicate pending idempotent request suppression, and
  unified `Session::submit()` RPC.
- **reactor** -- thread-per-core task runtime (`rtrb` SPSC rings,
  timer wheel, self-owned `run()` loop).
- **laneio** -- single-ring-per-lane `io_uring` multiplexer with
  budgeted reserves and stall watchdog.
- **diskio** -- `SegmentStore` + `RedbMetaStore` (`redb 5.0.1`
  `RegionBackend` metadata region on a dedicated non-`O_DIRECT` fd +
  pure 4 KiB-aligned `O_DIRECT` data segments with `opcode::ReadFixed`
  `128 x 64 KiB` registered buffer pool, strict `data_fsync ->
  meta_sync` barrier ordering, delete tombstones, segment GC,
  persisted `SCRUB_BAD` scrub, and power-loss torture suite T1-T7).
- **snode** -- storage node daemon, `snode-bench`, and `snode-fsck`.

Replication, erasure coding, and the NVMe passthrough backend are
specified in the design docs and not built yet. See
[REVIEW.md](REVIEW.md) for the current burn-down queue.

## Figures

One engine, four layers:

```
  ops        request, response, fetch, cancel: a command in, a completion out
   |
   streams    ordered messages, many per session, independent of each other
   |          credits, frames, reassembly
   flows      reliable packets between two engines, one congestion window each;
   |          a flow is a session times a class
   bearers    pluggable: io_uring UDP and AF_XDP built; RDMA/DPDK specified (N9)
```

One loop, both roles:

```
          one thread per core

   poll CQs  ->  drain cross-role queues  ->  run ready tasks
     ^                                          |
     | timer wheel                              v
   reap CQEs  <-  submit io_uring SQEs  <-  schedule ops

   a lane reactor polls io_uring rings and its lane's SPSC rings
   an engine   polls its bearer completion queues and its lane rings
```

Who embeds Shinkansen:

```
                      +---------------------------------------------------+
                      | shinkansen                                        |
                      | reactor, bearers, flows, streams, credits, slots, |
                      | RPC, codec                                        |
                      +---------+----------------------+------------------+
                                |                      |
                 node daemon:   |        S3 front end and NVMe-oF service:
                 embedded or   |        embedded, or clients of one engine
                 fused          |        process on the host (external)
                                |
                                v                      v
                      +-------------------+   +---------------------------+
                      | node daemon       |   | S3 front end: a client    |
                      | lanes and store   |   | NVMe-oF service: a client |
                      +-------------------+   +---------------------------+
```

The full figures table, with every design doc, is in
[docs/README.md](docs/README.md). Terms are defined there and in
[docs/network/protocol.md](docs/network/protocol.md).

## Layout

- `reactor/` -- the thread-per-core task runtime (Rust crate: executor,
  timer wheel, SPSC rings, the self-owned `run()` loop). Pure scheduling;
  no transport, no protocol.
- `laneio/` -- single-ring-per-lane `io_uring` multiplexer and budgeting.
- `diskio/` -- `SegmentStore` (`src/store/`), `RedbMetaStore`
  (`src/meta/`), device layer, GC, scrub, and power-loss torture
  suite (T1-T7).
- `shinkansen/` -- the network engine (Rust crate, built on `reactor/`:
  bearers, transport, RPC, client library): src, tests, examples.
- `snode/` -- storage node daemon (`snode`), benchmark driver
  (`snode-bench`), and offline checker (`snode-fsck`).
- `models/shinkansen/` -- the transport Quint specs and
  [validate.sh](models/shinkansen/validate.sh).
- `models/snode/` -- the storage Quint specs (`flush.qnt`, verified
  with Apalache for F1-F5, and `diskstore.qnt`).
- `docs/` -- the design docs: start at [docs/README.md](docs/README.md),
  which carries the reading order, the figures table, and the terminology.
- `justfile` -- the command runner (`just --list`).

## Validate

```
just validate
```

runs the Quint specs (typecheck, run) and the Rust suite.
`just integration` (e.g. `just integration all`) runs the veth-pair
integration/benchmark harness; it needs passwordless sudo.
The engine's design is in [docs/network/design.md](docs/network/design.md);
its normative wire spec is
[docs/network/protocol.md](docs/network/protocol.md).
