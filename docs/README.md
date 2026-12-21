# Design docs

Build and validation tooling lives in the project root: `justfile`
(command runner), `models/shinkansen/` (Quint model + validate.sh) and
`shinkansen/` (the Rust crate). See `just --list`.

A distributed storage platform for neo-clouds, built around a node engine
that stores immutable chunks on log-structured devices. The decisions are
recorded here; the network engine is built and tested.

## Reading order

| File | What it holds | Sections |
| --- | --- | --- |
| [design/platform.md](design/platform.md) | The platform in one file: the system story (object model, placement, access, repair), layering and principles, the node engine (reactor, devices, on-disk format, index, write and read paths, GC, node API), durability and speed (D1-D7), the storage node protocol (P1-P11), the cluster contracts (5.1-5.6) | 1-9, 2-3, 6, 4.1-4.10, 8, D1-D7, P1-P11, 5.1-5.6 |
| [design/dev-environment.md](design/dev-environment.md) | The dev box, emulation tiers, the RDMA lab, what "now" means, workspace layout | 1, 1a, 1b, 1c |
| [network/design.md](network/design.md) | The network engine's design: why it is shaped this way (the two classes, both mechanisms, the defenses, the configuration, the gates, the deferred work) | N3-N23 |
| [network/protocol.md](network/protocol.md) | The normative wire protocol (the datagram, the frames, the RPC surface, dedup, the latency RPC, the streaming RPC, flow control, the failure table) | 1-12 |
| [network/config.md](network/config.md) | The knobs and constants and what they protect | |
| [network/rpc-layer.md](network/rpc-layer.md) | The typed authoring layer and fiber drivers above the session | 1-8 |
| [network/models.md](network/models.md) | The three Quint specs, invariants, mutants, validation | 1-9 |
| [network/client.md](network/client.md) | The client library | 4.11 |
| [network/sequential-ids.md](network/sequential-ids.md) | Sequential request ids and the dedup window | |
| [reactor/reactor.md](reactor/reactor.md) | The reactor | R1 |
| [design/metadata-store-v2.md](design/metadata-store-v2.md) | `SegmentStore` + `RedbMetaStore`: on-disk layout, `data_fsync -> meta_sync` barrier ordering, `MetaStore` trait, GC/scrub, torture suite T1-T7, and `flush.qnt` | 1-6 |
| [design/coroutines.md](design/coroutines.md) | Two coroutine tiers: stackless PollTask vs fibers, layering rules | |
| [perf.md](perf.md) | Measured performance baseline: integration harness, current single-lane and AF_XDP veth baselines, populate write amp, device ceilings, perf breakdown, caveats | |
| [REVIEW.md](../REVIEW.md) (repo root) | The fix queue: every open problem in burn-down order, the standing decisions, the closed log | |

The reading order is thin on purpose and cites the design documents by
section number. Section numbers are stable within their part of
`design/platform.md` (the node engine keeps 4.x, the system story
1-9, durability D1-D7, the node protocol P1-P11, the cluster 5.x) and
global across `network/` (N3-N23) and the principles (P1-P9) and
decisions (A1-A17) cited from both.

## Figures

| # | What it shows | Where |
| --- | --- | --- |
| 1 | Who talks to whom | design/platform.md, section 2 |
| 2 | An S3 PUT through the system | design/platform.md, section 4 |
| 3 | Inside the node daemon | design/platform.md, section 4 |
| 4 | Device layout, segment and commit block | design/platform.md, section 4.2 |
| 5 | Write path | design/platform.md, section 4.4 |
| 6 | Read path | design/platform.md, section 4.5 |
| 7 | One RPC on the wire | network/client.md, section 4.11 |
| 8 | The four client modes | network/client.md, section 4.11 |
| 9 | The client failure policy's deadline path | network/client.md, section 4.11 |
| 10 | A chunk's group and the W-of-N rule | design/platform.md, section 5.2 |
| 11 | Metadata homes | design/platform.md, section 5.6 |
| R1 | The loop, both roles (lane reactor vs Shinkansen engine) | reactor/reactor.md, section R1 |

Section 5.6 also has two unnumbered diagrams: finding the latest root
version, and the hierarchy that keeps a million disks from ever being
scanned. network/design.md carries its own figures (Figure S1, S2 and
S3), not in this table.

## Terminology

- **node**: one machine running one storage daemon.
- **device**: a raw block device the node owns: an NVMe namespace, an HDD,
  or a partition.
- **lane**: the unit of device ownership (one shard owns one or more lanes).
- **chunk**: the atom of storage. Immutable, self-identifying, addressed by
  a 128-bit id (P1).
- **group**: placement group, a stable set of nodes that holds all shards
  of one protection scheme.
- **shard zero**: the root state (roster, leases, map, tenants, shard
  table), stored like any other metadata shard (5.6).
- **root leader**: the metadata server that currently writes shard zero and
  grants leases.
- **root group**: the fixed set of 3 or 5 nodes whose devices hold shard
  zero and elect the root leader.
- **md**: metadata servers, the processes that hold shards in RAM and write
  them as chunks. They keep no local state.
- **anchor**: the tiny, nearly immutable bootstrap record handed to every
  machine (5.6).
- **W, N, R**: a group of N members commits a write at W and answers a
  read from R = N - W + 1 verified members.
- **Shinkansen**: the network engine: the transport (flows, streams,
  credits, slots), its RPC and its client library (network/design.md, network/client.md).

Wire and client-library vocabulary -- unit, class, grant, credit, report,
client mode -- is defined in network/protocol.md and network/client.md.
