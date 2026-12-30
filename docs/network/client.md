# The Client Library

This document describes the layered client library built on `shinkansen`. See
[design.md](design.md) for the transport architecture and
[protocol.md](protocol.md) for the normative wire specification.

Duplicating wire framing, fan-out, and failure policy across thin, map-aware,
and full clients introduces divergent behavior under failure. Morze's layered
client sits directly on top of `shinkansen::Session`, the single-lane
lock-free `MuxBearer` (`shinkansen/src/bearer/mux.rs`), and the sans-IO
`QueueBearer` (`shinkansen/src/bearer/queue.rs`). All client modes share the
same protocol, fan-out logic, and failure policy.

The following responsibilities reside above `shinkansen`:

- client modes (thin, map-aware, full),
- failure policy (retries, fallbacks, hedged reads, deadlines),
- receiving-node coordination for thin and map-aware clients, and
- SPDK offloads for the block gateway.

Everything below that boundary (flows, streams, credits, slots, RPC, and
codec) is specified in [design.md](design.md).

## 4.11 One protocol, one client library

All processes speak one wire format rather than separate protocols for
metadata lookups, streaming reads, and control feeds. Each RPC consists of a
64-byte RPC header followed by a stream of units (default 1 MiB). Both a
200-byte lookup and a multi-GiB `GET_CHUNK` flow under credits, and units from
different RPCs interleave freely.

Figure 7. One RPC on the wire.

```
 every RPC, either direction
 +---------+--------------------------------------------+---------+
 | header  | unit 0    | unit 1    | unit 2    | ...    | trailer |
 | 64 B    | 1 MiB     | 1 MiB     | 1 MiB     |        | status  |
 +---------+--------------------------------------------+---------+

 units flow under credits: a slow reader stops the writer of that RPC;
 units of other RPCs to the same peer keep flowing in between

 the bearer decides how a unit moves:
   RDMA (RMA)    RDMA WRITE into a pre-posted slot; the slot index
                 travels as remote completion data   (zero copy)
   UDP (messages)  one message into frames from its grant   (one copy)
```

The codec is specified in [design.md](design.md), section N7: scatter-gather
native, copy below 512 B, and buffers from registered pools. The client is
codec-agnostic and passes an iovec list plus a request id.

### Bearer composition

Higher-layer clients compose three `shinkansen` primitives without
duplicating session state:

- `Session` (`shinkansen/src/client/session/mod.rs`) owns flow control,
  RTT/PTO timers, deduplication, handshake (including optional `auth_token`
  via `Session::set_auth_token`), and request/reply framing.
- `MuxBearer` (`shinkansen/src/bearer/mux.rs`) demultiplexes one shared lane
  socket across multiple sessions without locks.
- `QueueBearer` (`shinkansen/src/bearer/queue.rs`) provides a sans-IO queue
  pair adapter for deterministic simulation and embedded drivers.

### Layered client crates

The client stack is split across three workspace crates:

- `client/core` (`morze-client-core`) provides shared transport helpers
  (`bind_addr_for`, `open_udp_session`, `bind_mux_bearer`,
  `bind_mux_bearer_on_ring`, `open_mux_session`), `poll_call` with
  `PollBackoff`, `ErrorKind`, and monotonic/wall-clock helpers (`now_ms`,
  `unix_now_ms`).
- `client/cnode` (`morze-cnode-client`) provides metadata and control-plane
  clients (`CnodeClient`, sans-IO driver, fiber adapter, and optional `tokio`
  adapter `TokioCnodeClient`) with automatic leader discovery and anchor
  `auth_token` propagation.
- `client/snode` (`morze-snode-client`) provides pool-aware replicated
  data-plane clients (`SnodeClient`, `AsyncSnodeClient`,
  `SnodeFiberReactor` / `FiberSnodeHandle`, and optional `tokio` adapter
  `TokioSnodeClient`) routing through `ClusterMap` placement and
  `PlacementCacheKey` caching.
  - Versioned replicated reads and writes use out-of-band wire opcodes
    `OP_POOL_PUT_VER` (`0x1C`), `OP_POOL_GET_VER` (`0x1D`), and single-RTT
    `OP_POOL_GET_RANGE_VER` (`0x1E`), carrying the 12-byte
    `[ver_epoch: u64 LE][ver_seq: u32 LE]` metadata on the RPC wire instead of
    prefixing user payloads.
  - Raw appends (`OP_POOL_APPEND`, `0x19`) store unprefixed user bytes.
  - `Anchor.auth_token` (or `with_auth_token`) is forwarded into every
    `shinkansen::client::Session` handshake across sync, async, fiber, and
    Tokio client surfaces.
  - `AsyncSnodeClient` enforces a bounded peer session table (`MAX_PEERS`) and
    returns `SnodeClientError::TooManyPeers` when full with no idle peers to
    evict.
  - Unsupported protection specs return
    `SnodeClientError::UnsupportedProtection`.

### Client modes

The layered client communicates with three server roles over one surface:
metadata shard leaders (lookup, commit, list), the root leader (map, shard
table, leases), and storage nodes (data). It boots from one cluster endpoint,
fetches the map and shard table from the root leader, and then streams map
deltas. Multiple modes let callers trade cached client state for fewer
network hops without changing protocol or fan-out code.

Figure 8. The four modes. Same library, same protocol, same fan-out code.

```
   mode 1: thin             mode 2: map-aware         mode 3: full
   ------------             -----------------         -----------
   holds: an endpoint       holds: + the map          holds: + manifests
                                                        under lease
        |                         |                        |
        v                         v                        v
   any node                 the group's primary      every acting member,
     | coordinator             | coordinator            fan-out on the client
     v                         v                        |
   nodes: W of N commit     nodes: W of N commit      nodes: W of N commit

   less state on the client, more hops   <-------->   more state, fewer hops
```

| Mode | Client holds | Talks to | Who fans out | Use |
| --- | --- | --- | --- | --- |
| 0 | nothing | S3 front end over HTTPS | front end | any S3 client |
| 1 thin | cluster endpoint | shard leaders and root per call; any node for data | entry node | SDKs, frontends, small instances |
| 2 map-aware | + the map | root for map deltas; shard leaders per call; group primary for data | primary | latency-sensitive simple clients |
| 3 full | + manifests under lease, registered memory | shard leaders on create, commit, first lookup; nodes directly | the client | max performance, client-side EC |

In mode 3, metadata is only on the create, commit, and first-lookup paths. In
no mode is metadata in the data path.

### Coordination and ingress

In modes 1 and 2, the receiving node coordinates the operation. A coordinated
operation names a chunk, not a shard layout. The entry node resolves the group
from its map, executes the protection spec over its peer endpoints, and
replies once W members commit (writes) or R verified replies arrive (reads).

Both modes reuse the same group fan-out logic that mode 3 runs directly. Mode
2 skips one hop because desired placement is a pure function of
`(map epoch, group)`. Nodes fence epochs, so a stale map causes a retry
rather than a wrong write.

Nodes expose one ingress. Every endpoint feeds the same op decoder, token
check, epoch check, idempotency table, and lanes. Coordinated operations add
nothing to the store API; they compose `PUT_CHUNK`, `GET_CHUNK`, and
`RUN_JOB`.

### Head-of-line blocking avoidance

Shinkansen separates latency and bulk classes by socket (UDP) and queue pair
(RDMA). A large GET never shares a pipe with a 4 KiB operation. Within a class,
the stream layer ensures one lost fragment stalls only its own message.

### Failure policy

A client cannot distinguish a slow peer from a dead one, so the failure policy
specifies an explicit action for each signal. Every operation is idempotent
(request id plus `(chunk id, gen)` with server-side deduplication), making
each row below safe to execute.

| Signal | Meaning | Action | Budget |
| --- | --- | --- | --- |
| `ESTALE{latest}` | epoch moved | refresh map or manifest, recompute target, retry at once | 3 per op |
| `ENOTFOUND` or gen mismatch | chunk replaced or deleted | re-lookup manifest once, retry, then report not found | 1 |
| Digest mismatch or `EIO` on read | bad replica | read another replica, verify, report the bad one | until R verified |
| Deadline, no reply | slow or dead peer, result unknown | retry same target once; replicated reads hedge to another replica; single-target ops fail and mark peer suspect | `hedge_after`, `max_attempts` |
| Write not at W by `write_deadline` | outcome unknown | strict (default): fail and let caller retry; relaxed durability only: accept at 1 durable and report for repair | `write_deadline` |
| Connection or transport error | path or endpoint down | reconnect with backoff; in-flight ops follow the deadline row | per-peer breaker |
| `EACCES` or expired token | authorization | refresh token, retry | 1 |
| `EAGAIN`, no credit | backpressure | wait for credit up to deadline, then fail busy | deadline |
| `ENOSPC` or overloaded | node cannot take it | write: retry within acting set only; metadata: wait for leader change | `max_attempts` |

Policy rules:

- **Budgets and deadlines:** root leader policy sets budgets per tenant and
  operation class, with compiled defaults. Deadlines use measured latency:
  `max(floor, k * p99)`. The hedge threshold is the class p95.
- **Retry-storm guard:** use exponential backoff with jitter, cap in-flight
  hedges as a share of load, and open a per-peer circuit breaker after N
  consecutive deadlines.
- **Read quorums:** reads contact `R = N - W + 1` members so every read
  overlaps the write quorum. Reads prefer non-suspect members and verify
  digests.
- **Suspects:** local soft state driven by consecutive deadlines and TTL
  expiry. Clients send batched, rate-limited suspect reports to the root
  leader, which combines them with heartbeats to drive acting-set changes and
  repair.
- **Ownership:** clients never edit the map and never trigger repair. Mode 3
  reads may reconstruct EC chunks from `k` verified shards when policy allows
  the CPU; otherwise `READ_GROUP` delegates to a node. Writes are never
  reconstructed on the client.
- **No bearer fallback in v1:** a deadline does not distinguish a dead node
  from a broken path. Switching bearers doubles load on a node that may
  already be struggling.

Figure 9. The deadline path of the failure policy; the other rows of the
table are single steps.

```
             send; start the deadline of the op class
                                |
                                v
               +---------------------------------+
               | reply before the deadline?      |
               +--------+---------------+--------+
                    yes |               | no
                        v               v
                verify digest    +-----------------------+
                 |         |     | attempt 1?            |
            bad  |      ok |     | yes: retry same target|
                 v         v     | no: replicated read?  |-- yes --+
     read: other replica  done   +-----------+-----------+         |
     write: not at W                         | no                  v
       strict: fail                          v            hedge: same request
       relaxed: accept, repair   fail to the caller       to another replica;
       report for repair         mark peer suspect        first verified reply
                                 report suspicion         wins; verify it
```

### SPDK offloads

SPDK supplies NVMe-oF and hardware acceleration frameworks so the block
gateway does not reimplement those wire protocols and driver loops:

- **Block frontend:** an SPDK NVMe-oF target with a custom bdev module
  translates block ranges into coordinated operations via mode 1 or 2 of the
  layered client. SPDK owns NVMe-oF (RDMA and TCP transports, capsules,
  digests, multi-queue, and `io_uring` socket paths).
- **Accel offloads:** CRC, digests, AES-XTS, compression, and copy sit behind
  an `Accel` trait. CPU implementations (AES-NI, VAES, PCLMULQDQ, GFNI) are
  the default; SPDK accel is an optional backend if benchmarks warrant it.
- **Thread isolation:** SPDK runs in its own process (the block gateway) or
  behind a strict trait boundary. It never shares the node's reactor.

## See Also

- [design.md](design.md) (sections N9 and N10)
- [protocol.md](protocol.md)
- [config.md](config.md)
- [sequential-ids.md](sequential-ids.md)
- [simulator.md](simulator.md)
- [../reactor/reactor.md](../reactor/reactor.md)
- [../reactor/coroutines.md](../reactor/coroutines.md)
