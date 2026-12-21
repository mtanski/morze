# The client library

Part of the design docs. Section numbers are global: the map is in
[../README.md](../README.md).

The client library (`px-client`) is the surface every user of the
platform talks through. It is a library built on Shinkansen
([design.md](design.md), "client surface") - the same library
runs thin, map-aware and full, with the same protocol, the same fan-out
code, and the same failure policy. What sits above the engine:

- the client modes (thin, map-aware, full),
- the failure policy (retries, fallbacks, hedged reads, deadlines),
- the receiving-node coordination for thin and map-aware clients,
- the SPDK offloads for the block gateway.

The protocol itself (flows, streams, credits, slots, RPC, codec) lives in
[design.md](design.md); this file holds everything the client
decides.

## 4.11 One protocol, one client library

Every process in the system talks through the same wire format: an RPC
header followed by a stream of units (default 1 MiB). Every RPC uses it:
node ops (4.9), coordinated ops, metadata RPCs (lookup, commit, list),
root RPCs (map snapshot and deltas, leases), admin. Streaming is what
lets one protocol serve a 200 B lookup and a multi-GiB `GET_CHUNK`, a
bucket listing and a map feed: each is a unit stream under credits, and
units of different ops interleave.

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

**The codec** is specified in [design.md](design.md), section N7:
scatter-gather native, copy below 512 B, buffers from registered pools.
The client is codec-agnostic: it hands the engine an iovec list and a
request id.

**The client library (`px-client`).** It uses `shinkansen` and talks to
three kinds of servers over one surface: metadata shard leaders
(lookup, commit, list), the root leader (map, shard table, leases) and
nodes (data). It boots from one cluster endpoint, fetches the map and
shard table from the root leader, then streams map deltas. Modes are the
same library with more or less cached state; higher modes only move
work to the client:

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
| 1 thin | cluster endpoint | shard leaders and root on every call (no cache); any node for data | entry node | SDKs, frontends, small instances |
| 2 map-aware | + the map | root for map deltas; shard leaders per call; the group's primary for data | primary, no extra hop | latency-sensitive simple clients |
| 3 full | + manifests under lease, registered memory | shard leaders only on create, commit and first lookup; nodes directly | the client | maximum performance, client-side EC |

In mode 3 the metadata service is only on the create/commit and
first-lookup paths (bet 4); in no mode is it in the data path.

**The receiving node coordinates modes 1 and 2.** A coordinated op names
a chunk, not a shard layout. The entry node resolves the group from its
map, runs the group's protection spec as a job (read set -> codec op ->
write set, 5.2) over its endpoints to the peers, and replies when W
members committed (write) or R verified replies arrived (read). The
fan-out code is the same `px-groups` code mode 3 runs on its own
endpoints. Mode 2 removes the extra hop: desired placement is a pure
function of (map epoch, group) (5.1), so the client computes the acting
primary and sends there. Nodes fence epochs, so a stale map costs a
retry, never a wrong write.

**Node side**: one ingress. Endpoints decode to the same op, then the
same token check, epoch check, idempotency table and lanes. Metadata
shards and the root leader are servers of the same protocol and clients
of the nodes through it. Coordinated ops add nothing to the store API;
they compose `PUT_CHUNK`, `GET_CHUNK` and `RUN_JOB`.

**No head-of-line blocking.** Shinkansen separates classes by socket
(UDP) and queue pair (RDMA), so a large GET never shares a pipe with a
4 KiB op. The stream layer adds the rest: one lost fragment stalls one
message and no other.

**Client failure policy: retry, fallback, reconstruct.** A client
cannot tell a slow peer from a dead one, so it never guesses; each
signal has one action and a budget. All ops are idempotent (request id
plus `(chunk id, gen)`; nodes dedup), which is what makes every row safe.

| Signal | Meaning | Action | Budget |
| --- | --- | --- | --- |
| `ESTALE{latest}` | epoch moved | refresh map or manifest, recompute the target, retry at once | 3 per op |
| `ENOTFOUND` or gen mismatch | chunk replaced or deleted | re-lookup the manifest once, retry; then report not found | 1 |
| Digest mismatch or `EIO` on a read | a bad replica | take another replica, verify, report the bad one | until R verified |
| Deadline, no reply | slow or dead peer, result unknown | retry the same target once; replicate reads hedge to another replica, first verified reply wins; single-target ops have no fallback: fail and mark the peer suspect | `hedge_after`, `max_attempts` |
| Write not at W by `write_deadline` | outcome unknown | strict (default): fail, caller retries the whole op; relaxed durability class only: accept at 1 durable and report for repair | `write_deadline` |
| Connection or transport error | path or endpoint down | reconnect with backoff; in-flight ops take the deadline row | per-peer breaker |
| `EACCES` or expired token | authorization | refresh the token, retry | 1 |
| `EAGAIN`, no credit | backpressure | wait for credit up to the deadline, then fail busy | deadline |
| `ENOSPC` or overloaded | node cannot take it | write: retry inside the acting set only; metadata: wait for a leader change | `max_attempts` |

Rules on top of the table:

- Budgets are policy from the root leader, per tenant and op class, with
  compiled defaults. Deadlines derive from measured latency: per-class
  deadline = max(floor, k x p99); hedge threshold = p95 of the class. The
  library keeps per-peer, per-class latency histograms.
- Retry-storm guard: exponential backoff with jitter, a cap on in-flight
  hedges as a share of load, and a per-peer circuit breaker (open after
  N consecutive deadlines, for T).
- Reads contact R = N - W + 1 members so every read overlaps the write
  quorum, prefer non-suspect members, and verify digests.
- Suspects are local soft state (consecutive deadlines open, TTL
  closes) and are reported, batched and rate-limited, to the root leader.
  The root leader combines reports from many clients with node heartbeats
  and drives acting-set changes and repair (5.3).
- Clients never edit the map and never repair. Reads may reconstruct:
  for erasure-coded chunks in mode 3, from k verified shards, and only
  when the policy allows the CPU; otherwise `READ_GROUP` lets a node do
  it. Writes are never reconstructed on the client.
- No bearer fallback in v1: a deadline does not distinguish a dead node
  from a broken path, and changing the bearer doubles the load on a node
  that may be struggling.

Figure 9. The deadline path of the failure policy; the other rows of the
table are single steps.

```
           send; start the deadline of the op class
                                  |
                                  v
                  +---------------------------------+
                  | reply before the deadline?      |
                  +--------+-------------------+----+
                      yes  |                   | no
                           v                   v
                   verify the digest   +----------------------+
                    |       |          | attempt 1?           |
              +----+       | ok       | yes: retry the same target
              | bad        |          | no: replicated read? |--- yes ---+
              v            v          +----------+-----------+           |
    read: another replica  done                  | no                    v
    write: not at W                            v            hedge: same request
      strict: fail                      fail to the caller to another replica,
      relaxed: accept, repair           mark peer suspect  first verified reply
      report for repair                 report suspicion   wins; verify it
```

**SPDK does the offload where it is off the shelf.**

- **Block frontend (7.x): an SPDK NVMe-oF target with a custom bdev
  module.** SPDK owns NVMe-oF (RDMA and TCP transports, capsules,
  digests, multi-queue, zero-copy on io_uring sockets); the module is a
  mode 1 or 2 user of `px-client` and translates block ranges into
  coordinated ops. Nothing hand-written on the wire; hosts without RDMA
  get NVMe/TCP, hosts with RDMA get NVMe/RDMA. TCP head-of-line
  blocking is bounded by NVMe's per-core I/O queue pairs, one each.
- **Accel offloads behind an `Accel` trait**: CRC, digests, AES-XTS,
  compress, copy. CPU implementations are the default (this CPU has
  AES-NI, VAES, PCLMULQDQ, GFNI). SPDK's accel framework (io_uring,
  IAA, QAT, DPDK modules) is an optional backend, adopted only if 0.4
  shows a win.
- SPDK brings its own thread and reactor framework, so it runs in a
  process it owns (the block gateway) or as a library strictly behind a
  trait. It never shares the node's reactor (A1).

## References

- The protocol underneath this library: [design.md](design.md)
  (the N10 client-library pointer, the reuse section 'Shinkansen in three services', and section N9 RDMA bearer).
- Modes are the same library with more or less state (4.11, the table
  above); the fan-out itself is shared with the node (`px-groups`).
- SPDK: [../design/dev-environment.md](../design/dev-environment.md), section 1.
