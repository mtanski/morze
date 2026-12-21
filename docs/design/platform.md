# The platform design

The design of the storage platform in one file: the system story (what
an object is, how it is placed, how the client gets access, how recovery
happens), the layering and principles, the node engine, the snode's
durability and speed, the storage node protocol, and the cluster
contracts above the node. Section numbers keep their existing ids: the
map of ids to files is in [../README.md](../README.md).

## The system: how it works

This part is the high-level story of the storage platform: what an
object is, how it is placed, how the client gets access, and how
recovery happens. It is the brief on top of the other parts; it
deliberately says little that any of them contradict, and marks what is
implemented and what is not built yet.

## 1. The system at a glance

One wire format serves one engine: flows carry reliable packets, streams
carry ordered units, and both are fed through one RPC surface. Above the
engine sits the system.

```
                          everything is a client   everything is a node
        (thin, map-aware, full; S3 front end,
         block target, other protocols)
                 |                |
                 v                v
               one protocol   one protocol
                 |                |
      metadata plane |       data plane
      root leader +  |       snodes (storage nodes):
      shard leaders    |       chunks + devices
      store the map,   |       store chunks, serve ops
      manifests        |
```

The client library talks to two planes:

- **The metadata plane.** The root leader (shard zero) and the shard
  leaders (namespace shards). They hold the map, the roster, the
  tenants, the manifests and the leases. They keep no local state; they
  recover that state from the nodes. The map and the manifest live in
  chunks; they are stored in system groups, replicated x3 on NVMe lanes
  (5.6).
- **The data plane.** The storage nodes. They hold chunks; nothing else.
  A node owns its devices the way the node engine does (section 4): one
  process per host, one reactor thread per core, lanes, io_uring rings,
  on-disk segments.

**The rule that keeps the whole thing small:** the metadata plane is
never in the per-chunk data path. The client talks to metadata to learn
where the data lives, then talks to the data plane. A client with a
fresh map never asks metadata a second time for the same chunk.

## 2. The object model

- **Object** -- the logical file. The client holds it; the metadata plane
  holds the manifest (the ordered list of stripes); the snodes hold the
  chunks.
- **Stripe** -- one protection group of a contiguous range of the object.
  A stripe is one protection scheme (replication r=3, EC(4,2), a
  composition) and one unit of placement. Stripes of an object carry
  their own scheme; the tail stripe is packed into a cheaper code
  (replication, or a smaller EC) because full-sized parity is wasteful
  on a partial run.
- **Chunk**: one atom of a stripe, the only unit the node serves. 1 MiB
  by default. A chunk is one shard of the stripe - a replica of the
  stripe for replication, one shard of k data / m parity for EC. It is
  immutable, carries a 128-bit id (high bits select the group), and is
  the only unit that is persisted and addressed.
- The chunk's id is derived from the stripe: all chunks in a stripe
  share a group. Very large objects spread over several stripes, each
  in its own group: the map is not one group per object.

### Why not just "chunks" is the object

Because a single chunk is too small to be a storage unit (a 1 MiB
record carries a header), too small to protect (replication at the
chunk level wastes work), and too big to locate trivially at scale.
The stripe is the group. Chunks are what the nodes hold.

## 3. Bootstrap and the map

The first contact is the root leader:

1. The client opens one endpoint (any node or shard leader).
2. It fetches the root leader's map snapshot and shard table.
3. It re-fetches on ESTALE (epoch moved); deltas are streamed to the
   client over the map-feed channel.

The client never trusts the map for anything the node will fence. It
keeps the map as routing information; every op is still fenced by epoch,
so a stale map costs a retry, never a wrong write.

## 4. The write path

1. The client writes the manifest (or the entry node does for thin
   mode): a list of stripe ranges.
2. For each stripe, the client (or the entry node) hands the group's
   acting nodes the chunk. For EC stripes it assembles the k data
   chunks and the m parity chunks; for replicated stripes it hands the
   n chunks.
3. The snode receives the chunk: validates tenant/epoch, dedups on
   (chunk_id, gen), digests the payload, appends to its lane's batch,
   commits at the persistence domain, and replies with the seal.
4. Durability is a group property: W of N acting members committed; the
   client sees the seal after that, never after one node.
5. The client commits the manifest in the metadata plane (or the entry
   node records it via the shard leader): chunks first, manifest
   second. Replay never duplicates the manifest: the metadata plane
   dedups the commit.

## 5. The read path

1. The client asks the metadata plane for the manifest (the chunk ids,
   gens, acting nodes) of the object it wants.
2. It sends `GET_CHUNK` (or `READ_GROUP` in thin mode) to the acting
   node(s) -- no further metadata lookup.
3. It verifies each reply against the digest, assembles the object,
   and releases the chunks.
4. Thin mode: the client asks an entry node to do it; the node runs
   the group's protection spec as a job (`WRITE_GROUP` / `READ_GROUP`).

## 6. Failure and repair

- **Idempotence:** every op carries a request id and (chunk id, gen).
  A replay returns a recorded reply; a duplicate is dropped silently.
- **Fencing:** every op carries the tenant, map epoch and group epoch.
  A stale epoch is rejected; the client refreshes and retries at once.
- **Reads:** a digest mismatch or `EIO` -> another replica; a deadline
  -> hedge. No replica is trusted twice.
- **Repair:** the client does not repair. Scrub / VERIFY_CHUNK /
  client-reported digest mismatch detects; the control plane
  (shard leader / repair job) re-reads the surviving shards, runs the
  codec, and PULL_CHUNKs the lost shard back. The node serves the
  chunk through the normal path; it never runs the repair itself.

## 7. Where the client lives

The client library (`px-client`) is the only surface the system exposes
to a caller. It is mode-agnostic:

- thin (mode 1): an endpoint + any node for data; a server-side job
  does the group's spec; the metadata plane is not in the data path.
- map-aware (mode 2): the client holds the map; shard leaders are
  consulted for the manifest, not for placement.
- full (mode 3): the client holds manifests under lease and does the
  fan-out itself.

The S3 front end is mode 1: it is a client. In no mode is the metadata
plane in the per-chunk data path.

## 8. The roadmap

These are the three big moves, in order:

1. **The high-level design (this part)** -- recorded so that every
   other step can be built against one coherent plan: object model,
   two planes, placement, durability, failure policy, the client's
   modes. Not built, not testable alone.
2. **The client library interaction** -- how the client answers a
   lookup, how it reads and writes, how it re-resolves on stale
   answers, how it handles replay and hedge. The design lives in
   network/client.md and this part; it is what makes the system
   scriptable.
3. **The snode** -- the node daemon: the chunk store, the lanes, the
   device layer, the index, the reactor, the commit protocol. Built on
   the snode protocol (docs/design/platform.md), after (1) and (2).

The ordering is intentional: nobody builds storage before the access
path and the object model are concrete; nobody builds the object model
before the high-level walk is recorded.

## 9. What is built

- `shinkansen`: the network engine -- the wire format (protocol.md),
  the frame codec, the stream/unit machinery, the grant/credit/repair
  layer, dedup, the typed RPC layer, and the client-side machinery
  (the loop, the executor). Built and tested.
- The Quint models: the latency class (12 invariants), the bulk class
  (19) and the per-peer ladder.

The storage node exists: `snode` (the chunk store, the lanes, the
reactor, the bench) is built and tested; it serves the put/get
protocol over every bearer. Not built: the metadata plane (root
leader, shard leaders), the object decomposition, the S3 front end --
those remain specified in the design docs only.

## The system: layering, principles, lessons

The layering and the node contract (the ids 2, 3 and 6 in this part
belong to this subsection): principles are cited as P1-P9 and decisions
as A1-A17.

## 2. Layering and the node's contract

| Layer | Name | Contents |
| --- | --- | --- |
| L4 | frontends | S3 front end (first), client SDK (modes 1-3), block (NVMe-oF on SPDK), POSIX |
| L3 | control plane | root leader (shard zero): cluster map, roster, leases, tenants; risk-scored repair scheduler; policy |
| L2 | metadata plane | metadata shards, namespace service (tenants, object stores, buckets, manifests), leases |
| L1 | cluster data | groups, placement, replicate/EC, repair, rebalance, orphan sweep |
| L0 | node engine | devices, chunks, Shinkansen frontend, durability, integrity, GC, scrub. The core of this design |

Figure 1. Who talks to whom. One client library, one protocol, two
bearers; two kinds of server process, and cluster metadata stored on the
nodes.

```
                       any S3 client    SDKs, SPDK block target
                          (HTTPS)      (client modes 1, 2 and 3)
                             |                     |
                             v                     v
                      +--------------+  +----------------------+
                      | S3 front end |  | px-client            |
                      | (a mode 1    |  | embeds shinkansen    |
                      |  user)       |  | one protocol codec   |
                      +------+-------+  +----------+-----------+
                             |                     |
                             +----------+----------+
                                        |
                                        v
               one protocol: RPC header + a stream of 1 MiB units
                                        |
                                        v
                        +------------------------------+
                        | shinkansen                    |
                        | one protocol, two bearers    |
                        | UDP: kernel sockets          |
                        |       AF_XDP later           |
                        | RDMA: RC queue pairs         |
                        | (one wire format)            |
                        +---------------+--------------+

                +-----------------------+-----------------------+
                |                       |                       |
      root RPCs |      metadata RPCs    |          data RPCs    |
                v                       v                       v
        +---------------+      +-----------------+ +---------------------------+
        | root leader   |      | shard leaders   | | node daemon (per host)   |
        | shard zero    |      | shards 1..N     | | reactors, one per core   |
        | metadata      |      | metadata servers| |   lanes, one per device  |
        | servers (md)  |      | (md), no disks  | |   index, segments,       |
        +---------------+      +--------+--------+ +------------^------------+
                                        |                   |
                                        +-----------------------+
        root state and shard logs are ordinary chunks, written through the nodes
```

Figure 2. An S3 PUT through the system. Metadata is on the create and
commit paths only; data goes once, from the entry node to its peers.

```
   S3 client          front end            shard leader                 nodes
       |                  |                     |                         |
       |  PUT object      |                     |                         |
       |----------------->|  create object id   |                         |
       |                  |-------------------->|                         |
       |                  |   id + write lease   |                         |
       |                  |<--------------------|                         |
       |                  |                     |                         |
       |                  |  WRITE_GROUP per chunk (units)                |
       |                  |--------------------------------------------->|
       |                  |     entry node fans out; W = 2 of 3 commit   |
       |                  |   {seal}            |                         |
       |                  |<---------------------------------------------|
       |                  |                     |                         |
       |                  |  commit manifest    |                         |
       |                  |-------------------->|  log entry is a chunk:  |
       |   200 OK         |                     |  APPEND_STAGED, SEAL,   |
       |<-----------------|                     |  written via the nodes  |
       |                  |                     |                         |
```

What L0 promises L1..L4 (the node contract):

- Store and serve **immutable chunks** by 128-bit id with idempotent ops.
- Support **staged (appendable) chunks** with leases for chunked creation.
- Report and honor a **commit point** (persistence domain) per lane.
- Verify **end-to-end digests** on write and per-block checksums on read.
- Accept **pre-encoded shards** (client-side EC) or **raw data to encode**
  (coordinator mode); either way treat encoding as opaque tags plus lineage.
- Execute **jobs** from the control plane: repair, transcode, drain, scrub,
  rebalance. A job is {read set, codec op, write set, priority}.
- Enforce **epoch fencing** (map epoch, group epoch) and tenant authorization.
- Enumerate its inventory by id range (for orphan sweep, repair, rebalance).
- Be **self-describing and portable**: a device can be scanned, fscked, and
  adopted by any node.

What L0 deliberately does not know: buckets, keys, files, volumes, snapshots,
namespaces. Those are manifests in L2 pointing at chunk ids.

---

## 3. Design principles

**P1 The chunk is the atom.** A chunk is an immutable byte sequence with a
128-bit id (random, assigned by the writer; the high bits select the group),
a generation, a length (up to a configurable max, default 64 MiB), a
node-local per-block checksum set stored with the data, and an end-to-end
digest supplied by the writer. Nothing is overwritten in place.

**P2 Mutability by indirection.** Overwrite = new chunk + manifest pointer
swap in L2. Snapshots and clones are free (metadata only). Transcoding of
encodings is a background job ending in an atomic manifest swap; old chunks
become garbage.

**P3 Self-describing, scan-recoverable devices.** Every record on a device
carries id, length, checksum, sequence and flags. The in-RAM index is a cache;
the device can rebuild it from a sequential scan. A small per-device metadata
log makes mounts fast and is the only journal.

**P4 Durability is a group property.** A chunk is durable when W members of
its group have committed. Each member commits at its own persistence domain
(media, persistent memory, reboot-stable memory). L1 computes W from the
domains actually used so that no single failure domain can lose an acked write.

**P5 Thin data path, two client modes.** The client library in full mode
reads without touching metadata after the first lookup and fans out
itself; in thin mode the entry node fans out (4.11). Neither mode puts L2
in the data path; creates make one commit call to L2.

**P6 Epoch fencing everywhere.** Requests carry map epoch and group epoch;
nodes reject stale epochs with `EAGAIN{latest}`. Device ownership is a lease
from the control plane, backed by a local watchdog (self-fencing).

**P7 Device-sharded thread-per-core.** One shard owns a lane; no locks in the
I/O path; cross-shard via SPSC queues; read-mostly shared state via
`arc-swap`. Ingest is local to the receiving reactor; only destage and
reads cross to the owning lane.

**P8 Everything batched.** Group commit amortizes flushes, commit records and
index updates across all ops in the batch. Small chunks are packed into
shared blocks (no 4 KiB padding waste for small objects).

**P9 Clients route around; the control plane repairs.** A client retries,
hedges and avoids suspect peers within policy budgets (4.11). It never
edits the map, never repairs data, and reconstructs only EC reads when
policy allows the CPU.

---

## 6. Lessons from the reference systems

Every choice above is a lesson taken, or a mistake avoided, from a system
that already runs at scale. Sources are published papers and
documentation; vendor descriptions are not independently verified here.

| System | What it established | What we take | What we do differently | Where |
| --- | --- | --- | --- | --- |
| GFS (Google, 2003) | Chunk-level API with 64 MiB chunks, 3-way replication, client-cached chunk locations, a leased primary ordering writes per chunk | The chunk as the atom; location cache under lease; one primary per chunk (our group epoch) | No single master; metadata sharded from day one | P1, 5.6 |
| Colossus (Google) | Successor to GFS: a metadata layer (Curios) separate from the D file servers, sharded and served from memory; clients go to D directly; replication or erasure coding; metadata logs live in Colossus itself and metadata recovers from D | Metadata out of the data path; metadata and data scale independently; cluster metadata, root state included, self-hosted on the nodes; a bootstrap order in which data comes up before metadata | One fixed small root group provides the election, so version discovery never scans the fleet | 5.6 |
| Ceph (RADOS, BlueStore, RGW) | CRUSH: placement as a pure function of an id; monitors keep the map in their own store; `pg_temp` keeps I/O alive during recovery; librados is a thick client; RGW adds S3 | Desired placement as a function; acting exceptions only; client that talks to nodes directly; S3 as the first service; re-resolve the target and resubmit on a stale epoch (4.11) | No separate monitor store: root state is shard zero on the nodes (5.6); one daemon per node; log-structured devices with no per-OSD KV database; EC on immutable shards instead of read-modify-write; bucket index sharded from day one (RGW's single bucket index limited very large buckets) | 5.1, 4.2, 5.6 |
| WekaFS | User-space, kernel-bypass data plane with selectable networking (DPDK, kernel UDP, AWS EFA) and a FUSE POSIX client; NVMe tier with tiering to object storage; data striped across hosts with parity | Transports behind one interface; a transport that runs on any host (their kernel UDP, our UDP bearer); tiering as a policy | Clients are not cluster members; simple clients use the library in thin mode | 4.8, 4.11, 3.x |
| VAST Data | Disaggregated compute (CNodes) and flash (DNodes) linked by NVMe over Fabrics; wide-stripe EC over shared flash; a write-once log structure that makes QLC viable; inline dedupe and compression; NFS, SMB, S3 and POSIX on one store | Write-once log-structured layout for cheap media; disaggregation as an optional topology (a device may be an NVMe-oF namespace); transform tags reserved in the chunk header | No data reduction in v1 | 4.2, A3, A4 |
| Windows Azure Storage | Layered: a partition layer (object semantics, one owner per partition) over an append-only stream layer of replicated extents; cells bound the blast radius | Single owner under lease per shard; append-only extents; object semantics layered on a simple log; namespaced stores can be pinned to groups and lanes so one tenant's load stays in its cell | - | 5.6, 4.2 |
| Haystack and F4 (Meta), Tectonic (Dropbox) | Append-only volumes with in-memory indexes; cold blobs moved from replication to erasure coding offline; multi-tenant namespaces with clients talking to storage directly | Offline transcoding from replication to EC; append-only volumes plus a small index; tenant namespaces | - | 5.2, 5.4 |
| DAOS | User-space storage built on a custom transport from day one; versioned objects with checksums against silent corruption; pmem and NVMe tiers | Owning the reactor; owning the transport (the precedent for A7); digests and checksums as first-class; persistence domains | - | A1, A7, 4.6 |
| GPFS, Lustre, BeeGFS | Separate metadata and data targets; token or lease-based client caching; one owner per file or directory | Roadmap for the POSIX frontend: shard leaders own directories, leases guard client caches | - | 7.x |
| HDFS | DataNode block reports rebuild the namespace after a name-node loss; short-circuit reads for local clients; hedged reads (a slow replica triggers a second request elsewhere, first answer wins) | Node inventories rebuild root state; a client on the node that holds a chunk reads it locally; hedged reads triggered at the class's p95 (4.11) | - | 5.5, 5.6, 4.11 |
| MinIO, SeaweedFS | S3-only stores on commodity disks shipped quickly; fixed erasure sets; per-object bitrot hashes | S3 first; groups as fixed protection sets; per-chunk digests | - | 1b, 5.2 |
| SPDK | User-space NVMe-oF target and initiator with pluggable bdev modules, accel offloads, io_uring sockets | Block frontend as an SPDK target with a custom bdev; accel behind a trait | Not our device layer in v1 | 4.11, A2 |

**Versus BlueStore specifically**

| BlueStore | This design | Why it matters |
| --- | --- | --- |
| In-place writes into a general allocator; collision repair; deferred writes | Append-only segments, bump allocation, GC | No allocator complexity, no deferred-write double waits, no collision paths |
| All metadata in RocksDB (LSM) per OSD; compaction in the foreground path | In-RAM index + per-device log; commit blocks on the data device | Predictable latency, no compaction stalls, no shared DB device |
| One OSD process per device, each with its own threads and DB | One daemon per node; lanes share reactors, NICs, pools | Fewer moving parts per host; native multi-device tiers |
| Journal-less data but metadata commit is a separate sync (`kv_sync`) | Data and its index record commit together in one group commit | One durability point per batch, amortized across all ops |
| Object-level API; EC bolted on via PG backend (partial writes are read-modify-write) | Chunk-level API; shards are first-class; client or coordinator encodes | EC is not an afterthought; full-mode clients write shards directly |
| No placement awareness of the drive's FTL | FDP / zoned placement modes | Lower SSD write amplification |
| Durability = fsync on the device | Pluggable persistence domain | Memory-tier acks where hardware allows it |

Trade-off accepted: no in-place overwrite at the node level in v1. Block
volumes and POSIX files are served by copy-on-write at L2 first; a
mutable-extent store (in-place + small metadata journal) can be added later
as a second store type on the same device layer if overwrite-heavy
workloads need it (A13).

**What we deliberately do not copy**

- A single master (GFS): metadata is sharded from day one.
- A separate consensus ring with its own disks for cluster state (Ceph's
  monitors): the root nodes are the acceptors and the chunks are the log
  (5.6).
- Clients as cluster members (WekaFS, Lustre, GPFS): a mode 1 client needs
  no membership, no map and no RDMA.
- A per-OSD embedded KV database (BlueStore's RocksDB, RGW's omap): an
  in-RAM index plus logs, and a sharded namespace index.
- Read-modify-write erasure coding on partial updates (Ceph EC pools,
  MinIO): shards are immutable; overwrite is new chunks plus a manifest
  swap.
- A hand-rolled block wire protocol: NVMe-oF from SPDK. For the transport,
  Shinkansen is ours (A7) and it is specified and checked before it is built.
- Clients that repair or move data (none of them do; listed so it stays
  that way): clients route around, the control plane repairs (P9).
- Data reduction in v1 (VAST): format hooks only.
- One daemon per device (Ceph OSD): one daemon per node.

## The node engine

## 4. Node engine design

The node daemon: one process per host, storing immutable chunks on
log-structured devices. Sections 4.8 (transport and wire protocol) and
4.11 (protocol, client library, failure policy) are in
[../network/design.md](../network/design.md) and
[../network/client.md](../network/client.md).

Figure 3. Inside the node daemon. Everything below the ingress is
single-threaded per lane.

```
 endpoints: one per (peer, reactor, op class), on either bearer
     |
     v
 +------------------------------------------------------------------+
 | reactor: one thread per core; owns io_uring rings and CQs        |
 |                                                                  |
 |   +-----------+     +-------------+     +-------------+           |
 |   | decode    |---->| token and   |---->| idempotency |----+      |
 |   +-----------+     | epoch check |     +-------------+    |      |
 |                     +-------------+                        |      |
 |                                                            |      |
 |   +---------+-------------------------+--------------------+      |
 |   |         |                         |                           |
 |   v         v                                                     |
 |  +---------------------+   +---------------------+               |
 |  | lane A              |   | lane B              |  ...          |
 |  |  owns device 1      |   |  owns device 2      |               |
 |  |  staging buffers    |   |                     |               |
 |  |  in-RAM index       |   |                     |               |
 |  |  batch, group commit|   |                     |               |
 |  +----------+----------+   +----------+----------+               |
 +-------------|-------------------------|--------------------------+
               v                         v
         +-----------+             +-----------+
         | device 1  |             | device 2  |
         | superblock|             |           |
         | meta log  |             |           |
         | segments  |             |           |
         +-----------+             +-----------+
```
### 4.1 Reactor model

- One reactor thread per core. A reactor owns: zero or more device lanes,
  zero or more endpoints, and a share of background work.
- Loop: poll shinkansen completion queues -> drain cross-shard queues -> run ready tasks ->
  submit io_uring SQEs -> reap CQEs -> timers. NVMe lanes may use
  `IORING_SETUP_IOPOLL` (busy-poll); HDD lanes use interrupt-driven rings
  (epoll on the ring fd) so idle reactors sleep.
- Each lane has its own io_uring instance with registered buffers and fixed
  files. NVMe passthrough uses `IORING_OP_URING_CMD` on the same ring.
- Memory: per-reactor pools of hugepage-backed (or `MADV_HUGEPAGE`) aligned
  buffers registered once with the NIC. Buffers carry a refcount; a buffer
  flows NIC -> checksum -> device write without being copied.
- Background work (GC, scrub, destage, jobs) runs on the same reactors under
  token-bucket budgets so it can never starve foreground I/O.
- Codec work (EC math, compression, encryption) runs on a small pool of
  worker threads fed by the reactors (CPU-bound, off the latency path).

Runtime choice is Axis A1. The recommendation is to own the reactor: a
thread-per-core runtime built on the `io-uring` crate with a minimal executor
(`std::task::Wake` + a run queue; about a few hundred lines). Reasons: we need
ring flags, registered buffers, `URING_CMD`, mixed poll/interrupt rings and
completion-queue polling in one loop; no general-purpose runtime exposes all of that
(Glommio has no passthrough and no ring control; tokio has no driver hook).

### 4.2 Device layer and on-disk format

Device opened raw (`O_DIRECT | O_EXCL`). Layout per device:

```
superblock A | superblock B | metadata log region | data region (segments...)
```

- **Superblock**: two slots, alternating writes, checksummed. Contains format
  version, cluster uuid, device uuid, last known owner epoch, geometry
  (segment size, placement mode, checksum algo, block size), feature flags,
  and the root-device flag (5.6). A device is a portable unit: any node can
  adopt it after the control plane grants the ownership lease; a root
  device is served as soon as it is opened.
- **Metadata log region**: append-only, sequential, group-committed records
  for deletes, moves, segment state transitions, allocator checkpoints. Small
  (GiBs). On HDD nodes it can live on a small NVMe, but the default is a
  region on the device itself so the device stays self-contained.
- **Segments** in the data region (size tunable: ~1 GiB NVMe, 2-8 GiB HDD;
  a zone for zoned devices). Chunks are appended as records:

```
Device layout

 +-----------+-----------+-----------------+-----------------+-----+
 | superblock| metadata  | segment 0       | segment 1       | ... |
 | slot A|B  | log       | 1-8 GiB         |                 |     |
 +-----------+-----------+-----------------+-----------------+-----+
   two slots,  small,       one open segment per lane; append only
   alternating appended,
   checksummed group-committed

Segment: append only, group commit

 +---------+---------+---------+-----+------------------+-----------+
 | record  | record  | record  | ... | commit block     | free      |
 +---------+---------+---------+-----+------------------+-----------+
       |         |         |               |
       |         |         |               +-- durability point. Lists
       |         |         |               |   every record of the batch;
       |         |         |               |   when it is durable, the
       |         |         |               |   batch is durable. Records
       |         |         |               |   it does not list are orphans
       |         |         +-- payload; small records share 4 KiB blocks
       |         +------------ record 2
       +---------------------- record 1: header (magic, chunk id, gen, len,
                              flags, transform tags, checksums, seq), payload
```

- **Commit protocol (per lane, per batch)**: assemble the batch in memory ->
  one large `O_DIRECT` write (data) -> write the commit block -> the batch is
  durable when the commit block is durable. NVMe with PLP and volatile write
  cache off: completion == durable, no flush. HDD: write cache disabled or
  FUA on data so data is on media before the commit block; one commit block
  per batch (many chunks) amortizes the cost. Never trust a drive's internal
  reordering for the data-before-commit rule.
- **Crash semantics**: records written but not covered by a durable commit
  block are orphans and reclaimed at mount. A chunk's cluster-level
  liveness is decided by L2 (orphan sweep), never by node-local state, so
  a lost tombstone is harmless (space leak until the next sweep).
- **No general allocator**: bump allocation inside an open segment plus a
  bitmap of allocation units (4 KiB NVMe, 64 KiB-1 MiB HDD) for live
  tracking. This is the main structural simplification over in-place stores.
- **Placement modes** (Axis A4), behind one enum: `Plain`; `Fdp` (placement id
  per class: staging, committed data, transcoded/cold, metadata; lowers SSD
  write amplification by not mixing short- and long-lived data);
  `Zoned` (segment == zone, zone append; ZNS NVMe or host-managed SMR).
- **Transform tags** in the record header: identity in v1. Reserved so
  compression or dedupe can be added later as a per-chunk transform without
  a format change (section 6, VAST). Digests are computed over the logical
  bytes, so a reader verifies without knowing the transform.
- **Sub-block layout** for sub-chunk repair (5.2): every shard is a sequence
  of sub-blocks, the regenerating unit, aligned across all shards of a
  group. The size comes from the class recorded in the record header. A
  sub-block is one or more checksummed blocks, so a range read verifies
  exactly the sub-blocks it touches.
- **HDD specifics**: sequential-only writes in large runs (>= 32-64 MiB per
  destage burst), queue depth 32-64 letting NCQ reorder, write cache off or
  FUA, a per-lane destage scheduler that keeps the drive streaming.

### 4.3 Index, metadata log, recovery

- Per lane, in RAM: hash table `chunk id -> {segment, offset, len, gen,
  flags, ctime, digest, encoding tags}` at ~48-64 B per entry. 1 MiB chunks
  over 1 TiB = 1 M entries = ~64 MB. Chunk size is a per-namespace policy
  (EC stripe unit for coded data; anything up to max for replicated).
- An ordered view by chunk id (per-group id lists or a B-tree index) supports
  range enumeration for sweep, repair and rebalance.
- The commit block *is* the durable record for data; the metadata log only
  carries deletes, moves and checkpoints. Checkpoints bound replay time.
- Recovery: read superblock -> optional checkpoint -> replay log tail ->
  scan open segments for commit blocks -> rebuild index. Target: under a
  second per NVMe lane after 1 M chunks; under a minute per HDD.
- Full fsck = sequential scan; parallel across lanes; only needed after
  log corruption.

### 4.4 Write path

1. Client `RDMA WRITE`s payload into a pre-posted slot of the node's RX ring
   and sends the request header (`WRITE`-with-immediate carrying the slot
   index, so one verb per request). Header: op, flags, tenant, epochs,
   chunk id, gen, len, end-to-end digest, reply rkey (optional).
2. Reactor validates epoch and tenant token; dedups on (chunk id, gen)
   (`already have it` on retry; `stale` on lower gen).
3. Verifies the end-to-end digest (xxh3-128 or BLAKE3-128, Axis A12) while
   the payload is still in the NIC buffer.
4. Appends to the batch: small chunks are packed; large chunks go straight
   to an open segment on the owning lane via fixed buffers.
5. Commits at the lane's persistence domain (4.6). Replies with status and
   the node's commit sequence (the "seal") for the caller's durability math.

Figure 5. Write path, one chunk. On a message-only bearer step 1 is one
message into the same slot.

```
 client                                     node (reactor, lane)
   |                                                  |
   |  1  RDMA WRITE unit into an RX-ring slot,        |
   |     slot index as remote completion data         |
   |-------------------------------------------------->
   |                                                  |  2  token, epoch, dedup
   |                                                  |  3  digest, checksums
   |                                                  |  4  record to segment
   |                                                  |  5  batch full or timer:
   |                                                  |     data + commit block
   |                                                  |  6  commit block durable
   |  7  reply {seal}                                 |
   |<-------------------------------------------------|
   |                                                  |
```

### 4.5 Read path

1. `GET` (chunk id, gen, range, reply addr/rkey).
2. Index lookup; `NOT_FOUND` or follow a move. io_uring read into a
   registered buffer. Per-block checksums verified on every read.
3. Reply: `RDMA WRITE` from the node buffer to the client's registered
   buffer, then a small completion `SEND` (server-push, one copy). Large
   reads are split into multiple `WRITE`s and pipelined.

Figure 6. Read path, one chunk: the node pushes units into the client's
registered buffer (server push, one copy).

```
 client                                      node (reactor, lane)
   |                                                  |
   |  GET_CHUNK {id, gen, range, reply buffer}        |
   |-------------------------------------------------->
   |                                                  |  index: segment, offset
   |                                                  |  io_uring read into a
   |                                                  |  registered buffer
   |                                                  |  verify block checksums
   |  units: RDMA WRITE into the client's reply buffer|
   |<-------------------------------------------------|
   |  reply {len, digest}                             |
   |<-------------------------------------------------|
   |                                                  |
```

### 4.6 Durability modes (persistence domains)

| Mode | Commit point | Survives | Ack latency | Needs |
| --- | --- | --- | --- | --- |
| `Media` | commit block on media | everything | ~10-20 us NVMe, ms HDD | PLP NVMe or FUA/flush |
| `Pmem` | record + commit in persistent memory | everything | sub-us to a few us | NVDIMM-N or CXL pmem (DAX) |
| `RebootStable` | record + commit in reserved DRAM | process crash, kexec, warm reset (validated) | sub-us | cross-power-domain replication + UPS flush policy |
| `Volatile` | RAM only (testing) | nothing | - | never in production |

- Destage from memory domains to media is asynchronous; a lane advertises
  its domain and its "oldest unflushed age" so L1 can compute W. Pending
  bytes are bounded by (UPS hold-up time minus flush time) x destage
  bandwidth; a power-loss signal from the BMC/UPS triggers an emergency
  flush.
- Default for v1: `Media`. Memory domains are added when the hardware is
  chosen; the emulation harness (section 1) lets us build and test the
  logic now. Hardware options are in section 8.

### 4.7 GC, scrub, destage

- **Segment cleaning**: cost-benefit on live ratio and age; cleaning budget
  per device (default <= 10% bandwidth); free-space headroom per device
  (stop allocating at ~85-90%); classes kept apart (small-record segments
  vs large-record segments) so cleaning dynamics stay simple.
- **Moves** rewrite a chunk into a new segment; the index entry flips only
  after the new commit is durable; the old segment is not reused until all
  in-flight reads on it complete (single-threaded lane makes this trivial).
- **Scrub**: sequential read-and-verify at a rate-limited budget; a
  mismatch is reported as a lost shard so L1 repairs from siblings. Deep
  scrub (compare across shards) is a cluster job.
- **Destage** (for memory domains and for the capacity tier): sequential
  runs per device, oldest-first, with per-tenant fairness.

Sections 4.8 and 4.11 continue in
[../network/design.md](../network/design.md) and
[../network/client.md](../network/client.md).

### 4.9 Node API (v0, all idempotent, all carry tenant + epochs + request id)

| Op | Request | Reply | Note |
| --- | --- | --- | --- |
| `PUT_CHUNK` | `{chunk_id, gen, payload, digest, class}` | `{seal}` | |
| `PUT_SHARD` | `{group, shard_index, payload, encoding}` | `{seal}` | pre-encoded EC shard |
| `BEGIN_STAGED` | `{lease_ttl, policy}` | `{staged_id, lease}` | |
| `APPEND_STAGED` | `{staged_id, offset, payload}` | `{seal, len}` | idempotent on offset |
| `SEAL_STAGED` | `{staged_id, len, digest}` | `{chunk_id, seal}` | |
| `GET_CHUNK` | `{chunk_id, gen, range, reply{addr, rkey}}` | `payload`, `{len, digest}` | |
| `DELETE_CHUNK` | `{chunk_id, gen}` | `{}` | a hint; the sweep is authoritative |
| `VERIFY_CHUNK` | `{chunk_id}` | `{ok}` or `{bad ranges}` | |
| `LIST_CHUNKS` | `{id range, cursor}` | `entries` | sweep, repair, rebalance |
| `PULL_CHUNK` | `{chunk_id, src_node, token, range}` | `{seal}` | node-to-node repair, of a range or a whole shard |
| `WRITE_GROUP` | `{chunk_id, gen, payload}` | `{seal}` | thin-mode client: the node runs the group's spec (4.11) |
| `READ_GROUP` | `{chunk_id, gen, range}` | `payload` | thin-mode client: the node reads W, returns one |
| `ROOT_BALLOT` | `{term, candidate, last_log_index}` | `{ok}` or `{higher term, log tail}` | root devices only (5.6) |
| `RUN_JOB` | `{read set with ranges, codec op, write set with staged chunks, offsets and lengths, priority}` | `progress` | repair (whole shard or sub-chunk), transcode, drain |

All of these travel as RPCs of the one streaming protocol (4.11). Metadata
shards and the root leader expose their own RPCs in the same codec: lookup,
commit, list, map snapshot and deltas, leases (5.6).

### 4.10 Admin and control interface

- Node agent: registers node and devices; obtains the node's ownership lease
  (watchdog-enforced, covering its devices); receives map deltas; reports
  capacity, per-lane latency, pending staging bytes and age, GC state,
  device health. On a root device it also answers `ROOT_BALLOT` and keeps
  the highest root term in the metadata log (5.6).
- Admin ops: adopt/drain a lane, scrub, set durability mode, dump index,
  force checkpoint, crash injection controls (test builds).

---

## 8. Across-reboot memory preservation (hardware answer)

---

# Part: durability and speed

How the snode works durably and quickly: the write path, the
persistence domains, group commit, pooled memory, io_uring, the
seal and recovery. Ids D1-D7 (D = durability).

## D1. The durability contract

One record = one durable unit. The snode's durable story is a small,
fixed set of rules:

1. **Data before commit, always.** The commit block is written only
   after the record's data is visible to the lane's device -- never
   trust the drive's own reordering. For HDD, the drive writes are
   followed by a flush (FUA) before the commit block goes out.
2. **The commit block is the durability point.** When one batch's
   records are all written and its commit block is durable, the batch
   is durable, and every record it lists is durable. Records not
   listed in a durable commit block are orphans.
3. **One commit block per batch.** Many chunks share a batch -- one
   commit block amortizes the durability cost across the batch, which is
   where both durability and speed come from.
4. **The seal is the node's promise.** The client receives `{seal}`
   (the node's commit sequence) for each durable chunk; it reads that
   sequence to reconstruct the durability state, and the group decides
   W. The seal is never "the bytes are on the drive" -- it is "the batch
   covering the chunk is durable".
5. **Durability is a property of the group, not the node.** W of N
   members committed; acks come from the group, not from any single
   snode. One snode never reports "done" on its own.

## D2. The persistence domains and what they buy

| Mode | Commit point | Survives | Ack latency | Needs |
| --- | --- | --- | --- | --- |
| `Media` | commit block on media | everything | ~10-20 us NVMe, ms HDD | PLP NVMe or FUA/flush |
| `Pmem` | record + commit in persistent memory | everything | sub-us to a few us | NVDIMM-N or CXL pmem (DAX) |
| `RebootStable` | record + commit in reserved DRAM | process crash, kexec, warm reset | sub-us | cross-power-domain replication + UPS flush policy |
| `Volatile` | RAM only (testing) | nothing | - | never in production |

- **Default for v1: `Media`.** The `Pmem` and `RebootStable` modes are
  added when the hardware is chosen; the write path is already built
  behind the domain trait so the choice does not disturb the engine.
- **Destage is asynchronous.** A lane advertises its domain and its
  "oldest unflushed age"; L1 computes W from it. Pending bytes are
  bounded by (UPS hold-up time minus flush time) x destage bandwidth; a
  power-loss signal from the BMC/UPS triggers an emergency flush.
- **The lane owns durability.** One lane owns one device; one reactor
  owns one lane; the lane's commit protocol is the only durability
  decision made in the data path.

## D3. The write path: what each step does and why it is fast

1. **Receive.** The client writes a chunk into the node's pre-posted
   slot (RDMA WRITE with immediate, or one message into the slot) and
   sends the request header: op, tenant, epochs, chunk id, gen, len,
   end-to-end digest, optional reply rkey. One verb per request on the
   RDMA path; one frame on the message path.
2. **Validate** (same reactor thread, in the same pass): epoch check,
   then token check, then dedup on (chunk id, gen) -- already-have-it
   answers instantly; the stale case is refused.
3. **Digest** the payload while it is still in the NIC buffer (xxh3-128
   or BLAKE3-128). No copy, no re-read.
4. **Append to the batch.** Small chunks are packed into an existing
   record or a 4 KiB block; large chunks go straight to an open
   segment via fixed buffers. The batch is the durability amortization
   unit.
5. **Commit** (batch full or timer): data + metadata + commit block.
   One io_uring write of the data region, then the commit block. For
   PLP NVMe the commit is complete at submission; for HDD, the FUA comes
   first.
6. **Reply {seal}.** The seal is the node's commit sequence. Ack is the
   client's own durability arithmetic, not an ack from the device.

## D4. The device layer

Per device: superblock (two slots, alternating, checksummed: cluster
uuid, device uuid, owner epoch, geometry, root-device flag), metadata
log (append-only, group-committed, GiBs; in a region on the device by
default), and segments (append-only, ~1 GiB NVMe / 2-8 GiB HDD; a zone
for zoned devices).

- **Segments are append-only.** Chunks are records; small records share
  4 KiB blocks; the record header (48-64 B) carries chunk id, gen, len,
  flags, transform tags, checksums, seq and the class.
- **Commit protocol per lane, per batch**: assemble batch -> one large
  O_DIRECT write (data) -> commit block -> batch is durable. The
  commit block is the durable point.
- **Crash semantics**: records written but not covered by a durable
  commit block are orphans and reclaimed at mount.
- **Superblock is a portable unit**: any node can adopt the device once
  the control plane grants the lease; a root device is served as soon as
  it is opened.

## D5. The performance mechanics

- **Read and write buffers are registered once with the NIC**, in
  hugepage-backed per-reactor pools. A buffer carries a refcount; it
  flows NIC -> checksum -> device write without being copied. Registration
  is done once at startup, not per packet: the NIC, the pool and the
  device agree on the layout the first time.
- **Batching amortizes everything**: one commit block per batch; many
  chunks per commit; small records packed so a batch means less syscalls
  per chunk. The timer is a knob, not a constant: it bounds the wait
  for a full batch.
- **io_uring rings**: NVMe lanes use `IORING_SETUP_IOPOLL` (busy-poll);
  HDD lanes use interrupt-driven rings (epoll on the ring fd) so idle
  reactors sleep. Registered buffers and fixed files keep the ring
  cheap. NVMe passthrough uses `IORING_OP_URING_CMD` on the same ring.
- **HDD specifics**: sequential-only writes in large runs (>= 32-64 MiB
  per destage burst), 32-64 queue depth letting NCQ reorder, FUA or
  write-cache-off, a per-lane destage scheduler that keeps the drive
  streaming.
- **Token-bucket admission** for all background work (GC, scrub,
  destage, jobs): background work can never starve foreground I/O.
- **The codec is out of the hot path**: EC math, compression and
  encryption run on worker threads fed by the reactors.

## D5.1. How the fast and the durable interact

The invariant that makes both true: **everything the snode does in
memory is done in batches, and everything it does on device is done in
segments; acks travel the same channel as the data; never trust a drive
to order its writes.** The batch radius is the knob: bigger batches
mean fewer commit blocks and fewer fsync-like operations (faster), but
the seal is only as fresh as the last commit block (older). The
persistence-domain choice (`Media` vs `Pmem` vs `RebootStable`) moves
that knob: `Pmem` makes the commit cheaper but the flush/reboot policy
harder; `RebootStable` buys sub-us acks at the price of a bounded
persistence-domain and a UPS contract.

## D6. The seal, the reply and replay

- The client sends one op; the node emits exactly one `{seal}` per
  chunk (or per batch). Replay is safe: a node that already sealed the
  chunk returns the same seal.
- A client that loses the reply replays the same op; the node dedups on
  (chunk id, gen) and returns the same seal.
- A node that has not yet committed must not reply. Commit-or-nothing;
  orphan reclamation happens at mount, before any reply.

## D6.1. The durability classes: who pays for what

Durability is per-op, not per-node. A writer who needs a hard guarantee
pays for it; a writer who is willing to re-read the data pays less.

- **Strict (default)**: the client waits for the W-of-N seal -- its own
  group's committed set, never one node's claim alone. The seal proves
  it.
- **Relaxed**: the client accepts at 1 durable and reports for repair.
  The caller does not wait for the group; the control plane (repair
  job, scrub, etc.) brings the data to full W when it runs. The only
  clients that use this are the ones that can reconstruct -- a
  relaxed-acknowledged write is replayable, and the manifest it
  writes is complete.
- **Memory-domain** (Pmem / RebootStable): the user holds chunks that
  live in persistent memory or in reserved DRAM with an UPS flush
  policy. There is no group-commit barrier to wait on: the client can
  acknowledge on durable memory alone, because the flush policy makes
  it durable.

The "only the clients who care pay" rule: the ack of a write is the
client's own durability arithmetic, and the policy the client chooses
(strict by default) determines the wait. A strict client always pays
the group commit; a relaxed client pays nothing and recovers later.
Recovery makes the relaxed mode honest: a chunk that is accepted at
one-durable is never lost -- it is reconstructed by the control plane
and the strict client who needs it waits for the repair job, or the
client that cared reads the chunk from a committed replica.

## D7. Recovery

- On mount, the node opens the superblock, scans the metadata log
  region and the segments, and reclaims orphan records (records without
  a durable commit block are orphans).
- The index is rebuilt from the on-disk records; chunk id ->
  (segment, offset, len, gen, ctime, digest, encoding tags) at ~48-64 B
  per entry.
- A replayed op returns the recorded seal (or a freshly committed
  seal, if the chunk was lost in the crash); the client re-reads the
  manifest from metadata if it needs liveness.

---

# Part: the storage node protocol

The wire-level contract of the storage nodes and the way a client
gets access to the objects stored in them. Ids P1-P11 (P = node
protocol).

## P1. What the snode is

The snode is the data-plane server. It owns chunks; everything else the
client sees is metadata, and metadata lives elsewhere.

It does:

- store immutable chunks on log-structured devices (4.2), committed per
  lane at its persistence domain (4.6);
- serve chunks to any client that holds the right map state (4.5);
- run a group's protection spec for a thin (or map-aware) client: write
  or read the group's members itself (WRITE_GROUP / READ_GROUP, 4.11);
- answer node-to-node pulls for repair and must serve the index to
  sweeps and GC (LIST_CHUNKS, DELETE_CHUNK, PULL_CHUNK, VERIFY_CHUNK);
- answer admin ops (adopt/drain a lane, scrub, set durability, dump
  index, crash-injection controls) and, on root devices, ROOT_BALLOT.

It does not: parse S3 objects, serve metadata (the map is chunks held by
the root and shard leaders, not by the node), own the client's routing,
or decide readiness. It stores chunks and serves chunk ops. Nothing else
rides on it.

## P2. The two planes

The system splits into a metadata plane and a data plane.

**Metadata plane.** The root leader and the shard leaders. They hold
shard zero (roster, leases, map, tenants, shard table) and the namespace
shards (buckets, manifests, manifests of objects) in RAM. They keep
no local state; they recover it from the nodes, the way Colossus
metadata recovers from D. A component must never need something stored in
the storage it opens: a node opens any device from its superblock alone.
The metadata plane speaks the same wire protocol as the nodes; both are
clients of one engine.

**Data plane.** The nodes. They hold chunks and nothing else: no map, no
leader, no leases beyond the node-level ownership lease. A node opens any
device from its superblock alone, plus its lease.

The client speaks both planes: metadata first (to learn where the data
lives, and how it is protected), then data (to read and write chunks).
The metadata plane is never in the per-chunk data path: a client with a
valid map and manifest goes straight to the acting nodes.

## P3. The wire shape

One wire format, one codec, for every op: the caller hands the engine an
iovec list and a request id; the engine frames it over the shinkansen
wire (protocol.md). The snode speaks no separate protocol.

| Op class | Payload shape | Class | Notes |
| --- | --- | --- | --- |
| Control (BEGIN_STAGED, APPEND_STAGED, SEAL_STAGED, DELETE_CHUNK, VERIFY_CHUNK, LIST_CHUNKS, admin) | small (headers + status) | lat | latency class, small frames |
| Read/write one chunk, one range | request header + one or a few units | blk | the unit stream is one fragment-accurate read or write |
| Large streaming op (a multi-GiB GET/PUT, staged chunk) | unit stream under credits | blk | 1 MiB units, 63 KiB frames, dedicated grant |
| Node-to-node repair (`PULL_CHUNK`, `RUN_JOB`) | one unit stream or a staged send | blk | same shape; usually large |
| Metadata-plane RPCs (lookup, commit, list) | small replies, occasionally a stream (map feed) | lat and blk | as designed in the client library |

Every op carries: tenant, map epoch, group epoch (when the op belongs to
a group), request id, and a deadline. Chunk ops additionally carry the
chunk id, gen, and an end-to-end digest (the client already hashes
before sending); staged ops carry a staged id and an offset. Small ops
are `lat`; ops that move bytes are `blk`. The deadline is per-request:
the node never queues an op without one.

The wire protocol's rules (framing, credits, repair, dedup) are unchanged:
chunk ops ride the same classes and gates, and the engine's fairness and
defense rules apply to storage traffic exactly as to any other.

## P4. Chunk identity and the op surface

A chunk is immutable, self-identifying, addressed by a 128-bit id (P1);
the high bits of the id select the group. Ops:

| Op | Request | Reply | Note |
| --- | --- | --- | --- |
| `PUT_CHUNK` | `{chunk_id, gen, payload, digest, class}` | `{seal}` | small or staged write |
| `PUT_SHARD` | `{group, shard_index, payload, encoding}` | `{seal}` | pre-encoded EC shard |
| `BEGIN_STAGED` | `{lease_ttl, policy}` | `{staged_id, lease}` | opens a staging session |
| `APPEND_STAGED` | `{staged_id, offset, payload}` | `{seal, len}` | idempotent on offset |
| `SEAL_STAGED` | `{staged_id, len, digest}` | `{chunk_id, seal}` | closes the session |
| `GET_CHUNK` | `{chunk_id, gen, range}` | `payload` (stream) | range or whole; digest-checked |
| `DELETE_CHUNK` | `{chunk_id, gen}` | `{}` | a hint; the sweep is authoritative |
| `VERIFY_CHUNK` | `{chunk_id}` | `{ok}` or `{bad ranges}` | for scrub |
| `LIST_CHUNKS` | `{id range, cursor}` | `entries` | sweep, repair, rebalance |
| `PULL_CHUNK` | `{chunk_id, src_node, token, range}` | `{seal}` | node-to-node repair |
| `WRITE_GROUP` | `{chunk_id, gen, payload}` | `{seal}` | thin mode: the node runs the group's spec |
| `READ_GROUP` | `{chunk_id, gen, range}` | `payload` | thin mode: node reads W, returns one |
| `ROOT_BALLOT` | `{term, candidate, last_log_index}` | `{ok}` or `{higher term, log tail}` | root devices only |
| `RUN_JOB` | `{read set, codec op, write set, offsets and lengths, priority}` | `progress` | repair, transcode, drain |

Every op is idempotent (request id plus `(chunk id, gen)`), carries a
tenant and epochs, and never returns a reply that it would later
contradict -- see section 7.

The op surface is shaped like the wire, not like a filesystem:

- **Append-only storage.** There is no overwrite op. A chunk's gen is
  bumped by its writer; a stale gen is a stale write. A "delete" is a
  hint the sweep honors, not a destructive op.
- **A chunk's gen is bumped by its writer.** A write at gen g is
  recorded; a write at gen < g is refused as stale.
- **Staged writes** (`BEGIN_STAGED`/`APPEND_STAGED`/`SEAL_STAGED`) exist
  for payloads larger than the engine's stream window; each call is
  idempotent on the offset, and the seal is deterministic.

## P5. The access path, bottom up

The path is walked in order, and each step knows what it does next.

### A. The lookup in the client library

The caller in the client library asks for one thing: the identity of the
logical object (a bucket/key pair, or a manifest id). The client does
not know in advance which snodes hold the answer; it asks once:

- **Thin (mode 1):** no map, no cache anywhere. One request to any
  reachable metadata server (a shard leader or a node), asking for the
  object's manifest. The reply is recorded locally for that call only.
- **Map-aware (mode 2):** the client holds the map. It asks the shard
  leader that holds the manifest for the object: the map tells it which
  shard to ask, not which node to read.
- **Full (mode 3):** the client holds manifests under a lease. On a
  cache hit the lookup is local: no network call, no round trip. On a
  miss (or an expired lease), the same lookup as the other modes.

### B. The metadata server: what it answers and when

- **The lookup op** carries the object id, the tenant, and the epoch it
  asks against. The answer is the manifest: the chunk ids, their
  gens, the acting placement hint (thin) or the acting nodes (map-aware),
  and the manifest epoch. The manifest is small; the reply is recorded
  locally for that call only.
- **Epoch fencing.** The reply carries the manifest epoch; the client
  records the map epoch it learned from the root and treats a reply
  older than that as stale -- never trusted. A cached map is therefore
  stale at most once, never wrong.
- **Bootstrap.** The very first op a fresh client runs is the
  bootstrap: fetch the root leader's map snapshot and shard table, keep
  a local copy. Thin mode bootstraps the same way but re-fetches the
  manifest on every call.

### C. The operations: from the manifest to the chunks

Given the manifest, the client does one step per chunk:

- **Read:** send `GET_CHUNK` (or a range-capable `READ_GROUP` in thin
  mode) to the snode named by the manifest or the map. The reply is the
  payload (digest-checked), the seal, and the epoch of the reply. The
  client records the result and assembles the object: chunks concatenated,
  ranges coalesced, each verified against the digest.
- **Thin mode:** the client sends the whole `READ_GROUP` (read) or
  `WRITE_GROUP` (write) to one entry node. That node runs the group's
  protection spec as a job -- read set, codec op, write set (5.2) --
  over the peers and replies with W or R verified members' bytes. The
  client assembles the object from one answer; the group dance is the
  node's.
- **Full mode:** the client sends `GET_CHUNK` directly to the acting
  snodes, in parallel, and verifies replies itself.
- **Write:** send `PUT_CHUNK` (or a staged write for payloads larger
  than the stream window) to the acting snode, or `WRITE_GROUP` in thin
  mode. On the write path the manifest is then **committed** to the
  metadata server before the client reports success: chunks first
  (data plane), manifest second (metadata plane).

### D. Failure and recovery

Every op is idempotent; dedup on (chunk id, gen, request id). When
something fails:

- `ESTALE{latest}` from any answer: the map moved. The client refreshes
  the manifest (or the map) and retries at once, never by hand.
- Gen mismatch or `ENOTFOUND`: the manifest moved. Re-lookup once,
  retry once, then report the object not found.
- Digest mismatch or `EIO` on a read: take another replica, verify,
  report the bad one; the re-lookup re-reads the manifest.
- Deadline, no reply: the peer is slow or dead. Single-target ops have
  no fallback; reads hedge to another replica (first verified reply
  wins); writes retry inside the acting set only.
- Repair never belongs to the client. Actual recovery is the control
  plane's job: scrub or `VERIFY_CHUNK` detects, and the shard leader or
  peers repair via `PULL_CHUNK` / `RUN_JOB` (section 7).

### The thin path and the full path

- **Thin (mode 1):** the client has no map. It asks a shard leader or a
  node for the manifest, sends `WRITE_GROUP`/`READ_GROUP` to one node,
  and the node runs the group's protection spec as a job over the peers.
  Every op pays for a server-side job.
- **Map-aware (mode 2) and full (mode 3):** the client holds the map
  and, in full mode, manifests under lease. It sends chunk ops directly
  to the snodes; in full mode the client also computes the fan-out and
  drives the protection spec itself (5.2).

## P6. Idempotence, dedup and replay

Every op is idempotent: the request id makes replays safe, and nodes
dedup on `(chunk_id, gen)` where the op touches a chunk. The recorded
reply is returned to a replay of the same request; for streaming ops,
the dedup table is capped (16-byte digest per unit) and a replay resumes
from a digest, exactly as in the wire protocol.

A request to a group carries the map epoch and group epoch. A stale map
is a retry at once: the node fences the epoch, never guesses. A dead
client (no deadline) is expired and dropped by the node with no
resources held -- the same rule as the engine's.

## P7. Repair and recovery

The snode never repairs itself. Repair runs in the control plane:

- **Chunk loss:** the shard leader detects a missing or bad chunk
  (scrub, VERIFY_CHUNK, or a client-reported digest mismatch). It issues
  `PULL_CHUNK` to the peer that holds the range, or a `RUN_JOB` with the
  codec op. The node's reply is the seal; the shard leader records it.
- **Technique:** a repair is a read of the surviving shards, a codec
  application, and a write of the lost shard (5.2). It is bounded by the
  token-bucket admission and the deadline of the alerting node.
- **After recovery:** the shard leader re-records the manifest; clients
  re-resolve the object from the metadata plane. A client holding an
  old manifest sees a digest mismatch or a deleted gen and re-resolves.

The client's recovery rule (from the failure policy) is round-trip
retry of the same op: ENOTFOUND or gen mismatch -> one re-lookup; a bad
read -> another replica; a deadline -> a hedge. The client never issues
repair.

## P8. Stripes, placement and the write path

The model is bottom-up. An object is one manifest; a stripe is the unit
of placement; a chunk is the atomic stored unit; the snode is the
destination.

### P8.1. Object -> stripe -> chunk

- **Object**: the logical file, held in the manifest (metadata) as an
  ordered list of stripes. A stripe covers a contiguous run of the
  object (a bounded range), protected as one group.
- **Stripe**: one protection group and one unit of placement. Each
  stripe carries its own scheme (replication, EC, a composition) and its
  own gen pair. A full stripe is sized as an EC group (M source chunks
  plus parity); a tail stripe holds a partial run and can be packed
  into a cheaper code.
- **Chunk**: one atom of a stripe, persisted as one record on one node
  (1 MiB by default). A chunk is one shard of the stripe: a replica of
  the stripe for `Replicate(n)`, or one shard of the group for
  `EC(k, m)` -- EC(4, 2): four data chunks plus two parity chunks,
  stored as seven ordinary chunks.
- The manifest records, per stripe: the range, the scheme, the gens of
  the stripe's chunks, and the acting placement of the group.

The stripe is the placement unit, not the chunk. That is what keeps a
large object off one node: each stripe lands in one group, and the
stripes of a very large object rotate across the map.

### P8.2. Placement: chunk -> group -> acting set -> node

The chunk id's high bits select the group (5.1). The manifest's stripe
entry is the unit of placement, so all of a stripe's chunks carry the
same group; the map assigns that group's acting set, and the snodes
that hold the chunks are the acting nodes of that group.

1. The writer splits the object into stripes, one stripe per object
   segment, and records the stripe's scheme.
2. For each stripe the writer pins the group: the chunks of one stripe
   are assigned ids whose high bits agree with one group. This is the
   "rotate per stripe" rule: a large object spreads across several
   groups, so no single node or stripe is hot.
3. The group determines the acting set: desired placement is the pure
   function of (map epoch, group) (5.1); the map stores exceptions
   (temporary sets, a migration in progress) on top of desired.
4. The writer (or the entry node, in thin mode) picks the acting
   nodes for each chunk and sends `PUT_CHUNK` / `PUT_SHARD` / staged
   writes for each. One node receives one chunk; the group is the
   writer's routing decision, not the node's.

### P8.3. Tail packing

A tail stripe holds a partial run -- a fraction of a full EC group. EC
on a short tail wastes parity (a 1.5-chunk tail still pays full-sized
parity). The tail may be packed into a cheaper scheme: e.g. a
replicated tail for the last partial chunk (r=2 or 3), or an XOR tail.
The choice is recorded per stripe in the manifest, so the reader knows
which code to run (or whether the stripe is replicated) without a
policy lookup. Full stripes stay coded; the tail stays cheap. The
scheme is a property of the manifest entry, not of the chunks -- the
chunk's record header carries its class, so the node never looks up
the scheme to serve the chunk.

### P8.4. The write path: from the acting set to the seal

Each chunk lands on one snode through the normal write path (4.4):
RDMA WRITE into a pre-posted slot, or one message into the slot; the
node validates tenant and epoch, dedups on (chunk id, gen), digests the
payload in the NIC buffer, appends to its batch and commits at the lane
persistence domain, and replies with the seal. Durability is a W-of-N
property across the group's acting nodes -- one snode never reports
"done" alone.

### P8.5. What the snode does not know

- **Striping.** The snode sees only the chunk: its id, its gen, its
  range (if the class is sub-chunk), its scheme hint. It does not know
  the stripe, the object, or the object's manifest. Striping is the
  writer's decision and the manifest's record.
- **Scheme selection.** A node does not choose between EC and
  replication for a stripe; it serves whatever the class in the record
  header says.
- **Placement decisions beyond its group.** The node reads the chunk's
  identity, checks the epoch, stores it, and replies with the seal.

### P8.6. The map at scale

The placement group concept is deliberately boring and general. Its
size is chosen so the map stays small enough to ship and cache:

- 100-1000 groups per node. At 10^5 nodes (a million disks) that is
  10^7 groups. No map entry exists per group.
- The map is O(nodes), not O(groups). The desired set is a pure
  function of (map epoch, group) -- it is computed on demand, never
  stored. The map carries topology (nodes and their failure domains),
  the few exceptions (temporary acting sets, migrations), and the
  epoch.
- The client does not hold the whole map. Mode 1 (thin) holds nothing
  and queries the metadata plane per call; mode 2 (map-aware) holds
  the slice covering its access patterns (a per-domain slice, not the
  fleet); mode 3 (full) holds manifests under lease and only the acting
  nodes it actually uses. No mode materializes the group assignments.
- The map is shipped in megabytes -- even at 10^5 nodes, the root
  leader's shard zero and the relays carry it. The map is never in the
  per-chunk data path: the client caches the topology and computes the
  acting set on demand; the snode only checks the epoch in a reply.
- Distribution is hierarchical: the root leader publishes to relays in
  each failure domain; relays gossip within their domains; epochs make
  duplicates and reordering harmless. Nothing is found by scanning; the
  shard table says exactly which nodes hold a shard's log and
  checkpoints.
- The client-side cache granularity is the one thing the map design
  does not pin by itself. The design rule: a client holds what it
  needs to route -- the topology slice and the exceptions for the
  groups it addresses; nothing else. A client that holds too much
  (the whole fleet) is doing the wrong job.

## P9. Admin and root state

On a root device the same op surface carries the root role: `ROOT_BALLOT`,
the highest root term in the metadata log, and the root leases. Admin
ops (adopt/drain a lane, scrub, set durability mode, dump index, force
checkpoint, crash injection controls in test builds) use the same codec
with an admin flag. They are rare and unscoped: they carry a token and
an epoch but no rate limit beyond the admission caps.

## P10. The logical address: snode://

The data plane needs a way to say *where* something lives without
resolving the map on every call. The scheme is:

```
snode://{name}/{namespace}/{placement_group?}/{identifier?}
```

- `{name}` -- the snode the chunk lives on. It is a hint, not an
  authority. The client learns it from the map (map-aware/full) or asks
  for it from the metadata plane (thin).
- `{namespace}` -- the tenant namespace the object lives in. Required:
  every op is fenced by it.
- `{placement_group?}` -- the group the object or chunk belongs to.
  Optional: present when the client already holds the map (mode 2/3),
  absent when it does not (mode 1). When present, the address says which
  group the chunk is one shard of.
- `{identifier?}` -- the chunk id (a stored chunk) or the manifest id
  (a whole object). Optional: the client may only need to fetch the
  manifest before the data plane gets a chunk id.

The address is a routing hint, not the authority. The authority is the
map (the placement backend, section 5.1) and the epoch on every reply.

### How it is used

- **Direct access** (the client has the map):
  `snode://a-1001/ns-14/g-42/c-8f2a` -- a full address. No metadata
  round trip: the client is guaranteed that the group is known, so it
  addresses the acting snode(s) directly and the op carries the epoch
  and the request id as usual.
- **Resolution path:** a client that has only the object id and a
  namespace sends the lookup to the metadata plane (section 5.1). The
  answer is a map/manifest -- the acting set for the group, the chunks
  of the object, the epochs -- and the client re-addresses the object
  with the waiting snode's name. Then every subsequent request
  follows the same path.
- **Everything is fenced:** every op, whatever the address, carries the
  tenant, map epoch and request id. A node refuses an op whose epoch
  is stale -- the address is explicit about where something lives, not
  a license to skip fencing. Expired or revoked tokens refuse; a
  stale read simply re-resolves.
- **Name instability:** a node can be re-named, migrated, or taken down.
  The scheme never carries identity beyond a hint; the map is always
  authoritative.

## P11. Non-goals

- No object semantics above the node. Objects are manifests (metadata),
  not chunks. The S3 front end, buckets, multipart and the listing live
  in the client library and the front end, not here.
- No EC or transcoding above the codec contract: the snode carries
  pre-encoded shards (`PUT_SHARD`) and runs the protection spec only
  for thin-mode clients.
- No map service: the map lives in chunks; the node is not the source
  of truth for placement.
- No time-based loss detection in the snode repair path: the same
  packet-threshold discipline as the engine, with the 50 ms bulk repair
  timer.

---

# Part: the cluster contracts

The placement map, protection and transcoding, risk-scored repair,
orphan sweep, metadata homes and bootstrap (ids 5.1-5.6).

## 5. Cluster contracts that shape the node API

### 5.1 Placement map ("optimize the map")

- **Desired placement is a pure function** of (map epoch, group): weight- and
  failure-domain-aware stable mapping (rendezvous/straw2-style, CRUSH-like).
  Deterministic and unit-testable.
- **Acting placement is versioned, and only its exceptions are stored.**
  Acting equals desired unless the map carries an exception for that group
  (a temporary acting set during recovery, a migration in progress). So
  the map is O(nodes), not O(groups), which keeps it small at 10^7 groups.
  A migrator moves acting toward desired under rate limits and risk
  awareness. Data never moves as a side effect of an algorithm change.
- Groups: chunk -> group by hash of the id; group count sized to roughly
  100-1000 groups per node; very large objects spread over several groups
  (rotate per stripe) to avoid hot nodes.
- Distribution: full snapshots are rare; incremental deltas reach nodes and
  clients through relays in each failure domain and gossip within it
  (5.6), so the root leader never talks to 10^5 nodes itself; nodes police
  epochs on the data path; temporary acting sets (like `pg_temp`) keep I/O
  alive during recovery without moving data.
- Compact encoding (small node ids, delta tuples), signed, versioned.
- Result: reads need (manifest cache, map); creates need (map) plus one
  commit to L2; recovery needs node inventories plus the map. L2 is never
  in the data path.

### 5.2 Protection schemes and transcoding

- `ProtectionSpec` is a tree: `Replicate{n, domains}`,
  `EC{k, m, stripe_unit, code}`, `Compose{...}` with failure-domain
  constraints per level. Leaves are shards stored as ordinary chunks.
  Example: EC(4,2) within each of two racks plus one cross-rack parity shard;
  or mirror across AZs with EC inside an AZ.
- Codec engine: generic linear codes over GF(256) with arbitrary generator
  matrices and declared local repair sets. That expresses RS, LRC and nested
  XOR uniformly; XOR-only levels use XOR for speed. Acceleration via GFNI /
  AVX2 (present on this CPU).
- **Regenerating codes (sub-chunk repair) are committed, and the engine
  contract supports them from day one.** Their codecs are built after RS
  and LRC, but nothing in the node may assume that a repair reads or writes
  whole shards. Sub-chunk repair reads ranges of surviving shards (from d
  or more nodes), combines them, and writes ranges of the lost shard,
  possibly produced by several nodes in parallel. The engine hooks, all
  present in v1:
  - *Range reads*: `GET_CHUNK {range}` (4.9) returns any byte range.
  - *Range writes*: a repaired shard is a staged chunk; `APPEND_STAGED
    {offset, payload}` is idempotent per offset, so several nodes can fill
    disjoint ranges in any order, and `SEAL_STAGED` verifies the expected
    digest and commits (4.9).
  - *Self-describing shards*: the record header carries the class, and the
    class fixes the block size, the sub-block size (the regenerating unit,
    aligned across every shard of a group) and the checksum algorithm, so
    any node can read a range of any shard without a policy lookup.
  - *Per-sub-block integrity*: every sub-block is checksummed when written;
    a range read verifies only the sub-blocks it touches.
  - *Range jobs*: every entry of a job's read set carries a range, and every
    entry of its write set carries a staged chunk, an offset and a length.
  - *Shard digests*: recorded at encode time, so a repaired shard can be
    verified on seal.
  - *One repair writer*: combining (decode, XOR) happens on the repairing
    node. Network-coded aggregation needs no engine change: sources send
    sub-blocks to that node as ordinary range reads.
  A toy sub-chunk scheme proves the contract long before a real one exists.
- A **job** = {read set, codec op, write set, priority}. Repair, transcoding
  and rebalancing are all jobs; they differ in inputs and priority. A
  transcoder writes the new-encoding shards, then L2 swaps the manifest
  atomically; old shards are swept as orphans. This is the "offline
  transcoding of encodings" requirement, and it needs nothing the repair
  path does not already need.
- Placement rule for rebuilt or transcoded shards: never place a shard in a
  failure domain whose loss would make the group unrecoverable.

Figure 10. A chunk's group and the W-of-N rule.

```
   chunk id (128 bits)          map epoch
           |                       |
           +-----------+-----------+
                       |
                       v
        hash of id -> group    ->   acting set: desired, except stored
                       |                exceptions (temporary sets)
                       |
           +-----------+-----------+-----------------+
           |           |           |                 |
           v           v           v                 v
      +---------+ +---------+ +---------+  ...  +---------+
      | node A  | | node B  | | node C  |       | node N  |
      | rack 1  | | rack 2  | | rack 3  |       |         |
      | commit  | | commit  | |  slow   |       |         |
      +----+----+ +----+----+ +---------+       +---------+
           |           |
           +-----+-----+
                 |
                 v
       W of N commits  ------>  durable: the write is acked
       R = N - W + 1 verified replies  ->  a read overlaps every quorum
       Replicate x3 with W = 2: any single failure loses nothing
```

### 5.3 Risk-scored repair (control plane)

- Per group state: redundancy margin (extra failures tolerable), degraded
  components and their domains, per-device hazard from telemetry (SMART /
  NVMe health, media errors, temperature), estimated repair time from bytes
  to rebuild and available bandwidth, data weight (tenant SLA, storage
  class), time already spent degraded.
- Score ~= P(losing remaining redundancy within repair time) x weight.
  Highest first, under per-node I/O, per-rack network and per-device
  budgets, with aging so low-weight groups never starve, and a reserved
  recovery share so repair is never starved by foreground I/O.
- Proactive actions: pre-emptive copy when a drive's health score drops
  (if it then fails, the group was already repaired); target selection that
  respects capacity and failure domains.
- Event-driven (map change, health change) plus periodic re-evaluation.
  Nodes pull jobs so they can throttle themselves, and report progress.
- Client reports: suspicions from clients and from coordinator nodes
  (4.11) arrive at the root leader batched and rate-limited. They raise a
  peer's hazard score and trigger heartbeats; on their own they never
  remove a member from an acting set.

### 5.4 Chunked object creation

- **Parts as chunks** for multipart-style uploads: each part is one or more
  immutable chunks; the manifest lists parts; parallel and resumable.
- **Staged chunks** for streaming small writes: `BEGIN_STAGED` ->
  `APPEND` (the node coalesces appends into batches) -> `SEAL`; auto-seal
  and roll at a size threshold so an object becomes an ordered list of
  sealed staged chunks. Leases expire into GC (abort).
- Visibility is decided by L2 at commit (`CompleteUpload` verifies that all
  listed chunks are sealed). For EC-coded objects, either the writer buffers
  a full stripe (a full-mode client) or the entry node buffers and encodes
  for a thin-mode client (`ClientEncoded | CoordinatorEncoded`; 4.11).

### 5.5 Orphan sweep

L2 is authoritative for liveness. Node deletes are hints. Periodically, per
group, L2 compares its live set with the node inventory (range enumeration)
and deletes the difference after a grace window longer than the maximum
create-commit latency. This is what makes "no metadata reservation on the
data path" safe.

### 5.6 Metadata: where it lives and how it bootstraps

Figure 11. Two homes for metadata. Cluster metadata lives on the nodes;
the metadata servers keep no local state and recover it from them.

```
 node-local index                     cluster metadata, stored on the nodes
 +-----------------------+            +-------------------------------------+
 | per device, in RAM    |            | shard zero (root state)             |
 | backed by the device's|            |   roster, device leases, the map,   |
 | own commit blocks     |            |   tenants, shard table, policies    |
 | and metadata log      |            |   in the root group: 3 or 5 nodes   |
 |                       |            |                                     |
 | opens with its        |            | shards 1..N (namespaces, manifests) |
 | superblock and a lease|            |   in system groups: x3, NVMe lanes   |
 +-----------------------+            |                                     |
                                      | both: log chunks + checkpoints,    |
 root devices also keep one           | chunks whose ids are derived from  |
 record: the highest root term        | (cluster uuid, shard, index)        |
                                        +-----------------+-------------------+
                                                          |
                                          one writer per shard: its leader
                                                          |
                     +------------------------------------+---+
                     |                                        |
     shard leaders: time-bounded lease from the root leader
                             root leader: elected by a majority of root nodes
                     |                                        |
                     v                                        v
        +-------------------------+              +-------------------------+
        | metadata servers (md)   |              | the same processes hold |
        | hold shard state in RAM |              | root state in RAM and   |
        | write it as chunks      |              | write it as chunks; they|
        |                         |              | grant the shard leases  |
        +-------------------------+              +-------------------------+
```

**Rule**: a component must never need, to open its own storage, something
stored in the storage it opens. A node opens any device from its superblock
alone (plus a lease, except root devices, which need nothing). Metadata
servers open nothing: they hold state in RAM and recover it from the nodes,
the way Colossus metadata recovers from D.

**1. Node-local (chunk index).** Per device, in RAM, backed by the device's
own commit blocks and metadata log (4.3). Derived from the device.

**2. Cluster metadata: root state and namespace shards, both stored as
ordinary chunks** on the nodes, in system groups: replicated x3, never EC,
pinned to NVMe lanes by map policy. Root state (shard zero) is the node
and device roster, ownership leases, the map, tenants and keys, policies,
the shard table and the job queue: small, one writer, strongly consistent.
Namespace and object metadata is split into shards 1..N: tenants, object
stores, buckets, manifests, leases (later directory entries and extent
maps); large, single writer per shard. There is no separate Raft ring, no
extra disk and no extra service for any of it.

**How a shard is stored on chunks.** Its leader is the single writer; the
chunk layer provides replication, durability and recovery.

- *Log*: the shard leader appends each batch to a **staged chunk** with one
  idempotent `APPEND_STAGED` carrying the LSN range; the batch is durable
  when the append's seal returns. At a size threshold the chunk is sealed
  and a new one starts; sealed chunks are the immutable log.
- *Checkpoint*: periodically the leader serializes its in-memory state (the
  ordered index used for listing, and key -> manifest) into checkpoint
  chunks tagged with an LSN. Once a checkpoint is durable, older log chunks
  are deleted.
- *Ids are derived*, from (cluster uuid, shard, kind, index). State is
  therefore found by listing an id range on a node, never by looking it
  up in another store.
- *Recovery*: a new leader lists its checkpoint and log ids on its three
  nodes, loads the newest checkpoint, replays the log after it, serves.
  Standbys tail the log to stay warm.
- *Fencing*: shard leaders hold a time-bounded lease from the root leader
  with an epoch; appends carry that epoch and nodes reject stale epochs on
  the staged chunk (4.9), so a deposed leader cannot commit.
- Shards split by key range when too large; the shard table is root state.
- *Access*: clients, front ends and nodes reach shard leaders and the
  root leader over the same RPC + streaming protocol they use for data
  (4.11). List replies and map deltas stream back as units.

**Root state is shard zero.** Same log, checkpoints and fencing, with
three differences:

- *Its group is fixed and small*: the root group, 3 or 5 nodes in
  different failure domains, named in the anchor. Root chunks go to all of
  them and are durable at a majority.
- *Its leader is elected by those nodes*: each root node keeps one record
  on a root device, the highest term it has accepted (`ROOT_BALLOT`). A
  metadata server becomes root leader with an election only: pre-vote, a
  majority of root nodes, a monotonic term, and the rule that a node
  refuses a candidate whose root log is shorter than its own. The log
  replication, persistence, snapshots and membership a Raft library would
  bring are the chunk store's job. No separate ring, disk or service.
- *Commit rule*: the leader writes a no-op entry at the start of its term,
  which commits everything before it. Entries not on a majority when the
  old leader died were never acked and are discarded.

**Finding the latest version** touches the root group and nothing else:

```
 a root leader dies.  A, B, C are the root nodes; C is down.

   new leader, term 6               A             B             C
        |                           |             |             |
        | list ROOT_LOG ids        |             |             |
        |--------------------------->             |             |
        |<-- ckpt v41, log to 41/7  |             |             |
        |<-- ckpt v41, log to 41/8----------------|             |  longest wins
        |                           |             |      (no answer)
        |  load checkpoint v41, replay log 41/8 from B
        |  write no-op entry 6/1 to A and B: commits 41/8
        |--------------------------->------------>             |
        |  serve. 41/9 is on no node: it was never acked; it is gone.
```

**At a million disks** (~10^5 nodes of ~10 devices, ~10^7 groups):

```
                 root leader: the core of shard zero (a few MB)
                       |                         |
             exceptions only            map deltas to relays
        +--------------+-----------+-------------+-------------+
        |              |           |             |             |
  monitor shard  monitor shard   relay,        relay,        ...
  ~10^3-10^4    ~10^3-10^4      domain 1      domain 2
    nodes         nodes           |             |
        |          |          nodes gossip   nodes gossip
     nodes 1..k  nodes k+1..    deltas here    deltas here
        |          |
     ~10 devices each, recorded inside the node's record
     each device: an inventory summary checkpointed with its index
```

- *The root group stays at 3 or 5 nodes.* Election and version discovery
  cost a few RPCs to those nodes, whatever the fleet size.
- *State scales with nodes, not disks.* One lease and one record per node;
  its devices live inside that record. The root leader stores exceptions
  (down, draining, suspect), not the fleet's health.
- *The map is O(nodes), not O(groups).* Desired placement is a function
  (5.1), so the map carries topology plus only the exceptions where acting
  differs from desired (temporary acting sets). 10^7 groups still ship in
  megabytes and are computed on demand.
- *Nothing is found by scanning.* The shard table says which three nodes
  hold a shard's log and checkpoints; every shard recovers in parallel
  from its own three nodes. No global listing, ever.
- *Health is hierarchical.* Monitor shards, ordinary system shards, each
  track a few thousand nodes and report exceptions upward; the root leader
  sees node states, never device telemetry.
- *Map distribution is hierarchical.* The root leader publishes to relays
  in each failure domain; nodes gossip deltas within their domain; epochs
  make duplicates and reordering harmless.
- *Local summaries instead of scans.* Each device checkpoints an
  inventory summary with its index: counts and an id-range histogram.
  Reconciliation and orphan sweep exchange summaries first and read a
  device only where summaries disagree; full scans are rate-limited scrub.
- *Cold restart is staged.* Nodes rebuild their indexes in parallel; the
  root leader admits joins in waves with jitter, so it sees a trickle, not
  a herd of 10^5 nodes.
- *Rebuild from inventories* (the disaster path: all root devices lost)
  is a parallel reduce over node summaries, never a walk over disks.

**Bootstrap sequence**

1. `platform init` creates the cluster uuid, picks 3 or 5 machines in
   different failure domains for the root group, writes superblocks
   (cluster uuid, device uuid, root-device flag), and hands every machine
   the **anchor** (cluster uuid, root devices and their node addresses,
   metadata server addresses, cluster public key) plus a **join token**
   through the provisioner. The anchor is tiny and nearly immutable.
2. Every node opens its devices from superblocks alone. Nodes holding a
   root device serve root chunks at once; those need no lease.
3. Metadata servers (`md`: a few processes, on storage nodes or elsewhere,
   holding no local state) start with the anchor only. One becomes root
   leader by election among the root nodes, then finds the latest version
   there. If no root chunk exists on any root node, this is a new cluster
   and the leader initializes root state.
4. Nodes register with the root leader (join token exchanged for a node
   key), report their devices, and receive one lease per node plus the
   map. Both are cached on local disk.
5. The root leader creates the system groups (it needs NVMe lanes) and the
   metadata shards, and grants shard leader leases; each leader writes a
   first checkpoint.
6. Services start in order: namespace service, S3 front end, clients.
7. Cold restart of everything is steps 2 and 3 again. The cluster comes
   back from the contents of its disks and nothing else.

**Availability**: the root leader is not in the data path. If it is down,
I/O continues and shard leaders keep serving under their leases (metadata
writes stall only when a lease expires); a new leader is elected in
seconds. **Recovery**: a cold cluster recovers from its disks. Losing all
root devices is the one disaster that needs the rebuild-from-inventories
path; namespace shards survive it as long as one copy of each log and
checkpoint exists.

**What S3 adds** (first service): per-bucket ordered keys so prefix and
delimiter listing is a range scan; strong read-after-write and list
consistency (the single writer per shard gives it); conditional writes
(`If-None-Match: *`, `If-Match`) as compare-and-swap on the manifest record;
multipart upload as parts-as-chunks plus manifest commit (5.4); ETags
computed at the S3 front end, independent of chunk digests; SigV4 and
presigned URLs terminated at the front end, which is itself a client
(mode 1). Tenants map to **namespaced object stores**, each with its own
buckets and policies (encoding, chunk size, durability, tiering, quotas,
keys), so one platform serves many isolated stores.
