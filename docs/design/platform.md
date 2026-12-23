# Platform Design

This document describes the storage platform end to end:

- System overview and object model
- Layering, design principles, and reference lessons
- Node engine design (sections 4.x)
- Durability and speed (sections D1-D7)
- Storage node protocol (sections P1-P11)
- Cluster contracts (sections 5.x)

See [../README.md](../README.md) for the section map.

## The system: how it works

## 1. The system at a glance

One wire format serves one network engine. Flows carry reliable
packets, streams carry ordered units, and both run over one RPC
surface.

```text
          everything is a client            everything is a node
       (thin, map-aware, full; S3,
        block target, other frontends)
                  |                                |
                  v                                v
             one protocol                    one protocol
                  |                                |
            metadata plane                    data plane
            root leader +                     snodes (storage nodes):
            shard leaders                     chunks + devices
            store the map & manifests         store chunks, serve ops
```

The client library talks to two planes:

- **Metadata plane**: root leader (shard zero) and namespace shard
  leaders. They hold the map, roster, tenants, manifests, and leases
  in RAM and recover them from chunks stored on the nodes (5.6).
- **Data plane**: storage nodes (`snode`). They store chunks and serve
  chunk ops. Each node runs one process per host with one reactor
  thread per core, lanes, io_uring rings, and on-disk segments (section 4).

**Core rule**: the metadata plane is never in the per-chunk data path.
A client with a fresh map reads and writes chunks directly on the
data plane.

## 2. The object model

- **Object**: the logical file. Its manifest (an ordered list of
  stripes) lives in the metadata plane. Its bytes live in chunks on
  snodes.
- **Stripe**: one protection group over a contiguous range of an
  object. Each stripe carries its own scheme (for example `r=3` or
  `EC(4,2)`) and its own placement group. Tail stripes can use a
  cheaper scheme so partial runs do not waste full-sized parity.
- **Chunk**: one shard of a stripe and the only unit a node stores and
  serves. Default size is 1 MiB. Chunks are immutable and carry a
  128-bit ID whose high bits select the placement group.

### Why not just "chunks" is the object

A single chunk is too small to protect and place efficiently on its
own. Grouping contiguous chunks into a stripe lets one protection
scheme and one placement entry cover a whole range, while keeping
chunks small enough for nodes to persist uniformly.

## 3. Bootstrap and the map

On startup, a client contacts the root leader:

1. Open one endpoint (any node or shard leader).
2. Fetch the root leader's map snapshot and shard table.
3. Re-fetch on `ESTALE` (epoch moved). Deltas stream over the map-feed
   channel.

The map is a routing hint. Every op is still fenced by epoch at the
node, so a stale map causes a retry rather than a wrong write.

## 4. The write path

1. Create or open the object manifest in the metadata plane (or via an
   entry node in thin mode).
2. For each stripe, send chunks to the group's acting nodes. For EC,
   send `k` data shards and `m` parity shards; for replication, send
   `n` replicas.
3. Each snode validates tenant and epoch, dedups on `(chunk_id, gen)`,
   digests the payload, appends to its lane's batch, commits at its
   persistence domain, and replies with a `{seal}`.
4. Durability is a group property: `W` of `N` acting members must
   commit.
5. Commit the manifest in the metadata plane (chunks first, manifest
   second). Retries are deduplicated.

## 5. The read path

1. Fetch the manifest (chunk IDs, generations, acting nodes) from the
   metadata plane.
2. Send `GET_CHUNK` (or `READ_GROUP` in thin mode) directly to the
   acting nodes.
3. Verify each reply against its digest and assemble the object.

In thin mode, an entry node runs `WRITE_GROUP` or `READ_GROUP` on the
client's behalf.

## 6. Failure and repair

- **Idempotence**: every op carries a request ID and `(chunk_id, gen)`.
  Replays return the recorded reply; duplicates are dropped.
- **Fencing**: every op carries tenant, map epoch, and group epoch.
  Stale epochs are rejected immediately so the client refreshes and
  retries.
- **Reads**: digest mismatch or `EIO` triggers another replica. A slow
  replica triggers a hedged read.
- **Repair**: clients never repair data. Scrub, `VERIFY_CHUNK`, or
  client error reports trigger control-plane repair jobs that read
  surviving shards, decode, and write back lost shards with
  `PULL_CHUNK` or `RUN_JOB`.

## 7. Where the client lives

`px-client` is the single client library surface. It supports three
modes:

- **Thin (mode 1)**: no map. Talks to any entry node, which executes
  the group's protection spec.
- **Map-aware (mode 2)**: caches the map. Queries shard leaders for
  manifests and talks directly to snodes for chunks.
- **Full (mode 3)**: caches manifests under lease and runs fan-out
  directly.

The S3 front end is a mode 1 client. None of the modes put the
metadata plane in the per-chunk data path.

## 8. The roadmap

1. **System design (this document)**: object model, planes, placement,
   durability, failure policy, and client modes.
2. **Client library**: lookup, read/write, stale-epoch retry, replay,
   and hedging. See [../network/client.md](../network/client.md).
3. **Storage node (`snode`)**: chunk store, lanes, device layer,
   index, reactor, and commit protocol.

## 9. What is built

- **`shinkansen`**: wire format, frame codec, streams/units,
  grant/credit/repair, dedup, typed RPC, and client loop/executor.
- **Quint models**: latency class, bulk class, per-peer ladder, and
  flush barrier protocol.
- **`snode`**: chunk store, lanes, reactor, `morze-mdb` metadata
  layer (`blocks/mdb`), and `snode-bench` load generator.

Not built yet: metadata plane (root leader and shard leaders), object
decomposition, and the S3 front end.

## The system: layering, principles, lessons

## 2. Layering and the node's contract

| Layer | Name | Contents |
| --- | --- | --- |
| L4 | Frontends | S3 front end (first), client SDK (modes 1-3), block (NVMe-oF on SPDK), POSIX |
| L3 | Control plane | Root leader (shard zero): cluster map, roster, leases, tenants, repair scheduler, policy |
| L2 | Metadata plane | Metadata shards, namespace service (tenants, object stores, buckets, manifests), leases |
| L1 | Cluster data | Groups, placement, replicate/EC, repair, rebalance, orphan sweep |
| L0 | Node engine | Devices, chunks, Shinkansen frontend, durability, integrity, GC, scrub |

```text
                any S3 client        SDKs, SPDK block target
                   (HTTPS)          (client modes 1, 2, 3)
                      |                        |
                      v                        v
               +--------------+         +--------------+
               | S3 front end |         | px-client    |
               | (mode 1)     |         | (shinkansen) |
               +------+-------+         +------+-------+
                      |                        |
                      +-----------+------------+
                                  |
                                  v
            one protocol: RPC header + stream of 1 MiB units
                                  |
                                  v
                      +------------------------+
                      | shinkansen             |
                      | UDP: kernel / AF_XDP   |
                      | RDMA: RC queue pairs   |
                      +-----------+------------+
                                  |
            +---------------------+---------------------+
            |                     |                     |
      root RPCs             metadata RPCs           data RPCs
            v                     v                     v
    +---------------+     +---------------+     +-------------------+
    | root leader   |     | shard leaders |     | snode (per host)  |
    | shard zero    |     | shards 1..N   |     | reactor per core  |
    | no local disk |     | no local disk |     | lane per device   |
    +---------------+     +-------+-------+     +---------^---------+
                                  |                       |
                                  +-----------------------+
         root state and shard logs are stored as chunks on snodes
```

What L0 guarantees to L1-L4:

- Store and serve **immutable chunks** by 128-bit ID with idempotent
  ops.
- Support **staged (appendable) chunks** with leases for streaming
  writes.
- Report and enforce a **commit point** (persistence domain) per lane.
- Verify **end-to-end digests** on write and per-block checksums on
  read.
- Accept **pre-encoded shards** or **raw data to encode**, treating
  encoding as opaque tags plus lineage.
- Execute **jobs** from the control plane: repair, transcode, drain,
  scrub, and rebalance.
- Enforce **epoch fencing** (map and group epochs) and tenant auth.
- Enumerate inventory by ID range for sweep, repair, and rebalance.
- Stay **self-describing and portable**: any device can be scanned,
  fscked, and adopted by another node.

L0 does not know about buckets, keys, files, volumes, snapshots, or
namespaces. Those live in L2 manifests.

## 3. Design principles

- **P1. The chunk is the atom.** Immutable byte sequence with a
  128-bit ID (high bits select the group), generation, length (default
  max 64 MiB), local checksums, and writer-supplied end-to-end digest.
- **P2. Mutability by indirection.** Overwrite means a new chunk plus
  a manifest swap in L2. Snapshots and clones are metadata-only.
- **P3. Self-describing devices.** Every record carries ID, length,
  checksum, sequence, and flags. Devices can be scanned and recovered
  without external metadata.
- **P4. Durability is a group property.** A chunk is durable when `W`
  members of its group commit across distinct failure domains.
- **P5. Thin data path.** Clients never touch metadata per chunk after
  lookup. Creates commit to L2 once.
- **P6. Epoch fencing everywhere.** Requests carry map and group
  epochs. Stale epochs fail with `EAGAIN{latest}`.
- **P7. Device-sharded thread-per-core.** One shard owns each lane.
  No locks on the I/O path. Cross-shard handoff uses SPSC queues.
- **P8. Everything batched.** Group commit amortizes flushes, commit
  records, and index updates. Small chunks pack into shared blocks.
- **P9. Clients route around; control plane repairs.** Clients retry,
  hedge, and avoid suspect peers. They never edit the map or repair
  data.

## 6. Lessons from the reference systems

| System | Key Lesson Taken | Key Difference | Where |
| --- | --- | --- | --- |
| GFS (2003) | Chunk as the atom; leased location cache; primary per chunk | No single master; sharded metadata | P1, 5.6 |
| Colossus | Metadata off the data path; self-hosted metadata logs | Fixed small root group for election | 5.6 |
| Ceph (RADOS / BlueStore / RGW) | Pure-function placement (CRUSH); acting exceptions (`pg_temp`); thick client; S3 first | Root state as shard zero on nodes; log-structured devices without per-OSD RocksDB; immutable EC shards | 5.1, 4.2, 5.6 |
| WekaFS | Pluggable transports behind one interface; tiering as policy | Clients are not cluster members | 4.8, 4.11 |
| VAST Data | Write-once log layout for QLC flash; transform tags | No inline data reduction in v1 | 4.2 |
| Azure Storage | Single leased owner per shard; append-only extents | - | 5.6, 4.2 |
| Haystack / F4 / Tectonic | Append-only volumes; offline replication-to-EC transcoding | - | 5.2, 5.4 |
| DAOS | Own the reactor and transport; end-to-end checksums; persistence domains | - | 4.1, 4.6 |
| GPFS / Lustre / BeeGFS | Token/lease-based caching; single owner per directory | POSIX is a later frontend | 7.x |
| HDFS | Node inventories rebuild state; short-circuit local reads; hedged reads | - | 5.5, 5.6 |
| MinIO / SeaweedFS | S3-only first; fixed erasure sets; bitrot hashes | - | 1b, 5.2 |
| SPDK | NVMe-oF block target with custom bdev | Not our device layer in v1 | 4.11 |

Versus BlueStore specifically:

| BlueStore | This Design |
| --- | --- |
| In-place allocator with collision repair | Append-only segments, bump allocation, GC |
| RocksDB per OSD with foreground compaction | Per-shard `morze-mdb` CoW B+tree + WAL + `O_DIRECT` extents |
| One OSD process per device | One daemon per node; lanes share reactors and NICs |
| Separate `kv_sync` metadata commit | Strict `data_fsync -> meta_sync` group commit |
| Read-modify-write EC on partial writes | Immutable shards; overwrite is new chunks + manifest swap |
| No FTL placement hints | Optional `Fdp` and `Zoned` placement modes |

What we deliberately avoid:

- Single metadata master
- Separate consensus ring with dedicated disks
- Clients as cluster members
- Read-modify-write erasure coding on partial updates
- Hand-rolled block wire protocol (use SPDK NVMe-oF)
- Client-driven data repair
- Inline data reduction in v1
- One daemon process per device

## The node engine

## 4. Node engine design

One daemon process per host stores immutable chunks on log-structured
devices. Transport and client library details live in
[../network/design.md](../network/design.md) and
[../network/client.md](../network/client.md).

```text
endpoints: one per (peer, reactor, op class), on either bearer
    |
    v
+--------------------------------------------------------------+
| reactor: one thread per core; owns io_uring rings and CQs    |
|                                                              |
|   [decode] -> [token & epoch check] -> [idempotency]         |
|                                              |               |
|                     +------------------------+               |
|                     v                        v               |
|            +------------------+     +------------------+     |
|            | lane A           |     | lane B           |     |
|            | owns device 1    |     | owns device 2    |     |
|            | staging buffers  |     |                  |     |
|            | index & GC       |     |                  |     |
|            | group commit     |     |                  |     |
|            +--------+---------+     +--------+---------+     |
+---------------------|------------------------|---------------+
                      v                        v
               +-------------+          +-------------+
               | device 1    |          | device 2    |
               | superblock  |          |             |
               | meta store  |          |             |
               | segments    |          |             |
               +-------------+          +-------------+
```

### 4.1 Reactor model

- One reactor thread per core owns zero or more device lanes,
  endpoints, and background work shares.
- Loop order: poll CQs -> drain cross-shard queues -> run ready tasks
  -> submit io_uring SQEs -> reap CQEs -> timers.
- NVMe lanes can use `IORING_SETUP_IOPOLL`; HDD lanes use
  interrupt-driven rings so idle reactors sleep.
- Each lane has its own io_uring instance with registered buffers and
  fixed files. NVMe passthrough uses `IORING_OP_URING_CMD` on the same
  ring.
- Per-reactor hugepage-backed (or `MADV_HUGEPAGE`) buffer pools are
  registered once with the NIC and refcounted across NIC -> checksum
  -> device write.
- Background work (GC, scrub, destage, jobs) runs under token-bucket
  budgets so it cannot starve foreground I/O.
- Codec work (EC, compression, encryption) runs on a small worker pool
  fed by reactors.

The runtime is a minimal custom executor in `reactor/` built on
`io-uring`, giving full control over ring flags, registered buffers,
`URING_CMD`, and polling.

### 4.2 Device layer and on-disk format

Random in-place writes fragment media and require complex allocators
and separate metadata journals. Devices therefore use append-only
4 KiB-aligned `O_DIRECT` data extents paired with per-shard `morze-mdb`
metadata regions (`blocks/mdb`; zero `redb` in `diskio`). See
[metadata-store-v2.md](metadata-store-v2.md) for the layout:

```text
+-------------+-------------+------------------------+---------------+-----+
| superblock  | superblock  | morze-mdb shard        | data extent   | ... |
| slot A (4K) | slot B (4K) | regions (CoW + WAL)    | pool (4K      |     |
|             |             |                        |  O_DIRECT)    |     |
+-------------+-------------+------------------------+---------------+-----+
```

- **Superblock**: alternating A/B checksummed slots holding format
  version, cluster UUID, device UUID, owner epoch, geometry, feature
  flags, and root-device flag.
- **Metadata store**: `morze-mdb` (`blocks/mdb`) sans-IO CoW B+tree +
  delta WAL per shard holding chunk locations, CRCs, flags, and extent
  state.
- **Data segments**: 4 KiB-aligned `O_DIRECT` extents appended
  sequentially (~1 GiB NVMe, 2-8 GiB HDD, or one zone on zoned
  devices).
- **Commit protocol**: data writes flush before metadata updates
  (`data_fsync -> meta_sync`). Metadata never references unpersisted
  data extents.
- **Crash semantics**: data extents without a committed metadata entry
  are orphans reclaimed on recovery.
- **Placement modes**: `Plain`, `Fdp` (placement IDs per lifetime
  class), and `Zoned` (segment equals zone).
- **Transform tags**: identity in v1, reserved for future compression
  or dedupe without changing the format.
- **Sub-block layout**: aligned checksummed sub-blocks across shards
  support sub-chunk repair and range verification.
- **HDD specifics**: sequential runs of 32-64 MiB, queue depth 32-64,
  FUA or write cache off, and a per-lane destage scheduler.

### 4.3 Index, metadata log, recovery

- Per-lane index maps `chunk_id -> (segment, rel_offset, payload_len,
  gen, seq, payload_crc, flags)`.
- Segment-range scans (`scan_segment`) run in `O(victim)` time for GC
  without scanning the whole index.
- On open, the store reads the A/B superblocks and loads each shard's
  `morze-mdb` manifest and WAL tail directly into the RAM index.
  There is no full-segment payload scan on mount.
- `snode-fsck` validates the superblock, segment table, and index
  entries against disk.

### 4.4 Write path

1. Client delivers payload into a pre-posted slot (RDMA WRITE with
   immediate, or one message) with header: op, flags, tenant, epochs,
   chunk ID, gen, length, end-to-end digest, and optional reply rkey.
2. Reactor validates epoch and tenant token, then dedups on
   `(chunk_id, gen)`.
3. Verify the end-to-end digest while the payload sits in the NIC
   buffer.
4. Append payload bytes to the open segment batch on the owning lane.
5. Commit at the lane's persistence domain (4.6) and reply with
   status and `{seal}`.

```text
client                                node (reactor, lane)
  |                                            |
  | 1. payload + request header                |
  |------------------------------------------->|
  |                                            | 2. token, epoch, dedup
  |                                            | 3. digest & checksums
  |                                            | 4. append to segment
  |                                            | 5. data_fsync -> meta_sync
  | 6. reply {seal}                            |
  |<-------------------------------------------|
```

### 4.5 Read path

1. Client sends `GET_CHUNK` (chunk ID, gen, range, optional reply
   addr/rkey).
2. Index lookup returns `(segment, offset, len)` or `NOT_FOUND`.
3. `io_uring` reads into a registered buffer (`ReadFixed`).
4. Verify per-block checksums.
5. Reply via RDMA WRITE + completion SEND (or streamed UDP units).

```text
client                                node (reactor, lane)
  |                                            |
  | GET_CHUNK {id, gen, range}                 |
  |------------------------------------------->|
  |                                            | index lookup
  |                                            | ReadFixed into pool buffer
  |                                            | verify checksums
  | payload units                              |
  |<-------------------------------------------|
  | reply {len, digest}                        |
  |<-------------------------------------------|
```

### 4.6 Durability modes (persistence domains)

| Mode | Commit Point | Survives | Ack Latency | Needs |
| --- | --- | --- | --- | --- |
| `Media` | Synced on media | Process crash, kernel crash, power loss | ~10-20 us NVMe, ms HDD | PLP NVMe or FUA/flush |
| `Pmem` | Record + commit in pmem | Process crash, kernel crash, power loss | Sub-us to few us | NVDIMM-N or CXL pmem |
| `RebootStable` | Reserved DRAM | Process crash, kexec, warm reset | Sub-us | Cross-domain replication + UPS flush |
| `Volatile` | RAM only | Nothing | - | Testing only |

- Destage from memory domains to media is asynchronous.
- Each lane advertises its persistence domain and oldest unflushed age
  so L1 can compute `W`.
- Default for v1: `Media`.

### 4.7 GC, scrub, destage

- **Segment cleaning**: selects victims by live ratio and age under a
  device bandwidth budget (default <= 10%). Stop allocating at 85-90%
  capacity. Separate small-record and large-record segments.
- **Copy-forward moves**: copy live data to a new segment, sync data,
  then flip metadata atomically via `MoveIfMatches`. Recycle the
  victim with a bumped `gen` after in-flight reads drain.
- **Scrub**: rate-limited sequential CRC check from a persisted
  `scrub_cursor`. Corrupt entries are marked `SCRUB_BAD` and reported
  to L1 for repair.
- **Destage**: sequential oldest-first runs with per-tenant fairness.

Sections 4.8 and 4.11 live in
[../network/design.md](../network/design.md) and
[../network/client.md](../network/client.md).

### 4.9 Node API (v0, all idempotent, all carry tenant + epochs + request id)

| Op | Request | Reply | Note |
| --- | --- | --- | --- |
| `PUT_CHUNK` | `{chunk_id, gen, payload, digest, class}` | `{seal}` | Single chunk write |
| `PUT_SHARD` | `{group, shard_index, payload, encoding}` | `{seal}` | Pre-encoded EC shard |
| `BEGIN_STAGED` | `{lease_ttl, policy}` | `{staged_id, lease}` | Start staged write |
| `APPEND_STAGED` | `{staged_id, offset, payload}` | `{seal, len}` | Idempotent on offset |
| `SEAL_STAGED` | `{staged_id, len, digest}` | `{chunk_id, seal}` | Seal staged chunk |
| `GET_CHUNK` | `{chunk_id, gen, range, reply{addr, rkey}}` | `payload`, `{len, digest}` | Range or whole read |
| `DELETE_CHUNK` | `{chunk_id, gen}` | `{}` | Hint; sweep is authoritative |
| `VERIFY_CHUNK` | `{chunk_id}` | `{ok}` or `{bad ranges}` | Scrub verification |
| `LIST_CHUNKS` | `{id range, cursor}` | `entries` | Sweep, repair, rebalance |
| `PULL_CHUNK` | `{chunk_id, src_node, token, range}` | `{seal}` | Node-to-node repair |
| `WRITE_GROUP` | `{chunk_id, gen, payload}` | `{seal}` | Thin-mode write |
| `READ_GROUP` | `{chunk_id, gen, range}` | `payload` | Thin-mode read |
| `ROOT_BALLOT` | `{term, candidate, last_log_index}` | `{ok}` or `{higher term, log tail}` | Root devices only |
| `RUN_JOB` | `{read set, codec op, write set, priority}` | `progress` | Repair, transcode, drain |

### 4.10 Admin and control interface

The node agent registers the node and devices, holds the watchdog
ownership lease, receives map deltas, and reports capacity, latency,
pending staging bytes, GC state, and device health.

On root devices, it also answers `ROOT_BALLOT` and persists the
highest accepted root term.

Admin ops: adopt/drain lane, scrub, set durability mode, dump index,
force checkpoint, and test-only crash injection controls.

## 8. Across-reboot memory preservation (hardware answer)

Hardware selection for `RebootStable` and `Pmem` tiers is deferred.
Until chosen, v1 runs in `Media` mode while keeping the persistence
domain trait ready for future hardware.

# Part: durability and speed

## D1. The durability contract

1. **Data before commit, always.** Flush record data before persisting
   metadata that references it.
2. **The commit point defines durability.** Data extents not covered
   by committed metadata are orphans.
3. **One commit per batch.** Batching amortizes flush overhead across
   many chunks.
4. **The seal is the node's promise.** `{seal}` means the batch
   covering the chunk is durable on that node.
5. **Durability is a group property.** `W` of `N` members must commit.

## D2. The persistence domains and what they buy

| Mode | Commit Point | Survives | Ack Latency | Needs |
| --- | --- | --- | --- | --- |
| `Media` | On media | Everything | ~10-20 us NVMe, ms HDD | PLP NVMe or FUA/flush |
| `Pmem` | Persistent memory | Everything | Sub-us to few us | NVDIMM-N or CXL pmem |
| `RebootStable` | Reserved DRAM | Process crash, kexec, warm reset | Sub-us | Cross-domain replication + UPS flush |
| `Volatile` | RAM only | Nothing | - | Testing only |

- Default for v1: `Media`.
- Destage from memory domains is asynchronous and bounded by UPS
  hold-up time.
- Each lane owns its own commit protocol and durability decisions.

## D3. The write path: what each step does and why it is fast

1. **Receive**: payload arrives in a pre-posted slot with request
   header.
2. **Validate**: check epoch, token, and dedup `(chunk_id, gen)` on
   the same thread.
3. **Digest**: compute xxh3-128 or BLAKE3-128 in place with no copy.
4. **Append**: stage into the lane's open segment batch.
5. **Commit**: flush data then update metadata (`data_fsync ->
   meta_sync`).
6. **Reply**: return `{seal}`.

## D4. The device layer

Each device holds alternating A/B superblocks, per-shard `morze-mdb`
metadata regions, and 4 KiB-aligned `O_DIRECT` data extents.

- Data flushes before metadata updates commit.
- Uncommitted extents are reclaimed as orphans on recovery.
- Superblocks are portable across nodes once the control plane grants
  a lease. Root devices serve immediately on open.

## D5. The performance mechanics

- Registered hugepage-backed buffer pools avoid copies from NIC to
  disk.
- Group commit amortizes syncs and metadata writes across batches.
- NVMe lanes can use `IORING_SETUP_IOPOLL`; HDD lanes use
  interrupt-driven rings.
- HDDs receive 32-64 MiB sequential bursts at queue depth 32-64.
- Token buckets isolate GC, scrub, destage, and repair from foreground
  I/O.
- Codec work runs on dedicated worker threads off the reactor loop.

## D5.1. How the fast and the durable interact

Memory work and disk work both operate in batches. Larger batches
reduce sync overhead per chunk but increase batch wait latency. The
persistence domain (`Media`, `Pmem`, `RebootStable`) shifts that
tradeoff without changing the batching engine.

## D6. The seal, the reply and replay

- Each chunk write returns one `{seal}`.
- Replaying a committed op returns the same seal via `(chunk_id, gen)`
  dedup.
- A node must never reply before its durability barrier completes in
  durable mode.

## D6.1. The durability classes: who pays for what

- **Strict (default)**: caller waits for `W` of `N` seals.
- **Relaxed**: caller accepts 1 durable copy and relies on background
  repair to restore full `W`.
- **Memory-domain**: chunks live in pmem or UPS-backed reserved DRAM.

## D7. Recovery

- Mount reads the superblock and loads the `morze-mdb` metadata shards.
- Uncommitted data extents are ignored as orphans.
- Replayed ops return the recorded seal or commit anew if lost before
  the barrier.

# Part: the storage node protocol

## P1. What the snode is

The snode is the data-plane server. It stores immutable chunks, serves
reads and writes, runs thin-mode group ops (`WRITE_GROUP`,
`READ_GROUP`), serves repair pulls (`PULL_CHUNK`, `RUN_JOB`), answers
admin ops, and handles `ROOT_BALLOT` on root devices.

It does not parse S3 objects, serve cluster metadata, own client
routing, or decide cluster readiness.

## P2. The two planes

- **Metadata plane**: root leader and shard leaders. Hold shard zero
  and namespace shards in RAM. Store logs and checkpoints as chunks on
  snodes.
- **Data plane**: snodes. Hold chunks and device ownership leases
  only.

Clients query metadata to learn placement, then talk straight to the
data plane.

## P3. The wire shape

All ops use the single `shinkansen` wire format:

| Op Class | Payload Shape | Traffic Class |
| --- | --- | --- |
| Control, admin, delete, verify, list | Small headers + status | `lat` |
| Single chunk/range read or write | Header + one or few units | `blk` |
| Large streaming op or staged write | Unit stream under credits | `blk` |
| Repair (`PULL_CHUNK`, `RUN_JOB`) | Unit stream or staged send | `blk` |
| Metadata RPCs | Small replies; streamed map deltas | `lat` / `blk` |

Every op carries tenant, map epoch, group epoch (when applicable),
request ID, and deadline.

## P4. Chunk identity and the op surface

Chunks are immutable and identified by a 128-bit ID (high bits select
the group). See section 4.9 for the full op table (`PUT_CHUNK`,
`PUT_SHARD`, `BEGIN_STAGED`, `APPEND_STAGED`, `SEAL_STAGED`,
`GET_CHUNK`, `DELETE_CHUNK`, `VERIFY_CHUNK`, `LIST_CHUNKS`,
`PULL_CHUNK`, `WRITE_GROUP`, `READ_GROUP`, `ROOT_BALLOT`, `RUN_JOB`).

- There is no overwrite op. Writers bump `gen`; lower `gen` is refused
  as stale.
- `DELETE_CHUNK` is a hint; orphan sweep is authoritative.
- Staged writes handle payloads larger than one stream window and are
  idempotent on offset.

## P5. The access path, bottom up

### A. The lookup in the client library

- **Thin (mode 1)**: no map cache. Queries any metadata server per
  call.
- **Map-aware (mode 2)**: holds the map. Queries the owning shard
  leader for the manifest.
- **Full (mode 3)**: caches manifests under lease. Cache hits need no
  metadata RPC.

### B. The metadata server: what it answers and when

- Lookup returns chunk IDs, generations, placement hints or acting
  nodes, and manifest epoch.
- Replies older than the client's known map epoch are treated as stale
  and never trusted.
- Bootstrap fetches the root leader's map snapshot and shard table.

### C. The operations: from the manifest to the chunks

- **Read**: send `GET_CHUNK` (or `READ_GROUP` in thin mode), verify
  digest, and assemble ranges.
- **Write**: send `PUT_CHUNK` / staged writes (or `WRITE_GROUP`), then
  commit the manifest in metadata. Chunks always precede manifest.

### D. Failure and recovery

| Condition | Action |
| --- | --- |
| `ESTALE{latest}` | Refresh map/manifest and retry immediately |
| Gen mismatch / `ENOTFOUND` | Re-lookup once and retry once |
| Digest mismatch / `EIO` | Read another replica and report the bad one |
| Deadline exceeded | Hedge reads to another replica; retry writes inside acting set |

### The thin path and the full path

Thin mode pays for a server-side group job per op. Map-aware and full
modes send chunk ops directly to acting snodes.

## P6. Idempotence, dedup and replay

Every op is idempotent via request ID and `(chunk_id, gen)`. Replays
return the recorded reply. Streaming ops keep a capped 16-byte digest
dedup table per unit. Requests without a deadline are dropped.

## P7. Repair and recovery

The control plane drives all repair:

1. Detect via scrub, `VERIFY_CHUNK`, or client digest report.
2. Issue `PULL_CHUNK` or `RUN_JOB` under token-bucket limits.
3. Re-record the manifest after repair completes.

## P8. Stripes, placement and the write path

### P8.1. Object -> stripe -> chunk

- **Object**: manifest listing ordered stripes.
- **Stripe**: one protection group and placement unit with its own
  scheme and generation pair.
- **Chunk**: one shard of a stripe (1 MiB default).

### P8.2. Placement: chunk -> group -> acting set -> node

1. Writer splits the object into stripes and assigns each stripe a
   group.
2. Chunks within one stripe share that group's high ID bits.
3. Large objects rotate across groups so no single node becomes hot.
4. Pure function `(map_epoch, group)` gives desired placement; map
   exceptions override it for acting placement.

### P8.3. Tail packing

Partial tail stripes may use a cheaper scheme (for example `r=2` or
`r=3` replication) instead of full EC parity. The manifest records each
stripe's scheme.

### P8.4. The write path: from the acting set to the seal

Each chunk follows the write path in section 4.4. Durability holds
once `W` of `N` acting nodes reply with seals.

### P8.5. What the snode does not know

Snodes do not know stripes, objects, manifests, or scheme selection.
They store and serve individual chunks using the header class.

### P8.6. The map at scale

- Target 100-1000 groups per node.
- Map size is `O(nodes)`, not `O(groups)`. Desired placement is
  computed on demand.
- Map stores only topology, epochs, and active exceptions.
- Clients cache only the topology slice and exceptions they need.
- Relays distribute deltas per failure domain with gossip inside each
  domain.

## P9. Admin and root state

Root devices carry `ROOT_BALLOT` and persist the highest root term.
Admin ops use the same codec with an admin flag, token, and epoch.

## P10. The logical address: snode://

```text
snode://{name}/{namespace}/{placement_group?}/{identifier?}
```

- `{name}`: snode routing hint (not authoritative).
- `{namespace}`: tenant namespace (required).
- `{placement_group?}`: group ID when the client holds the map.
- `{identifier?}`: chunk ID or manifest ID.

### How it is used

- With a map: address the acting snode directly
  (`snode://a-1001/ns-14/g-42/c-8f2a`).
- Without a map: resolve via metadata first, then address directly.
- Every op remains fenced by tenant, map epoch, and request ID.

## P11. Non-goals

- No object semantics, buckets, multipart, or listings on snodes.
- No EC policy selection on snodes beyond thin-mode execution.
- No map service embedded on snodes.
- No time-based loss detection inside the snode repair path.

# Part: the cluster contracts

## 5. Cluster contracts that shape the node API

### 5.1 Placement map ("optimize the map")

- Desired placement is a pure, deterministic function of
  `(map_epoch, group)` respecting weights and failure domains.
- Acting placement stores only exceptions (migrations, temporary sets)
  on top of desired placement. Map size stays `O(nodes)`.
- Groups hash from chunk IDs, sized at 100-1000 groups per node.
- Snapshots are rare; signed incremental deltas flow through domain
  relays and gossip.

### 5.2 Protection schemes and transcoding

- `ProtectionSpec` is a tree: `Replicate{n, domains}`,
  `EC{k, m, stripe_unit, code}`, and `Compose{...}`.
- Codec engine runs generic linear codes over GF(256) with local
  repair sets, accelerated by GFNI/AVX2.
- Sub-chunk repair hooks in v1:
  - Range reads (`GET_CHUNK {range}`)
  - Idempotent range writes (`APPEND_STAGED {offset, payload}`)
  - Self-describing shards with aligned sub-blocks
  - Per-sub-block checksums
  - Range-scoped jobs (`RUN_JOB`)
  - Shard digests verified on `SEAL_STAGED`
- Repair, transcoding, and rebalancing are all jobs:
  `{read set, codec op, write set, priority}`.
- Never place rebuilt or transcoded shards in a failure domain whose
  loss breaks recoverability.

```text
   chunk id (128 bits)          map epoch
           |                       |
           +-----------+-----------+
                       v
        hash of id -> group -> acting set
                       |
       +---------------+---------------+---------------+
       v               v               v               v
  +---------+     +---------+     +---------+     +---------+
  | node A  |     | node B  |     | node C  |     | node N  |
  | rack 1  |     | rack 2  |     | rack 3  |     |         |
  | commit  |     | commit  |     |  slow   |     |         |
  +----+----+     +----+----+     +---------+     +---------+
       |               |
       +-------+-------+
               v
       W of N commits -> durable write ack
       R = N - W + 1  -> read overlaps every quorum
```

### 5.3 Risk-scored repair (control plane)

- Score groups by `P(losing remaining redundancy during repair) * weight`.
- Account for redundancy margin, degraded domains, device SMART
  telemetry, repair time, SLA weight, and aging.
- Nodes pull jobs so they can throttle under per-node and per-device
  budgets.
- Client suspicion reports raise hazard scores and trigger heartbeats.
  They never evict a node on their own.

### 5.4 Chunked object creation

- **Parts as chunks**: multipart uploads store immutable chunks listed
  in the manifest.
- **Staged chunks**: `BEGIN_STAGED -> APPEND -> SEAL` rolls into
  ordered sealed chunks for streaming writes.
- Visibility flips atomically at L2 commit (`CompleteUpload`).

### 5.5 Orphan sweep

L2 is authoritative for liveness; node deletes are hints. Per group,
L2 compares live IDs against node inventory and deletes extras after
a grace window exceeding max create-commit latency.

### 5.6 Metadata: where it lives and how it bootstraps

```text
node-local index                    cluster metadata (stored on nodes)
+-----------------------+           +----------------------------------+
| per device, backed by |           | shard zero (root state)          |
| superblock + mdb      |           |   roster, leases, map, tenants,  |
| metadata store        |           |   shard table, policies          |
|                       |           |   root group: 3 or 5 nodes       |
| opens from superblock |           |                                  |
| + lease               |           | shards 1..N (namespaces)         |
+-----------------------+           |   system groups: x3, NVMe lanes  |
                                    |                                  |
root devices also store             | both use log + checkpoint chunks |
highest accepted root term          +----------------+-----------------+
                                                     |
                                      one writer per shard: its leader
                                                     |
                             +-----------------------+-----------------------+
                             v                                               v
                 +-------------------------+                     +-------------------------+
                 | metadata servers (md)   |                     | root leader             |
                 | hold shard state in RAM |                     | elected by root nodes   |
                 | write state as chunks   |                     | grants shard leases     |
                 +-------------------------+                     +-------------------------+
```

**Bootstrap rule**: no component needs data from inside the storage it
opens in order to open it. Nodes open devices from superblocks alone;
metadata servers hold no local disk state.

**How a shard stores state on chunks**:

- **Log**: appends go to staged chunks via idempotent `APPEND_STAGED`
  carrying LSN ranges. Seal confirms durability.
- **Checkpoints**: periodic snapshots serialize memory state into
  checkpoint chunks tagged with an LSN. Older log chunks are deleted.
- **Derived IDs**: `(cluster_uuid, shard, kind, index)` allows
  discovery by range listing.
- **Recovery**: new leader lists checkpoint and log IDs on its three
  nodes, loads the newest checkpoint, and replays trailing log chunks.
- **Fencing**: shard leaders hold time-bounded leases with epochs.
  Stale appends are rejected.

**Root state (shard zero)**:

- Stored on a fixed root group of 3 or 5 nodes in distinct failure
  domains.
- Leader is elected via `ROOT_BALLOT` majority, pre-vote, monotonic
  term, and longest-log check.
- A new leader writes a no-op entry to commit all prior majority
  entries.

**Scale properties (10^5 nodes, ~10^6 disks)**:

- Root group remains 3 or 5 nodes.
- State scales `O(nodes)`, not `O(disks)`.
- Map scales `O(nodes)`, not `O(groups)`.
- Monitor shards aggregate health exceptions upward.
- Relays and gossip distribute map deltas per failure domain.
- Inventory summaries avoid full-disk scans during routine sweeps.
- Cold restarts admit node joins in jittered waves.

**Bootstrap sequence**:

1. `platform init` creates cluster UUID, formats root superblocks, and
   distributes the tiny anchor plus join tokens.
2. Nodes open devices from superblocks; root devices serve root chunks
   immediately.
3. Metadata servers start from the anchor and elect a root leader.
4. Nodes register, receive leases, and cache the map.
5. Root leader creates system groups, metadata shards, and grants
   shard leases.
6. Namespace service, S3 front end, and clients start.

**S3 service properties**: ordered per-bucket keys, strong
read-after-write consistency, conditional writes (`If-None-Match: *`,
`If-Match`) via CAS, multipart upload via parts-as-chunks, ETags at
the front end, and SigV4 termination at the front end. Tenants map to
isolated namespaced object stores.
