# `blocks/log` Design

Durable, replicated append-only log built on `cnode` pool placement and `snode`
segmented pool objects. Provides a single-writer epoch-fenced log with instant
quorum seal takeover, degraded-quorum segment rollover, manifest-first trimming,
and direct tail range reads.

For client-side usage and deciding between Layer 1, Layer 2, and `AppendHandle`,
see [../guides/lfs-client.md](../guides/lfs-client.md).

## 1. Layered Architecture

`blocks/log` is split into three strict layers so low-level dataplane callers
pay zero async runtime or locking overhead while higher-level services get a
convenient manifest-backed API.

| Layer | Responsibility | Runtime / Dependencies | Primary Consumers |
| --- | --- | --- | --- |
| Layer 0 (sans-IO core) | Record framing, CRC32 validation, epoch/LSN state machine, segment rollover policy, manifest transition rules, trim eligibility, recovery merge logic | Zero threads, zero locks, zero Tokio, zero I/O | Shared by Layers 1 and 2, unit tests, deterministic simulation |
| Layer 1 (direct adapter) | Direct `cnode` + `snode` RPC driver using `OP_POOL_SEAL`, append, `OP_POOL_GET_RANGE`, and delete ops | Stackful fibers or reactor-driven callbacks; no Tokio | `lfsnode` shard WAL (`fs/wal_manifests/{shard_id}`), NVMe-DPU offload paths, low-latency engines |
| Layer 2 (LFS manifest adapter) | `client/fs::LfsManifestStore` (`client/fs/src/log_adapter.rs`): persists JSON log manifests as files on `lfsnode` (temp + `rename`) with `lock_file` fencing, while data segments still flow directly to `snode` | `client/fs` handle; no `lfsnode` RPCs per append/read | S3 ingress bundling, embedded DBs, KV/LSM WALs |

Layer 0 consumes explicit completion events and emits explicit intent structs
(`AppendIntent`, `SealIntent`, `RolloverIntent`, `ManifestCommitIntent`,
`DeleteSegmentIntent`, `RepairHintIntent`). Neither `Mutex` nor cross-thread
atomics live in the Layer 0 hot path.

## 2. Wire Framing

Every record appended to a log segment uses a fixed 28-byte little-endian header
followed by the raw payload bytes:

```text
+---------------+---------------+---------------+---------------+---------------+---------------+
| magic: MZLG   | len: u32 LE   | crc32: u32 LE | epoch: u64 LE | lsn: u64 LE   | payload       |
| (4 bytes)     | (4 bytes)     | (4 bytes)     | (8 bytes)     | (8 bytes)     | (`len` bytes) |
+---------------+---------------+---------------+---------------+---------------+---------------+
```

- `magic`: ASCII bytes `0x4D, 0x5A, 0x4C, 0x47` (`MZLG`).
- `len`: byte length of `payload` only (excludes the 28-byte header).
- `crc32`: IEEE CRC32 over `[epoch][lsn][payload]` (and optionally verified against
  `len` bounds before decoding).
- `epoch`: strictly monotonic writer epoch assigned during takeover.
- `lsn`: strictly monotonic log sequence number within the log stream.

Readers stop scanning a segment at the first invalid magic, truncated frame,
CRC mismatch, or non-monotonic LSN. During recovery across a quorum of replicas,
the highest valid record sequence matching the sealed epoch rules wins.

## 3. Quorum Seal Fencing (`OP_POOL_SEAL`)

Waiting for a lease TTL to expire before takeover adds seconds of write
unavailability and risks split-brain if a stalled writer wakes up early.
`blocks/log` fences stale writers immediately using `OP_POOL_SEAL`:

1. A new writer obtains the next strictly higher `epoch` from `cnode` (or the
   manifest leader state) and broadcasts `OP_POOL_SEAL(segment_id, epoch)` to
   the segment's placement group (`N=3`).
2. Once a quorum (`W=2` of `N=3`) acknowledges `OP_POOL_SEAL`, the segment is
   durably sealed at `epoch`.
3. Any replica that has sealed a segment rejects subsequent appends from a stale
   writer with `CODE_SEALED` immediately, without waiting for lease TTL expiry.
4. The new writer recovers the committed prefix from the sealing quorum,
   advances `next_lsn`, and opens a new active segment at the new `epoch`.

This guarantees `SingleEpochWriter` and `ZombieFencedBySeal`: once a takeover
seals a segment at `new_epoch > old_epoch`, no append from `old_epoch` can be
accepted by a quorum.

## 4. Degraded `W=2` Segment Rollover and `rnode` Repair Hints

When a placement group has `N=3` replicas and one replica is unavailable, writes
still commit at quorum `W=2`. However, keeping the active writer pinned to a
degraded segment indefinitely increases tail-risk on a second failure.

On detecting a degraded write (only `W=2` of `N=3` replicas acknowledged):

1. The writer finishes the current append if quorum `W=2` succeeded.
2. Layer 0 emits a `RolloverIntent` to close/seal the degraded segment and
   allocate a fresh active segment on a healthy placement set.
3. Layer 1/2 records a repair hint for `rnode` referencing the degraded segment
   so `rnode` can restore full `N=3` durability asynchronously without blocking
   the foreground write path.

## 5. Manifest-First GC (`trim_before`)

Segment deletion must never remove a segment that still contains live LSNs or
could be needed after a crash. `trim_before(lsn)` enforces a strict two-phase
manifest-first ordering:

1. Compute the set of sealed segments whose `max_lsn < trim_before`.
2. Commit and durably persist the updated manifest with the new `trim_before`
   watermark and with those segments removed from the live segment table.
3. Only **after** the manifest commit is durable may the adapter issue segment
   delete RPCs to `snode`.

If a crash occurs between steps 2 and 3, the orphaned segments are harmless and
can be reclaimed by background GC on recovery. A crash before step 2 leaves both
the old manifest and the segment data intact.

## 6. Direct Tail Reads (`OP_POOL_GET_RANGE`)

Tailers and recovery readers do not need to fetch an entire segment object to
read recent records. Layer 1 issues `OP_POOL_GET_RANGE(segment_id, offset, len)`
directly to `snode` to pull only the bytes from the last known offset to the
current tail, validating each `MZLG` frame header and CRC32 inline.

## 7. Formal Model

The state machine and safety invariants are modeled in
[../../models/blocks/log.qnt](../../models/blocks/log.qnt) and verified via
`bash scripts/quint.sh`.
