# Durable Acknowledgements: The Acked = Durable Tier

Acknowledging a `PUT` at staging time maximizes throughput, but a kernel
crash or power loss can lose unsynced writes that the client already treats
as committed. The durable tier delays `OK` replies until both data extents
and the covering metadata update reach stable storage.

## Description

### Flush Modes

A `PUT` handler stages the operation through `FsBackend::submit_put`, parks
a reply builder on the returned `Submit::Ticket`, and completes the wire
reply via `Session::complete_by_key` when the ticket fires. The timing of
ticket completion depends on `FlushPolicy`:

| Mode | OK Reply Sent | Survives Process Crash | Survives Kernel Crash / Power Loss |
| --- | --- | --- | --- |
| `Delayed { max_ms }` (default) | After staging | Yes, once the batch write completes | No (unsynced window up to `--delayed-sync-ms`, default 50 ms, or 256 MiB) |
| `None` (`--device-flush none`) | After staging | No barrier (unsafe) | No (benchmarking and ephemeral use only) |
| `Durable { commit_ms }` | After group-commit `data_fsync -> meta_sync` | Yes | Yes |
| `Fsync` | After per-batch `data_fsync -> meta_sync` | Yes | Yes |

Under `Delayed`, batches close at 512 puts, 64 MiB, or after 1 ms idle.
Syncs coalesce until 256 MiB or 50 ms have elapsed since the previous sync,
with one coalesced sync in flight at a time. A write error occurring after a
stage-time acknowledgement is logged to standard error only.

All modes enforce strict `data_fsync -> meta_sync` ordering so that
metadata never points to unpersisted data extents. See
[../blocks/mdb.md](../blocks/mdb.md), `models/mdb.qnt`, and
`models/snode/extent_store.qnt`.

### The Acked = Durable Contract

In durable mode, an `OK` reply for a `PUT` is sent only after both the data
extents and the metadata update covering it are synced to stable storage:

- **Acknowledged `PUT`:** Survives process crash, kernel crash, and power
  loss on any device where `fdatasync` guarantees persistence.
- **Unacknowledged `PUT`:** May be present or absent after a crash. Recovery
  reclaims uncommitted data extents as orphans.
- **Monotone ordering per lane:** If `PUT` B is acknowledged on a lane,
  every `PUT` acknowledged earlier on that lane is also durable.
- **Server-wide policy:** Durability is selected by server configuration
  rather than by a per-request wire header flag.

This contract provides single-node seal semantics without multi-node W-of-N
replication.

### Group Commit with Parked Acks

The durable tier runs on the owning lane thread with no extra threads or
cross-thread wakeups:

- **Close triggers:** A durable batch closes at `DURABLE_BATCH_CAP = 512`
  awaiting-sync operations, the `DEFAULT_STAGING_BUF_BYTES = 2 MiB` staging
  buffer, or the load-active commit timer (`--durable-commit-ms`, default
  2 ms). Delayed-policy syncs coalesce at `SYNC_BYTES = 256 MiB`.
- **One in-flight sync per lane:** While one batch is syncing, later batches
  wait and coalesce into the next sync. A single `fdatasync` on the data
  file covers all prior writes.
- **Parked waiters:** `PUT` tickets reside inside `WriteBatch.tickets` and
  fire `Ok` only after the covering `data_fsync -> meta_sync` completes.
- **Pipelining:** New `PUT` requests continue staging into a fresh buffer
  while earlier batches write or sync (up to 16 in-flight batches).
- **Failure path:** A failed write or sync fails every ticket in that batch.
  The client receives `0x0002 put failed` and may retry through the
  idempotency and deduplication layer. A failed sync never silently retries
  while client acknowledgements remain parked.

```mermaid
sequenceDiagram
    participant C as Client
    participant L as Lane (WriteBatch)
    participant D as Data fd (O_DIRECT)
    participant M as morze-mdb (WAL/CoW)

    C->>L: PUT request
    L->>L: stage payload + park Submit::Ticket
    Note over L: Batch closes on DURABLE_BATCH_CAP (512), 2 MiB staging buffer, or commit timer
    L->>D: write extents (4 KiB-aligned)
    D-->>L: write CQEs complete
    L->>D: fdatasync (data_fsync)
    D-->>L: data durable on stable media
    Note over L,M: Strict barrier: meta never persists before data
    L->>M: commit_batch + sync (meta_sync)
    alt data_fsync and meta_sync succeed
        M-->>L: metadata durable
        L->>C: OK reply (fire parked tickets)
    else any write or sync fails
        L->>C: 0x0002 put failed (fail all batch tickets)
    end
```

### Wire and API

Server-wide mode is configured with `--device-flush durable` and
`--durable-commit-ms <ms>` (default `2`) on `snode`. The ready line and
benchmark baselines record `flush: durable`, with no wire format change. A
per-request durability flag bit in the RPC request header is not currently
implemented; workloads sharing a lane use the server-wide policy.

### Cost Model

With commit timer `N` ms and mean sync latency `S` ms:

- **Added latency per `PUT`:** Approximately `N/2 + S` plus write
  completion. At `N = 2` ms and `S = 1` ms, mean latency is roughly 2.5 ms.
- **Throughput ceiling:** `batches/s * batch_size`. At 1 ms sync time and
  2 MiB staging batches, one sync at a time sustains approximately 2 GB/s.
- **Bulk loads:** The 256 MiB `SYNC_BYTES` trigger keeps batches large and
  bounds sync overhead.
- **Default commit timer:** Below one sync latency (approximately 1 ms), a
  timer fragments batches into small writes. The default of `N = 2` ms
  provides roughly two sync latencies of slack.

`--durable-commit-ms` is tunable so that benchmarks can sweep values on each
target device.

### Crash Tests

Tests verify durability up to the `fdatasync` boundary:

- **Process-kill test (`snode/tests/durable_acks.rs`):** Issues `PUT`
  requests under `--device-flush durable`, terminates the server with
  `SIGKILL` mid-run, reopens read-only, and verifies that every acknowledged
  `PUT` is present verbatim. Unacknowledged `PUT`s may be present or absent.
- **Fault-injection tests (`blocks/mdb/tests/torture.rs` and
  `diskio/tests/extent_torture.rs`):** Exercise `DropAllUnsynced`,
  `PartialFlush`, `TornSector`, `EIO`, and paired data/meta crash prefixes.
- **Sync-failure test:** Injects a sync SQE failure and verifies that every
  ticket in the batch receives `Err` without any premature `Ok`.

### Implementation Summary

1. **CLI and ready line:** `--device-flush durable`, `--durable-commit-ms`
   (default `2`), and `FLUSH=durable` in `scripts/integration.sh`.
2. **Flush engine:** `FlushPolicy::Durable` with parked tickets, load-active
   timer, single in-flight sync, and batch-wide failure propagation.
3. **Benchmark profile:** `block-64k-put-durable` recording
   `flush: durable`.
4. **Crash tests:** `SIGKILL` durability test and sync-failure unit test.

## Caveats

- **Sync latency variance:** Depends on device type and filesystem;
  file-backed XFS images include log-force overhead.
- **Backpressure depth:** Bounded by `DEFAULT_STAGING_BUF_BYTES` (2 MiB) and
  `SYNC_BYTES` (256 MiB). Slow syncs surface as backpressure or latency
  spikes rather than corruption.
- **Small-batch cost:** Closing batches on a timer under light load can
  increase write count. Measure before lowering `--durable-commit-ms`.
- **Device write cache:** The durability guarantee assumes a device where
  `fdatasync` flushes to stable media (PLP NVMe or write cache disabled).
- **Seal exposure and per-request class:** Exposing the commit sequence
  number in replies and selecting durability per request are deferred.

## See Also

[reactor.md](reactor.md),
[../blocks/mdb.md](../blocks/mdb.md),
[../guides/hardware.md](../guides/hardware.md)
