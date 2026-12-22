# Durable Acknowledgements: The Acked = Durable Tier

Acknowledging a PUT at staging time maximizes throughput, but a kernel
crash or power loss can drop unsynced writes that the client already
considers committed. The durable tier fixes that gap by delaying OK
replies until both data and metadata reach stable storage.

## 1. Flush Modes Today

A PUT handler stages the operation through `FsBackend::submit_put`,
parks a reply builder on the returned `Submit::Ticket`, and completes
the wire reply via `Session::complete_by_key` when the ticket fires.

When the ticket fires depends on `FlushPolicy`:

| Mode | OK Reply Sent | Survives Process Crash | Survives Kernel Crash / Power Loss |
| --- | --- | --- | --- |
| `Delayed { max_ms }` (default) | After staging | Yes, once the batch write completes | No (unsynced window up to `--delayed-sync-ms`, default 50 ms, or 256 MiB) |
| `None` (`--device-flush none`) | After staging | No barrier (unsafe) | No (benchmarking and ephemeral use only) |
| `Durable { commit_ms }` | After group-commit `data_fsync -> meta_sync` | Yes | Yes |
| `Fsync` | After per-batch `data_fsync -> meta_sync` | Yes | Yes |

Under `Delayed`:

- Batches close at 512 puts, 64 MiB, or after 1 ms idle.
- Syncs coalesce until 256 MiB or 50 ms have passed since the last
  sync.
- One coalesced sync is in flight at a time.
- A write error after a stage-time ack is only logged to stderr.

All modes enforce strict `data_fsync -> meta_sync` ordering so metadata
never points to unpersisted data extents. See
[../blocks/mdb.md](../blocks/mdb.md) section 3, `models/mdb.qnt`, and
`models/snode/extent_store.qnt`.

## 2. The Acked = Durable Contract

In durable mode, a PUT's OK reply is sent only after both the data
extents and the metadata update covering it are synced to stable
storage.

- **Acknowledged PUT**: survives process crash, kernel crash, and
  power loss on any device where `fdatasync` guarantees persistence.
- **Unacknowledged PUT**: may be present or absent after a crash.
  Recovery reclaims uncommitted data extents as orphans.
- **Monotone ordering per lane**: if PUT B is acknowledged on a lane,
  every PUT acknowledged earlier on that lane is also durable.
- **Server-wide promise**: durability is configured by server mode
  rather than a per-request wire header flag.

This is single-node seal semantics without multi-node W-of-N
replication.

## 3. Group Commit with Parked Acks

The durable tier runs entirely on the owning lane thread with no extra
threads or cross-thread wakes:

- **Close triggers**: a durable batch closes at `DURABLE_BATCH_CAP = 512`
  awaiting-sync ops, the `DEFAULT_STAGING_BUF_BYTES = 2 MiB` staging buffer,
  or the load-active commit timer (`--durable-commit-ms`, default 2 ms);
  delayed-policy syncs coalesce at `SYNC_BYTES = 256 MiB`.
- **One in-flight sync per lane**: while one batch is syncing, later
  batches wait and coalesce into the next sync. One `fdatasync` on the
  data file covers all prior writes.
- **Parked waiters**: put tickets ride inside `WriteBatch.tickets` and
  fire `Ok` only after the covering `data_fsync -> meta_sync`
  completes.
- **Pipelining**: new PUTs continue staging into a fresh buffer while
  earlier batches write or sync (up to 16 in-flight batches).
- **Failure path**: a failed write or sync fails every ticket in that
  batch. The client receives `0x0002 put failed` and may retry safely
  through the idempotency/dedup layer. A failed sync never silently
  retries while client acks wait.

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

## 4. Wire and API

Two options exist:

- **Server-wide mode (current)**: `--device-flush durable` and
  `--durable-commit-ms <ms>` (default `2`) on `snode`. The ready line
  and benchmark baselines record `flush: durable`. Zero wire format
  change.
- **Per-request class (future)**: a durability flag bit in the RPC
  request header so mixed workloads can share one lane.

Use server-wide mode until a workload requires mixed durability
classes on the same lane.

## 5. Cost Model

With commit timer `N` ms and mean sync latency `S` ms:

- **Added latency per PUT**: roughly `N/2 + S` plus write completion.
  With `N = 2` ms and `S = 1` ms, mean latency is about 2.5 ms.
- **Throughput ceiling**: `batches/s * batch_size`. At 1 ms sync time
  and 2 MiB staging batches, one sync at a time sustains ~2 GB/s.
- **Bulk loads**: the 256 MiB `SYNC_BYTES` trigger keeps batches large and sync
  overhead low.
- **Why start at `N = 2` ms**: below one sync latency (`~1` ms), a
  timer only fragments batches into slivers. Setting `N = 2` ms gives
  roughly two sync latencies of slack.

`--durable-commit-ms` is tunable so benchmarks can sweep it on each
target device.

## 6. Crash Tests

Tests verify durability up to the `fdatasync` boundary:

- **Process-kill test (`snode/tests/durable_acks.rs`)**: sends PUTs
  under `--device-flush durable`, kills the server with `SIGKILL`
  mid-run, reopens read-only, and asserts every acknowledged PUT is
  present verbatim. Unacknowledged PUTs may be present or absent.
- **Fault-injection tests (`blocks/mdb/tests/torture.rs`,
  `diskio/tests/extent_torture.rs`)**: cover `DropAllUnsynced`,
  `PartialFlush`, `TornSector`, `EIO`, and paired data/meta crash
  prefixes.
- **Sync-failure test**: inject a sync SQE failure and assert every
  ticket in the batch receives `Err` without any premature `Ok`.

## 7. Implementation Checklist

1. **CLI and ready line**: `--device-flush durable`,
   `--durable-commit-ms` (default 2), and `FLUSH=durable` in
   `scripts/integration.sh`.
2. **Flush engine**: `FlushPolicy::Durable` with parked tickets,
   load-active timer, single in-flight sync, and batch-wide failure.
3. **Benchmark profile**: `block-64k-put-durable` recording
   `flush: durable`.
4. **Crash tests**: `SIGKILL` durability test plus sync-failure unit
   test.
5. **Measurement**: compare `durable` against `delayed` and `none`
   for ops/s, p50/p99 latency, sync count, and total sync time.
6. **Default policy decision**: evaluate whether `durable` should
   become the default after full benchmark data is collected.

## 8. Risks and Open Questions

- **Sync latency variance**: depends on device type and filesystem
  (file-backed XFS images include log-force overhead).
- **Backpressure depth**: bounded by `DEFAULT_STAGING_BUF_BYTES` (2 MiB) and
  `SYNC_BYTES` (256 MiB). Slow syncs surface as backpressure or latency spikes,
  never corruption.
- **Sliver cost**: closing batches on a timer under light load can
  increase write count. Measure before lowering `--durable-commit-ms`.
- **Device write cache**: the durability guarantee assumes a device
  where `fdatasync` flushes to stable media (PLP NVMe or write cache
  disabled).
- **Seal exposure**: exposing the commit sequence number in replies is
  deferred until W-of-N replication consumes it.
- **Per-request durability class**: deferred until a caller needs
  mixed classes on one lane.
