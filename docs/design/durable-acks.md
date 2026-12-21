# Durable acknowledgements: the acked = durable tier

Plan for REVIEW.md R11: a PUT's OK reply is sent before its bytes reach
stable storage. This document states what is true today, the contract to
build, the design, its wire/API shape, its cost, and how to prove it.
Ids R11 (this item), D-numbers cite the platform's durability part.

## 1. What is true today

The PUT handler stages the op and returns Pending
(snode/src/lib.rs:580-648): it calls `FsBackend::submit_put`
(snode/src/disk_fs.rs:550), gets back a ticket (`Submit::Ticket`,
snode/src/lib.rs:311-321), parks a reply builder on it
(snode/src/lib.rs:635-648), and the lane turns the ticket's outcome into
the wire reply via `Session::complete_by_key` (snode/src/lib.rs:1307).
So the reply time is exactly the store's ticket time, and the store
decides when a ticket fires by flush policy (diskio/src/store.rs:1765-1777):

- **Delayed (the default)**: the ticket fires `Ok` at STAGE time --
  diskio/src/store.rs:1770-1776, comment "staged = accepted; durability
  lands at the flush/sync points, not at the ack". The default reaches
  the store through `DiskOpts::flush_policy` =
  `FlushPolicy::Delayed` (snode/src/disk_fs.rs:41, snode/src/disk_fs.rs:60;
  the device's own default too, diskio/src/device.rs:125). The OK reply
  therefore precedes even the batch WRITE, let alone any sync.
- **Plp**: same stage-time ack (diskio/src/store.rs:1770-1776), with the
  device's write completion declaring the bytes durable
  (diskio/src/store.rs:1232-1236; snode/src/main.rs:46, "completion ==
  durable"). Honest only on PLP hardware.
- **Fsync**: the ticket is carried into its batch and fires when the
  batch's sync completes (diskio/src/store.rs:1765-1768; states
  `SyncPending`/`Syncing`/`SyncDone`, diskio/src/store.rs:195-211;
  pop fires the tickets, diskio/src/store.rs:1179-1203). This is already
  group commit with acks waiting on the sync -- the mechanism the
  durable tier reuses. It is not the default and has no timer.

The durability machinery under Delayed (diskio/src/store.rs):

- Batches close at 512 puts or 64 MiB (diskio/src/store.rs:77-78), or
  after 1 ms idle at the lane's per-round flush point
  (diskio/src/store.rs:2008-2027, snode/src/lib.rs:1316-1322); staging
  holds at most 4 MiB per batch (diskio/src/store.rs:75). Under load the
  size trigger dominates, so a record can sit unstaged--unbatched only
  briefly, but the batch can sit UNSYNCED much longer:
- The sync is coalesced and deferred until 256 MiB have accumulated or
  50 ms passed since the last sync (`SYNC_BYTES` diskio/src/store.rs:89,
  `SYNC_INTERVAL` diskio/src/store.rs:95, the comment at
  diskio/src/store.rs:87-95, `maybe_submit_sync`
  diskio/src/store.rs:992-1012). One coalesced sync in flight at a time
  (diskio/src/store.rs:226-228, guard at diskio/src/store.rs:996).
- The sync is one io_uring `Fsync` with `DATASYNC` (= fdatasync) on the
  image fd (diskio/src/device.rs:1260-1268); all writes are O_DIRECT
  (diskio/src/device.rs:4, diskio/src/device.rs:51).
- A batch is one aligned write of records + its commit block -- the
  commit block is appended to the same staging buffer, listing every
  record in the batch (diskio/src/store.rs:1024-1100; one commit per
  batch is platform rule D3 step 5, docs/design/platform.md section 4.4
  and the D-part). One write SQE, then one fdatasync covers both.

So, per flush mode, when the OK reply is sent relative to stable storage:

| Mode | OK reply is sent | Survives a process crash | Kernel crash / power loss |
| --- | --- | --- | --- |
| Delayed (default) | after staging, typically before the batch write lands | yes once the batch write completed (page cache holds it); records written but not yet covered by a durable commit block are recovered only if their commit block made it | NOT guaranteed; up to 50 ms or 256 MiB of acked writes can be absent or torn |
| Plp | at staging | yes | yes on PLP hardware only |
| Fsync | after the batch's write + sync completed | yes | yes |

Recovery semantics: `recover` replays the metadata log, then
`scan_segment` applies a record only when a later valid commit block
covers it (diskio/src/store.rs:725-860, diskio/src/store.rs:861-945;
commit CRC covers header + entries since superblock version 4, built at
diskio/src/store.rs:1031-1043, checked at diskio/src/store.rs:904-918).
Records not covered by a commit block are orphans -- exactly the
platform's rule (docs/design/platform.md D7, docs/design/platform.md D4
crash semantics).

What is NOT known without a test:

- Whether this kernel+drive actually loses unsynced O_DIRECT writes on a
  process kill (often it does not -- the page cache survives; the loss
  window is a kernel crash or power loss). The 50 ms contract above is
  the WORST case the code permits, not a measured loss.
- The real fdatasync latency of this device: never measured. The only
  numbers are a code comment's estimate ("each whole-device FLUSH costs
  ~1 ms", diskio/src/store.rs:87-95), per-run `dev_syncs` counts in the
  baselines (docs/perf/baselines/block-64k-put.jsonl line 1: 9 syncs for
  32,768 puts), and the store's `syncs=N(total ms)` stats field
  (diskio/src/store.rs:2176-2196), which nobody has recorded.
- A write error AFTER the ack is only reported on stderr
  (diskio/src/store.rs:1239-1242) -- the client was already told OK and
  keeps no retry obligation.

Platform context: the two-tier design is docs/design/platform.md
section 4.6 (Media vs the memory domains) and D2's table; D6 already
forbids today's Delayed behaviour ("a node that has not yet committed
must not reply", docs/design/platform.md D6), and D1's "data before
commit, always" is satisfied structurally (one buffer, one write, one
sync). R11 asks for the software guarantee without PLP hardware
assumptions.

## 2. The contract to build

**acked = durable**: in the durable tier, a PUT's OK reply is sent only
after an fdatasync that covers its record's bytes AND its commit block
has completed on the device. Stated as a protocol-level promise:

- After a PUT is answered OK, the record survives a process crash, a
  kernel crash, and a power loss, on any device where an fdatasync
  completion makes written bytes stable (write cache off, or PLP). A
  client may build on it: forget the payload, publish a pointer to the
  chunk, move on.
- The ack carries no durability statement today (the request header has
  no durability field: shinkansen/src/rpc/request.rs:33-42, flags only
  echo/reply/idempotent, shinkansen/src/rpc/request.rs:11-14 and
  shinkansen/src/rpc/request.rs:47). The promise is attached to the
  server mode (section 4), not to the reply body.
- A PUT that was NOT answered OK makes no promise: it may be present or
  absent after a crash. Recovery treats uncovered records as orphans
  (section 1), which is exactly this rule (docs/design/platform.md D7).
- Ordering: durability points are monotone per lane. If PUT B is acked,
  every PUT acked before B on the same lane is durable too (both are
  covered by the same or an earlier sync; batches are FIFO,
  diskio/src/store.rs:257-258, pop is head-only,
  diskio/src/store.rs:1179-1203).

This is the platform's "seal" semantics narrowed to one node:
docs/design/platform.md D1 rule 4 ("the batch covering the chunk is
durable") without the W-of-N group part (R12 -- replication is not
built; the seal rides in a later step).

## 3. The design: group commit with parked acks

Build the durable tier INSIDE the store, reusing the Fsync policy's
mechanics with a timer. No new thread, no new ring, no cross-thread
wakes: everything stays on the owning lane thread (one ring per lane,
decision D2 of the review; the device rides that ring,
diskio/src/device.rs:71-77).

- **The flush engine.** A durable batch closes on any of: the size
  trigger (keep 64 MiB, diskio/src/store.rs:78), the staging cap
  (4 MiB, diskio/src/store.rs:75), or a TIMER of N ms since the first
  staged record that has not yet been covered by a submitted sync.
  Today's close paths are the size triggers and a 1 ms IDLE-only window
  (diskio/src/store.rs:2008-2027); the durable tier adds the
  load-active timer. A timer may close a batch while writes are in
  flight -- that is the point (bounded ack delay), and it costs a write
  latency per sliver (the trade diskio/src/store.rs:2011-2016 warns
  about); N is chosen so slivers are rare (section 5).
- **One in-flight sync per lane.** The per-batch Fsync path lets
  multiple `Syncing` batches overlap (diskio/src/store.rs:1125-1137).
  The durable tier adds the Delayed path's rule to it: while any batch
  is `Syncing`, later batches hold at `SyncPending`
  (diskio/src/store.rs:1126) and join the NEXT sync. One fdatasync per
  lane at a time; its completion covers every earlier batch (fdatasync
  on the fd flushes all earlier writes).
- **A batch = everything staged when the sync starts; a sequence
  number per sync.** Each batch already carries `batch_seq` = the last
  staged record's seq in its commit block (diskio/src/store.rs:1031)
  -- that is the per-sync sequence number; the seal of section 2 maps
  to it one-to-one.
- **The waiters.** Under the durable policy, put tickets are carried
  into the batch (`staging_tickets` -> `WriteBatch.tickets`,
  diskio/src/store.rs:1767, diskio/src/store.rs:1092) and fire Ok only
  at pop after `SyncDone` (diskio/src/store.rs:1186-1190, states at
  diskio/src/store.rs:195-211). No new waiter structure: this is the
  Fsync ticket path. The lane-side machinery is likewise existing:
  parked replies live in `register_completion`
  (snode/src/lib.rs:201-213), drained by
  `Session::complete_by_key` on the lane thread
  (snode/src/lib.rs:1307); the TX outbox
  (shinkansen/src/client/session/server/outbox.rs:549) only ever sees a
  reply after completion, so it needs no change.
- **Pipelining stays on.** New PUTs stage into the fresh staging buffer
  while the previous batch is written or syncing -- staging and in-flight
  batches are already separate objects (diskio/src/store.rs:164-198,
  16 in-flight batches capped, diskio/src/store.rs:84), and the handler
  keeps returning Pending (snode/src/lib.rs:629-656). Nothing blocks a
  new PUT except the existing 16-batch backpressure
  (diskio/src/store.rs:1708-1716, `drive_until`
  diskio/src/store.rs:1393).
- **Ordering with the commit record.** The sync must cover data + commit
  block in that order. Structurally free today: records and the commit
  block share ONE buffer, written by ONE SQE (section 1); the kernel
  completes the write before the fdatasync, and fdatasync completion
  orders everything earlier on the fd. This is the platform's D1 rules
  1-3 with a single combined sync (docs/design/platform.md D1) and D4's
  commit protocol (docs/design/platform.md D4). An explicit
  data-write-then-commit-block pair of syncs would double the sync
  count for nothing.
- **The failure path.** A failed write or sync fails EVERY ticket in
  that batch (diskio/src/store.rs:1116-1124 submit refusal,
  diskio/src/store.rs:1243-1252 write completion error,
  diskio/src/store.rs:1282-1290 sync completion error -- all fan out
  Err). The client sees `0x0002 put failed` per PUT
  (snode/src/lib.rs:649-656) and may retry; the dedup/idempotency layer
  handles the replay as today. The batch retries in place
  (`RetryWrite`, diskio/src/store.rs:1119-1123); later batches are not
  reordered around it (FIFO discipline, diskio/src/store.rs:1100-1102).
  Store state: the failed batch's records stay unwritten-to-the-log
  until a retry or the next successful sync covers them; if the process
  dies first they are orphans at recovery -- and no client was told OK,
  which is the whole difference from Delayed, where the same failure
  lands after acks went out (diskio/src/store.rs:1239-1242). A sync
  failure must NOT be retried silently to success while acks wait:
  fire the batch Err, then let the next sync cover the retried bytes.

## 4. Wire and API

Two options:

- **Server-wide mode (recommended first)**: a new value `durable` for
  the existing `--device-flush` flag (snode/src/main.rs:46,
  snode/src/main.rs:148-156), a new ready-line flush label
  (snode/src/main.rs:473-493), and the orchestrator's FLUSH vocabulary
  gains `durable` (scripts/integration.sh:755, scripts/integration.sh:774,
  passed through at scripts/integration.sh:903-911; the baseline line's
  `flush` field follows the ready line, scripts/integration.sh:680-681).
  Zero wire change; the promise is "this whole server acks durably".
- **Per-request durability class**: one more flag bit in the request
  header's flags byte, idempotent-style
  (shinkansen/src/rpc/request.rs:11-14, shinkansen/src/rpc/request.rs:47),
  read by DeferredPut to pick the ack path (stage-time vs sync-time
  ticket). This is the platform's per-op classes
  (docs/design/platform.md D6.1) -- Media-mode bulk loads could opt out
  while small writes pay. Cost: a flag bit, TWO ack paths in one
  handler, and a per-op policy lookup; also the promise stops being
  visible in the ready line.

Recommendation: server-wide mode now, the per-request class later if a
consumer needs both classes on one lane. Rationale: today's deployment
is one server per store and the bench's whole profile model labels a
RUN by its flush mode (scripts/integration.sh:632-681); a server-wide
mode delivers the measurable durable tier in one step, and the flag
costs nothing on the wire. The bench asks for the tier through the
profile (`FLUSH=durable`), not a bench flag; a `--durable` flag on
snode-bench (no such flag exists today, snode/src/bin/snode-bench.rs:142-203)
belongs to the per-request future, where the bench would set the
request bit.

## 5. The cost model

The device's sync rate is UNMEASURED (section 1). The measurement to
take first: the store's own `syncs=N(total ms)` stats field
(diskio/src/store.rs:2176-2196) differenced across a run -- mean
fdatasync latency for free -- plus a one-off microbench
(`submit_sync` + wait, diskio/src/device.rs:1260, a few thousand rounds)
for p50/p99. The ~1 ms comment estimate (diskio/src/store.rs:87-95) is
the prior until then.

Model, with group commit at N ms and mean sync latency S:

- Added latency per PUT: about N/2 (mean wait for the timer) + S (the
  sync) + the write completion it already waits for under Fsync. With
  N = 2 ms and S = 1 ms: ~2.5 ms mean, p99 ~ S's p99 + N. Today
  Delayed's put p50 is 0.55 ms (docs/perf/baselines/block-64k-put.jsonl
  line 1); the durable tier costs that difference, on purpose.
- Throughput ceiling: batches per second x batch size. With S = 1 ms and
  one sync at a time, the sync alone allows ~1000 batches/s; at the
  4 MiB staging cap that is ~4 GB/s -- above the wire's write numbers
  (~4.6 GB/s bench GB/s, docs/perf/baselines/block-64k-put.jsonl line 1),
  so at 64 KiB x 16 in flight the tier is NOT throughput-bound by the
  sync; it is bound by N keeping batches small (a 2 ms batch at this
  load is ~32-64 puts x 64 KiB = 2-4 MiB, near the cap anyway). Under a
  bulk load the 64 MiB size trigger keeps batches large and the sync
  duty cycle low; durable bulk loads then cost one sync per 64 MiB.
- What N to start with: 2 ms. A durable tier wants the smallest N that
  still keeps one sync per batch: below ~1 ms (one S) a second batch is
  always already waiting on the in-flight sync, so a smaller N only
  fragments batches and pays a write latency per sliver
  (diskio/src/store.rs:2011-2016) without lowering the floor; 2 ms is
  ~2 sync latencies of slack. 50 ms is the Delayed deferral window
  (diskio/src/store.rs:95), far too slow for ack waits. Make N a
  flag (`--durable-commit-ms`, default 2) so the measurement step can
  sweep it.

## 6. Crash tests

No power cuts available; the contract is proved to the fdatasync
boundary, and the tests say so.

- **Process-kill test (the contract)**: put under load, `kill -9` the
  server mid-run, re-open the image read-only, and assert EVERY
  acknowledged PUT is present verbatim; assert NOTHING about
  unacknowledged ones (present or absent, both fine -- section 2).
  Harness pieces that exist: snode/tests/shutdown.rs:1-34 already
  spawns the binary, reads its ready line and signals it (SIGTERM
  there; the durable test sends SIGKILL); the reopen-and-assert shape
  exists at snode/tests/one_ring.rs:375-405 (reopen via
  `DiskFs::open_readonly`, get every chunk, then
  `DiskFs::fsck` clean, diskio/src/store.rs:2253). To add:
  snode/tests/durable_acks.rs doing exactly this against
  `--device-flush durable`.
- **Torn-write tests (recovery)**: covered in diskio today -- orphan
  records never surface (uncommitted_record_is_orphaned,
  diskio/src/store.rs:2559), corrupted payloads and commits scan past
  (diskio/src/store.rs:904-918, crc_corruption_is_detected
  diskio/src/store.rs:2635), crash patterns never yield wrong data
  (diskio/src/store.rs:2734) and an oracle model pins recovery
  (diskio/src/store.rs:2802). To add: one diskio test with an injected
  sync failure -- fail the sync SQE once, assert every ticket in that
  batch gets Err and none got Ok before it (the failure path of
  section 3).
- **The unacked-PUT assertion** is deliberately the ABSENCE of an
  assertion in the kill test; its documentation lives in this section.
  The distinction (acked must survive, unacked may not) is what
  separates this tier from the Fsync policy's "everything admitted is
  recovered" property used at snode/tests/one_ring.rs:375-400 -- under
  the durable tier that assertion weakens to exactly the acked set.

## 7. Steps

Each step lands as its own commit naming R11, with its gate.

1. **Wire/API: the server mode.** `--device-flush durable` parse +
   ready-line label + `--durable-commit-ms` (default 2);
   integration.sh FLUSH vocabulary. Behind nothing (a label only).
   Gate: shinkansen docs test; snode arg-parse unit test.
2. **The flush engine + parked acks**, behind the flag, default off:
   the durable policy in SegmentStore (Fsync-style ticket carry +
   the load-active N timer + one-in-flight-sync rule + fail-the-batch
   path). Gate: diskio unit tests (ack fires at sync completion, not
   stage time; sync failure fans Err to the batch; a second batch's
   sync waits for the first; pipelining stages through a sync);
   snode pipelined suite.
3. **The harness**: `block-64k-put-durable` profile
   (scripts/profiles/block-64k-put.sh plus FLUSH=durable), baseline
   lines record `flush: durable`. Gate: one recorded run, line
   appended (docs/perf/baselines/ is append-only).
4. **The crash tests** of section 6. Gate: snode test suite green
   (the kill test included).
5. **Measure**: block-64k-put durable vs delayed (ops/s, put p50/p99,
   the stats line's syncs + sync ms, dev_syncs); record N-sweep results
   if the first N is wrong. Gate: baseline lines; the numbers go into
   REVIEW.md R11's close-out.
6. **Flip the default?** An OWNER DECISION, listed as such, not a
   step to take: today's write numbers are not durable
   (REVIEW.md R11); after Media-mode numbers exist, decide whether
   Delayed survives as a mode at all (the platform's default for v1 is
   Media, docs/design/platform.md section 4.6 and D2).

## 8. Risks and open questions

- **Sync latency is unmeasured** (section 5). N = 2 ms and the ~2.5 ms
  latency estimate hang on the ~1 ms comment prior
  (diskio/src/store.rs:87-95); measure before freezing N (step 2's
  unit tests do not depend on the number; step 5 does).
- **Backpressure depth vs a slow sync**: durable mode drains at the
  sync rate; the 16-batch x 4 MiB queue (diskio/src/store.rs:75,
  diskio/src/store.rs:84) is ~64 MiB of depth, tens of ms at full
  write speed. Whether `drive_until` stalls PUTs at 64 KiB x 16 in
  flight is unknown until measured (it becomes visible as refusals or
  latency spikes, not corruption).
- **Sliver cost**: the load-active timer closes batches the idle rule
  would have let grow (diskio/src/store.rs:2011-2016); how much write
  amplification/latency slivers cost at N = 2 ms is a measurement, not
  a derivation.
- **Device honesty**: the promise ends at fdatasync completion. On a
  device with a volatile write cache and no PLP, an fdatasync
  completion is only as good as the drive's cache discipline; on the
  dev box's NVMe (PLP) and on this box's image files (ext4 over the
  same drive) it holds, but the contract should be stated as "fdatasync
  completed" everywhere it is claimed.
- **Plp as a control**: on PLP hardware `plp` already acks at a durable
  point (diskio/src/store.rs:1232-1236); the measurement step should
  record it next to `durable` to show what the software tier costs over
  hardware-assisted durability.
- **Seal exposure**: the batch sequence in the commit block
  (diskio/src/store.rs:1031) is not yet carried in the reply; exposing
  it (`{seal}`, docs/design/platform.md D1 rule 4) is deferred until a
  consumer (the W-of-N work, R12) needs it.
- **Per-request class**: deferred (section 4). If it lands, the bench
  gains `--durable` and the handler grows the second ack path.
