# The network simulator

A deterministic, seed-driven simulation of the network between two
REAL protocol sessions, checked against properties. It exists because
three recovery bugs were found by hand in two days, each needing its
own reproducer and an intermittent field run (REVIEW.md R2, R16,
R25); this finds that class in seconds, in process, with a number
attached to every failure.

## What it is

- **The real code.** A client `Session` and a server `Session`
  (`shinkansen/src/client/session/`), unmodified, over simulated
  bearers (`shinkansen/tests/support/sim.rs`: `SimNetBearer`
  implements the `Bearer` trait; sends enqueue, receives pop).
- **A virtual clock.** The sessions take time as an argument
  (`poll(now_ms)`): no thread sleeps and no wall clock is read. The
  driver (`shinkansen/tests/sim_net.rs`) advances `now_ms` and polls
  the two sides. Same seed, same result, every run.
- **A channel model per direction** (`ChannelSpec`): rate loss on
  single datagrams (parts per million); whole-run loss, one draw per
  segmented send, since a reply leaves as a run of fragments and the
  run is the unit of fate; blackouts, one-shot `[start, start+len)`
  or periodic; a fixed one-way delay.
- **A bounded receive buffer per side** (`RxConfig`): capacity in
  FRAGMENT SLOTS and in bytes, the shape of the io_uring
  provided-buffer ring; a datagram arriving when either limit is
  exceeded is dropped and counted, and the queue drains only when
  that side polls. A slot is held until its unit's last fragment is
  consumed, as the real client holds each fragment until its unit
  completes.
- **A scheduling model per side** (`GapSpec`): virtual-time intervals
  in which that side is not polled: the loaded lane's poll gaps.
- **A workload**: the rigs' shape, 64 KiB streamed GETs answered from
  memory, the bench's 10 s deadline class, at depth D; then a second
  wave of fresh requests after an idle period, because a lockout is
  only visible as refusals of new work.

## The numbers it is calibrated to

These were measured in the field with the kernel's own counters
(2026-12-18, veth pair, MTU 9000, 64 KiB GETs, 64 in flight), and
are the defaults of the "field" shape:

| Quantity | Value |
|---|---|
| Fragments per 64 KiB reply | 8 (a 7 + 1 segmented run) |
| Client receive ring, before the fix | 256 slots (one unit) |
| Fragments in flight at depth 64 | 512 |
| Receive-buffer errors on the client socket | 60,268 in 10 s |
| Repair storm | 5-7K datagrams/s for the request's deadline |
| Outbox lifetime past the deadline | 60 s (`OUTBOX_GRACE_MS`), `peer_max_streams` = 64 full: later requests refused |

After the three fixes (`7d976bc` the window-sized ring, `44aaf94`
the outbox grace, `d77b513` the repair backoff) the same field
shape is clean: 0 receive-buffer errors, 0 refusals, 300,000 of
300,000 chunks, idle and loaded (`4ad2431`; the closed log in
REVIEW.md has the numbers).

## The shapes

Ten named shapes, each a channel, receive-ring and scheduling
spec (`shinkansen/tests/sim_net.rs`, `shapes()`), run over N
seeds -- the same seeds across shapes, 1..=N. A shape is `Pass`
(the gate asserts every property holds) or `Recorded`: a
measured failure of the current code, carried by its own
`#[ignore]`d reproducer that asserts the violation and fails
once a fix lands -- the prompt to flip the shape to `Pass`. The
gate skips Recorded shapes; the sweep and the reproducers run
them.

| Shape | What it models | Status (2026-12-19) |
|---|---|---|
| `clean` | depth 64, no loss, no gaps, generous rings | Pass |
| `rate1pct` | 1% loss on every datagram, both directions (REVIEW.md R2) | Pass |
| `one-blackout` | one 20 ms blackout: a finite drop pattern | Pass |
| `periodic-blackout` | 10 ms down every 500 ms: an unbounded pattern | Pass |
| `run-loss` | 1% whole-run loss; the run is the unit of fate | Pass |
| `starved-d1` / `d16` / `d64` | the pre-fix 256-slot client ring with the loaded lane's 20/100 ms poll gaps | Pass, all three depths |
| `field-prefx-ring` | the field shape with the one-unit 256-slot ring | Pass |
| `field-fixed-ring` | the field shape with the window-sized 512-slot ring | Pass |

All ten are gate shapes; the 64-seed sweep is clean on all of them.
What the first two found is "what it has found", below.

## The properties

Checked after a run, some at every step. A property that fails is a
finding: it is recorded with its seed and its shrunk parameters, not
tuned until it passes.

| # | Property |
|---|---|
| P1 | Every request completes exactly once; nothing unknown completes; no duplicates |
| P2 | With a finite drop pattern, every request completes by its deadline plus grace, in virtual time |
| P3 | A request executes at most once inside its deadline (REVIEW.md R3) |
| P4 | No request is answered `CODE_ID_EXPIRED` before its deadline (REVIEW.md R16) |
| P5 | Repair datagrams per request, and repair bytes per peer per 100 ms, are bounded (REVIEW.md R25) |
| P6 | After an idle period nothing is in flight, and the second wave is admitted, not refused |

## Running it

```
cd shinkansen
../scripts/capped.sh -m 4G -- cargo test --test sim_net            # the gate: eight Pass shapes x 8 seeds
SIM_SEED=7 cargo test --test sim_net -- --nocapture               # one seed on every shape
SIM_SEEDS=64 cargo test --test sim_net -- --nocapture             # a sweep, 64 seeds per shape
cargo test --test sim_net -- --ignored --nocapture                # the recorded reproducers
scripts/sim.sh [seeds]                                            # the long sweep (default 2000), recorded included
just sim                                                          # the same, via just
```

`SIM_SEEDS` is the seed count per shape (the gate default: 8);
`SIM_SEED` runs that one seed only. The gate's portion -- eight
Pass shapes x 8 seeds -- costs about 1 s; the 64-seed sweep of
all ten shapes about 12 s, under the memory cap like every run
of project code (`scripts/sim.sh` wraps it). A failure prints
the seed, the shape, the per-side counters, the drops by kind,
the receive queues' overflow counts, the first incomplete
request ids and the first property that failed; the shrinker
then reduces the pattern to the smallest that still fails --
fewer or shorter blackouts, lower rates, smaller gaps, a larger
ring, a smaller depth, with a prune pass for steps that turn
out not to matter -- printed so it pastes straight into a
regression test.

## What it has found

- **The request-side repair backoff (REVIEW.md R25, closed
  2026-12-19).** `rate1pct` seed 1 was the founding record: one
  request that lost one step re-sent ~40 datagrams in 100 ms,
  because a repeated coverage report with an unchanged bitmap
  re-sent at once every time. The repair backoff (`d77b513`)
  fixed it: the per-id bound now holds on all 64 seeds (worst id
  80 repair datagrams against bound 104; the reply side worst
  8) -- the simulator's independent confirmation of the closure.
- **A finding that was not a defect (REVIEW.md R27, closed as
  none).** `run-loss` seed 2: 14 lost control datagrams (about
  840 B) drew about 26 whole-payload 64 KiB request re-sends in
  one window, and `rate1pct` violated a per-window repair-bytes
  bound on all 64 seeds. The two-probe fallback in
  `asm_repair_ranges` was named the cause from a code reading.
  Instrumented, it never fires at those seeds: the bursts are 16
  KiB probes (D6's step) and whole re-sends after a hold-nothing
  answer, the correct repair for a request whose first fragment
  was lost. The property compared a 16 KiB step to a 60-byte
  control frame -- D6's accepted amplification. The contract is
  per request, and it holds. A first pass laddered the fallback
  anyway, made a clean seed worse (one request drawing 324 repair
  datagrams), and was not merged. Guard G17 pins the ladder on a
  repeated hold-nothing answer, which both sides already had.

## What it does not reproduce

The ENTRY stage of the deep-queue collapse (the closed log's
"the deep-queue collapse at 64 in flight" in REVIEW.md). In the
field, the real client's congestion window paced the 8-fragment
runs to a 113-fragment queue peak against the 256-slot ring --
which also held every fragment until its unit completed -- and
the socket's buffer absorbed the rest until it did not: 60,268
receive-buffer errors in 10 s. The model's wire is poll-paced
with a fixed 1 ms delivery, and at that pacing the same load
never stacks up: `starved-d64` and `field-prefx-ring` hold 512
fragments in flight against the 256-slot ring and never
overflow. The pressure is modelled; the overflow is not. The
field run is ENTRY's acceptance, not the simulator's:
`4ad2431` -- 300,000 of 300,000 chunks at depth 64, 0
RcvbufErrors, idle and loaded.

## Status

In use as the gate: all ten shapes assert P1..P6 at 8 seeds each
on every `cargo test` (the per-request repair bound is the
contract; the per-window repair figures are printed observations,
not bounds -- see the R27 entry above); `scripts/sim.sh` is the
long sweep and the record's re-measure. The ENTRY overflow is not
reproduced (above); the field run is its acceptance.
