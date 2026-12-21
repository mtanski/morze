# The Network Simulator

Recovery bugs under packet loss, blackouts, and scheduling stalls are
hard to reproduce on live networks. This deterministic, seed-driven
simulator connects two real `Session` instances over simulated bearers
so failures reproduce in process in seconds.

## Architecture

- **Real protocol code**: runs unmodified client and server `Session`
  instances (`shinkansen/src/client/session/`).
- **Simulated bearers**: `SimNetBearer` (`shinkansen/tests/support/sim.rs`)
  implements `Bearer` by queuing sends and popping receives.
- **Virtual clock**: `shinkansen/tests/sim_net.rs` advances `now_ms` and
  calls `poll(now_ms)`. No thread sleeps and no wall clock is read.
  The same seed always produces the same result.
- **Channel model (`ChannelSpec`)**: configures per-direction rate loss
  (parts per million), whole-run loss (one draw per segmented send),
  one-shot or periodic blackouts, and fixed one-way delay.
- **Receive buffer (`RxConfig`)**: bounds capacity in fragment slots
  and bytes. Excess datagrams are dropped and counted. Slots remain
  held until the unit's last fragment is consumed.
- **Scheduling gaps (`GapSpec`)**: virtual-time intervals during which
  a side is not polled.
- **Workload**: 64 KiB streamed GETs with a 10 s deadline at depth D,
  followed by an idle period and a second wave of fresh requests to
  detect post-load lockouts.

## Field Calibration

The `field-*` shapes are calibrated to veth measurements at MTU 9000
with 64 KiB GETs and 64 requests in flight:

| Quantity | Value |
| --- | --- |
| Fragments per 64 KiB reply | 8 (7 + 1 segmented run) |
| Fragments in flight at depth 64 | 512 |
| Small client receive ring | 256 slots |
| Window-sized client receive ring | 512 slots |
| Outbox lifetime past deadline | 60 s (`OUTBOX_GRACE_MS`) |
| `peer_max_streams` | 64 |

## Shapes

`shapes()` in `shinkansen/tests/sim_net.rs` defines ten named shapes.
Each shape is run over the same seed range `1..=N`. All ten are gate
shapes (`Pass`):

| Shape | What it models |
| --- | --- |
| `clean` | Depth 64, no loss, no gaps, generous rings |
| `rate1pct` | 1% per-datagram loss in both directions |
| `one-blackout` | Single 20 ms blackout |
| `periodic-blackout` | 10 ms blackout every 500 ms |
| `run-loss` | 1% whole-run loss per segmented send |
| `starved-d1` / `d16` / `d64` | 256-slot client ring with 20/100 ms poll gaps at depths 1, 16, 64 |
| `field-prefx-ring` | Field workload with a 256-slot client ring |
| `field-fixed-ring` | Field workload with a 512-slot client ring |

Shapes marked `Recorded` represent known failures carried by ignored
reproducers that assert the violation until fixed.

## Properties

Every run checks six properties:

| ID | Property |
| --- | --- |
| P1 | Every request completes exactly once. No unknown completions or duplicates. |
| P2 | Under a finite drop pattern, every request completes by deadline plus grace. |
| P3 | A request executes at most once inside its deadline. |
| P4 | No request receives `CODE_ID_EXPIRED` before its deadline. |
| P5 | Repair datagrams per request are bounded. |
| P6 | After an idle period, nothing remains in flight and the second wave is admitted. |

Per-window repair byte totals are printed as observations rather than
hard bounds because a single 16 KiB repair step is legitimate traffic
when a fragment is lost.

## Running It

```sh
cd shinkansen
cargo test --test sim_net                                    # gate: 10 shapes x 8 seeds
SIM_SEED=7 cargo test --test sim_net -- --nocapture          # single seed across all shapes
SIM_SEEDS=64 cargo test --test sim_net -- --nocapture        # 64-seed sweep
cargo test --test sim_net -- --ignored --nocapture           # recorded reproducers
scripts/sim.sh [seeds]                                       # long sweep (default 2000)
just sim                                                     # same via just
```

Environment variables:

- `SIM_SEEDS`: seed count per shape (default `8`).
- `SIM_SEED`: run one specific seed across every shape.

When a property fails, the runner prints:

- seed and shape name
- per-side counters and drops by kind
- receive-queue overflow counts
- first incomplete request IDs and the failing property
- shrunk parameters ready to paste into a regression test

## Scope Limit

The simulator uses a poll-paced wire with a fixed 1 ms delivery delay.
It does not reproduce socket-buffer overflow caused by real congestion
window pacing stacking fragments ahead of a 256-slot receive ring.
Use the live veth integration harness to verify zero `RcvbufErrors`
under depth-64 field load.

## See also

- [design.md](design.md) -- transport architecture.
- [protocol.md](protocol.md) -- wire framing and recovery rules.
- [config.md](config.md) -- timeouts, rings, and per-peer limits.
- [models.md](models.md) -- Quint models complementing the simulator.
