// Formal model of the Dekker sleeping flag + eventfd wakeup doorbell
// used by laneio::{WakeDoorbell, ArmedDoorbell} in lfsnode and dbnode.
//
// Under a store-buffered memory model, producer and consumer each have a
// write that must become visible before reading the peer's flag:
//   - Producer: push to ring (ring_buffered -> ring_committed), fence,
//     then read sleeping_committed and signal eventfd if true.
//   - Consumer: set sleeping (sleeping_local -> sleeping_committed),
//     fence, then read ring_committed and park only if 0.
//
// When USE_FENCE = true (module wakeup_doorbell), both fences order
// write-before-read, so NoLostWakeup holds across all interleavings.
//
// When USE_FENCE = false (module wakeupDoorbellUnfenced), either side
// may read the peer's stale committed state before its own store buffer
// drains, leaving the consumer PARKED with the producer IDLE, work
// pending in the ring, and eventfd == 0 (violating NoLostWakeup).
module wakeupDoorbellCore {
  const USE_FENCE: bool

  pure val MAX_RING: int = 2

  // Store-buffered ring count (producer writes ring_buffered; consumer
  // observes ring_committed).
  var ring_committed: int
  var ring_buffered: int

  // Store-buffered sleeping flag (consumer writes sleeping_local;
  // producer observes sleeping_committed).
  var sleeping_local: bool
  var sleeping_committed: bool

  // Kernel eventfd counter (>= 0).
  var eventfd: int

  // Protocol states.
  var prod_state: str  // "IDLE" | "PUSHED" | "FENCED"
  var cons_state: str  // "RUNNING" | "SET_SLEEP" | "FENCED" | "PARKED"

  // Observation counters.
  var woke_parked_count: int
  var caught_before_park_count: int

  action init: bool = all {
    ring_committed' = 0,
    ring_buffered' = 0,
    sleeping_local' = false,
    sleeping_committed' = false,
    eventfd' = 0,
    prod_state' = "IDLE",
    cons_state' = "RUNNING",
    woke_parked_count' = 0,
    caught_before_park_count' = 0,
  }

  // Producer pushes one item into the ring (buffered until fenced or
  // drained by the store buffer).
  action prodPush: bool = all {
    prod_state == "IDLE",
    ring_committed + ring_buffered < MAX_RING,
    ring_buffered' = ring_buffered + 1,
    prod_state' = "PUSHED",
    ring_committed' = ring_committed,
    sleeping_local' = sleeping_local,
    sleeping_committed' = sleeping_committed,
    eventfd' = eventfd,
    cons_state' = cons_state,
    woke_parked_count' = woke_parked_count,
    caught_before_park_count' = caught_before_park_count,
  }

  // Producer SeqCst fence: flushes buffered ring writes before reading
  // sleeping_committed.
  action prodFence: bool = all {
    USE_FENCE,
    prod_state == "PUSHED",
    ring_committed' = ring_committed + ring_buffered,
    ring_buffered' = 0,
    prod_state' = "FENCED",
    sleeping_local' = sleeping_local,
    sleeping_committed' = sleeping_committed,
    eventfd' = eventfd,
    cons_state' = cons_state,
    woke_parked_count' = woke_parked_count,
    caught_before_park_count' = caught_before_park_count,
  }

  // Producer reads sleeping_committed and rings eventfd if true, then
  // returns to IDLE. Without fences, ring_buffered may still be
  // invisible to the consumer when this runs.
  action prodCheckSleepingAndWake: bool = all {
    if (USE_FENCE) { prod_state == "FENCED" } else { prod_state == "PUSHED" },
    eventfd' = if (sleeping_committed) { eventfd + 1 } else { eventfd },
    prod_state' = "IDLE",
    ring_committed' = ring_committed,
    ring_buffered' = ring_buffered,
    sleeping_local' = sleeping_local,
    sleeping_committed' = sleeping_committed,
    cons_state' = cons_state,
    woke_parked_count' = woke_parked_count,
    caught_before_park_count' = caught_before_park_count,
  }

  // Consumer sets its local sleeping flag before checking the ring.
  action consSetSleeping: bool = all {
    cons_state == "RUNNING",
    sleeping_local' = true,
    cons_state' = "SET_SLEEP",
    ring_committed' = ring_committed,
    ring_buffered' = ring_buffered,
    sleeping_committed' = sleeping_committed,
    eventfd' = eventfd,
    prod_state' = prod_state,
    woke_parked_count' = woke_parked_count,
    caught_before_park_count' = caught_before_park_count,
  }

  // Consumer SeqCst fence: publishes sleeping_local into
  // sleeping_committed before reading ring_committed.
  action consFence: bool = all {
    USE_FENCE,
    cons_state == "SET_SLEEP",
    sleeping_committed' = sleeping_local,
    cons_state' = "FENCED",
    ring_committed' = ring_committed,
    ring_buffered' = ring_buffered,
    sleeping_local' = sleeping_local,
    eventfd' = eventfd,
    prod_state' = prod_state,
    woke_parked_count' = woke_parked_count,
    caught_before_park_count' = caught_before_park_count,
  }

  // Consumer checks ring_committed. If empty, it parks; otherwise it
  // clears sleeping and returns to RUNNING. Without fences, it can
  // observe ring_committed == 0 while ring_buffered > 0 and park before
  // sleeping_local becomes visible to the producer.
  action consCheckRingAndPark: bool = all {
    if (USE_FENCE) { cons_state == "FENCED" } else { cons_state == "SET_SLEEP" },
    if (ring_committed == 0) {
      all {
        cons_state' = "PARKED",
        sleeping_local' = sleeping_local,
        sleeping_committed' = sleeping_committed,
        caught_before_park_count' = caught_before_park_count,
      }
    } else {
      all {
        cons_state' = "RUNNING",
        sleeping_local' = false,
        sleeping_committed' = false,
        caught_before_park_count' = caught_before_park_count + 1,
      }
    },
    ring_committed' = ring_committed,
    ring_buffered' = ring_buffered,
    eventfd' = eventfd,
    prod_state' = prod_state,
    woke_parked_count' = woke_parked_count,
  }

  // Consumer wakes from PARKED when eventfd has been signaled.
  action consWakeFromEventfd: bool = all {
    cons_state == "PARKED",
    eventfd > 0,
    eventfd' = 0,
    sleeping_local' = false,
    sleeping_committed' = false,
    cons_state' = "RUNNING",
    woke_parked_count' = woke_parked_count + 1,
    ring_committed' = ring_committed,
    ring_buffered' = ring_buffered,
    prod_state' = prod_state,
    caught_before_park_count' = caught_before_park_count,
  }

  // Consumer pops one committed item while RUNNING.
  action consDrainRing: bool = all {
    cons_state == "RUNNING",
    ring_committed > 0,
    ring_committed' = ring_committed - 1,
    ring_buffered' = ring_buffered,
    sleeping_local' = sleeping_local,
    sleeping_committed' = sleeping_committed,
    eventfd' = eventfd,
    prod_state' = prod_state,
    cons_state' = cons_state,
    woke_parked_count' = woke_parked_count,
    caught_before_park_count' = caught_before_park_count,
  }

  // Unfenced background store-buffer drain so buffered writes visibly
  // commit without a fence.
  action flushBuffers: bool = all {
    not(USE_FENCE),
    ring_buffered > 0 or sleeping_local != sleeping_committed,
    ring_committed' = ring_committed + ring_buffered,
    ring_buffered' = 0,
    sleeping_committed' = sleeping_local,
    sleeping_local' = sleeping_local,
    eventfd' = eventfd,
    prod_state' = prod_state,
    cons_state' = cons_state,
    woke_parked_count' = woke_parked_count,
    caught_before_park_count' = caught_before_park_count,
  }

  action step: bool = any {
    prodPush,
    prodFence,
    prodCheckSleepingAndWake,
    consSetSleeping,
    consFence,
    consCheckRingAndPark,
    consWakeFromEventfd,
    consDrainRing,
    flushBuffers,
  }

  // ---- invariants ----

  val NoLostWakeup: bool =
    not(cons_state == "PARKED" and prod_state == "IDLE" and (ring_committed + ring_buffered) > 0 and eventfd == 0)

  val RingCommittedNonNeg: bool = ring_committed >= 0
  val RingBufferedNonNeg: bool = ring_buffered >= 0
  val EventfdNonNeg: bool = eventfd >= 0
  val FencedProdConsistent: bool =
    prod_state != "FENCED" or (USE_FENCE and ring_buffered == 0)
  val FencedConsConsistent: bool =
    cons_state != "FENCED" or (USE_FENCE and sleeping_local == sleeping_committed)

  val AllInvariants: bool = all {
    NoLostWakeup,
    RingCommittedNonNeg,
    RingBufferedNonNeg,
    EventfdNonNeg,
    FencedProdConsistent,
    FencedConsConsistent,
  }

  // ---- observations ----

  val ObsProducerWokeParkedConsumer: bool = woke_parked_count > 0
  val ObsConsumerCaughtPushBeforePark: bool = caught_before_park_count > 0
}

module wakeup_doorbell {
  import wakeupDoorbellCore(USE_FENCE = true).*
}

// Counterexample configuration: disabling fences exposes the classic
// Dekker store-buffering lost wakeup (NoLostWakeup fails).
module wakeupDoorbellUnfenced {
  import wakeupDoorbellCore(USE_FENCE = false).*
}
