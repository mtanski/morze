/// Flush policies (`Fsync`, `Durable`, `Delayed`, `Plp`), volatile SSD
/// cache vs. durable media, non-deterministic partial flushes, power-loss
/// crashes, overlapping coalesced syncs (`SyncInflight::covered_bytes`),
/// parked ACK lifecycles, `fdatasync` error fan-out, and `data_fsync ->
/// meta_sync` ordering for advisory `MZSS` segment summary trailers.
///
/// Mirrors:
///   - `diskio/src/device.rs` (`FlushPolicy`, `write_all_sync`, `write_batch`)
///   - `diskio/src/store/mod.rs` (`SyncInflight`, `maybe_submit_sync`,
///     `finish_write`, `finish_sync`, `try_submit_writes`, `seal_and_pick_inner`)
///   - `diskio/src/store/checkpoint.rs` (`write_segment_summary_v5`)
///   - `snode/src/lib.rs` (lane loop 1 ms `wait_for_completion` idle wakeup)
module flush {
  // ---- Policies ----
  pure val POLICY_FSYNC: int = 0
  pure val POLICY_DURABLE: int = 1
  pure val POLICY_DELAYED: int = 2
  pure val POLICY_PLP: int = 3
  pure val POLICIES: Set[int] = Set(POLICY_FSYNC, POLICY_DURABLE, POLICY_DELAYED, POLICY_PLP)

  // ---- Batch states (mirrors `BatchState` in `diskio/src/store/mod.rs`) ----
  pure val B_QUEUED: int = 0
  pure val B_WRITING: int = 1
  pure val B_SYNC_PENDING: int = 2
  pure val B_SYNCING: int = 3
  pure val B_WRITE_DONE: int = 4
  pure val B_SYNC_DONE: int = 5
  pure val B_RETRY_WRITE: int = 6

  // Bounded model parameters (small enough for exhaustive verification).
  pure val MAX_BATCHES: int = 3

  type Batch = {
    id: int,
    state: int,
    sync_token: int,     // 0 when not syncing
    tickets_live: bool,  // true while parked tickets are still attached
    size: int,           // padded bytes (always 1 in model units)
  }

  // ---- Configuration (chosen nondeterministically in init) ----
  var policy: int

  // ---- Storage layers ----
  /// Writes accepted by the device into a volatile SSD write cache
  /// (lost on power loss unless flushed to durable media).
  var volatile_cache: Set[int]

  /// Writes guaranteed to reside on durable media (survive power loss).
  var durable_media: Set[int]

  /// Batch ids referenced by a durable `MZSS` segment summary trailer.
  var durable_summary_refs: Set[int]

  /// Batch ids referenced by a volatile (not yet synced) `MZSS` trailer.
  var volatile_summary_refs: Set[int]

  // ---- Store state ----
  var next_batch_id: int
  var next_sync_token: int
  var staged_batches: int            // staged records not yet closed into a batch
  var batches: List[Batch]           // closed write batches, FIFO
  var sync_inflight_token: int       // 0 if none
  var sync_inflight_covered: int     // snapshot of `unsynced_bytes` at submit_sync
  var sync_inflight_snapshot: Set[int] // cache snapshot covered by inflight sync
  var unsynced_bytes: int
  var sync_forced: bool
  var timer_due: bool                // lane 1 ms wakeup / SYNC_INTERVAL elapsed

  // ---- ACK / ticket lifecycle ----
  var acked_ok: Set[int]
  var acked_err: Set[int]
  var crashed: bool

  pure def has_syncing_batch(bs: List[Batch]): bool =
    bs.foldl(false, (acc, b) => acc or b.state == B_SYNCING)

  pure def all_batches_done(bs: List[Batch]): bool =
    bs.foldl(true, (acc, b) => acc and (b.state == B_WRITE_DONE or b.state == B_SYNC_DONE))

  pure def count_inflight(bs: List[Batch]): int =
    bs.length()

  action init: bool = {
    nondet p = POLICIES.oneOf()
    all {
      policy' = p,
      volatile_cache' = Set(),
      durable_media' = Set(),
      durable_summary_refs' = Set(),
      volatile_summary_refs' = Set(),
      next_batch_id' = 1,
      next_sync_token' = 1,
      staged_batches' = 0,
      batches' = [],
      sync_inflight_token' = 0,
      sync_inflight_covered' = 0,
      sync_inflight_snapshot' = Set(),
      unsynced_bytes' = 0,
      sync_forced' = false,
      timer_due' = false,
      acked_ok' = Set(),
      acked_err' = Set(),
      crashed' = false,
    }
  }

  /// Stage a write. Under Delayed/Plp, historical ack contract fires Ok
  /// at stage time (Delayed is NOT strictly durable on single-node crash;
  /// Plp guarantees completion durability). Under Fsync/Durable, ticket
  /// stays parked until batch write + fdatasync completes.
  action stage_and_close: bool = {
    val bid = next_batch_id
    val new_batch: Batch = {
      id: bid,
      state: B_QUEUED,
      sync_token: 0,
      tickets_live: (policy == POLICY_FSYNC or policy == POLICY_DURABLE),
      size: 1,
    }
    all {
      not(crashed),
      next_batch_id <= MAX_BATCHES,
      batches' = batches.append(new_batch),
      next_batch_id' = next_batch_id + 1,
      acked_ok' = if (policy == POLICY_DELAYED) { acked_ok.union(Set(bid)) } else { acked_ok },
      policy' = policy,
      volatile_cache' = volatile_cache,
      durable_media' = durable_media,
      durable_summary_refs' = durable_summary_refs,
      volatile_summary_refs' = volatile_summary_refs,
      next_sync_token' = next_sync_token,
      staged_batches' = 0,
      sync_inflight_token' = sync_inflight_token,
      sync_inflight_covered' = sync_inflight_covered,
      sync_inflight_snapshot' = sync_inflight_snapshot,
      unsynced_bytes' = unsynced_bytes,
      sync_forced' = sync_forced,
      timer_due' = timer_due,
      acked_err' = acked_err,
      crashed' = crashed,
    }
  }

  /// Submit a queued/retry batch write to the device.
  action submit_write: bool = {
    nondet idx = 0.to(MAX_BATCHES - 1).oneOf()
    all {
      not(crashed),
      idx < batches.length(),
      batches[idx].state == B_QUEUED or batches[idx].state == B_RETRY_WRITE,
      batches' = batches.replaceAt(idx, { ...batches[idx], state: B_WRITING }),
      policy' = policy,
      volatile_cache' = volatile_cache,
      durable_media' = durable_media,
      durable_summary_refs' = durable_summary_refs,
      volatile_summary_refs' = volatile_summary_refs,
      next_batch_id' = next_batch_id,
      next_sync_token' = next_sync_token,
      staged_batches' = staged_batches,
      sync_inflight_token' = sync_inflight_token,
      sync_inflight_covered' = sync_inflight_covered,
      sync_inflight_snapshot' = sync_inflight_snapshot,
      unsynced_bytes' = unsynced_bytes,
      sync_forced' = sync_forced,
      timer_due' = timer_due,
      acked_ok' = acked_ok,
      acked_err' = acked_err,
      crashed' = crashed,
    }
  }

  /// Complete a writing batch successfully.
  /// - PLP: lands straight on `durable_media` (no volatile write cache).
  /// - Fsync/Durable: lands in `volatile_cache`, moves to `B_SYNC_PENDING`.
  /// - Delayed: lands in `volatile_cache`, increments `unsynced_bytes`, moves to `B_WRITE_DONE`.
  action finish_write_ok: bool = {
    nondet idx = 0.to(MAX_BATCHES - 1).oneOf()
    all {
      not(crashed),
      idx < batches.length(),
      batches[idx].state == B_WRITING,
      val bid = batches[idx].id
      val next_state =
        if (policy == POLICY_FSYNC or policy == POLICY_DURABLE) { B_SYNC_PENDING }
        else { B_WRITE_DONE }
      all {
        batches' = batches.replaceAt(idx, { ...batches[idx], state: next_state }),
        volatile_cache' = if (policy == POLICY_PLP) { volatile_cache } else { volatile_cache.union(Set(bid)) },
        durable_media' = if (policy == POLICY_PLP) { durable_media.union(Set(bid)) } else { durable_media },
        unsynced_bytes' = if (policy == POLICY_DELAYED) { unsynced_bytes + batches[idx].size } else { unsynced_bytes },
        acked_ok' = if (policy == POLICY_PLP) { acked_ok.union(Set(bid)) } else { acked_ok },
        policy' = policy,
        durable_summary_refs' = durable_summary_refs,
        volatile_summary_refs' = volatile_summary_refs,
        next_batch_id' = next_batch_id,
        next_sync_token' = next_sync_token,
        staged_batches' = staged_batches,
        sync_inflight_token' = sync_inflight_token,
        sync_inflight_covered' = sync_inflight_covered,
        sync_inflight_snapshot' = sync_inflight_snapshot,
        sync_forced' = sync_forced,
        timer_due' = timer_due,
        acked_err' = acked_err,
        crashed' = crashed,
      }
    }
  }

  /// Complete a writing batch with error: fan out Err to parked tickets,
  /// enter `B_RETRY_WRITE`.
  action finish_write_err: bool = {
    nondet idx = 0.to(MAX_BATCHES - 1).oneOf()
    all {
      not(crashed),
      idx < batches.length(),
      batches[idx].state == B_WRITING,
      val b = batches[idx]
      all {
        batches' = batches.replaceAt(idx, { ...b, state: B_RETRY_WRITE, tickets_live: false }),
        acked_err' = if (b.tickets_live) { acked_err.union(Set(b.id)) } else { acked_err },
        policy' = policy,
        volatile_cache' = volatile_cache,
        durable_media' = durable_media,
        durable_summary_refs' = durable_summary_refs,
        volatile_summary_refs' = volatile_summary_refs,
        next_batch_id' = next_batch_id,
        next_sync_token' = next_sync_token,
        staged_batches' = staged_batches,
        sync_inflight_token' = sync_inflight_token,
        sync_inflight_covered' = sync_inflight_covered,
        sync_inflight_snapshot' = sync_inflight_snapshot,
        unsynced_bytes' = unsynced_bytes,
        sync_forced' = sync_forced,
        timer_due' = timer_due,
        acked_ok' = acked_ok,
        crashed' = crashed,
      }
    }
  }

  /// Submit a per-batch sync (Fsync) or single-inflight coalesced batch sync (Durable).
  /// Under Durable, all currently `B_SYNC_PENDING` batches join the new sync token.
  action submit_batch_sync: bool = {
    val tok = next_sync_token
    all {
      not(crashed),
      policy == POLICY_FSYNC or policy == POLICY_DURABLE,
      batches.foldl(false, (acc, b) => acc or b.state == B_SYNC_PENDING),
      (policy == POLICY_FSYNC or not(has_syncing_batch(batches))),
      sync_inflight_token == 0,
      batches' = batches.foldl([], (acc, b) => {
        if (b.state == B_SYNC_PENDING) {
          acc.append({ ...b, state: B_SYNCING, sync_token: tok })
        } else {
          acc.append(b)
        }
      }),
      next_sync_token' = next_sync_token + 1,
      sync_inflight_token' = tok,
      sync_inflight_covered' = unsynced_bytes,
      sync_inflight_snapshot' = volatile_cache,
      policy' = policy,
      volatile_cache' = volatile_cache,
      durable_media' = durable_media,
      durable_summary_refs' = durable_summary_refs,
      volatile_summary_refs' = volatile_summary_refs,
      next_batch_id' = next_batch_id,
      staged_batches' = staged_batches,
      unsynced_bytes' = unsynced_bytes,
      sync_forced' = sync_forced,
      timer_due' = timer_due,
      acked_ok' = acked_ok,
      acked_err' = acked_err,
      crashed' = crashed,
    }
  }

  /// Timer tick / idle wakeup (models snode's 1 ms wait_for_completion cap).
  action tick_timer: bool = all {
    not(crashed),
    timer_due' = true,
    policy' = policy,
    volatile_cache' = volatile_cache,
    durable_media' = durable_media,
    durable_summary_refs' = durable_summary_refs,
    volatile_summary_refs' = volatile_summary_refs,
    next_batch_id' = next_batch_id,
    next_sync_token' = next_sync_token,
    staged_batches' = staged_batches,
    batches' = batches,
    sync_inflight_token' = sync_inflight_token,
    sync_inflight_covered' = sync_inflight_covered,
    sync_inflight_snapshot' = sync_inflight_snapshot,
    unsynced_bytes' = unsynced_bytes,
    sync_forced' = sync_forced,
    acked_ok' = acked_ok,
    acked_err' = acked_err,
    crashed' = crashed,
  }

  /// Submit coalesced Delayed sync (or forced debt-clearing sync under Fsync/Durable).
  /// Snapshots `covered_bytes = unsynced_bytes` (fix for Bug 1).
  action submit_coalesced_sync: bool = {
    val tok = next_sync_token
    all {
      not(crashed),
      sync_inflight_token == 0,
      unsynced_bytes > 0,
      (policy == POLICY_DELAYED and (timer_due or sync_forced)) or
        ((policy == POLICY_FSYNC or policy == POLICY_DURABLE) and sync_forced and batches.length() == 0),
      sync_inflight_token' = tok,
      sync_inflight_covered' = unsynced_bytes,
      sync_inflight_snapshot' = volatile_cache,
      next_sync_token' = next_sync_token + 1,
      timer_due' = false,
      policy' = policy,
      volatile_cache' = volatile_cache,
      durable_media' = durable_media,
      durable_summary_refs' = durable_summary_refs,
      volatile_summary_refs' = volatile_summary_refs,
      next_batch_id' = next_batch_id,
      staged_batches' = staged_batches,
      batches' = batches,
      unsynced_bytes' = unsynced_bytes,
      sync_forced' = sync_forced,
      acked_ok' = acked_ok,
      acked_err' = acked_err,
      crashed' = crashed,
    }
  }

  /// Complete in-flight sync with Ok:
  /// - Only `sync_inflight_snapshot` moves from volatile cache to durable media
  ///   (writes added *after* the sync started remain in `volatile_cache`!).
  /// - Under Delayed, subtracts ONLY `sync_inflight_covered` from `unsynced_bytes`
  ///   (NOT resetting to 0!).
  /// - Under Fsync/Durable, matching `B_SYNCING` batches move to `B_SYNC_DONE` and
  ///   their tickets ACK Ok.
  action finish_sync_ok: bool = {
    val tok = sync_inflight_token
    val new_durable = durable_media.union(sync_inflight_snapshot)
    val new_volatile = volatile_cache.exclude(sync_inflight_snapshot)
    val newly_acked = batches.foldl(Set(), (acc, b) =>
      if (b.state == B_SYNCING and b.sync_token == tok and b.tickets_live) {
        acc.union(Set(b.id))
      } else {
        acc
      })
    val remaining_unsynced =
      if (policy == POLICY_DELAYED) {
        if (unsynced_bytes >= sync_inflight_covered) { unsynced_bytes - sync_inflight_covered } else { 0 }
      } else {
        0
      }
    all {
      not(crashed),
      tok != 0,
      durable_media' = new_durable,
      volatile_cache' = new_volatile,
      durable_summary_refs' = durable_summary_refs.union(volatile_summary_refs),
      volatile_summary_refs' = Set(),
      batches' = batches.foldl([], (acc, b) => {
        if (b.state == B_SYNCING and b.sync_token == tok) {
          acc.append({ ...b, state: B_SYNC_DONE, tickets_live: false })
        } else {
          acc.append(b)
        }
      }),
      acked_ok' = acked_ok.union(newly_acked),
      unsynced_bytes' = remaining_unsynced,
      sync_forced' = if (remaining_unsynced == 0) { false } else { sync_forced },
      sync_inflight_token' = 0,
      sync_inflight_covered' = 0,
      sync_inflight_snapshot' = Set(),
      policy' = policy,
      next_batch_id' = next_batch_id,
      next_sync_token' = next_sync_token,
      staged_batches' = staged_batches,
      timer_due' = timer_due,
      acked_err' = acked_err,
      crashed' = crashed,
    }
  }

  /// Complete in-flight sync with Err:
  /// - Every parked ticket on matching `B_SYNCING` batches fans out Err and
  ///   transitions to `B_WRITE_DONE` (tickets cleared, never stuck!).
  /// - `unsynced_bytes` is preserved/incremented so a later sync retries.
  action finish_sync_err: bool = {
    val tok = sync_inflight_token
    val newly_err = batches.foldl(Set(), (acc, b) =>
      if (b.state == B_SYNCING and b.sync_token == tok and b.tickets_live) {
        acc.union(Set(b.id))
      } else {
        acc
      })
    val failed_bytes = batches.foldl(0, (acc, b) =>
      if (b.state == B_SYNCING and b.sync_token == tok) { acc + b.size } else { acc })
    all {
      not(crashed),
      tok != 0,
      batches' = batches.foldl([], (acc, b) => {
        if (b.state == B_SYNCING and b.sync_token == tok) {
          acc.append({ ...b, state: B_WRITE_DONE, tickets_live: false })
        } else {
          acc.append(b)
        }
      }),
      acked_err' = acked_err.union(newly_err),
      unsynced_bytes' = unsynced_bytes + failed_bytes,
      sync_inflight_token' = 0,
      sync_inflight_covered' = 0,
      sync_inflight_snapshot' = Set(),
      policy' = policy,
      volatile_cache' = volatile_cache,
      durable_media' = durable_media,
      durable_summary_refs' = durable_summary_refs,
      volatile_summary_refs' = volatile_summary_refs,
      next_batch_id' = next_batch_id,
      next_sync_token' = next_sync_token,
      staged_batches' = staged_batches,
      sync_forced' = sync_forced,
      timer_due' = timer_due,
      acked_ok' = acked_ok,
      crashed' = crashed,
    }
  }

  /// Emit advisory `MZSS` segment summary trailer (models the fixed
  /// `write_segment_summary_v5` guard): only allowed when no batch is
  /// in-flight AND (policy == Plp OR unsynced_bytes == 0).
  action emit_segment_summary: bool = {
    all {
      not(crashed),
      batches.length() == 0,
      (policy == POLICY_PLP or unsynced_bytes == 0),
      // All already-completed writes are in durable_media when we pass the guard.
      durable_summary_refs' = durable_summary_refs.union(durable_media),
      volatile_summary_refs' = Set(),
      policy' = policy,
      volatile_cache' = volatile_cache,
      durable_media' = durable_media,
      next_batch_id' = next_batch_id,
      next_sync_token' = next_sync_token,
      staged_batches' = staged_batches,
      batches' = batches,
      sync_inflight_token' = sync_inflight_token,
      sync_inflight_covered' = sync_inflight_covered,
      sync_inflight_snapshot' = sync_inflight_snapshot,
      unsynced_bytes' = unsynced_bytes,
      sync_forced' = sync_forced,
      timer_due' = timer_due,
      acked_ok' = acked_ok,
      acked_err' = acked_err,
      crashed' = crashed,
    }
  }

  /// Non-deterministic partial flush of the volatile SSD write cache:
  /// any single cached write may reach durable media out of order.
  action partial_cache_flush: bool = {
    nondet bid = volatile_cache.oneOf()
    all {
      not(crashed),
      volatile_cache != Set(),
      volatile_cache' = volatile_cache.exclude(Set(bid)),
      durable_media' = durable_media.union(Set(bid)),
      policy' = policy,
      durable_summary_refs' = durable_summary_refs,
      volatile_summary_refs' = volatile_summary_refs,
      next_batch_id' = next_batch_id,
      next_sync_token' = next_sync_token,
      staged_batches' = staged_batches,
      batches' = batches,
      sync_inflight_token' = sync_inflight_token,
      sync_inflight_covered' = sync_inflight_covered,
      sync_inflight_snapshot' = sync_inflight_snapshot,
      unsynced_bytes' = unsynced_bytes,
      sync_forced' = sync_forced,
      timer_due' = timer_due,
      acked_ok' = acked_ok,
      acked_err' = acked_err,
      crashed' = crashed,
    }
  }

  /// Pop completed head batch (FIFO).
  action pop_head_batch: bool = {
    all {
      not(crashed),
      batches.length() > 0,
      batches[0].state == B_WRITE_DONE or batches[0].state == B_SYNC_DONE,
      batches' = batches.tail(),
      policy' = policy,
      volatile_cache' = volatile_cache,
      durable_media' = durable_media,
      durable_summary_refs' = durable_summary_refs,
      volatile_summary_refs' = volatile_summary_refs,
      next_batch_id' = next_batch_id,
      next_sync_token' = next_sync_token,
      staged_batches' = staged_batches,
      sync_inflight_token' = sync_inflight_token,
      sync_inflight_covered' = sync_inflight_covered,
      sync_inflight_snapshot' = sync_inflight_snapshot,
      unsynced_bytes' = unsynced_bytes,
      sync_forced' = sync_forced,
      timer_due' = timer_due,
      acked_ok' = acked_ok,
      acked_err' = acked_err,
      crashed' = crashed,
    }
  }

  /// Power-loss crash: drops entire volatile write cache and all volatile
  /// state; durable media and durable summary trailers survive.
  action power_loss: bool = all {
    not(crashed),
    crashed' = true,
    volatile_cache' = Set(),
    volatile_summary_refs' = Set(),
    batches' = [],
    sync_inflight_token' = 0,
    sync_inflight_covered' = 0,
    sync_inflight_snapshot' = Set(),
    unsynced_bytes' = 0,
    sync_forced' = false,
    timer_due' = false,
    policy' = policy,
    durable_media' = durable_media,
    durable_summary_refs' = durable_summary_refs,
    next_batch_id' = next_batch_id,
    next_sync_token' = next_sync_token,
    staged_batches' = staged_batches,
    acked_ok' = acked_ok,
    acked_err' = acked_err,
  }

  action step: bool = any {
    stage_and_close,
    submit_write,
    finish_write_ok,
    finish_write_err,
    submit_batch_sync,
    tick_timer,
    submit_coalesced_sync,
    finish_sync_ok,
    finish_sync_err,
    emit_segment_summary,
    partial_cache_flush,
    pop_head_batch,
    power_loss,
  }

  // ---- Invariants ----

  /// F1 (strict durability): under Fsync, Durable, and Plp, every write
  /// ACKed Ok resides on durable media (survives partial flush and crash).
  invariant F1_acked_durable =
    (policy == POLICY_FSYNC or policy == POLICY_DURABLE or policy == POLICY_PLP)
      implies acked_ok.subseteq(durable_media)

  /// F2 (no lost dirty tracking under Delayed): whenever any completed
  /// write sits un-persisted in the volatile cache before a crash,
  /// `unsynced_bytes` is strictly positive (never wiped by an overlapping sync).
  invariant F2_delayed_unsynced_honest =
    (not(crashed) and policy == POLICY_DELAYED and volatile_cache != Set())
      implies unsynced_bytes > 0

  /// F3 (crash-prefix / no dangling durable metadata): every batch id
  /// referenced by a durable `MZSS` summary trailer is in `durable_media`.
  invariant F3_no_dangling_durable_meta =
    durable_summary_refs.subseteq(durable_media)

  /// F4 (no stuck parked ACKs): any batch in `B_WRITE_DONE`, `B_SYNC_DONE`,
  /// or `B_RETRY_WRITE` has drained its parked tickets (none left live).
  invariant F4_no_stuck_parked_acks =
    batches.foldl(true, (acc, b) =>
      acc and (((b.state == B_WRITE_DONE) or (b.state == B_SYNC_DONE) or (b.state == B_RETRY_WRITE))
        implies not(b.tickets_live)))

  /// F5 (covered-bytes bound): an in-flight sync's `covered_bytes` snapshot
  /// never exceeds `unsynced_bytes` (prevents underflow / wiping newer writes).
  invariant F5_sync_covered_bounded =
    (sync_inflight_token != 0) implies (sync_inflight_covered <= unsynced_bytes)
}
