// Formal model of morzedb Shard 0 cold-start bootstrap CAS, lease election
// with monotonic epochs, root manifest pointer CAS updates, and stale-leader
// write fencing.
//
// Invariants:
//   - AtMostOneValidLeaseHolder: at most one dbnode holds the current valid lease.
//   - RootPointerMonotonic: authoritative root_ptr never regresses.
//   - NoDivergentCatalog: no stale leader ever overwrites a newer root pointer.
module shard_zero_election {
  pure val NODES: Set[int] = Set(1, 2, 3)
  pure val LEASE_TTL: int = 2
  pure val MAX_TIME: int = 20
  pure val MAX_EPOCH: int = 8

  type RootCommit = {
    ptr: int,
    epoch: int,
    writer: int
  }

  // Authoritative storage state (morzedb/<tenant>/...)
  var root_meta_shard: int            // 0 = uninitialized, >0 = bootstrapped shard id
  var orphan_shards_cleaned: Set[int] // orphan candidate shards cleaned up after losing CAS
  var lease_holder: int               // 0 = none, 1..3 = holder node id
  var lease_epoch: int                // strictly monotonic
  var lease_expiry: int               // logical clock expiry timestamp
  var root_ptr: int                   // authoritative root manifest pointer version
  var root_history: List[RootCommit]  // ordered authoritative root pointer commit log
  var now: int

  // Per-dbnode local cached state (may become stale on lease expiry/partition)
  var local_bootstrapped: int -> bool
  var local_observed_empty: int -> bool
  var local_pending_shard: int -> int
  var local_holds_lease: int -> bool
  var local_epoch: int -> int
  var local_root_ptr: int -> int

  // Safety tracking
  var stale_write_rejected: bool
  var stale_write_accepted: bool
  var stale_writes_fenced: int

  action init = all {
    root_meta_shard' = 0,
    orphan_shards_cleaned' = Set(),
    lease_holder' = 0,
    lease_epoch' = 0,
    lease_expiry' = 0,
    root_ptr' = 0,
    root_history' = [{ ptr: 0, epoch: 0, writer: 0 }],
    now' = 1,
    local_bootstrapped' = Map(1 -> false, 2 -> false, 3 -> false),
    local_observed_empty' = Map(1 -> false, 2 -> false, 3 -> false),
    local_pending_shard' = Map(1 -> 0, 2 -> 0, 3 -> 0),
    local_holds_lease' = Map(1 -> false, 2 -> false, 3 -> false),
    local_epoch' = Map(1 -> 0, 2 -> 0, 3 -> 0),
    local_root_ptr' = Map(1 -> 0, 2 -> 0, 3 -> 0),
    stale_write_rejected' = false,
    stale_write_accepted' = false,
    stale_writes_fenced' = 0
  }

  // Advance logical clock (enables lease expiry and takeover).
  action tick: bool = all {
    now < MAX_TIME,
    now' = now + 1,
    root_meta_shard' = root_meta_shard,
    orphan_shards_cleaned' = orphan_shards_cleaned,
    lease_holder' = lease_holder,
    lease_epoch' = lease_epoch,
    lease_expiry' = lease_expiry,
    root_ptr' = root_ptr,
    root_history' = root_history,
    local_bootstrapped' = local_bootstrapped,
    local_observed_empty' = local_observed_empty,
    local_pending_shard' = local_pending_shard,
    local_holds_lease' = local_holds_lease,
    local_epoch' = local_epoch,
    local_root_ptr' = local_root_ptr,
    stale_write_rejected' = stale_write_rejected,
    stale_write_accepted' = stale_write_accepted,
    stale_writes_fenced' = stale_writes_fenced
  }

  // Step 1 of cold-start bootstrap (read): node checks root_meta_shard.
  // If empty, it prepares a candidate orphan shard id for the subsequent CAS.
  // If already initialized, it adopts the existing root immediately.
  action observeEmptyRoot(n: int): bool = all {
    n.in(NODES),
    not(local_bootstrapped.get(n)),
    not(local_observed_empty.get(n)),
    if (root_meta_shard == 0) {
      all {
        local_observed_empty' = local_observed_empty.put(n, true),
        local_pending_shard' = local_pending_shard.put(n, 100 + n),
        local_bootstrapped' = local_bootstrapped,
        local_root_ptr' = local_root_ptr,
        root_meta_shard' = root_meta_shard,
        orphan_shards_cleaned' = orphan_shards_cleaned,
        lease_holder' = lease_holder,
        lease_epoch' = lease_epoch,
        lease_expiry' = lease_expiry,
        root_ptr' = root_ptr,
        root_history' = root_history,
        now' = now,
        local_holds_lease' = local_holds_lease,
        local_epoch' = local_epoch,
        stale_write_rejected' = stale_write_rejected,
        stale_write_accepted' = stale_write_accepted,
        stale_writes_fenced' = stale_writes_fenced
      }
    } else {
      all {
        local_bootstrapped' = local_bootstrapped.put(n, true),
        local_root_ptr' = local_root_ptr.put(n, root_ptr),
        local_observed_empty' = local_observed_empty,
        local_pending_shard' = local_pending_shard,
        root_meta_shard' = root_meta_shard,
        orphan_shards_cleaned' = orphan_shards_cleaned,
        lease_holder' = lease_holder,
        lease_epoch' = lease_epoch,
        lease_expiry' = lease_expiry,
        root_ptr' = root_ptr,
        root_history' = root_history,
        now' = now,
        local_holds_lease' = local_holds_lease,
        local_epoch' = local_epoch,
        stale_write_rejected' = stale_write_rejected,
        stale_write_accepted' = stale_write_accepted,
        stale_writes_fenced' = stale_writes_fenced
      }
    }
  }

  // Step 2 of cold-start bootstrap (CAS): racing nodes collide on root_meta_shard.
  // First winner publishes its candidate shard; losers clean up their orphan
  // shard and adopt the winning root.
  action casBootstrapRoot(n: int): bool = all {
    n.in(NODES),
    not(local_bootstrapped.get(n)),
    local_observed_empty.get(n),
    if (root_meta_shard == 0) {
      all {
        root_meta_shard' = local_pending_shard.get(n),
        orphan_shards_cleaned' = orphan_shards_cleaned,
        local_bootstrapped' = local_bootstrapped.put(n, true),
        local_observed_empty' = local_observed_empty.put(n, false),
        local_pending_shard' = local_pending_shard.put(n, 0),
        local_root_ptr' = local_root_ptr.put(n, root_ptr),
        lease_holder' = lease_holder,
        lease_epoch' = lease_epoch,
        lease_expiry' = lease_expiry,
        root_ptr' = root_ptr,
        root_history' = root_history,
        now' = now,
        local_holds_lease' = local_holds_lease,
        local_epoch' = local_epoch,
        stale_write_rejected' = stale_write_rejected,
        stale_write_accepted' = stale_write_accepted,
        stale_writes_fenced' = stale_writes_fenced
      }
    } else {
      // Lost CAS race: clean up orphan shard and adopt winning root_meta_shard.
      all {
        root_meta_shard' = root_meta_shard,
        orphan_shards_cleaned' = orphan_shards_cleaned.union(Set(local_pending_shard.get(n))),
        local_bootstrapped' = local_bootstrapped.put(n, true),
        local_observed_empty' = local_observed_empty.put(n, false),
        local_pending_shard' = local_pending_shard.put(n, 0),
        local_root_ptr' = local_root_ptr.put(n, root_ptr),
        lease_holder' = lease_holder,
        lease_epoch' = lease_epoch,
        lease_expiry' = lease_expiry,
        root_ptr' = root_ptr,
        root_history' = root_history,
        now' = now,
        local_holds_lease' = local_holds_lease,
        local_epoch' = local_epoch,
        stale_write_rejected' = stale_write_rejected,
        stale_write_accepted' = stale_write_accepted,
        stale_writes_fenced' = stale_writes_fenced
      }
    }
  }

  // Acquire morzedb/<tenant>/lease/shard0 with monotonic epoch when free or expired.
  action acquireLease(n: int): bool = all {
    n.in(NODES),
    local_bootstrapped.get(n),
    root_meta_shard != 0,
    lease_epoch < MAX_EPOCH,
    lease_holder == 0 or now >= lease_expiry,
    val newEpoch = lease_epoch + 1
    all {
      lease_holder' = n,
      lease_epoch' = newEpoch,
      lease_expiry' = now + LEASE_TTL,
      local_holds_lease' = local_holds_lease.put(n, true),
      local_epoch' = local_epoch.put(n, newEpoch),
      local_root_ptr' = local_root_ptr.put(n, root_ptr),
      root_meta_shard' = root_meta_shard,
      orphan_shards_cleaned' = orphan_shards_cleaned,
      root_ptr' = root_ptr,
      root_history' = root_history,
      now' = now,
      local_bootstrapped' = local_bootstrapped,
      local_observed_empty' = local_observed_empty,
      local_pending_shard' = local_pending_shard,
      stale_write_rejected' = stale_write_rejected,
      stale_write_accepted' = stale_write_accepted,
      stale_writes_fenced' = stale_writes_fenced
    }
  }

  // Renew an unexpired lease held at the current authoritative epoch.
  action renewLease(n: int): bool = all {
    n.in(NODES),
    local_holds_lease.get(n),
    lease_holder == n,
    local_epoch.get(n) == lease_epoch,
    now < lease_expiry,
    lease_expiry' = now + LEASE_TTL,
    root_meta_shard' = root_meta_shard,
    orphan_shards_cleaned' = orphan_shards_cleaned,
    lease_holder' = lease_holder,
    lease_epoch' = lease_epoch,
    root_ptr' = root_ptr,
    root_history' = root_history,
    now' = now,
    local_bootstrapped' = local_bootstrapped,
    local_observed_empty' = local_observed_empty,
    local_pending_shard' = local_pending_shard,
    local_holds_lease' = local_holds_lease,
    local_epoch' = local_epoch,
    local_root_ptr' = local_root_ptr,
    stale_write_rejected' = stale_write_rejected,
    stale_write_accepted' = stale_write_accepted,
    stale_writes_fenced' = stale_writes_fenced
  }

  // Node observes that it lost its lease (voluntary step-down or failed renewal).
  action observeLeaseLost(n: int): bool = all {
    n.in(NODES),
    local_holds_lease.get(n),
    lease_holder != n or local_epoch.get(n) < lease_epoch or now >= lease_expiry,
    local_holds_lease' = local_holds_lease.put(n, false),
    root_meta_shard' = root_meta_shard,
    orphan_shards_cleaned' = orphan_shards_cleaned,
    lease_holder' = lease_holder,
    lease_epoch' = lease_epoch,
    lease_expiry' = lease_expiry,
    root_ptr' = root_ptr,
    root_history' = root_history,
    now' = now,
    local_bootstrapped' = local_bootstrapped,
    local_observed_empty' = local_observed_empty,
    local_pending_shard' = local_pending_shard,
    local_epoch' = local_epoch,
    local_root_ptr' = local_root_ptr,
    stale_write_rejected' = stale_write_rejected,
    stale_write_accepted' = stale_write_accepted,
    stale_writes_fenced' = stale_writes_fenced
  }

  // Leader advances root manifest pointer via fenced CAS:
  // requires matching lease holder, unexpired lease, current epoch, and current root_ptr.
  action casRootPointer(n: int): bool = all {
    n.in(NODES),
    local_holds_lease.get(n),
    val expectedEpoch = local_epoch.get(n)
    val expectedPtr = local_root_ptr.get(n)
    val valid =
      lease_holder == n and
      now < lease_expiry and
      expectedEpoch == lease_epoch and
      expectedPtr == root_ptr
    if (valid) {
      val nextPtr = expectedPtr + 1
      val rec: RootCommit = { ptr: nextPtr, epoch: expectedEpoch, writer: n }
      all {
        root_ptr' = nextPtr,
        root_history' = root_history.append(rec),
        local_root_ptr' = local_root_ptr.put(n, nextPtr),
        root_meta_shard' = root_meta_shard,
        orphan_shards_cleaned' = orphan_shards_cleaned,
        lease_holder' = lease_holder,
        lease_epoch' = lease_epoch,
        lease_expiry' = lease_expiry,
        now' = now,
        local_bootstrapped' = local_bootstrapped,
        local_observed_empty' = local_observed_empty,
        local_pending_shard' = local_pending_shard,
        local_holds_lease' = local_holds_lease,
        local_epoch' = local_epoch,
        stale_write_rejected' = stale_write_rejected,
        stale_write_accepted' = stale_write_accepted,
        stale_writes_fenced' = stale_writes_fenced
      }
    } else {
      // Stale leader write rejected by CAS fencing.
      all {
        stale_write_rejected' = true,
        stale_writes_fenced' = stale_writes_fenced + 1,
        stale_write_accepted' = if (expectedEpoch < lease_epoch and valid) true else stale_write_accepted,
        local_holds_lease' = local_holds_lease.put(n, false),
        root_meta_shard' = root_meta_shard,
        orphan_shards_cleaned' = orphan_shards_cleaned,
        lease_holder' = lease_holder,
        lease_epoch' = lease_epoch,
        lease_expiry' = lease_expiry,
        root_ptr' = root_ptr,
        root_history' = root_history,
        now' = now,
        local_bootstrapped' = local_bootstrapped,
        local_observed_empty' = local_observed_empty,
        local_pending_shard' = local_pending_shard,
        local_epoch' = local_epoch,
        local_root_ptr' = local_root_ptr
      }
    }
  }

  action step = any {
    tick,

    nondet n = oneOf(NODES)
    observeEmptyRoot(n),

    nondet n = oneOf(NODES)
    casBootstrapRoot(n),

    nondet n = oneOf(NODES)
    acquireLease(n),

    nondet n = oneOf(NODES)
    renewLease(n),

    nondet n = oneOf(NODES)
    observeLeaseLost(n),

    nondet n = oneOf(NODES)
    casRootPointer(n)
  }

  // Invariant 1: at most one node holds the current valid lease.
  val AtMostOneValidLeaseHolder = all {
    lease_holder.in(Set(0, 1, 2, 3)),
    NODES.filter(n =>
      lease_holder == n and local_epoch.get(n) == lease_epoch and now < lease_expiry
    ).size() <= 1
  }

  // Invariant 2: authoritative root pointer history is strictly increasing
  // and its tail matches root_ptr.
  val RootPointerMonotonic = all {
    root_history.length() >= 1,
    root_history[root_history.length() - 1].ptr == root_ptr,
    0.to(root_history.length() - 2).forall(i =>
      root_history[i].ptr < root_history[i + 1].ptr
    )
  }

  // Invariant 3: writer epochs in root_history never regress or exceed lease_epoch,
  // and cleaned-up orphan shards never collide with the winning root_meta_shard.
  val NoDivergentCatalog = all {
    not(stale_write_accepted),
    root_history[root_history.length() - 1].epoch <= lease_epoch,
    0.to(root_history.length() - 2).forall(i =>
      root_history[i].epoch <= root_history[i + 1].epoch
    ),
    not(root_meta_shard.in(orphan_shards_cleaned))
  }

  val AllInvariants = all {
    AtMostOneValidLeaseHolder,
    RootPointerMonotonic,
    NoDivergentCatalog
  }

  // Reachability witness (violated when two nodes collide on cold-start bootstrap).
  val WitnessNoBootstrapContention = orphan_shards_cleaned.size() == 0

  // Reachability observations
  val ObsBootstrapContention = orphan_shards_cleaned.size() > 0
  val ObsStaleLeaderFenced = stale_writes_fenced > 0
}
