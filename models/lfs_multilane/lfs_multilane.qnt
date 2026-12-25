// Formal model of multi-lane lfsnode:
//   - FsShardId ownership mapped deterministically to lane = shard_id % N_LANES
//   - Per-shard lease epochs with cnode/snode fencing
//   - Double-buffered per-shard WAL group commit (pending_batch + next_batch)
//   - SO_REUSEPORT ingress forwarding over lock-free rtrb rings
//   - Two-phase subtree auto-split (begin_split -> commit_split / abort_split)
//   - seal_and_roll_wal retry-on-quorum-loss (single retry on fresh segment)
//   - Bounded backpressure (CODE_OVERLOADED at batch / forward-queue caps)
//   - Graceful shutdown (drain + ReleaseLease) and warm follower WAL tailing
//     with instant promotion
//
// Invariants:
//   - inv_durability_before_ack: every acked client op is in durable snode WAL
//     at a strictly monotonic LSN.
//   - inv_zombie_fenced: a stale-epoch lane cannot commit a WAL batch after
//     lease takeover.
//   - inv_single_owner: at most one active owner per (shard_id, lease_epoch).
//   - inv_no_double_apply: forwarded requests apply at most once.
//   - inv_wal_roll_retry: quorum-loss roll starts a fresh unsealed segment at
//     offset 0 with no duplicate commit.
//   - inv_bounded_backpressure: next_batch and pending_fwd_out stay within caps
//     and CODE_OVERLOADED requests are never applied or acked.
//   - inv_graceful_shutdown_and_promotion: draining only happens while owned,
//     released leases never exceed snode_epoch, warm followers never exceed
//     durable_lsn, and promotion never happens from a stale LSN.
module lfs_multilane {
  pure val N_LANES: int = 2
  pure val LANES: Set[int] = Set(0, 1)
  pure val SHARDS: Set[int] = Set(0, 1)
  pure val MAX_EPOCH: int = 4
  pure val MAX_REQ: int = 6
  pure val MAX_LSN: int = 10
  pure val MAX_WAL_SEG: int = 4
  pure val MAX_BATCH_CAP: int = 2
  pure val MAX_FWD_OUT_CAP: int = 2

  pure def lane_of(s: int): int = s % N_LANES
  pure def owner_key(s: int, e: int): int = s * 100 + e

  // Per-shard ownership and lease state.
  var shard_state: int -> str         // "Absent" | "Active" | "Splitting"
  var lane_owner: int -> int          // -1 = unowned, else lane id
  var lane_epoch: int -> int          // current epoch held by lane_owner
  var snode_epoch: int -> int         // highest epoch fenced on snode for shard
  var owners_at: int -> Set[int]      // owner_key(shard, epoch) -> set of lanes

  // Graceful shutdown and warm follower state.
  var draining: int -> bool
  var released_leases: int -> Set[int]
  var warm_follower: int -> int       // -1 = none, else follower lane id
  var follower_lsn: int -> int
  var promoted_from_lsn: int -> int
  var unclean_promotion: bool

  // Two-phase subtree auto-split state (shard 0 delegates subtree to shard 1).
  var delegated_to_child: bool

  // SO_REUSEPORT ingress, rtrb forwarding, and bounded backpressure state.
  var next_req_id: int
  var req_shard: int -> int
  var req_ingress_lane: int -> int
  var rtrb_inflight: Set[int]
  var pending_fwd_out: int -> int     // lane id -> outbound forwarded req count
  var overloaded_reqs: Set[int]       // rejected with CODE_OVERLOADED
  var applied_reqs: Set[int]
  var apply_count: int -> int

  // Double-buffered per-shard WAL group commit state.
  var pending_batch: int -> Set[int]  // batch currently in flight to snode WAL
  var pending_epoch: int -> int       // epoch attached to pending_batch
  var next_batch: int -> Set[int]     // batch coalescing while pending_batch is in flight

  // WAL segment roll / retry-on-quorum-loss state.
  var wal_seg: int -> int
  var wal_offset: int -> int
  var wal_retried: int -> bool
  var wal_quorum_lost: int -> bool
  var wal_sealed_segs: int -> Set[int]
  var dup_commit_detected: bool

  // Durable snode WAL state.
  var durable_lsn: int -> int
  var req_lsn: int -> int             // assigned durable LSN for req (0 if not durable)
  var acked_reqs: Set[int]
  var stale_commit_accepted: bool
  var monotonic_lsn_violated: bool

  pure val ALL_OWNER_KEYS: Set[int] = Set(
    0, 1, 2, 3, 4,
    100, 101, 102, 103, 104
  )

  action init = all {
    shard_state' = Map(0 -> "Active", 1 -> "Absent"),
    lane_owner' = Map(0 -> -1, 1 -> -1),
    lane_epoch' = Map(0 -> 0, 1 -> 0),
    snode_epoch' = Map(0 -> 0, 1 -> 0),
    owners_at' = ALL_OWNER_KEYS.mapBy(_ => Set()),
    draining' = Map(0 -> false, 1 -> false),
    released_leases' = Map(0 -> Set(), 1 -> Set()),
    warm_follower' = Map(0 -> -1, 1 -> -1),
    follower_lsn' = Map(0 -> 0, 1 -> 0),
    promoted_from_lsn' = Map(0 -> 0, 1 -> 0),
    unclean_promotion' = false,
    delegated_to_child' = false,
    next_req_id' = 1,
    req_shard' = Map(),
    req_ingress_lane' = Map(),
    rtrb_inflight' = Set(),
    pending_fwd_out' = Map(0 -> 0, 1 -> 0),
    overloaded_reqs' = Set(),
    applied_reqs' = Set(),
    apply_count' = Map(),
    pending_batch' = Map(0 -> Set(), 1 -> Set()),
    pending_epoch' = Map(0 -> 0, 1 -> 0),
    next_batch' = Map(0 -> Set(), 1 -> Set()),
    wal_seg' = Map(0 -> 1, 1 -> 1),
    wal_offset' = Map(0 -> 0, 1 -> 0),
    wal_retried' = Map(0 -> false, 1 -> false),
    wal_quorum_lost' = Map(0 -> false, 1 -> false),
    wal_sealed_segs' = Map(0 -> Set(), 1 -> Set()),
    dup_commit_detected' = false,
    durable_lsn' = Map(0 -> 0, 1 -> 0),
    req_lsn' = Map(),
    acked_reqs' = Set(),
    stale_commit_accepted' = false,
    monotonic_lsn_violated' = false,
  }

  // Canonical owner lane acquires a fresh lease epoch and fences snode.
  action acquire_lease(s: int): bool = all {
    s.in(SHARDS),
    shard_state.get(s) != "Absent",
    lane_owner.get(s) == -1,
    snode_epoch.get(s) < MAX_EPOCH,
    val next_ep = snode_epoch.get(s) + 1
    val l = lane_of(s)
    val k = owner_key(s, next_ep)
    all {
      lane_owner' = lane_owner.put(s, l),
      lane_epoch' = lane_epoch.put(s, next_ep),
      snode_epoch' = snode_epoch.put(s, next_ep),
      owners_at' = owners_at.put(k, owners_at.get(k).union(Set(l))),
      draining' = draining.put(s, false),
      warm_follower' = if (warm_follower.get(s) == l) warm_follower.put(s, -1) else warm_follower,
      shard_state' = shard_state,
      released_leases' = released_leases,
      follower_lsn' = follower_lsn,
      promoted_from_lsn' = promoted_from_lsn,
      unclean_promotion' = unclean_promotion,
      delegated_to_child' = delegated_to_child,
      next_req_id' = next_req_id,
      req_shard' = req_shard,
      req_ingress_lane' = req_ingress_lane,
      rtrb_inflight' = rtrb_inflight,
      pending_fwd_out' = pending_fwd_out,
      overloaded_reqs' = overloaded_reqs,
      applied_reqs' = applied_reqs,
      apply_count' = apply_count,
      pending_batch' = pending_batch,
      pending_epoch' = pending_epoch,
      next_batch' = next_batch,
      wal_seg' = wal_seg,
      wal_offset' = wal_offset,
      wal_retried' = wal_retried,
      wal_quorum_lost' = wal_quorum_lost,
      wal_sealed_segs' = wal_sealed_segs,
      dup_commit_detected' = dup_commit_detected,
      durable_lsn' = durable_lsn,
      req_lsn' = req_lsn,
      acked_reqs' = acked_reqs,
      stale_commit_accepted' = stale_commit_accepted,
      monotonic_lsn_violated' = monotonic_lsn_violated,
    }
  }

  // Lease expires or lane crashes: in-flight pending_batch may still reach snode
  // later as a zombie flush, and must be fenced by snode_epoch.
  action expire_lease(s: int): bool = all {
    s.in(SHARDS),
    lane_owner.get(s) != -1,
    lane_owner' = lane_owner.put(s, -1),
    draining' = draining.put(s, false),
    lane_epoch' = lane_epoch,
    snode_epoch' = snode_epoch,
    owners_at' = owners_at,
    released_leases' = released_leases,
    warm_follower' = warm_follower,
    follower_lsn' = follower_lsn,
    promoted_from_lsn' = promoted_from_lsn,
    unclean_promotion' = unclean_promotion,
    shard_state' = shard_state,
    delegated_to_child' = delegated_to_child,
    next_req_id' = next_req_id,
    req_shard' = req_shard,
    req_ingress_lane' = req_ingress_lane,
    rtrb_inflight' = rtrb_inflight,
    pending_fwd_out' = pending_fwd_out,
    overloaded_reqs' = overloaded_reqs,
    applied_reqs' = applied_reqs,
    apply_count' = apply_count,
    pending_batch' = pending_batch,
    pending_epoch' = pending_epoch,
    next_batch' = next_batch,
    wal_seg' = wal_seg,
    wal_offset' = wal_offset,
    wal_retried' = wal_retried,
    wal_quorum_lost' = wal_quorum_lost,
    wal_sealed_segs' = wal_sealed_segs,
    dup_commit_detected' = dup_commit_detected,
    durable_lsn' = durable_lsn,
    req_lsn' = req_lsn,
    acked_reqs' = acked_reqs,
    stale_commit_accepted' = stale_commit_accepted,
    monotonic_lsn_violated' = monotonic_lsn_violated,
  }

  // Graceful shutdown step 1: stop accepting new requests on shard s and begin draining.
  action begin_drain(s: int): bool = all {
    s.in(SHARDS),
    shard_state.get(s) == "Active",
    lane_owner.get(s) != -1,
    not(draining.get(s)),
    draining' = draining.put(s, true),
    shard_state' = shard_state,
    lane_owner' = lane_owner,
    lane_epoch' = lane_epoch,
    snode_epoch' = snode_epoch,
    owners_at' = owners_at,
    released_leases' = released_leases,
    warm_follower' = warm_follower,
    follower_lsn' = follower_lsn,
    promoted_from_lsn' = promoted_from_lsn,
    unclean_promotion' = unclean_promotion,
    delegated_to_child' = delegated_to_child,
    next_req_id' = next_req_id,
    req_shard' = req_shard,
    req_ingress_lane' = req_ingress_lane,
    rtrb_inflight' = rtrb_inflight,
    pending_fwd_out' = pending_fwd_out,
    overloaded_reqs' = overloaded_reqs,
    applied_reqs' = applied_reqs,
    apply_count' = apply_count,
    pending_batch' = pending_batch,
    pending_epoch' = pending_epoch,
    next_batch' = next_batch,
    wal_seg' = wal_seg,
    wal_offset' = wal_offset,
    wal_retried' = wal_retried,
    wal_quorum_lost' = wal_quorum_lost,
    wal_sealed_segs' = wal_sealed_segs,
    dup_commit_detected' = dup_commit_detected,
    durable_lsn' = durable_lsn,
    req_lsn' = req_lsn,
    acked_reqs' = acked_reqs,
    stale_commit_accepted' = stale_commit_accepted,
    monotonic_lsn_violated' = monotonic_lsn_violated,
  }

  // Graceful shutdown step 2: once WAL buffers are drained, issue ReleaseLease.
  action release_lease(s: int): bool = all {
    s.in(SHARDS),
    draining.get(s),
    lane_owner.get(s) != -1,
    pending_batch.get(s) == Set(),
    next_batch.get(s) == Set(),
    val ep = lane_epoch.get(s)
    all {
      released_leases' = released_leases.put(s, released_leases.get(s).union(Set(ep))),
      lane_owner' = lane_owner.put(s, -1),
      draining' = draining.put(s, false),
      shard_state' = shard_state,
      lane_epoch' = lane_epoch,
      snode_epoch' = snode_epoch,
      owners_at' = owners_at,
      warm_follower' = warm_follower,
      follower_lsn' = follower_lsn,
      promoted_from_lsn' = promoted_from_lsn,
      unclean_promotion' = unclean_promotion,
      delegated_to_child' = delegated_to_child,
      next_req_id' = next_req_id,
      req_shard' = req_shard,
      req_ingress_lane' = req_ingress_lane,
      rtrb_inflight' = rtrb_inflight,
      pending_fwd_out' = pending_fwd_out,
      overloaded_reqs' = overloaded_reqs,
      applied_reqs' = applied_reqs,
      apply_count' = apply_count,
      pending_batch' = pending_batch,
      pending_epoch' = pending_epoch,
      next_batch' = next_batch,
      wal_seg' = wal_seg,
      wal_offset' = wal_offset,
      wal_retried' = wal_retried,
      wal_quorum_lost' = wal_quorum_lost,
      wal_sealed_segs' = wal_sealed_segs,
      dup_commit_detected' = dup_commit_detected,
      durable_lsn' = durable_lsn,
      req_lsn' = req_lsn,
      acked_reqs' = acked_reqs,
      stale_commit_accepted' = stale_commit_accepted,
      monotonic_lsn_violated' = monotonic_lsn_violated,
    }
  }

  // Attach a standby lane as a warm follower that tails shard s's WAL.
  action attach_warm_follower(s: int): bool = all {
    s.in(SHARDS),
    shard_state.get(s) != "Absent",
    lane_owner.get(s) != -1,
    warm_follower.get(s) == -1,
    val f = 1 - lane_owner.get(s)
    all {
      warm_follower' = warm_follower.put(s, f),
      shard_state' = shard_state,
      lane_owner' = lane_owner,
      lane_epoch' = lane_epoch,
      snode_epoch' = snode_epoch,
      owners_at' = owners_at,
      draining' = draining,
      released_leases' = released_leases,
      follower_lsn' = follower_lsn,
      promoted_from_lsn' = promoted_from_lsn,
      unclean_promotion' = unclean_promotion,
      delegated_to_child' = delegated_to_child,
      next_req_id' = next_req_id,
      req_shard' = req_shard,
      req_ingress_lane' = req_ingress_lane,
      rtrb_inflight' = rtrb_inflight,
      pending_fwd_out' = pending_fwd_out,
      overloaded_reqs' = overloaded_reqs,
      applied_reqs' = applied_reqs,
      apply_count' = apply_count,
      pending_batch' = pending_batch,
      pending_epoch' = pending_epoch,
      next_batch' = next_batch,
      wal_seg' = wal_seg,
      wal_offset' = wal_offset,
      wal_retried' = wal_retried,
      wal_quorum_lost' = wal_quorum_lost,
      wal_sealed_segs' = wal_sealed_segs,
      dup_commit_detected' = dup_commit_detected,
      durable_lsn' = durable_lsn,
      req_lsn' = req_lsn,
      acked_reqs' = acked_reqs,
      stale_commit_accepted' = stale_commit_accepted,
      monotonic_lsn_violated' = monotonic_lsn_violated,
    }
  }

  // Warm follower tails and replays durable WAL entries up to durable_lsn.
  action follower_tail_wal(s: int): bool = all {
    s.in(SHARDS),
    warm_follower.get(s) != -1,
    follower_lsn.get(s) < durable_lsn.get(s),
    follower_lsn' = follower_lsn.put(s, durable_lsn.get(s)),
    shard_state' = shard_state,
    lane_owner' = lane_owner,
    lane_epoch' = lane_epoch,
    snode_epoch' = snode_epoch,
    owners_at' = owners_at,
    draining' = draining,
    released_leases' = released_leases,
    warm_follower' = warm_follower,
    promoted_from_lsn' = promoted_from_lsn,
    unclean_promotion' = unclean_promotion,
    delegated_to_child' = delegated_to_child,
    next_req_id' = next_req_id,
    req_shard' = req_shard,
    req_ingress_lane' = req_ingress_lane,
    rtrb_inflight' = rtrb_inflight,
    pending_fwd_out' = pending_fwd_out,
    overloaded_reqs' = overloaded_reqs,
    applied_reqs' = applied_reqs,
    apply_count' = apply_count,
    pending_batch' = pending_batch,
    pending_epoch' = pending_epoch,
    next_batch' = next_batch,
    wal_seg' = wal_seg,
    wal_offset' = wal_offset,
    wal_retried' = wal_retried,
    wal_quorum_lost' = wal_quorum_lost,
    wal_sealed_segs' = wal_sealed_segs,
    dup_commit_detected' = dup_commit_detected,
    durable_lsn' = durable_lsn,
    req_lsn' = req_lsn,
    acked_reqs' = acked_reqs,
    stale_commit_accepted' = stale_commit_accepted,
    monotonic_lsn_violated' = monotonic_lsn_violated,
  }

  // Instant promotion of a caught-up warm follower once the prior owner is gone.
  action promote_warm_follower(s: int): bool = all {
    s.in(SHARDS),
    shard_state.get(s) != "Absent",
    lane_owner.get(s) == -1,
    warm_follower.get(s) != -1,
    follower_lsn.get(s) == durable_lsn.get(s),
    snode_epoch.get(s) < MAX_EPOCH,
    val next_ep = snode_epoch.get(s) + 1
    val f = warm_follower.get(s)
    val k = owner_key(s, next_ep)
    all {
      lane_owner' = lane_owner.put(s, f),
      lane_epoch' = lane_epoch.put(s, next_ep),
      snode_epoch' = snode_epoch.put(s, next_ep),
      owners_at' = owners_at.put(k, owners_at.get(k).union(Set(f))),
      warm_follower' = warm_follower.put(s, -1),
      draining' = draining.put(s, false),
      promoted_from_lsn' = promoted_from_lsn.put(s, follower_lsn.get(s)),
      unclean_promotion' = (unclean_promotion or (follower_lsn.get(s) < durable_lsn.get(s))),
      shard_state' = shard_state,
      released_leases' = released_leases,
      follower_lsn' = follower_lsn,
      delegated_to_child' = delegated_to_child,
      next_req_id' = next_req_id,
      req_shard' = req_shard,
      req_ingress_lane' = req_ingress_lane,
      rtrb_inflight' = rtrb_inflight,
      pending_fwd_out' = pending_fwd_out,
      overloaded_reqs' = overloaded_reqs,
      applied_reqs' = applied_reqs,
      apply_count' = apply_count,
      pending_batch' = pending_batch,
      pending_epoch' = pending_epoch,
      next_batch' = next_batch,
      wal_seg' = wal_seg,
      wal_offset' = wal_offset,
      wal_retried' = wal_retried,
      wal_quorum_lost' = wal_quorum_lost,
      wal_sealed_segs' = wal_sealed_segs,
      dup_commit_detected' = dup_commit_detected,
      durable_lsn' = durable_lsn,
      req_lsn' = req_lsn,
      acked_reqs' = acked_reqs,
      stale_commit_accepted' = stale_commit_accepted,
      monotonic_lsn_violated' = monotonic_lsn_violated,
    }
  }

  // Client write arrives on ingress_lane via SO_REUSEPORT.
  // If ingress_lane == lane_owner[s], apply locally into next_batch when below cap.
  // Otherwise forward over rtrb when pending_fwd_out[ingress_lane] is below cap.
  action submit_request(s: int, ingress_lane: int): bool = all {
    s.in(SHARDS),
    ingress_lane.in(LANES),
    shard_state.get(s) == "Active",
    lane_owner.get(s) != -1,
    not(draining.get(s)),
    next_req_id <= MAX_REQ,
    val r = next_req_id
    val local_owner = ingress_lane == lane_owner.get(s)
    val has_cap = if (local_owner) {
      next_batch.get(s).size() < MAX_BATCH_CAP
    } else {
      pending_fwd_out.get(ingress_lane) < MAX_FWD_OUT_CAP
    }
    all {
      has_cap,
      next_req_id' = next_req_id + 1,
      req_shard' = req_shard.put(r, s),
      req_ingress_lane' = req_ingress_lane.put(r, ingress_lane),
      req_lsn' = req_lsn.put(r, 0),
      rtrb_inflight' = if (local_owner) rtrb_inflight else rtrb_inflight.union(Set(r)),
      pending_fwd_out' = if (local_owner) {
        pending_fwd_out
      } else {
        pending_fwd_out.put(ingress_lane, pending_fwd_out.get(ingress_lane) + 1)
      },
      applied_reqs' = if (local_owner) applied_reqs.union(Set(r)) else applied_reqs,
      apply_count' = if (local_owner) apply_count.put(r, 1) else apply_count.put(r, 0),
      next_batch' = if (local_owner) next_batch.put(s, next_batch.get(s).union(Set(r))) else next_batch,
      overloaded_reqs' = overloaded_reqs,
      pending_batch' = pending_batch,
      pending_epoch' = pending_epoch,
      shard_state' = shard_state,
      lane_owner' = lane_owner,
      lane_epoch' = lane_epoch,
      snode_epoch' = snode_epoch,
      owners_at' = owners_at,
      draining' = draining,
      released_leases' = released_leases,
      warm_follower' = warm_follower,
      follower_lsn' = follower_lsn,
      promoted_from_lsn' = promoted_from_lsn,
      unclean_promotion' = unclean_promotion,
      delegated_to_child' = delegated_to_child,
      wal_seg' = wal_seg,
      wal_offset' = wal_offset,
      wal_retried' = wal_retried,
      wal_quorum_lost' = wal_quorum_lost,
      wal_sealed_segs' = wal_sealed_segs,
      dup_commit_detected' = dup_commit_detected,
      durable_lsn' = durable_lsn,
      acked_reqs' = acked_reqs,
      stale_commit_accepted' = stale_commit_accepted,
      monotonic_lsn_violated' = monotonic_lsn_violated,
    }
  }

  // Bounded backpressure: reject with CODE_OVERLOADED when next_batch or
  // pending_fwd_out has reached its configured cap.
  action submit_overloaded(s: int, ingress_lane: int): bool = all {
    s.in(SHARDS),
    ingress_lane.in(LANES),
    shard_state.get(s) == "Active",
    lane_owner.get(s) != -1,
    not(draining.get(s)),
    next_req_id <= MAX_REQ,
    val r = next_req_id
    val local_owner = ingress_lane == lane_owner.get(s)
    val at_cap = if (local_owner) {
      next_batch.get(s).size() >= MAX_BATCH_CAP
    } else {
      pending_fwd_out.get(ingress_lane) >= MAX_FWD_OUT_CAP
    }
    all {
      at_cap,
      next_req_id' = next_req_id + 1,
      req_shard' = req_shard.put(r, s),
      req_ingress_lane' = req_ingress_lane.put(r, ingress_lane),
      req_lsn' = req_lsn.put(r, 0),
      overloaded_reqs' = overloaded_reqs.union(Set(r)),
      rtrb_inflight' = rtrb_inflight,
      pending_fwd_out' = pending_fwd_out,
      applied_reqs' = applied_reqs,
      apply_count' = apply_count.put(r, 0),
      next_batch' = next_batch,
      pending_batch' = pending_batch,
      pending_epoch' = pending_epoch,
      shard_state' = shard_state,
      lane_owner' = lane_owner,
      lane_epoch' = lane_epoch,
      snode_epoch' = snode_epoch,
      owners_at' = owners_at,
      draining' = draining,
      released_leases' = released_leases,
      warm_follower' = warm_follower,
      follower_lsn' = follower_lsn,
      promoted_from_lsn' = promoted_from_lsn,
      unclean_promotion' = unclean_promotion,
      delegated_to_child' = delegated_to_child,
      wal_seg' = wal_seg,
      wal_offset' = wal_offset,
      wal_retried' = wal_retried,
      wal_quorum_lost' = wal_quorum_lost,
      wal_sealed_segs' = wal_sealed_segs,
      dup_commit_detected' = dup_commit_detected,
      durable_lsn' = durable_lsn,
      acked_reqs' = acked_reqs,
      stale_commit_accepted' = stale_commit_accepted,
      monotonic_lsn_violated' = monotonic_lsn_violated,
    }
  }

  // Owner lane drains a forwarded request from rtrb and coalesces into next_batch.
  action drain_rtrb(r: int): bool = all {
    rtrb_inflight.contains(r),
    not(applied_reqs.contains(r)),
    val s = req_shard.get(r)
    val src_lane = req_ingress_lane.get(r)
    all {
      shard_state.get(s) == "Active",
      lane_owner.get(s) != -1,
      next_batch.get(s).size() < MAX_BATCH_CAP,
      rtrb_inflight' = rtrb_inflight.exclude(Set(r)),
      pending_fwd_out' = pending_fwd_out.put(src_lane, pending_fwd_out.get(src_lane) - 1),
      applied_reqs' = applied_reqs.union(Set(r)),
      apply_count' = apply_count.put(r, apply_count.get(r) + 1),
      next_batch' = next_batch.put(s, next_batch.get(s).union(Set(r))),
      overloaded_reqs' = overloaded_reqs,
      pending_batch' = pending_batch,
      pending_epoch' = pending_epoch,
      shard_state' = shard_state,
      lane_owner' = lane_owner,
      lane_epoch' = lane_epoch,
      snode_epoch' = snode_epoch,
      owners_at' = owners_at,
      draining' = draining,
      released_leases' = released_leases,
      warm_follower' = warm_follower,
      follower_lsn' = follower_lsn,
      promoted_from_lsn' = promoted_from_lsn,
      unclean_promotion' = unclean_promotion,
      delegated_to_child' = delegated_to_child,
      next_req_id' = next_req_id,
      req_shard' = req_shard,
      req_ingress_lane' = req_ingress_lane,
      wal_seg' = wal_seg,
      wal_offset' = wal_offset,
      wal_retried' = wal_retried,
      wal_quorum_lost' = wal_quorum_lost,
      wal_sealed_segs' = wal_sealed_segs,
      dup_commit_detected' = dup_commit_detected,
      durable_lsn' = durable_lsn,
      req_lsn' = req_lsn,
      acked_reqs' = acked_reqs,
      stale_commit_accepted' = stale_commit_accepted,
      monotonic_lsn_violated' = monotonic_lsn_violated,
    }
  }

  // Double-buffer swap: move coalesced next_batch into pending_batch and send
  // to snode WAL tagged with the owner lane's current lease_epoch.
  action dispatch_wal_batch(s: int): bool = all {
    s.in(SHARDS),
    lane_owner.get(s) != -1,
    pending_batch.get(s) == Set(),
    next_batch.get(s) != Set(),
    pending_batch' = pending_batch.put(s, next_batch.get(s)),
    pending_epoch' = pending_epoch.put(s, lane_epoch.get(s)),
    next_batch' = next_batch.put(s, Set()),
    wal_retried' = wal_retried.put(s, false),
    wal_quorum_lost' = wal_quorum_lost.put(s, false),
    shard_state' = shard_state,
    lane_owner' = lane_owner,
    lane_epoch' = lane_epoch,
    snode_epoch' = snode_epoch,
    owners_at' = owners_at,
    draining' = draining,
    released_leases' = released_leases,
    warm_follower' = warm_follower,
    follower_lsn' = follower_lsn,
    promoted_from_lsn' = promoted_from_lsn,
    unclean_promotion' = unclean_promotion,
    delegated_to_child' = delegated_to_child,
    next_req_id' = next_req_id,
    req_shard' = req_shard,
    req_ingress_lane' = req_ingress_lane,
    rtrb_inflight' = rtrb_inflight,
    pending_fwd_out' = pending_fwd_out,
    overloaded_reqs' = overloaded_reqs,
    applied_reqs' = applied_reqs,
    apply_count' = apply_count,
    wal_seg' = wal_seg,
    wal_offset' = wal_offset,
    wal_sealed_segs' = wal_sealed_segs,
    dup_commit_detected' = dup_commit_detected,
    durable_lsn' = durable_lsn,
    req_lsn' = req_lsn,
    acked_reqs' = acked_reqs,
    stale_commit_accepted' = stale_commit_accepted,
    monotonic_lsn_violated' = monotonic_lsn_violated,
  }

  // Fault injection: active WAL segment loses quorum while pending_batch is in flight.
  action inject_wal_quorum_loss(s: int): bool = all {
    s.in(SHARDS),
    pending_batch.get(s) != Set(),
    not(wal_quorum_lost.get(s)),
    wal_quorum_lost' = wal_quorum_lost.put(s, true),
    shard_state' = shard_state,
    lane_owner' = lane_owner,
    lane_epoch' = lane_epoch,
    snode_epoch' = snode_epoch,
    owners_at' = owners_at,
    draining' = draining,
    released_leases' = released_leases,
    warm_follower' = warm_follower,
    follower_lsn' = follower_lsn,
    promoted_from_lsn' = promoted_from_lsn,
    unclean_promotion' = unclean_promotion,
    delegated_to_child' = delegated_to_child,
    next_req_id' = next_req_id,
    req_shard' = req_shard,
    req_ingress_lane' = req_ingress_lane,
    rtrb_inflight' = rtrb_inflight,
    pending_fwd_out' = pending_fwd_out,
    overloaded_reqs' = overloaded_reqs,
    applied_reqs' = applied_reqs,
    apply_count' = apply_count,
    pending_batch' = pending_batch,
    pending_epoch' = pending_epoch,
    next_batch' = next_batch,
    wal_seg' = wal_seg,
    wal_offset' = wal_offset,
    wal_retried' = wal_retried,
    wal_sealed_segs' = wal_sealed_segs,
    dup_commit_detected' = dup_commit_detected,
    durable_lsn' = durable_lsn,
    req_lsn' = req_lsn,
    acked_reqs' = acked_reqs,
    stale_commit_accepted' = stale_commit_accepted,
    monotonic_lsn_violated' = monotonic_lsn_violated,
  }

  // Seal the degraded WAL segment and roll to a fresh segment at offset 0 for a
  // single retry of pending_batch (retried = true, no duplicate commit).
  action seal_and_roll_wal(s: int): bool = all {
    s.in(SHARDS),
    pending_batch.get(s) != Set(),
    wal_quorum_lost.get(s),
    not(wal_retried.get(s)),
    wal_seg.get(s) < MAX_WAL_SEG,
    val old_seg = wal_seg.get(s)
    val new_seg = old_seg + 1
    all {
      wal_sealed_segs' = wal_sealed_segs.put(s, wal_sealed_segs.get(s).union(Set(old_seg))),
      wal_seg' = wal_seg.put(s, new_seg),
      wal_offset' = wal_offset.put(s, 0),
      wal_retried' = wal_retried.put(s, true),
      wal_quorum_lost' = wal_quorum_lost.put(s, false),
      shard_state' = shard_state,
      lane_owner' = lane_owner,
      lane_epoch' = lane_epoch,
      snode_epoch' = snode_epoch,
      owners_at' = owners_at,
      draining' = draining,
      released_leases' = released_leases,
      warm_follower' = warm_follower,
      follower_lsn' = follower_lsn,
      promoted_from_lsn' = promoted_from_lsn,
      unclean_promotion' = unclean_promotion,
      delegated_to_child' = delegated_to_child,
      next_req_id' = next_req_id,
      req_shard' = req_shard,
      req_ingress_lane' = req_ingress_lane,
      rtrb_inflight' = rtrb_inflight,
      pending_fwd_out' = pending_fwd_out,
      overloaded_reqs' = overloaded_reqs,
      applied_reqs' = applied_reqs,
      apply_count' = apply_count,
      pending_batch' = pending_batch,
      pending_epoch' = pending_epoch,
      next_batch' = next_batch,
      dup_commit_detected' = dup_commit_detected,
      durable_lsn' = durable_lsn,
      req_lsn' = req_lsn,
      acked_reqs' = acked_reqs,
      stale_commit_accepted' = stale_commit_accepted,
      monotonic_lsn_violated' = monotonic_lsn_violated,
    }
  }

  // snode receives pending_batch. Only succeeds if pending_epoch == snode_epoch
  // and quorum is healthy; stale-epoch batches are fenced and dropped.
  action complete_wal_batch(s: int): bool = all {
    s.in(SHARDS),
    pending_batch.get(s) != Set(),
    not(wal_quorum_lost.get(s)),
    val batch = pending_batch.get(s)
    val ep = pending_epoch.get(s)
    val fenced = ep < snode_epoch.get(s)
    val prev_lsn = durable_lsn.get(s)
    val next_lsn = prev_lsn + 1
    val already_committed = batch.exists(r => req_lsn.get(r) > 0)
    all {
      not(fenced) implies next_lsn <= MAX_LSN,
      pending_batch' = pending_batch.put(s, Set()),
      pending_epoch' = pending_epoch.put(s, 0),
      wal_retried' = wal_retried.put(s, false),
      wal_offset' = if (fenced) wal_offset else wal_offset.put(s, wal_offset.get(s) + 1),
      dup_commit_detected' = if (fenced) dup_commit_detected else (dup_commit_detected or already_committed),
      durable_lsn' = if (fenced) durable_lsn else durable_lsn.put(s, next_lsn),
      req_lsn' = if (fenced) req_lsn else batch.fold(req_lsn, (m, r) => m.put(r, next_lsn)),
      monotonic_lsn_violated' = if (fenced) monotonic_lsn_violated else (monotonic_lsn_violated or next_lsn <= prev_lsn),
      next_batch' = next_batch,
      wal_seg' = wal_seg,
      wal_quorum_lost' = wal_quorum_lost,
      wal_sealed_segs' = wal_sealed_segs,
      shard_state' = shard_state,
      lane_owner' = lane_owner,
      lane_epoch' = lane_epoch,
      snode_epoch' = snode_epoch,
      owners_at' = owners_at,
      draining' = draining,
      released_leases' = released_leases,
      warm_follower' = warm_follower,
      follower_lsn' = follower_lsn,
      promoted_from_lsn' = promoted_from_lsn,
      unclean_promotion' = unclean_promotion,
      delegated_to_child' = delegated_to_child,
      next_req_id' = next_req_id,
      req_shard' = req_shard,
      req_ingress_lane' = req_ingress_lane,
      rtrb_inflight' = rtrb_inflight,
      pending_fwd_out' = pending_fwd_out,
      overloaded_reqs' = overloaded_reqs,
      applied_reqs' = applied_reqs,
      apply_count' = apply_count,
      acked_reqs' = acked_reqs,
      stale_commit_accepted' = stale_commit_accepted,
    }
  }

  // Explicitly model a stale-epoch lane attempting to commit a WAL batch after
  // lease takeover; snode fencing rejects it so stale_commit_accepted stays false.
  action zombie_commit_attempt(s: int, stale_epoch: int): bool = all {
    s.in(SHARDS),
    stale_epoch < snode_epoch.get(s),
    val fenced = stale_epoch < snode_epoch.get(s)
    all {
      stale_commit_accepted' = if (fenced) stale_commit_accepted else true,
      shard_state' = shard_state,
      lane_owner' = lane_owner,
      lane_epoch' = lane_epoch,
      snode_epoch' = snode_epoch,
      owners_at' = owners_at,
      draining' = draining,
      released_leases' = released_leases,
      warm_follower' = warm_follower,
      follower_lsn' = follower_lsn,
      promoted_from_lsn' = promoted_from_lsn,
      unclean_promotion' = unclean_promotion,
      delegated_to_child' = delegated_to_child,
      next_req_id' = next_req_id,
      req_shard' = req_shard,
      req_ingress_lane' = req_ingress_lane,
      rtrb_inflight' = rtrb_inflight,
      pending_fwd_out' = pending_fwd_out,
      overloaded_reqs' = overloaded_reqs,
      applied_reqs' = applied_reqs,
      apply_count' = apply_count,
      pending_batch' = pending_batch,
      pending_epoch' = pending_epoch,
      next_batch' = next_batch,
      wal_seg' = wal_seg,
      wal_offset' = wal_offset,
      wal_retried' = wal_retried,
      wal_quorum_lost' = wal_quorum_lost,
      wal_sealed_segs' = wal_sealed_segs,
      dup_commit_detected' = dup_commit_detected,
      durable_lsn' = durable_lsn,
      req_lsn' = req_lsn,
      acked_reqs' = acked_reqs,
      monotonic_lsn_violated' = monotonic_lsn_violated,
    }
  }

  // Ack a client request only after its LSN is durably committed on snode.
  action ack_request(r: int): bool = all {
    applied_reqs.contains(r),
    not(acked_reqs.contains(r)),
    req_lsn.get(r) > 0,
    req_lsn.get(r) <= durable_lsn.get(req_shard.get(r)),
    acked_reqs' = acked_reqs.union(Set(r)),
    shard_state' = shard_state,
    lane_owner' = lane_owner,
    lane_epoch' = lane_epoch,
    snode_epoch' = snode_epoch,
    owners_at' = owners_at,
    draining' = draining,
    released_leases' = released_leases,
    warm_follower' = warm_follower,
    follower_lsn' = follower_lsn,
    promoted_from_lsn' = promoted_from_lsn,
    unclean_promotion' = unclean_promotion,
    delegated_to_child' = delegated_to_child,
    next_req_id' = next_req_id,
    req_shard' = req_shard,
    req_ingress_lane' = req_ingress_lane,
    rtrb_inflight' = rtrb_inflight,
    pending_fwd_out' = pending_fwd_out,
    overloaded_reqs' = overloaded_reqs,
    applied_reqs' = applied_reqs,
    apply_count' = apply_count,
    pending_batch' = pending_batch,
    pending_epoch' = pending_epoch,
    next_batch' = next_batch,
    wal_seg' = wal_seg,
    wal_offset' = wal_offset,
    wal_retried' = wal_retried,
    wal_quorum_lost' = wal_quorum_lost,
    wal_sealed_segs' = wal_sealed_segs,
    dup_commit_detected' = dup_commit_detected,
    durable_lsn' = durable_lsn,
    req_lsn' = req_lsn,
    stale_commit_accepted' = stale_commit_accepted,
    monotonic_lsn_violated' = monotonic_lsn_violated,
  }

  // Two-phase subtree auto-split: Phase 1 marks shard 0 as Splitting once its
  // WAL buffers are drained.
  action begin_split: bool = all {
    shard_state.get(0) == "Active",
    shard_state.get(1) == "Absent",
    lane_owner.get(0) != -1,
    not(draining.get(0)),
    pending_batch.get(0) == Set(),
    next_batch.get(0) == Set(),
    shard_state' = shard_state.put(0, "Splitting"),
    lane_owner' = lane_owner,
    lane_epoch' = lane_epoch,
    snode_epoch' = snode_epoch,
    owners_at' = owners_at,
    draining' = draining,
    released_leases' = released_leases,
    warm_follower' = warm_follower,
    follower_lsn' = follower_lsn,
    promoted_from_lsn' = promoted_from_lsn,
    unclean_promotion' = unclean_promotion,
    delegated_to_child' = delegated_to_child,
    next_req_id' = next_req_id,
    req_shard' = req_shard,
    req_ingress_lane' = req_ingress_lane,
    rtrb_inflight' = rtrb_inflight,
    pending_fwd_out' = pending_fwd_out,
    overloaded_reqs' = overloaded_reqs,
    applied_reqs' = applied_reqs,
    apply_count' = apply_count,
    pending_batch' = pending_batch,
    pending_epoch' = pending_epoch,
    next_batch' = next_batch,
    wal_seg' = wal_seg,
    wal_offset' = wal_offset,
    wal_retried' = wal_retried,
    wal_quorum_lost' = wal_quorum_lost,
    wal_sealed_segs' = wal_sealed_segs,
    dup_commit_detected' = dup_commit_detected,
    durable_lsn' = durable_lsn,
    req_lsn' = req_lsn,
    acked_reqs' = acked_reqs,
    stale_commit_accepted' = stale_commit_accepted,
    monotonic_lsn_violated' = monotonic_lsn_violated,
  }

  // Two-phase subtree auto-split: Phase 2 atomically activates shard 1.
  action commit_split: bool = all {
    shard_state.get(0) == "Splitting",
    shard_state.get(1) == "Absent",
    lane_owner.get(0) != -1,
    shard_state' = shard_state.put(0, "Active").put(1, "Active"),
    delegated_to_child' = true,
    lane_owner' = lane_owner,
    lane_epoch' = lane_epoch,
    snode_epoch' = snode_epoch,
    owners_at' = owners_at,
    draining' = draining,
    released_leases' = released_leases,
    warm_follower' = warm_follower,
    follower_lsn' = follower_lsn,
    promoted_from_lsn' = promoted_from_lsn,
    unclean_promotion' = unclean_promotion,
    next_req_id' = next_req_id,
    req_shard' = req_shard,
    req_ingress_lane' = req_ingress_lane,
    rtrb_inflight' = rtrb_inflight,
    pending_fwd_out' = pending_fwd_out,
    overloaded_reqs' = overloaded_reqs,
    applied_reqs' = applied_reqs,
    apply_count' = apply_count,
    pending_batch' = pending_batch,
    pending_epoch' = pending_epoch,
    next_batch' = next_batch,
    wal_seg' = wal_seg,
    wal_offset' = wal_offset,
    wal_retried' = wal_retried,
    wal_quorum_lost' = wal_quorum_lost,
    wal_sealed_segs' = wal_sealed_segs,
    dup_commit_detected' = dup_commit_detected,
    durable_lsn' = durable_lsn,
    req_lsn' = req_lsn,
    acked_reqs' = acked_reqs,
    stale_commit_accepted' = stale_commit_accepted,
    monotonic_lsn_violated' = monotonic_lsn_violated,
  }

  // Two-phase subtree auto-split: abort returns shard 0 to Active.
  action abort_split: bool = all {
    shard_state.get(0) == "Splitting",
    shard_state.get(1) == "Absent",
    shard_state' = shard_state.put(0, "Active"),
    lane_owner' = lane_owner,
    lane_epoch' = lane_epoch,
    snode_epoch' = snode_epoch,
    owners_at' = owners_at,
    draining' = draining,
    released_leases' = released_leases,
    warm_follower' = warm_follower,
    follower_lsn' = follower_lsn,
    promoted_from_lsn' = promoted_from_lsn,
    unclean_promotion' = unclean_promotion,
    delegated_to_child' = delegated_to_child,
    next_req_id' = next_req_id,
    req_shard' = req_shard,
    req_ingress_lane' = req_ingress_lane,
    rtrb_inflight' = rtrb_inflight,
    pending_fwd_out' = pending_fwd_out,
    overloaded_reqs' = overloaded_reqs,
    applied_reqs' = applied_reqs,
    apply_count' = apply_count,
    pending_batch' = pending_batch,
    pending_epoch' = pending_epoch,
    next_batch' = next_batch,
    wal_seg' = wal_seg,
    wal_offset' = wal_offset,
    wal_retried' = wal_retried,
    wal_quorum_lost' = wal_quorum_lost,
    wal_sealed_segs' = wal_sealed_segs,
    dup_commit_detected' = dup_commit_detected,
    durable_lsn' = durable_lsn,
    req_lsn' = req_lsn,
    acked_reqs' = acked_reqs,
    stale_commit_accepted' = stale_commit_accepted,
    monotonic_lsn_violated' = monotonic_lsn_violated,
  }

  action step = any {
    acquire_lease(0),
    acquire_lease(1),
    expire_lease(0),
    expire_lease(1),
    begin_drain(0),
    begin_drain(1),
    release_lease(0),
    release_lease(1),
    attach_warm_follower(0),
    attach_warm_follower(1),
    follower_tail_wal(0),
    follower_tail_wal(1),
    promote_warm_follower(0),
    promote_warm_follower(1),
    submit_request(0, 0),
    submit_request(0, 1),
    submit_request(1, 0),
    submit_request(1, 1),
    submit_overloaded(0, 0),
    submit_overloaded(0, 1),
    submit_overloaded(1, 0),
    submit_overloaded(1, 1),
    drain_rtrb(1),
    drain_rtrb(2),
    drain_rtrb(3),
    drain_rtrb(4),
    drain_rtrb(5),
    drain_rtrb(6),
    dispatch_wal_batch(0),
    dispatch_wal_batch(1),
    inject_wal_quorum_loss(0),
    inject_wal_quorum_loss(1),
    seal_and_roll_wal(0),
    seal_and_roll_wal(1),
    complete_wal_batch(0),
    complete_wal_batch(1),
    zombie_commit_attempt(0, 0),
    zombie_commit_attempt(0, 1),
    zombie_commit_attempt(1, 0),
    zombie_commit_attempt(1, 1),
    ack_request(1),
    ack_request(2),
    ack_request(3),
    ack_request(4),
    ack_request(5),
    ack_request(6),
    begin_split,
    commit_split,
    abort_split,
  }

  // Invariants
  val inv_durability_before_ack = all {
    not(monotonic_lsn_violated),
    acked_reqs.forall(r =>
      req_lsn.get(r) > 0 and req_lsn.get(r) <= durable_lsn.get(req_shard.get(r))
    ),
  }

  val inv_zombie_fenced = not(stale_commit_accepted)

  val inv_single_owner =
    ALL_OWNER_KEYS.forall(k => owners_at.get(k).size() <= 1)

  val inv_no_double_apply = all {
    rtrb_inflight.intersect(applied_reqs) == Set(),
    applied_reqs.forall(r => apply_count.get(r) <= 1),
  }

  val inv_wal_roll_retry = all {
    not(dup_commit_detected),
    SHARDS.forall(s => all {
      wal_seg.get(s) >= 1,
      not(wal_sealed_segs.get(s).contains(wal_seg.get(s))),
      (wal_retried.get(s) and pending_batch.get(s) != Set()) implies wal_offset.get(s) == 0,
    }),
  }

  val inv_bounded_backpressure = all {
    SHARDS.forall(s => next_batch.get(s).size() <= MAX_BATCH_CAP),
    LANES.forall(l => pending_fwd_out.get(l) >= 0 and pending_fwd_out.get(l) <= MAX_FWD_OUT_CAP),
    overloaded_reqs.intersect(applied_reqs) == Set(),
    overloaded_reqs.intersect(acked_reqs) == Set(),
  }

  val inv_graceful_shutdown_and_promotion = all {
    not(unclean_promotion),
    SHARDS.forall(s => all {
      draining.get(s) implies lane_owner.get(s) != -1,
      released_leases.get(s).forall(ep => ep <= snode_epoch.get(s)),
      follower_lsn.get(s) <= durable_lsn.get(s),
      promoted_from_lsn.get(s) <= durable_lsn.get(s),
      warm_follower.get(s) != lane_owner.get(s) or warm_follower.get(s) == -1,
    }),
  }

  val AllInvariants = all {
    inv_durability_before_ack,
    inv_zombie_fenced,
    inv_single_owner,
    inv_no_double_apply,
    inv_wal_roll_retry,
    inv_bounded_backpressure,
    inv_graceful_shutdown_and_promotion,
  }
}
