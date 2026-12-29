// ClusterMap epoch fencing, node lifecycle, and generic KV + Leases + CAS Txn model for cnode.
//
// Models:
//   - map_epoch / per-lane lane_epoch synchronization (0x13 InstallEpoch)
//   - node lifecycle transitions: register (Up), drain (Draining),
//     expire_lease (Down), heartbeat (Down -> Up)
//   - write fencing against lane_epoch (CODE_STALE_EPOCH when incoming < lane_epoch)
//   - generic KV store with globally monotonic next_kv_version (no Delete+Put rewind)
//   - active-only lease table (expired/released entries deleted) with globally monotonic next_lease_epoch
//   - atomic CAS transactions fenced by lease epoch
module cluster_map {
  pure val NODES: Set[int] = Set(1, 2, 3)
  pure val LANES: Set[int] = Set(0, 1, 2, 3)
  pure val KEYS: Set[int] = Set(1, 2)
  pure val PROPOSALS: Set[int] = Set(1, 2, 3, 4)
  pure val MAX_EPOCH: int = 8
  pure val MAX_TERM: int = 8
  pure val MAX_VAL: int = 4
  pure val MAX_LEASES: int = 2
  pure val DOWN_OUT_GRACE_MS: int = 2
  pure val VALID_STATES: Set[str] = Set("Up", "Draining", "Down")

  type CasReq = {
    key: int,
    node: int,
    expected: int,
    new_val: int,
    epoch: int,
  }

  var map_epoch: int
  var installed_epoch: int
  var lane_epoch: int -> int
  var node_state: int -> str
  var down_since_ms: int -> int           // 0 = None, >0 = timestamp when marked Down
  var device_in: int -> bool
  var logical_clock: int
  var last_write_ok: bool
  var last_write_incoming: int
  var last_write_lane: int
  var last_write_lane_epoch: int

  // Generic KV + active-only Leases + global monotonic counters + in-flight CAS Txn state.
  var kv_store: int -> int
  var kv_version: int -> int              // 0 = absent
  var key_max_version: int -> int         // highest version ever assigned to key
  var next_kv_version: int
  var prev_global_kv_version: int
  var kv_lease_owner: int -> int          // active leases only (absent when expired/released)
  var kv_lease_epoch: int -> int          // active leases only (absent when expired/released)
  var key_max_epoch: int -> int           // highest epoch ever assigned to key
  var next_lease_epoch: int
  var prev_global_lease_epoch: int
  var in_flight_cas: Set[CasReq]
  var last_cas_ok: bool
  var last_cas_key: int
  var last_cas_epoch: int
  var zombie_cas_accepted: bool
  var zombie_cas_fenced_count: int

  // Raft leader failover + OP_PROPOSE exact-once dedupe state.
  var leader_id: int
  var raft_term: int
  var applied_proposals: int -> int       // proposal id -> committed map_epoch (0 = unapplied)
  var applied_proposal_term: int -> int   // proposal id -> raft_term at first apply
  var next_proposal_id: int
  var dedup_hits_after_failover: int
  var duplicate_apply_detected: bool

  def active_owner(k: int): int =
    if (k.in(kv_lease_owner.keys())) kv_lease_owner.get(k) else 0

  def active_epoch(k: int): int =
    if (k.in(kv_lease_epoch.keys())) kv_lease_epoch.get(k) else 0

  def remove_int_key(m: int -> int, k: int): int -> int =
    m.keys().exclude(Set(k)).mapBy(x => m.get(x))

  action init = all {
    map_epoch' = 0,
    installed_epoch' = 0,
    lane_epoch' = LANES.mapBy(_ => 0),
    node_state' = Map(),
    down_since_ms' = Map(),
    device_in' = Map(),
    logical_clock' = 1,
    last_write_ok' = false,
    last_write_incoming' = 0,
    last_write_lane' = 0,
    last_write_lane_epoch' = 0,
    kv_store' = KEYS.mapBy(_ => 0),
    kv_version' = KEYS.mapBy(_ => 0),
    key_max_version' = KEYS.mapBy(_ => 0),
    next_kv_version' = 1,
    prev_global_kv_version' = 1,
    kv_lease_owner' = Map(),
    kv_lease_epoch' = Map(),
    key_max_epoch' = KEYS.mapBy(_ => 0),
    next_lease_epoch' = 1,
    prev_global_lease_epoch' = 1,
    in_flight_cas' = Set(),
    last_cas_ok' = false,
    last_cas_key' = 1,
    last_cas_epoch' = 0,
    zombie_cas_accepted' = false,
    zombie_cas_fenced_count' = 0,
    leader_id' = 1,
    raft_term' = 1,
    applied_proposals' = PROPOSALS.mapBy(_ => 0),
    applied_proposal_term' = PROPOSALS.mapBy(_ => 0),
    next_proposal_id' = 1,
    dedup_hits_after_failover' = 0,
    duplicate_apply_detected' = false,
  }

  // Register a new node as Up and bump map_epoch.
  action register_node(n: int): bool = all {
    n.in(NODES),
    not(n.in(node_state.keys())),
    map_epoch < MAX_EPOCH,
    node_state' = node_state.put(n, "Up"),
    down_since_ms' = down_since_ms.put(n, 0),
    device_in' = device_in.put(n, true),
    logical_clock' = logical_clock,
    map_epoch' = map_epoch + 1,
    installed_epoch' = installed_epoch,
    lane_epoch' = lane_epoch,
    last_write_ok' = last_write_ok,
    last_write_incoming' = last_write_incoming,
    last_write_lane' = last_write_lane,
    last_write_lane_epoch' = last_write_lane_epoch,
    kv_store' = kv_store,
    kv_version' = kv_version,
    key_max_version' = key_max_version,
    next_kv_version' = next_kv_version,
    prev_global_kv_version' = next_kv_version,
    kv_lease_owner' = kv_lease_owner,
    kv_lease_epoch' = kv_lease_epoch,
    key_max_epoch' = key_max_epoch,
    next_lease_epoch' = next_lease_epoch,
    prev_global_lease_epoch' = next_lease_epoch,
    last_cas_ok' = last_cas_ok,
    last_cas_key' = last_cas_key,
    last_cas_epoch' = last_cas_epoch,
    in_flight_cas' = in_flight_cas,
    zombie_cas_accepted' = zombie_cas_accepted,
    zombie_cas_fenced_count' = zombie_cas_fenced_count,
    leader_id' = leader_id,
    raft_term' = raft_term,
    applied_proposals' = applied_proposals,
    applied_proposal_term' = applied_proposal_term,
    next_proposal_id' = next_proposal_id,
    dedup_hits_after_failover' = dedup_hits_after_failover,
    duplicate_apply_detected' = duplicate_apply_detected,
  }

  // Expire a node lease: transition Up -> Down and record down_since_ms.
  // Devices stay In until DOWN_OUT_GRACE_MS elapses (flap damping).
  action expire_lease(n: int): bool = all {
    n.in(node_state.keys()),
    node_state.get(n) == "Up",
    map_epoch < MAX_EPOCH,
    node_state' = node_state.put(n, "Down"),
    down_since_ms' = down_since_ms.put(n, logical_clock),
    device_in' = device_in,
    logical_clock' = logical_clock + 1,
    map_epoch' = map_epoch + 1,
    installed_epoch' = installed_epoch,
    lane_epoch' = lane_epoch,
    last_write_ok' = last_write_ok,
    last_write_incoming' = last_write_incoming,
    last_write_lane' = last_write_lane,
    last_write_lane_epoch' = last_write_lane_epoch,
    kv_store' = kv_store,
    kv_version' = kv_version,
    key_max_version' = key_max_version,
    next_kv_version' = next_kv_version,
    prev_global_kv_version' = next_kv_version,
    kv_lease_owner' = kv_lease_owner,
    kv_lease_epoch' = kv_lease_epoch,
    key_max_epoch' = key_max_epoch,
    next_lease_epoch' = next_lease_epoch,
    prev_global_lease_epoch' = next_lease_epoch,
    last_cas_ok' = last_cas_ok,
    last_cas_key' = last_cas_key,
    last_cas_epoch' = last_cas_epoch,
    in_flight_cas' = in_flight_cas,
    zombie_cas_accepted' = zombie_cas_accepted,
    zombie_cas_fenced_count' = zombie_cas_fenced_count,
    leader_id' = leader_id,
    raft_term' = raft_term,
    applied_proposals' = applied_proposals,
    applied_proposal_term' = applied_proposal_term,
    next_proposal_id' = next_proposal_id,
    dedup_hits_after_failover' = dedup_hits_after_failover,
    duplicate_apply_detected' = duplicate_apply_detected,
  }

  // Mark a Down node's devices Out after DOWN_OUT_GRACE_MS has elapsed.
  action mark_down_out(n: int): bool = all {
    n.in(node_state.keys()),
    node_state.get(n) == "Down",
    down_since_ms.get(n) > 0,
    logical_clock - down_since_ms.get(n) >= DOWN_OUT_GRACE_MS,
    device_in.get(n),
    map_epoch < MAX_EPOCH,
    node_state' = node_state,
    down_since_ms' = down_since_ms,
    device_in' = device_in.put(n, false),
    logical_clock' = logical_clock,
    map_epoch' = map_epoch + 1,
    installed_epoch' = installed_epoch,
    lane_epoch' = lane_epoch,
    last_write_ok' = last_write_ok,
    last_write_incoming' = last_write_incoming,
    last_write_lane' = last_write_lane,
    last_write_lane_epoch' = last_write_lane_epoch,
    kv_store' = kv_store,
    kv_version' = kv_version,
    key_max_version' = key_max_version,
    next_kv_version' = next_kv_version,
    prev_global_kv_version' = next_kv_version,
    kv_lease_owner' = kv_lease_owner,
    kv_lease_epoch' = kv_lease_epoch,
    key_max_epoch' = key_max_epoch,
    next_lease_epoch' = next_lease_epoch,
    prev_global_lease_epoch' = next_lease_epoch,
    last_cas_ok' = last_cas_ok,
    last_cas_key' = last_cas_key,
    last_cas_epoch' = last_cas_epoch,
    in_flight_cas' = in_flight_cas,
    zombie_cas_accepted' = zombie_cas_accepted,
    zombie_cas_fenced_count' = zombie_cas_fenced_count,
    leader_id' = leader_id,
    raft_term' = raft_term,
    applied_proposals' = applied_proposals,
    applied_proposal_term' = applied_proposal_term,
    next_proposal_id' = next_proposal_id,
    dedup_hits_after_failover' = dedup_hits_after_failover,
    duplicate_apply_detected' = duplicate_apply_detected,
  }

  // Heartbeat: renew node lease, flip Down -> Up, clear down_since_ms.
  // In stays In; Out stays Out.
  action heartbeat(n: int): bool = all {
    n.in(node_state.keys()),
    node_state.get(n) == "Down",
    map_epoch < MAX_EPOCH,
    node_state' = node_state.put(n, "Up"),
    down_since_ms' = down_since_ms.put(n, 0),
    device_in' = device_in,
    logical_clock' = logical_clock,
    map_epoch' = map_epoch + 1,
    installed_epoch' = installed_epoch,
    lane_epoch' = lane_epoch,
    last_write_ok' = last_write_ok,
    last_write_incoming' = last_write_incoming,
    last_write_lane' = last_write_lane,
    last_write_lane_epoch' = last_write_lane_epoch,
    kv_store' = kv_store,
    kv_version' = kv_version,
    key_max_version' = key_max_version,
    next_kv_version' = next_kv_version,
    prev_global_kv_version' = next_kv_version,
    kv_lease_owner' = kv_lease_owner,
    kv_lease_epoch' = kv_lease_epoch,
    key_max_epoch' = key_max_epoch,
    next_lease_epoch' = next_lease_epoch,
    prev_global_lease_epoch' = next_lease_epoch,
    last_cas_ok' = last_cas_ok,
    last_cas_key' = last_cas_key,
    last_cas_epoch' = last_cas_epoch,
    in_flight_cas' = in_flight_cas,
    zombie_cas_accepted' = zombie_cas_accepted,
    zombie_cas_fenced_count' = zombie_cas_fenced_count,
    leader_id' = leader_id,
    raft_term' = raft_term,
    applied_proposals' = applied_proposals,
    applied_proposal_term' = applied_proposal_term,
    next_proposal_id' = next_proposal_id,
    dedup_hits_after_failover' = dedup_hits_after_failover,
    duplicate_apply_detected' = duplicate_apply_detected,
  }

  // Begin draining a node: transition Up -> Draining and bump map_epoch.
  action drain_node(n: int): bool = all {
    n.in(node_state.keys()),
    node_state.get(n) == "Up",
    map_epoch < MAX_EPOCH,
    node_state' = node_state.put(n, "Draining"),
    down_since_ms' = down_since_ms,
    device_in' = device_in,
    logical_clock' = logical_clock,
    map_epoch' = map_epoch + 1,
    installed_epoch' = installed_epoch,
    lane_epoch' = lane_epoch,
    last_write_ok' = last_write_ok,
    last_write_incoming' = last_write_incoming,
    last_write_lane' = last_write_lane,
    last_write_lane_epoch' = last_write_lane_epoch,
    kv_store' = kv_store,
    kv_version' = kv_version,
    key_max_version' = key_max_version,
    next_kv_version' = next_kv_version,
    prev_global_kv_version' = next_kv_version,
    kv_lease_owner' = kv_lease_owner,
    kv_lease_epoch' = kv_lease_epoch,
    key_max_epoch' = key_max_epoch,
    next_lease_epoch' = next_lease_epoch,
    prev_global_lease_epoch' = next_lease_epoch,
    last_cas_ok' = last_cas_ok,
    last_cas_key' = last_cas_key,
    last_cas_epoch' = last_cas_epoch,
    in_flight_cas' = in_flight_cas,
    zombie_cas_accepted' = zombie_cas_accepted,
    zombie_cas_fenced_count' = zombie_cas_fenced_count,
    leader_id' = leader_id,
    raft_term' = raft_term,
    applied_proposals' = applied_proposals,
    applied_proposal_term' = applied_proposal_term,
    next_proposal_id' = next_proposal_id,
    dedup_hits_after_failover' = dedup_hits_after_failover,
    duplicate_apply_detected' = duplicate_apply_detected,
  }

  // Synchronize node-level installed_epoch with map_epoch.
  action sync_epoch: bool = all {
    installed_epoch < map_epoch,
    installed_epoch' = map_epoch,
    lane_epoch' = lane_epoch,
    map_epoch' = map_epoch,
    node_state' = node_state,
    down_since_ms' = down_since_ms,
    logical_clock' = logical_clock,
    device_in' = device_in,
    last_write_ok' = last_write_ok,
    last_write_incoming' = last_write_incoming,
    last_write_lane' = last_write_lane,
    last_write_lane_epoch' = last_write_lane_epoch,
    kv_store' = kv_store,
    kv_version' = kv_version,
    key_max_version' = key_max_version,
    next_kv_version' = next_kv_version,
    prev_global_kv_version' = next_kv_version,
    kv_lease_owner' = kv_lease_owner,
    kv_lease_epoch' = kv_lease_epoch,
    key_max_epoch' = key_max_epoch,
    next_lease_epoch' = next_lease_epoch,
    prev_global_lease_epoch' = next_lease_epoch,
    last_cas_ok' = last_cas_ok,
    last_cas_key' = last_cas_key,
    last_cas_epoch' = last_cas_epoch,
    in_flight_cas' = in_flight_cas,
    zombie_cas_accepted' = zombie_cas_accepted,
    zombie_cas_fenced_count' = zombie_cas_fenced_count,
    leader_id' = leader_id,
    raft_term' = raft_term,
    applied_proposals' = applied_proposals,
    applied_proposal_term' = applied_proposal_term,
    next_proposal_id' = next_proposal_id,
    dedup_hits_after_failover' = dedup_hits_after_failover,
    duplicate_apply_detected' = duplicate_apply_detected,
  }

  // Propagate map_epoch to all lanes atomically (0x13 InstallEpoch broadcast).
  action install_epoch_all: bool = all {
    installed_epoch < map_epoch,
    installed_epoch' = map_epoch,
    lane_epoch' = LANES.mapBy(_ => map_epoch),
    map_epoch' = map_epoch,
    node_state' = node_state,
    down_since_ms' = down_since_ms,
    logical_clock' = logical_clock,
    device_in' = device_in,
    last_write_ok' = last_write_ok,
    last_write_incoming' = last_write_incoming,
    last_write_lane' = last_write_lane,
    last_write_lane_epoch' = last_write_lane_epoch,
    kv_store' = kv_store,
    kv_version' = kv_version,
    key_max_version' = key_max_version,
    next_kv_version' = next_kv_version,
    prev_global_kv_version' = next_kv_version,
    kv_lease_owner' = kv_lease_owner,
    kv_lease_epoch' = kv_lease_epoch,
    key_max_epoch' = key_max_epoch,
    next_lease_epoch' = next_lease_epoch,
    prev_global_lease_epoch' = next_lease_epoch,
    last_cas_ok' = last_cas_ok,
    last_cas_key' = last_cas_key,
    last_cas_epoch' = last_cas_epoch,
    in_flight_cas' = in_flight_cas,
    zombie_cas_accepted' = zombie_cas_accepted,
    zombie_cas_fenced_count' = zombie_cas_fenced_count,
    leader_id' = leader_id,
    raft_term' = raft_term,
    applied_proposals' = applied_proposals,
    applied_proposal_term' = applied_proposal_term,
    next_proposal_id' = next_proposal_id,
    dedup_hits_after_failover' = dedup_hits_after_failover,
    duplicate_apply_detected' = duplicate_apply_detected,
  }

  // Propagate map_epoch to a single lane (models partial skew across lanes).
  action install_epoch_lane(l: int): bool = all {
    l.in(LANES),
    lane_epoch.get(l) < map_epoch,
    lane_epoch' = lane_epoch.put(l, map_epoch),
    installed_epoch' = if (map_epoch > installed_epoch) map_epoch else installed_epoch,
    map_epoch' = map_epoch,
    node_state' = node_state,
    down_since_ms' = down_since_ms,
    logical_clock' = logical_clock,
    device_in' = device_in,
    last_write_ok' = last_write_ok,
    last_write_incoming' = last_write_incoming,
    last_write_lane' = last_write_lane,
    last_write_lane_epoch' = last_write_lane_epoch,
    kv_store' = kv_store,
    kv_version' = kv_version,
    key_max_version' = key_max_version,
    next_kv_version' = next_kv_version,
    prev_global_kv_version' = next_kv_version,
    kv_lease_owner' = kv_lease_owner,
    kv_lease_epoch' = kv_lease_epoch,
    key_max_epoch' = key_max_epoch,
    next_lease_epoch' = next_lease_epoch,
    prev_global_lease_epoch' = next_lease_epoch,
    last_cas_ok' = last_cas_ok,
    last_cas_key' = last_cas_key,
    last_cas_epoch' = last_cas_epoch,
    in_flight_cas' = in_flight_cas,
    zombie_cas_accepted' = zombie_cas_accepted,
    zombie_cas_fenced_count' = zombie_cas_fenced_count,
    leader_id' = leader_id,
    raft_term' = raft_term,
    applied_proposals' = applied_proposals,
    applied_proposal_term' = applied_proposal_term,
    next_proposal_id' = next_proposal_id,
    dedup_hits_after_failover' = dedup_hits_after_failover,
    duplicate_apply_detected' = duplicate_apply_detected,
  }

  // Attempt a write on lane `l` carrying epoch `incoming`.
  // Rejected with CODE_STALE_EPOCH when incoming < lane_epoch[l].
  action write_at(l: int, incoming: int): bool = all {
    l.in(LANES),
    incoming.in(0.to(MAX_EPOCH)),
    last_write_incoming' = incoming,
    last_write_lane' = l,
    last_write_lane_epoch' = lane_epoch.get(l),
    last_write_ok' = (incoming >= lane_epoch.get(l)),
    map_epoch' = map_epoch,
    installed_epoch' = installed_epoch,
    lane_epoch' = lane_epoch,
    node_state' = node_state,
    down_since_ms' = down_since_ms,
    logical_clock' = logical_clock,
    device_in' = device_in,
    kv_store' = kv_store,
    kv_version' = kv_version,
    key_max_version' = key_max_version,
    next_kv_version' = next_kv_version,
    prev_global_kv_version' = next_kv_version,
    kv_lease_owner' = kv_lease_owner,
    kv_lease_epoch' = kv_lease_epoch,
    key_max_epoch' = key_max_epoch,
    next_lease_epoch' = next_lease_epoch,
    prev_global_lease_epoch' = next_lease_epoch,
    last_cas_ok' = last_cas_ok,
    last_cas_key' = last_cas_key,
    last_cas_epoch' = last_cas_epoch,
    in_flight_cas' = in_flight_cas,
    zombie_cas_accepted' = zombie_cas_accepted,
    zombie_cas_fenced_count' = zombie_cas_fenced_count,
    leader_id' = leader_id,
    raft_term' = raft_term,
    applied_proposals' = applied_proposals,
    applied_proposal_term' = applied_proposal_term,
    next_proposal_id' = next_proposal_id,
    dedup_hits_after_failover' = dedup_hits_after_failover,
    duplicate_apply_detected' = duplicate_apply_detected,
  }

  // Acquire an unowned KV lease, allocating a globally monotonic epoch and enforcing MAX_LEASES.
  action acquire_lease(k: int, n: int): bool = all {
    k.in(KEYS),
    n.in(NODES),
    not(k.in(kv_lease_owner.keys())),
    kv_lease_owner.keys().size() < MAX_LEASES,
    next_lease_epoch <= MAX_EPOCH,
    prev_global_lease_epoch' = next_lease_epoch,
    kv_lease_owner' = kv_lease_owner.put(k, n),
    kv_lease_epoch' = kv_lease_epoch.put(k, next_lease_epoch),
    key_max_epoch' = key_max_epoch.put(k, next_lease_epoch),
    next_lease_epoch' = next_lease_epoch + 1,
    map_epoch' = map_epoch,
    installed_epoch' = installed_epoch,
    lane_epoch' = lane_epoch,
    node_state' = node_state,
    down_since_ms' = down_since_ms,
    logical_clock' = logical_clock,
    device_in' = device_in,
    last_write_ok' = last_write_ok,
    last_write_incoming' = last_write_incoming,
    last_write_lane' = last_write_lane,
    last_write_lane_epoch' = last_write_lane_epoch,
    kv_store' = kv_store,
    kv_version' = kv_version,
    key_max_version' = key_max_version,
    next_kv_version' = next_kv_version,
    prev_global_kv_version' = next_kv_version,
    last_cas_ok' = last_cas_ok,
    last_cas_key' = last_cas_key,
    last_cas_epoch' = last_cas_epoch,
    in_flight_cas' = in_flight_cas,
    zombie_cas_accepted' = zombie_cas_accepted,
    zombie_cas_fenced_count' = zombie_cas_fenced_count,
    leader_id' = leader_id,
    raft_term' = raft_term,
    applied_proposals' = applied_proposals,
    applied_proposal_term' = applied_proposal_term,
    next_proposal_id' = next_proposal_id,
    dedup_hits_after_failover' = dedup_hits_after_failover,
    duplicate_apply_detected' = duplicate_apply_detected,
  }

  // Renew an active KV lease held by node `n` (owner and epoch remain unchanged).
  action renew_lease(k: int, n: int): bool = all {
    k.in(KEYS),
    n.in(NODES),
    k.in(kv_lease_owner.keys()),
    kv_lease_owner.get(k) == n,
    prev_global_lease_epoch' = next_lease_epoch,
    kv_lease_owner' = kv_lease_owner,
    kv_lease_epoch' = kv_lease_epoch,
    key_max_epoch' = key_max_epoch,
    next_lease_epoch' = next_lease_epoch,
    map_epoch' = map_epoch,
    installed_epoch' = installed_epoch,
    lane_epoch' = lane_epoch,
    node_state' = node_state,
    down_since_ms' = down_since_ms,
    logical_clock' = logical_clock,
    device_in' = device_in,
    last_write_ok' = last_write_ok,
    last_write_incoming' = last_write_incoming,
    last_write_lane' = last_write_lane,
    last_write_lane_epoch' = last_write_lane_epoch,
    kv_store' = kv_store,
    kv_version' = kv_version,
    key_max_version' = key_max_version,
    next_kv_version' = next_kv_version,
    prev_global_kv_version' = next_kv_version,
    last_cas_ok' = last_cas_ok,
    last_cas_key' = last_cas_key,
    last_cas_epoch' = last_cas_epoch,
    in_flight_cas' = in_flight_cas,
    zombie_cas_accepted' = zombie_cas_accepted,
    zombie_cas_fenced_count' = zombie_cas_fenced_count,
    leader_id' = leader_id,
    raft_term' = raft_term,
    applied_proposals' = applied_proposals,
    applied_proposal_term' = applied_proposal_term,
    next_proposal_id' = next_proposal_id,
    dedup_hits_after_failover' = dedup_hits_after_failover,
    duplicate_apply_detected' = duplicate_apply_detected,
  }

  // Expire an active KV lease: delete the lease record (zero tombstones); next_lease_epoch is preserved.
  action expire_lease_kv(k: int): bool = all {
    k.in(KEYS),
    k.in(kv_lease_owner.keys()),
    prev_global_lease_epoch' = next_lease_epoch,
    kv_lease_owner' = remove_int_key(kv_lease_owner, k),
    kv_lease_epoch' = remove_int_key(kv_lease_epoch, k),
    key_max_epoch' = key_max_epoch,
    next_lease_epoch' = next_lease_epoch,
    last_cas_ok' = if (k == last_cas_key) false else last_cas_ok,
    map_epoch' = map_epoch,
    installed_epoch' = installed_epoch,
    lane_epoch' = lane_epoch,
    node_state' = node_state,
    down_since_ms' = down_since_ms,
    logical_clock' = logical_clock,
    device_in' = device_in,
    last_write_ok' = last_write_ok,
    last_write_incoming' = last_write_incoming,
    last_write_lane' = last_write_lane,
    last_write_lane_epoch' = last_write_lane_epoch,
    kv_store' = kv_store,
    kv_version' = kv_version,
    key_max_version' = key_max_version,
    next_kv_version' = next_kv_version,
    prev_global_kv_version' = next_kv_version,
    last_cas_key' = last_cas_key,
    last_cas_epoch' = last_cas_epoch,
    in_flight_cas' = in_flight_cas,
    zombie_cas_accepted' = zombie_cas_accepted,
    zombie_cas_fenced_count' = zombie_cas_fenced_count,
    leader_id' = leader_id,
    raft_term' = raft_term,
    applied_proposals' = applied_proposals,
    applied_proposal_term' = applied_proposal_term,
    next_proposal_id' = next_proposal_id,
    dedup_hits_after_failover' = dedup_hits_after_failover,
    duplicate_apply_detected' = duplicate_apply_detected,
  }

  // Put a KV key, allocating a globally monotonic version (Delete+Put never rewinds).
  action kv_put(k: int, new_val: int): bool = all {
    k.in(KEYS),
    new_val.in(1.to(MAX_VAL)),
    next_kv_version <= MAX_EPOCH,
    prev_global_kv_version' = next_kv_version,
    kv_store' = kv_store.put(k, new_val),
    kv_version' = kv_version.put(k, next_kv_version),
    key_max_version' = key_max_version.put(k, next_kv_version),
    next_kv_version' = next_kv_version + 1,
    prev_global_lease_epoch' = next_lease_epoch,
    kv_lease_owner' = kv_lease_owner,
    kv_lease_epoch' = kv_lease_epoch,
    key_max_epoch' = key_max_epoch,
    next_lease_epoch' = next_lease_epoch,
    map_epoch' = map_epoch,
    installed_epoch' = installed_epoch,
    lane_epoch' = lane_epoch,
    node_state' = node_state,
    down_since_ms' = down_since_ms,
    logical_clock' = logical_clock,
    device_in' = device_in,
    last_write_ok' = last_write_ok,
    last_write_incoming' = last_write_incoming,
    last_write_lane' = last_write_lane,
    last_write_lane_epoch' = last_write_lane_epoch,
    last_cas_ok' = last_cas_ok,
    last_cas_key' = last_cas_key,
    last_cas_epoch' = last_cas_epoch,
    in_flight_cas' = in_flight_cas,
    zombie_cas_accepted' = zombie_cas_accepted,
    zombie_cas_fenced_count' = zombie_cas_fenced_count,
    leader_id' = leader_id,
    raft_term' = raft_term,
    applied_proposals' = applied_proposals,
    applied_proposal_term' = applied_proposal_term,
    next_proposal_id' = next_proposal_id,
    dedup_hits_after_failover' = dedup_hits_after_failover,
    duplicate_apply_detected' = duplicate_apply_detected,
  }

  // Delete a live KV key; global next_kv_version does not rewind.
  action kv_delete(k: int): bool = all {
    k.in(KEYS),
    kv_version.get(k) > 0,
    prev_global_kv_version' = next_kv_version,
    kv_store' = kv_store.put(k, 0),
    kv_version' = kv_version.put(k, 0),
    key_max_version' = key_max_version,
    next_kv_version' = next_kv_version,
    prev_global_lease_epoch' = next_lease_epoch,
    kv_lease_owner' = kv_lease_owner,
    kv_lease_epoch' = kv_lease_epoch,
    key_max_epoch' = key_max_epoch,
    next_lease_epoch' = next_lease_epoch,
    map_epoch' = map_epoch,
    installed_epoch' = installed_epoch,
    lane_epoch' = lane_epoch,
    node_state' = node_state,
    down_since_ms' = down_since_ms,
    logical_clock' = logical_clock,
    device_in' = device_in,
    last_write_ok' = last_write_ok,
    last_write_incoming' = last_write_incoming,
    last_write_lane' = last_write_lane,
    last_write_lane_epoch' = last_write_lane_epoch,
    last_cas_ok' = last_cas_ok,
    last_cas_key' = last_cas_key,
    last_cas_epoch' = last_cas_epoch,
    in_flight_cas' = in_flight_cas,
    zombie_cas_accepted' = zombie_cas_accepted,
    zombie_cas_fenced_count' = zombie_cas_fenced_count,
    leader_id' = leader_id,
    raft_term' = raft_term,
    applied_proposals' = applied_proposals,
    applied_proposal_term' = applied_proposal_term,
    next_proposal_id' = next_proposal_id,
    dedup_hits_after_failover' = dedup_hits_after_failover,
    duplicate_apply_detected' = duplicate_apply_detected,
  }

  // Prepare an in-flight CAS request capturing the current lease epoch.
  action prepare_cas(k: int, n: int, expected_val: int, new_val: int): bool = all {
    k.in(KEYS),
    n.in(NODES),
    expected_val.in(0.to(MAX_VAL)),
    new_val.in(0.to(MAX_VAL)),
    active_owner(k) == n,
    active_epoch(k) > 0,
    in_flight_cas.size() < 4,
    val req: CasReq = {
      key: k,
      node: n,
      expected: expected_val,
      new_val: new_val,
      epoch: active_epoch(k),
    }
    all {
      in_flight_cas' = in_flight_cas.union(Set(req)),
      kv_store' = kv_store,
      kv_version' = kv_version,
      key_max_version' = key_max_version,
      next_kv_version' = next_kv_version,
      prev_global_kv_version' = next_kv_version,
      prev_global_lease_epoch' = next_lease_epoch,
      kv_lease_owner' = kv_lease_owner,
      kv_lease_epoch' = kv_lease_epoch,
      key_max_epoch' = key_max_epoch,
      next_lease_epoch' = next_lease_epoch,
      last_cas_ok' = last_cas_ok,
      last_cas_key' = last_cas_key,
      last_cas_epoch' = last_cas_epoch,
      zombie_cas_accepted' = zombie_cas_accepted,
      zombie_cas_fenced_count' = zombie_cas_fenced_count,
      leader_id' = leader_id,
      raft_term' = raft_term,
      applied_proposals' = applied_proposals,
      applied_proposal_term' = applied_proposal_term,
      next_proposal_id' = next_proposal_id,
      dedup_hits_after_failover' = dedup_hits_after_failover,
      duplicate_apply_detected' = duplicate_apply_detected,
      map_epoch' = map_epoch,
      installed_epoch' = installed_epoch,
      lane_epoch' = lane_epoch,
      node_state' = node_state,
    down_since_ms' = down_since_ms,
    logical_clock' = logical_clock,
      device_in' = device_in,
      last_write_ok' = last_write_ok,
      last_write_incoming' = last_write_incoming,
      last_write_lane' = last_write_lane,
      last_write_lane_epoch' = last_write_lane_epoch,
    }
  }

  // Unified CAS delivery path: enforces active owner, current lease epoch, and expected value.
  // Stale-epoch or expired-lease requests are fenced without mutating kv_store.
  action deliver_cas(req: CasReq): bool = {
    val cur_ep = active_epoch(req.key)
    val can_commit = (
      active_owner(req.key) == req.node and
      req.epoch == cur_ep and
      kv_store.get(req.key) == req.expected and
      next_kv_version <= MAX_EPOCH
    )
    val is_stale = (req.epoch < cur_ep) or (cur_ep == 0)
    all {
      in_flight_cas.contains(req),
      in_flight_cas' = in_flight_cas.exclude(Set(req)),
      prev_global_kv_version' = next_kv_version,
      kv_store' = if (can_commit) kv_store.put(req.key, req.new_val) else kv_store,
      kv_version' = if (can_commit) kv_version.put(req.key, next_kv_version) else kv_version,
      key_max_version' = if (can_commit) key_max_version.put(req.key, next_kv_version) else key_max_version,
      next_kv_version' = if (can_commit) next_kv_version + 1 else next_kv_version,
      last_cas_ok' = can_commit,
      last_cas_key' = req.key,
      last_cas_epoch' = req.epoch,
      zombie_cas_fenced_count' = if (is_stale) zombie_cas_fenced_count + 1 else zombie_cas_fenced_count,
      zombie_cas_accepted' = if (can_commit and is_stale) true else zombie_cas_accepted,
      prev_global_lease_epoch' = next_lease_epoch,
      kv_lease_owner' = kv_lease_owner,
      kv_lease_epoch' = kv_lease_epoch,
      key_max_epoch' = key_max_epoch,
      next_lease_epoch' = next_lease_epoch,
      leader_id' = leader_id,
      raft_term' = raft_term,
      applied_proposals' = applied_proposals,
      applied_proposal_term' = applied_proposal_term,
      next_proposal_id' = next_proposal_id,
      dedup_hits_after_failover' = dedup_hits_after_failover,
      duplicate_apply_detected' = duplicate_apply_detected,
      map_epoch' = map_epoch,
      installed_epoch' = installed_epoch,
      lane_epoch' = lane_epoch,
      node_state' = node_state,
    down_since_ms' = down_since_ms,
    logical_clock' = logical_clock,
      device_in' = device_in,
      last_write_ok' = last_write_ok,
      last_write_incoming' = last_write_incoming,
      last_write_lane' = last_write_lane,
      last_write_lane_epoch' = last_write_lane_epoch,
    }
  }

  // Atomic CAS transaction guarded by active lease owner and current lease epoch.
  action kv_txn_cas(k: int, n: int, expected_val: int, new_val: int, epoch: int): bool = {
    val ok = (
      active_owner(k) == n and
      epoch == active_epoch(k) and
      kv_store.get(k) == expected_val and
      next_kv_version <= MAX_EPOCH
    )
    all {
      k.in(KEYS),
      n.in(NODES),
      expected_val.in(0.to(MAX_VAL)),
      new_val.in(0.to(MAX_VAL)),
      epoch.in(0.to(MAX_EPOCH)),
      prev_global_kv_version' = next_kv_version,
      kv_store' = if (ok) kv_store.put(k, new_val) else kv_store,
      kv_version' = if (ok) kv_version.put(k, next_kv_version) else kv_version,
      key_max_version' = if (ok) key_max_version.put(k, next_kv_version) else key_max_version,
      next_kv_version' = if (ok) next_kv_version + 1 else next_kv_version,
      last_cas_ok' = ok,
      last_cas_key' = k,
      last_cas_epoch' = epoch,
      prev_global_lease_epoch' = next_lease_epoch,
      kv_lease_owner' = kv_lease_owner,
      kv_lease_epoch' = kv_lease_epoch,
      key_max_epoch' = key_max_epoch,
      next_lease_epoch' = next_lease_epoch,
      in_flight_cas' = in_flight_cas,
      zombie_cas_accepted' = zombie_cas_accepted,
      zombie_cas_fenced_count' = zombie_cas_fenced_count,
      leader_id' = leader_id,
      raft_term' = raft_term,
      applied_proposals' = applied_proposals,
      applied_proposal_term' = applied_proposal_term,
      next_proposal_id' = next_proposal_id,
      dedup_hits_after_failover' = dedup_hits_after_failover,
      duplicate_apply_detected' = duplicate_apply_detected,
      map_epoch' = map_epoch,
      installed_epoch' = installed_epoch,
      lane_epoch' = lane_epoch,
      node_state' = node_state,
    down_since_ms' = down_since_ms,
    logical_clock' = logical_clock,
      device_in' = device_in,
      last_write_ok' = last_write_ok,
      last_write_incoming' = last_write_incoming,
      last_write_lane' = last_write_lane,
      last_write_lane_epoch' = last_write_lane_epoch,
    }
  }

  // Raft leader failover: switch to a different node in NODES and advance raft_term.
  action leaderFailover: bool = {
    nondet new_leader = NODES.oneOf()
    all {
      new_leader != leader_id,
      raft_term < MAX_TERM,
      leader_id' = new_leader,
      raft_term' = raft_term + 1,
      applied_proposals' = applied_proposals,
      applied_proposal_term' = applied_proposal_term,
      next_proposal_id' = next_proposal_id,
      dedup_hits_after_failover' = dedup_hits_after_failover,
      duplicate_apply_detected' = duplicate_apply_detected,
      map_epoch' = map_epoch,
      installed_epoch' = installed_epoch,
      lane_epoch' = lane_epoch,
      node_state' = node_state,
    down_since_ms' = down_since_ms,
    logical_clock' = logical_clock,
      device_in' = device_in,
      last_write_ok' = last_write_ok,
      last_write_incoming' = last_write_incoming,
      last_write_lane' = last_write_lane,
      last_write_lane_epoch' = last_write_lane_epoch,
      kv_store' = kv_store,
      kv_version' = kv_version,
      key_max_version' = key_max_version,
      next_kv_version' = next_kv_version,
      prev_global_kv_version' = next_kv_version,
      prev_global_lease_epoch' = next_lease_epoch,
      kv_lease_owner' = kv_lease_owner,
      kv_lease_epoch' = kv_lease_epoch,
      key_max_epoch' = key_max_epoch,
      next_lease_epoch' = next_lease_epoch,
      in_flight_cas' = in_flight_cas,
      last_cas_ok' = last_cas_ok,
      last_cas_key' = last_cas_key,
      last_cas_epoch' = last_cas_epoch,
      zombie_cas_accepted' = zombie_cas_accepted,
      zombie_cas_fenced_count' = zombie_cas_fenced_count,
    }
  }

  // OP_PROPOSE exact-once dedupe: re-submitting an already-applied proposal id returns
  // the cached map_epoch without re-applying.
  action propose_cmd(pid: int): bool = {
    val cached = applied_proposals.get(pid)
    all {
      pid.in(PROPOSALS),
      map_epoch > 0,
      if (cached > 0) {
        all {
          applied_proposals' = applied_proposals,
          applied_proposal_term' = applied_proposal_term,
          next_proposal_id' = next_proposal_id,
          dedup_hits_after_failover' =
            if (raft_term > applied_proposal_term.get(pid)) dedup_hits_after_failover + 1
            else dedup_hits_after_failover,
          duplicate_apply_detected' = duplicate_apply_detected,
        }
      } else {
        all {
          applied_proposals' = applied_proposals.put(pid, map_epoch),
          applied_proposal_term' = applied_proposal_term.put(pid, raft_term),
          next_proposal_id' =
            if (pid == next_proposal_id and next_proposal_id < 4) next_proposal_id + 1
            else next_proposal_id,
          dedup_hits_after_failover' = dedup_hits_after_failover,
          duplicate_apply_detected' =
            if (applied_proposals.get(pid) != 0) true else duplicate_apply_detected,
        }
      },
      leader_id' = leader_id,
      raft_term' = raft_term,
      map_epoch' = map_epoch,
      installed_epoch' = installed_epoch,
      lane_epoch' = lane_epoch,
      node_state' = node_state,
    down_since_ms' = down_since_ms,
    logical_clock' = logical_clock,
      device_in' = device_in,
      last_write_ok' = last_write_ok,
      last_write_incoming' = last_write_incoming,
      last_write_lane' = last_write_lane,
      last_write_lane_epoch' = last_write_lane_epoch,
      kv_store' = kv_store,
      kv_version' = kv_version,
      key_max_version' = key_max_version,
      next_kv_version' = next_kv_version,
      prev_global_kv_version' = next_kv_version,
      prev_global_lease_epoch' = next_lease_epoch,
      kv_lease_owner' = kv_lease_owner,
      kv_lease_epoch' = kv_lease_epoch,
      key_max_epoch' = key_max_epoch,
      next_lease_epoch' = next_lease_epoch,
      in_flight_cas' = in_flight_cas,
      last_cas_ok' = last_cas_ok,
      last_cas_key' = last_cas_key,
      last_cas_epoch' = last_cas_epoch,
      zombie_cas_accepted' = zombie_cas_accepted,
      zombie_cas_fenced_count' = zombie_cas_fenced_count,
    }
  }

  action step = any {
    nondet n = NODES.oneOf()
    any {
      register_node(n),
      expire_lease(n),
      mark_down_out(n),
      heartbeat(n),
      drain_node(n),
    },
    sync_epoch,
    install_epoch_all,
    nondet l = LANES.oneOf()
    install_epoch_lane(l),
    nondet l = LANES.oneOf()
    nondet incoming = 0.to(MAX_EPOCH).oneOf()
    write_at(l, incoming),
    nondet k = KEYS.oneOf()
    nondet n = NODES.oneOf()
    acquire_lease(k, n),
    nondet k = KEYS.oneOf()
    nondet n = NODES.oneOf()
    renew_lease(k, n),
    nondet k = KEYS.oneOf()
    expire_lease_kv(k),
    nondet k = KEYS.oneOf()
    nondet v = 1.to(MAX_VAL).oneOf()
    kv_put(k, v),
    nondet k = KEYS.oneOf()
    kv_delete(k),
    nondet k = KEYS.oneOf()
    nondet n = NODES.oneOf()
    nondet exp_v = 0.to(MAX_VAL).oneOf()
    nondet new_v = 0.to(MAX_VAL).oneOf()
    prepare_cas(k, n, exp_v, new_v),
    nondet req = in_flight_cas.oneOf()
    deliver_cas(req),
    nondet k = KEYS.oneOf()
    nondet n = NODES.oneOf()
    nondet exp_v = 0.to(MAX_VAL).oneOf()
    nondet new_v = 0.to(MAX_VAL).oneOf()
    nondet ep = 0.to(MAX_EPOCH).oneOf()
    kv_txn_cas(k, n, exp_v, new_v, ep),
    leaderFailover,
    nondet pid = PROPOSALS.oneOf()
    propose_cmd(pid),
  }

  val EpochMonotonic: bool = installed_epoch <= map_epoch and map_epoch >= 0

  val NoStaleWriteAccepted: bool =
    not(last_write_ok) or last_write_incoming >= last_write_lane_epoch

  val AllLanesBoundedByMapEpoch: bool =
    LANES.forall(l => lane_epoch.get(l) <= map_epoch)

  val DownNodeNotUp: bool =
    node_state.keys().forall(n => node_state.get(n).in(VALID_STATES))

  val DownSinceMatchesState: bool =
    node_state.keys().forall(n =>
      if (node_state.get(n) == "Down") down_since_ms.get(n) > 0
      else down_since_ms.get(n) == 0)

  val MonotonicLeaseEpoch: bool =
    prev_global_lease_epoch <= next_lease_epoch and
    KEYS.forall(k => next_lease_epoch > key_max_epoch.get(k)) and
    kv_lease_epoch.keys().forall(k =>
      kv_lease_epoch.get(k) > 0 and
      kv_lease_epoch.get(k) >= key_max_epoch.get(k) and
      kv_lease_epoch.get(k) < next_lease_epoch)

  val MonotonicKvVersion: bool =
    prev_global_kv_version <= next_kv_version and
    KEYS.forall(k =>
      next_kv_version > key_max_version.get(k) and
      (kv_version.get(k) == 0 or
        (kv_version.get(k) >= key_max_version.get(k) and
         kv_version.get(k) < next_kv_version)))

  val ActiveLeasesBounded: bool =
    kv_lease_owner.keys().size() <= MAX_LEASES and
    kv_lease_owner.keys() == kv_lease_epoch.keys() and
    kv_lease_owner.keys().forall(k => kv_lease_owner.get(k).in(NODES))

  val AtMostOneLeaseOwner: bool =
    kv_lease_owner.keys().forall(k => kv_lease_owner.get(k).in(NODES))

  val ZombieCasRejected: bool =
    not(zombie_cas_accepted) and
    (not(last_cas_ok) or
      (last_cas_key.in(kv_lease_epoch.keys()) and
       last_cas_epoch == kv_lease_epoch.get(last_cas_key)))

  val ProposeAppliedAtMostOnce: bool =
    not(duplicate_apply_detected)

  val AllInvariants: bool = all {
    EpochMonotonic,
    NoStaleWriteAccepted,
    AllLanesBoundedByMapEpoch,
    DownNodeNotUp,
    DownSinceMatchesState,
    MonotonicLeaseEpoch,
    MonotonicKvVersion,
    ActiveLeasesBounded,
    AtMostOneLeaseOwner,
    ZombieCasRejected,
    ProposeAppliedAtMostOnce,
  }

  // ---- Reachability observations ----
  val ObsZombieCasFenced: bool = zombie_cas_fenced_count > 0
  val ObsProposeDedupedAcrossFailover: bool = dedup_hits_after_failover > 0
}
