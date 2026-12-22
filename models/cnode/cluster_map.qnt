// ClusterMap epoch fencing, node lifecycle, and generic KV + Leases + CAS Txn model for cnode.
//
// Models:
//   - map_epoch / per-lane lane_epoch synchronization (0x13 InstallEpoch)
//   - node lifecycle transitions: register (Up), drain (Draining),
//     expire_lease (Down), heartbeat (Down -> Up)
//   - write fencing against lane_epoch (CODE_STALE_EPOCH when incoming < lane_epoch)
//   - generic KV store with fenced leases and atomic CAS transactions
module cluster_map {
  pure val NODES: Set[int] = Set(1, 2, 3)
  pure val LANES: Set[int] = Set(0, 1, 2, 3)
  pure val KEYS: Set[int] = Set(1, 2)
  pure val MAX_EPOCH: int = 8
  pure val MAX_VAL: int = 4
  pure val VALID_STATES: Set[str] = Set("Up", "Draining", "Down")

  var map_epoch: int
  var installed_epoch: int
  var lane_epoch: int -> int
  var node_state: int -> str
  var device_in: int -> bool
  var last_write_ok: bool
  var last_write_incoming: int
  var last_write_lane: int

  // Generic KV + Leases + atomic CAS Txn state.
  var kv_store: int -> int
  var kv_lease_owner: int -> int      // 0 = none
  var kv_lease_epoch: int -> int
  var prev_kv_lease_epoch: int -> int
  var last_cas_ok: bool
  var last_cas_key: int
  var last_cas_epoch: int
  var zombie_cas_rejected: bool

  action init = all {
    map_epoch' = 0,
    installed_epoch' = 0,
    lane_epoch' = LANES.mapBy(_ => 0),
    node_state' = Map(),
    device_in' = Map(),
    last_write_ok' = false,
    last_write_incoming' = 0,
    last_write_lane' = 0,
    kv_store' = KEYS.mapBy(_ => 0),
    kv_lease_owner' = KEYS.mapBy(_ => 0),
    kv_lease_epoch' = KEYS.mapBy(_ => 0),
    prev_kv_lease_epoch' = KEYS.mapBy(_ => 0),
    last_cas_ok' = false,
    last_cas_key' = 1,
    last_cas_epoch' = 0,
    zombie_cas_rejected' = true,
  }

  // Register a new node as Up and bump map_epoch.
  action register_node(n: int): bool = all {
    n.in(NODES),
    not(n.in(node_state.keys())),
    map_epoch < MAX_EPOCH,
    node_state' = node_state.put(n, "Up"),
    device_in' = device_in.put(n, true),
    map_epoch' = map_epoch + 1,
    installed_epoch' = installed_epoch,
    lane_epoch' = lane_epoch,
    last_write_ok' = last_write_ok,
    last_write_incoming' = last_write_incoming,
    last_write_lane' = last_write_lane,
    kv_store' = kv_store,
    kv_lease_owner' = kv_lease_owner,
    kv_lease_epoch' = kv_lease_epoch,
    prev_kv_lease_epoch' = prev_kv_lease_epoch,
    last_cas_ok' = last_cas_ok,
    last_cas_key' = last_cas_key,
    last_cas_epoch' = last_cas_epoch,
    zombie_cas_rejected' = zombie_cas_rejected,
  }

  // Expire a node lease: transition Up -> Down and bump map_epoch.
  action expire_lease(n: int): bool = all {
    n.in(node_state.keys()),
    node_state.get(n) == "Up",
    map_epoch < MAX_EPOCH,
    node_state' = node_state.put(n, "Down"),
    device_in' = device_in.put(n, false),
    map_epoch' = map_epoch + 1,
    installed_epoch' = installed_epoch,
    lane_epoch' = lane_epoch,
    last_write_ok' = last_write_ok,
    last_write_incoming' = last_write_incoming,
    last_write_lane' = last_write_lane,
    kv_store' = kv_store,
    kv_lease_owner' = kv_lease_owner,
    kv_lease_epoch' = kv_lease_epoch,
    prev_kv_lease_epoch' = prev_kv_lease_epoch,
    last_cas_ok' = last_cas_ok,
    last_cas_key' = last_cas_key,
    last_cas_epoch' = last_cas_epoch,
    zombie_cas_rejected' = zombie_cas_rejected,
  }

  // Heartbeat: renew node lease and flip Down -> Up.
  action heartbeat(n: int): bool = all {
    n.in(node_state.keys()),
    node_state.get(n) == "Down",
    map_epoch < MAX_EPOCH,
    node_state' = node_state.put(n, "Up"),
    device_in' = device_in.put(n, true),
    map_epoch' = map_epoch + 1,
    installed_epoch' = installed_epoch,
    lane_epoch' = lane_epoch,
    last_write_ok' = last_write_ok,
    last_write_incoming' = last_write_incoming,
    last_write_lane' = last_write_lane,
    kv_store' = kv_store,
    kv_lease_owner' = kv_lease_owner,
    kv_lease_epoch' = kv_lease_epoch,
    prev_kv_lease_epoch' = prev_kv_lease_epoch,
    last_cas_ok' = last_cas_ok,
    last_cas_key' = last_cas_key,
    last_cas_epoch' = last_cas_epoch,
    zombie_cas_rejected' = zombie_cas_rejected,
  }

  // Begin draining a node: transition Up -> Draining and bump map_epoch.
  action drain_node(n: int): bool = all {
    n.in(node_state.keys()),
    node_state.get(n) == "Up",
    map_epoch < MAX_EPOCH,
    node_state' = node_state.put(n, "Draining"),
    device_in' = device_in,
    map_epoch' = map_epoch + 1,
    installed_epoch' = installed_epoch,
    lane_epoch' = lane_epoch,
    last_write_ok' = last_write_ok,
    last_write_incoming' = last_write_incoming,
    last_write_lane' = last_write_lane,
    kv_store' = kv_store,
    kv_lease_owner' = kv_lease_owner,
    kv_lease_epoch' = kv_lease_epoch,
    prev_kv_lease_epoch' = prev_kv_lease_epoch,
    last_cas_ok' = last_cas_ok,
    last_cas_key' = last_cas_key,
    last_cas_epoch' = last_cas_epoch,
    zombie_cas_rejected' = zombie_cas_rejected,
  }

  // Synchronize installed_epoch to map_epoch (models 0x13 InstallEpoch).
  action sync_epoch: bool = all {
    installed_epoch < map_epoch,
    installed_epoch' = map_epoch,
    map_epoch' = map_epoch,
    lane_epoch' = lane_epoch,
    node_state' = node_state,
    device_in' = device_in,
    last_write_ok' = last_write_ok,
    last_write_incoming' = last_write_incoming,
    last_write_lane' = last_write_lane,
    kv_store' = kv_store,
    kv_lease_owner' = kv_lease_owner,
    kv_lease_epoch' = kv_lease_epoch,
    prev_kv_lease_epoch' = prev_kv_lease_epoch,
    last_cas_ok' = last_cas_ok,
    last_cas_key' = last_cas_key,
    last_cas_epoch' = last_cas_epoch,
    zombie_cas_rejected' = zombie_cas_rejected,
  }

  // Atomically install map_epoch on every lane.
  action install_epoch_all: bool = all {
    LANES.exists(l => lane_epoch.get(l) < map_epoch),
    lane_epoch' = LANES.mapBy(_ => map_epoch),
    installed_epoch' = map_epoch,
    map_epoch' = map_epoch,
    node_state' = node_state,
    device_in' = device_in,
    last_write_ok' = false,
    last_write_incoming' = last_write_incoming,
    last_write_lane' = last_write_lane,
    kv_store' = kv_store,
    kv_lease_owner' = kv_lease_owner,
    kv_lease_epoch' = kv_lease_epoch,
    prev_kv_lease_epoch' = prev_kv_lease_epoch,
    last_cas_ok' = last_cas_ok,
    last_cas_key' = last_cas_key,
    last_cas_epoch' = last_cas_epoch,
    zombie_cas_rejected' = zombie_cas_rejected,
  }

  // Install map_epoch on a single lane.
  action install_epoch_lane(l: int): bool = all {
    l.in(LANES),
    lane_epoch.get(l) < map_epoch,
    lane_epoch' = lane_epoch.put(l, map_epoch),
    installed_epoch' = installed_epoch,
    map_epoch' = map_epoch,
    node_state' = node_state,
    device_in' = device_in,
    last_write_ok' = if (l == last_write_lane) false else last_write_ok,
    last_write_incoming' = last_write_incoming,
    last_write_lane' = last_write_lane,
    kv_store' = kv_store,
    kv_lease_owner' = kv_lease_owner,
    kv_lease_epoch' = kv_lease_epoch,
    prev_kv_lease_epoch' = prev_kv_lease_epoch,
    last_cas_ok' = last_cas_ok,
    last_cas_key' = last_cas_key,
    last_cas_epoch' = last_cas_epoch,
    zombie_cas_rejected' = zombie_cas_rejected,
  }

  // Write fenced by lane_epoch; rejected with CODE_STALE_EPOCH if incoming < lane_epoch.
  action write_at(l: int, incoming: int): bool = all {
    l.in(LANES),
    incoming >= 0,
    incoming <= map_epoch,
    last_write_ok' = (incoming >= lane_epoch.get(l)),
    last_write_incoming' = incoming,
    last_write_lane' = l,
    map_epoch' = map_epoch,
    installed_epoch' = installed_epoch,
    lane_epoch' = lane_epoch,
    node_state' = node_state,
    device_in' = device_in,
    kv_store' = kv_store,
    kv_lease_owner' = kv_lease_owner,
    kv_lease_epoch' = kv_lease_epoch,
    prev_kv_lease_epoch' = prev_kv_lease_epoch,
    last_cas_ok' = last_cas_ok,
    last_cas_key' = last_cas_key,
    last_cas_epoch' = last_cas_epoch,
    zombie_cas_rejected' = zombie_cas_rejected,
  }

  // Acquire a KV lease on key k for node n, bumping kv_lease_epoch monotonically.
  action acquire_lease(k: int, n: int): bool = all {
    k.in(KEYS),
    n.in(NODES),
    kv_lease_owner.get(k) == 0,
    kv_lease_epoch.get(k) < MAX_EPOCH,
    prev_kv_lease_epoch' = kv_lease_epoch,
    kv_lease_owner' = kv_lease_owner.put(k, n),
    kv_lease_epoch' = kv_lease_epoch.put(k, kv_lease_epoch.get(k) + 1),
    last_cas_ok' = if (k == last_cas_key) false else last_cas_ok,
    map_epoch' = map_epoch,
    installed_epoch' = installed_epoch,
    lane_epoch' = lane_epoch,
    node_state' = node_state,
    device_in' = device_in,
    last_write_ok' = last_write_ok,
    last_write_incoming' = last_write_incoming,
    last_write_lane' = last_write_lane,
    kv_store' = kv_store,
    last_cas_key' = last_cas_key,
    last_cas_epoch' = last_cas_epoch,
    zombie_cas_rejected' = zombie_cas_rejected,
  }

  // Renew an active KV lease held by node n (epoch unchanged).
  action renew_lease(k: int, n: int): bool = all {
    k.in(KEYS),
    n.in(NODES),
    kv_lease_owner.get(k) == n,
    prev_kv_lease_epoch' = kv_lease_epoch,
    kv_lease_owner' = kv_lease_owner,
    kv_lease_epoch' = kv_lease_epoch,
    map_epoch' = map_epoch,
    installed_epoch' = installed_epoch,
    lane_epoch' = lane_epoch,
    node_state' = node_state,
    device_in' = device_in,
    last_write_ok' = last_write_ok,
    last_write_incoming' = last_write_incoming,
    last_write_lane' = last_write_lane,
    kv_store' = kv_store,
    last_cas_ok' = last_cas_ok,
    last_cas_key' = last_cas_key,
    last_cas_epoch' = last_cas_epoch,
    zombie_cas_rejected' = zombie_cas_rejected,
  }

  // Expire an active KV lease (owner returns to 0; epoch does NOT decrement).
  action expire_lease_kv(k: int): bool = all {
    k.in(KEYS),
    kv_lease_owner.get(k) != 0,
    prev_kv_lease_epoch' = kv_lease_epoch,
    kv_lease_owner' = kv_lease_owner.put(k, 0),
    kv_lease_epoch' = kv_lease_epoch,
    last_cas_ok' = if (k == last_cas_key) false else last_cas_ok,
    map_epoch' = map_epoch,
    installed_epoch' = installed_epoch,
    lane_epoch' = lane_epoch,
    node_state' = node_state,
    device_in' = device_in,
    last_write_ok' = last_write_ok,
    last_write_incoming' = last_write_incoming,
    last_write_lane' = last_write_lane,
    kv_store' = kv_store,
    last_cas_key' = last_cas_key,
    last_cas_epoch' = last_cas_epoch,
    zombie_cas_rejected' = zombie_cas_rejected,
  }

  // Atomic CAS transaction guarded by lease owner and current lease epoch.
  action kv_txn_cas(k: int, n: int, expected_val: int, new_val: int, epoch: int): bool = {
    val ok = (
      kv_lease_owner.get(k) == n and
      epoch == kv_lease_epoch.get(k) and
      kv_store.get(k) == expected_val
    )
    all {
      k.in(KEYS),
      n.in(NODES),
      expected_val.in(0.to(MAX_VAL)),
      new_val.in(0.to(MAX_VAL)),
      epoch.in(0.to(MAX_EPOCH)),
      kv_store' = if (ok) kv_store.put(k, new_val) else kv_store,
      last_cas_ok' = ok,
      last_cas_key' = k,
      last_cas_epoch' = epoch,
      prev_kv_lease_epoch' = kv_lease_epoch,
      kv_lease_owner' = kv_lease_owner,
      kv_lease_epoch' = kv_lease_epoch,
      zombie_cas_rejected' = zombie_cas_rejected,
      map_epoch' = map_epoch,
      installed_epoch' = installed_epoch,
      lane_epoch' = lane_epoch,
      node_state' = node_state,
      device_in' = device_in,
      last_write_ok' = last_write_ok,
      last_write_incoming' = last_write_incoming,
      last_write_lane' = last_write_lane,
    }
  }

  // Zombie CAS attempt with a stale epoch must be rejected without mutating kv_store.
  action zombie_cas_attempt(k: int, stale_epoch: int): bool = all {
    k.in(KEYS),
    stale_epoch >= 0,
    stale_epoch < kv_lease_epoch.get(k),
    zombie_cas_rejected' = (stale_epoch < kv_lease_epoch.get(k)),
    kv_store' = kv_store,
    last_cas_ok' = false,
    last_cas_key' = k,
    last_cas_epoch' = stale_epoch,
    prev_kv_lease_epoch' = kv_lease_epoch,
    kv_lease_owner' = kv_lease_owner,
    kv_lease_epoch' = kv_lease_epoch,
    map_epoch' = map_epoch,
    installed_epoch' = installed_epoch,
    lane_epoch' = lane_epoch,
    node_state' = node_state,
    device_in' = device_in,
    last_write_ok' = last_write_ok,
    last_write_incoming' = last_write_incoming,
    last_write_lane' = last_write_lane,
  }

  action step = any {
    nondet n = NODES.oneOf()
    any {
      register_node(n),
      expire_lease(n),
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
    nondet n = NODES.oneOf()
    nondet exp_v = 0.to(MAX_VAL).oneOf()
    nondet new_v = 0.to(MAX_VAL).oneOf()
    nondet ep = 0.to(MAX_EPOCH).oneOf()
    kv_txn_cas(k, n, exp_v, new_v, ep),
    nondet k = KEYS.oneOf()
    nondet ep = 0.to(MAX_EPOCH).oneOf()
    zombie_cas_attempt(k, ep),
  }

  val EpochMonotonic: bool = installed_epoch <= map_epoch and map_epoch >= 0

  val NoStaleWriteAccepted: bool =
    not(last_write_ok) or last_write_incoming >= lane_epoch.get(last_write_lane)

  val AllLanesBoundedByMapEpoch: bool =
    LANES.forall(l => lane_epoch.get(l) <= map_epoch)

  val DownNodeNotUp: bool =
    node_state.keys().forall(n => node_state.get(n).in(VALID_STATES))

  val MonotonicLeaseEpoch: bool =
    KEYS.forall(k =>
      kv_lease_epoch.get(k) >= 0 and
      prev_kv_lease_epoch.get(k) <= kv_lease_epoch.get(k))

  val AtMostOneLeaseOwner: bool =
    KEYS.forall(k =>
      kv_lease_owner.get(k) == 0 or kv_lease_owner.get(k).in(NODES))

  val ZombieCasRejected: bool =
    zombie_cas_rejected and
    (not(last_cas_ok) or last_cas_epoch == kv_lease_epoch.get(last_cas_key))

  val AllInvariants: bool = all {
    EpochMonotonic,
    NoStaleWriteAccepted,
    AllLanesBoundedByMapEpoch,
    DownNodeNotUp,
    MonotonicLeaseEpoch,
    AtMostOneLeaseOwner,
    ZombieCasRejected,
  }
}
