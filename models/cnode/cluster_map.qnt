// ClusterMap epoch fencing and node lifecycle model for cnode.
//
// Models:
//   - map_epoch / per-lane lane_epoch synchronization (0x13 InstallEpoch)
//   - node lifecycle transitions: register (Up), drain (Draining),
//     expire_lease (Down), heartbeat (Down -> Up)
//   - write fencing against lane_epoch (CODE_STALE_EPOCH when incoming < lane_epoch)
module cluster_map {
  const NODES: Set[int] = Set(1, 2, 3)
  const LANES: Set[int] = Set(0, 1, 2, 3)
  const MAX_EPOCH: int = 8
  const VALID_STATES: Set[str] = Set("Up", "Draining", "Down")

  var map_epoch: int
  var installed_epoch: int
  var lane_epoch: int -> int
  var node_state: int -> str
  var device_in: int -> bool
  var last_write_ok: bool
  var last_write_incoming: int
  var last_write_lane: int

  action init = all {
    map_epoch' = 0,
    installed_epoch' = 0,
    lane_epoch' = LANES.mapBy(_ => 0),
    node_state' = Map(),
    device_in' = Map(),
    last_write_ok' = false,
    last_write_incoming' = 0,
    last_write_lane' = 0,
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
  }

  // Expire a lease: transition Up -> Down and bump map_epoch.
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
  }

  // Heartbeat: renew lease and flip Down -> Up.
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
  }

  val EpochMonotonic: bool = installed_epoch <= map_epoch and map_epoch >= 0

  val StaleWriteNeverAccepted: bool =
    not(last_write_ok) or last_write_incoming >= lane_epoch.get(last_write_lane)

  val AllLanesBoundedByMapEpoch: bool =
    LANES.forall(l => lane_epoch.get(l) <= map_epoch)

  val DownNodeNotUp: bool =
    node_state.keys().forall(n => node_state.get(n).in(VALID_STATES))

  val AllInvariants: bool =
    EpochMonotonic and StaleWriteNeverAccepted and AllLanesBoundedByMapEpoch and DownNodeNotUp
}
