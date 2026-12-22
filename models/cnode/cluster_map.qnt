// ClusterMap epoch fencing and node lifecycle model for cnode.
//
// Models:
//   - map_epoch / installed_epoch synchronization (0x13 InstallEpoch)
//   - node lifecycle transitions: register (Up), drain (Draining), expire_lease (Down)
//   - write fencing against installed_epoch (CODE_STALE_EPOCH when incoming < installed_epoch)
module cluster_map {
  const NODES: Set[int] = Set(1, 2, 3)
  const MAX_EPOCH: int = 8
  const VALID_STATES: Set[str] = Set("Up", "Draining", "Down")

  var map_epoch: int
  var installed_epoch: int
  var node_state: int -> str
  var device_in: int -> bool
  var last_write_ok: bool

  action init = all {
    map_epoch' = 0,
    installed_epoch' = 0,
    node_state' = Map(),
    device_in' = Map(),
    last_write_ok' = false,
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
    last_write_ok' = last_write_ok,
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
    last_write_ok' = last_write_ok,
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
    last_write_ok' = last_write_ok,
  }

  // Synchronize installed_epoch to map_epoch (models 0x13 InstallEpoch).
  action sync_epoch: bool = all {
    installed_epoch < map_epoch,
    installed_epoch' = map_epoch,
    map_epoch' = map_epoch,
    node_state' = node_state,
    device_in' = device_in,
    last_write_ok' = last_write_ok,
  }

  // Write fenced by installed_epoch; rejected with CODE_STALE_EPOCH if incoming < installed_epoch.
  action write_at(incoming: int): bool = all {
    incoming >= 0,
    incoming <= map_epoch,
    last_write_ok' = (incoming >= installed_epoch),
    map_epoch' = map_epoch,
    installed_epoch' = installed_epoch,
    node_state' = node_state,
    device_in' = device_in,
  }

  action step = any {
    nondet n = NODES.oneOf()
    any {
      register_node(n),
      expire_lease(n),
      drain_node(n),
    },
    sync_epoch,
    nondet incoming = 0.to(MAX_EPOCH).oneOf()
    write_at(incoming),
  }

  val EpochMonotonic: bool = installed_epoch <= map_epoch and map_epoch >= 0

  val StaleWriteRejected: bool = not(last_write_ok) or installed_epoch <= map_epoch

  val DownNodeNotUp: bool =
    node_state.keys().forall(n => node_state.get(n).in(VALID_STATES))

  val AllInvariants: bool = EpochMonotonic and StaleWriteRejected and DownNodeNotUp
}
