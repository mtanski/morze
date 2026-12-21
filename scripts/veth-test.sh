#!/usr/bin/env bash
# veth test topology for shinkansen/snode (WSL2 supports netns+veth):
#
#   host namespace          netns "morze-test"
#   morze0 10.77.0.1/24  <-> morze1 10.77.0.2/24   (MTU 9000)
#
# Why: loopback (MTU 65536, no drops, no GRO segmentation behavior)
# is not a NIC. The veth pair gives a real L2 path with a settable
# MTU, and inside the namespace `tc netem` can add loss/delay/reorder
# to exercise retransmit and window semantics at scale (the sim
# bearer covers logic; this covers the kernel path).
#
# Usage:
#   scripts/veth-test.sh up            create ns + pair, ping check
#   scripts/veth-test.sh loss 2%       netem: 2% loss on morze1 egress
#   scripts/veth-test.sh delay 3ms     netem: 3ms delay
#   scripts/veth-test.sh lossdelay     1% loss + 2ms delay + 25% reorder
#   scripts/veth-test.sh clear         remove netem
#   scripts/veth-test.sh mtu <n>       set MTU on both ends
#   scripts/veth-test.sh run <cmd...>  run cmd inside the namespace
#   scripts/veth-test.sh down          tear everything down
#
# Bench across the pair: server binds 10.77.0.1 (host side), the
# bench runs via `run` with --bind-ip 10.77.0.2 and
# --server 10.77.0.1:<port> (the bind address is parameterized
# now; scripts/integration.sh drives this end to end).
set -euo pipefail

NS=morze-test
HOST_IF=morze0
NS_IF=morze1
HOST_IP=10.77.0.1
NS_IP=10.77.0.2
MTU=${VETH_MTU:-9000}

# apply_mtu <n>: set the MTU on BOTH ends. `up` calls this last so
# a re-`up` with a different $VETH_MTU re-applies it (full
# idempotency); the `mtu` subcommand reuses the same path.
apply_mtu() {
    sudo ip link set "$HOST_IF" mtu "$1"
    sudo ip netns exec "$NS" ip link set "$NS_IF" mtu "$1"
}

case "${1:-}" in
up)
    sudo ip netns add "$NS" 2>/dev/null || true
    sudo ip link add "$HOST_IF" type veth peer name "$NS_IF" 2>/dev/null || true
    sudo ip link set "$NS_IF" netns "$NS" 2>/dev/null || true
    sudo ip addr add "$HOST_IP/24" dev "$HOST_IF" 2>/dev/null || true
    sudo ip link set "$HOST_IF" up
    sudo ip netns exec "$NS" ip addr add "$NS_IP/24" dev "$NS_IF" 2>/dev/null || true
    sudo ip netns exec "$NS" ip link set "$NS_IF" up
    sudo ip netns exec "$NS" ip link set lo up
    apply_mtu "$MTU"
    sudo ip netns exec "$NS" ping -c 3 -W 2 "$HOST_IP" | tail -2
    echo "up: $HOST_IP (host) <-> $NS_IP (ns $NS), mtu $MTU"
    ;;
mtu)
    apply_mtu "${2:-$MTU}"
    echo "mtu: $HOST_IF and $NS_IF set to ${2:-$MTU}"
    ;;
loss)
    sudo ip netns exec "$NS" tc qdisc replace dev "$NS_IF" root netem loss "${2:-2%}"
    sudo ip netns exec "$NS" tc qdisc show dev "$NS_IF"
    ;;
delay)
    sudo ip netns exec "$NS" tc qdisc replace dev "$NS_IF" root netem delay "${2:-3ms}"
    sudo ip netns exec "$NS" tc qdisc show dev "$NS_IF"
    ;;
lossdelay)
    sudo ip netns exec "$NS" tc qdisc replace dev "$NS_IF" root netem \
        loss 1% delay 2ms reorder 25% 50%
    sudo ip netns exec "$NS" tc qdisc show dev "$NS_IF"
    ;;
clear)
    sudo ip netns exec "$NS" tc qdisc del dev "$NS_IF" root 2>/dev/null || true
    echo cleared
    ;;
run)
    shift
    sudo ip netns exec "$NS" "$@"
    ;;
down)
    sudo ip link del "$HOST_IF" 2>/dev/null || true
    sudo ip netns del "$NS" 2>/dev/null || true
    echo down
    ;;
*)
    echo "usage: $0 up|loss [pct]|delay [ms]|lossdelay|clear|mtu <n>|run <cmd>|down" >&2
    exit 2
    ;;
esac
