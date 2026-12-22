#!/usr/bin/env bash
# Configure the morze0 <-> morze1 (morze-test netns) veth pair for
# 1:1 multi-lane AF_XDP queue steering via tc flower skbedit queue_mapping.
# Usage: sudo ./scripts/setup-veth-afxdp.sh [lanes=4] [base_port=9400]
set -euo pipefail

LANES="${1:-4}"
BASE_PORT="${2:-9400}"
NETNS="${MORZE_NETNS:-morze-test}"
DEV_HOST="${MORZE_DEV_HOST:-morze0}"
DEV_NS="${MORZE_DEV_NS:-morze1}"

ethtool -L "$DEV_HOST" rx "$LANES" tx "$LANES"
ip netns exec "$NETNS" ethtool -L "$DEV_NS" rx "$LANES" tx "$LANES"

ip netns exec "$NETNS" tc qdisc replace dev "$DEV_NS" clsact
ip netns exec "$NETNS" tc filter del dev "$DEV_NS" egress 2>/dev/null || true

for ((i = 0; i < LANES; i++)); do
  port=$((BASE_PORT + i))
  ip netns exec "$NETNS" tc filter add dev "$DEV_NS" egress \
    protocol ip prio $((10 + i)) \
    flower ip_proto udp dst_port "$port" \
    action skbedit queue_mapping "$i"
done

echo "Configured $DEV_HOST/$DEV_NS: lanes=$LANES base_port=$BASE_PORT (ports $BASE_PORT..$((BASE_PORT + LANES - 1)))"
