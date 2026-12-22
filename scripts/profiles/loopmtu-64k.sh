#!/bin/bash
# Same shape as block-64k-pair with a loopback-sized MTU (65535,
# the veth maximum): a 64 KiB payload leaves in big datagrams that
# are NOT IP-fragmented, exercising the jumbo path end to end.
PROFILE_DESC="standard shape at MTU 65535 (no IP fragmentation)"
LANES=1
CLIENTS=4
CHUNKS=16384
SIZE=65536
INFLIGHT=16
MTU=65535
