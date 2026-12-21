#!/bin/bash
# Recovery under loss: 1% random drop on namespace egress, small
# payloads, 2 clients x 16 in-flight (32 total, under the 64
# engine limit). Exercises retransmit and window semantics on the
# kernel path (the sim bearer covers the logic; this covers the
# wire).
#
# Long on purpose. Netem drops a handful of packets per few
# thousand on this path (~0.1% of packets for "loss 1%"), and one
# lost datagram can stall a stream for up to ~1 s (measured max
# latency 12 ms .. 1249 ms with the same drop count). A run of a
# few thousand chunks is therefore all tail: measured 1.9K .. 24.8K
# ops/s for 5-10 drops. 32K chunks lets the stalls average out; judge
# this profile by its p99/max latency and netem_dropped, not ops/s.
PROFILE_DESC="1% loss: 2 clients, 4 KiB, inflight 16"
LANES=1
CLIENTS=2
CHUNKS=32768
SIZE=4096
INFLIGHT=16
NETEM="loss 1%"
