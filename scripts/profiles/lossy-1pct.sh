#!/bin/bash
# Recovery under loss: 1% random drop on namespace egress, small
# payloads, 2 clients x 16 in-flight (32 total, under the 64
# engine limit). Exercises retransmit and window semantics on the
# kernel path.
PROFILE_DESC="1% loss: 2 clients, 4 KiB, inflight 16"
LANES=1
CLIENTS=2
CHUNKS=32768
SIZE=4096
INFLIGHT=16
NETEM="loss 1%"
