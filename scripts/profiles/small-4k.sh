#!/bin/bash
# Small-block throughput: 4 lanes x 4 clients, 4 KiB payloads.
#
# ENGINE LIMIT (see the snode-bench usage notes): total in-flight
# (clients x inflight) above ~64 hits stall episodes -- burst drops
# stall session windows until retransmit/expiry recovery. Every
# profile in scripts/profiles stays at or below 64; this one sits
# exactly at the ceiling: 4 clients x 16 in-flight = 64.
PROFILE_DESC="small-block throughput: 4 lanes x 4 clients, 4 KiB, 64 total in-flight"
LANES=4
CLIENTS=4
CHUNKS=65536
SIZE=4096
INFLIGHT=16
