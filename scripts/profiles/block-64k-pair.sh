#!/bin/bash
# The standard per-lane shape: 4 clients over 1 lane, 64 KiB
# payloads, 16 in-flight per client (64 total -- at the engine
# limit, see small-4k). This is the reference configuration the
# other profiles tweak one knob of at a time.
PROFILE_DESC="standard shape: 1 lane, 4 clients, 64 KiB, inflight 16"
LANES=1
CLIENTS=4
CHUNKS=16384
SIZE=65536
INFLIGHT=16
