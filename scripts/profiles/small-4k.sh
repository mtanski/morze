#!/bin/bash
# Small-block throughput: 4 lanes x 4 clients, 4 KiB payloads,
# 64 total in-flight.
PROFILE_DESC="small-block throughput: 4 lanes x 4 clients, 4 KiB, 64 total in-flight"
LANES=4
CLIENTS=4
CHUNKS=65536
SIZE=4096
INFLIGHT=16
