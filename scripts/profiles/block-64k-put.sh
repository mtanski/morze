#!/bin/bash
# Write path alone: the standard shape with --put-only (a chunk
# counts at put ack, no get). Isolates the store/write path from
# the read path.
PROFILE_DESC="write path alone: 1 lane, 64 KiB put-only, inflight 16"
LANES=1
CLIENTS=4
CHUNKS=32768
SIZE=65536
INFLIGHT=16
PUT_ONLY=1
