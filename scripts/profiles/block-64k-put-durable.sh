#!/bin/bash
# Durable write path (R11 Step 3): same shape as block-64k-put.sh
# with FLUSH=durable (group-commit timer, acks wait for fdatasync).
#
# D4 SSD wear budget: 4096 * 64 KiB = 256 MiB payload per run
# (~257 MiB on disk including 64 B record headers, commit blocks,
# and 4 KiB batch padding).
PROFILE_DESC="durable write path: 1 lane, 64 KiB put-only, inflight 16, flush durable (256 MiB)"
LANES=1
CLIENTS=4
CHUNKS=4096
SIZE=65536
INFLIGHT=16
PUT_ONLY=1
FLUSH=durable
