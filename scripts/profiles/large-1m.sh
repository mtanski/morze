#!/bin/bash
# Serial streaming: one client, one 1 MiB chunk in flight at a
# time. No pipelining -- pure large-payload round trips.
PROFILE_DESC="serial 1 MiB streaming: 1 client, inflight 1"
LANES=1
CLIENTS=1
CHUNKS=1024
SIZE=1048576
INFLIGHT=1
