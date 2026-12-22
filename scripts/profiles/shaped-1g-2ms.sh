#!/bin/bash
# Grant pacing under a shaped link: rate 1gbit + delay 2ms on
# namespace egress. In-flight stays low (4 lanes x 2).
PROFILE_DESC="shaped link: rate 1gbit delay 2ms, 4 lanes x inflight 2"
LANES=4
CLIENTS=4
CHUNKS=16384
SIZE=65536
INFLIGHT=2
NETEM="rate 1gbit delay 2ms"
