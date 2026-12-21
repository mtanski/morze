#!/bin/bash
# Grant pacing under a shaped link: rate 1gbit + delay 2ms on
# namespace egress (the old gbit tier). In-flight stays LOW
# (4 lanes x 2): under a shaper, deep queues collapse into drops
# and retransmit storms; 2 per lane tracks the granted rate
# cleanly (measured on the old loopback tier).
PROFILE_DESC="shaped link: rate 1gbit delay 2ms, 4 lanes x inflight 2"
LANES=4
CLIENTS=4
CHUNKS=16384
SIZE=65536
INFLIGHT=2
NETEM="rate 1gbit delay 2ms"
