#!/bin/bash
# Cold reads: gets of records not in staging. The server starts
# DIRECTLY on the populated read store (READ_STORE_DIR; run
# read-populate first) -- a fresh process has nothing in its
# staging buffer, so every get of the 300,000 records (each exactly
# once) is a device read through the lane ring. Reads cost no SSD
# wear, so this profile may be run freely; it is also the stress
# for the shared ring work (reads push the device's queue depth
# through the lane ring). 4 clients x 16 in-flight = 64.
#
# MTU: the topology default (9000) applies. To measure the same
# cold reads on a 1500 fabric there is no separate profile -- pass
# the override on the command line and the orchestrator re-MTUs the
# veth AND passes --mtu to the server and bench (R1 step 4g):
#   scripts/integration.sh run read-cold mtu=1500
PROFILE_DESC="cold reads: gets of records not in staging (server restarted on the populated store)"
LANES=1
CLIENTS=4
INFLIGHT=16
SIZE=65536
CHUNKS=300000
BACKEND=segment
GET_ONLY=1
READ_STORE=1
