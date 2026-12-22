#!/bin/bash
# Cold reads: gets of records not in staging (server restarted on
# the populated read store). Reads cost no SSD wear.
PROFILE_DESC="cold reads: gets of records not in staging (server restarted on the populated store)"
LANES=1
CLIENTS=4
INFLIGHT=16
SIZE=65536
CHUNKS=300000
BACKEND=segment
GET_ONLY=1
READ_STORE=1
