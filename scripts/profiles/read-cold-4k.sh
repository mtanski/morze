#!/bin/bash
# Cold 4 KiB reads against a dedicated 4 GiB store populated once.
# All later runs are read-only.
PROFILE_DESC="cold 4 KiB reads: dedicated 4 GiB store, populated once"
LANES=1
CLIENTS=1
INFLIGHT=16
SIZE=4096
CHUNKS=900000
BACKEND=segment
GET_ONLY=1
READ_STORE=1
READ_STORE_DIR="$HOME/scratch/integration/read-store-4k"
STORE_GIB=4
