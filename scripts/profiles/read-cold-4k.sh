#!/bin/bash
# Cold 4 KiB reads: the read-cold shape against its OWN 4 GiB SB v5
# store (READ_STORE_DIR below, populated ONCE by read-populate run with
# read_store_dir=~/scratch/integration/read-store-4k store_gib=4
# size=4096 chunks=900000 clients=1). The 4 GiB SB v5 image (15 x 256
# MiB data segments, 2 x 65 MiB ping-pong checkpoint slots) holds
# 983,040 x 4 KiB chunks; 900,000 leaves clean headroom with zero
# NoSpace (3.43 GiB payload, 1.00x read amp on SB v5). All later runs
# are READ-ONLY and open from the persisted MZCP checkpoint.
PROFILE_DESC="cold 4 KiB reads: the dedicated 4 GiB SB v5 store, populated once"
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
