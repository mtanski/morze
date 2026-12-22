#!/bin/bash
# One-time populate of the persistent read store (300,000 x 64 KiB
# records written once). Feeds read-cold.
PROFILE_DESC="one-time: fill the read store (writes to disk once)"
LANES=1
CLIENTS=4
INFLIGHT=16
SIZE=65536
CHUNKS=300000
PUT_ONLY=1
BACKEND=segment
POPULATE=1
