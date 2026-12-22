#!/bin/bash
# Standard 64 KiB shape at MTU 1500 (1408-byte frames, no IP fragmentation).
# Memory backend: no store, no wear.
PROFILE_DESC="standard shape at MTU 1500 (1408-byte frames, no IP fragmentation), memory backend"
LANES=1
CLIENTS=4
CHUNKS=16384
SIZE=65536
INFLIGHT=16
MTU=1500
BACKEND=mem
