#!/bin/bash
# One-time populate of the persistent read store (READ_STORE_DIR,
# default ~/scratch/integration/read-store): 300,000 x 64 KiB
# records (19.7 GB) written to disk EXACTLY ONCE, into 25 GiB lane
# images (409,600 chunks capacity at 64 KiB -- this stays at
# 300,000). NOT a measured profile: no baseline line is recorded,
# the images are never deleted, and a re-run skips when the store
# already holds the expected record count. Feeds read-cold, whose
# cold reads need the server restarted on a full store.
PROFILE_DESC="one-time: fill the read store (writes to disk once)"
LANES=1
CLIENTS=4
INFLIGHT=16
SIZE=65536
CHUNKS=300000
PUT_ONLY=1
BACKEND=segment
POPULATE=1
