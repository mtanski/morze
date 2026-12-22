#!/bin/bash
# 1 MiB shape at MTU 1500 (745 datagrams per unit), 2 total in-flight
# to match the receive-ring sizing contract. Memory backend: no store wear.
PROFILE_DESC="1 MiB units at MTU 1500 (745-datagram units), 2 in flight total, memory backend"
LANES=1
CLIENTS=2
CHUNKS=256
SIZE=1048576
INFLIGHT=1
MTU=1500
BACKEND=mem
