#!/bin/bash
# Standard per-lane shape: 4 clients over 1 lane, 64 KiB
# payloads, 16 in-flight per client (64 total).
PROFILE_DESC="standard shape: 1 lane, 4 clients, 64 KiB, inflight 16"
LANES=1
CLIENTS=4
CHUNKS=16384
SIZE=65536
INFLIGHT=16
