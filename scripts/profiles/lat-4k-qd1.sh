#!/bin/bash
# Unloaded latency probe: one client, one chunk in flight, 4 KiB
# payloads. Latency here is the bare round trip (put submit ->
# verified get complete) with nothing queued behind it.
PROFILE_DESC="unloaded 4 KiB latency: 1 client, inflight 1"
LANES=1
CLIENTS=1
CHUNKS=20000
SIZE=4096
INFLIGHT=1
