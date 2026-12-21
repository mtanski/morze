# The 1 MiB shape at MTU 1500: one unit is 745 datagrams (1 MiB /
# 1408-byte frames), the worst fragmentation shape the engine
# serves. Kept at TWO total in-flight (2 clients x 1) deliberately:
# R16 -- 1 MiB put+get at 4+ in-flight per lane stalls under a
# grant/window interaction, unresolved -- and one 1 MiB unit in
# flight is also the receive-ring sizing contract (bind_for_path
# holds a whole unit with one frame missing; two concurrent units
# would not fit at this MTU). Memory backend: no store, no wear.
# Re-check after R1/R16 before raising the concurrency.
PROFILE_DESC="1 MiB units at MTU 1500 (745-datagram units), 2 in flight total, memory backend"
LANES=1
CLIENTS=2
CHUNKS=256
SIZE=1048576
INFLIGHT=1
MTU=1500
BACKEND=mem
