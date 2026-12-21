# The 1 MiB shape at MTU 9000: one unit is 118 datagrams (1 MiB /
# 8908-byte frames). Kept at TWO total in-flight (2 clients x 1)
# deliberately: R16 -- 1 MiB put+get at 4+ in-flight per lane stalls
# under a grant/window interaction, unresolved -- and one unit in
# flight matches the receive-ring sizing contract (bind_for_path
# holds a whole unit with one frame missing). Memory backend: no
# store, no wear. Twin of mtu-1500-1m with the MTU swapped.
PROFILE_DESC="1 MiB units at MTU 9000 (118-datagram units), 2 in flight total, memory backend"
LANES=1
CLIENTS=2
CHUNKS=256
SIZE=1048576
INFLIGHT=1
MTU=9000
BACKEND=mem
