# The standard 64 KiB shape at MTU 9000 (R1 step 4g): the frame is
# 8908 bytes (9000 - 92), so a 64 KiB payload leaves in 8 datagrams
# instead of loopback's one -- the jumbo path the engine was built
# for, now with the frames actually fitting the link (decision D1).
# Memory backend: no store, no wear. The veth measurement this
# profile records is the one R1 closes against (16.3K pairs/s before
# the frame change). A twin of mtu-1500-64k with the MTU swapped.
PROFILE_DESC="standard shape at MTU 9000 (8908-byte frames, no IP fragmentation), memory backend"
LANES=1
CLIENTS=4
CHUNKS=16384
SIZE=65536
INFLIGHT=16
MTU=9000
BACKEND=mem
