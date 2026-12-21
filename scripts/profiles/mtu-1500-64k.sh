# The standard 64 KiB shape at MTU 1500 (R1 step 4g): the frame is
# 1408 bytes (1500 - 92), so a 64 KiB payload leaves in ~47
# datagrams that are NOT IP-fragmented -- the same logic as the
# jumbo profiles, smaller frames (decision D1: the protocol keeps
# working at 1500). Memory backend: no store, no wear. The negotiated
# frame size is visible in the server's ready line (mtu 1500) and
# the bench's stderr (per-lane path mtu). A twin of loopmtu-64k with
# the MTU as the only real difference.
PROFILE_DESC="standard shape at MTU 1500 (1408-byte frames, no IP fragmentation), memory backend"
LANES=1
CLIENTS=4
CHUNKS=16384
SIZE=65536
INFLIGHT=16
MTU=1500
BACKEND=mem
