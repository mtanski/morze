# AF_XDP Bearer

Kernel UDP sockets traverse the network stack on every packet. `AF_XDP`
bypasses the kernel socket path using lockless UMEM rings, reducing per-packet
CPU cost behind `shinkansen`'s existing `Bearer` and `laneio::Source` traits.

## 1. Implementing `Bearer` and `laneio::Source`

### `shinkansen::bearer::Bearer`

`AfXdpBearer` implements `Bearer` with `type Peer = SocketAddr`. On TX, it
resolves the peer IP address to a next-hop Ethernet MAC address using
`NeighborResolver`. Cold `/proc/net/arp` seeding runs once at bind time via
`NeighborResolver::seed_from_proc_arp` (guarded by
`reactor_core::assert_not_in_reactor_lane`); `NeighborResolver::resolve` on
lane threads runs purely in memory and performs no I/O.

- **`capabilities(&self) -> Capabilities`:**

```rust
Capabilities {
    max_packet: self.path_mtu.saturating_sub(L3_L4_HDR) as usize, // 1472 @ 1500, 8972 @ 9000
    path_mtu: self.path_mtu,
    multi_iovec_gso_seg_max: None, // no scatter-gather or UDP_SEGMENT GSO
    zero_copy_recv: true,          // UMEM frames back poll_recv_owned
}
```

- **TX methods:**
  - `send` writes L2/L3/L4 headers into UMEM headroom, copies `bytes`, pushes a
    TX descriptor, and kicks `sendto` if `XDP_RING_NEED_WAKEUP` is set.
  - `send_batch` populates up to N TX descriptors and issues one kick (or
    defers when `self.defer_submit` is true).
  - `send_gather` builds one contiguous frame per packet. See Section 2 for
    the headroom layout.
  - `send_gathers` submits contiguous frames with a single tail bump and kick.
  - `submit_tx` publishes the TX producer index and conditionally wakes the
    kernel.
  - `deferred_submit` toggles `self.defer_submit`.

- **RX methods:**
  - `arm_receive_on_owner` populates the Fill Ring (`fq`) with free UMEM frame
    addresses on the owning lane thread.
  - `poll_recv` performs a fallback copy out of a UMEM frame.
  - `poll_recv_owned` dequeues from the RX ring (`rq`), parses L2/L3/L4,
    checks the UDP destination port (and checksum when enabled), and wraps the
    slice in `OwnedRecv::new_at(buf, payload_start)` without copying.
  - `recycle_owned` returns the UMEM frame address to the local free list or
    Fill Ring.
  - `frame_recycle_queue` returns `Some(Arc::clone(&self.drop_queue))`, a
    lock-free indexed `RecycleQueue` for cross-thread `Bytes::from_owner`
    drops, with no mutex on `OwnedRecv::drop` or lane drains.

- **Ring integration and idle wakeup:**
  - `shared_ring` returns `Some(Arc::clone(&self.ring))` so
    `diskio::BlockDevice` shares the lane ring.
  - `wait_for_completion` waits on the lane's `io_uring` ring with a
    `POLL_ADD` SQE on the AF_XDP socket file descriptor alongside `diskio`
    SQEs. One `io_uring_enter` call wakes on either network or NVMe
    completions.
  - `reap_foreign` reaps the lane's `io_uring` CQ to park `DOMAIN_DEVICE`
    completions during quiesce and shutdown.

- **Accounting and diagnostics:** implements `sent_packets`,
  `received_packets`, `tx_failed`, `ring_buffers`, `rx_errors`,
  `slot_rejections`, `recv_queue_bytes`, `recv_fill_permille`, and `metrics`.
  `gso_stats` defaults to zeros and `rearm_failures` returns `(0, 0)`.

### `laneio::Source`

`AfXdpBearer` registers poll SQEs under `laneio::DOMAIN_NETWORK` (`0x4E53`):

| Method | Behavior |
| --- | --- |
| `domain` | `laneio::DOMAIN_NETWORK` |
| `push_sqe` / `push_sqes` | `Ring::push_for` / `Ring::push_many_for` |
| `submit` | `self.ring.submit_at(...)` |
| `take_completions` | `self.ring.take(DOMAIN_NETWORK, out)` |
| `has_work` | `self.ring.pending(DOMAIN_NETWORK) \|\| self.has_xsk_pending()` |
| `has_queued` | `self.ring.queued_of(DOMAIN_NETWORK) > 0 \|\| self.has_work()` |

Network `laneio::Budget` shrinks to `sq = 1` and `cq = 2`. XSK RX/TX
descriptors reside in the lockless UMEM rings rather than the `io_uring`
SQ/CQ.

## 2. UMEM Frame Layout, Headroom, and Alignment

### Header sizes

| Layer | Size | Source |
| --- | --- | --- |
| L2 Ethernet (no VLAN) | 14 B (+4 B if 802.1Q) | standard |
| L3 IPv4 / IPv6 | 20 B / 40 B | standard |
| L4 UDP | 8 B | standard |
| Network headers (L2+L3+L4) | 42 B (IPv4) / 62 B (IPv6) | sum |
| Shinkansen `Header` | 36 B (`HEADER_LEN`) | `shinkansen/src/rpc/header.rs` |
| DATA frame header | 17 B | `protocol.md`, section 3 |
| Reply header | 11 B | `protocol.md`, section 4 |
| `REQUEST_HEADER_LEN` | 64 B | `shinkansen/src/rpc/request.rs` |

Total bytes before payload:

- **Reply frame:** 106 B (IPv4) or 126 B (IPv6).
- **Request frame:** 159 B (IPv4) or 179 B (IPv6).

### UMEM and 4-ring layout

```text
+-------------------------------------------------------------------+
|                        UMEM (mmap, page-aligned)                  |
|   [chunk 0][chunk 1][chunk 2] ... [chunk N-1]                     |
|   (4096 B @ MTU 1500, 16384 B @ MTU 9000)                         |
+-------------------------------------------------------------------+
        |  frame addrs    ^  rx descs     |  tx descs     ^  done
        v                 |               v               |  addrs
  +-----------+     +-----------+   +-----------+   +-----------+
  | Fill (fq) |     |  RX (rq)  |   |  TX (tx)  |   | Comp (cq) |
  | U -> K    |     |  K -> U   |   |  U -> K   |   |  K -> U   |
  +-----------+     +-----------+   +-----------+   +-----------+
        |                 ^               |               ^
        v                 |               v               |
  +-----------------------------------------------------------------+
  |              Kernel XSK / NIC queue (sxdp_queue_id)             |
  |              XDP redirect -> BPF_MAP_TYPE_XSKMAP                |
  +-----------------------------------------------------------------+

U = user space (AfXdpBearer)     K = kernel / NIC driver
Note: io_uring SQ/CQ carries only POLL_ADD on the AF_XDP fd
      (Budget: sq = 1, cq = 2) alongside diskio SQEs.

Single UMEM chunk (TX/RX headroom layout):
+--------------------+--------------+-------------+-----------------+
| XDP_PACKET_HEADROOM| L2 + L3 + L4 | Shinkansen  | Payload         |
| (256 B / >=128 B)  | 42 B (v4) /  | hdr + frame | bytes           |
|                    | 62 B (v6)    |             |                 |
+--------------------+--------------+-------------+-----------------+
```

### UMEM chunk and headroom

- **MTU 1500:** 4096 B chunk (`256 B` `XDP_PACKET_HEADROOM` + `1514 B` max
  frame).
- **MTU 9000:** 16384 B chunk with `XDP_UMEM_UNALIGNED_CHUNK_FLAG` (or
  multi-buffer XDP where supported).
- Reserve `XSK_TX_HEADROOM = 128 B` (covers IPv6 `62 B` plus Shinkansen
  headers `64 B`) or `256 B` (matching `XDP_PACKET_HEADROOM`).
- Pool `HEADROOM` in `shinkansen/src/transport/pool.rs` must be at least
  `128 B` so `AfXdpBearer` can write L2/L3/L4 headers directly ahead of
  Shinkansen headers without TX copies.
- Non-UMEM `bytes::Bytes` values passed to `send_gather` fall back to a single
  copy into a free UMEM TX chunk.

### Storage interaction

On-disk data segments in `diskio/` are 4096 B-aligned `O_DIRECT` extents.
Because network payloads arrive at 106 B or 159 B offsets inside MTU-sized
frames, multi-frame RX payloads still reassemble into 4096 B-aligned buffers
before hitting disk.

## 3. Capability Probe, Memlock, Kernel/veth, and Checksums

### Bind-time capability probe (`AfXdpBearer::bind_for_path`)

`AfXdpBearer::bind_for_path` returns a typed error so the caller can log the
failure and fall back to `BatchIoUring`:

1. Call `socket(AF_XDP, SOCK_RAW | SOCK_CLOEXEC, 0)` to check
   `CONFIG_XDP_SOCKETS` and `CAP_NET_RAW`, `CAP_NET_ADMIN`, or `CAP_BPF`.
2. Bind `sockaddr_xdp { sxdp_family: AF_XDP, sxdp_ifindex, sxdp_queue_id,
   sxdp_flags }`. Attempt `XDP_ZEROCOPY` first, then fall back to `XDP_COPY`.
   Probe `XDP_USE_NEED_WAKEUP`.
3. Attach a minimal XDP redirect program mapping the UDP destination port to
   `BPF_MAP_TYPE_XSKMAP`. Detach the program on `Drop`.

### `RLIMIT_MEMLOCK`

`XDP_UMEM_REG` pins UMEM pages and charges `RLIMIT_MEMLOCK`:

- 4096 x 4 KiB chunks: 16 MiB.
- 4096 x 16 KiB chunks: 64 MiB.

Raise `RLIMIT_MEMLOCK` to `RLIM_INFINITY` (or at least `umem_bytes + 16 MiB`)
at startup, or return an error naming `RLIMIT_MEMLOCK`.

### Kernel and veth considerations

- **veth pairs:** support AF_XDP in `XDP_COPY` mode for CI and integration
  tests. Some kernels require a dummy `XDP_PASS` program on the peer end.
- **Jumbo MTU (9000):** requires `XDP_UMEM_UNALIGNED_CHUNK_FLAG`.
- **Multi-lane RSS:** bind each lane to a distinct `sxdp_queue_id`.

### Multi-lane 1:1 queue steering

Linux `xsk_rcv_check()` requires `xsk->queue_id == ctx->rx_queue_index`, so
XDP cannot redirect a packet across RX queues. To keep independent UMEMs, no
shared rings, no cross-lane handoff, and full `XDP_ZEROCOPY`, use 1:1
`queue i <-> lane i` with one port per lane (`dst_port = P + i`):

- **XDP eBPF:** match `P <= dst_port < P + K` and redirect via
  `XSKMAP[ctx->rx_queue_index]`.
- **Real NICs:** program hardware flow-director rules with
  `ethtool -N <nic> flow-type udp4 dst-port <P+i> action <i>`.
- **veth testbench:** configure `K` queues with `ethtool -L` and steer on the
  peer veth with `tc` egress via `scripts/setup-veth-afxdp.sh`:
  `tc filter add dev <peer> egress protocol ip flower ip_proto udp dst_port <P+i> action skbedit queue_mapping <i>`.
- **Multi-drive host limits:** Linux allows one XDP program per NIC (use one
  multi-drive process per host or a pinned shared `XSKMAP` / SR-IOV VF per
  drive) and caps `total_lanes_per_NIC <= NIC_RX_queues`.

### Software checksums

AF_XDP bypasses kernel checksum offload unless the driver supports
`XDP_TX_METADATA`:

- Implement the 20 B IPv4 header checksum and software UDP checksum.
- Keep the IPv4 UDP checksum configurable (RFC 768 allows zero when Shinkansen
  end-to-end CRC32C covers the frame).
- Keep the IPv6 UDP checksum always enabled (required by RFC 8200).

## 4. Implementation and Verification Plan

1. **Headroom and bearer selection:** raise pool `HEADROOM` to 128 B and wire
   bearer selection (`--bearer udp|afxdp`) in the host binary.
2. **Packet headers (`shinkansen/src/bearer/xdp_pkt.rs`):** pure-Rust L2,
   IPv4/IPv6, and UDP encode and decode routines with checksums and unit tests.
3. **UMEM and rings (`shinkansen/src/bearer/af_xdp.rs`):** page-aligned `mmap`
   UMEM, Fill/Completion/RX/TX rings with `Acquire`/`Release` ordering,
   `XDP_UMEM_REG`, `XDP_RING_NEED_WAKEUP`, bind probe, and XSKMAP
   attach/detach.
4. **Trait wiring:** implement `Bearer` and `laneio::Source` for
   `AfXdpBearer`, wire `OwnedRecv::new_at`, `drop_queue`, `shared_ring()`,
   `POLL_ADD` wakeup, and memlock setup.

### Verification

- **Unit tests:** `xdp_pkt` round-trip, checksum, and malformed-packet tests;
  UMEM ring wraparound and `slot_rejections() == (0, 0, 0)`; typed probe error
  when unprivileged or unsupported.
- **Integration tests (veth, `XDP_COPY`):** small RPCs, 1 MiB streamed PUT and
  GET, loss recovery, and `diskio` co-tenancy on the shared `laneio::Ring`.
- **Benchmarks against `BatchIoUring`:** memory backend first, then cold read
  store. Compare 1x1 latency, 16x16 and 64x16 throughput, `srv_cpu_us_per_op`,
  `io_uring_enter` rate, MTU 1500 and 9000, and IPv4 checksum enabled versus
  disabled.

## See Also

- [design.md](design.md)
- [protocol.md](protocol.md)
- [rdma.md](rdma.md)
