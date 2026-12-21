# AF_XDP Bearer Design (R21 & R7)

Design for adding an `AF_XDP` bearer behind `shinkansen`'s existing
`Bearer` and `laneio::Source` contracts, per `REVIEW.md` D5, R7, and R21.

## 1. Implementing `Bearer` and `laneio::Source`

### `shinkansen::bearer::Bearer` (`shinkansen/src/bearer/mod.rs:274-596`)

`AfXdpBearer` implements `Bearer` with `type Peer = SocketAddr;` (matching
`BatchIoUring` at `shinkansen/src/bearer/iouring_batch.rs:2010`), resolving
peer IP to `(dst_mac, next_hop_ip)` on TX via neighbor table / ARP / static
config.

- **`capabilities(&self) -> Capabilities`** (`mod.rs:230-241`):
  ```rust
  Capabilities {
      max_packet: self.path_mtu.saturating_sub(L3_L4_HDR) as usize, // 1472 @ 1500, 8972 @ 9000
      path_mtu: self.path_mtu,
      multi_iovec_gso_seg_max: None, // AF_XDP TX has no scatter-gather or UDP_SEGMENT GSO
      zero_copy_recv: true,          // UMEM frames serve poll_recv_owned
  }
  ```
- **TX methods**:
  - `send(&mut self, bytes: &[u8], peer: &Self::Peer) -> io::Result<usize>` --
    write L2/L3/L4 headers into UMEM frame headroom, copy `bytes`, push
    descriptor to TX ring, kick `sendto(fd, NULL, 0, MSG_DONTWAIT, ...)` if
    `XDP_RING_NEED_WAKEUP` is set.
  - `send_batch(&mut self, batch: &[(Self::Peer, &[u8])]) -> io::Result<usize>` --
    populate up to N TX descriptors and issue one TX doorbell kick (or defer
    when `self.defer_submit` is true).
  - `send_gather(&mut self, peer: &Self::Peer, header: &[u8], body: bytes::Bytes) -> io::Result<usize>` --
    AF_XDP requires one contiguous frame per packet (no gather iovecs); see
    Section 2 for headroom layout.
  - `send_gathers(&mut self, peer: &Self::Peer, items: &[(&[u8], bytes::Bytes)]) -> io::Result<usize>` --
    submit contiguous frames into the TX ring with a single tail bump/kick.
  - `submit_tx(&mut self) -> io::Result<()>` -- publish TX producer index and
    conditionally wake the kernel.
  - `deferred_submit(&mut self, on: bool)` -- toggle `self.defer_submit`.
- **RX methods**:
  - `arm_receive_on_owner(&mut self) -> io::Result<()>` -- pre-populate the
    Fill Ring (`fq`) with free UMEM frame addresses on the owning lane thread.
  - `poll_recv(&mut self, buf: &mut [u8]) -> io::Result<Option<(usize, Self::Peer)>>` --
    fallback copy out of UMEM frame.
  - `poll_recv_owned(&mut self) -> io::Result<Option<(OwnedRecv, Self::Peer)>>` --
    dequeue from RX ring (`rq`), parse L2/L3/L4 + verify UDP dst port (and
    checksum when enabled), wrap in `OwnedRecv::new_at(buf, payload_start)`
    (`mod.rs:135-142`) so `as_slice()` returns the shinkansen datagram without
    copying.
  - `recycle_owned(&mut self, h: OwnedRecv)` -- return the UMEM frame address
    to the local free list / Fill Ring (`fq`).
  - `frame_recycle_queue(&self) -> Option<RecycleQueue>` --
    `Some(Arc::clone(&self.drop_queue))` for cross-thread `Bytes::from_owner`
    drops (`mod.rs:101-103`).
- **Ring integration & idle wake**:
  - `shared_ring(&self) -> Option<Arc<laneio::Ring>>` --
    `Some(Arc::clone(&self.ring))` so `diskio::BlockDevice` shares the lane
    ring (`snode/src/lib.rs:254-273`).
  - `wait_for_completion(&mut self, cap_us: u64) -> io::Result<usize>` -- wait
    on the lane's `io_uring` ring with a `POLL_ADD` SQE watching the AF_XDP
    socket `fd` alongside `diskio` SQEs, so a single `io_uring_enter` wakes
    on either network or NVMe completions.
  - `reap_foreign(&mut self) -> io::Result<()>` -- reap the lane's `io_uring`
    CQ to park `DOMAIN_DEVICE` completions during quiesce/shutdown.
- **Accounting / diagnostics**: implement `sent_packets`,
  `received_packets`, `tx_failed`, `ring_buffers`, `rx_errors`,
  `slot_rejections`, `recv_queue_bytes`, `recv_fill_permille`, `metrics`
  (defaulting `gso_stats` to zeros and `rearm_failures` to `(0, 0)`).

### `laneio::Source` (`laneio/src/lib.rs:58-115`)

`AfXdpBearer` registers its wake/poll SQEs under `laneio::DOMAIN_NETWORK`
(`0x4E53`, `laneio/src/domains.rs:14`):

- `domain(&self) -> u16` -> `laneio::DOMAIN_NETWORK`
- `push_sqe` / `push_sqes` -> `Ring::push_for` / `Ring::push_many_for`
  (matching `RingSource` at `laneio/src/lib.rs:738-785`)
- `submit(&self) -> io::Result<usize>` -> `self.ring.submit_at(...)`
- `take_completions(&self, out: &mut Vec<(u64, i32)>)` -> `self.ring.take(DOMAIN_NETWORK, out)`
- `has_work(&self) -> bool` -> `self.ring.pending(DOMAIN_NETWORK) || self.has_xsk_pending()`
- `has_queued(&self) -> bool` -> `self.ring.queued_of(DOMAIN_NETWORK) > 0 || self.has_work()`

Network `laneio::Budget` shrinks to `sq = 1` (one `POLL_ADD` / multishot poll
on the XSK fd) + `cq = 2`, because XSK RX/TX descriptors live in the UMEM
lockless rings rather than the `io_uring` SQ/CQ.

## 2. UMEM Frame Layout, Headroom, and R7 Interaction

### Header sizes in the repository

| Layer | Size | Source |
|---|---|---|
| L2 Ethernet (no VLAN) | 14 B (+4 B if 802.1Q) | standard |
| L3 IPv4 / IPv6 | 20 B / 40 B | standard |
| L4 UDP | 8 B | standard |
| **Network headers (L2+L3+L4)** | **42 B (IPv4) / 62 B (IPv6)** | |
| Shinkansen common `Header` | **36 B** (`HEADER_LEN`) | `shinkansen/src/rpc/header.rs:20` |
| DATA `FRAME_HEADER_LEN` | **17 B** | `shinkansen/src/client/session/wire.rs:17` |
| `REPLY_HEADER_LEN` | **11 B** | `shinkansen/src/client/session/wire.rs:7` |
| `REQUEST_HEADER_LEN` | **64 B** | `shinkansen/src/rpc/request.rs:29` |

Totals before payload:
- **RX/TX reply frame**: `42 + 36 + 17 + 11 = 106 B` (IPv4) / `126 B` (IPv6).
- **RX/TX request frame**: `42 + 36 + 17 + 64 = 159 B` (IPv4) / `179 B` (IPv6).

(Note: `REVIEW.md` R7's "78 bytes" counts `42 + 36 = 78 B` for L2+L3+L4+common
`Header` alone. Including DATA + reply/request headers, the payload offset
is 106 B or 159 B on IPv4 -- never 4096-aligned.)

### UMEM chunk & headroom design

- **4096 B chunk** for MTU 1500 (`256 B` `XDP_PACKET_HEADROOM` + `14 + 20 + 8 + 1472 = 1514 B`).
- **16384 B chunk** with `XDP_UMEM_UNALIGNED_CHUNK_FLAG` for MTU 9000 (or
  multi-buffer XDP where supported).
- Reserve **`XSK_TX_HEADROOM = 128 B`** (covers IPv6 `62 B` + shinkansen
  `Header + FRAME_HEADER + REPLY_HEADER = 64 B` = `126 B`, rounded to 8 B) or
  **256 B** (matching kernel `XDP_PACKET_HEADROOM`).
- Current `shinkansen/src/transport/pool.rs:19` sets `HEADROOM = 72`. Bump or
  parameterize pool `HEADROOM` to `128 B` (or allocate TX frames from the
  bearer's UMEM pool) so `AfXdpBearer` can stamp L2+L3+L4 directly ahead of
  shinkansen headers and submit one contiguous UMEM frame with zero TX copies.
  Non-UMEM `bytes::Bytes` passed to `send_gather` fall back to copying
  `header + body` into a free UMEM TX chunk once.

### Interaction with R7 (`diskio/src/store.rs`)

Currently `HDR_LEN = 64`, `COMMIT_HDR_LEN = 64`, `COMMIT_ENTRY_LEN = 24`,
`ALIGN = 4096`, `STAGING_CAP = 4 MiB` (`diskio/src/store.rs:58-68`,
`1024-1085`). Records pack back-to-back into a 4096-aligned `Staging` buffer
and flush as one `O_DIRECT` write.

- **v1 (recommended)**: Keep the single staging copy on PUT and fold CRC32
  into that same copy pass (solving R6 simultaneously). No on-disk format
  change; write amplification remains 1.002x (64 KiB) / 1.03x (4 KiB).
- **Future R7 layout change** (only if profiling shows the staging copy
  dominates after R4-R10): move 64 B record headers into a metadata/commit
  region and align payloads to 4096 B on disk. Even then, multi-frame RX
  payloads at MTU 1500/9000 still require reassembly into contiguous
  4096-aligned buffers unless the wire format pads frames to 4096 B.

## 3. Capability Probe, Memlock, Kernel/veth, and Checksums

### Bind-time capability probe (`AfXdpBearer::bind_for_path`)

Return a typed error so `snode` can log and fall back to `BatchIoUring`:
1. `socket(AF_XDP, SOCK_RAW | SOCK_CLOEXEC, 0)` (checks `CONFIG_XDP_SOCKETS`
   and `CAP_NET_RAW` / `CAP_NET_ADMIN` / `CAP_BPF`).
2. `bind()` with `sockaddr_xdp { sxdp_family: AF_XDP, sxdp_ifindex, sxdp_queue_id, sxdp_flags }` --
   try `XDP_ZEROCOPY` first, fall back to `XDP_COPY`; probe
   `XDP_USE_NEED_WAKEUP`.
3. Attach minimal XDP redirect program (UDP dst port -> `BPF_MAP_TYPE_XSKMAP`);
   detach on `Drop`.

### `RLIMIT_MEMLOCK`

`XDP_UMEM_REG` pins UMEM in RAM and charges `RLIMIT_MEMLOCK` (e.g., `4096 * 4096 B = 16 MiB`, or `4096 * 16 KiB = 64 MiB` for jumbo/unaligned).
Raise `RLIMIT_MEMLOCK` to `RLIM_INFINITY` (or `>= umem_bytes + 16 MiB`) in
the orchestrator / startup, or surface a clear error naming `RLIMIT_MEMLOCK`.

### Kernel / veth considerations

- **veth pairs** support AF_XDP in `XDP_COPY` mode (useful for CI/integration
  tests without physical NICs); some kernels require a dummy `XDP_PASS`
  program on the peer end as well.
- **Jumbo MTU (9000)** requires `XDP_UMEM_UNALIGNED_CHUNK_FLAG` (probe at bind).
- **Multi-lane RSS**: bind each lane to a distinct `sxdp_queue_id`.

### Software UDP checksum fallback

- AF_XDP bypasses kernel checksum offload by default (unless `XDP_TX_METADATA`
  is supported on the NIC driver).
- Implement IPv4 header checksum (20 B) and software UDP checksum.
- Make software UDP checksum configurable on IPv4 (RFC 768 allows 0 when
  shinkansen's end-to-end CRC32C covers header and payload) and always on
  for IPv6 (mandatory per RFC 8200).

## 4. Staged Implementation & Verification Plan

1. **PR 1 -- Headroom & Bearer selection prep**: parameterize/raise
   `shinkansen/src/transport/pool.rs` `HEADROOM` to 128 B; add `--bearer udp|afxdp`
   CLI flag in `snode/src/main.rs` with clean fallback/error.
2. **PR 2 -- Packet header & checksum module (`shinkansen/src/bearer/xdp_pkt.rs`)**:
   pure-Rust L2/L3(IPv4+IPv6)/L4(UDP) encode/decode + IPv4/UDP checksums +
   unit tests.
3. **PR 3 -- UMEM & ring primitives (`shinkansen/src/bearer/af_xdp.rs`)**:
   page-aligned `mmap` UMEM, Fill/Completion/RX/TX rings with `Acquire`/`Release`
   ordering, `XDP_UMEM_REG`, `XDP_RING_NEED_WAKEUP`, bind-time probe, and
   minimal XSKMAP attach/detach.
4. **PR 4 -- `impl Bearer` + `impl laneio::Source` for `AfXdpBearer`**:
   wire `OwnedRecv::new_at`, `drop_queue`, `shared_ring()` + `POLL_ADD` wake,
   `--bearer afxdp`, and memlock setup.
5. **PR 5 -- R6/R7 follow-up**: fold CRC32 into the PUT staging copy (R6);
   re-evaluate R7 on-disk alignment only if profiling shows the staging copy
   is a bottleneck.

### Verification

- **Unit tests** (`scripts/capped.sh`): `xdp_pkt` round-trip/checksum/malformed
  tests; UMEM ring wraparound & `slot_rejections() == (0,0,0)`; graceful probe
  error when unprivileged/unsupported.
- **Integration tests (veth, `XDP_COPY`)**: small RPCs, 1 MiB streamed
  PUT/GET, R2 loss recovery, `diskio` co-tenancy on the shared `laneio::Ring`.
- **Benchmarks vs `BatchIoUring`**: mem backend first (D4), then cold read
  store; 1x1 latency, 16x16 / 64x16 throughput, `srv_cpu_us_per_op`,
  `io_uring_enter` rate, MTU 1500 & 9000, and IPv4 checksum ON vs OFF.
