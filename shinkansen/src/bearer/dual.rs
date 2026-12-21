//! Two bearers under one, routed by traffic class (design.md, N18).
//!
//! `lat` and `blk` datagrams share one socket, so a bulk stream
//! at line rate sits in front of every small reply in the socket
//! buffer. `DualBearer` puts them on two sockets (two UDP ports, or
//! two NIC queues behind bearers of another kind): a datagram whose
//! header class is `CLASS_BLK` leaves on the second bearer, everything
//! else on the first, and receives drain the latency socket before the
//! bulk one. N5: "bulk traffic yields to latency traffic on the same
//! session".
//!
//! What this isolates is the socket buffers. Queueing discipline below
//! the sockets (SO_PRIORITY, separate VLANs or NIC queues) is the
//! operator's.
//!
//! Clients need nothing: they send requests to the latency port and
//! accept replies from either (a session keys replies by request id,
//! never by source address).

use super::Bearer;
use crate::rpc::header::CLASS_BLK;

/// Where the header's `class` byte sits in a datagram: after the
/// 4-byte magic, version, type, 2-byte flags and 4-byte length. Read
/// directly so routing does not pay for a header decode; a test pins
/// it to `Header::from_bytes`.
pub const CLASS_OFFSET: usize = 12;

/// Routes datagrams to one of two bearers by their traffic class.
pub struct DualBearer<A: Bearer, B: Bearer<Peer = A::Peer>> {
    lat: A,
    blk: B,
}

impl<A: Bearer, B: Bearer<Peer = A::Peer>> DualBearer<A, B> {
    pub fn new(lat: A, blk: B) -> Self {
        Self { lat, blk }
    }

    /// The latency bearer: requests, small replies, control.
    pub fn lat(&self) -> &A {
        &self.lat
    }

    /// The bulk bearer: streaming reply messages.
    pub fn blk(&self) -> &B {
        &self.blk
    }

    /// The latency bearer, mutable (to bind or inspect it).
    pub fn lat_mut(&mut self) -> &mut A {
        &mut self.lat
    }

    /// The bulk bearer, mutable.
    pub fn blk_mut(&mut self) -> &mut B {
        &mut self.blk
    }

    /// Which side a datagram leaves on: `true` for the bulk bearer.
    fn is_bulk(bytes: &[u8]) -> bool {
        bytes.len() > CLASS_OFFSET && bytes[CLASS_OFFSET] == CLASS_BLK
    }
}

impl<A: Bearer, B: Bearer<Peer = A::Peer>> Bearer for DualBearer<A, B> {
    type Peer = A::Peer;

    fn same_peer_host(a: &Self::Peer, b: &Self::Peer) -> bool {
        A::same_peer_host(a, b)
    }

    fn send(&mut self, bytes: &[u8], peer: &Self::Peer) -> std::io::Result<usize> {
        if Self::is_bulk(bytes) {
            self.blk.send(bytes, peer)
        } else {
            self.lat.send(bytes, peer)
        }
    }

    fn send_batch(&mut self, batch: &[(Self::Peer, &[u8])]) -> std::io::Result<usize> {
        let mut accepted = 0usize;
        let mut i = 0usize;
        while i < batch.len() {
            let bulk = Self::is_bulk(batch[i].1);
            let mut end = i + 1;
            while end < batch.len() && Self::is_bulk(batch[end].1) == bulk {
                end += 1;
            }
            let res = if bulk {
                self.blk.send_batch(&batch[i..end])
            } else {
                self.lat.send_batch(&batch[i..end])
            };
            match res {
                Ok(n) => {
                    accepted += n;
                    if n < end - i {
                        return Ok(accepted);
                    }
                }
                Err(e) if accepted == 0 => return Err(e),
                Err(_) => return Ok(accepted),
            }
            i = end;
        }
        Ok(accepted)
    }

    fn send_gather(
        &mut self,
        peer: &Self::Peer,
        header: &[u8],
        body: bytes::Bytes,
    ) -> std::io::Result<usize> {
        if Self::is_bulk(header) {
            self.blk.send_gather(peer, header, body)
        } else {
            self.lat.send_gather(peer, header, body)
        }
    }

    fn send_gathers(
        &mut self,
        peer: &Self::Peer,
        items: &[(&[u8], bytes::Bytes)],
    ) -> std::io::Result<usize> {
        let mut accepted = 0usize;
        let mut i = 0usize;
        while i < items.len() {
            let bulk = Self::is_bulk(items[i].0);
            let mut end = i + 1;
            while end < items.len() && Self::is_bulk(items[end].0) == bulk {
                end += 1;
            }
            let res = if bulk {
                self.blk.send_gathers(peer, &items[i..end])
            } else {
                self.lat.send_gathers(peer, &items[i..end])
            };
            match res {
                Ok(n) => {
                    accepted += n;
                    if n < end - i {
                        return Ok(accepted);
                    }
                }
                Err(e) if accepted == 0 => return Err(e),
                Err(_) => return Ok(accepted),
            }
            i = end;
        }
        Ok(accepted)
    }

    fn deferred_submit(&mut self, on: bool) {
        self.lat.deferred_submit(on);
        self.blk.deferred_submit(on);
    }

    fn submit_tx(&mut self) -> std::io::Result<()> {
        self.lat.submit_tx()?;
        self.blk.submit_tx()
    }

    fn wait_for_completion(&mut self, cap_us: u64) -> std::io::Result<usize> {
        // Service the bulk bearer without blocking first so TX flushes and
        // fill-ring refills run and ready bulk completions return immediately
        // instead of parking on the latency bearer.
        let blk_n = self.blk.wait_for_completion(0)?;
        if blk_n > 0 {
            let lat_n = self.lat.wait_for_completion(0)?;
            return Ok(lat_n + blk_n);
        }
        self.lat.wait_for_completion(cap_us)
    }

    fn reap_foreign(&mut self) -> std::io::Result<()> {
        self.lat.reap_foreign()?;
        self.blk.reap_foreign()
    }

    /// Drain the latency bearer first; the bulk bearer only when the
    /// latency socket is empty.
    fn poll_recv(&mut self, buf: &mut [u8]) -> std::io::Result<Option<(usize, Self::Peer)>> {
        match self.lat.poll_recv(buf)? {
            some @ Some(_) => Ok(some),
            None => self.blk.poll_recv(buf),
        }
    }

    /// The smaller of the two sides' size caps: a datagram the
    /// session builds must fit BOTH bearers (the bulk side's path can
    /// be the smaller one). Streaming fragments leave on the bulk
    /// side, so its multi-iovec GSO capability is the one that
    /// matters. Zero-copy receive stays OFF (the old trait default):
    /// this wrapper does not forward `poll_recv_owned`.
    fn capabilities(&self) -> crate::bearer::Capabilities {
        let lat = self.lat.capabilities();
        let blk = self.blk.capabilities();
        crate::bearer::Capabilities {
            max_packet: lat.max_packet.min(blk.max_packet),
            path_mtu: lat.path_mtu.min(blk.path_mtu),
            multi_iovec_gso_seg_max: blk.multi_iovec_gso_seg_max,
            zero_copy_recv: false,
        }
    }

    fn sent_packets(&self) -> usize {
        self.lat.sent_packets() + self.blk.sent_packets()
    }

    fn received_packets(&self) -> usize {
        self.lat.received_packets() + self.blk.received_packets()
    }

    /// The shared ring of whichever side runs on the lane's ring
    /// (the latency side first): a `BatchIoUring` inside either
    /// bearer hands its ring out, a non-ring bearer reports `None`.
    #[cfg(feature = "iouring")]
    fn shared_ring(&self) -> Option<std::sync::Arc<laneio::Ring>> {
        self.lat.shared_ring().or_else(|| self.blk.shared_ring())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rpc::header::{Header, CLASS_LAT, HeaderSpec, VER};
    use crate::rpc::wire::encode_datagram;
    use std::collections::VecDeque;

    /// An in-memory bearer with an inbox and an outbox, so a test can
    /// see which side a datagram left on and what each side receives.
    #[derive(Default)]
    struct Mem {
        inbox: VecDeque<Vec<u8>>,
        outbox: Vec<Vec<u8>>,
        wait_caps: Vec<u64>,
        wait_ready: usize,
    }

    impl Bearer for Mem {
        type Peer = ();
        fn send(&mut self, bytes: &[u8], _: &()) -> std::io::Result<usize> {
            self.outbox.push(bytes.to_vec());
            Ok(bytes.len())
        }
        fn wait_for_completion(&mut self, cap_us: u64) -> std::io::Result<usize> {
            self.wait_caps.push(cap_us);
            Ok(self.wait_ready)
        }
        fn poll_recv(&mut self, buf: &mut [u8]) -> std::io::Result<Option<(usize, ())>> {
            Ok(self.inbox.pop_front().map(|d| {
                let n = d.len().min(buf.len());
                buf[..n].copy_from_slice(&d[..n]);
                (n, ())
            }))
        }
        fn capabilities(&self) -> crate::bearer::Capabilities {
            crate::bearer::Capabilities {
                max_packet: 4096,
                ..crate::bearer::Capabilities::default()
            }
        }
        fn sent_packets(&self) -> usize {
            self.outbox.len()
        }
        fn received_packets(&self) -> usize {
            0
        }
    }

    fn datagram(class: u8, packet_number: u64) -> Vec<u8> {
        let header = Header::new(HeaderSpec {
            ver: VER,
            type_: 1,
            flags: 0,
            length: 0,
            class,
            hlen: 0,
            session_id: 1,
            packet_number,
        });
        let mut out = Vec::new();
        encode_datagram(&header, b"payload", &mut out);
        out
    }

    /// The routing offset is where the header really keeps the class.
    #[test]
    fn class_offset_is_the_header_s_class_byte() {
        for class in [0u8, 1, 7] {
            let d = datagram(class, 1);
            let (h, _) = crate::rpc::wire::decode_datagram(&d).unwrap();
            assert_eq!(h.class, class);
            assert_eq!(d[CLASS_OFFSET], class);
        }
        assert_eq!(std::mem::offset_of!(Header, class), CLASS_OFFSET);
    }

    /// Streaming datagrams leave on the bulk bearer; everything else
    /// (requests, small replies, control, and anything too short to
    /// carry a class) on the latency bearer.
    #[test]
    fn sends_route_by_class() {
        let mut dual = DualBearer::new(Mem::default(), Mem::default());
        dual.send(&datagram(CLASS_LAT, 1), &()).unwrap();
        dual.send(&datagram(CLASS_BLK, 2), &()).unwrap();
        dual.send(&datagram(9, 3), &()).unwrap();
        dual.send(&[0u8; 5], &()).unwrap();
        assert_eq!(dual.lat.outbox.len(), 3, "lat: class 0, class 9, too short");
        assert_eq!(dual.blk.outbox.len(), 1, "blk: class 1 only");
        assert_eq!(dual.sent_packets(), 4);
    }

    /// Receives drain the latency bearer before the bulk one, whatever
    /// arrived on which.
    #[test]
    fn receives_drain_latency_first() {
        let mut dual = DualBearer::new(Mem::default(), Mem::default());
        dual.lat.inbox.push_back(vec![1]);
        dual.blk.inbox.push_back(vec![9]);
        dual.lat.inbox.push_back(vec![2]);
        let mut buf = [0u8; 16];
        let order: Vec<u8> = (0..3)
            .filter_map(|_| {
                let (n, _) = dual.poll_recv(&mut buf).ok()??;
                Some(buf[n - 1])
            })
            .collect();
        assert_eq!(order, vec![1, 2, 9], "both latency datagrams, then bulk");
        assert!(dual.poll_recv(&mut buf).unwrap().is_none());
    }

    #[test]
    fn wait_for_completion_services_bulk_without_blocking() {
        let mut dual = DualBearer::new(
            Mem {
                wait_ready: 2,
                ..Mem::default()
            },
            Mem {
                wait_ready: 3,
                ..Mem::default()
            },
        );
        let n = dual.wait_for_completion(10_000).unwrap();
        assert_eq!(n, 5);
        assert_eq!(dual.blk.wait_caps, vec![0]);
        assert_eq!(
            dual.lat.wait_caps,
            vec![0],
            "must not park on lat when bulk already has ready completions"
        );

        dual.blk.wait_ready = 0;
        dual.lat.wait_ready = 1;
        dual.blk.wait_caps.clear();
        dual.lat.wait_caps.clear();
        let n = dual.wait_for_completion(10_000).unwrap();
        assert_eq!(n, 1);
        assert_eq!(dual.blk.wait_caps, vec![0]);
        assert_eq!(dual.lat.wait_caps, vec![10_000]);
    }
}
