//! In-memory sans-IO [`Bearer`] backed by bounded TX/RX queues.
//!
//! Enables driving [`crate::client::Session`] and [`crate::bearer::MuxBearer`]
//! without sockets, threads, or `io_uring` -- both for deterministic unit tests
//! and for external async runtimes (such as Tokio) that shuttle datagrams
//! between the queue bearer and a runtime-managed socket.

use std::collections::VecDeque;
use std::io;
use std::net::SocketAddr;

use crate::bearer::{Bearer, Capabilities};

/// Pure in-memory datagram bearer with explicit bounded TX and RX queues.
pub struct QueueBearer {
    max_packet: usize,
    max_queue_len: usize,
    tx: VecDeque<(SocketAddr, Vec<u8>)>,
    rx: VecDeque<(SocketAddr, Vec<u8>)>,
    sent: usize,
    received: usize,
}

impl QueueBearer {
    /// Create a new `QueueBearer` with the given packet size ceiling and
    /// per-direction queue capacity.
    pub fn new(max_packet: usize, max_queue_len: usize) -> Self {
        Self {
            max_packet,
            max_queue_len,
            tx: VecDeque::new(),
            rx: VecDeque::new(),
            sent: 0,
            received: 0,
        }
    }

    /// Push one inbound datagram into the RX queue.
    ///
    /// Returns `false` if the RX queue is already at capacity or the datagram
    /// exceeds `max_packet`.
    pub fn push_rx(&mut self, peer: SocketAddr, data: Vec<u8>) -> bool {
        if self.rx.len() >= self.max_queue_len || data.len() > self.max_packet {
            return false;
        }
        self.rx.push_back((peer, data));
        true
    }

    /// Pop the oldest outbound datagram from the TX queue.
    pub fn pop_tx(&mut self) -> Option<(SocketAddr, Vec<u8>)> {
        self.tx.pop_front()
    }

    /// Drain all queued outbound datagrams into `out` in FIFO order.
    pub fn drain_tx(&mut self, out: &mut Vec<(SocketAddr, Vec<u8>)>) {
        out.extend(self.tx.drain(..));
    }

    /// Number of queued outbound datagrams waiting to be transmitted.
    pub fn tx_len(&self) -> usize {
        self.tx.len()
    }

    /// Number of queued inbound datagrams waiting to be polled.
    pub fn rx_len(&self) -> usize {
        self.rx.len()
    }
}

impl Bearer for QueueBearer {
    type Peer = SocketAddr;

    fn capabilities(&self) -> Capabilities {
        Capabilities {
            max_packet: self.max_packet,
            path_mtu: u32::try_from(self.max_packet).unwrap_or(u32::MAX),
            multi_iovec_gso_seg_max: None,
            zero_copy_recv: false,
        }
    }

    fn send(&mut self, bytes: &[u8], peer: &Self::Peer) -> io::Result<usize> {
        if bytes.len() > self.max_packet {
            #[cfg(unix)]
            return Err(io::Error::from_raw_os_error(libc::EMSGSIZE));
            #[cfg(not(unix))]
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "datagram exceeds max_packet",
            ));
        }
        if self.tx.len() >= self.max_queue_len {
            return Err(io::Error::from(io::ErrorKind::WouldBlock));
        }
        self.tx.push_back((*peer, bytes.to_vec()));
        self.sent = self.sent.saturating_add(1);
        Ok(bytes.len())
    }

    fn poll_recv(&mut self, buf: &mut [u8]) -> io::Result<Option<(usize, Self::Peer)>> {
        let Some((_, front)) = self.rx.front() else {
            return Ok(None);
        };
        if front.len() > buf.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "receive buffer smaller than queued datagram",
            ));
        }
        let (peer, data) = self.rx.pop_front().expect("checked front");
        let n = data.len();
        buf[..n].copy_from_slice(&data);
        self.received = self.received.saturating_add(1);
        Ok(Some((n, peer)))
    }

    fn sent_packets(&self) -> usize {
        self.sent
    }

    fn received_packets(&self) -> usize {
        self.received
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bearer::MuxBearer;
    use crate::client::Session;
    use crate::rpc::dispatch::{Event, HandlerOutcome, Mutability, Reply, Request, RpcHandler};
    use crate::transport::Budget;

    struct EchoHandler;

    impl RpcHandler for EchoHandler {
        fn name(&self) -> &'static str {
            "echo"
        }

        fn tag(&self) -> u8 {
            0x01
        }

        fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
            HandlerOutcome::Reply(Reply::Ok {
                body: bytes::Bytes::copy_from_slice(req.payload),
            })
        }
    }

    #[test]
    fn queue_bearer_tx_rx_and_backpressure() {
        let peer: SocketAddr = "127.0.0.1:9000".parse().expect("addr");
        let mut q = QueueBearer::new(64, 2);

        assert_eq!(q.send(b"one", &peer).expect("send 1"), 3);
        assert_eq!(q.send(b"two", &peer).expect("send 2"), 3);
        assert_eq!(q.sent_packets(), 2);
        let err = q.send(b"three", &peer).expect_err("backpressure");
        assert_eq!(err.kind(), io::ErrorKind::WouldBlock);
        assert_eq!(q.tx_len(), 2);

        let err_big = q.send(&[0u8; 65], &peer).expect_err("oversized");
        #[cfg(unix)]
        assert_eq!(err_big.raw_os_error(), Some(libc::EMSGSIZE));
        #[cfg(not(unix))]
        assert_eq!(err_big.kind(), io::ErrorKind::InvalidInput);

        let mut drained = Vec::new();
        q.drain_tx(&mut drained);
        assert_eq!(drained.len(), 2);
        assert_eq!(drained[0].1, b"one");
        assert_eq!(drained[1].1, b"two");
        assert_eq!(q.tx_len(), 0);

        assert!(q.push_rx(peer, b"hello".to_vec()));
        assert!(q.push_rx(peer, b"world".to_vec()));
        assert!(!q.push_rx(peer, b"full".to_vec()));
        assert!(!q.push_rx(peer, vec![0u8; 65]));
        assert_eq!(q.rx_len(), 2);

        let mut buf = [0u8; 16];
        let (n, from) = q.poll_recv(&mut buf).expect("poll 1").expect("some");
        assert_eq!(from, peer);
        assert_eq!(&buf[..n], b"hello");
        assert_eq!(q.received_packets(), 1);

        let mut tiny = [0u8; 2];
        assert!(q.poll_recv(&mut tiny).is_err());
        // Datagram was left queued on too-small buffer and succeeds with a larger one.
        assert_eq!(q.rx_len(), 1);
        let (n, from) = q.poll_recv(&mut buf).expect("poll 2").expect("some");
        assert_eq!(from, peer);
        assert_eq!(&buf[..n], b"world");
        assert_eq!(q.received_packets(), 2);
        assert_eq!(q.poll_recv(&mut buf).expect("empty"), None);
    }

    #[test]
    fn mux_bearer_demuxes_over_queue_bearer() {
        let addr: SocketAddr = "127.0.0.1:9100".parse().expect("addr");
        let mux = MuxBearer::new(QueueBearer::new(4096, 64));
        let mut s1 = Session::client(mux.slot(), Budget::new(4, 1500), addr);
        let mut s2 = Session::client(mux.slot(), Budget::new(4, 1500), addr);
        let _ = s1.poll(0);
        let _ = s2.poll(0);

        let mut out = Vec::new();
        mux.with_inner(|q| q.drain_tx(&mut out));
        assert!(
            !out.is_empty(),
            "expected at least one handshake packet queued on inner bearer"
        );
    }

    #[test]
    fn session_sansio_handshake_and_rpc_over_queue_bearer() {
        let client_addr: SocketAddr = "127.0.0.1:10001".parse().expect("client addr");
        let server_addr: SocketAddr = "127.0.0.1:10002".parse().expect("server addr");

        let client_bearer = QueueBearer::new(4096, 64);
        let server_bearer = QueueBearer::new(4096, 64);

        let mut client = Session::client(client_bearer, Budget::new(4, 1500), server_addr);
        let mut server = Session::server(server_bearer, Budget::new(4, 1500));
        server.add_handler(Box::new(EchoHandler));

        let mut req_sent = false;
        let mut got_reply = false;
        let mut to_server = Vec::new();
        let mut to_client = Vec::new();

        for now_ms in 100u64..150 {
            if !req_sent {
                match client.submit(
                    0x01,
                    0,
                    0,
                    b"sansio-echo",
                    Mutability::ReadOnlyIdempotent,
                    5_000,
                    now_ms,
                ) {
                    Ok(id) => {
                        assert!(id > 0);
                        req_sent = true;
                    }
                    Err(crate::client::session::SubmitError::Handshake) => {}
                    Err(err) => panic!("unexpected submit error: {err:?}"),
                }
            }
            let events = client.poll(now_ms);
            for ev in events {
                match ev {
                    Event::Completed { reply, .. } => match reply {
                        Reply::Ok { body } => {
                            assert_eq!(body.as_ref(), b"sansio-echo");
                            got_reply = true;
                        }
                        other => panic!("unexpected reply: {other:?}"),
                    },
                    other => panic!("unexpected client event: {other:?}"),
                }
            }
            if got_reply {
                break;
            }

            client.bearer_ref_mut().drain_tx(&mut to_server);
            for (_, pkt) in to_server.drain(..) {
                assert!(server.bearer_ref_mut().push_rx(client_addr, pkt));
            }
            let _ = server.poll(now_ms);
            server.bearer_ref_mut().drain_tx(&mut to_client);
            for (_, pkt) in to_client.drain(..) {
                assert!(client.bearer_ref_mut().push_rx(server_addr, pkt));
            }
        }
        assert!(got_reply, "did not complete sans-IO RPC roundtrip");
    }
}
