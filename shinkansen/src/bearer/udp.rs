//! Portable non-blocking `std::net::UdpSocket` [`Bearer`].
//!
//! Uses plain `send_to` / `recv_from` with zero `io_uring`, `laneio`, or
//! `reactor` dependencies so clients compile and run on any OS and inside
//! `io_uring`-disabled containers.

use std::io;
use std::net::{SocketAddr, UdpSocket};

use crate::bearer::{
    size_socket_buffers, udp_payload_limit_error, Bearer, Capabilities, UDP_PAYLOAD_MAX,
};

/// Non-blocking standard-library UDP datagram bearer.
pub struct StdUdpBearer {
    socket: UdpSocket,
    max_packet: usize,
    sent: usize,
    received: usize,
}

impl StdUdpBearer {
    /// Bind a non-blocking UDP socket at `addr` with the given packet ceiling.
    pub fn bind(addr: SocketAddr, max_packet: usize) -> io::Result<Self> {
        let socket = UdpSocket::bind(addr)?;
        Self::from_socket(socket, max_packet)
    }

    /// Wrap an existing `UdpSocket`, switching it to non-blocking mode and
    /// applying the crate's default socket buffer sizing.
    pub fn from_socket(socket: UdpSocket, max_packet: usize) -> io::Result<Self> {
        socket.set_nonblocking(true)?;
        size_socket_buffers(&socket);
        Ok(Self {
            socket,
            max_packet,
            sent: 0,
            received: 0,
        })
    }

    /// Return the local socket address this bearer is bound to.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket.local_addr()
    }

    /// Borrow the underlying `UdpSocket`.
    pub fn socket(&self) -> &UdpSocket {
        &self.socket
    }
}

impl Bearer for StdUdpBearer {
    type Peer = SocketAddr;

    fn same_peer_host(a: &SocketAddr, b: &SocketAddr) -> bool {
        a.ip() == b.ip()
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities {
            max_packet: self.max_packet,
            path_mtu: crate::config::PATH_MTU_DEFAULT,
            multi_iovec_gso_seg_max: None,
            zero_copy_recv: false,
        }
    }

    fn send(&mut self, bytes: &[u8], peer: &Self::Peer) -> io::Result<usize> {
        if bytes.len() > UDP_PAYLOAD_MAX {
            return Err(udp_payload_limit_error(bytes.len()));
        }
        let n = self.socket.send_to(bytes, peer)?;
        self.sent = self.sent.saturating_add(1);
        Ok(n)
    }

    fn poll_recv(&mut self, buf: &mut [u8]) -> io::Result<Option<(usize, Self::Peer)>> {
        match self.socket.recv_from(buf) {
            Ok((n, peer)) => {
                self.received = self.received.saturating_add(1);
                Ok(Some((n, peer)))
            }
            Err(e)
                if e.kind() == io::ErrorKind::WouldBlock
                    || e.kind() == io::ErrorKind::Interrupted =>
            {
                Ok(None)
            }
            Err(e) => Err(e),
        }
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
    use crate::bearer::is_udp_payload_limit_error;

    #[test]
    fn std_udp_bearer_loopback_send_recv_and_limits() {
        let lo: SocketAddr = "127.0.0.1:0".parse().expect("loopback addr");
        let mut a = StdUdpBearer::bind(lo, UDP_PAYLOAD_MAX).expect("bind a");
        let mut b = StdUdpBearer::bind(lo, UDP_PAYLOAD_MAX).expect("bind b");
        let b_addr = b.local_addr().expect("b local_addr");
        let a_addr = a.local_addr().expect("a local_addr");

        let mut buf = [0u8; 64];
        assert_eq!(b.poll_recv(&mut buf).expect("empty recv"), None);

        let err = a
            .send(&vec![0u8; UDP_PAYLOAD_MAX + 1], &b_addr)
            .expect_err("oversize");
        assert!(is_udp_payload_limit_error(&err));

        assert_eq!(a.send(b"ping", &b_addr).expect("send"), 4);
        assert_eq!(a.sent_packets(), 1);

        let (n, from) = loop {
            if let Some(pkt) = b.poll_recv(&mut buf).expect("recv") {
                break pkt;
            }
            std::thread::yield_now();
        };
        assert_eq!(from, a_addr);
        assert_eq!(&buf[..n], b"ping");
        assert_eq!(b.received_packets(), 1);
    }
}
