//! The io_uring UDP bearer: the kernel drives the receive path.
//!
//! One thread owns this bearer (one transport, one ring, one socket).
//! Receives are delivered through a kernel io_uring SQE/CQE pair via
//! a plain `recv`. Sends go through the plain `UdpSocket::send_to`
//! path, the same as the UDP bearer.
//!
//! DEMUX RECEIVE: single-shot `RecvMsg` SQEs (one outstanding at a
//! time, like the plain-`Recv` shape this replaced) carry the
//! source address in the msghdr per completion, so this bearer
//! demultiplexes any number of peers -- unlike the old peer-slot
//! shape, where the source was carried out of band. The batch
//! bearer (`iouring_batch`) is the multishot sibling sharing the
//! same demux receive semantics.

use std::io;
use std::net::{SocketAddr, UdpSocket};
use std::os::unix::io::RawFd;

pub struct IoUringTransport {
    ring: io_uring::IoUring,
    socket: UdpSocket,
    raw_fd: RawFd,
    recv_buf: Vec<u8>,
    pending: bool,
    /// RecvMsg template (stable heap addresses): the kernel fills
    /// `recv_name` with the source address per completion.
    msghdr: Box<libc::msghdr>,
    #[allow(dead_code)] // kernel writes peer address here per completion
    recv_name: Box<libc::sockaddr_storage>,
    #[allow(dead_code)] // pointed to by msghdr; read by the kernel
    recv_iov: Box<libc::iovec>,
    sent: usize,
    received: usize,
    max_packet: usize,
}

// The transport is driven by one thread per lane; all pointers point
// into owned buffers of the struct. The session owns this and is moved
// into the lane's thread, so the struct must be Send.
// SAFETY: no other thread reads or writes these buffers while the ring
// is in use.
unsafe impl Send for IoUringTransport {}

impl IoUringTransport {
    pub fn bind(local: SocketAddr, max_packet: usize) -> io::Result<Self> {
        let socket = UdpSocket::bind(local)?;
        socket.set_nonblocking(true)?;
        // Burst absorption: see bearer::size_socket_buffers -- the
        // kernel drops datagrams silently when a receive buffer
        // overflows, and the engine recovers by resending, but a
        // generous buffer absorbs the burst instead.
        super::size_socket_buffers(&socket);
        let raw_fd = std::os::unix::io::AsRawFd::as_raw_fd(&socket);
        let ring = io_uring::IoUring::new(32)?;
        let mut recv_buf = vec![0u8; max_packet];
        let mut recv_name = Box::new(unsafe { std::mem::zeroed::<libc::sockaddr_storage>() });
        let mut recv_iov = Box::new(libc::iovec {
            iov_base: recv_buf.as_mut_ptr() as *mut libc::c_void,
            iov_len: recv_buf.len(),
        });
        let msghdr = Box::new(libc::msghdr {
            msg_name: recv_name.as_mut() as *mut _ as *mut libc::c_void,
            msg_namelen: std::mem::size_of::<libc::sockaddr_storage>() as libc::socklen_t,
            msg_iov: &mut *recv_iov,
            msg_iovlen: 1,
            msg_control: std::ptr::null_mut(),
            msg_controllen: 0,
            msg_flags: 0,
        });
        Ok(Self {
            ring,
            socket,
            raw_fd,
            recv_buf,
            pending: false,
            msghdr,
            recv_name,
            recv_iov,
            sent: 0,
            received: 0,
            max_packet,
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.socket
            .local_addr()
            .unwrap_or_else(|_| SocketAddr::from(([0, 0, 0, 0], 0)))
    }

    pub fn max_packet(&self) -> usize {
        self.max_packet
    }

    pub fn send(&mut self, bytes: &[u8], peer: &SocketAddr) -> io::Result<usize> {
        if bytes.len() > self.max_packet {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "packet exceeds max_packet",
            ));
        }
        let n = self.socket.send_to(bytes, peer)?;
        self.sent += 1;
        Ok(n)
    }

    pub fn poll_recv(&mut self, buf: &mut [u8]) -> io::Result<Option<(usize, SocketAddr)>> {
        let mut first_n: Option<usize> = None;
        let mut saw_cqe = false;
        {
            let mut cq = self.ring.completion();
            for cqe in &mut cq {
                saw_cqe = true;
                let n = cqe.result();
                if n <= 0 {
                    continue;
                }
                self.received += 1;
                if first_n.is_none() {
                    first_n = Some(n as usize);
                }
            }
        }
        // CQEs taken off the plain ring: global census half.
        laneio::enters::global_cqes_add(saw_cqe as u64);
        let had_pending = self.pending;
        self.pending = false;

        if let Some(n) = first_n {
            let len = n.min(self.recv_buf.len()).min(buf.len());
            buf[..len].copy_from_slice(&self.recv_buf[..len]);
            let peer = {
                let namelen = self.msghdr.msg_namelen as usize;
                let name = unsafe {
                    std::slice::from_raw_parts(
                        self.recv_name.as_ref() as *const libc::sockaddr_storage as *const u8,
                        namelen.min(std::mem::size_of::<libc::sockaddr_storage>()),
                    )
                };
                super::iouring_batch::parse_sockaddr(name).unwrap_or_else(|| {
                    self.socket
                        .local_addr()
                        .unwrap_or_else(|_| SocketAddr::from(([0, 0, 0, 0], 0)))
                })
            };
            self.rearm()?;
            return Ok(Some((len, peer)));
        }

        if saw_cqe || !had_pending {
            self.rearm()?;
        }
        Ok(None)
    }

    fn rearm(&mut self) -> io::Result<()> {
        let entry = io_uring::opcode::RecvMsg::new(
            io_uring::types::Fd(self.raw_fd),
            self.msghdr.as_mut() as *mut libc::msghdr,
        )
        .build();
        {
            let mut sq = self.ring.submission();
            unsafe { sq.push(&entry) }.map_err(|_| {
                io::Error::new(io::ErrorKind::WouldBlock, "submission queue full")
            })?;
        }
        laneio::enters::global_count(laneio::enters::G_UDP_SUBMIT, false);
        self.ring.submit()?;
        self.pending = true;
        Ok(())
    }

    pub fn sent_packets(&self) -> usize {
        self.sent
    }

    pub fn received_packets(&self) -> usize {
        self.received
    }
}

impl super::Bearer for IoUringTransport {
    type Peer = SocketAddr;

    fn send(&mut self, bytes: &[u8], peer: &Self::Peer) -> io::Result<usize> {
        IoUringTransport::send(self, bytes, peer)
    }

    fn poll_recv(&mut self, buf: &mut [u8]) -> io::Result<Option<(usize, Self::Peer)>> {
        IoUringTransport::poll_recv(self, buf)
    }

    fn capabilities(&self) -> super::Capabilities {
        super::Capabilities {
            max_packet: IoUringTransport::max_packet(self),
            ..super::Capabilities::default()
        }
    }

    fn sent_packets(&self) -> usize { self.sent_packets() }

    fn received_packets(&self) -> usize { self.received_packets() }
}
