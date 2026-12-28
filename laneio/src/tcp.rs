//! `io_uring` `SO_REUSEPORT` TCP completion source tagged with
//! [`DOMAIN_TCP`].
//!
//! Follows `laneio`'s single-writer discipline: no `Mutex` or
//! `RwLock` sits on the lane hot path. All SQEs are pushed via the
//! shared `Arc<Ring>` with `user_data = tag(DOMAIN_TCP) | (token &
//! TCP_TOKEN_MASK)`.

use std::io;
use std::net::SocketAddr;
use std::os::fd::{FromRawFd, OwnedFd, RawFd};
use std::sync::Arc;

use io_uring::{opcode, types};

use crate::domains::{domain_of, tag, DOMAIN_TCP};
use crate::enters;
use crate::fixed_bufs::FixedReadPool;
use crate::{Ring, Source};

/// Low 48 bits of `user_data` available for caller tokens.
pub const TCP_TOKEN_MASK: u64 = 0x0000_FFFF_FFFF_FFFF;

/// Encode a caller token into a `DOMAIN_TCP`-tagged `user_data`.
#[inline]
pub const fn encode_user_data(token: u64) -> u64 {
    tag(DOMAIN_TCP) | (token & TCP_TOKEN_MASK)
}

/// Decode a `DOMAIN_TCP`-tagged `user_data` into its 48-bit token.
/// Returns `None` if the top 16 bits do not match `DOMAIN_TCP`.
#[inline]
pub fn decode_user_data(user_data: u64) -> Option<u64> {
    if domain_of(user_data) == DOMAIN_TCP {
        Some(user_data & TCP_TOKEN_MASK)
    } else {
        None
    }
}

/// Owned `sockaddr_storage` + length suitable for `io_uring::opcode::Connect`.
///
/// Heap-pin (`Box::new(SockAddrStorage::from_socket_addr(addr))`) before
/// passing `as_ptr()` to [`TcpSource::queue_connect`] so the pointer remains
/// valid and unmoved until the connect completion arrives (or is canceled and
/// reaped).
#[derive(Clone, Copy)]
pub struct SockAddrStorage {
    storage: libc::sockaddr_storage,
    len: libc::socklen_t,
}

impl SockAddrStorage {
    /// Convert a [`SocketAddr`] into a `libc::sockaddr_storage` pair.
    pub fn from_socket_addr(addr: SocketAddr) -> Self {
        let mut storage: libc::sockaddr_storage = unsafe { std::mem::zeroed() };
        let len = match addr {
            SocketAddr::V4(v4) => {
                let sa = libc::sockaddr_in {
                    sin_family: libc::AF_INET as libc::sa_family_t,
                    sin_port: v4.port().to_be(),
                    sin_addr: libc::in_addr {
                        s_addr: u32::from_ne_bytes(v4.ip().octets()),
                    },
                    sin_zero: [0; 8],
                };
                unsafe {
                    std::ptr::write(
                        (&mut storage as *mut libc::sockaddr_storage).cast::<libc::sockaddr_in>(),
                        sa,
                    );
                }
                std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t
            }
            SocketAddr::V6(v6) => {
                let sa = libc::sockaddr_in6 {
                    sin6_family: libc::AF_INET6 as libc::sa_family_t,
                    sin6_port: v6.port().to_be(),
                    sin6_flowinfo: v6.flowinfo(),
                    sin6_addr: libc::in6_addr {
                        s6_addr: v6.ip().octets(),
                    },
                    sin6_scope_id: v6.scope_id(),
                };
                unsafe {
                    std::ptr::write(
                        (&mut storage as *mut libc::sockaddr_storage).cast::<libc::sockaddr_in6>(),
                        sa,
                    );
                }
                std::mem::size_of::<libc::sockaddr_in6>() as libc::socklen_t
            }
        };
        Self { storage, len }
    }

    /// Raw pointer to the stored socket address.
    #[inline]
    pub fn as_ptr(&self) -> *const libc::sockaddr {
        (&self.storage as *const libc::sockaddr_storage).cast::<libc::sockaddr>()
    }

    /// Byte length of the initialized socket address.
    #[inline]
    pub fn len(&self) -> libc::socklen_t {
        self.len
    }

    /// Returns `true` if the stored address length is zero.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}

/// Decoded completion entry for a TCP SQE.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TcpCompletion {
    pub token: u64,
    pub result: i32,
}

/// `io_uring` TCP completion source backed by a shared lane `Ring`.
pub struct TcpSource {
    ring: Arc<Ring>,
    /// Reusable buffer for draining raw `(user_data, result)` pairs
    /// without allocating per round.
    scratch: Vec<(u64, i32)>,
    /// Reusable buffer for draining raw `(user_data, result, flags)`
    /// CQEs in `drain_all_for_drop` without allocating per round.
    raw_scratch: Vec<(u64, i32, u32)>,
}

impl TcpSource {
    /// Create a new `TcpSource` attached to `ring`.
    pub fn new(ring: Arc<Ring>) -> Self {
        Self {
            ring,
            scratch: Vec::new(),
            raw_scratch: Vec::new(),
        }
    }

    /// The backing lane ring.
    pub fn ring(&self) -> &Arc<Ring> {
        &self.ring
    }

    /// Bind and listen on `addr` with `SO_REUSEADDR`, `SO_REUSEPORT`,
    /// `SOCK_NONBLOCK`, and `SOCK_CLOEXEC`.
    pub fn bind_reuseport(addr: SocketAddr, backlog: i32) -> io::Result<OwnedFd> {
        let domain = match addr {
            SocketAddr::V4(_) => libc::AF_INET,
            SocketAddr::V6(_) => libc::AF_INET6,
        };
        let fd = unsafe {
            libc::socket(
                domain,
                libc::SOCK_STREAM | libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC,
                libc::IPPROTO_TCP,
            )
        };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // Wrap immediately so any subsequent error closes the fd.
        let owned = unsafe { OwnedFd::from_raw_fd(fd) };

        let one: libc::c_int = 1;
        let rc = unsafe {
            libc::setsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_REUSEADDR,
                (&one as *const libc::c_int).cast(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            )
        };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }

        let rc = unsafe {
            libc::setsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_REUSEPORT,
                (&one as *const libc::c_int).cast(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            )
        };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }

        let bind_rc = match addr {
            SocketAddr::V4(v4) => {
                let mut sa: libc::sockaddr_in = unsafe { std::mem::zeroed() };
                sa.sin_family = libc::AF_INET as libc::sa_family_t;
                sa.sin_port = v4.port().to_be();
                sa.sin_addr = libc::in_addr {
                    s_addr: u32::from_ne_bytes(v4.ip().octets()),
                };
                unsafe {
                    libc::bind(
                        fd,
                        (&sa as *const libc::sockaddr_in).cast(),
                        std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t,
                    )
                }
            }
            SocketAddr::V6(v6) => {
                let mut sa: libc::sockaddr_in6 = unsafe { std::mem::zeroed() };
                sa.sin6_family = libc::AF_INET6 as libc::sa_family_t;
                sa.sin6_port = v6.port().to_be();
                sa.sin6_flowinfo = v6.flowinfo();
                sa.sin6_addr = libc::in6_addr {
                    s6_addr: v6.ip().octets(),
                };
                sa.sin6_scope_id = v6.scope_id();
                unsafe {
                    libc::bind(
                        fd,
                        (&sa as *const libc::sockaddr_in6).cast(),
                        std::mem::size_of::<libc::sockaddr_in6>() as libc::socklen_t,
                    )
                }
            }
        };
        if bind_rc != 0 {
            return Err(io::Error::last_os_error());
        }

        let listen_rc = unsafe { libc::listen(fd, backlog) };
        if listen_rc != 0 {
            return Err(io::Error::last_os_error());
        }

        Ok(owned)
    }

    /// Create a non-blocking `SOCK_STREAM` socket matching `addr`'s IP family
    /// with `SOCK_CLOEXEC` and `TCP_NODELAY = 1`.
    pub fn socket_nonblocking_tcp(addr: SocketAddr) -> io::Result<OwnedFd> {
        let domain = match addr {
            SocketAddr::V4(_) => libc::AF_INET,
            SocketAddr::V6(_) => libc::AF_INET6,
        };
        let fd = unsafe {
            libc::socket(
                domain,
                libc::SOCK_STREAM | libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC,
                libc::IPPROTO_TCP,
            )
        };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        let owned = unsafe { OwnedFd::from_raw_fd(fd) };
        let one: libc::c_int = 1;
        let rc = unsafe {
            libc::setsockopt(
                fd,
                libc::IPPROTO_TCP,
                libc::TCP_NODELAY,
                (&one as *const libc::c_int).cast(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            )
        };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(owned)
    }

    /// Queue a `connect` SQE on `fd` targeting `[addr, addr + addr_len)`.
    ///
    /// Returns `false` if the SQ is full.
    ///
    /// # Safety
    ///
    /// - `addr` must point to a valid, initialized socket address of
    ///   `addr_len` bytes and remain allocated, unmoved, and immutable until
    ///   the corresponding completion arrives (or is canceled and reaped).
    /// - `fd` must be a valid open socket descriptor owned by the caller until
    ///   the corresponding completion arrives (or is canceled and reaped).
    pub unsafe fn queue_connect(
        &mut self,
        fd: RawFd,
        addr: *const libc::sockaddr,
        addr_len: libc::socklen_t,
        token: u64,
    ) -> bool {
        let entry = opcode::Connect::new(types::Fd(fd), addr, addr_len)
            .build()
            .user_data(encode_user_data(token));
        self.ring.push_for(DOMAIN_TCP, entry)
    }

    /// Queue an `accept4` SQE on `listen_fd` with `SOCK_NONBLOCK |
    /// SOCK_CLOEXEC`. Returns `false` if the SQ is full.
    pub fn queue_accept(&mut self, listen_fd: RawFd, token: u64) -> bool {
        let entry = opcode::Accept::new(
            types::Fd(listen_fd),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
        )
        .flags(libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC)
        .build()
        .user_data(encode_user_data(token));
        self.ring.push_for(DOMAIN_TCP, entry)
    }

    /// Queue a `recv` SQE on `fd` writing into `[buf_ptr, buf_ptr + len)`.
    ///
    /// Returns `false` if the SQ is full.
    ///
    /// # Safety
    ///
    /// - `buf_ptr` must be valid for writes of `len` bytes and remain
    ///   allocated, unmoved, and exclusively writable (no aliasing
    ///   references) until the corresponding completion arrives (or the
    ///   ring is dropped after canceling/reaping the op).
    /// - `buf_ptr` must be properly aligned for `u8` (trivially true
    ///   for non-null pointers) and must not be freed while the SQE is
    ///   in flight in the kernel.
    pub unsafe fn queue_recv(&mut self, fd: RawFd, buf_ptr: *mut u8, len: u32, token: u64) -> bool {
        let entry = opcode::Recv::new(types::Fd(fd), buf_ptr, len)
            .build()
            .user_data(encode_user_data(token));
        self.ring.push_for(DOMAIN_TCP, entry)
    }

    /// Queue a `send` SQE on `fd` reading from `[buf_ptr, buf_ptr + len)`
    /// with `MSG_NOSIGNAL` so peer disconnects return `EPIPE` instead of
    /// raising `SIGPIPE`.
    ///
    /// Returns `false` if the SQ is full.
    ///
    /// # Safety
    ///
    /// - `buf_ptr` must be valid for reads of `len` bytes and remain
    ///   allocated, unmoved, and immutable (no concurrent writes/aliasing
    ///   `&mut`) until the corresponding completion arrives (or the ring
    ///   is dropped after canceling/reaping the op).
    /// - `buf_ptr` must be properly aligned for `u8` (trivially true
    ///   for non-null pointers) and must not be freed while the SQE is
    ///   in flight in the kernel.
    pub unsafe fn queue_send(
        &mut self,
        fd: RawFd,
        buf_ptr: *const u8,
        len: u32,
        token: u64,
    ) -> bool {
        let entry = opcode::Send::new(types::Fd(fd), buf_ptr, len)
            .flags(libc::MSG_NOSIGNAL)
            .build()
            .user_data(encode_user_data(token));
        self.ring.push_for(DOMAIN_TCP, entry)
    }

    /// Queue a `close` SQE on `fd`. Returns `false` if the SQ is full.
    ///
    /// Callers holding an `OwnedFd` must call `into_raw_fd()` before
    /// queuing the close to avoid a double-close when the `OwnedFd`
    /// drops.
    pub fn queue_close(&mut self, fd: RawFd, token: u64) -> bool {
        let entry = opcode::Close::new(types::Fd(fd))
            .build()
            .user_data(encode_user_data(token));
        self.ring.push_for(DOMAIN_TCP, entry)
    }

    /// Queue an `ASYNC_CANCEL` SQE targeting the in-flight `DOMAIN_TCP`
    /// SQE tagged with `target_token`. The cancel SQE itself completes
    /// with `token`. Returns `false` if the SQ is full.
    pub fn queue_cancel(&mut self, target_token: u64, token: u64) -> bool {
        let entry = opcode::AsyncCancel::new(encode_user_data(target_token))
            .build()
            .user_data(encode_user_data(token));
        self.ring.push_for(DOMAIN_TCP, entry)
    }

    /// Drain all parked `DOMAIN_TCP` completions from the lane ring
    /// into `out`, decoding each `user_data` into its 48-bit token.
    pub fn drain_completions(&mut self, out: &mut Vec<TcpCompletion>) {
        self.scratch.clear();
        self.ring.take(DOMAIN_TCP, &mut self.scratch);
        out.extend(self.scratch.drain(..).map(|(ud, result)| TcpCompletion {
            token: ud & TCP_TOKEN_MASK,
            result,
        }));
    }

    /// Drain already-parked `DOMAIN_TCP` completions and reap raw CQEs
    /// directly from the ring into `out`, parking any non-TCP CQEs back
    /// into their own domain inboxes so nothing is lost.
    pub fn drain_all_for_drop(&mut self, out: &mut Vec<TcpCompletion>) {
        self.drain_completions(out);
        let ring = self.ring.clone();
        self.raw_scratch.clear();
        ring.with(|r| {
            let cq = r.completion();
            self.raw_scratch
                .extend(cq.map(|cqe| (cqe.user_data(), cqe.result(), cqe.flags())));
        });
        ring.cqes_add(self.raw_scratch.len() as u64);
        for &(ud, result, flags) in &self.raw_scratch {
            if domain_of(ud) == DOMAIN_TCP {
                out.push(TcpCompletion {
                    token: ud & TCP_TOKEN_MASK,
                    result,
                });
            } else {
                ring.park_with_flags(ud, result, flags);
            }
        }
    }

    /// Synchronously close a raw file descriptor that has no in-flight
    /// `io_uring` operations referencing it.
    ///
    /// # Safety
    ///
    /// `fd` must be owned by the caller and no SQE referencing it may
    /// remain in flight in the kernel.
    pub unsafe fn close_fd_sync(fd: RawFd) {
        libc::close(fd);
    }

    /// Best-effort attach of a classic BPF `SO_ATTACH_REUSEPORT_CBPF` filter
    /// steering incoming TCP connections by `client_src_port % lanes`.
    ///
    /// Returns `Ok(true)` if attached, `Ok(false)` when `lanes <= 1` or when
    /// the kernel does not support/permit the filter.
    pub fn attach_reuseport_cbpf(fd: RawFd, lanes: usize) -> io::Result<bool> {
        attach_reuseport_cbpf_src_port(fd, lanes)
    }
}

/// Best-effort attach of a classic BPF `SO_ATTACH_REUSEPORT_CBPF` filter
/// selecting `client_src_port % lanes` on a `SO_REUSEPORT` TCP listening
/// socket. Returns `Ok(false)` when unsupported or when `lanes <= 1`.
pub fn attach_reuseport_cbpf_src_port(fd: RawFd, lanes: usize) -> io::Result<bool> {
    if lanes <= 1 {
        return Ok(false);
    }
    if lanes > u32::MAX as usize {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("reuseport lane count {lanes} exceeds u32::MAX"),
        ));
    }
    // Classic BPF opcodes (from linux/filter.h):
    //   ldh [0]       ; TCP source port (network byte order, offset 0)
    //   mod #lanes    ; client_src_port % lanes
    //   ret a
    const BPF_LD: u16 = 0x00;
    const BPF_H: u16 = 0x08;
    const BPF_ABS: u16 = 0x20;
    const BPF_ALU: u16 = 0x04;
    const BPF_MOD: u16 = 0x90;
    const BPF_K: u16 = 0x00;
    const BPF_RET: u16 = 0x06;
    const BPF_A: u16 = 0x10;

    let mut filter = [
        libc::sock_filter {
            code: BPF_LD | BPF_H | BPF_ABS,
            jt: 0,
            jf: 0,
            k: 0,
        },
        libc::sock_filter {
            code: BPF_ALU | BPF_MOD | BPF_K,
            jt: 0,
            jf: 0,
            k: lanes as u32,
        },
        libc::sock_filter {
            code: BPF_RET | BPF_A,
            jt: 0,
            jf: 0,
            k: 0,
        },
    ];
    let prog = libc::sock_fprog {
        len: filter.len() as u16,
        filter: filter.as_mut_ptr(),
    };
    let rc = unsafe {
        libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_ATTACH_REUSEPORT_CBPF,
            (&prog as *const libc::sock_fprog).cast::<libc::c_void>(),
            std::mem::size_of::<libc::sock_fprog>() as libc::socklen_t,
        )
    };
    if rc == 0 {
        return Ok(true);
    }
    let err = io::Error::last_os_error();
    match err.raw_os_error() {
        Some(libc::ENOPROTOOPT | libc::EOPNOTSUPP | libc::EINVAL | libc::EPERM) => Ok(false),
        _ => Err(err),
    }
}

impl Source for TcpSource {
    fn domain(&self) -> u16 {
        DOMAIN_TCP
    }

    fn push_sqe(&self, entry: io_uring::squeue::Entry) -> bool {
        self.ring.push_for(DOMAIN_TCP, entry)
    }

    fn push_sqes(&self, entries: &mut Vec<io_uring::squeue::Entry>) -> usize {
        self.ring.push_many_for(DOMAIN_TCP, entries)
    }

    fn submit(&self) -> io::Result<usize> {
        self.ring.submit_at(enters::LANE_ROUND_SUBMIT)
    }

    fn take_completions(&self, out: &mut Vec<(u64, i32)>) {
        self.ring.take(DOMAIN_TCP, out)
    }

    fn has_work(&self) -> bool {
        self.ring.pending(DOMAIN_TCP)
    }

    fn has_queued(&self) -> bool {
        self.ring.queued_of(DOMAIN_TCP) > 0 || self.ring.pending(DOMAIN_TCP)
    }

    fn enters_json(&self) -> Option<String> {
        Some(enters::json(&self.ring.enters_snapshot()))
    }

    fn read_buf_pool(&self) -> Option<Arc<FixedReadPool>> {
        self.ring.read_buf_pool()
    }

    fn ensure_read_buf_pool(&self, slots: usize, slot_size: usize) -> Option<Arc<FixedReadPool>> {
        self.ring.ensure_read_buf_pool(slots, slot_size)
    }

    fn ensure_tiered_read_buf_pool(&self, max_mib: usize) -> Option<Arc<FixedReadPool>> {
        self.ring.ensure_tiered_read_buf_pool(max_mib)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::os::fd::AsRawFd;

    fn wait_for_token(src: &mut TcpSource, target: u64) -> i32 {
        let mut out = Vec::new();
        let ring = src.ring().clone();
        loop {
            src.drain_all_for_drop(&mut out);
            if let Some(pos) = out.iter().position(|c| c.token == target) {
                return out.remove(pos).result;
            }
            let _ = ring.submit();
            ring.wait(1, 50_000).expect("ring wait");
        }
    }

    #[test]
    fn queue_connect_send_recv_close_roundtrip() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind listener");
        let addr = listener.local_addr().expect("local addr");
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept");
            let mut buf = [0u8; 4];
            stream.read_exact(&mut buf).expect("server read");
            assert_eq!(&buf, b"ping");
            stream.write_all(b"pong").expect("server write");
        });

        let ring = Arc::new(Ring::new(16, 64).expect("ring"));
        let mut src = TcpSource::new(ring.clone());
        let fd = TcpSource::socket_nonblocking_tcp(addr).expect("socket");
        let storage = Box::new(SockAddrStorage::from_socket_addr(addr));

        assert!(unsafe { src.queue_connect(fd.as_raw_fd(), storage.as_ptr(), storage.len(), 1) });
        ring.submit().expect("submit connect");
        assert_eq!(wait_for_token(&mut src, 1), 0);

        let payload = Box::new(*b"ping");
        assert!(unsafe { src.queue_send(fd.as_raw_fd(), payload.as_ptr(), payload.len() as u32, 2) });
        ring.submit().expect("submit send");
        assert_eq!(wait_for_token(&mut src, 2), 4);

        let mut recv_buf = Box::new([0u8; 4]);
        assert!(unsafe {
            src.queue_recv(
                fd.as_raw_fd(),
                recv_buf.as_mut_ptr(),
                recv_buf.len() as u32,
                3,
            )
        });
        ring.submit().expect("submit recv");
        let n = wait_for_token(&mut src, 3);
        assert_eq!(n, 4);
        assert_eq!(&recv_buf[..], b"pong");

        let raw_fd = std::os::fd::IntoRawFd::into_raw_fd(fd);
        assert!(src.queue_close(raw_fd, 4));
        ring.submit().expect("submit close");
        assert_eq!(wait_for_token(&mut src, 4), 0);

        server.join().expect("server thread");
    }

    #[test]
    fn queue_connect_refused_returns_negative_errno() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral");
        let addr = listener.local_addr().expect("local addr");
        drop(listener);

        let ring = Arc::new(Ring::new(16, 64).expect("ring"));
        let mut src = TcpSource::new(ring.clone());
        let fd = TcpSource::socket_nonblocking_tcp(addr).expect("socket");
        let storage = Box::new(SockAddrStorage::from_socket_addr(addr));

        assert!(unsafe { src.queue_connect(fd.as_raw_fd(), storage.as_ptr(), storage.len(), 10) });
        ring.submit().expect("submit connect");
        let rc = wait_for_token(&mut src, 10);
        assert!(rc < 0, "expected negative errno on refused connect, got {rc}");
        assert_eq!(rc, -libc::ECONNREFUSED);
    }
}
