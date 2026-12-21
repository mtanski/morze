//! Test support shared by the integration tests: an allocation
//! counter for the steady-state gates (design.md, N20).
//! A test crate opts in with `mod support;` and `#[global_allocator]`.
//!
//! The counter is PER PROCESS: every test in one binary shares it,
//! so an allocation assertion is only meaningful in a binary run
//! with `-- --test-threads=1` (one test at a time) or where the
//! other tests do not allocate concurrently. `tests/alloc.rs` must
//! be run with `-- --test-threads=1`.

pub mod lossy;
pub mod sim;

/// The one transient failure a bearer bind hits under machine load
/// The ENGINE now retries the transient ENOMEM itself
/// (REVIEW.md R18): `BatchIoUring::bind_with_sizing` -- the setup
/// `bind` and `bind_for_path` share -- retries
/// `ErrorKind::OutOfMemory` on the bounded
/// `RING_SETUP_RETRY_DELAYS_MS` ladder (10 ms .. 250 ms, 1.81 s).
/// Every bearer bind in a test still goes through
/// `bind_retrying`, which retries `ErrorKind::OutOfMemory` ONLY
/// -- every other error is a real defect and panics at once --
/// with a doubling backoff (10 ms .. 250 ms) under this hard cap:
/// belt-and-braces for kernel memory pressure that outlasts the
/// engine's ladder (a test bind may land minutes into a pressure
/// window the engine's 2 s cannot cover); past the cap the
/// message says the load was not transient.
const BIND_RETRY_CAP: std::time::Duration = std::time::Duration::from_secs(30);

fn bind_retrying<T>(
    what: &str,
    bind: impl Fn() -> std::io::Result<T>,
) -> T {
    let started = std::time::Instant::now();
    let mut wait = std::time::Duration::from_millis(10);
    loop {
        match bind() {
            Ok(b) => return b,
            Err(e) if e.kind() == std::io::ErrorKind::OutOfMemory => {
                assert!(
                    started.elapsed() < BIND_RETRY_CAP,
                    "{what}: the kernel is still out of memory for io_uring \
                     after {:?} -- the machine load is not transient",
                    BIND_RETRY_CAP
                );
                std::thread::sleep(wait);
                wait = (wait * 2).min(std::time::Duration::from_millis(250));
            }
            Err(e) => panic!("{what}: {e}"),
        }
    }
}

/// A default-sized bearer bind, retried on the transient ENOMEM
/// kernel memory pressure produces (see `bind_retrying`). Panics
/// with `what` in the message when the bind fails for real or the
/// retry cap runs out.
#[allow(dead_code)] // binaries that include support without bearer binds
pub fn bind_uring(
    what: &str,
    local: std::net::SocketAddr,
    max_packet: usize,
) -> shinkansen::bearer::BatchIoUring {
    bind_retrying(what, || shinkansen::bearer::BatchIoUring::bind(local, max_packet))
}

/// An explicitly sized bearer bind, retried like `bind_uring`.
#[allow(dead_code)] // binaries that include support without bearer binds
pub fn bind_uring_sized(
    what: &str,
    local: std::net::SocketAddr,
    max_packet: usize,
    rx_buffers: usize,
    tx_slots: usize,
) -> shinkansen::bearer::BatchIoUring {
    bind_retrying(what, || {
        shinkansen::bearer::BatchIoUring::bind_with_sizing(local, max_packet, rx_buffers, tx_slots)
    })
}

/// A path-discovery bearer bind, retried like `bind_uring`;
/// returns (bearer, discovered path MTU).
#[allow(dead_code)] // binaries that include support without bearer binds
pub fn bind_uring_for_path(
    what: &str,
    local: std::net::SocketAddr,
    rx_buffers: usize,
    tx_slots: usize,
    window_bytes: usize,
) -> (shinkansen::bearer::BatchIoUring, u32) {
    bind_retrying(what, || {
        shinkansen::bearer::BatchIoUring::bind_for_path(local, rx_buffers, tx_slots, window_bytes)
    })
}

/// A cross-attached BatchIoUring pair on loopback: (client bearer,
/// server bearer, client addr, server addr), each bearer's peer
/// slot pre-filled with the other's address (the one-peer shape).
/// The drop-in replacement for UdpTransport pairs in tests.
#[allow(dead_code)] // binaries that include support without io_pair tests
pub fn io_pair() -> (
    shinkansen::bearer::BatchIoUring,
    shinkansen::bearer::BatchIoUring,
    std::net::SocketAddr,
    std::net::SocketAddr,
) {
    let a = bind_uring("io_pair: client bind", "127.0.0.1:0".parse().unwrap(), 65536);
    let b = bind_uring("io_pair: server bind", "127.0.0.1:0".parse().unwrap(), 65536);
    let (aa, ba) = (a.local_addr(), b.local_addr());
    (a, b, aa, ba)
}

/// Drive a client/server pair through the HELLO handshake
/// (protocol.md, section 5) until the client is established:
/// polls both sides on the virtual clock (retry interval 100 ms
/// never binds in-sim; deliveries land within the round).
/// Panics if the handshake does not complete -- tests that
/// submit before establishing now fail here with the real cause
/// instead of at the submit unwrap.
#[allow(dead_code)] // binaries that include support without handshake tests
pub fn drive_handshake<B1: shinkansen::bearer::Bearer, B2: shinkansen::bearer::Bearer>(
    client: &mut shinkansen::client::session::Session<B1>,
    server: &mut shinkansen::client::session::Session<B2>,
) {
    for _ in 0..200 {
        let _ = client.poll(0);
        let _ = server.poll(0);
        if client.established() {
            return;
        }
        std::thread::yield_now();
    }
    panic!("handshake did not complete in 200 rounds");
}

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicU64, Ordering};

static ALLOCS: AtomicU64 = AtomicU64::new(0);

/// The process-wide counting allocator: counts every heap
/// allocation (`alloc`, `alloc_zeroed`, `realloc`; `dealloc` is
/// not counted) over `System`.
#[allow(dead_code)] // binaries that include support without the allocator
pub struct CountingAlloc;

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCS.fetch_add(1, Ordering::Relaxed);
        System.alloc(layout)
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        System.dealloc(ptr, layout)
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        ALLOCS.fetch_add(1, Ordering::Relaxed);
        System.realloc(ptr, layout, new_size)
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        ALLOCS.fetch_add(1, Ordering::Relaxed);
        System.alloc_zeroed(layout)
    }
}

/// The allocation count so far.
#[allow(dead_code)] // part of the harness API
pub fn allocs() -> u64 {
    ALLOCS.load(Ordering::Relaxed)
}

/// Zero the counter.
#[allow(dead_code)] // part of the harness API
pub fn reset_allocs() {
    ALLOCS.store(0, Ordering::Relaxed);
}

/// Allocations made by `f`: the counter's delta around the call.
/// Resets nothing.
pub fn count_allocs<T>(f: impl FnOnce() -> T) -> (u64, T) {
    let before = ALLOCS.load(Ordering::Relaxed);
    let out = f();
    let after = ALLOCS.load(Ordering::Relaxed);
    (after - before, out)
}

/// Run `f` and panic with `what` in the message if it allocated.
#[allow(dead_code)] // part of the harness API
pub fn assert_no_alloc<T>(what: &str, f: impl FnOnce() -> T) -> T {
    let (n, out) = count_allocs(f);
    assert_eq!(n, 0, "{what}: {} allocations", n);
    out
}
