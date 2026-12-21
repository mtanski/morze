//! Thread-per-core lanes for the io_uring reactor.
//!
//! One lane = one thread = one io_uring ring = one session. The caller
//! owns the per-lane server construction; this module only spawns the
//! detached thread that runs one `Reactor` against one session, exactly
//! as the toy snode does inline. Threads are never joined: they die
//! with the process, and there is no shutdown protocol. This is the
//! phase-3 shape, not a lifecycle-managed runtime.

use crate::bearer::IoUringTransport;
use crate::client::Session;
use crate::reactor::{drive, Reactor};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

/// One spawned lane. `handle` is the thread's join handle; it is never
/// joined (the thread lives until the process exits).
pub struct Lane {
    pub id: u32,
    pub port: u16,
    pub handle: std::thread::JoinHandle<()>,
}

/// The spawned lanes, opaque to the harness: it reads `lanes[i].port`
/// to send traffic to the lane's server.
pub struct Threads {
    pub lanes: Vec<Lane>,
}

/// Create `n` lanes. `make_server` runs synchronously in the caller
/// thread, builds the lane's `Session<IoUringTransport>` from a freshly
/// bound `IoUringTransport`, records the transport's bound address into
/// the shared port slot it captures, and spawns one detached thread that
/// drives one session through one `Reactor`.
///
/// The port slot is a shared out-of-band channel: the closure runs in
/// the caller thread and records its bound `local_addr` there, so the
/// `Lane::port` field can be constructed without reaching into the
/// session (the session owns the transport and is moved into the thread).
pub fn spawn_lanes<F>(
    n: u32,
    make_server: F,
    port_slot: Arc<Mutex<Vec<(usize, SocketAddr)>>>,
) -> std::io::Result<Threads>
where
    F: Fn(usize) -> Session<IoUringTransport> + Send + Sync + 'static,
{
    let mut lanes = Vec::with_capacity(n as usize);
    for i in 0..n {
        let server = make_server(i as usize);
        let local = port_slot
            .lock()
            .unwrap()
            .iter()
            .find(|(lid, _)| *lid == i as usize)
            .map(|(_, addr)| *addr)
            .unwrap_or_else(|| SocketAddr::from(([0, 0, 0, 0], 0)));
        let port = local.port();
        let (events_tx, _rx) =
            std::sync::mpsc::channel::<crate::rpc::dispatch::Event>();
        let id = i;
        let handle = std::thread::spawn(move || {
            let mut reactor = Reactor::new();
            reactor.spawn(drive(server, events_tx));
            println!("lane {} listening on port 0x{:x}", id, port);
            reactor.run();
        });
        lanes.push(Lane {
            id: i,
            port,
            handle,
        });
    }
    Ok(Threads { lanes })
}
