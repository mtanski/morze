//! Probes: allocation and copy
//! cost on the small-RPC round trip. These are measurement tools, not
//! gates -- each test prints a table and asserts only that the probe
//! itself works. Run them explicitly:
//!
//! `cargo test --release --test probes -- --ignored --nocapture`
//!
//! - `p5_faults_udp_vs_inmem`: minor page faults per round trip at
//!   several payload sizes, ring bearer loopback vs an in-memory bearer, with
//!   and without glibc heap trimming (set MALLOC_TRIM_THRESHOLD_
//!   before running to compare).
//! - `p6_alloc_sites`: the per-round send/receive counts the
//!   design.md, N8 accounting talks about, derived from the counters
//!   the sessions already expose (sent/received packets per round).

use shinkansen::bearer::{BatchIoUring, Bearer};
use shinkansen::client::session::{Session, SubmitError};
use shinkansen::rpc::dispatch::{Event, Reply, Request};
use shinkansen::transport::Budget;
use std::time::Instant;

/// An in-memory bearer: one send lands directly in the peer's queue.
/// No socket, no syscall, no kernel copy -- isolates the userspace
/// allocation cost from the transport.
struct MemTransport {
    inbox: std::sync::mpsc::Receiver<Vec<u8>>,
    outbox: std::sync::mpsc::SyncSender<Vec<u8>>,
    max_packet: usize,
    sent: usize,
    received: usize,
}

impl Bearer for MemTransport {
    type Peer = ();

    fn send(&mut self, bytes: &[u8], _peer: &()) -> std::io::Result<usize> {
        self.sent += 1;
        self.outbox
            .send(bytes.to_vec())
            .map_err(|_| std::io::Error::other("peer gone"))?;
        Ok(bytes.len())
    }

    fn poll_recv(&mut self, buf: &mut [u8]) -> std::io::Result<Option<(usize, ())>> {
        match self.inbox.try_recv() {
            Ok(datagram) => {
                self.received += 1;
                let n = datagram.len().min(buf.len());
                buf[..n].copy_from_slice(&datagram[..n]);
                Ok(Some((n, ())))
            }
            Err(_) => Ok(None),
        }
    }

    fn capabilities(&self) -> shinkansen::bearer::Capabilities {
        shinkansen::bearer::Capabilities {
            max_packet: self.max_packet,
            ..shinkansen::bearer::Capabilities::default()
        }
    }

    fn sent_packets(&self) -> usize {
        self.sent
    }

    fn received_packets(&self) -> usize {
        self.received
    }
}

fn mem_pair(max_packet: usize) -> (Session<MemTransport>, Session<MemTransport>) {
    let (tx_a, rx_a) = std::sync::mpsc::sync_channel(1024);
    let (tx_b, rx_b) = std::sync::mpsc::sync_channel(1024);
    let server = Session::server(
        MemTransport { inbox: rx_a, outbox: tx_b, max_packet, sent: 0, received: 0 },
        Budget::new(64, max_packet),
    );
    let client = Session::client(
        MemTransport { inbox: rx_b, outbox: tx_a, max_packet, sent: 0, received: 0 },
        Budget::new(8, max_packet),
        (),
    );
    (server, client)
}

fn ring_pair(max_packet: usize) -> (Session<BatchIoUring>, Session<BatchIoUring>) {
    let server_bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), max_packet).unwrap();
    let server_addr = server_bearer.local_addr();
    let client_bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), max_packet).unwrap();
    let server = Session::server(server_bearer, Budget::new(64, max_packet));
    let client = Session::client(client_bearer, Budget::new(8, max_packet), server_addr);
    (server, client)
}

fn add_echo<B: Bearer>(server: &mut Session<B>) {
    server.add_handler(Box::new(shinkansen::rpc_op!(
        0x01,
        "bench",
        |req: &Request<'_>| Reply::ok(req.payload.to_vec())
    )));
}

/// One full round trip through both sessions (whatever polls it takes).
fn one_round<B: Bearer, C: Bearer>(server: &mut Session<B>, client: &mut Session<C>, payload: &[u8]) {
    let id = match client.submit_small(0x01, 0, 0, payload, 60_000, 0, false) {
        Ok(id) => id,
        Err(SubmitError::NoCredit) => panic!("window wedged during the probe"),
        Err(e) => panic!("submit failed: {e}"),
    };
    loop {
        server.poll(0);
        let mut done = false;
        for e in client.poll(0) {
            if matches!(e, Event::Completed { request_id, .. } if request_id == id) {
                done = true;
            }
        }
        if done {
            return;
        }
        std::thread::yield_now();
    }
}

/// Field 10 of /proc/self/stat: minor page faults.
fn minor_page_faults() -> u64 {
    let stat = std::fs::read_to_string("/proc/self/stat").expect("linux /proc");
    // Fields after the parenthesized comm; the pid is field 1, so the
    // comm ends and field 3 (state) begins; minor faults is field 10.
    let after = stat.rsplit(')').next().unwrap_or("");
    let fields: Vec<&str> = after.split_whitespace().collect();
    // after[0] is field 3; field 10 is after[7].
    fields[7].parse().expect("minor fault field")
}

/// p50 of `rounds` one-way round trips, plus minor faults per round.
fn sweep<B: Bearer, C: Bearer>(
    name: &str,
    payload_len: usize,
    rounds: u32,
    mut mk: impl FnMut() -> (Session<B>, Session<C>),
) -> (f64, u64) {
    let (mut server, mut client) = mk();
    add_echo(&mut server);
    let payload = vec![b'b'; payload_len];

    // Warm-up: prime the allocator and the code paths.
    for _ in 0..200 {
        one_round(&mut server, &mut client, &payload);
    }

    let mut times_ns = Vec::with_capacity(rounds as usize);
    let faults_before = minor_page_faults();
    for _ in 0..rounds {
        let t = Instant::now();
        one_round(&mut server, &mut client, &payload);
        times_ns.push(t.elapsed().as_nanos());
    }
    let faults = (minor_page_faults() - faults_before) / rounds as u64;
    times_ns.sort();
    let p50 = times_ns[times_ns.len() / 2] as f64 / 1000.0;
    println!("{name} payload {payload_len:>6} B: p50 {p50:8.1} us  minor faults/round {faults}");
    (p50, faults)
}

/// The measurement the allocation gate asks for: faults per round
/// trip at several sizes, ring vs in-memory, so design.md, N20
/// can be redrawn from a run of this test.
#[test]
#[ignore = "measurement probe; run with --ignored --nocapture"]
fn p5_faults_udp_vs_inmem() {
    let sizes = [5, 4096, 8192, 16_384, 32_768, 61_440];
    println!(
        "trim: {} (set MALLOC_TRIM_THRESHOLD_=1073741824 to compare)",
        std::env::var("MALLOC_TRIM_THRESHOLD_").unwrap_or_else(|_| "default".into())
    );
    for size in sizes {
        sweep("ring", size, 3000, || ring_pair(65_535));
        sweep("mem ", size, 3000, || mem_pair(65_535));
    }
}

/// The send/receive packet counts per round (the copy table is per
/// datagram); sanity: one request + one reply per round, nothing more.
#[test]
#[ignore = "measurement probe; run with --ignored --nocapture"]
fn p6_packets_per_round() {
    let (mut server, mut client) = mem_pair(65_535);
    add_echo(&mut server);
    let payload = vec![b'b'; 61_440];
    for _ in 0..200 {
        one_round(&mut server, &mut client, &payload);
    }
    let s0 = server.sent_packets();
    let r0 = server.received_packets();
    let c0 = client.sent_packets();
    let cr0 = client.received_packets();
    one_round(&mut server, &mut client, &payload);
    println!(
        "one 60 KiB round: server sent {} recv {}, client sent {} recv {}",
        server.sent_packets() - s0,
        server.received_packets() - r0,
        client.sent_packets() - c0,
        client.received_packets() - cr0,
    );
    assert_eq!(server.sent_packets() - s0, 1, "one reply datagram");
    assert_eq!(client.sent_packets() - c0, 1, "one request datagram");
}
