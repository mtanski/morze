//! Hot-path allocation profile: where do allocations still happen in
//! the small-RPC request/response loop, per phase (submit, server
//! poll+handle, client poll+parse), after warm-up? The point is the
//! SPLIT, not a pin: alloc.rs pins the stream total; this file
//! reports the per-round cost of the smalls path so the
//! "allocations in the hot path vs available buffers" question has
//! numbers. In-memory bearer: no kernel, no timing noise.

mod support;

use support::{count_allocs, CountingAlloc};

#[global_allocator]
static A: CountingAlloc = CountingAlloc;

use shinkansen::bearer::Bearer;
use shinkansen::client::session::Session;
use shinkansen::rpc::dispatch::{Event, Reply, Request};
use shinkansen::transport::Budget;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

#[derive(Default)]
struct Shared {
    /// Datagrams sent but not yet delivered: (dest, source, bytes).
    wire: std::collections::VecDeque<(SocketAddr, SocketAddr, Vec<u8>)>,
}

struct WireBearer {
    shared: Arc<Mutex<Shared>>,
    me: SocketAddr,
    sent: usize,
    received: usize,
}

impl WireBearer {
    fn pair(a: SocketAddr, b: SocketAddr) -> (WireBearer, WireBearer) {
        let shared = Arc::new(Mutex::new(Shared::default()));
        (
            WireBearer { shared: Arc::clone(&shared), me: a, sent: 0, received: 0 },
            WireBearer { shared, me: b, sent: 0, received: 0 },
        )
    }
}

impl Bearer for WireBearer {
    type Peer = SocketAddr;

    fn send(&mut self, bytes: &[u8], peer: &SocketAddr) -> std::io::Result<usize> {
        let mut w = self.shared.lock().unwrap();
        w.wire.push_back((*peer, self.me, bytes.to_vec()));
        self.sent += 1;
        Ok(bytes.len())
    }

    fn poll_recv(
        &mut self,
        buf: &mut [u8],
    ) -> std::io::Result<Option<(usize, SocketAddr)>> {
        let mut w = self.shared.lock().unwrap();
        // Take only the datagrams addressed to ME.
        let mut idx = 0;
        while idx < w.wire.len() {
            if w.wire[idx].0 == self.me {
                let (_dest, from, bytes) = w.wire.remove(idx).unwrap();
                self.received += 1;
                let n = bytes.len().min(buf.len());
                buf[..n].copy_from_slice(&bytes[..n]);
                return Ok(Some((n, from)));
            }
            idx += 1;
        }
        Ok(None)
    }

    fn capabilities(&self) -> shinkansen::bearer::Capabilities {
        shinkansen::bearer::Capabilities::default()
    }

    fn sent_packets(&self) -> usize {
        self.sent
    }

    fn received_packets(&self) -> usize {
        self.received
    }
}

/// Payload-size scaling: fixed per-datagram allocations vs
/// size-scaled ones. 8B vs 4KiB payloads through the same loop.
#[test]
fn hot_path_alloc_scaling_with_payload() {
    fn runs_for(payload_len: usize, rounds: u32) -> [f64; 3] {
        let a: SocketAddr = "10.1.0.1:1000".parse().unwrap();
        let b: SocketAddr = "10.1.0.2:2000".parse().unwrap();
        let (s_end, c_end) = WireBearer::pair(a, b);
        let mut server = Session::server(s_end, Budget::new(64, 65536));
        server.add_handler(Box::new(shinkansen::rpc_op!(
            0x01,
            "echo",
            |req: &Request<'_>| Reply::ok(req.payload.to_vec())
        )));
        let mut client = Session::client(c_end, Budget::new(64, 65536), a);
    support::drive_handshake(&mut client, &mut server);
        support::drive_handshake(&mut client, &mut server);

        let payload = vec![b'x'; payload_len];
        for i in 0..20u32 {
            let t = 1000 + i as u64;
            client.submit_small(0x01, 0, 0, &payload, 60_000, t, false).unwrap();
            for e in server.poll(t) {
                let Event::Answered { .. } = e else { panic!() };
            }
            for e in client.poll(t) {
                let Event::Completed { .. } = e else { panic!() };
            }
        }
        let mut sub = 0u64;
        let mut srv = 0u64;
        let mut cli = 0u64;
        let t0 = 2000u64;
        for i in 0..rounds {
            let t = t0 + i as u64;
            let (n1, _) = count_allocs(|| {
                client.submit_small(0x01, 0, 0, &payload, 60_000, t, false).unwrap()
            });
            sub += n1;
            let (n3, _) = count_allocs(|| server.poll(t));
            srv += n3;
            let (n5, events) = count_allocs(|| client.poll(t));
            cli += n5;
            for e in events {
                let Event::Completed { .. } = e else { panic!() };
            }
        }
        [
            sub as f64 / rounds as f64,
            srv as f64 / rounds as f64,
            cli as f64 / rounds as f64,
        ]
    }

    let small = runs_for(8, 50);
    let big = runs_for(4096, 50);
    println!("=== payload scaling (8B vs 4096B) allocs/round ===");
    println!("8B:    submit {:.2}  server {:.2}  client {:.2}  total {:.2}",
        small[0], small[1], small[2], small[0] + small[1] + small[2]);
    println!("4096B: submit {:.2}  server {:.2}  client {:.2}  total {:.2}",
        big[0], big[1], big[2], big[0] + big[1] + big[2]);
}

#[test]
fn hot_path_alloc_profile_reported() {
    let a: SocketAddr = "10.0.0.1:1000".parse().unwrap();
    let b: SocketAddr = "10.0.0.2:2000".parse().unwrap();
    let (s_end, c_end) = WireBearer::pair(a, b);

    let mut server = Session::server(s_end, Budget::new(64, 65536));
    server.add_handler(Box::new(shinkansen::rpc_op!(
        0x01,
        "echo",
        |req: &Request<'_>| Reply::ok(req.payload.to_vec())
    )));
    let mut client = Session::client(c_end, Budget::new(64, 65536), a);
    support::drive_handshake(&mut client, &mut server);

    // Warm-up: 20 round trips settle capacity growth, map inserts,
    // dedup seeding.
    for i in 0..20u32 {
        let t = 1000 + i as u64;
        let payload = format!("warm-{i}");
        client
            .submit_small(0x01, 0, 0, payload.as_bytes(), 60_000, t, false).unwrap();
        for e in server.poll(t) {
            let Event::Answered { .. } = e else {
                panic!("unexpected server event {e:?}");
            };
        }
        for e in client.poll(t) {
            let Event::Completed { .. } = e else {
                panic!("unexpected client event {e:?}");
            };
        }
    }

    // Measured phase: R round trips, per-phase allocation deltas.
    const R: u32 = 50;
    let mut alloc_submit = 0u64;
    let mut alloc_server = 0u64;
    let mut alloc_client = 0u64;

    let t0 = 2000u64;
    for i in 0..R {
        let t = t0 + i as u64;
        let payload = format!("hot-{i}");

        let (n1, _id) = count_allocs(|| {
            client
                .submit_small(0x01, 0, 0, payload.as_bytes(), 60_000, t, false).unwrap()
        });
        alloc_submit += n1;


        let (n3, _) = count_allocs(|| server.poll(t));
        alloc_server += n3;


        let (n5, events) = count_allocs(|| client.poll(t));
        alloc_client += n5;
        let mut completed = 0;
        for e in events {
            let Event::Completed { .. } = e else {
                panic!("unexpected client event {e:?}");
            };
            completed += 1;
        }
        assert_eq!(completed, 1, "round {i}: the reply completed the RPC");
    }

    println!("=== small-RPC hot path, per round (R={R}) ===");
    println!(
        "submit (client build+queue): {:#6.2} allocs/round",
        alloc_submit as f64 / R as f64
    );
    println!(
        "server poll (rx+handle+tx):  {:#6.2} allocs/round",
        alloc_server as f64 / R as f64
    );
    println!(
        "client poll (reply parse):   {:#6.2} allocs/round",
        alloc_client as f64 / R as f64
    );
    println!(
        "TOTAL per request/response:  {:#6.2} allocs/round",
        (alloc_submit + alloc_server + alloc_client) as f64 / R as f64
    );
}
