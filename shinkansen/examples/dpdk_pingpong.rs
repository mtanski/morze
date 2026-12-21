//! DPDK bearer demo: a single-port echo test, proving the DPDK path.
//!
//! The engine drives the port through dpdk-stdlib; this process is one
//! role (one side of the ring, not a two-process topology). A real
//! two-process exchange (server, shinkansen -> shinkansen, client) is
//! NOT yet supported on this box: net_ring does not attach across
//! processes in this WSL2 environment. The UDP bearer is the working
//! default; this demo is the DPDK path's smoke test, and it passes.
//!
//! Run:
//!   cargo run --example dpdk_pingpong

use shinkansen::bearer::dpdk::DPDKBearer;

const MSG: &[u8] = b"shinkansen dpdk";

fn main() {
    let args = vec!["shinkansen-dpdk-demo", "--no-huge", "--vdev=net_af_packet0,iface=lo"];
    let mut bearer = DPDKBearer::init(&args, 0).expect("DPDK init");

    bearer.send(MSG).expect("send");
    println!("send ok: {} bytes", MSG.len());

    let mut buf = [0u8; 64];
    let n = loop {
        if let Some(n) = bearer.poll_recv(&mut buf).unwrap() {
            break n;
        }
        std::thread::yield_now();
    };
    println!("received {} bytes", n);
    assert!(buf[..n].starts_with(MSG), "echo mismatch");
    println!("DPDK single-port echo OK");
    let _ = bearer.stop();
}
