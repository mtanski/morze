//! The bearer's shared ring: `BatchIoUring` hands out the lane ring
//! it runs on (`shared_ring`), the wrapper bearers that hold a batch
//! bearer forward it, and bearers without a shared ring -- and the
//! sim/lossy test bearers, which stay on the trait default -- report
//! `None`. The lane loop uses the `Some` side to attach the block
//! device (and any other completion source) to the SAME ring the
//! network bearer runs on.

mod support;

use std::sync::Arc;

use shinkansen::bearer::{BatchIoUring, Bearer, Capabilities, DualBearer, MuxBearer};
use support::lossy::Lossy;
use support::sim::{SimBearer, SimNet};

fn bind() -> BatchIoUring {
    BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 4096).unwrap()
}

/// The batch bearer exposes the ring it runs on, and every call
/// hands out the same ring.
#[test]
fn batch_bearer_hands_out_its_ring() {
    let bearer = bind();
    let ring: Arc<laneio::Ring> = bearer.shared_ring();
    assert!(
        Arc::ptr_eq(&ring, &bearer.shared_ring()),
        "every call returns the same Arc"
    );
}

/// The wrapper bearers taught to hold a batch bearer forward its
/// ring; a batch bearer inside either side of a dual, or inside the
/// mux's inner bearer, is visible from the wrapper.
#[test]
fn wrapper_bearers_forward_the_inner_ring() {
    let dual = DualBearer::new(bind(), bind());
    assert!(
        dual.shared_ring().is_some(),
        "a BatchIoUring inside the dual hands its ring out"
    );

    let mux = MuxBearer::new(bind());
    assert!(
        mux.shared_ring().is_some(),
        "a BatchIoUring inside the mux hands its ring out"
    );
}

/// Bearers with no shared ring -- and the sim/lossy test bearers,
/// which stay on the trait default -- report `None`.
#[test]
fn bearers_without_a_shared_ring_report_none() {
    let net = SimNet::shared();
    let sim = SimBearer::new(&net, 1);
    assert!(sim.shared_ring().is_none(), "sim bearer: trait default");

    struct DummyBearer;
    impl Bearer for DummyBearer {
        type Peer = ();
        fn capabilities(&self) -> Capabilities {
            Capabilities::default()
        }
        fn send(&mut self, _bytes: &[u8], _peer: &()) -> std::io::Result<usize> {
            Ok(0)
        }
        fn poll_recv(&mut self, _buf: &mut [u8]) -> std::io::Result<Option<(usize, ())>> {
            Ok(None)
        }
        fn sent_packets(&self) -> usize {
            0
        }
        fn received_packets(&self) -> usize {
            0
        }
    }
    let dummy = DummyBearer;
    assert!(dummy.shared_ring().is_none(), "dummy bearer: trait default");

    // The lossy wrapper stays on the trait default (per this change's
    // scope: forward only the src/bearer wrappers that hold a batch
    // bearer).
    let lossy = Lossy::new(bind(), 0, 0);
    assert!(lossy.shared_ring().is_none(), "lossy: trait default");
}
