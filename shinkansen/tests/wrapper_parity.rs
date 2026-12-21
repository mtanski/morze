//! Wrapper parity (REVIEW.md R5): every `impl Bearer for` that wraps
//! an inner bearer reports the inner's [`Capabilities`] -- one struct,
//! one method, nothing to forget (a `capabilities` impl that is
//! missing does not compile). What a test can still pin: that each
//! wrapper here forwards the struct unchanged, or overrides exactly
//! the field it says it overrides.

use shinkansen::bearer::{Bearer, Capabilities};

/// A leaf bearer with capabilities unlike every default, so a
/// forwarded struct is distinguishable from a rebuilt one.
#[derive(Clone)]
struct Distinct {
    caps: Capabilities,
}

impl Distinct {
    fn new(max_packet: usize, path_mtu: u32, gso: Option<usize>, zero_copy: bool) -> Self {
        Self {
            caps: Capabilities {
                max_packet,
                path_mtu,
                multi_iovec_gso_seg_max: gso,
                zero_copy_recv: zero_copy,
            },
        }
    }
}

impl Bearer for Distinct {
    type Peer = u32;

    fn capabilities(&self) -> Capabilities {
        self.caps
    }

    fn send(&mut self, bytes: &[u8], _peer: &u32) -> std::io::Result<usize> {
        Ok(bytes.len())
    }

    fn poll_recv(&mut self, _buf: &mut [u8]) -> std::io::Result<Option<(usize, u32)>> {
        Ok(None)
    }

    fn sent_packets(&self) -> usize {
        0
    }

    fn received_packets(&self) -> usize {
        0
    }
}

/// `MuxBearer` forwards its inner's capabilities except
/// `zero_copy_recv`, which stays off because `MuxBearer` does not
/// implement `poll_recv_owned` (REVIEW.md R48).
#[test]
fn mux_reports_the_inner_s_capabilities() {
    let inner = Distinct::new(4096, 9000, Some(9000), true);
    let mut want = inner.capabilities();
    want.zero_copy_recv = false;
    let mux = shinkansen::bearer::MuxBearer::new(inner);
    assert_eq!(mux.capabilities(), want);
}

/// `DualBearer` combines: the smaller of the two sides' size caps (a
/// datagram must fit BOTH), the bulk side's GSO (streaming fragments
/// leave there), and zero-copy receive stays off (it does not forward
/// `poll_recv_owned`).
#[test]
fn dual_reports_the_combined_capabilities() {
    let lat = Distinct::new(1500, 1500, None, false);
    let blk = Distinct::new(4096, 9000, Some(9000), true);
    let dual = shinkansen::bearer::DualBearer::new(lat, blk);
    let c = dual.capabilities();
    assert_eq!(c.max_packet, 1500);
    assert_eq!(c.path_mtu, 1500);
    assert_eq!(c.multi_iovec_gso_seg_max, Some(9000));
    assert!(!c.zero_copy_recv);
}
