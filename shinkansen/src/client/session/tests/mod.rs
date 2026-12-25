use super::*;

mod assembly;
mod frame_size;
mod gather_routing;
mod handshake;
mod karn;
mod peer_clock;
mod pool_bytes;
mod push_budget;
mod stream;
mod wire;

/// A sink bearer for handshake unit tests: sends vanish;
/// inbound datagrams are fed by hand through `handle_datagram`.
struct NullBearer;

impl Bearer for NullBearer {
    type Peer = u32;

    fn send(&mut self, bytes: &[u8], _peer: &u32) -> std::io::Result<usize> {
        Ok(bytes.len())
    }

    fn poll_recv(&mut self, _buf: &mut [u8]) -> std::io::Result<Option<(usize, u32)>> {
        Ok(None)
    }

    fn capabilities(&self) -> crate::bearer::Capabilities {
        crate::bearer::Capabilities::default()
    }

    fn sent_packets(&self) -> usize {
        0
    }

    fn received_packets(&self) -> usize {
        0
    }
}
