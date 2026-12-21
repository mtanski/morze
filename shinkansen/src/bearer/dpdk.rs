//! DPDK bearer over dpdk-stdlib.
//!
//! One EAL, one mempool, one port. All flows/streams/credits/slots live
//! in `transport`, unchanged from the UDP path. One port = one server
//! side or one client side; in the engine they run as two ports, one
//! thread per port.

use dpdk_stdlib::{Eal, Port, Mempool};
use dpdk_stdlib::port::PortConfig;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DpdkError {
    InitFailed,
    PortMissing,
    MbufAlloc,
}

/// The packet-level DPDK bearer, one port per instance.
///
/// Drop order matters here: the port and mempool must be torn down
/// before the EAL is cleaned up, so this struct owns a Drop impl that
/// stops them in the right sequence rather than relying on field drop
/// order (which would clean up EAL first and segfault).
pub struct DPDKBearer {
    _eal: Eal,
    mempool: Option<Mempool>,
    port: Option<Port>,
}

impl Drop for DPDKBearer {
    fn drop(&mut self) {
        if let Some(mut port) = self.port.take() {
            let _ = port.stop();
            // Drop leaves the port handle without its owned mempool; the
            // port's Drop closes the device.
        }
        if let Some(_pool) = self.mempool.take() {
            let _ = _pool; // freed on drop
        }
        // EAL is dropped last, after the port and mempool are gone.
    }
}

impl DPDKBearer {
    /// `args` is the full EAL argument list; `port_id` is the port index
    /// this bearer drives (this is the one port of one node role).
    pub fn init(args: &[&str], port_id: u16) -> Result<Self, String> {
        let eal = Eal::init(args).map_err(|e| format!("EAL init: {e}"))?;

        if !Port::is_valid(port_id) {
            return Err(format!("port {port_id} is not available"));
        }

        let mempool = Mempool::create("shinkansen_pool", 256, 64, 4096, -1)
            .map_err(|e| format!("mempool: {e}"))?;

        let config = PortConfig::default().with_queues(1, 1);
        let mut port = Port::init(port_id, config, &mempool)
            .map_err(|e| format!("port init: {e}"))?;
        port.start().map_err(|e| format!("port start: {e}"))?;

        Ok(Self { _eal: eal, mempool: Some(mempool), port: Some(port) })
    }

    pub fn port_id(&self) -> u16 {
        self.port.as_ref().expect("port checked in init").port_id()
    }

    pub fn send(&mut self, data: &[u8]) -> Result<u16, String> {
        let mut mbuf = self
            .mempool
            .as_mut()
            .ok_or("mempool unavailable")?
            .alloc()
            .map_err(|e| format!("mbuf alloc: {e}"))?;
        {
            mbuf.set_data_len(data.len() as u16);
            mbuf.set_packet_len(data.len() as u32);
            let dst = mbuf.data_mut().ok_or("mbuf has no writable data")?;
            if dst.len() < data.len() {
                return Err("mbuf data room smaller than payload".to_string());
            }
            dst[..data.len()].copy_from_slice(data);
        }
        let mut packets = vec![mbuf];
        self.port
            .as_mut()
            .ok_or("port unavailable")?
            .tx_burst(0, &mut packets)
            .map_err(|e| format!("tx burst: {e}"))
    }

    pub fn poll_recv(&mut self, buf: &mut [u8]) -> Result<Option<usize>, String> {
        let mut rx = self
            .port
            .as_mut()
            .ok_or("port unavailable")?
            .rx_burst(0, 1)
            .map_err(|e| format!("rx burst: {e}"))?;
        if rx.is_empty() {
            return Ok(None);
        }
        let mbuf = rx.pop().unwrap();
        let data = mbuf.data().unwrap_or(&[]);
        let n = data.len().min(buf.len());
        buf[..n].copy_from_slice(&data[..n]);
        Ok(Some(n))
    }

    pub fn stop(&mut self) -> Result<(), String> {
        match self.port.as_mut() {
            Some(port) => port.stop().map_err(|e| format!("stop: {e}")),
            None => Ok(()),
        }
    }
}
