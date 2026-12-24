//! Wire-format opcodes and little-endian descriptors for RDMA control/data paths.

use thiserror::Error;

/// Establish an RC queue pair connection by exchanging endpoint info.
pub const OP_RDMA_CONNECT: u8 = 0x1C;
/// Tear down an existing RC queue pair connection.
pub const OP_RDMA_DISCONNECT: u8 = 0x1D;
/// Pool PUT payload transferred via one-sided RDMA.
pub const OP_POOL_PUT_RDMA: u8 = 0x1E;
/// Pool GET payload transferred via one-sided RDMA.
pub const OP_POOL_GET_RDMA: u8 = 0x1F;
/// Pool range GET payload transferred via one-sided RDMA.
pub const OP_POOL_GET_RANGE_RDMA: u8 = 0x20;
/// Pool APPEND payload transferred via one-sided RDMA.
pub const OP_POOL_APPEND_RDMA: u8 = 0x21;

/// Wire encoding/decoding errors for RDMA control messages.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum WireError {
    #[error("buffer too short: need {needed} bytes, got {actual}")]
    BufferTooShort { needed: usize, actual: usize },
    #[error("invalid RDMA transport code: {0}")]
    InvalidTransport(u8),
}

/// Link-layer transport type advertised during QP handshake.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum RdmaTransport {
    RoceV2 = 1,
    InfiniBand = 2,
}

impl RdmaTransport {
    fn from_byte(b: u8) -> Result<Self, WireError> {
        match b {
            1 => Ok(Self::RoceV2),
            2 => Ok(Self::InfiniBand),
            other => Err(WireError::InvalidTransport(other)),
        }
    }
}

/// Endpoint metadata exchanged over the control channel to transition QPs to RTR/RTS.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RdmaEndpointInfo {
    pub qpn: u32,
    pub psn: u32,
    pub gid: [u8; 16],
    pub lid: u16,
    pub mtu: u32,
    pub gid_index: u8,
    pub transport: RdmaTransport,
}

impl RdmaEndpointInfo {
    /// Serialized wire length in bytes (little-endian).
    pub const ENCODED_LEN: usize = 32;

    /// Encode this endpoint descriptor into `buf` in little-endian order.
    pub fn encode(&self, buf: &mut [u8]) -> Result<usize, WireError> {
        if buf.len() < Self::ENCODED_LEN {
            return Err(WireError::BufferTooShort {
                needed: Self::ENCODED_LEN,
                actual: buf.len(),
            });
        }
        buf[0..4].copy_from_slice(&self.qpn.to_le_bytes());
        buf[4..8].copy_from_slice(&self.psn.to_le_bytes());
        buf[8..24].copy_from_slice(&self.gid);
        buf[24..26].copy_from_slice(&self.lid.to_le_bytes());
        buf[26..30].copy_from_slice(&self.mtu.to_le_bytes());
        buf[30] = self.gid_index;
        buf[31] = self.transport as u8;
        Ok(Self::ENCODED_LEN)
    }

    /// Encode this endpoint descriptor into a fixed-size byte array.
    pub fn to_bytes(&self) -> [u8; Self::ENCODED_LEN] {
        let mut out = [0u8; Self::ENCODED_LEN];
        let _ = self.encode(&mut out);
        out
    }

    /// Decode an endpoint descriptor from `buf` in little-endian order.
    pub fn decode(buf: &[u8]) -> Result<Self, WireError> {
        if buf.len() < Self::ENCODED_LEN {
            return Err(WireError::BufferTooShort {
                needed: Self::ENCODED_LEN,
                actual: buf.len(),
            });
        }
        let qpn = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]);
        let psn = u32::from_le_bytes([buf[4], buf[5], buf[6], buf[7]]);
        let mut gid = [0u8; 16];
        gid.copy_from_slice(&buf[8..24]);
        let lid = u16::from_le_bytes([buf[24], buf[25]]);
        let mtu = u32::from_le_bytes([buf[26], buf[27], buf[28], buf[29]]);
        let gid_index = buf[30];
        let transport = RdmaTransport::from_byte(buf[31])?;
        Ok(Self {
            qpn,
            psn,
            gid,
            lid,
            mtu,
            gid_index,
            transport,
        })
    }
}

/// Remote memory buffer descriptor carried inside RDMA data-plane requests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RdmaDesc {
    pub remote_addr: u64,
    pub rkey: u32,
    pub len: u32,
    pub qp_id: u32,
}

impl RdmaDesc {
    /// Serialized wire length in bytes (little-endian).
    pub const ENCODED_LEN: usize = 20;

    /// Encode this remote memory descriptor into `buf` in little-endian order.
    pub fn encode(&self, buf: &mut [u8]) -> Result<usize, WireError> {
        if buf.len() < Self::ENCODED_LEN {
            return Err(WireError::BufferTooShort {
                needed: Self::ENCODED_LEN,
                actual: buf.len(),
            });
        }
        buf[0..8].copy_from_slice(&self.remote_addr.to_le_bytes());
        buf[8..12].copy_from_slice(&self.rkey.to_le_bytes());
        buf[12..16].copy_from_slice(&self.len.to_le_bytes());
        buf[16..20].copy_from_slice(&self.qp_id.to_le_bytes());
        Ok(Self::ENCODED_LEN)
    }

    /// Encode this remote memory descriptor into a fixed-size byte array.
    pub fn to_bytes(&self) -> [u8; Self::ENCODED_LEN] {
        let mut out = [0u8; Self::ENCODED_LEN];
        let _ = self.encode(&mut out);
        out
    }

    /// Decode a remote memory descriptor from `buf` in little-endian order.
    pub fn decode(buf: &[u8]) -> Result<Self, WireError> {
        if buf.len() < Self::ENCODED_LEN {
            return Err(WireError::BufferTooShort {
                needed: Self::ENCODED_LEN,
                actual: buf.len(),
            });
        }
        let remote_addr = u64::from_le_bytes([
            buf[0], buf[1], buf[2], buf[3], buf[4], buf[5], buf[6], buf[7],
        ]);
        let rkey = u32::from_le_bytes([buf[8], buf[9], buf[10], buf[11]]);
        let len = u32::from_le_bytes([buf[12], buf[13], buf[14], buf[15]]);
        let qp_id = u32::from_le_bytes([buf[16], buf[17], buf[18], buf[19]]);
        Ok(Self {
            remote_addr,
            rkey,
            len,
            qp_id,
        })
    }
}
