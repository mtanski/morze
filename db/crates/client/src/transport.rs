use std::collections::{HashMap, VecDeque};
use std::io::{ErrorKind, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use morzedb_proto::{
    decode_response, encode_request_envelope, ProtoError, RequestEnvelope, RpcRequest, RpcResponse,
    MAX_FRAME_BYTES, PROTOCOL_VERSION,
};

use crate::error::MorzeDbError;

const DEFAULT_MAX_IDLE_PER_ADDR: usize = 8;
const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Cluster health report returned by `Health` RPC.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterHealth {
    pub node_id: u64,
    pub shard_count: u32,
    pub uptime_ms: u64,
    pub status: String,
}

/// Transport abstraction for issuing RPC requests to cluster nodes.
pub trait RpcTransport: Send + Sync {
    fn call(
        &self,
        addr: &str,
        req: &RpcRequest,
        timeout: Duration,
    ) -> Result<RpcResponse, MorzeDbError>;
}

/// Persistent TCP transport with bounded per-owner connection pooling.
///
/// Wire framing: `[len: u32 LE][morzedb_proto Cap'n Proto bytes]`.
pub struct TcpTransport {
    pool: Mutex<HashMap<String, VecDeque<TcpStream>>>,
    max_idle_per_addr: usize,
    connect_timeout: Duration,
    auth_token: Option<Vec<u8>>,
}

impl TcpTransport {
    pub fn new() -> Self {
        Self::with_pool_size(DEFAULT_MAX_IDLE_PER_ADDR, DEFAULT_CONNECT_TIMEOUT)
    }

    pub fn with_pool_size(max_idle_per_addr: usize, connect_timeout: Duration) -> Self {
        Self {
            pool: Mutex::new(HashMap::new()),
            max_idle_per_addr,
            connect_timeout,
            auth_token: None,
        }
    }

    /// Configures an optional authentication token attached to every `RequestEnvelope`.
    pub fn with_auth_token(mut self, auth_token: Option<Vec<u8>>) -> Self {
        self.auth_token = auth_token;
        self
    }

    fn take_idle(&self, addr: &str) -> Option<TcpStream> {
        let mut guard = self.pool.lock().unwrap_or_else(|e| e.into_inner());
        guard.get_mut(addr).and_then(VecDeque::pop_front)
    }

    fn return_idle(&self, addr: &str, stream: TcpStream) {
        if self.max_idle_per_addr == 0 {
            return;
        }
        let mut guard = self.pool.lock().unwrap_or_else(|e| e.into_inner());
        let queue = guard.entry(addr.to_string()).or_default();
        if queue.len() < self.max_idle_per_addr {
            queue.push_back(stream);
        }
    }

    fn connect(&self, addr: &str, timeout: Duration) -> Result<TcpStream, MorzeDbError> {
        let mut last_err = None;
        let connect_timeout = if timeout.is_zero() {
            self.connect_timeout
        } else {
            self.connect_timeout.min(timeout)
        };
        let addrs = addr.to_socket_addrs().map_err(map_io_err)?;
        for sock_addr in addrs {
            match TcpStream::connect_timeout(&sock_addr, connect_timeout) {
                Ok(stream) => {
                    let _ = stream.set_nodelay(true);
                    return Ok(stream);
                }
                Err(err) => last_err = Some(err),
            }
        }
        Err(match last_err {
            Some(err) => map_io_err(err),
            None => MorzeDbError::InvalidArgument(format!("could not resolve address '{addr}'")),
        })
    }

    fn roundtrip(
        stream: &mut TcpStream,
        frame: &[u8],
        timeout: Duration,
    ) -> Result<RpcResponse, MorzeDbError> {
        let rw_timeout = if timeout.is_zero() {
            None
        } else {
            Some(timeout)
        };
        stream.set_read_timeout(rw_timeout).map_err(map_io_err)?;
        stream.set_write_timeout(rw_timeout).map_err(map_io_err)?;

        let len_u32 = u32::try_from(frame.len()).map_err(|_| ProtoError::FrameTooLarge {
            len: frame.len(),
            max: MAX_FRAME_BYTES,
        })?;
        stream
            .write_all(&len_u32.to_le_bytes())
            .map_err(map_io_err)?;
        stream.write_all(frame).map_err(map_io_err)?;
        stream.flush().map_err(map_io_err)?;

        let mut len_buf = [0u8; 4];
        stream.read_exact(&mut len_buf).map_err(map_io_err)?;
        let resp_len = u32::from_le_bytes(len_buf) as usize;
        if resp_len == 0 {
            return Err(MorzeDbError::Cluster("empty response frame".to_string()));
        }
        if resp_len > MAX_FRAME_BYTES {
            return Err(MorzeDbError::Proto(ProtoError::FrameTooLarge {
                len: resp_len,
                max: MAX_FRAME_BYTES,
            }));
        }

        let mut resp_buf = Vec::new();
        resp_buf.try_reserve_exact(resp_len).map_err(|_| {
            MorzeDbError::Proto(ProtoError::OutOfMemory {
                field: "rpc_response_frame",
                count: resp_len,
            })
        })?;
        resp_buf.resize(resp_len, 0);
        stream.read_exact(&mut resp_buf).map_err(map_io_err)?;

        let resp = decode_response(&resp_buf)?;
        Ok(resp)
    }
}

impl Default for TcpTransport {
    fn default() -> Self {
        Self::new()
    }
}

impl RpcTransport for TcpTransport {
    fn call(
        &self,
        addr: &str,
        req: &RpcRequest,
        timeout: Duration,
    ) -> Result<RpcResponse, MorzeDbError> {
        let deadline_ms = if timeout.is_zero() {
            0
        } else {
            now_ms().saturating_add(timeout.as_millis().min(u128::from(u64::MAX)) as u64)
        };
        let env = RequestEnvelope {
            protocol_version: PROTOCOL_VERSION,
            deadline_ms,
            auth_token: self.auth_token.clone().unwrap_or_default(),
            request: req.clone(),
        };
        let frame = encode_request_envelope(&env)?;
        if frame.is_empty() || frame.len() > MAX_FRAME_BYTES {
            return Err(MorzeDbError::Proto(ProtoError::FrameTooLarge {
                len: frame.len(),
                max: MAX_FRAME_BYTES,
            }));
        }

        if let Some(mut pooled) = self.take_idle(addr) {
            match Self::roundtrip(&mut pooled, &frame, timeout) {
                Ok(resp) => {
                    self.return_idle(addr, pooled);
                    return Ok(resp);
                }
                Err(MorzeDbError::Io(ref err))
                    if is_broken_connection(err) && is_safe_to_replay_on_broken_conn(req) =>
                {
                    // Pooled connection went stale; drop it and reconnect once below.
                }
                Err(err) => return Err(err),
            }
        }

        let mut fresh = self.connect(addr, timeout)?;
        let resp = Self::roundtrip(&mut fresh, &frame, timeout)?;
        self.return_idle(addr, fresh);
        Ok(resp)
    }
}

fn is_safe_to_replay_on_broken_conn(req: &RpcRequest) -> bool {
    !matches!(
        req,
        RpcRequest::TxBegin { .. }
            | RpcRequest::TxStep { .. }
            | RpcRequest::Drain { .. }
            | RpcRequest::Compact { .. }
    )
}

fn is_broken_connection(err: &std::io::Error) -> bool {
    matches!(
        err.kind(),
        ErrorKind::BrokenPipe
            | ErrorKind::ConnectionReset
            | ErrorKind::ConnectionAborted
            | ErrorKind::UnexpectedEof
            | ErrorKind::NotConnected
    )
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn map_io_err(err: std::io::Error) -> MorzeDbError {
    if matches!(err.kind(), ErrorKind::TimedOut | ErrorKind::WouldBlock) {
        MorzeDbError::Timeout(err.to_string())
    } else {
        MorzeDbError::Io(err)
    }
}
