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
const DEFAULT_MAX_IDLE_PER_HOST: usize = 32;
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

    /// Issues an RPC request tagged with the target shard's `owner_lane` so
    /// connection-pooling transports can group connections per `(addr, owner_lane)`.
    fn call_lane(
        &self,
        addr: &str,
        _owner_lane: u16,
        req: &RpcRequest,
        timeout: Duration,
    ) -> Result<RpcResponse, MorzeDbError> {
        self.call(addr, req, timeout)
    }
}

/// Persistent TCP transport with bounded per-`(owner_addr, owner_lane)` connection pooling.
///
/// Wire framing: `[len: u32 LE][morzedb_proto Cap'n Proto bytes]`.
pub struct TcpTransport {
    pool: Mutex<HashMap<(String, u16), VecDeque<TcpStream>>>,
    max_idle_per_addr: usize,
    max_idle_per_host: usize,
    connect_timeout: Duration,
    auth_token: Option<Vec<u8>>,
}

impl TcpTransport {
    pub fn new() -> Self {
        Self::with_pool_size(DEFAULT_MAX_IDLE_PER_ADDR, DEFAULT_CONNECT_TIMEOUT)
    }

    pub fn with_pool_size(max_idle_per_addr: usize, connect_timeout: Duration) -> Self {
        let max_idle_per_host = max_idle_per_addr
            .saturating_mul(8)
            .min(DEFAULT_MAX_IDLE_PER_HOST);
        Self {
            pool: Mutex::new(HashMap::new()),
            max_idle_per_addr,
            max_idle_per_host,
            connect_timeout,
            auth_token: None,
        }
    }

    /// Configures an optional authentication token attached to every `RequestEnvelope`.
    pub fn with_auth_token(mut self, auth_token: Option<Vec<u8>>) -> Self {
        self.auth_token = auth_token;
        self
    }

    fn take_idle(&self, addr: &str, owner_lane: u16) -> Option<TcpStream> {
        let mut guard = self.pool.lock().unwrap_or_else(|e| e.into_inner());
        let key = (addr.to_string(), owner_lane);
        let stream = guard.get_mut(&key).and_then(VecDeque::pop_front);
        if guard.get(&key).is_some_and(VecDeque::is_empty) {
            guard.remove(&key);
        }
        stream
    }

    fn return_idle(&self, addr: &str, owner_lane: u16, stream: TcpStream) {
        if self.max_idle_per_addr == 0 || self.max_idle_per_host == 0 {
            return;
        }
        let mut guard = self.pool.lock().unwrap_or_else(|e| e.into_inner());
        let key = (addr.to_string(), owner_lane);
        if guard
            .get(&key)
            .is_some_and(|q| q.len() >= self.max_idle_per_addr)
        {
            return;
        }
        let host_idle: usize = guard
            .iter()
            .filter(|((a, _), _)| a == addr)
            .map(|(_, q)| q.len())
            .sum();
        if host_idle >= self.max_idle_per_host {
            let victim_key = guard
                .iter()
                .find(|((a, l), q)| a == addr && *l != owner_lane && !q.is_empty())
                .map(|(k, _)| k.clone());
            if let Some(vk) = victim_key {
                if let Some(vq) = guard.get_mut(&vk) {
                    let _ = vq.pop_front();
                    if vq.is_empty() {
                        guard.remove(&vk);
                    }
                }
            } else {
                return;
            }
        }
        let queue = guard.entry(key).or_default();
        if queue.len() < self.max_idle_per_addr {
            queue.push_back(stream);
        }
    }

    #[cfg(test)]
    fn host_idle_count(&self, addr: &str) -> usize {
        let guard = self.pool.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .iter()
            .filter(|((a, _), _)| a == addr)
            .map(|(_, q)| q.len())
            .sum()
    }

    #[cfg(test)]
    fn has_empty_buckets(&self) -> bool {
        let guard = self.pool.lock().unwrap_or_else(|e| e.into_inner());
        guard.values().any(VecDeque::is_empty)
    }

    #[cfg(test)]
    fn idle_count(&self, addr: &str, owner_lane: u16) -> usize {
        let guard = self.pool.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .get(&(addr.to_string(), owner_lane))
            .map(VecDeque::len)
            .unwrap_or(0)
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
        self.call_lane(addr, 0, req, timeout)
    }

    fn call_lane(
        &self,
        addr: &str,
        owner_lane: u16,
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

        if let Some(mut pooled) = self.take_idle(addr, owner_lane) {
            match Self::roundtrip(&mut pooled, &frame, timeout) {
                Ok(resp) => {
                    self.return_idle(addr, owner_lane, pooled);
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
        self.return_idle(addr, owner_lane, fresh);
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::thread;

    use morzedb_proto::encode_response;

    #[test]
    fn pool_slots_are_grouped_by_addr_and_owner_lane() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind test listener");
        let addr = listener.local_addr().expect("listener addr").to_string();
        let accepted = Arc::new(AtomicUsize::new(0));
        let accepted_srv = Arc::clone(&accepted);

        let srv = thread::spawn(move || {
            for stream_res in listener.incoming() {
                let mut stream = match stream_res {
                    Ok(s) => s,
                    Err(_) => break,
                };
                accepted_srv.fetch_add(1, Ordering::Relaxed);
                thread::spawn(move || loop {
                    let mut len_buf = [0u8; 4];
                    if stream.read_exact(&mut len_buf).is_err() {
                        break;
                    }
                    let req_len = u32::from_le_bytes(len_buf) as usize;
                    let mut req_buf = vec![0u8; req_len];
                    if stream.read_exact(&mut req_buf).is_err() {
                        break;
                    }
                    let resp = RpcResponse::Health {
                        node_id: 1,
                        shard_count: 1,
                        uptime_ms: 10,
                        status: "ok".to_string(),
                    };
                    let frame = encode_response(&resp).expect("encode health response");
                    let len_bytes = (frame.len() as u32).to_le_bytes();
                    if stream.write_all(&len_bytes).is_err()
                        || stream.write_all(&frame).is_err()
                        || stream.flush().is_err()
                    {
                        break;
                    }
                });
            }
        });

        let transport = TcpTransport::new();
        let timeout = Duration::from_secs(2);

        // Two requests on lane 1 reuse the same pooled TCP connection.
        transport
            .call_lane(&addr, 1, &RpcRequest::Health, timeout)
            .expect("lane 1 call 1");
        assert_eq!(transport.idle_count(&addr, 1), 1);
        assert_eq!(transport.idle_count(&addr, 2), 0);

        transport
            .call_lane(&addr, 1, &RpcRequest::Health, timeout)
            .expect("lane 1 call 2");
        assert_eq!(transport.idle_count(&addr, 1), 1);
        assert_eq!(accepted.load(Ordering::Relaxed), 1);

        // Request on lane 2 allocates a distinct pool slot and connection.
        transport
            .call_lane(&addr, 2, &RpcRequest::Health, timeout)
            .expect("lane 2 call 1");
        assert_eq!(transport.idle_count(&addr, 1), 1);
        assert_eq!(transport.idle_count(&addr, 2), 1);
        assert_eq!(accepted.load(Ordering::Relaxed), 2);

        // Subsequent request on lane 2 reuses lane 2's connection.
        transport
            .call_lane(&addr, 2, &RpcRequest::Health, timeout)
            .expect("lane 2 call 2");
        assert_eq!(transport.idle_count(&addr, 2), 1);
        assert_eq!(accepted.load(Ordering::Relaxed), 2);

        drop(transport);
        drop(srv);
    }

    #[test]
    fn pool_enforces_per_host_idle_cap_across_many_lanes() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind test listener");
        let addr = listener.local_addr().expect("listener addr").to_string();

        let srv = thread::spawn(move || {
            for stream_res in listener.incoming() {
                let mut stream = match stream_res {
                    Ok(s) => s,
                    Err(_) => break,
                };
                thread::spawn(move || loop {
                    let mut len_buf = [0u8; 4];
                    if stream.read_exact(&mut len_buf).is_err() {
                        break;
                    }
                    let req_len = u32::from_le_bytes(len_buf) as usize;
                    let mut req_buf = vec![0u8; req_len];
                    if stream.read_exact(&mut req_buf).is_err() {
                        break;
                    }
                    let resp = RpcResponse::Health {
                        node_id: 1,
                        shard_count: 1,
                        uptime_ms: 10,
                        status: "ok".to_string(),
                    };
                    let frame = encode_response(&resp).expect("encode health response");
                    let len_bytes = (frame.len() as u32).to_le_bytes();
                    if stream.write_all(&len_bytes).is_err()
                        || stream.write_all(&frame).is_err()
                        || stream.flush().is_err()
                    {
                        break;
                    }
                });
            }
        });

        // max_idle_per_addr = 1 -> max_idle_per_host = 8.
        let transport = TcpTransport::with_pool_size(1, Duration::from_secs(2));
        let timeout = Duration::from_secs(2);

        for lane in 0..20u16 {
            transport
                .call_lane(&addr, lane, &RpcRequest::Health, timeout)
                .expect("lane health call");
            assert!(
                transport.host_idle_count(&addr) <= 8,
                "per-host idle cap exceeded after lane {lane}"
            );
            assert!(
                !transport.has_empty_buckets(),
                "empty lane bucket left behind after lane {lane}"
            );
        }
        assert_eq!(transport.host_idle_count(&addr), 8);

        drop(transport);
        drop(srv);
    }
}
