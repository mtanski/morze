//! Synchronous `shinkansen::Session<BatchIoUring>` UDP client for `morzedb` RPCs.
//!
//! Used by `dbnode-bg` for cross-node `OutboxApply` delivery and by integration
//! tests. Supports optional `Frame::Hello` transport authentication and both
//! single-datagram and streamed multi-chunk responses up to 4 MiB.

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::{Duration, Instant};

use morzedb_proto::{
    decode_response, encode_request_envelope, RequestEnvelope, RpcRequest, RpcResponse,
    MAX_FRAME_BYTES, OP_MORZEDB_RPC,
};
use shinkansen::bearer::BatchIoUring;
use shinkansen::client::{Session, SubmitError};
use shinkansen::rpc::dispatch::{Event, Mutability, Reply};
use shinkansen::transport::Budget;

use crate::backend::now_ms;

const CLIENT_FRAME_SIZE: usize = 65_507;
const CLIENT_MAX_INFLIGHT: usize = 32;
const CLIENT_DEFAULT_MTU: usize = 4096;

/// `shinkansen` UDP RPC client speaking `OP_MORZEDB_RPC` (`0x40`).
pub struct DbnodeRpcClient {
    session: Session<BatchIoUring>,
    events: Vec<Event>,
    stream_bufs: HashMap<u64, Vec<u8>>,
}

impl DbnodeRpcClient {
    /// Bind an ephemeral UDP socket and connect a `shinkansen` session to `target`.
    pub fn connect(target: SocketAddr, auth_token: Option<Vec<u8>>) -> Result<Self, String> {
        let local_ip = match target {
            SocketAddr::V4(_) => IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            SocketAddr::V6(_) => IpAddr::V6(Ipv6Addr::UNSPECIFIED),
        };
        let bearer = BatchIoUring::bind(SocketAddr::new(local_ip, 0), CLIENT_FRAME_SIZE)
            .map_err(|e| format!("failed to bind client UDP socket: {e}"))?;
        let mut session = Session::client(
            bearer,
            Budget::new(CLIENT_MAX_INFLIGHT, CLIENT_DEFAULT_MTU),
            target,
        );
        session.set_auth_token(auth_token);
        Ok(Self {
            session,
            events: Vec::new(),
            stream_bufs: HashMap::new(),
        })
    }

    /// Perform the `Frame::Hello` transport handshake if not yet established.
    pub fn ensure_connected(&mut self, timeout: Duration) -> Result<(), String> {
        if self.session.established() {
            return Ok(());
        }
        let deadline = Instant::now() + timeout;
        let mut spins = 0u32;
        loop {
            let now = now_ms();
            self.events.clear();
            self.session.poll_into(now, &mut self.events);
            for ev in self.events.drain(..) {
                if let Event::HandshakeFailed { reason } = ev {
                    return Err(format!("shinkansen handshake failed: {reason:?}"));
                }
            }
            if self.session.established() {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err("timed out waiting for shinkansen handshake".to_string());
            }
            if spins < 32 {
                spins += 1;
                std::thread::yield_now();
            } else {
                std::thread::sleep(Duration::from_micros(50));
            }
        }
    }

    /// Authenticate the `morzedb` session via `RpcRequest::Hello`.
    pub fn hello(
        &mut self,
        auth_token: Vec<u8>,
        tenant_id: impl Into<String>,
        timeout: Duration,
    ) -> Result<RpcResponse, String> {
        self.call(
            RpcRequest::Hello {
                auth_token,
                tenant_id: tenant_id.into(),
            },
            timeout,
        )
    }

    /// Send one [`RpcRequest`] and wait for its decoded [`RpcResponse`].
    pub fn call(&mut self, req: RpcRequest, timeout: Duration) -> Result<RpcResponse, String> {
        self.ensure_connected(timeout)?;
        let deadline = Instant::now() + timeout;
        let envelope = RequestEnvelope {
            protocol_version: morzedb_proto::PROTOCOL_VERSION,
            deadline_ms: 0,
            request: req,
        };
        let payload = encode_request_envelope(&envelope).map_err(|e| format!("encode error: {e}"))?;
        let rel_ms = timeout.as_millis().min(u64::MAX as u128) as u64;
        let mut submit_spins = 0u32;
        let req_id = loop {
            match self.session.submit(
                OP_MORZEDB_RPC,
                0,
                0,
                &payload,
                Mutability::Mutating,
                rel_ms,
                now_ms(),
            ) {
                Ok(id) => break id,
                Err(SubmitError::NoCredit) | Err(SubmitError::Handshake) => {
                    if Instant::now() >= deadline {
                        return Err("timed out waiting to submit RPC request".to_string());
                    }
                    self.events.clear();
                    self.session.poll_into(now_ms(), &mut self.events);
                    if submit_spins < 32 {
                        submit_spins += 1;
                        std::thread::yield_now();
                    } else {
                        std::thread::sleep(Duration::from_micros(50));
                    }
                }
                Err(e) => return Err(format!("submit error: {e:?}")),
            }
        };

        let mut poll_spins = 0u32;
        loop {
            let now = now_ms();
            self.events.clear();
            self.session.poll_into(now, &mut self.events);
            let mut finished: Option<Result<Vec<u8>, String>> = None;
            let mut events = std::mem::take(&mut self.events);
            for ev in events.drain(..) {
                match ev {
                    Event::Completed { request_id, reply } if request_id == req_id => {
                        finished = Some(match reply {
                            Reply::Ok { body } => Ok(body.to_vec()),
                            Reply::Err { code, message } => {
                                Err(format!("transport error {code}: {message}"))
                            }
                            other => Err(format!("unexpected reply variant: {other:?}")),
                        });
                    }
                    Event::StreamChunk {
                        request_id, reply, ..
                    } if request_id == req_id => match reply {
                        Reply::Chunk { body } | Reply::Ok { body } => {
                            let buf = self.stream_bufs.entry(request_id).or_default();
                            if buf.len().saturating_add(body.len()) > MAX_FRAME_BYTES {
                                self.stream_bufs.remove(&request_id);
                                finished = Some(Err("streamed response exceeded MAX_FRAME_BYTES".to_string()));
                            } else {
                                buf.extend_from_slice(&body);
                            }
                        }
                        Reply::ChunkErr { code, message } | Reply::Err { code, message } => {
                            self.stream_bufs.remove(&request_id);
                            finished = Some(Err(format!("stream error {code}: {message}")));
                        }
                    },
                    Event::StreamCompleted { request_id, .. } if request_id == req_id => {
                        if finished.is_none() {
                            let buf = self.stream_bufs.remove(&request_id).unwrap_or_default();
                            finished = Some(Ok(buf));
                        }
                    }
                    Event::TimedOut { request_id } if request_id == req_id => {
                        self.stream_bufs.remove(&request_id);
                        finished = Some(Err("RPC timed out".to_string()));
                    }
                    Event::HandshakeFailed { reason } => {
                        self.stream_bufs.remove(&req_id);
                        finished = Some(Err(format!("shinkansen handshake failed: {reason:?}")));
                    }
                    _ => {}
                }
            }
            self.events = events;
            if let Some(res) = finished {
                let raw = res?;
                return decode_response(&raw).map_err(|e| format!("decode response error: {e}"));
            }
            if Instant::now() >= deadline {
                self.stream_bufs.remove(&req_id);
                return Err("RPC deadline exceeded".to_string());
            }
            if poll_spins < 32 {
                poll_spins += 1;
                std::thread::yield_now();
            } else {
                std::thread::sleep(Duration::from_micros(50));
            }
        }
    }
}
