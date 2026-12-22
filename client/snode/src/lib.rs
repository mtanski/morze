//! Client library for communicating with `snode` storage nodes using `cnode` placement.

use std::net::{IpAddr, SocketAddr};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use cnode::map::{ChunkId, ClusterMap, PoolId, ProtectionSpec};
use cnode::placement::{place_chunk, PlacementError, PlacementTarget};
use cnode::wire::Anchor;
use morze_cnode_client::{CnodeClient, CnodeClientError};
use shinkansen::bearer::BatchIoUring;
use shinkansen::client::Session;
use shinkansen::rpc::dispatch::{Event, Reply};
use shinkansen::transport::Budget;
use thiserror::Error;

/// Pool-aware PUT: `[pool_id: u32 LE][chunk_id: 16B LE][data...]` -> empty OK.
pub const OP_POOL_PUT: u8 = 0x15;
/// Pool-aware GET: `[pool_id: u32 LE][chunk_id: 16B LE]` -> raw bytes OK.
pub const OP_POOL_GET: u8 = 0x16;
/// Pool-aware LIST: `[pool_id: u32 LE][cursor: 16B LE][limit: u32 LE]` -> `[count: u32 LE][chunk_id_0: 16B LE]...`.
pub const OP_POOL_LIST: u8 = 0x17;
/// Pool-aware DELETE: `[pool_id: u32 LE][chunk_id: 16B LE]` -> empty OK.
pub const OP_POOL_DELETE: u8 = 0x18;
/// Returned by `snode` when `req.epoch < installed` map epoch.
pub const CODE_STALE_EPOCH: u16 = 0x0005;

const DEFAULT_TIMEOUT_MS: u64 = 5_000;
const DEFAULT_MAX_INFLIGHT: usize = 8;
const DEFAULT_MTU: usize = 4096;

#[derive(Debug, Error)]
pub enum SnodeClientError {
    #[error("cnode client error: {0}")]
    Cnode(#[from] CnodeClientError),
    #[error("placement error: {0}")]
    Placement(#[from] PlacementError),
    #[error("failed to bind UDP socket {addr}: {source}")]
    Bind {
        addr: SocketAddr,
        source: std::io::Error,
    },
    #[error("invalid target address '{addr}' (port {port}): {message}")]
    InvalidAddr {
        addr: String,
        port: u16,
        message: String,
    },
    #[error("rpc submit error: {0}")]
    Submit(String),
    #[error("rpc error (code={code:#x}): {message}")]
    Rpc { code: u16, message: String },
    #[error("request timed out after {0} ms")]
    Timeout(u64),
    #[error("handshake failed: {0}")]
    Handshake(String),
    #[error("unexpected reply variant: {0}")]
    UnexpectedReply(&'static str),
    #[error("malformed response: {0}")]
    MalformedResponse(&'static str),
    #[error("quorum not reached: acked {acked}, need {need}, last error: {last_error}")]
    QuorumNotReached {
        acked: usize,
        need: usize,
        last_error: String,
    },
    #[error("all replicas failed for chunk {chunk_id:#x}: {last_error}")]
    AllReplicasFailed {
        chunk_id: ChunkId,
        last_error: String,
    },
}

const VERSION_MAGIC: &[u8; 4] = b"MZVR";
const VERSION_HEADER_LEN: usize = 16;

/// Client for issuing pool-aware data-plane RPCs against `snode` servers.
pub struct SnodeClient {
    cnode: CnodeClient,
    map: ClusterMap,
    target_addr: Option<SocketAddr>,
    session: Option<Session<BatchIoUring>>,
    timeout_ms: u64,
    write_seq: u32,
}

impl SnodeClient {
    /// Construct a client from a cluster [`Anchor`], fetching the initial [`ClusterMap`].
    pub fn from_anchor(anchor: &Anchor) -> Result<Self, SnodeClientError> {
        let mut cnode = CnodeClient::from_anchor(anchor)?;
        let map = cnode.get_map(0)?;
        Ok(Self {
            cnode,
            map,
            target_addr: None,
            session: None,
            timeout_ms: DEFAULT_TIMEOUT_MS,
            write_seq: 0,
        })
    }

    /// Set the per-RPC timeout in milliseconds.
    pub fn with_timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.timeout_ms = timeout_ms;
        self
    }

    /// Return the currently cached [`ClusterMap`].
    pub fn map(&self) -> &ClusterMap {
        &self.map
    }

    /// Refresh the cached [`ClusterMap`] from the `cnode` leader.
    pub fn refresh_map(&mut self) -> Result<&ClusterMap, SnodeClientError> {
        self.map = self.cnode.get_map(self.map.map_epoch)?;
        Ok(&self.map)
    }

    /// Replicated PUT routed via `cnode::place_chunk`.
    ///
    /// Sends `OP_POOL_PUT` carrying `epoch = self.map.map_epoch` to all `n` targets,
    /// succeeding once `w` acknowledge. Automatically refreshes the [`ClusterMap`]
    /// once on [`CODE_STALE_EPOCH`] and retries.
    pub fn put_replicated(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
        protection: &ProtectionSpec,
    ) -> Result<usize, SnodeClientError> {
        self.write_seq = self.write_seq.wrapping_add(1);
        let seq = self.write_seq;
        let need = write_quorum(protection);
        let mut refreshed = false;

        loop {
            let targets = place_chunk(&self.map, pool_id, chunk_id, protection)?;
            let epoch = self.map.map_epoch;
            let versioned = encode_versioned_data(epoch, seq, data);
            let payload = encode_put_payload(pool_id, chunk_id, &versioned);
            let mut acked = 0usize;
            let mut stale = false;
            let mut last_error = String::new();

            for target in &targets {
                let addr = match resolve_target_addr(target) {
                    Ok(a) => a,
                    Err(e) => {
                        last_error = e.to_string();
                        continue;
                    }
                };
                match self.call_addr(addr, OP_POOL_PUT, epoch, &payload) {
                    Ok(_) => acked += 1,
                    Err(SnodeClientError::Rpc { code, .. }) if code == CODE_STALE_EPOCH => {
                        stale = true;
                        last_error = format!("stale epoch (code={code:#x})");
                    }
                    Err(e) => {
                        last_error = e.to_string();
                    }
                }
            }

            if acked >= need {
                return Ok(acked);
            }
            if stale && !refreshed {
                refreshed = true;
                self.refresh_map()?;
                continue;
            }
            return Err(SnodeClientError::QuorumNotReached {
                acked,
                need,
                last_error,
            });
        }
    }

    /// Replicated GET that reads from a read quorum `R = n - w + 1` overlapping
    /// every write quorum, and returns the payload with the highest `(epoch, seq)`.
    pub fn get_replicated(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
    ) -> Result<Vec<u8>, SnodeClientError> {
        let payload = encode_key_payload(pool_id, chunk_id);
        let r_quorum = read_quorum(protection);
        let mut refreshed = false;

        loop {
            let targets = place_chunk(&self.map, pool_id, chunk_id, protection)?;
            let epoch = self.map.map_epoch;
            let mut stale = false;
            let mut reads: Vec<((u64, u32), Vec<u8>)> = Vec::with_capacity(r_quorum);
            let mut last_error = String::new();

            for target in &targets {
                let addr = match resolve_target_addr(target) {
                    Ok(a) => a,
                    Err(e) => {
                        last_error = e.to_string();
                        continue;
                    }
                };
                match self.call_addr(addr, OP_POOL_GET, epoch, &payload) {
                    Ok(body) => {
                        let (ver, data) = decode_versioned_data(&body);
                        reads.push((ver, data.to_vec()));
                        if reads.len() >= r_quorum {
                            break;
                        }
                    }
                    Err(SnodeClientError::Rpc { code, .. }) if code == CODE_STALE_EPOCH => {
                        stale = true;
                        last_error = format!("stale epoch (code={code:#x})");
                    }
                    Err(e) => {
                        last_error = e.to_string();
                    }
                }
            }

            if let Some((_, best)) = select_highest_version(reads) {
                return Ok(best);
            }
            if !refreshed && (stale || true) {
                refreshed = true;
                self.refresh_map()?;
                continue;
            }
            return Err(SnodeClientError::AllReplicasFailed {
                chunk_id,
                last_error,
            });
        }
    }

    /// Replicated DELETE routed via `cnode::place_chunk`.
    pub fn delete_replicated(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
    ) -> Result<usize, SnodeClientError> {
        let payload = encode_key_payload(pool_id, chunk_id);
        let need = write_quorum(protection);
        let mut refreshed = false;

        loop {
            let targets = place_chunk(&self.map, pool_id, chunk_id, protection)?;
            let epoch = self.map.map_epoch;
            let mut acked = 0usize;
            let mut stale = false;
            let mut last_error = String::new();

            for target in &targets {
                let addr = match resolve_target_addr(target) {
                    Ok(a) => a,
                    Err(e) => {
                        last_error = e.to_string();
                        continue;
                    }
                };
                match self.call_addr(addr, OP_POOL_DELETE, epoch, &payload) {
                    Ok(_) => acked += 1,
                    Err(SnodeClientError::Rpc { code, .. }) if code == CODE_STALE_EPOCH => {
                        stale = true;
                        last_error = format!("stale epoch (code={code:#x})");
                    }
                    Err(e) => {
                        last_error = e.to_string();
                    }
                }
            }

            if acked >= need {
                return Ok(acked);
            }
            if (stale || acked == 0) && !refreshed {
                refreshed = true;
                self.refresh_map()?;
                continue;
            }
            return Err(SnodeClientError::QuorumNotReached {
                acked,
                need,
                last_error,
            });
        }
    }

    /// List chunk IDs in `pool_id` on a specific `snode` address starting at `cursor`.
    pub fn list_pool_chunks(
        &mut self,
        addr: SocketAddr,
        pool_id: PoolId,
        cursor: ChunkId,
        limit: u32,
    ) -> Result<Vec<ChunkId>, SnodeClientError> {
        let mut payload = Vec::with_capacity(4 + 16 + 4);
        payload.extend_from_slice(&pool_id.to_le_bytes());
        payload.extend_from_slice(&cursor.to_le_bytes());
        payload.extend_from_slice(&limit.to_le_bytes());

        let body = self.call_addr(addr, OP_POOL_LIST, self.map.map_epoch, &payload)?;
        decode_list_response(&body)
    }

    fn call_addr(
        &mut self,
        addr: SocketAddr,
        op: u8,
        epoch: u64,
        payload: &[u8],
    ) -> Result<Vec<u8>, SnodeClientError> {
        if self.target_addr != Some(addr) || self.session.is_none() {
            self.session = Some(open_session(addr)?);
            self.target_addr = Some(addr);
        }
        let session = self.session.as_mut().expect("session initialized");

        let start_ms = now_ms();
        let deadline_ms = start_ms.saturating_add(self.timeout_ms);
        let mut req_id: Option<u64> = None;
        let mut stream_buf: Vec<u8> = Vec::new();
        loop {
            let now = now_ms();
            if req_id.is_none() {
                let res = if payload.len() > 8192 {
                    session.submit_stream_idempotent(
                        op,
                        0,
                        epoch,
                        payload,
                        self.timeout_ms,
                        now,
                        true,
                    )
                } else {
                    session.submit_small(op, 0, epoch, payload, self.timeout_ms, now, true)
                };
                match res {
                    Ok(id) => req_id = Some(id),
                    Err(shinkansen::client::session::SubmitError::Handshake)
                    | Err(shinkansen::client::session::SubmitError::NoCredit) => {
                        // Handshake or flow credit may still be settling; poll and retry.
                    }
                    Err(e) => {
                        return Err(SnodeClientError::Submit(format!("{e:?}")));
                    }
                }
            }
            for event in session.poll(now) {
                match event {
                    Event::Completed { request_id, reply } if Some(request_id) == req_id => {
                        match reply {
                            Reply::Ok { body } => return Ok(body.to_vec()),
                            Reply::Err { code, message } => {
                                return Err(SnodeClientError::Rpc { code, message });
                            }
                            Reply::Chunk { .. } | Reply::ChunkErr { .. } => {
                                return Err(SnodeClientError::UnexpectedReply("chunk"));
                            }
                        }
                    }
                    Event::StreamChunk {
                        request_id, reply, ..
                    } if Some(request_id) == req_id => match reply {
                        Reply::Ok { body } | Reply::Chunk { body } => {
                            stream_buf.extend_from_slice(&body);
                        }
                        Reply::Err { code, message } | Reply::ChunkErr { code, message } => {
                            return Err(SnodeClientError::Rpc { code, message });
                        }
                    },
                    Event::StreamCompleted { request_id, .. } if Some(request_id) == req_id => {
                        return Ok(stream_buf);
                    }
                    Event::TimedOut { request_id, .. } if Some(request_id) == req_id => {
                        return Err(SnodeClientError::Timeout(self.timeout_ms));
                    }
                    Event::HandshakeFailed { reason } => {
                        return Err(SnodeClientError::Handshake(format!("{reason:?}")));
                    }
                    _ => {}
                }
            }
            if now >= deadline_ms {
                return Err(SnodeClientError::Timeout(self.timeout_ms));
            }
            std::thread::sleep(Duration::from_micros(500));
        }
    }
}

fn write_quorum(protection: &ProtectionSpec) -> usize {
    match *protection {
        ProtectionSpec::Replicate { w, .. } => w as usize,
        ProtectionSpec::Ec { k, .. } => k as usize,
    }
}

fn read_quorum(protection: &ProtectionSpec) -> usize {
    match *protection {
        ProtectionSpec::Replicate { n, w } => (n.saturating_sub(w)).saturating_add(1) as usize,
        ProtectionSpec::Ec { k, .. } => k as usize,
    }
}

fn encode_versioned_data(epoch: u64, seq: u32, data: &[u8]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(VERSION_HEADER_LEN + data.len());
    buf.extend_from_slice(VERSION_MAGIC);
    buf.extend_from_slice(&epoch.to_le_bytes());
    buf.extend_from_slice(&seq.to_le_bytes());
    buf.extend_from_slice(data);
    buf
}

fn decode_versioned_data(raw: &[u8]) -> ((u64, u32), &[u8]) {
    if raw.len() >= VERSION_HEADER_LEN && &raw[..4] == VERSION_MAGIC {
        let epoch = u64::from_le_bytes(raw[4..12].try_into().expect("8 bytes"));
        let seq = u32::from_le_bytes(raw[12..16].try_into().expect("4 bytes"));
        ((epoch, seq), &raw[VERSION_HEADER_LEN..])
    } else {
        ((0, 0), raw)
    }
}

fn select_highest_version(reads: Vec<((u64, u32), Vec<u8>)>) -> Option<((u64, u32), Vec<u8>)> {
    reads.into_iter().max_by_key(|(ver, _)| *ver)
}

fn encode_key_payload(pool_id: PoolId, chunk_id: ChunkId) -> [u8; 20] {
    let mut buf = [0u8; 20];
    buf[..4].copy_from_slice(&pool_id.to_le_bytes());
    buf[4..20].copy_from_slice(&chunk_id.to_le_bytes());
    buf
}

fn encode_put_payload(pool_id: PoolId, chunk_id: ChunkId, data: &[u8]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(20 + data.len());
    buf.extend_from_slice(&pool_id.to_le_bytes());
    buf.extend_from_slice(&chunk_id.to_le_bytes());
    buf.extend_from_slice(data);
    buf
}

fn decode_list_response(body: &[u8]) -> Result<Vec<ChunkId>, SnodeClientError> {
    if body.len() < 4 {
        return Err(SnodeClientError::MalformedResponse(
            "list response shorter than 4-byte count",
        ));
    }
    let count = u32::from_le_bytes([body[0], body[1], body[2], body[3]]) as usize;
    let expected = 4usize
        .checked_add(count.saturating_mul(16))
        .ok_or(SnodeClientError::MalformedResponse("list count overflow"))?;
    if body.len() < expected {
        return Err(SnodeClientError::MalformedResponse(
            "list response truncated",
        ));
    }
    let mut out = Vec::with_capacity(count);
    for i in 0..count {
        let start = 4 + i * 16;
        let bytes: [u8; 16] = body[start..start + 16]
            .try_into()
            .expect("slice length is 16");
        out.push(ChunkId::from_le_bytes(bytes));
    }
    Ok(out)
}

fn resolve_target_addr(target: &PlacementTarget) -> Result<SocketAddr, SnodeClientError> {
    if let Ok(ip) = target.addr.parse::<IpAddr>() {
        return Ok(SocketAddr::new(ip, target.udp_port));
    }
    if let Ok(mut sock) = target.addr.parse::<SocketAddr>() {
        sock.set_port(target.udp_port);
        return Ok(sock);
    }
    Err(SnodeClientError::InvalidAddr {
        addr: target.addr.clone(),
        port: target.udp_port,
        message: "expected IP address or socket address".to_string(),
    })
}

fn open_session(target: SocketAddr) -> Result<Session<BatchIoUring>, SnodeClientError> {
    let bind_addr: SocketAddr = if target.ip().is_loopback() {
        if target.is_ipv6() {
            "[::1]:0".parse().expect("valid ipv6 loopback")
        } else {
            "127.0.0.1:0".parse().expect("valid ipv4 loopback")
        }
    } else if target.is_ipv6() {
        "[::]:0".parse().expect("valid ipv6 unspecified")
    } else {
        "0.0.0.0:0".parse().expect("valid ipv4 unspecified")
    };

    let bearer = BatchIoUring::bind(bind_addr, 65_507).map_err(|source| SnodeClientError::Bind {
        addr: bind_addr,
        source,
    })?;
    Ok(Session::client(
        bearer,
        Budget::new(DEFAULT_MAX_INFLIGHT, DEFAULT_MTU),
        target,
    ))
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn versioned_encode_decode_roundtrip() {
        let encoded = encode_versioned_data(42, 7, b"hello");
        assert_eq!(encoded.len(), VERSION_HEADER_LEN + 5);
        assert_eq!(&encoded[..4], VERSION_MAGIC);
        let (ver, data) = decode_versioned_data(&encoded);
        assert_eq!(ver, (42, 7));
        assert_eq!(data, b"hello");
    }

    #[test]
    fn decode_unversioned_falls_back_to_zero() {
        let raw = b"legacy unversioned payload";
        let (ver, data) = decode_versioned_data(raw);
        assert_eq!(ver, (0, 0));
        assert_eq!(data, raw);
    }

    #[test]
    fn select_highest_version_picks_max_epoch_then_seq() {
        let reads = vec![
            ((1, 10), b"old-epoch".to_vec()),
            ((2, 1), b"newer-epoch-low-seq".to_vec()),
            ((2, 5), b"newest".to_vec()),
            ((0, 0), b"unversioned".to_vec()),
        ];
        let best = select_highest_version(reads).expect("non-empty");
        assert_eq!(best.0, (2, 5));
        assert_eq!(best.1, b"newest");
    }

    #[test]
    fn read_quorum_overlaps_write_quorum() {
        let rep32 = ProtectionSpec::Replicate { n: 3, w: 2 };
        assert_eq!(read_quorum(&rep32), 2);
        let rep33 = ProtectionSpec::Replicate { n: 3, w: 3 };
        assert_eq!(read_quorum(&rep33), 1);
        let rep31 = ProtectionSpec::Replicate { n: 3, w: 1 };
        assert_eq!(read_quorum(&rep31), 3);
    }
}
