//! Tokio UDP driver task for `lfsnode` Shinkansen RPC sessions.

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::time::Duration;

use morze_client_core::now_ms;
use shinkansen::bearer::QueueBearer;
use shinkansen::client::session::SubmitError;
use shinkansen::client::Session;
use shinkansen::rpc::dispatch::{Event, Reply};
use shinkansen::transport::Budget;
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

use crate::async_helpers::{configure_lfs_session, EvictReason, STREAM_THRESHOLD};
use crate::{FsClientError, DEFAULT_MAX_INFLIGHT, DEFAULT_MTU, DEFAULT_TIMEOUT_MS, FRAME_SIZE};

const QUEUE_BEARER_CAP: usize = 256;
const MAX_UDP_DATAGRAM: usize = 65_507;
const TICK_INTERVAL_MS: u64 = 5;

pub(crate) struct LfsCmd {
    pub(crate) addr: SocketAddr,
    pub(crate) op: u8,
    pub(crate) payload: Vec<u8>,
    pub(crate) reply: oneshot::Sender<Result<Vec<u8>, FsClientError>>,
}

struct ActiveLfs {
    reply: oneshot::Sender<Result<Vec<u8>, FsClientError>>,
    deadline_ms: u64,
    stream_buf: Vec<u8>,
}

struct QueuedCmd {
    cmd: LfsCmd,
    deadline_ms: u64,
}

fn new_lfs_session(addr: SocketAddr, auth_token: Option<&[u8]>) -> Session<QueueBearer> {
    let bearer = QueueBearer::new(FRAME_SIZE, QUEUE_BEARER_CAP);
    let mut session = Session::client(bearer, Budget::new(DEFAULT_MAX_INFLIGHT, DEFAULT_MTU), addr);
    configure_lfs_session(&mut session, auth_token);
    session
}

fn evict_session(
    sessions: &mut BTreeMap<SocketAddr, Session<QueueBearer>>,
    pending: &mut HashMap<(SocketAddr, u64), ActiveLfs>,
    addr: SocketAddr,
    reason: &EvictReason,
) {
    sessions.remove(&addr);
    let keys: Vec<(SocketAddr, u64)> = pending
        .keys()
        .copied()
        .filter(|&(a, _)| a == addr)
        .collect();
    for key in keys {
        if let Some(active) = pending.remove(&key) {
            let _ = active.reply.send(Err(reason.to_error()));
        }
    }
}

pub(crate) async fn run_lfs_driver(
    socket: UdpSocket,
    auth_token: Option<Vec<u8>>,
    mut cmd_rx: mpsc::Receiver<LfsCmd>,
) {
    let mut sessions: BTreeMap<SocketAddr, Session<QueueBearer>> = BTreeMap::new();
    let mut queued: Vec<QueuedCmd> = Vec::new();
    let mut pending: HashMap<(SocketAddr, u64), ActiveLfs> = HashMap::new();
    let mut rx_buf = vec![0u8; MAX_UDP_DATAGRAM];
    let mut tx_scratch: Vec<(SocketAddr, Vec<u8>)> = Vec::new();
    let mut events_scratch: Vec<Event> = Vec::new();
    let mut evict: Vec<(SocketAddr, EvictReason)> = Vec::new();
    let mut expired_addrs: Vec<SocketAddr> = Vec::new();

    loop {
        let ts = now_ms();
        let mut i = 0;
        while i < queued.len() {
            if ts >= queued[i].deadline_ms {
                let item = queued.swap_remove(i);
                let _ = item
                    .cmd
                    .reply
                    .send(Err(FsClientError::Timeout(DEFAULT_TIMEOUT_MS)));
                continue;
            }
            let addr = queued[i].cmd.addr;
            let session = sessions
                .entry(addr)
                .or_insert_with(|| new_lfs_session(addr, auth_token.as_deref()));
            let res = if queued[i].cmd.payload.len() > STREAM_THRESHOLD {
                session.submit_stream_idempotent(
                    queued[i].cmd.op,
                    0,
                    0,
                    &queued[i].cmd.payload,
                    DEFAULT_TIMEOUT_MS,
                    ts,
                    false,
                )
            } else {
                session.submit_small(
                    queued[i].cmd.op,
                    0,
                    0,
                    &queued[i].cmd.payload,
                    DEFAULT_TIMEOUT_MS,
                    ts,
                    false,
                )
            };
            match res {
                Ok(req_id) => {
                    let item = queued.swap_remove(i);
                    pending.insert(
                        (addr, req_id),
                        ActiveLfs {
                            reply: item.cmd.reply,
                            deadline_ms: item.deadline_ms,
                            stream_buf: Vec::new(),
                        },
                    );
                }
                Err(SubmitError::Handshake) | Err(SubmitError::NoCredit) => i += 1,
                Err(e) => {
                    let item = queued.swap_remove(i);
                    let _ = item
                        .cmd
                        .reply
                        .send(Err(FsClientError::Submit(format!("{e:?}"))));
                }
            }
        }

        evict.clear();
        for (&addr, session) in sessions.iter_mut() {
            events_scratch.clear();
            session.poll_into(ts, &mut events_scratch);
            for event in events_scratch.drain(..) {
                match event {
                    Event::Completed { request_id, reply } => {
                        if let Some(active) = pending.remove(&(addr, request_id)) {
                            let res = match reply {
                                Reply::Ok { body } => Ok(body.to_vec()),
                                Reply::Err { code, message } => {
                                    Err(FsClientError::Rpc { code, message })
                                }
                                Reply::Chunk { .. } | Reply::ChunkErr { .. } => {
                                    Err(FsClientError::UnexpectedReply("chunk"))
                                }
                            };
                            let _ = active.reply.send(res);
                        }
                    }
                    Event::StreamChunk {
                        request_id, reply, ..
                    } => {
                        let key = (addr, request_id);
                        match reply {
                            Reply::Ok { body } | Reply::Chunk { body } => {
                                if let Some(active) = pending.get_mut(&key) {
                                    active.stream_buf.extend_from_slice(&body);
                                }
                            }
                            Reply::Err { code, message } | Reply::ChunkErr { code, message } => {
                                if let Some(active) = pending.remove(&key) {
                                    let _ = active
                                        .reply
                                        .send(Err(FsClientError::Rpc { code, message }));
                                }
                            }
                        }
                    }
                    Event::StreamCompleted { request_id, .. } => {
                        if let Some(active) = pending.remove(&(addr, request_id)) {
                            let _ = active.reply.send(Ok(active.stream_buf));
                        }
                    }
                    Event::TimedOut { request_id, .. } => {
                        if let Some(active) = pending.remove(&(addr, request_id)) {
                            let _ = active
                                .reply
                                .send(Err(FsClientError::Timeout(DEFAULT_TIMEOUT_MS)));
                            evict.push((addr, EvictReason::Timeout(DEFAULT_TIMEOUT_MS)));
                        }
                    }
                    Event::HandshakeFailed { reason } => {
                        evict.push((addr, EvictReason::Handshake(format!("{reason:?}"))));
                    }
                    _ => {}
                }
            }
            tx_scratch.clear();
            session.bearer_ref_mut().drain_tx(&mut tx_scratch);
            for (dst, pkt) in tx_scratch.drain(..) {
                let _ = socket.send_to(&pkt, dst).await;
            }
        }
        for (addr, reason) in evict.drain(..) {
            evict_session(&mut sessions, &mut pending, addr, &reason);
        }

        expired_addrs.clear();
        for (&(addr, _), active) in &pending {
            if ts >= active.deadline_ms && !expired_addrs.contains(&addr) {
                expired_addrs.push(addr);
            }
        }
        let timeout_reason = EvictReason::Timeout(DEFAULT_TIMEOUT_MS);
        for addr in expired_addrs.drain(..) {
            evict_session(&mut sessions, &mut pending, addr, &timeout_reason);
        }

        let has_work = !pending.is_empty() || !queued.is_empty();
        let wait_fut = async move {
            if has_work {
                tokio::time::sleep_until(Instant::now() + Duration::from_millis(TICK_INTERVAL_MS))
                    .await;
            } else {
                std::future::pending::<()>().await;
            }
        };

        tokio::select! {
            cmd = cmd_rx.recv() => {
                let Some(cmd) = cmd else {
                    break;
                };
                let deadline_ms = now_ms().saturating_add(DEFAULT_TIMEOUT_MS);
                queued.push(QueuedCmd { cmd, deadline_ms });
            }
            res = socket.recv_from(&mut rx_buf) => {
                if let Ok((n, from)) = res {
                    if let Some(session) = sessions.get_mut(&from) {
                        let _ = session.bearer_ref_mut().push_rx(from, rx_buf[..n].to_vec());
                    }
                }
            }
            () = wait_fut => {}
        }
    }
}
