//! Client worker drivers (poll, stackless executor, fiber) and RPC
//! submit/completion helpers for `snode-bench`.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use reactor::LaneCell;

use shinkansen::bearer::{BatchIoUring, Bearer};
use shinkansen::client::session::SubmitError;
use shinkansen::client::Session;
use shinkansen::reactor::{Executor, PollTask, TaskStatus};
use shinkansen::rpc::dispatch::{Event, Reply};
use snode::lane_for;

pub const WALL_DEADLINE: Duration = Duration::from_secs(120);
pub const REQ_DEADLINE_MS: u64 = 10_000;
const CODE_OVERLOADED: u16 = 0x0FF2;
const FIBER_MAX_REFUSAL_RETRIES: u32 = 32;

pub static RANGE_CHUNKS: AtomicU32 = AtomicU32::new(0);

pub use reactor::unix_now_ms as now_ms;

pub fn id_for(i: u32) -> [u8; 16] {
    let target_shard = (i as usize) % 8;
    let mut id = [0x5Au8; 16];
    id[..8].copy_from_slice(&(i as u64).to_le_bytes());
    let mut nonce: u64 = 0;
    loop {
        id[8..16].copy_from_slice(&nonce.to_le_bytes());
        if snode::cluster_caps::chunk_shard(u128::from_le_bytes(id), 8) == target_shard {
            return id;
        }
        nonce += 1;
    }
}

#[derive(Default)]
pub struct WorkerResult {
    pub successes: u32,
    pub failures: u32,
    /// Chunks refused with `CODE_OVERLOADED` (0x0FF2): retried by the drivers,
    /// reported separately in the result line.
    pub refusals: u32,
    /// End-to-end chunk latency (original put submit -> verified get ack, or
    /// put ack under `--put-only`), keyed as `(lane, ms)`.
    pub latencies: Vec<(usize, f64)>,
    /// Per-op latencies (successes only), including queueing/hold/refusal time.
    pub put_ms: Vec<f64>,
    pub get_ms: Vec<f64>,
    pub failures_detail: Vec<String>,
}

#[derive(PartialEq)]
enum Phase {
    Put,
    Get,
}

struct Pending {
    chunk: u32,
    lane: usize,
    id: [u8; 16],
    put_rid: u64,
    get_rid: Option<u64>,
    phase: Phase,
    /// Original chunk/put submit timestamp (preserved across holds and refusals).
    submit: Instant,
    /// Original get submit timestamp (preserved across holds and refusals).
    get_submit: Instant,
    /// Accumulated streamed-get bytes.
    stream_buf: Vec<u8>,
    /// True when the put went out streamed so its ack arrives as `StreamCompleted`.
    put_streamed: bool,
    /// Streamed-put re-submits so far.
    put_retries: u32,
}

/// Request held back on `NoCredit`, `Handshake`, or `CODE_OVERLOADED` refusal.
/// Preserves the original phase and chunk submit timestamps so reported
/// latencies include queueing and retry delays.
struct HeldBack {
    chunk: u32,
    lane: usize,
    id: [u8; 16],
    body: Vec<u8>,
    retry_get: bool,
    retries: u32,
    orig_submit: Instant,
    orig_chunk_submit: Instant,
}

fn ab_body_matches(body: &[u8], size: usize) -> bool {
    thread_local! {
        static EXPECT_AB: std::cell::RefCell<Vec<u8>> =
            const { std::cell::RefCell::new(Vec::new()) };
    }
    body.len() == size
        && EXPECT_AB.with(|e| {
            let mut e = e.borrow_mut();
            if e.len() < size {
                e.resize(size, 0xAB);
            }
            body == &e[..size]
        })
}

fn submit_put<T: Bearer>(
    session: &mut Session<T>,
    body: &[u8],
    now_ms: u64,
) -> (Result<u64, SubmitError>, bool) {
    match session.submit_small(0x10, 0, 0, body, REQ_DEADLINE_MS, now_ms, true) {
        Err(SubmitError::TooLarge) => (
            session.submit_stream_idempotent(0x10, 0, 0, body, REQ_DEADLINE_MS, now_ms, true),
            true,
        ),
        other => (other, false),
    }
}

fn submit_get<T: Bearer>(
    session: &mut Session<T>,
    id: &[u8; 16],
    size: usize,
    now_ms: u64,
) -> Result<u64, SubmitError> {
    let rc = RANGE_CHUNKS.load(Ordering::Relaxed);
    let mut range_payload = [0u8; 28];
    let payload: &[u8] = if rc > 0 {
        let idx = u64::from_le_bytes([
            id[0], id[1], id[2], id[3], id[4], id[5], id[6], id[7],
        ]);
        let shard = (idx as usize) % 8;
        let per_shard = (rc as usize / 8).max(1);
        let c = (((idx as usize / 8) % per_shard) * 8 + shard) as u32;
        let cid = id_for(c);
        let chunk_bytes = 4u64 * 1024 * 1024;
        let aligned_size = (size as u64).max(4096);
        let slots = (chunk_bytes / aligned_size).max(1);
        let mut h = idx.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        h ^= h >> 30;
        h = h.wrapping_mul(0xBF58_476D_1CE4_E5B9);
        h ^= h >> 27;
        let off = (h % slots) * aligned_size;
        range_payload[0..16].copy_from_slice(&cid);
        range_payload[16..24].copy_from_slice(&off.to_le_bytes());
        range_payload[24..28].copy_from_slice(&(size as u32).to_le_bytes());
        &range_payload
    } else {
        id
    };
    if size >= session.frame_bytes() {
        session.submit_stream_idempotent(0x11, 0, 0, payload, REQ_DEADLINE_MS, now_ms, true)
    } else {
        session.submit_small(0x11, 0, 0, payload, REQ_DEADLINE_MS, now_ms, true)
    }
}

fn advance_put_to_get<T: Bearer + 'static>(
    result: &mut WorkerResult,
    pending: &mut Vec<Pending>,
    held_back: &mut Vec<HeldBack>,
    session: &mut Session<T>,
    pos: usize,
    size: usize,
    put_only: bool,
) {
    result
        .put_ms
        .push(pending[pos].submit.elapsed().as_secs_f64() * 1000.0);
    if put_only {
        result.successes += 1;
        result.latencies.push((
            pending[pos].lane,
            pending[pos].submit.elapsed().as_secs_f64() * 1000.0,
        ));
        pending.remove(pos);
        return;
    }
    let id = pending[pos].id;
    let get_orig = Instant::now();
    let submitted = submit_get(session, &id, size, now_ms());
    match submitted {
        Ok(rid) => {
            pending[pos].get_rid = Some(rid);
            pending[pos].phase = Phase::Get;
            pending[pos].get_submit = get_orig;
        }
        Err(SubmitError::NoCredit | SubmitError::Handshake) => {
            let p = pending.remove(pos);
            let mut body = Vec::with_capacity(16);
            body.extend_from_slice(&p.id);
            held_back.push(HeldBack {
                chunk: p.chunk,
                lane: p.lane,
                id: p.id,
                body,
                retry_get: true,
                retries: 0,
                orig_submit: get_orig,
                orig_chunk_submit: p.submit,
            });
        }
        Err(e) => {
            result.failures += 1;
            result.failures_detail.push(format!(
                "chunk {} (lane {}): get submit {:?}",
                pending[pos].chunk, pending[pos].lane, e
            ));
            pending.remove(pos);
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn handle_completed<T: Bearer + 'static>(
    result: &mut WorkerResult,
    pending: &mut Vec<Pending>,
    held_back: &mut Vec<HeldBack>,
    session: &mut Session<T>,
    lane: usize,
    size: usize,
    put_only: bool,
    verify: bool,
    request_id: u64,
    reply: Reply,
) {
    let Some(pos) = pending.iter().position(|p| {
        p.lane == lane
            && match p.phase {
                Phase::Put => p.put_rid == request_id,
                Phase::Get => p.get_rid == Some(request_id),
            }
    }) else {
        return;
    };
    if pending[pos].phase == Phase::Put {
        match reply {
            Reply::Ok { .. } => {
                advance_put_to_get(result, pending, held_back, session, pos, size, put_only);
            }
            Reply::Err { code, .. } => {
                let p = pending.remove(pos);
                if code == CODE_OVERLOADED {
                    result.refusals += 1;
                    let mut body = p.id.to_vec();
                    body.extend(vec![0xAB; size]);
                    held_back.push(HeldBack {
                        chunk: p.chunk,
                        lane: p.lane,
                        id: p.id,
                        body,
                        retry_get: false,
                        retries: 0,
                        orig_submit: p.submit,
                        orig_chunk_submit: p.submit,
                    });
                } else {
                    result.failures += 1;
                    result.failures_detail.push(format!(
                        "chunk {} (lane {}): put failed, code 0x{:04x}",
                        p.chunk, p.lane, code
                    ));
                }
            }
            _ => {
                let p = pending.remove(pos);
                result.failures += 1;
                result.failures_detail.push(format!(
                    "chunk {} (lane {}): put reply not Ok",
                    p.chunk, p.lane
                ));
            }
        }
        return;
    }
    if pending[pos].phase == Phase::Get {
        match reply {
            Reply::Ok { body } => {
                let ok = !verify || ab_body_matches(&body[..], size);
                if ok {
                    result.successes += 1;
                    result
                        .get_ms
                        .push(pending[pos].get_submit.elapsed().as_secs_f64() * 1000.0);
                    result.latencies.push((
                        pending[pos].lane,
                        pending[pos].submit.elapsed().as_secs_f64() * 1000.0,
                    ));
                } else {
                    result.failures += 1;
                    result.failures_detail.push(format!(
                        "chunk {} (lane {}): payload mismatch",
                        pending[pos].chunk, pending[pos].lane
                    ));
                }
                pending.remove(pos);
            }
            Reply::Err { code, .. } => {
                let p = pending.remove(pos);
                if code == CODE_OVERLOADED {
                    result.refusals += 1;
                    held_back.push(HeldBack {
                        chunk: p.chunk,
                        lane: p.lane,
                        id: p.id,
                        body: Vec::new(),
                        retry_get: true,
                        retries: 0,
                        orig_submit: p.get_submit,
                        orig_chunk_submit: p.submit,
                    });
                } else {
                    result.failures += 1;
                    result.failures_detail.push(format!(
                        "chunk {} (lane {}): get failed, code 0x{:04x}",
                        p.chunk, p.lane, code
                    ));
                }
            }
            _ => {
                let p = pending.remove(pos);
                result.failures += 1;
                result.failures_detail.push(format!(
                    "chunk {} (lane {}): get reply not Ok",
                    p.chunk, p.lane
                ));
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn on_stream_chunk(
    result: &mut WorkerResult,
    pending: &mut Vec<Pending>,
    held_back: &mut Vec<HeldBack>,
    lane: usize,
    size: usize,
    request_id: u64,
    reply: Reply,
) {
    let Some(pos) = pending.iter().position(|p| {
        p.lane == lane
            && ((p.phase == Phase::Get && p.get_rid == Some(request_id))
                || (p.phase == Phase::Put && p.put_streamed && p.put_rid == request_id))
    }) else {
        return;
    };
    match reply {
        Reply::Chunk { body } | Reply::Ok { body } => {
            if pending[pos].phase == Phase::Get {
                pending[pos].stream_buf.extend_from_slice(&body);
            }
        }
        Reply::Err { code, .. } | Reply::ChunkErr { code, .. } => {
            let p = pending.remove(pos);
            if code == CODE_OVERLOADED {
                result.refusals += 1;
                if p.phase == Phase::Get {
                    held_back.push(HeldBack {
                        chunk: p.chunk,
                        lane: p.lane,
                        id: p.id,
                        body: Vec::new(),
                        retry_get: true,
                        retries: 0,
                        orig_submit: p.get_submit,
                        orig_chunk_submit: p.submit,
                    });
                } else {
                    let mut body = p.id.to_vec();
                    body.extend(vec![0xAB; size]);
                    held_back.push(HeldBack {
                        chunk: p.chunk,
                        lane: p.lane,
                        id: p.id,
                        body,
                        retry_get: false,
                        retries: 0,
                        orig_submit: p.submit,
                        orig_chunk_submit: p.submit,
                    });
                }
            } else {
                result.failures += 1;
                result.failures_detail.push(format!(
                    "chunk {} (lane {}): get failed, code 0x{:04x}",
                    p.chunk, p.lane, code
                ));
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn on_stream_completed<T: Bearer + 'static>(
    result: &mut WorkerResult,
    pending: &mut Vec<Pending>,
    held_back: &mut Vec<HeldBack>,
    session: &mut Session<T>,
    lane: usize,
    size: usize,
    put_only: bool,
    verify: bool,
    request_id: u64,
) {
    let Some(pos) = pending.iter().position(|p| {
        p.lane == lane
            && ((p.phase == Phase::Get && p.get_rid == Some(request_id))
                || (p.phase == Phase::Put && p.put_streamed && p.put_rid == request_id))
    }) else {
        return;
    };
    if pending[pos].phase == Phase::Put {
        advance_put_to_get(result, pending, held_back, session, pos, size, put_only);
        return;
    }
    let p = pending.remove(pos);
    let ok = !verify || ab_body_matches(&p.stream_buf, size);
    if ok {
        result.successes += 1;
        result
            .get_ms
            .push(p.get_submit.elapsed().as_secs_f64() * 1000.0);
        result
            .latencies
            .push((p.lane, p.submit.elapsed().as_secs_f64() * 1000.0));
    } else {
        result.failures += 1;
        result.failures_detail.push(format!(
            "chunk {} (lane {}): payload mismatch",
            p.chunk, p.lane
        ));
    }
}

#[allow(clippy::too_many_arguments)]
fn on_failed(
    result: &mut WorkerResult,
    pending: &mut Vec<Pending>,
    held_back: &mut Vec<HeldBack>,
    lane: usize,
    size: usize,
    request_id: u64,
    err: impl std::fmt::Debug,
) {
    let Some(pos) = pending.iter().position(|p| {
        p.lane == lane
            && match p.phase {
                Phase::Put => p.put_rid == request_id,
                Phase::Get => p.get_rid == Some(request_id),
            }
    }) else {
        return;
    };
    let p = pending.remove(pos);
    if p.phase == Phase::Put && p.put_streamed && p.put_retries < 2 {
        let mut body = p.id.to_vec();
        body.extend(vec![0xAB; size]);
        held_back.push(HeldBack {
            chunk: p.chunk,
            lane: p.lane,
            id: p.id,
            body,
            retry_get: false,
            retries: p.put_retries + 1,
            orig_submit: p.submit,
            orig_chunk_submit: p.submit,
        });
        return;
    }
    result.failures += 1;
    result.failures_detail.push(format!(
        "chunk {} (lane {}): {:?} failed {:?}",
        p.chunk,
        p.lane,
        match p.phase {
            Phase::Put => "put",
            Phase::Get => "get",
        },
        err
    ));
}

#[allow(clippy::too_many_arguments)]
pub fn client_worker<T: Bearer + 'static>(
    ports: Vec<SocketAddr>,
    lanes: usize,
    owned: Vec<u32>,
    size: usize,
    inflight: usize,
    put_only: bool,
    get_only: bool,
    verify: bool,
    chunk_timeout_ms: u64,
    mut sessions: HashMap<SocketAddr, Session<T>>,
) -> WorkerResult {
    let _ = shinkansen::reactor::pin_next_thread();
    let mut submit_body = vec![0xABu8; 16 + size];
    let mut next = 0usize;
    let mut pending: Vec<Pending> = Vec::new();
    let mut held_back: Vec<HeldBack> = Vec::new();
    let mut result = WorkerResult::default();
    let mut events_buf: Vec<Event> = Vec::new();
    let start = Instant::now();
    let mut cached_now = now_ms();
    let mut spin_rounds = 0u32;
    let mut idle_rounds: u32 = 0;

    while next < owned.len() || !pending.is_empty() || !held_back.is_empty() {
        spin_rounds += 1;
        if spin_rounds >= 64 {
            cached_now = now_ms();
            spin_rounds = 0;
        }
        let now = cached_now;
        let handled_before: u64 = sessions.values().map(|s| s.handled()).sum();
        let mut submitted_any = false;

        for (lane_idx, peer) in ports.iter().enumerate() {
            let Some(session) = sessions.get_mut(peer) else {
                result.failures += 1;
                result.failures_detail.push(format!("missing session for peer {peer}"));
                continue;
            };
            events_buf.clear();
            session.poll_into(now, &mut events_buf);
            for ev in events_buf.drain(..) {
                match ev {
                    Event::Completed { request_id, reply } => {
                        handle_completed(
                            &mut result,
                            &mut pending,
                            &mut held_back,
                            session,
                            lane_idx,
                            size,
                            put_only,
                            verify,
                            request_id,
                            reply,
                        );
                    }
                    Event::StreamChunk { request_id, reply, .. } => {
                        on_stream_chunk(
                            &mut result,
                            &mut pending,
                            &mut held_back,
                            lane_idx,
                            size,
                            request_id,
                            reply,
                        );
                    }
                    Event::StreamCompleted { request_id, .. } => {
                        on_stream_completed(
                            &mut result,
                            &mut pending,
                            &mut held_back,
                            session,
                            lane_idx,
                            size,
                            put_only,
                            verify,
                            request_id,
                        );
                    }
                    Event::TimedOut { request_id } => {
                        on_failed(
                            &mut result,
                            &mut pending,
                            &mut held_back,
                            lane_idx,
                            size,
                            request_id,
                            shinkansen::rpc::dispatch::Reply::err(0, "timed out"),
                        );
                    }
                    _ => {}
                }
            }
        }

        if chunk_timeout_ms > 0 {
            let timeout = Duration::from_millis(chunk_timeout_ms);
            let mut i = 0;
            while i < pending.len() {
                if pending[i].submit.elapsed() > timeout {
                    let p = pending.remove(i);
                    result.failures += 1;
                    result.failures_detail.push(format!(
                        "chunk {} (lane {}): timed out after {} ms",
                        p.chunk, p.lane, chunk_timeout_ms
                    ));
                } else {
                    i += 1;
                }
            }
        }

        if pending.len() < inflight && !held_back.is_empty() {
            let mut i = 0;
            let mut attempts = 0;
            while i < held_back.len() && pending.len() < inflight && attempts < 256 {
                attempts += 1;
                let (chunk, lane, id, retry_get, retries, orig_submit, orig_chunk_submit) = {
                    let h = &held_back[i];
                    (
                        h.chunk,
                        h.lane,
                        h.id,
                        h.retry_get,
                        h.retries,
                        h.orig_submit,
                        h.orig_chunk_submit,
                    )
                };
                let peer = ports[lane];
                let Some(session) = sessions.get_mut(&peer) else {
                    result.failures += 1;
                    result.failures_detail.push(format!("missing session for peer {peer}"));
                    held_back.remove(i);
                    continue;
                };
                let (submitted, streamed) = if retry_get {
                    (submit_get(session, &id, size, now_ms()), false)
                } else {
                    submit_put(session, &held_back[i].body, now_ms())
                };
                match submitted {
                    Ok(rid) => {
                        pending.push(Pending {
                            chunk,
                            lane,
                            id,
                            put_rid: rid,
                            get_rid: if retry_get { Some(rid) } else { None },
                            phase: if retry_get { Phase::Get } else { Phase::Put },
                            submit: orig_chunk_submit,
                            get_submit: if retry_get {
                                orig_submit
                            } else {
                                orig_chunk_submit
                            },
                            stream_buf: Vec::new(),
                            put_streamed: streamed,
                            put_retries: retries,
                        });
                        held_back.remove(i);
                        submitted_any = true;
                    }
                    Err(SubmitError::NoCredit | SubmitError::Handshake) => {
                        i += 1;
                    }
                    Err(e) => {
                        result.failures += 1;
                        result.failures_detail.push(format!(
                            "chunk {} (lane {}): submit {:?}",
                            chunk, lane, e
                        ));
                        held_back.remove(i);
                    }
                }
            }
        }

        while pending.len() < inflight && next < owned.len() {
            let chunk = owned[next];
            next += 1;
            let id = id_for(chunk);
            let lane = lane_for(&id, lanes as u32) as usize;
            let peer = ports[lane];
            submit_body[..16].copy_from_slice(&id);
            let Some(session) = sessions.get_mut(&peer) else {
                result.failures += 1;
                result.failures_detail.push(format!("missing session for peer {peer}"));
                continue;
            };
            let orig_submit = Instant::now();
            let (submitted, streamed) = if get_only {
                (submit_get(session, &id, size, now_ms()), false)
            } else {
                submit_put(session, &submit_body, now_ms())
            };
            match submitted {
                Ok(rid) => {
                    submitted_any = true;
                    pending.push(Pending {
                        chunk,
                        lane,
                        id,
                        put_rid: rid,
                        get_rid: if get_only { Some(rid) } else { None },
                        phase: if get_only { Phase::Get } else { Phase::Put },
                        submit: orig_submit,
                        get_submit: orig_submit,
                        stream_buf: Vec::new(),
                        put_streamed: streamed,
                        put_retries: 0,
                    });
                }
                Err(SubmitError::NoCredit | SubmitError::Handshake) => {
                    let body = if get_only {
                        Vec::new()
                    } else {
                        submit_body.clone()
                    };
                    held_back.push(HeldBack {
                        chunk,
                        lane,
                        id,
                        body,
                        retry_get: get_only,
                        retries: 0,
                        orig_submit,
                        orig_chunk_submit: orig_submit,
                    });
                    break;
                }
                Err(e) => {
                    result.failures += 1;
                    result.failures_detail.push(format!(
                        "chunk {} (lane {}): submit {:?}",
                        chunk, lane, e
                    ));
                }
            }
        }

        let handled: u64 = sessions.values().map(|s| s.handled()).sum();
        if pending.is_empty() {
            idle_rounds = 0;
            std::thread::sleep(Duration::from_micros(50));
        } else if handled > handled_before || submitted_any {
            idle_rounds = 0;
        } else {
            idle_rounds = idle_rounds.saturating_add(1);
            if idle_rounds < 64 {
                std::hint::spin_loop();
            } else {
                std::thread::sleep(Duration::from_micros(50));
            }
        }
        if start.elapsed() >= WALL_DEADLINE {
            if !held_back.is_empty() {
                result.failures += held_back.len() as u32;
                result.failures_detail.push(format!(
                    "wall deadline exceeded with {} held back",
                    held_back.len()
                ));
                held_back.clear();
            }
            result.failures += pending.len() as u32;
            result.failures_detail.push(format!(
                "wall deadline exceeded with {} pending",
                pending.len()
            ));
            pending.clear();
            break;
        }
    }
    result
}

pub fn fiber_client_worker(
    session: Session<BatchIoUring>,
    owned: Vec<u32>,
    size: usize,
    inflight: usize,
    lane_idx: usize,
) -> WorkerResult {
    let _ = shinkansen::reactor::pin_next_thread();
    use shinkansen::reactor::{Fiber, FiberRpcError, FiberTask, SessionBridge};

    let bridge = SessionBridge::new(session, |a: SocketAddr| a);
    let shared = bridge.shared();
    let handle = bridge.spawn_handle();
    let stats = Arc::new(LaneCell::new(WorkerResult::default()));
    let mut ex = Executor::new();
    ex.spawn(bridge);
    let mut next = 0usize;
    let mut cached_now = now_ms();
    let mut spin_rounds = 0u32;
    let mut idle_rounds: u32 = 0;

    while next < owned.len() || !handle.all_done() {
        let mut submitted_any = false;
        spin_rounds += 1;
        if spin_rounds >= 64 {
            cached_now = now_ms();
            spin_rounds = 0;
        }
        while handle.active() + handle.queued() < inflight && next < owned.len() {
            let chunk = owned[next];
            next += 1;
            submitted_any = true;
            let stats2 = Arc::clone(&stats);
            handle.request(Fiber::new(move |api| {
                let orig_chunk_submit = Instant::now();
                let id = id_for(chunk);
                let mut body = Vec::with_capacity(16 + size);
                body.extend_from_slice(&id);
                body.resize(16 + size, 0xAB);

                let put_t0 = Instant::now();
                let mut put_retries = 0u32;
                let put_ok = loop {
                    let res = if size >= 32768 {
                        match api.call_stream(0x10, body.clone(), REQ_DEADLINE_MS) {
                            Ok(prid) => loop {
                                match api.next_chunk(prid) {
                                    Ok(Some(_)) => continue,
                                    Ok(None) => break Ok(()),
                                    Err(FiberRpcError::Stop(s)) => return Err(s),
                                    Err(FiberRpcError::Server { code, .. }) => break Err(Some(code)),
                                    Err(_) => break Err(None),
                                }
                            },
                            Err(FiberRpcError::Stop(s)) => return Err(s),
                            Err(FiberRpcError::Server { code, .. }) => Err(Some(code)),
                            Err(_) => Err(None),
                        }
                    } else {
                        match api.call(0x10, body.clone(), REQ_DEADLINE_MS) {
                            Ok(r) if r.status == 0 => Ok(()),
                            Ok(r) => Err(Some(r.code)),
                            Err(FiberRpcError::Stop(s)) => return Err(s),
                            Err(_) => Err(None),
                        }
                    };
                    match res {
                        Ok(()) => break true,
                        Err(Some(CODE_OVERLOADED)) if put_retries < FIBER_MAX_REFUSAL_RETRIES => {
                            stats2.with_mut(|s| s.refusals += 1);
                            put_retries += 1;
                            continue;
                        }
                        Err(Some(CODE_OVERLOADED)) => {
                            stats2.with_mut(|s| s.refusals += 1);
                            break false;
                        }
                        Err(_) => {
                            stats2.with_mut(|s| s.failures += 1);
                            break false;
                        }
                    }
                };
                if !put_ok {
                    return Ok(());
                }
                let put_ms = put_t0.elapsed().as_secs_f64() * 1000.0;

                let get_t0 = Instant::now();
                let mut get_retries = 0u32;
                let (got, bad) = loop {
                    let rid = match api.call_stream(0x11, id.to_vec(), REQ_DEADLINE_MS) {
                        Ok(rid) => rid,
                        Err(FiberRpcError::Stop(s)) => return Err(s),
                        Err(FiberRpcError::Server { code: CODE_OVERLOADED, .. })
                            if get_retries < FIBER_MAX_REFUSAL_RETRIES =>
                        {
                            stats2.with_mut(|s| s.refusals += 1);
                            get_retries += 1;
                            continue;
                        }
                        Err(FiberRpcError::Server { code: CODE_OVERLOADED, .. }) => {
                            stats2.with_mut(|s| s.refusals += 1);
                            return Ok(());
                        }
                        Err(_) => {
                            stats2.with_mut(|s| s.failures += 1);
                            return Ok(());
                        }
                    };
                    let mut got = 0usize;
                    let mut bad = false;
                    let mut overloaded = false;
                    loop {
                        match api.next_chunk(rid) {
                            Ok(Some(bytes)) => {
                                if bytes.iter().any(|&b| b != 0xAB) {
                                    bad = true;
                                }
                                got += bytes.len();
                            }
                            Ok(None) => break,
                            Err(FiberRpcError::Stop(s)) => return Err(s),
                            Err(FiberRpcError::Server { code: CODE_OVERLOADED, .. }) => {
                                overloaded = true;
                                break;
                            }
                            Err(_) => {
                                bad = true;
                                break;
                            }
                        }
                    }
                    if overloaded {
                        stats2.with_mut(|s| s.refusals += 1);
                        if get_retries < FIBER_MAX_REFUSAL_RETRIES {
                            get_retries += 1;
                            continue;
                        }
                        return Ok(());
                    }
                    break (got, bad);
                };

                stats2.with_mut(|st| {
                    if !bad && got == size {
                        st.successes += 1;
                        st.put_ms.push(put_ms);
                        st.get_ms.push(get_t0.elapsed().as_secs_f64() * 1000.0);
                        st.latencies
                            .push((lane_idx, orig_chunk_submit.elapsed().as_secs_f64() * 1000.0));
                    } else {
                        st.failures += 1;
                        st.failures_detail
                            .push(format!("chunk {chunk}: got {got} bytes, bad={bad}"));
                    }
                });
                Ok(())
            }));
        }
        for fiber in handle.take_queued() {
            ex.spawn(FiberTask::new(fiber, std::rc::Rc::clone(&shared)));
        }
        let poll = ex.poll(cached_now);
        if poll.any_ready || submitted_any {
            idle_rounds = 0;
        } else {
            idle_rounds = idle_rounds.saturating_add(1);
            if idle_rounds < 64 {
                std::hint::spin_loop();
            } else {
                std::thread::sleep(Duration::from_micros(50));
            }
        }
    }
    stats.with_mut(std::mem::take)
}

struct StacklessDriver {
    session: Session<BatchIoUring>,
    owned: Vec<u32>,
    next: usize,
    size: usize,
    inflight: usize,
    put_only: bool,
    verify: bool,
    chunk_timeout_ms: u64,
    submit_body: Vec<u8>,
    pending: Vec<Pending>,
    held_back: Vec<HeldBack>,
    events_buf: Vec<Event>,
    result: WorkerResult,
    start: Instant,
    out: Arc<LaneCell<WorkerResult>>,
    done: Arc<AtomicBool>,
}

impl PollTask for StacklessDriver {
    fn poll(&mut self, now: u64) -> TaskStatus {
        self.events_buf.clear();
        self.session.poll_into(now, &mut self.events_buf);
        for ev in self.events_buf.drain(..) {
            match ev {
                Event::Completed { request_id, reply } => {
                    handle_completed(
                        &mut self.result,
                        &mut self.pending,
                        &mut self.held_back,
                        &mut self.session,
                        0,
                        self.size,
                        self.put_only,
                        self.verify,
                        request_id,
                        reply,
                    );
                }
                Event::StreamChunk { request_id, reply, .. } => {
                    on_stream_chunk(
                        &mut self.result,
                        &mut self.pending,
                        &mut self.held_back,
                        0,
                        self.size,
                        request_id,
                        reply,
                    );
                }
                Event::StreamCompleted { request_id, .. } => {
                    on_stream_completed(
                        &mut self.result,
                        &mut self.pending,
                        &mut self.held_back,
                        &mut self.session,
                        0,
                        self.size,
                        self.put_only,
                        self.verify,
                        request_id,
                    );
                }
                Event::TimedOut { request_id } => {
                    on_failed(
                        &mut self.result,
                        &mut self.pending,
                        &mut self.held_back,
                        0,
                        self.size,
                        request_id,
                        shinkansen::rpc::dispatch::Reply::err(0, "timed out"),
                    );
                }
                _ => {}
            }
        }

        if self.chunk_timeout_ms > 0 {
            let timeout = Duration::from_millis(self.chunk_timeout_ms);
            let mut i = 0;
            while i < self.pending.len() {
                if self.pending[i].submit.elapsed() > timeout {
                    let p = self.pending.remove(i);
                    self.result.failures += 1;
                    self.result.failures_detail.push(format!(
                        "chunk {} (lane {}): timed out after {} ms",
                        p.chunk, p.lane, self.chunk_timeout_ms
                    ));
                } else {
                    i += 1;
                }
            }
        }

        if self.start.elapsed() >= WALL_DEADLINE {
            if !self.held_back.is_empty() {
                self.result.failures += self.held_back.len() as u32;
                self.result.failures_detail.push(format!(
                    "wall deadline exceeded with {} held back",
                    self.held_back.len()
                ));
                self.held_back.clear();
            }
            self.result.failures += self.pending.len() as u32;
            self.result.failures_detail.push(format!(
                "wall deadline exceeded with {} pending",
                self.pending.len()
            ));
            self.pending.clear();
            self.out.with_mut(|o| *o = std::mem::take(&mut self.result));
            self.done.store(true, Ordering::Relaxed);
            return TaskStatus::Done;
        }

        if self.pending.len() < self.inflight && !self.held_back.is_empty() {
            let mut i = 0;
            let mut attempts = 0;
            while i < self.held_back.len() && self.pending.len() < self.inflight && attempts < 256 {
                attempts += 1;
                let (chunk, lane, id, retry_get, retries, orig_submit, orig_chunk_submit) = {
                    let h = &self.held_back[i];
                    (
                        h.chunk,
                        h.lane,
                        h.id,
                        h.retry_get,
                        h.retries,
                        h.orig_submit,
                        h.orig_chunk_submit,
                    )
                };
                let (submitted, streamed) = if retry_get {
                    (submit_get(&mut self.session, &id, self.size, now), false)
                } else {
                    submit_put(&mut self.session, &self.held_back[i].body, now)
                };
                match submitted {
                    Ok(rid) => {
                        self.pending.push(Pending {
                            chunk,
                            lane,
                            id,
                            put_rid: rid,
                            get_rid: if retry_get { Some(rid) } else { None },
                            phase: if retry_get { Phase::Get } else { Phase::Put },
                            submit: orig_chunk_submit,
                            get_submit: if retry_get {
                                orig_submit
                            } else {
                                orig_chunk_submit
                            },
                            stream_buf: Vec::new(),
                            put_streamed: streamed,
                            put_retries: retries,
                        });
                        self.held_back.remove(i);
                    }
                    Err(SubmitError::NoCredit | SubmitError::Handshake) => {
                        i += 1;
                    }
                    Err(e) => {
                        self.result.failures += 1;
                        self.result.failures_detail.push(format!(
                            "chunk {} (lane {}): submit {:?}",
                            chunk, lane, e
                        ));
                        self.held_back.remove(i);
                    }
                }
            }
        }

        while self.pending.len() < self.inflight && self.next < self.owned.len() {
            let chunk = self.owned[self.next];
            self.next += 1;
            let id = id_for(chunk);
            let lane = lane_for(&id, 1) as usize;
            self.submit_body[..16].copy_from_slice(&id);
            let orig_submit = Instant::now();
            let (submitted, streamed) = submit_put(&mut self.session, &self.submit_body, now);
            match submitted {
                Ok(rid) => {
                    self.pending.push(Pending {
                        chunk,
                        lane,
                        id,
                        put_rid: rid,
                        get_rid: None,
                        phase: Phase::Put,
                        submit: orig_submit,
                        get_submit: orig_submit,
                        stream_buf: Vec::new(),
                        put_streamed: streamed,
                        put_retries: 0,
                    });
                }
                Err(SubmitError::NoCredit | SubmitError::Handshake) => {
                    self.held_back.push(HeldBack {
                        chunk,
                        lane,
                        id,
                        body: self.submit_body.clone(),
                        retry_get: false,
                        retries: 0,
                        orig_submit,
                        orig_chunk_submit: orig_submit,
                    });
                    break;
                }
                Err(e) => {
                    self.result.failures += 1;
                    self.result.failures_detail.push(format!(
                        "chunk {} (lane {}): submit {:?}",
                        chunk, lane, e
                    ));
                }
            }
        }

        if self.next >= self.owned.len() && self.pending.is_empty() && self.held_back.is_empty() {
            self.out.with_mut(|o| *o = std::mem::take(&mut self.result));
            self.done.store(true, Ordering::Relaxed);
            TaskStatus::Done
        } else {
            TaskStatus::Ready
        }
    }
}

pub fn stackless_client_worker(
    session: Session<BatchIoUring>,
    owned: Vec<u32>,
    size: usize,
    inflight: usize,
    put_only: bool,
    verify: bool,
    chunk_timeout_ms: u64,
) -> WorkerResult {
    let _ = shinkansen::reactor::pin_next_thread();
    let done = Arc::new(AtomicBool::new(false));
    let out = Arc::new(LaneCell::new(WorkerResult::default()));
    let driver = StacklessDriver {
        session,
        owned,
        next: 0,
        size,
        inflight,
        put_only,
        verify,
        chunk_timeout_ms,
        submit_body: vec![0xABu8; 16 + size],
        pending: Vec::new(),
        held_back: Vec::new(),
        events_buf: Vec::new(),
        result: WorkerResult::default(),
        start: Instant::now(),
        out: Arc::clone(&out),
        done: Arc::clone(&done),
    };
    let mut ex = Executor::new();
    ex.spawn(driver);
    let mut cached_now = now_ms();
    let mut spin_rounds = 0u32;
    let mut idle_rounds: u32 = 0;
    while !done.load(Ordering::Relaxed) {
        spin_rounds += 1;
        if spin_rounds >= 64 {
            cached_now = now_ms();
            spin_rounds = 0;
        }
        let poll = ex.poll(cached_now);
        if poll.any_ready {
            idle_rounds = 0;
        } else {
            idle_rounds = idle_rounds.saturating_add(1);
            if idle_rounds < 64 {
                std::hint::spin_loop();
            } else {
                std::thread::sleep(Duration::from_micros(50));
            }
        }
    }
    out.with_mut(std::mem::take)
}
