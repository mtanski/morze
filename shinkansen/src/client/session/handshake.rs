use super::{Direction, Session, UNIT_BYTES};
use super::link::LinkParams;
use crate::bearer::Bearer;
use crate::rpc::codec::{decode_body, FRAME_SIZE_MAX, FRAME_SIZE_MIN};
use crate::rpc::dispatch::{Event, HandshakeReason};
use crate::rpc::frame::{Frame, FRAME_TYPE_HELLO, FRAME_TYPE_HELLO_ACK};
use crate::rpc::header::VER;

/// Constant-time byte-slice equality for handshake token verification.
/// Does not short-circuit on length inequality.
fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    let mut diff: usize = a.len() ^ b.len();
    let n = a.len().max(b.len());
    for i in 0..n {
        let x = a.get(i).copied().unwrap_or(0);
        let y = b.get(i).copied().unwrap_or(0);
        diff |= std::hint::black_box((x ^ y) as usize);
    }
    std::hint::black_box(diff) == 0
}

/// A fresh HELLO nonce: splitmix64 over (wall-clock nanos, a
/// process counter, the destination's peer key). Fresh across
/// restarts (the clock term) so a restarted client never replays
/// a nonce the server cache still maps to its old session --
/// that would resurrect seq 0 against the retained window. No
/// secrecy is claimed (authentication is a later item,
/// design.md); uniqueness is the whole job.
pub(super) fn fresh_hello_nonce(peer_key: u64) -> u64 {
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let mut z = nanos ^ n.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ peer_key;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// A fresh per-boot server `next_session_id` seed matching `lane_id` modulo
/// `stride` (for `SO_REUSEPORT` cBPF lane steering) and guaranteed non-zero.
/// Randomizing the starting session id per server incarnation prevents a
/// restarted server from re-assigning `session_id = 1` and colliding in its
/// dedup table with stale pre-restart datagrams from a client sharing one
/// multiplexed UDP socket (`MuxBearer`).
pub(super) fn fresh_server_session_seed(lane_id: usize, stride: u32) -> u32 {
    let stride = stride.max(1);
    let lane_offset = (lane_id as u32) % stride;
    let mix = ((std::process::id() as u64) << 32) ^ (lane_id as u64);
    let seed = fresh_hello_nonce(mix) as u32;
    let max_k = (u32::MAX / stride).max(2);
    let k = (seed % (max_k - 1)).saturating_add(1);
    let id = k.wrapping_mul(stride).wrapping_add(lane_offset);
    if id == 0 {
        stride.wrapping_add(lane_offset).max(1)
    } else {
        id
    }
}

/// HELLO resend interval on the poll clock (protocol.md, section
/// 5): a client that has heard nothing re-offers its nonce this
/// often until HELLO_ACK lands.
pub(crate) const HELLO_RETRY_MS: u64 = 100;

/// Bound on the server HELLO allocation cache (`hello_cache`):
/// past it the cache clears wholesale (see `hello_cache`).
pub(crate) const HELLO_CACHE_CAP: usize = 65536;

/// Client handshake state (protocol.md, section 5): the session
/// id is server-assigned at HELLO_ACK; until then submits are
/// refused with `SubmitError::Handshake` and nothing is minted.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum HandshakeState {
    /// No HELLO sent yet (fresh client, or seq wrapped and a
    /// re-HELLO is due): the next poll opens a handshake.
    #[default]
    Unassigned,
    /// HELLO sent, awaiting HELLO_ACK; resent every
    /// `HELLO_RETRY_MS` with the same nonce (the server's
    /// (peer, nonce) cache makes the allocation idempotent).
    HelloSent,
    /// HELLO_ACK received: `id` is the assigned session.
    Established,
    /// Terminal: the peer answered with a wire version this build
    /// does not speak (a v1 peer against wire v2, REVIEW.md R1 step
    /// 2). `Event::HandshakeFailed { VersionMismatch }` was emitted
    /// once; no further HELLO leaves and later datagrams of the dead
    /// handshake count as malformed. Only a re-constructed session
    /// leaves this state.
    VersionMismatch,
}

impl<B: Bearer> Session<B> {
    /// Client-side handshake pump (protocol.md, section 5): opens
    /// a handshake on first poll and re-offers the same nonce
    /// every `HELLO_RETRY_MS` until HELLO_ACK lands. Called from
    /// `poll_inner`; servers return immediately.
    pub(super) fn drive_hello(&mut self, now_ms: u64) {
        if self.direction != Direction::Client
            || !matches!(
                self.handshake,
                HandshakeState::Unassigned | HandshakeState::HelloSent
            )
        {
            // Established: nothing to do. VersionMismatch: terminal
            // (REVIEW.md R1 step 2) -- the peer speaks another wire
            // version and the handshake will never complete; sending
            // HELLOs at it would loop forever.
            return;
        }
        let Some(destination) = self.destination.clone() else {
            return;
        };
        if self.handshake == HandshakeState::Unassigned {
            let pk = self.peer_key_cached(&destination);
            self.hello_nonce = fresh_hello_nonce(pk);
            self.handshake = HandshakeState::HelloSent;
            self.next_hello_ms = 0;
        }
        if now_ms >= self.next_hello_ms {
            self.send_control(
                &Frame::Hello {
                    nonce: self.hello_nonce,
                    versions: 1u16 << VER,
                    features: 0,
                    max_message: UNIT_BYTES as u32,
                    // The preferred frame size (wire v2, REVIEW.md
                    // R1 step 2): the path-MTU-derived frame bytes,
                    // not the raw bearer packet cap. The server
                    // answers with the min of the two offers.
                    frame_size: self.frame_bytes() as u32,
                    time: now_ms,
                    auth_token: self.auth_token.clone().unwrap_or_default(),
                },
                FRAME_TYPE_HELLO,
                &destination,
            );
            self.next_hello_ms = now_ms.saturating_add(HELLO_RETRY_MS);
            self.hello_sent_us = self.stamp_us(now_ms);
        }
    }

    /// Client-side: HELLO_ACK assigns the session (protocol.md,
    /// section 5). Only the outstanding attempt consumes it: a
    /// duplicate or stray ACK once established (or before any
    /// HELLO) is ignored, never a re-assignment. The codec has
    /// already rejected a wrong version byte and an out-of-range
    /// frame_size as malformed. The ACK's `frame_size` must also be
    /// no larger than what this client asked (the negotiation is the
    /// min of the two offers, REVIEW.md R1 step 2): a bigger value
    /// is a malformed ACK -- counted, no state change, the handshake
    /// keeps retrying.
    pub(super) fn handle_hello_ack(&mut self, body: &[u8], now_ms: u64) {
        let Some((frame, _)) = decode_body(FRAME_TYPE_HELLO_ACK, body) else {
            self.malformed += 1;
            return;
        };
        let Frame::HelloAck { session_id, frame_size, .. } = frame else {
            return;
        };
        if self.handshake != HandshakeState::HelloSent {
            return;
        }
        let assigned = session_id as u32;
        if assigned == 0 {
            // 0 is the unassigned sentinel; a conforming server
            // never assigns it. Treat as garbage, keep retrying.
            self.malformed += 1;
            return;
        }
        // The negotiation rule (REVIEW.md R1 step 2): the ACK names
        // the min of the two offers, so it must stay within the wire
        // bounds AND no larger than this client's own offer. While
        // HelloSent the negotiated value is unset, so `frame_bytes()`
        // is exactly what the HELLO carried. Anything else is a
        // malformed ACK: count it, change no state, keep retrying.
        let asked = self.frame_bytes();
        if !(FRAME_SIZE_MIN..=FRAME_SIZE_MAX).contains(&frame_size)
            || frame_size as usize > asked
        {
            self.malformed += 1;
            return;
        }
        self.id = assigned;
        self.flow.id = assigned as u64;
        self.seq_counter = 0;
        self.link = LinkParams::negotiated(self.link.path_mtu(), frame_size as usize);
        self.handshake = HandshakeState::Established;
        // Seed the RTT estimator from the handshake round trip so
        // the first RPCs already pace by measured delay instead of
        // the pre-seed PTO floor. The sample is measured from the
        // most recent HELLO send (`next_hello_ms - HELLO_RETRY_MS`);
        // an ACK for an earlier duplicate overestimates it -- the
        // safe direction.
        // us sample with a wired us clock (drive_hello stamps
        // hello_sent_us); else the ms elapsed x1000.
        let sample_us = if let Some(clock) = self.clock_us {
            (self.hello_sent_us > 0 && clock() > self.hello_sent_us)
                .then(|| clock() - self.hello_sent_us)
        } else {
            let hello_sent = self.next_hello_ms.saturating_sub(HELLO_RETRY_MS);
            (hello_sent > 0 && now_ms > hello_sent).then(|| (now_ms - hello_sent) * 1000)
        };
        if let Some(sample_us) = sample_us {
            self.rtt.update(sample_us);
            self.flow
                .swift_measure(self.rtt.min_rtt_us(), self.rtt.srtt_us());
        }
    }

    /// Server-side: HELLO allocates a session id (protocol.md,
    /// section 5; sequential-ids.md). The (peer, nonce) cache
    /// makes retransmits idempotent: the same nonce re-ACKs the
    /// same id. A HELLO without our wire version in its mask is
    /// hard-rejected -- dropped as malformed, nothing allocated,
    /// no reply and no negotiation fallback. (A mask of 0 never
    /// reaches here: the codec rejects it as malformed first. A
    /// HELLO carrying a v1 header never reaches here either: the
    /// header decode fails and `note_version_mismatch` fails the
    /// peer's handshake report once.)
    pub(super) fn handle_hello(&mut self, body: &[u8], source: B::Peer, now_ms: u64) {
        let Some((frame, _)) = decode_body(FRAME_TYPE_HELLO, body) else {
            self.malformed += 1;
            return;
        };
        let Frame::Hello { nonce, versions, frame_size, auth_token, .. } = frame else {
            return;
        };
        if versions & (1u16 << VER) == 0 {
            self.malformed += 1;
            return;
        }
        if let Some(ref expected) = self.auth_token {
            if !expected.is_empty() && !ct_eq(&auth_token, expected) {
                self.hello_auth_rejected += 1;
                return;
            }
        }
        // Negotiate the frame size (REVIEW.md R1 step 2, decision
        // D1): the min of the client's HELLO offer and this server's
        // own frame size. The codec bounds the offer to
        // FRAME_SIZE_MIN..=FRAME_SIZE_MAX and this session's own is
        // capped by FRAME_BYTES_MAX, so the min stays in bounds.
        // From this datagram on, this peer's replies and repair
        // bitmaps are cut at the negotiated size (`link_for`).
        let negotiated = (frame_size as usize).min(self.frame_bytes());
        let pk = self.peer_key_cached(&source);
        let key = (pk, nonce);
        let id = match self.hello_cache.get(&key) {
            Some(&id) => id,
            None => {
                if self.hello_cache.len() >= HELLO_CACHE_CAP {
                    self.hello_cache.clear();
                }
                let id = self.next_session_id;
                let stride = self.lane_stride.max(1);
                self.next_session_id = self.next_session_id.wrapping_add(stride);
                if self.next_session_id == 0 {
                    self.next_session_id = stride;
                }
                self.hello_cache.insert(key, id);
                id
            }
        };
        if let Some(st) = self.peers.get_mut(&source) {
            st.session = id;
            st.frame_bytes = negotiated;
        } else {
            // No admission entry yet (a HELLO handed straight to
            // `handle_datagram` in tests): make one so the
            // negotiated size is not lost.
            let st = self.peers.entry(source.clone()).or_default();
            st.session = id;
            st.frame_bytes = negotiated;
        }
        // Stateless-reset token: derived, never validated by any
        // caller yet (no STATELESS_RESET sender exists). Stable
        // per (peer, nonce, id) so a re-ACK repeats it.
        let reset_token = ((pk as u128) << 64)
            | ((nonce as u128) << 32)
            | (id as u128)
            | ((nonce.wrapping_mul(0x9E37_79B9_7F4A_7C15) as u128) << 96);
        self.send_control_as(
            &Frame::HelloAck {
                session_id: id as u64,
                version: VER,
                features: 0,
                initial_packet_number: self.flow.next_packet_value(),
                time: now_ms,
                reset_token,
                frame_size: negotiated as u32,
            },
            FRAME_TYPE_HELLO_ACK,
            &source,
            id as u64,
        );
    }

    /// A peer on another wire version (magic + CRC valid, version
    /// byte different from ours; a v1 peer against wire v2, REVIEW.md
    /// R1 step 2): the handshake can never complete, so it must not
    /// retry. Report `Event::HandshakeFailed { VersionMismatch }`
    /// exactly once -- the client parks its handshake in the terminal
    /// `HandshakeState::VersionMismatch` (no further HELLO leaves),
    /// the server latches the report per peer. Later datagrams of
    /// the dead handshake count as malformed, never as new failures.
    pub(super) fn note_version_mismatch(&mut self, source: &B::Peer, events: &mut Vec<Event>) {
        match self.direction {
            Direction::Client => {
                if self.handshake == HandshakeState::HelloSent {
                    self.handshake = HandshakeState::VersionMismatch;
                    events.push(Event::HandshakeFailed {
                        reason: HandshakeReason::VersionMismatch,
                    });
                    return;
                }
                // A mismatch datagram outside the live attempt (a
                // stray, or a repeat against the dead handshake) is
                // just garbage to count.
                self.malformed += 1;
            }
            Direction::Server => {
                if !self.peers.contains_key(source)
                    && self.peers.len() >= self.limits.max_tracked_peers
                {
                    return;
                }
                let st = self.peers.entry(source.clone()).or_default();
                if st.version_mismatch_reported {
                    self.malformed += 1;
                    return;
                }
                st.version_mismatch_reported = true;
                events.push(Event::HandshakeFailed {
                    reason: HandshakeReason::VersionMismatch,
                });
            }
        }
    }
}
