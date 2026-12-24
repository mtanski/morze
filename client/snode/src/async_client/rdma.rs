//! Non-blocking RDMA QP handshake and direct-MR operations for [`AsyncSnodeClient`].

use std::net::SocketAddr;

use bytes::Bytes;
use cnode::map::{ChunkId, PoolId, ProtectionSpec};
use morze_rdma::wire::{OP_POOL_GET_RANGE_RDMA, OP_POOL_GET_RDMA, OP_RDMA_DISCONNECT};
use morze_rdma::MrSlot;
use shinkansen::bearer::Bearer;

use super::rdma_stripe::RdmaStripedGetState;
use super::{
    AsyncSnodeClient, AsyncSnodeCompletion, AsyncSnodeOpId, AsyncSnodeOutcome, OpKind, OpSlot,
    OpState, SlotState,
};
use crate::rdma::{
    decode_rdma_get_reply, validate_vec_max_len, write_key_desc_payload,
    write_offset_desc_payload, RdmaClientConfig, RdmaClientState, RdmaHostMode, RemoteMrSlice,
    CODE_BUFFER_TOO_SMALL, RDMA_KEY_DESC_PAYLOAD_LEN, RDMA_OFFSET_DESC_PAYLOAD_LEN,
};
use crate::{full_replica_count, read_quorum, SessionKey, SnodeClientError};

const RDMA_DISCONNECT_TIMEOUT_MS: u64 = 100;

pub(crate) enum RdmaGetPhase {
    /// Phase 1 of quorum read (`r_quorum > 1`): lightweight `OP_POOL_STAT`
    /// metadata probe over Shinkansen (zero `MrPool` slots, zero RDMA QPs).
    Probe,
    /// Sequential direct read into caller's `dst` MR slice (used for both `r_quorum == 1`
    /// and Phase 2 of quorum reads after selecting the winning version).
    Fetch {
        winner_ver: (u64, u32, u64),
        candidates: Vec<SessionKey>,
        next_idx: usize,
        fatal_rpc_error: Option<(u16, String)>,
    },
}

pub(crate) struct HostMrLease {
    pub(crate) slot: MrSlot,
    pub(crate) budget_ops: usize,
    pub(crate) budget_bytes: usize,
}

pub(crate) enum RdmaOpKind {
    Get {
        offset: Option<u64>,
        dst: RemoteMrSlice,
        phase: RdmaGetPhase,
        host_lease: Option<HostMrLease>,
    },
    StripedGet(RdmaStripedGetState),
}

/// Per-operation metadata for in-flight RDMA ops, stored separately from
/// `OpState` so non-RDMA UDP ops incur zero memory overhead.
pub(crate) struct RdmaOpState {
    pub(crate) pool_id: PoolId,
    pub(crate) chunk_id: ChunkId,
    pub(crate) kind: RdmaOpKind,
    /// Successful `OP_POOL_STAT` probe replies: `(peer, (ver_epoch, ver_seq), chunk_len)`.
    pub(crate) probe_replies: Vec<(SessionKey, (u64, u32), u64)>,
    /// Fatal `CODE_BUFFER_TOO_SMALL` observed during `Probe`.
    pub(crate) probe_fatal_error: Option<(u16, String)>,
    /// Decoded byte count from the winning `Fetch` reply.
    pub(crate) got_bytes: Option<usize>,
    /// Decoded version `(ver_epoch, ver_seq)` from the winning `Fetch` reply.
    pub(crate) got_ver: Option<(u64, u32)>,
    /// Record `got_ver` into `rdma_vec_versions` on completion when `true`.
    pub(crate) track_ver: bool,
}

impl RdmaOpState {
    pub(crate) fn encode_stat_payload(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(20);
        buf.extend_from_slice(&self.pool_id.to_le_bytes());
        buf.extend_from_slice(&self.chunk_id.to_le_bytes());
        buf
    }

    pub(crate) fn encode_slot_payload(
        &self,
        slot_key: usize,
        qp_id: u32,
    ) -> Result<Vec<u8>, SnodeClientError> {
        match &self.kind {
            RdmaOpKind::Get { offset, dst, .. } => {
                let desc = dst.to_desc(qp_id)?;
                match offset {
                    Some(off) => {
                        let mut buf = Vec::with_capacity(RDMA_OFFSET_DESC_PAYLOAD_LEN);
                        write_offset_desc_payload(
                            &mut buf,
                            self.pool_id,
                            self.chunk_id,
                            *off,
                            &desc,
                        );
                        Ok(buf)
                    }
                    None => {
                        let mut buf = Vec::with_capacity(RDMA_KEY_DESC_PAYLOAD_LEN);
                        write_key_desc_payload(&mut buf, self.pool_id, self.chunk_id, &desc);
                        Ok(buf)
                    }
                }
            }
            RdmaOpKind::StripedGet(state) => {
                state.encode_slot_payload(self.pool_id, self.chunk_id, slot_key, qp_id)
            }
        }
    }
}

impl<B: Bearer<Peer = SocketAddr>> AsyncSnodeClient<B> {
    /// Attach an [`RdmaClientConfig`] using builder style.
    pub fn with_rdma(mut self, cfg: RdmaClientConfig) -> Self {
        self.enable_rdma(cfg);
        self
    }

    /// Enable or replace the client's [`RdmaClientConfig`].
    ///
    /// Attempts to open the verbs device and pre-register the host `MrPool`
    /// immediately; if opening fails, `rdma_state` remains `None` and the
    /// first RDMA submission will surface the open error.
    pub fn enable_rdma(&mut self, cfg: RdmaClientConfig) {
        self.rdma_state = RdmaClientState::open(cfg.clone()).ok();
        self.rdma_config = Some(cfg);
    }

    /// Disconnect all cached QPs, release any leased host MR slots, and disable
    /// RDMA on this client.
    pub fn disable_rdma(&mut self) {
        self.release_all_rdma_host_leases();
        self.disconnect_rdma();
        self.rdma_state = None;
        self.rdma_config = None;
    }

    /// Return `true` when RDMA is configured in [`RdmaHostMode::Auto`] mode,
    /// `payload_len` meets or exceeds `threshold_bytes`, the
    /// `max_outstanding_ops`/`max_outstanding_bytes` guardrails allow a read of
    /// `payload_len` bytes, and at least one device in the cached `ClusterMap`
    /// advertises `RdmaCaps`.
    pub fn should_use_rdma(&self, payload_len: usize) -> bool {
        let Some(cfg) = self.rdma_config.as_ref() else {
            return false;
        };
        if cfg.host_mode != RdmaHostMode::Auto || payload_len < cfg.threshold_bytes {
            return false;
        }
        if self.rdma_capable_addrs.is_empty() {
            return false;
        }
        let (cur_ops, cur_bytes) = match self.rdma_state.as_ref() {
            Some(s) => (s.outstanding_ops(), s.outstanding_bytes()),
            None => (0, 0),
        };
        cur_ops < cfg.max_outstanding_ops
            && cur_bytes.saturating_add(payload_len) <= cfg.max_outstanding_bytes
    }

    /// Like [`Self::should_use_rdma`], also requiring that `target` advertises
    /// `RdmaCaps` in the cached `ClusterMap`.
    pub fn should_use_rdma_for_target(&self, target: SessionKey, payload_len: usize) -> bool {
        self.should_use_rdma(payload_len) && self.target_supports_rdma(target)
    }

    pub(crate) fn release_host_lease(&mut self, lease: HostMrLease) {
        if let Some(state) = self.rdma_state.as_mut() {
            if let Some(pool) = state.mr_pool_mut() {
                let _ = pool.release(lease.slot);
            }
            state.release_host_budget(lease.budget_ops, lease.budget_bytes);
        }
    }

    pub(crate) fn release_all_rdma_host_leases(&mut self) {
        let leases: Vec<HostMrLease> = self
            .rdma_ops
            .values_mut()
            .filter_map(|op| match &mut op.kind {
                RdmaOpKind::Get { host_lease, .. } => host_lease.take(),
                RdmaOpKind::StripedGet(_) => None,
            })
            .collect();
        for lease in leases {
            self.release_host_lease(lease);
        }
    }

    /// Return the configured [`RdmaClientConfig`], if RDMA is enabled.
    pub fn rdma_config(&self) -> Option<&RdmaClientConfig> {
        self.rdma_config.as_ref()
    }

    /// Return a shared reference to the live [`RdmaClientState`], if opened.
    pub fn rdma_state(&self) -> Option<&RdmaClientState> {
        self.rdma_state.as_ref()
    }

    /// Return a mutable reference to the live [`RdmaClientState`], if opened.
    pub fn rdma_state_mut(&mut self) -> Option<&mut RdmaClientState> {
        self.rdma_state.as_mut()
    }

    /// Best-effort cleanup of cached RDMA queue pairs.
    ///
    /// Submits `OP_RDMA_DISCONNECT` over already-connected peer sessions
    /// (non-blocking, without opening new sessions), destroys any unfinalized
    /// local QPs awaiting `OP_RDMA_CONNECT`, and evicts all cached QPs.
    pub fn disconnect_rdma(&mut self) {
        for peer in self.peers.values_mut() {
            if let Some(inflight) = peer.rdma_connect_inflight.take() {
                if let Some(state) = self.rdma_state.as_mut() {
                    state.destroy_local_qp(inflight.local_qp);
                }
            }
            peer.rdma_pending.clear();
        }

        let Some(qps) = self.rdma_state.as_ref().map(RdmaClientState::cached_qps) else {
            return;
        };
        let epoch = self.map.map_epoch;
        let now_ms = morze_client_core::now_ms();
        let mut events = std::mem::take(&mut self.events_scratch);
        for (target, qp_id) in qps {
            if let Some(peer) = self.peers.get_mut(&target) {
                peer.session.set_auth_token(self.auth_token.clone());
                let payload = qp_id.to_le_bytes();
                if peer
                    .session
                    .submit_small(
                        OP_RDMA_DISCONNECT,
                        0,
                        epoch,
                        &payload,
                        RDMA_DISCONNECT_TIMEOUT_MS,
                        now_ms,
                        true,
                    )
                    .is_ok()
                {
                    events.clear();
                    peer.session.poll_into(now_ms, &mut events);
                }
            }
            if let Some(state) = self.rdma_state.as_mut() {
                state.evict_qp(&target);
            }
        }
        self.events_scratch = events;
    }

    /// Submit a non-blocking versioned `OP_POOL_GET_RDMA` into `dst`.
    ///
    /// Supports `ProtectionSpec::Replicate` (single-phase for `r_quorum == 1`,
    /// two-phase `OP_POOL_STAT` probe + direct fetch for `r_quorum > 1`) as
    /// well as `ProtectionSpec::Ec` and `ProtectionSpec::UniformLrc` (async
    /// `MZEC` header probe + `OP_POOL_GET_SHARD_RDMA` scatter-gather fetch).
    pub fn submit_get_into_mr(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        dst: RemoteMrSlice,
        protection: &ProtectionSpec,
    ) -> Result<AsyncSnodeOpId, SnodeClientError> {
        self.submit_get_into_mr_at(
            pool_id,
            chunk_id,
            dst,
            protection,
            morze_client_core::now_ms(),
        )
    }

    pub(crate) fn submit_get_into_mr_at(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        dst: RemoteMrSlice,
        protection: &ProtectionSpec,
        now_ms: u64,
    ) -> Result<AsyncSnodeOpId, SnodeClientError> {
        self.submit_get_mr_at(pool_id, chunk_id, None, dst, protection, now_ms)
    }

    /// Submit a non-blocking versioned `OP_POOL_GET_RANGE_RDMA` into `dst`.
    ///
    /// Supports `ProtectionSpec::Replicate`, `ProtectionSpec::Ec`, and
    /// `ProtectionSpec::UniformLrc`.
    pub fn submit_get_range_into_mr(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        dst: RemoteMrSlice,
        protection: &ProtectionSpec,
    ) -> Result<AsyncSnodeOpId, SnodeClientError> {
        self.submit_get_range_into_mr_at(
            pool_id,
            chunk_id,
            offset,
            dst,
            protection,
            morze_client_core::now_ms(),
        )
    }

    pub(crate) fn submit_get_range_into_mr_at(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        dst: RemoteMrSlice,
        protection: &ProtectionSpec,
        now_ms: u64,
    ) -> Result<AsyncSnodeOpId, SnodeClientError> {
        self.submit_get_mr_at(pool_id, chunk_id, Some(offset), dst, protection, now_ms)
    }

    /// Submit a non-blocking host-RAM replicated RDMA read that acquires
    /// `max_outstanding_ops`/`max_outstanding_bytes` budget, leases a slot from
    /// the client's `MrPool`, and completes with `AsyncSnodeOutcome::GetOk { data }`
    /// (releasing the slot and budget automatically on completion or failure).
    pub fn submit_get_replicated_rdma_vec(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: Option<u64>,
        max_len: usize,
        protection: &ProtectionSpec,
    ) -> Result<AsyncSnodeOpId, SnodeClientError> {
        self.submit_get_replicated_rdma_vec_at(
            pool_id,
            chunk_id,
            offset,
            max_len,
            protection,
            morze_client_core::now_ms(),
            false,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn submit_get_replicated_rdma_vec_at(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: Option<u64>,
        max_len: usize,
        protection: &ProtectionSpec,
        now_ms: u64,
        track_ver: bool,
    ) -> Result<AsyncSnodeOpId, SnodeClientError> {
        if !matches!(protection, ProtectionSpec::Replicate { .. }) {
            return Err(SnodeClientError::RdmaFallbackRequired(
                "get_replicated_rdma_vec only supports ProtectionSpec::Replicate".to_string(),
            ));
        }
        self.ensure_rdma_state()?;
        let budget_ops = read_quorum(protection).max(1);
        let acquired = self
            .rdma_state
            .as_mut()
            .is_some_and(|s| s.try_acquire_host_budget(budget_ops, max_len));
        if !acquired {
            return Err(SnodeClientError::RdmaFallbackRequired(
                "RDMA host-RAM budget exhausted or disabled".to_string(),
            ));
        }
        let slot = match self
            .rdma_state
            .as_mut()
            .and_then(RdmaClientState::mr_pool_mut)
            .and_then(|pool| pool.lease().ok())
        {
            Some(s) => s,
            None => {
                if let Some(s) = self.rdma_state.as_mut() {
                    s.release_host_budget(budget_ops, max_len);
                }
                return Err(SnodeClientError::RdmaFallbackRequired(
                    "MR pool exhausted for RDMA GET".to_string(),
                ));
            }
        };
        if let Err(err) = validate_vec_max_len(max_len, slot.len()) {
            self.release_host_lease(HostMrLease {
                slot,
                budget_ops,
                budget_bytes: max_len,
            });
            return Err(err);
        }
        let dst = RemoteMrSlice {
            addr: slot.info.addr,
            len: max_len,
            rkey: slot.info.rkey,
        };
        let lease = HostMrLease {
            slot,
            budget_ops,
            budget_bytes: max_len,
        };
        self.submit_replicated_get_mr_inner(
            pool_id,
            chunk_id,
            offset,
            dst,
            protection,
            now_ms,
            Some(lease),
            track_ver,
        )
    }

    /// Blocking wrapper around [`Self::submit_get_replicated_rdma_vec_at`]
    /// returning `((ver_epoch, ver_seq), data)`.
    pub fn get_replicated_rdma_vec(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: Option<u64>,
        max_len: usize,
        protection: &ProtectionSpec,
    ) -> Result<((u64, u32), Vec<u8>), SnodeClientError> {
        let op_id = self.submit_get_replicated_rdma_vec_at(
            pool_id,
            chunk_id,
            offset,
            max_len,
            protection,
            morze_client_core::now_ms(),
            true,
        )?;
        let outcome = self.poll_op_blocking(op_id);
        let ver = self.rdma_vec_versions.remove(&op_id).unwrap_or((0, 0));
        match outcome {
            AsyncSnodeOutcome::GetOk { data } => Ok((ver, data)),
            AsyncSnodeOutcome::Error(err) => Err(err),
            _ => Err(SnodeClientError::UnexpectedReply("expected GetOk")),
        }
    }

    fn submit_get_mr_at(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: Option<u64>,
        dst: RemoteMrSlice,
        protection: &ProtectionSpec,
        now_ms: u64,
    ) -> Result<AsyncSnodeOpId, SnodeClientError> {
        if !matches!(protection, ProtectionSpec::Replicate { .. }) {
            return self.submit_striped_get_into_mr_at(
                pool_id, chunk_id, offset, dst, protection, None, now_ms,
            );
        }
        self.ensure_rdma_state()?;
        self.submit_replicated_get_mr_inner(
            pool_id, chunk_id, offset, dst, protection, now_ms, None, false,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn submit_replicated_get_mr_inner(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: Option<u64>,
        dst: RemoteMrSlice,
        protection: &ProtectionSpec,
        now_ms: u64,
        host_lease: Option<HostMrLease>,
        track_ver: bool,
    ) -> Result<AsyncSnodeOpId, SnodeClientError> {
        if let Err(e) = dst.to_desc(0) {
            if let Some(lease) = host_lease {
                self.release_host_lease(lease);
            }
            return Err(e);
        }
        let need = read_quorum(protection);
        let full_n = full_replica_count(protection);
        let op_code = match offset {
            Some(_) => OP_POOL_GET_RANGE_RDMA,
            None => OP_POOL_GET_RDMA,
        };
        let cache_idx = match self.resolve_cached_targets(pool_id, chunk_id, protection, need) {
            Ok(idx) => idx,
            Err(e) => {
                if let Some(lease) = host_lease {
                    self.release_host_lease(lease);
                }
                return Err(e);
            }
        };
        let target_count = self.placement_cache[cache_idx].1.len().min(full_n);
        let targets: Vec<SessionKey> = self.placement_cache[cache_idx].1[..target_count].to_vec();

        if need <= 1 {
            let op_id = self.alloc_op_id();
            let rdma_op = RdmaOpState {
                pool_id,
                chunk_id,
                kind: RdmaOpKind::Get {
                    offset,
                    dst,
                    phase: RdmaGetPhase::Fetch {
                        winner_ver: (0, 0, 0),
                        candidates: targets,
                        next_idx: 0,
                        fatal_rpc_error: None,
                    },
                    host_lease,
                },
                probe_replies: Vec::new(),
                probe_fatal_error: None,
                got_bytes: None,
                got_ver: None,
                track_ver,
            };
            self.ops.insert(
                op_id,
                OpState {
                    kind: OpKind::GetMr { max_len: dst.len },
                    op_code,
                    chunk_id,
                    epoch: self.map.map_epoch,
                    need: 1,
                    full_n,
                    target_count,
                    deadline_ms: now_ms.saturating_add(self.timeout_ms),
                    shared_payload: Vec::new(),
                    slots: Vec::new(),
                    acked: 0,
                    remaining: 0,
                    max_len: 0,
                    degraded: target_count < full_n,
                    last_error: String::new(),
                    last_status_code: None,
                    priority_rpc_error: None,
                    not_found_error: None,
                    saw_stale: false,
                    versioned_reads: Vec::new(),
                    stripe: None,
                },
            );
            self.rdma_ops.insert(op_id, rdma_op);
            let mut out = Vec::new();
            self.advance_rdma_get_op(op_id, now_ms, &mut out);
            if !out.is_empty() {
                self.immediate_completions.append(&mut out);
            }
            return Ok(op_id);
        }

        // r_quorum > 1: metadata-only OP_POOL_STAT quorum probe over Shinkansen.
        let op_id = self.alloc_op_id();
        let epoch = self.map.map_epoch;
        let deadline_ms = now_ms.saturating_add(self.timeout_ms);
        let rdma_op = RdmaOpState {
            pool_id,
            chunk_id,
            kind: RdmaOpKind::Get {
                offset,
                dst,
                phase: RdmaGetPhase::Probe,
                host_lease,
            },
            probe_replies: Vec::with_capacity(need),
            probe_fatal_error: None,
            got_bytes: None,
            got_ver: None,
            track_ver,
        };
        let stat_payload = rdma_op.encode_stat_payload();
        let mut slots = Vec::with_capacity(targets.len());
        let mut last_error = String::new();
        let mut queued_addrs = Vec::with_capacity(targets.len());
        for (idx, &addr) in targets.iter().enumerate() {
            if let Err(e) = self.ensure_peer(addr) {
                last_error = e.to_string();
                continue;
            }
            let slot_idx = slots.len();
            slots.push(OpSlot {
                state: SlotState::Pending,
                stream_buf: Vec::new(),
                overloaded_retries: 0,
                retry_at_ms: 0,
                payload: Some(stat_payload.clone()),
                shard_idx: idx,
            });
            self.peers
                .get_mut(&addr)
                .expect("peer initialized")
                .pending
                .push_back((op_id, slot_idx));
            queued_addrs.push(addr);
        }

        let remaining = slots.len();
        if remaining < need {
            self.cancel_op_slots(op_id);
            if let RdmaOpKind::Get {
                host_lease: Some(lease),
                ..
            } = rdma_op.kind
            {
                self.release_host_lease(lease);
            }
            return Err(SnodeClientError::QuorumNotReached {
                acked: 0,
                need,
                last_error,
                last_status_code: None,
            });
        }

        self.ops.insert(
            op_id,
            OpState {
                kind: OpKind::GetMr { max_len: dst.len },
                op_code: crate::OP_POOL_STAT,
                chunk_id,
                epoch,
                need,
                full_n,
                target_count,
                deadline_ms,
                shared_payload: Vec::new(),
                slots,
                acked: 0,
                remaining,
                max_len: 0,
                degraded: target_count < full_n || remaining < target_count,
                last_error,
                last_status_code: None,
                priority_rpc_error: None,
                not_found_error: None,
                saw_stale: false,
                versioned_reads: Vec::new(),
                stripe: None,
            },
        );
        self.rdma_ops.insert(op_id, rdma_op);

        for addr in queued_addrs {
            self.flush_peer_pending(addr, now_ms, None);
        }
        let mut out = Vec::new();
        self.advance_rdma_get_op(op_id, now_ms, &mut out);
        if !out.is_empty() {
            self.immediate_completions.append(&mut out);
        }
        Ok(op_id)
    }

    pub(crate) fn ensure_rdma_state(&mut self) -> Result<(), SnodeClientError> {
        let Some(cfg) = self.rdma_config.clone() else {
            return Err(SnodeClientError::Submit(
                "RDMA is not enabled on this AsyncSnodeClient".to_string(),
            ));
        };
        if self.rdma_state.is_none() {
            self.rdma_state = Some(RdmaClientState::open(cfg)?);
        }
        Ok(())
    }

    pub(crate) fn finish_rdma_op(&mut self, op_id: AsyncSnodeOpId) {
        if let Some(rdma_op) = self.rdma_ops.remove(&op_id) {
            if let RdmaOpKind::Get {
                host_lease: Some(lease),
                ..
            } = rdma_op.kind
            {
                self.release_host_lease(lease);
            }
        }
    }

    pub(crate) fn apply_rdma_get_reply(
        &mut self,
        addr: SessionKey,
        op_id: AsyncSnodeOpId,
        slot_idx: usize,
        body: Bytes,
        now_ms: u64,
        out: &mut Vec<AsyncSnodeCompletion>,
    ) {
        if matches!(
            self.rdma_ops.get(&op_id).map(|r| &r.kind),
            Some(RdmaOpKind::StripedGet(_))
        ) {
            self.apply_rdma_striped_get_reply(op_id, slot_idx, &body, now_ms, out);
            return;
        }
        let Some(max_len) = self.ops.get(&op_id).and_then(|op| match op.kind {
            OpKind::GetMr { max_len } => Some(max_len),
            _ => None,
        }) else {
            return;
        };
        let decoded = decode_rdma_get_reply(&body);
        if let Some(rdma_op) = self.rdma_ops.get_mut(&op_id) {
            match decoded {
                Ok((ver, len)) => match &mut rdma_op.kind {
                    RdmaOpKind::Get { offset, phase, .. } => match phase {
                        RdmaGetPhase::Probe => {
                            rdma_op.probe_replies.push((addr, ver, len));
                            if let Some(op) = self.ops.get_mut(&op_id) {
                                op.acked += 1;
                            }
                        }
                        RdmaGetPhase::Fetch { winner_ver, .. } => {
                            if len > max_len as u64 {
                                if let Some(op) = self.ops.get_mut(&op_id) {
                                    op.degraded = true;
                                    op.last_error =
                                        "RDMA GET reply length exceeds destination MR slice"
                                            .to_string();
                                }
                            } else if (ver.0, ver.1) >= (winner_ver.0, winner_ver.1)
                                && (offset.is_some() || len >= winner_ver.2)
                            {
                                rdma_op.got_bytes = Some(len as usize);
                                rdma_op.got_ver = Some(ver);
                                if let Some(op) = self.ops.get_mut(&op_id) {
                                    op.acked += 1;
                                }
                            } else if let Some(op) = self.ops.get_mut(&op_id) {
                                op.degraded = true;
                                op.last_error = "RDMA GET fetch replica returned older version than quorum winner".to_string();
                            }
                        }
                    },
                    RdmaOpKind::StripedGet(_) => unreachable!(),
                },
                Err(e) => {
                    if let Some(op) = self.ops.get_mut(&op_id) {
                        op.degraded = true;
                        op.last_error = e.to_string();
                    }
                }
            }
        }
        let _ = slot_idx;
        self.advance_rdma_get_op(op_id, now_ms, out);
    }

    pub(crate) fn apply_rdma_get_err(
        &mut self,
        op_id: AsyncSnodeOpId,
        code: u16,
        message: &str,
    ) {
        if code == CODE_BUFFER_TOO_SMALL {
            if let Some(rdma_op) = self.rdma_ops.get_mut(&op_id) {
                match &mut rdma_op.kind {
                    RdmaOpKind::Get { phase, .. } => match phase {
                        RdmaGetPhase::Probe => {
                            rdma_op.probe_fatal_error = Some((code, message.to_string()));
                        }
                        RdmaGetPhase::Fetch { fatal_rpc_error, .. } => {
                            *fatal_rpc_error = Some((code, message.to_string()));
                        }
                    },
                    RdmaOpKind::StripedGet(_) => {}
                }
            }
        }
    }

    pub(crate) fn advance_rdma_get_op(
        &mut self,
        op_id: AsyncSnodeOpId,
        now_ms: u64,
        out: &mut Vec<AsyncSnodeCompletion>,
    ) {
        if matches!(
            self.rdma_ops.get(&op_id).map(|r| &r.kind),
            Some(RdmaOpKind::StripedGet(_))
        ) {
            self.advance_rdma_striped_get_op(op_id, now_ms, out);
            return;
        }
        enum Action {
            Wait,
            Finish(AsyncSnodeOutcome),
            TransitionToFetch {
                winner_ver: (u64, u32, u64),
                candidates: Vec<SessionKey>,
            },
            DispatchNextFetch(SessionKey),
        }

        let action = {
            let Some(op) = self.ops.get(&op_id) else {
                return;
            };
            let Some(rdma_op) = self.rdma_ops.get(&op_id) else {
                return;
            };
            let RdmaOpKind::Get { phase, .. } = &rdma_op.kind else {
                return;
            };
            match phase {
                RdmaGetPhase::Probe => {
                    if let Some((code, msg)) = rdma_op.probe_fatal_error.clone() {
                        Action::Finish(AsyncSnodeOutcome::Error(SnodeClientError::Rpc {
                            code,
                            message: msg,
                        }))
                    } else if rdma_op.probe_replies.len() >= op.need {
                        let mut sorted = rdma_op.probe_replies.clone();
                        sorted.sort_by_key(|&(_, ver, got)| std::cmp::Reverse((ver.0, ver.1, got)));
                        let winner_ver = (sorted[0].1 .0, sorted[0].1 .1, sorted[0].2);
                        let candidates = sorted.into_iter().map(|(addr, _, _)| addr).collect();
                        Action::TransitionToFetch {
                            winner_ver,
                            candidates,
                        }
                    } else if op.acked + op.remaining < op.need || now_ms >= op.deadline_ms {
                        Action::Finish(AsyncSnodeOutcome::Error(op.quorum_error(self.timeout_ms)))
                    } else {
                        Action::Wait
                    }
                }
                RdmaGetPhase::Fetch {
                    candidates,
                    next_idx,
                    fatal_rpc_error,
                    ..
                } => {
                    if let Some((code, msg)) = fatal_rpc_error.clone() {
                        Action::Finish(AsyncSnodeOutcome::Error(SnodeClientError::Rpc {
                            code,
                            message: msg,
                        }))
                    } else if let Some(bytes) = rdma_op.got_bytes {
                        Action::Finish(AsyncSnodeOutcome::GetMrOk { bytes })
                    } else if op.remaining > 0 && now_ms < op.deadline_ms {
                        Action::Wait
                    } else if now_ms >= op.deadline_ms {
                        Action::Finish(AsyncSnodeOutcome::Error(op.quorum_error(self.timeout_ms)))
                    } else if *next_idx < candidates.len() {
                        Action::DispatchNextFetch(candidates[*next_idx])
                    } else {
                        Action::Finish(AsyncSnodeOutcome::Error(op.quorum_error(self.timeout_ms)))
                    }
                }
            }
        };

        match action {
            Action::Wait => {}
            Action::Finish(mut outcome) => {
                self.ops.remove(&op_id);
                self.cancel_op_slots(op_id);
                if let Some(mut rdma_op) = self.rdma_ops.remove(&op_id) {
                    if rdma_op.track_ver && matches!(outcome, AsyncSnodeOutcome::GetMrOk { .. }) {
                        if let Some(ver) = rdma_op.got_ver {
                            self.rdma_vec_versions.insert(op_id, ver);
                        }
                    }
                    if let RdmaOpKind::Get { host_lease, .. } = &mut rdma_op.kind {
                        if let Some(lease) = host_lease.take() {
                            if let AsyncSnodeOutcome::GetMrOk { bytes } = outcome {
                                let data = self
                                    .rdma_state
                                    .as_mut()
                                    .and_then(RdmaClientState::mr_pool_mut)
                                    .map(|pool| pool.slot_slice(&lease.slot)[..bytes].to_vec())
                                    .unwrap_or_default();
                                outcome = AsyncSnodeOutcome::GetOk { data };
                            }
                            self.release_host_lease(lease);
                        }
                    }
                }
                out.push(AsyncSnodeCompletion { op_id, outcome });
            }
            Action::TransitionToFetch {
                winner_ver,
                candidates,
            } => {
                self.cancel_op_slots(op_id);
                let fetch_op_code = if let Some(rdma_op) = self.rdma_ops.get_mut(&op_id) {
                    let RdmaOpKind::Get {
                        offset, dst, phase, ..
                    } = &mut rdma_op.kind
                    else {
                        return;
                    };
                    if offset.is_none() && winner_ver.2 > dst.len as u64 {
                        let msg = format!(
                            "chunk len {} exceeds destination MR slice len {}",
                            winner_ver.2, dst.len
                        );
                        self.ops.remove(&op_id);
                        self.finish_rdma_op(op_id);
                        out.push(AsyncSnodeCompletion {
                            op_id,
                            outcome: AsyncSnodeOutcome::Error(SnodeClientError::Rpc {
                                code: CODE_BUFFER_TOO_SMALL,
                                message: msg,
                            }),
                        });
                        return;
                    }
                    let code = match offset {
                        Some(_) => OP_POOL_GET_RANGE_RDMA,
                        None => OP_POOL_GET_RDMA,
                    };
                    *phase = RdmaGetPhase::Fetch {
                        winner_ver,
                        candidates,
                        next_idx: 0,
                        fatal_rpc_error: None,
                    };
                    code
                } else {
                    OP_POOL_GET_RDMA
                };
                if let Some(op) = self.ops.get_mut(&op_id) {
                    op.op_code = fetch_op_code;
                    op.slots.clear();
                    op.remaining = 0;
                    op.acked = 0;
                    op.need = 1;
                }
                self.advance_rdma_get_op(op_id, now_ms, out);
            }
            Action::DispatchNextFetch(target) => {
                if let Some(rdma_op) = self.rdma_ops.get_mut(&op_id) {
                    if let RdmaOpKind::Get {
                        phase: RdmaGetPhase::Fetch { next_idx, .. },
                        ..
                    } = &mut rdma_op.kind
                    {
                        *next_idx += 1;
                    }
                }
                let has_cached_qp = self
                    .rdma_state
                    .as_ref()
                    .and_then(|s| s.get_qp(&target))
                    .is_some();
                let prep = if !has_cached_qp && !self.target_supports_rdma(target) {
                    Err(SnodeClientError::RdmaFallbackRequired(format!(
                        "target {} does not advertise RdmaCaps in ClusterMap",
                        target.0
                    )))
                } else {
                    self.ensure_peer(target)
                        .and_then(|()| self.ensure_peer_qp_or_connect(target))
                };
                match prep {
                    Ok(qp_opt) => {
                        let encoded = match qp_opt {
                            Some(qp_id) => match self
                                .rdma_ops
                                .get(&op_id)
                                .map(|r| r.encode_slot_payload(0, qp_id))
                            {
                                Some(Ok(p)) => Ok(Some(p)),
                                Some(Err(e)) => Err(e),
                                None => return,
                            },
                            None => Ok(None),
                        };
                        match encoded {
                            Ok(payload_opt) => {
                                let Some(op) = self.ops.get_mut(&op_id) else {
                                    return;
                                };
                                let slot_idx = op.slots.len();
                                let has_payload = payload_opt.is_some();
                                op.slots.push(OpSlot {
                                    state: SlotState::Pending,
                                    stream_buf: Vec::new(),
                                    overloaded_retries: 0,
                                    retry_at_ms: 0,
                                    payload: payload_opt,
                                    shard_idx: slot_idx,
                                });
                                op.remaining += 1;
                                if let Some(peer) = self.peers.get_mut(&target) {
                                    if has_payload {
                                        peer.pending.push_back((op_id, slot_idx));
                                    } else {
                                        peer.rdma_pending.push_back((op_id, slot_idx));
                                    }
                                }
                                self.flush_peer_pending(target, now_ms, Some(out));
                            }
                            Err(e) => {
                                if let Some(op) = self.ops.get_mut(&op_id) {
                                    op.degraded = true;
                                    op.last_error = e.to_string();
                                }
                                self.advance_rdma_get_op(op_id, now_ms, out);
                            }
                        }
                    }
                    Err(e) => {
                        if let Some(op) = self.ops.get_mut(&op_id) {
                            op.degraded = true;
                            op.last_error = e.to_string();
                        }
                        self.advance_rdma_get_op(op_id, now_ms, out);
                    }
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "rdma_tests.rs"]
mod tests;
