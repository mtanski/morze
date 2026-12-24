//! Thin synchronous RDMA wrappers on [`SnodeClient`] delegating to
//! [`AsyncSnodeClient<BatchIoUring>`].

use cnode::map::{ChunkId, PoolId, ProtectionSpec};
use morze_client_core::now_ms;
use morze_rdma::wire::RdmaDesc;

use crate::rdma::{
    is_rdma_fallback_error, write_key_desc_payload, write_offset_desc_payload,
    CODE_BUFFER_TOO_SMALL, RDMA_KEY_DESC_PAYLOAD_LEN, RDMA_OFFSET_DESC_PAYLOAD_LEN,
};
use crate::{
    is_stale_epoch, read_quorum, AsyncSnodeOutcome, RdmaClientConfig, RdmaClientState,
    RdmaExtentReadOutcome, RdmaExtentReadReq, RemoteMrSlice, SessionKey, SnodeClient,
    SnodeClientError, StripedRdmaOutcome, CODE_NOT_FOUND, CODE_OFFSET_MISMATCH, CODE_SEALED,
    CODE_STALE_EPOCH,
};

fn should_auto_rdma_fallback(err: &SnodeClientError) -> bool {
    if is_rdma_fallback_error(err) {
        return true;
    }
    match err {
        SnodeClientError::QuorumNotReached {
            last_status_code, ..
        }
        | SnodeClientError::AllReplicasFailed {
            last_status_code, ..
        } => !matches!(
            *last_status_code,
            Some(
                CODE_STALE_EPOCH
                    | CODE_NOT_FOUND
                    | CODE_SEALED
                    | CODE_OFFSET_MISMATCH
                    | CODE_BUFFER_TOO_SMALL
            )
        ),
        _ => false,
    }
}

impl SnodeClient {
    pub fn with_rdma(mut self, cfg: RdmaClientConfig) -> Self {
        self.inner.enable_rdma(cfg);
        self
    }

    pub fn rdma_config(&self) -> Option<&RdmaClientConfig> {
        self.inner.rdma_config()
    }

    pub fn rdma_state(&self) -> Option<&RdmaClientState> {
        self.inner.rdma_state()
    }

    pub fn rdma_state_mut(&mut self) -> Option<&mut RdmaClientState> {
        self.inner.rdma_state_mut()
    }

    pub fn should_use_rdma(&self, payload_len: usize) -> bool {
        self.inner.should_use_rdma(payload_len)
    }

    pub fn enable_rdma(&mut self, cfg: RdmaClientConfig) {
        self.inner.enable_rdma(cfg);
    }

    pub fn disable_rdma(&mut self) {
        self.inner.disable_rdma();
    }

    pub fn disconnect_rdma(&mut self) {
        if let Some(qps) = self.inner.rdma_state().map(RdmaClientState::cached_qps) {
            let epoch = self.inner.map().map_epoch;
            let auth_token = self.inner.auth_token.clone();
            for (target, qp_id) in qps {
                if let Some(peer) = self.inner.peers.get_mut(&target) {
                    peer.session.set_auth_token(auth_token.clone());
                    let payload = qp_id.to_le_bytes();
                    let _ = morze_client_core::poll_call(
                        &mut peer.session,
                        morze_rdma::wire::OP_RDMA_DISCONNECT,
                        0,
                        epoch,
                        &payload,
                        100,
                        true,
                    );
                }
            }
        }
        self.inner.disconnect_rdma();
    }

    pub fn encode_rdma_get_payload(
        pool_id: PoolId,
        chunk_id: ChunkId,
        desc: &RdmaDesc,
    ) -> [u8; RDMA_KEY_DESC_PAYLOAD_LEN] {
        let mut tmp = Vec::with_capacity(RDMA_KEY_DESC_PAYLOAD_LEN);
        write_key_desc_payload(&mut tmp, pool_id, chunk_id, desc);
        tmp.try_into()
            .expect("fixed RDMA key+desc payload length")
    }

    pub fn encode_rdma_get_range_payload(
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        desc: &RdmaDesc,
    ) -> [u8; RDMA_OFFSET_DESC_PAYLOAD_LEN] {
        let mut tmp = Vec::with_capacity(RDMA_OFFSET_DESC_PAYLOAD_LEN);
        write_offset_desc_payload(&mut tmp, pool_id, chunk_id, offset, desc);
        tmp.try_into()
            .expect("fixed RDMA offset+desc payload length")
    }

    pub fn get_replicated_rdma_vec(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: Option<u64>,
        max_len: usize,
        protection: &ProtectionSpec,
    ) -> Result<((u64, u32), Vec<u8>), SnodeClientError> {
        self.inner
            .get_replicated_rdma_vec(pool_id, chunk_id, offset, max_len, protection)
    }

    pub fn get_into_mr(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        dst: RemoteMrSlice,
        protection: &ProtectionSpec,
    ) -> Result<usize, SnodeClientError> {
        match self.run_op(|c, ts| c.submit_get_into_mr_at(pool_id, chunk_id, dst, protection, ts))? {
            AsyncSnodeOutcome::GetMrOk { bytes } => Ok(bytes),
            AsyncSnodeOutcome::Error(err) => Err(err),
            _ => Err(SnodeClientError::UnexpectedReply("expected GetMrOk")),
        }
    }

    pub fn get_range_into_mr(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        dst: RemoteMrSlice,
        protection: &ProtectionSpec,
    ) -> Result<usize, SnodeClientError> {
        match self.run_op(|c, ts| {
            c.submit_get_range_into_mr_at(pool_id, chunk_id, offset, dst, protection, ts)
        })? {
            AsyncSnodeOutcome::GetMrOk { bytes } => Ok(bytes),
            AsyncSnodeOutcome::Error(err) => Err(err),
            _ => Err(SnodeClientError::UnexpectedReply("expected GetMrOk")),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn get_range_ec_rdma(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        dst: RemoteMrSlice,
        k: u8,
        m: u8,
        stripe_unit: u32,
    ) -> Result<usize, SnodeClientError> {
        self.inner
            .get_range_ec_rdma(pool_id, chunk_id, offset, dst, k, m, stripe_unit)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn get_range_ulrc_rdma(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        dst: RemoteMrSlice,
        k: u8,
        l: u8,
        g: u8,
        stripe_unit: u32,
    ) -> Result<usize, SnodeClientError> {
        self.inner
            .get_range_ulrc_rdma(pool_id, chunk_id, offset, dst, k, l, g, stripe_unit)
    }

    pub fn fetch_shard_raw(
        &mut self,
        addr: SessionKey,
        pool_id: PoolId,
        chunk_id: ChunkId,
        epoch: u64,
    ) -> Result<Vec<u8>, SnodeClientError> {
        self.inner.fetch_shard_raw(addr, pool_id, chunk_id, epoch)
    }

    pub fn get_striped_into_mr_detailed(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: Option<u64>,
        dst: RemoteMrSlice,
        protection: &ProtectionSpec,
    ) -> Result<StripedRdmaOutcome, SnodeClientError> {
        self.inner
            .get_striped_into_mr_detailed(pool_id, chunk_id, offset, dst, protection)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn get_striped_into_mr_detailed_with_hint(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: Option<u64>,
        dst: RemoteMrSlice,
        protection: &ProtectionSpec,
        orig_len_hint: Option<u64>,
    ) -> Result<StripedRdmaOutcome, SnodeClientError> {
        self.inner.get_striped_into_mr_detailed_with_hint(
            pool_id,
            chunk_id,
            offset,
            dst,
            protection,
            orig_len_hint,
        )
    }

    /// Issue a batch of extent reads concurrently across replicated, EC, and
    /// ULRC chunks via [`AsyncSnodeClient`].
    pub fn get_extents_into_mr_pipelined(
        &mut self,
        reqs: &[RdmaExtentReadReq],
    ) -> Result<Vec<RdmaExtentReadOutcome>, SnodeClientError> {
        if reqs.is_empty() {
            return Ok(Vec::new());
        }
        let mut refreshed = false;
        loop {
            let ts = now_ms();
            let mut op_ids = Vec::with_capacity(reqs.len());
            let mut is_striped = Vec::with_capacity(reqs.len());
            for r in reqs {
                let striped = !matches!(r.protection, ProtectionSpec::Replicate { .. });
                let res = if striped {
                    self.inner.submit_striped_get_into_mr_detailed_with_hint_at(
                        r.pool_id,
                        r.chunk_id,
                        Some(r.chunk_offset),
                        r.dst,
                        &r.protection,
                        r.orig_len_hint,
                        ts,
                    )
                } else {
                    self.inner.submit_get_range_into_mr_at(
                        r.pool_id,
                        r.chunk_id,
                        r.chunk_offset,
                        r.dst,
                        &r.protection,
                        ts,
                    )
                };
                match res {
                    Ok(id) => {
                        op_ids.push(id);
                        is_striped.push(striped);
                    }
                    Err(e) => {
                        for id in op_ids {
                            self.inner.cancel_op_slots(id);
                            self.inner.ops.remove(&id);
                            self.inner.finish_rdma_op(id);
                        }
                        if !refreshed
                            && self.has_cnode()
                            && matches!(e, SnodeClientError::Placement(_))
                        {
                            refreshed = true;
                            self.refresh_map()?;
                            op_ids = Vec::new();
                            break;
                        }
                        return Err(e);
                    }
                }
            }
            if op_ids.is_empty() {
                continue;
            }
            let outcomes = self.run_many(&op_ids);
            let mut out = Vec::with_capacity(outcomes.len());
            let mut retry_stale = false;
            let mut first_err: Option<SnodeClientError> = None;
            for ((op_id, striped), outcome) in op_ids
                .into_iter()
                .zip(is_striped.into_iter())
                .zip(outcomes.into_iter())
            {
                let detailed = if striped {
                    self.inner.take_striped_rdma_outcome(op_id)
                } else {
                    None
                };
                match outcome {
                    AsyncSnodeOutcome::GetMrOk { bytes } => {
                        if let Some(d) = detailed {
                            match d {
                                StripedRdmaOutcome::Complete(n) => {
                                    out.push(RdmaExtentReadOutcome::Complete(n));
                                }
                                partial => {
                                    out.push(RdmaExtentReadOutcome::PartialStriped(partial));
                                }
                            }
                        } else {
                            out.push(RdmaExtentReadOutcome::Complete(bytes));
                        }
                    }
                    AsyncSnodeOutcome::Error(err) => {
                        if !refreshed && self.has_cnode() && is_stale_epoch(&err) {
                            retry_stale = true;
                        } else if first_err.is_none() {
                            first_err = Some(err);
                        }
                    }
                    _ => {
                        if first_err.is_none() {
                            first_err = Some(SnodeClientError::UnexpectedReply("expected GetMrOk"));
                        }
                    }
                }
            }
            if retry_stale {
                refreshed = true;
                self.refresh_map()?;
                continue;
            }
            if let Some(err) = first_err {
                return Err(err);
            }
            return Ok(out);
        }
    }

    pub(crate) fn try_get_auto_rdma(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
    ) -> Option<Result<Vec<u8>, SnodeClientError>> {
        let max_len = self
            .inner
            .rdma_state()
            .map(|s| s.config().mr_slot_bytes)?;
        if !self.inner.should_use_rdma(max_len)
            || !self
                .inner
                .rdma_state()
                .is_some_and(|s| s.has_mr_pool_for(max_len))
        {
            return None;
        }
        if matches!(protection, ProtectionSpec::Replicate { .. }) {
            match self
                .inner
                .get_replicated_rdma_vec(pool_id, chunk_id, None, max_len, protection)
            {
                Ok((_, data)) => Some(Ok(data)),
                Err(SnodeClientError::Rpc {
                    code: CODE_BUFFER_TOO_SMALL,
                    ..
                }) => None,
                Err(ref e) if should_auto_rdma_fallback(e) => None,
                Err(e) => Some(Err(e)),
            }
        } else {
            self.try_get_striped_rdma_inner(pool_id, chunk_id, None, max_len, protection)
        }
    }

    pub(crate) fn try_get_range_auto_rdma(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
        protection: &ProtectionSpec,
    ) -> Option<Result<Vec<u8>, SnodeClientError>> {
        let req_len = len as usize;
        if !self.inner.should_use_rdma(req_len)
            || !self
                .inner
                .rdma_state()
                .is_some_and(|s| s.has_mr_pool_for(req_len))
        {
            return None;
        }
        if matches!(protection, ProtectionSpec::Replicate { .. }) {
            match self
                .inner
                .get_replicated_rdma_vec(pool_id, chunk_id, Some(offset), req_len, protection)
            {
                Ok((_, mut data)) => {
                    data.truncate(req_len);
                    Some(Ok(data))
                }
                Err(ref e) if should_auto_rdma_fallback(e) => None,
                Err(e) => Some(Err(e)),
            }
        } else {
            self.try_get_striped_rdma_inner(pool_id, chunk_id, Some(offset), req_len, protection)
        }
    }

    fn try_get_striped_rdma_inner(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: Option<u64>,
        max_len: usize,
        protection: &ProtectionSpec,
    ) -> Option<Result<Vec<u8>, SnodeClientError>> {
        let ops_needed = read_quorum(protection).max(1);
        if !self
            .inner
            .rdma_state_mut()?
            .try_acquire_host_budget(ops_needed, max_len)
        {
            return None;
        }
        let slot = match self
            .inner
            .rdma_state_mut()
            .and_then(RdmaClientState::mr_pool_mut)
            .and_then(|pool| pool.lease().ok())
        {
            Some(s) => s,
            None => {
                if let Some(s) = self.inner.rdma_state_mut() {
                    s.release_host_budget(ops_needed, max_len);
                }
                return None;
            }
        };
        let dst = RemoteMrSlice {
            addr: slot.info.addr,
            len: max_len,
            rkey: slot.info.rkey,
        };
        let res = self
            .inner
            .get_striped_into_mr_detailed(pool_id, chunk_id, offset, dst, protection)
            .and_then(|outcome| match outcome {
                StripedRdmaOutcome::Complete(got) => Ok(self
                    .inner
                    .rdma_state_mut()
                    .and_then(RdmaClientState::mr_pool_mut)
                    .map(|pool| pool.slot_slice(&slot)[..got].to_vec())
                    .unwrap_or_default()),
                StripedRdmaOutcome::Partial { .. } => Err(SnodeClientError::RdmaFallbackRequired(
                    "striped RDMA partial read".to_string(),
                )),
            });
        if let Some(state) = self.inner.rdma_state_mut() {
            if let Some(pool) = state.mr_pool_mut() {
                let _ = pool.release(slot);
            }
            state.release_host_budget(ops_needed, max_len);
        }
        match res {
            Ok(data) => Some(Ok(data)),
            Err(SnodeClientError::Rpc {
                code: CODE_BUFFER_TOO_SMALL,
                ..
            }) if offset.is_none() => None,
            Err(ref e) if is_rdma_fallback_error(e) => None,
            Err(e) => Some(Err(e)),
        }
    }
}
