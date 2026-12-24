//! Thin synchronous wrappers on [`SnodeClient`] delegating to
//! [`AsyncSnodeClient<BatchIoUring>`], covering replicated/EC/ULRC data-plane,
//! repair, pool/device admin, and RDMA operations.

use std::collections::BTreeSet;
use std::net::{IpAddr, SocketAddr};

use cnode::map::{ChunkId, PoolId, ProtectionSpec};
use morze_client_core::now_ms;

use crate::{
    is_stale_epoch, next_pool_list_cursor, AsyncSnodeOutcome, SnodeClient, SnodeClientError,
    CODE_NOT_FOUND,
};

fn should_retry_read_non_not_found(err: &SnodeClientError) -> bool {
    if is_stale_epoch(err) {
        return true;
    }
    match err {
        SnodeClientError::AllReplicasFailed {
            last_status_code, ..
        }
        | SnodeClientError::QuorumNotReached {
            last_status_code, ..
        } => *last_status_code != Some(CODE_NOT_FOUND),
        _ => false,
    }
}

fn should_retry_delete_non_not_found(err: &SnodeClientError) -> bool {
    if is_stale_epoch(err) {
        return true;
    }
    match err {
        SnodeClientError::AllReplicasFailed {
            last_status_code, ..
        } => *last_status_code != Some(CODE_NOT_FOUND),
        SnodeClientError::QuorumNotReached {
            acked,
            last_status_code,
            ..
        } => *acked == 0 && *last_status_code != Some(CODE_NOT_FOUND),
        _ => false,
    }
}

fn is_transient_device_error(err: &SnodeClientError) -> bool {
    matches!(
        err,
        SnodeClientError::Timeout(_)
            | SnodeClientError::Handshake(_)
            | SnodeClientError::QuorumNotReached {
                acked: 0,
                last_status_code: None,
                ..
            }
    )
}

impl SnodeClient {
    fn pool_default_protection(
        &mut self,
        pool_id: PoolId,
    ) -> Result<ProtectionSpec, SnodeClientError> {
        if let Some(pool) = self.inner.map().pools.get(&pool_id) {
            return Ok(pool.policy.default_protection);
        }
        self.refresh_map()?;
        self.inner
            .map()
            .pools
            .get(&pool_id)
            .map(|p| p.policy.default_protection)
            .ok_or_else(|| cnode::placement::PlacementError::UnknownPool(pool_id).into())
    }

    // ---- Auto & protection-dispatched operations ----

    /// Dispatch PUT using `pool_id`'s `default_protection` from the cluster map.
    pub fn put_auto(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
    ) -> Result<usize, SnodeClientError> {
        let prot = self.pool_default_protection(pool_id)?;
        self.put_protected(pool_id, chunk_id, data, &prot)
    }

    /// Dispatch GET using `pool_id`'s `default_protection` from the cluster map.
    pub fn get_auto(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
    ) -> Result<Vec<u8>, SnodeClientError> {
        let prot = self.pool_default_protection(pool_id)?;
        self.get_protected(pool_id, chunk_id, &prot)
    }

    /// Dispatch DELETE using `pool_id`'s `default_protection` from the cluster map.
    pub fn delete_auto(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
    ) -> Result<usize, SnodeClientError> {
        let prot = self.pool_default_protection(pool_id)?;
        self.delete_protected(pool_id, chunk_id, &prot)
    }

    /// Dispatch PUT on [`ProtectionSpec::Replicate`], [`ProtectionSpec::Ec`], or
    /// [`ProtectionSpec::UniformLrc`], returning `degraded = true` when fewer than
    /// `full_n` targets acknowledged.
    pub fn put_protected_checked(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
        protection: &ProtectionSpec,
    ) -> Result<bool, SnodeClientError> {
        let (_, degraded) = self.put_protected_inner(pool_id, chunk_id, data, protection)?;
        Ok(degraded)
    }

    /// Dispatch PUT on [`ProtectionSpec::Replicate`], [`ProtectionSpec::Ec`], or
    /// [`ProtectionSpec::UniformLrc`].
    pub fn put_protected(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
        protection: &ProtectionSpec,
    ) -> Result<usize, SnodeClientError> {
        let (acked, _) = self.put_protected_inner(pool_id, chunk_id, data, protection)?;
        Ok(acked)
    }

    fn put_protected_inner(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
        protection: &ProtectionSpec,
    ) -> Result<(usize, bool), SnodeClientError> {
        match self.run_op(|c, ts| c.submit_put_protected(pool_id, chunk_id, data, protection, ts))? {
            AsyncSnodeOutcome::PutOk { acked, degraded } => Ok((acked, degraded)),
            AsyncSnodeOutcome::Error(err) => Err(err),
            _ => Err(SnodeClientError::UnexpectedReply("expected PutOk")),
        }
    }

    /// Dispatch GET on [`ProtectionSpec::Replicate`], [`ProtectionSpec::Ec`], or
    /// [`ProtectionSpec::UniformLrc`].
    pub fn get_protected(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
    ) -> Result<Vec<u8>, SnodeClientError> {
        if let Some(res) = self.try_get_auto_rdma(pool_id, chunk_id, protection) {
            return res;
        }
        match self.run_op_with_retry(
            |c, ts| c.submit_get_protected(pool_id, chunk_id, protection, ts),
            should_retry_read_non_not_found,
        )? {
            AsyncSnodeOutcome::GetOk { data } => Ok(data),
            AsyncSnodeOutcome::Error(err) => Err(err),
            _ => Err(SnodeClientError::UnexpectedReply("expected GetOk")),
        }
    }

    /// Dispatch byte-range GET on [`ProtectionSpec::Replicate`], [`ProtectionSpec::Ec`],
    /// or [`ProtectionSpec::UniformLrc`].
    pub fn get_range_protected(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
        protection: &ProtectionSpec,
    ) -> Result<Vec<u8>, SnodeClientError> {
        if len == 0 {
            return Ok(Vec::new());
        }
        if let Some(res) = self.try_get_range_auto_rdma(pool_id, chunk_id, offset, len, protection)
        {
            return res;
        }
        match self.run_op_with_retry(
            |c, ts| c.submit_get_range_protected(pool_id, chunk_id, offset, len, protection, ts),
            should_retry_read_non_not_found,
        )? {
            AsyncSnodeOutcome::GetOk { data } => Ok(data),
            AsyncSnodeOutcome::Error(err) => Err(err),
            _ => Err(SnodeClientError::UnexpectedReply("expected GetOk")),
        }
    }

    /// Dispatch DELETE on [`ProtectionSpec::Replicate`], [`ProtectionSpec::Ec`], or
    /// [`ProtectionSpec::UniformLrc`].
    pub fn delete_protected(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
    ) -> Result<usize, SnodeClientError> {
        match self.run_op_with_retry(
            |c, ts| c.submit_delete_protected(pool_id, chunk_id, protection, ts),
            should_retry_delete_non_not_found,
        )? {
            AsyncSnodeOutcome::DeleteOk { acked } => Ok(acked),
            AsyncSnodeOutcome::Error(err) => Err(err),
            _ => Err(SnodeClientError::UnexpectedReply("expected DeleteOk")),
        }
    }

    /// Dispatch repair on [`ProtectionSpec::Replicate`], [`ProtectionSpec::Ec`], or
    /// [`ProtectionSpec::UniformLrc`]. Refreshes `ClusterMap` on
    /// `CODE_STALE_EPOCH` before retrying once.
    pub fn repair_protected(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
    ) -> Result<usize, SnodeClientError> {
        match self.run_op(|c, ts| c.submit_repair_protected(pool_id, chunk_id, protection, ts))? {
            AsyncSnodeOutcome::RepairOk { repaired } => Ok(repaired),
            AsyncSnodeOutcome::Error(err) => Err(err),
            _ => Err(SnodeClientError::UnexpectedReply("expected RepairOk")),
        }
    }

    // ---- Replicated operations ----

    pub fn put_replicated(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
        protection: &ProtectionSpec,
    ) -> Result<usize, SnodeClientError> {
        self.put_protected(pool_id, chunk_id, data, protection)
    }

    pub fn append_replicated_checked(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        data: &[u8],
        protection: &ProtectionSpec,
    ) -> Result<(u64, bool), SnodeClientError> {
        match self.run_op(|c, ts| {
            c.submit_append_replicated(pool_id, chunk_id, offset, data, protection, ts)
        })? {
            AsyncSnodeOutcome::AppendOk { new_len, degraded } => Ok((new_len, degraded)),
            AsyncSnodeOutcome::Error(err) => Err(err),
            _ => Err(SnodeClientError::UnexpectedReply("expected AppendOk")),
        }
    }

    pub fn append_replicated(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        data: &[u8],
        protection: &ProtectionSpec,
    ) -> Result<u64, SnodeClientError> {
        self.append_replicated_checked(pool_id, chunk_id, offset, data, protection)
            .map(|(len, _)| len)
    }

    /// Pipeline multiple independent replicated appends concurrently over the
    /// shared `AsyncSnodeClient` sessions.
    pub fn append_pipelined(
        &mut self,
        ops: &[(PoolId, ChunkId, u64, &[u8])],
        protection: &ProtectionSpec,
    ) -> Result<Vec<u64>, SnodeClientError> {
        if ops.is_empty() {
            return Ok(Vec::new());
        }
        let mut refreshed = false;
        loop {
            let ts = now_ms();
            let mut op_ids = Vec::with_capacity(ops.len());
            for &(pool_id, chunk_id, offset, data) in ops {
                match self
                    .inner
                    .submit_append_replicated(pool_id, chunk_id, offset, data, protection, ts)
                {
                    Ok(id) => op_ids.push(id),
                    Err(e)
                        if !refreshed
                            && self.has_cnode()
                            && matches!(e, SnodeClientError::Placement(_)) =>
                    {
                        for id in op_ids {
                            self.inner.cancel_op_slots(id);
                            self.inner.ops.remove(&id);
                        }
                        refreshed = true;
                        self.refresh_map()?;
                        op_ids = Vec::new();
                        break;
                    }
                    Err(e) => {
                        for id in op_ids {
                            self.inner.cancel_op_slots(id);
                            self.inner.ops.remove(&id);
                        }
                        return Err(e);
                    }
                }
            }
            if op_ids.is_empty() {
                continue;
            }
            let outcomes = self.run_many(&op_ids);
            let mut lens = Vec::with_capacity(outcomes.len());
            let mut retry_stale = false;
            let mut first_err: Option<SnodeClientError> = None;
            for outcome in outcomes {
                match outcome {
                    AsyncSnodeOutcome::AppendOk { new_len, .. } => lens.push(new_len),
                    AsyncSnodeOutcome::Error(err) => {
                        if !refreshed && self.has_cnode() && is_stale_epoch(&err) {
                            retry_stale = true;
                        } else if first_err.is_none() {
                            first_err = Some(err);
                        }
                    }
                    _ => {
                        if first_err.is_none() {
                            first_err =
                                Some(SnodeClientError::UnexpectedReply("expected AppendOk"));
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
            return Ok(lens);
        }
    }

    pub fn seal_replicated(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
    ) -> Result<u64, SnodeClientError> {
        match self.run_op(|c, ts| c.submit_seal_replicated(pool_id, chunk_id, protection, ts))? {
            AsyncSnodeOutcome::SealOk { final_len } => Ok(final_len),
            AsyncSnodeOutcome::Error(err) => Err(err),
            _ => Err(SnodeClientError::UnexpectedReply("expected SealOk")),
        }
    }

    pub fn get_replicated(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
    ) -> Result<Vec<u8>, SnodeClientError> {
        self.get_protected(pool_id, chunk_id, protection)
    }

    pub fn get_range_replicated(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
        protection: &ProtectionSpec,
    ) -> Result<Vec<u8>, SnodeClientError> {
        crate::ensure_replicate(protection)?;
        if len == 0 {
            return Ok(Vec::new());
        }
        if let Some(res) =
            self.try_get_range_auto_rdma(pool_id, chunk_id, offset, len, protection)
        {
            return res;
        }
        match self.run_op_with_retry(
            |c, ts| c.submit_get_range_replicated(pool_id, chunk_id, offset, len, protection, ts),
            should_retry_read_non_not_found,
        )? {
            AsyncSnodeOutcome::GetOk { data } => Ok(data),
            AsyncSnodeOutcome::Error(err) => Err(err),
            _ => Err(SnodeClientError::UnexpectedReply("expected GetOk")),
        }
    }

    pub fn delete_replicated(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        protection: &ProtectionSpec,
    ) -> Result<usize, SnodeClientError> {
        self.delete_protected(pool_id, chunk_id, protection)
    }

    // ---- Reed-Solomon EC operations ----

    pub fn put_ec_checked(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
        k: u8,
        m: u8,
        stripe_unit: u32,
    ) -> Result<bool, SnodeClientError> {
        let prot = ProtectionSpec::Ec { k, m, stripe_unit };
        self.put_protected_checked(pool_id, chunk_id, data, &prot)
    }

    pub fn put_ec(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
        k: u8,
        m: u8,
        stripe_unit: u32,
    ) -> Result<usize, SnodeClientError> {
        let prot = ProtectionSpec::Ec { k, m, stripe_unit };
        self.put_protected(pool_id, chunk_id, data, &prot)
    }

    pub fn get_ec(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        k: u8,
        m: u8,
        stripe_unit: u32,
    ) -> Result<Vec<u8>, SnodeClientError> {
        let prot = ProtectionSpec::Ec { k, m, stripe_unit };
        self.get_protected(pool_id, chunk_id, &prot)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn get_range_ec(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
        k: u8,
        m: u8,
        stripe_unit: u32,
    ) -> Result<Vec<u8>, SnodeClientError> {
        let prot = ProtectionSpec::Ec { k, m, stripe_unit };
        self.get_range_protected(pool_id, chunk_id, offset, len, &prot)
    }

    pub fn delete_ec(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        k: u8,
        m: u8,
        stripe_unit: u32,
    ) -> Result<usize, SnodeClientError> {
        let prot = ProtectionSpec::Ec { k, m, stripe_unit };
        self.delete_protected(pool_id, chunk_id, &prot)
    }

    pub fn repair_ec(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        k: u8,
        m: u8,
        stripe_unit: u32,
    ) -> Result<usize, SnodeClientError> {
        let prot = ProtectionSpec::Ec { k, m, stripe_unit };
        self.repair_protected(pool_id, chunk_id, &prot)
    }

    // ---- Uniform Cauchy LRC operations ----

    #[allow(clippy::too_many_arguments)]
    pub fn put_ulrc_checked(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
        k: u8,
        l: u8,
        g: u8,
        stripe_unit: u32,
    ) -> Result<bool, SnodeClientError> {
        let prot = ProtectionSpec::UniformLrc {
            k,
            l,
            g,
            stripe_unit,
        };
        self.put_protected_checked(pool_id, chunk_id, data, &prot)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn put_ulrc(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        data: &[u8],
        k: u8,
        l: u8,
        g: u8,
        stripe_unit: u32,
    ) -> Result<usize, SnodeClientError> {
        let prot = ProtectionSpec::UniformLrc {
            k,
            l,
            g,
            stripe_unit,
        };
        self.put_protected(pool_id, chunk_id, data, &prot)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn get_ulrc(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        k: u8,
        l: u8,
        g: u8,
        stripe_unit: u32,
    ) -> Result<Vec<u8>, SnodeClientError> {
        let prot = ProtectionSpec::UniformLrc {
            k,
            l,
            g,
            stripe_unit,
        };
        self.get_protected(pool_id, chunk_id, &prot)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn get_range_ulrc(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
        k: u8,
        l: u8,
        g: u8,
        stripe_unit: u32,
    ) -> Result<Vec<u8>, SnodeClientError> {
        let prot = ProtectionSpec::UniformLrc {
            k,
            l,
            g,
            stripe_unit,
        };
        self.get_range_protected(pool_id, chunk_id, offset, len, &prot)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn delete_ulrc(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        k: u8,
        l: u8,
        g: u8,
        stripe_unit: u32,
    ) -> Result<usize, SnodeClientError> {
        let prot = ProtectionSpec::UniformLrc {
            k,
            l,
            g,
            stripe_unit,
        };
        self.delete_protected(pool_id, chunk_id, &prot)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn repair_ulrc(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        k: u8,
        l: u8,
        g: u8,
        stripe_unit: u32,
    ) -> Result<usize, SnodeClientError> {
        let prot = ProtectionSpec::UniformLrc {
            k,
            l,
            g,
            stripe_unit,
        };
        self.repair_protected(pool_id, chunk_id, &prot)
    }

    // ---- Single-device admin & scrub operations ----

    pub fn list_pool_chunks(
        &mut self,
        addr: SocketAddr,
        pool_id: PoolId,
        cursor: ChunkId,
        limit: u32,
    ) -> Result<Vec<ChunkId>, SnodeClientError> {
        match self.inner.list_pool_chunks(addr, pool_id, cursor, limit) {
            Ok(v) => Ok(v),
            Err(ref e) if is_transient_device_error(e) => {
                self.inner.list_pool_chunks(addr, pool_id, cursor, limit)
            }
            Err(e) => Err(e),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn list_pg_chunks_from_device(
        &mut self,
        addr: SocketAddr,
        pool_id: PoolId,
        pg_id: u64,
        pg_count: u64,
        encoding_filter: Option<u8>,
        cursor: ChunkId,
        limit: usize,
    ) -> Result<Vec<(ChunkId, u8)>, SnodeClientError> {
        match self.inner.list_pg_chunks_from_device(
            addr,
            pool_id,
            pg_id,
            pg_count,
            encoding_filter,
            cursor,
            limit,
        ) {
            Ok(v) => Ok(v),
            Err(ref e) if is_transient_device_error(e) => self.inner.list_pg_chunks_from_device(
                addr,
                pool_id,
                pg_id,
                pg_count,
                encoding_filter,
                cursor,
                limit,
            ),
            Err(e) => Err(e),
        }
    }

    fn retry_device_stale<T, F>(&mut self, mut f: F) -> Result<T, SnodeClientError>
    where
        F: FnMut(&mut Self) -> Result<T, SnodeClientError>,
    {
        for attempt in 0..4 {
            match f(self) {
                Ok(v) => return Ok(v),
                Err(ref e) if is_stale_epoch(e) && self.has_cnode() && attempt < 3 => {
                    self.refresh_map()?;
                }
                Err(e) => return Err(e),
            }
        }
        unreachable!()
    }

    pub fn retag_chunk_on_device(
        &mut self,
        addr: SocketAddr,
        pool_id: PoolId,
        chunk_id: ChunkId,
        encoding_id: u8,
    ) -> Result<(), SnodeClientError> {
        self.retry_device_stale(|s| {
            s.inner
                .retag_chunk_on_device(addr, pool_id, chunk_id, encoding_id)
        })
    }

    /// Return the sorted, deduplicated union of all chunk IDs in `pool_id` across
    /// every matching non-`Out` device in the cluster. Fails closed if any
    /// matching device belongs to a `Down` node or is unreachable.
    pub fn list_all_pool_chunks(
        &mut self,
        pool_id: PoolId,
    ) -> Result<Vec<ChunkId>, SnodeClientError> {
        const PAGE_LIMIT: u32 = 1024;
        self.refresh_map()?;

        let pool_policy = self
            .inner
            .map()
            .pools
            .get(&pool_id)
            .ok_or(cnode::placement::PlacementError::UnknownPool(pool_id))?
            .policy
            .clone();

        let mut addrs: Vec<SocketAddr> = Vec::new();
        for node in self.inner.map().nodes.values() {
            let matching_devs: Vec<_> = node
                .devices
                .values()
                .filter(|d| {
                    d.state != cnode::map::DeviceState::Out
                        && pool_policy
                            .device_class
                            .map(|want| d.caps.device_class == want)
                            .unwrap_or(true)
                })
                .collect();
            if matching_devs.is_empty() {
                continue;
            }
            if node.state == cnode::map::NodeState::Down {
                return Err(SnodeClientError::AllReplicasFailed {
                    chunk_id: 0,
                    last_error: format!(
                        "node {} ({}) is Down with {} matching non-Out device(s) for pool {pool_id}",
                        node.node_id,
                        node.addr,
                        matching_devs.len()
                    ),
                    last_status_code: None,
                });
            }
            for dev in matching_devs {
                let ip: IpAddr = node.addr.parse().map_err(|e: std::net::AddrParseError| {
                    SnodeClientError::InvalidAddr {
                        addr: node.addr.clone(),
                        port: dev.udp_port,
                        message: e.to_string(),
                    }
                })?;
                let sock = SocketAddr::new(ip, dev.udp_port);
                if !addrs.contains(&sock) {
                    addrs.push(sock);
                }
            }
        }

        let mut all_ids: BTreeSet<ChunkId> = BTreeSet::new();
        for addr in addrs {
            let mut cursor: ChunkId = 0;
            loop {
                let page = self.list_pool_chunks(addr, pool_id, cursor, PAGE_LIMIT)?;
                let page_len = page.len();
                let last_id = page.last().copied();
                all_ids.extend(page);
                if (page_len as u32) < PAGE_LIMIT {
                    break;
                }
                let Some(last) = last_id else {
                    break;
                };
                match next_pool_list_cursor(cursor, last)? {
                    Some(next) => cursor = next,
                    None => break,
                }
            }
        }
        Ok(all_ids.into_iter().collect())
    }

    pub fn get_from_device(
        &mut self,
        addr: SocketAddr,
        pool_id: PoolId,
        chunk_id: ChunkId,
    ) -> Result<Vec<u8>, SnodeClientError> {
        self.inner.get_from_device(addr, pool_id, chunk_id)
    }

    pub fn get_versioned_from_device(
        &mut self,
        addr: SocketAddr,
        pool_id: PoolId,
        chunk_id: ChunkId,
    ) -> Result<((u64, u32), Vec<u8>), SnodeClientError> {
        self.inner
            .get_versioned_from_device(addr, pool_id, chunk_id)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn put_versioned_to_device(
        &mut self,
        addr: SocketAddr,
        pool_id: PoolId,
        chunk_id: ChunkId,
        ver_epoch: u64,
        ver_seq: u32,
        encoding_id: u8,
        data: &[u8],
    ) -> Result<(), SnodeClientError> {
        self.retry_device_stale(|s| {
            s.inner.put_versioned_to_device(
                addr,
                pool_id,
                chunk_id,
                ver_epoch,
                ver_seq,
                encoding_id,
                data,
            )
        })
    }

    pub fn get_range_from_device(
        &mut self,
        addr: SocketAddr,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
    ) -> Result<Vec<u8>, SnodeClientError> {
        self.inner
            .get_range_from_device(addr, pool_id, chunk_id, offset, len)
    }

    pub fn put_to_device(
        &mut self,
        addr: SocketAddr,
        pool_id: PoolId,
        chunk_id: ChunkId,
        encoding_id: u8,
        data: &[u8],
    ) -> Result<(), SnodeClientError> {
        self.retry_device_stale(|s| {
            s.inner
                .put_to_device(addr, pool_id, chunk_id, encoding_id, data)
        })
    }

    pub fn delete_from_device(
        &mut self,
        addr: SocketAddr,
        pool_id: PoolId,
        chunk_id: ChunkId,
    ) -> Result<(), SnodeClientError> {
        self.retry_device_stale(|s| s.inner.delete_from_device(addr, pool_id, chunk_id))
    }
}
