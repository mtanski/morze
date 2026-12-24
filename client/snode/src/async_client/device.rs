//! Single-device admin and scrub RPC helpers for [`AsyncSnodeClient`].
//!
//! All calls reuse `AsyncSnodeClient`'s shared `peers` session map via
//! `submit_direct_op_at`, inheriting non-blocking `CODE_OVERLOADED` retry
//! backoff inside `poll_into` without any `sleep_overloaded_backoff`.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;

use cnode::map::{ChunkId, PoolId};
use morze_client_core::now_ms;
use shinkansen::bearer::Bearer;

use super::{AsyncSnodeClient, AsyncSnodeCompletion, AsyncSnodeOpId, AsyncSnodeOutcome};
use crate::{
    chunk_lane_for, decode_list_pg_response, decode_list_response, decode_versioned_reply,
    encode_key_payload, encode_list_pg_payload, encode_retag_payload, write_get_range_payload,
    write_put_payload, write_versioned_put_ver_payload, SnodeClientError, OP_POOL_DELETE,
    OP_POOL_GET, OP_POOL_GET_RANGE, OP_POOL_GET_VER, OP_POOL_LIST, OP_POOL_LIST_PG, OP_POOL_PUT,
    OP_POOL_PUT_VER, OP_POOL_RETAG,
};

impl<B: Bearer<Peer = SocketAddr>> AsyncSnodeClient<B> {
    pub(crate) fn lane_for_addr(&self, addr: SocketAddr, _pool_id: PoolId, chunk_id: ChunkId) -> u8 {
        let ip = addr.ip().to_string();
        let port = addr.port();
        for node in self.map.nodes.values() {
            if node.addr == ip {
                for dev in node.devices.values() {
                    if dev.udp_port == port {
                        return chunk_lane_for(
                            chunk_id,
                            dev.shard_count as usize,
                            dev.caps.lanes,
                        );
                    }
                }
            }
        }
        0
    }

    pub(crate) fn lanes_for_addr(&self, addr: SocketAddr) -> u8 {
        let ip = addr.ip().to_string();
        let port = addr.port();
        for node in self.map.nodes.values() {
            if node.addr == ip {
                for dev in node.devices.values() {
                    if dev.udp_port == port {
                        return dev.caps.lanes.max(1);
                    }
                }
            }
        }
        1
    }

    /// Drive `poll_into` until all submitted `op_ids` complete, returning their
    /// outcomes in matching order while deferring unrelated completions.
    pub(crate) fn poll_many_blocking(
        &mut self,
        op_ids: &[AsyncSnodeOpId],
    ) -> Vec<AsyncSnodeOutcome> {
        let n = op_ids.len();
        if n == 0 {
            return Vec::new();
        }
        let mut results: Vec<Option<AsyncSnodeOutcome>> = (0..n).map(|_| None).collect();
        let mut remaining = n;
        let mut backoff = morze_client_core::PollBackoff::new();
        let mut events: Vec<AsyncSnodeCompletion> = Vec::new();
        let mut deferred: Vec<AsyncSnodeCompletion> = Vec::new();
        let mut tick: usize = 0;
        let mut now = now_ms();
        while remaining > 0 {
            if tick == 0 {
                now = now_ms();
            }
            tick = (tick + 1) & (crate::POLL_CLOCK_STRIDE - 1);
            events.clear();
            self.poll_into(now, &mut events);
            for comp in events.drain(..) {
                if let Some(pos) = op_ids
                    .iter()
                    .enumerate()
                    .find(|&(i, &id)| id == comp.op_id && results[i].is_none())
                    .map(|(i, _)| i)
                {
                    results[pos] = Some(comp.outcome);
                    remaining -= 1;
                } else {
                    deferred.push(comp);
                }
            }
            if remaining > 0 && backoff.wait() {
                tick = 0;
            }
        }
        if !deferred.is_empty() {
            self.immediate_completions.append(&mut deferred);
        }
        results
            .into_iter()
            .map(|o| o.expect("all op_ids completed"))
            .collect()
    }

    fn call_direct_raw(
        &mut self,
        addr: SocketAddr,
        lane: u8,
        op_code: u8,
        payload: Vec<u8>,
    ) -> Result<Vec<u8>, SnodeClientError> {
        let op_id = self.submit_direct_op_at((addr, lane), op_code, self.map.map_epoch, payload, now_ms())?;
        match self.poll_op_blocking(op_id) {
            AsyncSnodeOutcome::GetOk { data } => Ok(data),
            AsyncSnodeOutcome::Error(err) => Err(err),
            _ => Err(SnodeClientError::UnexpectedReply("expected GetOk")),
        }
    }

    /// List chunk IDs stored on a single `snode` device for `pool_id`.
    /// Queries all lanes concurrently on multi-lane devices and merges in
    /// ascending native `u128` order, capped at `limit`.
    pub fn list_pool_chunks(
        &mut self,
        addr: SocketAddr,
        pool_id: PoolId,
        cursor: ChunkId,
        limit: u32,
    ) -> Result<Vec<ChunkId>, SnodeClientError> {
        let mut payload = [0u8; 24];
        payload[0..4].copy_from_slice(&pool_id.to_le_bytes());
        payload[4..20].copy_from_slice(&cursor.to_le_bytes());
        payload[20..24].copy_from_slice(&limit.to_le_bytes());
        let lanes = self.lanes_for_addr(addr);
        if lanes <= 1 {
            let body = self.call_direct_raw(addr, 0, OP_POOL_LIST, payload.to_vec())?;
            return decode_list_response(&body);
        }
        let ts = now_ms();
        let epoch = self.map.map_epoch;
        let mut op_ids = Vec::with_capacity(lanes as usize);
        for lane in 0..lanes {
            let id = self.submit_direct_op_at((addr, lane), OP_POOL_LIST, epoch, payload.to_vec(), ts)?;
            op_ids.push(id);
        }
        let outcomes = self.poll_many_blocking(&op_ids);
        let mut merged: BTreeSet<ChunkId> = BTreeSet::new();
        for outcome in outcomes {
            let body = match outcome {
                AsyncSnodeOutcome::GetOk { data } => data,
                AsyncSnodeOutcome::Error(err) => return Err(err),
                _ => return Err(SnodeClientError::UnexpectedReply("expected GetOk")),
            };
            merged.extend(decode_list_response(&body)?);
        }
        Ok(merged.into_iter().take(limit as usize).collect())
    }

    /// List `(chunk_id, encoding_id)` pairs stored on a single `snode` device
    /// for `(pool_id, pg_id)` with optional `encoding_filter`, strictly ascending
    /// by native `u128` `chunk_id > cursor`, capped at `limit`.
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
        let clamped_limit = limit.min(1024);
        let payload = encode_list_pg_payload(
            pool_id,
            pg_id,
            pg_count,
            encoding_filter,
            cursor,
            clamped_limit as u32,
        );
        let lanes = self.lanes_for_addr(addr);
        if lanes <= 1 {
            let body = self.call_direct_raw(addr, 0, OP_POOL_LIST_PG, payload.to_vec())?;
            return decode_list_pg_response(&body);
        }
        let ts = now_ms();
        let epoch = self.map.map_epoch;
        let mut op_ids = Vec::with_capacity(lanes as usize);
        for lane in 0..lanes {
            let id =
                self.submit_direct_op_at((addr, lane), OP_POOL_LIST_PG, epoch, payload.to_vec(), ts)?;
            op_ids.push(id);
        }
        let outcomes = self.poll_many_blocking(&op_ids);
        let mut merged: BTreeMap<ChunkId, u8> = BTreeMap::new();
        for outcome in outcomes {
            let body = match outcome {
                AsyncSnodeOutcome::GetOk { data } => data,
                AsyncSnodeOutcome::Error(err) => return Err(err),
                _ => return Err(SnodeClientError::UnexpectedReply("expected GetOk")),
            };
            for (cid, enc) in decode_list_pg_response(&body)? {
                merged.insert(cid, enc);
            }
        }
        Ok(merged.into_iter().take(clamped_limit).collect())
    }

    /// Zero-copy metadata-only update of a chunk's `encoding_id` on `addr`.
    pub fn retag_chunk_on_device(
        &mut self,
        addr: SocketAddr,
        pool_id: PoolId,
        chunk_id: ChunkId,
        encoding_id: u8,
    ) -> Result<(), SnodeClientError> {
        let payload = encode_retag_payload(pool_id, chunk_id, encoding_id);
        let lane = self.lane_for_addr(addr, pool_id, chunk_id);
        let _ = self.call_direct_raw(addr, lane, OP_POOL_RETAG, payload.to_vec())?;
        Ok(())
    }

    /// Fetch raw chunk bytes directly from a single `snode` device.
    pub fn get_from_device(
        &mut self,
        addr: SocketAddr,
        pool_id: PoolId,
        chunk_id: ChunkId,
    ) -> Result<Vec<u8>, SnodeClientError> {
        let payload = encode_key_payload(pool_id, chunk_id);
        let lane = self.lane_for_addr(addr, pool_id, chunk_id);
        self.call_direct_raw(addr, lane, OP_POOL_GET, payload.to_vec())
    }

    /// Fetch versioned chunk metadata and raw body directly from a single
    /// `snode` device via `OP_POOL_GET_VER` (`0x1D`).
    pub fn get_versioned_from_device(
        &mut self,
        addr: SocketAddr,
        pool_id: PoolId,
        chunk_id: ChunkId,
    ) -> Result<((u64, u32), Vec<u8>), SnodeClientError> {
        let payload = encode_key_payload(pool_id, chunk_id);
        let lane = self.lane_for_addr(addr, pool_id, chunk_id);
        let wire = self.call_direct_raw(addr, lane, OP_POOL_GET_VER, payload.to_vec())?;
        let (ver, raw) = decode_versioned_reply(&wire)?;
        Ok((ver, raw.to_vec()))
    }

    /// Write versioned chunk bytes directly to a single `snode` device via
    /// `OP_POOL_PUT_VER` (`0x1C`).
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
        let mut payload = Vec::with_capacity(33 + data.len());
        write_versioned_put_ver_payload(
            &mut payload,
            pool_id,
            chunk_id,
            ver_epoch,
            ver_seq,
            encoding_id,
            data,
        );
        let lane = self.lane_for_addr(addr, pool_id, chunk_id);
        let _ = self.call_direct_raw(addr, lane, OP_POOL_PUT_VER, payload)?;
        Ok(())
    }

    /// Fetch a byte range directly from a single `snode` device.
    pub fn get_range_from_device(
        &mut self,
        addr: SocketAddr,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: u32,
    ) -> Result<Vec<u8>, SnodeClientError> {
        let mut payload = Vec::with_capacity(32);
        write_get_range_payload(&mut payload, pool_id, chunk_id, offset, len);
        let lane = self.lane_for_addr(addr, pool_id, chunk_id);
        self.call_direct_raw(addr, lane, OP_POOL_GET_RANGE, payload)
    }

    /// Write raw chunk bytes directly to a single `snode` device.
    pub fn put_to_device(
        &mut self,
        addr: SocketAddr,
        pool_id: PoolId,
        chunk_id: ChunkId,
        encoding_id: u8,
        data: &[u8],
    ) -> Result<(), SnodeClientError> {
        let mut payload = Vec::with_capacity(21 + data.len());
        write_put_payload(&mut payload, pool_id, chunk_id, encoding_id, data);
        let lane = self.lane_for_addr(addr, pool_id, chunk_id);
        let _ = self.call_direct_raw(addr, lane, OP_POOL_PUT, payload)?;
        Ok(())
    }

    /// Delete a chunk directly from a single `snode` device.
    pub fn delete_from_device(
        &mut self,
        addr: SocketAddr,
        pool_id: PoolId,
        chunk_id: ChunkId,
    ) -> Result<(), SnodeClientError> {
        let payload = encode_key_payload(pool_id, chunk_id);
        let lane = self.lane_for_addr(addr, pool_id, chunk_id);
        let _ = self.call_direct_raw(addr, lane, OP_POOL_DELETE, payload.to_vec())?;
        Ok(())
    }
}
