//! Async metadata-only encoding update and delete submission paths for
//! `LaneExtentStore`.

use std::io;

use crate::device::FlushPolicy;
use crate::extent_alloc::ExtentList;

use super::{
    AwaitingSyncOp, ChunkExtentMeta, ChunkId, ExtentSubmit, KeyOpKind, KeyOpState,
    KeyPipelineEntry, LaneExtentStore, PendingMetaUpdate,
};

impl LaneExtentStore {
    /// Async zero-copy metadata-only update of a chunk's `encoding_id` in `(shard, pool_id)`.
    /// Preserves `len`, `sealed`, `crc`, `extents`, `block_extents`, and `version`.
    /// Returns `WouldBlock` while any write or RMW append is in flight for the chunk.
    pub fn submit_set_encoding_id_in_pool(
        &mut self,
        shard: u16,
        pool_id: u32,
        chunk_id: ChunkId,
        encoding_id: u8,
    ) -> io::Result<ExtentSubmit> {
        if encoding_id == super::ENCODING_ID_ANY {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "encoding_id 0xFF is reserved",
            ));
        }
        self.shard(shard)?.check_headroom()?;
        let key = (shard, pool_id, chunk_id);
        if self.key_has_inflight(&key) || self.key_has_rmw_pending(&key) {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "chunk has pending in-flight write",
            ));
        }
        let prev_meta = self
            .index
            .get(&key)
            .cloned()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "chunk not found"))?;
        let new_len = prev_meta.len;
        let is_durable = matches!(
            self.flush_policy,
            FlushPolicy::Fsync | FlushPolicy::Durable { .. }
        );
        if prev_meta.encoding_id == encoding_id {
            return Ok(if is_durable && !self.awaiting_sync.is_empty() {
                let tok = self.alloc_synth_token();
                self.awaiting_sync.push(AwaitingSyncOp {
                    token: tok,
                    new_len,
                });
                ExtentSubmit::Pending(tok)
            } else {
                ExtentSubmit::Done(Ok(new_len))
            });
        }
        let mut meta = prev_meta.clone();
        meta.encoding_id = encoding_id;
        self.mdb_put_in_pool(shard, pool_id, chunk_id, &meta)?;
        self.index_insert(key, meta);
        self.dirty = true;

        Ok(if is_durable {
            let tok = self.alloc_synth_token();
            self.awaiting_sync.push(AwaitingSyncOp {
                token: tok,
                new_len,
            });
            ExtentSubmit::Pending(tok)
        } else {
            ExtentSubmit::Done(Ok(new_len))
        })
    }

    /// Async delete in `(shard, pool_id)`. Queues behind any `InFlight` op on
    /// the same key; applies immediately when no earlier op is in flight.
    pub fn submit_delete_in_pool(
        &mut self,
        shard: u16,
        pool_id: u32,
        chunk_id: ChunkId,
    ) -> io::Result<ExtentSubmit> {
        let key = (shard, pool_id, chunk_id);
        let removed = self
            .index_remove(&key)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "chunk not found"))?;
        self.tail_cache_remove(&key);
        let is_durable = matches!(
            self.flush_policy,
            FlushPolicy::Fsync | FlushPolicy::Durable { .. }
        );

        if self.key_has_inflight(&key) {
            self.dirty = true;
            let tok = self.alloc_synth_token();
            let old_legacy = removed.extents.clone();
            let old_blocks = removed.block_extents.clone();
            self.pipeline_push(
                key,
                Some(removed.clone()),
                KeyPipelineEntry {
                    op_token: tok,
                    kind: KeyOpKind::Delete,
                    state: KeyOpState::Succeeded,
                    meta_update: Some(PendingMetaUpdate {
                        shard,
                        pool_id,
                        chunk_id,
                        meta: ChunkExtentMeta::default(),
                        prev_meta: Some(removed),
                        old_legacy,
                        old_blocks,
                        is_delete: true,
                    }),
                    new_len: 1,
                    sync_token: if is_durable { Some(tok) } else { None },
                    is_durable_wait: is_durable,
                    owned_blocks: ExtentList::empty(),
                    owned_units: Vec::new(),
                },
            );
            return Ok(ExtentSubmit::Pending(tok));
        }

        if let Err(e) = self.mdb_delete_in_pool(shard, pool_id, chunk_id) {
            self.index_insert(key, removed);
            return Err(e);
        }
        self.retired_pending.push_blocks(removed.block_extents);
        self.retired_pending.push_legacy(removed.extents);
        self.dirty = true;

        Ok(if is_durable {
            let tok = self.alloc_synth_token();
            self.awaiting_sync.push(AwaitingSyncOp {
                token: tok,
                new_len: 1,
            });
            ExtentSubmit::Pending(tok)
        } else {
            ExtentSubmit::Done(Ok(1))
        })
    }
}
