//! Sans-IO in-place erasure-coding re-encoding workflows.
//!
//! Both [`transcode_extent`] and [`add_parity_in_place`] follow a strict
//! write-before-commit, drop-after-commit order so that a crash at any point
//! leaves the data durable and allows idempotent retry.

use cnode::ChunkId;
use serde::{Deserialize, Serialize};

use crate::codec::{EcCodec, EcError, EcScheme};
use crate::stripe::{encode_stripe, pack_stripe};

/// Metadata descriptor for an in-place erasure-coded stripe group.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EcStripeGroup {
    pub data_chunks: Vec<ChunkId>,
    pub parity_chunks: Vec<ChunkId>,
    pub scheme: EcScheme,
}

/// Sans-IO chunk storage interface required by re-encoding workflows.
pub trait ReencodeStore {
    /// Reads the complete bytes of `chunk_id`.
    fn read_chunk(&self, chunk_id: ChunkId) -> Result<Vec<u8>, EcError>;

    /// Writes `data` to `chunk_id`. Implementations must be idempotent for
    /// retries of the same content.
    fn write_chunk(&mut self, chunk_id: ChunkId, data: &[u8]) -> Result<(), EcError>;

    /// Drops all replicas of `chunk_id` (must be idempotent if already dropped).
    fn drop_chunk_replicas(&mut self, chunk_id: ChunkId) -> Result<(), EcError>;

    /// Drops extra replicas of `chunk_id`, keeping at least `keep_replicas`
    /// durable copies (must be idempotent if already trimmed).
    fn drop_extra_replicas(
        &mut self,
        chunk_id: ChunkId,
        keep_replicas: usize,
    ) -> Result<(), EcError>;
}

/// Sans-IO metadata commit interface required by re-encoding workflows.
pub trait ReencodeMeta {
    /// Returns `true` if `old_chunk_id` has already been atomically swapped to `new_chunk_id`.
    fn extent_swapped(&self, old_chunk_id: ChunkId, new_chunk_id: ChunkId) -> bool;

    /// Atomically swaps the extent reference from `old_chunk_id` to `new_chunk_id`.
    /// Must be idempotent if the swap is already committed.
    fn swap_extent_chunk(
        &mut self,
        old_chunk_id: ChunkId,
        new_chunk_id: ChunkId,
    ) -> Result<(), EcError>;

    /// Returns `true` if a stripe group covering `data_chunks` is already committed.
    fn has_stripe_group(&self, data_chunks: &[ChunkId]) -> bool;

    /// Atomically commits `group` to durable metadata.
    /// Must be idempotent if the group is already committed.
    fn commit_stripe_group(&mut self, group: &EcStripeGroup) -> Result<(), EcError>;
}

/// Transcodes a sealed extent from `old_chunk_id` into a new `RS(k, m)` stripe
/// stored under `new_chunk_id`:
///
/// 1. Read sealed source chunk `old_chunk_id`.
/// 2. Encode and write the packed `MZEC` stripe under `new_chunk_id`.
/// 3. Atomically swap metadata (`old_chunk_id -> new_chunk_id`).
/// 4. Drop replicas of `old_chunk_id` only after step 3 commits.
///
/// Safe to retry after a crash at any step.
pub fn transcode_extent(
    codec: &dyn EcCodec,
    store: &mut dyn ReencodeStore,
    meta: &mut dyn ReencodeMeta,
    old_chunk_id: ChunkId,
    new_chunk_id: ChunkId,
) -> Result<(), EcError> {
    if !meta.extent_swapped(old_chunk_id, new_chunk_id) {
        let source = store.read_chunk(old_chunk_id)?;
        let shards = encode_stripe(codec, &source)?;
        let packed = pack_stripe(&shards);
        store.write_chunk(new_chunk_id, &packed)?;
        meta.swap_extent_chunk(old_chunk_id, new_chunk_id)?;
    }

    store.drop_chunk_replicas(old_chunk_id)?;
    Ok(())
}

/// Adds `m` parity chunks in place to `k` existing replicated data chunks:
///
/// 1. Read `D_0..D_{k-1}`.
/// 2. Compute and write `m` parity chunks `P_0..P_{m-1}`.
/// 3. Atomically commit the [`EcStripeGroup`].
/// 4. Drop the extra `r - 1` replicas of each `D_i` (keeping 1 replica each).
///
/// Safe to retry after a crash at any step.
pub fn add_parity_in_place(
    codec: &dyn EcCodec,
    store: &mut dyn ReencodeStore,
    meta: &mut dyn ReencodeMeta,
    data_chunks: &[ChunkId],
    parity_chunks: &[ChunkId],
) -> Result<EcStripeGroup, EcError> {
    let k = codec.data_shards();
    let m = codec.parity_shards();
    if data_chunks.len() != k {
        return Err(EcError::ShardCountMismatch {
            expected: k,
            got: data_chunks.len(),
        });
    }
    if parity_chunks.len() != m {
        return Err(EcError::ShardCountMismatch {
            expected: m,
            got: parity_chunks.len(),
        });
    }

    let group = EcStripeGroup {
        data_chunks: data_chunks.to_vec(),
        parity_chunks: parity_chunks.to_vec(),
        scheme: codec.scheme(),
    };

    if !meta.has_stripe_group(data_chunks) {
        let mut data_bufs = Vec::with_capacity(k);
        let mut expected_len: Option<usize> = None;
        for &cid in data_chunks {
            let buf = store.read_chunk(cid)?;
            match expected_len {
                None => expected_len = Some(buf.len()),
                Some(len) if buf.len() != len => {
                    return Err(EcError::ShardLenMismatch {
                        expected: len,
                        got: buf.len(),
                    });
                }
                Some(_) => {}
            }
            data_bufs.push(buf);
        }

        let shard_len = expected_len.unwrap_or(0);
        let mut parity_bufs: Vec<Vec<u8>> = (0..m).map(|_| vec![0u8; shard_len]).collect();
        let data_refs: Vec<&[u8]> = data_bufs.iter().map(|v| v.as_slice()).collect();
        let mut parity_refs: Vec<&mut [u8]> =
            parity_bufs.iter_mut().map(|v| v.as_mut_slice()).collect();
        codec.encode(&data_refs, &mut parity_refs)?;

        for (&pid, buf) in parity_chunks.iter().zip(parity_bufs.iter()) {
            store.write_chunk(pid, buf)?;
        }

        meta.commit_stripe_group(&group)?;
    }

    for &cid in data_chunks {
        store.drop_extra_replicas(cid, 1)?;
    }

    Ok(group)
}
