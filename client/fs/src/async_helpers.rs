//! Shared routing, extent-assembly, and session-setup helpers used by both
//! [`crate::fiber`] and [`crate::tokio_client`].

use std::collections::BTreeMap;
use std::net::SocketAddr;

use cnode::kv::KvEntry;
use cnode::map::ProtectionSpec;
use cnode::wire::Anchor;
use cnode::{ChunkId, ChunkIdAllocator, ChunkKind};
use morze_lfs_proto::model::{FileExtent, FsProtectionSpec, FsShardId, Inode};
use morze_lfs_proto::wire::LfsNodeInfo;
use morze_snode_client::{SnodeClientError, CODE_STALE_EPOCH};
use shinkansen::bearer::Bearer;
use shinkansen::client::Session;
use shinkansen::config::Limits;

use crate::{mint_client_id, seed_next_req_id, FsClientError};

pub(crate) const STREAM_THRESHOLD: usize = 8192;
pub(crate) const KV_LIST_LIMIT: u32 = 4096;
pub(crate) const MAX_FILE_READ_BYTES: u64 = 256 * 1024 * 1024;

/// Returns `true` only when `lfsnode` definitively rejected a mutation with a
/// typed RPC error status (safe to roll back a newly written chunk).
#[inline]
pub(crate) fn is_definitive_reject(err: &FsClientError) -> bool {
    matches!(err, FsClientError::Rpc { .. })
}

pub(crate) fn checked_file_alloc_len(size: u64) -> Result<usize, FsClientError> {
    if size > MAX_FILE_READ_BYTES {
        return Err(FsClientError::Fs(format!(
            "file size {size} exceeds max read buffer {MAX_FILE_READ_BYTES}"
        )));
    }
    usize::try_from(size)
        .map_err(|_| FsClientError::Fs(format!("file size {size} does not fit in usize")))
}

pub(crate) struct FsSharedRouting {
    pub(crate) nodes: BTreeMap<u64, SocketAddr>,
    pub(crate) node_lanes: BTreeMap<u64, Vec<SocketAddr>>,
    pub(crate) shard_owners: BTreeMap<FsShardId, SocketAddr>,
    pub(crate) chunk_alloc: ChunkIdAllocator,
    pub(crate) client_id: u128,
    pub(crate) next_req_id: u64,
}

impl FsSharedRouting {
    pub(crate) fn new() -> Self {
        Self {
            nodes: BTreeMap::new(),
            node_lanes: BTreeMap::new(),
            shard_owners: BTreeMap::new(),
            chunk_alloc: ChunkIdAllocator::new(ChunkKind::DataExtent),
            client_id: mint_client_id(),
            next_req_id: seed_next_req_id(),
        }
    }

    pub(crate) fn next_req_id(&mut self) -> u64 {
        let id = self.next_req_id;
        self.next_req_id = self.next_req_id.wrapping_add(1).max(1);
        id
    }

    pub(crate) fn next_chunk_id(&mut self, prot: &ProtectionSpec) -> ChunkId {
        let id = self.chunk_alloc.alloc();
        match prot {
            ProtectionSpec::Ec { .. } | ProtectionSpec::UniformLrc { .. } => {
                cnode::encode_chunk_id(
                    ChunkKind::ColdPack,
                    cnode::chunk_placement_set_hint(id),
                    cnode::chunk_instance_id(id),
                    cnode::chunk_seq(id),
                )
            }
            ProtectionSpec::Replicate { .. } => id,
        }
    }

    pub(crate) fn owner_addr(&self, node_id: u64, shard_id: FsShardId) -> Option<SocketAddr> {
        if let Some(lanes) = self.node_lanes.get(&node_id) {
            if !lanes.is_empty() {
                return Some(lanes[(shard_id as usize) % lanes.len()]);
            }
        }
        self.nodes.get(&node_id).copied()
    }

    pub(crate) fn apply_discovered(&mut self, entries: Vec<(String, KvEntry)>) -> Vec<LfsNodeInfo> {
        let mut found = Vec::new();
        let mut nodes = BTreeMap::new();
        let mut node_lanes = BTreeMap::new();
        for (_key, entry) in entries {
            if let Ok(info) = morze_lfs_proto::disk_codec::decode_node_info_packed(&entry.value) {
                let Ok(addr) = info.addr.parse::<SocketAddr>() else {
                    continue;
                };
                let parsed_lanes: Vec<SocketAddr> = info
                    .lane_addrs
                    .iter()
                    .filter_map(|s| s.parse::<SocketAddr>().ok())
                    .collect();
                if !parsed_lanes.is_empty() {
                    node_lanes.insert(info.node_id, parsed_lanes);
                }
                nodes.insert(info.node_id, addr);
                found.push(info);
            }
        }
        self.nodes = nodes;
        self.node_lanes = node_lanes;
        found
    }
}

pub(crate) fn anchor_auth_bytes(anchor: &Anchor) -> Option<Vec<u8>> {
    anchor
        .auth_token
        .as_deref()
        .filter(|t| !t.is_empty())
        .map(|t| t.as_bytes().to_vec())
}

#[cfg(feature = "fiber")]
pub(crate) fn parse_anchor_addrs(anchor: &Anchor) -> Result<Vec<SocketAddr>, FsClientError> {
    if anchor.peers.is_empty() {
        return Err(FsClientError::Cnode(
            morze_cnode_client::CnodeClientError::NoPeers,
        ));
    }
    let mut out = Vec::with_capacity(anchor.peers.len());
    for peer in &anchor.peers {
        let addr = peer
            .addr
            .parse::<SocketAddr>()
            .map_err(|source| FsClientError::InvalidAddr {
                addr: peer.addr.clone(),
                source,
            })?;
        out.push(addr);
    }
    Ok(out)
}

pub(crate) fn configure_lfs_session<B: Bearer<Peer = SocketAddr>>(
    session: &mut Session<B>,
    auth_token: Option<&[u8]>,
) {
    let limits = Limits {
        max_outstanding_smalls: 256,
        ..Limits::default()
    };
    limits
        .validate()
        .expect("default limits with max_outstanding_smalls=256 are valid");
    session.set_limits(limits);
    session.set_auth_token(auth_token.map(|t| t.to_vec()));
}

pub(crate) fn is_stale_epoch_snode(err: &SnodeClientError) -> bool {
    matches!(
        err,
        SnodeClientError::Rpc { code, .. }
            | SnodeClientError::QuorumNotReached {
                last_status_code: Some(code),
                ..
            }
            | SnodeClientError::AllReplicasFailed {
                last_status_code: Some(code),
                ..
            }
            if *code == CODE_STALE_EPOCH
    )
}

pub(crate) fn copy_extent_into(
    out: &mut [u8],
    ext: &FileExtent,
    chunk: &[u8],
    path: &str,
) -> Result<(), FsClientError> {
    let start = usize::try_from(ext.chunk_offset).map_err(|_| {
        FsClientError::Fs(format!("extent chunk_offset overflow for chunk {}", ext.chunk_id))
    })?;
    let len = usize::try_from(ext.len).map_err(|_| {
        FsClientError::Fs(format!("extent len overflow for chunk {}", ext.chunk_id))
    })?;
    let end = start.checked_add(len).ok_or_else(|| {
        FsClientError::Fs(format!("extent range overflow for chunk {}", ext.chunk_id))
    })?;
    if end > chunk.len() {
        return Err(FsClientError::Fs(format!(
            "chunk {} too short: need {end}, got {}",
            ext.chunk_id,
            chunk.len()
        )));
    }
    let dst_start = usize::try_from(ext.file_offset).map_err(|_| {
        FsClientError::Fs(format!("extent file_offset overflow for chunk {}", ext.chunk_id))
    })?;
    let dst_end = dst_start.checked_add(len).ok_or_else(|| {
        FsClientError::Fs(format!(
            "extent file range overflow for chunk {}",
            ext.chunk_id
        ))
    })?;
    if dst_end > out.len() {
        return Err(FsClientError::Fs(format!(
            "extent out of bounds for '{path}': [{dst_start}..{dst_end}) > {}",
            out.len()
        )));
    }
    out[dst_start..dst_end].copy_from_slice(&chunk[start..end]);
    Ok(())
}

#[derive(Debug, Clone)]
pub(crate) struct OwnedRangeRead {
    pub(crate) pool_id: u32,
    pub(crate) chunk_id: ChunkId,
    pub(crate) protection: FsProtectionSpec,
    pub(crate) chunk_off: u64,
    pub(crate) req_len_u32: u32,
    pub(crate) dst_start: usize,
}

pub(crate) fn plan_range_reads_owned(
    ino: &Inode,
    offset: u64,
    len: usize,
) -> Result<(Vec<u8>, Vec<OwnedRangeRead>), FsClientError> {
    if offset >= ino.meta.size || len == 0 {
        return Ok((Vec::new(), Vec::new()));
    }
    let end = offset.saturating_add(len as u64).min(ino.meta.size);
    let out = vec![0u8; checked_file_alloc_len(end - offset)?];
    let mut plan = Vec::new();
    for ext in &ino.extents {
        if ext.len == 0 {
            continue;
        }
        let ext_start = ext.file_offset;
        let ext_end = ext.file_offset.checked_add(ext.len).ok_or_else(|| {
            FsClientError::Fs(format!("extent file range overflow for chunk {}", ext.chunk_id))
        })?;
        if ext_end <= offset || ext_start >= end {
            continue;
        }
        let req_start = offset.max(ext_start);
        let req_end = end.min(ext_end);
        let chunk_off = ext.chunk_offset.checked_add(req_start - ext_start).ok_or_else(|| {
            FsClientError::Fs(format!(
                "extent chunk offset overflow for chunk {}",
                ext.chunk_id
            ))
        })?;
        let req_len = (req_end - req_start) as usize;
        let req_len_u32 = u32::try_from(req_len).map_err(|_| {
            FsClientError::Fs(format!("range read length {req_len} exceeds u32::MAX"))
        })?;
        plan.push(OwnedRangeRead {
            pool_id: ext.pool_id,
            chunk_id: ext.chunk_id,
            protection: ext.protection.clone(),
            chunk_off,
            req_len_u32,
            dst_start: (req_start - offset) as usize,
        });
    }
    Ok((out, plan))
}
