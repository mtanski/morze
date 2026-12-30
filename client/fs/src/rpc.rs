//! `lfsnode` discovery, typed shard failover, and blocking [`FsMachine`] adapter.

use std::net::SocketAddr;

use morze_cnode_client::{CnodeOp, CnodeOutcome};
use morze_lfs_proto::model::FsShardId;
use morze_lfs_proto::wire::{
    FsRequest, FsResponse, LfsNodeInfo, LfsStatus, CODE_NOT_OWNER, OP_LFS_STATUS,
};

use crate::fs_machine::{
    CallShardMachine, DiscoverNodesMachine, FsMachine, FsNeed, FsResume, FsSnodeOp, FsSnodeResult,
    FsStep,
};
use crate::{FsClient, FsClientError};

/// Returns `true` only for typed shard-ownership/frozen RPC status codes.
///
/// Never inspects error message strings.
#[inline]
pub(crate) fn is_failover_rpc_code(code: u16) -> bool {
    code == CODE_NOT_OWNER
}

impl FsClient {
    /// Drive any runtime-agnostic [`FsMachine`] synchronously on this client.
    pub(crate) fn run_machine<T, M: FsMachine<T>>(
        &mut self,
        mut machine: M,
    ) -> Result<T, FsClientError> {
        let mut step = machine.start(&mut self.routing);
        loop {
            match step {
                FsStep::Done(res) => return res,
                FsStep::Need(need) => {
                    let resume = match need {
                        FsNeed::Cnode(op) => FsResume::Cnode(self.exec_cnode_op(op)),
                        FsNeed::Snode(op) => FsResume::Snode(self.exec_snode_op(op)),
                        FsNeed::Lfs { addr, op, payload } => {
                            FsResume::Lfs(self.lfs.call_blocking(addr, op, payload))
                        }
                        FsNeed::RefreshSnodeMap => {
                            let _ = self.snode.refresh_map();
                            FsResume::MapRefreshed
                        }
                        FsNeed::EnsurePoolEncoding { pool_id, prot } => {
                            let has = self
                                .snode
                                .map()
                                .pools
                                .get(&pool_id)
                                .and_then(|p| p.encoding_id_for(&prot))
                                .is_some();
                            if !has {
                                let _ = self.snode.refresh_map();
                            }
                            FsResume::PoolEncodingChecked
                        }
                    };
                    step = machine.resume(resume, &mut self.routing);
                }
            }
        }
    }

    fn exec_cnode_op(&mut self, op: CnodeOp) -> CnodeOutcome {
        match op {
            CnodeOp::KvGet { key } => match self.cnode.kv_get(&key) {
                Ok(entry) => CnodeOutcome::KvGet(entry.map(|e| (key, e))),
                Err(e) => CnodeOutcome::Error(e),
            },
            CnodeOp::KvList {
                prefix,
                cursor,
                limit,
            } => match self.cnode.kv_list_page(&prefix, &cursor, limit) {
                Ok(resp) => CnodeOutcome::KvList {
                    entries: resp.entries,
                    next_cursor: if resp.has_more {
                        resp.next_cursor
                    } else {
                        String::new()
                    },
                },
                Err(e) => CnodeOutcome::Error(e),
            },
            CnodeOp::LeaseGet { key } => match self.cnode.lease_get(&key) {
                Ok(lease) => CnodeOutcome::LeaseGet(lease),
                Err(e) => CnodeOutcome::Error(e),
            },
            CnodeOp::Propose(cmd) => match self.cnode.propose(&cmd) {
                Ok(epoch) => CnodeOutcome::Proposed(epoch),
                Err(e) => CnodeOutcome::Error(e),
            },
            CnodeOp::GetMap { since_epoch } => match self.cnode.get_map(since_epoch) {
                Ok(map) => CnodeOutcome::Map(map),
                Err(e) => CnodeOutcome::Error(e),
            },
            other => CnodeOutcome::Error(morze_cnode_client::CnodeClientError::Proto(format!(
                "unsupported cnode op in FsClient: {other:?}"
            ))),
        }
    }

    fn exec_snode_op(&mut self, op: FsSnodeOp) -> FsSnodeResult {
        match op {
            FsSnodeOp::GetProtected {
                pool_id,
                chunk_id,
                prot,
            } => match self.snode.get_protected(pool_id, chunk_id, &prot) {
                Ok(bytes) => FsSnodeResult::Bytes(bytes),
                Err(e) => FsSnodeResult::Error(e),
            },
            FsSnodeOp::GetRangeProtected {
                pool_id,
                chunk_id,
                offset,
                len,
                prot,
            } => match self
                .snode
                .get_range_protected(pool_id, chunk_id, offset, len, &prot)
            {
                Ok(bytes) => FsSnodeResult::Bytes(bytes),
                Err(e) => FsSnodeResult::Error(e),
            },
            FsSnodeOp::PutProtected {
                pool_id,
                chunk_id,
                data,
                prot,
            } => match self.snode.put_protected(pool_id, chunk_id, &data, &prot) {
                Ok(_) => FsSnodeResult::PutOk,
                Err(e) => FsSnodeResult::Error(e),
            },
            FsSnodeOp::DeleteProtected {
                pool_id,
                chunk_id,
                prot,
            } => match self.snode.delete_protected(pool_id, chunk_id, &prot) {
                Ok(_) => FsSnodeResult::DeleteOk,
                Err(e) => FsSnodeResult::Error(e),
            },
        }
    }

    /// Discover registered `lfsnode` servers from `cnode` KV prefix `fs/nodes/`.
    pub fn discover_nodes(&mut self) -> Result<Vec<LfsNodeInfo>, FsClientError> {
        self.run_machine(DiscoverNodesMachine::new())
    }

    /// Query `OP_LFS_STATUS` from a specific `lfsnode` address.
    pub fn node_status(&mut self, addr: SocketAddr) -> Result<LfsStatus, FsClientError> {
        let body = self.call_addr(addr, OP_LFS_STATUS, &[])?;
        LfsStatus::from_capnp(&body).map_err(FsClientError::Fs)
    }

    pub(crate) fn call_shard(
        &mut self,
        shard_id: FsShardId,
        req: FsRequest,
    ) -> Result<FsResponse, FsClientError> {
        self.run_machine(CallShardMachine::new(shard_id, req))
    }

    pub(crate) fn call_addr(
        &mut self,
        addr: SocketAddr,
        op: u8,
        payload: &[u8],
    ) -> Result<Vec<u8>, FsClientError> {
        self.lfs.call_blocking(addr, op, payload.to_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use morze_lfs_proto::wire::CODE_FS_ERR;

    #[test]
    fn failover_triggers_strictly_on_typed_codes() {
        assert!(is_failover_rpc_code(CODE_NOT_OWNER));
        assert!(!is_failover_rpc_code(CODE_FS_ERR));
        assert!(!is_failover_rpc_code(morze_lfs_proto::wire::CODE_NOT_FOUND));
        assert!(!is_failover_rpc_code(morze_lfs_proto::wire::CODE_CONFLICT));

        // Verify CODE_FS_ERR never triggers failover regardless of message content.
        let spoofed = FsClientError::Rpc {
            code: CODE_FS_ERR,
            message: "shard 0 held by node 2".to_string(),
        };
        match spoofed {
            FsClientError::Rpc { code, .. } => assert!(!is_failover_rpc_code(code)),
            _ => unreachable!(),
        }
    }
}
