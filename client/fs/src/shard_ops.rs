//! Shard administration (`init_root`, `list_shards`, `list_nodes`, `split_dir`, `merge_shard`).

use cnode::map::{CnodeCommand, PoolId};
use cnode::{KvCompare, KvOp};
use morze_lfs_proto::model::{FsShardId, FsShardRecord, ShardState};
use morze_lfs_proto::wire::{FsRequest, FsResponse, LfsNodeInfo};

use crate::{FsClient, FsClientError, ROOT_INODE_ID, ROOT_SHARD_ID};

pub(crate) fn shard_key(shard_id: FsShardId) -> String {
    format!("fs/shards/{shard_id}")
}

pub(crate) fn lease_key(shard_id: FsShardId) -> String {
    format!("fs/leases/shard/{shard_id}")
}

pub(crate) fn format_merge_failure(
    child_shard: FsShardId,
    complete_err: &FsClientError,
    abort_res: Result<(), &FsClientError>,
) -> FsClientError {
    match abort_res {
        Ok(()) => FsClientError::Fs(format!(
            "CompleteMerge failed for child shard {child_shard} (rolled back via AbortMerge): {complete_err}"
        )),
        Err(abort_err) => FsClientError::Fs(format!(
            "CompleteMerge failed for child shard {child_shard}: {complete_err}; AbortMerge rollback also failed: {abort_err}"
        )),
    }
}

impl FsClient {
    /// Initialize the root filesystem shard (`shard 0`, inode `1`) in `cnode` KV.
    pub fn init_root(&mut self, meta_pool_id: PoolId) -> Result<(), FsClientError> {
        let key = shard_key(ROOT_SHARD_ID);
        let rec = FsShardRecord {
            shard_id: ROOT_SHARD_ID,
            root_inode: ROOT_INODE_ID,
            parent_shard: None,
            leader_lfsnode: None,
            lease_epoch: 0,
            lease_until_ms: 0,
            state: ShardState::Active,
            meta_pool_id,
            checkpoint_chunk: None,
            applied_lsn: 0,
            next_inode_lo: ROOT_INODE_ID + 1,
            next_inode_hi: 1u64 << 32,
            merge_deadline_ms: 0,
        };
        let value = morze_lfs_proto::disk_codec::encode_shard_record_packed(&rec)
            .map_err(FsClientError::Fs)?;
        self.cnode.propose(&CnodeCommand::KvTxn {
            compares: vec![KvCompare::NotExists(key.clone())],
            ops: vec![KvOp::Put {
                key,
                value,
                lease_key: Some(lease_key(ROOT_SHARD_ID)),
            }],
            now_ms: 0,
        })?;
        Ok(())
    }

    /// List all shards from `cnode` KV.
    pub fn list_shards(&mut self) -> Result<Vec<FsShardRecord>, FsClientError> {
        let entries = self.cnode.kv_list("fs/shards/")?;
        let mut out = Vec::new();
        for (k, entry) in entries {
            if let Some(rest) = k.strip_prefix("fs/shards/") {
                if rest.parse::<FsShardId>().is_ok() {
                    if let Ok(rec) =
                        morze_lfs_proto::disk_codec::decode_shard_record_packed(&entry.value)
                    {
                        out.push(rec);
                    }
                }
            }
        }
        Ok(out)
    }

    /// List all registered `lfsnode` servers from `cnode` KV.
    pub fn list_nodes(&mut self) -> Result<Vec<LfsNodeInfo>, FsClientError> {
        self.discover_nodes()
    }

    pub(crate) fn root_meta_pool_id(&mut self) -> Result<PoolId, FsClientError> {
        let shards = self.list_shards()?;
        shards
            .iter()
            .find(|s| s.shard_id == ROOT_SHARD_ID)
            .map(|s| s.meta_pool_id)
            .ok_or_else(|| FsClientError::Fs("root shard not initialized".to_string()))
    }

    /// Split a directory into a new delegated shard `child_shard`.
    pub fn split_dir(&mut self, path: &str, child_shard: FsShardId) -> Result<(), FsClientError> {
        self.split_shard(path, child_shard)
    }

    /// Split a directory into a new delegated shard `child_shard`.
    pub fn split_shard(&mut self, path: &str, child_shard: FsShardId) -> Result<(), FsClientError> {
        let (parent_shard, parent, name) = self.resolve_parent(path)?;
        match self.call_shard(
            parent_shard,
            FsRequest::SplitSubtree {
                shard_id: parent_shard,
                parent,
                name,
                child_shard_id: child_shard,
            },
        )? {
            FsResponse::SplitSubtree => Ok(()),
            _ => Err(FsClientError::UnexpectedReply("expected SplitSubtree")),
        }
    }

    /// Merge a delegated `child_shard` back into `parent_dir_path`/`name`.
    ///
    /// If `CompleteMerge` fails after `PrepareMerge` has frozen `child_shard`,
    /// automatically sends `FsRequest::AbortMerge` to unfreeze the child shard
    /// and attaches any rollback error to the returned error.
    pub fn merge_shard(
        &mut self,
        parent_dir_path: &str,
        name: &str,
        child_shard: FsShardId,
    ) -> Result<(), FsClientError> {
        let (parent_shard, parent) = self.resolve_path(parent_dir_path)?;
        let snapshot = match self.call_shard(
            child_shard,
            FsRequest::PrepareMerge {
                shard_id: child_shard,
                parent_shard_id: parent_shard,
            },
        )? {
            FsResponse::PrepareMerge(s) => s,
            _ => return Err(FsClientError::UnexpectedReply("expected PrepareMerge")),
        };

        let complete_res = self.call_shard(
            parent_shard,
            FsRequest::CompleteMerge {
                shard_id: parent_shard,
                parent,
                name: name.to_string(),
                snapshot,
            },
        );
        match complete_res {
            Ok(FsResponse::CompleteMerge) => Ok(()),
            Ok(_) => {
                let complete_err = FsClientError::UnexpectedReply("expected CompleteMerge");
                let abort_res = self.abort_merge_shard(child_shard, parent_shard);
                Err(format_merge_failure(
                    child_shard,
                    &complete_err,
                    abort_res.as_ref().map(|_| ()),
                ))
            }
            Err(complete_err) => {
                let abort_res = self.abort_merge_shard(child_shard, parent_shard);
                Err(format_merge_failure(
                    child_shard,
                    &complete_err,
                    abort_res.as_ref().map(|_| ()),
                ))
            }
        }
    }

    fn abort_merge_shard(
        &mut self,
        child_shard: FsShardId,
        parent_shard: FsShardId,
    ) -> Result<(), FsClientError> {
        match self.call_shard(
            child_shard,
            FsRequest::AbortMerge {
                shard_id: child_shard,
                parent_shard_id: parent_shard,
            },
        )? {
            FsResponse::AbortMerge => Ok(()),
            _ => Err(FsClientError::UnexpectedReply("expected AbortMerge")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn format_merge_failure_includes_rollback_status() {
        let complete_err = FsClientError::Fs("delegation mismatch".to_string());
        let ok_msg = format_merge_failure(7, &complete_err, Ok(())).to_string();
        assert!(ok_msg.contains("rolled back via AbortMerge"));
        assert!(ok_msg.contains("delegation mismatch"));

        let abort_err = FsClientError::Timeout(500);
        let both_msg = format_merge_failure(7, &complete_err, Err(&abort_err)).to_string();
        assert!(both_msg.contains("delegation mismatch"));
        assert!(both_msg.contains("AbortMerge rollback also failed"));
        assert!(both_msg.contains("500"));
    }
}
