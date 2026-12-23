//! Wire protocol constants and serialized RPC payloads for `lfsnode`,
//! re-exported from `morze-lfs-proto`.

pub use morze_lfs_proto::wire::*;

use crate::shard::SubtreeSnapshot;

impl From<SubtreeSnapshot> for SubtreeSnapshotWire {
    fn from(s: SubtreeSnapshot) -> Self {
        Self {
            child_shard: s.child_shard,
            child_root_inode: s.child_root_inode,
            applied_lsn: s.applied_lsn,
            inodes: s.inodes,
            dir_entries: s.dir_entries,
            chunks_to_gc: s.chunks_to_gc,
        }
    }
}

impl From<SubtreeSnapshotWire> for SubtreeSnapshot {
    fn from(s: SubtreeSnapshotWire) -> Self {
        Self {
            child_shard: s.child_shard,
            child_root_inode: s.child_root_inode,
            applied_lsn: s.applied_lsn,
            inodes: s.inodes,
            dir_entries: s.dir_entries,
            chunks_to_gc: s.chunks_to_gc,
        }
    }
}
