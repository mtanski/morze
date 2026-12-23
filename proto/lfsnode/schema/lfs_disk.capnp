@0xe4f7a9c2b3d10855;

# Dense (packed) Cap'n Proto schema for all lfsnode durable & coordinator KV records.
# Append-only field numbering (@0, @1, ...) guarantees forward & backward compatibility.

enum InodeKind {
  dir @0;
  file @1;
}

enum AppendCommitMode {
  perFlush @0;
  onSealOrRollover @1;
}

enum CompressionMode {
  none @0;
  lz4 @1;
  zstd @2;
}

struct WriteMode {
  union {
    rollingAppend @0 :UInt64; # target_chunk_bytes
    tailAppend @1 :UInt64;    # max_chunk_bytes
  }
}

struct FsProtectionSpec {
  union {
    replicate @0 :Replicate;
    ec @1 :Ec;
    compose @2 :Compose;
    uniformLrc @3 :UniformLrc;
  }

  struct Replicate {
    n @0 :UInt8;
    w @1 :UInt8;
  }

  struct Ec {
    k @0 :UInt8;
    m @1 :UInt8;
    stripeUnit @2 :UInt32;
  }

  struct Compose {
    tail @0 :FsProtectionSpec;
    body @1 :FsProtectionSpec;
  }

  struct UniformLrc {
    k @0 :UInt8;
    l @1 :UInt8;
    g @2 :UInt8;
    stripeUnit @3 :UInt32;
  }
}

struct DirSettings {
  hasPoolId @0 :Bool;
  poolId @1 :UInt32;
  defaultProtection @2 :FsProtectionSpec;
  defaultWriteMode @3 :WriteMode;
  hasCommitMode @4 :Bool;
  commitMode @5 :AppendCommitMode;
  hasCompression @6 :Bool;
  compression @7 :CompressionMode;
  hasSplitThreshold @8 :Bool;
  splitThreshold @9 :UInt64;
  hasMergeThreshold @10 :Bool;
  mergeThreshold @11 :UInt64;
}

struct XattrEntry {
  key @0 :Text;
  value @1 :Data;
}

struct InodeMeta {
  uid @0 :UInt32;
  gid @1 :UInt32;
  mode @2 :UInt16;
  size @3 :UInt64;
  ctimeMs @4 :UInt64;
  mtimeMs @5 :UInt64;
  xattrs @6 :List(XattrEntry);
}

struct FileExtent {
  fileOffset @0 :UInt64;
  len @1 :UInt64;
  poolId @2 :UInt32;
  chunkId @3 :Data; # 16 bytes
  chunkOffset @4 :UInt64;
  protection @5 :FsProtectionSpec;
  sealed @6 :Bool;
  shared @7 :Bool;
}

struct DirEntry {
  union {
    inode @0 :UInt64;
    delegation @1 :Delegation;
  }

  struct Delegation {
    childShard @0 :UInt64;
    childRootInode @1 :UInt64;
  }
}

struct DirEntryKv {
  parent @0 :UInt64;
  name @1 :Text;
  entry @2 :DirEntry;
}

struct Inode {
  id @0 :UInt64;
  hasParent @1 :Bool;
  parent @2 :UInt64;
  kind @3 :InodeKind;
  meta @4 :InodeMeta;
  settings @5 :DirSettings;
  extents @6 :List(FileExtent);
  nlink @7 :UInt32;
}

struct WalOp {
  union {
    mkdir @0 :CreateOp;
    create @1 :CreateOp;
    unlink @2 :RemoveOp;
    rmdir @3 :RemoveOp;
    rename @4 :RenameOp;
    setPerms @5 :SetPermsOp;
    setDirSettings @6 :SetDirSettingsOp;
    commitRollingAppend @7 :CommitRollingAppendOp;
    commitTailAppend @8 :CommitTailAppendOp;
    sealFile @9 :SealFileOp;
    replaceExtents @10 :ReplaceExtentsOp;
    installDelegation @11 :InstallDelegationOp;
    removeDelegationAndImport @12 :RemoveDelegationAndImportOp;
    hardlink @13 :HardlinkOp;
    reflink @14 :ReflinkOp;
    markExtentsShared @15 :MarkExtentsSharedOp;
    createReflink @16 :CreateReflinkOp;
  }

  struct CreateOp {
    parent @0 :UInt64;
    name @1 :Text;
    inode @2 :UInt64;
    meta @3 :InodeMeta;
    settings @4 :DirSettings;
  }

  struct RemoveOp {
    parent @0 :UInt64;
    name @1 :Text;
    inode @2 :UInt64;
  }

  struct RenameOp {
    srcParent @0 :UInt64;
    srcName @1 :Text;
    dstParent @2 :UInt64;
    dstName @3 :Text;
    inode @4 :UInt64;
    nowMs @5 :UInt64;
    hasReplacedInode @6 :Bool;
    replacedInode @7 :UInt64;
  }

  struct SetPermsOp {
    inode @0 :UInt64;
    uid @1 :UInt32;
    gid @2 :UInt32;
    mode @3 :UInt16;
    nowMs @4 :UInt64;
  }

  struct SetDirSettingsOp {
    inode @0 :UInt64;
    settings @1 :DirSettings;
    nowMs @2 :UInt64;
  }

  struct CommitRollingAppendOp {
    inode @0 :UInt64;
    extent @1 :FileExtent;
    newSize @2 :UInt64;
    nowMs @3 :UInt64;
  }

  struct CommitTailAppendOp {
    inode @0 :UInt64;
    newTailLen @1 :UInt64;
    newSize @2 :UInt64;
    nowMs @3 :UInt64;
  }

  struct SealFileOp {
    inode @0 :UInt64;
    nowMs @1 :UInt64;
  }

  struct ReplaceExtentsOp {
    inode @0 :UInt64;
    expectedExtentsLen @1 :UInt64;
    newExtents @2 :List(FileExtent);
    nowMs @3 :UInt64;
  }

  struct InstallDelegationOp {
    parent @0 :UInt64;
    name @1 :Text;
    childShard @2 :UInt64;
    childRootInode @3 :UInt64;
    removedInodes @4 :List(UInt64);
  }

  struct RemoveDelegationAndImportOp {
    parent @0 :UInt64;
    name @1 :Text;
    inodes @2 :List(Inode);
    dirEntries @3 :List(DirEntryKv);
  }

  struct HardlinkOp {
    srcInode @0 :UInt64;
    dstParent @1 :UInt64;
    dstName @2 :Text;
    nowMs @3 :UInt64;
  }

  struct ReflinkOp {
    srcInode @0 :UInt64;
    dstParent @1 :UInt64;
    dstName @2 :Text;
    dstInode @3 :UInt64;
    srcOffset @4 :UInt64;
    hasLen @5 :Bool;
    len @6 :UInt64;
    nowMs @7 :UInt64;
  }

  struct MarkExtentsSharedOp {
    inode @0 :UInt64;
    nowMs @1 :UInt64;
  }

  struct CreateReflinkOp {
    parent @0 :UInt64;
    name @1 :Text;
    inode @2 :UInt64;
    meta @3 :InodeMeta;
    extents @4 :List(FileExtent);
    nowMs @5 :UInt64;
  }
}

struct ShardCheckpoint {
  shardId @0 :UInt64;
  rootInode @1 :UInt64;
  appliedLsn @2 :UInt64;
  nextInode @3 :UInt64;
  inodeHi @4 :UInt64;
  inodes @5 :List(Inode);
  dirEntries @6 :List(DirEntryKv);
}

enum ShardState {
  active @0;
  splitting @1;
  merging @2;
  dissolved @3;
}

struct FsShardRecord {
  shardId @0 :UInt64;
  rootInode @1 :UInt64;
  hasParentShard @2 :Bool;
  parentShard @3 :UInt64;
  hasLeaderLfsnode @4 :Bool;
  leaderLfsnode @5 :UInt64;
  leaseEpoch @6 :UInt64;
  leaseUntilMs @7 :UInt64;
  state @8 :ShardState;
  metaPoolId @9 :UInt32;
  hasCheckpointChunk @10 :Bool;
  checkpointChunk @11 :Data; # 16 bytes
  appliedLsn @12 :UInt64;
  nextInodeLo @13 :UInt64;
  nextInodeHi @14 :UInt64;
  mergeDeadlineMs @15 :UInt64;
}

struct LsmWalState {
  chunkId @0 :Data; # 16 bytes
  seq @1 :UInt64;
}

struct SegmentMeta {
  segId @0 :UInt64;
  poolId @1 :UInt32;
  chunkId @2 :Data; # 16 bytes
  startLsn @3 :UInt64;
  hasEndLsn @4 :Bool;
  endLsn @5 :UInt64;
  byteLen @6 :UInt64;
  sealed @7 :Bool;
}

struct LogManifest {
  logName @0 :Text;
  epoch @1 :UInt64;
  nextSegId @2 :UInt64;
  trimmedLsn @3 :UInt64;
  segments @4 :List(SegmentMeta);
}

struct LfsNodeInfo {
  nodeId @0 :UInt64;
  addr @1 :Text;
  laneAddrs @2 :List(Text);
}
