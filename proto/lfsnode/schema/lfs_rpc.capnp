@0xd2c4e8a1b7f30946;

# Unpacked Cap'n Proto wire schema for lfsnode per-op RPCs.
# Each opcode (OP_LFS_*) carries one specific request/response root struct
# without a redundant outer union envelope.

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

struct ResolvedDirSettings {
  hasPoolId @0 :Bool;
  poolId @1 :UInt32;
  defaultProtection @2 :FsProtectionSpec;
  defaultWriteMode @3 :WriteMode;
  commitMode @4 :AppendCommitMode;
  compression @5 :CompressionMode;
  hasSplitThreshold @6 :Bool;
  splitThreshold @7 :UInt64;
  hasMergeThreshold @8 :Bool;
  mergeThreshold @9 :UInt64;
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

struct NamedDirEntry {
  name @0 :Text;
  entry @1 :DirEntry;
}

struct SubtreeDirEntry {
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

struct SubtreeSnapshot {
  childShard @0 :UInt64;
  childRootInode @1 :UInt64;
  inodes @2 :List(Inode);
  dirEntries @3 :List(SubtreeDirEntry);
  chunksToGc @4 :List(Data);
  appliedLsn @5 :UInt64;
}

struct LfsStatus {
  nodeId @0 :UInt64;
  addr @1 :Text;
  ownedShards @2 :List(UInt64);
  protocolVersion @3 :UInt32;
}

# ---------------------------------------------------------------------------
# Per-op request messages
# ---------------------------------------------------------------------------

struct LookupReq {
  shardId @0 :UInt64;
  parent @1 :UInt64;
  name @2 :Text;
}

struct StatReq {
  shardId @0 :UInt64;
  inode @1 :UInt64;
}

struct ReaddirReq {
  shardId @0 :UInt64;
  dir @1 :UInt64;
  cursor @2 :Text;
  limit @3 :UInt32;
}

struct MkdirReq {
  shardId @0 :UInt64;
  parent @1 :UInt64;
  name @2 :Text;
  meta @3 :InodeMeta;
  settings @4 :DirSettings;
  requestId @5 :UInt64;
  clientIdLo @6 :UInt64;
  clientIdHi @7 :UInt64;
}

struct CreateReq {
  shardId @0 :UInt64;
  parent @1 :UInt64;
  name @2 :Text;
  meta @3 :InodeMeta;
  nowMs @4 :UInt64;
  requestId @5 :UInt64;
  clientIdLo @6 :UInt64;
  clientIdHi @7 :UInt64;
}

struct NameReq {
  shardId @0 :UInt64;
  parent @1 :UInt64;
  name @2 :Text;
  requestId @3 :UInt64;
  clientIdLo @4 :UInt64;
  clientIdHi @5 :UInt64;
}

struct RenameReq {
  shardId @0 :UInt64;
  oldParent @1 :UInt64;
  oldName @2 :Text;
  newParent @3 :UInt64;
  newName @4 :Text;
  requestId @5 :UInt64;
  clientIdLo @6 :UInt64;
  clientIdHi @7 :UInt64;
}

struct SetPermsReq {
  shardId @0 :UInt64;
  inode @1 :UInt64;
  uid @2 :UInt32;
  gid @3 :UInt32;
  mode @4 :UInt32;
  mtimeMs @5 :UInt64;
  requestId @6 :UInt64;
  clientIdLo @7 :UInt64;
  clientIdHi @8 :UInt64;
}

struct SetDirSettingsReq {
  shardId @0 :UInt64;
  dir @1 :UInt64;
  settings @2 :DirSettings;
  requestId @3 :UInt64;
  clientIdLo @4 :UInt64;
  clientIdHi @5 :UInt64;
}

struct GetDirSettingsReq {
  shardId @0 :UInt64;
  dir @1 :UInt64;
}

struct CommitRollingReq {
  shardId @0 :UInt64;
  inode @1 :UInt64;
  extent @2 :FileExtent;
  mtimeMs @3 :UInt64;
  requestId @4 :UInt64;
  clientIdLo @5 :UInt64;
  clientIdHi @6 :UInt64;
}

struct CommitTailReq {
  shardId @0 :UInt64;
  inode @1 :UInt64;
  newSize @2 :UInt64;
  mtimeMs @3 :UInt64;
  requestId @4 :UInt64;
  clientIdLo @5 :UInt64;
  clientIdHi @6 :UInt64;
}

struct SealFileReq {
  shardId @0 :UInt64;
  inode @1 :UInt64;
  mtimeMs @2 :UInt64;
  requestId @3 :UInt64;
  clientIdLo @4 :UInt64;
  clientIdHi @5 :UInt64;
}

struct ReplaceExtentsReq {
  shardId @0 :UInt64;
  inode @1 :UInt64;
  expectedExtentsLen @2 :UInt64;
  newExtents @3 :List(FileExtent);
  nowMs @4 :UInt64;
  requestId @5 :UInt64;
  clientIdLo @6 :UInt64;
  clientIdHi @7 :UInt64;
}

struct CheckpointReq {
  shardId @0 :UInt64;
}

struct SplitSubtreeReq {
  shardId @0 :UInt64;
  parent @1 :UInt64;
  name @2 :Text;
  childShardId @3 :UInt64;
}

struct PrepareMergeReq {
  shardId @0 :UInt64;
  parentShardId @1 :UInt64;
}

struct CompleteMergeReq {
  shardId @0 :UInt64;
  parent @1 :UInt64;
  name @2 :Text;
  snapshot @3 :SubtreeSnapshot;
}

struct AbortMergeReq {
  shardId @0 :UInt64;
  parentShardId @1 :UInt64;
}

struct HardlinkReq {
  shardId @0 :UInt64;
  srcInode @1 :UInt64;
  dstParent @2 :UInt64;
  dstName @3 :Text;
  nowMs @4 :UInt64;
  requestId @5 :UInt64;
  clientIdLo @6 :UInt64;
  clientIdHi @7 :UInt64;
}

struct ReflinkReq {
  shardId @0 :UInt64;
  srcInode @1 :UInt64;
  dstParent @2 :UInt64;
  dstName @3 :Text;
  srcOffset @4 :UInt64;
  hasLen @5 :Bool;
  len @6 :UInt64;
  nowMs @7 :UInt64;
  requestId @8 :UInt64;
  clientIdLo @9 :UInt64;
  clientIdHi @10 :UInt64;
}

struct MarkExtentsSharedReq {
  shardId @0 :UInt64;
  inode @1 :UInt64;
  nowMs @2 :UInt64;
  requestId @3 :UInt64;
  clientIdLo @4 :UInt64;
  clientIdHi @5 :UInt64;
}

struct CreateReflinkReq {
  shardId @0 :UInt64;
  parent @1 :UInt64;
  name @2 :Text;
  meta @3 :InodeMeta;
  extents @4 :List(FileExtent);
  nowMs @5 :UInt64;
  requestId @6 :UInt64;
  clientIdLo @7 :UInt64;
  clientIdHi @8 :UInt64;
}

# ---------------------------------------------------------------------------
# Per-op response messages
# ---------------------------------------------------------------------------

struct LookupResp {
  entry @0 :DirEntry;
}

struct ReaddirResp {
  entries @0 :List(NamedDirEntry);
  hasMore @1 :Bool;
  nextCursor @2 :Text;
}

struct InodeIdResp {
  inode @0 :UInt64;
}

struct ChunkListResp {
  chunks @0 :List(Data);
}

struct ExtentListResp {
  extents @0 :List(FileExtent);
}

struct CheckpointResp {
  chunkId @0 :Data;
}
