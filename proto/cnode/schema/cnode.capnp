@0xc2d3e4f5a6b71829;

# Cap'n Proto schema for `cnode` RPC messages, Raft log commands, and snapshots.
#
# Wire RPC messages use UNPACKED framing (`capnp::serialize::write_message` /
# `read_message_from_flat_slice`).
# Durable Raft snapshots (`CnodeState`) and Raft log entries (`CnodeCommand` /
# `ProposeEnvelope`) use PACKED framing (`capnp::serialize_packed`).

enum DeviceClass {
  nvme @0;
  zns @1;
  cmrHdd @2;
  hmSmr @3;
}

enum NodeState {
  up @0;
  draining @1;
  down @2;
}

enum DeviceState {
  inState @0;
  out @1;
  degraded @2;
}

enum RdmaTransport {
  roceV2 @0;
  infiniBand @1;
}

struct FailureDomainEntry {
  key @0 :Text;
  value @1 :Text;
}

struct DriveCaps {
  deviceClass @0 :DeviceClass;
  allocUnitBytes @1 :UInt64;
  lanes @2 :UInt8;
}

struct RdmaCaps {
  transport @0 :RdmaTransport;
  gid @1 :Data;
  lid @2 :UInt16;
  mtu @3 :UInt32;
  maxMrBytes @4 :UInt64;
  deviceName @5 :Text;
}

struct DeviceRecord {
  deviceId @0 :UInt64;
  udpPort @1 :UInt16;
  caps @2 :DriveCaps;
  shardCount @3 :UInt16;
  capacityBytes @4 :UInt64;
  usedBytes @5 :UInt64;
  state @6 :DeviceState;
  hasRdma @7 :Bool;
  rdma @8 :RdmaCaps;
}

struct NodeRecord {
  nodeId @0 :UInt64;
  addr @1 :Text;
  failureDomain @2 :List(FailureDomainEntry);
  state @3 :NodeState;
  leaseUntilMs @4 :UInt64;
  devices @5 :List(DeviceRecord);
  downSinceMs @6 :UInt64;
}

struct FlushPolicy {
  union {
    fsync @0 :Void;
    delayed @1 :UInt64;
    none @2 :Void;
    durable @3 :UInt64;
  }
}

struct ProtectionSpec {
  union {
    replicate :group {
      n @0 :UInt8;
      w @1 :UInt8;
    }
    ec :group {
      k @2 :UInt8;
      m @3 :UInt8;
      stripeUnit @4 :UInt32;
    }
    uniformLrc :group {
      k @5 :UInt8;
      l @6 :UInt8;
      g @7 :UInt8;
      stripeUnit @8 :UInt32;
    }
  }
}

struct DomainConstraint {
  dimension @0 :Text;
  maxPerDomain @1 :UInt64;
}

struct PoolPolicy {
  hasDeviceClass @0 :Bool;
  deviceClass @1 :DeviceClass;
  failureDomainLevel @2 :Text;
  flushPolicy @3 :FlushPolicy;
  defaultProtection @4 :ProtectionSpec;
  allowedProtections @5 :List(ProtectionSpec);
  hasMaxBytes @6 :Bool;
  maxBytes @7 :UInt64;
  domainConstraints @8 :List(DomainConstraint);
  isMeta @9 :Bool;
}

struct Pool {
  poolId @0 :UInt32;
  name @1 :Text;
  policy @2 :PoolPolicy;
  pgCount @3 :UInt64;
}

struct ActingOverride {
  poolId @0 :UInt32;
  pgId @1 :UInt64;
  devices @2 :List(UInt64);
}

struct ClusterMap {
  clusterUuid @0 :Data;
  mapEpoch @1 :UInt64;
  nodes @2 :List(NodeRecord);
  pools @3 :List(Pool);
  actingOverrides @4 :List(ActingOverride);
}

struct KvEntry {
  key @0 :Text;
  value @1 :Data;
  version @2 :UInt64;
  hasLeaseKey @3 :Bool;
  leaseKey @4 :Text;
}

struct LeaseRecord {
  key @0 :Text;
  hasOwner @1 :Bool;
  owner @2 :UInt64;
  leaseEpoch @3 :UInt64;
  leaseUntilMs @4 :UInt64;
}

struct AppliedProposal {
  clientIdLo @0 :UInt64;
  clientIdHi @1 :UInt64;
  proposalSeq @2 :UInt64;
  resultEpoch @3 :UInt64;
}

struct CnodeState {
  map @0 :ClusterMap;
  kv @1 :List(KvEntry);
  leases @2 :List(LeaseRecord);
  appliedProposals @3 :List(AppliedProposal);
  nextLeaseEpoch @4 :UInt64;
  nextKvVersion @5 :UInt64;
}

struct DeviceUsed {
  deviceId @0 :UInt64;
  usedBytes @1 :UInt64;
}

struct KvCompare {
  union {
    exists @0 :Text;
    notExists @1 :Text;
    versionEq :group {
      key @2 :Text;
      version @3 :UInt64;
    }
    leaseEpochEq :group {
      leaseKey @4 :Text;
      epoch @5 :UInt64;
    }
  }
}

struct KvOp {
  union {
    put :group {
      key @0 :Text;
      value @1 :Data;
      hasLeaseKey @2 :Bool;
      leaseKey @3 :Text;
    }
    delete @4 :Text;
  }
}

struct CnodeCommand {
  union {
    registerNode :group {
      nodeId @0 :UInt64;
      addr @1 :Text;
      failureDomain @2 :List(FailureDomainEntry);
      devices @3 :List(DeviceRecord);
      leaseUntilMs @4 :UInt64;
    }
    heartbeat :group {
      nodeId @5 :UInt64;
      leaseUntilMs @6 :UInt64;
      deviceUsed @7 :List(DeviceUsed);
    }
    expireLeases :group {
      nowMs @8 :UInt64;
      downOutGraceMs @33 :UInt64;
    }
    setNodeState :group {
      nodeId @9 :UInt64;
      state @10 :NodeState;
    }
    setDeviceState :group {
      nodeId @11 :UInt64;
      deviceId @12 :UInt64;
      state @13 :DeviceState;
    }
    createPool :group {
      poolId @14 :UInt32;
      name @15 :Text;
      policy @16 :PoolPolicy;
      pgCount @17 :UInt64;
    }
    setActingOverride :group {
      poolId @18 :UInt32;
      pgId @19 :UInt64;
      devices @20 :List(UInt64);
    }
    clearActingOverride :group {
      poolId @21 :UInt32;
      pgId @22 :UInt64;
    }
    acquireLease :group {
      key @23 :Text;
      owner @24 :UInt64;
      leaseUntilMs @25 :UInt64;
      nowMs @26 :UInt64;
      ttlMs @40 :UInt64;
    }
    renewLease :group {
      key @35 :Text;
      owner @36 :UInt64;
      expectedEpoch @37 :UInt64;
      leaseUntilMs @38 :UInt64;
      nowMs @39 :UInt64;
      ttlMs @41 :UInt64;
    }
    releaseLease :group {
      key @27 :Text;
      owner @28 :UInt64;
      leaseEpoch @29 :UInt64;
    }
    kvTxn :group {
      compares @30 :List(KvCompare);
      ops @31 :List(KvOp);
      nowMs @34 :UInt64;
    }
    noOp @32 :Void;
  }
}

struct ProposeEnvelope {
  clientIdLo @0 :UInt64;
  clientIdHi @1 :UInt64;
  proposalSeq @2 :UInt64;
  command @3 :CnodeCommand;
}

# Wire RPC messages

struct GetMapReq {
  sinceEpoch @0 :UInt64;
  chunkOffset @1 :UInt32;
  maxChunkBytes @2 :UInt32;
  expectedEpoch @3 :UInt64;
}

struct ActingOverrideKey {
  poolId @0 :UInt32;
  pgId @1 :UInt64;
}

struct MapDelta {
  fromEpoch @0 :UInt64;
  toEpoch @1 :UInt64;
  upsertNodes @2 :List(NodeRecord);
  obsoleteRemoveNodes @3 :AnyPointer; # reserved to preserve pointer slot layout
  upsertPools @4 :List(Pool);
  obsoleteRemovePools @5 :AnyPointer; # reserved to preserve pointer slot layout
  upsertActingOverrides @6 :List(ActingOverride);
  removeActingOverrides @7 :List(ActingOverrideKey);
}

struct GetMapResp {
  mapEpoch @0 :UInt64;
  union {
    unchanged @1 :Void;
    deltas @2 :List(MapDelta);
    chunk :group {
      offset @3 :UInt32;
      totalBytes @4 :UInt32;
      hasMore @5 :Bool;
      data @6 :Data;
    }
  }
}

struct KvGetReq {
  key @0 :Text;
}

struct KvGetResp {
  hasEntry @0 :Bool;
  entry @1 :KvEntry;
}

struct KvListReq {
  prefix @0 :Text;
  cursor @1 :Text;
  limit @2 :UInt32;
}

struct KvListResp {
  entries @0 :List(KvEntry);
  hasMore @1 :Bool;
  nextCursor @2 :Text;
}

struct LeaseGetReq {
  key @0 :Text;
}

struct LeaseGetResp {
  hasRecord @0 :Bool;
  record @1 :LeaseRecord;
}

struct LeaseListReq {
  prefix @0 :Text;
  cursor @1 :Text;
  limit @2 :UInt32;
}

struct LeaseListResp {
  records @0 :List(LeaseRecord);
  hasMore @1 :Bool;
  nextCursor @2 :Text;
}

struct CnodeStatus {
  nodeId @0 :UInt64;
  role @1 :Text;
  leaderId @2 :UInt64;
  hasLeaderAddr @3 :Bool;
  leaderAddr @4 :Text;
  term @5 :UInt64;
  commitIndex @6 :UInt64;
  appliedIndex @7 :UInt64;
  mapEpoch @8 :UInt64;
  nodes @9 :UInt64;
  pools @10 :UInt64;
  protocolVersion @11 :UInt32;
}

struct ConfChangeReq {
  union {
    addVoter :group {
      id @0 :UInt64;
      addr @1 :Text;
    }
    removeVoter @2 :UInt64;
  }
}
