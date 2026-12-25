@0xd3e4f5a6b7c8293a;

# Dense (packed) Cap'n Proto schema for rnode repair jobs stored in cnode KV.
# Append-only field numbering (@0, @1, ...) guarantees forward & backward compatibility.

enum RepairStatus {
  pending @0;
  inProgress @1;
  completed @2;
  unrecoverable @3;
}

struct ProtectionSpec {
  union {
    replicate @0 :Replicate;
    ec @1 :Ec;
    uniformLrc @2 :UniformLrc;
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

  struct UniformLrc {
    k @0 :UInt8;
    l @1 :UInt8;
    g @2 :UInt8;
    stripeUnit @3 :UInt32;
  }
}

struct RepairTarget {
  union {
    pg @0 :PgTarget;
    chunk @1 :ChunkTarget;
  }

  struct PgTarget {
    poolId @0 :UInt32;
    pgId @1 :UInt64;
    failedDevices @2 :List(UInt64);
    protection @3 :ProtectionSpec;
  }

  struct ChunkTarget {
    poolId @0 :UInt32;
    chunkId @1 :Data; # 16 bytes (u128 LE)
    pgId @2 :UInt64;
    badDevices @3 :List(UInt64);
    protection @4 :ProtectionSpec;
  }
}

struct RepairJob {
  jobId @0 :Text;
  target @1 :RepairTarget;
  survivingShards @2 :UInt8;
  domainRiskBps @3 :UInt16;
  isMetaPool @4 :Bool;
  createdAtMs @5 :UInt64;
  status @6 :RepairStatus;
  hasAssignedWorker @7 :Bool;
  assignedWorker @8 :UInt64;
  leaseEpoch @9 :UInt64;
  repairedChunks @10 :UInt64;
  hasLastError @11 :Bool;
  lastError @12 :Text;
}
