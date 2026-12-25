@0xe4f5a6b7c8d93a4b;

# Dense (packed) Cap'n Proto schema for morze-log manifests stored in cnode KV / lfsnode.
# Append-only field numbering (@0, @1, ...) guarantees forward & backward compatibility.

struct SegmentMeta {
  segId @0 :UInt64;
  poolId @1 :UInt32;
  chunkId @2 :Data; # 16 bytes (u128 LE)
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
