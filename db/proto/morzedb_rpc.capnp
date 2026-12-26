@0xc7a3f91b4e2d8051;

enum ErrorCode {
  ok @0;
  staleEpoch @1;
  notOwner @2;
  leaseLost @3;
  shardSplitting @4;
  txExpired @5;
  overloaded @6;
  invalidArgument @7;
  sqlError @8;
  ioError @9;
}

struct SqlValue {
  union {
    null @0 :Void;
    int @1 :Int64;
    real @2 :Float64;
    text @3 :Text;
    blob @4 :Data;
  }
}

struct SqlRow {
  values @0 :List(SqlValue);
}

struct KvPair {
  key @0 :Data;
  val @1 :Data;
}

struct ShardRouteInfo {
  shardId @0 :UInt64;
  groupId @1 :UInt64;
  lowKey @2 :Data;
  highKey @3 :Data;
  ownerNodeId @4 :UInt64;
  ownerAddr @5 :Text;
  hostLeaseEpoch @6 :UInt64;
  routeEpoch @7 :UInt64;
  sizeBytes @8 :UInt64;
  state @9 :Text;
}

struct OutboxEntry {
  outboxSeq @0 :UInt64;
  opKind @1 :Text;
  targetHash @2 :Data;
  delta @3 :Int64;
}

struct SavepointOp {
  union {
    none @0 :Void;
    begin @1 :Text;
    release @2 :Text;
    rollbackTo @3 :Text;
  }
}

struct ExecRequest {
  shardId @0 :UInt64;
  routeEpoch @1 :UInt64;
  requestId @2 :UInt64;
  sql @3 :Text;
  params @4 :List(SqlValue);
}

struct QueryRequest {
  shardId @0 :UInt64;
  routeEpoch @1 :UInt64;
  sql @2 :Text;
  params @3 :List(SqlValue);
  limit @4 :UInt32;
  cursor @5 :Data;
}

struct TxBeginRequest {
  shardId @0 :UInt64;
  routeEpoch @1 :UInt64;
  ttlMs @2 :UInt64;
}

struct TxStepRequest {
  shardId @0 :UInt64;
  txId @1 :UInt64;
  sql @2 :Text;
  params @3 :List(SqlValue);
  savepointOp @4 :SavepointOp;
}

struct TxCommitRequest {
  shardId @0 :UInt64;
  txId @1 :UInt64;
  requestId @2 :UInt64;
}

struct TxRollbackRequest {
  shardId @0 :UInt64;
  txId @1 :UInt64;
}

struct DdlRequest {
  groupName @0 :Text;
  ddlSql @1 :Text;
  requestId @2 :UInt64;
}

struct SplitRequest {
  shardId @0 :UInt64;
  splitKey @1 :Data;
  requestId @2 :UInt64;
}

struct CompactRequest {
  shardId @0 :UInt64;
  hasCfId @1 :Bool;
  cfId @2 :UInt32;
  forceRewriteClamped @3 :Bool;
}

struct ScanRangeRequest {
  shardId @0 :UInt64;
  routeEpoch @1 :UInt64;
  cfId @2 :UInt32;
  lowKey @3 :Data;
  highKey @4 :Data;
  limit @5 :UInt32;
}

struct SkipScanPrefixesRequest {
  shardId @0 :UInt64;
  routeEpoch @1 :UInt64;
  cfId @2 :UInt32;
  prefixLen @3 :UInt32;
  startKey @4 :Data;
  limit @5 :UInt32;
}

struct OutboxApplyRequest {
  targetShardId @0 :UInt64;
  sourceShardId @1 :UInt64;
  entries @2 :List(OutboxEntry);
}

struct TempPinRequest {
  targetHash @0 :Data;
  ttlMs @1 :UInt64;
  requestId @2 :UInt64;
}

struct SyncRoutesRequest {
  sinceRouteEpoch @0 :UInt64;
  limit @1 :UInt32;
}

struct RpcRequest {
  union {
    exec @0 :ExecRequest;
    query @1 :QueryRequest;
    txBegin @2 :TxBeginRequest;
    txStep @3 :TxStepRequest;
    txCommit @4 :TxCommitRequest;
    txRollback @5 :TxRollbackRequest;
    ddl @6 :DdlRequest;
    split @7 :SplitRequest;
    compact @8 :CompactRequest;
    scanRange @9 :ScanRangeRequest;
    skipScanPrefixes @10 :SkipScanPrefixesRequest;
    outboxApply @11 :OutboxApplyRequest;
    tempPin @12 :TempPinRequest;
    syncRoutes @13 :SyncRoutesRequest;
    health @14 :Void;
  }
}

struct RpcError {
  code @0 :ErrorCode;
  message @1 :Text;
  latestRouteEpoch @2 :UInt64;
  ownerNodeId @3 :UInt64;
  ownerAddr @4 :Text;
}

struct ExecResponse {
  rowsAffected @0 :UInt64;
  lastInsertRowid @1 :Int64;
}

struct QueryResponse {
  columns @0 :List(Text);
  rows @1 :List(SqlRow);
  nextCursor @2 :Data;
  hasMore @3 :Bool;
}

struct TxBeginResponse {
  txId @0 :UInt64;
  expiresAtMs @1 :UInt64;
}

struct TxStepResponse {
  rowsAffected @0 :UInt64;
  columns @1 :List(Text);
  rows @2 :List(SqlRow);
}

struct TxCommitResponse {
  committedSeq @0 :UInt64;
}

struct DdlResponse {
  schemaVersion @0 :UInt64;
}

struct SplitResponse {
  leftShardId @0 :UInt64;
  rightShardId @1 :UInt64;
  routeEpoch @2 :UInt64;
}

struct CompactResponse {
  filesCompacted @0 :UInt64;
  bytesRewritten @1 :UInt64;
}

struct ScanRangeResponse {
  pairs @0 :List(KvPair);
  hasMore @1 :Bool;
}

struct SkipScanPrefixesResponse {
  prefixes @0 :List(Data);
  hasMore @1 :Bool;
}

struct OutboxApplyResponse {
  appliedCount @0 :UInt64;
  lastSeq @1 :UInt64;
}

struct TempPinResponse {
  expiresAtMs @0 :UInt64;
}

struct SyncRoutesResponse {
  routes @0 :List(ShardRouteInfo);
  latestRouteEpoch @1 :UInt64;
  hasMore @2 :Bool;
}

struct HealthResponse {
  nodeId @0 :UInt64;
  shardCount @1 :UInt32;
  uptimeMs @2 :UInt64;
  status @3 :Text;
}

struct RpcResponse {
  union {
    error @0 :RpcError;
    exec @1 :ExecResponse;
    query @2 :QueryResponse;
    txBegin @3 :TxBeginResponse;
    txStep @4 :TxStepResponse;
    txCommit @5 :TxCommitResponse;
    txRollback @6 :Void;
    ddl @7 :DdlResponse;
    split @8 :SplitResponse;
    compact @9 :CompactResponse;
    scanRange @10 :ScanRangeResponse;
    skipScanPrefixes @11 :SkipScanPrefixesResponse;
    outboxApply @12 :OutboxApplyResponse;
    tempPin @13 :TempPinResponse;
    syncRoutes @14 :SyncRoutesResponse;
    health @15 :HealthResponse;
  }
}
