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
  unauthenticated @10;
  permissionDenied @11;
  dataCorruption @12;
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
  ownerLane @10 :UInt16;
}

struct TableGroupInfo {
  groupId @0 :UInt64;
  groupName @1 :Text;
  shardStrategy @2 :Text;
  schemaVersion @3 :UInt64;
  ddlSql @4 :Text;
}

struct BatchStmt {
  sql @0 :Text;
  params @1 :List(SqlValue);
}

struct BatchStmtResult {
  rowsAffected @0 :UInt64;
  lastInsertRowid @1 :Int64;
}

struct OutboxWatermark {
  sourceShardId @0 :UInt64;
  appliedSeq @1 :UInt64;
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

struct HelloRequest {
  authToken @0 :Data;
  tenantId @1 :Text;
}

struct ExecRequest {
  shardId @0 :UInt64;
  routeEpoch @1 :UInt64;
  requestId @2 :UInt64;
  sql @3 :Text;
  params @4 :List(SqlValue);
  clientInstanceId @5 :UInt64;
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
  clientInstanceId @3 :UInt64;
}

struct TxRollbackRequest {
  shardId @0 :UInt64;
  txId @1 :UInt64;
}

struct DdlRequest {
  groupName @0 :Text;
  ddlSql @1 :Text;
  requestId @2 :UInt64;
  clientInstanceId @3 :UInt64;
}

struct SplitRequest {
  shardId @0 :UInt64;
  splitKey @1 :Data;
  requestId @2 :UInt64;
  clientInstanceId @3 :UInt64;
}

struct CompactRequest {
  shardId @0 :UInt64;
  hasCfId @1 :Bool;
  cfId @2 :UInt32;
  forceRewriteClamped @3 :Bool;
  major @4 :Bool;
}

struct ExecBatchRequest {
  shardId @0 :UInt64;
  routeEpoch @1 :UInt64;
  requestId @2 :UInt64;
  statements @3 :List(BatchStmt);
  clientInstanceId @4 :UInt64;
}

struct QueryOutboxRequest {
  shardId @0 :UInt64;
  limit @1 :UInt32;
}

struct DrainRequest {
  timeoutMs @0 :UInt64;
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
  clientInstanceId @3 :UInt64;
}

struct SyncRoutesRequest {
  sinceRouteEpoch @0 :UInt64;
  limit @1 :UInt32;
  afterShardId @2 :UInt64;
}

struct RpcRequest {
  protocolVersion @0 :UInt16;
  deadlineMs @1 :UInt64;
  union {
    hello @2 :HelloRequest;
    exec @3 :ExecRequest;
    query @4 :QueryRequest;
    txBegin @5 :TxBeginRequest;
    txStep @6 :TxStepRequest;
    txCommit @7 :TxCommitRequest;
    txRollback @8 :TxRollbackRequest;
    ddl @9 :DdlRequest;
    split @10 :SplitRequest;
    compact @11 :CompactRequest;
    scanRange @12 :ScanRangeRequest;
    skipScanPrefixes @13 :SkipScanPrefixesRequest;
    outboxApply @14 :OutboxApplyRequest;
    tempPin @15 :TempPinRequest;
    syncRoutes @16 :SyncRoutesRequest;
    health @17 :Void;
    execBatch @18 :ExecBatchRequest;
    queryOutbox @19 :QueryOutboxRequest;
    drain @20 :DrainRequest;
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

struct HelloResponse {
  authenticated @0 :Bool;
  capabilities @1 :UInt32;
  expiresAtMs @2 :UInt64;
}

struct SyncRoutesResponse {
  routes @0 :List(ShardRouteInfo);
  latestRouteEpoch @1 :UInt64;
  hasMore @2 :Bool;
  tableGroups @3 :List(TableGroupInfo);
  nextRouteEpoch @4 :UInt64;
  nextAfterShardId @5 :UInt64;
}

struct ExecBatchResponse {
  results @0 :List(BatchStmtResult);
  txSeq @1 :UInt64;
}

struct QueryOutboxResponse {
  pendingCount @0 :UInt64;
  maxOutboxSeq @1 :UInt64;
  watermarks @2 :List(OutboxWatermark);
}

struct DrainResponse {
  drainedShards @0 :UInt32;
  ok @1 :Bool;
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
    hello @1 :HelloResponse;
    exec @2 :ExecResponse;
    query @3 :QueryResponse;
    txBegin @4 :TxBeginResponse;
    txStep @5 :TxStepResponse;
    txCommit @6 :TxCommitResponse;
    txRollback @7 :Void;
    ddl @8 :DdlResponse;
    split @9 :SplitResponse;
    compact @10 :CompactResponse;
    scanRange @11 :ScanRangeResponse;
    skipScanPrefixes @12 :SkipScanPrefixesResponse;
    outboxApply @13 :OutboxApplyResponse;
    tempPin @14 :TempPinResponse;
    syncRoutes @15 :SyncRoutesResponse;
    health @16 :HealthResponse;
    execBatch @17 :ExecBatchResponse;
    queryOutbox @18 :QueryOutboxResponse;
    drain @19 :DrainResponse;
  }
}
