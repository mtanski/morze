//! Cross-lane steering message types and coordinator state machines for
//! `dbnode` lane reactors.

use std::collections::{BTreeSet, HashSet};

use morzedb_proto::{
    BatchStmtResult, ErrorCode, OutboxEntry, RpcErrorPayload, RpcRequest, RpcResponse, SqlRow,
};
use reactor::fiber::GenericFiber;

use crate::lane::{DbFiberOp, DbFiberOutcome};

/// Maximum buffered outbound mesh messages retained per peer lane before backpressure.
pub const MAX_MESH_RETRY_PER_LANE: usize = 4096;

/// Where a completed RPC response should be delivered.
#[derive(Debug, Clone)]
pub enum ReplyDest {
    External { peer_key: u64, request_id: u64 },
    Mesh { from_lane: usize, corr_id: u64 },
    LocalOutbox { req_id: u64 },
}

/// Cross-lane message sent across the `N x N` lock-free `LaneMeshHandle` mesh.
#[derive(Debug, Clone)]
pub enum LaneMsg {
    ForwardReq {
        from_lane: usize,
        corr_id: u64,
        peer_key: u64,
        req: RpcRequest,
        deadline_ms: u64,
    },
    ForwardResp {
        corr_id: u64,
        resp: RpcResponse,
    },
    PrepareDdl {
        from_lane: usize,
        coord_id: u64,
        client_instance_id: u64,
        request_id: u64,
        group_name: String,
        ddl_sql: String,
    },
    PrepareDdlResp {
        coord_id: u64,
        lane_idx: usize,
        result: Result<u64, RpcErrorPayload>,
    },
    CommitDdl {
        from_lane: usize,
        coord_id: u64,
        client_instance_id: u64,
        request_id: u64,
    },
    CommitDdlResp {
        coord_id: u64,
        lane_idx: usize,
        result: Result<u64, RpcErrorPayload>,
    },
    AbortDdl {
        from_lane: usize,
        coord_id: u64,
        client_instance_id: u64,
        request_id: u64,
    },
    AbortDdlResp {
        coord_id: u64,
        lane_idx: usize,
    },
    DrainReq {
        from_lane: usize,
        coord_id: u64,
        timeout_ms: u64,
    },
    DrainResp {
        coord_id: u64,
        lane_idx: usize,
        drained_shards: u32,
        ok: bool,
    },
}

/// Extract the shard ID for shard-scoped RPCs (`None` for node/group-wide ops).
pub fn request_target_shard(req: &RpcRequest) -> Option<u64> {
    match req {
        RpcRequest::Exec { shard_id, .. }
        | RpcRequest::ExecBatch { shard_id, .. }
        | RpcRequest::Query { shard_id, .. }
        | RpcRequest::TxBegin { shard_id, .. }
        | RpcRequest::TxStep { shard_id, .. }
        | RpcRequest::TxCommit { shard_id, .. }
        | RpcRequest::TxRollback { shard_id, .. }
        | RpcRequest::Split { shard_id, .. }
        | RpcRequest::Compact { shard_id, .. }
        | RpcRequest::ScanRange { shard_id, .. }
        | RpcRequest::SkipScanPrefixes { shard_id, .. }
        | RpcRequest::QueryOutbox { shard_id, .. } => Some(*shard_id),
        RpcRequest::OutboxApply {
            target_shard_id, ..
        } => Some(*target_shard_id),
        RpcRequest::Health
        | RpcRequest::Hello { .. }
        | RpcRequest::Ddl { .. }
        | RpcRequest::TempPin { .. }
        | RpcRequest::SyncRoutes { .. }
        | RpcRequest::Drain { .. } => None,
    }
}

/// Waiting item queued behind an off-lane `OpenShard` request.
pub enum WaitingOpen {
    Rpc {
        peer_key: u64,
        req: RpcRequest,
        dest: ReplyDest,
        deadline_ms: u64,
    },
    Outbox {
        req_id: u64,
        target_shard_id: u64,
        source_shard_id: u64,
        entries: Vec<OutboxEntry>,
    },
    PrepareDdl {
        from_lane: usize,
        coord_id: u64,
        client_instance_id: u64,
        request_id: u64,
        group_name: String,
        ddl_sql: String,
    },
}

/// Phase of a two-phase multi-lane DDL transaction on its coordinator lane.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DdlPhase {
    Preparing,
    Committing,
    Aborting,
}

/// Coordinator state tracking a multi-lane `Ddl` across all lanes owning group shards.
pub struct DdlCoordState {
    pub dest: ReplyDest,
    pub client_instance_id: u64,
    pub request_id: u64,
    pub group_name: String,
    pub ddl_sql: String,
    pub pending_create_group: Option<(String, String, String)>,
    pub deadline_ms: u64,
    pub phase: DdlPhase,
    pub target_lanes: Vec<usize>,
    pub awaiting: HashSet<usize>,
    pub prepared_ok: Vec<usize>,
    pub max_schema_version: u64,
    pub first_err: Option<RpcErrorPayload>,
}

/// Coordinator state tracking a cluster-wide `Drain` across all lanes.
pub struct DrainCoordState {
    pub dest: ReplyDest,
    pub deadline_ms: u64,
    pub awaiting: HashSet<usize>,
    pub drained_shards: u32,
    pub ok: bool,
}

/// Local lane state while flushing dirty shards for a `Drain` request.
pub struct LocalDrainState {
    pub from_lane: usize,
    pub coord_id: u64,
    pub deadline_ms: u64,
    pub awaiting_flushes: usize,
    pub drained_shards: u32,
    pub ok: bool,
}

/// In-flight cross-lane forwarded RPC awaiting reply.
pub struct PendingFwdEntry {
    pub dest: ReplyDest,
    pub deadline_ms: u64,
}

/// In-flight off-lane job tracked by the submitting lane.
pub enum PendingBgOp {
    OpenShard {
        shard_id: u64,
    },
    Split {
        dest: ReplyDest,
        parent_shard_id: u64,
        client_instance_id: u64,
        request_id: u64,
    },
    CompactFlush {
        dest: ReplyDest,
        shard_id: u64,
        cf_id: Option<u32>,
        force_rewrite_clamped: bool,
        major: bool,
        dropped_cfs_snapshot: BTreeSet<u32>,
        uncommitted_ssts_snapshot: BTreeSet<u128>,
    },
    CompactRun {
        dest: ReplyDest,
        shard_id: u64,
    },
    DrainFlush {
        from_lane: usize,
        coord_id: u64,
        shard_id: u64,
        dropped_cfs_snapshot: BTreeSet<u32>,
        uncommitted_ssts_snapshot: BTreeSet<u128>,
    },
    AutoFlush {
        shard_id: u64,
        dropped_cfs_snapshot: BTreeSet<u32>,
        uncommitted_ssts_snapshot: BTreeSet<u128>,
    },
    AutoCompact {
        shard_id: u64,
    },
    PersistDdlGroup {
        dest: ReplyDest,
        client_instance_id: u64,
        request_id: u64,
        group_name: String,
        schema_version: u64,
    },
}

/// Action taken once all buffered WAL frames for one mutating RPC finish appending.
pub enum WalDoneAction {
    Reply { dest: ReplyDest, resp: RpcResponse },
    DdlCommitReply {
        from_lane: usize,
        coord_id: u64,
        lane_idx: usize,
        result: Result<u64, RpcErrorPayload>,
    },
    OutboxAck { req_id: u64, applied_count: u64, last_seq: u64 },
}

/// Tracks one mutating RPC awaiting async `LaneLfsBridge` WAL append completion(s).
pub struct PendingWalCommit {
    pub shard_id: u64,
    pub remaining: usize,
    pub max_seg_seq: u64,
    pub first_err: Option<String>,
    pub action: WalDoneAction,
}

/// Cooperative async query fiber driving `StepResult::IO` via `LaneLfsBridge`.
pub struct PendingQueryFiber {
    pub shard_id: u64,
    pub dest: ReplyDest,
    pub deadline_ms: u64,
    pub fiber: GenericFiber<DbFiberOp, DbFiberOutcome, RpcResponse>,
}

/// Execution context for an in-flight cooperative DML fiber (`Exec`, `ExecBatch`, `TxStep`).
pub enum DmlFiberKind {
    Exec {
        client_instance_id: u64,
        request_id: u64,
        snap: crate::lane::shard::ShardExecSnapshot,
    },
    ExecBatch {
        client_instance_id: u64,
        request_id: u64,
        snap: crate::lane::shard::ShardExecSnapshot,
    },
    TxStep,
}

/// Outcome returned when a cooperative DML fiber completes.
pub enum DmlFiberResult {
    Exec(Result<(u64, i64), String>),
    ExecBatch(Result<(u64, Vec<BatchStmtResult>), String>),
    TxStep(Result<(u64, Vec<String>, Vec<SqlRow>), String>),
}

/// Cooperative async DML fiber driving `StepResult::IO` via `LaneLfsBridge`.
pub struct PendingDmlFiber {
    pub shard_id: u64,
    pub dest: ReplyDest,
    pub deadline_ms: u64,
    pub kind: DmlFiberKind,
    pub fiber: GenericFiber<DbFiberOp, DbFiberOutcome, DmlFiberResult>,
}

/// Tracks a `CommitDdl` waiting on async WAL appends across one or more local shards.
pub struct PendingDdlWal {
    pub from_lane: usize,
    pub coord_id: u64,
    pub remaining_shards: usize,
    pub schema_version: u64,
    pub first_err: Option<RpcErrorPayload>,
}

/// Build a standardized [`RpcErrorPayload`].
pub fn make_err_payload(
    code: ErrorCode,
    message: String,
    latest_route_epoch: u64,
    owner_node_id: u64,
    owner_addr: String,
) -> RpcErrorPayload {
    RpcErrorPayload {
        code,
        message,
        latest_route_epoch,
        owner_node_id,
        owner_addr,
    }
}
