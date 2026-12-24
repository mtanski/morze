//! Sans-IO repair and rebalance engine (`rnode`) for morze.

#[cfg(bazel)]
pub use repair_capnp;
#[cfg(not(bazel))]
#[allow(dead_code, unused_parens, clippy::all)]
pub mod repair_capnp {
    include!(concat!(env!("OUT_DIR"), "/repair_capnp.rs"));
}

pub mod adapters;
pub mod codec;
pub mod model;
pub mod priority;
pub mod queue;
pub mod worker;

pub use adapters::{CnodeRepairCoord, SnodeRepairStore};
pub use cnode::{AtomicChunkIdAllocator, ChunkIdAllocator, ChunkIdRange, ChunkKind};
pub use codec::{decode_repair_job, encode_repair_job};
pub use model::{RepairJob, RepairJobId, RepairStatus, RepairTarget};
pub use priority::{
    compute_priority, min_recoverable_shards, RepairPriority, RepairUrgency, UnrecoverableError,
};
pub use queue::{
    claim_next_job, complete_job, enqueue_or_escalate_batch, enqueue_or_escalate_job,
    gc_completed_jobs, gc_terminal_jobs, job_key, job_lease_key, job_prio_key,
    list_jobs_by_priority, mark_unrecoverable, parse_prio_key, prio_key, requeue_job,
    scan_cluster_map_for_degraded_pgs, scan_cluster_map_for_degraded_pgs_with_limit, worker_key,
    RepairCoord, RepairError, CLAIM_SCAN_PAGE_LIMIT, DEFAULT_MAX_OUT_FRACTION,
    DEFAULT_UNRECOVERABLE_RETENTION_MS, GC_SCAN_PAGE_LIMIT, GC_TXN_BATCH_SIZE, JOB_KEY_PREFIX,
    JOB_LEASE_PREFIX, MAX_CLAIM_SCAN_CANDIDATES, MAX_JOBS_PER_TXN, PRIO_KEY_PREFIX,
    WORKER_KEY_PREFIX,
};
pub use worker::{RepairStore, RepairWorker, MAX_REPAIR_SHARD_BYTES};
