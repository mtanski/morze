//! Sans-IO repair and rebalance engine (`rnode`) for morze.

pub mod adapters;
pub mod model;
pub mod priority;
pub mod queue;
pub mod worker;

pub use adapters::{CnodeRepairCoord, SnodeRepairStore};

pub use model::{RepairJob, RepairJobId, RepairStatus, RepairTarget};
pub use priority::{
    compute_priority, min_recoverable_shards, RepairPriority, RepairUrgency, UnrecoverableError,
};
pub use queue::{
    claim_next_job, complete_job, enqueue_or_escalate_job, gc_completed_jobs, job_key,
    job_lease_key, list_jobs_by_priority, mark_unrecoverable, scan_cluster_map_for_degraded_pgs,
    worker_key, RepairCoord, RepairError, JOB_KEY_PREFIX, JOB_LEASE_PREFIX, WORKER_KEY_PREFIX,
};
pub use worker::{RepairStore, RepairWorker};
