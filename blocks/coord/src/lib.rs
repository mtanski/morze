//! Pure sans-IO, zero-dependency coordination primitives for Morze:
//!
//! - [`HlcTimestamp`]: Hybrid Logical Clock with 48-bit physical milliseconds
//!   and 16-bit logical counter, packing losslessly into a sortable `u64`.
//! - [`EpochIdGen`]: Collision-free monotonic 64-bit ID generator encoding
//!   `(node_id, epoch, seq)` with explicit overflow checks.
//! - [`JobLeaseStore`], [`JobState`], [`JobProgress`], [`JobRunner`], and
//!   [`InMemoryJobStore`]: lease-fenced job lifecycle and checkpoint-based
//!   failover resume state machine.

#![deny(unused_must_use)]

use std::collections::BTreeMap;
use std::fmt;

pub mod epoch_alloc;
pub mod host_lease;
pub mod leader_root;

pub use epoch_alloc::MonotonicEpochAllocator;
pub use host_lease::{HostLeaseConfig, HostLeaseManager, LeaseGrant, LeaseTransport};
pub use leader_root::{
    CasError, DurableSnapshotProof, InMemoryKvCas, KvCas, LeaderRootPointer, RootCodec,
};

/// Maximum representable physical timestamp in [`HlcTimestamp`] (48 bits).
pub const MAX_PHYSICAL_MS: u64 = (1u64 << 48) - 1;

/// Bit width of `node_id` in [`EpochIdGen`] IDs (12 bits, `0..=4095`).
pub const NODE_ID_BITS: u32 = 12;
/// Bit width of `epoch` in [`EpochIdGen`] IDs (20 bits, `0..=1_048_575`).
pub const EPOCH_BITS: u32 = 20;
/// Bit width of `seq` in [`EpochIdGen`] IDs (32 bits, `0..=u32::MAX`).
pub const SEQ_BITS: u32 = 32;

/// Maximum `node_id` accepted by [`EpochIdGen`].
pub const MAX_NODE_ID: u16 = (1u16 << NODE_ID_BITS) - 1;
/// Maximum `epoch` accepted by [`EpochIdGen`].
pub const MAX_EPOCH: u32 = (1u32 << EPOCH_BITS) - 1;

/// Errors returned by coordination primitives.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CoordError {
    /// Physical timestamp exceeds the 48-bit HLC range.
    PhysicalOverflow { physical_ms: u64 },
    /// HLC logical counter reached `u16::MAX` without physical time advancing.
    LogicalOverflow { physical_ms: u64 },
    /// Remote HLC timestamp is ahead of local physical time by more than `max_skew_ms`.
    ExcessiveClockSkew {
        remote_ms: u64,
        local_ms: u64,
        max_skew_ms: u64,
    },
    /// `node_id` exceeded [`MAX_NODE_ID`].
    InvalidNodeId { node_id: u16 },
    /// `epoch` exceeded [`MAX_EPOCH`].
    InvalidEpoch { epoch: u32 },
    /// Attempted to advance [`EpochIdGen`] to an epoch not strictly greater than current.
    EpochRegression { current: u32, requested: u32 },
    /// Sequence counter reached `u32::MAX` within the current `(node_id, epoch)`.
    SequenceOverflow { node_id: u16, epoch: u32 },
    /// Job already exists in the store.
    JobAlreadyExists { job_id: u64 },
    /// Job does not exist in the store.
    JobNotFound { job_id: u64 },
    /// Job is in a terminal state (`Completed` or `Failed`).
    JobTerminal { job_id: u64, state: JobState },
    /// Another owner holds an unexpired lease on the job.
    LeaseHeld {
        job_id: u64,
        holder: u64,
        epoch: u64,
        expires_at_ms: u64,
    },
    /// Supplied `(owner_id, epoch)` does not match the current lease holder.
    StaleLeaseEpoch {
        job_id: u64,
        expected_owner: Option<u64>,
        expected_epoch: u64,
        got_owner: u64,
        got_epoch: u64,
    },
    /// Current lease expired before the fenced operation arrived.
    LeaseExpired {
        job_id: u64,
        epoch: u64,
        expires_at_ms: u64,
        now_ms: u64,
    },
    /// Lease epoch reached `u64::MAX` and cannot be incremented.
    LeaseEpochOverflow { job_id: u64, epoch: u64 },
    /// Host lease transport error.
    LeaseTransport(String),
    /// Host lease was lost and latched.
    HostLeaseLost { key: String, reason: String },
    /// Caller does not currently hold leadership for the root pointer.
    NotLeader { key: String },
    /// CAS failed after exhausting bounded retries.
    CasConflict { key: String, attempts: usize },
    /// Underlying CAS backend error.
    CasBackend(String),
    /// Monotonic epoch allocator reached `u64::MAX`.
    EpochAllocatorOverflow { key: String },
}

impl fmt::Display for CoordError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CoordError::PhysicalOverflow { physical_ms } => {
                write!(f, "physical timestamp {physical_ms} exceeds 48-bit HLC max")
            }
            CoordError::LogicalOverflow { physical_ms } => {
                write!(f, "HLC logical counter overflow at {physical_ms} ms")
            }
            CoordError::ExcessiveClockSkew {
                remote_ms,
                local_ms,
                max_skew_ms,
            } => write!(
                f,
                "remote HLC timestamp {remote_ms} ms exceeds local {local_ms} ms by more than {max_skew_ms} ms"
            ),
            CoordError::InvalidNodeId { node_id } => {
                write!(f, "node_id {node_id} exceeds max {MAX_NODE_ID}")
            }
            CoordError::InvalidEpoch { epoch } => {
                write!(f, "epoch {epoch} exceeds max {MAX_EPOCH}")
            }
            CoordError::EpochRegression { current, requested } => {
                write!(f, "epoch {requested} must be strictly greater than {current}")
            }
            CoordError::SequenceOverflow { node_id, epoch } => {
                write!(f, "sequence overflow for node={node_id} epoch={epoch}")
            }
            CoordError::JobAlreadyExists { job_id } => write!(f, "job {job_id} already exists"),
            CoordError::JobNotFound { job_id } => write!(f, "job {job_id} not found"),
            CoordError::JobTerminal { job_id, state } => {
                write!(f, "job {job_id} is already terminal ({state:?})")
            }
            CoordError::LeaseHeld {
                job_id,
                holder,
                epoch,
                expires_at_ms,
            } => write!(
                f,
                "job {job_id} lease held by owner={holder} epoch={epoch} until {expires_at_ms} ms"
            ),
            CoordError::StaleLeaseEpoch {
                job_id,
                expected_owner,
                expected_epoch,
                got_owner,
                got_epoch,
            } => write!(
                f,
                "stale lease for job {job_id}: expected owner={expected_owner:?} epoch={expected_epoch}, got owner={got_owner} epoch={got_epoch}"
            ),
            CoordError::LeaseExpired {
                job_id,
                epoch,
                expires_at_ms,
                now_ms,
            } => write!(
                f,
                "lease expired for job {job_id} epoch={epoch} at {expires_at_ms} ms (now {now_ms} ms)"
            ),
            CoordError::LeaseEpochOverflow { job_id, epoch } => {
                write!(f, "lease epoch overflow for job {job_id} at epoch={epoch}")
            }
            CoordError::LeaseTransport(msg) => write!(f, "lease transport error: {msg}"),
            CoordError::HostLeaseLost { key, reason } => {
                write!(f, "host lease {key:?} lost: {reason}")
            }
            CoordError::NotLeader { key } => write!(f, "not leader for root pointer {key:?}"),
            CoordError::CasConflict { key, attempts } => {
                write!(f, "CAS conflict for {key:?} after {attempts} attempts")
            }
            CoordError::CasBackend(msg) => write!(f, "CAS backend error: {msg}"),
            CoordError::EpochAllocatorOverflow { key } => {
                write!(f, "monotonic epoch allocator {key:?} overflowed u64::MAX")
            }
        }
    }
}

impl std::error::Error for CoordError {}

/// Hybrid Logical Clock timestamp packed as `[physical_ms: 48][logical: 16]`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct HlcTimestamp {
    pub physical_ms: u64,
    pub logical: u16,
}

impl HlcTimestamp {
    /// Construct a new HLC timestamp after validating `physical_ms <= MAX_PHYSICAL_MS`.
    pub fn new(physical_ms: u64, logical: u16) -> Result<Self, CoordError> {
        if physical_ms > MAX_PHYSICAL_MS {
            return Err(CoordError::PhysicalOverflow { physical_ms });
        }
        Ok(Self {
            physical_ms,
            logical,
        })
    }

    /// Pack `(physical_ms, logical)` into a single order-preserving `u64`.
    #[inline]
    pub fn pack_u64(self) -> Result<u64, CoordError> {
        if self.physical_ms > MAX_PHYSICAL_MS {
            return Err(CoordError::PhysicalOverflow {
                physical_ms: self.physical_ms,
            });
        }
        Ok((self.physical_ms << 16) | u64::from(self.logical))
    }

    /// Unpack a `u64` previously produced by [`Self::pack_u64`].
    #[inline]
    pub const fn unpack_u64(packed: u64) -> Self {
        Self {
            physical_ms: packed >> 16,
            logical: (packed & 0xffff) as u16,
        }
    }

    /// Advance this clock for a local event at wall time `now_ms`.
    ///
    /// Strictly monotonic even if `now_ms` moves backward. Leaves `self`
    /// unchanged if an error is returned.
    pub fn next(&mut self, now_ms: u64) -> Result<Self, CoordError> {
        if now_ms > MAX_PHYSICAL_MS {
            return Err(CoordError::PhysicalOverflow { physical_ms: now_ms });
        }
        let next = if now_ms > self.physical_ms {
            Self {
                physical_ms: now_ms,
                logical: 0,
            }
        } else {
            let logical = self.logical.checked_add(1).ok_or(CoordError::LogicalOverflow {
                physical_ms: self.physical_ms,
            })?;
            Self {
                physical_ms: self.physical_ms,
                logical,
            }
        };
        *self = next;
        Ok(next)
    }

    /// Merge a `remote` timestamp observed at local wall time `now_ms`.
    ///
    /// Rejects `remote` if `remote.physical_ms` exceeds `now_ms` by more than
    /// `max_skew_ms`. Strictly advances past both `self` and `remote` even
    /// under backward local clock jumps. Leaves `self` unchanged on error.
    pub fn observe(
        &mut self,
        remote: Self,
        now_ms: u64,
        max_skew_ms: u64,
    ) -> Result<Self, CoordError> {
        if now_ms > MAX_PHYSICAL_MS {
            return Err(CoordError::PhysicalOverflow { physical_ms: now_ms });
        }
        if remote.physical_ms > MAX_PHYSICAL_MS {
            return Err(CoordError::PhysicalOverflow {
                physical_ms: remote.physical_ms,
            });
        }
        if remote.physical_ms.saturating_sub(now_ms) > max_skew_ms {
            return Err(CoordError::ExcessiveClockSkew {
                remote_ms: remote.physical_ms,
                local_ms: now_ms,
                max_skew_ms,
            });
        }

        let prev = *self;
        let max_phys = prev.physical_ms.max(remote.physical_ms).max(now_ms);
        let logical = if max_phys == prev.physical_ms && max_phys == remote.physical_ms {
            prev.logical
                .max(remote.logical)
                .checked_add(1)
                .ok_or(CoordError::LogicalOverflow {
                    physical_ms: max_phys,
                })?
        } else if max_phys == prev.physical_ms {
            prev.logical
                .checked_add(1)
                .ok_or(CoordError::LogicalOverflow {
                    physical_ms: max_phys,
                })?
        } else if max_phys == remote.physical_ms {
            remote
                .logical
                .checked_add(1)
                .ok_or(CoordError::LogicalOverflow {
                    physical_ms: max_phys,
                })?
        } else {
            0
        };

        let merged = Self {
            physical_ms: max_phys,
            logical,
        };
        *self = merged;
        Ok(merged)
    }
}

/// Collision-free monotonic 64-bit ID generator with bit layout:
/// `[node_id: 12][epoch: 20][seq: 32]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EpochIdGen {
    node_id: u16,
    epoch: u32,
    next_seq: u32,
    exhausted: bool,
}

impl EpochIdGen {
    /// Create a new generator starting at sequence `0`.
    pub fn new(node_id: u16, epoch: u32) -> Result<Self, CoordError> {
        Self::with_start_seq(node_id, epoch, 0)
    }

    /// Create a new generator starting at `start_seq`.
    pub fn with_start_seq(node_id: u16, epoch: u32, start_seq: u32) -> Result<Self, CoordError> {
        if node_id > MAX_NODE_ID {
            return Err(CoordError::InvalidNodeId { node_id });
        }
        if epoch > MAX_EPOCH {
            return Err(CoordError::InvalidEpoch { epoch });
        }
        Ok(Self {
            node_id,
            epoch,
            next_seq: start_seq,
            exhausted: false,
        })
    }

    /// Allocate the next unique monotonic 64-bit ID, failing cleanly instead of wrapping.
    pub fn next_id(&mut self) -> Result<u64, CoordError> {
        if self.exhausted {
            return Err(CoordError::SequenceOverflow {
                node_id: self.node_id,
                epoch: self.epoch,
            });
        }
        let seq = self.next_seq;
        if seq == u32::MAX {
            self.exhausted = true;
        } else {
            self.next_seq = seq + 1;
        }
        Ok(Self::pack_id(self.node_id, self.epoch, seq))
    }

    /// Advance to a strictly higher epoch and reset the sequence counter to `0`.
    pub fn advance_epoch(&mut self, new_epoch: u32) -> Result<(), CoordError> {
        if new_epoch > MAX_EPOCH {
            return Err(CoordError::InvalidEpoch { epoch: new_epoch });
        }
        if new_epoch <= self.epoch {
            return Err(CoordError::EpochRegression {
                current: self.epoch,
                requested: new_epoch,
            });
        }
        self.epoch = new_epoch;
        self.next_seq = 0;
        self.exhausted = false;
        Ok(())
    }

    #[inline]
    pub const fn node_id(&self) -> u16 {
        self.node_id
    }

    #[inline]
    pub const fn epoch(&self) -> u32 {
        self.epoch
    }

    #[inline]
    pub const fn next_seq(&self) -> u32 {
        self.next_seq
    }

    /// Pack `(node_id, epoch, seq)` into a 64-bit ID.
    #[inline]
    pub const fn pack_id(node_id: u16, epoch: u32, seq: u32) -> u64 {
        ((node_id as u64) << (EPOCH_BITS + SEQ_BITS))
            | ((epoch as u64) << SEQ_BITS)
            | (seq as u64)
    }

    /// Unpack a 64-bit ID into `(node_id, epoch, seq)`.
    #[inline]
    pub const fn unpack_id(id: u64) -> (u16, u32, u32) {
        let node_id = (id >> (EPOCH_BITS + SEQ_BITS)) as u16;
        let epoch = ((id >> SEQ_BITS) & ((1u64 << EPOCH_BITS) - 1)) as u32;
        let seq = (id & (u32::MAX as u64)) as u32;
        (node_id, epoch, seq)
    }
}

/// Lifecycle state of a coordinated background job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobState {
    Pending,
    Running,
    Completed,
    Failed,
}

/// Durable progress record for a lease-fenced job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobProgress {
    pub job_id: u64,
    pub state: JobState,
    pub lease_owner: Option<u64>,
    pub lease_epoch: u64,
    pub lease_expires_at_ms: u64,
    pub checkpoint: Vec<u8>,
    pub attempts: u32,
    pub updated_at_ms: u64,
    pub last_error: Option<String>,
}

/// Sans-IO storage contract backing [`JobRunner`] lease fencing and checkpoints.
pub trait JobLeaseStore {
    fn get(&self, job_id: u64) -> Option<JobProgress>;

    fn create_pending(&mut self, job_id: u64, now_ms: u64) -> Result<JobProgress, CoordError>;

    fn acquire_lease(
        &mut self,
        job_id: u64,
        owner_id: u64,
        lease_ttl_ms: u64,
        now_ms: u64,
    ) -> Result<JobProgress, CoordError>;

    fn renew_lease(
        &mut self,
        job_id: u64,
        owner_id: u64,
        epoch: u64,
        lease_ttl_ms: u64,
        now_ms: u64,
    ) -> Result<JobProgress, CoordError>;

    fn save_checkpoint(
        &mut self,
        job_id: u64,
        owner_id: u64,
        epoch: u64,
        checkpoint: Vec<u8>,
        now_ms: u64,
    ) -> Result<JobProgress, CoordError>;

    fn complete(
        &mut self,
        job_id: u64,
        owner_id: u64,
        epoch: u64,
        final_checkpoint: Option<Vec<u8>>,
        now_ms: u64,
    ) -> Result<JobProgress, CoordError>;

    fn fail(
        &mut self,
        job_id: u64,
        owner_id: u64,
        epoch: u64,
        reason: &str,
        retryable: bool,
        now_ms: u64,
    ) -> Result<JobProgress, CoordError>;
}

/// Deterministic in-memory [`JobLeaseStore`] for unit tests and simulations.
#[derive(Debug, Default, Clone)]
pub struct InMemoryJobStore {
    jobs: BTreeMap<u64, JobProgress>,
}

impl InMemoryJobStore {
    pub fn new() -> Self {
        Self::default()
    }

    fn verify_active_fence(
        job: &JobProgress,
        owner_id: u64,
        epoch: u64,
        now_ms: u64,
    ) -> Result<(), CoordError> {
        if matches!(job.state, JobState::Completed | JobState::Failed) {
            return Err(CoordError::JobTerminal {
                job_id: job.job_id,
                state: job.state,
            });
        }
        if job.state != JobState::Running
            || job.lease_owner != Some(owner_id)
            || job.lease_epoch != epoch
        {
            return Err(CoordError::StaleLeaseEpoch {
                job_id: job.job_id,
                expected_owner: job.lease_owner,
                expected_epoch: job.lease_epoch,
                got_owner: owner_id,
                got_epoch: epoch,
            });
        }
        if now_ms >= job.lease_expires_at_ms {
            return Err(CoordError::LeaseExpired {
                job_id: job.job_id,
                epoch: job.lease_epoch,
                expires_at_ms: job.lease_expires_at_ms,
                now_ms,
            });
        }
        Ok(())
    }
}

impl JobLeaseStore for InMemoryJobStore {
    fn get(&self, job_id: u64) -> Option<JobProgress> {
        self.jobs.get(&job_id).cloned()
    }

    fn create_pending(&mut self, job_id: u64, now_ms: u64) -> Result<JobProgress, CoordError> {
        if self.jobs.contains_key(&job_id) {
            return Err(CoordError::JobAlreadyExists { job_id });
        }
        let progress = JobProgress {
            job_id,
            state: JobState::Pending,
            lease_owner: None,
            lease_epoch: 0,
            lease_expires_at_ms: 0,
            checkpoint: Vec::new(),
            attempts: 0,
            updated_at_ms: now_ms,
            last_error: None,
        };
        self.jobs.insert(job_id, progress.clone());
        Ok(progress)
    }

    fn acquire_lease(
        &mut self,
        job_id: u64,
        owner_id: u64,
        lease_ttl_ms: u64,
        now_ms: u64,
    ) -> Result<JobProgress, CoordError> {
        let job = self
            .jobs
            .get_mut(&job_id)
            .ok_or(CoordError::JobNotFound { job_id })?;
        match job.state {
            JobState::Completed | JobState::Failed => {
                return Err(CoordError::JobTerminal {
                    job_id,
                    state: job.state,
                });
            }
            JobState::Running if now_ms < job.lease_expires_at_ms => {
                return Err(CoordError::LeaseHeld {
                    job_id,
                    holder: job.lease_owner.unwrap_or(0),
                    epoch: job.lease_epoch,
                    expires_at_ms: job.lease_expires_at_ms,
                });
            }
            JobState::Pending | JobState::Running => {}
        }

        let next_epoch = job
            .lease_epoch
            .checked_add(1)
            .ok_or(CoordError::LeaseEpochOverflow {
                job_id,
                epoch: job.lease_epoch,
            })?;
        job.state = JobState::Running;
        job.lease_owner = Some(owner_id);
        job.lease_epoch = next_epoch;
        job.lease_expires_at_ms = now_ms.saturating_add(lease_ttl_ms);
        job.attempts = job.attempts.saturating_add(1);
        job.updated_at_ms = now_ms;
        Ok(job.clone())
    }

    fn renew_lease(
        &mut self,
        job_id: u64,
        owner_id: u64,
        epoch: u64,
        lease_ttl_ms: u64,
        now_ms: u64,
    ) -> Result<JobProgress, CoordError> {
        let job = self
            .jobs
            .get_mut(&job_id)
            .ok_or(CoordError::JobNotFound { job_id })?;
        Self::verify_active_fence(job, owner_id, epoch, now_ms)?;
        job.lease_expires_at_ms = now_ms.saturating_add(lease_ttl_ms);
        job.updated_at_ms = now_ms;
        Ok(job.clone())
    }

    fn save_checkpoint(
        &mut self,
        job_id: u64,
        owner_id: u64,
        epoch: u64,
        checkpoint: Vec<u8>,
        now_ms: u64,
    ) -> Result<JobProgress, CoordError> {
        let job = self
            .jobs
            .get_mut(&job_id)
            .ok_or(CoordError::JobNotFound { job_id })?;
        Self::verify_active_fence(job, owner_id, epoch, now_ms)?;
        job.checkpoint = checkpoint;
        job.updated_at_ms = now_ms;
        Ok(job.clone())
    }

    fn complete(
        &mut self,
        job_id: u64,
        owner_id: u64,
        epoch: u64,
        final_checkpoint: Option<Vec<u8>>,
        now_ms: u64,
    ) -> Result<JobProgress, CoordError> {
        let job = self
            .jobs
            .get_mut(&job_id)
            .ok_or(CoordError::JobNotFound { job_id })?;
        Self::verify_active_fence(job, owner_id, epoch, now_ms)?;
        if let Some(cp) = final_checkpoint {
            job.checkpoint = cp;
        }
        job.state = JobState::Completed;
        job.lease_owner = None;
        job.lease_expires_at_ms = 0;
        job.updated_at_ms = now_ms;
        Ok(job.clone())
    }

    fn fail(
        &mut self,
        job_id: u64,
        owner_id: u64,
        epoch: u64,
        reason: &str,
        retryable: bool,
        now_ms: u64,
    ) -> Result<JobProgress, CoordError> {
        let job = self
            .jobs
            .get_mut(&job_id)
            .ok_or(CoordError::JobNotFound { job_id })?;
        Self::verify_active_fence(job, owner_id, epoch, now_ms)?;
        job.last_error = Some(reason.to_string());
        job.lease_owner = None;
        job.lease_expires_at_ms = 0;
        job.state = if retryable {
            JobState::Pending
        } else {
            JobState::Failed
        };
        job.updated_at_ms = now_ms;
        Ok(job.clone())
    }
}

/// Lease-fenced job driver for a single worker identity over a [`JobLeaseStore`].
pub struct JobRunner<S: JobLeaseStore> {
    store: S,
    owner_id: u64,
    lease_ttl_ms: u64,
}

impl<S: JobLeaseStore> JobRunner<S> {
    pub fn new(store: S, owner_id: u64, lease_ttl_ms: u64) -> Self {
        Self {
            store,
            owner_id,
            lease_ttl_ms,
        }
    }

    #[inline]
    pub fn owner_id(&self) -> u64 {
        self.owner_id
    }

    #[inline]
    pub fn lease_ttl_ms(&self) -> u64 {
        self.lease_ttl_ms
    }

    #[inline]
    pub fn store(&self) -> &S {
        &self.store
    }

    #[inline]
    pub fn store_mut(&mut self) -> &mut S {
        &mut self.store
    }

    #[inline]
    pub fn into_store(self) -> S {
        self.store
    }

    pub fn get(&self, job_id: u64) -> Option<JobProgress> {
        self.store.get(job_id)
    }

    pub fn acquire(&mut self, job_id: u64, now_ms: u64) -> Result<JobProgress, CoordError> {
        self.store
            .acquire_lease(job_id, self.owner_id, self.lease_ttl_ms, now_ms)
    }

    pub fn renew(&mut self, job_id: u64, epoch: u64, now_ms: u64) -> Result<JobProgress, CoordError> {
        self.store
            .renew_lease(job_id, self.owner_id, epoch, self.lease_ttl_ms, now_ms)
    }

    pub fn checkpoint(
        &mut self,
        job_id: u64,
        epoch: u64,
        data: Vec<u8>,
        now_ms: u64,
    ) -> Result<JobProgress, CoordError> {
        self.store
            .save_checkpoint(job_id, self.owner_id, epoch, data, now_ms)
    }

    pub fn complete(
        &mut self,
        job_id: u64,
        epoch: u64,
        final_checkpoint: Option<Vec<u8>>,
        now_ms: u64,
    ) -> Result<JobProgress, CoordError> {
        self.store
            .complete(job_id, self.owner_id, epoch, final_checkpoint, now_ms)
    }

    pub fn fail(
        &mut self,
        job_id: u64,
        epoch: u64,
        reason: &str,
        retryable: bool,
        now_ms: u64,
    ) -> Result<JobProgress, CoordError> {
        self.store
            .fail(job_id, self.owner_id, epoch, reason, retryable, now_ms)
    }
}
