//! Shared device capability and durability policy types.
//!
//! Defined here (sans-IO, minimal dependencies) so protocol crates and
//! pure-Tokio clients can use them without pulling in `diskio`, `laneio`,
//! `io-uring`, or `reactor`.

use serde::{Deserialize, Serialize};

/// Physical device class, controlling unit sizing and discard semantics.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DeviceClass {
    Nvme,
    Zns,
    CmrHdd,
    HmSmr,
}

/// How durable a completed write is: the device capability that
/// decides whether a batch needs an explicit flush after its writes
/// complete.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FlushPolicy {
    /// FSYNC after every batch (safe default: files, unknown drives).
    Fsync,
    /// Delayed group commit (default): batch writes complete without
    /// an accompanying flush; the caller periodically calls
    /// `BlockDevice::sync` after at most `max_ms` milliseconds (or
    /// `SYNC_BYTES`). This is the fast path for replicated
    /// deployments that can recover recent writes from peers. It is
    /// not a durability guarantee for a single node.
    Delayed { max_ms: u64 },
    /// No flush barrier: skips `fdatasync`/`IORING_OP_FSYNC` SQEs after
    /// writes complete. Unsafe for crash durability; intended for
    /// benchmarking and ephemeral use only. Real PLP drives should use
    /// `Durable` or `Fsync`, which benefit from fast hardware flushes.
    None,
    /// Group-committed durable tier: put tickets fire `Ok` only after
    /// an `fdatasync` covering their batch (records + commit block)
    /// completes. At most one `fdatasync` is in flight per lane; a
    /// load-active timer closes batches after `commit_ms` milliseconds.
    Durable { commit_ms: u64 },
}
