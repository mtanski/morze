//! Asynchronous SSTable read driver enabling `MorzeCursor` to yield
//! `turso_core::types::IOResult::IO` on metadata/block cache misses instead of
//! blocking the owning lane reactor thread.

use std::sync::{Arc, OnceLock};

use turso_core::types::IOCompletions;
use turso_core::{Completion, CompletionError};

/// Kind of SSTable range requested by `morze-lsm` on cache miss.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SstReadKind {
    Meta,
    Block,
}

/// Asynchronous SSTable metadata/block reader attached to [`crate::MorzeRowEngine`]
/// or [`crate::LaneRowEngine`] (for example over `FiberFsClient` / `lfs` files).
pub trait AsyncSstIo: Send + Sync {
    /// Submit a non-blocking read for `[offset, offset + len)` of `chunk_id`.
    ///
    /// The returned [`PendingSstRead::completion`] finishes once the bytes (or
    /// error) have been stored into its wait-free result slot.
    fn submit_read(
        &self,
        kind: SstReadKind,
        sst_id: u64,
        chunk_id: u128,
        offset: u64,
        len: u32,
    ) -> PendingSstRead;
}

/// Producer handle used by an [`AsyncSstIo`] backend to resolve a
/// [`PendingSstRead`] when the underlying read completes.
///
/// Dropping an unresolved handle records an abort error so a cancelled or
/// panicking backend cannot stall a cursor indefinitely.
pub struct SstReadHandle {
    completion: Completion,
    slot: Arc<OnceLock<Result<Vec<u8>, String>>>,
}

impl SstReadHandle {
    /// Fulfill the pending read with `bytes` and signal the `turso_core::Completion`.
    pub fn complete_ok(self, bytes: Vec<u8>) {
        let len = i32::try_from(bytes.len()).unwrap_or(i32::MAX);
        let _ = self.slot.set(Ok(bytes));
        self.completion.complete(len);
    }

    /// Fail the pending read with `err` and signal the `turso_core::Completion`.
    pub fn complete_err(self, err: String) {
        let _ = self.slot.set(Err(err));
        self.completion.error(CompletionError::Aborted);
    }
}

impl Drop for SstReadHandle {
    fn drop(&mut self) {
        if self.slot.get().is_none() {
            let _ = self
                .slot
                .set(Err("async SST read handle dropped before completion".to_string()));
        }
        if !self.completion.finished() {
            self.completion.error(CompletionError::Aborted);
        }
    }
}

/// In-flight asynchronous SSTable read tracked by a cursor across `IOResult::IO`
/// suspend/resume cycles.
pub struct PendingSstRead {
    pub kind: SstReadKind,
    pub sst_id: u64,
    pub chunk_id: u128,
    pub offset: u64,
    pub len: u32,
    completion: Completion,
    slot: Arc<OnceLock<Result<Vec<u8>, String>>>,
}

impl PendingSstRead {
    /// Create a fresh unresolved `(PendingSstRead, SstReadHandle)` pair backed
    /// by a real `turso_core::Completion` (lock-free `OnceLock` result slot).
    pub fn new(
        kind: SstReadKind,
        sst_id: u64,
        chunk_id: u128,
        offset: u64,
        len: u32,
    ) -> (Self, SstReadHandle) {
        let slot = Arc::new(OnceLock::new());
        let completion = Completion::new_sync(|_| {});
        let pending = Self {
            kind,
            sst_id,
            chunk_id,
            offset,
            len,
            completion: completion.clone(),
            slot: Arc::clone(&slot),
        };
        let handle = SstReadHandle { completion, slot };
        (pending, handle)
    }

    /// Returns `true` once the backend has resolved this read.
    #[inline]
    pub fn is_finished(&self) -> bool {
        self.completion.finished()
    }

    /// Wrap the underlying `turso_core::Completion` for returning `IOResult::IO`.
    #[inline]
    pub fn io_completions(&self) -> IOCompletions {
        IOCompletions(self.completion.clone())
    }

    /// Consume a finished read and return its fetched bytes or error string.
    pub fn take_result(self) -> Result<Vec<u8>, String> {
        let res = match Arc::try_unwrap(self.slot) {
            Ok(lock) => lock.into_inner(),
            Err(arc) => arc.get().cloned(),
        };
        match res {
            Some(res) => res,
            None => match self.completion.get_error() {
                Some(err) => Err(format!("async SST read failed: {err}")),
                None => Err("async SST read completed without result payload".to_string()),
            },
        }
    }
}
