//! Strictly monotonic cluster-wide epoch allocator backed by [`KvCas`].

use crate::leader_root::{CasError, KvCas};
use crate::CoordError;

const DEFAULT_MAX_RETRIES: usize = 16;

/// Allocates strictly increasing `u64` epochs using a CAS counter loop.
pub struct MonotonicEpochAllocator<C: KvCas> {
    key: String,
    store: C,
    max_retries: usize,
}

impl<C: KvCas> MonotonicEpochAllocator<C> {
    pub fn new(key: impl Into<String>, store: C) -> Self {
        Self {
            key: key.into(),
            store,
            max_retries: DEFAULT_MAX_RETRIES,
        }
    }

    pub fn with_max_retries(mut self, max_retries: usize) -> Self {
        self.max_retries = max_retries.max(1);
        self
    }

    #[inline]
    pub fn key(&self) -> &str {
        &self.key
    }

    /// Read the last allocated epoch (`0` if the counter key does not exist yet).
    pub fn current_epoch(&self) -> Result<u64, CoordError> {
        match self.store.get(&self.key).map_err(CoordError::CasBackend)? {
            Some((_, bytes)) => decode_u64(&self.key, &bytes),
            None => Ok(0),
        }
    }

    /// Atomically increment the counter and return the newly allocated epoch.
    pub fn next_epoch(&mut self) -> Result<u64, CoordError> {
        for attempt in 1..=self.max_retries {
            let (expected_version, current) = match self
                .store
                .get(&self.key)
                .map_err(CoordError::CasBackend)?
            {
                Some((ver, bytes)) => (ver, decode_u64(&self.key, &bytes)?),
                None => (0, 0),
            };

            let next = current
                .checked_add(1)
                .ok_or_else(|| CoordError::EpochAllocatorOverflow {
                    key: self.key.clone(),
                })?;

            match self
                .store
                .cas(&self.key, expected_version, next.to_le_bytes().to_vec())
            {
                Ok(_) => return Ok(next),
                Err(CasError::Conflict { .. }) => {
                    if attempt == self.max_retries {
                        return Err(CoordError::CasConflict {
                            key: self.key.clone(),
                            attempts: attempt,
                        });
                    }
                }
                Err(CasError::Backend(msg)) => return Err(CoordError::CasBackend(msg)),
            }
        }

        Err(CoordError::CasConflict {
            key: self.key.clone(),
            attempts: self.max_retries,
        })
    }

    pub fn store_mut(&mut self) -> &mut C {
        &mut self.store
    }
}

fn decode_u64(key: &str, bytes: &[u8]) -> Result<u64, CoordError> {
    if bytes.len() != 8 {
        return Err(CoordError::CasBackend(format!(
            "epoch counter {key:?} has invalid length {} (expected 8)",
            bytes.len()
        )));
    }
    let arr: [u8; 8] = bytes.try_into().unwrap();
    Ok(u64::from_le_bytes(arr))
}
