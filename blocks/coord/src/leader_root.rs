//! Leader-owned root pointer with `persist_mu` serialization, CAS commits,
//! and [`DurableSnapshotProof`] tokens.

use std::collections::BTreeMap;
use std::sync::Mutex;

use crate::CoordError;

const DEFAULT_MAX_CAS_RETRIES: usize = 8;

/// Unforgeable proof token returned only by durable commit methods.
///
/// Because its constructor is private to this module, callers cannot enqueue
/// GC or reclaim obsolete state without first obtaining a proof from a
/// committed root pointer update.
#[derive(Debug, PartialEq, Eq)]
pub struct DurableSnapshotProof {
    epoch: u64,
    version: u64,
}

impl DurableSnapshotProof {
    fn new(epoch: u64, version: u64) -> Self {
        Self { epoch, version }
    }

    #[inline]
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    #[inline]
    pub fn version(&self) -> u64 {
        self.version
    }
}

/// Errors returned by [`KvCas::cas`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CasError {
    Conflict { current_version: u64 },
    Backend(String),
}

/// Minimal compare-and-swap KV backend used by [`LeaderRootPointer`] and
/// [`crate::epoch_alloc::MonotonicEpochAllocator`].
pub trait KvCas: Send {
    /// Return `(version, value)` for `key`, or `Ok(None)` if absent.
    fn get(&self, key: &str) -> Result<Option<(u64, Vec<u8>)>, String>;

    /// Atomically replace `key` iff its current version equals `expected_version`
    /// (`0` means create-if-not-exists). Returns the new strictly higher version.
    fn cas(&mut self, key: &str, expected_version: u64, value: Vec<u8>) -> Result<u64, CasError>;
}

/// Deterministic in-memory [`KvCas`] implementation for tests and simulations.
#[derive(Debug, Default, Clone)]
pub struct InMemoryKvCas {
    entries: BTreeMap<String, (u64, Vec<u8>)>,
}

impl InMemoryKvCas {
    pub fn new() -> Self {
        Self::default()
    }

    /// Directly overwrite or insert a key (useful to simulate concurrent writers in tests).
    pub fn force_put(&mut self, key: impl Into<String>, value: Vec<u8>) -> u64 {
        let key = key.into();
        let next = self.entries.get(&key).map(|(v, _)| v + 1).unwrap_or(1);
        self.entries.insert(key, (next, value));
        next
    }
}

impl KvCas for InMemoryKvCas {
    fn get(&self, key: &str) -> Result<Option<(u64, Vec<u8>)>, String> {
        Ok(self.entries.get(key).cloned())
    }

    fn cas(&mut self, key: &str, expected_version: u64, value: Vec<u8>) -> Result<u64, CasError> {
        let current = self.entries.get(key).map(|(v, _)| *v).unwrap_or(0);
        if current != expected_version {
            return Err(CasError::Conflict {
                current_version: current,
            });
        }
        let next = current
            .checked_add(1)
            .ok_or_else(|| CasError::Backend("version overflow".into()))?;
        self.entries.insert(key.to_string(), (next, value));
        Ok(next)
    }
}

/// Codec for serializing root pointer payloads without external crates.
pub trait RootCodec<T>: Send {
    fn encode(&self, value: &T) -> Vec<u8>;
    fn decode(&self, bytes: &[u8]) -> Result<T, String>;

    /// Optional leader epoch embedded in the decoded payload.
    ///
    /// When this returns `Some(stored_epoch)` with `stored_epoch > leader_epoch`,
    /// [`LeaderRootPointer`] refuses to overwrite the newer leader's root,
    /// steps down, and fails closed with [`CoordError::NotLeader`].
    fn leader_epoch(_value: &T) -> Option<u64> {
        None
    }
}

struct Inner<T, C, K> {
    store: C,
    codec: K,
    leader_epoch: Option<u64>,
    last_leader_epoch: u64,
    cached_version: u64,
    cached: Option<T>,
}

/// Leader-elected root pointer serialized by `persist_mu` and backed by [`KvCas`].
pub struct LeaderRootPointer<T, C: KvCas, K: RootCodec<T>> {
    key: String,
    max_retries: usize,
    persist_mu: Mutex<Inner<T, C, K>>,
}

impl<T: Clone, C: KvCas, K: RootCodec<T>> LeaderRootPointer<T, C, K> {
    pub fn new(key: impl Into<String>, store: C, codec: K) -> Self {
        Self {
            key: key.into(),
            max_retries: DEFAULT_MAX_CAS_RETRIES,
            persist_mu: Mutex::new(Inner {
                store,
                codec,
                leader_epoch: None,
                last_leader_epoch: 0,
                cached_version: 0,
                cached: None,
            }),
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

    /// Become leader at `epoch` (must be strictly greater than any prior epoch
    /// held by this instance) and refresh state from storage.
    pub fn acquire_leadership(&self, epoch: u64) -> Result<Option<(u64, T)>, CoordError> {
        let mut inner = self
            .persist_mu
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if epoch <= inner.last_leader_epoch {
            return Err(CoordError::CasConflict {
                key: self.key.clone(),
                attempts: 1,
            });
        }
        let loaded = load_and_cache(&self.key, &mut inner)?;
        if let Some((_, ref val)) = loaded {
            if let Some(stored_epoch) = K::leader_epoch(val) {
                if stored_epoch > epoch {
                    return Err(CoordError::CasConflict {
                        key: self.key.clone(),
                        attempts: 1,
                    });
                }
            }
        }
        inner.leader_epoch = Some(epoch);
        inner.last_leader_epoch = epoch;
        Ok(loaded)
    }

    /// Relinquish leadership so subsequent commits fail closed.
    pub fn step_down(&self) {
        let mut inner = self
            .persist_mu
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        inner.leader_epoch = None;
    }

    pub fn leader_epoch(&self) -> Option<u64> {
        self.persist_mu
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .leader_epoch
    }

    /// Refresh cached root value from the backing [`KvCas`].
    pub fn refresh(&self) -> Result<Option<(u64, T)>, CoordError> {
        let mut inner = self
            .persist_mu
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        load_and_cache(&self.key, &mut inner)
    }

    /// Execute `update` while holding `persist_mu`, persist via CAS with bounded
    /// conflict retry, and return `(new_version, DurableSnapshotProof)` on success.
    pub fn commit<F>(&self, mut update: F) -> Result<(u64, DurableSnapshotProof), CoordError>
    where
        F: FnMut(Option<&T>) -> T,
    {
        let mut inner = self
            .persist_mu
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let Some(epoch) = inner.leader_epoch else {
            return Err(CoordError::NotLeader {
                key: self.key.clone(),
            });
        };
        if let Some(stored_epoch) = inner.cached.as_ref().and_then(K::leader_epoch) {
            if stored_epoch > epoch {
                inner.leader_epoch = None;
                return Err(CoordError::NotLeader {
                    key: self.key.clone(),
                });
            }
        }

        for attempt in 1..=self.max_retries {
            let candidate = update(inner.cached.as_ref());
            let encoded = inner.codec.encode(&candidate);
            let expected = inner.cached_version;

            match inner.store.cas(&self.key, expected, encoded) {
                Ok(new_version) => {
                    inner.cached_version = new_version;
                    inner.cached = Some(candidate);
                    return Ok((new_version, DurableSnapshotProof::new(epoch, new_version)));
                }
                Err(CasError::Conflict { .. }) => {
                    load_and_cache(&self.key, &mut inner)?;
                    if let Some(stored_epoch) = inner.cached.as_ref().and_then(K::leader_epoch) {
                        if stored_epoch > epoch {
                            inner.leader_epoch = None;
                            return Err(CoordError::NotLeader {
                                key: self.key.clone(),
                            });
                        }
                    }
                    if attempt == self.max_retries {
                        return Err(CoordError::CasConflict {
                            key: self.key.clone(),
                            attempts: attempt,
                        });
                    }
                }
                Err(CasError::Backend(msg)) => {
                    return Err(CoordError::CasBackend(msg));
                }
            }
        }

        Err(CoordError::CasConflict {
            key: self.key.clone(),
            attempts: self.max_retries,
        })
    }

    /// Inspect the backing store in tests (runs under `persist_mu`).
    pub fn with_store<R>(&self, f: impl FnOnce(&mut C) -> R) -> R {
        let mut inner = self
            .persist_mu
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        f(&mut inner.store)
    }
}

fn load_and_cache<T: Clone, C: KvCas, K: RootCodec<T>>(
    key: &str,
    inner: &mut Inner<T, C, K>,
) -> Result<Option<(u64, T)>, CoordError> {
    match inner.store.get(key).map_err(CoordError::CasBackend)? {
        Some((version, bytes)) => {
            let decoded = inner
                .codec
                .decode(&bytes)
                .map_err(CoordError::CasBackend)?;
            inner.cached_version = version;
            inner.cached = Some(decoded.clone());
            Ok(Some((version, decoded)))
        }
        None => {
            inner.cached_version = 0;
            inner.cached = None;
            Ok(None)
        }
    }
}
