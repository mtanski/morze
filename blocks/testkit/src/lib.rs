//! Shared testkit defining Morze's split chunk-store traits, an
//! [`InMemoryCluster`] modeling real `snode` semantics (`OP_POOL_SEAL`,
//! offset mismatch, `MZVR` version headers, `NotFound`), and a composable
//! deterministic [`FaultInjectStore`] wrapper.

#![deny(unused_must_use)]

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

/// Magic bytes for the 16-byte `snode` version header.
pub const MZVR_MAGIC: &[u8; 4] = b"MZVR";
/// Length in bytes of an encoded `MZVR` version header.
pub const MZVR_HEADER_LEN: usize = 16;

/// Errors returned by [`ImmutableChunkStore`] and [`AppendableLogStore`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChunkStoreError {
    NotFound { key: String },
    Sealed { key: String, final_size: u64 },
    OffsetMismatch { key: String, expected: u64, got: u64 },
    FencingEpochStale { key: String, current: u64, got: u64 },
    Timeout { op: &'static str },
    StorageFull { op: &'static str },
    CorruptHeader { key: String, reason: String },
    InvalidArgument(String),
}

impl fmt::Display for ChunkStoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ChunkStoreError::NotFound { key } => write!(f, "chunk {key:?} not found"),
            ChunkStoreError::Sealed { key, final_size } => {
                write!(f, "chunk {key:?} is sealed at {final_size} bytes")
            }
            ChunkStoreError::OffsetMismatch { key, expected, got } => {
                write!(
                    f,
                    "offset mismatch on {key:?}: expected {expected}, got {got}"
                )
            }
            ChunkStoreError::FencingEpochStale { key, current, got } => {
                write!(
                    f,
                    "stale fencing epoch on {key:?}: current {current}, got {got}"
                )
            }
            ChunkStoreError::Timeout { op } => write!(f, "timeout during {op}"),
            ChunkStoreError::StorageFull { op } => write!(f, "ENOSPC / storage full during {op}"),
            ChunkStoreError::CorruptHeader { key, reason } => {
                write!(f, "corrupt MZVR header on {key:?}: {reason}")
            }
            ChunkStoreError::InvalidArgument(msg) => write!(f, "invalid argument: {msg}"),
        }
    }
}

impl std::error::Error for ChunkStoreError {}

/// Metadata for a sealed/immutable chunk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkMeta {
    pub size: u64,
    pub version: u64,
    pub sealed: bool,
}

/// Status of an appendable log chunk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogStatus {
    pub len: u64,
    pub epoch: u64,
    pub sealed: bool,
}

/// Sealed, immutable chunk store (safe to cache).
pub trait ImmutableChunkStore {
    fn get(&self, key: &str) -> Result<Vec<u8>, ChunkStoreError>;
    fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>, ChunkStoreError>;
    fn put_immutable(&mut self, key: &str, data: &[u8]) -> Result<(), ChunkStoreError>;
    fn head(&self, key: &str) -> Result<ChunkMeta, ChunkStoreError>;
}

/// Append-only log store with fencing epoch, offset check, and `OP_POOL_SEAL`.
pub trait AppendableLogStore {
    fn append(
        &mut self,
        key: &str,
        expected_offset: u64,
        epoch: u64,
        data: &[u8],
    ) -> Result<u64, ChunkStoreError>;

    fn seal(&mut self, key: &str, epoch: u64) -> Result<u64, ChunkStoreError>;

    fn read_log(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>, ChunkStoreError>;

    fn log_status(&self, key: &str) -> Result<LogStatus, ChunkStoreError>;
}

/// Encode a 16-byte `MZVR` version header (`[magic:4][flags:4][version:8]`).
pub fn encode_mzvr_header(version: u64, flags: u32) -> [u8; MZVR_HEADER_LEN] {
    let mut hdr = [0u8; MZVR_HEADER_LEN];
    hdr[0..4].copy_from_slice(MZVR_MAGIC);
    hdr[4..8].copy_from_slice(&flags.to_le_bytes());
    hdr[8..16].copy_from_slice(&version.to_le_bytes());
    hdr
}

/// Strip and validate a 16-byte `MZVR` header, returning `(version, payload)`.
pub fn strip_mzvr_header<'a>(key: &str, raw: &'a [u8]) -> Result<(u64, &'a [u8]), ChunkStoreError> {
    if raw.len() < MZVR_HEADER_LEN {
        return Err(ChunkStoreError::CorruptHeader {
            key: key.to_string(),
            reason: format!("truncated header: {} < {MZVR_HEADER_LEN}", raw.len()),
        });
    }
    if &raw[0..4] != MZVR_MAGIC {
        return Err(ChunkStoreError::CorruptHeader {
            key: key.to_string(),
            reason: "bad MZVR magic".into(),
        });
    }
    let version = u64::from_le_bytes(raw[8..16].try_into().unwrap());
    Ok((version, &raw[MZVR_HEADER_LEN..]))
}

#[derive(Debug, Clone)]
struct ImmutableEntry {
    raw: Vec<u8>, // MZVR header + payload
}

#[derive(Debug, Clone)]
struct LogEntry {
    data: Vec<u8>,
    epoch: u64,
    sealed: bool,
}

/// In-memory cluster modeling real `snode` immutable and appendable semantics.
#[derive(Debug, Default, Clone)]
pub struct InMemoryCluster {
    immutable: BTreeMap<String, ImmutableEntry>,
    logs: BTreeMap<String, LogEntry>,
    next_version: u64,
}

impl InMemoryCluster {
    pub fn new() -> Self {
        Self::default()
    }

    /// Return raw on-wire bytes (including the 16-byte `MZVR` header) for an immutable chunk.
    pub fn raw_immutable_bytes(&self, key: &str) -> Option<&[u8]> {
        self.immutable.get(key).map(|e| e.raw.as_slice())
    }

    /// Overwrite raw bytes of an immutable chunk to test corrupt `MZVR` header handling.
    pub fn corrupt_immutable_raw(&mut self, key: impl Into<String>, raw: Vec<u8>) {
        self.immutable.insert(key.into(), ImmutableEntry { raw });
    }
}

impl ImmutableChunkStore for InMemoryCluster {
    fn get(&self, key: &str) -> Result<Vec<u8>, ChunkStoreError> {
        let entry = self
            .immutable
            .get(key)
            .ok_or_else(|| ChunkStoreError::NotFound {
                key: key.to_string(),
            })?;
        let (_, payload) = strip_mzvr_header(key, &entry.raw)?;
        Ok(payload.to_vec())
    }

    fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>, ChunkStoreError> {
        let entry = self
            .immutable
            .get(key)
            .ok_or_else(|| ChunkStoreError::NotFound {
                key: key.to_string(),
            })?;
        let (_, payload) = strip_mzvr_header(key, &entry.raw)?;
        slice_range(key, payload, offset, len)
    }

    fn put_immutable(&mut self, key: &str, data: &[u8]) -> Result<(), ChunkStoreError> {
        if let Some(existing) = self.immutable.get(key) {
            let (_, payload) = strip_mzvr_header(key, &existing.raw)?;
            if payload == data {
                return Ok(());
            }
            return Err(ChunkStoreError::Sealed {
                key: key.to_string(),
                final_size: payload.len() as u64,
            });
        }
        self.next_version = self.next_version.saturating_add(1);
        let hdr = encode_mzvr_header(self.next_version, 0);
        let mut raw = Vec::with_capacity(MZVR_HEADER_LEN + data.len());
        raw.extend_from_slice(&hdr);
        raw.extend_from_slice(data);
        self.immutable.insert(key.to_string(), ImmutableEntry { raw });
        Ok(())
    }

    fn head(&self, key: &str) -> Result<ChunkMeta, ChunkStoreError> {
        let entry = self
            .immutable
            .get(key)
            .ok_or_else(|| ChunkStoreError::NotFound {
                key: key.to_string(),
            })?;
        let (version, payload) = strip_mzvr_header(key, &entry.raw)?;
        Ok(ChunkMeta {
            size: payload.len() as u64,
            version,
            sealed: true,
        })
    }
}

impl AppendableLogStore for InMemoryCluster {
    fn append(
        &mut self,
        key: &str,
        expected_offset: u64,
        epoch: u64,
        data: &[u8],
    ) -> Result<u64, ChunkStoreError> {
        let entry = self.logs.entry(key.to_string()).or_insert_with(|| LogEntry {
            data: Vec::new(),
            epoch,
            sealed: false,
        });
        if epoch < entry.epoch {
            return Err(ChunkStoreError::FencingEpochStale {
                key: key.to_string(),
                current: entry.epoch,
                got: epoch,
            });
        }
        if entry.sealed {
            return Err(ChunkStoreError::Sealed {
                key: key.to_string(),
                final_size: entry.data.len() as u64,
            });
        }
        let current_len = entry.data.len() as u64;
        if expected_offset != current_len {
            return Err(ChunkStoreError::OffsetMismatch {
                key: key.to_string(),
                expected: current_len,
                got: expected_offset,
            });
        }
        entry.epoch = epoch;
        entry.data.extend_from_slice(data);
        Ok(entry.data.len() as u64)
    }

    fn seal(&mut self, key: &str, epoch: u64) -> Result<u64, ChunkStoreError> {
        let entry = self
            .logs
            .get_mut(key)
            .ok_or_else(|| ChunkStoreError::NotFound {
                key: key.to_string(),
            })?;
        if epoch < entry.epoch {
            return Err(ChunkStoreError::FencingEpochStale {
                key: key.to_string(),
                current: entry.epoch,
                got: epoch,
            });
        }
        entry.epoch = epoch;
        entry.sealed = true;
        Ok(entry.data.len() as u64)
    }

    fn read_log(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>, ChunkStoreError> {
        let entry = self.logs.get(key).ok_or_else(|| ChunkStoreError::NotFound {
            key: key.to_string(),
        })?;
        slice_range(key, &entry.data, offset, len)
    }

    fn log_status(&self, key: &str) -> Result<LogStatus, ChunkStoreError> {
        let entry = self.logs.get(key).ok_or_else(|| ChunkStoreError::NotFound {
            key: key.to_string(),
        })?;
        Ok(LogStatus {
            len: entry.data.len() as u64,
            epoch: entry.epoch,
            sealed: entry.sealed,
        })
    }
}

fn slice_range(
    key: &str,
    data: &[u8],
    offset: u64,
    len: u64,
) -> Result<Vec<u8>, ChunkStoreError> {
    let start = usize::try_from(offset)
        .map_err(|_| ChunkStoreError::InvalidArgument(format!("offset overflow on {key:?}")))?;
    if start > data.len() {
        return Err(ChunkStoreError::OffsetMismatch {
            key: key.to_string(),
            expected: data.len() as u64,
            got: offset,
        });
    }
    let count = usize::try_from(len).unwrap_or(data.len());
    let end = start.saturating_add(count).min(data.len());
    Ok(data[start..end].to_vec())
}

/// Fault types supported by [`FaultInjectStore`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FaultKind {
    NotFound,
    Sealed,
    OffsetMismatch,
    Timeout,
    StorageFull,
}

impl FaultKind {
    fn to_error(self, op: &'static str, key: &str) -> ChunkStoreError {
        match self {
            FaultKind::NotFound => ChunkStoreError::NotFound {
                key: key.to_string(),
            },
            FaultKind::Sealed => ChunkStoreError::Sealed {
                key: key.to_string(),
                final_size: 0,
            },
            FaultKind::OffsetMismatch => ChunkStoreError::OffsetMismatch {
                key: key.to_string(),
                expected: 0,
                got: 1,
            },
            FaultKind::Timeout => ChunkStoreError::Timeout { op },
            FaultKind::StorageFull => ChunkStoreError::StorageFull { op },
        }
    }
}

/// Deterministic fault injection wrapper around any chunk or log store.
///
/// Faults can be queued explicitly via [`Self::inject_next`] or triggered
/// probabilistically from a fixed seed via [`Self::with_probabilistic_fault`].
pub struct FaultInjectStore<S> {
    inner: S,
    rng_state: AtomicU64,
    faults_injected: AtomicU64,
    fault_ppm: u32,
    palette: Vec<FaultKind>,
    scripted: Mutex<VecDeque<FaultKind>>,
}

impl<S> FaultInjectStore<S> {
    pub fn new(inner: S, seed: u64) -> Self {
        Self {
            inner,
            rng_state: AtomicU64::new(seed),
            faults_injected: AtomicU64::new(0),
            fault_ppm: 0,
            palette: Vec::new(),
            scripted: Mutex::new(VecDeque::new()),
        }
    }

    /// Enable deterministic probabilistic fault injection at `fault_ppm` parts
    /// per million (e.g. `100_000` = 10%, `1_000_000` = 100%).
    pub fn with_probabilistic_fault(mut self, fault_ppm: u32, palette: Vec<FaultKind>) -> Self {
        self.fault_ppm = fault_ppm.min(1_000_000);
        self.palette = palette;
        self
    }

    /// Enqueue a specific fault to fire on the very next operation.
    pub fn inject_next(&self, fault: FaultKind) {
        self.scripted
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push_back(fault);
    }

    pub fn faults_injected(&self) -> u64 {
        self.faults_injected.load(Ordering::Relaxed)
    }

    pub fn inner(&self) -> &S {
        &self.inner
    }

    pub fn inner_mut(&mut self) -> &mut S {
        &mut self.inner
    }

    pub fn into_inner(self) -> S {
        self.inner
    }

    fn maybe_fault(&self, op: &'static str, key: &str) -> Result<(), ChunkStoreError> {
        if let Some(fault) = self
            .scripted
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .pop_front()
        {
            self.faults_injected.fetch_add(1, Ordering::Relaxed);
            return Err(fault.to_error(op, key));
        }

        if self.fault_ppm == 0 || self.palette.is_empty() {
            return Ok(());
        }

        let r = self.next_rand();
        if (r % 1_000_000) < u64::from(self.fault_ppm) {
            let idx = (self.next_rand() as usize) % self.palette.len();
            let fault = self.palette[idx];
            self.faults_injected.fetch_add(1, Ordering::Relaxed);
            return Err(fault.to_error(op, key));
        }
        Ok(())
    }

    // SplitMix64 deterministic step.
    fn next_rand(&self) -> u64 {
        let prev = self.rng_state.fetch_add(0x9e37_79b9_7f4a_7c15, Ordering::Relaxed);
        let mut z = prev.wrapping_add(0x9e37_79b9_7f4a_7c15);
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
}

impl<S: ImmutableChunkStore> ImmutableChunkStore for FaultInjectStore<S> {
    fn get(&self, key: &str) -> Result<Vec<u8>, ChunkStoreError> {
        self.maybe_fault("get", key)?;
        self.inner.get(key)
    }

    fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>, ChunkStoreError> {
        self.maybe_fault("get_range", key)?;
        self.inner.get_range(key, offset, len)
    }

    fn put_immutable(&mut self, key: &str, data: &[u8]) -> Result<(), ChunkStoreError> {
        self.maybe_fault("put_immutable", key)?;
        self.inner.put_immutable(key, data)
    }

    fn head(&self, key: &str) -> Result<ChunkMeta, ChunkStoreError> {
        self.maybe_fault("head", key)?;
        self.inner.head(key)
    }
}

impl<S: AppendableLogStore> AppendableLogStore for FaultInjectStore<S> {
    fn append(
        &mut self,
        key: &str,
        expected_offset: u64,
        epoch: u64,
        data: &[u8],
    ) -> Result<u64, ChunkStoreError> {
        self.maybe_fault("append", key)?;
        self.inner.append(key, expected_offset, epoch, data)
    }

    fn seal(&mut self, key: &str, epoch: u64) -> Result<u64, ChunkStoreError> {
        self.maybe_fault("seal", key)?;
        self.inner.seal(key, epoch)
    }

    fn read_log(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>, ChunkStoreError> {
        self.maybe_fault("read_log", key)?;
        self.inner.read_log(key, offset, len)
    }

    fn log_status(&self, key: &str) -> Result<LogStatus, ChunkStoreError> {
        self.maybe_fault("log_status", key)?;
        self.inner.log_status(key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn in_memory_cluster_immutable_mzvr_and_corrupt_header() {
        let mut cluster = InMemoryCluster::new();
        assert!(matches!(
            cluster.get("missing"),
            Err(ChunkStoreError::NotFound { .. })
        ));

        cluster.put_immutable("obj/1", b"hello morze").unwrap();
        // Idempotent identical put succeeds.
        cluster.put_immutable("obj/1", b"hello morze").unwrap();
        // Conflicting overwrite fails with Sealed.
        assert!(matches!(
            cluster.put_immutable("obj/1", b"different"),
            Err(ChunkStoreError::Sealed { final_size: 11, .. })
        ));

        let raw = cluster.raw_immutable_bytes("obj/1").unwrap();
        assert_eq!(&raw[0..4], MZVR_MAGIC);
        assert_eq!(raw.len(), MZVR_HEADER_LEN + 11);

        assert_eq!(cluster.get("obj/1").unwrap(), b"hello morze");
        assert_eq!(cluster.get_range("obj/1", 6, 5).unwrap(), b"morze");
        let meta = cluster.head("obj/1").unwrap();
        assert_eq!(meta.size, 11);
        assert!(meta.sealed);
        assert_eq!(meta.version, 1);

        cluster.corrupt_immutable_raw("obj/bad", b"NOTMAGIC0123456789".to_vec());
        assert!(matches!(
            cluster.get("obj/bad"),
            Err(ChunkStoreError::CorruptHeader { .. })
        ));
    }

    #[test]
    fn in_memory_cluster_append_seal_offset_and_fencing() {
        let mut cluster = InMemoryCluster::new();
        assert_eq!(cluster.append("log/1", 0, 2, b"abc").unwrap(), 3);
        assert_eq!(cluster.append("log/1", 3, 2, b"def").unwrap(), 6);

        // Wrong offset rejected.
        assert_eq!(
            cluster.append("log/1", 2, 2, b"x"),
            Err(ChunkStoreError::OffsetMismatch {
                key: "log/1".into(),
                expected: 6,
                got: 2,
            })
        );

        // Stale epoch rejected.
        assert_eq!(
            cluster.append("log/1", 6, 1, b"x"),
            Err(ChunkStoreError::FencingEpochStale {
                key: "log/1".into(),
                current: 2,
                got: 1,
            })
        );
        assert_eq!(
            cluster.seal("log/1", 1),
            Err(ChunkStoreError::FencingEpochStale {
                key: "log/1".into(),
                current: 2,
                got: 1,
            })
        );

        // OP_POOL_SEAL locks the log; subsequent append fails with Sealed.
        assert_eq!(cluster.seal("log/1", 3).unwrap(), 6);
        assert_eq!(cluster.seal("log/1", 3).unwrap(), 6); // idempotent
        assert_eq!(
            cluster.append("log/1", 6, 3, b"z"),
            Err(ChunkStoreError::Sealed {
                key: "log/1".into(),
                final_size: 6,
            })
        );
        assert_eq!(cluster.read_log("log/1", 1, 4).unwrap(), b"bcde");
        assert_eq!(
            cluster.log_status("log/1").unwrap(),
            LogStatus {
                len: 6,
                epoch: 3,
                sealed: true,
            }
        );
    }

    #[test]
    fn fault_inject_store_scripted_and_deterministic_seeded() {
        let mut store = FaultInjectStore::new(InMemoryCluster::new(), 42);
        store.inject_next(FaultKind::Timeout);
        store.inject_next(FaultKind::StorageFull);
        store.inject_next(FaultKind::OffsetMismatch);
        store.inject_next(FaultKind::Sealed);
        store.inject_next(FaultKind::NotFound);

        assert!(matches!(
            store.append("l", 0, 1, b"a"),
            Err(ChunkStoreError::Timeout { op: "append" })
        ));
        assert!(matches!(
            store.append("l", 0, 1, b"a"),
            Err(ChunkStoreError::StorageFull { op: "append" })
        ));
        assert!(matches!(
            store.append("l", 0, 1, b"a"),
            Err(ChunkStoreError::OffsetMismatch { .. })
        ));
        assert!(matches!(
            store.seal("l", 1),
            Err(ChunkStoreError::Sealed { .. })
        ));
        assert!(matches!(
            store.get("k"),
            Err(ChunkStoreError::NotFound { .. })
        ));
        assert_eq!(store.faults_injected(), 5);

        // Once queue drains, underlying store works normally.
        assert_eq!(store.append("l", 0, 1, b"ok").unwrap(), 2);

        // Deterministic seeded probabilistic sequence reproduces identically.
        let run = |seed| {
            let s = FaultInjectStore::new(InMemoryCluster::new(), seed)
                .with_probabilistic_fault(
                    500_000,
                    vec![
                        FaultKind::NotFound,
                        FaultKind::Timeout,
                        FaultKind::StorageFull,
                    ],
                );
            let mut out = Vec::new();
            for _ in 0..16 {
                out.push(s.get("missing"));
            }
            (out, s.faults_injected())
        };
        assert_eq!(run(12345), run(12345));
    }
}
