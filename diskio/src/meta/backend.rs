//! `redb::StorageBackend` implementations for `RedbMetaStore`.
//!
//! - [`RegionBackend`]: exposes a bounded byte region `[base_offset, base_offset + capacity)`
//!   of an existing `std::fs::File` using positional `pread`/`pwrite` (`FileExt`).
//! - [`FaultInjectingBackend`]: in-memory storage backend with separated durable
//!   media and volatile 4 KiB sector write cache, supporting `EIO` injection on
//!   `sync_data` and deterministic crash snapshots (`DropAllUnsynced`,
//!   `PartialFlush`, `TornSector`).

use std::collections::BTreeMap;
use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use redb::{BackendError, StorageBackend};

const SECTOR_SIZE: usize = 4096;

/// A `redb::StorageBackend` backed by `[base_offset, base_offset + capacity)`
/// of a shared `File`, using positional `pread`/`pwrite`.
///
/// The logical length is tracked independently in memory (`0..=capacity`).
/// Extending beyond `capacity` returns `ENOSPC`.
#[derive(Debug)]
pub struct RegionBackend {
    file: Arc<File>,
    base_offset: u64,
    capacity: u64,
    len: AtomicU64,
    /// Optional absolute file offset of an 8-byte little-endian logical length
    /// trailer (reserved at the end of the region by `new_empty`/`open_existing`
    /// so read-only opens observe the exact `redb` database length).
    len_trailer_offset: Option<u64>,
}

impl RegionBackend {
    /// Create a new region backend starting at `base_offset` with maximum
    /// size `capacity` bytes and `initial_len` bytes currently occupied.
    ///
    /// Returns `InvalidInput` if `initial_len > capacity` or
    /// `base_offset + capacity` overflows `u64`.
    pub fn new(
        file: Arc<File>,
        base_offset: u64,
        capacity: u64,
        initial_len: u64,
    ) -> io::Result<Self> {
        if base_offset.checked_add(capacity).is_none() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "RegionBackend offset + capacity overflow",
            ));
        }
        if initial_len > capacity {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "RegionBackend initial_len exceeds capacity",
            ));
        }
        Ok(Self {
            file,
            base_offset,
            capacity,
            len: AtomicU64::new(initial_len),
            len_trailer_offset: None,
        })
    }

    /// Create a backend for a brand-new empty metadata region (used by `format()`).
    /// Reserves the last 8 bytes of `capacity` for the persisted logical length.
    pub fn new_empty(file: Arc<File>, base_offset: u64, capacity: u64) -> io::Result<Self> {
        if capacity < 8 || base_offset.checked_add(capacity).is_none() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "RegionBackend capacity too small or overflow",
            ));
        }
        let usable = capacity - 8;
        let trailer = base_offset + usable;
        file.write_all_at(&0u64.to_le_bytes(), trailer)?;
        Ok(Self {
            file,
            base_offset,
            capacity: usable,
            len: AtomicU64::new(0),
            len_trailer_offset: Some(trailer),
        })
    }

    /// Open a backend for an existing populated metadata region (used by `open()`).
    /// Reads the persisted logical length from the last 8 bytes of `capacity`.
    pub fn open_existing(file: Arc<File>, base_offset: u64, capacity: u64) -> io::Result<Self> {
        if capacity < 8 || base_offset.checked_add(capacity).is_none() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "RegionBackend capacity too small or overflow",
            ));
        }
        let usable = capacity - 8;
        let trailer = base_offset + usable;
        let mut buf = [0u8; 8];
        file.read_exact_at(&mut buf, trailer)?;
        let saved_len = u64::from_le_bytes(buf);
        if saved_len > usable {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("RegionBackend saved len {saved_len} exceeds capacity {usable}"),
            ));
        }
        Ok(Self {
            file,
            base_offset,
            capacity: usable,
            len: AtomicU64::new(saved_len),
            len_trailer_offset: Some(trailer),
        })
    }

    fn persist_len(&self, new_len: u64) -> Result<(), BackendError> {
        if let Some(trailer) = self.len_trailer_offset {
            self.file.write_all_at(&new_len.to_le_bytes(), trailer)?;
        }
        Ok(())
    }

    pub fn base_offset(&self) -> u64 {
        self.base_offset
    }

    pub fn capacity(&self) -> u64 {
        self.capacity
    }

    pub fn current_len(&self) -> u64 {
        self.len.load(Ordering::Acquire)
    }

    fn enospc(msg: &'static str) -> BackendError {
        BackendError::Io(io::Error::from_raw_os_error(28 /* ENOSPC */).into())
            .with_msg(msg)
    }
}

trait BackendErrorExt {
    fn with_msg(self, msg: &'static str) -> Self;
}

impl BackendErrorExt for BackendError {
    fn with_msg(self, _msg: &'static str) -> Self {
        self
    }
}

impl StorageBackend for RegionBackend {
    fn len(&self) -> Result<u64, BackendError> {
        Ok(self.len.load(Ordering::Acquire))
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), BackendError> {
        let cur_len = self.len.load(Ordering::Acquire);
        let end = offset.checked_add(out.len() as u64).ok_or_else(|| {
            BackendError::Io(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "region read offset overflow",
            ))
        })?;
        if end > cur_len {
            return Err(BackendError::Io(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "region read past logical len",
            )));
        }
        let abs = self.base_offset.checked_add(offset).ok_or_else(|| {
            BackendError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                "region read absolute offset overflow",
            ))
        })?;
        self.file.read_exact_at(out, abs)?;
        Ok(())
    }

    fn set_len(&self, new_len: u64) -> Result<(), BackendError> {
        if new_len > self.capacity {
            return Err(Self::enospc("RegionBackend capacity exceeded on set_len"));
        }
        let old_len = self.len.load(Ordering::Acquire);
        if new_len > old_len {
            // Zero-fill newly exposed bytes strictly within the region.
            let zeros = vec![0u8; 64 * 1024];
            let mut pos = old_len;
            while pos < new_len {
                let chunk = ((new_len - pos) as usize).min(zeros.len());
                self.file
                    .write_all_at(&zeros[..chunk], self.base_offset + pos)?;
                pos += chunk as u64;
            }
        }
        self.len.store(new_len, Ordering::Release);
        self.persist_len(new_len)?;
        Ok(())
    }

    fn sync_data(&self) -> Result<(), BackendError> {
        self.file.sync_data()?;
        Ok(())
    }

    fn write(&self, offset: u64, data: &[u8]) -> Result<(), BackendError> {
        let end = offset.checked_add(data.len() as u64).ok_or_else(|| {
            BackendError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                "region write offset overflow",
            ))
        })?;
        if end > self.capacity {
            return Err(Self::enospc("RegionBackend capacity exceeded on write"));
        }
        let abs = self.base_offset.checked_add(offset).ok_or_else(|| {
            BackendError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                "region write absolute offset overflow",
            ))
        })?;
        self.file.write_all_at(data, abs)?;
        // Advance logical len if write extends past current len.
        let mut cur = self.len.load(Ordering::Acquire);
        let mut extended = false;
        while end > cur {
            match self
                .len
                .compare_exchange_weak(cur, end, Ordering::Release, Ordering::Acquire)
            {
                Ok(_) => {
                    extended = true;
                    break;
                }
                Err(actual) => cur = actual,
            }
        }
        if extended {
            self.persist_len(end)?;
        }
        Ok(())
    }
}

/// Crash simulation mode for [`FaultInjectingBackend::snapshot_crash`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum CrashMode {
    /// Discard every unsynced sector write and revert logical length to the
    /// last durable length.
    DropAllUnsynced,
    /// Randomly persist `keep_pct` percent (0..=100) of dirty 4 KiB sectors
    /// and discard the rest.
    PartialFlush { seed: u64, keep_pct: u8 },
    /// Apply a random subset of dirty sectors, with one dirty sector partially
    /// written (split between old durable bytes and new volatile bytes).
    TornSector { seed: u64 },
}

#[derive(Debug)]
struct FaultInner {
    durable: Vec<u8>,
    durable_len: u64,
    /// Volatile write cache keyed by 4 KiB sector index.
    dirty: BTreeMap<u64, [u8; SECTOR_SIZE]>,
    logical_len: u64,
    fail_next_sync: bool,
    sync_count: u64,
}

impl FaultInner {
    fn new(durable: Vec<u8>, durable_len: u64) -> Self {
        Self {
            durable,
            durable_len,
            dirty: BTreeMap::new(),
            logical_len: durable_len,
            fail_next_sync: false,
            sync_count: 0,
        }
    }

    fn read_sector(&self, sector_idx: u64) -> [u8; SECTOR_SIZE] {
        if let Some(buf) = self.dirty.get(&sector_idx) {
            return *buf;
        }
        let mut buf = [0u8; SECTOR_SIZE];
        let start = sector_idx as usize * SECTOR_SIZE;
        if start < self.durable.len() {
            let copy = (self.durable.len() - start).min(SECTOR_SIZE);
            buf[..copy].copy_from_slice(&self.durable[start..start + copy]);
        }
        buf
    }

    fn apply_sector_to_durable(&mut self, sector_idx: u64, buf: &[u8; SECTOR_SIZE]) {
        let start = sector_idx as usize * SECTOR_SIZE;
        let end = start + SECTOR_SIZE;
        if end > self.durable.len() {
            self.durable.resize(end, 0);
        }
        self.durable[start..end].copy_from_slice(buf);
    }

    fn flush_all(&mut self) {
        let dirty = std::mem::take(&mut self.dirty);
        for (sector_idx, buf) in dirty {
            self.apply_sector_to_durable(sector_idx, &buf);
        }
        self.durable.resize(self.logical_len as usize, 0);
        self.durable_len = self.logical_len;
    }

    fn snapshot_crash(&mut self, mode: CrashMode) -> (Vec<u8>, u64) {
        let mut img = self.durable.clone();
        let mut img_len = self.durable_len;
        let mut rng = match mode {
            CrashMode::DropAllUnsynced => 0,
            CrashMode::PartialFlush { seed, .. } | CrashMode::TornSector { seed } => {
                seed ^ 0x9e37_79b9_7f4a_7c15
            }
        };

        let mut next_u64 = || {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng
        };

        let apply_sector = |img: &mut Vec<u8>, img_len: &mut u64, idx: u64, data: &[u8; SECTOR_SIZE]| {
            let start = idx as usize * SECTOR_SIZE;
            let end = start + SECTOR_SIZE;
            if end > img.len() {
                img.resize(end, 0);
            }
            img[start..end].copy_from_slice(data);
            if (end as u64) > *img_len {
                *img_len = end as u64;
            }
        };

        match mode {
            CrashMode::DropAllUnsynced => {
                img.truncate(img_len as usize);
            }
            CrashMode::PartialFlush { keep_pct, .. } => {
                let pct = keep_pct.min(100) as u64;
                for (&idx, buf) in &self.dirty {
                    if (next_u64() % 100) < pct {
                        apply_sector(&mut img, &mut img_len, idx, buf);
                    }
                }
                if self.logical_len > img_len && pct > 50 {
                    img_len = self.logical_len;
                    img.resize(img_len as usize, 0);
                } else {
                    img.truncate(img_len as usize);
                }
            }
            CrashMode::TornSector { .. } => {
                let dirty_keys: Vec<u64> = self.dirty.keys().copied().collect();
                let torn_pick = if dirty_keys.is_empty() {
                    None
                } else {
                    Some(dirty_keys[(next_u64() as usize) % dirty_keys.len()])
                };
                for idx in dirty_keys {
                    let buf = &self.dirty[&idx];
                    if Some(idx) == torn_pick {
                        let start = idx as usize * SECTOR_SIZE;
                        let end = start + SECTOR_SIZE;
                        if end > img.len() {
                            img.resize(end, 0);
                        }
                        // Split at a non-trivial boundary inside the 4 KiB sector.
                        let split = 512 * (1 + ((next_u64() as usize) % 7));
                        img[start..start + split].copy_from_slice(&buf[..split]);
                        if (end as u64) > img_len {
                            img_len = end as u64;
                        }
                    } else if (next_u64() & 1) == 0 {
                        apply_sector(&mut img, &mut img_len, idx, buf);
                    }
                }
                img.truncate(img_len as usize);
            }
        }

        (img, img_len)
    }
}

/// Shareable handle to a [`FaultInjectingBackend`]'s state so tests can inject
/// `EIO` faults and capture crash snapshots while `Database` owns the backend.
#[derive(Clone, Debug)]
pub struct FaultHandle {
    inner: Arc<Mutex<FaultInner>>,
    fail_next_sync: Arc<AtomicBool>,
}

impl FaultHandle {
    /// Fail the next `sync_data()` call with `EIO` (one-shot).
    pub fn set_fail_next_sync(&self, fail: bool) {
        self.fail_next_sync.store(fail, Ordering::SeqCst);
        self.inner.lock().unwrap().fail_next_sync = fail;
    }

    /// Number of successful `sync_data()` calls performed so far.
    pub fn sync_count(&self) -> u64 {
        self.inner.lock().unwrap().sync_count
    }

    /// Number of currently dirty (unsynced) 4 KiB sectors in the write cache.
    pub fn dirty_sector_count(&self) -> usize {
        self.inner.lock().unwrap().dirty.len()
    }

    /// Produce a crash-consistent image representing the durable media after a
    /// simulated power loss according to `mode`, without mutating the live
    /// backend.
    pub fn snapshot_crash(&self, mode: CrashMode) -> (FaultInjectingBackend, FaultHandle) {
        let (img, len) = self.inner.lock().unwrap().snapshot_crash(mode);
        FaultInjectingBackend::from_image(img, len)
    }

    /// Clone the exact durable + volatile state as a raw crash snapshot using
    /// `mode`.
    pub fn snapshot_image(&self, mode: CrashMode) -> (Vec<u8>, u64) {
        self.inner.lock().unwrap().snapshot_crash(mode)
    }

    /// Directly read the durable bytes up to `durable_len`.
    pub fn durable_bytes(&self) -> Vec<u8> {
        let inner = self.inner.lock().unwrap();
        inner.durable[..inner.durable_len as usize].to_vec()
    }
}

/// In-memory `redb::StorageBackend` with separated durable media and volatile
/// 4 KiB sector write cache.
#[derive(Debug)]
pub struct FaultInjectingBackend {
    inner: Arc<Mutex<FaultInner>>,
    fail_next_sync: Arc<AtomicBool>,
}

impl FaultInjectingBackend {
    /// Create an empty backend and its control handle.
    pub fn new() -> (Self, FaultHandle) {
        Self::from_image(Vec::new(), 0)
    }

    /// Create a backend initialized from a durable byte image and length.
    pub fn from_image(mut durable: Vec<u8>, durable_len: u64) -> (Self, FaultHandle) {
        durable.resize(durable_len as usize, 0);
        let inner = Arc::new(Mutex::new(FaultInner::new(durable, durable_len)));
        let fail_next_sync = Arc::new(AtomicBool::new(false));
        (
            Self {
                inner: Arc::clone(&inner),
                fail_next_sync: Arc::clone(&fail_next_sync),
            },
            FaultHandle {
                inner,
                fail_next_sync,
            },
        )
    }

    /// Obtain a control handle for this backend.
    pub fn handle(&self) -> FaultHandle {
        FaultHandle {
            inner: Arc::clone(&self.inner),
            fail_next_sync: Arc::clone(&self.fail_next_sync),
        }
    }

    /// Inject a one-shot `EIO` error on the next `sync_data()` call.
    pub fn set_fail_next_sync(&self, fail: bool) {
        self.handle().set_fail_next_sync(fail);
    }

    /// Produce a new backend reflecting a simulated crash under `mode`.
    pub fn snapshot_crash(&self, mode: CrashMode) -> (FaultInjectingBackend, FaultHandle) {
        self.handle().snapshot_crash(mode)
    }
}

impl StorageBackend for FaultInjectingBackend {
    fn len(&self) -> Result<u64, BackendError> {
        Ok(self.inner.lock().unwrap().logical_len)
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), BackendError> {
        let inner = self.inner.lock().unwrap();
        let end = offset.checked_add(out.len() as u64).ok_or_else(|| {
            BackendError::Io(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "fault backend read overflow",
            ))
        })?;
        if end > inner.logical_len {
            return Err(BackendError::Io(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "fault backend read past logical len",
            )));
        }

        let mut done = 0usize;
        while done < out.len() {
            let abs = offset + done as u64;
            let sector_idx = abs / SECTOR_SIZE as u64;
            let in_sector = (abs % SECTOR_SIZE as u64) as usize;
            let take = (SECTOR_SIZE - in_sector).min(out.len() - done);
            let sector = inner.read_sector(sector_idx);
            out[done..done + take].copy_from_slice(&sector[in_sector..in_sector + take]);
            done += take;
        }
        Ok(())
    }

    fn set_len(&self, new_len: u64) -> Result<(), BackendError> {
        let mut inner = self.inner.lock().unwrap();
        let old_len = inner.logical_len;
        if new_len < old_len {
            // Drop any dirty sectors completely beyond new_len, and zero tail of
            // the boundary sector if needed.
            let last_sector = if new_len == 0 {
                None
            } else {
                Some((new_len - 1) / SECTOR_SIZE as u64)
            };
            inner.dirty.retain(|&idx, _| match last_sector {
                None => false,
                Some(last) => idx <= last,
            });
            if let Some(last) = last_sector {
                let tail = (new_len % SECTOR_SIZE as u64) as usize;
                if tail != 0 {
                    let mut sector = inner.read_sector(last);
                    sector[tail..].fill(0);
                    inner.dirty.insert(last, sector);
                }
            }
        } else if new_len > old_len {
            // Ensure zero-fill on sectors exposed past old_len (including tail
            // of old_len's sector if it wasn't aligned).
            let tail = (old_len % SECTOR_SIZE as u64) as usize;
            if tail != 0 {
                let idx = old_len / SECTOR_SIZE as u64;
                let mut sector = inner.read_sector(idx);
                let fill_end = ((new_len - idx * SECTOR_SIZE as u64) as usize).min(SECTOR_SIZE);
                sector[tail..fill_end].fill(0);
                inner.dirty.insert(idx, sector);
            }
            let first_full = (old_len + SECTOR_SIZE as u64 - 1) / SECTOR_SIZE as u64;
            let last_full = (new_len + SECTOR_SIZE as u64 - 1) / SECTOR_SIZE as u64;
            for idx in first_full..last_full {
                inner.dirty.entry(idx).or_insert([0u8; SECTOR_SIZE]);
            }
        }
        inner.logical_len = new_len;
        Ok(())
    }

    fn sync_data(&self) -> Result<(), BackendError> {
        let mut inner = self.inner.lock().unwrap();
        if self.fail_next_sync.swap(false, Ordering::SeqCst) || inner.fail_next_sync {
            inner.fail_next_sync = false;
            return Err(BackendError::Io(io::Error::from_raw_os_error(5 /* EIO */)));
        }
        inner.flush_all();
        inner.sync_count += 1;
        Ok(())
    }

    fn write(&self, offset: u64, data: &[u8]) -> Result<(), BackendError> {
        let mut inner = self.inner.lock().unwrap();
        let end = offset.checked_add(data.len() as u64).ok_or_else(|| {
            BackendError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                "fault backend write overflow",
            ))
        })?;
        let mut done = 0usize;
        while done < data.len() {
            let abs = offset + done as u64;
            let sector_idx = abs / SECTOR_SIZE as u64;
            let in_sector = (abs % SECTOR_SIZE as u64) as usize;
            let take = (SECTOR_SIZE - in_sector).min(data.len() - done);
            let mut sector = inner.read_sector(sector_idx);
            sector[in_sector..in_sector + take].copy_from_slice(&data[done..done + take]);
            inner.dirty.insert(sector_idx, sector);
            done += take;
        }
        if end > inner.logical_len {
            inner.logical_len = end;
        }
        Ok(())
    }
}
