//! Internal `io_uring` + `O_DIRECT` device engine (`DirectDev`).

use std::cell::UnsafeCell;
use std::collections::VecDeque;
use std::fs::{File, OpenOptions};
use std::io;
use std::os::unix::fs::{FileTypeExt, OpenOptionsExt};
use std::os::unix::io::AsRawFd;
use std::sync::Arc;

use io_uring::{opcode, types, IoUring};
use laneio::{domain_of, tag, Source, DOMAIN_DEVICE};

use super::buf::{align_up, AlignedBuf, AlignedBufPool};
use super::{
    attached_error, block_device_size, invalid, write_result, BatchWrite, DevCompletion,
    DeviceConfig, FlushPolicy, IoCounters, ALIGN, ATTACHED_FIXED_READ_SLOTS,
    DEFAULT_ATTACHED_READ_POOL_MIB, DEFAULT_FIXED_READ_SLOTS, DEFAULT_FIXED_READ_SLOT_SIZE,
    O_DIRECT, RING_DEPTH,
};

const FALLBACK_4K_SIZE: usize = 4096;
const FALLBACK_4K_MAX_CACHED: usize = 256;
const FALLBACK_64K_SIZE: usize = 65536;
const FALLBACK_64K_MAX_CACHED: usize = 64;

fn register_read_pool_adaptive(
    ring: &IoUring,
    max_slots: usize,
    slot_size: usize,
) -> Option<Arc<laneio::FixedReadPool>> {
    for slots in [max_slots, 64, 32, 16] {
        if slots > max_slots {
            continue;
        }
        if let Ok(pool) = laneio::FixedReadPool::register(ring, slots, slot_size) {
            return Some(pool);
        }
    }
    None
}

pub(super) struct DirectDev {
    file: File,
    /// Per-device mutable state behind `UnsafeCell` (one owning lane
    /// thread at a time; no mutex on the hot path).
    state: UnsafeCell<DevState>,
    is_block_device: bool,
    flush_policy: FlushPolicy,
}

// SAFETY: A `BlockDevice` is driven exclusively from its single owning
// lane thread (or moved between threads across ownership transfer such as
// thread spawn). `Sync` is required so the store can hold it in shared
// structures without a `Mutex` on the lane hot path.
unsafe impl Sync for DirectDev {}

struct DevState {
    /// Owned `io_uring` ring (standalone mode). `None` while attached
    /// to a shared lane ring via `source`.
    ring: Option<IoUring>,
    /// Registered fixed read-buffer pool for the active ring.
    /// Declared *after* `ring` so Rust closes/unregisters the
    /// `io_uring` fd before dropping this `Arc<FixedReadPool>`.
    read_pool: Option<Arc<laneio::FixedReadPool>>,
    /// Per-device recycle freelists for fallback `AlignedBuf` reads
    /// (`opcode::Read` when `read_pool` is absent or exhausted).
    fallback_pool_4k: Arc<AlignedBufPool>,
    fallback_pool_64k: Arc<AlignedBufPool>,
    /// Attached lane completion source (when present the device owns
    /// no ring and never reads the CQ or waits).
    source: Option<Arc<dyn Source>>,
    /// Scratch for `take_completions` in attached mode (capacity retained).
    source_scratch: Vec<(u64, i32)>,
    /// Scratch for standalone ring harvest (capacity retained).
    ring_scratch: Vec<(u64, i32)>,
    /// In-flight slab indexed by `(token & TOKEN_SLOT_MASK) - 1`.
    inflight: Vec<Option<(u64, Inflight)>>,
    free_tokens: Vec<u32>,
    /// Monotonic 24-bit generation counter (non-zero, wraps 0x00FF_FFFF -> 1).
    next_gen: u64,
    live: usize,
    done: VecDeque<DevCompletion>,
    /// SQEs queued but not yet submitted (deferred submit).
    pending_submit: bool,
    /// Device-level I/O counters (bumped on successful push only).
    dev_writes: u64,
    dev_write_bytes: u64,
    dev_reads: u64,
    dev_read_bytes: u64,
    dev_syncs: u64,
    read_fixed_ops: u64,
    read_fixed_fallback_ops: u64,
}

impl Drop for DevState {
    fn drop(&mut self) {
        // In attached mode, the shared lane ring outlives this device.
        // If ops are still in flight when DevState is dropped, leak their
        // buffers rather than freeing memory under active kernel DMA.
        if self.source.is_some() && self.live > 0 {
            for (_, inflight) in self.inflight.drain(..).flatten() {
                match inflight {
                    Inflight::Write { _buf, .. } => std::mem::forget(_buf),
                    Inflight::Read { buf, .. } => std::mem::forget(buf),
                    Inflight::ReadFixed { lease, .. } => std::mem::forget(lease),
                    Inflight::WriteBorrowed { .. } | Inflight::Sync | Inflight::Poll => {}
                }
            }
        }
    }
}

enum Inflight {
    Write {
        _buf: Arc<AlignedBuf>,
        expected: i32,
    },
    WriteBorrowed {
        expected: i32,
    },
    Read {
        buf: AlignedBuf,
        expected: i32,
    },
    ReadFixed {
        lease: laneio::FixedBufLease,
        expected: i32,
    },
    Sync,
    Poll,
}

impl DirectDev {
    pub(super) fn open_direct(cfg: &DeviceConfig, register_pool: bool) -> io::Result<(Self, u64)> {
        let mut oo = OpenOptions::new();
        oo.read(true)
            .write(!cfg.read_only)
            .create(cfg.create_bytes.is_some() && !cfg.read_only)
            .truncate(false)
            .custom_flags(O_DIRECT);
        let file = oo.open(&cfg.path)?;
        let meta = file.metadata()?;
        let is_dev = meta.file_type().is_block_device();
        let size = if is_dev {
            block_device_size(&file).ok_or_else(|| invalid("cannot determine block device size"))?
        } else {
            if let Some(n) = cfg.create_bytes {
                if meta.len() < n {
                    file.set_len(n)?;
                }
            }
            meta.len().max(cfg.create_bytes.unwrap_or(0))
        };
        let ring = match IoUring::builder().setup_coop_taskrun().build(RING_DEPTH) {
            Ok(r) => r,
            Err(_) => IoUring::new(RING_DEPTH)?,
        };
        let read_pool = if register_pool {
            register_read_pool_adaptive(
                &ring,
                DEFAULT_FIXED_READ_SLOTS,
                DEFAULT_FIXED_READ_SLOT_SIZE,
            )
        } else {
            None
        };
        let fallback_pool_4k = AlignedBufPool::new(FALLBACK_4K_SIZE, FALLBACK_4K_MAX_CACHED);
        let fallback_pool_64k = AlignedBufPool::new(FALLBACK_64K_SIZE, FALLBACK_64K_MAX_CACHED);
        Ok((
            Self {
                file,
                state: UnsafeCell::new(DevState {
                    ring: Some(ring),
                    read_pool,
                    fallback_pool_4k,
                    fallback_pool_64k,
                    source: None,
                    source_scratch: Vec::new(),
                    ring_scratch: Vec::new(),
                    inflight: Vec::new(),
                    free_tokens: Vec::new(),
                    next_gen: 1,
                    live: 0,
                    done: VecDeque::new(),
                    pending_submit: false,
                    dev_writes: 0,
                    dev_write_bytes: 0,
                    dev_reads: 0,
                    dev_read_bytes: 0,
                    dev_syncs: 0,
                    read_fixed_ops: 0,
                    read_fixed_fallback_ops: 0,
                }),
                is_block_device: is_dev,
                flush_policy: cfg.flush_policy,
            },
            size,
        ))
    }

    pub(super) fn flush_policy(&self) -> FlushPolicy {
        self.flush_policy
    }

    pub(super) fn is_block_device(&self) -> bool {
        self.is_block_device
    }

    pub(super) fn io_counters(&self) -> IoCounters {
        let s = self.state_mut();
        IoCounters {
            dev_writes: s.dev_writes,
            dev_write_bytes: s.dev_write_bytes,
            dev_reads: s.dev_reads,
            dev_read_bytes: s.dev_read_bytes,
            dev_syncs: s.dev_syncs,
        }
    }

    pub(super) fn read_fixed_ops(&self) -> u64 {
        self.state_mut().read_fixed_ops
    }

    pub(super) fn read_fixed_fallback_ops(&self) -> u64 {
        self.state_mut().read_fixed_fallback_ops
    }

    pub(super) fn read_fixed_pool(&self) -> Option<Arc<laneio::FixedReadPool>> {
        self.state_mut().read_pool.as_ref().map(Arc::clone)
    }

    pub(super) fn has_inflight(&self) -> bool {
        let s = self.state_mut();
        s.live != 0 || s.pending_submit
    }

    pub(super) fn attach_lane(&self, source: Arc<dyn Source>) -> io::Result<()> {
        let state = self.state_mut();
        if state.live != 0 || state.pending_submit {
            return Err(invalid(
                "device has operations in flight: quiesce it before attaching a lane source",
            ));
        }
        if state.source.is_some() {
            return Err(invalid("device is already attached to a lane source"));
        }
        // Close owned ring before dropping standalone pool so the kernel
        // unregisters buffers before any free.
        let owned = state.ring.take();
        drop(owned);
        state.read_pool = None;
        let pool_mib = std::env::var("SNODE_FIXED_READ_MIB")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .map(|m| m.clamp(1, 64))
            .unwrap_or(DEFAULT_ATTACHED_READ_POOL_MIB);
        state.read_pool = source.ensure_tiered_read_buf_pool(pool_mib).or_else(|| {
            source.ensure_read_buf_pool(ATTACHED_FIXED_READ_SLOTS, DEFAULT_FIXED_READ_SLOT_SIZE)
        });
        state.source = Some(source);
        Ok(())
    }

    pub(super) fn detach_lane(&self) -> io::Result<()> {
        let state = self.state_mut();
        if state.live != 0 || state.pending_submit {
            return Err(invalid(
                "device has operations in flight: quiesce it before detaching the lane source",
            ));
        }
        if state.source.is_none() {
            return Err(invalid("device is not attached to a lane source"));
        }
        let ring = match IoUring::builder().setup_coop_taskrun().build(RING_DEPTH) {
            Ok(r) => r,
            Err(_) => IoUring::new(RING_DEPTH)?,
        };
        let source = state.source.take().expect("checked above");
        state.read_pool = None;
        drop(source);
        state.read_pool = register_read_pool_adaptive(
            &ring,
            DEFAULT_FIXED_READ_SLOTS,
            DEFAULT_FIXED_READ_SLOT_SIZE,
        );
        state.ring = Some(ring);
        Ok(())
    }

    pub(super) fn attached(&self) -> bool {
        self.state_mut().source.is_some()
    }

    fn harvest_locked(state: &mut DevState) {
        match &state.source {
            Some(source) => {
                let mut parked = std::mem::take(&mut state.source_scratch);
                source.take_completions(&mut parked);
                for (user_data, result) in parked.drain(..) {
                    if domain_of(user_data) != DOMAIN_DEVICE {
                        continue;
                    }
                    let token = user_data & !tag(DOMAIN_DEVICE);
                    Self::route_completion(state, token, result);
                }
                state.source_scratch = parked;
            }
            None => {
                let mut cqes = std::mem::take(&mut state.ring_scratch);
                let ring = state
                    .ring
                    .as_mut()
                    .expect("owned ring present when not attached");
                for cqe in ring.completion() {
                    cqes.push((cqe.user_data(), cqe.result()));
                }
                laneio::enters::global_cqes_add(cqes.len() as u64);
                for (token, result) in cqes.drain(..) {
                    Self::route_completion(state, token, result);
                }
                state.ring_scratch = cqes;
            }
        }
    }

    /// Token layout inside the 48-bit device token space:
    /// - bits  0..24: `slot + 1` (never 0)
    /// - bits 24..48: non-zero monotonic generation counter (wraps to 1)
    const TOKEN_SLOT_BITS: u32 = 24;
    const TOKEN_SLOT_MASK: u64 = (1u64 << Self::TOKEN_SLOT_BITS) - 1;
    const TOKEN_GEN_MASK: u64 = 0x00FF_FFFF;

    #[inline]
    pub(super) fn token_slot(token: u64) -> Option<usize> {
        let slot_plus_1 = token & Self::TOKEN_SLOT_MASK;
        if slot_plus_1 == 0 {
            None
        } else {
            Some((slot_plus_1 - 1) as usize)
        }
    }

    fn route_completion(state: &mut DevState, token: u64, result: i32) {
        let Some(slot) = Self::token_slot(token) else {
            return;
        };
        let inflight = match state.inflight.get_mut(slot) {
            Some(entry) => match entry {
                Some((stored_token, _)) if *stored_token == token => entry.take().unwrap().1,
                _ => return,
            },
            None => return,
        };
        state.free_tokens.push(slot as u32);
        state.live -= 1;
        let completion = match inflight {
            Inflight::Write { _buf: _, expected } | Inflight::WriteBorrowed { expected } => {
                DevCompletion::Write {
                    token,
                    result: write_result(result, expected),
                }
            }
            Inflight::Read { buf, expected } => DevCompletion::Read {
                token,
                result: if result < 0 {
                    Err(io::Error::from_raw_os_error(
                        result.checked_neg().unwrap_or(libc::EIO),
                    ))
                } else if result != expected {
                    Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "short direct read",
                    ))
                } else {
                    Ok(buf)
                },
            },
            Inflight::ReadFixed { lease, expected } => DevCompletion::ReadFixed {
                token,
                result: if result < 0 {
                    Err(io::Error::from_raw_os_error(
                        result.checked_neg().unwrap_or(libc::EIO),
                    ))
                } else if result != expected {
                    Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "short direct read",
                    ))
                } else {
                    Ok(lease)
                },
            },
            Inflight::Sync => DevCompletion::Sync {
                token,
                result: if result < 0 {
                    Err(io::Error::from_raw_os_error(
                        result.checked_neg().unwrap_or(libc::EIO),
                    ))
                } else {
                    Ok(())
                },
            },
            Inflight::Poll => DevCompletion::Poll {
                token,
                result: if result < 0 {
                    Err(io::Error::from_raw_os_error(
                        result.checked_neg().unwrap_or(libc::EIO),
                    ))
                } else {
                    Ok(())
                },
            },
        };
        state.done.push_back(completion);
    }

    fn alloc_token(state: &mut DevState) -> u64 {
        let slot = match state.free_tokens.pop() {
            Some(idx) => idx as usize,
            None => {
                let idx = state.inflight.len();
                assert!(
                    (idx as u64) < Self::TOKEN_SLOT_MASK,
                    "DirectDev inflight slab exceeded 24-bit slot space"
                );
                state.inflight.push(None);
                idx
            }
        };
        let gen = state.next_gen;
        let mut next = (gen + 1) & Self::TOKEN_GEN_MASK;
        if next == 0 {
            next = 1;
        }
        state.next_gen = next;
        let token = (gen << Self::TOKEN_SLOT_BITS) | ((slot as u64) + 1);
        debug_assert_ne!(token, 0);
        debug_assert_eq!(token >> 48, 0, "device token must fit in low 48 bits");
        token
    }

    #[allow(clippy::mut_from_ref)]
    fn state_mut(&self) -> &mut DevState {
        // SAFETY: the owning lane thread is the only caller of submit/poll/wait
        // entry points; no references into state survive across calls.
        unsafe { &mut *self.state.get() }
    }

    fn refuse_if_attached(&self) -> io::Result<()> {
        if self.state_mut().source.is_some() {
            Err(attached_error())
        } else {
            Ok(())
        }
    }

    fn submit_entry(
        &self,
        entry: io_uring::squeue::Entry,
        inflight: Inflight,
    ) -> Result<u64, (io::Error, Option<Inflight>)> {
        let state = self.state_mut();
        let token = Self::alloc_token(state);
        let entry = match &state.source {
            Some(_) => entry.user_data(tag(DOMAIN_DEVICE) | token),
            None => entry.user_data(token),
        };
        let pushed = match &state.source {
            // SAFETY: `inflight` retains ownership of all kernel-referenced
            // buffers until completion (and `DevState::drop` leaks them if any
            // remain live); callers keep `self.file` open until drop.
            Some(source) => unsafe { source.push_sqe(entry.clone()) },
            None => unsafe {
                state
                    .ring
                    .as_mut()
                    .expect("owned ring present when not attached")
                    .submission()
                    .push(&entry)
            }
            .is_ok(),
        };
        if !pushed {
            match &state.source {
                Some(source) => {
                    let _ = source.submit();
                }
                None => {
                    let _ = state
                        .ring
                        .as_mut()
                        .expect("owned ring present when not attached")
                        .submit();
                    Self::harvest_locked(state);
                }
            }
            let pushed = match &state.source {
                // SAFETY: same lifetime invariant as the initial push above.
                Some(source) => unsafe { source.push_sqe(entry.clone()) },
                None => unsafe {
                    state
                        .ring
                        .as_mut()
                        .expect("owned ring present when not attached")
                        .submission()
                        .push(&entry)
                }
                .is_ok(),
            };
            if !pushed {
                let slot = Self::token_slot(token).unwrap();
                state.free_tokens.push(slot as u32);
                return Err((io::Error::from(io::ErrorKind::WouldBlock), Some(inflight)));
            }
        }
        match &inflight {
            Inflight::Write { expected, .. } | Inflight::WriteBorrowed { expected } => {
                state.dev_writes += 1;
                state.dev_write_bytes += *expected as u64;
            }
            Inflight::Read { expected, .. } => {
                state.dev_reads += 1;
                state.dev_read_bytes += *expected as u64;
            }
            Inflight::ReadFixed { expected, .. } => {
                state.dev_reads += 1;
                state.dev_read_bytes += *expected as u64;
                state.read_fixed_ops += 1;
            }
            Inflight::Sync => state.dev_syncs += 1,
            Inflight::Poll => {}
        }
        let slot = Self::token_slot(token).unwrap();
        state.inflight[slot] = Some((token, inflight));
        state.live += 1;
        state.pending_submit = true;
        Ok(token)
    }

    fn submit_pending(state: &mut DevState) {
        if state.pending_submit {
            let result = match &state.source {
                Some(source) => source.submit(),
                None => {
                    laneio::enters::global_count(laneio::enters::G_OWNED_SUBMIT, false);
                    state
                        .ring
                        .as_mut()
                        .expect("owned ring present when not attached")
                        .submit()
                }
            };
            if result.is_ok() {
                state.pending_submit = false;
            }
        }
    }

    pub(super) fn submit_pending_now(&self) {
        let state = self.state_mut();
        Self::submit_pending(state);
    }

    pub(super) fn io_enters_json(&self) -> String {
        let state = self.state_mut();
        match &state.source {
            Some(source) => source.enters_json().unwrap_or_default(),
            None => String::new(),
        }
    }

    fn wait_for(&self, token: u64) -> io::Result<DevCompletion> {
        self.refuse_if_attached()?;
        let state = self.state_mut();
        loop {
            if let Some(c) = state.done.pop_front_if(|c| c.token() == token) {
                return Ok(c);
            }
            if let Some(pos) = state.done.iter().position(|c| c.token() == token) {
                return Ok(state.done.remove(pos).unwrap());
            }
            if state.live == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "completion token never submitted",
                ));
            }
            let waited = {
                laneio::enters::global_count(laneio::enters::G_OWNED_SYNC, true);
                state
                    .ring
                    .as_mut()
                    .expect("owned ring present when not attached")
                    .submit_and_wait(1)
            };
            match waited {
                Ok(_) => state.pending_submit = false,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
            Self::harvest_locked(state);
        }
    }

    fn harvest_more(&self) -> io::Result<()> {
        self.refuse_if_attached()?;
        let state = self.state_mut();
        if state.live != 0 {
            loop {
                let waited = {
                    laneio::enters::global_count(laneio::enters::G_OWNED_SYNC, true);
                    state
                        .ring
                        .as_mut()
                        .expect("owned ring present when not attached")
                        .submit_and_wait(1)
                };
                match waited {
                    Ok(_) => {
                        state.pending_submit = false;
                        break;
                    }
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e) => return Err(e),
                }
            }
        }
        Self::harvest_locked(state);
        Ok(())
    }

    pub(super) fn submit_write(
        &self,
        offset: u64,
        data: Arc<AlignedBuf>,
        len: usize,
    ) -> io::Result<u64> {
        self.submit_write_with_flags(offset, data, len, 0)
    }

    pub(super) fn submit_write_with_flags(
        &self,
        offset: u64,
        data: Arc<AlignedBuf>,
        len: usize,
        rw_flags: i32,
    ) -> io::Result<u64> {
        debug_assert_eq!(offset % ALIGN, 0, "submit_write offset must be aligned");
        debug_assert_eq!(len as u64 % ALIGN, 0, "submit_write length must be aligned");
        assert!(len <= data.len(), "submit_write len exceeds buffer");
        let len_i32 = i32::try_from(len).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "submit_write len exceeds i32::MAX",
            )
        })?;
        let entry = opcode::Write::new(
            types::Fd(self.file.as_raw_fd()),
            data.as_ptr(),
            len_i32 as u32,
        )
        .offset(offset)
        .rw_flags(rw_flags)
        .build();
        match self.submit_entry(
            entry,
            Inflight::Write {
                expected: len_i32,
                _buf: data,
            },
        ) {
            Ok(token) => Ok(token),
            Err((e, _)) => Err(e),
        }
    }

    pub(super) fn submit_read(
        &self,
        offset: u64,
        mut buf: AlignedBuf,
    ) -> Result<u64, (io::Error, Option<AlignedBuf>)> {
        debug_assert_eq!(offset % ALIGN, 0, "submit_read offset must be aligned");
        debug_assert_eq!(
            buf.len() as u64 % ALIGN,
            0,
            "submit_read buffer length must be aligned"
        );
        let expected = match i32::try_from(buf.len()) {
            Ok(v) => v,
            Err(_) => {
                return Err((
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "submit_read buffer length exceeds i32::MAX",
                    ),
                    Some(buf),
                ));
            }
        };
        let entry = opcode::Read::new(
            types::Fd(self.file.as_raw_fd()),
            buf.as_mut_ptr(),
            expected as u32,
        )
        .offset(offset)
        .build();
        match self.submit_entry(entry, Inflight::Read { expected, buf }) {
            Ok(token) => Ok(token),
            Err((e, Some(Inflight::Read { buf, .. }))) => Err((e, Some(buf))),
            Err((e, _)) => Err((e, None)),
        }
    }

    pub(super) fn submit_read_auto(
        &self,
        offset: u64,
        want: usize,
        fallback_buf: Option<AlignedBuf>,
    ) -> Result<u64, (io::Error, Option<AlignedBuf>)> {
        debug_assert_eq!(offset % ALIGN, 0, "submit_read_auto offset must be aligned");
        debug_assert_eq!(
            want as u64 % ALIGN,
            0,
            "submit_read_auto length must be aligned"
        );
        let maybe_lease = self
            .state_mut()
            .read_pool
            .as_ref()
            .and_then(|pool| pool.try_acquire(want));
        if let Some(mut lease) = maybe_lease {
            let expected = match i32::try_from(want) {
                Ok(v) => v,
                Err(_) => {
                    return Err((
                        io::Error::new(
                            io::ErrorKind::InvalidInput,
                            "submit_read_auto length exceeds i32::MAX",
                        ),
                        fallback_buf,
                    ));
                }
            };
            let entry = opcode::ReadFixed::new(
                types::Fd(self.file.as_raw_fd()),
                lease.as_mut_ptr(),
                expected as u32,
                lease.slot(),
            )
            .offset(offset)
            .build();
            return match self.submit_entry(entry, Inflight::ReadFixed { lease, expected }) {
                Ok(token) => Ok(token),
                Err((e, _)) => Err((e, fallback_buf)),
            };
        }
        let buf = match fallback_buf {
            Some(b) => b,
            None => {
                let state = self.state_mut();
                match want {
                    FALLBACK_4K_SIZE => state.fallback_pool_4k.acquire(want),
                    FALLBACK_64K_SIZE => state.fallback_pool_64k.acquire(want),
                    // SAFETY: `route_completion` verifies `res == expected`
                    // before exposing the buffer bytes to callers.
                    _ => unsafe { AlignedBuf::uninit(want) },
                }
            }
        };
        let token = self.submit_read(offset, buf)?;
        self.state_mut().read_fixed_fallback_ops += 1;
        Ok(token)
    }

    pub(super) fn submit_sync(&self) -> io::Result<u64> {
        let entry = opcode::Fsync::new(types::Fd(self.file.as_raw_fd()))
            .flags(types::FsyncFlags::DATASYNC)
            .build();
        match self.submit_entry(entry, Inflight::Sync) {
            Ok(token) => Ok(token),
            Err((e, _)) => Err(e),
        }
    }

    pub(super) fn submit_poll_readable(&self, fd: libc::c_int) -> io::Result<u64> {
        let entry = opcode::PollAdd::new(types::Fd(fd), libc::POLLIN as u32).build();
        match self.submit_entry(entry, Inflight::Poll) {
            Ok(token) => Ok(token),
            Err((e, _)) => Err(e),
        }
    }

    pub(super) fn poll_completions(&self, blocking: bool) -> io::Result<Vec<DevCompletion>> {
        let mut out = Vec::new();
        self.poll_completions_into(blocking, &mut out)?;
        Ok(out)
    }

    pub(super) fn poll_completions_into(
        &self,
        blocking: bool,
        out: &mut Vec<DevCompletion>,
    ) -> io::Result<()> {
        if blocking {
            self.refuse_if_attached()?;
        }
        let state = self.state_mut();
        if !blocking {
            Self::submit_pending(state);
            if state.pending_submit
                && state.done.is_empty()
                && state.live != 0
                && state.source.is_none()
                && state
                    .ring
                    .as_mut()
                    .expect("owned ring present when not attached")
                    .completion()
                    .is_empty()
            {
                if state
                    .ring
                    .as_mut()
                    .expect("owned ring present when not attached")
                    .submit()
                    .is_ok()
                {
                    state.pending_submit = false;
                }
            }
        }
        if blocking && state.done.is_empty() && state.live != 0 {
            loop {
                match state
                    .ring
                    .as_mut()
                    .expect("owned ring present when not attached")
                    .submit_and_wait(1)
                {
                    Ok(_) => {
                        state.pending_submit = false;
                        break;
                    }
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e) => return Err(e),
                }
            }
        }
        Self::harvest_locked(state);
        out.extend(state.done.drain(..));
        Ok(())
    }

    pub(super) fn read_exact_at(&self, out: &mut [u8], offset: u64) -> io::Result<()> {
        self.refuse_if_attached()?;
        if out.is_empty() {
            return Ok(());
        }
        let base = offset & !(ALIGN - 1);
        let skip = (offset - base) as usize;
        let want = align_up(skip as u64 + out.len() as u64, ALIGN) as usize;
        let mut retry_buf: Option<AlignedBuf> = None;
        let token = loop {
            match self.submit_read_auto(base, want, retry_buf.take()) {
                Ok(t) => break t,
                Err((e, b)) if e.kind() == io::ErrorKind::WouldBlock => {
                    retry_buf = b;
                    self.harvest_more()?;
                }
                Err((e, _)) => return Err(e),
            }
        };
        match self.wait_for(token)? {
            DevCompletion::Read {
                result: Ok(buf), ..
            } => {
                out.copy_from_slice(&buf.as_slice()[skip..skip + out.len()]);
                Ok(())
            }
            DevCompletion::ReadFixed {
                result: Ok(lease), ..
            } => {
                out.copy_from_slice(&lease.as_slice()[skip..skip + out.len()]);
                Ok(())
            }
            DevCompletion::Read { result: Err(e), .. }
            | DevCompletion::ReadFixed { result: Err(e), .. } => Err(e),
            _ => unreachable!("wait_for returns the token's own completion"),
        }
    }

    fn cancel_and_drain_tokens(&self, tokens: &[u64]) {
        let state = self.state_mut();
        if state.source.is_some() || state.live == 0 {
            return;
        }
        {
            let ring = state
                .ring
                .as_mut()
                .expect("owned ring present when not attached");
            for &tok in tokens {
                let still_done = state.done.iter().any(|c| c.token() == tok);
                if still_done {
                    continue;
                }
                let cancel = opcode::AsyncCancel::new(tok).build().user_data(0);
                unsafe {
                    let _ = ring.submission().push(&cancel);
                }
            }
            let _ = ring.submit();
        }
        Self::harvest_locked(state);
        for &tok in tokens {
            let mut retries = 0u32;
            while !state.done.iter().any(|c| c.token() == tok) && state.live > 0 {
                let waited = state
                    .ring
                    .as_mut()
                    .expect("owned ring present when not attached")
                    .submit_and_wait(1);
                match waited {
                    Ok(_) => {
                        state.pending_submit = false;
                        Self::harvest_locked(state);
                    }
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e) => {
                        retries += 1;
                        Self::harvest_locked(state);
                        if retries >= 64 {
                            panic!(
                                "failed to cancel/drain in-flight WriteBorrowed DMA token {tok}: {e}; refusing to return with live caller buffer"
                            );
                        }
                        std::thread::yield_now();
                    }
                }
            }
        }
        state.done.retain(|c| !tokens.contains(&c.token()));
    }

    pub(super) fn write_all_sync(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        self.refuse_if_attached()?;
        debug_assert_eq!(offset % ALIGN, 0, "write_all_sync offset must be aligned");
        if data.is_empty() {
            return self.sync();
        }
        let padded = align_up(data.len() as u64, ALIGN) as usize;
        let padded_i32 = i32::try_from(padded).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "write_all_sync len exceeds i32::MAX",
            )
        })?;
        let mut buf = AlignedBuf::zeroed(padded);
        buf.as_mut_slice()[..data.len()].copy_from_slice(data);
        let token = loop {
            let entry = opcode::Write::new(
                types::Fd(self.file.as_raw_fd()),
                buf.as_slice().as_ptr(),
                padded_i32 as u32,
            )
            .offset(offset)
            .build();
            match self.submit_entry(
                entry,
                Inflight::WriteBorrowed {
                    expected: padded_i32,
                },
            ) {
                Ok(t) => break t,
                Err((e, _)) if e.kind() == io::ErrorKind::WouldBlock => {
                    self.harvest_more()?;
                }
                Err((e, _)) => return Err(e),
            }
        };
        let comp = match self.wait_for(token) {
            Ok(c) => c,
            Err(e) => {
                self.cancel_and_drain_tokens(&[token]);
                return Err(e);
            }
        };
        match comp {
            DevCompletion::Write { result, .. } => result?,
            _ => unreachable!("wait_for returns the token's own completion"),
        }
        if self.flush_policy != FlushPolicy::None {
            self.sync()?;
        }
        Ok(())
    }

    pub(super) fn write_batch(&self, writes: &[BatchWrite<'_>]) -> io::Result<()> {
        self.refuse_if_attached()?;
        if writes.is_empty() {
            return Ok(());
        }
        let mut tokens = Vec::with_capacity(writes.len());
        let mut idx = 0;
        let mut first_err: Option<io::Error> = None;
        while idx < writes.len() {
            let w = &writes[idx];
            debug_assert_eq!(w.offset % ALIGN, 0, "batch offset must be aligned");
            debug_assert_eq!(
                w.data.len() as u64 % ALIGN,
                0,
                "batch data length must be aligned"
            );
            let len_i32 = match i32::try_from(w.data.len()) {
                Ok(v) => v,
                Err(_) => {
                    first_err = Some(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "write_batch len exceeds i32::MAX",
                    ));
                    break;
                }
            };
            let entry = opcode::Write::new(
                types::Fd(self.file.as_raw_fd()),
                w.data.as_ptr(),
                len_i32 as u32,
            )
            .offset(w.offset)
            .build();
            match self.submit_entry(
                entry,
                Inflight::WriteBorrowed { expected: len_i32 },
            ) {
                Ok(t) => {
                    tokens.push(t);
                    idx += 1;
                }
                Err((e, _)) if e.kind() == io::ErrorKind::WouldBlock => {
                    if let Err(he) = self.harvest_more() {
                        first_err = Some(he);
                        break;
                    }
                }
                Err((e, _)) => {
                    first_err = Some(e);
                    break;
                }
            }
        }
        let mut pending_cancel: Vec<u64> = Vec::new();
        for t in tokens {
            match self.wait_for(t) {
                Ok(DevCompletion::Write { result, .. }) => {
                    if let Err(e) = result {
                        if first_err.is_none() {
                            first_err = Some(e);
                        }
                    }
                }
                Ok(_) => unreachable!("wait_for returns the token's own completion"),
                Err(e) => {
                    pending_cancel.push(t);
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                }
            }
        }
        if !pending_cancel.is_empty() {
            self.cancel_and_drain_tokens(&pending_cancel);
        }
        if let Some(e) = first_err {
            return Err(e);
        }
        if matches!(
            self.flush_policy,
            FlushPolicy::Fsync | FlushPolicy::Durable { .. }
        ) {
            self.sync()?;
        }
        Ok(())
    }

    pub(super) fn sync(&self) -> io::Result<()> {
        self.refuse_if_attached()?;
        let token = loop {
            match self.submit_sync() {
                Ok(t) => break t,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    self.harvest_more()?;
                }
                Err(e) => return Err(e),
            }
        };
        match self.wait_for(token)? {
            DevCompletion::Sync { result, .. } => result,
            _ => unreachable!("wait_for returns the token's own completion"),
        }
    }
}

#[cfg(test)]
impl DirectDev {
    pub(super) const TOKEN_SLOT_MASK_TEST: u64 = Self::TOKEN_SLOT_MASK;

    pub(super) fn done_len_for_test(&self) -> usize {
        self.state_mut().done.len()
    }

    pub(super) fn live_for_test(&self) -> usize {
        self.state_mut().live
    }

    pub(super) fn route_completion_for_test(&self, token: u64, result: i32) {
        Self::route_completion(self.state_mut(), token, result);
    }

    pub(super) fn push_done_for_test(&self, c: DevCompletion) {
        self.state_mut().done.push_back(c);
    }

    pub(super) fn wait_for_for_test(&self, token: u64) -> io::Result<DevCompletion> {
        self.wait_for(token)
    }

    pub(super) fn harvest_more_for_test(&self) -> io::Result<()> {
        self.harvest_more()
    }
}

#[cfg(test)]
impl super::BlockDevice {
    pub(super) fn direct_for_test(&self) -> &DirectDev {
        &self.inner
    }
}
