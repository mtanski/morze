//! Linux AF_XDP UMEM allocator, lockless Fill/Completion/RX/TX ring
//! wrappers, and bind-time capability probe (`docs/design/af-xdp.md`).
//!
//! This module provides the low-level AF_XDP primitives (PR 3). PR 4
//! layers `AfXdpBearer` (`impl Bearer` + `impl laneio::Source`) and
//! `--bearer afxdp` wiring on top of these types.
//!
//! Safety: ring wrappers follow the Linux kernel's single-producer,
//! single-consumer (SPSC) memory-ordering contract:
//! - Producers write descriptors before advancing `producer` with
//!   `Ordering::Release`, and refresh `cached_cons` with
//!   `Ordering::Acquire`.
//! - Consumers refresh `cached_prod` with `Ordering::Acquire` before
//!   reading descriptors, and advance `consumer` with
//!   `Ordering::Release`.
//! - Indices are `u32` and wrap naturally modulo `2^32`; slot offsets
//!   are always masked by `size - 1` (power-of-two ring sizes).

use std::io;
use std::marker::PhantomData;
use std::os::unix::io::RawFd;
use std::ptr::{self, NonNull};
use std::sync::atomic::{fence, AtomicU32, Ordering};

/// Default TX headroom reserved ahead of payload inside each UMEM
/// chunk: covers IPv6 L2+L3+L4 (62 B) + shinkansen headers (64 B),
/// rounded up to 8-byte alignment.
pub const XSK_TX_HEADROOM: u32 = 128;
/// Standard kernel `XDP_PACKET_HEADROOM`.
pub const XDP_PACKET_HEADROOM: u32 = 256;
/// Standard UMEM chunk size for MTU 1500.
pub const UMEM_CHUNK_SIZE_STD: u32 = 4096;
/// Larger UMEM chunk size for jumbo MTU 9000.
///
/// Note: Linux `XDP_UMEM_REG` requires `chunk_size` in
/// `[XSK_UMEM_MIN_CHUNK_SIZE, PAGE_SIZE]` (even when
/// `XDP_UMEM_UNALIGNED_CHUNK_FLAG` is set). On 4 KiB-page kernels this
/// value is rejected; jumbo frames require multi-buffer XDP (`XDP_SG`).
pub const UMEM_CHUNK_SIZE_JUMBO: u32 = 16384;
/// Minimum UMEM chunk size accepted by Linux `XDP_UMEM_REG` (`XSK_UMEM__MIN_CHUNK_SIZE`).
pub const XSK_UMEM_MIN_CHUNK_SIZE: u32 = 2048;

/// Query the runtime OS page size (falling back to 4096 if `sysconf` fails).
pub fn os_page_size() -> u32 {
    let sz = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    if sz > 0 && sz <= u32::MAX as libc::c_long {
        sz as u32
    } else {
        4096
    }
}
/// Default number of chunks in a lane's UMEM (4096 * 4 KiB = 16 MiB).
pub const UMEM_DEFAULT_FRAMES: u32 = 4096;
/// Default descriptor ring entry count (power of two).
pub const XSK_RING_SIZE_DEFAULT: u32 = 2048;

// Linux <linux/if_xdp.h> ABI constants.
pub const AF_XDP: libc::c_int = 44;
pub const SOL_XDP: libc::c_int = 283;
pub const XDP_MMAP_OFFSETS: libc::c_int = 1;
pub const XDP_RX_RING: libc::c_int = 2;
pub const XDP_TX_RING: libc::c_int = 3;
pub const XDP_UMEM_REG: libc::c_int = 4;
pub const XDP_UMEM_FILL_RING: libc::c_int = 5;
pub const XDP_UMEM_COMPLETION_RING: libc::c_int = 6;
pub const XDP_OPTIONS: libc::c_int = 8;

pub const XDP_OPTIONS_ZEROCOPY: u32 = 1 << 0;
pub const XDP_COPY: u16 = 1 << 1;
pub const XDP_ZEROCOPY: u16 = 1 << 2;
pub const XDP_USE_NEED_WAKEUP: u16 = 1 << 3;
/// `<linux/if_xdp.h>`: enable AF_XDP multi-buffer scatter-gather (Linux >= 6.6).
pub const XDP_USE_SG: u16 = 1 << 4;
/// `<linux/if_xdp.h>`: `XdpDesc::options` flag marking a non-final fragment
/// of a multi-buffer packet.
pub const XDP_PKT_CONTD: u32 = 1 << 0;
/// Maximum UMEM chunks chained in a single multi-buffer packet.
pub const XDP_FRAGS_MAX: usize = 16;
pub const XDP_RING_NEED_WAKEUP: u32 = 1 << 0;
pub const XDP_UMEM_UNALIGNED_CHUNK_FLAG: u32 = 1 << 0;

pub const XDP_PGOFF_RX_RING: libc::off_t = 0;
pub const XDP_PGOFF_TX_RING: libc::off_t = 0x8000_0000;
pub const XDP_UMEM_PGOFF_FILL_RING: libc::off_t = 0x1_0000_0000;
pub const XDP_UMEM_PGOFF_COMPLETION_RING: libc::off_t = 0x1_8000_0000;

/// Kernel `struct xdp_desc`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct XdpDesc {
    pub addr: u64,
    pub len: u32,
    pub options: u32,
}

/// Kernel `struct xdp_ring_offset` (Linux >= 5.4, includes `flags`).
#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct XdpRingOffset {
    pub producer: u64,
    pub consumer: u64,
    pub desc: u64,
    pub flags: u64,
}

/// Kernel `struct xdp_mmap_offsets`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct XdpMmapOffsets {
    pub rx: XdpRingOffset,
    pub tx: XdpRingOffset,
    pub fr: XdpRingOffset,
    pub cr: XdpRingOffset,
}

/// Kernel `struct xdp_umem_reg`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct XdpUmemReg {
    pub addr: u64,
    pub len: u64,
    pub chunk_size: u32,
    pub headroom: u32,
    pub flags: u32,
}

/// Kernel `struct sockaddr_xdp`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct SockaddrXdp {
    pub sxdp_family: u16,
    pub sxdp_flags: u16,
    pub sxdp_ifindex: u32,
    pub sxdp_queue_id: u32,
    pub sxdp_shared_umem_fd: u32,
}

/// Which AF_XDP bind mode succeeded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum XdpBindMode {
    ZeroCopy,
    Copy,
}

/// Typed error returned by AF_XDP configuration, capability probing,
/// UMEM allocation, and socket bind.
#[derive(Debug, thiserror::Error)]
pub enum AfXdpError {
    #[error("invalid AF_XDP config: {0}")]
    InvalidConfig(&'static str),
    #[error(
        "AF_XDP UMEM chunk_size ({chunk_size} bytes) exceeds kernel PAGE_SIZE ({page_size} bytes): \
         Linux XDP_UMEM_REG requires chunk_size in [{XSK_UMEM_MIN_CHUNK_SIZE}, {page_size}] \
         even in unaligned mode; MTU > {page_size} requires multi-buffer XDP (XDP_SG), which is not yet implemented"
    )]
    ChunkSizeExceedsPageSize {
        chunk_size: u32,
        page_size: u32,
    },
    #[error("AF_XDP not supported by kernel (CONFIG_XDP_SOCKETS?): {0}")]
    UnsupportedKernel(#[source] io::Error),
    #[error("AF_XDP permission denied (requires CAP_NET_RAW/CAP_NET_ADMIN/CAP_BPF): {0}")]
    PermissionDenied(#[source] io::Error),
    #[error(
        "RLIMIT_MEMLOCK too low for AF_XDP UMEM: need {required} bytes, limit is {limit} bytes{}",
        source.as_ref().map(|e| format!(" ({e})")).unwrap_or_default()
    )]
    MemlockInsufficient {
        required: u64,
        limit: u64,
        #[source]
        source: Option<io::Error>,
    },
    #[error("AF_XDP mmap failed: {0}")]
    MmapFailed(#[source] io::Error),
    #[error("AF_XDP setsockopt({op}) failed: {source}")]
    SetsockoptFailed {
        op: &'static str,
        #[source]
        source: io::Error,
    },
    #[error("AF_XDP bind failed (ifindex={ifindex}, queue={queue_id}, mode={mode:?}): {source}")]
    BindFailed {
        ifindex: u32,
        queue_id: u32,
        mode: XdpBindMode,
        #[source]
        source: io::Error,
    },
    #[error("AF_XDP BPF {op} failed: {source}")]
    BpfAttachFailed {
        op: &'static str,
        #[source]
        source: io::Error,
    },
    #[error("AF_XDP interface lookup for {ip} failed: {source}")]
    InterfaceLookupFailed {
        ip: std::net::IpAddr,
        #[source]
        source: io::Error,
    },
    #[error("AF_XDP lane ring error: {0}")]
    RingError(#[source] io::Error),
}

/// Configuration for a lane's AF_XDP UMEM and descriptor rings.
#[derive(Clone, Copy, Debug)]
pub struct UmemConfig {
    /// Size of each UMEM chunk in bytes (typically 4096 or 16384).
    pub frame_size: u32,
    /// Number of UMEM chunks (must be power of two and > 0).
    pub frame_count: u32,
    /// Headroom reserved by the kernel ahead of received frames.
    pub headroom: u32,
    /// Number of entries in Fill/Completion/RX/TX rings (power of two).
    pub ring_size: u32,
    /// Enable `XDP_UMEM_UNALIGNED_CHUNK_FLAG`.
    pub unaligned: bool,
    /// Enable AF_XDP multi-buffer scatter-gather (`XDP_USE_SG`) for jumbo
    /// frames (e.g. MTU 9000 over standard 4 KiB UMEM chunks).
    pub use_sg: bool,
}

impl Default for UmemConfig {
    fn default() -> Self {
        Self {
            frame_size: UMEM_CHUNK_SIZE_STD,
            frame_count: UMEM_DEFAULT_FRAMES,
            headroom: XSK_TX_HEADROOM,
            ring_size: XSK_RING_SIZE_DEFAULT,
            unaligned: false,
            use_sg: false,
        }
    }
}

impl UmemConfig {
    /// Total UMEM backing buffer size in bytes.
    pub fn total_bytes(&self) -> Option<usize> {
        (self.frame_size as usize).checked_mul(self.frame_count as usize)
    }

    /// Validate alignment and power-of-two invariants before allocating.
    pub fn validate(&self) -> Result<(), AfXdpError> {
        self.validate_for_page_size(os_page_size())
    }

    /// Validate UMEM configuration against an explicit kernel `PAGE_SIZE`.
    pub fn validate_for_page_size(&self, page_size: u32) -> Result<(), AfXdpError> {
        if self.frame_size < XSK_UMEM_MIN_CHUNK_SIZE || !self.frame_size.is_power_of_two() {
            return Err(AfXdpError::InvalidConfig(
                "frame_size must be a power of two >= 2048",
            ));
        }
        if self.frame_size > page_size {
            return Err(AfXdpError::ChunkSizeExceedsPageSize {
                chunk_size: self.frame_size,
                page_size,
            });
        }
        if self.frame_count == 0 || !self.frame_count.is_power_of_two() {
            return Err(AfXdpError::InvalidConfig(
                "frame_count must be a non-zero power of two",
            ));
        }
        if self.frame_count > (u16::MAX as u32) + 1 {
            return Err(AfXdpError::InvalidConfig(
                "frame_count must fit in u16 buffer id space (<= 65536)",
            ));
        }
        if self.ring_size == 0 || !self.ring_size.is_power_of_two() {
            return Err(AfXdpError::InvalidConfig(
                "ring_size must be a non-zero power of two",
            ));
        }
        if self.headroom >= self.frame_size {
            return Err(AfXdpError::InvalidConfig(
                "headroom must be smaller than frame_size",
            ));
        }
        if self.total_bytes().is_none() {
            return Err(AfXdpError::InvalidConfig("UMEM total_bytes overflow"));
        }
        Ok(())
    }
}

/// Page-aligned anonymous `mmap` region serving as AF_XDP UMEM.
///
/// Backed by `reactor_core::buf::BufArena` so received frames can be
/// wrapped directly in [`super::OwnedRecv`] with zero copying, while
/// `Arc<Inner>` guarantees the mapping stays live until the last
/// `OwnedRecv` (including cross-thread `Bytes::from_owner` views) drops.
pub struct Umem {
    arena: reactor_core::buf::BufArena,
    len: usize,
    frame_size: u32,
    frame_count: u32,
    headroom: u32,
}

// Safety: `Umem` owns its `mmap` allocation via `BufArena`; callers synchronize
// frame ownership through the SPSC rings and lane-thread discipline.
unsafe impl Send for Umem {}

impl Umem {
    /// Allocate a page-aligned UMEM region using `BufArena::new` (`mmap(MAP_PRIVATE | MAP_ANONYMOUS)`).
    pub fn allocate(cfg: &UmemConfig) -> Result<Self, AfXdpError> {
        cfg.validate()?;
        let len = cfg.total_bytes().ok_or(AfXdpError::InvalidConfig(
            "UMEM total_bytes overflow",
        ))?;
        let arena = reactor_core::buf::BufArena::new(
            0,
            cfg.frame_count as usize,
            cfg.frame_size as usize,
        )
        .map_err(AfXdpError::MmapFailed)?;
        Ok(Self {
            arena,
            len,
            frame_size: cfg.frame_size,
            frame_count: cfg.frame_count,
            headroom: cfg.headroom,
        })
    }

    /// Base address of the UMEM mapping.
    pub fn as_ptr(&self) -> *mut u8 {
        self.arena.prefix_ptr()
    }

    /// Total mapped byte length.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Returns `true` when empty (never true for valid UMEM).
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn frame_size(&self) -> u32 {
        self.frame_size
    }

    pub fn frame_count(&self) -> u32 {
        self.frame_count
    }

    pub fn headroom(&self) -> u32 {
        self.headroom
    }

    /// Checkout the `reactor_core::buf::Buf` handle for UMEM frame `bid`
    /// (zero-copy handoff to [`super::OwnedRecv`]).
    pub fn take_buf(&self, bid: u16) -> Option<reactor_core::buf::Buf> {
        self.arena.take_bid(bid)
    }

    /// Number of frame handles currently on the arena free list.
    pub fn free_bufs(&self) -> usize {
        self.arena.free_len()
    }

    /// Byte offset (UMEM address) of chunk `idx`.
    pub fn frame_addr(&self, idx: u32) -> Option<u64> {
        if idx >= self.frame_count {
            return None;
        }
        Some((idx as u64) * (self.frame_size as u64))
    }

    /// Borrow a slice inside the UMEM at `[addr .. addr + len]`.
    ///
    /// Returns `None` if the range falls outside the mapped region.
    pub fn slice(&self, addr: u64, len: usize) -> Option<&[u8]> {
        let start = usize::try_from(addr).ok()?;
        let end = start.checked_add(len)?;
        if end > self.len {
            return None;
        }
        Some(unsafe { std::slice::from_raw_parts(self.as_ptr().add(start), len) })
    }

    /// Borrow a mutable slice inside the UMEM at `[addr .. addr + len]`.
    ///
    /// Returns `None` if the range falls outside the mapped region.
    pub fn slice_mut(&mut self, addr: u64, len: usize) -> Option<&mut [u8]> {
        let start = usize::try_from(addr).ok()?;
        let end = start.checked_add(len)?;
        if end > self.len {
            return None;
        }
        Some(unsafe { std::slice::from_raw_parts_mut(self.as_ptr().add(start), len) })
    }
}

/// Pure wraparound ring math shared by producer and consumer rings.
#[inline]
pub fn ring_free_slots(size: u32, cached_prod: u32, cached_cons: u32) -> u32 {
    size.saturating_sub(cached_prod.wrapping_sub(cached_cons))
}

#[inline]
pub fn ring_available(cached_prod: u32, cached_cons: u32) -> u32 {
    cached_prod.wrapping_sub(cached_cons)
}

/// Backing memory descriptor for a mapped AF_XDP ring (`mmap` or unit
/// test buffer). When `mmap_ptr` is `Some`, `Drop` unmaps it.
struct RingMapping {
    mmap_ptr: Option<(NonNull<u8>, usize)>,
}

unsafe impl Send for RingMapping {}

impl Drop for RingMapping {
    fn drop(&mut self) {
        if let Some((ptr, len)) = self.mmap_ptr.take() {
            unsafe {
                libc::munmap(ptr.as_ptr().cast::<libc::c_void>(), len);
            }
        }
    }
}

/// Lockless SPSC producer ring (Fill Ring with `T = u64`, or TX Ring
/// with `T = XdpDesc`).
pub struct ProducerRing<T: Copy> {
    producer: *const AtomicU32,
    consumer: *const AtomicU32,
    flags: *const AtomicU32,
    ring: *mut T,
    size: u32,
    mask: u32,
    cached_prod: u32,
    cached_cons: u32,
    _mapping: RingMapping,
    _marker: PhantomData<T>,
}

unsafe impl<T: Copy + Send> Send for ProducerRing<T> {}

impl<T: Copy> ProducerRing<T> {
    /// Wrap raw pointers from an `mmap`'d kernel ring.
    ///
    /// # Safety
    /// Pointers must remain valid for the lifetime of `mmap_ptr`, `size`
    /// must be a non-zero power of two, and `ring` must have space for
    /// `size` elements of `T`.
    pub(crate) unsafe fn from_raw(
        mmap_ptr: Option<(NonNull<u8>, usize)>,
        producer: *const AtomicU32,
        consumer: *const AtomicU32,
        flags: *const AtomicU32,
        ring: *mut T,
        size: u32,
    ) -> Self {
        debug_assert!(size > 0 && size.is_power_of_two());
        let cached_prod = (*producer).load(Ordering::Relaxed);
        let cached_cons = (*consumer).load(Ordering::Acquire);
        Self {
            producer,
            consumer,
            flags,
            ring,
            size,
            mask: size - 1,
            cached_prod,
            cached_cons,
            _mapping: RingMapping { mmap_ptr },
            _marker: PhantomData,
        }
    }

    pub fn size(&self) -> u32 {
        self.size
    }

    /// Number of free slots available to reserve without losing the
    /// consumer refresh optimization.
    pub fn free_slots(&mut self, needed: u32) -> u32 {
        let free = ring_free_slots(self.size, self.cached_prod, self.cached_cons);
        if free >= needed {
            return free;
        }
        self.cached_cons = unsafe { (*self.consumer).load(Ordering::Acquire) };
        ring_free_slots(self.size, self.cached_prod, self.cached_cons)
    }

    /// Reserve `n` consecutive slots, returning the starting logical
    /// producer index if enough space is available.
    pub fn reserve(&mut self, n: u32) -> Option<u32> {
        if n == 0 || self.free_slots(n) < n {
            return None;
        }
        let idx = self.cached_prod;
        self.cached_prod = self.cached_prod.wrapping_add(n);
        Some(idx)
    }

    /// Write an entry at logical index `idx` (masked modulo `size`).
    #[inline]
    pub fn write(&mut self, idx: u32, val: T) {
        let slot = (idx & self.mask) as usize;
        unsafe {
            ptr::write(self.ring.add(slot), val);
        }
    }

    /// Publish all written entries up to `self.cached_prod` with
    /// `Ordering::Release`.
    #[inline]
    pub fn submit(&mut self) {
        unsafe {
            (*self.producer).store(self.cached_prod, Ordering::Release);
        }
    }

    /// Whether the kernel set `XDP_RING_NEED_WAKEUP` on this ring.
    #[inline]
    pub fn needs_wakeup(&self) -> bool {
        let f = unsafe { (*self.flags).load(Ordering::Acquire) };
        (f & XDP_RING_NEED_WAKEUP) != 0
    }

    /// Number of submitted entries not yet consumed by the kernel.
    #[inline]
    pub fn pending_for_kernel(&self) -> u32 {
        let cons = unsafe { (*self.consumer).load(Ordering::Acquire) };
        self.cached_prod.wrapping_sub(cons)
    }
}

/// Lockless SPSC consumer ring (Completion Ring with `T = u64`, or RX
/// Ring with `T = XdpDesc`).
pub struct ConsumerRing<T: Copy> {
    producer: *const AtomicU32,
    consumer: *const AtomicU32,
    ring: *const T,
    size: u32,
    mask: u32,
    cached_prod: u32,
    cached_cons: u32,
    _mapping: RingMapping,
    _marker: PhantomData<T>,
}

unsafe impl<T: Copy + Send> Send for ConsumerRing<T> {}

impl<T: Copy> ConsumerRing<T> {
    /// Wrap raw pointers from an `mmap`'d kernel ring.
    ///
    /// # Safety
    /// Same preconditions as [`ProducerRing::from_raw`].
    pub(crate) unsafe fn from_raw(
        mmap_ptr: Option<(NonNull<u8>, usize)>,
        producer: *const AtomicU32,
        consumer: *const AtomicU32,
        ring: *const T,
        size: u32,
    ) -> Self {
        debug_assert!(size > 0 && size.is_power_of_two());
        let cached_prod = (*producer).load(Ordering::Acquire);
        let cached_cons = (*consumer).load(Ordering::Relaxed);
        Self {
            producer,
            consumer,
            ring,
            size,
            mask: size - 1,
            cached_prod,
            cached_cons,
            _mapping: RingMapping { mmap_ptr },
            _marker: PhantomData,
        }
    }

    pub fn size(&self) -> u32 {
        self.size
    }

    /// Snapshot the number of entries currently available to consume
    /// without updating the cached producer index.
    #[inline]
    pub fn available(&self) -> u32 {
        let prod = unsafe { (*self.producer).load(Ordering::Acquire) };
        ring_available(prod, self.cached_cons)
    }

    /// Peek up to `max` available entries, returning `(start_idx, count)`.
    pub fn peek(&mut self, max: u32) -> (u32, u32) {
        let mut avail = ring_available(self.cached_prod, self.cached_cons);
        if avail < max {
            self.cached_prod = unsafe { (*self.producer).load(Ordering::Acquire) };
            avail = ring_available(self.cached_prod, self.cached_cons);
        }
        let n = avail.min(max);
        (self.cached_cons, n)
    }

    /// Read an entry at logical index `idx` (masked modulo `size`).
    #[inline]
    pub fn read(&self, idx: u32) -> T {
        let slot = (idx & self.mask) as usize;
        unsafe { ptr::read(self.ring.add(slot)) }
    }

    /// Release `n` consumed entries back to the producer with
    /// `Ordering::Release`.
    #[inline]
    pub fn release(&mut self, n: u32) {
        self.cached_cons = self.cached_cons.wrapping_add(n);
        unsafe {
            (*self.consumer).store(self.cached_cons, Ordering::Release);
        }
    }
}

/// Check that the process's soft `RLIMIT_MEMLOCK` can cover `required`
/// bytes of pinned UMEM.
pub fn check_memlock(required: u64) -> Result<(), AfXdpError> {
    let mut lim = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    let rc = unsafe { libc::getrlimit(libc::RLIMIT_MEMLOCK, &mut lim) };
    if rc != 0 {
        return Err(AfXdpError::MemlockInsufficient {
            required,
            limit: 0,
            source: Some(io::Error::last_os_error()),
        });
    }
    if lim.rlim_cur == libc::RLIM_INFINITY || lim.rlim_cur >= required {
        Ok(())
    } else {
        Err(AfXdpError::MemlockInsufficient {
            required,
            limit: lim.rlim_cur,
            source: None,
        })
    }
}

/// Check `RLIMIT_MEMLOCK` and attempt to raise the soft limit to cover
/// `required` bytes (or `RLIM_INFINITY` when allowed by the hard limit).
///
/// Returns the resulting effective soft limit on success, or
/// [`AfXdpError::MemlockInsufficient`] with a diagnostic if the limit
/// cannot be raised high enough.
pub fn raise_memlock(required: u64) -> Result<u64, AfXdpError> {
    let mut lim = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    if unsafe { libc::getrlimit(libc::RLIMIT_MEMLOCK, &mut lim) } != 0 {
        return Err(AfXdpError::MemlockInsufficient {
            required,
            limit: 0,
            source: Some(io::Error::last_os_error()),
        });
    }
    if lim.rlim_cur == libc::RLIM_INFINITY || lim.rlim_cur >= required {
        return Ok(lim.rlim_cur);
    }
    let want = if lim.rlim_max == libc::RLIM_INFINITY {
        libc::RLIM_INFINITY
    } else {
        required.max(lim.rlim_max)
    };
    let next = libc::rlimit {
        rlim_cur: want,
        rlim_max: want,
    };
    if unsafe { libc::setrlimit(libc::RLIMIT_MEMLOCK, &next) } == 0 {
        return Ok(want);
    }
    // Fall back to raising only the soft limit up to rlim_max if it suffices.
    if lim.rlim_max == libc::RLIM_INFINITY || lim.rlim_max >= required {
        let soft = libc::rlimit {
            rlim_cur: lim.rlim_max,
            rlim_max: lim.rlim_max,
        };
        if unsafe { libc::setrlimit(libc::RLIMIT_MEMLOCK, &soft) } == 0 {
            return Ok(lim.rlim_max);
        }
    }
    let err = io::Error::last_os_error();
    Err(AfXdpError::MemlockInsufficient {
        required,
        limit: lim.rlim_cur,
        source: Some(err),
    })
}

/// An open, bound AF_XDP socket with registered UMEM and mapped
/// Fill/Completion/RX/TX rings.
///
/// Field drop order ensures rings and UMEM are unmapped before `fd` is
/// closed.
pub struct XdpSocket {
    pub fill: ProducerRing<u64>,
    pub comp: ConsumerRing<u64>,
    pub rx: ConsumerRing<XdpDesc>,
    pub tx: ProducerRing<XdpDesc>,
    pub umem: Umem,
    pub mode: XdpBindMode,
    pub need_wakeup: bool,
    pub use_sg: bool,
    pub ifindex: u32,
    pub queue_id: u32,
    fd: RawFd,
}

impl XdpSocket {
    /// Construct an `XdpSocket` from pre-built rings and UMEM (unit tests).
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn from_test_parts(
        fill: ProducerRing<u64>,
        comp: ConsumerRing<u64>,
        rx: ConsumerRing<XdpDesc>,
        tx: ProducerRing<XdpDesc>,
        umem: Umem,
        mode: XdpBindMode,
        need_wakeup: bool,
        ifindex: u32,
        queue_id: u32,
        fd: RawFd,
    ) -> Self {
        Self {
            fill,
            comp,
            rx,
            tx,
            umem,
            mode,
            need_wakeup,
            use_sg: false,
            ifindex,
            queue_id,
            fd,
        }
    }

    /// Raw AF_XDP socket file descriptor (for `POLL_ADD` on `laneio::Ring`).
    pub fn raw_fd(&self) -> RawFd {
        self.fd
    }

    /// Wake the kernel TX worker if `XDP_RING_NEED_WAKEUP` is set.
    pub fn kick_tx(&self) -> io::Result<()> {
        if self.fd < 0 {
            return Ok(());
        }
        if !self.need_wakeup {
            // Fall through to unconditional sendto.
        } else {
            // Full barrier between producer index store (`submit`) and
            // reading `XDP_RING_NEED_WAKEUP` (prevents x86 store-load
            // reordering race with kernel `xsk_generic_xmit`/driver).
            fence(Ordering::SeqCst);
            if !self.tx.needs_wakeup() {
                return Ok(());
            }
        }
        let rc = unsafe {
            libc::sendto(
                self.fd,
                ptr::null(),
                0,
                libc::MSG_DONTWAIT,
                ptr::null(),
                0,
            )
        };
        if rc < 0 {
            let err = io::Error::last_os_error();
            let raw = err.raw_os_error();
            if raw != Some(libc::EAGAIN)
                && raw != Some(libc::ENOBUFS)
                && raw != Some(libc::EBUSY)
            {
                return Err(err);
            }
        }
        Ok(())
    }

    /// Wake the kernel RX/Fill worker if `XDP_RING_NEED_WAKEUP` is set.
    pub fn kick_fill(&self) -> io::Result<()> {
        if self.fd < 0 {
            return Ok(());
        }
        if self.need_wakeup {
            // Full barrier between fill producer store (`submit`) and
            // reading `XDP_RING_NEED_WAKEUP`.
            fence(Ordering::SeqCst);
            if !self.fill.needs_wakeup() {
                return Ok(());
            }
        }
        let mut pfd = libc::pollfd {
            fd: self.fd,
            events: libc::POLLIN,
            revents: 0,
        };
        let rc = unsafe { libc::poll(&mut pfd, 1, 0) };
        if rc < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    /// Probe kernel capability, check `RLIMIT_MEMLOCK`, allocate & register
    /// UMEM, map all 4 rings, and bind `(ifindex, queue_id)` trying
    /// `XDP_ZEROCOPY` first and falling back to `XDP_COPY`.
    ///
    /// Note: attaching an XDP BPF redirect program (`BPF_MAP_TYPE_XSKMAP`)
    /// is deferred to PR 4 (`AfXdpBearer::bind_for_path`).
    pub fn probe_and_bind(
        ifindex: u32,
        queue_id: u32,
        cfg: &UmemConfig,
    ) -> Result<Self, AfXdpError> {
        cfg.validate()?;
        let fd = unsafe { libc::socket(AF_XDP, libc::SOCK_RAW | libc::SOCK_CLOEXEC, 0) };
        if fd < 0 {
            let e = io::Error::last_os_error();
            return Err(match e.raw_os_error() {
                Some(libc::EPERM) | Some(libc::EACCES) => AfXdpError::PermissionDenied(e),
                _ => AfXdpError::UnsupportedKernel(e),
            });
        }
        // Guard closes `fd` on any early error return.
        struct FdGuard(RawFd);
        impl Drop for FdGuard {
            fn drop(&mut self) {
                unsafe {
                    libc::close(self.0);
                }
            }
        }
        let guard = FdGuard(fd);

        let umem_bytes = cfg
            .total_bytes()
            .ok_or(AfXdpError::InvalidConfig("UMEM total_bytes overflow"))? as u64;
        check_memlock(umem_bytes)?;

        let umem = Umem::allocate(cfg)?;
        let reg = XdpUmemReg {
            addr: umem.as_ptr() as u64,
            len: umem_bytes,
            chunk_size: cfg.frame_size,
            headroom: cfg.headroom,
            flags: if cfg.unaligned {
                XDP_UMEM_UNALIGNED_CHUNK_FLAG
            } else {
                0
            },
        };
        setsockopt_raw(fd, XDP_UMEM_REG, &reg, "XDP_UMEM_REG").map_err(|e| match &e {
            AfXdpError::SetsockoptFailed { source, .. }
                if source.raw_os_error() == Some(libc::ENOMEM) =>
            {
                AfXdpError::MemlockInsufficient {
                    required: umem_bytes,
                    limit: 0,
                    source: Some(io::Error::from_raw_os_error(libc::ENOMEM)),
                }
            }
            _ => e,
        })?;

        let rs = cfg.ring_size;
        setsockopt_raw(fd, XDP_UMEM_FILL_RING, &rs, "XDP_UMEM_FILL_RING")?;
        setsockopt_raw(fd, XDP_UMEM_COMPLETION_RING, &rs, "XDP_UMEM_COMPLETION_RING")?;
        setsockopt_raw(fd, XDP_RX_RING, &rs, "XDP_RX_RING")?;
        setsockopt_raw(fd, XDP_TX_RING, &rs, "XDP_TX_RING")?;

        let mut offsets = XdpMmapOffsets::default();
        let mut optlen = std::mem::size_of::<XdpMmapOffsets>() as libc::socklen_t;
        let rc = unsafe {
            libc::getsockopt(
                fd,
                SOL_XDP,
                XDP_MMAP_OFFSETS,
                (&mut offsets as *mut XdpMmapOffsets).cast::<libc::c_void>(),
                &mut optlen,
            )
        };
        if rc != 0 {
            return Err(AfXdpError::SetsockoptFailed {
                op: "getsockopt(XDP_MMAP_OFFSETS)",
                source: io::Error::last_os_error(),
            });
        }

        let fill = unsafe { mmap_producer::<u64>(fd, &offsets.fr, rs, XDP_UMEM_PGOFF_FILL_RING)? };
        let comp =
            unsafe { mmap_consumer::<u64>(fd, &offsets.cr, rs, XDP_UMEM_PGOFF_COMPLETION_RING)? };
        let rx = unsafe { mmap_consumer::<XdpDesc>(fd, &offsets.rx, rs, XDP_PGOFF_RX_RING)? };
        let tx = unsafe { mmap_producer::<XdpDesc>(fd, &offsets.tx, rs, XDP_PGOFF_TX_RING)? };

        // Try XDP_ZEROCOPY first, then fall back to XDP_COPY.
        let (mode, need_wakeup) = bind_with_fallback(fd, ifindex, queue_id, cfg.use_sg)?;

        // Ownership transferred to XdpSocket.
        let raw_fd = guard.0;
        std::mem::forget(guard);

        Ok(Self {
            fill,
            comp,
            rx,
            tx,
            umem,
            mode,
            need_wakeup,
            use_sg: cfg.use_sg,
            ifindex,
            queue_id,
            fd: raw_fd,
        })
    }
}

impl Drop for XdpSocket {
    fn drop(&mut self) {
        if self.fd >= 0 {
            unsafe {
                libc::close(self.fd);
            }
        }
    }
}

fn setsockopt_raw<T>(
    fd: RawFd,
    optname: libc::c_int,
    val: &T,
    op: &'static str,
) -> Result<(), AfXdpError> {
    let rc = unsafe {
        libc::setsockopt(
            fd,
            SOL_XDP,
            optname,
            (val as *const T).cast::<libc::c_void>(),
            std::mem::size_of::<T>() as libc::socklen_t,
        )
    };
    if rc != 0 {
        return Err(AfXdpError::SetsockoptFailed {
            op,
            source: io::Error::last_os_error(),
        });
    }
    Ok(())
}

unsafe fn mmap_region(fd: RawFd, len: usize, pgoff: libc::off_t) -> Result<NonNull<u8>, AfXdpError> {
    let raw = libc::mmap(
        ptr::null_mut(),
        len,
        libc::PROT_READ | libc::PROT_WRITE,
        libc::MAP_SHARED | libc::MAP_POPULATE,
        fd,
        pgoff,
    );
    if raw == libc::MAP_FAILED {
        return Err(AfXdpError::MmapFailed(io::Error::last_os_error()));
    }
    NonNull::new(raw.cast::<u8>())
        .ok_or_else(|| AfXdpError::MmapFailed(io::Error::other("mmap returned null pointer")))
}

unsafe fn mmap_producer<T: Copy>(
    fd: RawFd,
    off: &XdpRingOffset,
    size: u32,
    pgoff: libc::off_t,
) -> Result<ProducerRing<T>, AfXdpError> {
    let map_len = off.desc as usize + (size as usize) * std::mem::size_of::<T>();
    let base = mmap_region(fd, map_len, pgoff)?;
    let p = base.as_ptr();
    Ok(ProducerRing::from_raw(
        Some((base, map_len)),
        p.add(off.producer as usize).cast::<AtomicU32>(),
        p.add(off.consumer as usize).cast::<AtomicU32>(),
        p.add(off.flags as usize).cast::<AtomicU32>(),
        p.add(off.desc as usize).cast::<T>(),
        size,
    ))
}

unsafe fn mmap_consumer<T: Copy>(
    fd: RawFd,
    off: &XdpRingOffset,
    size: u32,
    pgoff: libc::off_t,
) -> Result<ConsumerRing<T>, AfXdpError> {
    let map_len = off.desc as usize + (size as usize) * std::mem::size_of::<T>();
    let base = mmap_region(fd, map_len, pgoff)?;
    let p = base.as_ptr();
    Ok(ConsumerRing::from_raw(
        Some((base, map_len)),
        p.add(off.producer as usize).cast::<AtomicU32>(),
        p.add(off.consumer as usize).cast::<AtomicU32>(),
        p.add(off.desc as usize).cast::<T>(),
        size,
    ))
}

fn try_bind(fd: RawFd, ifindex: u32, queue_id: u32, flags: u16) -> io::Result<()> {
    let sxdp = SockaddrXdp {
        sxdp_family: AF_XDP as u16,
        sxdp_flags: flags,
        sxdp_ifindex: ifindex,
        sxdp_queue_id: queue_id,
        sxdp_shared_umem_fd: 0,
    };
    let rc = unsafe {
        libc::bind(
            fd,
            (&sxdp as *const SockaddrXdp).cast::<libc::sockaddr>(),
            std::mem::size_of::<SockaddrXdp>() as libc::socklen_t,
        )
    };
    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

fn bind_with_fallback(
    fd: RawFd,
    ifindex: u32,
    queue_id: u32,
    use_sg: bool,
) -> Result<(XdpBindMode, bool), AfXdpError> {
    let sg = if use_sg { XDP_USE_SG } else { 0 };
    if try_bind(fd, ifindex, queue_id, XDP_ZEROCOPY | XDP_USE_NEED_WAKEUP | sg).is_ok() {
        return Ok((XdpBindMode::ZeroCopy, true));
    }
    if try_bind(fd, ifindex, queue_id, XDP_COPY | XDP_USE_NEED_WAKEUP | sg).is_ok() {
        return Ok((XdpBindMode::Copy, true));
    }
    try_bind(fd, ifindex, queue_id, XDP_COPY | sg).map_err(|source| AfXdpError::BindFailed {
        ifindex,
        queue_id,
        mode: XdpBindMode::Copy,
        source,
    })?;
    Ok((XdpBindMode::Copy, false))
}

#[cfg(test)]
mod tests {
    use super::*;

    struct TestRing<T: Copy + Default> {
        prod: Box<AtomicU32>,
        cons: Box<AtomicU32>,
        flags: Box<AtomicU32>,
        entries: Box<[T]>,
    }

    impl<T: Copy + Default> TestRing<T> {
        fn new(size: u32, init_prod: u32, init_cons: u32) -> Self {
            assert!(size.is_power_of_two());
            Self {
                prod: Box::new(AtomicU32::new(init_prod)),
                cons: Box::new(AtomicU32::new(init_cons)),
                flags: Box::new(AtomicU32::new(0)),
                entries: vec![T::default(); size as usize].into_boxed_slice(),
            }
        }

        fn producer(&mut self) -> ProducerRing<T> {
            let size = self.entries.len() as u32;
            unsafe {
                ProducerRing::from_raw(
                    None,
                    &*self.prod,
                    &*self.cons,
                    &*self.flags,
                    self.entries.as_mut_ptr(),
                    size,
                )
            }
        }

        fn consumer(&self) -> ConsumerRing<T> {
            let size = self.entries.len() as u32;
            unsafe {
                ConsumerRing::from_raw(
                    None,
                    &*self.prod,
                    &*self.cons,
                    self.entries.as_ptr(),
                    size,
                )
            }
        }
    }

    #[test]
    fn ring_math_handles_u32_wraparound() {
        let size = 8u32;
        // Just before u32::MAX -> wraps past 0.
        let prod = u32::MAX - 2;
        let cons = u32::MAX - 5;
        assert_eq!(ring_available(prod, cons), 3);
        assert_eq!(ring_free_slots(size, prod, cons), 5);

        // Producer wrapped, consumer still near u32::MAX.
        let prod_wrapped = 2u32;
        let cons_high = u32::MAX - 2; // 3 slots to wrap + 1 + 2 = 6? wait: 2 - (MAX-2) = 5
        assert_eq!(ring_available(prod_wrapped, cons_high), 5);
        assert_eq!(ring_free_slots(size, prod_wrapped, cons_high), 3);

        // Completely full across wraparound.
        assert_eq!(ring_available(cons_high.wrapping_add(size), cons_high), size);
        assert_eq!(ring_free_slots(size, cons_high.wrapping_add(size), cons_high), 0);
    }

    #[test]
    fn producer_consumer_wrap_across_u32_max() {
        let start = u32::MAX - 2;
        let mut backing: TestRing<u64> = TestRing::new(4, start, start);
        let mut prod = backing.producer();
        let mut cons = backing.consumer();

        // Fill all 4 slots across u32::MAX boundary.
        let idx = prod.reserve(4).expect("4 free slots");
        assert_eq!(idx, start);
        for i in 0..4u32 {
            prod.write(idx.wrapping_add(i), (i as u64) + 100);
        }
        assert!(prod.reserve(1).is_none(), "ring is full");
        prod.submit();

        // Consumer sees all 4 entries in order.
        let (cidx, n) = cons.peek(8);
        assert_eq!(cidx, start);
        assert_eq!(n, 4);
        for i in 0..4u32 {
            assert_eq!(cons.read(cidx.wrapping_add(i)), (i as u64) + 100);
        }
        cons.release(2);

        // Producer can now reserve exactly 2 slots (after refreshing cons).
        let idx2 = prod.reserve(2).expect("2 slots freed");
        assert_eq!(idx2, start.wrapping_add(4));
        prod.write(idx2, 999);
        prod.write(idx2.wrapping_add(1), 1000);
        prod.submit();
        assert!(prod.reserve(1).is_none());

        // Drain remaining 4 entries.
        let (cidx2, n2) = cons.peek(8);
        assert_eq!(n2, 4);
        assert_eq!(cons.read(cidx2), 102);
        assert_eq!(cons.read(cidx2.wrapping_add(1)), 103);
        assert_eq!(cons.read(cidx2.wrapping_add(2)), 999);
        assert_eq!(cons.read(cidx2.wrapping_add(3)), 1000);
        cons.release(4);
    }

    #[test]
    fn needs_wakeup_flag_reflects_atomic_state() {
        let mut backing: TestRing<XdpDesc> = TestRing::new(4, 0, 0);
        let prod = backing.producer();
        assert!(!prod.needs_wakeup());
        backing.flags.store(XDP_RING_NEED_WAKEUP, Ordering::Release);
        assert!(prod.needs_wakeup());
        backing.flags.store(0, Ordering::Release);
        assert!(!prod.needs_wakeup());
    }

    #[test]
    fn pending_for_kernel_tracks_wraparound() {
        let start = u32::MAX - 1;
        let mut backing: TestRing<XdpDesc> = TestRing::new(4, start, start);
        let mut prod = backing.producer();
        assert_eq!(prod.pending_for_kernel(), 0);

        let idx = prod.reserve(3).expect("3 free slots");
        for i in 0..3u32 {
            prod.write(idx.wrapping_add(i), XdpDesc::default());
        }
        prod.submit();
        assert_eq!(prod.pending_for_kernel(), 3);

        // Kernel consumes 2 entries across u32::MAX wraparound.
        backing.cons.store(start.wrapping_add(2), Ordering::Release);
        assert_eq!(prod.pending_for_kernel(), 1);

        // Kernel consumes the last entry.
        backing.cons.store(start.wrapping_add(3), Ordering::Release);
        assert_eq!(prod.pending_for_kernel(), 0);
    }

    #[test]
    fn umem_alloc_and_bounds_check() {
        let cfg = UmemConfig {
            frame_size: 4096,
            frame_count: 8,
            headroom: XSK_TX_HEADROOM,
            ring_size: 8,
            unaligned: false,
            use_sg: false,
        };
        let mut umem = Umem::allocate(&cfg).expect("mmap UMEM");
        assert_eq!(umem.len(), 4096 * 8);
        assert_eq!(umem.frame_addr(0), Some(0));
        assert_eq!(umem.frame_addr(7), Some(7 * 4096));
        assert_eq!(umem.frame_addr(8), None);

        let a = umem.frame_addr(3).unwrap();
        umem.slice_mut(a + XSK_TX_HEADROOM as u64, 4)
            .unwrap()
            .copy_from_slice(b"test");
        assert_eq!(umem.slice(a + XSK_TX_HEADROOM as u64, 4), Some(&b"test"[..]));
        assert!(umem.slice(umem.len() as u64, 1).is_none());
    }

    #[test]
    fn umem_config_rejects_invalid_values() {
        let bad = UmemConfig {
            frame_count: 3, // not power of two
            ..UmemConfig::default()
        };
        assert!(matches!(bad.validate(), Err(AfXdpError::InvalidConfig(_))));

        let bad_headroom = UmemConfig {
            frame_size: 2048,
            headroom: 2048,
            ..UmemConfig::default()
        };
        assert!(matches!(
            bad_headroom.validate(),
            Err(AfXdpError::InvalidConfig(_))
        ));

        let jumbo = UmemConfig {
            frame_size: UMEM_CHUNK_SIZE_JUMBO,
            unaligned: true,
            ..UmemConfig::default()
        };
        let err = jumbo
            .validate_for_page_size(4096)
            .expect_err("jumbo chunk must fail on 4K page kernels");
        assert!(matches!(
            err,
            AfXdpError::ChunkSizeExceedsPageSize {
                chunk_size: 16384,
                page_size: 4096
            }
        ));
        let msg = err.to_string();
        assert!(msg.contains("XDP_UMEM_REG"), "missing XDP_UMEM_REG: {msg}");
        assert!(msg.contains("4096"), "missing page size: {msg}");
        assert!(msg.contains("multi-buffer"), "missing multi-buffer hint: {msg}");

        // Valid when the kernel page size can hold the chunk.
        assert!(jumbo.validate_for_page_size(16384).is_ok());

        let std_cfg = UmemConfig {
            frame_size: UMEM_CHUNK_SIZE_STD,
            ..UmemConfig::default()
        };
        assert!(std_cfg.validate_for_page_size(4096).is_ok());
    }

    #[test]
    fn probe_reports_typed_error_gracefully_when_unprivileged_or_unsupported() {
        let cfg = UmemConfig {
            frame_size: 4096,
            frame_count: 8,
            headroom: XSK_TX_HEADROOM,
            ring_size: 8,
            unaligned: false,
            use_sg: false,
        };
        // Non-existent ifindex 999999: on unprivileged CI/dev machines this
        // returns PermissionDenied or UnsupportedKernel or MemlockInsufficient
        // or BindFailed -- never panics and always formats a clear diagnostic.
        match XdpSocket::probe_and_bind(999_999, 0, &cfg) {
            Ok(_) => panic!("unexpected bind success on nonexistent ifindex 999999"),
            Err(e) => {
                let msg = e.to_string();
                assert!(!msg.is_empty(), "error Display must be non-empty");
            }
        }
    }
}