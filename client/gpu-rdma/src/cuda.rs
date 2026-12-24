//! Dynamic CUDA Driver API loader (`libcuda.so.1`) with zero compile-time
//! CUDA Toolkit dependency.

use std::ffi::{c_char, c_int, c_uint, c_ulonglong, c_void, CStr};
use std::os::unix::io::RawFd;
use std::sync::Arc;

use libloading::Library;
use thiserror::Error;

/// Maximum bytes allowed for a single host-staging allocation (64 MiB),
/// matching `morze_ec::MAX_EC_SHARD_BYTES`.
pub const MAX_GPU_STAGE_BYTES: usize = 64 * 1024 * 1024;

/// Maximum bytes per direct RDMA write chunk (1 MiB), matching `snode`
/// server staging slot size.
pub const MAX_RDMA_WRITE_CHUNK_BYTES: usize = 1024 * 1024;

/// CUDA driver success status (`CUDA_SUCCESS`).
pub const CUDA_SUCCESS: c_int = 0;

/// CUDA pointer attribute for memory type (`CU_POINTER_ATTRIBUTE_MEMORY_TYPE`).
pub const CU_POINTER_ATTRIBUTE_MEMORY_TYPE: c_uint = 2;

/// CUDA memory type for GPU device memory (`CU_MEMORYTYPE_DEVICE`).
pub const CU_MEMORYTYPE_DEVICE: c_uint = 0x02;

/// Address range handle type for exporting a Linux dma-buf fd
/// (`CU_MEM_RANGE_HANDLE_TYPE_DMA_BUF_FD`).
pub const CU_MEM_RANGE_HANDLE_TYPE_DMA_BUF_FD: c_uint = 0x1;

/// Raw CUDA device pointer type (`CUdeviceptr`).
pub type CuDevicePtr = u64;
/// Raw CUDA context handle (`CUcontext`).
pub type CuContext = *mut c_void;
/// Raw CUDA stream handle (`CUstream`).
pub type CuStream = *mut c_void;
/// Raw CUDA device ordinal (`CUdevice`).
pub type CuDevice = c_int;
/// Raw CUDA driver result code (`CUresult`).
pub type CuResult = c_int;

type FnCuInit = unsafe extern "C" fn(flags: c_uint) -> CuResult;
type FnCuCtxGetCurrent = unsafe extern "C" fn(pctx: *mut CuContext) -> CuResult;
type FnCuCtxSetCurrent = unsafe extern "C" fn(ctx: CuContext) -> CuResult;
type FnCuDevicePrimaryCtxRetain =
    unsafe extern "C" fn(pctx: *mut CuContext, dev: CuDevice) -> CuResult;
type FnCuDevicePrimaryCtxRelease = unsafe extern "C" fn(dev: CuDevice) -> CuResult;
type FnCuDeviceGet = unsafe extern "C" fn(device: *mut CuDevice, ordinal: c_int) -> CuResult;
type FnCuDeviceGetPciBusId =
    unsafe extern "C" fn(pci_bus_id: *mut c_char, len: c_int, dev: CuDevice) -> CuResult;
type FnCuMemAllocV2 = unsafe extern "C" fn(dptr: *mut CuDevicePtr, bytesize: usize) -> CuResult;
type FnCuMemFreeV2 = unsafe extern "C" fn(dptr: CuDevicePtr) -> CuResult;
type FnCuMemHostAlloc =
    unsafe extern "C" fn(pp: *mut *mut c_void, bytesize: usize, flags: c_uint) -> CuResult;
type FnCuMemFreeHost = unsafe extern "C" fn(p: *mut c_void) -> CuResult;
type FnCuMemcpyHtoDAsyncV2 = unsafe extern "C" fn(
    dst_device: CuDevicePtr,
    src_host: *const c_void,
    byte_count: usize,
    h_stream: CuStream,
) -> CuResult;
type FnCuMemcpyDtoHAsyncV2 = unsafe extern "C" fn(
    dst_host: *mut c_void,
    src_device: CuDevicePtr,
    byte_count: usize,
    h_stream: CuStream,
) -> CuResult;
type FnCuStreamSynchronize = unsafe extern "C" fn(h_stream: CuStream) -> CuResult;
type FnCuPointerGetAttribute = unsafe extern "C" fn(
    data: *mut c_void,
    attribute: c_uint,
    ptr: CuDevicePtr,
) -> CuResult;
type FnCuMemGetHandleForAddressRange = unsafe extern "C" fn(
    handle: *mut c_void,
    dptr: CuDevicePtr,
    size: usize,
    handle_type: c_uint,
    flags: c_ulonglong,
) -> CuResult;

/// Errors returned by dynamic CUDA driver operations.
#[derive(Debug, Error)]
pub enum CudaError {
    #[error("failed to load libcuda.so.1: {0}")]
    LibraryUnavailable(String),
    #[error("missing required CUDA symbol `{0}`: {1}")]
    MissingSymbol(&'static str, String),
    #[error("CUDA call `{op}` failed with CUresult {code}")]
    Driver { op: &'static str, code: CuResult },
    #[error("dmabuf export is not supported by the loaded CUDA driver")]
    DmabufNotSupported,
    #[error("pointer {0:#x} is not CUDA device memory (memory_type={1})")]
    NotDeviceMemory(u64, c_uint),
    #[error("cuMemGetHandleForAddressRange returned invalid dmabuf fd {0}")]
    InvalidDmabufFd(RawFd),
    #[error("staging allocation size {requested} exceeds MAX_GPU_STAGE_BYTES ({max})")]
    StagingTooLarge { requested: usize, max: usize },
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
}

/// Validate a staging buffer byte length against [`MAX_GPU_STAGE_BYTES`] before
/// allocating any host memory.
pub fn validate_stage_len(len: usize) -> Result<(), CudaError> {
    if len > MAX_GPU_STAGE_BYTES {
        return Err(CudaError::StagingTooLarge {
            requested: len,
            max: MAX_GPU_STAGE_BYTES,
        });
    }
    Ok(())
}

struct RetainedPrimaryContexts {
    _lib: Arc<Library>,
    release: Option<FnCuDevicePrimaryCtxRelease>,
    devices: std::sync::Mutex<Vec<CuDevice>>,
}

impl RetainedPrimaryContexts {
    fn record(&self, dev: CuDevice) {
        let mut guard = self.devices.lock().unwrap_or_else(|e| e.into_inner());
        guard.push(dev);
    }
}

impl Drop for RetainedPrimaryContexts {
    fn drop(&mut self) {
        let Some(release_fn) = self.release else {
            return;
        };
        let mut guard = self.devices.lock().unwrap_or_else(|e| e.into_inner());
        for dev in guard.drain(..) {
            unsafe {
                let _ = release_fn(dev);
            }
        }
    }
}

/// Dynamically loaded CUDA Driver API (`libcuda.so.1`).
#[derive(Clone)]
pub struct CudaDriver {
    // Dropped before `_lib` so `cuDevicePrimaryCtxRelease` runs while
    // `libcuda.so.1` is still mapped (and `RetainedPrimaryContexts` also holds
    // its own `Arc<Library>` clone).
    retained_primary: Arc<RetainedPrimaryContexts>,
    _lib: Arc<Library>,
    cu_init: FnCuInit,
    cu_ctx_get_current: FnCuCtxGetCurrent,
    cu_ctx_set_current: Option<FnCuCtxSetCurrent>,
    cu_device_primary_ctx_retain: FnCuDevicePrimaryCtxRetain,
    cu_device_primary_ctx_release: Option<FnCuDevicePrimaryCtxRelease>,
    cu_device_get: FnCuDeviceGet,
    cu_device_get_pci_bus_id: FnCuDeviceGetPciBusId,
    cu_mem_alloc_v2: FnCuMemAllocV2,
    cu_mem_free_v2: FnCuMemFreeV2,
    cu_mem_host_alloc: Option<FnCuMemHostAlloc>,
    cu_mem_free_host: Option<FnCuMemFreeHost>,
    cu_memcpy_htod_async_v2: FnCuMemcpyHtoDAsyncV2,
    cu_memcpy_dtoh_async_v2: FnCuMemcpyDtoHAsyncV2,
    cu_stream_synchronize: FnCuStreamSynchronize,
    cu_pointer_get_attribute: FnCuPointerGetAttribute,
    cu_mem_get_handle_for_address_range: Option<FnCuMemGetHandleForAddressRange>,
}

// SAFETY: CUDA Driver API entry points are thread-safe and `_lib` keeps
// libcuda.so.1 mapped for the lifetime of every clone.
unsafe impl Send for CudaDriver {}
unsafe impl Sync for CudaDriver {}

impl CudaDriver {
    /// Load `libcuda.so.1` at runtime and resolve required CUDA Driver API symbols.
    pub fn load() -> Result<Self, CudaError> {
        // SAFETY: loading the system CUDA driver library by soname.
        let lib = unsafe { Library::new("libcuda.so.1") }
            .map_err(|e| CudaError::LibraryUnavailable(e.to_string()))?;

        // SAFETY: each symbol signature matches the CUDA Driver API ABI.
        unsafe {
            let cu_init = *load_sym::<FnCuInit>(&lib, b"cuInit\0", "cuInit")?;
            let cu_ctx_get_current = *load_sym::<FnCuCtxGetCurrent>(
                &lib,
                b"cuCtxGetCurrent\0",
                "cuCtxGetCurrent",
            )?;
            let cu_ctx_set_current = lib
                .get::<FnCuCtxSetCurrent>(b"cuCtxSetCurrent\0")
                .ok()
                .map(|s| *s);
            let cu_device_primary_ctx_retain = *load_sym::<FnCuDevicePrimaryCtxRetain>(
                &lib,
                b"cuDevicePrimaryCtxRetain\0",
                "cuDevicePrimaryCtxRetain",
            )?;
            let cu_device_primary_ctx_release = lib
                .get::<FnCuDevicePrimaryCtxRelease>(b"cuDevicePrimaryCtxRelease\0")
                .ok()
                .map(|s| *s);
            let cu_device_get =
                *load_sym::<FnCuDeviceGet>(&lib, b"cuDeviceGet\0", "cuDeviceGet")?;
            let cu_device_get_pci_bus_id = *load_sym::<FnCuDeviceGetPciBusId>(
                &lib,
                b"cuDeviceGetPCIBusId\0",
                "cuDeviceGetPCIBusId",
            )?;
            let cu_mem_alloc_v2 =
                *load_sym::<FnCuMemAllocV2>(&lib, b"cuMemAlloc_v2\0", "cuMemAlloc_v2")?;
            let cu_mem_free_v2 =
                *load_sym::<FnCuMemFreeV2>(&lib, b"cuMemFree_v2\0", "cuMemFree_v2")?;
            let cu_mem_host_alloc = lib
                .get::<FnCuMemHostAlloc>(b"cuMemHostAlloc\0")
                .ok()
                .map(|s| *s);
            let cu_mem_free_host = lib
                .get::<FnCuMemFreeHost>(b"cuMemFreeHost\0")
                .ok()
                .map(|s| *s);
            let cu_memcpy_htod_async_v2 = *load_sym::<FnCuMemcpyHtoDAsyncV2>(
                &lib,
                b"cuMemcpyHtoDAsync_v2\0",
                "cuMemcpyHtoDAsync_v2",
            )?;
            let cu_memcpy_dtoh_async_v2 = *load_sym::<FnCuMemcpyDtoHAsyncV2>(
                &lib,
                b"cuMemcpyDtoHAsync_v2\0",
                "cuMemcpyDtoHAsync_v2",
            )?;
            let cu_stream_synchronize = *load_sym::<FnCuStreamSynchronize>(
                &lib,
                b"cuStreamSynchronize\0",
                "cuStreamSynchronize",
            )?;
            let cu_pointer_get_attribute = *load_sym::<FnCuPointerGetAttribute>(
                &lib,
                b"cuPointerGetAttribute\0",
                "cuPointerGetAttribute",
            )?;
            let cu_mem_get_handle_for_address_range = lib
                .get::<FnCuMemGetHandleForAddressRange>(b"cuMemGetHandleForAddressRange\0")
                .ok()
                .map(|s| *s);

            let lib_arc = Arc::new(lib);
            Ok(Self {
                retained_primary: Arc::new(RetainedPrimaryContexts {
                    _lib: Arc::clone(&lib_arc),
                    release: cu_device_primary_ctx_release,
                    devices: std::sync::Mutex::new(Vec::new()),
                }),
                _lib: lib_arc,
                cu_init,
                cu_ctx_get_current,
                cu_ctx_set_current,
                cu_device_primary_ctx_retain,
                cu_device_primary_ctx_release,
                cu_device_get,
                cu_device_get_pci_bus_id,
                cu_mem_alloc_v2,
                cu_mem_free_v2,
                cu_mem_host_alloc,
                cu_mem_free_host,
                cu_memcpy_htod_async_v2,
                cu_memcpy_dtoh_async_v2,
                cu_stream_synchronize,
                cu_pointer_get_attribute,
                cu_mem_get_handle_for_address_range,
            })
        }
    }

    /// Initialize the CUDA driver (`cuInit(0)`).
    pub fn init(&self) -> Result<(), CudaError> {
        let rc = unsafe { (self.cu_init)(0) };
        check_cu("cuInit", rc)
    }

    /// Return the current CUDA context on the calling thread, or `None`.
    pub fn ctx_get_current(&self) -> Result<Option<CuContext>, CudaError> {
        let mut ctx: CuContext = std::ptr::null_mut();
        let rc = unsafe { (self.cu_ctx_get_current)(&mut ctx) };
        check_cu("cuCtxGetCurrent", rc)?;
        if ctx.is_null() {
            Ok(None)
        } else {
            Ok(Some(ctx))
        }
    }

    /// Retain the primary context for `device`.
    pub fn device_primary_ctx_retain(&self, device: CuDevice) -> Result<CuContext, CudaError> {
        let mut ctx: CuContext = std::ptr::null_mut();
        let rc = unsafe { (self.cu_device_primary_ctx_retain)(&mut ctx, device) };
        check_cu("cuDevicePrimaryCtxRetain", rc)?;
        Ok(ctx)
    }

    /// Ensure the calling thread has a current CUDA context, retaining and
    /// activating the primary context for `device_ordinal` if none is bound.
    pub fn ensure_current_context(&self, device_ordinal: c_int) -> Result<CuContext, CudaError> {
        if let Some(ctx) = self.ctx_get_current()? {
            return Ok(ctx);
        }
        let set_fn = self.cu_ctx_set_current.ok_or_else(|| {
            CudaError::MissingSymbol("cuCtxSetCurrent", "symbol not loaded".into())
        })?;
        let dev = self.device_get(device_ordinal)?;
        let ctx = self.device_primary_ctx_retain(dev)?;
        let rc = unsafe { set_fn(ctx) };
        if let Err(err) = check_cu("cuCtxSetCurrent", rc) {
            if let Some(release_fn) = self.cu_device_primary_ctx_release {
                unsafe {
                    let _ = release_fn(dev);
                }
            }
            return Err(err);
        }
        self.retained_primary.record(dev);
        Ok(ctx)
    }

    /// Get the `CuDevice` handle for `ordinal`.
    pub fn device_get(&self, ordinal: c_int) -> Result<CuDevice, CudaError> {
        let mut dev: CuDevice = 0;
        let rc = unsafe { (self.cu_device_get)(&mut dev, ordinal) };
        check_cu("cuDeviceGet", rc)?;
        Ok(dev)
    }

    /// Query the PCI bus ID string (e.g., `"0000:01:00.0"`) for `device`.
    pub fn device_pci_bus_id(&self, device: CuDevice) -> Result<String, CudaError> {
        let mut buf = [0u8; 64];
        let rc = unsafe {
            (self.cu_device_get_pci_bus_id)(
                buf.as_mut_ptr() as *mut c_char,
                buf.len() as c_int,
                device,
            )
        };
        check_cu("cuDeviceGetPCIBusId", rc)?;
        let cstr = CStr::from_bytes_until_nul(&buf)
            .map_err(|_| CudaError::InvalidArgument("unterminated PCI bus id".into()))?;
        Ok(cstr.to_string_lossy().into_owned())
    }

    /// Allocate `len` bytes of GPU device memory (`cuMemAlloc_v2`).
    pub fn mem_alloc(&self, len: usize) -> Result<CuDevicePtr, CudaError> {
        if len == 0 {
            return Err(CudaError::InvalidArgument(
                "allocation size must be > 0".into(),
            ));
        }
        let mut dptr: CuDevicePtr = 0;
        let rc = unsafe { (self.cu_mem_alloc_v2)(&mut dptr, len) };
        check_cu("cuMemAlloc_v2", rc)?;
        Ok(dptr)
    }

    /// Free GPU device memory allocated with `mem_alloc` (`cuMemFree_v2`).
    ///
    /// # Safety
    /// `dptr` must have been allocated by `cuMemAlloc_v2` and must not be used
    /// after this call returns.
    pub unsafe fn mem_free(&self, dptr: CuDevicePtr) -> Result<(), CudaError> {
        if dptr == 0 {
            return Ok(());
        }
        let rc = (self.cu_mem_free_v2)(dptr);
        check_cu("cuMemFree_v2", rc)
    }

    /// Return `true` if both `cuMemHostAlloc` and `cuMemFreeHost` were resolved.
    pub fn has_host_alloc(&self) -> bool {
        self.cu_mem_host_alloc.is_some() && self.cu_mem_free_host.is_some()
    }

    /// Allocate `len` bytes of page-locked (pinned) host memory (`cuMemHostAlloc`).
    pub fn mem_host_alloc(&self, len: usize) -> Result<*mut u8, CudaError> {
        if len == 0 {
            return Err(CudaError::InvalidArgument(
                "allocation size must be > 0".into(),
            ));
        }
        validate_stage_len(len)?;
        let alloc_fn = self.cu_mem_host_alloc.ok_or_else(|| {
            CudaError::MissingSymbol("cuMemHostAlloc", "symbol not loaded".into())
        })?;
        let mut ptr: *mut c_void = std::ptr::null_mut();
        let rc = unsafe { alloc_fn(&mut ptr, len, 0) };
        check_cu("cuMemHostAlloc", rc)?;
        if ptr.is_null() {
            return Err(CudaError::InvalidArgument(
                "cuMemHostAlloc returned null pointer".into(),
            ));
        }
        Ok(ptr as *mut u8)
    }

    /// Free page-locked host memory allocated with `mem_host_alloc` (`cuMemFreeHost`).
    ///
    /// # Safety
    /// `ptr` must have been allocated by `cuMemHostAlloc` and must not be used
    /// after this call returns.
    pub unsafe fn mem_free_host(&self, ptr: *mut u8) -> Result<(), CudaError> {
        if ptr.is_null() {
            return Ok(());
        }
        let free_fn = self.cu_mem_free_host.ok_or_else(|| {
            CudaError::MissingSymbol("cuMemFreeHost", "symbol not loaded".into())
        })?;
        let rc = free_fn(ptr as *mut c_void);
        check_cu("cuMemFreeHost", rc)
    }

    /// Asynchronously copy `src` from host RAM to GPU device memory `dst_dev`.
    ///
    /// # Safety
    /// `dst_dev` must reference at least `src.len()` valid GPU bytes for the
    /// duration of the stream operation.
    pub unsafe fn memcpy_htod_async(
        &self,
        dst_dev: CuDevicePtr,
        src: &[u8],
        cuda_stream: u64,
    ) -> Result<(), CudaError> {
        if src.is_empty() {
            return Ok(());
        }
        let rc = (self.cu_memcpy_htod_async_v2)(
            dst_dev,
            src.as_ptr() as *const c_void,
            src.len(),
            cuda_stream as CuStream,
        );
        check_cu("cuMemcpyHtoDAsync_v2", rc)
    }

    /// Asynchronously copy `dst.len()` bytes from GPU device memory `src_dev`
    /// into host buffer `dst`.
    ///
    /// # Safety
    /// `src_dev` must reference at least `dst.len()` valid GPU bytes for the
    /// duration of the stream operation.
    pub unsafe fn memcpy_dtoh_async(
        &self,
        dst: &mut [u8],
        src_dev: CuDevicePtr,
        cuda_stream: u64,
    ) -> Result<(), CudaError> {
        if dst.is_empty() {
            return Ok(());
        }
        let rc = (self.cu_memcpy_dtoh_async_v2)(
            dst.as_mut_ptr() as *mut c_void,
            src_dev,
            dst.len(),
            cuda_stream as CuStream,
        );
        check_cu("cuMemcpyDtoHAsync_v2", rc)
    }

    /// Synchronize a CUDA stream (`0` for the default stream).
    pub fn stream_synchronize(&self, cuda_stream: u64) -> Result<(), CudaError> {
        let rc = unsafe { (self.cu_stream_synchronize)(cuda_stream as CuStream) };
        check_cu("cuStreamSynchronize", rc)
    }

    /// Verify that `ptr` refers to CUDA device memory via `cuPointerGetAttribute`.
    pub fn pointer_memory_type(&self, ptr: CuDevicePtr) -> Result<c_uint, CudaError> {
        let mut mem_type: c_uint = 0;
        let rc = unsafe {
            (self.cu_pointer_get_attribute)(
                (&mut mem_type as *mut c_uint) as *mut c_void,
                CU_POINTER_ATTRIBUTE_MEMORY_TYPE,
                ptr,
            )
        };
        check_cu("cuPointerGetAttribute", rc)?;
        Ok(mem_type)
    }

    /// Validate that `ptr` is backed by device memory.
    pub fn ensure_device_pointer(&self, ptr: CuDevicePtr) -> Result<(), CudaError> {
        let mem_type = self.pointer_memory_type(ptr)?;
        if mem_type != CU_MEMORYTYPE_DEVICE {
            return Err(CudaError::NotDeviceMemory(ptr, mem_type));
        }
        Ok(())
    }

    /// Return `true` if `cuMemGetHandleForAddressRange` was resolved.
    pub fn has_dmabuf_export(&self) -> bool {
        self.cu_mem_get_handle_for_address_range.is_some()
    }

    /// Export a Linux dma-buf fd covering `[dptr, dptr + size)` using
    /// `cuMemGetHandleForAddressRange(CU_MEM_RANGE_HANDLE_TYPE_DMA_BUF_FD)`.
    pub fn export_dmabuf_fd(&self, dptr: CuDevicePtr, size: usize) -> Result<RawFd, CudaError> {
        let export_fn = self
            .cu_mem_get_handle_for_address_range
            .ok_or(CudaError::DmabufNotSupported)?;
        let mut fd: RawFd = -1;
        let rc = unsafe {
            export_fn(
                (&mut fd as *mut RawFd) as *mut c_void,
                dptr,
                size,
                CU_MEM_RANGE_HANDLE_TYPE_DMA_BUF_FD,
                0,
            )
        };
        check_cu("cuMemGetHandleForAddressRange", rc)?;
        if fd < 0 {
            return Err(CudaError::InvalidDmabufFd(fd));
        }
        Ok(fd)
    }
}

/// RAII wrapper around a `cuMemAlloc_v2` / `cuMemFree_v2` device buffer.
pub struct GpuDeviceBuffer {
    driver: CudaDriver,
    ptr: CuDevicePtr,
    len: usize,
}

impl GpuDeviceBuffer {
    /// Allocate a new GPU device buffer of `len` bytes.
    pub fn alloc(driver: CudaDriver, len: usize) -> Result<Self, CudaError> {
        let ptr = driver.mem_alloc(len)?;
        Ok(Self { driver, ptr, len })
    }

    /// Return the raw CUDA device pointer.
    pub fn as_ptr(&self) -> CuDevicePtr {
        self.ptr
    }

    /// Return the buffer length in bytes.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Return whether the buffer length is zero.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Copy `src` from host RAM to the start of this GPU buffer and synchronize.
    pub fn copy_from_host(&self, src: &[u8], cuda_stream: u64) -> Result<(), CudaError> {
        if src.len() > self.len {
            return Err(CudaError::InvalidArgument(format!(
                "host slice len {} exceeds GPU buffer len {}",
                src.len(),
                self.len
            )));
        }
        unsafe { self.driver.memcpy_htod_async(self.ptr, src, cuda_stream)? };
        self.driver.stream_synchronize(cuda_stream)
    }

    /// Copy `dst.len()` bytes from the start of this GPU buffer to host RAM and synchronize.
    pub fn copy_to_host(&self, dst: &mut [u8], cuda_stream: u64) -> Result<(), CudaError> {
        if dst.len() > self.len {
            return Err(CudaError::InvalidArgument(format!(
                "host slice len {} exceeds GPU buffer len {}",
                dst.len(),
                self.len
            )));
        }
        unsafe { self.driver.memcpy_dtoh_async(dst, self.ptr, cuda_stream)? };
        self.driver.stream_synchronize(cuda_stream)
    }
}

impl Drop for GpuDeviceBuffer {
    fn drop(&mut self) {
        if self.ptr != 0 {
            let _ = unsafe { self.driver.mem_free(self.ptr) };
            self.ptr = 0;
        }
    }
}

enum PinnedBacking {
    Empty,
    Pinned {
        driver: CudaDriver,
        ptr: *mut u8,
        cap: usize,
    },
    Heap(Vec<u8>),
}

impl Drop for PinnedBacking {
    fn drop(&mut self) {
        if let PinnedBacking::Pinned { driver, ptr, .. } = self {
            if !ptr.is_null() {
                let _ = unsafe { driver.mem_free_host(*ptr) };
                *ptr = std::ptr::null_mut();
            }
        }
    }
}

/// RAII host staging buffer backed by CUDA pinned memory (`cuMemHostAlloc` /
/// `cuMemFreeHost`) when available, with a bounded `Vec<u8>` fallback.
pub struct PinnedHostBuffer {
    backing: PinnedBacking,
    len: usize,
}

// SAFETY: Exclusive ownership guarantees no unsynchronized aliasing, and
// `CudaDriver` is `Send + Sync`.
unsafe impl Send for PinnedHostBuffer {}

impl Default for PinnedHostBuffer {
    fn default() -> Self {
        Self::new()
    }
}

impl PinnedHostBuffer {
    /// Create an empty staging buffer without allocating.
    pub fn new() -> Self {
        Self {
            backing: PinnedBacking::Empty,
            len: 0,
        }
    }

    /// Return `true` if the backing allocation is CUDA page-locked memory.
    pub fn is_pinned(&self) -> bool {
        matches!(self.backing, PinnedBacking::Pinned { .. })
    }

    /// Return the logical length in bytes.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Return `true` if the logical length is zero.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Return the allocated backing capacity in bytes.
    pub fn capacity(&self) -> usize {
        match &self.backing {
            PinnedBacking::Empty => 0,
            PinnedBacking::Pinned { cap, .. } => *cap,
            PinnedBacking::Heap(v) => v.capacity(),
        }
    }

    /// Return the active logical range as an immutable byte slice.
    pub fn as_slice(&self) -> &[u8] {
        if self.len == 0 {
            return &[];
        }
        match &self.backing {
            PinnedBacking::Empty => &[],
            PinnedBacking::Pinned { ptr, cap, .. } => {
                assert!(self.len <= *cap);
                // SAFETY: `ensure_len_with_driver` zero-initializes newly allocated
                // pinned bytes and keeps `self.len <= cap`.
                unsafe { std::slice::from_raw_parts(*ptr, self.len) }
            }
            PinnedBacking::Heap(v) => &v[..self.len],
        }
    }

    /// Return the active logical range as a mutable byte slice.
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        if self.len == 0 {
            return &mut [];
        }
        match &mut self.backing {
            PinnedBacking::Empty => &mut [],
            PinnedBacking::Pinned { ptr, cap, .. } => {
                assert!(self.len <= *cap);
                // SAFETY: `ensure_len_with_driver` zero-initializes newly allocated
                // pinned bytes and keeps `self.len <= cap`.
                unsafe { std::slice::from_raw_parts_mut(*ptr, self.len) }
            }
            PinnedBacking::Heap(v) => &mut v[..self.len],
        }
    }

    /// Ensure the buffer holds at least `len` bytes, allocating CUDA pinned
    /// host memory via `cuMemHostAlloc` when supported and falling back cleanly
    /// to `Vec<u8>` if unavailable.
    ///
    /// Fails immediately with [`CudaError::StagingTooLarge`] without allocating
    /// if `len > MAX_GPU_STAGE_BYTES`.
    pub fn ensure_len(&mut self, cuda: &CudaDriver, len: usize) -> Result<(), CudaError> {
        self.ensure_len_with_driver(Some(cuda), len)
    }

    /// Variant of [`Self::ensure_len`] accepting an optional [`CudaDriver`].
    ///
    /// Validates `len <= MAX_GPU_STAGE_BYTES` before any allocation.
    pub fn ensure_len_with_driver(
        &mut self,
        cuda: Option<&CudaDriver>,
        len: usize,
    ) -> Result<(), CudaError> {
        validate_stage_len(len)?;
        if len == 0 {
            self.len = 0;
            return Ok(());
        }
        match &mut self.backing {
            PinnedBacking::Pinned { cap, .. } if *cap >= len => {
                self.len = len;
                return Ok(());
            }
            PinnedBacking::Heap(v) if v.len() >= len => {
                self.len = len;
                return Ok(());
            }
            _ => {}
        }

        if let Some(driver) = cuda {
            if driver.has_host_alloc() {
                if let Ok(ptr) = driver.mem_host_alloc(len) {
                    // SAFETY: `ptr` is valid for `len` writable bytes from `cuMemHostAlloc`.
                    unsafe { std::ptr::write_bytes(ptr, 0, len) };
                    self.backing = PinnedBacking::Pinned {
                        driver: driver.clone(),
                        ptr,
                        cap: len,
                    };
                    self.len = len;
                    return Ok(());
                }
            }
        }

        match &mut self.backing {
            PinnedBacking::Heap(v) => {
                v.resize(len, 0);
            }
            _ => {
                self.backing = PinnedBacking::Heap(vec![0u8; len]);
            }
        }
        self.len = len;
        Ok(())
    }
}

unsafe fn load_sym<'a, T>(
    lib: &'a Library,
    sym: &[u8],
    name: &'static str,
) -> Result<libloading::Symbol<'a, T>, CudaError> {
    lib.get::<T>(sym)
        .map_err(|e| CudaError::MissingSymbol(name, e.to_string()))
}

fn check_cu(op: &'static str, rc: CuResult) -> Result<(), CudaError> {
    if rc == CUDA_SUCCESS {
        Ok(())
    } else {
        Err(CudaError::Driver { op, code: rc })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn staging_allocation_rejects_oversized_and_overflow_without_allocating() {
        let mut buf = PinnedHostBuffer::new();
        assert!(buf.is_empty());
        assert_eq!(buf.capacity(), 0);

        let err_max = buf
            .ensure_len_with_driver(None, usize::MAX)
            .expect_err("usize::MAX must fail immediately");
        assert!(matches!(
            err_max,
            CudaError::StagingTooLarge {
                requested: usize::MAX,
                max: MAX_GPU_STAGE_BYTES
            }
        ));
        assert!(buf.is_empty());
        assert_eq!(buf.capacity(), 0);

        let over = MAX_GPU_STAGE_BYTES + 1;
        let err_over = buf
            .ensure_len_with_driver(None, over)
            .expect_err("MAX_GPU_STAGE_BYTES + 1 must fail immediately");
        assert!(matches!(
            err_over,
            CudaError::StagingTooLarge {
                requested,
                max: MAX_GPU_STAGE_BYTES
            } if requested == over
        ));
        assert!(buf.is_empty());
        assert_eq!(buf.capacity(), 0);

        // Reasonable allocation still works and bounds check protects existing buffer.
        buf.ensure_len_with_driver(None, 64).unwrap();
        assert_eq!(buf.len(), 64);
        assert!(buf.ensure_len_with_driver(None, over).is_err());
        assert_eq!(buf.len(), 64);
    }
}
