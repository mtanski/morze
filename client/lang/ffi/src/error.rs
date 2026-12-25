//! Error codes, thread-local error reporting, panic guards, and C ABI argument validation.

use std::cell::RefCell;
use std::ffi::{CStr, CString};
use std::os::raw::c_char;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::ptr;

use morze_client_core::{error_kind_from_status, ErrorKind};
use morze_cnode_client::CnodeClientError;
use morze_fs_client::FsClientError;
use morze_gpu_rdma::GpuRdmaError;
use morze_snode_client::{SnodeClientError, CODE_OFFSET_MISMATCH, CODE_SEALED};
use shinkansen::rpc::dispatch::CODE_NOT_FOUND;

pub const MORZE_OK: i32 = 0;
pub const MORZE_ERR_INVALID_ARG: i32 = 1;
pub const MORZE_ERR_NOT_FOUND: i32 = 2;
pub const MORZE_ERR_ALREADY_EXISTS: i32 = 3;
pub const MORZE_ERR_SEALED: i32 = 4;
pub const MORZE_ERR_OFFSET_MISMATCH: i32 = 5;
pub const MORZE_ERR_TIMEOUT: i32 = 6;
pub const MORZE_ERR_IO: i32 = 7;
pub const MORZE_ERR_INTERNAL: i32 = 8;

/// Maximum buffer length permitted across the C ABI (64 MiB, matching `MAX_GPU_STAGE_BYTES`).
pub const MAX_FFI_BUF_BYTES: usize = morze_gpu_rdma::MAX_GPU_STAGE_BYTES;

pub(crate) type FfiResult<T> = Result<T, (i32, String)>;

thread_local! {
    static LAST_ERROR: RefCell<CString> = RefCell::new(CString::new("").expect("empty cstring"));
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MorzeBytes {
    pub ptr: *mut u8,
    pub len: usize,
    pub cap: usize,
}

impl MorzeBytes {
    pub(crate) fn from_vec(mut v: Vec<u8>) -> Self {
        let cap = v.capacity();
        if cap == 0 {
            return Self {
                ptr: ptr::null_mut(),
                len: 0,
                cap: 0,
            };
        }
        let len = v.len();
        let ptr = v.as_mut_ptr();
        std::mem::forget(v);
        Self { ptr, len, cap }
    }
}

pub(crate) fn clear_error() {
    LAST_ERROR.with(|cell| {
        if !cell.borrow().as_bytes().is_empty() {
            *cell.borrow_mut() = CString::new("").expect("empty cstring");
        }
    });
}

pub(crate) fn set_error(msg: impl AsRef<str>) {
    let s = msg.as_ref();
    let cstr = CString::new(s).unwrap_or_else(|_| {
        let sanitized = s.replace('\0', " ");
        CString::new(sanitized).expect("sanitized cstring")
    });
    LAST_ERROR.with(|cell| {
        *cell.borrow_mut() = cstr;
    });
}

fn panic_message(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        format!("panic: {s}")
    } else if let Some(s) = payload.downcast_ref::<String>() {
        format!("panic: {s}")
    } else {
        "panic: unknown error".to_string()
    }
}

pub(crate) fn run_i32<F: FnOnce() -> FfiResult<()>>(f: F) -> i32 {
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(Ok(())) => {
            clear_error();
            MORZE_OK
        }
        Ok(Err((code, msg))) => {
            set_error(msg);
            code
        }
        Err(payload) => {
            set_error(panic_message(payload));
            MORZE_ERR_INTERNAL
        }
    }
}

pub(crate) fn run_ptr<T, F: FnOnce() -> Result<*mut T, String>>(f: F) -> *mut T {
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(Ok(p)) => {
            clear_error();
            p
        }
        Ok(Err(msg)) => {
            set_error(msg);
            ptr::null_mut()
        }
        Err(payload) => {
            set_error(panic_message(payload));
            ptr::null_mut()
        }
    }
}

pub(crate) fn run_void<F: FnOnce()>(f: F) {
    if let Err(payload) = catch_unwind(AssertUnwindSafe(f)) {
        set_error(panic_message(payload));
    }
}

pub(crate) fn run_val<T, F: FnOnce() -> T>(default: T, f: F) -> T {
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(v) => v,
        Err(payload) => {
            set_error(panic_message(payload));
            default
        }
    }
}

pub(crate) fn cstr_arg<'a>(p: *const c_char, name: &str) -> FfiResult<&'a str> {
    if p.is_null() {
        return Err((MORZE_ERR_INVALID_ARG, format!("{name} is null")));
    }
    let cs = unsafe { CStr::from_ptr(p) };
    cs.to_str()
        .map_err(|e| (MORZE_ERR_INVALID_ARG, format!("{name} is not valid UTF-8: {e}")))
}

pub(crate) fn opt_cstr_arg<'a>(p: *const c_char, name: &str) -> FfiResult<Option<&'a str>> {
    if p.is_null() {
        return Ok(None);
    }
    let s = cstr_arg(p, name)?;
    if s.is_empty() {
        Ok(None)
    } else {
        Ok(Some(s))
    }
}

pub(crate) fn validate_buf_len(len: usize, name: &str) -> FfiResult<()> {
    if len > MAX_FFI_BUF_BYTES {
        return Err((
            MORZE_ERR_INVALID_ARG,
            format!("{name} length {len} exceeds MAX_FFI_BUF_BYTES ({MAX_FFI_BUF_BYTES})"),
        ));
    }
    Ok(())
}

pub(crate) fn slice_arg<'a>(data: *const u8, len: usize, name: &str) -> FfiResult<&'a [u8]> {
    validate_buf_len(len, name)?;
    if len == 0 {
        return Ok(&[]);
    }
    if data.is_null() {
        return Err((
            MORZE_ERR_INVALID_ARG,
            format!("{name} is null with non-zero len={len}"),
        ));
    }
    Ok(unsafe { std::slice::from_raw_parts(data, len) })
}

pub(crate) fn validate_mut_buf(dst: *mut u8, len: usize, name: &str) -> FfiResult<()> {
    validate_buf_len(len, name)?;
    if len > 0 && dst.is_null() {
        return Err((
            MORZE_ERR_INVALID_ARG,
            format!("{name} is null with non-zero len={len}"),
        ));
    }
    Ok(())
}

pub(crate) fn validate_gpu_len(_len: usize, _name: &str) -> FfiResult<()> {
    Ok(())
}

pub(crate) fn validate_gpu_ptr<T>(ptr: *const T, len: usize, name: &str) -> FfiResult<u64> {
    validate_gpu_len(len, name)?;
    if len > 0 && ptr.is_null() {
        return Err((
            MORZE_ERR_INVALID_ARG,
            format!("{name} is null with non-zero len={len}"),
        ));
    }
    let addr = ptr as u64;
    if addr.checked_add(len as u64).is_none() {
        return Err((
            MORZE_ERR_INVALID_ARG,
            format!("{name} ({addr:#x}) + len ({len}) overflows u64"),
        ));
    }
    Ok(addr)
}

pub(crate) fn mut_ref<'a, T>(p: *mut T, name: &str) -> FfiResult<&'a mut T> {
    if p.is_null() {
        return Err((MORZE_ERR_INVALID_ARG, format!("{name} is null")));
    }
    Ok(unsafe { &mut *p })
}

pub(crate) fn const_ref<'a, T>(p: *const T, name: &str) -> FfiResult<&'a T> {
    if p.is_null() {
        return Err((MORZE_ERR_INVALID_ARG, format!("{name} is null")));
    }
    Ok(unsafe { &*p })
}

pub(crate) fn error_kind_to_code(kind: ErrorKind) -> i32 {
    match kind {
        ErrorKind::InvalidArg => MORZE_ERR_INVALID_ARG,
        ErrorKind::NotFound => MORZE_ERR_NOT_FOUND,
        ErrorKind::AlreadyExists => MORZE_ERR_ALREADY_EXISTS,
        ErrorKind::Sealed => MORZE_ERR_SEALED,
        ErrorKind::OffsetMismatch => MORZE_ERR_OFFSET_MISMATCH,
        ErrorKind::Timeout => MORZE_ERR_TIMEOUT,
        ErrorKind::Io => MORZE_ERR_IO,
        ErrorKind::Internal => MORZE_ERR_INTERNAL,
    }
}

pub(crate) fn map_snode_err(err: &SnodeClientError) -> i32 {
    match err {
        SnodeClientError::Timeout(_) => error_kind_to_code(ErrorKind::Timeout),
        SnodeClientError::Rpc { code, message } => {
            if *code == CODE_SEALED {
                error_kind_to_code(ErrorKind::Sealed)
            } else if *code == CODE_OFFSET_MISMATCH {
                error_kind_to_code(ErrorKind::OffsetMismatch)
            } else if let Some(kind) = error_kind_from_status(*code) {
                error_kind_to_code(kind)
            } else if message.to_ascii_lowercase().contains("already exists") {
                error_kind_to_code(ErrorKind::AlreadyExists)
            } else {
                error_kind_to_code(ErrorKind::Io)
            }
        }
        SnodeClientError::AllReplicasFailed {
            last_status_code,
            last_error,
            ..
        }
        | SnodeClientError::QuorumNotReached {
            acked: 0,
            last_status_code,
            last_error,
            ..
        } => {
            if let Some(code) = *last_status_code {
                if code == CODE_SEALED {
                    return error_kind_to_code(ErrorKind::Sealed);
                } else if code == CODE_OFFSET_MISMATCH {
                    return error_kind_to_code(ErrorKind::OffsetMismatch);
                } else if let Some(kind) = error_kind_from_status(code) {
                    return error_kind_to_code(kind);
                }
            }
            if last_error.to_ascii_lowercase().contains("timed out") {
                error_kind_to_code(ErrorKind::Timeout)
            } else {
                error_kind_to_code(ErrorKind::Io)
            }
        }
        SnodeClientError::Cnode(ce) => map_cnode_err(ce),
        SnodeClientError::Bind { .. }
        | SnodeClientError::Submit(_)
        | SnodeClientError::Handshake(_)
        | SnodeClientError::RdmaFallbackRequired(_)
        | SnodeClientError::QuorumNotReached { .. } => error_kind_to_code(ErrorKind::Io),
        SnodeClientError::InvalidAddr { .. }
        | SnodeClientError::UnsupportedProtection(_) => error_kind_to_code(ErrorKind::InvalidArg),
        SnodeClientError::TooManyPeers(_) => error_kind_to_code(ErrorKind::Io),
        SnodeClientError::Placement(_)
        | SnodeClientError::Ec(_)
        | SnodeClientError::UnexpectedReply(_)
        | SnodeClientError::MalformedResponse(_) => error_kind_to_code(ErrorKind::Internal),
    }
}

pub(crate) fn map_cnode_err(err: &CnodeClientError) -> i32 {
    match err {
        CnodeClientError::Timeout(_) => MORZE_ERR_TIMEOUT,
        CnodeClientError::InvalidAddr { .. } => MORZE_ERR_INVALID_ARG,
        CnodeClientError::Bind { .. }
        | CnodeClientError::Submit(_)
        | CnodeClientError::Handshake(_)
        | CnodeClientError::Rpc { .. }
        | CnodeClientError::NotLeader { .. } => MORZE_ERR_IO,
        _ => MORZE_ERR_INTERNAL,
    }
}

pub(crate) fn map_fs_err(err: &FsClientError) -> i32 {
    match err {
        FsClientError::InvalidPath(_) | FsClientError::InvalidAddr { .. } => MORZE_ERR_INVALID_ARG,
        FsClientError::NotFound(_) => MORZE_ERR_NOT_FOUND,
        FsClientError::Timeout(_) => MORZE_ERR_TIMEOUT,
        FsClientError::Io(_) | FsClientError::Submit(_) | FsClientError::Handshake(_) => {
            MORZE_ERR_IO
        }
        FsClientError::Snode(se) => map_snode_err(se),
        FsClientError::Cnode(ce) => map_cnode_err(ce),
        FsClientError::Rpc { code, message } => {
            if *code == lfsnode::wire::CODE_FILE_SEALED || *code == CODE_SEALED {
                error_kind_to_code(ErrorKind::Sealed)
            } else if *code == CODE_OFFSET_MISMATCH {
                error_kind_to_code(ErrorKind::OffsetMismatch)
            } else if *code == lfsnode::wire::CODE_NOT_FOUND || *code == CODE_NOT_FOUND {
                error_kind_to_code(ErrorKind::NotFound)
            } else if *code == lfsnode::wire::CODE_ALREADY_EXISTS {
                error_kind_to_code(ErrorKind::AlreadyExists)
            } else if *code == lfsnode::wire::CODE_INVALID_ARG {
                error_kind_to_code(ErrorKind::InvalidArg)
            } else {
                let lower = message.to_ascii_lowercase();
                if lower.contains("sealed") {
                    error_kind_to_code(ErrorKind::Sealed)
                } else if lower.contains("offset mismatch") {
                    error_kind_to_code(ErrorKind::OffsetMismatch)
                } else if lower.contains("not found") {
                    error_kind_to_code(ErrorKind::NotFound)
                } else if lower.contains("already exists") {
                    error_kind_to_code(ErrorKind::AlreadyExists)
                } else {
                    error_kind_to_code(ErrorKind::Io)
                }
            }
        }
        FsClientError::Fs(msg) => {
            let lower = msg.to_ascii_lowercase();
            if lower.contains("sealed") {
                MORZE_ERR_SEALED
            } else if lower.contains("not found") {
                MORZE_ERR_NOT_FOUND
            } else if lower.contains("already exists") {
                MORZE_ERR_ALREADY_EXISTS
            } else {
                MORZE_ERR_INTERNAL
            }
        }
        FsClientError::NoNodes
        | FsClientError::CrossShardRename
        | FsClientError::UnexpectedReply(_)
        | FsClientError::Protocol(_)
        | FsClientError::Json(_) => MORZE_ERR_INTERNAL,
    }
}

pub(crate) fn map_gpu_err(err: &GpuRdmaError) -> i32 {
    match err {
        GpuRdmaError::InvalidArgument(_) | GpuRdmaError::BufferTooSmall { .. } => {
            MORZE_ERR_INVALID_ARG
        }
        GpuRdmaError::Snode(se) => map_snode_err(se),
        GpuRdmaError::Fs(fe) => map_fs_err(fe),
        GpuRdmaError::Cuda(_)
        | GpuRdmaError::Rdma(_)
        | GpuRdmaError::UnsupportedDirectRdma(_)
        | GpuRdmaError::PoolCapacityExceeded { .. }
        | GpuRdmaError::MrInUse { .. } => MORZE_ERR_IO,
    }
}

pub(crate) fn fs_err(err: FsClientError) -> (i32, String) {
    (map_fs_err(&err), err.to_string())
}

pub(crate) fn snode_err(err: SnodeClientError) -> (i32, String) {
    (map_snode_err(&err), err.to_string())
}

pub(crate) fn gpu_err(err: GpuRdmaError) -> (i32, String) {
    (map_gpu_err(&err), err.to_string())
}

/// Free a [`MorzeBytes`] buffer previously returned by this library.
/// Passing a zeroed/null buffer or invalid `(len > cap)` is a safe no-op.
#[no_mangle]
pub extern "C" fn morze_bytes_free(buf: MorzeBytes) {
    run_void(|| {
        if !buf.ptr.is_null() && buf.cap > 0 && buf.len <= buf.cap && buf.cap <= isize::MAX as usize
        {
            unsafe {
                drop(Vec::from_raw_parts(buf.ptr, buf.len, buf.cap));
            }
        }
    });
}

/// Return a thread-local, null-terminated UTF-8 pointer describing the most
/// recent error on the calling thread. Must not be freed by the caller.
#[no_mangle]
pub extern "C" fn morze_last_error() -> *const c_char {
    LAST_ERROR
        .try_with(|cell| cell.borrow().as_ptr())
        .unwrap_or(b"\0".as_ptr() as *const c_char)
}
