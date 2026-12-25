//! Native PyO3 extension module (`morze._native`) for the Morze Python client.

mod gpu;

use std::panic::{catch_unwind, AssertUnwindSafe};

use pyo3::buffer::PyBuffer;
use pyo3::create_exception;
use pyo3::exceptions::PyException;
use pyo3::prelude::*;
use pyo3::types::{PyByteArray, PyBytes, PyDict, PyList};

use cnode::wire::Anchor;
use lfsnode::model::InodeKind;
use morze_client_core::{error_kind_from_status, ErrorKind};
use morze_cnode_client::CnodeClientError;
use morze_fs_client::{FsClient, FsClientError};
use morze_gpu_rdma::MAX_GPU_STAGE_BYTES;
use morze_snode_client::{RdmaClientConfig, SnodeClientError, CODE_OFFSET_MISMATCH, CODE_SEALED};
use shinkansen::rpc::dispatch::CODE_NOT_FOUND;

use gpu::{NativeGpuFsClient, NativeGpuSnodeClient};

create_exception!(_native, MorzeError, PyException);
create_exception!(_native, MorzeInvalidArgError, MorzeError);
create_exception!(_native, MorzeNotFoundError, MorzeError);
create_exception!(_native, MorzeAlreadyExistsError, MorzeError);
create_exception!(_native, MorzeSealedError, MorzeError);
create_exception!(_native, MorzeOffsetMismatchError, MorzeError);
create_exception!(_native, MorzeTimeoutError, MorzeError);
create_exception!(_native, MorzeIoError, MorzeError);
create_exception!(_native, MorzeInternalError, MorzeError);

pub(crate) fn panic_message(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        format!("panic: {s}")
    } else if let Some(s) = payload.downcast_ref::<String>() {
        format!("panic: {s}")
    } else {
        "panic: unknown error".to_string()
    }
}

pub(crate) fn validate_buf_len(len: usize, name: &str) -> PyResult<()> {
    if len > MAX_GPU_STAGE_BYTES {
        return Err(MorzeInvalidArgError::new_err(format!(
            "{name} length {len} exceeds MAX_GPU_STAGE_BYTES ({MAX_GPU_STAGE_BYTES})"
        )));
    }
    Ok(())
}

/// Temporarily move `slot`'s client off the GIL, run `f`, and always restore `slot`
/// even if `f` panics so the Python handle is never poisoned or left empty.
pub(crate) fn run_with_client<T, R, F>(
    py: Python<'_>,
    slot: &mut Option<T>,
    closed_msg: &'static str,
    f: F,
) -> PyResult<R>
where
    T: Send,
    R: Send,
    F: FnOnce(&mut T) -> PyResult<R> + Send,
{
    let mut client = slot
        .take()
        .ok_or_else(|| MorzeInvalidArgError::new_err(closed_msg))?;
    let (client, res) = py.allow_threads(move || {
        let r = match catch_unwind(AssertUnwindSafe(|| f(&mut client))) {
            Ok(out) => out,
            Err(payload) => Err(MorzeInternalError::new_err(panic_message(payload))),
        };
        (client, r)
    });
    *slot = Some(client);
    res
}

pub(crate) fn close_client_allow_threads<T: Send>(py: Python<'_>, slot: &mut Option<T>) {
    if let Some(client) = slot.take() {
        py.allow_threads(move || {
            let _ = catch_unwind(AssertUnwindSafe(move || drop(client)));
        });
    }
}

pub(crate) fn kind_from_message(msg: &str) -> ErrorKind {
    let lower = msg.to_ascii_lowercase();
    if lower.contains("not found") {
        ErrorKind::NotFound
    } else if lower.contains("already exists") {
        ErrorKind::AlreadyExists
    } else if lower.contains("sealed") {
        ErrorKind::Sealed
    } else if lower.contains("timed out") {
        ErrorKind::Timeout
    } else {
        ErrorKind::Io
    }
}

fn cnode_err_kind(err: &CnodeClientError) -> ErrorKind {
    match err {
        CnodeClientError::Timeout(_) => ErrorKind::Timeout,
        CnodeClientError::InvalidAddr { .. } => ErrorKind::InvalidArg,
        _ => ErrorKind::Io,
    }
}

fn snode_status_kind(code: u16) -> Option<ErrorKind> {
    if code == CODE_SEALED {
        Some(ErrorKind::Sealed)
    } else if code == CODE_OFFSET_MISMATCH {
        Some(ErrorKind::OffsetMismatch)
    } else {
        error_kind_from_status(code)
    }
}

pub(crate) fn snode_err_kind(err: &SnodeClientError) -> ErrorKind {
    match err {
        SnodeClientError::Timeout(_) => ErrorKind::Timeout,
        SnodeClientError::InvalidAddr { .. } | SnodeClientError::UnsupportedProtection(_) => {
            ErrorKind::InvalidArg
        }
        SnodeClientError::Rpc { code, message } => {
            snode_status_kind(*code).unwrap_or_else(|| kind_from_message(message))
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
        } => last_status_code
            .and_then(snode_status_kind)
            .unwrap_or_else(|| kind_from_message(last_error)),
        SnodeClientError::Cnode(ce) => cnode_err_kind(ce),
        _ => ErrorKind::Io,
    }
}

pub(crate) fn fs_err_kind(err: &FsClientError) -> ErrorKind {
    match err {
        FsClientError::InvalidPath(_) | FsClientError::InvalidAddr { .. } => ErrorKind::InvalidArg,
        FsClientError::NotFound(_) => ErrorKind::NotFound,
        FsClientError::Timeout(_) => ErrorKind::Timeout,
        FsClientError::Snode(se) => snode_err_kind(se),
        FsClientError::Cnode(ce) => cnode_err_kind(ce),
        FsClientError::Rpc { code, message } => {
            if *code == lfsnode::wire::CODE_FILE_SEALED || *code == CODE_SEALED {
                ErrorKind::Sealed
            } else if *code == CODE_OFFSET_MISMATCH {
                ErrorKind::OffsetMismatch
            } else if *code == lfsnode::wire::CODE_NOT_FOUND || *code == CODE_NOT_FOUND {
                ErrorKind::NotFound
            } else if *code == lfsnode::wire::CODE_ALREADY_EXISTS {
                ErrorKind::AlreadyExists
            } else if *code == lfsnode::wire::CODE_INVALID_ARG {
                ErrorKind::InvalidArg
            } else {
                kind_from_message(message)
            }
        }
        FsClientError::Fs(msg) => kind_from_message(msg),
        _ => ErrorKind::Io,
    }
}

pub(crate) fn to_py_err(kind: ErrorKind, msg: String) -> PyErr {
    match kind {
        ErrorKind::InvalidArg => MorzeInvalidArgError::new_err(msg),
        ErrorKind::NotFound => MorzeNotFoundError::new_err(msg),
        ErrorKind::AlreadyExists => MorzeAlreadyExistsError::new_err(msg),
        ErrorKind::Sealed => MorzeSealedError::new_err(msg),
        ErrorKind::OffsetMismatch => MorzeOffsetMismatchError::new_err(msg),
        ErrorKind::Timeout => MorzeTimeoutError::new_err(msg),
        ErrorKind::Io => MorzeIoError::new_err(msg),
        ErrorKind::Internal => MorzeInternalError::new_err(msg),
    }
}

pub(crate) fn fs_err_to_py(err: FsClientError) -> PyErr {
    let kind = fs_err_kind(&err);
    to_py_err(kind, err.to_string())
}

pub(crate) fn snode_err_to_py(err: SnodeClientError) -> PyErr {
    let kind = snode_err_kind(&err);
    to_py_err(kind, err.to_string())
}

/// Extract bytes from Python `bytes`, `bytearray`, or any buffer-like object.
/// Validates `len <= MAX_GPU_STAGE_BYTES` before allocating.
fn extract_bytes_owned(data: &Bound<'_, PyAny>) -> PyResult<Vec<u8>> {
    if let Ok(b) = data.downcast::<PyBytes>() {
        let slice = b.as_bytes();
        validate_buf_len(slice.len(), "data")?;
        return Ok(slice.to_vec());
    }
    if let Ok(ba) = data.downcast::<PyByteArray>() {
        // SAFETY: GIL is held and no Python code executes while copying the slice.
        let slice = unsafe { ba.as_bytes() };
        validate_buf_len(slice.len(), "data")?;
        return Ok(slice.to_vec());
    }
    let py = data.py();
    let buf = PyBuffer::<u8>::get(data)?;
    validate_buf_len(buf.len_bytes(), "data")?;
    if buf.is_c_contiguous() {
        let mut out = vec![0u8; buf.len_bytes()];
        buf.copy_to_slice(py, &mut out)?;
        return Ok(out);
    }
    buf.to_vec(py)
}

/// Return True because RDMA client support is compiled in unconditionally.
#[pyfunction]
fn rdma_available() -> bool {
    true
}

/// Return True if `libcuda.so.1` can be loaded at runtime.
#[pyfunction]
fn gpu_rdma_available() -> bool {
    morze_gpu_rdma::gpu_rdma_available()
}

/// Native non-thread-safe handle to a Morze `FsClient`.
#[pyclass(unsendable)]
pub struct NativeFsClient {
    inner: Option<FsClient>,
}

const FS_CLOSED_MSG: &str = "NativeFsClient is closed";

#[pymethods]
impl NativeFsClient {
    #[staticmethod]
    fn open_anchor(py: Python<'_>, path: &str) -> PyResult<Self> {
        let path_owned = path.to_owned();
        let client = py.allow_threads(move || {
            let anchor = Anchor::load(&path_owned)
                .map_err(|e| MorzeIoError::new_err(format!("failed to load anchor: {e}")))?;
            FsClient::from_anchor(&anchor).map_err(fs_err_to_py)
        })?;
        Ok(Self {
            inner: Some(client),
        })
    }

    fn close(&mut self, py: Python<'_>) {
        close_client_allow_threads(py, &mut self.inner);
    }

    fn __enter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    fn __exit__(
        &mut self,
        py: Python<'_>,
        _exc_type: Option<&Bound<'_, PyAny>>,
        _exc_val: Option<&Bound<'_, PyAny>>,
        _traceback: Option<&Bound<'_, PyAny>>,
    ) {
        self.close(py);
    }

    fn mkdir(&mut self, py: Python<'_>, path: &str) -> PyResult<u64> {
        let path_owned = path.to_owned();
        run_with_client(py, &mut self.inner, FS_CLOSED_MSG, move |client| {
            client.mkdir(&path_owned, None).map_err(fs_err_to_py)
        })
    }

    #[pyo3(signature = (path, data=None))]
    fn create(
        &mut self,
        py: Python<'_>,
        path: &str,
        data: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<u64> {
        let payload = data.map(extract_bytes_owned).transpose()?;
        let path_owned = path.to_owned();
        run_with_client(py, &mut self.inner, FS_CLOSED_MSG, move |client| {
            client
                .create(&path_owned, None)
                .and_then(|inode| {
                    if let Some(ref bytes) = payload {
                        if !bytes.is_empty() {
                            client.write_append(&path_owned, bytes)?;
                        }
                    }
                    Ok(inode)
                })
                .map_err(fs_err_to_py)
        })
    }

    fn write_append(
        &mut self,
        py: Python<'_>,
        path: &str,
        data: &Bound<'_, PyAny>,
    ) -> PyResult<u64> {
        let payload = extract_bytes_owned(data)?;
        let path_owned = path.to_owned();
        run_with_client(py, &mut self.inner, FS_CLOSED_MSG, move |client| {
            client
                .write_append(&path_owned, &payload)
                .map_err(fs_err_to_py)
        })
    }

    fn read_file(&mut self, py: Python<'_>, path: &str) -> PyResult<Py<PyBytes>> {
        let path_owned = path.to_owned();
        let bytes = run_with_client(py, &mut self.inner, FS_CLOSED_MSG, move |client| {
            client.read_file(&path_owned).map_err(fs_err_to_py)
        })?;
        Ok(PyBytes::new(py, &bytes).unbind())
    }

    fn read_range(
        &mut self,
        py: Python<'_>,
        path: &str,
        offset: u64,
        len: usize,
    ) -> PyResult<Py<PyBytes>> {
        validate_buf_len(len, "len")?;
        let path_owned = path.to_owned();
        let bytes = run_with_client(py, &mut self.inner, FS_CLOSED_MSG, move |client| {
            client
                .read_range(&path_owned, offset, len)
                .map_err(fs_err_to_py)
        })?;
        Ok(PyBytes::new(py, &bytes).unbind())
    }

    fn stat(&mut self, py: Python<'_>, path: &str) -> PyResult<Py<PyDict>> {
        let path_owned = path.to_owned();
        let ino = run_with_client(py, &mut self.inner, FS_CLOSED_MSG, move |client| {
            client.stat(&path_owned).map_err(fs_err_to_py)
        })?;
        let d = PyDict::new(py);
        d.set_item("inode", ino.id)?;
        d.set_item(
            "kind",
            match ino.kind {
                InodeKind::Dir => 0u8,
                InodeKind::File => 1u8,
            },
        )?;
        d.set_item("uid", ino.meta.uid)?;
        d.set_item("gid", ino.meta.gid)?;
        d.set_item("mode", ino.meta.mode)?;
        d.set_item("size", ino.meta.size)?;
        d.set_item("ctime_ms", ino.meta.ctime_ms)?;
        d.set_item("mtime_ms", ino.meta.mtime_ms)?;
        Ok(d.unbind())
    }

    fn listdir(&mut self, py: Python<'_>, path: &str) -> PyResult<Py<PyList>> {
        let path_owned = path.to_owned();
        let entries = run_with_client(py, &mut self.inner, FS_CLOSED_MSG, move |client| {
            client.readdir(&path_owned).map_err(fs_err_to_py)
        })?;
        let names: Vec<String> = entries.into_iter().map(|(name, _)| name).collect();
        Ok(PyList::new(py, names)?.unbind())
    }

    fn rename(&mut self, py: Python<'_>, src: &str, dst: &str) -> PyResult<()> {
        let src_owned = src.to_owned();
        let dst_owned = dst.to_owned();
        run_with_client(py, &mut self.inner, FS_CLOSED_MSG, move |client| {
            client.rename(&src_owned, &dst_owned).map_err(fs_err_to_py)
        })
    }

    fn unlink(&mut self, py: Python<'_>, path: &str) -> PyResult<()> {
        let path_owned = path.to_owned();
        run_with_client(py, &mut self.inner, FS_CLOSED_MSG, move |client| {
            client
                .unlink_and_gc(&path_owned)
                .map(|_| ())
                .map_err(fs_err_to_py)
        })
    }

    fn rmdir(&mut self, py: Python<'_>, path: &str) -> PyResult<()> {
        let path_owned = path.to_owned();
        run_with_client(py, &mut self.inner, FS_CLOSED_MSG, move |client| {
            client.rmdir(&path_owned).map_err(fs_err_to_py)
        })
    }

    fn lock_file(
        &mut self,
        py: Python<'_>,
        path: &str,
        owner_id: u64,
        ttl_ms: u64,
    ) -> PyResult<u64> {
        let path_owned = path.to_owned();
        run_with_client(py, &mut self.inner, FS_CLOSED_MSG, move |client| {
            client
                .lock_file(&path_owned, owner_id, ttl_ms)
                .map_err(fs_err_to_py)
        })
    }

    fn unlock_file(
        &mut self,
        py: Python<'_>,
        path: &str,
        owner_id: u64,
        lease_epoch: u64,
    ) -> PyResult<()> {
        let path_owned = path.to_owned();
        run_with_client(py, &mut self.inner, FS_CLOSED_MSG, move |client| {
            client
                .unlock_file(&path_owned, owner_id, lease_epoch)
                .map_err(fs_err_to_py)
        })
    }

    fn seal_file(&mut self, py: Python<'_>, path: &str) -> PyResult<()> {
        let path_owned = path.to_owned();
        run_with_client(py, &mut self.inner, FS_CLOSED_MSG, move |client| {
            client.seal_file(&path_owned).map_err(fs_err_to_py)
        })
    }

    #[pyo3(signature = (dev_name, gid_index=None, threshold_bytes=None))]
    fn enable_rdma(
        &mut self,
        dev_name: &str,
        gid_index: Option<i32>,
        threshold_bytes: Option<usize>,
    ) -> PyResult<()> {
        let client = self
            .inner
            .as_mut()
            .ok_or_else(|| MorzeInvalidArgError::new_err(FS_CLOSED_MSG))?;
        let mut cfg = RdmaClientConfig::new(dev_name);
        if let Some(idx) = gid_index {
            if idx > u8::MAX as i32 {
                return Err(MorzeInvalidArgError::new_err(format!(
                    "invalid gid_index={idx}: expected < 0 or 0..=255"
                )));
            }
            cfg.gid_index = if idx < 0 { None } else { Some(idx as u8) };
        }
        if let Some(tb) = threshold_bytes {
            if tb > 0 {
                cfg.threshold_bytes = tb;
            }
        }
        client.snode_mut().enable_rdma(cfg);
        Ok(())
    }
}

#[pymodule]
fn _native(py: Python<'_>, m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("MorzeError", py.get_type::<MorzeError>())?;
    m.add("MorzeInvalidArgError", py.get_type::<MorzeInvalidArgError>())?;
    m.add("MorzeNotFoundError", py.get_type::<MorzeNotFoundError>())?;
    m.add(
        "MorzeAlreadyExistsError",
        py.get_type::<MorzeAlreadyExistsError>(),
    )?;
    m.add("MorzeSealedError", py.get_type::<MorzeSealedError>())?;
    m.add(
        "MorzeOffsetMismatchError",
        py.get_type::<MorzeOffsetMismatchError>(),
    )?;
    m.add("MorzeTimeoutError", py.get_type::<MorzeTimeoutError>())?;
    m.add("MorzeIoError", py.get_type::<MorzeIoError>())?;
    m.add("MorzeInternalError", py.get_type::<MorzeInternalError>())?;
    m.add("CODE_OFFSET_MISMATCH", CODE_OFFSET_MISMATCH)?;
    m.add("MAX_GPU_STAGE_BYTES", MAX_GPU_STAGE_BYTES)?;
    m.add_function(wrap_pyfunction!(rdma_available, m)?)?;
    m.add_function(wrap_pyfunction!(gpu_rdma_available, m)?)?;
    m.add_class::<NativeFsClient>()?;
    m.add_class::<NativeGpuSnodeClient>()?;
    m.add_class::<NativeGpuFsClient>()?;
    Ok(())
}
