//! Native PyO3 extension module (`morze._native`) for the Morze Python client.

use pyo3::create_exception;
use pyo3::exceptions::PyException;
use pyo3::prelude::*;
use pyo3::types::{PyByteArray, PyBytes, PyDict, PyList};

use cnode::wire::Anchor;
use lfsnode::model::InodeKind;
use morze_cnode_client::CnodeClientError;
use morze_fs_client::{FsClient, FsClientError};
use morze_snode_client::{SnodeClientError, CODE_OFFSET_MISMATCH, CODE_SEALED};

const CODE_NOT_FOUND: u16 = 0x0ff8;

create_exception!(_native, MorzeError, PyException);
create_exception!(_native, MorzeNotFoundError, MorzeError);
create_exception!(_native, MorzeAlreadyExistsError, MorzeError);
create_exception!(_native, MorzeSealedError, MorzeError);
create_exception!(_native, MorzeTimeoutError, MorzeError);
create_exception!(_native, MorzeIoError, MorzeError);

enum ErrKind {
    NotFound,
    AlreadyExists,
    Sealed,
    Timeout,
    Io,
}

fn kind_from_message(msg: &str) -> ErrKind {
    let lower = msg.to_ascii_lowercase();
    if lower.contains("not found") || lower.contains("0xff8") || lower.contains("0x0ff8") {
        ErrKind::NotFound
    } else if lower.contains("already exists") {
        ErrKind::AlreadyExists
    } else if lower.contains("sealed") {
        ErrKind::Sealed
    } else if lower.contains("timed out") {
        ErrKind::Timeout
    } else {
        ErrKind::Io
    }
}

fn cnode_err_kind(err: &CnodeClientError) -> ErrKind {
    match err {
        CnodeClientError::Timeout(_) => ErrKind::Timeout,
        _ => ErrKind::Io,
    }
}

fn snode_err_kind(err: &SnodeClientError) -> ErrKind {
    match err {
        SnodeClientError::Timeout(_) => ErrKind::Timeout,
        SnodeClientError::Rpc { code, message } => {
            if *code == CODE_SEALED {
                ErrKind::Sealed
            } else if *code == CODE_OFFSET_MISMATCH {
                ErrKind::Io
            } else if *code == CODE_NOT_FOUND {
                ErrKind::NotFound
            } else {
                kind_from_message(message)
            }
        }
        SnodeClientError::AllReplicasFailed { last_error, .. } => kind_from_message(last_error),
        SnodeClientError::Cnode(ce) => cnode_err_kind(ce),
        _ => ErrKind::Io,
    }
}

fn fs_err_kind(err: &FsClientError) -> ErrKind {
    match err {
        FsClientError::NotFound(_) => ErrKind::NotFound,
        FsClientError::Timeout(_) => ErrKind::Timeout,
        FsClientError::Snode(se) => snode_err_kind(se),
        FsClientError::Cnode(ce) => cnode_err_kind(ce),
        FsClientError::Rpc { code, message } => {
            if *code == CODE_SEALED {
                ErrKind::Sealed
            } else if *code == CODE_OFFSET_MISMATCH {
                ErrKind::Io
            } else if *code == CODE_NOT_FOUND {
                ErrKind::NotFound
            } else {
                kind_from_message(message)
            }
        }
        FsClientError::Fs(msg) => kind_from_message(msg),
        _ => ErrKind::Io,
    }
}

fn to_py_err(kind: ErrKind, msg: String) -> PyErr {
    match kind {
        ErrKind::NotFound => MorzeNotFoundError::new_err(msg),
        ErrKind::AlreadyExists => MorzeAlreadyExistsError::new_err(msg),
        ErrKind::Sealed => MorzeSealedError::new_err(msg),
        ErrKind::Timeout => MorzeTimeoutError::new_err(msg),
        ErrKind::Io => MorzeIoError::new_err(msg),
    }
}

fn fs_err_to_py(err: FsClientError) -> PyErr {
    let kind = fs_err_kind(&err);
    to_py_err(kind, err.to_string())
}

/// Extract bytes from Python `bytes`, `bytearray`, or any buffer-like object.
/// Copies into an owned `Vec<u8>` so it is safe to send across `allow_threads`.
/// Compatible with `abi3-py39` (where `PyBuffer` is unavailable).
fn extract_bytes_owned(data: &Bound<'_, PyAny>) -> PyResult<Vec<u8>> {
    if let Ok(b) = data.downcast::<PyBytes>() {
        return Ok(b.as_bytes().to_vec());
    }
    if let Ok(ba) = data.downcast::<PyByteArray>() {
        // SAFETY: GIL is held and no Python code executes while copying the slice.
        return Ok(unsafe { ba.as_bytes() }.to_vec());
    }
    let py = data.py();
    let mv = py.import("builtins")?.call_method1("memoryview", (data,))?;
    let raw = mv.call_method0("tobytes")?;
    Ok(raw.downcast::<PyBytes>()?.as_bytes().to_vec())
}

/// Return True if this extension was built with `feature = "rdma"`.
#[pyfunction]
fn rdma_available() -> bool {
    cfg!(feature = "rdma")
}

/// Return True if built with `feature = "gpu-rdma"` and `libcuda.so.1` loads.
#[pyfunction]
fn gpu_rdma_available() -> bool {
    #[cfg(feature = "gpu-rdma")]
    {
        morze_gpu_rdma::gpu_rdma_available()
    }
    #[cfg(not(feature = "gpu-rdma"))]
    {
        false
    }
}

/// Native non-thread-safe handle to a Morze `FsClient`.
#[pyclass(unsendable)]
pub struct NativeFsClient {
    inner: Option<FsClient>,
}

impl NativeFsClient {
    fn take_client(&mut self) -> PyResult<FsClient> {
        self.inner
            .take()
            .ok_or_else(|| MorzeIoError::new_err("NativeFsClient is closed"))
    }
}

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

    fn close(&mut self) {
        self.inner.take();
    }

    fn __enter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    fn __exit__(
        &mut self,
        _exc_type: Option<&Bound<'_, PyAny>>,
        _exc_val: Option<&Bound<'_, PyAny>>,
        _traceback: Option<&Bound<'_, PyAny>>,
    ) {
        self.close();
    }

    fn mkdir(&mut self, py: Python<'_>, path: &str) -> PyResult<u64> {
        let mut client = self.take_client()?;
        let path_owned = path.to_owned();
        let (client, res) = py.allow_threads(move || {
            let r = client.mkdir(&path_owned, None).map_err(fs_err_to_py);
            (client, r)
        });
        self.inner = Some(client);
        res
    }

    #[pyo3(signature = (path, data=None))]
    fn create(
        &mut self,
        py: Python<'_>,
        path: &str,
        data: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<u64> {
        let payload = match data {
            Some(obj) => {
                if let Ok(b) = obj.downcast::<PyBytes>() {
                    Some(b.as_bytes().to_vec())
                } else {
                    Some(extract_bytes_owned(obj)?)
                }
            }
            None => None,
        };
        let mut client = self.take_client()?;
        let path_owned = path.to_owned();
        let (client, res) = py.allow_threads(move || {
            let r = client.create(&path_owned, None).and_then(|inode| {
                if let Some(ref bytes) = payload {
                    if !bytes.is_empty() {
                        client.write_append(&path_owned, bytes)?;
                    }
                }
                Ok(inode)
            });
            (client, r.map_err(fs_err_to_py))
        });
        self.inner = Some(client);
        res
    }

    fn write_append(
        &mut self,
        py: Python<'_>,
        path: &str,
        data: &Bound<'_, PyAny>,
    ) -> PyResult<u64> {
        let payload = extract_bytes_owned(data)?;
        let mut client = self.take_client()?;
        let path_owned = path.to_owned();
        let (client, res) = py.allow_threads(move || {
            let r = client
                .write_append(&path_owned, &payload)
                .map_err(fs_err_to_py);
            (client, r)
        });
        self.inner = Some(client);
        res
    }

    fn read_file(&mut self, py: Python<'_>, path: &str) -> PyResult<Py<PyBytes>> {
        let mut client = self.take_client()?;
        let path_owned = path.to_owned();
        let (client, res) = py.allow_threads(move || {
            let r = client.read_file(&path_owned).map_err(fs_err_to_py);
            (client, r)
        });
        self.inner = Some(client);
        let bytes = res?;
        Ok(PyBytes::new(py, &bytes).unbind())
    }

    fn read_range(
        &mut self,
        py: Python<'_>,
        path: &str,
        offset: u64,
        len: usize,
    ) -> PyResult<Py<PyBytes>> {
        let mut client = self.take_client()?;
        let path_owned = path.to_owned();
        let (client, res) = py.allow_threads(move || {
            let r = client
                .read_range(&path_owned, offset, len)
                .map_err(fs_err_to_py);
            (client, r)
        });
        self.inner = Some(client);
        let bytes = res?;
        Ok(PyBytes::new(py, &bytes).unbind())
    }

    fn stat(&mut self, py: Python<'_>, path: &str) -> PyResult<Py<PyDict>> {
        let mut client = self.take_client()?;
        let path_owned = path.to_owned();
        let (client, res) = py.allow_threads(move || {
            let r = client.stat(&path_owned).map_err(fs_err_to_py);
            (client, r)
        });
        self.inner = Some(client);
        let ino = res?;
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
        let mut client = self.take_client()?;
        let path_owned = path.to_owned();
        let (client, res) = py.allow_threads(move || {
            let r = client.readdir(&path_owned).map_err(fs_err_to_py);
            (client, r)
        });
        self.inner = Some(client);
        let entries = res?;
        let names: Vec<String> = entries.into_iter().map(|(name, _)| name).collect();
        Ok(PyList::new(py, names)?.unbind())
    }

    fn unlink(&mut self, py: Python<'_>, path: &str) -> PyResult<()> {
        let mut client = self.take_client()?;
        let path_owned = path.to_owned();
        let (client, res) = py.allow_threads(move || {
            let r = client.unlink(&path_owned).map(|_| ()).map_err(fs_err_to_py);
            (client, r)
        });
        self.inner = Some(client);
        res
    }

    fn rmdir(&mut self, py: Python<'_>, path: &str) -> PyResult<()> {
        let mut client = self.take_client()?;
        let path_owned = path.to_owned();
        let (client, res) = py.allow_threads(move || {
            let r = client.rmdir(&path_owned).map_err(fs_err_to_py);
            (client, r)
        });
        self.inner = Some(client);
        res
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
            .ok_or_else(|| MorzeIoError::new_err("NativeFsClient is closed"))?;
        #[cfg(feature = "rdma")]
        {
            let mut cfg = morze_snode_client::RdmaClientConfig::new(dev_name);
            if let Some(idx) = gid_index {
                if idx > u8::MAX as i32 {
                    return Err(MorzeIoError::new_err(format!(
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
            client.enable_rdma(cfg);
            Ok(())
        }
        #[cfg(not(feature = "rdma"))]
        {
            let _ = (client, dev_name, gid_index, threshold_bytes);
            Err(MorzeIoError::new_err(
                "morze._native was built without feature \"rdma\"",
            ))
        }
    }
}

/// Native non-thread-safe handle to a Morze `GpuFsClient`.
#[cfg(feature = "gpu-rdma")]
#[pyclass(unsendable)]
pub struct NativeGpuFsClient {
    inner: Option<morze_gpu_rdma::GpuFsClient>,
}

#[cfg(feature = "gpu-rdma")]
impl NativeGpuFsClient {
    fn take_client(&mut self) -> PyResult<morze_gpu_rdma::GpuFsClient> {
        self.inner
            .take()
            .ok_or_else(|| MorzeIoError::new_err("NativeGpuFsClient is closed"))
    }
}

#[cfg(feature = "gpu-rdma")]
#[pymethods]
impl NativeGpuFsClient {
    #[staticmethod]
    #[pyo3(signature = (anchor_path, rdma_dev=None, mode=0))]
    fn open_anchor(
        py: Python<'_>,
        anchor_path: &str,
        rdma_dev: Option<&str>,
        mode: u8,
    ) -> PyResult<Self> {
        let gpu_mode = match mode {
            0 => morze_gpu_rdma::GpuRdmaMode::Strict,
            1 => morze_gpu_rdma::GpuRdmaMode::AllowHostStaging,
            other => {
                return Err(MorzeIoError::new_err(format!("invalid gpu mode={other}")));
            }
        };
        let path_owned = anchor_path.to_owned();
        let dev_owned = rdma_dev.map(ToOwned::to_owned);
        let gpu_fs = py.allow_threads(move || {
            let anchor = Anchor::load(&path_owned)
                .map_err(|e| MorzeIoError::new_err(format!("failed to load anchor: {e}")))?;
            let mut fs = FsClient::from_anchor(&anchor).map_err(fs_err_to_py)?;
            if let Some(ref dev) = dev_owned {
                fs.enable_rdma(morze_snode_client::RdmaClientConfig::new(dev.clone()));
            }
            let cfg = morze_gpu_rdma::GpuRdmaConfig {
                mode: gpu_mode,
                rdma_device: dev_owned,
                gid_index: None,
            };
            morze_gpu_rdma::GpuFsClient::new(fs, cfg)
                .map_err(|e| MorzeIoError::new_err(e.to_string()))
        })?;
        Ok(Self {
            inner: Some(gpu_fs),
        })
    }

    fn close(&mut self) {
        self.inner.take();
    }

    fn __enter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    fn __exit__(
        &mut self,
        _exc_type: Option<&Bound<'_, PyAny>>,
        _exc_val: Option<&Bound<'_, PyAny>>,
        _traceback: Option<&Bound<'_, PyAny>>,
    ) {
        self.close();
    }

    #[pyo3(signature = (path, offset, len, dev_ptr, stream=None))]
    fn read_into_ptr(
        &mut self,
        py: Python<'_>,
        path: &str,
        offset: u64,
        len: usize,
        dev_ptr: u64,
        stream: Option<u64>,
    ) -> PyResult<usize> {
        let mut client = self.take_client()?;
        let path_owned = path.to_owned();
        let stream_u64 = stream.unwrap_or(0);
        let (client, res) = py.allow_threads(move || {
            let r = unsafe { client.read_at_into_gpu(&path_owned, offset, dev_ptr, len, stream_u64) }
                .map(|(n, _)| n)
                .map_err(|e| MorzeIoError::new_err(e.to_string()));
            (client, r)
        });
        self.inner = Some(client);
        res
    }

    #[pyo3(signature = (path, dev_ptr, len, stream=None))]
    fn write_from_ptr(
        &mut self,
        py: Python<'_>,
        path: &str,
        dev_ptr: u64,
        len: usize,
        stream: Option<u64>,
    ) -> PyResult<u64> {
        let mut client = self.take_client()?;
        let path_owned = path.to_owned();
        let stream_u64 = stream.unwrap_or(0);
        let (client, res) = py.allow_threads(move || {
            let r = unsafe { client.write_from_gpu(&path_owned, dev_ptr, len, stream_u64) }
                .map(|(n, _)| n)
                .map_err(|e| MorzeIoError::new_err(e.to_string()));
            (client, r)
        });
        self.inner = Some(client);
        res
    }

    #[pyo3(signature = (path, dev_ptr, len, stream=None))]
    fn append_from_ptr(
        &mut self,
        py: Python<'_>,
        path: &str,
        dev_ptr: u64,
        len: usize,
        stream: Option<u64>,
    ) -> PyResult<u64> {
        let mut client = self.take_client()?;
        let path_owned = path.to_owned();
        let stream_u64 = stream.unwrap_or(0);
        let (client, res) = py.allow_threads(move || {
            let r = unsafe { client.append_from_gpu(&path_owned, dev_ptr, len, stream_u64) }
                .map(|(n, _)| n)
                .map_err(|e| MorzeIoError::new_err(e.to_string()));
            (client, r)
        });
        self.inner = Some(client);
        res
    }
}

/// Stub `NativeGpuFsClient` returned when built without `feature = "gpu-rdma"`.
#[cfg(not(feature = "gpu-rdma"))]
#[pyclass(unsendable)]
pub struct NativeGpuFsClient;

#[cfg(not(feature = "gpu-rdma"))]
#[pymethods]
impl NativeGpuFsClient {
    #[staticmethod]
    #[pyo3(signature = (anchor_path, rdma_dev=None, mode=0))]
    fn open_anchor(
        _py: Python<'_>,
        anchor_path: &str,
        rdma_dev: Option<&str>,
        mode: u8,
    ) -> PyResult<Self> {
        let _ = (anchor_path, rdma_dev, mode);
        Err(MorzeIoError::new_err(
            "morze._native was built without feature \"gpu-rdma\"",
        ))
    }

    fn close(&mut self) {}

    fn __enter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    fn __exit__(
        &mut self,
        _exc_type: Option<&Bound<'_, PyAny>>,
        _exc_val: Option<&Bound<'_, PyAny>>,
        _traceback: Option<&Bound<'_, PyAny>>,
    ) {
    }

    #[pyo3(signature = (path, offset, len, dev_ptr, stream=None))]
    fn read_into_ptr(
        &mut self,
        _py: Python<'_>,
        path: &str,
        offset: u64,
        len: usize,
        dev_ptr: u64,
        stream: Option<u64>,
    ) -> PyResult<usize> {
        let _ = (path, offset, len, dev_ptr, stream);
        Err(MorzeIoError::new_err(
            "morze._native was built without feature \"gpu-rdma\"",
        ))
    }

    #[pyo3(signature = (path, dev_ptr, len, stream=None))]
    fn write_from_ptr(
        &mut self,
        _py: Python<'_>,
        path: &str,
        dev_ptr: u64,
        len: usize,
        stream: Option<u64>,
    ) -> PyResult<u64> {
        let _ = (path, dev_ptr, len, stream);
        Err(MorzeIoError::new_err(
            "morze._native was built without feature \"gpu-rdma\"",
        ))
    }

    #[pyo3(signature = (path, dev_ptr, len, stream=None))]
    fn append_from_ptr(
        &mut self,
        _py: Python<'_>,
        path: &str,
        dev_ptr: u64,
        len: usize,
        stream: Option<u64>,
    ) -> PyResult<u64> {
        let _ = (path, dev_ptr, len, stream);
        Err(MorzeIoError::new_err(
            "morze._native was built without feature \"gpu-rdma\"",
        ))
    }
}

#[pymodule]
fn _native(py: Python<'_>, m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("MorzeError", py.get_type::<MorzeError>())?;
    m.add("MorzeNotFoundError", py.get_type::<MorzeNotFoundError>())?;
    m.add(
        "MorzeAlreadyExistsError",
        py.get_type::<MorzeAlreadyExistsError>(),
    )?;
    m.add("MorzeSealedError", py.get_type::<MorzeSealedError>())?;
    m.add("MorzeTimeoutError", py.get_type::<MorzeTimeoutError>())?;
    m.add("MorzeIoError", py.get_type::<MorzeIoError>())?;
    m.add_function(wrap_pyfunction!(rdma_available, m)?)?;
    m.add_function(wrap_pyfunction!(gpu_rdma_available, m)?)?;
    m.add_class::<NativeFsClient>()?;
    m.add_class::<NativeGpuFsClient>()?;
    Ok(())
}
