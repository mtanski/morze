//! Native PyO3 bindings for `morze-gpu-rdma` (`GpuSnodeClient`, `GpuFsClient`).

use std::panic::{catch_unwind, AssertUnwindSafe};

use pyo3::prelude::*;

use cnode::map::ProtectionSpec;
use cnode::wire::Anchor;
use morze_fs_client::FsClient;
use morze_gpu_rdma::{GpuFsClient, GpuRdmaConfig, GpuRdmaError, GpuRdmaMode, GpuSnodeClient};
use morze_snode_client::SnodeClient;

use crate::{
    fs_err_to_py, panic_message, run_with_client, snode_err_to_py, MorzeInternalError,
    MorzeInvalidArgError, MorzeIoError,
};

const GPU_SNODE_CLOSED_MSG: &str = "NativeGpuSnodeClient is closed";
const GPU_FS_CLOSED_MSG: &str = "NativeGpuFsClient is closed";

fn parse_gpu_mode(mode: u8) -> PyResult<GpuRdmaMode> {
    match mode {
        0 => Ok(GpuRdmaMode::Strict),
        1 => Ok(GpuRdmaMode::AllowHostStaging),
        other => Err(MorzeInvalidArgError::new_err(format!(
            "invalid gpu mode={other}"
        ))),
    }
}

fn gpu_err_to_py(err: GpuRdmaError) -> PyErr {
    match err {
        GpuRdmaError::Fs(fe) => fs_err_to_py(fe),
        GpuRdmaError::Snode(se) => snode_err_to_py(se),
        GpuRdmaError::InvalidArgument(msg) => MorzeInvalidArgError::new_err(msg),
        GpuRdmaError::BufferTooSmall { needed, actual } => MorzeInvalidArgError::new_err(format!(
            "buffer too small: need {needed} bytes, got {actual}"
        )),
        other => MorzeIoError::new_err(other.to_string()),
    }
}

fn protection_from_rep(rep_n: u8, rep_w: u8) -> PyResult<ProtectionSpec> {
    if rep_n == 0 || rep_w == 0 || rep_w > rep_n {
        return Err(MorzeInvalidArgError::new_err(format!(
            "invalid replication spec rep_n={rep_n}, rep_w={rep_w}"
        )));
    }
    Ok(ProtectionSpec::Replicate { n: rep_n, w: rep_w })
}

fn validate_gpu_transfer(dev_ptr: u64, len: usize) -> PyResult<()> {
    if len > 0 && dev_ptr == 0 {
        return Err(MorzeInvalidArgError::new_err(
            "dev_ptr must be non-zero when len > 0",
        ));
    }
    if dev_ptr.checked_add(len as u64).is_none() {
        return Err(MorzeInvalidArgError::new_err(format!(
            "dev_ptr ({dev_ptr:#x}) + len ({len}) overflows u64"
        )));
    }
    Ok(())
}

fn chunk_id_from_parts(lo: u64, hi: u64) -> u128 {
    u128::from(lo) | (u128::from(hi) << 64)
}

/// Native non-thread-safe handle to a Morze `GpuSnodeClient`.
#[pyclass(unsendable)]
pub struct NativeGpuSnodeClient {
    inner: Option<GpuSnodeClient>,
}

#[pymethods]
impl NativeGpuSnodeClient {
    #[staticmethod]
    #[pyo3(signature = (anchor_path, rdma_dev=None, mode=0, allow_peermem=false))]
    fn open_anchor(
        py: Python<'_>,
        anchor_path: &str,
        rdma_dev: Option<&str>,
        mode: u8,
        allow_peermem: bool,
    ) -> PyResult<Self> {
        let gpu_mode = parse_gpu_mode(mode)?;
        let path_owned = anchor_path.to_owned();
        let dev_owned = rdma_dev.map(ToOwned::to_owned);
        let gpu_snode = py.allow_threads(move || {
            let anchor = Anchor::load(&path_owned)
                .map_err(|e| MorzeIoError::new_err(format!("failed to load anchor: {e}")))?;
            let snode = SnodeClient::from_anchor(&anchor).map_err(snode_err_to_py)?;
            let cfg = GpuRdmaConfig {
                mode: gpu_mode,
                rdma_device: dev_owned,
                rdma_port: 1,
                rdma_netdev: None,
                gid_index: None,
                allow_peermem,
            };
            GpuSnodeClient::new(snode, cfg).map_err(gpu_err_to_py)
        })?;
        Ok(Self {
            inner: Some(gpu_snode),
        })
    }

    fn close(&mut self, py: Python<'_>) -> PyResult<()> {
        if let Some(mut client) = self.inner.take() {
            let (res, client) = py.allow_threads(move || {
                let res = catch_unwind(AssertUnwindSafe(|| client.close()));
                (res, client)
            });
            match res {
                Ok(Ok(())) => Ok(()),
                Ok(Err(e)) => {
                    self.inner = Some(client);
                    Err(gpu_err_to_py(e))
                }
                Err(payload) => Err(MorzeInternalError::new_err(panic_message(payload))),
            }
        } else {
            Ok(())
        }
    }

    fn __enter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    fn __exit__(
        &mut self,
        py: Python<'_>,
        exc_type: Option<&Bound<'_, PyAny>>,
        _exc_val: Option<&Bound<'_, PyAny>>,
        _traceback: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<()> {
        let res = self.close(py);
        if exc_type.is_none() {
            res
        } else {
            Ok(())
        }
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (pool_id, chunk_lo, chunk_hi, rep_n, rep_w, dev_ptr, len, stream=None))]
    fn get_into_ptr(
        &mut self,
        py: Python<'_>,
        pool_id: u32,
        chunk_lo: u64,
        chunk_hi: u64,
        rep_n: u8,
        rep_w: u8,
        dev_ptr: u64,
        len: usize,
        stream: Option<u64>,
    ) -> PyResult<usize> {
        let prot = protection_from_rep(rep_n, rep_w)?;
        validate_gpu_transfer(dev_ptr, len)?;
        let chunk_id = chunk_id_from_parts(chunk_lo, chunk_hi);
        let stream_u64 = stream.unwrap_or(0);
        run_with_client(py, &mut self.inner, GPU_SNODE_CLOSED_MSG, move |client| {
            unsafe { client.get_into_gpu(pool_id, chunk_id, &prot, dev_ptr, len, stream_u64) }
                .map(|(n, _)| n)
                .map_err(gpu_err_to_py)
        })
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (pool_id, chunk_lo, chunk_hi, offset, req_len, rep_n, rep_w, dev_ptr, len, stream=None))]
    fn get_range_into_ptr(
        &mut self,
        py: Python<'_>,
        pool_id: u32,
        chunk_lo: u64,
        chunk_hi: u64,
        offset: u64,
        req_len: u32,
        rep_n: u8,
        rep_w: u8,
        dev_ptr: u64,
        len: usize,
        stream: Option<u64>,
    ) -> PyResult<usize> {
        let prot = protection_from_rep(rep_n, rep_w)?;
        validate_gpu_transfer(dev_ptr, len)?;
        if req_len as usize > len {
            return Err(MorzeInvalidArgError::new_err(format!(
                "req_len ({req_len}) exceeds buffer len ({len})"
            )));
        }
        let chunk_id = chunk_id_from_parts(chunk_lo, chunk_hi);
        let stream_u64 = stream.unwrap_or(0);
        run_with_client(py, &mut self.inner, GPU_SNODE_CLOSED_MSG, move |client| {
            unsafe {
                client.get_range_into_gpu(
                    pool_id, chunk_id, offset, req_len, &prot, dev_ptr, len, stream_u64,
                )
            }
            .map(|(n, _)| n)
            .map_err(gpu_err_to_py)
        })
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (pool_id, chunk_lo, chunk_hi, rep_n, rep_w, dev_ptr, len, stream=None))]
    fn put_from_ptr(
        &mut self,
        py: Python<'_>,
        pool_id: u32,
        chunk_lo: u64,
        chunk_hi: u64,
        rep_n: u8,
        rep_w: u8,
        dev_ptr: u64,
        len: usize,
        stream: Option<u64>,
    ) -> PyResult<usize> {
        let prot = protection_from_rep(rep_n, rep_w)?;
        validate_gpu_transfer(dev_ptr, len)?;
        let chunk_id = chunk_id_from_parts(chunk_lo, chunk_hi);
        let stream_u64 = stream.unwrap_or(0);
        run_with_client(py, &mut self.inner, GPU_SNODE_CLOSED_MSG, move |client| {
            unsafe { client.put_from_gpu(pool_id, chunk_id, &prot, dev_ptr, len, stream_u64) }
                .map(|(n, _)| n)
                .map_err(gpu_err_to_py)
        })
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (pool_id, chunk_lo, chunk_hi, offset, rep_n, rep_w, dev_ptr, len, stream=None))]
    fn append_from_ptr(
        &mut self,
        py: Python<'_>,
        pool_id: u32,
        chunk_lo: u64,
        chunk_hi: u64,
        offset: u64,
        rep_n: u8,
        rep_w: u8,
        dev_ptr: u64,
        len: usize,
        stream: Option<u64>,
    ) -> PyResult<u64> {
        let prot = protection_from_rep(rep_n, rep_w)?;
        validate_gpu_transfer(dev_ptr, len)?;
        let chunk_id = chunk_id_from_parts(chunk_lo, chunk_hi);
        let stream_u64 = stream.unwrap_or(0);
        run_with_client(py, &mut self.inner, GPU_SNODE_CLOSED_MSG, move |client| {
            unsafe {
                client.append_from_gpu(
                    pool_id, chunk_id, offset, &prot, dev_ptr, len, stream_u64,
                )
            }
            .map(|(n, _)| n)
            .map_err(gpu_err_to_py)
        })
    }

    fn evict_ptr(&mut self, py: Python<'_>, dev_ptr: u64) -> PyResult<usize> {
        if dev_ptr == 0 {
            return Err(MorzeInvalidArgError::new_err("dev_ptr must be non-zero"));
        }
        run_with_client(py, &mut self.inner, GPU_SNODE_CLOSED_MSG, move |client| {
            client.evict_ptr(dev_ptr).map_err(gpu_err_to_py)
        })
    }
}

/// Native non-thread-safe handle to a Morze `GpuFsClient`.
#[pyclass(unsendable)]
pub struct NativeGpuFsClient {
    inner: Option<GpuFsClient>,
}

#[pymethods]
impl NativeGpuFsClient {
    #[staticmethod]
    #[pyo3(signature = (anchor_path, rdma_dev=None, mode=0, allow_peermem=false))]
    fn open_anchor(
        py: Python<'_>,
        anchor_path: &str,
        rdma_dev: Option<&str>,
        mode: u8,
        allow_peermem: bool,
    ) -> PyResult<Self> {
        let gpu_mode = parse_gpu_mode(mode)?;
        let path_owned = anchor_path.to_owned();
        let dev_owned = rdma_dev.map(ToOwned::to_owned);
        let gpu_fs = py.allow_threads(move || {
            let anchor = Anchor::load(&path_owned)
                .map_err(|e| MorzeIoError::new_err(format!("failed to load anchor: {e}")))?;
            let fs = FsClient::from_anchor(&anchor).map_err(fs_err_to_py)?;
            let cfg = GpuRdmaConfig {
                mode: gpu_mode,
                rdma_device: dev_owned,
                rdma_port: 1,
                rdma_netdev: None,
                gid_index: None,
                allow_peermem,
            };
            GpuFsClient::new(fs, cfg).map_err(gpu_err_to_py)
        })?;
        Ok(Self {
            inner: Some(gpu_fs),
        })
    }

    fn close(&mut self, py: Python<'_>) -> PyResult<()> {
        if let Some(mut client) = self.inner.take() {
            let (res, client) = py.allow_threads(move || {
                let res = catch_unwind(AssertUnwindSafe(|| client.close()));
                (res, client)
            });
            match res {
                Ok(Ok(())) => Ok(()),
                Ok(Err(e)) => {
                    self.inner = Some(client);
                    Err(gpu_err_to_py(e))
                }
                Err(payload) => Err(MorzeInternalError::new_err(panic_message(payload))),
            }
        } else {
            Ok(())
        }
    }

    fn __enter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    fn __exit__(
        &mut self,
        py: Python<'_>,
        exc_type: Option<&Bound<'_, PyAny>>,
        _exc_val: Option<&Bound<'_, PyAny>>,
        _traceback: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<()> {
        let res = self.close(py);
        if exc_type.is_none() {
            res
        } else {
            Ok(())
        }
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
        validate_gpu_transfer(dev_ptr, len)?;
        let path_owned = path.to_owned();
        let stream_u64 = stream.unwrap_or(0);
        run_with_client(py, &mut self.inner, GPU_FS_CLOSED_MSG, move |client| {
            unsafe { client.read_at_into_gpu(&path_owned, offset, dev_ptr, len, stream_u64) }
                .map(|(n, _)| n)
                .map_err(gpu_err_to_py)
        })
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
        validate_gpu_transfer(dev_ptr, len)?;
        let path_owned = path.to_owned();
        let stream_u64 = stream.unwrap_or(0);
        run_with_client(py, &mut self.inner, GPU_FS_CLOSED_MSG, move |client| {
            unsafe { client.write_from_gpu(&path_owned, dev_ptr, len, stream_u64) }
                .map(|(n, _)| n)
                .map_err(gpu_err_to_py)
        })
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
        validate_gpu_transfer(dev_ptr, len)?;
        let path_owned = path.to_owned();
        let stream_u64 = stream.unwrap_or(0);
        run_with_client(py, &mut self.inner, GPU_FS_CLOSED_MSG, move |client| {
            unsafe { client.append_from_gpu(&path_owned, dev_ptr, len, stream_u64) }
                .map(|(n, _)| n)
                .map_err(gpu_err_to_py)
        })
    }

    fn evict_ptr(&mut self, py: Python<'_>, dev_ptr: u64) -> PyResult<usize> {
        if dev_ptr == 0 {
            return Err(MorzeInvalidArgError::new_err("dev_ptr must be non-zero"));
        }
        run_with_client(py, &mut self.inner, GPU_FS_CLOSED_MSG, move |client| {
            client.evict_ptr(dev_ptr).map_err(gpu_err_to_py)
        })
    }
}
