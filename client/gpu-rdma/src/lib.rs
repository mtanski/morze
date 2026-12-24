//! Opt-in GPUDirect RDMA client library for `morze`.
//!
//! Loads `libcuda.so.1` at runtime (no compile-time CUDA Toolkit dependency)
//! and wraps `morze-snode-client` and `morze-fs-client` with GPU MR
//! registration, `dmabuf`/`nvidia-peermem` fallback, and host-staging support.

pub mod affinity;
pub mod clients;
pub mod cuda;
pub mod pool;
pub mod read_handle;
pub mod recover;

pub use affinity::{normalize_pci_bdf, select_closest_rdma_device, select_closest_rdma_device_in};
pub use clients::{GpuFsClient, GpuSnodeClient};
pub use read_handle::GpuReadHandle;
pub use cuda::{
    validate_stage_len, CudaDriver, CudaError, GpuDeviceBuffer, PinnedHostBuffer,
    MAX_GPU_STAGE_BYTES, MAX_RDMA_WRITE_CHUNK_BYTES,
};
pub use pool::{
    gpu_mr_pool_leak_count, GpuMrKey, GpuMrPool, GpuMrSlice, GpuRdmaMode, GpuRegistrationKind,
    DEFAULT_POOL_CAP, DEFAULT_POOL_MAX_BYTES,
};
pub use recover::{recover_missing_spans_on_cpu, RecoveredSpan, ShardSpan};

use morze_fs_client::FsClientError;
use morze_rdma::RdmaError;
use morze_snode_client::{RdmaClientConfig, RemoteMrSlice, SnodeClient, SnodeClientError};
use thiserror::Error;

/// Configuration for GPUDirect RDMA clients.
#[derive(Debug, Clone)]
pub struct GpuRdmaConfig {
    pub mode: GpuRdmaMode,
    pub rdma_device: Option<String>,
    /// InfiniBand/RoCE port number (1-indexed; defaults to `1`).
    pub rdma_port: u8,
    /// Optional netdev name filter for sysfs GID discovery.
    pub rdma_netdev: Option<String>,
    pub gid_index: Option<u8>,
    /// Explicitly opt into legacy `nvidia-peermem` (`ibv_reg_mr`) fallback
    /// when `dmabuf` export/registration is unavailable. Defaults to `false`
    /// (`dmabuf`-only direct registration).
    pub allow_peermem: bool,
}

impl Default for GpuRdmaConfig {
    fn default() -> Self {
        Self {
            mode: GpuRdmaMode::Strict,
            rdma_device: None,
            rdma_port: 1,
            rdma_netdev: None,
            gid_index: None,
            allow_peermem: false,
        }
    }
}

/// Errors returned by `morze-gpu-rdma` operations.
#[derive(Debug, Error)]
pub enum GpuRdmaError {
    #[error("CUDA error: {0}")]
    Cuda(#[from] CudaError),
    #[error("RDMA error: {0}")]
    Rdma(#[from] RdmaError),
    #[error("snode client error: {0}")]
    Snode(#[from] SnodeClientError),
    #[error("fs client error: {0}")]
    Fs(#[from] FsClientError),
    #[error("direct GPU RDMA is unavailable: {0}")]
    UnsupportedDirectRdma(String),
    #[error("GPU MR pool limit exceeded (requested {requested} bytes, current {current_bytes}, max {max_bytes})")]
    PoolCapacityExceeded {
        requested: u64,
        current_bytes: u64,
        max_bytes: u64,
    },
    #[error("GPU MR ({dev_ptr:#x}, len={len}, gen={generation}) is still in use ({active_refs} active refs)")]
    MrInUse {
        dev_ptr: u64,
        len: usize,
        generation: u64,
        active_refs: usize,
    },
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
    #[error("buffer too small: need {needed} bytes, got {actual}")]
    BufferTooSmall { needed: usize, actual: usize },
}

/// Return `true` if `libcuda.so.1` can be loaded at runtime without panicking.
pub fn gpu_rdma_available() -> bool {
    CudaDriver::load().is_ok()
}

pub(crate) fn configure_rdma(snode: &mut SnodeClient, cuda: &CudaDriver, cfg: &GpuRdmaConfig) {
    let device = cfg.rdma_device.clone().or_else(|| {
        let dev = cuda.device_get(0).ok()?;
        let bdf = cuda.device_pci_bus_id(dev).ok()?;
        select_closest_rdma_device(&bdf)
    });
    if let Some(device) = device {
        let mut rdma_cfg = RdmaClientConfig::new(device)
            .with_port(cfg.rdma_port)
            .manual_only();
        if let Some(ref netdev) = cfg.rdma_netdev {
            rdma_cfg = rdma_cfg.with_netdev(netdev.clone());
        }
        rdma_cfg.gid_index = cfg.gid_index;
        snode.enable_rdma(rdma_cfg);
    }
}

pub(crate) fn to_remote_mr_slice(slice: GpuMrSlice) -> RemoteMrSlice {
    RemoteMrSlice {
        addr: slice.dev_ptr,
        len: slice.len,
        rkey: slice.rkey,
    }
}

pub(crate) fn is_gpu_fallback_eligible(err: &SnodeClientError) -> bool {
    match err {
        SnodeClientError::RdmaFallbackRequired(_)
        | SnodeClientError::QuorumNotReached { .. }
        | SnodeClientError::Submit(_)
        | SnodeClientError::Timeout(_)
        | SnodeClientError::Handshake(_)
        | SnodeClientError::MalformedResponse(_)
        | SnodeClientError::UnexpectedReply(_) => true,
        SnodeClientError::Rpc { code, .. } => !matches!(
            *code,
            morze_snode_client::CODE_NOT_FOUND
                | morze_snode_client::CODE_SEALED
                | morze_snode_client::CODE_OFFSET_MISMATCH
        ),
        SnodeClientError::Cnode(_)
        | SnodeClientError::Bind { .. }
        | SnodeClientError::InvalidAddr { .. }
        | SnodeClientError::Placement(_)
        | SnodeClientError::AllReplicasFailed { .. }
        | SnodeClientError::Ec(_)
        | SnodeClientError::UnsupportedProtection(_)
        | SnodeClientError::TooManyPeers(_) => false,
    }
}

pub(crate) fn try_register_direct_mr(
    pool: &mut GpuMrPool,
    cuda: &CudaDriver,
    mode: GpuRdmaMode,
    snode: &mut SnodeClient,
    op: &'static str,
    dev_ptr: u64,
    len: usize,
) -> Result<Option<GpuMrSlice>, GpuRdmaError> {
    let Some(backend) = snode.rdma_state_mut().and_then(|s| s.backend_mut()) else {
        return match mode {
            GpuRdmaMode::Strict => Err(GpuRdmaError::UnsupportedDirectRdma(format!(
                "{op}: no active GPUDirect RDMA backend (dmabuf; optional nvidia-peermem)"
            ))),
            GpuRdmaMode::AllowHostStaging => Ok(None),
        };
    };
    // SAFETY: callers of `GpuSnodeClient`/`GpuFsClient` unsafe GPU methods
    // guarantee `dev_ptr` references at least `len` valid device bytes.
    let slice = unsafe { pool.register(backend, Some(cuda), dev_ptr, len) }?;
    match slice.kind {
        GpuRegistrationKind::Dmabuf | GpuRegistrationKind::Peermem => Ok(Some(slice)),
        GpuRegistrationKind::HostStaged => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gpu_fallback_eligibility_classification() {
        assert!(is_gpu_fallback_eligible(
            &SnodeClientError::RdmaFallbackRequired("degraded".into())
        ));
        assert!(is_gpu_fallback_eligible(&SnodeClientError::Submit(
            "no device".into()
        )));
        assert!(is_gpu_fallback_eligible(
            &SnodeClientError::QuorumNotReached {
                acked: 0,
                need: 1,
                last_error: "down".into(),
                last_status_code: None,
            }
        ));
        assert!(is_gpu_fallback_eligible(&SnodeClientError::Timeout(100)));
        assert!(is_gpu_fallback_eligible(&SnodeClientError::Handshake(
            "reset".into()
        )));
        assert!(is_gpu_fallback_eligible(&SnodeClientError::Rpc {
            code: 0x0002,
            message: "rdma failed".into(),
        }));

        assert!(!is_gpu_fallback_eligible(&SnodeClientError::Rpc {
            code: morze_snode_client::CODE_NOT_FOUND,
            message: "missing".into(),
        }));
        assert!(!is_gpu_fallback_eligible(&SnodeClientError::Rpc {
            code: morze_snode_client::CODE_SEALED,
            message: "sealed".into(),
        }));
        assert!(!is_gpu_fallback_eligible(&SnodeClientError::Rpc {
            code: morze_snode_client::CODE_OFFSET_MISMATCH,
            message: "offset".into(),
        }));
        assert!(!is_gpu_fallback_eligible(&SnodeClientError::Placement(
            cnode::placement::PlacementError::InsufficientDrives { need: 5, got: 2 }
        )));
    }
}
