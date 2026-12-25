use std::fs;
use std::os::unix::fs::symlink;
use std::os::unix::io::RawFd;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use morze_gpu_rdma::{
    normalize_pci_bdf, select_closest_rdma_device_in, CudaDriver, GpuDeviceBuffer, GpuMrPool,
    GpuRdmaError, GpuRdmaMode, GpuRegistrationKind, PinnedHostBuffer,
};
use morze_rdma::mock::MockRdmaBackend;
use morze_rdma::wire::{RdmaDesc, RdmaEndpointInfo};
use morze_rdma::{
    CqHandle, MrHandle, MrInfo, QpHandle, QpInitConfig, RdmaBackend, RdmaCapabilities, RdmaError,
    WorkCompletion,
};

/// Wrapper around `MockRdmaBackend` that rejects `reg_dmabuf_mr` and `reg_mr`
/// to simulate a host without `dmabuf` or `nvidia-peermem` support.
struct NoDirectRdmaMock {
    inner: MockRdmaBackend,
}

impl NoDirectRdmaMock {
    fn new() -> Self {
        Self {
            inner: MockRdmaBackend::new(),
        }
    }
}

impl RdmaBackend for NoDirectRdmaMock {
    fn capabilities(&self) -> &RdmaCapabilities {
        self.inner.capabilities()
    }

    fn query_gid(&self, port: u8, gid_index: u8) -> Result<[u8; 16], RdmaError> {
        self.inner.query_gid(port, gid_index)
    }

    fn query_port_lid(&self, port: u8) -> Result<u16, RdmaError> {
        self.inner.query_port_lid(port)
    }

    unsafe fn reg_mr(
        &mut self,
        _addr: *mut u8,
        _len: usize,
        _access: u32,
    ) -> Result<MrHandle, RdmaError> {
        Err(RdmaError::NotAvailable("nvidia-peermem unavailable".into()))
    }

    fn reg_dmabuf_mr(
        &mut self,
        _fd: RawFd,
        _offset: u64,
        _len: usize,
        _iova: u64,
        _access: u32,
    ) -> Result<MrHandle, RdmaError> {
        Err(RdmaError::NotAvailable("dmabuf unavailable".into()))
    }

    fn dereg_mr(&mut self, mr: MrHandle) -> Result<(), RdmaError> {
        self.inner.dereg_mr(mr)
    }

    fn create_cq(&mut self, depth: u32, use_comp_channel: bool) -> Result<CqHandle, RdmaError> {
        self.inner.create_cq(depth, use_comp_channel)
    }

    fn destroy_cq(&mut self, cq: CqHandle) -> Result<(), RdmaError> {
        self.inner.destroy_cq(cq)
    }

    fn create_qp(
        &mut self,
        send_cq: CqHandle,
        recv_cq: CqHandle,
        cfg: &QpInitConfig,
    ) -> Result<QpHandle, RdmaError> {
        self.inner.create_qp(send_cq, recv_cq, cfg)
    }

    fn modify_qp_init(
        &mut self,
        qp: QpHandle,
        port: u8,
        pkey_index: u16,
        access: u32,
    ) -> Result<(), RdmaError> {
        self.inner.modify_qp_init(qp, port, pkey_index, access)
    }

    fn modify_qp_rtr(
        &mut self,
        qp: QpHandle,
        port: u8,
        remote: &RdmaEndpointInfo,
        local_gid_index: u8,
    ) -> Result<(), RdmaError> {
        self.inner
            .modify_qp_rtr(qp, port, remote, local_gid_index)
    }

    fn modify_qp_rts(
        &mut self,
        qp: QpHandle,
        sq_psn: u32,
        timeout: u8,
        retry_cnt: u8,
        rnr_retry: u8,
        max_rd_atomic: u8,
    ) -> Result<(), RdmaError> {
        self.inner
            .modify_qp_rts(qp, sq_psn, timeout, retry_cnt, rnr_retry, max_rd_atomic)
    }

    fn destroy_qp(&mut self, qp: QpHandle) -> Result<(), RdmaError> {
        self.inner.destroy_qp(qp)
    }

    fn post_rdma_write(
        &mut self,
        qp: QpHandle,
        wr_id: u64,
        local: &MrInfo,
        local_offset: usize,
        len: usize,
        remote: &RdmaDesc,
        signaled: bool,
    ) -> Result<(), RdmaError> {
        self.inner
            .post_rdma_write(qp, wr_id, local, local_offset, len, remote, signaled)
    }

    fn post_rdma_read(
        &mut self,
        qp: QpHandle,
        wr_id: u64,
        local: &MrInfo,
        local_offset: usize,
        len: usize,
        remote: &RdmaDesc,
        signaled: bool,
    ) -> Result<(), RdmaError> {
        self.inner
            .post_rdma_read(qp, wr_id, local, local_offset, len, remote, signaled)
    }

    fn poll_cq_into(
        &mut self,
        cq: CqHandle,
        out: &mut Vec<WorkCompletion>,
        max_entries: usize,
    ) -> Result<usize, RdmaError> {
        self.inner.poll_cq_into(cq, out, max_entries)
    }

    fn req_notify_cq(&mut self, cq: CqHandle, solicited_only: bool) -> Result<(), RdmaError> {
        self.inner.req_notify_cq(cq, solicited_only)
    }

    fn comp_channel_fd(&self, cq: CqHandle) -> Option<RawFd> {
        self.inner.comp_channel_fd(cq)
    }
}

fn temp_dir(label: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "morze-gpu-rdma-{label}-{}-{nanos}",
        std::process::id()
    ));
    fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn normalize_pci_bdf_handles_4_and_8_digit_domains() {
    assert_eq!(
        normalize_pci_bdf("0000:01:00.0"),
        Some("0000:01:00.0".into())
    );
    assert_eq!(
        normalize_pci_bdf("00000000:01:00.0"),
        Some("0000:01:00.0".into())
    );
    assert_eq!(
        normalize_pci_bdf("0000:AF:00.1"),
        Some("0000:af:00.1".into())
    );
    assert_eq!(normalize_pci_bdf("not-a-bdf"), None);
}

#[test]
fn affinity_selects_closest_rdma_device_by_pci_topology() {
    let root = temp_dir("affinity");
    let ib_root = root.join("class/infiniband");
    let pci_devices = root.join("bus/pci/devices");
    fs::create_dir_all(&ib_root).unwrap();
    fs::create_dir_all(&pci_devices).unwrap();

    // Two root complexes: pci0000:00 (GPU + mlx5_0) and pci0000:80 (mlx5_1).
    let gpu_dev = root.join("devices/pci0000:00/0000:00:01.0/0000:01:00.0");
    let near_hca = root.join("devices/pci0000:00/0000:00:01.0/0000:01:00.1");
    let far_hca = root.join("devices/pci0000:80/0000:80:02.0/0000:81:00.0");
    fs::create_dir_all(&gpu_dev).unwrap();
    fs::create_dir_all(&near_hca).unwrap();
    fs::create_dir_all(&far_hca).unwrap();

    symlink(&gpu_dev, pci_devices.join("0000:01:00.0")).unwrap();

    let hca_near_dir = ib_root.join("mlx5_0");
    let hca_far_dir = ib_root.join("mlx5_1");
    fs::create_dir_all(&hca_near_dir).unwrap();
    fs::create_dir_all(&hca_far_dir).unwrap();
    symlink(&near_hca, hca_near_dir.join("device")).unwrap();
    symlink(&far_hca, hca_far_dir.join("device")).unwrap();

    let selected = select_closest_rdma_device_in(&ib_root, "00000000:01:00.0");
    assert_eq!(selected.as_deref(), Some("mlx5_0"));

    // Exact BDF match wins when a device shares the exact BDF.
    let exact_dir = ib_root.join("mlx5_exact");
    fs::create_dir_all(&exact_dir).unwrap();
    symlink(&gpu_dev, exact_dir.join("device")).unwrap();
    let selected_exact = select_closest_rdma_device_in(&ib_root, "0000:01:00.0");
    assert_eq!(selected_exact.as_deref(), Some("mlx5_exact"));

    let _ = fs::remove_dir_all(&root);
}

#[test]
fn strict_mode_fails_loudly_without_direct_rdma() {
    let mut backend = NoDirectRdmaMock::new();
    let mut pool = GpuMrPool::new(GpuRdmaMode::Strict);
    // SAFETY: NoDirectRdmaMock rejects registration without dereferencing the pointer.
    let err = unsafe { pool.register(&mut backend, None, 0xdead_beef, 4096) }
        .expect_err("Strict mode must fail when dmabuf and peermem are unavailable");
    assert!(
        matches!(err, GpuRdmaError::UnsupportedDirectRdma(_)),
        "expected UnsupportedDirectRdma, got {err:?}"
    );
    assert!(pool.is_empty());
}

#[test]
fn allow_host_staging_marks_host_staged() {
    let mut backend = NoDirectRdmaMock::new();
    let mut pool = GpuMrPool::new(GpuRdmaMode::AllowHostStaging);
    // SAFETY: NoDirectRdmaMock rejects registration without dereferencing the pointer.
    let slice = unsafe { pool.register(&mut backend, None, 0x1000_0000, 4096) }
        .expect("AllowHostStaging must succeed with explicit HostStaged marker");
    assert_eq!(slice.kind, GpuRegistrationKind::HostStaged);
    assert_eq!(slice.dev_ptr, 0x1000_0000);
    assert_eq!(slice.len, 4096);
    assert_eq!(slice.rkey, 0);
    assert!(pool.is_empty(), "HostStaged entries must never be cached");

    // Second lookup also returns HostStaged without populating the cache.
    // SAFETY: NoDirectRdmaMock rejects registration without dereferencing the pointer.
    let second = unsafe { pool.register(&mut backend, None, 0x1000_0000, 4096) }.unwrap();
    assert_eq!(second, slice);
    assert!(pool.is_empty());
    pool.deregister_all(&mut backend).unwrap();
}

#[test]
fn pool_evict_and_bounded_capacity() {
    let mut backend = MockRdmaBackend::new();
    let mut pool = GpuMrPool::with_capacity(GpuRdmaMode::Strict, 2);

    let b1 = vec![1u8; 4096];
    let b2 = vec![2u8; 4096];
    let b3 = vec![3u8; 4096];
    let p1 = b1.as_ptr() as u64;
    let p2 = b2.as_ptr() as u64;
    let p3 = b3.as_ptr() as u64;

    // SAFETY: `b1`, `b2`, `b3` remain alive and unmoved for the duration of the test.
    let s1 = unsafe { pool.register(&mut backend, None, p1, b1.len()) }.unwrap();
    assert_eq!(s1.kind, GpuRegistrationKind::Peermem);
    assert_eq!(pool.len(), 1);

    // SAFETY: `b2` remains alive and unmoved for the duration of the test.
    let _s2 = unsafe { pool.register(&mut backend, None, p2, b2.len()) }.unwrap();
    assert_eq!(pool.len(), 2);

    // Overflowing capacity evicts the oldest entry (p1) while keeping len == 2.
    // SAFETY: `b3` remains alive and unmoved for the duration of the test.
    let _s3 = unsafe { pool.register(&mut backend, None, p3, b3.len()) }.unwrap();
    assert_eq!(pool.len(), 2);
    assert!(!pool.evict(&mut backend, p1, b1.len()).unwrap());
    assert!(pool.evict(&mut backend, p2, b2.len()).unwrap());
    assert_eq!(pool.len(), 1);

    pool.deregister_all(&mut backend).unwrap();
    assert!(pool.is_empty());
}

#[test]
fn transient_direct_mr_evicted_on_success_and_error() {
    let mut backend = MockRdmaBackend::new();
    let mut pool = GpuMrPool::new(GpuRdmaMode::Strict);
    let buf = vec![42u8; 4096];
    let ptr = buf.as_ptr() as u64;

    // SAFETY: `buf` remains alive and unmoved for the duration of `with_transient`.
    let kind = unsafe {
        pool.with_transient(&mut backend, None, ptr, buf.len(), |slice| {
            assert_eq!(slice.kind, GpuRegistrationKind::Peermem);
            assert_ne!(slice.rkey, 0);
            Ok(slice.kind)
        })
    }
    .unwrap();
    assert_eq!(kind, GpuRegistrationKind::Peermem);
    assert!(pool.is_empty(), "transient MR must be evicted on success");
    assert!(!pool.evict(&mut backend, ptr, buf.len()).unwrap());

    // SAFETY: `buf` remains alive and unmoved for the duration of `with_transient`.
    let err = unsafe {
        pool.with_transient::<_, (), _>(&mut backend, None, ptr, buf.len(), |slice| {
            assert_eq!(slice.kind, GpuRegistrationKind::Peermem);
            Err(GpuRdmaError::InvalidArgument("injected op failure".into()))
        })
    }
    .expect_err("op error must propagate");
    assert!(matches!(err, GpuRdmaError::InvalidArgument(_)));
    assert!(pool.is_empty(), "transient MR must be evicted on error");
    assert!(!pool.evict(&mut backend, ptr, buf.len()).unwrap());
}

#[test]
fn cuda_alloc_and_dmabuf_probe() {
    let driver = match CudaDriver::load() {
        Ok(d) => d,
        Err(e) => {
            eprintln!("skipping cuda_alloc_and_dmabuf_probe: {e}");
            return;
        }
    };
    if let Err(e) = driver.init() {
        eprintln!("skipping cuda_alloc_and_dmabuf_probe: cuInit failed: {e}");
        return;
    }
    let dev = match driver.device_get(0) {
        Ok(d) => d,
        Err(e) => {
            eprintln!("skipping cuda_alloc_and_dmabuf_probe: no GPU 0: {e}");
            return;
        }
    };
    if let Err(e) = driver.ensure_current_context(0) {
        eprintln!("skipping cuda_alloc_and_dmabuf_probe: context init failed: {e}");
        return;
    }

    let bdf = driver.device_pci_bus_id(dev).expect("device_pci_bus_id");
    assert!(normalize_pci_bdf(&bdf).is_some(), "unexpected BDF: {bdf}");

    let len = 64 * 1024;
    let buf = GpuDeviceBuffer::alloc(driver.clone(), len).expect("cuMemAlloc_v2");
    driver
        .ensure_device_pointer(buf.as_ptr())
        .expect("pointer must be CU_MEMORYTYPE_DEVICE");

    let src: Vec<u8> = (0..len).map(|i| (i * 31 + 7) as u8).collect();
    let mut dst = vec![0u8; len];
    buf.copy_from_host(&src, 0).expect("HtoD round-trip");
    buf.copy_to_host(&mut dst, 0).expect("DtoH round-trip");
    assert_eq!(src, dst, "GPU VRAM round-trip mismatch");

    // Probe dmabuf export (may be unsupported on some driver/kernel configs).
    match driver.export_dmabuf_fd(buf.as_ptr(), len) {
        Ok(fd) => {
            use std::os::unix::io::FromRawFd;
            let _f = unsafe { fs::File::from_raw_fd(fd) };
            eprintln!("dmabuf export succeeded for {len} bytes on GPU {bdf}");
        }
        Err(e) => {
            eprintln!("dmabuf export unavailable on GPU {bdf}: {e}");
        }
    }
}

#[test]
fn pinned_host_buffer_roundtrip() {
    let driver = match CudaDriver::load() {
        Ok(d) => d,
        Err(e) => {
            eprintln!("skipping pinned_host_buffer_roundtrip: {e}");
            return;
        }
    };
    if let Err(e) = driver.init() {
        eprintln!("skipping pinned_host_buffer_roundtrip: cuInit failed: {e}");
        return;
    }
    if let Err(e) = driver.device_get(0) {
        eprintln!("skipping pinned_host_buffer_roundtrip: no GPU 0: {e}");
        return;
    }
    if let Err(e) = driver.ensure_current_context(0) {
        eprintln!("skipping pinned_host_buffer_roundtrip: context init failed: {e}");
        return;
    }

    let mut staging = PinnedHostBuffer::new();
    assert!(staging.is_empty());
    assert_eq!(staging.len(), 0);

    let initial_len = 64 * 1024;
    staging.ensure_len(&driver, initial_len).unwrap();
    assert_eq!(staging.len(), initial_len);
    if driver.has_host_alloc() {
        assert!(
            staging.is_pinned(),
            "expected CUDA pinned backing when cuMemHostAlloc is available"
        );
    }

    let pattern: Vec<u8> = (0..initial_len).map(|i| (i * 17 + 3) as u8).collect();
    staging.as_mut_slice().copy_from_slice(&pattern);

    let gpu_buf = GpuDeviceBuffer::alloc(driver.clone(), 256 * 1024).expect("cuMemAlloc_v2");
    unsafe {
        driver
            .memcpy_htod_async(gpu_buf.as_ptr(), staging.as_slice(), 0)
            .expect("pinned HtoD");
    }
    driver.stream_synchronize(0).expect("sync after HtoD");

    staging.as_mut_slice().fill(0);
    unsafe {
        driver
            .memcpy_dtoh_async(staging.as_mut_slice(), gpu_buf.as_ptr(), 0)
            .expect("pinned DtoH");
    }
    driver.stream_synchronize(0).expect("sync after DtoH");
    assert_eq!(staging.as_slice(), pattern.as_slice());

    // Grow staging buffer and verify a second HtoD/DtoH round-trip.
    let grown_len = 256 * 1024;
    staging.ensure_len(&driver, grown_len).unwrap();
    assert_eq!(staging.len(), grown_len);
    let grown_pattern: Vec<u8> = (0..grown_len).map(|i| (i * 29 + 11) as u8).collect();
    staging.as_mut_slice().copy_from_slice(&grown_pattern);
    unsafe {
        driver
            .memcpy_htod_async(gpu_buf.as_ptr(), staging.as_slice(), 0)
            .expect("grown pinned HtoD");
    }
    driver.stream_synchronize(0).expect("sync after grown HtoD");
    staging.as_mut_slice().fill(0);
    unsafe {
        driver
            .memcpy_dtoh_async(staging.as_mut_slice(), gpu_buf.as_ptr(), 0)
            .expect("grown pinned DtoH");
    }
    driver.stream_synchronize(0).expect("sync after grown DtoH");
    assert_eq!(staging.as_slice(), grown_pattern.as_slice());

    staging.ensure_len(&driver, 0).unwrap();
    assert!(staging.is_empty());
}
