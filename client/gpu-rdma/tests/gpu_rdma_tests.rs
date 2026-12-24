use std::fs;
use std::os::unix::fs::symlink;
use std::os::unix::io::RawFd;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use morze_gpu_rdma::{
    gpu_mr_pool_leak_count, normalize_pci_bdf, select_closest_rdma_device_in, validate_stage_len,
    CudaDriver, CudaError, GpuDeviceBuffer, GpuMrPool, GpuRdmaError, GpuRdmaMode,
    GpuRegistrationKind, PinnedHostBuffer, MAX_GPU_STAGE_BYTES,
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
    assert_eq!(pool.current_bytes(), 0);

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
    let mut pool = GpuMrPool::with_capacity(GpuRdmaMode::Strict, 2).with_peermem_fallback(true);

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
    assert_eq!(pool.current_bytes(), 4096);

    // SAFETY: `b2` remains alive and unmoved for the duration of the test.
    let _s2 = unsafe { pool.register(&mut backend, None, p2, b2.len()) }.unwrap();
    assert_eq!(pool.len(), 2);
    assert_eq!(pool.current_bytes(), 8192);

    // Overflowing capacity evicts the LRU entry (p1) while keeping len == 2.
    // SAFETY: `b3` remains alive and unmoved for the duration of the test.
    let _s3 = unsafe { pool.register(&mut backend, None, p3, b3.len()) }.unwrap();
    assert_eq!(pool.len(), 2);
    assert_eq!(pool.current_bytes(), 8192);
    assert_eq!(pool.evict(&mut backend, p1).unwrap(), 0);
    assert_eq!(pool.evict(&mut backend, p2).unwrap(), 1);
    assert_eq!(pool.len(), 1);
    assert_eq!(pool.current_bytes(), 4096);

    pool.deregister_all(&mut backend).unwrap();
    assert!(pool.is_empty());
    assert_eq!(pool.current_bytes(), 0);
}

#[test]
fn pool_generation_key_prevents_stale_rkey_alias() {
    let mut backend = MockRdmaBackend::new();
    let mut pool = GpuMrPool::new(GpuRdmaMode::Strict).with_peermem_fallback(true);
    let buf = vec![7u8; 4096];
    let ptr = buf.as_ptr() as u64;

    // SAFETY: `buf` remains alive and unmoved for the duration of the test.
    let gen1 = unsafe { pool.register_gen(&mut backend, None, ptr, buf.len(), 1) }.unwrap();
    let gen1_hit = unsafe { pool.register_gen(&mut backend, None, ptr, buf.len(), 1) }.unwrap();
    assert_eq!(gen1.rkey, gen1_hit.rkey, "same generation must hit cache");

    // Reusing the same (dev_ptr, len) with a new generation must NOT return gen1's rkey.
    let gen2 = unsafe { pool.register_gen(&mut backend, None, ptr, buf.len(), 2) }.unwrap();
    assert_ne!(
        gen1.rkey, gen2.rkey,
        "new generation must register fresh MR instead of aliasing stale rkey"
    );
    assert_eq!(pool.len(), 2);
    assert_eq!(pool.current_bytes(), (buf.len() * 2) as u64);

    // Evicting by dev_ptr removes both generations.
    assert_eq!(pool.evict(&mut backend, ptr).unwrap(), 2);
    assert!(pool.is_empty());
    assert_eq!(pool.current_bytes(), 0);
}

#[test]
fn pool_max_bytes_lru_eviction_and_oversized_rejection() {
    let mut backend = MockRdmaBackend::new();
    let mut pool = GpuMrPool::with_max_bytes(GpuRdmaMode::Strict, 8192).with_peermem_fallback(true);

    let b1 = vec![1u8; 4096];
    let b2 = vec![2u8; 4096];
    let b3 = vec![3u8; 4096];
    let big = vec![9u8; 16384];
    let p1 = b1.as_ptr() as u64;
    let p2 = b2.as_ptr() as u64;
    let p3 = b3.as_ptr() as u64;

    // Single registration exceeding max_bytes fails cleanly without caching.
    // SAFETY: `big` stays alive during the call.
    let err = unsafe { pool.register(&mut backend, None, big.as_ptr() as u64, big.len()) }
        .expect_err("registration > max_bytes must fail");
    assert!(matches!(
        err,
        GpuRdmaError::PoolCapacityExceeded {
            requested: 16384,
            current_bytes: 0,
            max_bytes: 8192,
        }
    ));
    assert!(pool.is_empty());

    // Fill pool to 8192 bytes: p1 then p2.
    let s1 = unsafe { pool.register(&mut backend, None, p1, 4096) }.unwrap();
    let _s2 = unsafe { pool.register(&mut backend, None, p2, 4096) }.unwrap();
    assert_eq!(pool.current_bytes(), 8192);

    // Touch p1 so p2 becomes least-recently-used.
    let s1_hit = unsafe { pool.register(&mut backend, None, p1, 4096) }.unwrap();
    assert_eq!(s1_hit.rkey, s1.rkey);

    // Registering p3 evicts LRU p2 while keeping p1.
    let _s3 = unsafe { pool.register(&mut backend, None, p3, 4096) }.unwrap();
    assert_eq!(pool.current_bytes(), 8192);
    assert!(pool.contains_key(p1, 4096, 0));
    assert!(!pool.contains_key(p2, 4096, 0));
    assert!(pool.contains_key(p3, 4096, 0));

    // Pin both remaining entries; inserting p2 must fail cleanly with PoolCapacityExceeded.
    assert!(pool.acquire(p1, 4096, 0).is_some());
    assert!(pool.acquire(p3, 4096, 0).is_some());
    let pinned_err = unsafe { pool.register(&mut backend, None, p2, 4096) }
        .expect_err("must fail when all entries are pinned and max_bytes is full");
    assert!(matches!(
        pinned_err,
        GpuRdmaError::PoolCapacityExceeded {
            requested: 4096,
            current_bytes: 8192,
            max_bytes: 8192,
        }
    ));

    // evict(dev_ptr) refuses to remove a pinned MR.
    let busy_err = pool
        .evict(&mut backend, p1)
        .expect_err("evict must fail when MR has active refs");
    assert!(matches!(
        busy_err,
        GpuRdmaError::MrInUse {
            dev_ptr,
            len: 4096,
            generation: 0,
            active_refs: 1,
        } if dev_ptr == p1
    ));
    assert!(pool.contains_key(p1, 4096, 0));

    // Release and deregister cleanly.
    pool.release(p1, 4096, 0).unwrap();
    pool.release(p3, 4096, 0).unwrap();
    pool.deregister_all(&mut backend).unwrap();
    assert!(pool.is_empty());
    assert_eq!(pool.current_bytes(), 0);
}

#[test]
fn evict_retains_slot_on_dereg_mr_error_and_succeeds_on_retry() {
    let mut backend = MockRdmaBackend::new();
    let mut pool = GpuMrPool::new(GpuRdmaMode::Strict).with_peermem_fallback(true);
    let buf = vec![5u8; 4096];
    let ptr = buf.as_ptr() as u64;

    // SAFETY: `buf` remains alive and unmoved for the duration of the test.
    let slice = unsafe { pool.register_gen(&mut backend, None, ptr, buf.len(), 3) }.unwrap();
    assert_eq!(pool.len(), 1);
    assert_eq!(pool.current_bytes(), 4096);

    // Inject EBUSY on the next dereg_mr call.
    backend.inject_next_dereg_mr_error(16);
    let err = pool
        .evict_key(&mut backend, ptr, buf.len(), 3)
        .expect_err("injected dereg_mr failure must propagate");
    assert!(matches!(err, GpuRdmaError::Rdma(_)));

    // Slot must remain tracked (zero MR leak!) with unchanged byte accounting and rkey.
    assert_eq!(pool.len(), 1);
    assert_eq!(pool.current_bytes(), 4096);
    assert!(pool.contains_key(ptr, buf.len(), 3));
    let cached = unsafe { pool.register_gen(&mut backend, None, ptr, buf.len(), 3) }.unwrap();
    assert_eq!(cached.rkey, slice.rkey);

    // Inject EBUSY again and verify `evict(dev_ptr)` also retains the slot.
    backend.inject_next_dereg_mr_error(16);
    assert!(pool.evict(&mut backend, ptr).is_err());
    assert!(pool.contains_key(ptr, buf.len(), 3));
    assert_eq!(pool.current_bytes(), 4096);

    // Retry succeeds and removes the slot cleanly.
    assert_eq!(pool.evict(&mut backend, ptr).unwrap(), 1);
    assert!(pool.is_empty());
    assert_eq!(pool.current_bytes(), 0);
}

#[test]
fn deregister_all_retains_failed_entries_for_retry() {
    let mut backend = MockRdmaBackend::new();
    let mut pool = GpuMrPool::new(GpuRdmaMode::Strict).with_peermem_fallback(true);
    let b1 = vec![1u8; 4096];
    let b2 = vec![2u8; 4096];
    let p1 = b1.as_ptr() as u64;
    let p2 = b2.as_ptr() as u64;

    unsafe {
        pool.register(&mut backend, None, p1, b1.len()).unwrap();
        pool.register(&mut backend, None, p2, b2.len()).unwrap();
    }
    assert_eq!(pool.len(), 2);

    backend.inject_next_dereg_mr_error(16);
    assert!(pool.deregister_all(&mut backend).is_err());
    assert_eq!(
        pool.len(),
        1,
        "only the entry that deregistered cleanly may be removed"
    );
    assert_eq!(pool.current_bytes(), 4096);

    // Retry clears the remaining tracked MR without leaking it.
    pool.deregister_all(&mut backend).unwrap();
    assert!(pool.is_empty());
    assert_eq!(pool.current_bytes(), 0);
}

#[test]
fn staging_rejects_usize_max_and_over_cap_without_allocating() {
    assert!(matches!(
        validate_stage_len(usize::MAX),
        Err(CudaError::StagingTooLarge {
            requested: usize::MAX,
            max: MAX_GPU_STAGE_BYTES,
        })
    ));
    assert!(matches!(
        validate_stage_len(MAX_GPU_STAGE_BYTES + 1),
        Err(CudaError::StagingTooLarge {
            requested,
            max: MAX_GPU_STAGE_BYTES,
        }) if requested == MAX_GPU_STAGE_BYTES + 1
    ));

    let mut staging = PinnedHostBuffer::new();
    assert!(matches!(
        staging.ensure_len_with_driver(None, usize::MAX),
        Err(CudaError::StagingTooLarge { .. })
    ));
    assert_eq!(staging.capacity(), 0);
    assert!(matches!(
        staging.ensure_len_with_driver(None, MAX_GPU_STAGE_BYTES + 1),
        Err(CudaError::StagingTooLarge { .. })
    ));
    assert_eq!(staging.capacity(), 0);
}

#[test]
fn transient_direct_mr_evicted_on_success_and_error() {
    let mut backend = MockRdmaBackend::new();
    let mut pool = GpuMrPool::new(GpuRdmaMode::Strict).with_peermem_fallback(true);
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
    assert_eq!(pool.evict(&mut backend, ptr).unwrap(), 0);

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
    assert_eq!(pool.evict(&mut backend, ptr).unwrap(), 0);
}

#[test]
fn with_transient_gen_preserves_cached_mr_propagates_dereg_err_and_releases_on_panic() {
    let mut backend = MockRdmaBackend::new();
    let mut pool = GpuMrPool::new(GpuRdmaMode::Strict).with_peermem_fallback(true);
    let cached_buf = vec![1u8; 4096];
    let temp_buf = vec![2u8; 4096];
    let cached_ptr = cached_buf.as_ptr() as u64;
    let temp_ptr = temp_buf.as_ptr() as u64;

    // Pre-register cached_buf at generation 7; with_transient_gen must NOT evict it.
    let cached_slice =
        unsafe { pool.register_gen(&mut backend, None, cached_ptr, cached_buf.len(), 7) }.unwrap();
    let out_rkey = unsafe {
        pool.with_transient_gen(&mut backend, None, cached_ptr, cached_buf.len(), 7, |s| {
            Ok(s.rkey)
        })
    }
    .unwrap();
    assert_eq!(out_rkey, cached_slice.rkey);
    assert!(
        pool.contains_key(cached_ptr, cached_buf.len(), 7),
        "pre-existing cached MR must survive with_transient_gen"
    );
    assert_eq!(pool.active_refs(cached_ptr, cached_buf.len(), 7), Some(0));

    // Panic inside closure: active_refs must be released and newly added MR evicted.
    let panic_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| unsafe {
        let _ = pool.with_transient_gen(&mut backend, None, temp_ptr, temp_buf.len(), 1, |_| {
            panic!("boom inside transient closure");
            #[allow(unreachable_code)]
            Ok(())
        });
    }));
    assert!(panic_res.is_err(), "panic must propagate out of closure");
    assert!(
        !pool.contains_key(temp_ptr, temp_buf.len(), 1),
        "transient MR must be evicted after panic"
    );

    // Pre-existing cached MR panic: active_refs released to 0, still cached.
    let panic_cached = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| unsafe {
        let _ =
            pool.with_transient_gen(&mut backend, None, cached_ptr, cached_buf.len(), 7, |_| {
                panic!("boom on cached MR");
                #[allow(unreachable_code)]
                Ok(())
            });
    }));
    assert!(panic_cached.is_err());
    assert!(pool.contains_key(cached_ptr, cached_buf.len(), 7));
    assert_eq!(pool.active_refs(cached_ptr, cached_buf.len(), 7), Some(0));

    // Injected dereg_mr error during transient cleanup must propagate and retain MR.
    backend.inject_next_dereg_mr_error(16);
    let err = unsafe {
        pool.with_transient_gen(&mut backend, None, temp_ptr, temp_buf.len(), 2, |s| {
            assert_eq!(s.kind, GpuRegistrationKind::Peermem);
            Ok(())
        })
    }
    .expect_err("dereg_mr failure on transient eviction must propagate");
    assert!(matches!(err, GpuRdmaError::Rdma(_)));
    assert!(
        pool.contains_key(temp_ptr, temp_buf.len(), 2),
        "failed transient dereg_mr must leave MR tracked"
    );
    assert_eq!(pool.active_refs(temp_ptr, temp_buf.len(), 2), Some(0));

    // Pointer range overflow must be rejected cleanly.
    let overflow_err = unsafe { pool.register_gen(&mut backend, None, u64::MAX - 16, 64, 0) }
        .expect_err("overflowing dev_ptr + len must fail");
    assert!(matches!(overflow_err, GpuRdmaError::InvalidArgument(_)));

    pool.deregister_all(&mut backend).unwrap();
    assert!(pool.is_empty());
}

#[test]
#[should_panic(expected = "GpuMrPool dropped with 1 registered MR(s) still cached")]
fn gpu_mr_pool_drop_leak_guard_panics_when_non_empty() {
    let before = gpu_mr_pool_leak_count();
    let mut backend = MockRdmaBackend::new();
    let mut pool = GpuMrPool::new(GpuRdmaMode::Strict).with_peermem_fallback(true);
    let buf = vec![0u8; 4096];
    unsafe {
        pool.register(&mut backend, None, buf.as_ptr() as u64, buf.len())
            .unwrap();
    }
    assert_eq!(gpu_mr_pool_leak_count(), before);
    drop(pool);
}

#[test]
#[ignore = "requires live CUDA GPU 0"]
fn cuda_alloc_and_dmabuf_probe() {
    let driver = CudaDriver::load().expect("CUDA driver must load");
    driver.init().expect("cuInit failed");
    let dev = driver.device_get(0).expect("CUDA device 0 required");
    driver
        .ensure_current_context(0)
        .expect("CUDA context init failed");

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
#[ignore = "requires live CUDA GPU 0"]
fn pinned_host_buffer_roundtrip() {
    let driver = CudaDriver::load().expect("CUDA driver must load");
    driver.init().expect("cuInit failed");
    driver.device_get(0).expect("CUDA device 0 required");
    driver
        .ensure_current_context(0)
        .expect("CUDA context init failed");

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

#[test]
fn peermem_fallback_is_opt_in_default_dmabuf_only() {
    use morze_gpu_rdma::GpuRdmaConfig;

    assert!(!GpuRdmaConfig::default().allow_peermem);

    let mut backend = MockRdmaBackend::new();
    let buf = vec![0xABu8; 4096];
    let ptr = buf.as_ptr() as u64;

    let mut strict_default = GpuMrPool::new(GpuRdmaMode::Strict);
    assert!(!strict_default.allow_peermem());
    let err = unsafe { strict_default.register(&mut backend, None, ptr, buf.len()) }
        .expect_err("default Strict pool must not fall back to peermem");
    assert!(matches!(err, GpuRdmaError::UnsupportedDirectRdma(_)));
    assert!(strict_default.is_empty());

    let mut staging_default = GpuMrPool::new(GpuRdmaMode::AllowHostStaging);
    let slice = unsafe { staging_default.register(&mut backend, None, ptr, buf.len()) }
        .expect("AllowHostStaging must return HostStaged without peermem");
    assert_eq!(slice.kind, GpuRegistrationKind::HostStaged);
    assert_eq!(slice.rkey, 0);
    assert!(staging_default.is_empty());

    let mut opt_in = GpuMrPool::new(GpuRdmaMode::Strict).with_peermem_fallback(true);
    assert!(opt_in.allow_peermem());
    let slice = unsafe { opt_in.register(&mut backend, None, ptr, buf.len()) }
        .expect("opt-in peermem fallback must succeed on MockRdmaBackend");
    assert_eq!(slice.kind, GpuRegistrationKind::Peermem);
    opt_in.deregister_all(&mut backend).unwrap();
    assert!(opt_in.is_empty());
}

#[test]
fn config_defaults_and_transfer_constants() {
    use morze_gpu_rdma::{GpuRdmaConfig, MAX_GPU_STAGE_BYTES, MAX_RDMA_WRITE_CHUNK_BYTES};

    let cfg = GpuRdmaConfig::default();
    assert_eq!(cfg.rdma_port, 1);
    assert_eq!(cfg.rdma_netdev, None);
    assert!(!cfg.allow_peermem);
    assert_eq!(MAX_GPU_STAGE_BYTES, 64 * 1024 * 1024);
    assert_eq!(MAX_RDMA_WRITE_CHUNK_BYTES, 1024 * 1024);
}
