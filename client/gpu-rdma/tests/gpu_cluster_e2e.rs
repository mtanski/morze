//! Live end-to-end integration test exercising real CUDA GPU VRAM <-> `cnode` +
//! 3 disk-backed `snode --device` + `lfsnode` through `GpuFsClient`.
//!
//! Skips cleanly if `libcuda.so.1` / GPU 0 is unavailable or if the required
//! release binaries have not been built under `target/release/`.

use std::fs;
use std::net::{TcpListener, UdpSocket};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cnode::wire::Anchor;
use morze_fs_client::FsClient;
use morze_gpu_rdma::{
    gpu_rdma_available, CudaDriver, GpuDeviceBuffer, GpuFsClient, GpuRdmaConfig, GpuRdmaError,
    GpuRdmaMode, GpuRegistrationKind,
};

const PAYLOAD_LEN: usize = 1024 * 1024;
const READY_TIMEOUT: Duration = Duration::from_secs(30);
const POLL_INTERVAL: Duration = Duration::from_millis(200);

struct ClusterBins {
    cnode: PathBuf,
    snode: PathBuf,
    snode_fsck: PathBuf,
    lfsnode: PathBuf,
    morze_ctl: PathBuf,
}

impl ClusterBins {
    fn locate() -> Option<Self> {
        if let (Ok(cnode), Ok(snode), Ok(snode_fsck), Ok(lfsnode), Ok(morze_ctl)) = (
            std::env::var("MORZE_CNODE_BIN"),
            std::env::var("MORZE_SNODE_BIN"),
            std::env::var("MORZE_FSCK_BIN"),
            std::env::var("MORZE_LFSNODE_BIN"),
            std::env::var("MORZE_CTL_BIN"),
        ) {
            let (cnode, snode, snode_fsck, lfsnode, morze_ctl) = (
                PathBuf::from(cnode),
                PathBuf::from(snode),
                PathBuf::from(snode_fsck),
                PathBuf::from(lfsnode),
                PathBuf::from(morze_ctl),
            );
            if [&cnode, &snode, &snode_fsck, &lfsnode, &morze_ctl]
                .iter()
                .all(|p| p.is_file())
            {
                return Some(Self {
                    cnode,
                    snode,
                    snode_fsck,
                    lfsnode,
                    morze_ctl,
                });
            }
        }
        let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let bin_dir = manifest_dir
            .parent()?
            .parent()?
            .join("target")
            .join("release");
        let cnode = bin_dir.join("cnode");
        let snode = bin_dir.join("snode");
        let snode_fsck = bin_dir.join("snode-fsck");
        let lfsnode = bin_dir.join("lfsnode");
        let morze_ctl = bin_dir.join("morze-ctl");
        for bin in [&cnode, &snode, &snode_fsck, &lfsnode, &morze_ctl] {
            if !bin.is_file() {
                return None;
            }
        }
        Some(Self {
            cnode,
            snode,
            snode_fsck,
            lfsnode,
            morze_ctl,
        })
    }
}

struct TestCluster {
    dir: PathBuf,
    children: Vec<(String, Child)>,
}

impl TestCluster {
    fn new(label: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "morze-gpu-cluster-e2e-{label}-{}-{nanos}",
            std::process::id()
        ));
        fs::create_dir_all(&dir).expect("create temp cluster dir");
        Self {
            dir,
            children: Vec::new(),
        }
    }

    fn spawn(&mut self, name: impl Into<String>, mut cmd: Command) {
        let name = name.into();
        let log_path = self.dir.join(format!("{name}.log"));
        let log_file = fs::File::create(&log_path)
            .unwrap_or_else(|e| panic!("create log file {}: {e}", log_path.display()));
        let stderr_file = log_file.try_clone().expect("clone log file handle");
        cmd.stdin(Stdio::null())
            .stdout(Stdio::from(log_file))
            .stderr(Stdio::from(stderr_file));
        let child = cmd
            .spawn()
            .unwrap_or_else(|e| panic!("failed to spawn {name}: {e}"));
        self.children.push((name, child));
    }

    fn kill_child(&mut self, name: &str) {
        let Some(pos) = self.children.iter().position(|(n, _)| n == name) else {
            panic!("child {name:?} not found");
        };
        let (n, mut child) = self.children.remove(pos);
        let _ = child.kill();
        if let Err(e) = child.wait() {
            eprintln!("warning: waiting on {n} failed: {e}");
        }
    }

    fn stop_children(&mut self) {
        // Stop in reverse startup order: lfsnode, snodes, cnode.
        while let Some((name, mut child)) = self.children.pop() {
            let _ = child.kill();
            let status = child.wait();
            if let Err(e) = status {
                eprintln!("warning: waiting on {name} failed: {e}");
            }
        }
    }

    fn dump_logs(&self) {
        for (name, _) in &self.children {
            let log_path = self.dir.join(format!("{name}.log"));
            if let Ok(contents) = fs::read_to_string(&log_path) {
                eprintln!("--- {name} log ({}) ---\n{contents}", log_path.display());
            }
        }
    }
}

impl Drop for TestCluster {
    fn drop(&mut self) {
        self.stop_children();
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn free_tcp_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral TCP port");
    listener.local_addr().expect("TCP local_addr").port()
}

fn free_udp_port() -> u16 {
    let socket = UdpSocket::bind("127.0.0.1:0").expect("bind ephemeral UDP port");
    socket.local_addr().expect("UDP local_addr").port()
}

fn run_checked(mut cmd: Command, desc: &str) -> String {
    let output = cmd
        .output()
        .unwrap_or_else(|e| panic!("{desc}: spawn failed: {e}"));
    if !output.status.success() {
        panic!(
            "{desc} failed (status={}):\nstdout: {}\nstderr: {}",
            output.status,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        );
    }
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn ctl_output(ctl: &Path, anchor: &Path, args: &[&str]) -> Option<String> {
    let output = Command::new(ctl)
        .arg("--anchor")
        .arg(anchor)
        .args(args)
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    Some(String::from_utf8_lossy(&output.stdout).into_owned())
}

fn wait_until<F>(desc: &str, timeout: Duration, mut pred: F) -> bool
where
    F: FnMut() -> bool,
{
    let deadline = Instant::now() + timeout;
    loop {
        if pred() {
            return true;
        }
        if Instant::now() >= deadline {
            eprintln!("timed out waiting for: {desc}");
            return false;
        }
        thread::sleep(POLL_INTERVAL);
    }
}

#[test]
fn gpu_cluster_e2e_roundtrip_and_strict_mode() {
    assert!(gpu_rdma_available(), "libcuda.so.1 unavailable");
    let bins = ClusterBins::locate()
        .expect("cluster binaries missing (build release binaries or run via Bazel)");

    let cuda = CudaDriver::load().expect("CUDA driver load failed");
    cuda.init().expect("cuInit failed");
    let dev = cuda.device_get(0).expect("CUDA device 0 required");
    cuda.ensure_current_context(0)
        .expect("CUDA context init failed");
    let gpu_bdf = cuda.device_pci_bus_id(dev).expect("device_pci_bus_id");
    eprintln!("gpu_cluster_e2e: using CUDA device 0 at {gpu_bdf}");

    let mut cluster = TestCluster::new("gpu");
    let anchor_path = cluster.dir.join("anchor.json");
    let cnode_data = cluster.dir.join("cnode-1.redb");

    // 1. Initialize and start single-node cnode.
    let cnode_port = free_tcp_port();
    let cnode_addr = format!("127.0.0.1:{cnode_port}");
    let peer_arg = format!("1={cnode_addr}");
    let mut init_cmd = Command::new(&bins.cnode);
    init_cmd
        .args(["init", "--peers", &peer_arg, "--out"])
        .arg(&anchor_path);
    run_checked(init_cmd, "cnode init");

    let mut cnode_cmd = Command::new(&bins.cnode);
    cnode_cmd
        .args(["serve", "--id", "1", "--anchor"])
        .arg(&anchor_path)
        .arg("--data")
        .arg(&cnode_data)
        .args(["--bind", &cnode_addr]);
    cluster.spawn("cnode-1", cnode_cmd);

    if !wait_until("cnode leader election", READY_TIMEOUT, || {
        ctl_output(&bins.morze_ctl, &anchor_path, &["status", "--json"]).is_some_and(|s| {
            s.contains("\"leader_id\"")
                && !s.contains("\"leader_id\": null")
                && !s.contains("\"leader_id\":null")
        })
    }) {
        cluster.dump_logs();
        panic!("cnode did not elect a leader in time");
    }

    // 2. Format 3 extent images and start 3 disk-backed snodes.
    let mut images = Vec::with_capacity(3);
    for i in 1..=3u64 {
        let img = cluster.dir.join(format!("snode-{i}.img"));
        let mut fmt_cmd = Command::new(&bins.snode_fsck);
        fmt_cmd
            .arg("format-extent")
            .arg(&img)
            .args([
                "--class",
                "nvme",
                "--shards",
                "4",
                "--unit-mib",
                "4",
                "--units",
                "32",
                "--meta-mib",
                "16",
            ]);
        run_checked(fmt_cmd, &format!("snode-fsck format-extent snode-{i}"));
        images.push(img);

        let port = free_udp_port();
        let mut snode_cmd = Command::new(&bins.snode);
        snode_cmd
            .arg("--device")
            .arg(images.last().unwrap())
            .args([
                "--lanes",
                "1",
                "--device-flush",
                "durable",
                "--durable-commit-ms",
                "2",
                "--bind-ip",
                "127.0.0.1",
                "--port",
                &port.to_string(),
                "--cnode-anchor",
            ])
            .arg(&anchor_path)
            .args(["--node-id", &i.to_string(), "--rack", &format!("rack-{i}")]);
        cluster.spawn(format!("snode-{i}"), snode_cmd);
    }

    if !wait_until("3 snodes registered", READY_TIMEOUT, || {
        ctl_output(&bins.morze_ctl, &anchor_path, &["node", "list", "--json"])
            .is_some_and(|s| s.matches("\"node_id\"").count() >= 3)
    }) {
        cluster.dump_logs();
        panic!("3 snodes did not register with cnode in time");
    }

    // 3. Create pool 1 (rep:3:2), start lfsnode, initialize FS root.
    let mut pool_cmd = Command::new(&bins.morze_ctl);
    pool_cmd
        .arg("--anchor")
        .arg(&anchor_path)
        .args([
            "pool",
            "create",
            "--id",
            "1",
            "--name",
            "default",
            "--domain",
            "rack",
            "--rep",
            "rep:3:2",
            "--allowed",
            "rep:3:2",
        ]);
    run_checked(pool_cmd, "morze-ctl pool create 1");

    let lfs_port = free_udp_port();
    let mut lfs_cmd = Command::new(&bins.lfsnode);
    lfs_cmd
        .args([
            "--id",
            "1",
            "--bind",
            &format!("127.0.0.1:{lfs_port}"),
            "--cnode-anchor",
        ])
        .arg(&anchor_path)
        .args(["--lease-ttl-ms", "4000"]);
    cluster.spawn("lfsnode-1", lfs_cmd);

    let mut fs_init_cmd = Command::new(&bins.morze_ctl);
    fs_init_cmd
        .arg("--anchor")
        .arg(&anchor_path)
        .args(["fs", "init", "--meta-pool", "1"]);
    run_checked(fs_init_cmd, "morze-ctl fs init --meta-pool 1");

    if !wait_until("lfsnode root shard lease", READY_TIMEOUT, || {
        ctl_output(&bins.morze_ctl, &anchor_path, &["fs", "ls", "/"]).is_some()
            && ctl_output(&bins.morze_ctl, &anchor_path, &["fs", "shards", "--json"]).is_some_and(
                |s| {
                    s.contains("\"leader_lfsnode\"")
                        && !s.contains("\"leader_lfsnode\": null")
                        && !s.contains("\"leader_lfsnode\":null")
                },
            )
    }) {
        cluster.dump_logs();
        panic!("lfsnode did not acquire root shard lease in time");
    }

    // 4. Allocate two 1 MiB device buffers on the real GPU and upload a pattern.
    let src_gpu = GpuDeviceBuffer::alloc(cuda.clone(), PAYLOAD_LEN).expect("alloc src_gpu");
    let dst_gpu = GpuDeviceBuffer::alloc(cuda.clone(), PAYLOAD_LEN).expect("alloc dst_gpu");
    cuda.ensure_device_pointer(src_gpu.as_ptr())
        .expect("src_gpu must be device memory");
    cuda.ensure_device_pointer(dst_gpu.as_ptr())
        .expect("dst_gpu must be device memory");

    let expected: Vec<u8> = (0..PAYLOAD_LEN)
        .map(|i| ((i.wrapping_mul(131) ^ (i >> 7).wrapping_mul(17)) & 0xff) as u8)
        .collect();
    let zeros = vec![0u8; PAYLOAD_LEN];
    unsafe {
        cuda.memcpy_htod_async(src_gpu.as_ptr(), &expected, 0)
            .expect("upload expected pattern to GPU");
        cuda.memcpy_htod_async(dst_gpu.as_ptr(), &zeros, 0)
            .expect("zero dst_gpu");
    }
    cuda.stream_synchronize(0).expect("stream_synchronize");

    let anchor = Anchor::load(&anchor_path).expect("load anchor.json");

    // 5. Strict mode must fail loudly rather than silently staging.
    let strict_fs = FsClient::from_anchor(&anchor).expect("FsClient::from_anchor (strict)");
    let mut strict_gpu = GpuFsClient::new(
        strict_fs,
        GpuRdmaConfig {
            mode: GpuRdmaMode::Strict,
            ..Default::default()
        },
    )
    .expect("GpuFsClient::new (strict)");

    let write_err = unsafe {
        strict_gpu.write_from_gpu("/gpu/e2e_strict.bin", src_gpu.as_ptr(), PAYLOAD_LEN, 0)
    }
    .expect_err("Strict write_from_gpu must fail without direct GPUDirect RDMA");
    assert!(
        matches!(write_err, GpuRdmaError::UnsupportedDirectRdma(_)),
        "expected UnsupportedDirectRdma on strict write, got {write_err:?}"
    );

    let read_err = unsafe {
        strict_gpu.read_file_into_gpu("/gpu/e2e_strict.bin", dst_gpu.as_ptr(), PAYLOAD_LEN, 0)
    }
    .expect_err("Strict read_file_into_gpu must fail without direct GPUDirect RDMA");
    assert!(
        matches!(read_err, GpuRdmaError::UnsupportedDirectRdma(_)),
        "expected UnsupportedDirectRdma on strict read, got {read_err:?}"
    );
    strict_gpu.close().unwrap();
    eprintln!("gpu_cluster_e2e: Strict mode correctly returned UnsupportedDirectRdma");

    // 6. AllowHostStaging mode: write 1 MiB from GPU, read back to dst_gpu, verify bytes.
    let staging_fs = FsClient::from_anchor(&anchor).expect("FsClient::from_anchor (staging)");
    let mut staging_gpu = GpuFsClient::new(
        staging_fs,
        GpuRdmaConfig {
            mode: GpuRdmaMode::AllowHostStaging,
            ..Default::default()
        },
    )
    .expect("GpuFsClient::new (staging)");

    staging_gpu
        .inner_mut()
        .mkdir("/gpu", None)
        .expect("mkdir /gpu");
    staging_gpu
        .inner_mut()
        .create("/gpu/e2e_1m.bin", None)
        .expect("create /gpu/e2e_1m.bin");

    let (written, write_kind) = unsafe {
        staging_gpu.write_from_gpu("/gpu/e2e_1m.bin", src_gpu.as_ptr(), PAYLOAD_LEN, 0)
    }
    .expect("AllowHostStaging write_from_gpu");
    assert_eq!(written, PAYLOAD_LEN as u64, "written byte count mismatch");
    assert_eq!(
        write_kind,
        GpuRegistrationKind::HostStaged,
        "expected HostStaged write kind"
    );

    let (read_bytes, read_kind) = unsafe {
        staging_gpu.read_file_into_gpu("/gpu/e2e_1m.bin", dst_gpu.as_ptr(), PAYLOAD_LEN, 0)
    }
    .expect("AllowHostStaging read_file_into_gpu");
    assert_eq!(read_bytes, PAYLOAD_LEN, "read byte count mismatch");
    assert_eq!(
        read_kind,
        GpuRegistrationKind::HostStaged,
        "expected HostStaged read kind"
    );

    let mut actual = vec![0u8; PAYLOAD_LEN];
    unsafe {
        cuda.memcpy_dtoh_async(&mut actual, dst_gpu.as_ptr(), 0)
            .expect("download actual pattern from GPU");
    }
    cuda.stream_synchronize(0).expect("stream_synchronize");
    assert_eq!(actual, expected, "1 MiB GPU VRAM round-trip mismatch");
    eprintln!("gpu_cluster_e2e: 1 MiB AllowHostStaging round-trip verified byte-for-byte");

    // 6a. GpuReadHandle (zero lfsnode RPCs on read) + cached repeated read_file_into_gpu.
    let read_handle = staging_gpu
        .open_read("/gpu/e2e_1m.bin")
        .expect("GpuFsClient::open_read");
    assert_eq!(read_handle.size(), PAYLOAD_LEN as u64);
    let (h_bytes, h_kind) = unsafe {
        read_handle.read_at_into_gpu(&mut staging_gpu, 0, dst_gpu.as_ptr(), PAYLOAD_LEN, 0)
    }
    .expect("GpuReadHandle::read_at_into_gpu");
    assert_eq!(h_bytes, PAYLOAD_LEN);
    assert_eq!(h_kind, GpuRegistrationKind::HostStaged);
    unsafe {
        cuda.memcpy_dtoh_async(&mut actual, dst_gpu.as_ptr(), 0)
            .expect("download handle pattern from GPU");
    }
    cuda.stream_synchronize(0).expect("stream_synchronize");
    assert_eq!(actual, expected, "GpuReadHandle VRAM read mismatch");

    let (cached_bytes, _) = unsafe {
        staging_gpu.read_file_into_gpu("/gpu/e2e_1m.bin", dst_gpu.as_ptr(), PAYLOAD_LEN, 0)
    }
    .expect("cached read_file_into_gpu");
    assert_eq!(cached_bytes, PAYLOAD_LEN);
    unsafe {
        cuda.memcpy_dtoh_async(&mut actual, dst_gpu.as_ptr(), 0)
            .expect("download cached pattern from GPU");
    }
    cuda.stream_synchronize(0).expect("stream_synchronize");
    assert_eq!(actual, expected, "cached read_file_into_gpu VRAM mismatch");
    eprintln!("gpu_cluster_e2e: GpuReadHandle + sealed-inode cache verified byte-for-byte");

    // 6b. > 64 MiB chunked host-staging round-trip (proves > MAX_GPU_STAGE_BYTES works).
    let large_len: usize = 65 * 1024 * 1024;
    let large_src = GpuDeviceBuffer::alloc(cuda.clone(), large_len).expect("alloc large_src");
    let large_dst = GpuDeviceBuffer::alloc(cuda.clone(), large_len).expect("alloc large_dst");
    let large_expected: Vec<u8> = (0..large_len)
        .map(|i| ((i.wrapping_mul(251) ^ (i >> 12).wrapping_mul(37)) & 0xff) as u8)
        .collect();
    unsafe {
        let mut off = 0usize;
        while off < large_len {
            let chunk = (large_len - off).min(4 * 1024 * 1024);
            cuda.memcpy_htod_async(
                large_src.as_ptr() + off as u64,
                &large_expected[off..off + chunk],
                0,
            )
            .expect("upload large_expected chunk");
            cuda.stream_synchronize(0).expect("sync large upload");
            off += chunk;
        }
    }
    staging_gpu
        .inner_mut()
        .create("/gpu/e2e_65m.bin", None)
        .expect("create /gpu/e2e_65m.bin");
    let (large_written, large_wkind) = unsafe {
        staging_gpu.write_from_gpu("/gpu/e2e_65m.bin", large_src.as_ptr(), large_len, 0)
    }
    .expect("AllowHostStaging 65 MiB write_from_gpu");
    assert_eq!(large_written, large_len as u64);
    assert_eq!(large_wkind, GpuRegistrationKind::HostStaged);

    let (large_read, large_rkind) = unsafe {
        staging_gpu.read_file_into_gpu("/gpu/e2e_65m.bin", large_dst.as_ptr(), large_len, 0)
    }
    .expect("AllowHostStaging 65 MiB read_file_into_gpu");
    assert_eq!(large_read, large_len);
    assert_eq!(large_rkind, GpuRegistrationKind::HostStaged);

    // Spot-check first, middle (64 MiB boundary), and last slices.
    let mid_off = 64 * 1024 * 1024 - 4096;
    for check_off in [0usize, mid_off, large_len - 8192] {
        let mut slice_buf = vec![0u8; 8192];
        unsafe {
            cuda.memcpy_dtoh_async(&mut slice_buf, large_dst.as_ptr() + check_off as u64, 0)
                .expect("download large_dst slice");
        }
        cuda.stream_synchronize(0).expect("sync large download");
        assert_eq!(
            &slice_buf[..],
            &large_expected[check_off..check_off + 8192],
            "65 MiB GPU VRAM mismatch at offset {check_off}"
        );
    }
    staging_gpu.close().unwrap();
    eprintln!("gpu_cluster_e2e: 65 MiB chunked AllowHostStaging round-trip verified OK");

    // 7. Cleanly stop all children and run snode-fsck on all 3 disk images.
    cluster.stop_children();
    for (idx, img) in images.iter().enumerate() {
        let mut fsck_cmd = Command::new(&bins.snode_fsck);
        fsck_cmd.arg("fsck").arg(img);
        let out = run_checked(fsck_cmd, &format!("snode-fsck fsck snode-{}", idx + 1));
        eprintln!(
            "gpu_cluster_e2e: snode-{} fsck OK: {}",
            idx + 1,
            out.trim().replace('\n', " | ")
        );
    }
}

#[test]
fn gpu_cluster_e2e_ec_and_ulrc_recovery_fallback() {
    use cnode::map::ProtectionSpec;
    use morze_ec::{encode_stripe, UniformCauchyLrcCodec, MZEC_HEADER_LEN};
    use morze_gpu_rdma::{recover_missing_spans_on_cpu, GpuSnodeClient, ShardSpan};
    use morze_snode_client::SnodeClient;

    assert!(gpu_rdma_available(), "libcuda.so.1 unavailable");
    let bins = ClusterBins::locate()
        .expect("cluster binaries missing (build release binaries or run via Bazel)");

    let cuda = CudaDriver::load().expect("CUDA driver load failed");
    cuda.init().expect("cuInit failed");
    cuda.device_get(0).expect("CUDA device 0 required");
    cuda.ensure_current_context(0)
        .expect("CUDA context init failed");

    let mut cluster = TestCluster::new("gpu-ec-ulrc");
    let anchor_path = cluster.dir.join("anchor.json");
    let cnode_data = cluster.dir.join("cnode-1.redb");

    // 1. Start single-node cnode.
    let cnode_port = free_tcp_port();
    let cnode_addr = format!("127.0.0.1:{cnode_port}");
    let peer_arg = format!("1={cnode_addr}");
    let mut init_cmd = Command::new(&bins.cnode);
    init_cmd
        .args(["init", "--peers", &peer_arg, "--out"])
        .arg(&anchor_path);
    run_checked(init_cmd, "cnode init");

    let mut cnode_cmd = Command::new(&bins.cnode);
    cnode_cmd
        .args(["serve", "--id", "1", "--anchor"])
        .arg(&anchor_path)
        .arg("--data")
        .arg(&cnode_data)
        .args(["--bind", &cnode_addr]);
    cluster.spawn("cnode-1", cnode_cmd);

    if !wait_until("cnode leader election", READY_TIMEOUT, || {
        ctl_output(&bins.morze_ctl, &anchor_path, &["status", "--json"]).is_some_and(|s| {
            s.contains("\"leader_id\"")
                && !s.contains("\"leader_id\": null")
                && !s.contains("\"leader_id\":null")
        })
    }) {
        cluster.dump_logs();
        panic!("cnode did not elect a leader in time");
    }

    // 2. Start 7 mem-backed snodes in distinct racks (enough for ULRC 4:2:1).
    for i in 1..=7u64 {
        let port = free_udp_port();
        let mut snode_cmd = Command::new(&bins.snode);
        snode_cmd
            .args([
                "--mem",
                "--lanes",
                "1",
                "--bind-ip",
                "127.0.0.1",
                "--port",
                &port.to_string(),
                "--cnode-anchor",
            ])
            .arg(&anchor_path)
            .args(["--node-id", &i.to_string(), "--rack", &format!("rack-{i}")]);
        cluster.spawn(format!("snode-{i}"), snode_cmd);
    }

    if !wait_until("7 snodes registered", READY_TIMEOUT, || {
        ctl_output(&bins.morze_ctl, &anchor_path, &["node", "list", "--json"])
            .is_some_and(|s| s.matches("\"node_id\"").count() >= 7)
    }) {
        cluster.dump_logs();
        panic!("7 snodes did not register with cnode in time");
    }

    // 3. Create meta, EC(4+2), and ULRC(4:2:1) pools; start lfsnode; init FS.
    for args in [
        vec![
            "pool", "create", "--id", "1", "--name", "meta", "--domain", "rack", "--rep",
            "rep:3:2", "--allowed", "rep:3:2", "--is-meta",
        ],
        vec![
            "pool", "create", "--id", "2", "--name", "ec42", "--domain", "rack", "--rep",
            "ec:4:2:4096", "--allowed", "ec:4:2:4096",
        ],
        vec![
            "pool", "create", "--id", "3", "--name", "ulrc421", "--domain", "rack", "--rep",
            "ulrc:4:2:1:4096", "--allowed", "ulrc:4:2:1:4096",
        ],
    ] {
        let mut cmd = Command::new(&bins.morze_ctl);
        cmd.arg("--anchor").arg(&anchor_path).args(&args);
        run_checked(cmd, &format!("morze-ctl {:?}", args));
    }

    let lfs_port = free_udp_port();
    let mut lfs_cmd = Command::new(&bins.lfsnode);
    lfs_cmd
        .args([
            "--id",
            "1",
            "--bind",
            &format!("127.0.0.1:{lfs_port}"),
            "--cnode-anchor",
        ])
        .arg(&anchor_path)
        .args(["--lease-ttl-ms", "4000"]);
    cluster.spawn("lfsnode-1", lfs_cmd);

    let mut fs_init_cmd = Command::new(&bins.morze_ctl);
    fs_init_cmd
        .arg("--anchor")
        .arg(&anchor_path)
        .args(["fs", "init", "--meta-pool", "1"]);
    run_checked(fs_init_cmd, "morze-ctl fs init --meta-pool 1");

    if !wait_until("lfsnode root shard lease", READY_TIMEOUT, || {
        ctl_output(&bins.morze_ctl, &anchor_path, &["fs", "ls", "/"]).is_some()
            && ctl_output(&bins.morze_ctl, &anchor_path, &["fs", "shards", "--json"]).is_some_and(
                |s| {
                    s.contains("\"leader_lfsnode\"")
                        && !s.contains("\"leader_lfsnode\": null")
                        && !s.contains("\"leader_lfsnode\":null")
                },
            )
    }) {
        cluster.dump_logs();
        panic!("lfsnode did not acquire root shard lease in time");
    }

    for args in [
        vec!["fs", "mkdir", "/gpu_ec"],
        vec!["fs", "settings", "/gpu_ec", "--pool", "2", "--rep", "ec:4:2:4096"],
        vec!["fs", "mkdir", "/gpu_ulrc"],
        vec!["fs", "settings", "/gpu_ulrc", "--pool", "3", "--rep", "ulrc:4:2:1:4096"],
    ] {
        let mut cmd = Command::new(&bins.morze_ctl);
        cmd.arg("--anchor").arg(&anchor_path).args(&args);
        run_checked(cmd, &format!("morze-ctl {:?}", args));
    }

    // 4. Allocate real CUDA buffers and populate deterministic 1 MiB pattern.
    let src_gpu = GpuDeviceBuffer::alloc(cuda.clone(), PAYLOAD_LEN).expect("alloc src_gpu");
    let dst_gpu = GpuDeviceBuffer::alloc(cuda.clone(), PAYLOAD_LEN).expect("alloc dst_gpu");
    let expected: Vec<u8> = (0..PAYLOAD_LEN)
        .map(|i| ((i.wrapping_mul(179) ^ (i >> 8).wrapping_mul(29)) & 0xff) as u8)
        .collect();
    let zeros = vec![0u8; PAYLOAD_LEN];
    unsafe {
        cuda.memcpy_htod_async(src_gpu.as_ptr(), &expected, 0)
            .expect("upload expected pattern");
        cuda.memcpy_htod_async(dst_gpu.as_ptr(), &zeros, 0)
            .expect("zero dst_gpu");
    }
    cuda.stream_synchronize(0).expect("stream_synchronize");

    let anchor = Anchor::load(&anchor_path).expect("load anchor.json");

    // 5. Strict mode must reject EC/ULRC writes cleanly without staging.
    let strict_fs = FsClient::from_anchor(&anchor).expect("strict FsClient");
    let mut strict_gpu = GpuFsClient::new(
        strict_fs,
        GpuRdmaConfig {
            mode: GpuRdmaMode::Strict,
            ..Default::default()
        },
    )
    .expect("strict GpuFsClient");
    strict_gpu
        .inner_mut()
        .create("/gpu_ec/weights.bin", None)
        .expect("create /gpu_ec/weights.bin");
    strict_gpu
        .inner_mut()
        .create("/gpu_ulrc/weights.bin", None)
        .expect("create /gpu_ulrc/weights.bin");
    for path in ["/gpu_ec/weights.bin", "/gpu_ulrc/weights.bin"] {
        let err = unsafe { strict_gpu.write_from_gpu(path, src_gpu.as_ptr(), PAYLOAD_LEN, 0) }
            .expect_err("Strict write_from_gpu must fail for EC/ULRC");
        assert!(
            matches!(err, GpuRdmaError::UnsupportedDirectRdma(_)),
            "expected UnsupportedDirectRdma for {path}, got {err:?}"
        );
    }
    strict_gpu.close().unwrap();

    // 6. Write via AllowHostStaging and verify healthy + 1-node-down + 2-node-down reads.
    let staging_fs = FsClient::from_anchor(&anchor).expect("staging FsClient");
    let mut staging_gpu = GpuFsClient::new(
        staging_fs,
        GpuRdmaConfig {
            mode: GpuRdmaMode::AllowHostStaging,
            ..Default::default()
        },
    )
    .expect("staging GpuFsClient");

    for path in ["/gpu_ec/weights.bin", "/gpu_ulrc/weights.bin"] {
        let (written, kind) =
            unsafe { staging_gpu.write_from_gpu(path, src_gpu.as_ptr(), PAYLOAD_LEN, 0) }
                .unwrap_or_else(|e| panic!("write_from_gpu({path}) failed: {e}"));
        assert_eq!(written, PAYLOAD_LEN as u64, "written len mismatch for {path}");
        assert_eq!(kind, GpuRegistrationKind::HostStaged);
    }

    let verify_read_both = |gpu: &mut GpuFsClient, phase: &str| {
        for path in ["/gpu_ec/weights.bin", "/gpu_ulrc/weights.bin"] {
            unsafe {
                cuda.memcpy_htod_async(dst_gpu.as_ptr(), &zeros, 0)
                    .expect("zero dst_gpu");
            }
            cuda.stream_synchronize(0).expect("sync zero");
            let (read_bytes, kind) =
                unsafe { gpu.read_file_into_gpu(path, dst_gpu.as_ptr(), PAYLOAD_LEN, 0) }
                    .unwrap_or_else(|e| panic!("[{phase}] read_file_into_gpu({path}) failed: {e}"));
            assert_eq!(read_bytes, PAYLOAD_LEN, "[{phase}] short read for {path}");
            assert_eq!(kind, GpuRegistrationKind::HostStaged);
            let mut actual = vec![0u8; PAYLOAD_LEN];
            unsafe {
                cuda.memcpy_dtoh_async(&mut actual, dst_gpu.as_ptr(), 0)
                    .expect("download dst_gpu");
            }
            cuda.stream_synchronize(0).expect("sync dtoh");
            assert_eq!(actual, expected, "[{phase}] mismatch for {path}");
            eprintln!("gpu_cluster_e2e_ec_and_ulrc: [{phase}] {path} verified 1 MiB OK");
        }
    };

    verify_read_both(&mut staging_gpu, "healthy-7-snodes");

    cluster.kill_child("snode-1");
    thread::sleep(Duration::from_millis(200));
    verify_read_both(&mut staging_gpu, "degraded-1-node-down");

    cluster.kill_child("snode-2");
    thread::sleep(Duration::from_millis(200));
    verify_read_both(&mut staging_gpu, "degraded-2-nodes-down");

    // 7. Partial-span CPU recovery + selective GPU patching on real CUDA VRAM.
    let patch_len = 256 * 1024usize;
    let shard_len = patch_len / 4;
    let patch_expected: Vec<u8> = (0..patch_len)
        .map(|i| ((i.wrapping_mul(97) + 13) & 0xff) as u8)
        .collect();
    let codec = UniformCauchyLrcCodec::new(4, 2, 1).expect("ULRC(4,2,1) codec");
    let shards = encode_stripe(&codec, &patch_expected).expect("encode ULRC stripe");
    let patch_gpu = GpuDeviceBuffer::alloc(cuda.clone(), patch_len).expect("alloc patch_gpu");
    let patch_zeros = vec![0u8; patch_len];
    unsafe {
        cuda.memcpy_htod_async(patch_gpu.as_ptr(), &patch_zeros, 0)
            .expect("zero patch_gpu");
        for idx in [0usize, 2, 3] {
            let payload = &shards[idx][MZEC_HEADER_LEN..MZEC_HEADER_LEN + shard_len];
            cuda.memcpy_htod_async(
                patch_gpu.as_ptr() + (idx * shard_len) as u64,
                payload,
                0,
            )
            .expect("upload healthy shard");
        }
    }
    cuda.stream_synchronize(0).expect("sync healthy shards");

    let spans: Vec<ShardSpan> = (0..4)
        .map(|idx| ShardSpan {
            shard_idx: idx,
            remote_offset: MZEC_HEADER_LEN as u64,
            dst_offset: idx * shard_len,
            len: shard_len,
        })
        .collect();
    let prot = ProtectionSpec::UniformLrc {
        k: 4,
        l: 2,
        g: 1,
        stripe_unit: 4096,
    };
    let recovered = recover_missing_spans_on_cpu(
        &prot,
        patch_len as u64,
        &spans,
        &[true, false, true, true],
        |idx| Ok(shards[idx].clone()),
    )
    .expect("recover_missing_spans_on_cpu");
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].shard_idx, 1);

    let snode_client = SnodeClient::from_anchor(&anchor).expect("SnodeClient::from_anchor");
    let mut gpu_snode = GpuSnodeClient::new(
        snode_client,
        GpuRdmaConfig {
            mode: GpuRdmaMode::AllowHostStaging,
            ..Default::default()
        },
    )
    .expect("GpuSnodeClient::new");
    let patched = unsafe {
        gpu_snode.copy_recovered_spans_to_gpu(patch_gpu.as_ptr(), &recovered, 0)
    }
    .expect("copy_recovered_spans_to_gpu");
    assert_eq!(patched, shard_len);

    let mut patch_actual = vec![0u8; patch_len];
    unsafe {
        cuda.memcpy_dtoh_async(&mut patch_actual, patch_gpu.as_ptr(), 0)
            .expect("download patch_gpu");
    }
    cuda.stream_synchronize(0).expect("sync patch download");
    assert_eq!(
        patch_actual, patch_expected,
        "partial-span ULRC GPU patch mismatch"
    );
    staging_gpu.close().unwrap();
    gpu_snode.close().unwrap();
    eprintln!(
        "gpu_cluster_e2e_ec_and_ulrc: partial-span GPU patch ({shard_len} B of {patch_len} B) verified OK"
    );
}
