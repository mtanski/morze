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
    if !gpu_rdma_available() {
        eprintln!("skipping gpu_cluster_e2e: libcuda.so.1 unavailable");
        return;
    }
    let Some(bins) = ClusterBins::locate() else {
        eprintln!("skipping gpu_cluster_e2e: release binaries missing in target/release/");
        return;
    };

    let cuda = match CudaDriver::load() {
        Ok(d) => d,
        Err(e) => {
            eprintln!("skipping gpu_cluster_e2e: CUDA load failed: {e}");
            return;
        }
    };
    if let Err(e) = cuda.init() {
        eprintln!("skipping gpu_cluster_e2e: cuInit failed: {e}");
        return;
    }
    let dev = match cuda.device_get(0) {
        Ok(d) => d,
        Err(e) => {
            eprintln!("skipping gpu_cluster_e2e: no CUDA device 0: {e}");
            return;
        }
    };
    if let Err(e) = cuda.ensure_current_context(0) {
        eprintln!("skipping gpu_cluster_e2e: context init failed: {e}");
        return;
    }
    let gpu_bdf = cuda.device_pci_bus_id(dev).expect("device_pci_bus_id");
    eprintln!("gpu_cluster_e2e: using CUDA device 0 at {gpu_bdf}");

    let mut cluster = TestCluster::new("rtx4090");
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
        ctl_output(&bins.morze_ctl, &anchor_path, &["nodes", "--json"])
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
            "--default-protection",
            "rep:3:2",
            "--allowed",
            "rep:3:2",
        ]);
    run_checked(pool_cmd, "morze-ctl pool create 1");

    let lfs_port = free_tcp_port();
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
