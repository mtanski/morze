//! Live kernel-verbs SoftRoCE (`rdma_rxe`) end-to-end integration test.
//!
//! Skips cleanly unless both `MORZE_TEST_RDMA_DEV` (e.g. `rxe0`) and
//! `MORZE_TEST_RDMA_IP` (e.g. `10.99.0.1`) are set, and release binaries
//! (`cnode`, `snode`, `morze-ctl`) exist under `target/release/`.

use std::fs;
use std::net::{IpAddr, TcpListener, UdpSocket};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cnode::map::ProtectionSpec;
use cnode::wire::Anchor;
use morze_cnode_client::CnodeClient;
use morze_rdma::{MrPool, MR_ACCESS_REMOTE_WRITE};
use morze_snode_client::{
    snode_get_into_mr, AsyncSnodeClient, AsyncSnodeOpId, AsyncSnodeOutcome, RdmaClientConfig,
    RemoteMrSlice, SnodeClient, SnodeClientError, SnodeFiberReactor,
};

const READY_TIMEOUT: Duration = Duration::from_secs(30);
const POLL_INTERVAL: Duration = Duration::from_millis(200);
const PAYLOAD_LEN: usize = 256 * 1024;

struct ClusterBins {
    cnode: PathBuf,
    snode: PathBuf,
    morze_ctl: PathBuf,
}

impl ClusterBins {
    fn locate() -> Option<Self> {
        if let (Ok(cnode), Ok(snode), Ok(morze_ctl)) = (
            std::env::var("MORZE_CNODE_BIN"),
            std::env::var("MORZE_SNODE_BIN"),
            std::env::var("MORZE_CTL_BIN"),
        ) {
            let (cnode, snode, morze_ctl) = (
                PathBuf::from(cnode),
                PathBuf::from(snode),
                PathBuf::from(morze_ctl),
            );
            if [&cnode, &snode, &morze_ctl].iter().all(|p| p.is_file()) {
                return Some(Self {
                    cnode,
                    snode,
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
        let morze_ctl = bin_dir.join("morze-ctl");
        for bin in [&cnode, &snode, &morze_ctl] {
            if !bin.is_file() {
                return None;
            }
        }
        Some(Self {
            cnode,
            snode,
            morze_ctl,
        })
    }
}

struct TestCluster {
    dir: PathBuf,
    children: Vec<(String, Child)>,
}

impl TestCluster {
    fn new() -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "morze-rxe-e2e-{}-{nanos}",
            std::process::id()
        ));
        fs::create_dir_all(&dir).expect("create temp dir");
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
        let stderr_file = log_file.try_clone().expect("clone log file");
        cmd.stdin(Stdio::null())
            .stdout(Stdio::from(log_file))
            .stderr(Stdio::from(stderr_file));
        let child = cmd
            .spawn()
            .unwrap_or_else(|e| panic!("spawn {name} failed: {e}"));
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

    fn dump_logs(&self) {
        for (name, _) in &self.children {
            let log_path = self.dir.join(format!("{name}.log"));
            if let Ok(contents) = fs::read_to_string(&log_path) {
                eprintln!("--- {name} log ---\n{contents}");
            }
        }
    }
}

impl Drop for TestCluster {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.dump_logs();
        }
        while let Some((_, mut child)) = self.children.pop() {
            let _ = child.kill();
            let _ = child.wait();
        }
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn free_tcp_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("bind TCP")
        .local_addr()
        .unwrap()
        .port()
}

fn free_udp_port(ip: IpAddr) -> u16 {
    UdpSocket::bind((ip, 0))
        .expect("bind UDP")
        .local_addr()
        .unwrap()
        .port()
}

fn run_checked(mut cmd: Command, desc: &str) -> String {
    let out = cmd
        .output()
        .unwrap_or_else(|e| panic!("{desc}: spawn failed: {e}"));
    if !out.status.success() {
        panic!(
            "{desc} failed ({}):\nstdout:\n{}\nstderr:\n{}",
            out.status,
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn ctl_output(ctl: &Path, anchor: &Path, args: &[&str]) -> Option<String> {
    let out = Command::new(ctl)
        .arg("--anchor")
        .arg(anchor)
        .args(args)
        .output()
        .ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).into_owned())
}

fn wait_until<F: FnMut() -> bool>(desc: &str, mut pred: F) -> bool {
    let deadline = Instant::now() + READY_TIMEOUT;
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

fn now_ms() -> u64 {
    morze_client_core::now_ms()
}

fn drive_async_op(
    client: &mut AsyncSnodeClient,
    op_id: AsyncSnodeOpId,
    timeout: Duration,
) -> AsyncSnodeOutcome {
    let deadline = Instant::now() + timeout;
    let mut completions = Vec::new();
    loop {
        completions.clear();
        client.poll_into(now_ms(), &mut completions);
        for c in completions.drain(..) {
            if c.op_id == op_id {
                return c.outcome;
            }
            panic!("unexpected completion for op {:?}: {:?}", c.op_id, c.outcome);
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for async RDMA op {op_id:?}"
        );
        thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn e2e_rdma_rxe_verbs_replicated_ec_and_ulrc_recovery() {
    let rdma_dev = std::env::var("MORZE_TEST_RDMA_DEV")
        .expect("MORZE_TEST_RDMA_DEV must be set to run e2e_rdma_rxe");
    let rdma_ip_str = std::env::var("MORZE_TEST_RDMA_IP")
        .expect("MORZE_TEST_RDMA_IP must be set to run e2e_rdma_rxe");
    let rdma_ip: IpAddr = rdma_ip_str
        .parse()
        .expect("MORZE_TEST_RDMA_IP must be a valid IP address");
    let bins = ClusterBins::locate()
        .expect("cluster binaries missing (build release binaries or run via Bazel)");

    let mut cluster = TestCluster::new();
    let anchor_path = cluster.dir.join("anchor.json");
    let cnode_data = cluster.dir.join("cnode-1.redb");

    // 1. Start single-node cnode.
    let cnode_port = free_tcp_port();
    let cnode_addr = format!("127.0.0.1:{cnode_port}");
    let mut init_cmd = Command::new(&bins.cnode);
    init_cmd
        .args(["init", "--peers", &format!("1={cnode_addr}"), "--out"])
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

    if !wait_until("cnode leader", || {
        ctl_output(&bins.morze_ctl, &anchor_path, &["status", "--json"]).is_some_and(|s| {
            s.contains("\"leader_id\"")
                && !s.contains("\"leader_id\": null")
                && !s.contains("\"leader_id\":null")
        })
    }) {
        cluster.dump_logs();
        panic!("cnode did not elect a leader");
    }

    // 2. Start 7 mem-backed snodes with live --rdma-dev on rdma_ip.
    for i in 1..=7u64 {
        let port = free_udp_port(rdma_ip);
        let mut snode_cmd = Command::new(&bins.snode);
        snode_cmd
            .env("SNODE_FIXED_READ_MIB", "4")
            .args([
                "--mem",
                "--lanes",
                "1",
                "--bind-ip",
                &rdma_ip.to_string(),
                "--port",
                &port.to_string(),
                "--rdma-dev",
                &rdma_dev,
                "--cnode-anchor",
            ])
            .arg(&anchor_path)
            .args(["--node-id", &i.to_string(), "--rack", &format!("rack-{i}")]);
        cluster.spawn(format!("snode-{i}"), snode_cmd);
    }

    if !wait_until("7 rdma snodes registered", || {
        ctl_output(&bins.morze_ctl, &anchor_path, &["node", "list", "--json"])
            .is_some_and(|s| s.matches("\"node_id\"").count() >= 7)
    }) {
        cluster.dump_logs();
        panic!("7 rdma snodes did not register");
    }

    // 3. Create pools: rep:3:2, ec:4:2:4096, ulrc:4:2:1:4096.
    for args in [
        vec![
            "pool", "create", "--id", "1", "--name", "rep32", "--domain", "rack", "--rep",
            "rep:3:2", "--allowed", "rep:3:2",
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

    // 4. Verify cnode ClusterMap contains RdmaCaps advertised by snode --rdma-dev.
    let anchor = Anchor::load(&anchor_path).expect("load anchor");
    let mut cnode = CnodeClient::from_anchor(&anchor).expect("CnodeClient");
    let map = cnode.get_map(0).expect("get_map(0)");
    assert_eq!(map.nodes.len(), 7);
    for (nid, node) in &map.nodes {
        assert!(!node.devices.is_empty(), "node {nid} missing devices");
        for (did, dev) in &node.devices {
            let caps = dev
                .rdma
                .as_ref()
                .unwrap_or_else(|| panic!("node {nid} dev {did} missing RdmaCaps"));
            assert_eq!(caps.device_name, rdma_dev);
            assert!(caps.mtu > 0);
        }
    }
    eprintln!("e2e_rdma_rxe: verified RdmaCaps ({rdma_dev}) registered on all 7 snodes");

    // 5. Open live SnodeClient with VerbsBackend on rdma_dev + rdma_ip.
    let mut client = SnodeClient::from_anchor(&anchor)
        .expect("SnodeClient::from_anchor")
        .with_timeout_ms(5_000);
    client.enable_rdma(RdmaClientConfig::new(&rdma_dev).with_bind_ip(rdma_ip));
    assert!(
        client
            .rdma_state()
            .and_then(|s| s.has_mr_pool().then_some(()))
            .is_some(),
        "VerbsBackend failed to open on {rdma_dev} ({rdma_ip})"
    );

    // Register a small client-owned MrPool on the live VerbsBackend for RemoteMrSlice tests.
    let mut mr_pool = {
        let state = client.rdma_state_mut().expect("rdma_state");
        let backend = state.backend_mut().expect("VerbsBackend");
        MrPool::new(backend, PAYLOAD_LEN, 2, MR_ACCESS_REMOTE_WRITE)
            .expect("MrPool::new on VerbsBackend")
    };
    let slot_dst = mr_pool.lease().expect("lease dst slot");

    let pattern: Vec<u8> = (0..PAYLOAD_LEN)
        .map(|i| ((i.wrapping_mul(131) ^ (i >> 6).wrapping_mul(19)) & 0xff) as u8)
        .collect();

    let dst_mr = RemoteMrSlice {
        addr: slot_dst.info.addr,
        len: PAYLOAD_LEN,
        rkey: slot_dst.info.rkey,
    };

    // 6. Replicated Shinkansen PUT + RDMA GET / GET_RANGE over live rxe0 RC QPs.
    let rep = ProtectionSpec::Replicate { n: 3, w: 2 };
    client
        .put_replicated(1, 1001, &pattern, &rep)
        .expect("Shinkansen put_replicated (rep:3:2)");

    mr_pool.slot_slice_mut(&slot_dst).fill(0);
    let got = client
        .get_into_mr(1, 1001, dst_mr, &rep)
        .expect("RDMA get_into_mr (rep:3:2)");
    assert_eq!(got, PAYLOAD_LEN);
    assert_eq!(&mr_pool.slot_slice(&slot_dst)[..PAYLOAD_LEN], pattern.as_slice());
    eprintln!("e2e_rdma_rxe: replicated GET ({PAYLOAD_LEN} B) over {rdma_dev} OK");

    let range_off = 4096u64;
    let range_len = 65536usize;
    let range_mr = RemoteMrSlice {
        addr: slot_dst.info.addr,
        len: range_len,
        rkey: slot_dst.info.rkey,
    };
    mr_pool.slot_slice_mut(&slot_dst).fill(0);
    let rgot = client
        .get_range_into_mr(1, 1001, range_off, range_mr, &rep)
        .expect("RDMA get_range_into_mr (rep:3:2)");
    assert_eq!(rgot, range_len);
    assert_eq!(
        &mr_pool.slot_slice(&slot_dst)[..range_len],
        &pattern[range_off as usize..range_off as usize + range_len]
    );
    eprintln!("e2e_rdma_rxe: replicated GET_RANGE over {rdma_dev} OK");

    // 7. Striped EC (4+2) direct scatter-gather RDMA read + 1-node kill fallback recovery.
    let ec = ProtectionSpec::Ec {
        k: 4,
        m: 2,
        stripe_unit: 4096,
    };
    client
        .put_protected(2, 2001, &pattern, &ec)
        .expect("put_protected EC(4+2)");
    mr_pool.slot_slice_mut(&slot_dst).fill(0);
    let ec_got = client
        .get_range_ec_rdma(2, 2001, 0, dst_mr, 4, 2, 4096)
        .expect("get_range_ec_rdma healthy");
    assert_eq!(ec_got, PAYLOAD_LEN);
    assert_eq!(&mr_pool.slot_slice(&slot_dst)[..PAYLOAD_LEN], pattern.as_slice());
    eprintln!("e2e_rdma_rxe: EC(4+2) healthy scatter-gather RDMA read OK");

    // 8. Striped ULRC (4:2:1) direct scatter-gather RDMA read.
    let ulrc = ProtectionSpec::UniformLrc {
        k: 4,
        l: 2,
        g: 1,
        stripe_unit: 4096,
    };
    client
        .put_protected(3, 3001, &pattern, &ulrc)
        .expect("put_protected ULRC(4:2:1)");
    mr_pool.slot_slice_mut(&slot_dst).fill(0);
    let ulrc_got = client
        .get_range_ulrc_rdma(3, 3001, 0, dst_mr, 4, 2, 1, 4096)
        .expect("get_range_ulrc_rdma healthy");
    assert_eq!(ulrc_got, PAYLOAD_LEN);
    assert_eq!(&mr_pool.slot_slice(&slot_dst)[..PAYLOAD_LEN], pattern.as_slice());
    eprintln!("e2e_rdma_rxe: ULRC(4:2:1) healthy scatter-gather RDMA read OK");

    // 8b. Host-RAM auto-RDMA (payload > 64 KiB threshold) with enable_rdma active.
    client
        .put_replicated(1, 1003, &pattern, &rep)
        .expect("host-RAM auto-RDMA put_replicated");
    let auto_got = client
        .get_replicated(1, 1003, &rep)
        .expect("host-RAM auto-RDMA get_replicated");
    assert_eq!(auto_got, pattern);
    let auto_range = client
        .get_range_replicated(1, 1003, 0, PAYLOAD_LEN as u32, &rep)
        .expect("host-RAM auto-RDMA get_range_replicated");
    assert_eq!(auto_range, pattern);
    let auto_ec = client
        .get_ec(2, 2001, 4, 2, 4096)
        .expect("host-RAM auto-RDMA whole-chunk get_ec");
    assert_eq!(auto_ec, pattern);
    let auto_ec_range = client
        .get_range_ec(2, 2001, 0, PAYLOAD_LEN as u32, 4, 2, 4096)
        .expect("host-RAM auto-RDMA get_range_ec");
    assert_eq!(auto_ec_range, pattern);
    let auto_ulrc = client
        .get_ulrc(3, 3001, 4, 2, 1, 4096)
        .expect("host-RAM auto-RDMA whole-chunk get_ulrc");
    assert_eq!(auto_ulrc, pattern);
    let auto_ulrc_range = client
        .get_range_ulrc(3, 3001, 0, PAYLOAD_LEN as u32, 4, 2, 1, 4096)
        .expect("host-RAM auto-RDMA get_range_ulrc");
    assert_eq!(auto_ulrc_range, pattern);
    eprintln!("e2e_rdma_rxe: host-RAM auto-RDMA (rep/EC/ULRC whole+range, {PAYLOAD_LEN} B) OK");

    // 8b2. Manual mode disables implicit host-RAM RDMA while keeping explicit get_into_mr working.
    {
        let mut manual_client = SnodeClient::from_anchor(&anchor)
            .expect("SnodeClient::from_anchor (manual)")
            .with_timeout_ms(5_000);
        manual_client.enable_rdma(
            RdmaClientConfig::new(&rdma_dev)
                .with_bind_ip(rdma_ip)
                .manual_only()
                .with_mr_pool(0, 0),
        );
        assert!(!manual_client.should_use_rdma(PAYLOAD_LEN));
        assert!(manual_client.rdma_state().is_some_and(|s| !s.has_mr_pool()));
        let mut m_pool = {
            let backend = manual_client
                .rdma_state_mut()
                .unwrap()
                .backend_mut()
                .unwrap();
            MrPool::new(backend, PAYLOAD_LEN, 1, MR_ACCESS_REMOTE_WRITE).unwrap()
        };
        let m_slot = m_pool.lease().unwrap();
        let m_mr = RemoteMrSlice {
            addr: m_slot.info.addr,
            len: PAYLOAD_LEN,
            rkey: m_slot.info.rkey,
        };
        // OP_POOL_STAT removes the host MrPool requirement even for r_quorum > 1 (rep:3:2).
        let m_got = manual_client
            .get_into_mr(1, 1001, m_mr, &rep)
            .expect("Manual mode with mr_pool_slots=0 must succeed via OP_POOL_STAT");
        assert_eq!(m_got, PAYLOAD_LEN);
        assert_eq!(&m_pool.slot_slice(&m_slot)[..PAYLOAD_LEN], pattern.as_slice());

        manual_client.disconnect_rdma();
        m_pool.release(m_slot).unwrap();
        if let Some(backend) = manual_client.rdma_state_mut().and_then(|s| s.backend_mut()) {
            m_pool.deregister(backend).unwrap();
        }
        eprintln!("e2e_rdma_rxe: Manual mode (mr_pool_slots=0 quorum via OP_POOL_STAT) OK");
    }

    // 8b2b. Streaming > 1 MiB bounce RDMA_WRITE (2.5 MiB chunk over --mem backend) + pipelined multi-extent read.
    {
        const BIG_LEN: usize = 2 * 1024 * 1024 + 512 * 1024;
        let big_pat: Vec<u8> = (0..BIG_LEN)
            .map(|i| ((i.wrapping_mul(179) ^ (i >> 9).wrapping_mul(37)) & 0xff) as u8)
            .collect();
        let mut off = 0usize;
        while off < BIG_LEN {
            let step = (BIG_LEN - off).min(512 * 1024);
            client
                .append_replicated(1, 1009, off as u64, &big_pat[off..off + step], &rep)
                .expect("append 512 KiB slice into 2.5 MiB chunk 1009");
            off += step;
        }
        let mut big_pool = {
            let backend = client.rdma_state_mut().unwrap().backend_mut().unwrap();
            MrPool::new(backend, BIG_LEN + PAYLOAD_LEN * 2, 1, MR_ACCESS_REMOTE_WRITE).unwrap()
        };
        let big_slot = big_pool.lease().unwrap();
        let big_mr = RemoteMrSlice {
            addr: big_slot.info.addr,
            len: BIG_LEN,
            rkey: big_slot.info.rkey,
        };
        big_pool.slot_slice_mut(&big_slot).fill(0);
        let got_big = client
            .get_into_mr(1, 1009, big_mr, &rep)
            .expect("streaming 2.5 MiB RDMA_WRITE over rxe0");
        assert_eq!(got_big, BIG_LEN);
        assert_eq!(&big_pool.slot_slice(&big_slot)[..BIG_LEN], big_pat.as_slice());

        // Pipelined multi-extent read across rep:3:2 + EC(4+2) + ULRC(4:2:1) in one call.
        let reqs = vec![
            morze_snode_client::RdmaExtentReadReq {
                pool_id: 1,
                chunk_id: 1001,
                chunk_offset: 0,
                dst: RemoteMrSlice {
                    addr: big_slot.info.addr,
                    len: PAYLOAD_LEN,
                    rkey: big_slot.info.rkey,
                },
                protection: rep,
                orig_len_hint: None,
            },
            morze_snode_client::RdmaExtentReadReq {
                pool_id: 2,
                chunk_id: 2001,
                chunk_offset: 0,
                dst: RemoteMrSlice {
                    addr: big_slot.info.addr + PAYLOAD_LEN as u64,
                    len: PAYLOAD_LEN,
                    rkey: big_slot.info.rkey,
                },
                protection: ec,
                orig_len_hint: Some(PAYLOAD_LEN as u64),
            },
            morze_snode_client::RdmaExtentReadReq {
                pool_id: 3,
                chunk_id: 3001,
                chunk_offset: 0,
                dst: RemoteMrSlice {
                    addr: big_slot.info.addr + (PAYLOAD_LEN * 2) as u64,
                    len: PAYLOAD_LEN,
                    rkey: big_slot.info.rkey,
                },
                protection: ulrc,
                orig_len_hint: Some(PAYLOAD_LEN as u64),
            },
        ];
        big_pool.slot_slice_mut(&big_slot).fill(0);
        let outcomes = client
            .get_extents_into_mr_pipelined(&reqs)
            .expect("get_extents_into_mr_pipelined");
        assert_eq!(outcomes.len(), 3);
        for (i, o) in outcomes.into_iter().enumerate() {
            match o {
                morze_snode_client::RdmaExtentReadOutcome::Complete(n) => {
                    assert_eq!(n, PAYLOAD_LEN, "extent {i} length mismatch");
                }
                other => panic!("expected Complete for extent {i}, got {other:?}"),
            }
            let start = i * PAYLOAD_LEN;
            assert_eq!(
                &big_pool.slot_slice(&big_slot)[start..start + PAYLOAD_LEN],
                pattern.as_slice(),
                "extent {i} bytes mismatch"
            );
        }

        big_pool.release(big_slot).unwrap();
        if let Some(backend) = client.rdma_state_mut().and_then(|s| s.backend_mut()) {
            big_pool.deregister(backend).unwrap();
        }
        eprintln!("e2e_rdma_rxe: 2.5 MiB streaming bounce + pipelined rep/EC/ULRC OK");
    }

    // 8b3. Manual mode with host MrPool disables implicit host-RAM RDMA while keeping explicit quorum get_into_mr working.
    {
        let mut manual_client = SnodeClient::from_anchor(&anchor)
            .expect("SnodeClient::from_anchor (manual+pool)")
            .with_timeout_ms(5_000);
        manual_client.enable_rdma(
            RdmaClientConfig::new(&rdma_dev)
                .with_bind_ip(rdma_ip)
                .manual_only()
                .with_mr_pool(4, PAYLOAD_LEN),
        );
        assert!(!manual_client.should_use_rdma(PAYLOAD_LEN));
        assert!(manual_client.rdma_state().is_some_and(|s| s.has_mr_pool()));
        let mut m_pool = {
            let backend = manual_client
                .rdma_state_mut()
                .unwrap()
                .backend_mut()
                .unwrap();
            MrPool::new(backend, PAYLOAD_LEN, 1, MR_ACCESS_REMOTE_WRITE).unwrap()
        };
        let m_slot = m_pool.lease().unwrap();
        let m_mr = RemoteMrSlice {
            addr: m_slot.info.addr,
            len: PAYLOAD_LEN,
            rkey: m_slot.info.rkey,
        };
        let m_got = manual_client
            .get_into_mr(1, 1001, m_mr, &rep)
            .expect("Manual mode explicit quorum get_into_mr");
        assert_eq!(m_got, PAYLOAD_LEN);
        assert_eq!(&m_pool.slot_slice(&m_slot)[..PAYLOAD_LEN], pattern.as_slice());
        manual_client.disconnect_rdma();
        m_pool.release(m_slot).unwrap();
        if let Some(backend) = manual_client.rdma_state_mut().and_then(|s| s.backend_mut()) {
            m_pool.deregister(backend).unwrap();
        }
        eprintln!("e2e_rdma_rxe: Manual mode (explicit quorum get_into_mr) OK");
    }

    // 8c. AsyncSnodeClient RDMA direct-MR read ops driven via poll_into.
    {
        client
            .put_replicated(1, 1004, &pattern, &rep)
            .expect("populate chunk 1004 for AsyncSnodeClient");
        let mut async_client = AsyncSnodeClient::from_anchor(&anchor)
            .expect("AsyncSnodeClient::from_anchor")
            .with_timeout_ms(5_000);
        async_client.enable_rdma(RdmaClientConfig::new(&rdma_dev).with_bind_ip(rdma_ip));
        assert!(
            async_client
                .rdma_state()
                .and_then(|s| s.has_mr_pool().then_some(()))
                .is_some(),
            "AsyncSnodeClient VerbsBackend failed to open on {rdma_dev} ({rdma_ip})"
        );

        let mut async_mr_pool = {
            let state = async_client.rdma_state_mut().expect("async rdma_state");
            let backend = state.backend_mut().expect("async VerbsBackend");
            MrPool::new(backend, PAYLOAD_LEN, 2, MR_ACCESS_REMOTE_WRITE)
                .expect("AsyncSnodeClient MrPool::new")
        };
        let a_dst = async_mr_pool.lease().expect("lease async dst slot");
        let a_dst_mr = RemoteMrSlice {
            addr: a_dst.info.addr,
            len: PAYLOAD_LEN,
            rkey: a_dst.info.rkey,
        };

        async_mr_pool.slot_slice_mut(&a_dst).fill(0);
        let op_get = async_client
            .submit_get_into_mr(1, 1004, a_dst_mr, &rep)
            .expect("submit_get_into_mr");
        match drive_async_op(&mut async_client, op_get, Duration::from_secs(10)) {
            AsyncSnodeOutcome::GetMrOk { bytes } => assert_eq!(bytes, PAYLOAD_LEN),
            other => panic!("unexpected AsyncSnodeClient get outcome: {other:?}"),
        }
        assert_eq!(
            &async_mr_pool.slot_slice(&a_dst)[..PAYLOAD_LEN],
            pattern.as_slice()
        );

        let a_range_mr = RemoteMrSlice {
            addr: a_dst.info.addr,
            len: range_len,
            rkey: a_dst.info.rkey,
        };
        async_mr_pool.slot_slice_mut(&a_dst).fill(0);
        let op_range = async_client
            .submit_get_range_into_mr(1, 1004, range_off, a_range_mr, &rep)
            .expect("submit_get_range_into_mr");
        match drive_async_op(&mut async_client, op_range, Duration::from_secs(10)) {
            AsyncSnodeOutcome::GetMrOk { bytes } => assert_eq!(bytes, range_len),
            other => panic!("unexpected AsyncSnodeClient get_range outcome: {other:?}"),
        }
        assert_eq!(
            &async_mr_pool.slot_slice(&a_dst)[..range_len],
            &pattern[range_off as usize..range_off as usize + range_len]
        );

        assert!(async_client.rdma_state().unwrap().qp_count() > 0);
        async_client.disconnect_rdma();
        assert_eq!(async_client.rdma_state().unwrap().qp_count(), 0);

        async_mr_pool.release(a_dst).unwrap();
        if let Some(backend) = async_client.rdma_state_mut().and_then(|s| s.backend_mut()) {
            async_mr_pool.deregister(backend).unwrap();
        }
        eprintln!("e2e_rdma_rxe: AsyncSnodeClient RDMA GET/GET_RANGE OK");
    }

    // 8d. SnodeFiberReactor RDMA direct-MR GET.
    {
        client
            .put_replicated(1, 1006, &pattern, &rep)
            .expect("populate chunk 1006 for SnodeFiberReactor");
        let async_client = AsyncSnodeClient::from_anchor(&anchor)
            .expect("AsyncSnodeClient::from_anchor for fiber reactor")
            .with_timeout_ms(5_000);
        let mut reactor = SnodeFiberReactor::<Result<usize, SnodeClientError>>::new(async_client);
        reactor.enable_rdma(RdmaClientConfig::new(&rdma_dev).with_bind_ip(rdma_ip));
        assert!(
            reactor
                .client()
                .rdma_state()
                .and_then(|s| s.has_mr_pool().then_some(()))
                .is_some(),
            "SnodeFiberReactor VerbsBackend failed to open on {rdma_dev} ({rdma_ip})"
        );

        let mut fiber_mr_pool = {
            let state = reactor
                .client_mut()
                .rdma_state_mut()
                .expect("fiber rdma_state");
            let backend = state.backend_mut().expect("fiber VerbsBackend");
            MrPool::new(backend, PAYLOAD_LEN, 2, MR_ACCESS_REMOTE_WRITE)
                .expect("SnodeFiberReactor MrPool::new")
        };
        let f_dst = fiber_mr_pool.lease().expect("lease fiber dst slot");
        fiber_mr_pool.slot_slice_mut(&f_dst).fill(0);

        let f_dst_mr = RemoteMrSlice {
            addr: f_dst.info.addr,
            len: PAYLOAD_LEN,
            rkey: f_dst.info.rkey,
        };

        reactor.spawn(
            move |api| snode_get_into_mr(api, 1, 1006, f_dst_mr, rep),
            now_ms(),
        );
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut finished = Vec::new();
        while finished.is_empty() {
            let _ = reactor.drive_once(now_ms());
            reactor.drain_finished(&mut finished);
            if finished.is_empty() {
                assert!(
                    Instant::now() < deadline,
                    "timed out waiting for SnodeFiberReactor RDMA fiber"
                );
                thread::sleep(Duration::from_millis(1));
            }
        }
        let got = finished.pop().unwrap().expect("fiber RDMA get");
        assert_eq!(got, PAYLOAD_LEN);
        assert_eq!(
            &fiber_mr_pool.slot_slice(&f_dst)[..PAYLOAD_LEN],
            pattern.as_slice()
        );

        assert!(reactor.client().rdma_state().unwrap().qp_count() > 0);
        reactor.client_mut().disconnect_rdma();
        assert_eq!(reactor.client().rdma_state().unwrap().qp_count(), 0);

        fiber_mr_pool.release(f_dst).unwrap();
        if let Some(backend) = reactor
            .client_mut()
            .rdma_state_mut()
            .and_then(|s| s.backend_mut())
        {
            fiber_mr_pool.deregister(backend).unwrap();
        }
        eprintln!("e2e_rdma_rxe: SnodeFiberReactor RDMA GET ({PAYLOAD_LEN} B) OK");
    }

    // 9. Kill snode-1 and verify degraded EC & ULRC recovery fallback.
    cluster.kill_child("snode-1");
    thread::sleep(Duration::from_millis(200));
    if let Err(err) = client.get_range_ec_rdma(2, 2001, 0, dst_mr, 4, 2, 4096) {
        assert!(
            matches!(err, SnodeClientError::RdmaFallbackRequired(_)),
            "expected RdmaFallbackRequired on degraded EC RDMA read, got {err:?}"
        );
    }
    let ec_recovered = client
        .get_range_protected(2, 2001, 0, PAYLOAD_LEN as u32, &ec)
        .expect("EC(4+2) degraded recovery read");
    assert_eq!(ec_recovered, pattern);

    if let Err(err) = client.get_range_ulrc_rdma(3, 3001, 0, dst_mr, 4, 2, 1, 4096) {
        assert!(
            matches!(err, SnodeClientError::RdmaFallbackRequired(_)),
            "expected RdmaFallbackRequired on degraded ULRC RDMA read, got {err:?}"
        );
    }
    let ulrc_recovered = client
        .get_range_protected(3, 3001, 0, PAYLOAD_LEN as u32, &ulrc)
        .expect("ULRC(4:2:1) degraded recovery read");
    assert_eq!(ulrc_recovered, pattern);
    eprintln!("e2e_rdma_rxe: EC(4+2) + ULRC(4:2:1) degraded recovery fallback OK");

    // 10. Explicitly disconnect cached RDMA QPs and confirm eviction.
    assert!(client.rdma_state().unwrap().qp_count() > 0);
    client.disconnect_rdma();
    assert_eq!(client.rdma_state().unwrap().qp_count(), 0);

    // Cleanly release MR pool before VerbsBackend drops.
    mr_pool.release(slot_dst).unwrap();
    if let Some(backend) = client.rdma_state_mut().and_then(|s| s.backend_mut()) {
        mr_pool.deregister(backend).unwrap();
    }
}
