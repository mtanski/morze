//! End-to-end crash durability test (REVIEW.md R11,
//! docs/reactor/durable-acks.md section 6):
//!
//! Spawns the real `snode` binary against a small MZEX extent-store
//! image with `--device` and `--device-flush fsync` / `durable`,
//! streams pipelined PUTs, kills the server with `SIGKILL` (`kill -9`)
//! mid-load, reopens the image, and verifies:
//!
//! - EVERY acknowledged PUT (reply code 0) is present and byte-identical.
//! - `fsck_extent_store` succeeds and reports at least as many chunks as acked.
//! - Unacknowledged PUTs carry no assertion (present or absent is valid).
//!
//! This proves the contract up to the `fdatasync` boundary on process kill
//! (power loss cannot be injected in a unit/integration test).

use std::collections::HashMap;
use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::time::{Duration, Instant};

use diskio::{format_extent_store, fsck_extent_store, open_lanes, DeviceClass, ExtentFormatConfig};
use shinkansen::bearer::BatchIoUring;
use shinkansen::client::{Session, SubmitError};
use shinkansen::rpc::dispatch::{Event, CODE_OVERLOADED};
use shinkansen::transport::Budget;
use snode::extent_fs::ExtentFs;
use snode::FsBackend;

extern "C" {
    fn kill(pid: i32, sig: i32) -> i32;
}

const SIGKILL: i32 = 9;
const READY_TIMEOUT: Duration = Duration::from_secs(30);
const EXIT_TIMEOUT: Duration = Duration::from_secs(30);
const TRAFFIC_TIMEOUT: Duration = Duration::from_secs(60);

const ALLOC_UNIT_BYTES: u64 = 256 * 1024;
const UNIT_COUNT: u32 = 256;
const SHARD_COUNT: u16 = 4;
const SHARD_META_LEN: u64 = 4 * 1024 * 1024;

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn send_signal(pid: u32, sig: i32) {
    // SAFETY: kill(2) takes plain ints, no pointers involved.
    unsafe {
        assert_eq!(kill(pid as i32, sig), 0, "kill({sig}) failed");
    }
}

/// Removes the backing image when dropped -- success, assertion failure,
/// or panic alike.
struct TempImage(PathBuf);

impl TempImage {
    fn new(tag: &str) -> Self {
        let p = std::env::temp_dir().join(format!(
            "mz-durable-acks-{}-{}.img",
            std::process::id(),
            tag
        ));
        let _ = std::fs::remove_file(&p);
        TempImage(p)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempImage {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn chunk_id(i: u32) -> [u8; 16] {
    let mut id = [0u8; 16];
    id[..4].copy_from_slice(&i.to_le_bytes());
    id[15] = 0xD1;
    id
}

fn deterministic_payload(i: u32, len: usize) -> Vec<u8> {
    let mut out = vec![0u8; len];
    for (idx, byte) in out.iter_mut().enumerate() {
        *byte = ((i as usize).wrapping_mul(31).wrapping_add(idx) % 251) as u8;
    }
    out
}

fn put_body(id: &[u8; 16], payload: &[u8]) -> Vec<u8> {
    let mut body = Vec::with_capacity(16 + payload.len());
    body.extend_from_slice(id);
    body.extend_from_slice(payload);
    body
}

fn spawn_stdout_reader(child: &mut Child) -> Receiver<String> {
    let stdout = child.stdout.take().expect("stdout piped");
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            match line {
                Ok(l) => {
                    if tx.send(l).is_err() {
                        return;
                    }
                }
                Err(_) => return,
            }
        }
    });
    rx
}

fn recv_line(rx: &Receiver<String>, what: &str) -> String {
    match rx.recv_timeout(READY_TIMEOUT) {
        Ok(line) => line,
        Err(RecvTimeoutError::Timeout) => panic!("no {what} line within {READY_TIMEOUT:?}"),
        Err(RecvTimeoutError::Disconnected) => panic!("stdout closed before a {what} line"),
    }
}

fn wait_exit(child: &mut Child) {
    let deadline = Instant::now() + EXIT_TIMEOUT;
    loop {
        match child.try_wait().expect("try_wait") {
            Some(_) => return,
            None if Instant::now() >= deadline => {
                let _ = child.kill();
                let _ = child.wait();
                panic!("snode did not exit within {EXIT_TIMEOUT:?} of SIGKILL");
            }
            None => std::thread::sleep(Duration::from_millis(5)),
        }
    }
}

fn parse_ready_bind(ready: &str) -> SocketAddr {
    assert!(
        ready.starts_with("ready {\"bind\":\"127.0.0.1:"),
        "unexpected ready line: {ready:?}"
    );
    assert!(ready.contains("\"backend\":\"extent\""), "{ready}");
    let bind = ready
        .split("\"bind\":\"")
        .nth(1)
        .unwrap()
        .split('"')
        .next()
        .unwrap();
    bind.parse().expect("parse bind addr")
}

fn run_sigkill_crash_test(tag: &str, lanes: usize, flush_flag: &str, extra_args: &[&str]) {
    let image = TempImage::new(tag);
    let sb = format_extent_store(
        image.path(),
        &ExtentFormatConfig {
            device_class: DeviceClass::Nvme,
            shard_count: Some(SHARD_COUNT),
            alloc_unit_bytes: ALLOC_UNIT_BYTES,
            unit_count: UNIT_COUNT,
            shard_meta_len: SHARD_META_LEN,
        },
    )
    .expect("format extent image");
    let shard_count = sb.shard_count as usize;
    let lanes_arg = lanes.to_string();

    let mut cmd = Command::new(env!("CARGO_BIN_EXE_snode"));
    cmd.args([
        "--device",
        image.path().to_str().unwrap(),
        "--lanes",
        &lanes_arg,
        "--device-flush",
        flush_flag,
        "--port",
        "0",
    ]);
    cmd.args(extra_args);
    let mut child = cmd
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn snode");
    let pid = child.id();
    let stdout = spawn_stdout_reader(&mut child);
    let ready = recv_line(&stdout, "ready");
    let addr = parse_ready_bind(&ready);

    let mut clients: Vec<Session<BatchIoUring>> = (0..lanes)
        .map(|lane_id| {
            let bearer =
                BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).expect("bind client");
            let mut s = Session::client(bearer, Budget::new(64, 65536), addr);
            if lanes > 1 {
                s.set_target_lane(lane_id);
            }
            s
        })
        .collect();

    const TOTAL_PUTS: u32 = 160;
    const KILL_AFTER_ACKS: usize = 40;
    const PAYLOAD_LEN: usize = 8192;
    const MAX_IN_FLIGHT: usize = 16;

    let mut in_flight: HashMap<(usize, u64), ([u8; 16], Vec<u8>)> = HashMap::new();
    let mut acked: Vec<([u8; 16], Vec<u8>)> = Vec::new();
    let mut next_idx: u32 = 0;
    let deadline = Instant::now() + TRAFFIC_TIMEOUT;
    let mut killed = false;

    while next_idx < TOTAL_PUTS || !in_flight.is_empty() {
        // Keep the pipeline filled while we have not killed the server yet.
        while next_idx < TOTAL_PUTS && in_flight.len() < MAX_IN_FLIGHT {
            let id = chunk_id(next_idx);
            let cid = u128::from_le_bytes(id);
            let target_lane =
                snode::cluster_caps::chunk_shard(cid, snode::cluster_caps::DEFAULT_PG_COUNT, shard_count)
                    % lanes;
            let payload = deterministic_payload(next_idx, PAYLOAD_LEN);
            let body = put_body(&id, &payload);
            match clients[target_lane].submit_small(0x10, 0, 0, &body, 30_000, now_ms(), false) {
                Ok(rid) => {
                    in_flight.insert((target_lane, rid), (id, payload));
                    next_idx += 1;
                }
                Err(SubmitError::Handshake) | Err(SubmitError::NoCredit) => break,
                Err(e) => panic!("submit_small failed: {e:?}"),
            }
        }

        for (lane_id, client) in clients.iter_mut().enumerate() {
            for ev in client.poll(now_ms()) {
                match ev {
                    Event::Completed { request_id, reply } => {
                        let Some((id, payload)) = in_flight.remove(&(lane_id, request_id)) else {
                            continue;
                        };
                        match reply.code() {
                            0 => acked.push((id, payload)),
                            CODE_OVERLOADED => {
                                // Server refused due to backpressure; unacked.
                            }
                            code => panic!(
                                "unexpected put reply code {code:#x}: {}",
                                String::from_utf8_lossy(&reply.body())
                            ),
                        }
                    }
                    Event::TimedOut { request_id } => {
                        panic!("put {request_id:#x} timed out before kill");
                    }
                    _ => {}
                }
            }
        }

        if acked.len() >= KILL_AFTER_ACKS && !in_flight.is_empty() {
            // Mid-load SIGKILL while more PUTs are still in flight.
            send_signal(pid, SIGKILL);
            wait_exit(&mut child);
            killed = true;
            break;
        }

        assert!(
            Instant::now() < deadline,
            "timed out before reaching {KILL_AFTER_ACKS} acks (acked={}, in_flight={})",
            acked.len(),
            in_flight.len()
        );
        std::thread::sleep(Duration::from_millis(1));
    }

    if !killed {
        send_signal(pid, SIGKILL);
        wait_exit(&mut child);
    }

    assert!(
        acked.len() >= KILL_AFTER_ACKS,
        "expected at least {KILL_AFTER_ACKS} acked puts before SIGKILL, got {}",
        acked.len()
    );

    // Reopen after SIGKILL so morze-mdb runs automatic crash recovery:
    // EVERY acknowledged PUT must be present and byte-identical.
    let (mgr, stores) = open_lanes(image.path(), lanes).expect("reopen extent store");
    let reopened: Vec<ExtentFs> = stores
        .into_iter()
        .map(|st| ExtentFs::new(st, shard_count))
        .collect();
    for (i, (id, expected)) in acked.iter().enumerate() {
        let mut found = None;
        for fs in &reopened {
            if let Some(got) = fs.get(id).expect("get acked chunk") {
                found = Some(got);
                break;
            }
        }
        let got = found
            .unwrap_or_else(|| panic!("acked chunk #{i} ({id:?}) missing after SIGKILL"));
        assert_eq!(
            got.as_slice(),
            expected.as_slice(),
            "acked chunk #{i} ({id:?}) corrupted after SIGKILL"
        );
    }
    drop(reopened);
    drop(mgr);

    let report = fsck_extent_store(image.path()).expect("fsck_extent_store");
    assert!(
        report.chunk_count >= acked.len() as u64,
        "fsck chunk_count ({}) < acked ({})",
        report.chunk_count,
        acked.len()
    );
}

#[test]
fn sigkill_mid_load_preserves_every_acked_put_fsync() {
    run_sigkill_crash_test("sigkill-fsync", 1, "fsync", &[]);
}

#[test]
fn sigkill_mid_load_preserves_every_acked_put_durable() {
    run_sigkill_crash_test(
        "sigkill-durable",
        1,
        "durable",
        &["--durable-commit-ms", "2"],
    );
}

#[test]
fn sigkill_mid_load_preserves_every_acked_put_durable_4_lanes() {
    run_sigkill_crash_test(
        "sigkill-durable-4l",
        4,
        "durable",
        &["--durable-commit-ms", "2"],
    );
}
