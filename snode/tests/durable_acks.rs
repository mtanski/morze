//! End-to-end crash durability test (REVIEW.md R11,
//! docs/design/durable-acks.md section 6):
//!
//! Spawns the real `snode` binary against a small (32 MiB) segment-store
//! image with `--device-flush fsync`, streams pipelined PUTs, kills the
//! server with `SIGKILL` (`kill -9`) mid-load, reopens the image
//! read-only, and verifies:
//!
//! - EVERY acknowledged PUT (reply code 0) is present and byte-identical.
//! - `DiskFs::fsck` reports zero problems.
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

use shinkansen::bearer::BatchIoUring;
use shinkansen::client::{Session, SubmitError};
use shinkansen::rpc::dispatch::{CODE_OVERLOADED, Event};
use shinkansen::transport::Budget;
use snode::disk_fs::{DiskFs, DiskOpts, FlushPolicy};
use snode::FsBackend;

extern "C" {
    fn kill(pid: i32, sig: i32) -> i32;
}

const SIGKILL: i32 = 9;
const READY_TIMEOUT: Duration = Duration::from_secs(30);
const EXIT_TIMEOUT: Duration = Duration::from_secs(30);
const TRAFFIC_TIMEOUT: Duration = Duration::from_secs(60);

const IMAGE_BYTES: u64 = 32 * 1024 * 1024;
const SEGMENT_SIZE: u64 = 256 * 1024;
const LOG_LEN: u64 = 256 * 1024;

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

fn disk_opts(flush_policy: FlushPolicy) -> DiskOpts {
    DiskOpts {
        total_bytes: IMAGE_BYTES,
        segment_size: SEGMENT_SIZE,
        log_len: LOG_LEN,
        verify_on_read: true,
        flush_policy,
        pipelined: true,
        pending_cap_bytes: None,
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

fn parse_ready_bind(ready: &str, expected_flush: &str) -> SocketAddr {
    assert!(
        ready.starts_with("ready {\"bind\":\"127.0.0.1:"),
        "unexpected ready line: {ready:?}"
    );
    assert!(ready.contains("\"backend\":\"device\""), "{ready}");
    let needle = format!("\"flush\":\"{expected_flush}\"");
    assert!(ready.contains(&needle), "{ready}");
    let bind = ready
        .split("\"bind\":\"")
        .nth(1)
        .unwrap()
        .split('"')
        .next()
        .unwrap();
    bind.parse().expect("parse bind addr")
}

fn run_sigkill_crash_test(tag: &str, flush_flag: &str, policy: FlushPolicy, extra_args: &[&str]) {
    let image = TempImage::new(tag);
    // Pre-format a small image so `snode --device` opens its geometry from
    // the superblock instead of creating a 25 GiB default image (D4 budget).
    {
        let _fs = DiskFs::format_new(image.path(), disk_opts(policy))
            .expect("format small image");
    }

    let mut cmd = Command::new(env!("CARGO_BIN_EXE_snode"));
    cmd.args([
        "--device",
        image.path().to_str().unwrap(),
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
    let addr = parse_ready_bind(&ready, flush_flag);

    let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).expect("bind client");
    let mut client = Session::client(bearer, Budget::new(64, 65536), addr);

    const TOTAL_PUTS: u32 = 160;
    const KILL_AFTER_ACKS: usize = 40;
    const PAYLOAD_LEN: usize = 8192;
    const MAX_IN_FLIGHT: usize = 16;

    let mut in_flight: HashMap<u64, ([u8; 16], Vec<u8>)> = HashMap::new();
    let mut acked: Vec<([u8; 16], Vec<u8>)> = Vec::new();
    let mut next_idx: u32 = 0;
    let deadline = Instant::now() + TRAFFIC_TIMEOUT;
    let mut killed = false;

    while next_idx < TOTAL_PUTS || !in_flight.is_empty() {
        // Keep the pipeline filled while we have not killed the server yet.
        while next_idx < TOTAL_PUTS && in_flight.len() < MAX_IN_FLIGHT {
            let id = chunk_id(next_idx);
            let payload = deterministic_payload(next_idx, PAYLOAD_LEN);
            let body = put_body(&id, &payload);
            match client.submit_small(0x10, 0, 0, &body, 30_000, now_ms(), false) {
                Ok(rid) => {
                    in_flight.insert(rid, (id, payload));
                    next_idx += 1;
                }
                Err(SubmitError::Handshake) | Err(SubmitError::NoCredit) => break,
                Err(e) => panic!("submit_small failed: {e:?}"),
            }
        }

        for ev in client.poll(now_ms()) {
            match ev {
                Event::Completed { request_id, reply } => {
                    let Some((id, payload)) = in_flight.remove(&request_id) else {
                        continue;
                    };
                    match reply.code() {
                        0 => acked.push((id, payload)),
                        CODE_OVERLOADED => {
                            // Server refused due to backpressure; unacked.
                        }
                        code => panic!("unexpected put reply code {code:#x}"),
                    }
                }
                Event::TimedOut { request_id } => {
                    panic!("put {request_id:#x} timed out before kill");
                }
                _ => {}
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

    // Reopen read-write after SIGKILL so redb runs automatic crash recovery:
    // EVERY acknowledged PUT must be present and byte-identical. Unacknowledged
    // PUTs are deliberately not asserted.
    let reopened = DiskFs::open(image.path(), disk_opts(policy)).expect("reopen rw");
    for (i, (id, expected)) in acked.iter().enumerate() {
        let got = reopened
            .get(id)
            .expect("get acked chunk")
            .unwrap_or_else(|| panic!("acked chunk #{i} ({id:?}) missing after SIGKILL"));
        assert_eq!(
            got.as_slice(),
            expected.as_slice(),
            "acked chunk #{i} ({id:?}) corrupted after SIGKILL"
        );
    }
    drop(reopened);

    let report = DiskFs::fsck(image.path(), false).expect("fsck");
    assert!(
        report.problems.is_empty(),
        "fsck reported problems after SIGKILL: {:?}",
        report.problems
    );
    assert!(
        report.index_entries >= acked.len() as u64,
        "fsck index_entries ({}) < acked ({})",
        report.index_entries,
        acked.len()
    );
}

#[test]
fn sigkill_mid_load_preserves_every_acked_put_fsync() {
    run_sigkill_crash_test("sigkill-fsync", "fsync", FlushPolicy::Fsync, &[]);
}

#[test]
fn sigkill_mid_load_preserves_every_acked_put_durable() {
    run_sigkill_crash_test(
        "sigkill-durable",
        "durable",
        FlushPolicy::Durable { commit_ms: 2 },
        &["--durable-commit-ms", "2"],
    );
}
