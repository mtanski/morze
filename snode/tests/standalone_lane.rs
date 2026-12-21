//! Standalone binary end to end on the segment (device) backend:
//! format an image, serve it with the production configuration
//! (pipelined deferred disk tickets -- the default), round-trip
//! real traffic through the network path, shut the process down on
//! SIGTERM, and fsck the store clean.
//!
//! This is the regression for the standalone server that polled
//! the session only: without the production lane loop (`LaneTask`)
//! nothing drained the backend's deferred completions, so every
//! put/get on `--device` timed out while the same store served fine
//! in-process (`--mem` has nothing deferred to drain, which hid the
//! defect). Everything here drives the real `snode` process.

use std::io::{BufRead, BufReader, Read};
use std::net::SocketAddr;
use std::path::Path;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::time::{Duration, Instant};

use shinkansen::bearer::BatchIoUring;
use shinkansen::client::{Session, SubmitError};
use shinkansen::transport::Budget;

// Bounds that only fire when something is actually wrong; the
// waits are one-sided (a wedged party is killed and fails the
// test), so the suite cannot hang.
const READY_TIMEOUT: Duration = Duration::from_secs(30);
const EXIT_TIMEOUT: Duration = Duration::from_secs(30);
const TRAFFIC_TIMEOUT: Duration = Duration::from_secs(120);

/// Removes the backing image when dropped -- on success, assertion
/// failure, or panic alike (Drop runs on unwind). A leaked image is
/// a 25 GiB sparse file the next run also has to clean around. The
/// guard lives with the test fn, deliberately not inside any
/// closure: it must outlive the child and the fsck run.
struct TempImage(PathBuf);

impl TempImage {
    fn new(tag: &str) -> Self {
        let p = std::env::temp_dir().join(format!(
            "mz-standalone-{}-{}.img",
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

/// Kills the child when dropped so a failed assertion does not
/// leave a server running past the test (std's `Child` does not
/// kill on drop). Killing an already-reaped child is a no-op.
struct KillOnDrop(Child);

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

/// Read the child's stdout on a side thread: every line goes to
/// `lines` as it arrives, and the sender drops at EOF (so the
/// channel reports `Disconnected` once stdout is drained). The
/// side thread is what makes the wait bounded and race-free.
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

/// Pull a numeric field out of the flat-JSON shutdown stats line
/// (hand-parsed: one flat object of "key":integer pairs, no serde).
fn stat_num(line: &str, key: &str) -> u64 {
    let needle = format!("\"{key}\":");
    let at = line
        .find(&needle)
        .unwrap_or_else(|| panic!("stats line missing {needle}: {line:?}"));
    let rest = &line[at + needle.len()..];
    let end = rest
        .find([',', '}'])
        .unwrap_or_else(|| panic!("stats line field {key} unterminated: {line:?}"));
    rest[..end]
        .parse()
        .unwrap_or_else(|_| panic!("stats line field {key} not an integer: {line:?}"))
}

/// The shutdown stats line must carry every key of the fixed shape
/// and name the backend kind.
fn assert_stats_keys(line: &str, backend: &str) {
    let prefix = format!("stats {{\"backend\":\"{backend}\"");
    assert!(
        line.starts_with(&prefix),
        "stats line must name the backend {backend}: {line:?}"
    );
    for key in [
        "puts",
        "put_bytes",
        "gets",
        "get_bytes",
        "dev_writes",
        "dev_write_bytes",
        "dev_reads",
        "dev_read_bytes",
        "dev_syncs",
        "uptime_ms",
    ] {
        let needle = format!("\"{key}\":");
        assert!(line.contains(&needle), "stats line missing {needle}: {line:?}");
    }
}

/// Pull the real bind address out of the machine-readable ready
/// line (`--port 0` binds ephemeral; the orchestrator -- and this
/// test -- must learn the actual port from this line).
fn ready_bind(ready: &str) -> SocketAddr {
    let bind = ready
        .split("\"bind\":\"")
        .nth(1)
        .unwrap_or_else(|| panic!("no bind field in ready line: {ready:?}"))
        .split('"')
        .next()
        .unwrap()
        .to_string();
    let addr: SocketAddr = bind
        .parse()
        .unwrap_or_else(|_| panic!("ready line bind must parse: {bind:?}"));
    assert!(addr.port() > 0, "bound port must be the real one");
    addr
}

/// Bounded wait for the child to exit; SIGKILL + panic past the
/// deadline (never hang the suite).
fn wait_exit(child: &mut Child, why: &str) -> i32 {
    let deadline = Instant::now() + EXIT_TIMEOUT;
    loop {
        match child.try_wait().expect("try_wait") {
            Some(status) => {
                return status
                    .code()
                    .unwrap_or_else(|| panic!("child exited by signal after {why}"));
            }
            None if Instant::now() >= deadline => {
                let _ = child.kill();
                let _ = child.wait();
                panic!("snode did not exit within {EXIT_TIMEOUT:?} of {why}");
            }
            None => std::thread::sleep(Duration::from_millis(10)),
        }
    }
}

/// In-process client over one BatchIoUring bearer, the pipelined.rs
/// pattern: a Session plus reply folding for small completes and
/// streamed gets (StreamChunk accumulates, StreamCompleted folds).
struct Harness {
    client: Session<BatchIoUring>,
    replies: std::collections::HashMap<u64, Vec<u8>>,
    stream_chunks: std::collections::HashMap<u64, Vec<u8>>,
    errors: std::collections::HashMap<u64, u16>,
}

impl Harness {
    fn new(addr: SocketAddr) -> Self {
        let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
        Self {
            client: Session::client(bearer, Budget::new(1024, 65536), addr),
            replies: Default::default(),
            stream_chunks: Default::default(),
            errors: Default::default(),
        }
    }

    /// Poll once, recording completions.
    fn pump(&mut self) {
        use shinkansen::rpc::dispatch::Event;
        for ev in self.client.poll(now_ms()) {
            match ev {
                Event::Completed { request_id, reply } => {
                    self.replies.insert(request_id, reply.body());
                }
                Event::StreamChunk {
                    request_id, reply, ..
                } => {
                    self.stream_chunks
                        .entry(request_id)
                        .or_default()
                        .extend_from_slice(&reply.body());
                }
                Event::StreamCompleted { request_id, .. } => {
                    if let Some(b) = self.stream_chunks.remove(&request_id) {
                        self.replies.insert(request_id, b);
                    }
                }
                Event::TimedOut { request_id } => {
                    self.errors.insert(request_id, 0xFFFF);
                }
                _ => {}
            }
        }
    }

    /// Submit with handshake + credit retry (fresh session against
    /// a fresh server): submit_small may refuse until the channel
    /// is established, so pump-and-retry on the benign errors.
    fn submit_small(&mut self, op: u8, body: &[u8]) -> u64 {
        let deadline = Instant::now() + TRAFFIC_TIMEOUT;
        loop {
            match self.client.submit_small(op, 0, 0, body, 30_000, now_ms(), false) {
                Ok(rid) => return rid,
                Err(SubmitError::Handshake) | Err(SubmitError::NoCredit) => {
                    self.pump();
                    assert!(Instant::now() < deadline, "submit_small deadline");
                    std::thread::sleep(Duration::from_millis(1));
                }
                Err(e) => panic!("submit_small: {e:?}"),
            }
        }
    }

    /// Streamed submit (fragmented put / large reply) with the same
    /// retry rule as `submit_small`.
    fn submit_stream(&mut self, op: u8, body: &[u8]) -> u64 {
        let deadline = Instant::now() + TRAFFIC_TIMEOUT;
        loop {
            match self.client.submit_stream(op, 0, 0, body, 30_000, now_ms()) {
                Ok(rid) => return rid,
                Err(SubmitError::Handshake) | Err(SubmitError::NoCredit) => {
                    self.pump();
                    assert!(Instant::now() < deadline, "submit_stream deadline");
                    std::thread::sleep(Duration::from_millis(1));
                }
                Err(e) => panic!("submit_stream: {e:?}"),
            }
        }
    }

    /// Drive the client until `rid` answers. A TimedOut event or a
    /// deadline lapse is a hard failure: the whole point of this
    /// test is that completions DO arrive on the device backend.
    fn wait_reply(&mut self, rid: u64, what: &str) -> Vec<u8> {
        let deadline = Instant::now() + TRAFFIC_TIMEOUT;
        loop {
            if let Some(b) = self.replies.remove(&rid) {
                return b;
            }
            if let Some(code) = self.errors.remove(&rid) {
                panic!("{what}: request {rid:#x} failed/timed out ({code:#x})");
            }
            self.pump();
            assert!(
                Instant::now() < deadline,
                "{what}: no reply for {rid:#x} within {TRAFFIC_TIMEOUT:?}"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

fn chunk_id(i: u32, tag: u8) -> [u8; 16] {
    let mut id = [0u8; 16];
    id[..4].copy_from_slice(&i.to_le_bytes());
    id[15] = tag;
    id
}

/// The run served on the lane's ONE ring: the stats line must name
/// the mode (`"ring":"lane"`) and report zero attached-mode
/// refusals -- any nonzero count is a bug in the one-ring paths.
fn assert_one_ring_mode(stats: &str) {
    assert!(
        stats.contains("\"ring\":\"lane\""),
        "stats must report ring=lane on the device backend: {stats:?}"
    );
    assert_eq!(
        stat_num(stats, "attached_refusals"),
        0,
        "attached-mode refusals must stay 0: {stats:?}"
    );
    assert_eq!(stat_num(stats, "stalls"), 0, "no stall episode: {stats:?}");
}

fn put_body(id: &[u8; 16], payload: &[u8]) -> Vec<u8> {
    let mut body = Vec::with_capacity(16 + payload.len());
    body.extend_from_slice(id);
    body.extend_from_slice(payload);
    body
}

/// One full pass: format -> serve -> round-trip -> SIGTERM -> fsck.
#[test]
fn standalone_serves_traffic_on_the_device_backend() {
    let img = TempImage::new("lane");

    // Format with the standalone tool, exactly as the orchestrator
    // does, so the store starts from a known-good superblock.
    let out = Command::new(env!("CARGO_BIN_EXE_snode-fsck"))
        .arg("format")
        .arg(img.path())
        .output()
        .expect("run snode-fsck format");
    assert!(
        out.status.success(),
        "fsck format failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    // Production configuration: --device, pipelined default (no
    // --sync), port 0 so the ready line is the only port source.
    let mut child = KillOnDrop(
        Command::new(env!("CARGO_BIN_EXE_snode"))
            .arg("--device")
            .arg(img.path())
            .args(["--port", "0"])
            .args(["--bind-ip", "127.0.0.1"])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn snode"),
    );
    let pid = child.0.id();
    let stdout = spawn_stdout_reader(&mut child.0);

    let ready = recv_line(&stdout, "ready");
    assert!(
        ready.starts_with("ready {\"bind\":\"127.0.0.1:"),
        "first stdout line is not the ready line: {ready:?}"
    );
    assert!(ready.contains("\"backend\":\"device\""), "{ready}");
    assert!(ready.contains("\"flush\":\"delayed\""), "{ready}");
    let addr = ready_bind(&ready);

    // Real traffic, two payload sizes: 64 x 4096 B (small submits)
    // and 16 x 65536 B (streamed submits; the 64 KiB reply also
    // streams back). Every chunk must round-trip -- on the broken
    // binary every one of these timed out.
    const SMALLS: u32 = 64;
    const SMALL_SIZE: usize = 4096;
    const LARGES: u32 = 16;
    const LARGE_SIZE: usize = 65536;
    let mut h = Harness::new(addr);
    let mut puts_ok = 0u32;
    let mut gets_ok = 0u32;

    for i in 0..SMALLS {
        let id = chunk_id(i, 0xA1);
        let payload = vec![(i % 251) as u8; SMALL_SIZE];
        let rid = h.submit_small(0x10, &put_body(&id, &payload));
        assert_eq!(h.wait_reply(rid, "small put"), b"ok".to_vec(), "put {i}");
        puts_ok += 1;
    }
    for i in 0..LARGES {
        let id = chunk_id(i, 0xB2);
        let payload = vec![(0xC0 | (i % 62)) as u8; LARGE_SIZE];
        let rid = h.submit_stream(0x10, &put_body(&id, &payload));
        assert_eq!(h.wait_reply(rid, "large put"), b"ok".to_vec(), "put {i}");
        puts_ok += 1;
    }
    for i in 0..SMALLS {
        let id = chunk_id(i, 0xA1);
        let rid = h.submit_small(0x11, &id);
        let got = h.wait_reply(rid, "small get");
        assert_eq!(&got[..], &vec![(i % 251) as u8; SMALL_SIZE][..], "get {i}");
        gets_ok += 1;
    }
    for i in 0..LARGES {
        let id = chunk_id(i, 0xB2);
        let rid = h.submit_stream(0x11, &id);
        let got = h.wait_reply(rid, "large get");
        assert_eq!(
            &got[..],
            &vec![(0xC0 | (i % 62)) as u8; LARGE_SIZE][..],
            "get {i}"
        );
        gets_ok += 1;
    }
    // Every chunk round-tripped: 80 puts + 80 gets, none timed out
    // (a TimedOut event would have panicked in wait_reply).
    assert_eq!(puts_ok, SMALLS + LARGES, "put completions");
    assert_eq!(gets_ok, SMALLS + LARGES, "get completions");
    assert_eq!(h.client.small_in_flight(), 0, "session drained clean");

    // SIGTERM: the orchestrator's stop. Exit 0 with `stopped` on
    // stderr proves the graceful path (join, flush, sync) ran.
    // SAFETY: kill(2) takes plain ints, no pointers involved.
    unsafe {
        assert_eq!(libc::kill(pid as i32, libc::SIGTERM), 0, "kill(SIGTERM)");
    }
    let code = wait_exit(&mut child.0, "SIGTERM");
    assert_eq!(code, 0, "graceful SIGTERM shutdown must exit 0");
    let mut stderr = String::new();
    child
        .0
        .stderr
        .take()
        .expect("stderr piped")
        .read_to_string(&mut stderr)
        .expect("read stderr");
    assert!(stderr.contains("stopped"), "stderr: {stderr:?}");

    // And the store must fsck clean, with every chunk indexed: the
    // shutdown flush point made the puts durable, not just visible.
    let out = Command::new(env!("CARGO_BIN_EXE_snode-fsck"))
        .arg("check")
        .arg(img.path())
        .output()
        .expect("run snode-fsck check");
    assert!(
        out.status.success(),
        "fsck check failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let report = String::from_utf8_lossy(&out.stdout);
    assert!(
        report.contains("problems:       none"),
        "fsck must report no problems: {report}"
    );
    assert!(
        report.contains(&format!("index entries:  {}", SMALLS + LARGES)),
        "fsck must index every chunk: {report}"
    );
    // stdout: exactly two lines -- the ready line, then the
    // shutdown stats line. The device numbers must be REAL: this
    // run served 80 puts + 80 gets through the device, so every
    // counter moved.
    let stats = recv_line(&stdout, "stats");
    assert_stats_keys(&stats, "device");
    assert_one_ring_mode(&stats);

    // Payload counters (DiskMetrics): successful puts and hit gets,
    // payload bytes only (the 16-byte id is not counted -- verified
    // against diskio's store tests: put_bytes sums the payload
    // lengths, gets counts entries found at submit).
    let payload_bytes =
        (SMALLS as u64) * SMALL_SIZE as u64 + (LARGES as u64) * LARGE_SIZE as u64;
    assert_eq!(
        stat_num(&stats, "puts"),
        (SMALLS + LARGES) as u64,
        "stats: {stats:?}"
    );
    assert_eq!(stat_num(&stats, "put_bytes"), payload_bytes, "stats: {stats:?}");
    assert_eq!(
        stat_num(&stats, "gets"),
        (SMALLS + LARGES) as u64,
        "stats: {stats:?}"
    );
    assert_eq!(stat_num(&stats, "get_bytes"), payload_bytes, "stats: {stats:?}");

    // Device counters: writes AND reads both moved, and the device
    // wrote strictly more than the raw payload (record headers,
    // 4096 padding, commit blocks, metadata log make it so).
    assert!(stat_num(&stats, "dev_writes") > 0, "stats: {stats:?}");
    assert!(stat_num(&stats, "dev_write_bytes") > 0, "stats: {stats:?}");
    assert!(stat_num(&stats, "dev_reads") > 0, "stats: {stats:?}");
    assert!(stat_num(&stats, "dev_read_bytes") > 0, "stats: {stats:?}");
    assert!(stat_num(&stats, "dev_syncs") > 0, "stats: {stats:?}");
    assert!(
        stat_num(&stats, "dev_write_bytes") > payload_bytes,
        "device write bytes must exceed the raw payload: {stats:?}"
    );

    // And nothing else: ready + stats is the whole stdout contract.
    let mut extra = Vec::new();
    loop {
        match stdout.recv_timeout(Duration::from_secs(1)) {
            Ok(line) => extra.push(line),
            Err(RecvTimeoutError::Disconnected) => break,
            Err(RecvTimeoutError::Timeout) => panic!("stdout reader stalled after exit"),
        }
    }
    assert!(
        extra.is_empty(),
        "stdout must carry only the ready + stats lines, got {extra:?}"
    );
}
