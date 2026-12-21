//! `--trace` end to end: operation diagnostics live in the lane
//! event ring (`reactor/src/trace.rs`), not on stderr. With the
//! flag, a put and a get leave `Op` records that SIGUSR1 dumps to
//! stderr as `trace: ` lines carrying the op names and the request
//! ids; graceful shutdown writes the dump to $SNODE_TRACE_DUMP;
//! WITHOUT the flag no `trace:` line and no per-operation line ever
//! appears on stderr. Everything drives the real `snode` process
//! (the standalone_lane.rs shape, trimmed to small put/get).

use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use shinkansen::bearer::BatchIoUring;
use shinkansen::client::{Session, SubmitError};
use shinkansen::transport::Budget;

// Bounds that only fire when something is actually wrong; the
// waits are one-sided (a wedged party is killed and fails the
// test), so the suite cannot hang.
const READY_TIMEOUT: Duration = Duration::from_secs(30);
const EXIT_TIMEOUT: Duration = Duration::from_secs(30);
const TRAFFIC_TIMEOUT: Duration = Duration::from_secs(60);
const DUMP_TIMEOUT: Duration = Duration::from_secs(30);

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
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

/// Read one side's output on a side thread: every line goes to
/// `lines` as it arrives, and the sender drops at EOF (so the
/// channel reports `Disconnected` once the pipe is drained). The
/// side thread is what makes the waits bounded and race-free --
/// and lets stderr be read while the child is alive (a dump waits
/// for on the live process).
fn spawn_line_reader(child: &mut Child, which: &str) -> Receiver<String> {
    let (tx, rx) = mpsc::channel();
    let read_lines = |pipe: Box<dyn std::io::Read + Send>| {
        std::thread::spawn(move || {
            for line in BufReader::new(pipe).lines() {
                match line {
                    Ok(l) => {
                        if tx.send(l).is_err() {
                            return;
                        }
                    }
                    Err(_) => return,
                }
            }
        })
    };
    if which == "stdout" {
        read_lines(Box::new(child.stdout.take().expect("stdout piped")));
    } else {
        read_lines(Box::new(child.stderr.take().expect("stderr piped")));
    }
    rx
}

fn recv_line(rx: &Receiver<String>, what: &str) -> String {
    match rx.recv_timeout(READY_TIMEOUT) {
        Ok(line) => line,
        Err(RecvTimeoutError::Timeout) => panic!("no {what} line within {READY_TIMEOUT:?}"),
        Err(RecvTimeoutError::Disconnected) => panic!("stdout closed before a {what} line"),
    }
}

/// Pull the real bind address out of the machine-readable ready
/// line (`--port 0` binds ephemeral; the test must learn the
/// actual port from this line).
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

/// In-process client over one BatchIoUring bearer (the
/// standalone_lane.rs pattern, trimmed to small submits).
struct Harness {
    client: Session<BatchIoUring>,
    replies: std::collections::HashMap<u64, Vec<u8>>,
    errors: std::collections::HashMap<u64, u16>,
}

impl Harness {
    fn new(addr: SocketAddr) -> Self {
        let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
        Self {
            client: Session::client(bearer, Budget::new(1024, 65536), addr),
            replies: Default::default(),
            errors: Default::default(),
        }
    }

    fn pump(&mut self) {
        use shinkansen::rpc::dispatch::Event;
        for ev in self.client.poll(now_ms()) {
            match ev {
                Event::Completed { request_id, reply } => {
                    self.replies.insert(request_id, reply.body());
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

    /// Drive the client until `rid` answers. A TimedOut event or a
    /// deadline lapse is a hard failure.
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

fn chunk_id(i: u32) -> [u8; 16] {
    let mut id = [0u8; 16];
    id[..4].copy_from_slice(&i.to_le_bytes());
    id[15] = 0xC7;
    id
}

fn put_body(id: &[u8; 16], payload: &[u8]) -> Vec<u8> {
    let mut body = Vec::with_capacity(16 + payload.len());
    body.extend_from_slice(id);
    body.extend_from_slice(payload);
    body
}

/// SIGUSR1 dump on the built binary: a put and a get must each
/// leave Op records that the dump prints with the op names and the
/// request id (the chunk id's first 8 bytes, little-endian); the
/// graceful SIGTERM stop afterwards stays exit 0 / `stopped`.
#[test]
fn sigusr1_dumps_put_and_get_ops_with_names_and_rids() {
    let mut child = KillOnDrop(
        Command::new(env!("CARGO_BIN_EXE_snode"))
            .args(["--mem", "--port", "0", "--bind-ip", "127.0.0.1", "--trace"])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn snode"),
    );
    let pid = child.0.id();
    let stdout = spawn_line_reader(&mut child.0, "stdout");
    let stderr = spawn_line_reader(&mut child.0, "stderr");

    let ready = recv_line(&stdout, "ready");
    assert!(
        ready.starts_with("ready {\"bind\":\"127.0.0.1:"),
        "first stdout line is not the ready line: {ready:?}"
    );
    let addr = ready_bind(&ready);

    let mut h = Harness::new(addr);
    let id = chunk_id(1);
    let payload = vec![0xABu8; 1000];
    let put_rid = h.submit_small(0x10, &put_body(&id, &payload));
    assert_eq!(h.wait_reply(put_rid, "put"), b"ok".to_vec(), "put ack");
    let get_rid = h.submit_small(0x11, &id);
    assert_eq!(&h.wait_reply(get_rid, "get")[..], &payload[..], "get body");

    // The rid the ops recorded: the chunk id's first 8 bytes, read
    // little-endian (the id-to-rid rule).
    let rid = u64::from_le_bytes(id[..8].try_into().unwrap());

    // SIGUSR1: dump on demand. Bounded wait for the Op lines (the
    // lane notices the flag on its next poll round).
    // SAFETY: kill(2) takes plain ints, no pointers involved.
    unsafe {
        assert_eq!(libc::kill(pid as i32, libc::SIGUSR1), 0, "kill(SIGUSR1)");
    }
    let mut put_admit = false;
    let mut put_done = false;
    let mut get_admit = false;
    let mut get_found = false;
    let mut rid_seen = false;
    let deadline = Instant::now() + DUMP_TIMEOUT;
    while Instant::now() < deadline && !(put_admit && put_done && get_admit && get_found) {
        match stderr.recv_timeout(Duration::from_millis(100)) {
            Ok(line) => {
                if !line.starts_with("trace: ") {
                    continue;
                }
                if line.contains("op=put_admit") {
                    put_admit = true;
                }
                if line.contains("op=put_done") {
                    put_done = true;
                }
                if line.contains("op=get_admit") {
                    get_admit = true;
                }
                if line.contains("op=get_found") {
                    get_found = true;
                }
                if line.contains("op=") && line.contains(&format!("rid={rid} ")) {
                    rid_seen = true;
                }
            }
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => {
                panic!("stderr closed before the SIGUSR1 dump appeared")
            }
        }
    }
    assert!(
        put_admit && put_done && get_admit && get_found,
        "dump must carry the put/get op records: put_admit={put_admit} put_done={put_done} \
         get_admit={get_admit} get_found={get_found}"
    );
    assert!(rid_seen, "dump must carry rid={rid} on an op record");

    // The graceful stop stays the existing contract: exit 0 and
    // `stopped` on stderr.
    unsafe {
        assert_eq!(libc::kill(pid as i32, libc::SIGTERM), 0, "kill(SIGTERM)");
    }
    let code = wait_exit(&mut child.0, "SIGTERM");
    assert_eq!(code, 0, "graceful SIGTERM shutdown must exit 0");
    let mut tail = String::new();
    loop {
        match stderr.recv_timeout(Duration::from_secs(1)) {
            Ok(l) => {
                tail.push_str(&l);
                tail.push('\n');
            }
            Err(RecvTimeoutError::Disconnected) => break,
            Err(RecvTimeoutError::Timeout) => panic!("stderr reader stalled after exit"),
        }
    }
    assert!(tail.contains("stopped"), "stderr: {tail:?}");
}

/// Graceful shutdown with `--trace` and SNODE_TRACE_DUMP set: the
/// dump goes to the named file (non-empty, with the put records),
/// NOT to stderr; stderr keeps only the lifecycle lines.
#[test]
fn graceful_shutdown_writes_snode_trace_dump_file() {
    let dump_path: PathBuf = std::env::temp_dir().join(format!(
        "mz-trace-dump-{}-{}.txt",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_file(&dump_path);

    let mut child = KillOnDrop(
        Command::new(env!("CARGO_BIN_EXE_snode"))
            .args(["--mem", "--port", "0", "--bind-ip", "127.0.0.1", "--trace"])
            .env("SNODE_TRACE_DUMP", &dump_path)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn snode"),
    );
    let pid = child.0.id();
    let stdout = spawn_line_reader(&mut child.0, "stdout");
    let stderr = spawn_line_reader(&mut child.0, "stderr");
    let ready = recv_line(&stdout, "ready");
    let addr = ready_bind(&ready);

    let mut h = Harness::new(addr);
    let id = chunk_id(2);
    let payload = vec![0x5Au8; 200];
    let rid = h.submit_small(0x10, &put_body(&id, &payload));
    assert_eq!(h.wait_reply(rid, "put"), b"ok".to_vec(), "put ack");

    unsafe {
        assert_eq!(libc::kill(pid as i32, libc::SIGTERM), 0, "kill(SIGTERM)");
    }
    let code = wait_exit(&mut child.0, "SIGTERM");
    assert_eq!(code, 0, "graceful SIGTERM shutdown must exit 0");

    let mut tail = String::new();
    loop {
        match stderr.recv_timeout(Duration::from_secs(1)) {
            Ok(l) => {
                tail.push_str(&l);
                tail.push('\n');
            }
            Err(RecvTimeoutError::Disconnected) => break,
            Err(RecvTimeoutError::Timeout) => panic!("stderr reader stalled after exit"),
        }
    }
    assert!(tail.contains("stopped"), "stderr: {tail:?}");
    assert!(
        !tail.contains("trace: "),
        "dump goes to the file, not stderr: {tail:?}"
    );

    let dump = std::fs::read_to_string(&dump_path)
        .expect("SNODE_TRACE_DUMP file must exist after graceful shutdown");
    assert!(!dump.is_empty(), "dump file must be non-empty");
    assert!(dump.contains("op=put_admit"), "dump: {dump:?}");
    assert!(dump.contains("op=put_done"), "dump: {dump:?}");
    std::fs::remove_file(&dump_path).expect("remove the dump file");
}

/// Without `--trace` no `trace:` line and no per-operation line
/// ever appears on stderr -- across traffic AND the graceful stop
/// (which carries the shutdown dump path with no ring to dump).
#[test]
fn without_trace_no_trace_or_per_op_lines_ever_appear() {
    let mut child = KillOnDrop(
        Command::new(env!("CARGO_BIN_EXE_snode"))
            .args(["--mem", "--port", "0", "--bind-ip", "127.0.0.1"])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn snode"),
    );
    let pid = child.0.id();
    let stdout = spawn_line_reader(&mut child.0, "stdout");
    let stderr = spawn_line_reader(&mut child.0, "stderr");
    let ready = recv_line(&stdout, "ready");
    let addr = ready_bind(&ready);

    let mut h = Harness::new(addr);
    for i in 0..4u32 {
        let id = chunk_id(i);
        let payload = vec![(i as u8) | 0x80; 500];
        let rid = h.submit_small(0x10, &put_body(&id, &payload));
        assert_eq!(h.wait_reply(rid, "put"), b"ok".to_vec(), "put {i}");
        let grid = h.submit_small(0x11, &id);
        assert_eq!(&h.wait_reply(grid, "get")[..], &payload[..], "get {i}");
    }

    unsafe {
        assert_eq!(libc::kill(pid as i32, libc::SIGTERM), 0, "kill(SIGTERM)");
    }
    let code = wait_exit(&mut child.0, "SIGTERM");
    assert_eq!(code, 0, "graceful SIGTERM shutdown must exit 0");
    let mut tail = String::new();
    loop {
        match stderr.recv_timeout(Duration::from_secs(1)) {
            Ok(l) => {
                tail.push_str(&l);
                tail.push('\n');
            }
            Err(RecvTimeoutError::Disconnected) => break,
            Err(RecvTimeoutError::Timeout) => panic!("stderr reader stalled after exit"),
        }
    }
    assert!(tail.contains("stopped"), "stderr: {tail:?}");
    assert!(!tail.contains("trace:"), "stderr: {tail:?}");
    // The old per-operation log lines, in any of their shapes.
    assert!(!tail.contains("put_chunk"), "stderr: {tail:?}");
    assert!(!tail.contains("get_chunk"), "stderr: {tail:?}");
    assert!(!tail.contains("list_chunks"), "stderr: {tail:?}");
}
